package dsl

import (
	"os"
	"path/filepath"
	"testing"

	"auscultix-idx/pkg/appendlog"
	"auscultix-idx/pkg/store"
)

func TestSQLDSLOnMutableAndAppendOnly(t *testing.T) {
	// 1. Mutable Store
	mutDir := t.TempDir()
	st, err := store.Open(mutDir, store.Options{FlushThresholdDocs: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mt := MutableTarget{S: st}

	if _, err := Exec(mt, `INSERT INTO sbom (key, payload, severity) VALUES ('pkg:openssl', 'OpenSSL 1.1.1w', 'HIGH')`); err != nil {
		t.Fatal(err)
	}
	if _, err := Exec(mt, `INSERT INTO sbom (key, payload, severity) VALUES ('pkg:log4j', 'CVE-2021-44228 Log4Shell', 'CRITICAL')`); err != nil {
		t.Fatal(err)
	}

	res, err := Exec(mt, `SELECT key, payload FROM sbom WHERE severity = 'critical' AND payload CONTAINS 'cve-2021-44228'`)
	if err != nil || res.Count != 1 || res.Rows[0]["key"] != "pkg:log4j" {
		t.Fatalf("unexpected SELECT result: %+v (err=%v)", res, err)
	}

	if _, err := Exec(mt, `UPDATE sbom SET payload = 'OpenSSL 3.0.13' WHERE key = 'pkg:openssl'`); err != nil {
		t.Fatal(err)
	}
	res, err = Exec(mt, `SELECT * FROM sbom WHERE key = 'pkg:openssl'`)
	if err != nil || res.Count != 1 || res.Rows[0]["payload"] != "OpenSSL 3.0.13" {
		t.Fatalf("unexpected UPDATE/SELECT by key: %+v (err=%v)", res, err)
	}

	if _, err := Exec(mt, `DELETE FROM sbom WHERE key = 'pkg:openssl'`); err != nil {
		t.Fatal(err)
	}
	if res, err := Exec(mt, `SELECT COUNT(*) AS cnt FROM sbom WHERE payload CONTAINS 'openssl'`); err != nil || res.Rows[0]["cnt"] != 0 {
		t.Fatalf("expected 0 after DELETE, got %+v (err=%v)", res, err)
	}
	if _, err := Exec(mt, `COMPACT sbom`); err != nil {
		t.Fatal(err)
	}

	// Standard SQL: CREATE TABLE, multi-row INSERT, nested WHERE, IN, BETWEEN, LIKE, GROUP BY, HAVING, ORDER BY, LIMIT/OFFSET
	script := `
		CREATE TABLE IF NOT EXISTS findings (key TEXT, payload TEXT, severity TEXT, score TEXT);
		INSERT INTO findings (key, payload, severity, score) VALUES
			('f1', 'SQL injection in login', 'CRITICAL', '9.8'),
			('f2', 'Weak hash MD5', 'MEDIUM', '5.3'),
			('f3', 'Path traversal in upload', 'HIGH', '7.5'),
			('f4', 'Log4Shell RCE', 'CRITICAL', '10.0');
	`
	if _, err := ExecAll(mt, script); err != nil {
		t.Fatalf("ExecAll script: %v", err)
	}

	res, err = Exec(mt, `SELECT key, score FROM findings WHERE (severity = 'CRITICAL' OR severity = 'HIGH') AND score BETWEEN 7.5 AND 10.0 AND payload LIKE '%in%' ORDER BY score DESC LIMIT 2`)
	if err != nil || res.Count != 2 {
		t.Fatalf("expected 2 hits for nested BETWEEN/LIKE/ORDER BY, got %+v (err=%v)", res, err)
	}

	res, err = Exec(mt, `SELECT severity, COUNT(*) AS cnt, AVG(score) AS avg_score FROM findings WHERE severity IN ('CRITICAL', 'HIGH', 'MEDIUM') GROUP BY severity HAVING cnt >= 1 ORDER BY avg_score DESC`)
	if err != nil || res.Count != 3 || res.Rows[0]["severity"] != "CRITICAL" {
		t.Fatalf("unexpected GROUP BY / HAVING / AVG result: %+v (err=%v)", res, err)
	}

	// Flush to immutable segment -> exercises Zero-Payload Columnar + ZoneMap fast path
	if _, err := Exec(mt, `COMPACT sbom`); err != nil {
		t.Fatal(err)
	}
	resCol, err := Exec(mt, `SELECT severity, COUNT(*) AS cnt, AVG(score) AS avg_score FROM findings WHERE score >= 7.5 GROUP BY severity ORDER BY avg_score DESC`)
	if err != nil || resCol.Count != 2 || resCol.Rows[0]["severity"] != "CRITICAL" {
		t.Fatalf("unexpected Columnar GROUP BY result: %+v (err=%v)", resCol, err)
	}
	// ZoneMap prune (all scores <= 10.0)
	resZero, err := Exec(mt, `SELECT COUNT(*) AS cnt FROM findings WHERE score > 99.0`)
	if err != nil || resZero.Rows[0]["cnt"] != 0 {
		t.Fatalf("expected 0 from ZoneMap-pruned query, got %+v (err=%v)", resZero, err)
	}

	// 2. Append-Only Store
	appDir := t.TempDir()
	lg, err := appendlog.Open(appDir, appendlog.Options{PartThresholdDocs: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer lg.Close()
	at := AppendTarget{L: lg}

	if _, err := Exec(at, `APPEND INTO audit (key, payload, severity) VALUES ('ev1', 'User login failed', 'WARN')`); err != nil {
		t.Fatal(err)
	}
	if _, err := Exec(at, `SEAL audit`); err != nil {
		t.Fatal(err)
	}
	if res, err := Exec(at, `VERIFY audit`); err != nil || res.Verified == nil || !*res.Verified {
		t.Fatalf("expected VERIFY true, got %+v (err=%v)", res, err)
	}
	if _, err := Exec(at, `UPDATE audit SET payload = 'x' WHERE key = 'ev1'`); err == nil {
		t.Fatalf("expected UPDATE to be rejected on append-only store")
	}
	if _, err := Exec(at, `DELETE FROM audit WHERE doc_id = 1`); err == nil {
		t.Fatalf("expected DELETE to be rejected on append-only store")
	}
}

func TestDDLCatalogModesAndLayouts(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatalf("OpenCatalog: %v", err)
	}

	// 1. Create Append-Only + Columnar table and Mutable + Row table via DDL
	if _, err := cat.Exec(`
		CREATE TABLE audit_logs (id UINT64, severity STRING, score FLOAT64, payload BYTES)
		WITH (mode = 'append_only', layout = 'columnar');
		CREATE TABLE findings (id UINT64, pkg STRING, payload BYTES)
		WITH (mode = 'mutable', layout = 'row');
	`); err != nil {
		cat.Close()
		t.Fatalf("CREATE TABLE DDL: %v", err)
	}

	// 2. Insert & Seal on append_only/columnar table
	if _, err := cat.Exec(`
		INSERT INTO audit_logs (key, severity, score, payload) VALUES
		('a1', 'HIGH', 8.5, 'login fail'),
		('a2', 'HIGH', 9.5, 'priv esc'),
		('a3', 'LOW', 2.0, 'ping');
		SEAL audit_logs;
	`); err != nil {
		cat.Close()
		t.Fatalf("audit_logs insert/seal: %v", err)
	}

	// Verify columnar layout omitted docs.zst while keeping columns.zst & hash chain
	partDir := filepath.Join(dir, "tables", "audit_logs", "parts", "part-000001")
	if _, err := os.Stat(filepath.Join(partDir, "columns.zst")); err != nil {
		cat.Close()
		t.Fatalf("expected columns.zst in columnar part: %v", err)
	}
	if _, err := os.Stat(filepath.Join(partDir, "docs.zst")); !os.IsNotExist(err) {
		cat.Close()
		t.Fatalf("expected docs.zst to be omitted in columnar layout")
	}
	if res, err := cat.Exec(`VERIFY audit_logs`); err != nil || res.Verified == nil || !*res.Verified {
		cat.Close()
		t.Fatalf("expected VERIFY true on columnar append_only part, got %+v err=%v", res, err)
	}
	if res, err := cat.Exec(`SELECT severity, COUNT(*) AS cnt, AVG(score) AS avg_score FROM audit_logs GROUP BY severity ORDER BY cnt DESC`); err != nil || res.Count != 2 || res.Rows[0]["severity"] != "HIGH" {
		cat.Close()
		t.Fatalf("unexpected columnar GROUP BY: %+v err=%v", res, err)
	}
	if _, err := cat.Exec(`UPDATE audit_logs SET severity = 'LOW' WHERE key = 'a1'`); err == nil {
		cat.Close()
		t.Fatalf("expected UPDATE to be rejected on append_only table")
	}

	// 3. Insert, Update & Compact on mutable/row table
	if _, err := cat.Exec(`
		INSERT INTO findings (key, pkg, payload) VALUES ('f1', 'log4j', 'Log4Shell RCE');
		UPDATE findings SET pkg = 'log4j-core' WHERE key = 'f1';
		COMPACT findings;
	`); err != nil {
		cat.Close()
		t.Fatalf("findings insert/update/compact: %v", err)
	}
	segDir := filepath.Join(dir, "tables", "findings", "segments", "seg-000001")
	if _, err := os.Stat(filepath.Join(segDir, "docs.zst")); err != nil {
		cat.Close()
		t.Fatalf("expected docs.zst in row segment: %v", err)
	}
	if _, err := os.Stat(filepath.Join(segDir, "columns.zst")); !os.IsNotExist(err) {
		cat.Close()
		t.Fatalf("expected columns.zst to be omitted in row layout")
	}

	// 4. SHOW TABLES & DESCRIBE & Reopen persistence
	showRes, err := cat.Exec(`SHOW TABLES`)
	if err != nil || showRes.Count != 2 {
		cat.Close()
		t.Fatalf("expected 2 tables in SHOW TABLES, got %+v err=%v", showRes, err)
	}
	descRes, err := cat.Exec(`DESCRIBE audit_logs`)
	if err != nil || descRes.Rows[0]["mode"] != "append_only" || descRes.Rows[0]["layout"] != "columnar" {
		cat.Close()
		t.Fatalf("unexpected DESCRIBE audit_logs: %+v err=%v", descRes, err)
	}
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}

	cat2, err := OpenCatalog(dir)
	if err != nil {
		t.Fatalf("reopen catalog: %v", err)
	}
	defer cat2.Close()

	resReopen, err := cat2.Exec(`SELECT COUNT(*) AS cnt FROM audit_logs`)
	if err != nil || resReopen.Rows[0]["cnt"] != 3 {
		t.Fatalf("expected 3 rows in audit_logs after reopen, got %+v err=%v", resReopen, err)
	}
	if _, err := cat2.Exec(`DROP TABLE findings`); err != nil {
		t.Fatalf("DROP TABLE: %v", err)
	}
	showAfter, err := cat2.Exec(`SHOW TABLES`)
	if err != nil || showAfter.Count != 1 {
		t.Fatalf("expected 1 table after DROP TABLE, got %+v err=%v", showAfter, err)
	}
}

func TestSQLSchemaAlterTxAndJoin(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatalf("OpenCatalog: %v", err)
	}
	defer cat.Close()

	// 1. Schema validation + ALTER TABLE
	if _, err := cat.Exec(`
		CREATE TABLE pkgs (pkg STRING, score FLOAT64) WITH (mode='mutable', layout='hybrid');
		CREATE TABLE advisories (pkg STRING, cve STRING) WITH (mode='mutable', layout='hybrid');
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.Exec(`INSERT INTO pkgs (key, pkg, score) VALUES ('p1', 'log4j', 'not-a-float')`); err == nil {
		t.Fatalf("expected schema type error for non-float score")
	}
	if _, err := cat.Exec(`ALTER TABLE pkgs ADD COLUMN eco STRING`); err != nil {
		t.Fatalf("ALTER TABLE: %v", err)
	}

	// 2. Transactions: ROLLBACK discards, COMMIT persists
	if _, err := cat.Exec(`
		BEGIN;
		INSERT INTO pkgs (key, pkg, score, eco) VALUES ('p_tmp', 'temp-pkg', 1.0, 'npm');
		ROLLBACK;
	`); err != nil {
		t.Fatalf("ROLLBACK tx: %v", err)
	}
	resAfterRollback, err := cat.Exec(`SELECT COUNT(*) AS cnt FROM pkgs`)
	if err != nil || resAfterRollback.Rows[0]["cnt"] != 0 {
		t.Fatalf("expected 0 rows after ROLLBACK, got %+v err=%v", resAfterRollback, err)
	}

	if _, err := cat.Exec(`
		BEGIN;
		INSERT INTO pkgs (key, pkg, score, eco) VALUES ('p1', 'log4j', 10.0, 'maven');
		INSERT INTO pkgs (key, pkg, score, eco) VALUES ('p2', 'zlib', 7.5, 'c');
		INSERT INTO advisories (key, pkg, cve) VALUES ('a1', 'log4j', 'CVE-2021-44228');
		COMMIT;
	`); err != nil {
		t.Fatalf("COMMIT tx: %v", err)
	}

	// 3. INNER JOIN & LEFT JOIN
	innerRes, err := cat.Exec(`SELECT p.pkg, a.cve FROM pkgs p INNER JOIN advisories a ON p.pkg = a.pkg`)
	if err != nil || innerRes.Count != 1 || innerRes.Rows[0]["a.cve"] != "CVE-2021-44228" {
		t.Fatalf("unexpected INNER JOIN result: %+v err=%v", innerRes, err)
	}
	leftRes, err := cat.Exec(`SELECT p.pkg, a.cve FROM pkgs p LEFT JOIN advisories a ON p.pkg = a.pkg`)
	if err != nil || leftRes.Count != 2 {
		t.Fatalf("expected 2 rows from LEFT JOIN, got %+v err=%v", leftRes, err)
	}
}

func TestLiveBackupAndRestore(t *testing.T) {
	srcDir := t.TempDir()
	cat, err := OpenCatalog(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.ExecAll(`
		CREATE TABLE findings (id UINT64, pkg STRING, payload BYTES) WITH (mode='mutable', layout='hybrid');
		CREATE TABLE audit (id UINT64, severity STRING, payload BYTES) WITH (mode='append_only', layout='columnar');
		INSERT INTO findings (key, pkg, payload) VALUES ('k1', 'openssl', 'CVE-2024-0001');
		INSERT INTO audit (key, severity, payload) VALUES ('e1', 'HIGH', 'audit event');
	`); err != nil {
		cat.Close()
		t.Fatal(err)
	}

	backupDir := filepath.Join(t.TempDir(), "snapshot-backup")
	if _, err := cat.Exec(`BACKUP TO '` + filepath.ToSlash(backupDir) + `'`); err != nil {
		cat.Close()
		t.Fatalf("BACKUP TO: %v", err)
	}
	_ = cat.Close()

	restored, err := OpenCatalog(backupDir)
	if err != nil {
		t.Fatalf("OpenCatalog restored backup: %v", err)
	}
	defer restored.Close()

	res1, err := restored.Exec(`SELECT pkg FROM findings WHERE pkg = 'openssl'`)
	if err != nil || res1.Count != 1 {
		t.Fatalf("expected 1 row in restored findings, got %+v err=%v", res1, err)
	}
	res2, err := restored.Exec(`VERIFY audit`)
	if err != nil || res2.Verified == nil || !*res2.Verified {
		t.Fatalf("expected VERIFY true on restored audit table, got %+v err=%v", res2, err)
	}
}
