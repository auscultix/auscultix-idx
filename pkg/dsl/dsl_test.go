package dsl

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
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

	res, err := Exec(mt, `SELECT key, payload FROM sbom WHERE severity = 'CRITICAL' AND payload CONTAINS 'cve-2021-44228'`)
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

func TestMigrationP0FixesAndFeatures(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	// P0-3 & P0-4: AUTOINCREMENT + UNIQUE + Composite PK + P0-7 CREATE INDEX
	if _, err := cat.ExecAll(`
		CREATE TABLE projects (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name STRING NOT NULL,
			version STRING NOT NULL,
			path STRING,
			sev STRING,
			state STRING,
			UNIQUE (name, version)
		) WITH (mode='mutable', layout='hybrid');

		CREATE TABLE sast_triage (
			project_id INT64,
			fingerprint STRING,
			status STRING,
			PRIMARY KEY (project_id, fingerprint)
		) WITH (mode='mutable', layout='row');

		CREATE INDEX idx_proj_sev ON projects (sev);
	`); err != nil {
		t.Fatalf("DDL setup: %v", err)
	}

	// X-3 & P0-2: Bind parameters (?) + Windows backslash preservation + LastInsertID
	r1, err := cat.ExecParams(
		`INSERT INTO projects (name, version, path, sev, state) VALUES (?, ?, ?, ?, ?)`,
		"pacs", "1.0", `C:\Users\admin\src\net\a.c`, "High", "",
	)
	if err != nil || r1.LastInsertID != 1 {
		t.Fatalf("insert 1: lastID=%d err=%v", r1.LastInsertID, err)
	}
	r2, err := cat.ExecParams(
		`INSERT INTO projects (name, version, path, sev, state) VALUES ($1, $2, $3, $4, $5)`,
		"ris", "2.0", `src/net/b.c`, "high", nil,
	)
	if err != nil || r2.LastInsertID != 2 {
		t.Fatalf("insert 2: lastID=%d err=%v", r2.LastInsertID, err)
	}

	// X-1: id != doc_id (WHERE id >= 2 returns ONLY id=2, not id=1)
	resID, err := cat.Exec(`SELECT * FROM projects WHERE id >= 2`)
	if err != nil || resID.Count != 1 {
		t.Fatalf("X-1 failed: expected 1 row for id >= 2, got %+v err=%v", resID, err)
	}
	// X-7: SELECT * returns flat typed columns
	if resID.Rows[0]["id"] != int64(2) || resID.Rows[0]["name"] != "ris" {
		t.Fatalf("X-7 failed: expected flat typed id=int64(2), got %+v", resID.Rows[0])
	}

	// X-3: Windows backslash preserved
	resPath, err := cat.ExecParams(`SELECT path FROM projects WHERE path = ?`, `C:\Users\admin\src\net\a.c`)
	if err != nil || resPath.Count != 1 || resPath.Rows[0]["path"] != `C:\Users\admin\src\net\a.c` {
		t.Fatalf("X-3/X-4 path lookup failed: %+v err=%v", resPath, err)
	}

	// X-4 & P0-6 & P0-7: Case-sensitive = on indexed column, empty string vs NULL
	resHigh, err := cat.Exec(`SELECT id FROM projects WHERE sev = 'High'`)
	if err != nil || resHigh.Count != 1 || resHigh.Rows[0]["id"] != int64(1) {
		t.Fatalf("X-4 case-sensitive = failed: %+v err=%v", resHigh, err)
	}
	resEmpty, err := cat.Exec(`SELECT id FROM projects WHERE state = ''`)
	if err != nil || resEmpty.Count != 1 || resEmpty.Rows[0]["id"] != int64(1) {
		t.Fatalf("X-4 empty string = failed: %+v err=%v", resEmpty, err)
	}
	resNull, err := cat.Exec(`SELECT id FROM projects WHERE state IS NULL`)
	if err != nil || resNull.Count != 1 || resNull.Rows[0]["id"] != int64(2) {
		t.Fatalf("P0-6 IS NULL failed: %+v err=%v", resNull, err)
	}

	// X-2: UPDATE preserves user id
	if _, err := cat.Exec(`UPDATE projects SET version = '1.1' WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE: %v", err)
	}
	resAfterUpd, err := cat.Exec(`SELECT id, version FROM projects WHERE id = 1`)
	if err != nil || resAfterUpd.Count != 1 || resAfterUpd.Rows[0]["version"] != "1.1" {
		t.Fatalf("X-2 UPDATE id failed: %+v err=%v", resAfterUpd, err)
	}

	// X-6: Unsupported syntax/function returns error
	if _, err := cat.Exec(`SELECT UNKNOWN_FUNC(version) FROM projects`); err == nil {
		t.Fatalf("X-6 failed: expected error on unsupported UNKNOWN_FUNC function")
	}

	// P0-4: Composite PK + INSERT OR IGNORE + ON CONFLICT DO UPDATE
	if _, err := cat.Exec(`INSERT INTO sast_triage (project_id, fingerprint, status) VALUES (1, 'fp-abc', 'OPEN')`); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.Exec(`INSERT INTO sast_triage (project_id, fingerprint, status) VALUES (1, 'fp-abc', 'DUP')`); err == nil {
		t.Fatalf("expected composite PK violation error")
	}
	if _, err := cat.Exec(`INSERT OR IGNORE INTO sast_triage (project_id, fingerprint, status) VALUES (1, 'fp-abc', 'DUP')`); err != nil {
		t.Fatalf("INSERT OR IGNORE: %v", err)
	}
	if _, err := cat.Exec(`INSERT INTO sast_triage (project_id, fingerprint, status) VALUES (1, 'fp-abc', 'OPEN') ON CONFLICT (project_id, fingerprint) DO UPDATE SET status = 'FIXED'`); err != nil {
		t.Fatalf("ON CONFLICT DO UPDATE: %v", err)
	}
	resTriage, err := cat.Exec(`SELECT status FROM sast_triage WHERE fingerprint = 'fp-abc'`)
	if err != nil || resTriage.Count != 1 || resTriage.Rows[0]["status"] != "FIXED" {
		t.Fatalf("expected status=FIXED after ON CONFLICT, got %+v err=%v", resTriage, err)
	}

	// X-5 & P0-5: Atomic transaction rollback on second statement failure
	if _, err := cat.ExecAll(`
		BEGIN;
		INSERT INTO projects (name, version, path, sev, state) VALUES ('tx-ok', '1.0', 'x', 'Low', '');
		INSERT INTO projects (name, version, path, sev, state) VALUES ('tx-ok', '1.0', 'x', 'Low', '');
		COMMIT;
	`); err == nil {
		t.Fatalf("expected second duplicate INSERT in TX to fail")
	}
	resTxCheck, err := cat.Exec(`SELECT id FROM projects WHERE name = 'tx-ok'`)
	if err != nil || resTxCheck.Count != 0 {
		t.Fatalf("X-5/P0-5 failed: expected first INSERT to be rolled back atomically, got %+v err=%v", resTxCheck, err)
	}

	// Y-1: SELECT without LIMIT returns > 1000 rows (no silent 1000-row cap)
	if _, err := cat.Exec(`CREATE TABLE big_rows (n INT64) WITH (mode='mutable', layout='row')`); err != nil {
		t.Fatal(err)
	}
	var vals []string
	for i := 1; i <= 1205; i++ {
		vals = append(vals, fmt.Sprintf("(%d)", i))
	}
	if _, err := cat.Exec(`INSERT INTO big_rows (n) VALUES ` + strings.Join(vals, ",")); err != nil {
		t.Fatal(err)
	}
	resAll, err := cat.Exec(`SELECT n FROM big_rows ORDER BY n ASC`)
	if err != nil || resAll.Count != 1205 {
		t.Fatalf("Y-1 failed: expected 1205 rows without LIMIT, got %d (err=%v)", resAll.Count, err)
	}

	// Y-2 & Y-3: ON CONFLICT DO UPDATE SET col = excluded.col WHERE ...
	if _, err := cat.Exec(`
		INSERT INTO sast_triage (project_id, fingerprint, status)
		VALUES (1, 'fp-abc', 'IGNORED')
		ON CONFLICT (project_id, fingerprint) DO UPDATE SET status = excluded.status WHERE status = 'OPEN'
	`); err != nil {
		t.Fatalf("Y-3 skipped update failed: %v", err)
	}
	// Since status is currently 'FIXED' (not 'OPEN'), WHERE status = 'OPEN' must NOT overwrite it
	resNotOverwritten, err := cat.Exec(`SELECT status FROM sast_triage WHERE fingerprint = 'fp-abc'`)
	if err != nil || resNotOverwritten.Rows[0]["status"] != "FIXED" {
		t.Fatalf("Y-3 failed: expected status to remain FIXED, got %+v", resNotOverwritten)
	}
	// Now match WHERE status = 'FIXED' and copy excluded.status
	if _, err := cat.Exec(`
		INSERT INTO sast_triage (project_id, fingerprint, status)
		VALUES (1, 'fp-abc', 'VERIFIED')
		ON CONFLICT (project_id, fingerprint) DO UPDATE SET status = excluded.status WHERE status = 'FIXED'
	`); err != nil {
		t.Fatalf("Y-2 excluded.status failed: %v", err)
	}
	resUpdatedExcl, err := cat.Exec(`SELECT status FROM sast_triage WHERE fingerprint = 'fp-abc'`)
	if err != nil || resUpdatedExcl.Rows[0]["status"] != "VERIFIED" {
		t.Fatalf("Y-2 failed: expected status=VERIFIED from excluded.status, got %+v", resUpdatedExcl)
	}
}

func TestP1MigrationFeatures(t *testing.T) {
	cat, err := OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	_, err = cat.Exec(`
		CREATE TABLE projects (id INTEGER PRIMARY KEY AUTOINCREMENT, name STRING, version STRING, hits INTEGER);
		CREATE TABLE sast_findings (id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER, fingerprint STRING, sev STRING);
		CREATE TABLE sast_triage (project_id INTEGER, fingerprint STRING, status STRING, PRIMARY KEY (project_id, fingerprint));
		INSERT INTO projects (name, version, hits) VALUES ('beta', NULL, 1), ('Alpha', '2.0', 5);
		INSERT INTO sast_findings (project_id, fingerprint, sev) VALUES (1, 'fp1', 'HIGH'), (1, 'fp2', 'LOW');
		INSERT INTO sast_triage (project_id, fingerprint, status) VALUES (1, 'fp1', 'CONFIRMED'), (2, 'fp1', 'IGNORED');
	`)
	if err != nil {
		t.Fatal(err)
	}

	// P1-1: COALESCE, CASE WHEN, LOWER, SUBSTR, ||, arithmetic + P1-5: COLLATE NOCASE
	resExpr, err := cat.Exec(`
		SELECT
			LOWER(name) AS lname,
			COALESCE(version, 'none') AS ver,
			SUBSTR(name, 1, 3) AS prefix,
			name || '@' || COALESCE(version, '0') AS label,
			CASE WHEN hits >= 5 THEN 'hot' ELSE 'cold' END AS tier
		FROM projects
		ORDER BY name COLLATE NOCASE ASC
	`)
	if err != nil || resExpr.Count != 2 {
		t.Fatalf("P1-1/P1-5 scalar & COLLATE NOCASE failed: %+v err=%v", resExpr, err)
	}
	if resExpr.Rows[0]["lname"] != "alpha" || resExpr.Rows[0]["tier"] != "hot" {
		t.Fatalf("unexpected row 0: %+v", resExpr.Rows[0])
	}
	if resExpr.Rows[1]["ver"] != "none" || resExpr.Rows[1]["prefix"] != "bet" || resExpr.Rows[1]["label"] != "beta@0" || resExpr.Rows[1]["tier"] != "cold" {
		t.Fatalf("unexpected row 1: %+v", resExpr.Rows[1])
	}

	// P1-4: UPDATE ... SET col = expr
	if _, err := cat.Exec(`UPDATE projects SET hits = hits + 1 WHERE id = 1`); err != nil {
		t.Fatalf("P1-4 UPDATE expr failed: %v", err)
	}
	resHits, err := cat.Exec(`SELECT hits FROM projects WHERE id = 1`)
	if err != nil || fmt.Sprint(resHits.Rows[0]["hits"]) != "2" {
		t.Fatalf("P1-4 expected hits=2, got %+v err=%v", resHits, err)
	}

	// P1-2: LEFT JOIN with multi-condition ON (t.project_id = ? AND t.fingerprint = f.fingerprint)
	resJoin, err := cat.ExecParams(
		`SELECT f.fingerprint, COALESCE(t.status, 'UNREVIEWED') AS status
		 FROM sast_findings f
		 LEFT JOIN sast_triage t ON t.project_id = ? AND t.fingerprint = f.fingerprint
		 WHERE f.project_id = ?
		 ORDER BY f.fingerprint ASC`,
		1, 1,
	)
	if err != nil || resJoin.Count != 2 {
		t.Fatalf("P1-2 multi-cond LEFT JOIN failed: %+v err=%v", resJoin, err)
	}
	if resJoin.Rows[0]["status"] != "CONFIRMED" || resJoin.Rows[1]["status"] != "UNREVIEWED" {
		t.Fatalf("P1-2 unexpected join statuses: %+v", resJoin.Rows)
	}

	// P1-3: IN (SELECT ...) subquery
	resSub, err := cat.Exec(`SELECT name FROM projects WHERE id IN (SELECT project_id FROM sast_triage WHERE status = 'IGNORED')`)
	if err != nil || resSub.Count != 1 || resSub.Rows[0]["name"] != "Alpha" {
		t.Fatalf("P1-3 subquery failed: %+v err=%v", resSub, err)
	}

	// P1-5: COUNT(DISTINCT status)
	resDist, err := cat.Exec(`SELECT COUNT(DISTINCT status) AS cnt FROM sast_triage`)
	if err != nil || fmt.Sprint(resDist.Rows[0]["cnt"]) != "2" {
		t.Fatalf("P1-5 COUNT(DISTINCT) failed: %+v err=%v", resDist, err)
	}

	// JOIN pre-filter index pushdown on both left WHERE and right ON
	if _, err := cat.Exec(`
		CREATE INDEX idx_find_proj ON sast_findings (project_id);
		CREATE INDEX idx_triage_proj ON sast_triage (project_id);
	`); err != nil {
		t.Fatalf("create join indexes: %v", err)
	}
	var findVals []string
	for p := 10; p < 60; p++ {
		for k := 0; k < 20; k++ {
			findVals = append(findVals, fmt.Sprintf("(%d, 'fp-%d-%d', 'LOW')", p, p, k))
		}
	}
	if _, err := cat.Exec(`INSERT INTO sast_findings (project_id, fingerprint, sev) VALUES ` + strings.Join(findVals, ",")); err != nil {
		t.Fatalf("bulk insert findings: %v", err)
	}
	if _, err := cat.Exec(`INSERT INTO sast_triage (project_id, fingerprint, status) VALUES (42, 'fp-42-3', 'FIXED'), (99, 'fp-42-3', 'OPEN')`); err != nil {
		t.Fatalf("insert triage: %v", err)
	}
	resPush, err := cat.ExecParams(
		`SELECT f.fingerprint, COALESCE(t.status, 'NEW') AS status
		 FROM sast_findings f
		 LEFT JOIN sast_triage t ON t.project_id = ? AND t.fingerprint = f.fingerprint
		 WHERE f.project_id = ?
		 ORDER BY f.fingerprint ASC`,
		42, 42,
	)
	if err != nil || resPush.Count != 20 {
		t.Fatalf("JOIN pushdown failed: count=%d err=%v", resPush.Count, err)
	}
	foundFixed := false
	for _, r := range resPush.Rows {
		if r["f.fingerprint"] == "fp-42-3" {
			if r["status"] != "FIXED" {
				t.Fatalf("expected fp-42-3 status=FIXED, got %v", r["status"])
			}
			foundFixed = true
		} else if r["status"] != "NEW" {
			t.Fatalf("expected non-triaged fp status=NEW, got %+v", r)
		}
	}
	if !foundFixed {
		t.Fatalf("missing fp-42-3 in JOIN pushdown result")
	}
}
