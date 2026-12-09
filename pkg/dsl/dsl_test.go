package dsl

import (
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
