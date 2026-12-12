package dsl

import (
	"encoding/base64"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

// General path: SQL the fast parser does not read, answered as SQLite would.

func gsqlCatalog(t *testing.T) *Catalog {
	t.Helper()
	cat, err := OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	mustExec(t, cat, `
		CREATE TABLE projects (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, archived INTEGER DEFAULT 0);
		CREATE TABLE scans (id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
			status TEXT DEFAULT 'queued', started_at TEXT DEFAULT '', n INTEGER DEFAULT 0);
		CREATE TABLE findings (id INTEGER PRIMARY KEY AUTOINCREMENT, scan_id INTEGER NOT NULL REFERENCES scans(id) ON DELETE CASCADE,
			comp TEXT, vuln TEXT, severity TEXT, cvss REAL);
		CREATE TABLE triage (project_id INTEGER, comp TEXT, vuln TEXT, state TEXT DEFAULT 'NOT_SET', since TEXT DEFAULT '',
			PRIMARY KEY (project_id, comp, vuln));
	`)
	mustExec(t, cat, `
		INSERT INTO projects (name) VALUES ('alpha'), ('Beta'), ('gamma');
		INSERT INTO scans (project_id, status, started_at, n) VALUES (1, 'done', '2026-01-01T10:00:00+09:00', 3), (1, 'done', '2026-01-05 00:00:00', 2), (2, 'done', '2026-02-01', 1), (2, 'running', '', 0);
		INSERT INTO findings (scan_id, comp, vuln, severity, cvss) VALUES
			(2, 'lib-a', 'V-1', 'High', 7.5), (2, 'lib-a', 'V-2', 'Low', 2.0), (2, 'lib-b', 'V-3', 'High', 8.1),
			(3, 'lib-c', 'V-4', 'Critical', 9.8), (1, 'lib-a', 'V-1', 'High', 7.5);
		INSERT INTO triage (project_id, comp, vuln, state, since) VALUES (1, 'lib-a', 'V-1', 'FIXED', '2026-01-02'), (1, 'lib-b', 'V-3', 'EXPLOITABLE', '');
	`)
	return cat
}

func mustExec(t *testing.T, cat *Catalog, sql string, args ...any) *Result {
	t.Helper()
	rs, err := cat.ExecAllCtxParams(nil, sql, args)
	if err != nil {
		t.Fatalf("%s\n-> %v", strings.TrimSpace(sql), err)
	}
	if len(rs) == 0 {
		return nil
	}
	return rs[len(rs)-1]
}

// rowsOf lists the result as rows of values in column order.
func rowsOf(t *testing.T, r *Result) [][]any {
	t.Helper()
	if r.Columns == nil {
		t.Fatalf("result has no column list: %+v", r)
	}
	out := [][]any{}
	for _, m := range r.Rows {
		row := make([]any, len(r.Columns))
		for i, c := range r.Columns {
			row[i] = m[c]
		}
		out = append(out, row)
	}
	return out
}

func expectRows(t *testing.T, cat *Catalog, sql string, args []any, cols []string, want [][]any) {
	t.Helper()
	r := mustExec(t, cat, sql, args...)
	if cols != nil && !reflect.DeepEqual(r.Columns, cols) {
		t.Fatalf("%s\ncolumns %v, want %v", sql, r.Columns, cols)
	}
	got := rowsOf(t, r)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s\ngot  %v\nwant %v", sql, got, want)
	}
}

func TestGeneralSelect(t *testing.T) {
	cat := gsqlCatalog(t)

	// alias.*, joined names without qualifiers, SQLite column order and types
	expectRows(t, cat, `SELECT s.*, p.name AS project_name FROM scans s JOIN projects p ON p.id=s.project_id WHERE s.id=?`, []any{3},
		[]string{"id", "project_id", "status", "started_at", "n", "project_name"},
		[][]any{{int64(3), int64(2), "done", "2026-02-01", int64(1), "Beta"}})

	// aggregates over CASE, COUNT(DISTINCT a || b), GROUP BY sorted by key, HAVING
	expectRows(t, cat, `SELECT f.comp, COUNT(*) n, SUM(CASE WHEN f.severity IN ('High','Critical') THEN 1 ELSE 0 END) hi,
			COUNT(DISTINCT f.comp || '|' || f.vuln) pairs, MAX(f.cvss) top
		FROM findings f GROUP BY f.comp HAVING COUNT(*) >= 1 ORDER BY 1`, nil,
		[]string{"comp", "n", "hi", "pairs", "top"},
		[][]any{{"lib-a", int64(3), int64(2), int64(2), 7.5}, {"lib-b", int64(1), int64(1), int64(1), 8.1}, {"lib-c", int64(1), int64(1), int64(1), 9.8}})

	// SUM over a comparison, an alias named like a keyword (over), date() with a modifier
	expectRows(t, cat, `SELECT SUM(started_at < ?) over, SUM(started_at >= ? AND started_at <= date(?, '+7 days')) soon FROM scans WHERE started_at != ''`,
		[]any{"2026-01-04", "2026-01-04", "2026-01-30"}, []string{"over", "soon"}, [][]any{{int64(1), int64(2)}})

	// correlated scalar subquery, julianday over time zones, NULLIF
	expectRows(t, cat, `SELECT f.id, (SELECT started_at FROM scans WHERE id=f.scan_id) st,
			(CASE WHEN t.state='FIXED' AND julianday((SELECT started_at FROM scans WHERE id=f.scan_id)) > julianday(COALESCE(NULLIF(t.since,''), '2000-01-01')) THEN 1 ELSE 0 END) recurred
		FROM findings f JOIN scans s ON s.id=f.scan_id LEFT JOIN triage t ON t.project_id=s.project_id AND t.comp=f.comp AND t.vuln=f.vuln
		WHERE f.vuln='V-1' ORDER BY f.id`, nil, []string{"id", "st", "recurred"},
		[][]any{{int64(1), "2026-01-05 00:00:00", int64(1)}, {int64(5), "2026-01-01T10:00:00+09:00", int64(0)}})

	// LEFT JOIN keeps unmatched rows; WHERE on the outer side after the join
	expectRows(t, cat, `SELECT p.name, COUNT(s.id) scans, SUM(s.status='done') done FROM projects p LEFT JOIN scans s ON s.project_id=p.id GROUP BY p.id ORDER BY scans DESC, p.name COLLATE NOCASE`, nil,
		[]string{"name", "scans", "done"}, [][]any{{"alpha", int64(2), int64(2)}, {"Beta", int64(2), int64(1)}, {"gamma", int64(0), nil}})
	expectRows(t, cat, `SELECT p.name FROM projects p LEFT JOIN scans s ON s.project_id=p.id WHERE s.id IS NULL`, nil, nil, [][]any{{"gamma"}})

	// join on a subquery (latest finished scan per project), bare column from the MAX() row
	expectRows(t, cat, `SELECT p.name, s.id FROM projects p JOIN scans s ON s.id = (SELECT id FROM scans WHERE project_id=p.id AND status='done' ORDER BY id DESC LIMIT 1) ORDER BY p.name`, nil,
		nil, [][]any{{"Beta", int64(3)}, {"alpha", int64(2)}})
	expectRows(t, cat, `SELECT comp, MAX(cvss) top, vuln FROM findings GROUP BY comp ORDER BY comp`, nil, nil,
		[][]any{{"lib-a", 7.5, "V-1"}, {"lib-b", 8.1, "V-3"}, {"lib-c", 9.8, "V-4"}})

	// EXISTS / NOT EXISTS, row value IN, COLLATE NOCASE, two-argument max()
	expectRows(t, cat, `SELECT name FROM projects p WHERE NOT EXISTS (SELECT 1 FROM scans WHERE project_id=p.id) ORDER BY name`, nil, nil, [][]any{{"gamma"}})
	expectRows(t, cat, `SELECT id FROM findings WHERE (comp, vuln) IN (SELECT comp, vuln FROM triage WHERE project_id=?) ORDER BY id`, []any{1}, nil,
		[][]any{{int64(1)}, {int64(3)}, {int64(5)}})
	expectRows(t, cat, `SELECT id FROM projects WHERE name=? COLLATE NOCASE`, []any{"BETA"}, nil, [][]any{{int64(2)}})
	expectRows(t, cat, `SELECT max(n, 2) m, min(n, 2) k, COALESCE(max(id),0) FROM scans GROUP BY id ORDER BY id LIMIT 2 OFFSET 1`, nil,
		[]string{"m", "k", "COALESCE(max(id),0)"}, [][]any{{int64(2), int64(2), int64(2)}, {int64(2), int64(1), int64(3)}})

	// integer division, NULL arithmetic, UNION ALL / UNION, GROUP_CONCAT
	expectRows(t, cat, `SELECT 7/2, 7/2.0, 1+NULL, 'a'||1, typeof(1.0)`, nil, nil, [][]any{{int64(3), 3.5, nil, "a1", "real"}})
	expectRows(t, cat, `SELECT comp FROM findings WHERE scan_id=2 UNION SELECT comp FROM findings WHERE scan_id=3 ORDER BY comp DESC`, nil, nil,
		[][]any{{"lib-c"}, {"lib-b"}, {"lib-a"}})
	expectRows(t, cat, `SELECT GROUP_CONCAT(DISTINCT severity) FROM findings WHERE scan_id=2`, nil, nil, [][]any{{"High,Low"}})

	// sqlite_master and PRAGMA table_info, as the app's migrations read them
	mustExec(t, cat, `ALTER TABLE projects ADD COLUMN note TEXT DEFAULT 'none'`)
	expectRows(t, cat, `SELECT note FROM projects WHERE id=1`, nil, nil, [][]any{{"none"}})
	r := mustExec(t, cat, `SELECT sql FROM sqlite_master WHERE type='table' AND name='projects'`)
	if sql, _ := r.Rows[0]["sql"].(string); !strings.Contains(sql, "archived INTEGER DEFAULT 0, note TEXT DEFAULT 'none')") {
		t.Fatalf("sqlite_master sql: %q", sql)
	}
	expectRows(t, cat, `SELECT 1 FROM sqlite_master WHERE name='sys_metrics'`, nil, nil, [][]any{})
	r = mustExec(t, cat, `PRAGMA table_info(projects)`)
	var names []string
	for _, row := range r.Rows {
		names = append(names, row["name"].(string))
	}
	if strings.Join(names, ",") != "id,name,archived,note" {
		t.Fatalf("table_info: %v", names)
	}
}

func TestGeneralWrites(t *testing.T) {
	cat := gsqlCatalog(t)

	// a child row must point at a parent that exists
	if _, err := cat.Exec(`INSERT INTO scans (project_id) VALUES (99)`); err == nil || !strings.Contains(err.Error(), "FOREIGN KEY") {
		t.Fatalf("insert with a missing parent: %v", err)
	}
	if _, err := cat.Exec(`UPDATE scans SET project_id=98 WHERE id=1`); err == nil || !strings.Contains(err.Error(), "FOREIGN KEY") {
		t.Fatalf("update to a missing parent: %v", err)
	}

	// INSERT ... SELECT with ON CONFLICT DO UPDATE SET expressions over the old row and excluded
	mustExec(t, cat, `INSERT INTO triage (project_id, comp, vuln, state, since)
		SELECT 1, comp, vuln, 'NOT_SET', '2026-01-01' FROM findings WHERE scan_id=2 AND 1
		ON CONFLICT(project_id, comp, vuln) DO UPDATE SET since=MIN(triage.since, excluded.since),
			state=CASE WHEN triage.state='NOT_SET' THEN excluded.state ELSE triage.state END`)
	expectRows(t, cat, `SELECT comp, vuln, state, since FROM triage ORDER BY comp, vuln`, nil, nil, [][]any{
		{"lib-a", "V-1", "FIXED", "2026-01-01"}, {"lib-a", "V-2", "NOT_SET", "2026-01-01"}, {"lib-b", "V-3", "EXPLOITABLE", ""}})

	// UPDATE with an expression and two-argument max(); WHERE with a correlated subquery
	r := mustExec(t, cat, `UPDATE scans SET n=n+?, started_at=max(started_at, ?) WHERE project_id=(SELECT id FROM projects WHERE name=?)`, 10, "2026-01-03", "alpha")
	if r.Affected != 2 {
		t.Fatalf("update affected %d", r.Affected)
	}
	expectRows(t, cat, `SELECT id, n, started_at FROM scans WHERE project_id=1 ORDER BY id`, nil, nil,
		[][]any{{int64(1), int64(13), "2026-01-03"}, {int64(2), int64(12), "2026-01-05 00:00:00"}})

	// row value IN on UPDATE, NOT EXISTS on DELETE
	mustExec(t, cat, `UPDATE triage SET state='SEEN' WHERE project_id=1 AND (comp, vuln) IN (SELECT comp, vuln FROM findings WHERE severity='Low')`)
	expectRows(t, cat, `SELECT state FROM triage WHERE vuln='V-2'`, nil, nil, [][]any{{"SEEN"}})
	r = mustExec(t, cat, `DELETE FROM projects WHERE NOT EXISTS (SELECT 1 FROM scans WHERE project_id=projects.id)`)
	if r.Affected != 1 {
		t.Fatalf("delete affected %d", r.Affected)
	}

	// inside a transaction the general path sees staged rows, and rollback undoes it
	mustExec(t, cat, `BEGIN;
		INSERT INTO projects (name) VALUES ('delta');
		INSERT INTO scans (project_id, status) SELECT id, 'queued' FROM projects WHERE name='delta';
		UPDATE scans SET n=n+1 WHERE project_id=(SELECT id FROM projects WHERE name='delta');
		ROLLBACK;`)
	expectRows(t, cat, `SELECT COUNT(*) FROM projects WHERE name='delta'`, nil, nil, [][]any{{int64(0)}})

	tx := cat.NewTxState()
	if _, err := cat.ExecAllCtxParamsTx(nil, `BEGIN;
		INSERT INTO projects (name) VALUES ('delta');
		INSERT INTO scans (project_id, status, n) SELECT id, 'queued', 5 FROM projects WHERE name='delta';
		UPDATE scans SET n=n*2 WHERE project_id=(SELECT id FROM projects WHERE name='delta');
		COMMIT;`, nil, tx); err != nil {
		t.Fatal(err)
	}
	expectRows(t, cat, `SELECT s.n FROM scans s JOIN projects p ON p.id=s.project_id WHERE p.name='delta'`, nil, nil, [][]any{{int64(10)}})

	// booleans bind as 1 / 0
	mustExec(t, cat, `UPDATE projects SET archived=? WHERE name=?`, true, "delta")
	expectRows(t, cat, `SELECT archived FROM projects WHERE name='delta'`, nil, nil, [][]any{{int64(1)}})
}

func TestGeneralDates(t *testing.T) {
	old := gNow
	gNow = func() time.Time { return time.Date(2026, 12, 12, 3, 4, 5, 0, time.UTC) }
	defer func() { gNow = old }()
	cat := gsqlCatalog(t)
	expectRows(t, cat, `SELECT date('now'), datetime('2026-01-31', '+1 month'), julianday('2000-01-01 12:00:00'),
		strftime('%Y-%m-%d %H:%M', '2026-03-04T05:06:07Z'), date('2026-01-01T01:00:00+09:00'), unixepoch('1970-01-02')`, nil, nil,
		[][]any{{"2026-12-12", "2026-03-03 00:00:00", 2451545.0, "2026-03-04 05:06", "2025-12-31", int64(86400)}})
}

func TestAlterColumns(t *testing.T) {
	cat := gsqlCatalog(t)
	mustExec(t, cat, `ALTER TABLE scans ADD COLUMN hits INTEGER DEFAULT 0`)
	// an added column comes back typed, on the fast path too
	expectRows(t, cat, `SELECT hits FROM scans WHERE id = 1`, nil, nil, [][]any{{int64(0)}})
	mustExec(t, cat, `UPDATE scans SET hits = 5 WHERE id = 1`)
	mustExec(t, cat, `ALTER TABLE scans DROP COLUMN hits`)
	r := mustExec(t, cat, `PRAGMA table_info(scans)`)
	for _, row := range r.Rows {
		if row["name"] == "hits" {
			t.Fatal("dropped column still in table_info")
		}
	}
	expectRows(t, cat, `SELECT * FROM scans WHERE id = 1`, nil, []string{"id", "project_id", "status", "started_at", "n"},
		[][]any{{int64(1), int64(1), "done", "2026-01-01T10:00:00+09:00", int64(3)}})
	r = mustExec(t, cat, `SELECT sql FROM sqlite_master WHERE name = 'scans'`)
	if sql := r.Rows[0]["sql"].(string); strings.Contains(sql, "hits") {
		t.Fatalf("sqlite_master still lists the column: %s", sql)
	}
	mustExec(t, cat, `ALTER TABLE scans ADD COLUMN hits INTEGER`) // added again: starts empty
	expectRows(t, cat, `SELECT hits FROM scans WHERE id = 1`, nil, nil, [][]any{{nil}})
	// a comment on the last column line: the added column must not end up inside it
	mustExec(t, cat, "CREATE TABLE notes (id INTEGER PRIMARY KEY,\n  body TEXT  -- free text, may be long\n)")
	mustExec(t, cat, `ALTER TABLE notes ADD COLUMN at TEXT DEFAULT ''`)
	r = mustExec(t, cat, `SELECT sql FROM sqlite_master WHERE name = 'notes'`)
	if sql := r.Rows[0]["sql"].(string); !strings.HasSuffix(sql, "long\n, at TEXT DEFAULT '')") {
		t.Fatalf("sqlite_master: %q", sql)
	}
	// after the last column, before table constraints, as SQLite writes it
	for _, c := range [][3]string{
		{"CREATE TABLE a (x INT, y TEXT, PRIMARY KEY (x, y))", "z TEXT", "CREATE TABLE a (x INT, y TEXT, z TEXT, PRIMARY KEY (x, y))"},
		{"CREATE TABLE a (x INT, -- note, (x)\n  UNIQUE (x))", "z TEXT", "CREATE TABLE a (x INT, z TEXT, -- note, (x)\n  UNIQUE (x))"},
		{"CREATE TABLE a (x TEXT DEFAULT 'a,b', y INT)", "z INT", "CREATE TABLE a (x TEXT DEFAULT 'a,b', y INT, z INT)"},
	} {
		if got := addColumnSQL(c[0], c[1]); got != c[2] {
			t.Fatalf("addColumnSQL(%q) = %q", c[0], got)
		}
	}
	for _, bad := range []string{`ALTER TABLE scans DROP COLUMN id`, `ALTER TABLE scans DROP COLUMN project_id`, `ALTER TABLE scans DROP COLUMN nope`} {
		if _, err := cat.Exec(bad); err == nil {
			t.Fatalf("%s: no error", bad)
		}
	}
}

func TestFastOrderLikeSQLite(t *testing.T) {
	cat := gsqlCatalog(t)
	mustExec(t, cat, `CREATE TABLE names (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, v INTEGER)`)
	mustExec(t, cat, `INSERT INTO names (name, v) VALUES ('beta', 10), ('Alpha', 9), (NULL, 2), ('alpha', 100), ('10', 1), ('9', NULL), ('Beta', 10)`)
	// text byte by byte: digits < upper case < lower case; NULL first; ties keep row order
	expectRows(t, cat, `SELECT id FROM names ORDER BY name`, nil, nil,
		[][]any{{int64(3)}, {int64(5)}, {int64(6)}, {int64(2)}, {int64(7)}, {int64(4)}, {int64(1)}})
	expectRows(t, cat, `SELECT id FROM names ORDER BY name COLLATE NOCASE`, nil, nil,
		[][]any{{int64(3)}, {int64(5)}, {int64(6)}, {int64(2)}, {int64(4)}, {int64(1)}, {int64(7)}})
	// numbers as numbers, NULL first, DESC
	expectRows(t, cat, `SELECT id FROM names ORDER BY v DESC, id`, nil, nil,
		[][]any{{int64(4)}, {int64(1)}, {int64(7)}, {int64(2)}, {int64(3)}, {int64(5)}, {int64(6)}})
}

func TestDeclaredKeyColumn(t *testing.T) {
	cat := gsqlCatalog(t)
	mustExec(t, cat, `CREATE TABLE seen (rid INTEGER NOT NULL, name TEXT NOT NULL, key TEXT NOT NULL, n INTEGER NOT NULL, PRIMARY KEY (rid, name, key)) WITHOUT ROWID`)
	mustExec(t, cat, `INSERT INTO seen(rid,name,key,n) VALUES (1,'a','k1',1),(1,'a','k2',5),(2,'b','',3)`)
	expectRows(t, cat, `SELECT key, n FROM seen WHERE key='k2'`, nil, nil, [][]any{{"k2", int64(5)}})
	expectRows(t, cat, `SELECT count(*) FROM seen WHERE key=''`, nil, nil, [][]any{{int64(1)}})
	mustExec(t, cat, `UPDATE seen SET n=n+1 WHERE rid=1 AND name='a' AND key='k1'`)
	mustExec(t, cat, `INSERT INTO seen(rid,name,key,n) VALUES (1,'a','k2',10) ON CONFLICT(rid,name,key) DO UPDATE SET n=n+excluded.n`)
	expectRows(t, cat, `SELECT key, n FROM seen ORDER BY key`, nil, nil, [][]any{{"", int64(3)}, {"k1", int64(2)}, {"k2", int64(15)}})
	if _, err := cat.Exec(`INSERT INTO seen(rid,name,key,n) VALUES (1,'a','k1',9)`); err == nil {
		t.Fatal("duplicate primary key accepted")
	}
	expectRows(t, cat, `SELECT key, sum(n) FROM seen GROUP BY key ORDER BY key`, nil, nil, [][]any{{"", int64(3)}, {"k1", int64(2)}, {"k2", int64(15)}})
}

func TestBlobText(t *testing.T) {
	cat := gsqlCatalog(t)
	mustExec(t, cat, `CREATE TABLE raw (id INTEGER PRIMARY KEY AUTOINCREMENT, kind INTEGER, data BLOB NOT NULL)`)
	b := BlobTextPrefix + base64.StdEncoding.EncodeToString([]byte{0, 1, 2, 0xff, 'x'})
	mustExec(t, cat, `INSERT INTO raw(kind, data) VALUES (0, ?), (0, ?), (1, 'abc')`, b, BlobTextPrefix)
	expectRows(t, cat, `SELECT id, length(data) n FROM raw ORDER BY id`, nil, nil, [][]any{{int64(1), int64(5)}, {int64(2), int64(0)}, {int64(3), int64(3)}})
	expectRows(t, cat, `SELECT count(*) n, COALESCE(sum(length(data)),0) b FROM raw WHERE kind=0`, nil, nil, [][]any{{int64(2), int64(5)}})
	expectRows(t, cat, `SELECT typeof(data) FROM raw ORDER BY id`, nil, nil, [][]any{{"blob"}, {"blob"}, {"text"}})
}

func TestScalarItemTypes(t *testing.T) {
	cat := gsqlCatalog(t)
	mustExec(t, cat, `CREATE TABLE raw (id INTEGER PRIMARY KEY AUTOINCREMENT, kind INTEGER, data BLOB NOT NULL)`)
	mustExec(t, cat, `INSERT INTO raw(kind, data) VALUES (0, 'abcd'), (1, 'xy')`)
	expectRows(t, cat, `SELECT id, kind, length(data) n FROM raw WHERE id<=? ORDER BY id`, []any{int64(9)}, []string{"id", "kind", "n"},
		[][]any{{int64(1), int64(0), int64(4)}, {int64(2), int64(1), int64(2)}})
}

func TestSequence(t *testing.T) {
	cat := gsqlCatalog(t)
	mustExec(t, cat, `CREATE TABLE raw (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)`)
	mustExec(t, cat, `CREATE TABLE plain (id INTEGER PRIMARY KEY, v TEXT)`)
	expectRows(t, cat, `SELECT name, seq FROM sqlite_sequence WHERE name IN ('raw', 'plain')`, nil, nil, nil)
	mustExec(t, cat, `INSERT INTO raw(v) VALUES ('a'), ('b')`)
	expectRows(t, cat, `SELECT name, seq FROM sqlite_sequence WHERE name IN ('raw', 'plain')`, nil, nil, [][]any{{"raw", int64(2)}})
	// a copy from SQLite carries the last number handed out, above the rows that are left
	mustExec(t, cat, `INSERT INTO sqlite_sequence(name, seq) VALUES ('raw', 100)`)
	mustExec(t, cat, `INSERT INTO raw(v) VALUES ('c')`)
	expectRows(t, cat, `SELECT max(id) FROM raw`, nil, nil, [][]any{{int64(101)}})
	mustExec(t, cat, `UPDATE sqlite_sequence SET seq = ? WHERE name = ?`, int64(500), "raw")
	mustExec(t, cat, `UPDATE sqlite_sequence SET seq = 7 WHERE name = 'raw'`) // never lowers
	mustExec(t, cat, `INSERT INTO raw(v) VALUES ('d')`)
	expectRows(t, cat, `SELECT id FROM raw WHERE v='d'`, nil, nil, [][]any{{int64(501)}})
	expectRows(t, cat, `SELECT seq FROM sqlite_sequence WHERE name='raw'`, nil, nil, [][]any{{int64(501)}})
}

func TestStreamTable(t *testing.T) {
	cat := gsqlCatalog(t)
	mustExec(t, cat, `CREATE TABLE raw (id INTEGER PRIMARY KEY AUTOINCREMENT, rid INTEGER NOT NULL, data BLOB NOT NULL) WITH (type=stream)`)
	mustExec(t, cat, `CREATE INDEX ix_raw ON raw(rid, id)`)
	mustExec(t, cat, `INSERT INTO raw(rid, data) VALUES (1,'a'),(2,'b'),(1,'c'),(2,'d'),(1,'e')`)
	mustExec(t, cat, `DELETE FROM raw WHERE rid=? AND id<=?`, int64(1), int64(3))
	expectRows(t, cat, `SELECT id, data FROM raw ORDER BY id`, nil, nil, [][]any{{int64(2), "b"}, {int64(4), "d"}, {int64(5), "e"}})
	expectRows(t, cat, `SELECT count(*) FROM raw WHERE rid=1`, nil, nil, [][]any{{int64(1)}})
	if _, err := cat.Exec(`UPDATE raw SET data='x' WHERE id=2`); err == nil {
		t.Fatal("UPDATE accepted on a stream table")
	}
	mustExec(t, cat, `INSERT INTO raw(rid, data) VALUES (3,'f')`)
	expectRows(t, cat, `SELECT max(id) FROM raw`, nil, nil, [][]any{{int64(6)}})
	mustExec(t, cat, `CREATE TABLE audit (id INTEGER PRIMARY KEY AUTOINCREMENT, msg TEXT) WITH (type=log)`)
	mustExec(t, cat, `INSERT INTO audit(msg) VALUES ('x')`)
	if _, err := cat.Exec(`DELETE FROM audit`); err == nil {
		t.Fatal("DELETE accepted on a log table")
	}
}

func TestInsertWithoutColumns(t *testing.T) {
	cat := gsqlCatalog(t)
	mustExec(t, cat, `CREATE TABLE v (id TEXT PRIMARY KEY, s TEXT NOT NULL DEFAULT '', c REAL)`)
	mustExec(t, cat, `CREATE TABLE seen (r INTEGER NOT NULL, b TEXT NOT NULL, n INTEGER NOT NULL, PRIMARY KEY (r, b)) WITHOUT ROWID`)
	mustExec(t, cat, `INSERT INTO v VALUES ('a','x',1.5),('b','y',2)`)
	mustExec(t, cat, `INSERT INTO seen VALUES (1,'b',3)`)
	expectRows(t, cat, `SELECT id, s, c FROM v ORDER BY id`, nil, nil, [][]any{{"a", "x", 1.5}, {"b", "y", 2.0}})
	expectRows(t, cat, `SELECT r, b, n FROM seen`, nil, nil, [][]any{{int64(1), "b", int64(3)}})
	if _, err := cat.Exec(`INSERT INTO v VALUES ('c','z')`); err == nil {
		t.Fatal("too few values accepted")
	}
}
