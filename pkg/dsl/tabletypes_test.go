package dsl

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func openCat(t *testing.T) (*Catalog, func(string, ...any) *Result) {
	t.Helper()
	cat, err := OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	return cat, func(sql string, args ...any) *Result {
		t.Helper()
		r, err := cat.ExecParams(sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return r
	}
}

func TestTableTypes(t *testing.T) {
	cat, exec := openCat(t)
	exec(`CREATE TABLE r (id INTEGER PRIMARY KEY, name STRING, note STRING) WITH (type='record')`)
	exec(`CREATE TABLE l (id INTEGER PRIMARY KEY, msg STRING) WITH (type='log')`)
	exec(`CREATE TABLE a (id INTEGER PRIMARY KEY, kind STRING, n INTEGER) WITH (type='analytics')`)
	exec(`CREATE TABLE s (id INTEGER PRIMARY KEY, title STRING, body STRING) WITH (type='search', fulltext='body')`)
	exec(`CREATE TABLE k (k STRING PRIMARY KEY, v STRING) WITH (type='kv')`)
	exec(`CREATE TABLE ts (t INTEGER, dev STRING, v REAL) WITH (type='timeseries', time='t')`)

	want := map[string][3]string{"r": {"record", "mutable", "hybrid"}, "l": {"log", "append_only", "row"}, "a": {"analytics", "mutable", "columnar"},
		"s": {"search", "mutable", "hybrid"}, "k": {"kv", "mutable", "row"}, "ts": {"timeseries", "append_only", "hybrid"}}
	for _, row := range exec(`SHOW TABLES`).Rows {
		w := want[row["table"].(string)]
		if row["type"] != w[0] || row["mode"] != w[1] || row["layout"] != w[2] {
			t.Fatalf("table %v: got %v/%v/%v want %v", row["table"], row["type"], row["mode"], row["layout"], w)
		}
	}

	// record: no full-text index, yet = / CONTAINS / LIKE still find rows (by scan)
	exec(`INSERT INTO r (name, note) VALUES ('alpha', 'first note'), ('beta', 'second note')`)
	if r := exec(`SELECT id FROM r WHERE name = 'beta'`); r.Count != 1 {
		t.Fatalf("record = : %+v", r)
	}
	if r := exec(`SELECT id FROM r WHERE note CONTAINS 'second'`); r.Count != 1 {
		t.Fatalf("record CONTAINS: %+v", r)
	}
	// log: append-only
	exec(`INSERT INTO l (msg) VALUES ('started')`)
	if _, err := cat.Exec(`UPDATE l SET msg = 'x'`); err == nil {
		t.Fatal("log table allowed UPDATE")
	}
	if _, err := cat.Exec(`DELETE FROM l`); err == nil {
		t.Fatal("log table allowed DELETE")
	}
	// analytics: aggregates
	for i := 0; i < 30; i++ {
		exec(`INSERT INTO a (kind, n) VALUES (?, ?)`, []string{"x", "y", "z"}[i%3], i)
	}
	if r := exec(`SELECT kind, SUM(n) AS s FROM a GROUP BY kind ORDER BY kind`); r.Count != 3 || fmt.Sprint(r.Rows[0]["s"]) != "135" {
		t.Fatalf("analytics group: %+v", r)
	}
	// search: only body is full-text indexed; title still matches by scan
	exec(`INSERT INTO s (title, body) VALUES ('Guide', 'serial port settings'), ('Notes', 'network socket timeout')`)
	if r := exec(`SELECT id FROM s WHERE body MATCH 'socket'`); r.Count != 1 {
		t.Fatalf("search MATCH: %+v", r)
	}
	if r := exec(`SELECT id FROM s WHERE title = 'Guide'`); r.Count != 1 {
		t.Fatalf("search title =: %+v", r)
	}
	// kv: upsert by key
	exec(`INSERT INTO k (k, v) VALUES ('a', '1')`)
	exec(`INSERT INTO k (k, v) VALUES ('a', '2') ON CONFLICT (k) DO UPDATE SET v = excluded.v`)
	if r := exec(`SELECT v FROM k WHERE k = 'a'`); r.Count != 1 || r.Rows[0]["v"] != "2" {
		t.Fatalf("kv upsert: %+v", r)
	}
	// timeseries: time is required and indexed
	if _, err := cat.Exec(`INSERT INTO ts (dev, v) VALUES ('d', 1)`); err == nil || !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("timeseries without time: %v", err)
	}
	for i := 0; i < 50; i++ {
		exec(`INSERT INTO ts (t, dev, v) VALUES (?, 'd', ?)`, 1000+i, i)
	}
	if r := exec(`SELECT v FROM ts WHERE t BETWEEN 1010 AND 1014`); r.Count != 5 {
		t.Fatalf("timeseries range: %+v", r)
	}

	for _, bad := range []string{
		`CREATE TABLE x1 (a STRING) WITH (type='nope')`,
		`CREATE TABLE x2 (a STRING, b STRING) WITH (type='kv')`,
		`CREATE TABLE x3 (a INTEGER) WITH (type='timeseries')`,
		`CREATE TABLE x4 (a INTEGER) WITH (type='timeseries', time='b')`,
		`CREATE TABLE x5 (a INTEGER) WITH (type='log', mode='mutable')`,
		`CREATE TABLE x6 (a STRING) WITH (type='search', fulltext='zz')`,
	} {
		if _, err := cat.Exec(bad); err == nil {
			t.Fatalf("accepted: %s", bad)
		}
	}
}

func TestDefaultsAndNotNull(t *testing.T) {
	cat, exec := openCat(t)
	exec(`CREATE TABLE p (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, data TEXT NOT NULL DEFAULT '{}',
		n INTEGER DEFAULT -1, ok INTEGER DEFAULT (1), at TEXT DEFAULT CURRENT_TIMESTAMP, note TEXT DEFAULT NULL)`)
	exec(`INSERT INTO p (name) VALUES ('a')`)
	r := exec(`SELECT * FROM p`)
	row := r.Rows[0]
	if row["data"] != "{}" || fmt.Sprint(row["n"]) != "-1" || fmt.Sprint(row["ok"]) != "1" || row["note"] != nil || len(fmt.Sprint(row["at"])) != 19 {
		t.Fatalf("defaults: %+v", row)
	}
	exec(`INSERT INTO p (name, n) VALUES ('b', NULL)`) // an explicit NULL is kept
	if r := exec(`SELECT n FROM p WHERE name = 'b'`); r.Rows[0]["n"] != nil {
		t.Fatalf("explicit NULL replaced: %+v", r)
	}
	for _, bad := range []string{`INSERT INTO p (data) VALUES ('x')`, `INSERT INTO p (name) VALUES (NULL)`, `UPDATE p SET name = NULL WHERE name = 'a'`} {
		if _, err := cat.Exec(bad); err == nil || !strings.Contains(err.Error(), "NOT NULL") {
			t.Fatalf("%s: %v", bad, err)
		}
	}
}

// Many goroutines write and read the same tables at once; every row written must be readable
// exactly once and indexed counts must stay consistent.
func TestConcurrentReadWrite(t *testing.T) {
	cat, exec := openCat(t)
	exec(`CREATE TABLE ev (id INTEGER PRIMARY KEY AUTOINCREMENT, w INTEGER, seq INTEGER, tag STRING) WITH (type='record')`)
	exec(`CREATE INDEX ix_w ON ev (w)`)
	exec(`CREATE TABLE lg (id INTEGER PRIMARY KEY AUTOINCREMENT, w INTEGER, seq INTEGER) WITH (type='log')`)
	const writers, each = 8, 150
	var wg sync.WaitGroup
	var errs atomic.Int32
	fail := func(err error) {
		if err != nil && errs.Add(1) == 1 {
			t.Error(err)
		}
	}
	stop := make(chan struct{})
	for r := 0; r < 4; r++ { // readers run until the writers are done
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				res, err := cat.ExecParams(`SELECT COUNT(*) AS n FROM ev WHERE w = ?`, r)
				fail(err)
				if err == nil && res.Count != 1 {
					fail(fmt.Errorf("count rows %d", res.Count))
				}
				_, err = cat.ExecParams(`SELECT id FROM ev WHERE w IN (1, 2) AND seq > ?`, 50)
				fail(err)
			}
		}(r)
	}
	var wwg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wwg.Add(1)
		go func(w int) {
			defer wwg.Done()
			for i := 0; i < each; i++ {
				_, err := cat.ExecParams(`INSERT INTO ev (w, seq, tag) VALUES (?, ?, 'x')`, w, i)
				fail(err)
				_, err = cat.ExecParams(`INSERT INTO lg (w, seq) VALUES (?, ?)`, w, i)
				fail(err)
				if i%10 == 0 {
					_, err = cat.ExecParams(`UPDATE ev SET tag = 'y' WHERE w = ? AND seq = ?`, w, i)
					fail(err)
				}
				if i%25 == 0 {
					_, err = cat.ExecAll(fmt.Sprintf(`BEGIN; INSERT INTO ev (w, seq, tag) VALUES (%d, %d, 'tx'); DELETE FROM ev WHERE w = %d AND seq = %d AND tag = 'tx'; COMMIT;`, w, 10000+i, w, 10000+i))
					fail(err)
				}
			}
		}(w)
	}
	wwg.Wait()
	close(stop)
	wg.Wait()
	if errs.Load() > 0 {
		return
	}
	for w := 0; w < writers; w++ {
		r := exec(`SELECT COUNT(*) AS n, COUNT(DISTINCT seq) AS d FROM ev WHERE w = ?`, w)
		if fmt.Sprint(r.Rows[0]["n"]) != fmt.Sprint(each) || fmt.Sprint(r.Rows[0]["d"]) != fmt.Sprint(each) {
			t.Fatalf("writer %d: %+v", w, r.Rows)
		}
		if r := exec(`SELECT COUNT(*) AS n FROM ev WHERE w = ? AND tag = 'y'`, w); fmt.Sprint(r.Rows[0]["n"]) != "15" {
			t.Fatalf("writer %d updates: %+v", w, r.Rows)
		}
	}
	if r := exec(`SELECT COUNT(*) AS n, COUNT(DISTINCT id) AS d FROM lg`); fmt.Sprint(r.Rows[0]["n"]) != fmt.Sprint(writers*each) || fmt.Sprint(r.Rows[0]["d"]) != fmt.Sprint(writers*each) {
		t.Fatalf("log rows: %+v", r.Rows)
	}
	if r := exec(`SELECT COUNT(DISTINCT id) AS d, COUNT(*) AS n FROM ev`); r.Rows[0]["d"] != r.Rows[0]["n"] {
		t.Fatalf("duplicate ids: %+v", r.Rows)
	}
}
