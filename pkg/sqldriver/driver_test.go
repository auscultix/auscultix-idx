package sqldriver

import (
	"database/sql"
	"fmt"
	"io/fs"
	"path/filepath"
	"testing"
	"time"

	"auscultix-idx/pkg/dsl"
)

func files(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			fi, _ := d.Info()
			out[p] = fi.ModTime().String() + "/" + string(rune(fi.Size()))
		}
		return nil
	})
	return out
}

func TestReadOnlyDriver(t *testing.T) {
	dir := t.TempDir()
	cat, err := dsl.OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`CREATE TABLE vulnerability (id TEXT PRIMARY KEY, summary TEXT NOT NULL DEFAULT '', cvss REAL NOT NULL DEFAULT 0)`,
		`CREATE TABLE affected_package (id INTEGER PRIMARY KEY AUTOINCREMENT, vuln_id TEXT NOT NULL, ecosystem TEXT NOT NULL, name TEXT NOT NULL, events_json TEXT NOT NULL)`,
		`CREATE TABLE kev (cve_id TEXT PRIMARY KEY)`,
		`CREATE INDEX idx_aff_pkg ON affected_package(ecosystem, name)`,
		`INSERT INTO vulnerability VALUES ('CVE-1','one',9.8),('CVE-2','two',5)`,
		`INSERT INTO affected_package(vuln_id,ecosystem,name,events_json) VALUES ('CVE-1','npm','a','[1]'),('CVE-2','npm','a','[2]'),('CVE-2','pypi','b','[3]')`,
		`INSERT INTO kev VALUES ('CVE-1')`,
	} {
		if _, err := cat.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	before := files(t, dir)
	time.Sleep(20 * time.Millisecond)

	a, err := sql.Open("idx", dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := sql.Open("idx", dir) // a second reader at the same time (another process alike)
	if err != nil {
		t.Fatal(err)
	}
	q := `SELECT v.id, v.summary, v.cvss, ap.events_json, CASE WHEN k.cve_id IS NOT NULL THEN 1 ELSE 0 END
		FROM affected_package ap JOIN vulnerability v ON v.id = ap.vuln_id LEFT JOIN kev k ON k.cve_id = v.id
		WHERE ap.ecosystem = ? AND ap.name = ? ORDER BY v.id`
	for _, d := range []*sql.DB{a, b} {
		rows, err := d.Query(q, "npm", "a")
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for rows.Next() {
			var id, sum, ev string
			var cvss float64
			var kev int
			if err := rows.Scan(&id, &sum, &cvss, &ev, &kev); err != nil {
				t.Fatal(err)
			}
			got = append(got, id+"|"+sum+"|"+ev+"|"+string(rune('0'+kev)))
			if id == "CVE-2" && cvss != 5 {
				t.Fatalf("cvss %v", cvss)
			}
		}
		rows.Close()
		if len(got) != 2 || got[0] != "CVE-1|one|[1]|1" || got[1] != "CVE-2|two|[2]|0" {
			t.Fatalf("rows %v", got)
		}
	}
	var n int64
	if err := a.QueryRow(`SELECT count(*) FROM affected_package`).Scan(&n); err != nil || n != 3 {
		t.Fatalf("count %d %v", n, err)
	}
	var none string
	if err := a.QueryRow(`SELECT id FROM vulnerability WHERE id = ?`, "CVE-9").Scan(&none); err != sql.ErrNoRows {
		t.Fatalf("missing row: %v", err)
	}
	if _, err := a.Exec(`INSERT INTO kev VALUES ('CVE-2')`); err == nil {
		t.Fatal("write accepted")
	}
	_ = a.Close()
	_ = b.Close()
	after := files(t, dir)
	if len(before) != len(after) {
		t.Fatalf("files changed: %d -> %d", len(before), len(after))
	}
	for p, v := range before {
		if after[p] != v {
			t.Fatalf("file changed: %s", p)
		}
	}
}

// A program builds a catalog through the writable mode, with the statements a builder uses,
// and it reads back through the read-only mode.
func TestWritableDriver(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cat")
	w, err := sql.Open("idx", dir+"?mode=rw")
	if err != nil {
		t.Fatal(err)
	}
	w.SetMaxOpenConns(1)
	if _, err := w.Exec(`
CREATE TABLE IF NOT EXISTS v (id TEXT PRIMARY KEY, sev TEXT NOT NULL DEFAULT 'LOW', score REAL NOT NULL DEFAULT 0, src TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS ap (id INTEGER PRIMARY KEY AUTOINCREMENT, vuln_id TEXT NOT NULL, name TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS ix_ap ON ap(name);`); err != nil {
		t.Fatal(err)
	}
	tx, err := w.Begin()
	if err != nil {
		t.Fatal(err)
	}
	ins, _ := tx.Prepare(`INSERT OR IGNORE INTO v (id, sev, score, src) VALUES (?, ?, ?, ?)`)
	ap, _ := tx.Prepare(`INSERT INTO ap (vuln_id, name) VALUES (?, ?)`)
	for _, r := range [][]any{{"C1", "HIGH", 7.5, "osv"}, {"C1", "LOW", 1.0, "osv"}, {"C2", "LOW", 0.0, "osv"}} {
		if _, err := ins.Exec(r...); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ap.Exec("C1", "a"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	up := `INSERT INTO v (id, sev, score, src) VALUES (?, ?, ?, 'nvd')
		ON CONFLICT(id) DO UPDATE SET sev = CASE WHEN excluded.score > 0 THEN excluded.sev ELSE v.sev END,
		score = CASE WHEN excluded.score > 0 THEN excluded.score ELSE v.score END`
	if _, err := w.Exec(up, "C2", "CRITICAL", 9.8); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Exec(up, "C1", "MEDIUM", 0.0); err != nil {
		t.Fatal(err)
	}
	tx, _ = w.Begin()
	if _, err := tx.Exec(`INSERT INTO ap (vuln_id, name) VALUES ('C9', 'gone')`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Exec(`INSERT OR REPLACE INTO v (id, sev, score, src) VALUES ('C3', 'LOW', 2, 'kev')`); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := sql.Open("idx", dir)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	rows, err := r.Query(`SELECT id, sev, score FROM v ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var id, sev string
		var sc float64
		if err := rows.Scan(&id, &sev, &sc); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%s %s %g", id, sev, sc))
	}
	rows.Close()
	want := []string{"C1 HIGH 7.5", "C2 CRITICAL 9.8", "C3 LOW 2"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	var n int
	if err := r.QueryRow(`SELECT count(*) FROM ap`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("ap rows %d %v (rolled back row kept?)", n, err)
	}
}
