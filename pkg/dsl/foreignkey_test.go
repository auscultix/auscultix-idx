package dsl

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func TestForeignKeys(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	ex := func(sql string, args ...any) *Result {
		t.Helper()
		r, err := cat.ExecParams(sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return r
	}
	count := func(table string) string {
		t.Helper()
		return fmt.Sprint(ex(`SELECT COUNT(*) AS n FROM ` + table).Rows[0]["n"])
	}
	ex(`CREATE TABLE projects (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, version TEXT)`)
	ex(`CREATE TABLE scans (id INTEGER PRIMARY KEY AUTOINCREMENT,
		project_id INTEGER NOT NULL REFERENCES projects(id) ON DELETE CASCADE, status TEXT)`)
	ex(`CREATE TABLE components (id INTEGER PRIMARY KEY AUTOINCREMENT, scan_id INTEGER REFERENCES scans(id) ON DELETE CASCADE, name TEXT)`)
	ex(`CREATE TABLE findings (id INTEGER PRIMARY KEY AUTOINCREMENT, scan_id INTEGER,
		component_id INTEGER, vuln TEXT,
		FOREIGN KEY (component_id) REFERENCES components ON DELETE CASCADE)`)
	ex(`CREATE TABLE receivers (id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER REFERENCES projects(id) ON DELETE SET NULL, name TEXT)`)
	ex(`CREATE TABLE locks (id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER REFERENCES projects(id), why TEXT)`)
	ex(`CREATE INDEX IF NOT EXISTS ix_scan_proj ON scans(project_id, id)`)
	ex(`CREATE UNIQUE INDEX IF NOT EXISTS ux_proj ON projects(name, version)`)
	ex(`CREATE UNIQUE INDEX IF NOT EXISTS ux_proj ON projects(name, version)`) // again: nothing

	for p := 1; p <= 3; p++ {
		ex(`INSERT INTO projects (name, version) VALUES (?, '1')`, fmt.Sprint("p", p))
		for s := 0; s < 2; s++ {
			sid := ex(`INSERT INTO scans (project_id, status) VALUES (?, 'done')`, p)
			_ = sid
		}
	}
	// scans 1..6: two per project; components and findings under each scan
	for s := 1; s <= 6; s++ {
		for k := 0; k < 3; k++ {
			ex(`INSERT INTO components (scan_id, name) VALUES (?, ?)`, s, fmt.Sprint("c", k))
		}
	}
	for c := 1; c <= 18; c++ {
		ex(`INSERT INTO findings (scan_id, component_id, vuln) VALUES (?, ?, 'CVE-1')`, (c-1)/3+1, c)
	}
	ex(`INSERT INTO receivers (project_id, name) VALUES (1, 'r1'), (2, 'r2')`)
	if _, err := cat.Exec(`INSERT INTO projects (name, version) VALUES ('p1', '1')`); err == nil || !strings.Contains(err.Error(), "UNIQUE") {
		t.Fatalf("composite unique index not enforced: %v", err)
	}
	ex(`INSERT INTO projects (name, version) VALUES ('p1', '2')`) // other version: fine

	// cascade over three levels, SET NULL on another table
	r := ex(`DELETE FROM projects WHERE id = 1`)
	if r.Affected != 1 || count("scans") != "4" || count("components") != "12" || count("findings") != "12" {
		t.Fatalf("cascade: affected %d scans %s components %s findings %s", r.Affected, count("scans"), count("components"), count("findings"))
	}
	if got := ex(`SELECT name, project_id FROM receivers ORDER BY id`).Rows; fmt.Sprint(got[0]["project_id"]) != "<nil>" || fmt.Sprint(got[1]["project_id"]) != "2" {
		t.Fatalf("set null: %v", got)
	}
	// NO ACTION: refused while a row points at it, and nothing below is touched
	ex(`INSERT INTO locks (project_id, why) VALUES (2, 'kept')`)
	if _, err := cat.Exec(`DELETE FROM projects WHERE id = 2`); err == nil || !strings.Contains(err.Error(), "FOREIGN KEY") {
		t.Fatalf("restrict: %v", err)
	}
	if count("projects") != "3" || count("scans") != "4" || count("components") != "12" {
		t.Fatalf("refused delete changed rows: projects %s scans %s components %s", count("projects"), count("scans"), count("components"))
	}
	// inside a transaction: rollback brings everything back
	sess := cat.NewTxState()
	run := func(sql string) error {
		_, err := cat.ExecAllCtxParamsTx(context.Background(), sql, nil, sess)
		return err
	}
	for _, sql := range []string{`BEGIN`, `DELETE FROM scans WHERE project_id = 3`} {
		if err := run(sql); err != nil {
			t.Fatal(sql, err)
		}
	}
	if err := run(`ROLLBACK`); err != nil {
		t.Fatal(err)
	}
	if count("scans") != "4" || count("components") != "12" || count("findings") != "12" {
		t.Fatalf("rollback: scans %s components %s findings %s", count("scans"), count("components"), count("findings"))
	}
	for _, sql := range []string{`BEGIN`, `DELETE FROM scans WHERE project_id = 3`, `COMMIT`} {
		if err := run(sql); err != nil {
			t.Fatal(sql, err)
		}
	}
	if count("scans") != "2" || count("components") != "6" || count("findings") != "6" {
		t.Fatalf("commit: scans %s components %s findings %s", count("scans"), count("components"), count("findings"))
	}
	// the declarations survive a reopen
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	if cat, err = OpenCatalog(dir); err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	ex(`DELETE FROM locks`)
	ex(`DELETE FROM projects WHERE id = 2`)
	if count("scans") != "0" || count("components") != "0" || count("findings") != "0" {
		t.Fatalf("after reopen: scans %s components %s findings %s", count("scans"), count("components"), count("findings"))
	}
	if _, err := cat.Exec(`INSERT INTO projects (name, version) VALUES ('p1', '2')`); err == nil {
		t.Fatal("unique index lost on reopen")
	}
	// a unique index over rows that already repeat is refused
	ex(`CREATE TABLE dup (a TEXT, b TEXT)`)
	ex(`INSERT INTO dup (a, b) VALUES ('x', 'y'), ('x', 'y')`)
	if _, err := cat.Exec(`CREATE UNIQUE INDEX ux_dup ON dup(a, b)`); err == nil {
		t.Fatal("unique index over duplicates accepted")
	}
	ex(`INSERT INTO dup (a, b) VALUES ('x', 'y')`) // still no constraint
	// bad declarations
	for _, bad := range []string{
		`CREATE TABLE b1 (x INTEGER REFERENCES projects(id) ON DELETE SET DEFAULT)`,
		`CREATE TABLE b2 (x INTEGER, FOREIGN KEY (y) REFERENCES projects)`,
		`CREATE TABLE b3 (x INTEGER REFERENCES projects(id) ON UPDATE CASCADE)`,
	} {
		if _, err := cat.Exec(bad); err == nil {
			t.Errorf("accepted: %s", bad)
		}
	}
}
