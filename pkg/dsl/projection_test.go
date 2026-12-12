package dsl

import (
	"fmt"
	"testing"

	"auscultix-idx/pkg/columnar"
)

// Indexed SELECTs and JOINs read only the needed columns' pages on hybrid tables; the results
// must equal those of row-only tables, which read whole rows.
func TestColumnProjectionMatchesRows(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	exec := func(sql string, args ...any) *Result {
		t.Helper()
		r, err := cat.ExecParams(sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return r
	}
	for _, l := range []string{"hybrid", "row"} {
		exec(fmt.Sprintf(`CREATE TABLE p_%s (id INTEGER PRIMARY KEY AUTOINCREMENT, name STRING, region STRING) WITH (layout='%s')`, l, l))
		exec(fmt.Sprintf(`CREATE TABLE c_%s (id INTEGER PRIMARY KEY AUTOINCREMENT, pid INTEGER, label STRING, note STRING, big INTEGER) WITH (layout='%s')`, l, l))
		exec(fmt.Sprintf(`CREATE INDEX ix_pid_%s ON c_%s (pid)`, l, l))
		exec(fmt.Sprintf(`CREATE INDEX ix_reg_%s ON p_%s (region)`, l, l))
	}
	insert := func(from, to int) {
		for _, l := range []string{"hybrid", "row"} {
			for i := from; i < to; i++ {
				if i < 40 {
					exec(fmt.Sprintf(`INSERT INTO p_%s (name, region) VALUES (?, ?)`, l), fmt.Sprintf("p%d", i), []string{"north", "south", ""}[i%3])
				}
				var note any = fmt.Sprintf("n%d", i%7)
				switch i % 5 {
				case 0:
					note = nil
				case 1:
					note = ""
				}
				exec(fmt.Sprintf(`INSERT INTO c_%s (pid, label, note, big) VALUES (?, ?, ?, ?)`, l), i%40+1, []string{"A", "b", "Ç"}[i%3], note, int64(i)*1_000_000_007-3_000_000_000)
			}
		}
	}
	queries := []string{
		`SELECT id, label, note, big FROM c_%[1]s WHERE pid = 7 ORDER BY id`,
		`SELECT id, note FROM c_%[1]s WHERE pid IN (1, 2, 3) AND note IS NULL ORDER BY id`,
		`SELECT id, note FROM c_%[1]s WHERE pid IN (2, 7) AND note = '' ORDER BY id`,
		`SELECT doc_id, big FROM c_%[1]s WHERE id > 11990 ORDER BY big DESC LIMIT 5`,
		`SELECT pid, COUNT(*) AS n, MAX(big) AS m FROM c_%[1]s WHERE pid BETWEEN 3 AND 6 GROUP BY pid ORDER BY pid`,
		`SELECT c.id, c.note, p.name FROM c_%[1]s c INNER JOIN p_%[1]s p ON p.id = c.pid WHERE p.region = 'south' ORDER BY c.id`,
		`SELECT c.id, p.region FROM c_%[1]s c INNER JOIN p_%[1]s p ON p.id = c.pid WHERE c.pid = 12 ORDER BY c.id`,
		`SELECT c.id, p.name FROM c_%[1]s c LEFT JOIN p_%[1]s p ON p.id = c.pid WHERE c.pid IN (2, 40) ORDER BY c.id`,
	}
	check := func(stage string) {
		t.Helper()
		for _, q := range queries {
			a, b := exec(fmt.Sprintf(q, "hybrid")), exec(fmt.Sprintf(q, "row"))
			if norm(a.Rows) != norm(b.Rows) || a.Count == 0 && stage != "deleted" {
				t.Fatalf("%s: %s\ncolumns %s\nrows    %s", stage, fmt.Sprintf(q, "*"), norm(a.Rows), norm(b.Rows))
			}
		}
	}
	insert(0, 12000)
	check("memory and disk")
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	if cat, err = OpenCatalog(dir); err != nil {
		t.Fatal(err)
	}
	check("reopened")
	for _, l := range []string{"hybrid", "row"} {
		exec(`UPDATE c_` + l + ` SET note = 'changed', big = 1 WHERE pid = 7 AND label = 'A'`)
		exec(`DELETE FROM c_` + l + ` WHERE pid = 3 AND note IS NULL`)
		exec(`UPDATE p_` + l + ` SET region = 'south' WHERE id = 12`)
	}
	insert(12000, 12100)
	check("updated")
	for _, l := range []string{"hybrid", "row"} {
		exec(`COMPACT c_` + l)
	}
	check("compacted")
}

// Segments written in the version 1 column format (earlier builds) must still give the same
// answers, and compaction must rewrite them in the current format.
func TestVersion1ColumnSegments(t *testing.T) {
	_, exec := openCat(t)
	for _, l := range []string{"hybrid", "row"} {
		exec(fmt.Sprintf(`CREATE TABLE v_%s (id INTEGER PRIMARY KEY AUTOINCREMENT, g INTEGER, s STRING) WITH (layout='%s')`, l, l))
		exec(fmt.Sprintf(`CREATE INDEX ix_g_%s ON v_%s (g)`, l, l))
	}
	insert := func(from, to int) {
		for _, l := range []string{"hybrid", "row"} {
			for i := from; i < to; i++ {
				var s any = fmt.Sprintf("s%d", i%4)
				if i%6 == 0 {
					s = nil
				} else if i%9 == 0 {
					s = ""
				}
				exec(fmt.Sprintf(`INSERT INTO v_%s (g, s) VALUES (?, ?)`, l), i%25, s)
			}
		}
	}
	queries := []string{
		`SELECT id, s FROM v_%s WHERE g = 4 ORDER BY id`,
		`SELECT g, COUNT(*) AS n, COUNT(s) AS cs, SUM(g) AS t FROM v_%s GROUP BY s ORDER BY s`,
		`SELECT COUNT(*) AS n FROM v_%s WHERE g > 20 AND s = 's1'`,
	}
	check := func(stage string) {
		t.Helper()
		for _, q := range queries {
			a, b := exec(fmt.Sprintf(q, "hybrid")), exec(fmt.Sprintf(q, "row"))
			if norm(a.Rows) != norm(b.Rows) {
				t.Fatalf("%s: %s\ncolumns %s\nrows    %s", stage, q, norm(a.Rows), norm(b.Rows))
			}
		}
	}
	columnar.WriteVersion1 = true
	insert(0, 3000)
	exec(`COMPACT v_hybrid`)
	columnar.WriteVersion1 = false
	check("version 1 segment")
	insert(3000, 3500)
	exec(`DELETE FROM v_hybrid WHERE g = 7`)
	exec(`DELETE FROM v_row WHERE g = 7`)
	check("version 1 segment and new rows")
	exec(`COMPACT v_hybrid`)
	check("rewritten")
}
