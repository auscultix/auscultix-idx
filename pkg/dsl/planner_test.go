package dsl

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

// Every query must return the same rows with and without secondary indexes.
func TestIndexedQueriesMatchFullScan(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, args ...any) *Result {
		t.Helper()
		r, err := cat.ExecParams(sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return r
	}
	for _, tbl := range []string{"a", "b"} {
		exec(fmt.Sprintf(`CREATE TABLE %s (id INTEGER PRIMARY KEY AUTOINCREMENT, grp INTEGER, code STRING, score REAL, tag STRING)`, tbl))
		exec(fmt.Sprintf(`CREATE TABLE %s_parent (id INTEGER PRIMARY KEY AUTOINCREMENT, kind STRING)`, tbl))
	}
	exec(`CREATE INDEX ix1 ON a (grp)`)
	exec(`CREATE INDEX ix2 ON a (code)`)
	exec(`CREATE INDEX ix3 ON a (score)`)
	exec(`CREATE INDEX ix4 ON a (tag)`)
	rnd := rand.New(rand.NewSource(7))
	codes := []string{"Alpha", "alpha", "beta", "10", "9", "1e3", "2026-12-01", "2026-12-12", "x-1", "Zeta"}
	val := func() any {
		switch rnd.Intn(8) {
		case 0:
			return nil
		default:
			return codes[rnd.Intn(len(codes))]
		}
	}
	insert := func(n int) {
		for i := 0; i < n; i++ {
			g, c, s, tg := rnd.Intn(12), val(), fmt.Sprintf("%.1f", rnd.Float64()*20-5), val()
			for _, tbl := range []string{"a", "b"} {
				exec(fmt.Sprintf(`INSERT INTO %s (grp, code, score, tag) VALUES (?, ?, ?, ?)`, tbl), g, c, s, tg)
			}
		}
	}
	for _, tbl := range []string{"a", "b"} {
		for k := 0; k < 12; k++ {
			exec(fmt.Sprintf(`INSERT INTO %s_parent (kind) VALUES (?)`, tbl), []string{"x", "y", "z"}[k%3])
		}
	}
	insert(400)

	where := []string{
		"grp = 3", "grp = '3'", "grp IN (1, 2, 11)", "grp > 8", "grp >= 8", "grp < 2", "grp <= 2", "grp BETWEEN 3 AND 5",
		"grp != 4", "grp NOT IN (1, 2)", "code = 'alpha'", "code = 'Alpha'", "code IN ('ALPHA', 'beta')", "code > 'b'",
		"code < '2026-12-05'", "code BETWEEN '2026-12-01' AND '2026-12-31'", "code >= 9", "code < 100", "code IS NULL",
		"score > 3.5", "score <= -1", "score BETWEEN 0 AND 1", "tag = '10'", "tag IN ('9', '10')", "grp = 3 AND code = 'beta'",
		"grp = 3 OR grp = 7", "grp = 3 OR code = 'beta'", "grp = 3 OR tag LIKE 'a%'", "(grp > 5 AND score < 0) OR code = 'Zeta'",
		"NOT grp = 3", "id = 17", "id > 390", "id IN (1, 2, 3, 999)", "grp = 99", "code LIKE '%a%' AND grp < 6",
	}
	rows := func(tbl, w string) string {
		r := exec(fmt.Sprintf(`SELECT id, grp, code, score, tag FROM %s WHERE %s`, tbl, w))
		var out []string
		for _, row := range r.Rows {
			out = append(out, fmt.Sprint(row["id"], row["grp"], row["code"], row["score"], row["tag"]))
		}
		sort.Strings(out)
		return strings.Join(out, "\n")
	}
	check := func(stage string) {
		t.Helper()
		for _, w := range where {
			if x, y := rows("a", w), rows("b", w); x != y {
				t.Fatalf("%s: WHERE %s differs\nindexed:\n%s\nscan:\n%s", stage, w, x, y)
			}
		}
		join := `SELECT c.id, p.kind FROM %s c INNER JOIN %s_parent p ON p.id = c.grp WHERE p.kind = 'y'`
		ja, jb := exec(fmt.Sprintf(join, "a", "a")), exec(fmt.Sprintf(join, "b", "b"))
		if ja.Count != jb.Count {
			t.Fatalf("%s: join count %d != %d", stage, ja.Count, jb.Count)
		}
	}
	check("insert")
	for _, tbl := range []string{"a", "b"} {
		exec(fmt.Sprintf(`UPDATE %s SET grp = 99, code = 'beta' WHERE grp = 4`, tbl))
		exec(fmt.Sprintf(`DELETE FROM %s WHERE code = 'Zeta' OR score > 12`, tbl))
	}
	check("update/delete")
	for _, tbl := range []string{"a", "b"} {
		script := fmt.Sprintf(`BEGIN; UPDATE %[1]s SET code = 'alpha' WHERE grp = 5; DELETE FROM %[1]s WHERE grp = 6;
			SELECT COUNT(*) AS n FROM %[1]s WHERE code = 'alpha'; COMMIT;`, tbl)
		if _, err := cat.ExecAll(script); err != nil {
			t.Fatal(err)
		}
	}
	check("transaction")
	insert(300)
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	if cat, err = OpenCatalog(dir); err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	check("reopen")
	for _, tbl := range []string{"a", "b"} {
		exec(fmt.Sprintf(`DELETE FROM %s WHERE grp = 1`, tbl))
		exec(fmt.Sprintf(`COMPACT %s`, tbl))
	}
	check("compact")
}
