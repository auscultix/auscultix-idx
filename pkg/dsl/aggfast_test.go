package dsl

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
)

// Aggregates on a hybrid table (column fast path) must equal those on a row table (plain path),
// with rows on disk, rows still in memory, deletes and updates.
func TestColumnAggregatesMatchRowPath(t *testing.T) {
	_, exec := openCat(t)
	exec(`CREATE TABLE h (id INTEGER PRIMARY KEY AUTOINCREMENT, kind STRING, n INTEGER, v REAL) WITH (layout='hybrid')`)
	exec(`CREATE TABLE r (id INTEGER PRIMARY KEY AUTOINCREMENT, kind STRING, n INTEGER, v REAL) WITH (layout='row')`)
	insert := func(from, to int) {
		for _, tbl := range []string{"h", "r"} {
			for i := from; i < to; i++ {
				if i%7 == 0 {
					exec(`INSERT INTO `+tbl+` (kind, n) VALUES (?, ?)`, []string{"a", "b", "c"}[i%3], i)
				} else {
					exec(`INSERT INTO `+tbl+` (kind, n, v) VALUES (?, ?, ?)`, []string{"a", "b", "c"}[i%3], i, float64(i)/4)
				}
			}
		}
	}
	queries := []string{
		`SELECT kind, COUNT(*) AS c, COUNT(v) AS cv, SUM(n) AS s, AVG(v) AS a, MIN(n) AS lo, MAX(n) AS hi FROM %s GROUP BY kind ORDER BY kind`,
		`SELECT COUNT(*) AS c, SUM(n) AS s, MAX(v) AS m FROM %s`,
		`SELECT kind, COUNT(*) AS c FROM %s WHERE n > 40 AND kind IN ('a', 'c') GROUP BY kind ORDER BY kind`,
		`SELECT kind, SUM(n) AS s FROM %s WHERE v IS NULL GROUP BY kind ORDER BY kind`,
		`SELECT kind, COUNT(*) AS c FROM %s GROUP BY kind HAVING COUNT(*) > 5 ORDER BY kind`,
	}
	check := func(stage string) {
		t.Helper()
		for _, q := range queries {
			a, b := exec(fmt.Sprintf(q, "h")), exec(fmt.Sprintf(q, "r"))
			if norm(a.Rows) != norm(b.Rows) {
				t.Fatalf("%s: %s\nhybrid %s\nrow    %s", stage, q, norm(a.Rows), norm(b.Rows))
			}
		}
	}
	insert(0, 120)
	check("memory only")
	for _, tbl := range []string{"h", "r"} {
		exec(`COMPACT ` + tbl)
	}
	check("on disk")
	insert(120, 200)
	check("disk and memory")
	for _, tbl := range []string{"h", "r"} {
		exec(`DELETE FROM ` + tbl + ` WHERE n < 30`)
		exec(`UPDATE ` + tbl + ` SET kind = 'z' WHERE n >= 150 AND n < 160`)
		exec(`DELETE FROM ` + tbl + ` WHERE n >= 190`)
	}
	check("after delete and update")
}

func norm(rows []map[string]any) string {
	var out []string
	for _, r := range rows {
		keys := make([]string, 0, len(r))
		for k := range r {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var parts []string
		for _, k := range keys {
			v := r[k]
			if f, ok := v.(float64); ok {
				v = fmt.Sprintf("%.3f", f)
			}
			parts = append(parts, fmt.Sprintf("%s=%v", k, v))
		}
		out = append(out, strings.Join(parts, " "))
	}
	return strings.Join(out, " | ")
}

// GROUP BY while other goroutines delete and update must not crash or error.
func TestAggregateDuringWrites(t *testing.T) {
	cat, exec := openCat(t)
	exec(`CREATE TABLE h (id INTEGER PRIMARY KEY AUTOINCREMENT, kind STRING, n INTEGER) WITH (type='record')`)
	for i := 0; i < 3000; i++ {
		exec(`INSERT INTO h (kind, n) VALUES (?, ?)`, []string{"a", "b", "c"}[i%3], i)
	}
	exec(`COMPACT h`)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	errc := make(chan error, 8)
	for r := 0; r < 3; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := cat.Exec(`SELECT kind, COUNT(*) AS c, SUM(n) AS s FROM h GROUP BY kind`); err != nil {
					errc <- err
					return
				}
			}
		}()
	}
	for i := 0; i < 3000; i += 3 {
		exec(`DELETE FROM h WHERE id = ?`, i+1)
		exec(`UPDATE h SET kind = 'd' WHERE id = ?`, i+2)
	}
	close(stop)
	wg.Wait()
	close(errc)
	for err := range errc {
		t.Fatal(err)
	}
	r := exec(`SELECT COUNT(*) AS c FROM h`)
	if fmt.Sprint(r.Rows[0]["c"]) != "2000" {
		t.Fatalf("rows left: %+v", r.Rows)
	}
}
