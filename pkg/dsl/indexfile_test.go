package dsl

import (
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"
	"time"
)

// copyTree copies a database folder while it is open, the way a crash would leave it.
func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(p string, fi os.FileInfo, err error) error {
		if os.IsNotExist(err) {
			return nil // removed while copying (a part being sealed)
		}
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		if fi.IsDir() {
			return os.MkdirAll(filepath.Join(dst, rel), 0755)
		}
		if fi.Name() == "LOCK" || strings.HasSuffix(fi.Name(), ".LOCK") {
			return nil
		}
		in, err := os.Open(p)
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.Create(filepath.Join(dst, rel))
		if err != nil {
			return err
		}
		defer out.Close()
		_, err = io.Copy(out, in)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestIndexFileCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	ex := func(c *Catalog, sql string, args ...any) (*Result, error) { return c.ExecParams(sql, args...) }
	must := func(r *Result, err error) *Result {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	must(ex(cat, `CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT UNIQUE, n INTEGER, tag TEXT)`))
	must(ex(cat, `CREATE INDEX t_n ON t (n)`))
	must(ex(cat, `CREATE INDEX t_tag ON t (tag)`))
	rng := rand.New(rand.NewSource(7))
	const total = 20000
	for i := 0; i < total; i += 500 {
		var sb strings.Builder
		var args []any
		sb.WriteString(`INSERT INTO t (id, name, n, tag) VALUES `)
		for j := i; j < i+500; j++ {
			if j > i {
				sb.WriteString(",")
			}
			sb.WriteString("(?,?,?,?)")
			args = append(args, j+1, fmt.Sprintf("name-%d", j+1), rng.Intn(1000), []string{"Alpha", "beta", "", "x\x00y", strings.Repeat("long", 80)}[j%5])
		}
		must(ex(cat, sb.String(), args...))
	}
	if !lastIndexLoad.resumed && lastIndexLoad.rows != 0 {
		t.Fatalf("new table indexed %d rows on open", lastIndexLoad.rows)
	}
	// changes after the last index commit: deletes, updates, new rows
	must(ex(cat, `DELETE FROM t WHERE id < 300`))
	must(ex(cat, `UPDATE t SET n = n + 5000, name = 'renamed-' || id WHERE id >= 300 AND id < 600`))
	must(ex(cat, `INSERT INTO t (id, name, n, tag) VALUES (?, 'late', 42, 'Alpha')`, total+1))

	crashDir := filepath.Join(t.TempDir(), "crash")
	copyTree(t, dir, crashDir) // the process "dies" here: no clean close
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}

	for _, d := range []string{crashDir, dir} {
		c2, err := OpenCatalog(d)
		if err != nil {
			t.Fatal(err)
		}
		if d == crashDir {
			if !lastIndexLoad.resumed || lastIndexLoad.rows >= total/2 {
				t.Fatalf("crash copy: resumed=%v, rows indexed on open %d (want a short catch-up)", lastIndexLoad.resumed, lastIndexLoad.rows)
			}
		} else if !lastIndexLoad.resumed || lastIndexLoad.rows != 0 {
			t.Fatalf("clean close: resumed=%v rows=%d", lastIndexLoad.resumed, lastIndexLoad.rows)
		}
		// the truth, by scanning every row
		all := must(ex(c2, `SELECT id, name, n, tag FROM t`)).Rows
		byN := map[string]int{}
		byTag := map[string]int{}
		for _, r := range all {
			byN[fmt.Sprint(r["n"])]++
			byTag[fmt.Sprint(r["tag"])]++
		}
		count := func(where string, args ...any) int {
			t.Helper()
			r := must(ex(c2, `SELECT COUNT(*) AS c FROM t WHERE `+where, args...))
			n, _ := strconv.Atoi(fmt.Sprint(r.Rows[0]["c"]))
			return n
		}
		for i := 0; i < 200; i++ {
			v := strconv.Itoa(rng.Intn(1000))
			if i%7 == 0 {
				v = strconv.Itoa(5000 + rng.Intn(1000))
			}
			if got := count(`n = ?`, v); got != byN[v] {
				t.Fatalf("%s: n = %s: %d want %d", d, v, got, byN[v])
			}
		}
		inRange := 0
		for _, r := range all {
			if n, _ := strconv.Atoi(fmt.Sprint(r["n"])); n >= 100 && n < 200 {
				inRange++
			}
		}
		if got := count(`n >= 100 AND n < 200`); got != inRange {
			t.Fatalf("range %d want %d", got, inRange)
		}
		for _, tag := range []string{"Alpha", "alpha", "beta", "BETA", "x\x00y", strings.Repeat("long", 80)} {
			if got := count(`tag = ?`, tag); got != byTag[tag] {
				t.Fatalf("tag %q: %d want %d", tag, got, byTag[tag])
			}
		}
		// a deleted row's unique values are free again; a live one's are not
		if _, err := ex(c2, `INSERT INTO t (id, name, n) VALUES (5, 'name-5', 1)`); err != nil {
			t.Fatalf("%s: reusing a deleted row's keys: %v", d, err)
		}
		if _, err := ex(c2, `INSERT INTO t (id, name, n) VALUES (?, 'name-700', 1)`, total+50); err == nil {
			t.Fatalf("%s: duplicate unique name accepted", d)
		}
		if _, err := ex(c2, `INSERT INTO t (id, name, n) VALUES (?, 'name-450', 1)`, total+51); err != nil {
			t.Fatalf("%s: renamed row's old name still taken: %v", d, err)
		}
		if _, err := ex(c2, `INSERT INTO t (id, name, n) VALUES (?, 'renamed-450', 1)`, total+52); err == nil {
			t.Fatalf("%s: renamed row's new name not taken", d)
		}
		if err := c2.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// a damaged index file is rebuilt from the rows
	p := filepath.Join(crashDir, "tables", "t", indexFile)
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2*4096; i++ { // both meta pages
		raw[i] ^= 0x5a
	}
	_ = os.WriteFile(p, raw, 0644)
	c3, err := OpenCatalog(crashDir)
	if err != nil {
		t.Fatal(err)
	}
	defer c3.Close()
	if lastIndexLoad.resumed {
		t.Fatal("damaged index file used")
	}
	r := must(ex(c3, `SELECT COUNT(*) AS c FROM t WHERE tag = 'beta'`))
	want := 0
	for _, row := range must(ex(c3, `SELECT tag FROM t`)).Rows {
		if row["tag"] == "beta" {
			want++
		}
	}
	if want == 0 || fmt.Sprint(r.Rows[0]["c"]) != strconv.Itoa(want) {
		t.Fatalf("rebuilt index %v, scan %d", r.Rows[0]["c"], want)
	}
}

// IDX_INDEXBENCH=<rows>: writes, opening after a clean close and after a crash, lookups.
func TestIndexFileBench(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("IDX_INDEXBENCH"))
	if n <= 0 {
		t.Skip("set IDX_INDEXBENCH=<rows>")
	}
	dir := t.TempDir()
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	run := func(c *Catalog, sql string, args ...any) *Result {
		r, err := c.ExecParams(sql, args...)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	run(cat, `CREATE TABLE t (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER, host TEXT) WITH (type='log')`)
	run(cat, `CREATE INDEX t_n ON t (n)`)
	run(cat, `CREATE INDEX t_host ON t (host)`)
	rng := rand.New(rand.NewSource(1))
	start := time.Now()
	for i := 0; i < n; i += 1000 {
		var sb strings.Builder
		var args []any
		sb.WriteString(`INSERT INTO t (id, code, n, host) VALUES `)
		for j := i; j < i+1000 && j < n; j++ {
			if j > i {
				sb.WriteString(",")
			}
			sb.WriteString("(?,?,?,?)")
			args = append(args, j+1, fmt.Sprintf("c%08x-%d", rng.Uint32(), j), rng.Intn(100000), fmt.Sprintf("host-%d", rng.Intn(500)))
		}
		run(cat, sb.String(), args...)
	}
	ins := time.Since(start)
	crash := filepath.Join(t.TempDir(), "crash")
	run(cat, `INSERT INTO t (id, code, n, host) VALUES (?, 'last', 1, 'h')`, n+1)
	copyTree(t, dir, crash)
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	rebuild := filepath.Join(t.TempDir(), "rebuild")
	copyTree(t, dir, rebuild)
	_ = os.Remove(filepath.Join(rebuild, "tables", "t", indexFile))
	for _, d := range []string{dir, crash, rebuild} {
		start = time.Now()
		c, err := OpenCatalog(d)
		if err != nil {
			t.Fatal(err)
		}
		open := time.Since(start)
		load := lastIndexLoad
		if mt := c.tables["t"]; mt != nil && mt.idxTree != nil {
			pages, free := mt.idxTree.Stats()
			fmt.Printf("INDEXBENCH pages %d free %d entries %d\n", pages, free, mt.idxTree.Count())
		}
		run(c, `SELECT COUNT(*) FROM t WHERE n = 777`)
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		if hp := os.Getenv("IDX_HEAPPROF"); hp != "" && filepath.Base(d) == "crash" {
			f, _ := os.Create(hp)
			_ = pprof.WriteHeapProfile(f)
			f.Close()
		}
		fmt.Printf("INDEXBENCH %-6s heap after open %.1f MB\n", filepath.Base(d), float64(ms.HeapAlloc)/1e6)
		start = time.Now()
		for i := 0; i < 100; i++ {
			run(c, `SELECT COUNT(*) FROM t WHERE n = ?`, rng.Intn(100000))
		}
		eq := time.Since(start) / 100
		start = time.Now()
		r := run(c, `SELECT COUNT(*) AS c FROM t WHERE n >= 1000 AND n < 2000`)
		rg := time.Since(start)
		fmt.Printf("INDEXBENCH %-6s insert %6.0f rows/s, open %8.1f ms (resumed=%v, rows indexed %d), n= %6.2f ms, range %7.2f ms (%v rows), index file %5.1f MB\n",
			filepath.Base(d), float64(n)/ins.Seconds(), float64(open.Microseconds())/1000, load.resumed, load.rows,
			float64(eq.Microseconds())/1000, float64(rg.Microseconds())/1000, r.Rows[0]["c"], float64(fileSize(filepath.Join(d, "tables", "t", indexFile)))/1e6)
		_ = c.Close()
	}
}

func fileSize(p string) int64 {
	fi, err := os.Stat(p)
	if err != nil {
		return 0
	}
	return fi.Size()
}
