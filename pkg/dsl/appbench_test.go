package dsl

// App-shaped workload: run with IDX_APPBENCH=<rows> go test ./pkg/dsl -run TestAppBench -v
// Rows look like an application's scan results: small integer foreign keys, short codes and a JSON blob.

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func appRow(i int) (scan int, kind, uid, fp, data string) {
	kinds := []string{"serial", "http-server", "http-client", "network", "file", "db"}
	scan = i%200 + 1
	kind = kinds[i%len(kinds)]
	uid = fmt.Sprintf("IF-%c-%03d", 'A'+i%5, i%1000)
	fp = fmt.Sprintf("%016x", uint64(i)*0x9E3779B97F4A7C15)
	data = fmt.Sprintf(`{"kind":"%s","name":"socket %d","direction":"out","path":"src/comm/port_%d.c","line":%d,"params":{"port":%d,"baud":115200},"external":true,"spec":{"constants":[{"name":"CMD_READ","value":"0x03"},{"name":"CMD_WRITE","value":"0x06"}]}}`,
		kind, i%97, i%300, i%4000, 7000+i%50)
	return
}

func dirSize(dir string) int64 {
	var n int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if fi, e := d.Info(); e == nil {
				n += fi.Size()
			}
		}
		return nil
	})
	return n
}

func heapMB() float64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return float64(m.HeapAlloc) / (1 << 20)
}

func TestAppBench(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("IDX_APPBENCH"))
	if n <= 0 {
		t.Skip("set IDX_APPBENCH=<rows>")
	}
	dir := os.Getenv("IDX_APPBENCH_DIR")
	if dir == "" {
		dir = t.TempDir()
	}
	cat, err := OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	must := func(sql string, args ...any) *Result {
		r, err := cat.ExecParams(sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", sql[:min(len(sql), 80)], err)
		}
		return r
	}
	with := ""
	if tt := os.Getenv("IDX_APPBENCH_TYPE"); tt != "" {
		with = " WITH (type='" + tt + "')"
	}
	must(`CREATE TABLE scans (id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER, status STRING)` + with)
	must(`CREATE TABLE interfaces (id INTEGER PRIMARY KEY AUTOINCREMENT, scan_id INTEGER, kind STRING, uid STRING, fingerprint STRING, data STRING)` + with)
	must(`CREATE INDEX ix_scan_project ON scans (project_id)`)
	must(`CREATE INDEX ix_if_scan ON interfaces (scan_id)`)
	for s := 1; s <= 200; s++ {
		must(`INSERT INTO scans (project_id, status) VALUES (?, 'done')`, s%10+1)
	}
	start := time.Now()
	const batch = 500
	for i := 0; i < n; i += batch {
		var sb strings.Builder
		var args []any
		sb.WriteString(`INSERT INTO interfaces (scan_id, kind, uid, fingerprint, data) VALUES `)
		for j := i; j < i+batch && j < n; j++ {
			if j > i {
				sb.WriteString(",")
			}
			sb.WriteString("(?,?,?,?,?)")
			s, k, u, f, d := appRow(j)
			args = append(args, s, k, u, f, d)
		}
		must(sb.String(), args...)
	}
	ins := time.Since(start)
	must(`COMPACT interfaces`)
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	size := dirSize(dir)

	h0 := heapMB()
	start = time.Now()
	cat, err = OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	open := time.Since(start)
	h1 := heapMB()

	queries := []struct {
		name, sql string
		args      []any
	}{
		{"pk", `SELECT * FROM interfaces WHERE id = ?`, []any{n / 2}},
		{"eq int", `SELECT id, uid FROM interfaces WHERE scan_id = ?`, []any{7}},
		{"eq+eq", `SELECT COUNT(*) AS n FROM interfaces WHERE scan_id = ? AND kind = 'serial'`, []any{7}},
		{"in", `SELECT id FROM interfaces WHERE scan_id IN (1, 2, 3)`, nil},
		{"range", `SELECT id FROM interfaces WHERE id > ?`, []any{n - 100}},
		{"join", `SELECT i.id, s.status FROM interfaces i INNER JOIN scans s ON s.id = i.scan_id WHERE s.project_id = ? LIMIT 50`, []any{3}},
		{"order", `SELECT id FROM interfaces WHERE scan_id = ? ORDER BY id DESC LIMIT 10`, []any{9}},
		{"group", `SELECT kind, COUNT(*) AS n FROM interfaces GROUP BY kind`, nil},
		{"update pk", `UPDATE interfaces SET kind = 'db' WHERE id = ?`, []any{n / 3}},
		{"group fresh", `SELECT kind, COUNT(*) AS n, MAX(scan_id) AS m FROM interfaces GROUP BY kind`, nil}, // right after a write: unflushed rows
		{"delete scan", `DELETE FROM interfaces WHERE scan_id = ?`, []any{200}},
	}
	fmt.Printf("APPBENCH rows=%d insert=%.1fs (%.0f rows/s) disk=%.1fMB open=%dms heap+%.1fMB\n",
		n, ins.Seconds(), float64(n)/ins.Seconds(), float64(size)/(1<<20), open.Milliseconds(), h1-h0)
	for _, q := range queries {
		start = time.Now()
		r := must(q.sql, q.args...)
		el := time.Since(start)
		fmt.Printf("APPBENCH %-12s %8.2fms rows=%d affected=%d\n", q.name, float64(el.Microseconds())/1000, r.Count, r.Affected)
	}
	fmt.Printf("APPBENCH heap after queries +%.1fMB\n", heapMB()-h0)
}
