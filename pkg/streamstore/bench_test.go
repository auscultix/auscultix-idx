package streamstore

import (
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

// IDX_STREAMSTORE_BENCH=1000000 go test ./pkg/streamstore -run TestStoreBench -v
func TestStoreBench(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("IDX_STREAMSTORE_BENCH"))
	if n == 0 {
		t.Skip("set IDX_STREAMSTORE_BENCH")
	}
	dir := t.TempDir()
	w, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	const batch = 2000
	chunk := make([]Raw, batch)
	rows := make([]Row, 0, batch*2)
	start := time.Now()
	last := time.Now()
	total := 0
	for i := 0; i < n; i += batch {
		for k := range chunk {
			j := i + k
			chunk[k] = Raw{Conn: int64(j % 20), Dir: uint8(j & 1), T: int64(j), Data: []byte(fmt.Sprintf(`{"cmd":"read","dev":%d,"val":%g,"seq":%d,"msg":"ok status normal"}`+"\n"+`{"cmd":"write","dev":%d,"val":%g,"seq":%d,"msg":"ok status normal"}`+"\n", j%50, float64(j)*0.5, 2*j, j%50, float64(j)*0.5, 2*j+1))}
			total += len(chunk[k].Data)
		}
		if err := w.Append(chunk); err != nil {
			t.Fatal(err)
		}
		rows = rows[:0]
		for _, c := range chunk {
			for d := 0; d < 2; d++ {
				rows = append(rows, Row{Conn: c.Conn, Dir: c.Dir, T: c.T, RawFrom: c.Seq, RawTo: c.Seq, Proto: "json-lines", Name: []string{"read", "write", "ping"}[int(c.Seq)%3], State: "ok", Size: 60,
					Fields: c.Data[:len(c.Data)/2-1]})
			}
		}
		w.AddRows(rows)
		if time.Since(last) > time.Second || w.Pending() >= 65536 {
			if err := w.Seal(Checkpoint{Upto: chunk[batch-1].Seq}); err != nil {
				t.Fatal(err)
			}
			last = time.Now()
		}
	}
	w.Seal(Checkpoint{Upto: w.Last()})
	w.Close()
	d := time.Since(start)
	var disk int64
	es, _ := os.ReadDir(dir)
	for _, e := range es {
		if fi, err := e.Info(); err == nil {
			disk += fi.Size()
		}
	}
	t.Logf("write: %d chunks + %d rows in %v = %.0f chunks/s, %.0f rows/s, %.0f MB/s in, disk %.1f MB (%.1fx)", n, 2*n, d, float64(n)/d.Seconds(), float64(2*n)/d.Seconds(), float64(total)/1e6/d.Seconds(), float64(disk)/1e6, float64(total)/float64(disk))
	rd, _ := NewReader(dir)
	defer rd.Close()
	q := func(name string, fn func()) {
		fn()
		t0 := time.Now()
		for i := 0; i < 20; i++ {
			fn()
		}
		t.Logf("%s: %.2f ms", name, float64(time.Since(t0).Microseconds())/20/1000)
	}
	q("newest 100", func() {
		k := 0
		rd.Rows(RowQuery{Desc: true}, func(*Row) bool { k++; return k < 100 })
	})
	q("newest 100 named ping", func() {
		k := 0
		rd.Rows(RowQuery{Desc: true, Name: "ping"}, func(*Row) bool { k++; return k < 100 })
	})
	mid := int64(n / 2)
	q("time window 5000 µs, count by name", func() {
		c := map[string]int{}
		rd.Rows(RowQuery{TFrom: mid, TTo: mid + 5000}, func(r *Row) bool { c[r.Name]++; return true })
	})
	q("raw of one row", func() {
		rd.Raw(mid, mid, false, func(Raw) bool { return false })
	})
}
