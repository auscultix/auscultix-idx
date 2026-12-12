package dsl

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"auscultix-idx/pkg/appendlog"
	"auscultix-idx/pkg/fsutil"
)

// TestStreamBench measures streaming ingest of capture-like records (IDX_STREAMBENCH=<rows>):
// the Go append API and SQL into a timeseries table, each while a reader polls a time window.
func TestStreamBench(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("IDX_STREAMBENCH"))
	if n <= 0 {
		t.Skip("set IDX_STREAMBENCH=<rows>")
	}
	rnd := rand.New(rand.NewSource(1))
	const payloadLen = 200
	rec := func(i int) (map[string]string, []byte) {
		payload := make([]byte, payloadLen)
		rnd.Read(payload[:payloadLen/2]) // half random, half repeated framing
		for k := payloadLen / 2; k < payloadLen; k++ {
			payload[k] = byte(k % 16)
		}
		return map[string]string{
			"t":   strconv.FormatInt(1_700_000_000_000_000+int64(i)*137, 10),
			"dev": "dev" + strconv.Itoa(i%4),
			"ch":  []string{"uart0", "can1", "eth0"}[i%3],
			"dir": []string{"in", "out"}[i%2],
			"len": strconv.Itoa(16 + i%180),
		}, payload
	}
	report := func(name string, start time.Time, dir string, polls, busy int64) {
		el := time.Since(start)
		avg := 0.0
		if polls > 0 {
			avg = float64(busy) / float64(polls) / 1e6
		}
		fmt.Printf("STREAM %-22s %8.0f rows/s  %6.1f MB/s raw  disk=%.1fMB  reader polls=%d avg=%.1fms\n", name,
			float64(n)/el.Seconds(), float64(n)*float64(payloadLen+60)/el.Seconds()/1e6, float64(dirSize(dir))/1e6, polls, avg)
	}
	reader := func(q func()) (stop func() (int64, int64)) {
		var polls, busy atomic.Int64
		done := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				case <-time.After(50 * time.Millisecond):
				}
				t0 := time.Now()
				q()
				busy.Add(int64(time.Since(t0)))
				polls.Add(1)
			}
		}()
		return func() (int64, int64) { close(done); wg.Wait(); return polls.Load(), busy.Load() }
	}

	for _, sync := range []string{"batch", "never"} {
		if os.Getenv("IDX_STREAMBENCH_SQLONLY") != "" {
			break
		}
		dir := filepath.Join(t.TempDir(), "log")
		lg, err := appendlog.Open(dir, appendlog.Options{SyncPolicy: fsutil.SyncPolicy(sync), FullText: "none"})
		if err != nil {
			t.Fatal(err)
		}
		stop := reader(func() { _, _ = lg.GetMany([]uint64{1, 2, 3}) })
		start := time.Now()
		const batch = 1000
		items := make([]appendlog.RecordInput, 0, batch)
		for i := 0; i < n; i++ {
			f, p := rec(i)
			items = append(items, appendlog.RecordInput{Fields: f, Payload: p})
			if len(items) == batch {
				if _, err := lg.AppendBatch(items); err != nil {
					t.Fatal(err)
				}
				items = items[:0]
			}
		}
		if len(items) > 0 {
			if _, err := lg.AppendBatch(items); err != nil {
				t.Fatal(err)
			}
		}
		polls, busy := stop()
		report("api sync="+sync, start, dir, polls, busy)
		_ = lg.Close()
	}

	cat, exec := openCat(t)
	exec(`CREATE TABLE cap (t INTEGER, dev STRING, ch STRING, dir STRING, len INTEGER, payload STRING) WITH (type='timeseries', time='t')`)
	stop := reader(func() {
		_, _ = cat.ExecParams(`SELECT COUNT(*) AS n, MAX(len) AS m FROM cap WHERE t BETWEEN ? AND ?`, 1_700_000_000_000_000, 1_700_000_000_100_000)
	})
	start := time.Now()
	const batch = 500
	for i := 0; i < n; i += batch {
		var sb strings.Builder
		var args []any
		sb.WriteString(`INSERT INTO cap (t, dev, ch, dir, len, payload) VALUES `)
		for j := i; j < i+batch && j < n; j++ {
			if j > i {
				sb.WriteString(",")
			}
			sb.WriteString("(?,?,?,?,?,?)")
			f, p := rec(j)
			args = append(args, f["t"], f["dev"], f["ch"], f["dir"], f["len"], fmt.Sprintf("%x", p))
		}
		exec(sb.String(), args...)
	}
	polls, busy := stop()
	report("sql timeseries", start, cat.dir, polls, busy)
}
