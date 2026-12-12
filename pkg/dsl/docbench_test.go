package dsl

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestDocBench measures documents and pipelines: IDX_DOCBENCH=<rows> go test ./pkg/dsl -run TestDocBench -v
func TestDocBench(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("IDX_DOCBENCH"))
	if n <= 0 {
		t.Skip("set IDX_DOCBENCH=<rows>")
	}
	cat, err := OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	must := func(sql string, args ...any) *Result {
		r, err := cat.ExecParams(sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return r
	}
	timeQ := func(label, sql string) {
		must(sql)
		const reps = 5
		start := time.Now()
		var r *Result
		for i := 0; i < reps; i++ {
			r = must(sql)
		}
		fmt.Printf("DOCBENCH %-28s %8.2fms rows=%d\n", label, float64(time.Since(start).Microseconds())/1000/reps, len(r.Rows))
	}

	must(`CREATE TABLE docs (k TEXT) WITH (type='document')`)
	const per = 500
	start := time.Now()
	for i := 0; i < n; i += per {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO docs (k, payload) VALUES `)
		args := make([]any, 0, 2*per)
		for j := i; j < i+per && j < n; j++ {
			if j > i {
				sb.WriteString(",")
			}
			sb.WriteString("(?, ?)")
			args = append(args, strconv.Itoa(j), fmt.Sprintf(`{"net":{"src":"10.%d.%d.1","dst":"10.0.0.%d","port":%d},"proto":"%s","len":%d,"flags":["syn","ack"],"dev":{"id":"d%d","fw":"1.%d"}}`,
				j%200, j%7, j%13, 1000+j%500, []string{"tcp", "udp", "can"}[j%3], 40+j%1400, j%50, j%4))
		}
		must(sb.String(), args...)
	}
	el := time.Since(start)
	fmt.Printf("DOCBENCH insert %d docs %.1fs (%.0f docs/s)\n", n, el.Seconds(), float64(n)/el.Seconds())
	timeQ("path eq, no index", `SELECT k FROM docs WHERE payload->>'$.net.src' = '10.5.5.1'`)
	timeQ("group by path", `SELECT payload->>'$.proto' AS p, COUNT(*) AS c FROM docs GROUP BY payload->>'$.proto'`)
	start = time.Now()
	must(`CREATE INDEX docs_src ON docs (payload->>'$.net.src')`)
	fmt.Printf("DOCBENCH create path index %.0fms\n", float64(time.Since(start).Milliseconds()))
	timeQ("path eq, indexed", `SELECT k FROM docs WHERE payload->>'$.net.src' = '10.5.5.1'`)
	timeQ("partial update (scan)", `UPDATE docs SET payload = json_set(payload, '$.dev.fw', '2.0') WHERE k = '77'`)

	must(`CREATE FORMAT fr WITH (kind='binary', fields='ver:u8@0>>4, id:u16@1, n:u8@3, body:hex@4:n')`)
	must(`CREATE TABLE frames (dev TEXT) WITH (type='raw', parse='fr')`)
	must(`CREATE TABLE parsed (dev TEXT) WITH (type='log')`)
	start = time.Now()
	for i := 0; i < n; i += per {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO frames (dev, payload) VALUES `)
		args := make([]any, 0, 2*per)
		for j := i; j < i+per && j < n; j++ {
			if j > i {
				sb.WriteString(",")
			}
			sb.WriteString("(?, ?)")
			args = append(args, "dev"+strconv.Itoa(j%8), frame(uint16(j), strings.Repeat("x", 32+j%64)))
		}
		must(sb.String(), args...)
	}
	el = time.Since(start)
	fmt.Printf("DOCBENCH raw insert %d frames %.1fs (%.0f rows/s)\n", n, el.Seconds(), float64(n)/el.Seconds())
	start = time.Now()
	must(`CREATE PIPELINE p FROM frames INTO parsed WITH (keep='dev')`)
	for {
		st := cat.PipelineStatuses()[0]
		if st.Checkpoint >= uint64(n) {
			break
		}
		if time.Since(start) > 10*time.Minute {
			t.Fatalf("pipeline stuck at %d", st.Checkpoint)
		}
		time.Sleep(20 * time.Millisecond)
	}
	el = time.Since(start)
	fmt.Printf("DOCBENCH pipeline parse %d frames %.1fs (%.0f rows/s)\n", n, el.Seconds(), float64(n)/el.Seconds())
}
