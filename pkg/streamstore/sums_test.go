package streamstore

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// sumRows: n table rows 7 s apart from minute 0 (µs 0 = 1970), temp i, dev M-(i%3), ok on even rows.
func sumRows(rs []Raw, from int) []Row {
	rows := rowsFor(rs)
	for k := range rows {
		i := from + k
		rows[k].T = int64(i) * 7_000_000
		rows[k].Table = "readings"
		rows[k].Name = "r"
		rows[k].Vals = []Val{{Name: "temp", Type: 'f', F: float64(i)}, {Name: "dev", Type: 's', S: fmt.Sprint("M-", i%3)},
			{Name: "ok", Type: 'b', I: int64(1 - i%2)}}
		rows[k].Fields = []byte(`{}`)
	}
	return rows
}

func countSums(dir string) int {
	es, _ := os.ReadDir(dir)
	n := 0
	for _, e := range es {
		if strings.HasPrefix(e.Name(), "sums-") {
			n++
		}
	}
	return n
}

func TestSums(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{JoinParts: 4, SegmentRaw: 256, FrameBytes: 128})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	rs := raws(400, 1, 100)
	if err := w.Append(rs); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 400; i += 50 { // eight parts; joined four at a time
		seal(t, w, sumRows(rs[i:i+50], i), rs[i+49].Seq)
	}
	w.Close()
	w, _ = Open(dir, Options{JoinParts: 4, SegmentRaw: 256, FrameBytes: 128})
	defer w.Close()
	rd, _ := NewReader(dir)
	defer rd.Close()
	spec := AggSpec{Table: "readings", Buckets: []BucketSpec{{Kind: "time", Interval: 5 * 60e6}},
		Metrics: []MetricSpec{{Kind: "count"}, {Kind: "sum", Field: "temp"}, {Kind: "avg", Field: "temp"}, {Kind: "min", Field: "temp"},
			{Kind: "max", Field: "temp"}, {Kind: "pctl", Field: "temp", P: 50}}}
	rows, err := Agg(map[string]*Reader{"a": rd}, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	spec.Sums = true
	sums, err := Agg(map[string]*Reader{"a": rd}, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	if !sums.Sums || sums.N != 400 || len(sums.Buckets) != len(rows.Buckets) {
		t.Fatalf("sums %d rows, %d buckets; rows %d buckets", sums.N, len(sums.Buckets), len(rows.Buckets))
	}
	for i, b := range rows.Buckets {
		s := sums.Buckets[i]
		if s.Key != b.Key || s.N != b.N {
			t.Fatalf("bucket %d: %s %d vs %s %d", i, s.Key, s.N, b.Key, b.N)
		}
		for j := range b.V {
			x, y := fmt.Sprint(b.V[j]), fmt.Sprint(s.V[j])
			if x != y {
				t.Fatalf("bucket %d metric %d: rows %s, sums %s", i, j, x, y)
			}
		}
	}
	// values of a text column and of a yes/no column
	for field, want := range map[string]map[string]int64{"dev": {"M-0": 134, "M-1": 133, "M-2": 133}, "ok": {"true": 200, "false": 200}} {
		r, err := Agg(map[string]*Reader{"a": rd}, AggSpec{Table: "readings", Sums: true, Buckets: []BucketSpec{{Kind: "terms", Field: field, Size: 10}},
			Metrics: []MetricSpec{{Kind: "count"}}}, "")
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]int64{}
		for _, b := range r.Buckets {
			got[b.Key] = b.N
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s: %v", field, got)
		}
	}
	// a time range counts whole minutes
	r, _ := Agg(map[string]*Reader{"a": rd}, AggSpec{Table: "readings", Sums: true, TFrom: 60e6 + 1, TTo: 180e6, Metrics: []MetricSpec{{Kind: "count"}}}, "")
	if r.N != 17 { // minutes 1 and 2 (from 60 s: the start is rounded down to the minute): rows 9..25, t 63..175 s
		t.Fatalf("range: %d", r.N)
	}
	// joined with the rows: two summary files left of eight
	if n := countSums(dir); n != 2 {
		t.Fatalf("%d summary files", n)
	}
	// things the summaries cannot answer
	for _, bad := range []AggSpec{{Sums: true}, {Sums: true, Table: "readings", Query: "dev:M-1"},
		{Sums: true, Table: "readings", Buckets: []BucketSpec{{Kind: "time", Interval: 30e6}}},
		{Sums: true, Table: "readings", Buckets: []BucketSpec{{Kind: "terms", Field: "dev"}}, Metrics: []MetricSpec{{Kind: "avg", Field: "temp"}}},
		{Sums: true, Table: "readings", Metrics: []MetricSpec{{Kind: "distinct", Field: "dev"}}}} {
		if _, err := Agg(map[string]*Reader{"a": rd}, bad, ""); err == nil {
			t.Fatalf("no error for %+v", bad)
		}
	}
	// pruning the raw data takes the rows; the summaries stay
	if _, err := w.Prune(0, w.Last()); err != nil {
		t.Fatal(err)
	}
	spec.Metrics = spec.Metrics[:1]
	spec.Sums = false
	r, _ = Agg(map[string]*Reader{"a": rd}, spec, "")
	spec.Sums = true
	s2, _ := Agg(map[string]*Reader{"a": rd}, spec, "")
	if r.N >= 400 || s2.N != 400 {
		t.Fatalf("after prune: rows %d, sums %d", r.N, s2.N)
	}
	// ForgetRows keeps the summaries of pruned rows, drops those of rows still there
	if err := w.ForgetRows(); err != nil {
		t.Fatal(err)
	}
	s3, _ := Agg(map[string]*Reader{"a": rd}, spec, "")
	if s3.N != 400-r.N || countSums(dir) == 0 {
		t.Fatalf("after forget: %d (rows were %d)", s3.N, r.N)
	}
	// trimming by age
	if err := w.TrimSums(func(string) int { return 1 }, time.UnixMicro(24*3600e6+30*60e6)); err != nil {
		t.Fatal(err)
	}
	s4, _ := Agg(map[string]*Reader{"a": rd}, spec, "")
	if s4.N == 0 || s4.N >= s3.N {
		t.Fatalf("after trim: %d of %d", s4.N, s3.N)
	}
	if err := w.TrimSums(func(string) int { return 1 }, time.UnixMicro(3*24*3600e6)); err != nil {
		t.Fatal(err)
	}
	if n := countSums(dir); n != 0 {
		t.Fatalf("%d summary files after trimming all", n)
	}
	_ = json.Valid
	_ = math.Abs
}

// TestReconcileLostSum simulates a crash inside Sealing.Write after a part's atomic write (its
// checkpoint now durable) but before its summary write: the summary file is missing while the part
// stays. On reopen, reconcileSums must rebuild the lost summary so the Sums aggregation path does not
// undercount.
func TestReconcileLostSum(t *testing.T) {
	dir := t.TempDir()
	opt := Options{JoinParts: 100, SegmentRaw: 256, FrameBytes: 128} // JoinParts high so the 8 parts are not joined
	w, err := Open(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	rs := raws(400, 1, 100)
	if err := w.Append(rs); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 400; i += 50 { // eight parts, eight summaries
		seal(t, w, sumRows(rs[i:i+50], i), rs[i+49].Seq)
	}
	w.Close()
	if n := countSums(dir); n != 8 {
		t.Fatalf("setup: %d summaries, want 8", n)
	}

	// Drop one summary file, leaving its part (and checkpoint) durable.
	var removed string
	es, _ := os.ReadDir(dir)
	for _, e := range es {
		if strings.HasPrefix(e.Name(), "sums-") {
			removed = e.Name()
			if err := os.Remove(filepath.Join(dir, removed)); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if countSums(dir) != 7 {
		t.Fatalf("expected 7 summaries after the drop")
	}

	// Reopen: reconcileSums rebuilds the lost summary from its still-durable part.
	w, err = Open(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if n := countSums(dir); n != 8 {
		t.Fatalf("reconcile left %d summaries, want 8", n)
	}
	if _, err := os.Stat(filepath.Join(dir, removed)); err != nil {
		t.Fatalf("lost summary %s was not rebuilt: %v", removed, err)
	}

	// The Sums path matches a full scan again: no undercount.
	rd, _ := NewReader(dir)
	defer rd.Close()
	spec := AggSpec{Table: "readings", Buckets: []BucketSpec{{Kind: "time", Interval: 5 * 60e6}},
		Metrics: []MetricSpec{{Kind: "count"}, {Kind: "sum", Field: "temp"}}}
	full, err := Agg(map[string]*Reader{"a": rd}, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	spec.Sums = true
	sums, err := Agg(map[string]*Reader{"a": rd}, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	if sums.N != 400 || sums.N != full.N {
		t.Fatalf("after reconcile: sums N=%d, full N=%d, want 400", sums.N, full.N)
	}
}
