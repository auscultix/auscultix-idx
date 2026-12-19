package streamstore

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"testing"
)

// rows i = 0..n-1 of one folder: plain JSON rows (seq, msg) and every third a "readings" table row (temp, dev).
func aggRows(rs []Raw, from int) []Row {
	rows := rowsFor(rs)
	for k := range rows {
		i := from + k
		rows[k].T = 1_000_000 + int64(i)*1000 // 1 ms apart
		rows[k].Name = []string{"a", "b", "c"}[i%3]
		rows[k].Fields = []byte(fmt.Sprintf(`{"seq":%d,"msg":"hello","in":{"x":%d}}`, i, i%4))
		if i%3 == 1 {
			rows[k].Table = "readings"
			rows[k].Vals = []Val{{Name: "temp", Type: 'f', F: float64(i) / 10}, {Name: "dev", Type: 's', S: fmt.Sprint("M-", i%5)}}
			rows[k].Fields = []byte(fmt.Sprintf(`{"temp":%g,"dev":"M-%d"}`, float64(i)/10, i%5))
		}
	}
	return rows
}

func aggFolder(t *testing.T, dir string, n int) (*Writer, []Raw) {
	t.Helper()
	w, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	rs := raws(n, 1, 1000)
	if err := w.Append(rs); err != nil {
		t.Fatal(err)
	}
	return w, rs
}

func seal(t *testing.T, w *Writer, rows []Row, upto int64) {
	t.Helper()
	w.AddRows(rows)
	if err := w.Seal(Checkpoint{Upto: upto, States: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
}

func TestQuery(t *testing.T) {
	dir := t.TempDir()
	w, rs := aggFolder(t, dir, 300)
	seal(t, w, aggRows(rs, 0), 300)
	defer w.Close()
	rd, _ := NewReader(dir)
	defer rd.Close()
	count := func(q string, rq RowQuery) int {
		m, err := ParseQuery(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		rq.Match = m
		return len(allRows(t, rd, rq))
	}
	all := RowQuery{AnyTable: true}
	for q, want := range map[string]int{
		"":                                  300,
		"name:a":                            100,
		"name:A":                            100,
		"seq >= 290":                        7, // only plain rows have seq
		"seq:[10 to 19]":                    6,
		"seq:[* to 9]":                      7,
		"name:(a or c) and not seq < 150":   50 + 50,
		"name:a or name:b":                  200,
		"name:a seq < 30":                   10,
		"hello":                             200,
		`"HELLO"`:                           200,
		"has:temp":                          100,
		"dev:M-1":                           20,
		"dev:m-*":                           100,
		"temp > 25 and dev != M-0":          (300 - 251 + 2) / 3 * 4 / 5,
		"in.x:3":                            50,
		"dir:1":                             150,
		"state:ok and proto:json-lines":     300,
		"table:readings":                    100,
		"not has:in":                        100,
		"seq != 5":                          199,
		"(name:a or name:b) and (seq < 10)": 4,
		"not seq:5":                         299,
		"seq == 5":                          count("seq = 5", all),
		`"seq":5`:                           count("seq = 5", all),
		`has:"temp" and "dev":M-1`:          20,
	} {
		if got := count(q, all); got != want {
			t.Errorf("%q: %d rows, want %d", q, got, want)
		}
	}
	if got := count("temp > 10", RowQuery{Table: "readings"}); got != 100-34 {
		t.Errorf("table: %d", got)
	}
	for _, bad := range []string{"name:", "(name:a", `"abc`, "seq >", "and name:a", "name:(a b)", "seq:[1 2]", "a ! b"} {
		if _, err := ParseQuery(bad); err == nil {
			t.Errorf("%q: no error", bad)
		} else if _, ok := err.(*QueryError); !ok {
			t.Errorf("%q: %T", bad, err)
		}
	}
}

// A field name with spaces or signs goes in quotes; "has" and "not" in quotes are fields too.
func TestQueryQuotedField(t *testing.T) {
	row := Row{Name: "a", Fields: json.RawMessage(`{"max temp":31.5,"a:b":"x y","has":3,"line no.":"L 1","in":{"x.y":{"z":7}},"말 \"인용\"":1}`)}
	for q, want := range map[string]bool{
		`"max temp" > 30`: true, `"max temp" == 31.5`: true, `"max temp":[0 to 10]`: false, `has:"max temp"`: true, `not has:"min temp"`: true,
		`"a:b":"x y"`: true, `"a:b":(z or x*)`: true, `"has":3`: true, `"line no.":"L 1"`: true, `in.x.y.z:7`: true, `has:in.x.z`: false, `"말 \"인용\"" = 1`: true, `"max temp"`: true, `"x y"`: true,
		// a quoted numeric value compares numerically, like its bare form (has: is the reserved
		// field-exists operator, so the colon form is checked on a non-reserved field instead)
		`"max temp" == "31.5"`: true, `"max temp" > "30"`: true, `"max temp":"31.5"`: true, `has = "3"`: true, `has != "9"`: true, `has = "9"`: false,
	} {
		m, err := ParseQuery(q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
		} else if got := m(&row); got != want {
			t.Errorf("%s: %v", q, got)
		}
	}
	for _, bad := range []string{`"max temp":`, `"max temp" >`, `has:`, `a === 3`} {
		if _, err := ParseQuery(bad); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
}

func aggSpec() AggSpec {
	return AggSpec{AnyTable: true, TFrom: 1_000_000, Buckets: []BucketSpec{{Kind: "time", Interval: 10_000}, {Kind: "terms", Field: "name", Size: 2}},
		Metrics: []MetricSpec{{Kind: "count"}, {Kind: "sum", Field: "seq"}, {Kind: "avg", Field: "seq"}, {Kind: "min", Field: "seq"}, {Kind: "max", Field: "seq"},
			{Kind: "distinct", Field: "name"}, {Kind: "pctl", Field: "seq", P: 50}, {Kind: "last", Field: "seq"}}}
}

// same compares two results without the parts that tell how they were made.
func same(t *testing.T, a, b *AggResult) {
	t.Helper()
	x, y := *a, *b
	x.Scanned, y.Scanned, x.Resumed, y.Resumed, x.State, y.State, x.Upto, y.Upto = 0, 0, false, false, "", "", 0, 0 // upto: only rows read count
	// buckets after the last row are filled up to now, which differs between the calls
	cut := func(r *AggResult) {
		for len(r.Buckets) > 0 && r.Buckets[len(r.Buckets)-1].N == 0 {
			r.Buckets = r.Buckets[:len(r.Buckets)-1]
		}
	}
	cut(&x)
	cut(&y)
	jx, _ := json.Marshal(x)
	jy, _ := json.Marshal(y)
	if string(jx) != string(jy) {
		t.Fatalf("differ:\n%s\n%s", jx, jy)
	}
}

func TestAggResume(t *testing.T) {
	dir := t.TempDir()
	w, rs := aggFolder(t, dir, 301)
	defer w.Close()
	rows := aggRows(rs, 0)
	seal(t, w, rows[:150], 150)
	rd, _ := NewReader(dir)
	defer rd.Close()
	rds := map[string]*Reader{"1": rd}
	spec := aggSpec()

	first, err := Agg(rds, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	if first.N != 150 || first.Upto != 150 || first.Resumed {
		t.Fatalf("%+v", first)
	}
	b := first.Buckets[0] // rows 0..9: a b c a b c a b c a → top 2: a (4), b (3), other c (3); seq only in plain rows 0 2 3 5 6 8 9
	if b.N != 10 || b.V[0] != int64(10) || b.V[1] != 33.0 || b.V[2] != 33.0/7 || b.V[3] != 0.0 || b.V[4] != 9.0 || b.V[5] != int64(3) || b.V[7] != 9.0 {
		t.Fatalf("bucket %+v", b)
	}
	if p := b.V[6].(float64); math.Abs(p-5) > 0.1 {
		t.Fatalf("median %v", p)
	}
	if len(b.Sub.Buckets) != 2 || b.Sub.Buckets[0].Key != "a" || b.Sub.Buckets[0].N != 4 || b.Sub.Other != 3 {
		t.Fatalf("terms %+v", b.Sub)
	}

	// more rows, one of them late: its time falls in the first bucket
	more := rows[150:]
	more[len(more)-1].T = 1_000_000 + 5_000
	seal(t, w, more, 301)
	next, err := Agg(rds, spec, first.State)
	if err != nil {
		t.Fatal(err)
	}
	if !next.Resumed || next.Scanned != 151 || next.Upto != 301 || next.Buckets[0].N != 11 {
		t.Fatalf("resumed %v scanned %d upto %d first bucket %d", next.Resumed, next.Scanned, next.Upto, next.Buckets[0].N)
	}
	full, _ := Agg(rds, spec, "")
	same(t, next, full)

	// nothing new: nothing read
	again, _ := Agg(rds, spec, next.State)
	if !again.Resumed || again.Scanned != 0 {
		t.Fatalf("again %+v", again.Scanned)
	}
	same(t, again, full)

	// the window moves on: early buckets go, the totals follow
	moved := spec
	moved.TFrom = 1_000_000 + 105_000 // → 1_100_000, on a bucket edge
	m, _ := Agg(rds, moved, again.State)
	mf, _ := Agg(rds, moved, "")
	if !m.Resumed || m.Buckets[0].Num == nil || *m.Buckets[0].Num != 1_100_000 {
		t.Fatalf("moved %+v", m.Buckets[0])
	}
	same(t, m, mf)

	// another query, or rows made again: counted from the start
	other := spec
	other.Query = "name:a"
	if o, _ := Agg(rds, other, again.State); o.Resumed || o.N != 101 {
		t.Fatalf("other query %v %d", o.Resumed, o.N)
	}
	if err := w.ForgetRows(); err != nil {
		t.Fatal(err)
	}
	seal(t, w, aggRows(rs, 0)[:10], 301)
	if r, _ := Agg(rds, spec, again.State); r.Resumed || r.N != 10 {
		t.Fatalf("after forget %v %d", r.Resumed, r.N)
	}
}

func TestAggKinds(t *testing.T) {
	d1, d2 := t.TempDir(), t.TempDir()
	w1, rs1 := aggFolder(t, d1, 300)
	defer w1.Close()
	seal(t, w1, aggRows(rs1, 0), 300)
	w2, rs2 := aggFolder(t, d2, 300)
	defer w2.Close()
	seal(t, w2, aggRows(rs2, 0), 300)
	a, _ := NewReader(d1)
	defer a.Close()
	b, _ := NewReader(d2)
	defer b.Close()
	one := map[string]*Reader{"1": a}
	two := map[string]*Reader{"1": a, "2": b}

	f := func(x float64) *float64 { return &x }
	spec := AggSpec{Table: "readings", Query: "dev:(M-1 or M-2)", Buckets: []BucketSpec{{Kind: "ranges", Field: "temp", Ranges: []AggRange{{To: f(10)}, {From: f(10), To: f(20), Key: "mid"}, {From: f(20)}}}},
		Metrics: []MetricSpec{{Kind: "count"}, {Kind: "max", Field: "temp"}}}
	r, err := Agg(one, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	if r.N != 40 || len(r.Buckets) != 3 || r.Buckets[0].Key != "*–10" || r.Buckets[1].Key != "mid" || r.Buckets[0].N+r.Buckets[1].N+r.Buckets[2].N != 40 {
		t.Fatalf("ranges %+v", r)
	}
	r2, _ := Agg(two, spec, "")
	if r2.N != 80 || r2.Buckets[1].N != 2*r.Buckets[1].N || !reflect.DeepEqual(r2.V, []any{int64(80), r.V[1]}) {
		t.Fatalf("two folders %+v", r2)
	}
	h, _ := Agg(one, AggSpec{AnyTable: true, Buckets: []BucketSpec{{Kind: "histogram", Field: "seq", Interval: 100}}, Metrics: []MetricSpec{{Kind: "count"}}}, "")
	if len(h.Buckets) != 3 || *h.Buckets[1].Num != 100 || h.Buckets[1].N != 66 || h.Missing != 100 {
		t.Fatalf("histogram %+v missing %d", h.Buckets, h.Missing)
	}
	d, _ := Agg(two, AggSpec{AnyTable: true, Metrics: []MetricSpec{{Kind: "distinct", Field: "seq"}, {Kind: "pctl", Field: "seq", P: 90}}}, "")
	if n := d.V[0].(int64); n < 190 || n > 210 { // 200 seq values (only plain rows have seq)
		t.Fatalf("distinct %d", n)
	}
	if p := d.V[1].(float64); math.Abs(p-270) > 5 {
		t.Fatalf("p90 %v", p)
	}
	if _, err := Agg(one, AggSpec{AnyTable: true, Buckets: []BucketSpec{{Kind: "terms", Field: "seq", Size: 5}, {Kind: "terms", Field: "msg"}, {Kind: "histogram", Field: "in.x", Interval: 1}}}, ""); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []AggSpec{{Buckets: []BucketSpec{{Kind: "time"}}}, {Buckets: []BucketSpec{{Kind: "terms", Field: "a", Size: 501}}}, {Metrics: []MetricSpec{{Kind: "sum"}}}, {Query: "a:"}} {
		if _, err := Agg(one, bad, ""); err == nil {
			t.Errorf("%+v: no error", bad)
		}
	}
	if _, err := Agg(one, AggSpec{AnyTable: true, TFrom: 1500, TTo: 1e12, Buckets: []BucketSpec{{Kind: "time", Interval: 1000}}}, ""); err != ErrAggTooMany {
		t.Errorf("too many buckets: %v", err)
	}
}

// TestSumsTermsCapSplit: when a text column has more distinct values than the summary cap
// (MaxSumValues), the dropped values are reported as Other, not Missing. Missing stays the count of
// rows that truly lacked the field — the same split the scan path makes.
func TestSumsTermsCapSplit(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var rows []Row
	id := int64(0)
	add := func(at int64, vals []Val) {
		id++
		rows = append(rows, Row{ID: id, T: 1_000_000 + at, Table: "t", Fields: []byte(`{}`), Vals: vals})
	}
	nDistinct := MaxSumValues + 50 // 150: 100 kept, 50 dropped by the cap
	for i := 0; i < nDistinct; i++ {
		add(int64(i), []Val{{Name: "k", Type: 's', S: fmt.Sprintf("v%03d", i)}})
	}
	nMissing := 30
	for i := 0; i < nMissing; i++ {
		add(int64(500+i), []Val{{Name: "other", Type: 's', S: "z"}}) // no "k" field
	}
	w.AddRows(rows)
	if err := w.Seal(Checkpoint{Upto: int64(len(rows)), States: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	rd, err := NewReader(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	size := 5
	spec := AggSpec{Sums: true, Table: "t", Buckets: []BucketSpec{{Kind: "terms", Field: "k", Size: size}}, Metrics: []MetricSpec{{Kind: "count"}}}
	r, err := Agg(map[string]*Reader{"1": rd}, spec, "")
	if err != nil {
		t.Fatal(err)
	}
	total := int64(nDistinct + nMissing)
	if r.N != total {
		t.Fatalf("N = %d, want %d", r.N, total)
	}
	if r.Missing != int64(nMissing) {
		t.Errorf("Missing = %d, want %d (cap-dropped terms must not count as missing)", r.Missing, nMissing)
	}
	// top `size` shown; every other present term (incl. the cap-dropped 50) is Other
	wantOther := int64(nDistinct - size)
	if r.Other != wantOther {
		t.Errorf("Other = %d, want %d", r.Other, wantOther)
	}
	var shown int64
	for _, b := range r.Buckets {
		shown += b.N
	}
	if shown+r.Other+r.Missing != total {
		t.Errorf("shown(%d)+other(%d)+missing(%d) != total(%d)", shown, r.Other, r.Missing, total)
	}
}
