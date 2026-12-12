package columnar

import (
	"fmt"
	"math"
	"strconv"
	"testing"
)

func sampleRows(n int) ([]RowInput, map[string][]*string) {
	rows := make([]RowInput, n)
	want := map[string][]*string{}
	set := func(col string, i int, v string) {
		if want[col] == nil {
			want[col] = make([]*string, n)
		}
		vv := v
		want[col][i] = &vv
		rows[i].Fields[col] = v
	}
	for i := range rows {
		rows[i] = RowInput{DocID: uint64(i + 1), Fields: map[string]string{}}
		set("id", i, strconv.Itoa(i+1))
		if i%9 != 0 {
			set("delta", i, strconv.FormatInt(int64(math.MaxInt64/3)*int64(i%5-2), 10)) // big jumps, negatives
		}
		set("kind", i, []string{"serial", "http", "", "Ünicode", "db"}[i%5]) // "" is a value, not NULL
		if i%3 == 0 {
			set("note", i, fmt.Sprintf("free text %d %x", i, i*7919)) // plain
		}
		set("mix", i, []string{"10", "9.5", "abc", "-0", "007"}[i%5]) // not canonical ints
	}
	return rows, want
}

func TestRoundTripAndPages(t *testing.T) {
	const n = PageRows*2 + 123
	rows, want := sampleRows(n)
	dir := t.TempDir()
	if _, err := Write(dir, rows); err != nil {
		t.Fatal(err)
	}
	r, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	kinds := map[string]string{"id": kindInt, "delta": kindInt, "kind": kindDict, "note": kindPlain, "mix": kindDict}
	for col, w := range want {
		if got := r.col(col).Kind; got != kinds[col] {
			t.Fatalf("%s kind %s want %s", col, got, kinds[col])
		}
		if len(r.Pages(col)) != 3 {
			t.Fatalf("%s pages %d", col, len(r.Pages(col)))
		}
		cd, err := r.ReadColumn(col)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ {
			v, ok := cd.ValueAt(i)
			if (w[i] != nil) != ok || (ok && v != *w[i]) {
				t.Fatalf("%s row %d: got %q,%v want %v", col, i, v, ok, w[i])
			}
		}
		part, err := r.ReadPages(col, func(p int) bool { return p == 1 })
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ {
			v, ok := part.ValueAt(i)
			inPage := i >= PageRows && i < 2*PageRows
			if !inPage && ok {
				t.Fatalf("%s row %d decoded outside page", col, i)
			}
			if inPage && ((w[i] != nil) != ok || (ok && v != *w[i])) {
				t.Fatalf("%s partial row %d: %q", col, i, v)
			}
		}
	}
	p := r.Pages("id")
	if !p[0].Num || p[0].NMin != 1 || p[0].NMax != PageRows || p[2].NMin != 2*PageRows+1 {
		t.Fatalf("id stats %+v", p)
	}
	if k := r.Pages("kind")[0]; k.Num || !k.Text || k.SMin != "" || k.SMax != "ünicode" {
		t.Fatalf("kind page stats %+v", k) // "" and words: none parse as numbers, so Text
	}
	if !r.MayContain("kind", "SERIAL") || !r.MayContain("id", "77") {
		t.Fatal("bloom lost a value")
	}
	miss := 0
	for i := 0; i < 1000; i++ {
		if r.MayContain("note", fmt.Sprintf("absent %d", i)) {
			miss++
		}
	}
	if miss > 50 {
		t.Fatalf("bloom false positives %d/1000", miss)
	}
	if !r.Exact("kind") || r.PageSize() != PageRows {
		t.Fatal("exact/page size")
	}
}

func TestPayloadColumnsAreNotExact(t *testing.T) {
	dir := t.TempDir()
	rows := []RowInput{{DocID: 1, Fields: map[string]string{"a": "x"}, Payload: []byte(`{"b": 1e21, "c": {"d": 1}}`)}}
	if _, err := Write(dir, rows); err != nil {
		t.Fatal(err)
	}
	r, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if !r.Exact("a") || r.Exact("b") || r.Exact("c") {
		t.Fatalf("exact a=%v b=%v c=%v", r.Exact("a"), r.Exact("b"), r.Exact("c"))
	}
}

func TestReadsVersion1(t *testing.T) {
	rows, want := sampleRows(500)
	dir := t.TempDir()
	if _, err := writeV1(dir, rows); err != nil {
		t.Fatal(err)
	}
	r, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.PageSize() != 0 || r.Pages("id") != nil || r.Exact("id") || !r.MayContain("id", "nope") {
		t.Fatal("version 1 reader claims version 2 features")
	}
	cd, err := r.ReadColumn("id")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		if v, ok := cd.ValueAt(i); !ok || v != *want["id"][i] {
			t.Fatalf("v1 row %d %q", i, v)
		}
	}
	if z, ok := r.Zone("id"); !ok || !z.IsNumeric || z.Max != 500 {
		t.Fatalf("v1 zone %+v", z)
	}
}
