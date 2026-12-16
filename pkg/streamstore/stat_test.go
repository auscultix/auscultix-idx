package streamstore

import (
	"encoding/json"
	"testing"
)

// Columns that come and go, and values whose type changes: nothing is lost, also after parts are joined.
func TestFlexibleColumns(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	rs := raws(8, 1, 1000)
	if err := w.Append(rs); err != nil {
		t.Fatal(err)
	}
	rows := rowsFor(rs)
	vals := [][]Val{
		{{Name: "v", Type: 's', Null: true}, {Name: "n", Type: 'i', I: 20}},
		{{Name: "v", Type: 'i', I: 1}, {Name: "n", Type: 'f', F: 20.5}},
		{{Name: "v", Type: 'i', I: 2}, {Name: "extra", Type: 's', S: "a"}},
		{{Name: "v", Type: 'i', I: 3}},
		{{Name: "v", Type: 's', S: "off"}, {Name: "late", Type: 'b', I: 1}},
		{{Name: "v", Type: 'b', I: 1}},
	}
	for i, v := range vals {
		rows[i].Table, rows[i].Vals = "flex", v
	}
	for _, cut := range [][2]int{{0, 4}, {4, 8}} {
		w.AddRows(rows[cut[0]:cut[1]])
		if err := w.Seal(Checkpoint{Upto: int64(cut[1]), States: json.RawMessage(`{}`)}); err != nil {
			t.Fatal(err)
		}
	}
	rd, _ := NewReader(dir)
	defer rd.Close()
	got := func(i int, name string) any {
		r := allRows(t, rd, RowQuery{Table: "flex"})[i]
		for k := range r.Vals {
			if r.Vals[k].Name == name {
				return valAny(&r.Vals[k])
			}
		}
		return "none"
	}
	if got(0, "v") != nil || got(1, "v") != 1.0 || got(0, "n") != 20.0 || got(1, "n") != 20.5 || got(2, "extra") != "a" || got(4, "v") != "off" || got(5, "v") != "true" {
		t.Fatalf("values %v %v %v %v %v %v %v", got(0, "v"), got(1, "v"), got(0, "n"), got(1, "n"), got(2, "extra"), got(4, "v"), got(5, "v"))
	}
	ts, err := rd.Tables()
	if err != nil || len(ts) != 2 {
		t.Fatalf("%v %+v", err, ts)
	}
	if p := ts[0]; p.Name != "" || p.Rows != 2 || p.Bytes != 0 || p.Sums || len(p.Cols) != 0 {
		t.Fatalf("plain %+v", p)
	}
	f := ts[1]
	if f.Name != "flex" || f.Rows != 6 || f.Parts != 2 || f.Indexed != 2 || f.Bytes == 0 || !f.Sums || len(f.Cols) != 4 {
		t.Fatalf("flex %+v", f)
	}
	if v := f.Cols[0]; v.Name != "v" || v.Type != "s" || v.Parts != 2 {
		t.Fatalf("v %+v", v)
	}
	if n := f.Cols[1]; n.Type != "f" || n.Parts != 1 {
		t.Fatalf("n %+v", n)
	}
	if _, err := w.join(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got(1, "n") != 20.5 || got(4, "v") != "off" {
		t.Fatal("values after joining")
	}
}
