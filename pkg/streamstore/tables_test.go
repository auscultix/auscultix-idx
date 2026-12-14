package streamstore

import (
	"encoding/json"
	"fmt"
	"testing"
)

func TestTableRows(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	rs := raws(300, 1, 1000)
	if err := w.Append(rs); err != nil {
		t.Fatal(err)
	}
	rows := rowsFor(rs)
	for i := range rows {
		switch i % 3 {
		case 1:
			rows[i].Table = "readings"
			rows[i].Vals = []Val{{Name: "temp", Type: 'f', F: float64(i) / 10}, {Name: "dev", Type: 's', S: fmt.Sprint("M-", i%5)}}
			if i%7 == 0 {
				rows[i].Vals = append(rows[i].Vals, Val{Name: "ok", Type: 'b', I: 1})
			}
		case 2:
			rows[i].Table = "alarms"
			rows[i].Vals = []Val{{Name: "code", Type: 'i', I: int64(-i)}, {Name: "at", Type: 't', I: 99}, {Name: "raw", Type: 'x', S: "\x00\x01"}, {Name: "code2", Type: 'i', Null: true}}
		}
	}
	// half in one part, half in another, then joined
	w.AddRows(rows[:150])
	if err := w.Seal(Checkpoint{Upto: 150, States: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	w.AddRows(rows[150:])
	if err := w.Seal(Checkpoint{Upto: 300, States: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	rd, _ := NewReader(dir)
	defer rd.Close()
	check := func() {
		plain := allRows(t, rd, RowQuery{})
		read := allRows(t, rd, RowQuery{Table: "readings"})
		al := allRows(t, rd, RowQuery{Table: "alarms", Desc: true})
		all := allRows(t, rd, RowQuery{AnyTable: true})
		if len(plain) != 100 || len(read) != 100 || len(al) != 100 || len(all) != 300 {
			t.Fatalf("counts %d %d %d %d", len(plain), len(read), len(al), len(all))
		}
		for _, r := range plain {
			if r.Table != "" || len(r.Vals) != 0 {
				t.Fatalf("plain row %+v", r)
			}
		}
		r := read[3] // row index 10
		if r.Vals[0].Name != "temp" || r.Vals[0].F != 1.0 || r.Vals[1].S != "M-0" || r.Vals[2].Name != "ok" || !r.Vals[2].Null {
			t.Fatalf("readings %+v", r.Vals)
		}
		if r2 := read[2]; r2.Vals[2].Null || r2.Vals[2].I != 1 { // row 7 has ok
			t.Fatalf("bool value %+v", r2.Vals)
		}
		a := al[len(al)-1] // row index 2
		if a.Vals[0].I != -2 || a.Vals[1].Type != 't' || a.Vals[1].I != 99 || a.Vals[2].S != "\x00\x01" || !a.Vals[3].Null {
			t.Fatalf("alarms %+v", a.Vals)
		}
		if got := allRows(t, rd, RowQuery{Table: "none"}); len(got) != 0 {
			t.Fatal("unknown table")
		}
	}
	check()
	w, err = Open(dir, Options{JoinParts: 2})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if did, err := w.join(); err != nil {
			t.Fatal(err)
		} else if !did {
			break
		}
	}
	w.Close()
	parts, _ := listParts(dir)
	if len(parts) != 1 {
		t.Fatalf("parts after join: %d", len(parts))
	}
	rd2, _ := NewReader(dir)
	defer rd2.Close()
	rd = rd2
	check()
}
