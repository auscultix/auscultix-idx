package streamstore

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"testing"
)

func slowContainsFold(hay, needle []byte) bool {
	return bytes.Contains(Lower(string(hay)), needle)
}

func TestContainsFoldSameAsSlow(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	alpha := []byte("aAbB01-\"é:{}")
	for n := 0; n < 20000; n++ {
		hay := make([]byte, rnd.Intn(40))
		for i := range hay {
			hay[i] = alpha[rnd.Intn(len(alpha))]
		}
		var needle []byte
		if len(hay) > 0 && rnd.Intn(2) == 0 { // a piece of hay, in other letter case
			a := rnd.Intn(len(hay))
			needle = append(needle, hay[a:a+rnd.Intn(len(hay)-a)+1]...)
		} else {
			needle = make([]byte, rnd.Intn(5))
			for i := range needle {
				needle[i] = alpha[rnd.Intn(len(alpha))]
			}
		}
		needle = Lower(string(needle))
		if got, want := ContainsFold(hay, needle), slowContainsFold(hay, needle); got != want {
			t.Fatalf("%q in %q: %v, want %v", needle, hay, got, want)
		}
	}
}

func TestGramsNeverMiss(t *testing.T) {
	rnd := rand.New(rand.NewSource(2))
	for n := 0; n < 300; n++ {
		rows := make([]Row, 1+rnd.Intn(9000))
		for i := range rows {
			rows[i] = Row{Name: fmt.Sprintf("Msg%d", rnd.Intn(30)), Fields: []byte(fmt.Sprintf(`{"Dev":%d,"v":"X%x"}`, rnd.Intn(1e6), rnd.Int63()))}
		}
		fs, err := decodeGrams(encodeGrams(rows))
		if err != nil {
			t.Fatal(err)
		}
		if want := (len(rows) + gramRows - 1) / gramRows; len(fs) != want {
			t.Fatalf("%d filters, want %d", len(fs), want)
		}
		for k := 0; k < 50; k++ {
			r := rows[rnd.Intn(len(rows))]
			s := append([]byte(r.Name+" "), r.Fields...)
			a := rnd.Intn(len(s) - 3)
			piece := Lower(string(s[a : a+3+rnd.Intn(min(6, len(s)-a-3)+1)]))
			if bytes.IndexByte(piece, ' ') >= 0 {
				continue
			}
			for b, f := range fs {
				for i := b * gramRows; i < min((b+1)*gramRows, len(rows)); i++ {
					if (ContainsFold(rows[i].Fields, piece) || ContainsFold([]byte(rows[i].Name), piece)) && !mayHave(f, gramsOf(piece)) {
						t.Fatalf("block %d lost %q", b, piece)
					}
				}
			}
		}
	}
}

// Text search gives the same rows as looking at every row, in both orders, with limits, over many parts and blocks.
func TestTextSameAsFullScan(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	const n = 30000
	rs := raws(n, 1, 1000)
	rs2 := raws(n/3, 2, 1000)
	all := append(rs, rs2...)
	if err := w.Append(all); err != nil {
		t.Fatal(err)
	}
	rows := rowsFor(all)
	for i := range rows {
		if i%977 == 0 {
			rows[i].Fields = []byte(fmt.Sprintf(`{"seq":%d,"note":"Rare-Word"}`, i))
		}
	}
	for at := 0; at < len(rows); at += 7000 { // several parts
		w.AddRows(rows[at:min(at+7000, len(rows))])
		if err := w.Seal(Checkpoint{Upto: all[len(all)-1].Seq, States: json.RawMessage(`{}`)}); err != nil {
			t.Fatal(err)
		}
	}
	w.Close()
	rd, _ := NewReader(dir)
	defer rd.Close()
	every := allRows(t, rd, RowQuery{})
	for _, text := range []string{"rare-word", "RARE", "seq\":2999", "nothing-here", "b", "zz", "hello", "\"msg\":\"hello\"}", "7", "c"} {
		for _, desc := range []bool{false, true} {
			for _, conns := range []map[int64]bool{nil, {2: true}} {
				var want []int64
				for _, r := range every {
					if conns[r.Conn] || slowContainsFold(r.Fields, Lower(text)) || slowContainsFold([]byte(r.Name), Lower(text)) {
						want = append(want, r.ID)
					}
				}
				if desc {
					for i, j := 0, len(want)-1; i < j; i, j = i+1, j-1 {
						want[i], want[j] = want[j], want[i]
					}
				}
				for _, limit := range []int{1, 10, 1 << 30} {
					var got []int64
					rd.Rows(RowQuery{Desc: desc, Text: text, TextConns: conns}, func(r *Row) bool {
						got = append(got, r.ID)
						return len(got) < limit
					})
					w := want
					if len(w) > limit {
						w = w[:limit]
					}
					if fmt.Sprint(got) != fmt.Sprint(w) {
						t.Fatalf("%q desc=%v conns=%v limit=%d: %d rows, want %d", text, desc, conns, limit, len(got), len(w))
					}
				}
			}
		}
	}
}
