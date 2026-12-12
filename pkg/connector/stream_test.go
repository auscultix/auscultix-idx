package connector

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"auscultix-idx/pkg/streamstore"
)

func TestStreamRequests(t *testing.T) {
	base := t.TempDir()
	c, err := Open(filepath.Join(base, "idx"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	dir := filepath.Join(base, "streams", "1")
	w, err := streamstore.Open(dir, streamstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	w.Conn(streamstore.ConnEvent{ID: 1, Ev: "open", Transport: "tcp", A: "Host-A:1", B: "b:2"})
	rs := make([]streamstore.Raw, 30)
	for i := range rs {
		rs[i] = streamstore.Raw{Conn: 1, Dir: uint8(i & 1), T: int64(i), Data: []byte(fmt.Sprintf(`{"v":%d}`, i))}
	}
	w.Append(rs)
	rows := make([]streamstore.Row, 30)
	for i := range rows {
		rows[i] = streamstore.Row{Conn: 1, T: int64(i), RawFrom: rs[i].Seq, RawTo: rs[i].Seq, Proto: "p", Name: []string{"Read", "write"}[i%2], State: "ok", Fields: rs[i].Data}
	}
	w.AddRows(rows)
	w.Seal(streamstore.Checkpoint{Upto: 30})
	w.SetMeta("tally", []byte(`{"row_n":30}`))
	defer w.Close()

	call := func(req map[string]any) map[string]any {
		req["dir"] = dir
		b, _ := json.Marshal(req)
		var out map[string]any
		json.Unmarshal(c.dispatchStream(b), &out)
		if out["ok"] != true {
			t.Fatalf("%v: %v", req, out)
		}
		return out
	}
	r := call(map[string]any{"what": "rows", "desc": true, "limit": 5, "text": "READ"})["rows"].([]any)
	if len(r) != 5 || r[0].(map[string]any)["id"].(float64) != 29 || r[0].(map[string]any)["a"] != "Host-A:1" {
		t.Fatalf("rows %v", r)
	}
	if r := call(map[string]any{"what": "rows", "text": "host-a", "limit": 100})["rows"].([]any); len(r) != 30 {
		t.Fatalf("text in the address: %d", len(r))
	}
	side := 1
	raw := call(map[string]any{"what": "raw", "from": 3, "to": 10, "side": side})["raw"].([]any)
	if len(raw) != 4 {
		t.Fatalf("raw %v", raw)
	}
	n := call(map[string]any{"what": "names", "desc": true, "limit": 10})["names"].([]any)
	if len(n) != 2 {
		t.Fatalf("names %v", n)
	}
	if m := call(map[string]any{"what": "meta", "meta": "tally"})["meta"].(map[string]any); m["row_n"].(float64) != 30 {
		t.Fatalf("meta %v", m)
	}
	b, _ := json.Marshal(map[string]any{"what": "rows", "dir": t.TempDir()})
	var out map[string]any
	json.Unmarshal(c.dispatchStream(b), &out)
	if out["ok"] == true {
		t.Fatal("a folder elsewhere was read")
	}
}
