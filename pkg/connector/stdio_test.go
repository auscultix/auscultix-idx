package connector

import (
	"encoding/json"
	"io"
	"testing"
	"time"
)

func TestServeStdio(t *testing.T) {
	c, err := Open(t.TempDir(), Options{AuthToken: "secret", MaxOpenConns: 4, SessionTTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- c.ServeStdio(inR, outW); outW.Close() }()
	var id uint32
	call := func(op byte, body any) map[string]any {
		t.Helper()
		id++
		raw, _ := json.Marshal(body)
		if err := writeRPCFrameOpt(inW, op, id, raw, false); err != nil {
			t.Fatal(err)
		}
		_, got, payload, err := readRPCFrame(outR)
		if err != nil || got != id {
			t.Fatalf("frame %d: %v (id %d)", id, err, got)
		}
		var m map[string]any
		if err := json.Unmarshal(payload, &m); err != nil {
			t.Fatalf("not JSON (compressed?): %v", err)
		}
		return m
	}
	// no token needed on the pipe
	if r := call(opQuery, map[string]any{"sql": "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"}); r["ok"] != true {
		t.Fatalf("create: %v", r)
	}
	big := make([]any, 0, 400)
	for i := 1; i <= 200; i++ {
		big = append(big, i, "a fairly long value that repeats so a compressor would like it")
	}
	sql := "INSERT INTO t (id, v) VALUES (?, ?)"
	for i := 1; i < 200; i++ {
		sql += ", (?, ?)"
	}
	if r := call(opQuery, map[string]any{"sql": sql, "params": big}); r["ok"] != true {
		t.Fatalf("insert: %v", r)
	}
	r := call(opQuery, map[string]any{"sql": "SELECT * FROM t"}) // > 1 KB: still plain on the pipe
	if rows := r["result"].(map[string]any)["rows"].([]any); len(rows) != 200 {
		t.Fatalf("rows %d", len(rows))
	}
	// a session's open transaction stays in that session: a request without one does not see it
	sess := call(opCreateSession, map[string]any{"clientId": "a"})["session"].(map[string]any)["id"]
	inSess := func(sql string) map[string]any {
		t.Helper()
		r := call(opQuery, map[string]any{"sessionId": sess, "sql": sql})
		if r["ok"] != true {
			t.Fatalf("%s: %v", sql, r)
		}
		return r
	}
	inSess("BEGIN")
	inSess("INSERT INTO t (id, v) VALUES (500, 'x')")
	r = call(opQuery, map[string]any{"sql": "SELECT COUNT(*) AS n FROM t"})
	if n := r["result"].(map[string]any)["rows"].([]any)[0].(map[string]any)["n"]; n != float64(200) {
		t.Fatalf("outside the session: %v rows", n)
	}
	inSess("ROLLBACK")
	inW.Close() // the parent goes away: the server returns
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ServeStdio did not return when its input closed")
	}
}
