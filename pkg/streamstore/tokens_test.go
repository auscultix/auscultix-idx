package streamstore

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"auscultix-idx/pkg/tokenizer"
)

func testTokens(t *testing.T) TokenSet {
	t.Helper()
	ts, err := CompileTokens([]TokenDef{
		{Name: "ip", Fields: []string{"msg", "src"}, Analyzer: tokenizer.Spec{Tokenizer: "pattern", Options: map[string]string{"pattern": `\b(\d{1,3}(?:\.\d{1,3}){3})\b`, "mode": "match"}}},
		{Name: "word", Fields: []string{"msg"}, Analyzer: tokenizer.Spec{Tokenizer: "word", Filters: []string{"lower"}}},
		{Name: "tri", Fields: []string{"msg"}, Analyzer: tokenizer.Spec{Tokenizer: "ngram", Filters: []string{"lower"}, Options: map[string]string{"min": "3", "max": "3"}}},
		{Name: "code", Fields: []string{"msg"}, Analyzer: tokenizer.Spec{Tokenizer: "pattern", Options: map[string]string{"pattern": `ERR-\d+`, "mode": "match"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

func TestTokenRulesChecked(t *testing.T) {
	bad := []TokenDef{
		{Name: "Bad", Fields: []string{"a"}, Analyzer: tokenizer.Spec{Tokenizer: "word"}},
		{Name: "x", Analyzer: tokenizer.Spec{Tokenizer: "word"}},
		{Name: "x", Fields: []string{"a"}, Analyzer: tokenizer.Spec{Tokenizer: "pattern", Options: map[string]string{"pattern": "("}}},
		{Name: "x", Fields: []string{"a"}, Analyzer: tokenizer.Spec{Tokenizer: "nope"}},
	}
	for _, d := range bad {
		if _, err := CompileTokens([]TokenDef{d}); err == nil {
			t.Fatalf("%+v: no error", d)
		}
	}
	two := TokenDef{Name: "a", Fields: []string{"a"}, Analyzer: tokenizer.Spec{Tokenizer: "word"}}
	if _, err := CompileTokens([]TokenDef{two, two}); err == nil {
		t.Fatal("same name twice")
	}
}

func TestTokenQueries(t *testing.T) {
	ts := testTokens(t)
	row := func(msg, src string) *Row {
		b, _ := json.Marshal(map[string]any{"msg": msg, "src": src, "n": 5})
		return &Row{Name: "log", Fields: b}
	}
	r := row("Login failed from 10.0.0.5 code ERR-1042 로그인실패", "192.168.1.9")
	cases := map[string]bool{
		`tok.ip:10.0.0.5`: true, `tok.ip:192.168.1.9`: true, `tok.ip:10.0.0.6`: false, `tok.ip:10.0.*`: true, `tok.ip=10.0.0.5`: true,
		`tok.word:LOGIN`: true, `tok.word:log`: false, `tok.word:log*`: true,
		`tok.tri:"인실패"`: true, `tok.tri:"로그인실"`: true, `tok.tri:"ailed fr"`: true, `tok.tri:"로그아웃"`: false,
		`tok.code:ERR-1042`: true, `tok.code:err-1042`: false,
		`tok.ip:(1.1.1.1 or 10.0.0.5)`: true, `not tok.ip:10.0.0.5`: false, `tok.ip:1.1.1.1 or tok.word:failed`: true,
	}
	for q, want := range cases {
		m, _, err := ParseQueryTokens(q, ts)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got := m(r); got != want {
			t.Errorf("%s: %v, want %v", q, got, want)
		}
	}
	if _, _, err := ParseQueryTokens(`tok.none:x`, ts); err == nil {
		t.Fatal("unknown token")
	}
	if _, _, err := ParseQueryTokens(`tok.ip:x`, nil); err == nil {
		t.Fatal("no rules")
	}
	if got := ts.Of("ip", r); !reflect.DeepEqual(got, []string{"10.0.0.5", "192.168.1.9"}) {
		t.Fatalf("Of: %v", got)
	}
}

func TestTokenNeed(t *testing.T) {
	ts := testTokens(t)
	for q, want := range map[string]int{
		`tok.ip:10.0.0.5`: 1, `tok.ip:10.0.0.5 and tok.code:ERR-1`: 2, `tok.ip:10.0.0.5 or tok.code:ERR-1`: 0,
		`not tok.ip:10.0.0.5`: 0, `name:log and (tok.ip:1.2.3.4 or tok.word:abc)`: 0, `tok.ip:(1.1.1.1 or 2.2.2.2)`: 0,
		`tok.word:ab`: 0, `tok.word:"a\"bc"`: 0, `(tok.ip:10.0.0.5) and name:x`: 1,
	} {
		_, need, err := ParseQueryTokens(q, ts)
		if err != nil {
			t.Fatal(q, err)
		}
		if len(need) != want {
			t.Errorf("%s: need %q, want %d", q, need, want)
		}
	}
}

// The filters may only skip blocks that hold no chosen row: a search with Need finds what a full scan finds.
func TestTokenNeedNeverMisses(t *testing.T) {
	ts := testTokens(t)
	dir := t.TempDir()
	w, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	rnd := rand.New(rand.NewSource(3))
	words := []string{"Login", "failed", "로그인실패", "timeout", "ok", "Sensor", "재시도"}
	var rows []Row
	for i := 0; i < 30000; i++ {
		msg := fmt.Sprintf("%s from 10.0.%d.%d %s ERR-%d", words[rnd.Intn(len(words))], rnd.Intn(4), rnd.Intn(250), words[rnd.Intn(len(words))], rnd.Intn(5000))
		b, _ := json.Marshal(map[string]any{"msg": msg, "src": fmt.Sprintf("192.168.%d.%d", rnd.Intn(3), rnd.Intn(250))})
		rows = append(rows, Row{Conn: 1, T: int64(i), RawFrom: int64(i + 1), RawTo: int64(i + 1), Proto: "json-lines", Name: "log", State: "ok", Fields: b})
	}
	w.AddRows(rows)
	if err := w.Seal(Checkpoint{Upto: int64(len(rows))}); err != nil {
		t.Fatal(err)
	}
	w.Close()
	rd, _ := NewReader(dir)
	defer rd.Close()
	for _, q := range []string{`tok.ip:10.0.2.17`, `tok.code:ERR-4999`, `tok.tri:"로그인실"`, `tok.word:sensor and tok.ip:10.0.1.*`, `tok.ip:192.168.2.200`} {
		m, need, err := ParseQueryTokens(q, ts)
		if err != nil {
			t.Fatal(err)
		}
		fast := allRows(t, rd, RowQuery{AnyTable: true, Match: m, Need: need})
		slow := allRows(t, rd, RowQuery{AnyTable: true, Match: m})
		if len(fast) != len(slow) {
			t.Fatalf("%s: %d with filters, %d without", q, len(fast), len(slow))
		}
		t.Logf("%s: %d rows, need %q", q, len(fast), need)
	}
}

// A terms bucket of tok.<name> counts a row once under each of its tokens; rows without one are missing.
func TestTokenTermsAgg(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	msgs := []string{"from 10.0.0.1 to 10.0.0.2", "from 10.0.0.1", "no address", "10.0.0.3 and 10.0.0.1 and 10.0.0.1"}
	var rows []Row
	for i, m := range msgs {
		b, _ := json.Marshal(map[string]any{"msg": m})
		rows = append(rows, Row{Conn: 1, T: int64(i + 1), RawFrom: int64(i + 1), RawTo: int64(i + 1), Name: "log", Fields: b})
	}
	w.AddRows(rows)
	if err := w.Seal(Checkpoint{Upto: int64(len(rows))}); err != nil {
		t.Fatal(err)
	}
	w.Close()
	rd, _ := NewReader(dir)
	defer rd.Close()
	ip := TokenDef{Name: "ip", Fields: []string{"msg"}, Analyzer: tokenizer.Spec{Tokenizer: "pattern", Options: map[string]string{"pattern": `\d+\.\d+\.\d+\.\d+`, "mode": "match"}}}
	r, err := Agg(map[string]*Reader{"1": rd}, AggSpec{AnyTable: true, Tokens: []TokenDef{ip}, Buckets: []BucketSpec{{Kind: "terms", Field: "tok.ip", Size: 10}}, Metrics: []MetricSpec{{Kind: "count"}}}, "")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, b := range r.Buckets {
		got[b.Key] = b.N
	}
	if r.N != 4 || r.Missing != 1 || !reflect.DeepEqual(got, map[string]int64{"10.0.0.1": 3, "10.0.0.2": 1, "10.0.0.3": 1}) || r.Buckets[0].Key != "10.0.0.1" {
		t.Fatalf("%+v %v", r, got)
	}
	if _, err := Agg(map[string]*Reader{"1": rd}, AggSpec{AnyTable: true, Buckets: []BucketSpec{{Kind: "terms", Field: "tok.ip", Size: 10}}}, ""); err == nil {
		t.Fatal("unknown token in a bucket")
	}
}
