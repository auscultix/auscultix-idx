package tokenizer

import (
	"bytes"
	"math/rand"
	"strings"
	"testing"
)

func terms(t *testing.T, sp Spec, v string) string {
	t.Helper()
	a, err := Compile(sp)
	if err != nil {
		t.Fatalf("%+v: %v", sp, err)
	}
	return strings.Join(a.Terms([]byte(v)), "|")
}

func TestAnalyzers(t *testing.T) {
	cases := []struct {
		sp   Spec
		in   string
		want string
	}{
		{Builtin["word"], "Pump-01 경보 발생, CODE=7", "pump|01|경보|발생|code|7"},
		{Builtin["whitespace"], "A b  C", "a|b|c"},
		{Builtin["keyword"], "Same Value", "same value"},
		{Builtin["trigram"], "AbcD", "abc|bcd"},
		{Builtin["bigram"], "보안시험", "보안|안시|시험"},
		{Builtin["bytes3"], "A\x00\xffb", "a\x00\xff|\x00\xffb"},
		{Spec{Tokenizer: "ngram", Options: map[string]string{"min": "1", "max": "2"}}, "abc", "a|b|c|ab|bc"},
		{Spec{Tokenizer: "pattern", Options: map[string]string{"pattern": `[\s,;=]+`}, Filters: []string{"lower", "stop", "length"}}.with("stopwords", "the").with("min_len", "2"), "The SRC=10.0.0.1; dst = x", "src|10.0.0.1|dst"},
		{Spec{Tokenizer: "pattern", Options: map[string]string{"pattern": `id=(\d+)`, "mode": "match"}}, "id=1 x id=22", "1|22"},
		{Spec{Tokenizer: "whitespace", Filters: []string{"compound"}}, "a-b_cd x", "a-b_cd|x|cd"},
		{Spec{Tokenizer: "keyword", Filters: []string{"truncate"}, Options: map[string]string{"max_len": "4"}}, "가나다", "가"},
		{Builtin["standard"], "Error in pump-01", "error|in|pump-01|pump|01"},
	}
	for _, c := range cases {
		if got := terms(t, c.sp, c.in); got != c.want {
			t.Errorf("%s %v on %q: got %q want %q", c.sp.Tokenizer, c.sp.Filters, c.in, got, c.want)
		}
	}
	for _, bad := range []Spec{
		{Tokenizer: "nope"},
		{Tokenizer: "pattern"},
		{Tokenizer: "pattern", Options: map[string]string{"pattern": "("}},
		{Tokenizer: "ngram", Options: map[string]string{"min": "3", "max": "2"}},
		{Tokenizer: "ngram", Options: map[string]string{"min": "x"}},
		{Tokenizer: "word", Filters: []string{"stem"}},
		{Tokenizer: "word", Filters: []string{"stop"}},
	} {
		if _, err := Compile(bad); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
}

func (s Spec) with(k, v string) Spec {
	o := map[string]string{}
	for a, b := range s.Options {
		o[a] = b
	}
	o[k] = v
	s.Options = o
	return s
}

// Every value that contains a needle (ignoring case, as CONTAINS does) has all of the needle's
// substring terms; otherwise the index would lose rows.
func TestSubstringTermsAreSound(t *testing.T) {
	rng := rand.New(rand.NewSource(5))
	alpha := []rune("aAbB가나\x00-")
	gen := func(n int) string {
		r := make([]rune, n)
		for i := range r {
			r[i] = alpha[rng.Intn(len(alpha))]
		}
		return string(r)
	}
	for _, sp := range []Spec{Builtin["trigram"], Builtin["bigram"], Builtin["bytes3"], Builtin["bytes4"], {Tokenizer: "ngram", Filters: []string{"lower"}, Options: map[string]string{"min": "2", "max": "4"}}} {
		a, err := Compile(sp)
		if err != nil {
			t.Fatal(err)
		}
		checked := 0
		for i := 0; i < 3000; i++ {
			val := gen(rng.Intn(20))
			needle := gen(1 + rng.Intn(6))
			if rng.Intn(2) == 0 && len(val) > 3 { // a real substring, in other case
				rs := []rune(val)
				s := rng.Intn(len(rs))
				e := s + 1 + rng.Intn(len(rs)-s)
				needle = strings.ToUpper(string(rs[s:e]))
			}
			ts, ok := a.SubstringTerms([]byte(needle), true)
			if !ok || !strings.Contains(strings.ToLower(val), strings.ToLower(needle)) {
				continue
			}
			have := map[string]bool{}
			for _, x := range a.Terms([]byte(val)) {
				have[x] = true
			}
			for _, x := range ts {
				if !have[x] {
					t.Fatalf("%s: %q contains %q but lacks term %q", sp.Name, val, needle, x)
				}
			}
			checked++
		}
		if checked < 50 {
			t.Fatalf("%s: only %d checks", sp.Name, checked)
		}
	}
	a, _ := Compile(Builtin["word"])
	if _, ok := a.SubstringTerms([]byte("abc"), true); ok {
		t.Fatal("word analyzer claimed substring support")
	}
	b, _ := Compile(Spec{Tokenizer: "bytes", Options: map[string]string{"min": "3"}})
	if _, ok := b.SubstringTerms([]byte("abc"), true); ok {
		t.Fatal("case-sensitive terms used for a case-insensitive search")
	}
	if ts, ok := b.SubstringTerms([]byte{0xde, 0xad, 0xbe, 0xef}, false); !ok || len(ts) != 2 || !bytes.Equal([]byte(ts[0]), []byte{0xde, 0xad, 0xbe}) {
		t.Fatalf("byte needle terms %q %v", ts, ok)
	}
	c, _ := Compile(Builtin["bytes3"])
	if _, ok := c.SubstringTerms([]byte("Ä한"), true); ok {
		t.Fatal("non-ASCII case-insensitive byte search must scan")
	}
}

func TestConfigColumnScopes(t *testing.T) {
	cfg, err := NewConfig("msg", map[string]Spec{"payload": Builtin["bytes3"]})
	if err != nil {
		t.Fatal(err)
	}
	f := cfg.Tokenize([]byte("ABCD"), map[string]string{"msg": "hello world", "other": "zzz"})
	for _, want := range []string{"payload:abc", "payload:bcd", "msg:hello", "hello", "world"} {
		if f[want] == 0 {
			t.Errorf("missing %q in %v", want, f)
		}
	}
	for _, not := range []string{"abcd", "zzz", "other:zzz"} {
		if f[not] != 0 {
			t.Errorf("unexpected %q", not)
		}
	}
	if !cfg.Has("payload") || !cfg.Has("msg") || cfg.Has("other") {
		t.Fatal("Has")
	}
}
