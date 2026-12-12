package match

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestAutomatonFindsEveryOccurrence(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	alpha := []byte("abAB\x00\xff")
	word := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = alpha[rng.Intn(len(alpha))]
		}
		return b
	}
	for round := 0; round < 200; round++ {
		var pats [][]byte
		for i := 0; i < 1+rng.Intn(30); i++ {
			pats = append(pats, word(1+rng.Intn(5)))
		}
		text := word(rng.Intn(200))
		for _, fold := range []bool{false, true} {
			a := buildAutomaton(pats, fold)
			got := map[string]bool{}
			a.scan(text, func(p int32, end int) { got[fmt.Sprint(p, ":", end)] = true })
			want := map[string]bool{}
			tx := text
			if fold {
				tx = foldBytes(text)
			}
			for pi, p := range pats {
				if fold {
					p = foldBytes(p)
				}
				for i := 0; i+len(p) <= len(tx); i++ {
					if bytes.Equal(tx[i:i+len(p)], p) {
						want[fmt.Sprint(pi, ":", i+len(p))] = true
					}
				}
			}
			if len(got) != len(want) {
				t.Fatalf("round %d fold=%v: %d hits, want %d", round, fold, len(got), len(want))
			}
			for k := range want {
				if !got[k] {
					t.Fatalf("round %d fold=%v: missing %s", round, fold, k)
				}
			}
		}
	}
}

func ids(s *Set, text string, rec any) string {
	var out []string
	s.Match(func(target string) ([]byte, bool) {
		if target == "none" {
			return nil, false
		}
		return []byte(text), true
	}, rec, func(h Hit) { out = append(out, fmt.Sprint(h.Rule.ID, "@", h.End)) })
	return strings.Join(out, " ")
}

func TestRuleSet(t *testing.T) {
	isAdmin := func(rec any) bool { return rec == "admin" }
	rules := []*Rule{
		{ID: "lit", Contains: []Literal{{B: []byte("passwd")}}},
		{ID: "two", Contains: []Literal{{B: []byte("GET")}, {B: []byte("../")}}},
		{ID: "nocase", Contains: []Literal{{B: []byte("SeLeCt"), NoCase: true}}},
		{ID: "bin", Contains: []Literal{{B: []byte{0xde, 0xad, 0xbe, 0xef}}}},
		{ID: "re", Regex: `user=(admin|root)\b`},
		{ID: "re-i", Regex: `union\s+select`, NoCase: true},
		{ID: "re-short", Regex: `^\d{4}$`},
		{ID: "cond", Cond: isAdmin},
		{ID: "lit+cond", Contains: []Literal{{B: []byte("login")}}, Cond: isAdmin},
		{ID: "other", Target: "none", Contains: []Literal{{B: []byte("passwd")}}},
		{ID: "bad", Regex: `(?<=x)y`},
		{ID: "empty"},
	}
	s, errs := Compile(rules)
	if len(errs) != 2 || s.Rules != 10 || s.Unfiltered != 1 {
		t.Fatalf("errs %v rules %d unfiltered %d", errs, s.Rules, s.Unfiltered)
	}
	cases := []struct{ text, rec, want string }{
		{"GET /../etc/passwd", "", "lit@18 two@3"},
		{"... sElEcT * from t UNION   SELECT 1", "", "nocase@10 re-i@34"},
		{"x\xde\xad\xbe\xefy", "", "bin@5"},
		{"user=root", "", "re@9"},
		{"user=rooter", "", ""},
		{"1234", "", "re-short@4"},
		{"login ok", "admin", "cond@-1 lit+cond@5"},
		{"login ok", "guest", ""},
		{"passwd passwd", "", "lit@6"},
	}
	for _, c := range cases {
		if got := ids(s, c.text, c.rec); got != c.want {
			t.Errorf("%q: got %q want %q", c.text, got, c.want)
		}
	}
}

// Random rule sets agree with checking every rule one by one.
func TestRuleSetMatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	words := []string{"alpha", "beta", "GAMMA", "delta", "eps", "zeta", "eta", "theta", "io", "kappa"}
	for round := 0; round < 50; round++ {
		var rules []*Rule
		for i := 0; i < 60; i++ {
			r := &Rule{ID: fmt.Sprint(i)}
			switch rng.Intn(3) {
			case 0:
				r.Contains = []Literal{{B: []byte(words[rng.Intn(len(words))]), NoCase: rng.Intn(2) == 0}}
			case 1:
				r.Contains = []Literal{{B: []byte(words[rng.Intn(len(words))])}, {B: []byte(words[rng.Intn(len(words))])}}
			default:
				r.Regex = words[rng.Intn(len(words))] + `\s+\w*` + words[rng.Intn(len(words))][:2]
				r.NoCase = rng.Intn(2) == 0
			}
			rules = append(rules, r)
		}
		s, errs := Compile(rules)
		if len(errs) > 0 {
			t.Fatal(errs)
		}
		for k := 0; k < 20; k++ {
			var parts []string
			for j := 0; j < 1+rng.Intn(8); j++ {
				w := words[rng.Intn(len(words))]
				if rng.Intn(3) == 0 {
					w = strings.ToUpper(w)
				}
				parts = append(parts, w)
			}
			text := strings.Join(parts, " ")
			got := map[string]bool{}
			s.Match(func(string) ([]byte, bool) { return []byte(text), true }, nil, func(h Hit) { got[h.Rule.ID] = true })
			for _, r := range rules {
				want := true
				for _, l := range r.Contains {
					if l.NoCase {
						want = want && strings.Contains(strings.ToLower(text), strings.ToLower(string(l.B)))
					} else {
						want = want && strings.Contains(text, string(l.B))
					}
				}
				if r.Regex != "" {
					e := r.Regex
					if r.NoCase {
						e = "(?i)" + e
					}
					want = want && regexp.MustCompile(e).MatchString(text)
				}
				if got[r.ID] != want {
					t.Fatalf("round %d rule %+v on %q: got %v want %v", round, r, text, got[r.ID], want)
				}
			}
		}
	}
}

func TestRequiredLiteral(t *testing.T) {
	s, _ := Compile([]*Rule{
		{ID: "a", Regex: `x?(abc)+def\d`},
		{ID: "b", Regex: `(foo|bar)baz`},
		{ID: "c", Regex: `a*b?`},
		{ID: "d", Regex: `(?i)hello world`},
	})
	if s.Filtered != 3 || s.Unfiltered != 1 {
		t.Fatalf("filtered %d unfiltered %d", s.Filtered, s.Unfiltered)
	}
}

// IDX_MATCHBENCH=<rules> go test ./pkg/match -run TestMatchBench -v
func TestMatchBench(t *testing.T) {
	n := 0
	fmt.Sscan(strings.TrimSpace(getenv("IDX_MATCHBENCH")), &n)
	if n <= 0 {
		t.Skip("set IDX_MATCHBENCH=<rules>")
	}
	rng := rand.New(rand.NewSource(3))
	tok := func() string {
		b := make([]byte, 6+rng.Intn(10))
		for i := range b {
			b[i] = byte('a' + rng.Intn(26))
		}
		return string(b)
	}
	var rules []*Rule
	for i := 0; i < n; i++ {
		r := &Rule{ID: fmt.Sprint(i)}
		switch {
		case i%20 == 0:
			r.Regex = tok() + `[0-9]{2,}` + tok()[:3]
		case i%5 == 0:
			r.Contains = []Literal{{B: []byte(tok()), NoCase: true}}
		default:
			r.Contains = []Literal{{B: []byte(tok())}}
		}
		rules = append(rules, r)
	}
	t0 := time.Now()
	s, errs := Compile(rules)
	if len(errs) > 0 {
		t.Fatal(errs[0])
	}
	fmt.Printf("MATCHBENCH compile %d rules %.0fms (filtered %d)\n", n, float64(time.Since(t0).Microseconds())/1000, s.Filtered)
	recs := make([][]byte, 20000)
	for i := range recs {
		b := make([]byte, 200)
		rng.Read(b)
		if i%100 == 0 { // 1% carry a rule's literal
			copy(b[50:], rules[((i/100)*7%n)|1].Contains[0].B)
		}
		recs[i] = b
	}
	hits := 0
	t0 = time.Now()
	for _, r := range recs {
		s.Match(func(string) ([]byte, bool) { return r, true }, nil, func(Hit) { hits++ })
	}
	el := time.Since(t0)
	fmt.Printf("MATCHBENCH %d records x 200 B: %.0f records/s (%.1f MB/s), %d hits\n", len(recs), float64(len(recs))/el.Seconds(), float64(len(recs)*200)/el.Seconds()/1e6, hits)
}

func getenv(k string) string { return os.Getenv(k) }
