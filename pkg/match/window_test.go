package match

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

const sec = int64(1e9)

type rec map[string]string

func ev(rule string, t int64, id uint64, r rec) Event {
	return Event{Rule: rule, Time: t * sec, ID: id, Raw: fmt.Sprint(t), Field: func(f string) string { return r[f] }}
}

func fires(c *Correlator, evs ...Event) []string {
	var out []string
	for _, e := range evs {
		for _, f := range c.Feed(e) {
			out = append(out, fmt.Sprintf("%s/%s/%d/%d-%d", f.Rule, f.Group, f.Count, f.FirstID, f.LastID))
		}
	}
	return out
}

func TestCountDistinctSequence(t *testing.T) {
	c := NewCorrelator()
	c.SetRules(map[string]*Temporal{
		"brute": {Window: 60 * sec, GroupBy: []string{"src"}, Count: 3},
		"scan":  {Window: 10 * sec, GroupBy: []string{"src"}, Distinct: "port", Count: 3},
		"chain": {Window: 30 * sec, GroupBy: []string{"user"}, After: []string{"fail", "ok"}},
		"twice": {Window: 30 * sec, After: []string{"a", "a"}},
		"plain": {Window: 30 * sec},
	})
	a, b := rec{"src": "a", "user": "u1"}, rec{"src": "b", "user": "u2"}
	got := fires(c,
		ev("brute", 0, 1, a), ev("brute", 10, 2, b), ev("brute", 20, 3, a),
		ev("brute", 100, 4, a),                         // the first two fell out of the window
		ev("brute", 110, 5, a), ev("brute", 120, 6, a), // 100,110,120: fires
		ev("brute", 125, 7, a), // started over
	)
	if want := []string{"brute/a/3/4-6"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("count: %v", got)
	}
	got = fires(c,
		ev("scan", 200, 10, rec{"src": "a", "port": "22"}), ev("scan", 201, 11, rec{"src": "a", "port": "22"}),
		ev("scan", 202, 12, rec{"src": "a", "port": "80"}), ev("scan", 203, 13, rec{"src": "b", "port": "443"}),
		ev("scan", 204, 14, rec{"src": "a", "port": "443"}),
	)
	if want := []string{"scan/a/3/10-14"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("distinct: %v", got)
	}
	got = fires(c,
		ev("ok", 300, 20, a),    // no failure first: nothing
		ev("chain", 301, 21, a), // nothing
		ev("fail", 302, 22, a),  // step 1
		ev("fail", 303, 23, a),  // repeat of step 1 moves the start
		ev("fail", 304, 24, b),  // another user
		ev("ok", 310, 25, a),    // step 2
		ev("chain", 320, 26, b), // u2 has only step 1
		ev("chain", 330, 27, a), // completes u1 (303..330 within 30s)
		ev("fail", 400, 28, a), ev("ok", 401, 29, a),
		ev("chain", 440, 30, a), // 400..440 is too late
	)
	if want := []string{"chain/u1/3/23-27"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("sequence: %v", got)
	}
	got = fires(c, ev("a", 500, 40, a), ev("twice", 501, 41, a), ev("a", 502, 42, a), ev("twice", 503, 43, a))
	if want := []string{"twice//3/40-43"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("repeated step: %v", got)
	}
	if c.Temporal("plain") {
		t.Fatal("a window alone makes no rule over time")
	}
	// changing a rule drops its state, others keep theirs
	fires(c, ev("brute", 600, 50, a), ev("brute", 601, 51, a))
	c.SetRules(map[string]*Temporal{"brute": {Window: 60 * sec, GroupBy: []string{"src"}, Count: 3}})
	if got := fires(c, ev("brute", 602, 52, a)); len(got) != 1 {
		t.Fatalf("state lost on an unchanged rule: %v", got)
	}
	if c.Hold() != 0 {
		t.Fatalf("hold %d after firing", c.Hold())
	}
	fires(c, ev("brute", 603, 53, a))
	if c.Hold() != 53 {
		t.Fatalf("hold %d", c.Hold())
	}
}

// count rules against a plain re-implementation, on random streams
func TestCountRandom(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for round := 0; round < 200; round++ {
		win := int64(1+rng.Intn(20)) * sec
		need := 1 + rng.Intn(5)
		c := NewCorrelator()
		c.SetRules(map[string]*Temporal{"r": {Window: win, GroupBy: []string{"g"}, Count: need}})
		type item struct {
			t  int64
			id uint64
		}
		ref := map[string][]item{}
		var tm int64
		for i := 0; i < 300; i++ {
			tm += int64(rng.Intn(3)) * sec
			g := fmt.Sprint(rng.Intn(3))
			id := uint64(i + 1)
			got := c.Feed(Event{Rule: "r", Time: tm, ID: id, Field: func(string) string { return g }})
			// reference
			l := append(ref[g], item{tm, id})
			var keep []item
			for _, it := range l {
				if it.t >= tm-win {
					keep = append(keep, it)
				}
			}
			ref[g] = keep
			fired := need > 1 && len(keep) >= need
			if fired != (len(got) == 1) {
				t.Fatalf("round %d event %d: fired %v, reference %v", round, i, len(got) == 1, fired)
			}
			if fired {
				if got[0].FirstID != keep[0].id || got[0].Count != len(keep) {
					t.Fatalf("round %d: fire %+v, reference first %d count %d", round, got[0], keep[0].id, len(keep))
				}
				ref[g] = nil
			}
		}
	}
}

func TestParseTimeAndWindow(t *testing.T) {
	d := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC).UnixNano()
	for in, want := range map[string]int64{
		"1700000000":                1700000000 * sec,
		"1700000000123":             1700000000123 * 1e6,
		"1700000000.5":              1700000000*sec + sec/2,
		"2026-12-12T10:00:00Z":      d,
		"2026-12-12 10:00:00":       d,
		"2026-12-12T19:00:00+09:00": d,
		"2026-12-12T10:00:00.250Z":  d + 250e6,
	} {
		if got, ok := ParseTime(in); !ok || got != want {
			t.Errorf("ParseTime(%q) = %d %v, want %d", in, got, ok, want)
		}
	}
	if _, ok := ParseTime("yesterday"); ok {
		t.Error("parsed nonsense")
	}
	for in, want := range map[string]int64{"90": 90 * sec, "90s": 90 * sec, "500ms": sec / 2, "5m": 300 * sec, "2h": 7200 * sec, "1d": 86400 * sec} {
		if got, err := ParseWindow(in); err != nil || got != want {
			t.Errorf("ParseWindow(%q) = %d %v", in, got, err)
		}
	}
	for _, bad := range []string{"-5", "0", "soon"} {
		if _, err := ParseWindow(bad); err == nil {
			t.Errorf("ParseWindow(%q) accepted", bad)
		}
	}
}

func BenchmarkCorrelator(b *testing.B) {
	c := NewCorrelator()
	c.SetRules(map[string]*Temporal{
		"cnt": {Window: 60 * sec, GroupBy: []string{"src"}, Count: 50},
		"dst": {Window: 10 * sec, GroupBy: []string{"src"}, Distinct: "port", Count: 100},
		"seq": {Window: 300 * sec, GroupBy: []string{"src"}, After: []string{"cnt", "dst"}},
	})
	srcs := make([]string, 10000)
	for i := range srcs {
		srcs[i] = fmt.Sprintf("10.0.%d.%d", i/256, i%256)
	}
	rng := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		src, port := srcs[rng.Intn(len(srcs))], fmt.Sprint(rng.Intn(2000))
		f := func(k string) string {
			if k == "port" {
				return port
			}
			return src
		}
		rule := "cnt"
		if i%2 == 1 {
			rule = "dst"
		}
		c.Feed(Event{Rule: rule, Time: int64(i) * 1e6, ID: uint64(i + 1), Field: f})
	}
}

// distinct rules against a plain re-implementation
func TestDistinctRandom(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	for round := 0; round < 200; round++ {
		win := int64(1+rng.Intn(20)) * sec
		need := 1 + rng.Intn(6)
		c := NewCorrelator()
		c.SetRules(map[string]*Temporal{"r": {Window: win, GroupBy: []string{"g"}, Distinct: "v", Count: need}})
		type item struct {
			t int64
			v string
		}
		ref := map[string][]item{}
		var tm int64
		for i := 0; i < 300; i++ {
			tm += int64(rng.Intn(3)) * sec
			g, v := fmt.Sprint(rng.Intn(3)), fmt.Sprint(rng.Intn(8))
			got := c.Feed(Event{Rule: "r", Time: tm, ID: uint64(i + 1), Field: func(k string) string {
				if k == "v" {
					return v
				}
				return g
			}})
			var keep []item
			for _, it := range append(ref[g], item{tm, v}) {
				if it.t >= tm-win {
					keep = append(keep, it)
				}
			}
			ref[g] = keep
			seen := map[string]bool{}
			for _, it := range keep {
				seen[it.v] = true
			}
			fired := len(seen) >= need
			if fired != (len(got) == 1) || (fired && got[0].Count != len(seen)) {
				t.Fatalf("round %d event %d: got %v, reference %d distinct (need %d)", round, i, got, len(seen), need)
			}
			if fired {
				ref[g] = nil
			}
		}
	}
}
