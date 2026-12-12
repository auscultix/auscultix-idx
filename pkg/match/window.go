package match

// Rules over time: a rule that matches single records (see Set) can also require
//
//   - a count: Count matches within Window, per group (for example the same source address)
//   - a distinct count: Count different values of one field within Window, per group
//     (one source reaching many ports)
//   - a sequence: other rules matched first, in the order given, all within Window of the
//     first step, per group; this rule's match completes it (login failures, then a
//     success, then a configuration change)
//
// The Correlator keeps that state. It is fed the single-record hits in order and says which
// rules fire. A count or distinct rule fires when it reaches Count and then starts over for
// that group; a sequence fires when its last step matches and starts over. Each group keeps
// one partial sequence: a repeat of the first step while only the first step has been seen
// moves its start forward. Time is the record's own time, so replaying the same records
// gives the same results; records may come slightly out of order (a window holds what is
// within Window of the newest time seen).

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Temporal is the time part of a rule. Window is in nanoseconds.
type Temporal struct {
	Window   int64
	GroupBy  []string
	Count    int
	Distinct string
	After    []string
}

// Kind tells what the rule needs: "" (single record), "count", "distinct" or "sequence".
func (t *Temporal) Kind() string {
	switch {
	case t == nil:
		return ""
	case len(t.After) > 0:
		return "sequence"
	case t.Distinct != "":
		return "distinct"
	case t.Count > 1:
		return "count"
	}
	return ""
}

func (t *Temporal) fingerprint() string {
	return fmt.Sprintf("%d|%s|%d|%s|%s", t.Window, strings.Join(t.GroupBy, ","), t.Count, t.Distinct, strings.Join(t.After, ","))
}

// ParseWindow reads "90", "90s", "500ms", "5m", "2h", "1d" (a bare number is seconds).
func ParseWindow(v string) (int64, error) {
	v = strings.TrimSpace(strings.ToLower(v))
	if v == "" {
		return 0, nil
	}
	if f, err := strconv.ParseFloat(v, 64); err == nil {
		if f <= 0 {
			return 0, fmt.Errorf("window %q must be positive", v)
		}
		return int64(f * 1e9), nil
	}
	if strings.HasSuffix(v, "d") {
		f, err := strconv.ParseFloat(strings.TrimSuffix(v, "d"), 64)
		if err != nil || f <= 0 {
			return 0, fmt.Errorf("window %q", v)
		}
		return int64(f * 24 * 3600 * 1e9), nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("window %q: want for example 30s, 5m, 1h", v)
	}
	return int64(d), nil
}

var timeLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02 15:04:05",
	"2006-01-02",
}

// ParseTime reads a record time: a number (seconds, milliseconds, microseconds or
// nanoseconds since 1970, told apart by size) or a date and time (RFC 3339, or with a space;
// without a zone it is UTC). The result is nanoseconds since 1970.
func ParseTime(v string) (int64, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, false
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil { // whole numbers exactly
		a := n
		if a < 0 {
			a = -a
		}
		switch {
		case a < 1e11:
			return n * 1e9, true
		case a < 1e14:
			return n * 1e6, true
		case a < 1e17:
			return n * 1e3, true
		}
		return n, true
	}
	if f, err := strconv.ParseFloat(v, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
		a := math.Abs(f)
		switch {
		case a < 1e11:
			return int64(f * 1e9), true
		case a < 1e14:
			return int64(f * 1e6), true
		case a < 1e17:
			return int64(f * 1e3), true
		}
		return int64(f), true
	}
	for _, l := range timeLayouts {
		if t, err := time.Parse(l, v); err == nil {
			return t.UnixNano(), true
		}
	}
	return 0, false
}

// Event is one single-record hit fed to the Correlator.
type Event struct {
	Rule  string
	Time  int64               // nanoseconds
	ID    uint64              // record id
	Raw   string              // the record's time as written, for reports
	Field func(string) string // the record's fields (group and distinct values)
}

func (e Event) key(fields []string) string {
	if len(fields) == 0 || e.Field == nil {
		return ""
	}
	parts := make([]string, len(fields))
	for i, f := range fields {
		parts[i] = e.Field(f)
	}
	return strings.Join(parts, "\x00")
}

// Fire is a rule over time that completed.
type Fire struct {
	Rule              string
	Group             string
	Count             int    // matches (count, sequence steps) or distinct values
	FirstID, LastID   uint64 // records that opened and completed it
	FirstRaw, LastRaw string
}

type entry struct {
	t        int64
	id       uint64
	distinct string
	raw      string
}

type groupState struct {
	entries []entry        // count / distinct: the matches still in the window
	dcount  map[string]int // distinct: how many entries hold each value
	step    int            // sequence: steps matched so far
	last    int64
}

type ruleState struct {
	spec   *Temporal
	fp     string
	groups map[string]*groupState
}

// Correlator holds the state of the rules over time.
type Correlator struct {
	rules    map[string]*ruleState
	steps    map[string][]stepRef // rule id -> sequences it is a step of
	maxTime  int64
	fed      int
	MaxGroup int // groups kept per rule before the oldest go (default 100000)
}

type stepRef struct {
	seq   string
	steps []int // indexes in After; len(After) means the final rule
}

func NewCorrelator() *Correlator {
	return &Correlator{rules: map[string]*ruleState{}, steps: map[string][]stepRef{}, MaxGroup: 100000}
}

// SetRules installs the rules over time (rule id -> spec). State is kept for rules whose spec
// did not change.
func (c *Correlator) SetRules(specs map[string]*Temporal) {
	next := map[string]*ruleState{}
	c.steps = map[string][]stepRef{}
	for id, sp := range specs {
		if sp.Kind() == "" {
			continue
		}
		fp := sp.fingerprint()
		if old := c.rules[id]; old != nil && old.fp == fp {
			next[id] = old
		} else {
			next[id] = &ruleState{spec: sp, fp: fp, groups: map[string]*groupState{}}
		}
		if sp.Kind() == "sequence" {
			at := map[string][]int{}
			for i, r := range sp.After {
				at[r] = append(at[r], i)
			}
			at[id] = append(at[id], len(sp.After))
			for r, list := range at {
				c.steps[r] = append(c.steps[r], stepRef{id, list})
			}
		}
	}
	c.rules = next
}

// Temporal reports whether rule id is a rule over time (its own hits only feed it).
func (c *Correlator) Temporal(id string) bool { return c.rules[id] != nil }

// Steps reports whether rule id takes part in any sequence.
func (c *Correlator) Steps(id string) bool { return len(c.steps[id]) > 0 }

// Feed takes one hit and returns the rules it completes.
func (c *Correlator) Feed(e Event) []Fire {
	if e.Time > c.maxTime {
		c.maxTime = e.Time
	}
	var out []Fire
	if rs := c.rules[e.Rule]; rs != nil && rs.spec.Kind() != "sequence" {
		if f, ok := c.feedCount(rs, e); ok {
			out = append(out, f)
		}
	}
	for _, ref := range c.steps[e.Rule] {
		rs := c.rules[ref.seq]
		if rs == nil {
			continue
		}
		if f, ok := c.feedSeq(rs, ref, e, e.key(rs.spec.GroupBy)); ok {
			out = append(out, f)
		}
	}
	if c.fed++; c.fed%4096 == 0 {
		c.sweep()
	}
	return out
}

func (c *Correlator) group(rs *ruleState, key string) *groupState {
	g := rs.groups[key]
	if g == nil {
		if len(rs.groups) >= c.MaxGroup {
			c.evictOldest(rs)
		}
		g = &groupState{}
		rs.groups[key] = g
	}
	return g
}

func (c *Correlator) feedCount(rs *ruleState, e Event) (Fire, bool) {
	sp := rs.spec
	key := e.key(sp.GroupBy)
	g := c.group(rs, key)
	g.last = e.Time
	dv := ""
	if sp.Distinct != "" && e.Field != nil {
		dv = e.Field(sp.Distinct)
	}
	g.entries = append(g.entries, entry{t: e.Time, id: e.ID, distinct: dv, raw: e.Raw})
	if sp.Distinct != "" {
		if g.dcount == nil {
			g.dcount = map[string]int{}
		}
		g.dcount[dv]++
	}
	lo := c.maxTime - sp.Window
	k := 0
	for k < len(g.entries) && g.entries[k].t < lo {
		if g.dcount != nil {
			if v := g.entries[k].distinct; g.dcount[v] <= 1 {
				delete(g.dcount, v)
			} else {
				g.dcount[v]--
			}
		}
		k++
	}
	if k > 0 {
		g.entries = append(g.entries[:0], g.entries[k:]...)
	}
	n := len(g.entries)
	if sp.Distinct != "" {
		n = len(g.dcount)
	}
	need := sp.Count
	if need < 1 {
		need = 1
	}
	if n < need {
		return Fire{}, false
	}
	first, last := g.entries[0], g.entries[len(g.entries)-1]
	f := Fire{Rule: e.Rule, Group: key, Count: n, FirstID: first.id, LastID: e.ID, FirstRaw: first.raw, LastRaw: last.raw}
	delete(rs.groups, key) // start over
	return f, true
}

// feedSeq applies one hit to a sequence: it advances the partial sequence when the rule is
// the next step, else (re)starts it when the rule is the first step. One step per record.
func (c *Correlator) feedSeq(rs *ruleState, ref stepRef, e Event, key string) (Fire, bool) {
	sp := rs.spec
	g := rs.groups[key]
	if g != nil && g.step > 0 && e.Time-g.entries[0].t > sp.Window {
		delete(rs.groups, key) // too late: the partial sequence lapsed
		g = nil
	}
	has := func(step int) bool {
		for _, s := range ref.steps {
			if s == step {
				return true
			}
		}
		return false
	}
	switch {
	case g != nil && g.step > 0 && has(g.step):
		g.entries = append(g.entries, entry{t: e.Time, id: e.ID, raw: e.Raw})
		g.step++
		g.last = e.Time
	case has(0) && (g == nil || g.step <= 1):
		g = c.group(rs, key)
		g.entries = append(g.entries[:0], entry{t: e.Time, id: e.ID, raw: e.Raw})
		g.step, g.last = 1, e.Time
		return Fire{}, false
	default:
		return Fire{}, false
	}
	if g.step <= len(sp.After) {
		return Fire{}, false
	}
	first := g.entries[0]
	f := Fire{Rule: ref.seq, Group: key, Count: len(g.entries), FirstID: first.id, LastID: e.ID, FirstRaw: first.raw, LastRaw: e.Raw}
	delete(rs.groups, key)
	return f, true
}

// sweep drops groups with nothing left inside their window.
func (c *Correlator) sweep() {
	for _, rs := range c.rules {
		lo := c.maxTime - rs.spec.Window
		for k, g := range rs.groups {
			if g.last < lo && (len(g.entries) == 0 || g.entries[len(g.entries)-1].t < lo) {
				delete(rs.groups, k)
			}
		}
	}
}

func (c *Correlator) evictOldest(rs *ruleState) {
	type kv struct {
		k string
		t int64
	}
	all := make([]kv, 0, len(rs.groups))
	for k, g := range rs.groups {
		all = append(all, kv{k, g.last})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].t < all[j].t })
	for _, x := range all[:len(all)/10+1] {
		delete(rs.groups, x.k)
	}
}

// Hold is the smallest record id the state still depends on (0: none). Replaying records
// from it rebuilds the same state.
func (c *Correlator) Hold() uint64 {
	var min uint64
	for _, rs := range c.rules {
		lo := c.maxTime - rs.spec.Window
		for _, g := range rs.groups {
			for _, en := range g.entries {
				if en.t >= lo && (min == 0 || en.id < min) {
					min = en.id
				}
			}
		}
	}
	return min
}

// Groups is the number of open groups (for status).
func (c *Correlator) Groups() int {
	n := 0
	for _, rs := range c.rules {
		n += len(rs.groups)
	}
	return n
}
