package streamstore

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash/fnv"
	"io"
	"math"
	"math/bits"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Counting rows of one or more stream folders: buckets (time, value, number range, given ranges) nested up to three
// deep, and in each bucket metrics. What is counted is kept in a form that can be added to (sum and count for an
// average, a HyperLogLog for distinct values, a log-scale histogram for percentiles), so a later call with the state
// of the last one reads only rows with higher numbers: rows that come late still land in the right time bucket and
// none is counted twice. Row numbers only grow, also when rows are made again; when rows were forgotten or cut the
// count starts over.

const (
	MaxAggBuckets = 10000
	MaxAggTerms   = 500
)

var ErrAggTooMany = errors.New("too many buckets")

type AggSpec struct {
	Query    string       `json:"query,omitempty"`
	Table    string       `json:"table,omitempty"`
	AnyTable bool         `json:"any_table,omitempty"`
	TFrom    int64        `json:"t_from,omitempty"`
	TTo      int64        `json:"t_to,omitempty"`
	TZ       int64        `json:"tz,omitempty"` // seconds east of UTC, for day buckets
	Buckets  []BucketSpec `json:"buckets,omitempty"`
	Metrics  []MetricSpec `json:"metrics,omitempty"`
	Sums     bool         `json:"sums,omitempty"`   // count from the one-minute summaries (see SumsCheck), also of pruned rows
	Tokens   []TokenDef   `json:"tokens,omitempty"` // rules for tok.<name>:value in Query, and for terms of tok.<name>

	toks TokenSet // compiled Tokens
}

// MaxRowTokens is how many different tokens of one row a terms bucket of tok.<name> counts (the first ones).
const MaxRowTokens = 64

type BucketSpec struct {
	Kind     string     `json:"kind"`               // time, terms, histogram, ranges
	Field    string     `json:"field,omitempty"`    // not for time
	Interval float64    `json:"interval,omitempty"` // µs for time; a width for histogram
	Size     int        `json:"size,omitempty"`     // terms: how many to give (the rest is "other")
	Ranges   []AggRange `json:"ranges,omitempty"`
}

type AggRange struct {
	From *float64 `json:"from,omitempty"`
	To   *float64 `json:"to,omitempty"` // not included
	Key  string   `json:"key,omitempty"`
}

type MetricSpec struct {
	Kind  string  `json:"kind"` // count, sum, avg, min, max, last, distinct, pctl
	Field string  `json:"field,omitempty"`
	P     float64 `json:"p,omitempty"` // pctl: 0..100
}

// AggResult: the buckets of the first level (each may have the next level in Sub), the metrics over all, and the
// state to give to the next call.
type AggResult struct {
	N       int64       `json:"n"`
	V       []any       `json:"v"`
	Buckets []AggBucket `json:"buckets"`
	Other   int64       `json:"other,omitempty"`   // rows in buckets not given (terms beyond size)
	Missing int64       `json:"missing,omitempty"` // rows without the bucket's field
	Upto    int64       `json:"upto"`
	Scanned int64       `json:"scanned"` // rows read in this call
	Resumed bool        `json:"resumed"`
	State   string      `json:"state"`
	Sums    bool        `json:"sums,omitempty"` // made from the summaries
}

type AggBucket struct {
	Key  string     `json:"key"`
	Num  *float64   `json:"num,omitempty"` // the key as a number (time in µs, histogram start)
	N    int64      `json:"n"`
	V    []any      `json:"v"`
	Sub  *AggResult `json:"sub,omitempty"`
	From *float64   `json:"from,omitempty"`
	To   *float64   `json:"to,omitempty"`
}

type aggNode struct {
	N       int64               `json:"n"`
	M       []*mState           `json:"m"`
	Sub     map[string]*aggNode `json:"s,omitempty"`
	Missing int64               `json:"x,omitempty"`
	Over    int64               `json:"o,omitempty"` // terms the summary dropped at the cap; folded into Other
}

type mState struct {
	S  float64         `json:"s,omitempty"`
	C  int64           `json:"c,omitempty"`
	Mn float64         `json:"mn,omitempty"`
	Mx float64         `json:"mx,omitempty"`
	LT int64           `json:"lt,omitempty"`
	LI int64           `json:"li,omitempty"`
	L  any             `json:"l,omitempty"`
	H  []byte          `json:"h,omitempty"`
	P  map[int32]int64 `json:"p,omitempty"` // positive values by log bucket
	Q  map[int32]int64 `json:"q,omitempty"` // negative ones
	Z  int64           `json:"z,omitempty"` // zeros
}

type dirMark struct {
	Upto  int64 `json:"upto"`
	First int64 `json:"first"`
	Cut   int64 `json:"cut"`
}

type aggState struct {
	Key  string             `json:"key"`
	From int64              `json:"from"`
	Dirs map[string]dirMark `json:"dirs"`
	Root *aggNode           `json:"root"`
}

func (s AggSpec) check() error {
	if len(s.Buckets) > 3 {
		return errors.New("buckets: three levels at most")
	}
	for _, b := range s.Buckets {
		switch b.Kind {
		case "time":
			if b.Interval < 1000 {
				return errors.New("time buckets need an interval of 1 ms or more")
			}
		case "terms":
			if b.Field == "" || b.Size < 0 || b.Size > MaxAggTerms {
				return errors.New("terms need a field and a size up to 500")
			}
		case "histogram":
			if b.Field == "" || !(b.Interval > 0) {
				return errors.New("histogram needs a field and an interval")
			}
		case "ranges":
			if b.Field == "" || len(b.Ranges) == 0 || len(b.Ranges) > 100 {
				return errors.New("ranges need a field and 1 to 100 ranges")
			}
		default:
			return errors.New("unknown bucket kind " + strconv.Quote(b.Kind))
		}
	}
	if len(s.Metrics) > 20 {
		return errors.New("20 metrics at most")
	}
	for _, m := range s.Metrics {
		switch m.Kind {
		case "count":
		case "sum", "avg", "min", "max", "last", "distinct":
			if m.Field == "" {
				return errors.New(m.Kind + " needs a field")
			}
		case "pctl":
			if m.Field == "" || m.P < 0 || m.P > 100 {
				return errors.New("pctl needs a field and p from 0 to 100")
			}
		default:
			return errors.New("unknown metric " + strconv.Quote(m.Kind))
		}
	}
	return nil
}

// key: what must be the same for a state to go on (all but the time range).
func (s AggSpec) key(dirs []string) string {
	c := s
	c.TFrom, c.TTo = 0, 0
	b, _ := json.Marshal(struct {
		S AggSpec
		D []string
	}{c, dirs})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:12])
}

// Agg counts rows of the readers (one per stream folder, by name). state is what the last call gave, or "".
func Agg(rds map[string]*Reader, spec AggSpec, state string) (*AggResult, error) {
	if err := spec.check(); err != nil {
		return nil, err
	}
	if spec.Sums {
		return aggSums(rds, spec)
	}
	toks, err := CompileTokens(spec.Tokens)
	if err != nil {
		return nil, err
	}
	match, need, err := ParseQueryTokens(spec.Query, toks)
	if err != nil {
		return nil, err
	}
	for _, b := range spec.Buckets {
		if name, ok := strings.CutPrefix(b.Field, "tok."); ok && b.Kind == "terms" && toks[name] == nil {
			return nil, errors.New("없는 토큰입니다: " + b.Field)
		}
	}
	spec.toks = toks
	names := make([]string, 0, len(rds))
	for d := range rds {
		names = append(names, d)
	}
	sort.Strings(names)
	tz := spec.TZ * 1e6
	if len(spec.Buckets) > 0 && spec.Buckets[0].Kind == "time" && spec.TFrom != 0 { // start on a bucket's edge
		spec.TFrom = floorTo(spec.TFrom, int64(spec.Buckets[0].Interval), tz)
	}
	key := spec.key(names)
	marks := map[string]dirMark{}
	for _, d := range names {
		first, _ := rds[d].firstRow()
		marks[d] = dirMark{First: first, Cut: rds[d].Floor().Cut}
	}
	st := decodeState(state)
	resume := st != nil && st.Key == key && spec.TTo == 0 && len(st.Dirs) == len(names) &&
		(st.From == spec.TFrom || len(spec.Buckets) > 0 && spec.Buckets[0].Kind == "time" && spec.TFrom >= st.From)
	if resume {
		for _, d := range names {
			m, ok := st.Dirs[d]
			if !ok || m.Cut != marks[d].Cut || m.First != marks[d].First && !(m.First == 0 && m.Upto == 0) {
				resume = false
				break
			}
		}
	}
	root := &aggNode{}
	if resume {
		root = st.Root
		if spec.TFrom > st.From { // the window moved on: forget the time buckets before it
			for k := range root.Sub {
				if t, err := strconv.ParseInt(k, 10, 64); err == nil && t < spec.TFrom {
					dropFrom(root, root.Sub[k], len(spec.Metrics))
					delete(root.Sub, k)
				}
			}
		}
	}
	nodes := countNodes(root)
	res := &AggResult{Resumed: resume}
	env := &rowEnv{}
	for _, d := range names {
		after := int64(0)
		if resume {
			after = st.Dirs[d].Upto
		}
		m := marks[d]
		m.Upto = after
		var tooMany bool
		err := rds[d].Rows(RowQuery{After: after, TFrom: spec.TFrom, TTo: spec.TTo, Table: spec.Table, AnyTable: spec.AnyTable, Need: need}, func(r *Row) bool {
			if r.ID > m.Upto {
				m.Upto = r.ID
			}
			res.Scanned++
			if match != nil && !match(r) {
				return true
			}
			env.set(r)
			if !add(root, env, spec, 0, tz, &nodes) {
				tooMany = true
				return false
			}
			return true
		})
		if err != nil {
			return nil, err
		}
		if tooMany {
			return nil, ErrAggTooMany
		}
		marks[d] = m
		if m.Upto > res.Upto {
			res.Upto = m.Upto
		}
	}
	if len(spec.Buckets) > 0 && spec.Buckets[0].Kind == "time" && spec.TFrom != 0 && spec.TTo != 0 &&
		(spec.TTo-spec.TFrom)/int64(spec.Buckets[0].Interval) > MaxAggBuckets { // a range asked for must fit
		return nil, ErrAggTooMany
	}
	out := finish(root, spec, 0, tz)
	*res = AggResult{N: out.N, V: out.V, Buckets: out.Buckets, Other: out.Other, Missing: out.Missing, Upto: res.Upto, Scanned: res.Scanned, Resumed: res.Resumed}
	res.State = encodeState(&aggState{Key: key, From: spec.TFrom, Dirs: marks, Root: root})
	return res, nil
}

func floorTo(t, iv, tz int64) int64 {
	x := t + tz
	f := x / iv * iv
	if x < 0 && f != x {
		f -= iv
	}
	return f - tz
}

func countNodes(n *aggNode) int {
	c := 1
	for _, s := range n.Sub {
		c += countNodes(s)
	}
	return c
}

// dropFrom takes a dropped bucket's counts off its parent. Only counts and sums can be taken off; the parent's
// other metrics keep what they had, which is why the overall metrics are made from the buckets when shown.
func dropFrom(parent, child *aggNode, nm int) {
	parent.N -= child.N
}

func add(n *aggNode, e *rowEnv, spec AggSpec, level int, tz int64, nodes *int) bool {
	n.N++
	if n.M == nil {
		n.M = make([]*mState, len(spec.Metrics))
		for i := range n.M {
			n.M[i] = &mState{}
		}
	}
	for i, m := range spec.Metrics {
		addMetric(n.M[i], m, e)
	}
	if level >= len(spec.Buckets) {
		return true
	}
	b := spec.Buckets[level]
	if name, isTok := strings.CutPrefix(b.Field, "tok."); isTok && b.Kind == "terms" && spec.toks[name] != nil {
		// a row has many tokens: it counts once in each of its tokens' buckets
		list := spec.toks[name].of(e)
		if len(list) == 0 {
			n.Missing++
			return true
		}
		if n.Sub == nil {
			n.Sub = map[string]*aggNode{}
		}
		for _, tok := range list[:min(len(list), MaxRowTokens)] {
			c := n.Sub["s"+tok]
			if c == nil {
				if *nodes >= MaxAggBuckets {
					return false
				}
				*nodes++
				c = &aggNode{}
				n.Sub["s"+tok] = c
			}
			if !add(c, e, spec, level+1, tz, nodes) {
				return false
			}
		}
		return true
	}
	key, ok := bucketKey(b, e, tz)
	if !ok {
		n.Missing++
		return true
	}
	if n.Sub == nil {
		n.Sub = map[string]*aggNode{}
	}
	c := n.Sub[key]
	if c == nil {
		if *nodes >= MaxAggBuckets {
			return false
		}
		*nodes++
		c = &aggNode{}
		n.Sub[key] = c
	}
	return add(c, e, spec, level+1, tz, nodes)
}

func bucketKey(b BucketSpec, e *rowEnv, tz int64) (string, bool) {
	switch b.Kind {
	case "time":
		return strconv.FormatInt(floorTo(e.r.T, int64(b.Interval), tz), 10), true
	case "terms":
		x, ok := e.get(b.Field)
		if !ok || x == nil {
			return "", false
		}
		switch y := x.(type) {
		case string:
			return "s" + y, true
		case float64:
			return "n" + strconv.FormatFloat(y, 'g', -1, 64), true
		case bool:
			return "b" + strconv.FormatBool(y), true
		}
		return "", false
	case "histogram":
		v, ok := e.number(b.Field)
		if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
			return "", false
		}
		return strconv.FormatFloat(math.Floor(v/b.Interval)*b.Interval, 'g', -1, 64), true
	case "ranges":
		v, ok := e.number(b.Field)
		if !ok {
			return "", false
		}
		for i, r := range b.Ranges {
			if (r.From == nil || v >= *r.From) && (r.To == nil || v < *r.To) {
				return strconv.Itoa(i), true
			}
		}
		return "", false
	}
	return "", false
}

func addMetric(s *mState, m MetricSpec, e *rowEnv) {
	switch m.Kind {
	case "count":
		return
	case "last":
		x, ok := e.get(m.Field)
		if ok && x != nil && (e.r.T > s.LT || e.r.T == s.LT && e.r.ID > s.LI) {
			s.LT, s.LI, s.L = e.r.T, e.r.ID, x
		}
		return
	case "distinct":
		x, ok := e.get(m.Field)
		if !ok || x == nil {
			return
		}
		if s.H == nil {
			s.H = make([]byte, 1<<hllP)
		}
		h := fnv.New64a()
		b, _ := json.Marshal(x)
		h.Write(b)
		hllAdd(s.H, h.Sum64())
		return
	}
	v, ok := e.number(m.Field)
	if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
		return
	}
	if s.C == 0 || v < s.Mn {
		s.Mn = v
	}
	if s.C == 0 || v > s.Mx {
		s.Mx = v
	}
	s.S += v
	s.C++
	if m.Kind == "pctl" {
		sketchAdd(s, v)
	}
}

// finish turns a node's buckets into the result: time and numbers in order, terms by count (the first Size).
func finish(n *aggNode, spec AggSpec, level int, tz int64) *AggResult {
	out := &AggResult{N: n.N, V: metricValues(n, spec), Missing: n.Missing, Other: n.Over, Buckets: []AggBucket{}}
	if level >= len(spec.Buckets) {
		return out
	}
	b := spec.Buckets[level]
	type kv struct {
		k string
		n *aggNode
	}
	var all []kv
	for k, c := range n.Sub {
		all = append(all, kv{k, c})
	}
	if b.Kind == "time" && level == 0 && spec.TFrom != 0 { // empty time buckets too: up to the end asked for, or now
		iv := int64(b.Interval)
		to := spec.TTo
		if to == 0 {
			to = time.Now().UnixMicro()
			if (to-spec.TFrom)/iv > MaxAggBuckets { // too far: up to the last bucket with rows
				to = spec.TFrom
				for k := range n.Sub {
					if x, _ := strconv.ParseInt(k, 10, 64); x > to {
						to = x
					}
				}
			}
		}
		for t := spec.TFrom; t <= to && len(all) < MaxAggBuckets; t += iv {
			k := strconv.FormatInt(t, 10)
			if n.Sub[k] == nil {
				all = append(all, kv{k, &aggNode{}})
			}
		}
	}
	switch b.Kind {
	case "terms":
		sort.Slice(all, func(i, j int) bool {
			if all[i].n.N != all[j].n.N {
				return all[i].n.N > all[j].n.N
			}
			return all[i].k < all[j].k
		})
		size := b.Size
		if size == 0 {
			size = 10
		}
		for _, x := range all[min(size, len(all)):] {
			out.Other += x.n.N
		}
		all = all[:min(size, len(all))]
	case "ranges":
		sort.Slice(all, func(i, j int) bool { a, _ := strconv.Atoi(all[i].k); c, _ := strconv.Atoi(all[j].k); return a < c })
	default:
		sort.Slice(all, func(i, j int) bool {
			a, _ := strconv.ParseFloat(all[i].k, 64)
			c, _ := strconv.ParseFloat(all[j].k, 64)
			return a < c
		})
	}
	for _, x := range all {
		ab := AggBucket{Key: x.k, N: x.n.N, V: metricValues(x.n, spec)}
		switch b.Kind {
		case "terms":
			ab.Key = x.k[1:]
		case "ranges":
			i, _ := strconv.Atoi(x.k)
			r := b.Ranges[i]
			ab.Key, ab.From, ab.To = r.Key, r.From, r.To
			if ab.Key == "" {
				ab.Key = rangeName(r)
			}
		default:
			f, _ := strconv.ParseFloat(x.k, 64)
			ab.Num = &f
		}
		if level+1 < len(spec.Buckets) {
			ab.Sub = finish(x.n, spec, level+1, tz)
		}
		out.Buckets = append(out.Buckets, ab)
	}
	if b.Kind == "time" && level == 0 { // the window may have moved: the totals come from the buckets left
		out.N = 0
		for _, x := range out.Buckets {
			out.N += x.N
		}
		merged := &aggNode{M: make([]*mState, len(spec.Metrics))}
		for i := range merged.M {
			merged.M[i] = &mState{}
		}
		for _, c := range n.Sub {
			for i := range spec.Metrics {
				if c.M != nil {
					mergeM(merged.M[i], c.M[i])
				}
			}
		}
		merged.N = out.N
		out.V = metricValues(merged, spec)
	}
	return out
}

func rangeName(r AggRange) string {
	f := func(p *float64) string {
		if p == nil {
			return "*"
		}
		return strconv.FormatFloat(*p, 'g', -1, 64)
	}
	return f(r.From) + "–" + f(r.To)
}

func mergeM(a, b *mState) {
	if b.C > 0 {
		if a.C == 0 || b.Mn < a.Mn {
			a.Mn = b.Mn
		}
		if a.C == 0 || b.Mx > a.Mx {
			a.Mx = b.Mx
		}
	}
	a.S += b.S
	a.C += b.C
	if b.LT > a.LT || b.LT == a.LT && b.LI > a.LI {
		a.LT, a.LI, a.L = b.LT, b.LI, b.L
	}
	if b.H != nil {
		if a.H == nil {
			a.H = make([]byte, len(b.H))
		}
		for i, x := range b.H {
			if x > a.H[i] {
				a.H[i] = x
			}
		}
	}
	for k, v := range b.P {
		if a.P == nil {
			a.P = map[int32]int64{}
		}
		a.P[k] += v
	}
	for k, v := range b.Q {
		if a.Q == nil {
			a.Q = map[int32]int64{}
		}
		a.Q[k] += v
	}
	a.Z += b.Z
}

func metricValues(n *aggNode, spec AggSpec) []any {
	out := make([]any, len(spec.Metrics))
	for i, m := range spec.Metrics {
		if m.Kind == "count" {
			out[i] = n.N
			continue
		}
		if n.M == nil {
			continue
		}
		s := n.M[i]
		switch m.Kind {
		case "sum":
			if s.C > 0 {
				out[i] = s.S
			}
		case "avg":
			if s.C > 0 {
				out[i] = s.S / float64(s.C)
			}
		case "min":
			if s.C > 0 {
				out[i] = s.Mn
			}
		case "max":
			if s.C > 0 {
				out[i] = s.Mx
			}
		case "last":
			out[i] = s.L
		case "distinct":
			out[i] = int64(0)
			if s.H != nil {
				out[i] = hllCount(s.H)
			}
		case "pctl":
			if s.C > 0 {
				out[i] = sketchQuantile(s, m.P/100)
			}
		}
	}
	return out
}

// ---------------------------------------------------------------- HyperLogLog (2^10 registers, about 3% off)
const hllP = 10

func hllAdd(h []byte, x uint64) {
	x ^= x >> 30 // FNV's high bits hardly change for short values: mix them (splitmix64's finish)
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	i := x >> (64 - hllP)
	r := byte(bits.LeadingZeros64(x<<hllP|1<<(hllP-1)) + 1)
	if r > h[i] {
		h[i] = r
	}
}

func hllCount(h []byte) int64 {
	m := float64(len(h))
	sum, zeros := 0.0, 0
	for _, r := range h {
		sum += math.Pow(2, -float64(r))
		if r == 0 {
			zeros++
		}
	}
	e := 0.7213 / (1 + 1.079/m) * m * m / sum
	if e <= 2.5*m && zeros > 0 {
		e = m * math.Log(m/float64(zeros))
	}
	return int64(math.Round(e))
}

// ---------------------------------------------------------------- percentiles: log buckets, 1% off at most
var sketchGamma = (1 + 0.01) / (1 - 0.01)
var sketchLog = math.Log(sketchGamma)

func sketchAdd(s *mState, v float64) {
	switch {
	case v == 0:
		s.Z++
	case v > 0:
		if s.P == nil {
			s.P = map[int32]int64{}
		}
		s.P[int32(math.Ceil(math.Log(v)/sketchLog))]++
	default:
		if s.Q == nil {
			s.Q = map[int32]int64{}
		}
		s.Q[int32(math.Ceil(math.Log(-v)/sketchLog))]++
	}
}

func sketchQuantile(s *mState, q float64) float64 {
	total := s.Z
	for _, c := range s.P {
		total += c
	}
	for _, c := range s.Q {
		total += c
	}
	if total == 0 {
		return 0
	}
	rank := q * float64(total-1)
	at := func(k int32) float64 { return 2 * math.Pow(sketchGamma, float64(k)) / (sketchGamma + 1) }
	var seen float64
	neg := make([]int32, 0, len(s.Q))
	for k := range s.Q {
		neg = append(neg, k)
	}
	sort.Slice(neg, func(i, j int) bool { return neg[i] > neg[j] }) // most negative first
	for _, k := range neg {
		seen += float64(s.Q[k])
		if seen > rank {
			return clamp(-at(k), s)
		}
	}
	seen += float64(s.Z)
	if seen > rank {
		return 0
	}
	pos := make([]int32, 0, len(s.P))
	for k := range s.P {
		pos = append(pos, k)
	}
	sort.Slice(pos, func(i, j int) bool { return pos[i] < pos[j] })
	for _, k := range pos {
		seen += float64(s.P[k])
		if seen > rank {
			return clamp(at(k), s)
		}
	}
	return s.Mx
}

func clamp(v float64, s *mState) float64 { return math.Max(s.Mn, math.Min(s.Mx, v)) }

// ---------------------------------------------------------------- state
func encodeState(s *aggState) string {
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	_ = json.NewEncoder(z).Encode(s)
	_ = z.Close()
	return base64.RawURLEncoding.EncodeToString(b.Bytes())
}

func decodeState(s string) *aggState {
	if s == "" || len(s) > 64<<20 {
		return nil
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil
	}
	z, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil
	}
	var st aggState
	if err := json.NewDecoder(io.LimitReader(z, 256<<20)).Decode(&st); err != nil || st.Root == nil {
		return nil
	}
	return &st
}

// firstRow is the lowest row number there is (0 when none): it changes when rows are forgotten.
func (r *Reader) firstRow() (int64, error) {
	var first int64
	err := r.Rows(RowQuery{AnyTable: true}, func(x *Row) bool { first = x.ID; return false })
	return first, err
}
