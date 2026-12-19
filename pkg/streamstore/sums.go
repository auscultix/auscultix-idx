package streamstore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"auscultix-idx/pkg/fsutil"

	"github.com/klauspost/compress/zstd"
)

// One-minute summaries of table rows. Each sealed part of rows gets a summary file (sums-<first>-<last>.part, the
// same row numbers) with, per table and minute: the number of rows, for each number column its count, sum, min, max
// and percentile buckets, and for each text or yes/no column how often each value came (MaxSumValues values a
// minute; rows with other values are not counted by value). They are joined when the rows are joined. Summaries stay
// when the raw data and its rows are pruned, so counts over long times still work; ForgetRows and Clear delete them,
// and parsing again makes them again. TrimSums deletes minutes older than a table's summary keep.
//
// A summary file is one line of JSON (row numbers and the minutes it covers, so a reader can skip it) and then the
// summary, compressed.

const (
	MaxSumValues   = 100
	DefaultSumDays = 400
	SumMinute      = int64(60e6)
)

type sumCol struct {
	C  int64            `json:"c,omitempty"` // numbers
	S  float64          `json:"s,omitempty"`
	Mn float64          `json:"mn,omitempty"`
	Mx float64          `json:"mx,omitempty"`
	P  map[int32]int64  `json:"p,omitempty"`
	Q  map[int32]int64  `json:"q,omitempty"`
	Z  int64            `json:"z,omitempty"`
	V  map[string]int64 `json:"v,omitempty"` // text values (at most MaxSumValues distinct kept)
	T  int64            `json:"t,omitempty"` // total text values seen, cap-dropped ones included
}

type sumMin struct {
	N    int64              `json:"n"`
	Cols map[string]*sumCol `json:"cols"`
}

// sumDoc: table → minute (µs since 1970, a whole minute) → summary.
type sumDoc struct {
	Tables map[string]map[int64]*sumMin `json:"tables"`
}

type sumHead struct {
	First  int64    `json:"first"`
	Last   int64    `json:"last"`
	TMin   int64    `json:"tmin"` // first and last minute
	TMax   int64    `json:"tmax"`
	Tables []string `json:"tables"`
}

func sumName(first, last int64) string { return fmt.Sprintf("sums-%016d-%016d.part", first, last) }

func floorMinute(t int64) int64 { return floorTo(t, SumMinute, 0) }

func (c *sumCol) state() *mState {
	return &mState{S: c.S, C: c.C, Mn: c.Mn, Mx: c.Mx, P: c.P, Q: c.Q, Z: c.Z}
}

func (c *sumCol) set(m *mState) {
	c.S, c.C, c.Mn, c.Mx, c.P, c.Q, c.Z = m.S, m.C, m.Mn, m.Mx, m.P, m.Q, m.Z
}

func (c *sumCol) addNum(v float64) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return
	}
	m := c.state()
	if m.C == 0 || v < m.Mn {
		m.Mn = v
	}
	if m.C == 0 || v > m.Mx {
		m.Mx = v
	}
	m.C++
	m.S += v
	sketchAdd(m, v)
	c.set(m)
}

// putText records a value into the capped map only; T (the true total) is accounted separately so
// merging an older summary's kept values never double-counts what addText already totalled.
func (c *sumCol) putText(s string, n int64) {
	if c.V == nil {
		c.V = map[string]int64{}
	}
	if _, ok := c.V[s]; ok || len(c.V) < MaxSumValues {
		c.V[s] += n
	}
}

func (c *sumCol) addText(s string, n int64) {
	c.T += n
	c.putText(s, n)
}

func (c *sumCol) merge(o *sumCol) {
	m := c.state()
	mergeM(m, o.state())
	c.set(m)
	for k, v := range o.V {
		c.putText(k, v)
	}
	c.T += o.T // o.T carries the cap-dropped count too, which o.V no longer holds
}

func (d *sumDoc) merge(o *sumDoc) {
	for tn, mins := range o.Tables {
		t := d.Tables[tn]
		if t == nil {
			t = map[int64]*sumMin{}
			d.Tables[tn] = t
		}
		for at, m := range mins {
			x := t[at]
			if x == nil {
				x = &sumMin{Cols: map[string]*sumCol{}}
				t[at] = x
			}
			x.N += m.N
			for k, c := range m.Cols {
				if x.Cols[k] == nil {
					x.Cols[k] = &sumCol{}
				}
				x.Cols[k].merge(c)
			}
		}
	}
}

// summarize makes the summary of the rows that went to a table; nil when none did.
func summarize(rows []Row) *sumDoc {
	d := &sumDoc{Tables: map[string]map[int64]*sumMin{}}
	for i := range rows {
		r := &rows[i]
		if r.Table == "" {
			continue
		}
		t := d.Tables[r.Table]
		if t == nil {
			t = map[int64]*sumMin{}
			d.Tables[r.Table] = t
		}
		at := floorMinute(r.T)
		m := t[at]
		if m == nil {
			m = &sumMin{Cols: map[string]*sumCol{}}
			t[at] = m
		}
		m.N++
		col := func(name string) *sumCol {
			c := m.Cols[name]
			if c == nil {
				c = &sumCol{}
				m.Cols[name] = c
			}
			return c
		}
		if r.Name != "" {
			col("name").addText(r.Name, 1)
		}
		for j := range r.Vals {
			v := &r.Vals[j]
			if v.Null {
				continue
			}
			switch v.Type {
			case 'i':
				col(v.Name).addNum(float64(v.I))
			case 'f':
				col(v.Name).addNum(v.F)
			case 'b':
				col(v.Name).addText(strconv.FormatBool(v.I != 0), 1)
			case 's':
				if len(v.S) <= 200 {
					col(v.Name).addText(v.S, 1)
				}
			}
		}
	}
	if len(d.Tables) == 0 {
		return nil
	}
	return d
}

func encodeSums(first, last int64, d *sumDoc, enc *zstd.Encoder) []byte {
	h := sumHead{First: first, Last: last, TMin: math.MaxInt64, TMax: math.MinInt64}
	for tn, mins := range d.Tables {
		h.Tables = append(h.Tables, tn)
		for at := range mins {
			h.TMin, h.TMax = min(h.TMin, at), max(h.TMax, at)
		}
	}
	sort.Strings(h.Tables)
	hb, _ := json.Marshal(h)
	body, _ := json.Marshal(d)
	return enc.EncodeAll(body, append(hb, '\n'))
}

func splitSums(b []byte) (*sumHead, []byte, error) {
	i := bytes.IndexByte(b, '\n')
	if i < 0 {
		return nil, nil, errors.New("streamstore: bad summary file")
	}
	var h sumHead
	if err := json.Unmarshal(b[:i], &h); err != nil {
		return nil, nil, err
	}
	return &h, b[i+1:], nil
}

func decodeSums(body []byte, dec *zstd.Decoder) (*sumDoc, error) {
	raw, err := dec.DecodeAll(body, nil)
	if err != nil {
		return nil, err
	}
	d := &sumDoc{}
	if err := json.Unmarshal(raw, d); err != nil {
		return nil, err
	}
	if d.Tables == nil {
		d.Tables = map[string]map[int64]*sumMin{}
	}
	return d, nil
}

// listSums finds the summary files in order. One that lies inside another (left over while joining) is not listed.
func listSums(dir string) ([]partFile, error) {
	es, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var all []partFile
	for _, e := range es {
		n := e.Name()
		if !strings.HasPrefix(n, "sums-") || !strings.HasSuffix(n, ".part") {
			continue
		}
		f := strings.Split(strings.TrimSuffix(strings.TrimPrefix(n, "sums-"), ".part"), "-")
		if len(f) != 2 {
			continue
		}
		a, err1 := strconv.ParseInt(f[0], 10, 64)
		b, err2 := strconv.ParseInt(f[1], 10, 64)
		if err1 != nil || err2 != nil || b < a {
			continue
		}
		all = append(all, partFile{filepath.Join(dir, n), a, b})
	}
	sort.Slice(all, func(i, j int) bool {
		return all[i].first < all[j].first || all[i].first == all[j].first && all[i].last > all[j].last
	})
	var out []partFile
	for _, p := range all {
		if len(out) > 0 && p.last <= out[len(out)-1].last {
			continue
		}
		out = append(out, p)
	}
	return out, nil
}

// reconcileSums rebuilds any part summary lost to a crash in the window inside Sealing.Write between
// a part's atomic write — which also makes its embedded checkpoint durable — and its summary write.
// On resume the capture engine skips past a durable part's rows, so a summary never written that way
// would stay missing and the Sums aggregation path (long-range and post-prune counts behind alerts and
// dashboards) would undercount by that part forever. For every part file with no matching summary file,
// this re-summarizes its rows and writes the summary. A part whose rows carry no table legitimately has
// no summary (summarize returns nil) and is left as is; such parts are the only ones re-read on a clean
// start. Runs once at Open, single-threaded, before the joiner starts.
func (w *Writer) reconcileSums() error {
	parts, err := listParts(w.dir)
	if err != nil || len(parts) == 0 {
		return err
	}
	sums, err := listSums(w.dir)
	if err != nil {
		return err
	}
	have := make(map[[2]int64]bool, len(sums))
	for _, s := range sums {
		have[[2]int64{s.first, s.last}] = true
	}
	var dec *zstd.Decoder
	for _, p := range parts {
		if have[[2]int64{p.first, p.last}] {
			continue
		}
		if dec == nil {
			if dec, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1)); err != nil {
				return err
			}
			defer dec.Close()
		}
		b, err := os.ReadFile(p.path)
		if err != nil {
			return err
		}
		pt, err := decodePart(b, dec)
		if err != nil {
			return err
		}
		if err := w.writeSums(pt.rows); err != nil {
			return err
		}
	}
	return nil
}

// writeSums stores the summary of rows just stored as a part. Called with sealMu held.
func (w *Writer) writeSums(rows []Row) error {
	d := summarize(rows)
	if d == nil {
		return nil
	}
	first, last := rows[0].ID, rows[len(rows)-1].ID
	return fsutil.WriteFileAtomic(filepath.Join(w.dir, sumName(first, last)), encodeSums(first, last, d, w.senc), 0o644)
}

// joinSums joins the summary files of rows first..last into one, after those rows were joined. Called with joinMu.
func (w *Writer) joinSums(first, last int64) error {
	ss, err := listSums(w.dir)
	if err != nil {
		return err
	}
	var run []partFile
	for _, s := range ss {
		if s.first >= first && s.last <= last {
			run = append(run, s)
		}
	}
	if len(run) < 2 {
		return nil
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return err
	}
	defer dec.Close()
	all := &sumDoc{Tables: map[string]map[int64]*sumMin{}}
	for _, s := range run {
		b, err := os.ReadFile(s.path)
		if err != nil {
			return err
		}
		_, body, err := splitSums(b)
		if err != nil {
			return err
		}
		d, err := decodeSums(body, dec)
		if err != nil {
			return err
		}
		all.merge(d)
	}
	if err := fsutil.WriteFileAtomic(filepath.Join(w.dir, sumName(first, last)), encodeSums(first, last, all, w.jenc), 0o644); err != nil {
		return err
	}
	for _, s := range run {
		if s.first != first || s.last != last {
			w.remove(s.path)
		}
	}
	return nil
}

// forgetSums, before the parts are deleted: a summary file whose rows are in a part still there is made again from
// those of its rows whose raw data is gone (they are hidden and will not be parsed again); the others are summed
// again by parsing.
func (w *Writer) forgetSums() error {
	parts, err := listParts(w.dir)
	if err != nil {
		return err
	}
	ss, err := listSums(w.dir)
	if err != nil {
		return err
	}
	var dec *zstd.Decoder
	defer func() {
		if dec != nil {
			dec.Close()
		}
	}()
	for _, s := range ss {
		var kept []Row
		touched := false
		for _, p := range parts {
			if p.first > s.last || s.first > p.last {
				continue
			}
			touched = true
			if dec == nil {
				if dec, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1)); err != nil {
					return err
				}
			}
			b, err := os.ReadFile(p.path)
			if err != nil {
				return err
			}
			pt, err := decodePart(b, dec)
			if err != nil {
				return err
			}
			for _, r := range pt.rows {
				if r.ID >= s.first && r.ID <= s.last && r.RawFrom <= w.floor.Cut {
					kept = append(kept, r)
				}
			}
		}
		if !touched {
			continue
		}
		w.remove(s.path)
		if d := summarize(kept); d != nil {
			first, last := kept[0].ID, kept[len(kept)-1].ID
			if err := fsutil.WriteFileAtomic(filepath.Join(w.dir, sumName(first, last)), encodeSums(first, last, d, w.jenc), 0o644); err != nil {
				return err
			}
		}
	}
	return nil
}

// TrimSums deletes summary minutes older than days(table) days (0 or less = DefaultSumDays). Files left empty go.
func (w *Writer) TrimSums(days func(table string) int, now time.Time) error {
	w.joinMu.Lock()
	defer w.joinMu.Unlock()
	ss, err := listSums(w.dir)
	if err != nil {
		return err
	}
	oldest := func(tn string) int64 {
		n := days(tn)
		if n <= 0 {
			n = DefaultSumDays
		}
		return now.Add(-time.Duration(n) * 24 * time.Hour).UnixMicro()
	}
	var dec *zstd.Decoder
	defer func() {
		if dec != nil {
			dec.Close()
		}
	}()
	for _, s := range ss {
		b, err := os.ReadFile(s.path)
		if err != nil {
			continue
		}
		h, body, err := splitSums(b)
		if err != nil {
			continue
		}
		old := false
		for _, tn := range h.Tables {
			if h.TMin+SumMinute <= oldest(tn) {
				old = true
			}
		}
		if !old {
			continue
		}
		if dec == nil {
			if dec, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1)); err != nil {
				return err
			}
		}
		d, err := decodeSums(body, dec)
		if err != nil {
			continue
		}
		for tn, mins := range d.Tables {
			before := oldest(tn)
			for at := range mins {
				if at+SumMinute <= before {
					delete(mins, at)
				}
			}
			if len(mins) == 0 {
				delete(d.Tables, tn)
			}
		}
		if len(d.Tables) == 0 {
			w.remove(s.path)
			continue
		}
		if err := fsutil.WriteFileAtomic(s.path, encodeSums(h.First, h.Last, d, w.jenc), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------- reading

type sumFile struct {
	head *sumHead
	doc  *sumDoc
}

const cacheSums = 32

// sumFiles gives the summary files that want picks by their head, keeping recently read ones decoded.
func (r *Reader) sumFiles(want func(*sumHead) bool) ([]sumFile, error) {
	ss, err := listSums(r.dir)
	if err != nil {
		return nil, err
	}
	r.sumMu.Lock()
	defer r.sumMu.Unlock()
	if r.sumHeads == nil {
		r.sumHeads, r.sumDocs = map[string]*sumHead{}, map[string]*sumDoc{}
	}
	var out []sumFile
	seen := map[string]bool{}
	for _, s := range ss {
		st, err := os.Stat(s.path)
		if err != nil {
			continue
		}
		key := s.path + "|" + strconv.FormatInt(st.ModTime().UnixNano(), 10) + "|" + strconv.FormatInt(st.Size(), 10)
		seen[key] = true
		h := r.sumHeads[key]
		var body []byte
		if h == nil {
			b, err := readFile(s.path)
			if err != nil {
				continue // joined away meanwhile
			}
			if h, body, err = splitSums(b); err != nil {
				continue
			}
			r.sumHeads[key] = h
		}
		if !want(h) {
			continue
		}
		d := r.sumDocs[key]
		if d == nil {
			if body == nil {
				b, err := readFile(s.path)
				if err != nil {
					continue
				}
				if _, body, err = splitSums(b); err != nil {
					continue
				}
			}
			if d, err = decodeSums(body, r.dec); err != nil {
				continue
			}
			r.sumDocs[key] = d
			r.sumOrd = append(r.sumOrd, key)
			for len(r.sumOrd) > cacheSums {
				delete(r.sumDocs, r.sumOrd[0])
				r.sumOrd = r.sumOrd[1:]
			}
		}
		out = append(out, sumFile{h, d})
	}
	for k := range r.sumHeads {
		if !seen[k] {
			delete(r.sumHeads, k)
		}
	}
	return out, nil
}

// SumsCheck tells whether a count can be made from the summaries: a table, no query, buckets of whole minutes by
// time and one last level of values (terms) of a text column, and metrics count, sum, avg, min, max, pctl; with values
// only count, since a minute's numbers are not kept per value.
func (s AggSpec) SumsCheck() error {
	if s.Table == "" {
		return errors.New("summaries: pick a table")
	}
	if strings.TrimSpace(s.Query) != "" {
		return errors.New("summaries: no query")
	}
	terms := false
	for i, b := range s.Buckets {
		switch b.Kind {
		case "time":
			if int64(b.Interval)%SumMinute != 0 {
				return errors.New("summaries: time buckets of whole minutes")
			}
		case "terms":
			if i != len(s.Buckets)-1 {
				return errors.New("summaries: values only as the last level")
			}
			terms = true
		default:
			return errors.New("summaries: buckets by time or values only")
		}
	}
	for _, m := range s.Metrics {
		switch m.Kind {
		case "count":
		case "sum", "avg", "min", "max", "pctl":
			if terms {
				return errors.New("summaries: with values only count")
			}
		default:
			return errors.New("summaries: " + m.Kind + " is not kept")
		}
	}
	return nil
}

// aggSums answers Agg from the summaries. Times count by whole minutes: a minute is in when it starts in the range.
// Nothing is resumed: summaries are small.
func aggSums(rds map[string]*Reader, spec AggSpec) (*AggResult, error) {
	if err := spec.SumsCheck(); err != nil {
		return nil, err
	}
	tz := spec.TZ * 1e6
	from, to := spec.TFrom, spec.TTo
	if from != 0 {
		from = floorMinute(from)
	}
	if len(spec.Buckets) > 0 && spec.Buckets[0].Kind == "time" && spec.TFrom != 0 {
		spec.TFrom = floorTo(spec.TFrom, int64(spec.Buckets[0].Interval), tz)
		if spec.TTo != 0 && (spec.TTo-spec.TFrom)/int64(spec.Buckets[0].Interval) > MaxAggBuckets {
			return nil, ErrAggTooMany
		}
	}
	in := func(at int64) bool { return (from == 0 || at >= from) && (to == 0 || at < to) }
	root := &aggNode{}
	nodes := 1
	var walk func(n *aggNode, level int, m *sumMin, at, cnt int64) bool
	walk = func(n *aggNode, level int, m *sumMin, at, cnt int64) bool {
		n.N += cnt
		if n.M == nil {
			n.M = make([]*mState, len(spec.Metrics))
			for i := range n.M {
				n.M[i] = &mState{}
			}
		}
		if level == 0 || spec.Buckets[level-1].Kind == "time" { // the whole minute is in this bucket
			for i, ms := range spec.Metrics {
				if c := m.Cols[ms.Field]; ms.Kind != "count" && c != nil {
					mergeM(n.M[i], c.state())
				}
			}
		}
		if level >= len(spec.Buckets) {
			return true
		}
		child := func(key string, c int64) bool {
			if n.Sub == nil {
				n.Sub = map[string]*aggNode{}
			}
			x := n.Sub[key]
			if x == nil {
				if nodes >= MaxAggBuckets {
					return false
				}
				nodes++
				x = &aggNode{}
				n.Sub[key] = x
			}
			return walk(x, level+1, m, at, c)
		}
		b := spec.Buckets[level]
		if b.Kind == "time" {
			return child(strconv.FormatInt(floorTo(at, int64(b.Interval), tz), 10), cnt)
		}
		var got, present int64
		if c := m.Cols[b.Field]; c != nil {
			for v, k := range c.V {
				got += k
				if !child("s"+v, k) {
					return false
				}
			}
			// present = rows that had this field. Newer summaries record the true total in T;
			// older ones (T==0) only know the kept total (got), so fall back to it. The gap
			// present-got is the terms dropped by the MaxSumValues cap: those are Other, not
			// Missing, matching the scan path where terms beyond the requested size are Other.
			present = got
			if c.T > got {
				present = c.T
			}
		}
		n.Missing += cnt - present
		n.Over += present - got
		return true
	}
	names := make([]string, 0, len(rds))
	for d := range rds {
		names = append(names, d)
	}
	sort.Strings(names)
	var scanned int64
	for _, d := range names {
		fs, err := rds[d].sumFiles(func(h *sumHead) bool {
			return has(h.Tables, spec.Table) && (from == 0 || h.TMax >= from) && (to == 0 || h.TMin < to)
		})
		if err != nil {
			return nil, err
		}
		for _, f := range fs {
			for at, m := range f.doc.Tables[spec.Table] {
				if !in(at) {
					continue
				}
				scanned++
				if !walk(root, 0, m, at, m.N) {
					return nil, ErrAggTooMany
				}
			}
		}
	}
	out := finish(root, spec, 0, tz)
	out.Scanned, out.Sums = scanned, true
	return out, nil
}
