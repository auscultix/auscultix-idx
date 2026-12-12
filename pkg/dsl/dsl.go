// Package dsl implements a standard SQL-like Query Language executing directly
// against auscultix-idx's Mutable and Append-Only inverted-index engines.
package dsl

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"auscultix-idx/pkg/appendlog"
	"auscultix-idx/pkg/segment"
	"auscultix-idx/pkg/store"
	"auscultix-idx/pkg/tokenizer"
)

type Result struct {
	Command      string           `json:"command"`
	TookMs       float64          `json:"tookMs"`
	Affected     int              `json:"affected,omitempty"`
	LastInsertID uint64           `json:"lastInsertId,omitempty"`
	Count        int              `json:"count,omitempty"`
	Verified     *bool            `json:"verified,omitempty"`
	Stats        *store.Stats     `json:"stats,omitempty"`
	Rows         []map[string]any `json:"rows,omitempty"`
	// Columns names the result columns in order (general executor); a repeated name gets ":n"
	Columns []string `json:"columns,omitempty"`
}

// Target abstracts Mutable (*store.Store) and Append-Only (*appendlog.Log) engines.
type Target interface {
	IsAppendOnly() bool
	Put(key string, payload []byte, fields map[string]string) (uint64, error)
	// PutDeferred writes without waiting for the disk; Sync then makes a group of writes durable.
	PutDeferred(key string, payload []byte, fields map[string]string) (uint64, error)
	Sync() error
	Get(id uint64) (*segment.Document, bool, error)
	GetByKey(key string) (*segment.Document, bool, error)
	Delete(id uint64) error
	DeleteMany(ids []uint64) error
	DeleteByKey(key string) error
	Search(query string, limit int, loadPayload bool) ([]store.SearchHit, error)
	AllDocs() ([]segment.Document, error)
	GetMany(ids []uint64) ([]segment.Document, error)
	ProjectMany(ids []uint64, cols []string) ([]segment.Document, bool, error)
	TextIndexed(col string) bool
	ColumnAnalyzer(col string) *tokenizer.Analyzer
	SearchTerms(terms []string, limit int, loadPayload bool) ([]store.SearchHit, error)
	SegmentsSnapshot() ([]*segment.Reader, []segment.Document)
	Flush() error
	Compact() error
	Verify() (bool, error)
	Stats() store.Stats
}

type MutableTarget struct{ S *store.Store }

func (m MutableTarget) IsAppendOnly() bool { return false }
func (m MutableTarget) Put(k string, p []byte, f map[string]string) (uint64, error) {
	return m.S.Put(k, p, f)
}
func (m MutableTarget) Get(id uint64) (*segment.Document, bool, error) { return m.S.Get(id) }
func (m MutableTarget) GetByKey(k string) (*segment.Document, bool, error) {
	return m.S.GetByKey(k)
}
func (m MutableTarget) Delete(id uint64) error { return m.S.Delete(id) }
func (m MutableTarget) PutDeferred(k string, p []byte, f map[string]string) (uint64, error) {
	return m.S.PutDeferred(k, p, f)
}
func (m MutableTarget) Sync() error { return m.S.Sync() }
func (m MutableTarget) DeleteMany(ids []uint64) error {
	return m.S.DeleteMany(ids)
}
func (m MutableTarget) DeleteByKey(k string) error { return m.S.DeleteByKey(k) }
func (m MutableTarget) Search(q string, l int, p bool) ([]store.SearchHit, error) {
	return m.S.Search(q, l, p)
}
func (m MutableTarget) AllDocs() ([]segment.Document, error) { return m.S.AllDocs() }
func (m MutableTarget) TextIndexed(col string) bool          { return m.S.TextIndexed(col) }
func (m MutableTarget) ColumnAnalyzer(col string) *tokenizer.Analyzer {
	return m.S.ColumnAnalyzer(col)
}
func (m MutableTarget) SearchTerms(t []string, l int, p bool) ([]store.SearchHit, error) {
	return m.S.SearchTerms(t, l, p)
}
func (m MutableTarget) ProjectMany(ids []uint64, cols []string) ([]segment.Document, bool, error) {
	return m.S.ProjectMany(ids, cols)
}
func (m MutableTarget) GetMany(ids []uint64) ([]segment.Document, error) {
	return m.S.GetMany(ids)
}
func (m MutableTarget) SegmentsSnapshot() ([]*segment.Reader, []segment.Document) {
	return m.S.SegmentsSnapshot()
}
func (m MutableTarget) Flush() error          { return m.S.Flush() }
func (m MutableTarget) Compact() error        { return m.S.Compact() }
func (m MutableTarget) Verify() (bool, error) { return true, nil }
func (m MutableTarget) Stats() store.Stats    { return m.S.Stats() }

type AppendTarget struct{ L *appendlog.Log }

func (a AppendTarget) IsAppendOnly() bool { return true }
func (a AppendTarget) Put(k string, p []byte, f map[string]string) (uint64, error) {
	return a.L.Append(k, p, f)
}
func (a AppendTarget) PutDeferred(k string, p []byte, f map[string]string) (uint64, error) {
	return a.L.AppendDeferred(k, p, f)
}
func (a AppendTarget) Sync() error                                    { return a.L.Sync() }
func (a AppendTarget) Get(id uint64) (*segment.Document, bool, error) { return a.L.Get(id) }
func (a AppendTarget) GetByKey(k string) (*segment.Document, bool, error) {
	return nil, false, fmt.Errorf("append-only store does not support key lookup")
}

// DeleteMany removes rows (retention): an append-only table never changes a row, but old rows can go.
func (a AppendTarget) DeleteMany(ids []uint64) error { return a.L.DeleteMany(ids) }
func (a AppendTarget) Delete(id uint64) error        { return a.L.DeleteMany([]uint64{id}) }
func (a AppendTarget) DeleteByKey(k string) error {
	return fmt.Errorf("append-only store is immutable (DELETE not allowed)")
}
func (a AppendTarget) Search(q string, l int, p bool) ([]store.SearchHit, error) {
	return a.L.Search(q, l, p)
}
func (a AppendTarget) AllDocs() ([]segment.Document, error) { return a.L.AllDocs() }
func (a AppendTarget) TextIndexed(col string) bool          { return a.L.TextIndexed(col) }
func (a AppendTarget) ColumnAnalyzer(col string) *tokenizer.Analyzer {
	return a.L.ColumnAnalyzer(col)
}
func (a AppendTarget) SearchTerms(t []string, l int, p bool) ([]store.SearchHit, error) {
	return a.L.SearchTerms(t, l, p)
}
func (a AppendTarget) ProjectMany(ids []uint64, cols []string) ([]segment.Document, bool, error) {
	return a.L.ProjectMany(ids, cols)
}
func (a AppendTarget) GetMany(ids []uint64) ([]segment.Document, error) {
	return a.L.GetMany(ids)
}
func (a AppendTarget) SegmentsSnapshot() ([]*segment.Reader, []segment.Document) {
	return a.L.SegmentsSnapshot()
}
func (a AppendTarget) Flush() error          { return a.L.Seal() }
func (a AppendTarget) Compact() error        { return a.L.Compact() }
func (a AppendTarget) Verify() (bool, error) { return a.L.VerifyIntegrity() }
func (a AppendTarget) Stats() store.Stats    { return a.L.Stats() }

// Exec parses and executes a single SQL statement against target.
func Exec(target Target, sql string) (*Result, error) {
	return ExecParams(target, sql)
}

// ExecParams parses and executes a single SQL statement with bound parameters (? or $1).
func ExecParams(target Target, sql string, params ...any) (*Result, error) {
	results, err := ExecAllCtxParams(context.Background(), target, sql, params)
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("empty query")
	}
	return results[len(results)-1], nil
}

// ExecAll parses and executes one or more semicolon-separated SQL statements.
func ExecAll(target Target, sql string) ([]*Result, error) {
	return ExecAllCtxParams(context.Background(), target, sql, nil)
}

// ExecAllCtx parses and executes one or more semicolon-separated SQL statements with cancellation support.
func ExecAllCtx(ctx context.Context, target Target, sql string) ([]*Result, error) {
	return ExecAllCtxParams(ctx, target, sql, nil)
}

// ExecAllCtxParams parses and executes statements with bound parameters (? or $1) and cancellation support.
func ExecAllCtxParams(ctx context.Context, target Target, sql string, params []any) ([]*Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	stmts, err := parseStatementsParams(sql, params)
	if err != nil {
		return nil, err
	}
	out := make([]*Result, 0, len(stmts))
	for _, st := range stmts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		res, err := execOne(target, st)
		if err != nil {
			return nil, err
		}
		out = append(out, res)
	}
	return out, nil
}

func execOne(target Target, st any) (*Result, error) {
	t0 := time.Now()
	var res *Result
	var execErr error
	switch s := st.(type) {
	case *SelectStmt:
		res, execErr = execSelect(target, s)
	case *InsertStmt:
		res, execErr = execInsert(target, s)
	case *UpdateStmt:
		res, execErr = execUpdate(target, s)
	case *DeleteStmt:
		res, execErr = execDelete(target, s)
	case *SimpleStmt:
		res, execErr = execSimple(target, s)
	case *CreateTableStmt:
		res = &Result{Command: "CREATE TABLE"}
	default:
		return nil, fmt.Errorf("DDL statement requires Catalog.Exec: %T", st)
	}
	if execErr != nil {
		return nil, execErr
	}
	res.TookMs = float64(time.Since(t0).Microseconds()) / 1000.0
	return res, nil
}

func execSimple(target Target, s *SimpleStmt) (*Result, error) {
	switch s.Command {
	case "CREATE":
		return &Result{Command: "CREATE"}, nil
	case "COMPACT", "SEAL":
		if err := target.Compact(); err != nil {
			return nil, err
		}
		return &Result{Command: s.Command}, nil
	case "VERIFY":
		ok, err := target.Verify()
		if err != nil {
			return nil, err
		}
		return &Result{Command: "VERIFY", Verified: &ok}, nil
	case "STATS":
		st := target.Stats()
		return &Result{Command: "STATS", Stats: &st}, nil
	default:
		return nil, fmt.Errorf("unsupported command %q", s.Command)
	}
}

func execInsert(target Target, s *InsertStmt) (*Result, error) {
	cols := s.Cols
	if len(cols) == 0 {
		cols = []string{"key", "payload"}
	}
	rows := make([]map[string]any, 0, len(s.Rows))
	for _, vals := range s.Rows {
		if len(cols) != len(vals) {
			return nil, fmt.Errorf("column count (%d) != value count (%d)", len(cols), len(vals))
		}
		var key string
		var payload []byte
		fields := map[string]string{}
		for i, c := range cols {
			switch c {
			case "key":
				key = vals[i]
			case "payload":
				payload = []byte(vals[i])
			default:
				fields[c] = vals[i]
			}
		}
		if len(fields) == 0 {
			fields = nil
		}
		id, err := target.Put(key, payload, fields)
		if err != nil {
			return nil, err
		}
		rows = append(rows, map[string]any{"doc_id": id, "key": key})
	}
	return &Result{Command: s.Command, Affected: len(rows), Rows: rows}, nil
}

func execUpdate(target Target, s *UpdateStmt) (*Result, error) {
	if target.IsAppendOnly() {
		return nil, fmt.Errorf("append-only store is immutable (UPDATE not allowed)")
	}
	cands, err := fetchCandidates(target, s.Where)
	if err != nil {
		return nil, err
	}
	affected := 0
	for _, d := range cands {
		if s.Where != nil && !evalExpr(d, s.Where) {
			continue
		}
		newPayload := d.Payload
		newFields := map[string]string{}
		for k, v := range d.Fields {
			newFields[k] = v
		}
		newKey := d.Key
		for k, v := range s.Sets {
			switch k {
			case "payload":
				newPayload = []byte(v)
			case "key":
				newKey = v
			default:
				newFields[k] = v
			}
		}
		if len(newFields) == 0 {
			newFields = nil
		}
		if _, err := target.Put(newKey, newPayload, newFields); err != nil {
			return nil, err
		}
		affected++
	}
	return &Result{Command: "UPDATE", Affected: affected}, nil
}

func execDelete(target Target, s *DeleteStmt) (*Result, error) {
	if target.IsAppendOnly() {
		return nil, fmt.Errorf("append-only store is immutable (DELETE not allowed)")
	}
	cands, err := fetchCandidates(target, s.Where)
	if err != nil {
		return nil, err
	}
	affected := 0
	for _, d := range cands {
		if s.Where != nil && !evalExpr(d, s.Where) {
			continue
		}
		if err := target.Delete(d.ID); err != nil {
			return nil, err
		}
		affected++
	}
	return &Result{Command: "DELETE", Affected: affected}, nil
}

func execSelect(target Target, s *SelectStmt) (*Result, error) {
	return execSelectWithTypes(target, s, nil)
}

func execSelectWithTypes(target Target, s *SelectStmt, colTypes map[string]string) (*Result, error) {
	hasAgg := len(s.GroupBy) > 0
	for _, it := range s.Items {
		if it.Func != "" {
			hasAgg = true
			break
		}
	}

	if hasAgg {
		if colRows, ok := tryAggregateColumnar(target, s, colTypes); ok {
			return &Result{
				Command: "SELECT",
				Count:   len(colRows),
				Rows:    colRows,
			}, nil
		}
	}

	fetchLimit := -1 // unlimited unless pushed down
	if !hasAgg && !s.Distinct && len(s.OrderBy) == 0 && s.Limit >= 0 {
		// Only push down LIMIT directly if the WHERE clause is purely a MATCH index query
		if ce, ok := s.Where.(*CompareExpr); ok && ce.Op == "MATCH" {
			fetchLimit = s.Limit + s.Offset
		}
	}
	cands, err := fetchCandidatesLimit(target, s.Where, fetchLimit)
	if err != nil {
		return nil, err
	}
	matched := make([]segment.Document, 0, len(cands))
	for _, d := range cands {
		if s.Where == nil || evalExpr(d, s.Where) {
			matched = append(matched, d)
		}
	}

	var rows []map[string]any
	if hasAgg {
		rows = aggregateDocs(matched, s, colTypes)
	} else {
		if len(s.OrderBy) > 0 {
			sortDocs(matched, s.OrderBy, colTypes)
		}
		if s.Offset > 0 {
			if s.Offset >= len(matched) {
				matched = nil
			} else {
				matched = matched[s.Offset:]
			}
		}
		if s.Limit >= 0 && len(matched) > s.Limit {
			matched = matched[:s.Limit]
		}
		rows = make([]map[string]any, 0, len(matched))
		seenDistinct := map[string]bool{}
		for _, d := range matched {
			row := projectDoc(&d, s.Items, colTypes)
			if s.Distinct {
				b, _ := json.Marshal(row)
				if seenDistinct[string(b)] {
					continue
				}
				seenDistinct[string(b)] = true
			}
			rows = append(rows, row)
		}
	}

	return &Result{
		Command: "SELECT",
		Count:   len(rows),
		Rows:    rows,
	}, nil
}

// declaredKey marks a table that declares its own column named key: WHERE key = … is then an
// ordinary column test, not a lookup by the store's document key.
type declaredKey struct{ Target }

func fetchCandidates(target Target, where Expr) ([]segment.Document, error) {
	return fetchCandidatesLimit(target, where, -1)
}

func fetchCandidatesLimit(target Target, where Expr, limit int) ([]segment.Document, error) {
	if ce, ok := where.(*CompareExpr); ok && ce.Op == "=" {
		if _, own := target.(declaredKey); ce.Col == "key" && !own && !target.IsAppendOnly() {
			d, found, err := target.GetByKey(ce.Val)
			if err != nil || !found {
				return nil, err
			}
			return []segment.Document{*d}, nil
		}
		if ce.Col == "doc_id" {
			id, err := strconv.ParseUint(ce.Val, 10, 64)
			if err == nil {
				d, found, gerr := target.Get(id)
				if gerr != nil || !found {
					return nil, gerr
				}
				return []segment.Document{*d}, nil
			}
		}
	}

	if sd, ok := extractIndexSeed(where, target); ok {
		var hits []store.SearchHit
		var err error
		if len(sd.legacy) > 0 {
			lim := limit
			if len(sd.terms) > 0 {
				lim = -1
			}
			if hits, err = target.Search(strings.Join(sd.legacy, " "), lim, true); err != nil {
				return nil, err
			}
		}
		if len(sd.terms) > 0 {
			th, err := target.SearchTerms(sd.terms, -1, true)
			if err != nil {
				return nil, err
			}
			if len(sd.legacy) > 0 {
				keep := make(map[uint64]bool, len(th))
				for _, h := range th {
					keep[h.DocID] = true
				}
				w := hits[:0]
				for _, h := range hits {
					if keep[h.DocID] {
						w = append(w, h)
					}
				}
				hits = w
			} else {
				hits = th
			}
		}
		out := make([]segment.Document, 0, len(hits))
		for _, h := range hits {
			out = append(out, segment.Document{
				ID:      h.DocID,
				Key:     h.Key,
				Fields:  h.Fields,
				Payload: h.Payload,
			})
		}
		return out, nil
	}

	return target.AllDocs()
}

// indexSeed is a sound inverted-index pre-filter: rows that can match have all of it. legacy
// words go through the query syntax of the standard rules; terms are exact stored terms from
// columns with their own analyzer.
type indexSeed struct {
	legacy []string
	terms  []string
}

func (s indexSeed) empty() bool { return len(s.legacy) == 0 && len(s.terms) == 0 }

// extractIndexSeed extracts a sound inverted-index pre-filter when possible.
func extractIndexSeed(ex Expr, target Target) (indexSeed, bool) {
	switch e := ex.(type) {
	case *CompareExpr:
		if e.Col == "key" || e.Col == "doc_id" || e.ValCol != "" || isVirtualCol(e.Col) {
			return indexSeed{}, false
		}
		if an := target.ColumnAnalyzer(e.Col); an != nil {
			scoped := func(ts []string) indexSeed {
				seen := map[string]bool{}
				var sd indexSeed
				for _, t := range ts {
					if t != "" && !seen[t] {
						seen[t] = true
						sd.terms = append(sd.terms, e.Col+":"+t)
					}
				}
				return sd
			}
			switch e.Op {
			case "=": // the same rules on the same value give the same terms
				if sd := scoped(an.Terms([]byte(e.Val))); !sd.empty() {
					return sd, true
				}
			case "CONTAINS":
				if ts, ok := an.SubstringTerms([]byte(e.Val), true); ok {
					return scoped(ts), true
				}
			case "MATCH":
				var all []string
				for _, w := range strings.Fields(e.Val) {
					if strings.HasPrefix(w, "-") || strings.HasSuffix(w, "*") || strings.EqualFold(w, "or") {
						if strings.EqualFold(w, "or") {
							return indexSeed{}, false
						}
						continue
					}
					ts, ok := an.SubstringTerms([]byte(w), true)
					if !ok {
						return indexSeed{}, false
					}
					all = append(all, ts...)
				}
				if sd := scoped(all); !sd.empty() {
					return sd, true
				}
			}
			return indexSeed{}, false
		}
		if !target.TextIndexed(e.Col) {
			return indexSeed{}, false // the column's text is not in the full-text index: scan instead
		}
		val := strings.ToLower(strings.TrimSpace(e.Val))
		switch e.Op {
		case "=":
			if len(val) < 2 || strings.ContainsAny(val, " \t/\\:.-_") {
				return indexSeed{}, false
			}
			if e.Col == "payload" || e.Col == "text" {
				return indexSeed{legacy: []string{val}}, true
			}
			return indexSeed{legacy: []string{e.Col + ":" + val}}, true
		case "MATCH":
			if val != "" {
				return indexSeed{legacy: []string{val}}, true
			}
		}
		// CONTAINS under the standard rules: words are not substrings ("ass" is in "password"
		// but not among its terms), so it scans; give the column an n-gram analyzer to index it.
	case *BinaryExpr:
		if e.Op == "AND" {
			l, okL := extractIndexSeed(e.Left, target)
			r, okR := extractIndexSeed(e.Right, target)
			if okL && okR {
				return indexSeed{legacy: append(l.legacy, r.legacy...), terms: append(l.terms, r.terms...)}, true
			}
			if okL {
				return l, true
			}
			if okR {
				return r, true
			}
		}
	}
	return indexSeed{}, false
}

func docField(d segment.Document, col string) (string, bool) {
	switch col {
	case "doc_id":
		return strconv.FormatUint(d.ID, 10), true
	case "key", "payload":
		if v, ok := d.Fields[col]; ok { // a declared column of that name
			return v, true
		}
		if col == "key" {
			return d.Key, d.Key != ""
		}
		return string(d.Payload), d.Payload != nil
	default:
		if d.Fields != nil {
			if v, ok := d.Fields[col]; ok {
				return v, true
			}
		}
		if v, ok, virtual := virtualField(d, col); virtual {
			return v, ok
		}
		// Fallback to top-level JSON field if payload is JSON
		if len(d.Payload) > 1 && d.Payload[0] == '{' {
			var obj map[string]any
			if json.Unmarshal(d.Payload, &obj) == nil {
				for k, v := range obj {
					if strings.EqualFold(k, col) {
						return fmt.Sprint(v), true
					}
				}
			}
		}
		return "", false
	}
}

func evalExpr(d segment.Document, ex Expr) bool {
	switch e := ex.(type) {
	case *BinaryExpr:
		if e.Op == "AND" {
			return evalExpr(d, e.Left) && evalExpr(d, e.Right)
		}
		return evalExpr(d, e.Left) || evalExpr(d, e.Right)
	case *NotExpr:
		return !evalExpr(d, e.Inner)
	case *IsNullExpr:
		_, ok := docField(d, e.Col)
		if e.Negate {
			return ok
		}
		return !ok
	case *docIDSet:
		_, hit := e.ids[d.ID]
		return hit
	case *InExpr:
		val, ok := docField(d, e.Col)
		hit := false
		if ok {
			for _, candidate := range e.Vals {
				if strings.EqualFold(val, candidate) {
					hit = true
					break
				}
			}
		}
		if e.Negate {
			return !hit
		}
		return hit
	case *BetweenExpr:
		val, ok := docField(d, e.Col)
		hit := ok && compareValues(val, e.Low) >= 0 && compareValues(val, e.High) <= 0
		if e.Negate {
			return !hit
		}
		return hit
	case *CompareExpr:
		val, ok := docField(d, e.Col)
		if !ok {
			return false
		}
		rhsVal := e.Val
		if e.ValCol != "" {
			rv, ok2 := docField(d, e.ValCol)
			if !ok2 {
				return false
			}
			rhsVal = rv
		}
		switch e.Op {
		case "=":
			return val == rhsVal
		case "!=", "<>":
			return val != rhsVal
		case "<":
			return compareValues(val, rhsVal) < 0
		case "<=":
			return compareValues(val, rhsVal) <= 0
		case ">":
			return compareValues(val, rhsVal) > 0
		case ">=":
			return compareValues(val, rhsVal) >= 0
		case "LIKE":
			return matchLike(strings.ToLower(val), strings.ToLower(e.Val))
		case "CONTAINS":
			return containsFold(val, e.Val)
		case "MATCH":
			lv := strings.ToLower(val)
			terms := strings.Fields(strings.ToLower(e.Val))
			if len(terms) == 0 {
				return false
			}
			for _, term := range terms {
				if strings.HasPrefix(term, "-") {
					neg := strings.TrimSuffix(strings.TrimPrefix(term, "-"), "*")
					if neg != "" && strings.Contains(lv, neg) {
						return false
					}
				} else {
					pos := strings.TrimSuffix(term, "*")
					if pos != "" && !strings.Contains(lv, pos) {
						return false
					}
				}
			}
			return true
		}
	}
	return false
}

func compareValues(a, b string) int {
	fa, errA := strconv.ParseFloat(strings.TrimSpace(a), 64)
	fb, errB := strconv.ParseFloat(strings.TrimSpace(b), 64)
	if errA == nil && errB == nil {
		if fa < fb {
			return -1
		}
		if fa > fb {
			return 1
		}
		return 0
	}
	al, bl := strings.ToLower(a), strings.ToLower(b)
	if al < bl {
		return -1
	}
	if al > bl {
		return 1
	}
	return 0
}

func matchLike(s, pat string) bool {
	pat = strings.ReplaceAll(pat, "*", "%")
	// DP wildcard match for % (any seq) and _ (single char)
	si, pi, starIdx, matchIdx := 0, 0, -1, 0
	for si < len(s) {
		if pi < len(pat) && (pat[pi] == '_' || pat[pi] == s[si]) {
			si++
			pi++
		} else if pi < len(pat) && pat[pi] == '%' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pat) && pat[pi] == '%' {
		pi++
	}
	return pi == len(pat)
}

// sortDocs orders rows as SQLite does: NULL first, numbers before text, text byte by byte
// (case matters unless COLLATE NOCASE), values read with the column's type; ties keep row order.
func sortDocs(docs []segment.Document, order []OrderItem, colTypes ...map[string]string) {
	affs := make([]byte, len(order))
	for k, o := range order {
		typ := ""
		if len(colTypes) > 0 {
			typ = colTypes[0][strings.ToLower(o.Col)]
		}
		affs[k] = affinityOf(typ)
	}
	val := func(d segment.Document, k int) gval {
		v, ok := docField(d, order[k].Col)
		if !ok {
			return gNullVal
		}
		return fromStored(v, affs[k])
	}
	sort.SliceStable(docs, func(i, j int) bool {
		for k, o := range order {
			cmp := gorder(val(docs[i], k), val(docs[j], k), o.NoCase)
			if cmp != 0 {
				if o.Desc {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return docs[i].ID < docs[j].ID
	})
}

func castFieldValue(v string, typ string) any {
	switch strings.ToUpper(typ) {
	case "UINT64", "UINT":
		if u, err := strconv.ParseUint(v, 10, 64); err == nil {
			return u
		}
	case "INT64", "INT", "INTEGER":
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	case "FLOAT64", "FLOAT", "DOUBLE", "REAL":
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	case "BOOL", "BOOLEAN":
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return v
}

func projectDoc(d *segment.Document, items []SelectItem, colTypes map[string]string) map[string]any {
	if len(items) == 0 || (len(items) == 1 && items[0].Col == "*" && items[0].Func == "") {
		row := make(map[string]any, len(d.Fields)+3)
		for k, v := range d.Fields {
			row[k] = castFieldValue(v, colTypes[k])
		}
		row["doc_id"] = d.ID
		if d.Key != "" {
			row["key"] = d.Key
		}
		if d.Payload != nil {
			row["payload"] = string(d.Payload)
		}
		return row
	}
	row := map[string]any{}
	for _, it := range items {
		name := it.Alias
		if name == "" {
			name = it.Col
		}
		if it.Expr != nil {
			v, isNull := it.Expr.Eval(*d)
			if isNull {
				row[name] = nil
			} else if lit, ok := it.Expr.(*scalarLit); ok && lit.isNum {
				row[name] = fromStored(v, affNum).out() // SELECT 1 gives a number, as in SQLite
			} else {
				row[name] = v
			}
			continue
		}
		v, ok := docField(*d, it.Col)
		if !ok {
			row[name] = nil
		} else if it.Col == "doc_id" {
			row[name] = d.ID
		} else {
			row[name] = castFieldValue(v, colTypes[it.Col])
		}
	}
	return row
}

// colTypes, when given, types MIN / MAX results by their column (SELECT max(id) gives a number).
func aggregateDocs(docs []segment.Document, s *SelectStmt, colTypes ...map[string]string) []map[string]any {
	type group struct {
		keyVals map[string]string
		docs    []segment.Document
	}
	groups := map[string]*group{}
	var orderKeys []string

	for _, d := range docs {
		var kb strings.Builder
		kv := map[string]string{}
		for _, gcol := range s.GroupBy {
			v, _ := docField(d, gcol)
			kv[gcol] = v
			kb.WriteString(v)
			kb.WriteByte(0)
		}
		gk := kb.String()
		g, ok := groups[gk]
		if !ok {
			g = &group{keyVals: kv}
			groups[gk] = g
			orderKeys = append(orderKeys, gk)
		}
		g.docs = append(g.docs, d)
	}
	if len(s.GroupBy) == 0 && len(groups) == 0 {
		groups[""] = &group{keyVals: map[string]string{}}
		orderKeys = []string{""}
	}

	var rows []map[string]any
	for _, gk := range orderKeys {
		g := groups[gk]
		row := map[string]any{}
		for _, it := range s.Items {
			outKey := it.Alias
			if outKey == "" {
				if it.Func != "" {
					outKey = strings.ToLower(it.Func) + "(" + it.Col + ")"
				} else {
					outKey = it.Col
				}
			}
			if it.Func == "" {
				row[outKey] = g.keyVals[it.Col]
				continue
			}
			row[outKey] = computeAgg(it.Func, it.Col, it.Distinct, g.docs)
			if v, ok := row[outKey].(string); ok && len(colTypes) > 0 && (strings.EqualFold(it.Func, "MIN") || strings.EqualFold(it.Func, "MAX")) {
				row[outKey] = castFieldValue(v, colTypes[0][it.Col])
			}
		}
		if s.Having != nil && !evalGroupHaving(row, s.Having) {
			continue
		}
		rows = append(rows, row)
	}

	if len(s.OrderBy) > 0 {
		sort.Slice(rows, func(i, j int) bool {
			for _, o := range s.OrderBy {
				va := fmt.Sprint(rows[i][o.Col])
				vb := fmt.Sprint(rows[j][o.Col])
				if o.NoCase {
					va = strings.ToLower(va)
					vb = strings.ToLower(vb)
				}
				cmp := compareValues(va, vb)
				if cmp != 0 {
					if o.Desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return false
		})
	}
	if s.Limit >= 0 && len(rows) > s.Limit {
		rows = rows[:s.Limit]
	}
	return rows
}

func computeAgg(fn, col string, distinct bool, docs []segment.Document) any {
	switch fn {
	case "COUNT":
		if col == "*" {
			return len(docs)
		}
		if distinct {
			seen := map[string]bool{}
			for _, d := range docs {
				if v, ok := docField(d, col); ok {
					seen[v] = true
				}
			}
			return len(seen)
		}
		cnt := 0
		for _, d := range docs {
			if _, ok := docField(d, col); ok {
				cnt++
			}
		}
		return cnt
	case "SUM", "AVG":
		sum := 0.0
		cnt := 0
		for _, d := range docs {
			if v, ok := docField(d, col); ok {
				if f, err := strconv.ParseFloat(v, 64); err == nil {
					sum += f
					cnt++
				}
			}
		}
		if fn == "SUM" {
			return sum
		}
		if cnt == 0 {
			return 0.0
		}
		return math.Round((sum/float64(cnt))*1000) / 1000
	case "MIN", "MAX":
		best := ""
		has := false
		for _, d := range docs {
			v, ok := docField(d, col)
			if !ok {
				continue
			}
			if !has {
				best = v
				has = true
				continue
			}
			cmp := compareValues(v, best)
			if (fn == "MIN" && cmp < 0) || (fn == "MAX" && cmp > 0) {
				best = v
			}
		}
		if !has {
			return nil
		}
		return best
	}
	return nil
}

func evalGroupHaving(row map[string]any, ex Expr) bool {
	if ce, ok := ex.(*CompareExpr); ok {
		raw, exists := row[ce.Col]
		if !exists {
			return false
		}
		cmp := compareValues(fmt.Sprint(raw), ce.Val)
		switch ce.Op {
		case "=":
			return cmp == 0
		case "!=", "<>":
			return cmp != 0
		case ">":
			return cmp > 0
		case ">=":
			return cmp >= 0
		case "<":
			return cmp < 0
		case "<=":
			return cmp <= 0
		}
	}
	return true
}
