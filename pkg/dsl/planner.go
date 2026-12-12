package dsl

import (
	"sort"
	"strconv"
	"strings"

	"auscultix-idx/pkg/segment"
)

// indexedColumns lists the columns that get a secondary index: declared indexes,
// single-column primary and unique keys, and the auto-increment column.
func (mt *managedTable) indexedColumns() []string {
	seen := map[string]bool{}
	var out []string
	add := func(c string) {
		c = strings.ToLower(c)
		if c != "" && !seen[c] {
			seen[c] = true
			out = append(out, c)
		}
	}
	for _, c := range mt.spec.Indexes {
		add(c)
	}
	if len(mt.spec.PrimaryKey) == 1 {
		add(mt.spec.PrimaryKey[0])
	}
	for _, uk := range mt.spec.UniqueKeys {
		if len(uk) == 1 {
			add(uk[0])
		}
	}
	add(mt.spec.AutoIncCol)
	add(mt.spec.TimeCol)
	return out
}

// planIDs returns a superset of the doc IDs that can match ex, or ok=false when no index applies.
// The caller holds mt.idxMu (read).
func (mt *managedTable) planIDs(ex Expr) (map[uint64]struct{}, bool) {
	switch e := ex.(type) {
	case *docIDSet:
		out := make(map[uint64]struct{}, len(e.ids))
		for id := range e.ids {
			out[id] = struct{}{}
		}
		return out, true
	case *CompareExpr:
		if e.ValCol != "" {
			return nil, false
		}
		col := strings.ToLower(e.Col)
		if col == "doc_id" && e.Op == "=" {
			out := map[uint64]struct{}{}
			if id, err := strconv.ParseUint(strings.TrimSpace(e.Val), 10, 64); err == nil {
				out[id] = struct{}{}
			}
			return out, true
		}
		ix := mt.fieldIdx[col]
		if ix == nil {
			return nil, false
		}
		out := map[uint64]struct{}{}
		switch e.Op {
		case "=":
			return out, ix.lookupEq(e.Val, out)
		case "<", "<=":
			return out, ix.lookupRange(bound{}, bound{true, e.Val, e.Op == "<="}, out)
		case ">", ">=":
			return out, ix.lookupRange(bound{true, e.Val, e.Op == ">="}, bound{}, out)
		}
	case *InExpr:
		ix := mt.fieldIdx[strings.ToLower(e.Col)]
		if ix == nil || e.Negate || e.Subquery != nil {
			return nil, false
		}
		out := map[uint64]struct{}{}
		for _, v := range e.Vals {
			if !ix.lookupEq(v, out) {
				return nil, false
			}
		}
		return out, true
	case *BetweenExpr:
		ix := mt.fieldIdx[strings.ToLower(e.Col)]
		if ix == nil || e.Negate {
			return nil, false
		}
		out := map[uint64]struct{}{}
		return out, ix.lookupRange(bound{true, e.Low, true}, bound{true, e.High, true}, out)
	case *BinaryExpr:
		if e.Op == "AND" {
			if set, ok := mt.selectiveEq(e); ok {
				return set, true
			}
		}
		l, okL := mt.planIDs(e.Left)
		if e.Op == "AND" {
			r, okR := mt.planIDs(e.Right)
			switch {
			case okL && okR:
				if len(r) < len(l) {
					l, r = r, l
				}
				for id := range l {
					if _, ok := r[id]; !ok {
						delete(l, id)
					}
				}
				return l, true
			case okL:
				return l, true
			case okR:
				return r, true
			}
			return nil, false
		}
		if !okL {
			return nil, false
		}
		r, okR := mt.planIDs(e.Right)
		if !okR {
			return nil, false
		}
		for id := range r {
			l[id] = struct{}{}
		}
		return l, true
	}
	return nil, false
}

// selectiveEqLimit is how many rows an equality may give to be used alone (selectiveEq).
const selectiveEqLimit = 2048

// selectiveEq: of the indexed equalities (= or IN) ANDed in e, one that gives few rows (at most
// selectiveEqLimit), read alone: a superset of e's rows (the others are checked on each row).
// It spares reading a large equality's rows (ecosystem = 'npm') only to intersect them with a
// small one (name = 'x'). ok=false when there are fewer than two such equalities or all are large.
// The caller holds mt.idxMu (read).
func (mt *managedTable) selectiveEq(e *BinaryExpr) (map[uint64]struct{}, bool) {
	type eq struct {
		col  string
		vals []string
	}
	var eqs []eq
	var walk func(Expr)
	walk = func(x Expr) {
		switch t := x.(type) {
		case *BinaryExpr:
			if t.Op == "AND" {
				walk(t.Left)
				walk(t.Right)
			}
		case *CompareExpr:
			if t.Op == "=" && t.ValCol == "" && mt.fieldIdx[strings.ToLower(t.Col)] != nil {
				eqs = append(eqs, eq{t.Col, []string{t.Val}})
			}
		case *InExpr:
			if !t.Negate && t.Subquery == nil && len(t.Vals) > 0 && mt.fieldIdx[strings.ToLower(t.Col)] != nil {
				eqs = append(eqs, eq{t.Col, t.Vals})
			}
		}
	}
	walk(e)
	if len(eqs) < 2 {
		return nil, false
	}
	var best map[uint64]struct{}
	for _, q := range eqs {
		limit := selectiveEqLimit
		if best != nil {
			limit = len(best) - 1 // only a smaller set helps
		}
		if limit < 0 {
			break
		}
		out := map[uint64]struct{}{}
		ix, ok := mt.fieldIdx[strings.ToLower(q.col)], true
		for _, v := range q.vals {
			if ok = ix.lookupEqCap(v, limit, out); !ok {
				break
			}
		}
		if ok {
			best = out
		}
	}
	return best, best != nil
}

// indexedCandidates fetches the rows the indexes allow for where. ok=false means no index applies.
func (mt *managedTable) indexedCandidates(where Expr) ([]segment.Document, bool, error) {
	return mt.indexedCandidatesCols(where, nil)
}

// indexedCandidatesCols is indexedCandidates for a caller that reads only cols (nil = whole rows):
// rows on disk are then rebuilt from those columns' pages when the segments allow it.
func (mt *managedTable) indexedCandidatesCols(where Expr, cols []string) ([]segment.Document, bool, error) {
	if where == nil {
		return nil, false, nil
	}
	mt.idxMu.RLock()
	set, ok := mt.planIDs(where)
	mt.idxMu.RUnlock()
	if !ok {
		return nil, false, nil
	}
	ids := make([]uint64, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if cols != nil {
		if docs, ok, err := mt.target.ProjectMany(ids, cols); ok || err != nil {
			return docs, true, err
		}
	}
	docs, err := mt.target.GetMany(ids)
	return docs, true, err
}

// selectColumns lists the fields a SELECT reads (WHERE, items, GROUP BY, ORDER BY).
// ok=false when it needs whole rows: *, key, payload or a computed expression.
func selectColumns(s *SelectStmt) ([]string, bool) {
	need := map[string]bool{}
	if !collectWhereCols(s.Where, need) {
		return nil, false
	}
	add := func(c string) bool {
		c = strings.ToLower(c)
		switch c {
		case "*", "key", "payload", "":
			return false
		case "doc_id":
			return true
		}
		if isVirtualCol(c) {
			return false
		}
		need[c] = true
		return true
	}
	for _, it := range s.Items {
		if it.Expr != nil || (it.Col == "*" && it.Func == "") {
			return nil, false
		}
		if it.Col != "*" && !add(it.Col) {
			return nil, false
		}
	}
	for _, g := range s.GroupBy {
		if !add(g) {
			return nil, false
		}
	}
	for _, o := range s.OrderBy {
		if !add(o.Col) {
			return nil, false
		}
	}
	out := make([]string, 0, len(need))
	for c := range need {
		out = append(out, c)
	}
	sort.Strings(out)
	return out, true
}

// collectWhereCols adds the columns a WHERE reads; false when it needs whole rows
// (key, payload, a column-to-column comparison or an unknown expression).
func collectWhereCols(ex Expr, out map[string]bool) bool {
	col := func(c string) bool {
		switch c = strings.ToLower(c); c {
		case "key", "payload", "":
			return false
		case "doc_id":
			return true
		}
		if isVirtualCol(c) {
			return false
		}
		out[c] = true
		return true
	}
	switch e := ex.(type) {
	case nil:
		return true
	case *BinaryExpr:
		return collectWhereCols(e.Left, out) && collectWhereCols(e.Right, out)
	case *NotExpr:
		return collectWhereCols(e.Inner, out)
	case *CompareExpr:
		if e.ValCol != "" && !col(e.ValCol) {
			return false
		}
		return col(e.Col)
	case *InExpr:
		if e.Subquery != nil {
			return false
		}
		return col(e.Col)
	case *BetweenExpr:
		return col(e.Col)
	case *IsNullExpr:
		return col(e.Col)
	}
	return false
}

// lookupValues fetches the rows whose indexed column col may equal one of vals. ok=false when col has no index.
func (mt *managedTable) lookupValues(col string, vals []string) ([]segment.Document, bool, error) {
	return mt.indexedCandidates(&InExpr{Col: col, Vals: vals})
}

func (mt *managedTable) lookupValuesCols(col string, vals []string, cols []string) ([]segment.Document, bool, error) {
	return mt.indexedCandidatesCols(&InExpr{Col: col, Vals: vals}, cols)
}

// joinColumns lists every column a SELECT with joins reads, without table qualifiers, so each
// table can be read through just those columns (a name missing from a table reads as NULL there,
// as it would from the whole row). ok=false when whole rows are needed.
func joinColumns(s *SelectStmt, joins []*JoinClause) ([]string, bool) {
	need := map[string]bool{}
	add := func(c string) bool {
		c = strings.ToLower(c)
		if isVirtualCol(c) {
			return false
		}
		if i := strings.LastIndexByte(c, '.'); i >= 0 {
			c = c[i+1:]
		}
		switch c {
		case "*", "key", "payload", "":
			return false
		case "doc_id":
			return true
		}
		need[c] = true
		return true
	}
	var where func(Expr) bool
	where = func(ex Expr) bool {
		switch e := ex.(type) {
		case nil:
			return true
		case *BinaryExpr:
			return where(e.Left) && where(e.Right)
		case *NotExpr:
			return where(e.Inner)
		case *CompareExpr:
			return (e.ValCol == "" || add(e.ValCol)) && add(e.Col)
		case *InExpr:
			return e.Subquery == nil && add(e.Col)
		case *BetweenExpr:
			return add(e.Col)
		case *IsNullExpr:
			return add(e.Col)
		}
		return false
	}
	if !where(s.Where) || !where(s.Having) {
		return nil, false
	}
	for _, it := range s.Items {
		if it.Expr != nil || (it.Func == "" && strings.HasSuffix(it.Col, "*")) {
			return nil, false
		}
		if it.Col != "*" && !add(it.Col) {
			return nil, false
		}
	}
	for _, g := range s.GroupBy {
		if !add(g) {
			return nil, false
		}
	}
	for _, o := range s.OrderBy {
		if !add(o.Col) {
			return nil, false
		}
	}
	for _, jc := range joins {
		if (jc.LeftCol != "" && !add(jc.LeftCol)) || (jc.RightCol != "" && !add(jc.RightCol)) || !where(jc.On) {
			return nil, false
		}
	}
	out := make([]string, 0, len(need))
	for c := range need {
		out = append(out, c)
	}
	sort.Strings(out)
	return out, true
}
