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
			ix.lookupEq(e.Val, out)
			return out, true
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
			ix.lookupEq(v, out)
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

// indexedCandidates fetches the rows the indexes allow for where. ok=false means no index applies.
func (mt *managedTable) indexedCandidates(where Expr) ([]segment.Document, bool, error) {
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
	docs, err := mt.target.GetMany(ids)
	return docs, true, err
}

// lookupValues fetches the rows whose indexed column col may equal one of vals. ok=false when col has no index.
func (mt *managedTable) lookupValues(col string, vals []string) ([]segment.Document, bool, error) {
	return mt.indexedCandidates(&InExpr{Col: col, Vals: vals})
}
