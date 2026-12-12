package dsl

import (
	"fmt"
	"strings"
)

// Foreign keys on writes: a child row may only point at a parent row that exists (as SQLite
// does with PRAGMA foreign_keys = ON). Deletes of parents are handled in foreignkey.go.

var errFKFailed = fmt.Errorf("FOREIGN KEY constraint failed")

type fkCache map[string]bool

func (c *Catalog) parentExists(ref *ForeignKey, val string, tx *TxState, cache fkCache) (bool, error) {
	ck := ref.Table + "\x00" + ref.Column + "\x00" + val
	if ok, seen := cache[ck]; seen {
		return ok, nil
	}
	c.mu.RLock()
	pmt, ok := c.tables[strings.ToLower(ref.Table)]
	c.mu.RUnlock()
	if !ok {
		return false, nil
	}
	col := strings.ToLower(ref.Column)
	if col == "" && len(pmt.spec.PrimaryKey) > 0 {
		col = strings.ToLower(pmt.spec.PrimaryKey[0])
	}
	if col == "" {
		col = "doc_id"
	}
	filter := &CompareExpr{Col: col, Op: "=", Val: val}
	docs, used, err := pmt.indexedCandidates(filter)
	if err != nil {
		return false, err
	}
	if !used {
		if docs, err = fetchCandidates(pmt.target, filter); err != nil {
			return false, err
		}
	}
	docs = tx.overlayDocs(pmt.spec.Name, docs, filter)
	want := fromStored(val, affNum)
	found := false
	for _, d := range docs {
		if v, ok := docField(d, col); ok && gcompare(fromStored(v, affNum), want, false) == 0 {
			found = true
			break
		}
	}
	cache[ck] = found
	return found, nil
}

func (c *Catalog) checkInsertFKs(mt *managedTable, s *InsertStmt, tx *TxState) error {
	refs := map[int]*ForeignKey{}
	for i, col := range s.Cols {
		for _, cd := range mt.spec.Columns {
			if cd.Ref != nil && strings.EqualFold(cd.Name, col) {
				refs[i] = cd.Ref
			}
		}
	}
	if len(refs) == 0 {
		return nil
	}
	cache := fkCache{}
	for r, row := range s.Rows {
		for i, ref := range refs {
			if i >= len(row) || (r < len(s.RowNulls) && i < len(s.RowNulls[r]) && s.RowNulls[r][i]) {
				continue
			}
			ok, err := c.parentExists(ref, row[i], tx, cache)
			if err != nil {
				return err
			}
			if !ok {
				return errFKFailed
			}
		}
	}
	return nil
}

func (c *Catalog) checkUpdateFKs(mt *managedTable, s *UpdateStmt, tx *TxState) error {
	cache := fkCache{}
	for k := range s.Sets {
		var ref *ForeignKey
		for _, cd := range mt.spec.Columns {
			if cd.Ref != nil && strings.EqualFold(cd.Name, k) {
				ref = cd.Ref
			}
		}
		if ref == nil {
			continue
		}
		var vals []string
		switch ex := s.SetExprs[k].(type) {
		case nil:
			if !s.SetNulls[k] {
				vals = append(vals, s.Sets[k])
			}
		case *scalarLit:
			if !ex.isNull {
				vals = append(vals, ex.val)
			}
		case *gPrecomputed:
			for _, m := range ex.vals {
				if v, ok := m[ex.col]; ok {
					if str, isNull := storeText(v, ex.aff); !isNull {
						vals = append(vals, str)
					}
				}
			}
		}
		for _, v := range vals {
			ok, err := c.parentExists(ref, v, tx, cache)
			if err != nil {
				return err
			}
			if !ok {
				return errFKFailed
			}
		}
	}
	return nil
}
