package segment

import (
	"sort"

	"auscultix-idx/pkg/columnar"
)

// CanProject reports whether rows of this segment can be rebuilt exactly from the columns
// (version 2 column data in which each column is exact, or absent from a segment that kept
// every column).
func (r *Reader) CanProject(cols []string) bool {
	if r.Cols == nil || r.Cols.PageSize() == 0 {
		return false
	}
	for _, c := range cols {
		if r.Cols.HasColumn(c) {
			if !r.Cols.Exact(c) {
				return false
			}
		} else if !r.Cols.Complete() {
			return false
		}
	}
	return true
}

// Project rebuilds the rows with the given IDs (ascending) from the segments, newest segment
// first, reading only the pages of cols that hold them. Rows carry ID and the Fields in cols.
// It returns the rows found and the IDs found in no segment; ok=false when a segment that
// holds some of the rows cannot be projected (see CanProject).
func Project(segs []*Reader, ids []uint64, cols []string) (found []Document, rest []uint64, ok bool, err error) {
	rest = ids
	for i := len(segs) - 1; i >= 0 && len(rest) > 0; i-- {
		r := segs[i]
		var rows []int
		var hit []uint64
		left := rest[:0:0]
		for _, id := range rest {
			idx := -1
			if len(r.Docs) > 0 && id >= r.MinDocID && id <= r.MaxDocID {
				j := sort.Search(len(r.Docs), func(k int) bool { return r.Docs[k].DocID >= id })
				if j < len(r.Docs) && r.Docs[j].DocID == id {
					idx = j
				}
			}
			switch {
			case idx < 0:
				left = append(left, id)
			case r.IsDeleted(id):
			default:
				rows = append(rows, idx)
				hit = append(hit, id)
			}
		}
		rest = left
		if len(rows) == 0 {
			continue
		}
		if !r.CanProject(cols) {
			return nil, nil, false, nil
		}
		pageSize := r.Cols.PageSize()
		pages := map[int]bool{}
		for _, row := range rows {
			pages[row/pageSize] = true
		}
		data := make([]*columnar.ColumnData, len(cols))
		for c, name := range cols {
			if data[c], err = r.Cols.ReadPages(name, func(p int) bool { return pages[p] }); err != nil {
				return nil, nil, false, err
			}
		}
		for k, row := range rows {
			d := Document{ID: hit[k]}
			for c, name := range cols {
				if v, ok := data[c].ValueAt(row); ok {
					if d.Fields == nil {
						d.Fields = make(map[string]string, len(cols))
					}
					d.Fields[name] = v
				}
			}
			found = append(found, d)
		}
	}
	return found, rest, true, nil
}
