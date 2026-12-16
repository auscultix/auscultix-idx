package streamstore

import (
	"os"
	"sort"
)

// TableStat is how the rows of one table are stored in a folder ("" = the rows that went to no table). It is read
// from the part headers only.
type TableStat struct {
	Name    string    `json:"name"`
	Rows    int64     `json:"rows"`
	Parts   int       `json:"parts"`   // files with rows of the table
	Indexed int       `json:"indexed"` // of them, files with a text index (grams.go)
	Bytes   int64     `json:"bytes"`   // of the typed columns, compressed; 0 for plain rows
	Sums    bool      `json:"sums"`    // one-minute summaries are kept beside the rows
	Cols    []ColStat `json:"cols"`    // in the order they first came
}

// ColStat is one typed column of a table. Type is the type that holds the values of every part.
type ColStat struct {
	Name  string `json:"name"`
	Type  string `json:"type"`
	Parts int    `json:"parts"`
	Bytes int64  `json:"bytes"`
}

// Tables tells how the rows of each table are stored. Rows not yet written to a part are not counted.
func (r *Reader) Tables() ([]TableStat, error) {
	parts, err := listParts(r.dir)
	if err != nil {
		return nil, err
	}
	sums, err := listSums(r.dir)
	if err != nil {
		return nil, err
	}
	cut := r.Floor().Cut
	all := map[string]*TableStat{}
	at := map[string]map[string]int{}
	get := func(name string) *TableStat {
		t := all[name]
		if t == nil {
			t = &TableStat{Name: name, Cols: []ColStat{}, Sums: name != "" && len(sums) > 0}
			all[name], at[name] = t, map[string]int{}
		}
		return t
	}
	for _, pf := range parts {
		h, err := r.head(pf.path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if h.RawMax <= cut {
			continue
		}
		plain := h.Count
		for name, n := range h.TableN {
			plain -= n
			t := get(name)
			t.count(n, h.Grams != nil)
			for _, c := range h.TableCols[name] {
				i, ok := at[name][c.Name]
				if !ok {
					i = len(t.Cols)
					at[name][c.Name] = i
					t.Cols = append(t.Cols, ColStat{Name: c.Name, Type: c.Type})
				}
				x := &t.Cols[i]
				x.Type = string(widen(x.Type[0], c.Type[0]))
				x.Parts++
				x.Bytes += int64(c.Len)
				t.Bytes += int64(c.Len)
			}
		}
		if plain > 0 {
			get("").count(plain, h.Grams != nil)
		}
	}
	out := make([]TableStat, 0, len(all))
	for _, t := range all {
		out = append(out, *t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (t *TableStat) count(rows int, indexed bool) {
	t.Rows += int64(rows)
	t.Parts++
	if indexed {
		t.Indexed++
	}
}
