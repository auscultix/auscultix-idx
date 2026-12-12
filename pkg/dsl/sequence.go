package dsl

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"auscultix-idx/pkg/segment"
)

// sqlite_sequence: the last number an AUTOINCREMENT column handed out, one row per table that
// has handed one out, as in SQLite. A copy from SQLite writes it back so numbers of deleted
// rows are not given out again (INSERT INTO sqlite_sequence or UPDATE ... SET seq = n).
// Writing can only raise the number: rows already numbered keep it.

const sequenceName = "sqlite_sequence"

func sequenceMeta() *gmeta {
	return newMeta([]string{"name", "seq"}, []byte{affText, affInt})
}

func (x *gexec) sequenceTable() *gtable {
	x.c.mu.RLock()
	type row struct {
		name string
		seq  uint64
	}
	var rows []row
	for _, mt := range x.c.tables {
		if mt.spec.AutoIncCol != "" && mt.spec.NextSeq > 1 && !IsSystemTable(mt.spec.Name) {
			rows = append(rows, row{strings.ToLower(mt.spec.Name), mt.spec.NextSeq - 1})
		}
	}
	x.c.mu.RUnlock()
	sort.Slice(rows, func(i, j int) bool { return rows[i].name < rows[j].name })
	t := &gtable{name: sequenceName, meta: sequenceMeta()}
	for i, r := range rows {
		t.rows = append(t.rows, []gval{gtext(r.name), gint(int64(r.seq))})
		t.ids = append(t.ids, uint64(i+1))
	}
	return t
}

// execSequenceWrite handles INSERT INTO / UPDATE sqlite_sequence.
func (c *Catalog) execSequenceWrite(st any) (*Result, error) {
	set := map[string]uint64{}
	parse := func(v string) (uint64, error) {
		n, err := strconv.ParseUint(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("sqlite_sequence: seq must be a whole number, got %q", v)
		}
		return n, nil
	}
	cmd := "UPDATE"
	switch s := st.(type) {
	case *InsertStmt:
		cmd = "INSERT"
		ni, si := -1, -1
		for i, col := range s.Cols {
			switch strings.ToLower(col) {
			case "name":
				ni = i
			case "seq":
				si = i
			}
		}
		if ni < 0 || si < 0 {
			return nil, fmt.Errorf("sqlite_sequence: INSERT needs the columns (name, seq)")
		}
		for _, r := range s.Rows {
			n, err := parse(r[si])
			if err != nil {
				return nil, err
			}
			set[strings.ToLower(r[ni])] = n
		}
	case *UpdateStmt:
		v, ok := s.Sets["seq"]
		if ex := s.SetExprs["seq"]; ex != nil {
			val, isNull := ex.Eval(segment.Document{})
			v, ok = val, !isNull
		}
		if !ok || len(s.Sets)+len(s.SetExprs) > 2 {
			return nil, fmt.Errorf("sqlite_sequence: only SET seq = <number> is supported")
		}
		for k := range s.SetExprs {
			if k != "seq" {
				return nil, fmt.Errorf("sqlite_sequence: only SET seq = <number> is supported")
			}
		}
		n, err := parse(v)
		if err != nil {
			return nil, err
		}
		ce, ok := s.Where.(*CompareExpr)
		if !ok || ce.Op != "=" || !strings.EqualFold(ce.Col, "name") {
			return nil, fmt.Errorf("sqlite_sequence: UPDATE needs WHERE name = <table>")
		}
		set[strings.ToLower(ce.Val)] = n
	default:
		return nil, fmt.Errorf("sqlite_sequence is read-only for this statement")
	}
	affected := 0
	for name, n := range set {
		c.mu.RLock()
		mt, ok := c.tables[name]
		c.mu.RUnlock()
		if !ok || mt.spec.AutoIncCol == "" {
			continue // SQLite keeps such a row but it has no effect
		}
		mt.idxMu.Lock()
		if n+1 > mt.spec.NextSeq {
			mt.spec.NextSeq = n + 1
		}
		err := mt.commitIndexLocked()
		mt.idxMu.Unlock()
		if err != nil {
			return nil, err
		}
		affected++
	}
	c.mu.Lock()
	err := c.persistLocked()
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &Result{Command: cmd, Affected: affected}, nil
}
