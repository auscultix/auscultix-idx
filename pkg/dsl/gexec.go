package dsl

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"auscultix-idx/pkg/segment"
)

// ---- tables as seen by the general executor ----

type gmeta struct {
	cols  []string
	idx   map[string]int
	aff   []byte
	rowid int // column that is the rowid (INTEGER PRIMARY KEY), -1: the document id
}

func newMeta(cols []string, aff []byte) *gmeta {
	m := &gmeta{cols: cols, aff: aff, idx: make(map[string]int, len(cols)), rowid: -1}
	for i, c := range cols {
		if _, dup := m.idx[c]; !dup {
			m.idx[c] = i
		}
	}
	return m
}

func isRowidName(n string) bool { return n == "rowid" || n == "_rowid_" || n == "oid" }

func (m *gmeta) has(name string) bool {
	_, ok := m.idx[name]
	return ok || isRowidName(name)
}

type gtable struct {
	name string
	meta *gmeta
	rows [][]gval
	ids  []uint64
	hash map[int]map[string][]int32
	lazy *glazy // rows are read through indexes as probes ask for them (rows holds what was read)
}

// glazy reads a table's rows through its column indexes, a probe at a time, instead of
// loading the whole table: a join or WHERE that compares indexed columns with = reads only
// the rows it can match.
type glazy struct {
	mt    *managedTable
	eqs   []glazyEq
	seen  map[uint64]int32
	cache map[string][]int32
}

type glazyEq struct {
	col   string // stored column name
	aff   byte
	other gExpr   // the value: constants, outer values or earlier sources only
	list  []gExpr // instead of other: col IN (list)
}

// lazyProbe returns the rows that may satisfy every equality (callers check the conditions
// again). ok=false: a value cannot be looked up exactly (a REAL); read the whole table instead.
func (t *gtable) lazyProbe(env *genv) ([]int32, bool, error) {
	lz := t.lazy
	vals := make([][]string, len(lz.eqs))
	for i, q := range lz.eqs {
		exprs := q.list
		if q.list == nil {
			exprs = []gExpr{q.other}
		}
		for _, x := range exprs {
			v, err := x.eval(env)
			if err != nil {
				return nil, false, err
			}
			switch v.k {
			case gNull:
				continue // = NULL / IN (NULL) matches nothing
			case gReal:
				return nil, false, nil
			}
			s, _ := storeText(v, q.aff)
			vals[i] = append(vals[i], s)
		}
		if len(vals[i]) == 0 {
			return nil, true, nil
		}
	}
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = strings.Join(v, "\x01")
	}
	key := strings.Join(parts, "\x00")
	if c, ok := lz.cache[key]; ok {
		return c, true, nil
	}
	var where Expr
	for i, q := range lz.eqs {
		var c Expr = &CompareExpr{Col: q.col, Op: "=", Val: vals[i][0]}
		if q.list != nil {
			c = &InExpr{Col: q.col, Vals: vals[i]}
		}
		if where == nil {
			where = c
		} else {
			where = &BinaryExpr{Op: "AND", Left: where, Right: c}
		}
	}
	docs, ok, err := lz.mt.indexedCandidatesCols(where, nil)
	if err != nil || !ok {
		return nil, false, err
	}
	out := make([]int32, 0, len(docs))
	for _, d := range docs {
		i, ok := lz.seen[d.ID]
		if !ok {
			i = int32(len(t.rows))
			t.rows = append(t.rows, docRow(d, t.meta))
			t.ids = append(t.ids, d.ID)
			lz.seen[d.ID] = i
		}
		out = append(out, i)
	}
	lz.cache[key] = out
	return out, true, nil
}

// probe returns the rows whose column col may equal v (callers check the condition again).
func (t *gtable) probe(col int, v gval) []int32 {
	if t.hash == nil {
		t.hash = map[int]map[string][]int32{}
	}
	h := t.hash[col]
	if h == nil {
		h = make(map[string][]int32, len(t.rows))
		for i, r := range t.rows {
			if r[col].isNull() {
				continue
			}
			k := r[col].hashKey()
			h[k] = append(h[k], int32(i))
		}
		t.hash[col] = h
	}
	return h[v.hashKey()]
}

type gbind struct {
	name  string // alias, or the table name
	table string
	meta  *gmeta
	row   []gval // nil: the NULL row of an outer join
	id    uint64
}

type genv struct {
	x          *gexec
	row        []gbind
	outer      *genv
	aggVals    []gval
	aggCore    *gCore
	items      map[string]gExpr // result column aliases, usable in WHERE / GROUP BY / HAVING
	aliasDepth int
}

func (e *genv) lookup(qual, name string) (gval, error) {
	for env := e; env != nil; env = env.outer {
		for i := range env.row {
			b := &env.row[i]
			if qual != "" && qual != b.name && qual != b.table {
				continue
			}
			if j, ok := b.meta.idx[name]; ok {
				if b.row == nil {
					return gNullVal, nil
				}
				return b.row[j], nil
			}
			if isRowidName(name) {
				if b.row == nil {
					return gNullVal, nil
				}
				if b.meta.rowid >= 0 {
					return b.row[b.meta.rowid], nil
				}
				return gint(int64(b.id)), nil
			}
			if qual != "" {
				return gNullVal, fmt.Errorf("no such column: %s.%s", qual, name)
			}
		}
		if qual == "" && env.items != nil && env.aliasDepth == 0 {
			if x, ok := env.items[name]; ok {
				env.aliasDepth++
				v, err := x.eval(env)
				env.aliasDepth--
				return v, err
			}
		}
	}
	if qual != "" {
		return gNullVal, fmt.Errorf("no such column: %s.%s", qual, name)
	}
	return gNullVal, fmt.Errorf("no such column: %s", name)
}

func (e *genv) aggregate(f *gFunc) (gval, error) {
	for env := e; env != nil; env = env.outer {
		if env.aggVals != nil && env.aggCore != nil && f.id < len(env.aggCore.aggs) && env.aggCore.aggs[f.id] == f {
			return env.aggVals[f.id], nil
		}
	}
	return gNullVal, fmt.Errorf("misuse of aggregate function %s()", strings.ToLower(f.name))
}

// ---- executor ----

type gsub struct {
	cols    []string
	rows    [][]gval
	set     map[string][]int
	hasNull bool
}

type gexec struct {
	c      *Catalog
	tx     *TxState
	tables map[string]*gtable
	corr   map[*gSelect]bool
	cache  map[*gSelect]*gsub
}

// firstRows is a table holding only its first n rows in row order (nil when it cannot be read so).
func (x *gexec) firstRows(name string, meta *gmeta, n int) (*gtable, error) {
	if x.tables[name] != nil || isMasterName(name) || name == sequenceName {
		return nil, nil
	}
	mt, err := x.managed(name)
	if err != nil || len(mt.spec.Columns) == 0 || mt.target.IsAppendOnly() || x.tx.hasStaged(mt.spec.Name) {
		return nil, nil
	}
	docs, err := scanLimit(mt.target, nil, n)
	if err != nil {
		return nil, err
	}
	t := &gtable{name: name, meta: meta, rows: make([][]gval, len(docs)), ids: make([]uint64, len(docs))}
	for i := range docs {
		t.rows[i] = docRow(docs[i], meta)
		t.ids[i] = docs[i].ID
	}
	return t, nil
}

// lazyTable is a table read through its indexes for the equalities eqs, or nil when that does
// not apply (no declared columns, none of the columns indexed and TEXT or INTEGER, or rows
// changed earlier in the open transaction). Equalities on other columns are left to the
// conditions checked on each row.
func (x *gexec) lazyTable(name string, meta *gmeta, eqs []glazyEq) *gtable {
	if len(eqs) == 0 || x.tables[name] != nil || isMasterName(name) || name == sequenceName {
		return nil
	}
	mt, err := x.managed(name)
	if err != nil || len(mt.spec.Columns) == 0 || x.tx.hasStaged(mt.spec.Name) {
		return nil
	}
	mt.idxMu.RLock()
	defer mt.idxMu.RUnlock()
	var use []glazyEq // the equalities an index answers (the others are checked on the rows)
	for _, q := range eqs {
		if mt.fieldIdx[q.col] != nil && (q.aff == affText || q.aff == affInt) {
			use = append(use, q)
		}
	}
	if len(use) == 0 {
		return nil
	}
	return &gtable{name: name, meta: meta, lazy: &glazy{mt: mt, eqs: use, seen: map[uint64]int32{}, cache: map[string][]int32{}}}
}

func (c *Catalog) newGexec(tx *TxState) *gexec {
	return &gexec{c: c, tx: tx, tables: map[string]*gtable{}, corr: map[*gSelect]bool{}, cache: map[*gSelect]*gsub{}}
}

func isMasterName(n string) bool {
	return n == "sqlite_master" || n == "sqlite_schema" || n == "sqlite_temp_master"
}

func (x *gexec) managed(name string) (*managedTable, error) {
	x.c.mu.RLock()
	mt, ok := x.c.tables[name]
	x.c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", name)
	}
	return mt, nil
}

func specMeta(spec TableSpec, docs []segment.Document) *gmeta {
	var cols []string
	var aff []byte
	for _, c := range spec.Columns {
		cols = append(cols, strings.ToLower(c.Name))
		aff = append(aff, affinityOf(c.Type))
	}
	if len(cols) == 0 { // schemaless: every field seen
		seen := map[string]bool{}
		for _, d := range docs {
			for k := range d.Fields {
				if kl := strings.ToLower(k); !seen[kl] {
					seen[kl] = true
					cols = append(cols, kl)
				}
			}
		}
		sort.Strings(cols)
		aff = make([]byte, len(cols))
		for i := range aff {
			aff[i] = affNum
		}
	}
	m := newMeta(cols, aff)
	rid := strings.ToLower(spec.AutoIncCol)
	if rid == "" && len(spec.PrimaryKey) == 1 {
		if i, ok := m.idx[strings.ToLower(spec.PrimaryKey[0])]; ok && aff[i] == affInt {
			rid = cols[i]
		}
	}
	if i, ok := m.idx[rid]; ok && rid != "" {
		m.rowid = i
	}
	return m
}

func (x *gexec) table(name string) (*gtable, error) {
	if t := x.tables[name]; t != nil {
		return t, nil
	}
	if isMasterName(name) {
		t := x.masterTable()
		x.tables[name] = t
		return t, nil
	}
	if name == sequenceName {
		t := x.sequenceTable()
		x.tables[name] = t
		return t, nil
	}
	mt, err := x.managed(name)
	if err != nil {
		return nil, err
	}
	docs, err := mt.target.AllDocs()
	if err != nil {
		return nil, err
	}
	docs = x.tx.overlayDocs(mt.spec.Name, docs, nil)
	meta := specMeta(mt.spec, docs)
	t := &gtable{name: name, meta: meta, rows: make([][]gval, len(docs)), ids: make([]uint64, len(docs))}
	for i := range docs {
		t.rows[i] = docRow(docs[i], meta)
		t.ids[i] = docs[i].ID
	}
	x.tables[name] = t
	return t, nil
}

func docRow(d segment.Document, meta *gmeta) []gval {
	row := make([]gval, len(meta.cols))
	for j, col := range meta.cols {
		s, ok := d.Fields[col]
		if !ok {
			s, ok = docField(d, col)
		}
		if ok {
			row[j] = fromStored(s, meta.aff[j])
		}
	}
	return row
}

// metaOnly is a table's columns without reading its rows (correlation checks).
func (x *gexec) metaOnly(name string) *gmeta {
	if t := x.tables[name]; t != nil {
		return t.meta
	}
	if isMasterName(name) {
		return masterMeta()
	}
	mt, err := x.managed(name)
	if err != nil {
		return newMeta(nil, nil)
	}
	if len(mt.spec.Columns) == 0 {
		if t, err := x.table(name); err == nil {
			return t.meta
		}
	}
	return specMeta(mt.spec, nil)
}

func masterMeta() *gmeta {
	return newMeta([]string{"type", "name", "tbl_name", "rootpage", "sql"}, []byte{affText, affText, affText, affInt, affText})
}

// masterTable is sqlite_master: one row per table, with a CREATE TABLE text built from its spec.
func (x *gexec) masterTable() *gtable {
	x.c.mu.RLock()
	specs := make([]TableSpec, 0, len(x.c.tables))
	for _, mt := range x.c.tables {
		if !IsSystemTable(mt.spec.Name) { // engine tables are not the application's schema
			specs = append(specs, mt.spec)
		}
	}
	x.c.mu.RUnlock()
	sort.Slice(specs, func(i, j int) bool { return specs[i].Name < specs[j].Name })
	t := &gtable{name: "sqlite_master", meta: masterMeta()}
	for i, sp := range specs {
		name := strings.ToLower(sp.Name)
		sql := sp.SQL
		if sql == "" {
			sql = createTableSQL(sp)
		}
		t.rows = append(t.rows, []gval{gtext("table"), gtext(name), gtext(name), gint(int64(i + 2)), gtext(sql)})
		t.ids = append(t.ids, uint64(i+1))
	}
	return t
}

func createTableSQL(sp TableSpec) string {
	var parts []string
	for _, c := range sp.Columns {
		s := c.Name
		if c.Type != "" {
			s += " " + c.Type
		}
		if len(sp.PrimaryKey) == 1 && strings.EqualFold(sp.PrimaryKey[0], c.Name) {
			s += " PRIMARY KEY"
			if strings.EqualFold(sp.AutoIncCol, c.Name) {
				s += " AUTOINCREMENT"
			}
		}
		if c.NotNull {
			s += " NOT NULL"
		}
		if c.HasDefault {
			d := c.Default
			if _, ok := parseNumber(d); !ok && !strings.HasPrefix(strings.ToUpper(d), "CURRENT_") {
				d = "'" + strings.ReplaceAll(d, "'", "''") + "'"
			}
			s += " DEFAULT " + d
		}
		if c.Ref != nil {
			s += " REFERENCES " + c.Ref.Table
			if c.Ref.Column != "" {
				s += "(" + c.Ref.Column + ")"
			}
			if c.Ref.OnDelete != "" {
				s += " ON DELETE " + c.Ref.OnDelete
			}
		}
		parts = append(parts, s)
	}
	if len(sp.PrimaryKey) > 1 {
		parts = append(parts, "PRIMARY KEY ("+strings.Join(sp.PrimaryKey, ", ")+")")
	}
	for _, u := range sp.UniqueKeys {
		parts = append(parts, "UNIQUE ("+strings.Join(u, ", ")+")")
	}
	return "CREATE TABLE " + strings.ToLower(sp.Name) + " (" + strings.Join(parts, ", ") + ")"
}

// ---- SELECT ----

var errStopScan = errors.New("stop")

type gsrc struct {
	name, table string
	meta        *gmeta
	t           *gtable
	join        string
}

type gprobe struct {
	col   int
	other gExpr
}

func (x *gexec) runSelect(sel *gSelect, outer *genv, hint int) ([]string, [][]gval, error) {
	limit, offset := int64(-1), int64(0)
	env := &genv{x: x, outer: outer}
	if sel.limit != nil {
		v, err := sel.limit.eval(env)
		if err != nil {
			return nil, nil, err
		}
		if !v.isNull() {
			limit = int64(v.toNum().float())
		}
	}
	if sel.offset != nil {
		v, err := sel.offset.eval(env)
		if err != nil {
			return nil, nil, err
		}
		if !v.isNull() {
			offset = int64(v.toNum().float())
		}
		if offset < 0 {
			offset = 0
		}
	}
	if len(sel.cores) == 1 {
		core := sel.cores[0]
		stop := -1
		if len(sel.orderBy) == 0 && !core.distinct && !coreIsAgg(core, nil) {
			if limit >= 0 {
				stop = int(offset + limit)
			}
			if hint >= 0 && (stop < 0 || hint < stop) && offset == 0 {
				stop = hint
			}
		}
		cols, rows, keys, err := x.runCore(core, outer, sel.orderBy, stop)
		if err != nil {
			return nil, nil, err
		}
		if len(sel.orderBy) > 0 {
			sortRows(rows, keys, sel.orderBy)
		}
		return cols, sliceRows(rows, offset, limit), nil
	}
	// compound select
	var cols []string
	var all [][]gval
	for i, core := range sel.cores {
		c, rows, _, err := x.runCore(core, outer, nil, -1)
		if err != nil {
			return nil, nil, err
		}
		if i == 0 {
			cols, all = c, rows
			continue
		}
		if len(c) != len(cols) {
			return nil, nil, fmt.Errorf("SELECTs to the left and right of %s do not have the same number of result columns", sel.ops[i-1])
		}
		switch sel.ops[i-1] {
		case "UNION ALL":
			all = append(all, rows...)
		case "UNION":
			all = distinctRows(append(all, rows...))
		case "EXCEPT", "INTERSECT":
			in := map[string]bool{}
			for _, r := range rows {
				in[rowKey(r)] = true
			}
			var keep [][]gval
			for _, r := range distinctRows(all) {
				if in[rowKey(r)] == (sel.ops[i-1] == "INTERSECT") {
					keep = append(keep, r)
				}
			}
			all = keep
		}
	}
	if len(sel.orderBy) > 0 {
		keys := make([][]gval, len(all))
		for i, r := range all {
			k := make([]gval, len(sel.orderBy))
			for j, o := range sel.orderBy {
				idx := -1
				switch t := o.x.(type) {
				case *gLit:
					if t.v.k == gInt {
						idx = int(t.v.i) - 1
					}
				case *gCol:
					for ci, cn := range cols {
						if cn == t.name {
							idx = ci
							break
						}
					}
				case *gCollate:
					if cc, ok := t.x.(*gCol); ok {
						for ci, cn := range cols {
							if cn == cc.name {
								idx = ci
								break
							}
						}
					}
				}
				if idx < 0 || idx >= len(cols) {
					return nil, nil, fmt.Errorf("ORDER BY term does not match any column in the result set")
				}
				k[j] = r[idx]
			}
			keys[i] = k
		}
		sortRows(all, keys, sel.orderBy)
	}
	return cols, sliceRows(all, offset, limit), nil
}

func sliceRows(rows [][]gval, offset, limit int64) [][]gval {
	if offset >= int64(len(rows)) {
		return nil
	}
	rows = rows[offset:]
	if limit >= 0 && limit < int64(len(rows)) {
		rows = rows[:limit]
	}
	return rows
}

func rowKey(r []gval) string {
	var b strings.Builder
	for _, v := range r {
		b.WriteString(v.exactKey(false))
		b.WriteByte(0x1f)
	}
	return b.String()
}

func distinctRows(rows [][]gval) [][]gval {
	seen := make(map[string]bool, len(rows))
	out := rows[:0:0]
	for _, r := range rows {
		k := rowKey(r)
		if !seen[k] {
			seen[k] = true
			out = append(out, r)
		}
	}
	return out
}

func sortRows(rows [][]gval, keys [][]gval, order []gOrder) {
	idx := make([]int, len(rows))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		ka, kb := keys[idx[a]], keys[idx[b]]
		for j, o := range order {
			c := gorder(ka[j], kb[j], o.nocase)
			if c == 0 {
				continue
			}
			if o.desc {
				return c > 0
			}
			return c < 0
		}
		return false
	})
	sorted := make([][]gval, len(rows))
	for i, j := range idx {
		sorted[i] = rows[j]
	}
	copy(rows, sorted)
}

func coreIsAgg(core *gCore, _ []gOrder) bool {
	return len(core.groupBy) > 0 || len(core.aggs) > 0
}

func splitAnd(x gExpr, out []gExpr) []gExpr {
	if x == nil {
		return out
	}
	if b, ok := x.(*gBin); ok && b.op == "AND" {
		return splitAnd(b.r, splitAnd(b.l, out))
	}
	return append(out, x)
}

// level is the last source an expression reads (-1: none of them).
func levelOf(ex gExpr, srcs []gsrc, aliases map[string]gExpr) int {
	last := len(srcs) - 1
	level := -1
	walkExpr(ex, func(n gExpr) {
		switch c := n.(type) {
		case *gCol:
			l := resolveSource(c, srcs)
			if l == -1 && c.qual == "" && aliases[c.name] != nil {
				l = last
			}
			if l > level {
				level = l
			}
		case *gIn:
			if c.sub != nil {
				level = last
			}
		case *gExists, *gSubq:
			level = last
		case *gFunc:
			if c.agg {
				level = last
			}
		}
	})
	return level
}

func resolveSource(c *gCol, srcs []gsrc) int {
	for i, s := range srcs {
		if c.qual != "" {
			if (c.qual == s.name || c.qual == s.table) && s.meta.has(c.name) {
				return i
			}
			continue
		}
		if s.meta.has(c.name) && !isRowidName(c.name) {
			return i
		}
	}
	return -1
}

// runCore runs one SELECT core: it opens the sources, places the conditions, reads the tables
// (through their indexes where it can), walks the joined rows and projects or aggregates them.
func (x *gexec) runCore(core *gCore, outer *genv, order []gOrder, stop int) ([]string, [][]gval, [][]gval, error) {
	srcs, err := x.openSources(core, outer)
	if err != nil {
		return nil, nil, nil, err
	}
	items := coreItems(core)
	onAt, whereAt := placeConds(core, srcs, items)
	probes := findProbes(srcs, onAt, whereAt, items)
	if stop == 0 {
		// LIMIT 0 gives no rows: read none, but check the columns as a NULL row (a query for
		// whether a column exists must still fail when it does not)
		if err := x.checkColumns(core, srcs, outer, items, order, onAt, whereAt); err != nil {
			return nil, nil, nil, err
		}
		return outputNames(core, srcs), nil, nil, nil
	}
	if err := x.readSources(srcs, onAt, whereAt, items, stop); err != nil {
		return nil, nil, nil, err
	}

	sc := &coreScan{x: x, core: core, outer: outer, order: order, stop: stop, items: items,
		srcs: srcs, onAt: onAt, whereAt: whereAt, probes: probes, isAgg: coreIsAgg(core, order)}
	names := outputNames(core, srcs)
	sc.cur = make([]gbind, len(srcs))
	for i := range srcs {
		sc.cur[i] = gbind{name: srcs[i].name, table: srcs[i].table, meta: srcs[i].meta}
	}
	ok, err := allTrue(whereAt[len(srcs)], &genv{x: x, outer: outer, items: items})
	if err != nil {
		return nil, nil, nil, err
	}
	if ok {
		if err := sc.walk(0); err != nil && err != errStopScan {
			return nil, nil, nil, err
		}
	}

	outRows, outKeys := sc.outRows, sc.outKeys
	if sc.isAgg {
		var flat [][]gbind
		for _, g := range sc.groups {
			flat = append(flat, g[0])
		}
		rows, keys, err := x.aggregateCore(core, srcs, flat, outer, items, order)
		if err != nil {
			return nil, nil, nil, err
		}
		outRows, outKeys = rows, keys
	}
	if core.distinct {
		outRows, outKeys = distinctOut(outRows, outKeys)
	}
	return names, outRows, outKeys, nil
}

// openSources opens each FROM source: a subquery is run now, a known table is read now, and any
// other table only gets its columns (its rows are read once the conditions are known).
func (x *gexec) openSources(core *gCore, outer *genv) ([]gsrc, error) {
	srcs := make([]gsrc, len(core.from))
	for i, f := range core.from {
		s := gsrc{name: f.alias, table: f.table, join: f.join}
		if f.sub != nil {
			cols, rows, err := x.runSelect(f.sub, outer, -1)
			if err != nil {
				return nil, err
			}
			aff := make([]byte, len(cols))
			for j := range aff {
				aff[j] = affBlob
			}
			s.t = &gtable{name: f.alias, meta: newMeta(cols, aff), rows: rows, ids: make([]uint64, len(rows))}
		} else if x.tables[f.table] != nil || isMasterName(f.table) || f.table == sequenceName {
			t, err := x.table(f.table)
			if err != nil {
				return nil, err
			}
			s.t = t
		} else if _, err := x.managed(f.table); err != nil {
			return nil, err
		}
		if s.name == "" {
			s.name = f.table
		}
		if s.t != nil {
			s.meta = s.t.meta
		} else {
			s.meta = x.metaOnly(f.table) // rows are read below, once the conditions are known
		}
		srcs[i] = s
	}
	return srcs, nil
}

// coreItems maps each output alias to its expression.
func coreItems(core *gCore) map[string]gExpr {
	items := map[string]gExpr{}
	for _, it := range core.items {
		if it.alias != "" && it.x != nil {
			items[it.alias] = it.x
		}
	}
	return items
}

// placeConds splits the ON of each join and the WHERE at AND and places each condition at the last
// source it reads. whereAt has one more slot than there are sources: conditions that read none of
// them (checked once).
func placeConds(core *gCore, srcs []gsrc, items map[string]gExpr) (onAt, whereAt [][]gExpr) {
	n := len(srcs)
	onAt = make([][]gExpr, n)
	whereAt = make([][]gExpr, n+1)
	for i, f := range core.from {
		var conds []gExpr
		conds = splitAnd(f.on, conds)
		for _, u := range f.using {
			for j := 0; j < i; j++ {
				if srcs[j].meta.has(u) {
					conds = append(conds, &gBin{op: "=", l: &gCol{qual: srcs[j].name, name: u}, r: &gCol{qual: srcs[i].name, name: u}})
					break
				}
			}
		}
		onAt[i] = conds
	}
	for _, c := range splitAnd(core.where, nil) {
		l := levelOf(c, srcs, items)
		if l < 0 {
			whereAt[n] = append(whereAt[n], c)
		} else {
			whereAt[l] = append(whereAt[l], c)
		}
	}
	return onAt, whereAt
}

// candConds are the conditions that can narrow source k: its ON, and its WHERE unless it is the
// right side of a LEFT JOIN (there WHERE must see the NULL row).
func candConds(srcs []gsrc, onAt, whereAt [][]gExpr, k int) []gExpr {
	if srcs[k].join != "LEFT" {
		return append(append([]gExpr{}, onAt[k]...), whereAt[k]...)
	}
	return onAt[k]
}

// eqOther says whether side[0] is a column of source k (not rowid) compared with an expression
// side[1] that reads only earlier sources, has no subquery and no COLLATE: then source k can be
// probed with the value of side[1].
func eqOther(side [2]gExpr, k int, srcs []gsrc, items map[string]gExpr) (*gCol, bool) {
	col, ok := side[0].(*gCol)
	if !ok || resolveSource(col, srcs) != k || isRowidName(col.name) {
		return nil, false
	}
	if len(subqueriesOf(side[1])) > 0 || levelOf(side[1], srcs, items) >= k {
		return nil, false
	}
	if _, isCollate := side[1].(*gCollate); isCollate {
		return nil, false
	}
	return col, true
}

// findProbes collects, for each source, the col = expr conditions usable to probe its rows.
func findProbes(srcs []gsrc, onAt, whereAt [][]gExpr, items map[string]gExpr) [][]gprobe {
	probes := make([][]gprobe, len(srcs))
	for k := range srcs {
		for _, c := range candConds(srcs, onAt, whereAt, k) {
			b, ok := c.(*gBin)
			if !ok || b.op != "=" {
				continue
			}
			for _, side := range [2][2]gExpr{{b.l, b.r}, {b.r, b.l}} {
				if col, ok := eqOther(side, k, srcs, items); ok {
					probes[k] = append(probes[k], gprobe{col: srcs[k].meta.idx[col.name], other: side[1]})
					break
				}
			}
		}
	}
	return probes
}

// checkColumns evaluates the output and every condition on a NULL row, so a missing column fails
// even when no row is read.
func (x *gexec) checkColumns(core *gCore, srcs []gsrc, outer *genv, items map[string]gExpr, order []gOrder, onAt, whereAt [][]gExpr) error {
	b := make([]gbind, len(srcs))
	for i := range srcs {
		b[i] = gbind{name: srcs[i].name, table: srcs[i].table, meta: srcs[i].meta, row: make([]gval, len(srcs[i].meta.cols))}
	}
	env := &genv{x: x, row: b, outer: outer, items: items}
	if _, _, err := x.project(core, env, order); err != nil {
		return err
	}
	for _, conds := range append(append([][]gExpr{}, onAt...), whereAt...) {
		for _, c := range conds {
			if _, err := c.eval(env); err != nil {
				return err
			}
		}
	}
	return nil
}

// lazyEqs are the conditions through which every row source k can give is reached by an index:
// col = expr and col IN (list) on its columns, with values from earlier sources only.
func lazyEqs(srcs []gsrc, onAt, whereAt [][]gExpr, items map[string]gExpr, k int) []glazyEq {
	var eqs []glazyEq
	for _, c := range candConds(srcs, onAt, whereAt, k) {
		if in, ok := c.(*gIn); ok && len(in.x) == 1 && in.sub == nil && !in.not && len(in.list) > 0 {
			col, ok := in.x[0].(*gCol)
			if !ok || resolveSource(col, srcs) != k || isRowidName(col.name) {
				continue
			}
			usable := true
			for _, v := range in.list {
				_, isCollate := v.(*gCollate)
				usable = usable && !isCollate && len(subqueriesOf(v)) == 0 && levelOf(v, srcs, items) < k
			}
			if usable {
				j := srcs[k].meta.idx[col.name]
				eqs = append(eqs, glazyEq{col: col.name, aff: srcs[k].meta.aff[j], list: in.list})
			}
			continue
		}
		b, ok := c.(*gBin)
		if !ok || b.op != "=" {
			continue
		}
		for _, side := range [2][2]gExpr{{b.l, b.r}, {b.r, b.l}} {
			if col, ok := eqOther(side, k, srcs, items); ok {
				j := srcs[k].meta.idx[col.name]
				eqs = append(eqs, glazyEq{col: col.name, aff: srcs[k].meta.aff[j], other: side[1]})
				break
			}
		}
	}
	return eqs
}

// readSources reads each table not read yet: through its indexes when every row it can give is
// reached through = on indexed columns, the first rows only for one table with no condition and a
// LIMIT, otherwise whole.
func (x *gexec) readSources(srcs []gsrc, onAt, whereAt [][]gExpr, items map[string]gExpr, stop int) error {
	n := len(srcs)
	for k := range srcs {
		if srcs[k].t != nil {
			continue
		}
		if t := x.lazyTable(srcs[k].table, srcs[k].meta, lazyEqs(srcs, onAt, whereAt, items, k)); t != nil {
			srcs[k].t = t
			continue
		}
		if n == 1 && stop > 0 && len(onAt[0]) == 0 && len(whereAt[0]) == 0 && len(whereAt[1]) == 0 {
			// one table, no condition, a LIMIT: the first rows are enough
			if t, err := x.firstRows(srcs[0].table, srcs[0].meta, stop); err != nil {
				return err
			} else if t != nil {
				srcs[0].t = t
				continue
			}
		}
		t, err := x.table(srcs[k].table)
		if err != nil {
			return err
		}
		srcs[k].t, srcs[k].meta = t, t.meta
	}
	return nil
}

// allTrue says whether every condition is true for env (NULL is not true).
func allTrue(conds []gExpr, env *genv) (bool, error) {
	for _, c := range conds {
		v, err := c.eval(env)
		if err != nil {
			return false, err
		}
		if b, ok := v.truth(); !ok || !b {
			return false, nil
		}
	}
	return true, nil
}

// coreScan walks the joined rows of one SELECT core, nested-loop, source by source.
type coreScan struct {
	x             *gexec
	core          *gCore
	outer         *genv
	order         []gOrder
	stop          int
	items         map[string]gExpr
	srcs          []gsrc
	onAt, whereAt [][]gExpr
	probes        [][]gprobe
	isAgg         bool

	cur              []gbind // the row of each source being tried
	outRows, outKeys [][]gval
	groups           [][][]gbind
}

// emitRow keeps the current joined row: as a group member for an aggregate, else projected. It
// ends the scan (errStopScan) once enough rows are out.
func (sc *coreScan) emitRow() error {
	if sc.isAgg {
		cp := make([]gbind, len(sc.cur))
		copy(cp, sc.cur)
		sc.groups = append(sc.groups, [][]gbind{cp})
		return nil
	}
	env := &genv{x: sc.x, row: sc.cur, outer: sc.outer, items: sc.items}
	vals, keys, err := sc.x.project(sc.core, env, sc.order)
	if err != nil {
		return err
	}
	sc.outRows = append(sc.outRows, vals)
	sc.outKeys = append(sc.outKeys, keys)
	if sc.stop >= 0 && len(sc.outRows) >= sc.stop {
		return errStopScan
	}
	return nil
}

// fewRows: a candidate list this short is not worth narrowing by another column.
const fewRows = 16

// narrow returns the shortest list of candidate rows the probes give. One column alone can match
// most of the table (thousands of findings of one component), so while the list is long the next
// column is tried. The caller checks every condition again.
func narrow(t *gtable, probes []gprobe, env *genv) ([]int32, error) {
	var cand []int32
	for i, p := range probes {
		v, err := p.other.eval(env)
		if err != nil {
			return nil, err
		}
		if v.isNull() {
			return nil, nil
		}
		if c := t.probe(p.col, v); i == 0 || len(c) < len(cand) {
			cand = c
		}
		if len(cand) <= fewRows {
			break
		}
	}
	return cand, nil
}

// walk tries every candidate row of source k against its conditions and goes on to source k+1.
func (sc *coreScan) walk(k int) error {
	x, srcs, cur := sc.x, sc.srcs, sc.cur
	if k == len(srcs) {
		return sc.emitRow()
	}
	s := srcs[k]
	env := &genv{x: x, row: cur[:k+1], outer: sc.outer, items: sc.items}
	var cand []int32
	all := true
	if s.t.lazy != nil {
		c, ok, err := s.t.lazyProbe(&genv{x: x, row: cur[:k], outer: sc.outer, items: sc.items})
		if err != nil {
			return err
		}
		if !ok { // read the whole table from now on
			t, err := x.table(s.table)
			if err != nil {
				return err
			}
			srcs[k].t = t
			s = srcs[k]
		} else {
			cand, all = c, false
		}
	}
	if ps := sc.probes[k]; len(ps) > 0 && s.t.lazy == nil {
		all = false
		var err error
		if cand, err = narrow(s.t, ps, &genv{x: x, row: cur[:k], outer: sc.outer, items: sc.items}); err != nil {
			return err
		}
	}
	matched := false
	try := func(i int) error {
		cur[k].row, cur[k].id = s.t.rows[i], s.t.ids[i]
		ok, err := allTrue(sc.onAt[k], env)
		if err != nil || !ok {
			return err
		}
		matched = true
		if ok, err = allTrue(sc.whereAt[k], env); err != nil || !ok {
			return err
		}
		return sc.walk(k + 1)
	}
	if all {
		for i := range s.t.rows {
			if err := try(i); err != nil {
				return err
			}
		}
	} else {
		for _, i := range cand {
			if err := try(int(i)); err != nil {
				return err
			}
		}
	}
	if s.join == "LEFT" && !matched {
		cur[k].row, cur[k].id = nil, 0
		ok, err := allTrue(sc.whereAt[k], env)
		if err != nil {
			return err
		}
		if ok {
			return sc.walk(k + 1)
		}
	}
	return nil
}

// distinctOut keeps the first of rows that are equal, with their sort keys.
func distinctOut(outRows, outKeys [][]gval) ([][]gval, [][]gval) {
	seen := map[string]bool{}
	var r2, k2 [][]gval
	for i, r := range outRows {
		k := rowKey(r)
		if seen[k] {
			continue
		}
		seen[k] = true
		r2 = append(r2, r)
		k2 = append(k2, outKeys[i])
	}
	return r2, k2
}

func outputNames(core *gCore, srcs []gsrc) []string {
	var names []string
	for _, it := range core.items {
		if !it.star {
			names = append(names, it.name)
			continue
		}
		for _, s := range srcs {
			if it.starQual != "" && it.starQual != s.name && it.starQual != s.table {
				continue
			}
			names = append(names, s.meta.cols...)
		}
	}
	return names
}

// project evaluates the result columns and ORDER BY keys of one row (or group).
func (x *gexec) project(core *gCore, env *genv, order []gOrder) ([]gval, []gval, error) {
	var vals []gval
	for _, it := range core.items {
		if !it.star {
			v, err := it.x.eval(env)
			if err != nil {
				return nil, nil, err
			}
			vals = append(vals, v)
			continue
		}
		matched := false
		for _, b := range env.row {
			if it.starQual != "" && it.starQual != b.name && it.starQual != b.table {
				continue
			}
			matched = true
			if b.row == nil {
				vals = append(vals, make([]gval, len(b.meta.cols))...)
			} else {
				vals = append(vals, b.row...)
			}
		}
		if it.starQual != "" && !matched {
			return nil, nil, fmt.Errorf("no such table: %s", it.starQual)
		}
	}
	if len(order) == 0 {
		return vals, nil, nil
	}
	keys := make([]gval, len(order))
	for j, o := range order {
		ox := o.x
		if c, ok := ox.(*gCollate); ok {
			ox = c.x
		}
		idx := -1
		switch t := ox.(type) {
		case *gLit:
			if t.v.k == gInt && t.v.i >= 1 && int(t.v.i) <= len(vals) {
				idx = int(t.v.i) - 1
			}
		case *gCol:
			if t.qual == "" {
				pos := 0
				for _, it := range core.items {
					if it.star {
						pos = -1
						break
					}
					if it.alias == t.name {
						idx = pos
						break
					}
					pos++
				}
			}
		}
		if idx >= 0 {
			keys[j] = vals[idx]
			continue
		}
		v, err := o.x.eval(env)
		if err != nil {
			return nil, nil, err
		}
		keys[j] = v
	}
	return vals, keys, nil
}

func (x *gexec) aggregateCore(core *gCore, srcs []gsrc, rows [][]gbind, outer *genv, items map[string]gExpr, order []gOrder) ([][]gval, [][]gval, error) {
	type group struct {
		key  []gval
		rows [][]gbind
	}
	var groups []*group
	if len(core.groupBy) == 0 {
		groups = []*group{{rows: rows}}
	} else {
		byKey := map[string]*group{}
		for _, r := range rows {
			env := &genv{x: x, row: r, outer: outer, items: items}
			kv := make([]gval, len(core.groupBy))
			var kb strings.Builder
			for i, g := range core.groupBy {
				gx := g
				if l, ok := g.(*gLit); ok && l.v.k == gInt && int(l.v.i) >= 1 && int(l.v.i) <= len(core.items) && !core.items[l.v.i-1].star {
					gx = core.items[l.v.i-1].x
				}
				v, err := gx.eval(env)
				if err != nil {
					return nil, nil, err
				}
				kv[i] = v
				kb.WriteString(v.exactKey(nocaseOf(g)))
				kb.WriteByte(0x1f)
			}
			k := kb.String()
			gr := byKey[k]
			if gr == nil {
				gr = &group{key: kv}
				byKey[k] = gr
				groups = append(groups, gr)
			}
			gr.rows = append(gr.rows, r)
		}
		sort.SliceStable(groups, func(a, b int) bool {
			for i := range groups[a].key {
				if c := gorder(groups[a].key[i], groups[b].key[i], nocaseOf(core.groupBy[i])); c != 0 {
					return c < 0
				}
			}
			return false
		})
	}
	// bare columns take the row of the only min()/max(), else the last row of the group
	minmax := -1
	for i, f := range core.aggs {
		if f.name == "MIN" || f.name == "MAX" {
			if minmax == -1 {
				minmax = i
			} else {
				minmax = -2
			}
		}
	}
	var outRows, outKeys [][]gval
	for _, gr := range groups {
		vals := make([]gval, len(core.aggs))
		rep := -1
		for i, f := range core.aggs {
			v, at, err := x.computeAgg(f, gr.rows, outer, items)
			if err != nil {
				return nil, nil, err
			}
			vals[i] = v
			if i == minmax {
				rep = at
			}
		}
		var row []gbind
		switch {
		case len(gr.rows) == 0:
			row = make([]gbind, len(srcs))
			for i, s := range srcs {
				row[i] = gbind{name: s.name, table: s.table, meta: s.meta}
			}
		case rep >= 0:
			row = gr.rows[rep]
		default:
			row = gr.rows[len(gr.rows)-1]
		}
		env := &genv{x: x, row: row, outer: outer, aggVals: vals, aggCore: core, items: items}
		if core.having != nil {
			v, err := core.having.eval(env)
			if err != nil {
				return nil, nil, err
			}
			if b, ok := v.truth(); !ok || !b {
				continue
			}
		}
		r, k, err := x.project(core, env, order)
		if err != nil {
			return nil, nil, err
		}
		outRows = append(outRows, r)
		outKeys = append(outKeys, k)
	}
	return outRows, outKeys, nil
}

// computeAgg folds one aggregate over a group; at is the row a min()/max() came from.
func (x *gexec) computeAgg(f *gFunc, rows [][]gbind, outer *genv, items map[string]gExpr) (gval, int, error) {
	if f.star {
		return gint(int64(len(rows))), -1, nil
	}
	if len(f.args) == 0 {
		if f.name == "COUNT" {
			return gint(int64(len(rows))), -1, nil
		}
		return gNullVal, -1, fmt.Errorf("wrong number of arguments to function %s()", strings.ToLower(f.name))
	}
	nc := nocaseOf(f.args[0])
	seen := map[string]bool{}
	var count int64
	allInt := true
	var isum int64
	var fsum float64
	overflow := false
	best, at := gNullVal, -1
	var parts []string
	for ri, r := range rows {
		env := &genv{x: x, row: r, outer: outer, items: items}
		v, err := f.args[0].eval(env)
		if err != nil {
			return gNullVal, -1, err
		}
		if v.isNull() {
			continue
		}
		if f.distinct {
			k := v.exactKey(nc)
			if seen[k] {
				continue
			}
			seen[k] = true
		}
		count++
		switch f.name {
		case "SUM", "TOTAL", "AVG":
			n := v.toNum()
			if n.k == gInt && allInt && !overflow {
				s := isum + n.i
				if (s > isum) != (n.i > 0) && n.i != 0 {
					overflow = true
				} else {
					isum = s
				}
			} else {
				allInt = false
			}
			fsum += n.float()
		case "MIN", "MAX":
			if best.isNull() {
				best, at = v, ri
			} else {
				c := gcompare(v, best, nc)
				if (f.name == "MAX" && c > 0) || (f.name == "MIN" && c < 0) {
					best, at = v, ri
				}
			}
		case "GROUP_CONCAT":
			sep := ","
			if len(f.args) > 1 {
				sv, err := f.args[1].eval(env)
				if err != nil {
					return gNullVal, -1, err
				}
				sep = sv.text()
			}
			if len(parts) > 0 {
				parts = append(parts, sep)
			}
			parts = append(parts, v.text())
		}
	}
	switch f.name {
	case "COUNT":
		return gint(count), -1, nil
	case "SUM":
		if count == 0 {
			return gNullVal, -1, nil
		}
		if allInt && !overflow {
			return gint(isum), -1, nil
		}
		return greal(fsum), -1, nil
	case "TOTAL":
		return greal(fsum), -1, nil
	case "AVG":
		if count == 0 {
			return gNullVal, -1, nil
		}
		return greal(fsum / float64(count)), -1, nil
	case "MIN", "MAX":
		return best, at, nil
	case "GROUP_CONCAT":
		if count == 0 {
			return gNullVal, -1, nil
		}
		return gtext(strings.Join(parts, "")), -1, nil
	}
	return gNullVal, -1, fmt.Errorf("unknown aggregate %s", f.name)
}

// ---- subqueries ----

func (x *gexec) correlated(sel *gSelect) bool {
	if v, ok := x.corr[sel]; ok {
		return v
	}
	names, cols, aliases := map[string]bool{}, map[string]bool{}, map[string]bool{}
	var refs []*gCol
	var visitSel func(s *gSelect)
	visitExpr := func(ex gExpr) {
		walkExpr(ex, func(n gExpr) {
			if c, ok := n.(*gCol); ok {
				refs = append(refs, c)
			}
		})
		for _, sq := range subqueriesOf(ex) {
			visitSel(sq)
		}
	}
	visitSel = func(s *gSelect) {
		for _, core := range s.cores {
			for _, f := range core.from {
				if f.alias != "" {
					names[f.alias] = true
				}
				if f.sub != nil {
					visitSel(f.sub)
					for _, sc := range f.sub.cores {
						for _, it := range sc.items {
							cols[it.name] = true
						}
					}
				} else {
					names[f.table] = true
					for _, c := range x.metaOnly(f.table).cols {
						cols[c] = true
					}
				}
				visitExpr(f.on)
			}
			for _, it := range core.items {
				if it.alias != "" {
					aliases[it.alias] = true
				}
				if it.x != nil {
					visitExpr(it.x)
				}
			}
			visitExpr(core.where)
			for _, g := range core.groupBy {
				visitExpr(g)
			}
			visitExpr(core.having)
		}
		for _, o := range s.orderBy {
			visitExpr(o.x)
		}
		visitExpr(s.limit)
		visitExpr(s.offset)
	}
	visitSel(sel)
	corr := false
	for _, r := range refs {
		if r.qual != "" {
			if !names[r.qual] {
				corr = true
				break
			}
			continue
		}
		if !cols[r.name] && !aliases[r.name] && !isRowidName(r.name) {
			corr = true
			break
		}
	}
	x.corr[sel] = corr
	return corr
}

func (x *gexec) subRows(sel *gSelect, e *genv, hint int) (*gsub, error) {
	if !x.correlated(sel) {
		if s := x.cache[sel]; s != nil {
			return s, nil
		}
		cols, rows, err := x.runSelect(sel, nil, -1)
		if err != nil {
			return nil, err
		}
		s := &gsub{cols: cols, rows: rows}
		x.cache[sel] = s
		return s, nil
	}
	cols, rows, err := x.runSelect(sel, e, hint)
	if err != nil {
		return nil, err
	}
	return &gsub{cols: cols, rows: rows}, nil
}

func (x *gexec) scalarSubquery(sel *gSelect, e *genv) (gval, error) {
	s, err := x.subRows(sel, e, 1)
	if err != nil {
		return gNullVal, err
	}
	if len(s.rows) == 0 || len(s.rows[0]) == 0 {
		return gNullVal, nil
	}
	return s.rows[0][0], nil
}

func (x *gexec) exists(sel *gSelect, e *genv) (bool, error) {
	s, err := x.subRows(sel, e, 1)
	if err != nil {
		return false, err
	}
	return len(s.rows) > 0, nil
}

func (x *gexec) inSubquery(sel *gSelect, left []gval, e *genv) (gval, error) {
	s, err := x.subRows(sel, e, -1)
	if err != nil {
		return gNullVal, err
	}
	if len(s.cols) != len(left) {
		return gNullVal, fmt.Errorf("sub-select returns %d columns - expected %d", len(s.cols), len(left))
	}
	for _, v := range left {
		if v.isNull() {
			if len(s.rows) == 0 {
				return gint(0), nil
			}
			return gNullVal, nil
		}
	}
	if s.set == nil {
		s.set = make(map[string][]int, len(s.rows))
		for i, r := range s.rows {
			var kb strings.Builder
			nul := false
			for _, v := range r {
				if v.isNull() {
					nul = true
				}
				kb.WriteString(v.hashKey())
				kb.WriteByte(0x1f)
			}
			if nul {
				s.hasNull = true
				continue
			}
			s.set[kb.String()] = append(s.set[kb.String()], i)
		}
	}
	var kb strings.Builder
	for _, v := range left {
		kb.WriteString(v.hashKey())
		kb.WriteByte(0x1f)
	}
	for _, i := range s.set[kb.String()] {
		same := true
		for j, v := range left {
			if gcompare(v, s.rows[i][j], false) != 0 {
				same = false
				break
			}
		}
		if same {
			return gint(1), nil
		}
	}
	if s.hasNull {
		return gNullVal, nil
	}
	return gint(0), nil
}

// ---- results ----

func toResult(cols []string, rows [][]gval) *Result {
	keys := make([]string, len(cols))
	seen := map[string]int{}
	for i, c := range cols {
		k := c
		if n := seen[c]; n > 0 {
			k = c + ":" + strconv.Itoa(n)
		}
		seen[c]++
		keys[i] = k
	}
	res := &Result{Command: "SELECT", Columns: keys, Rows: make([]map[string]any, 0, len(rows))}
	for _, r := range rows {
		m := make(map[string]any, len(keys))
		for i, k := range keys {
			if i < len(r) {
				m[k] = r[i].out()
			}
		}
		res.Rows = append(res.Rows, m)
	}
	res.Count = len(res.Rows)
	return res
}

func (c *Catalog) execGenSelect(s *GenSelectStmt, tx *TxState) (*Result, error) {
	x := c.newGexec(tx)
	cols, rows, err := x.runSelect(s.sel, nil, -1)
	if err != nil {
		return nil, err
	}
	return toResult(cols, rows), nil
}

// ---- INSERT / UPDATE / DELETE ----

// docIDSet matches rows by document id: the general executor picks the rows, the storage
// path writes them (indexes, foreign keys, transactions stay in one place).
type docIDSet struct{ ids map[uint64]struct{} }

func (*docIDSet) isExpr() {}

type gPrecomputed struct {
	col  string
	aff  byte
	vals map[uint64]map[string]gval
}

func (p *gPrecomputed) Eval(d segment.Document) (string, bool) {
	v, ok := p.vals[d.ID][p.col]
	if !ok {
		s, has := d.Fields[p.col]
		return s, !has
	}
	return storeText(v, p.aff)
}

func (p *gPrecomputed) DefaultName() string { return p.col }

func (c *Catalog) execGenInsert(s *GenInsertStmt, tx *TxState) (*Result, error) {
	name := strings.ToLower(s.Table)
	mt, err := (&gexec{c: c}).managed(name)
	if err != nil {
		return nil, err
	}
	x := c.newGexec(tx)
	meta := specMeta(mt.spec, nil)
	cols := s.Cols
	if len(cols) == 0 {
		cols = meta.cols
	}
	affs := make([]byte, len(cols))
	for i, col := range cols {
		j, ok := meta.idx[strings.ToLower(col)]
		if !ok && len(mt.spec.Columns) > 0 {
			return nil, fmt.Errorf("table %s has no column named %s", name, col)
		}
		if ok {
			affs[i] = meta.aff[j]
		} else {
			affs[i] = affNum
		}
	}
	var rows [][]gval
	if s.Sel != nil {
		_, rows, err = x.runSelect(s.Sel, nil, -1)
		if err != nil {
			return nil, err
		}
	} else {
		env := &genv{x: x}
		for _, vr := range s.Values {
			row := make([]gval, len(vr))
			for i, ex := range vr {
				if row[i], err = ex.eval(env); err != nil {
					return nil, err
				}
			}
			rows = append(rows, row)
		}
	}
	if len(rows) == 0 {
		return &Result{Command: "INSERT"}, nil
	}
	ins := &InsertStmt{Command: "INSERT", ConflictPolicy: s.Policy, Table: s.Table, Alias: s.Alias, Cols: cols, ConflictCols: s.ConflictCols}
	for _, r := range rows {
		if len(r) == 0 && len(cols) > 0 { // DEFAULT VALUES
			continue
		}
		if len(r) != len(cols) {
			return nil, fmt.Errorf("%d values for %d columns", len(r), len(cols))
		}
		vals := make([]string, len(r))
		nulls := make([]bool, len(r))
		for i, v := range r {
			vals[i], nulls[i] = storeText(v, affs[i])
		}
		ins.Rows = append(ins.Rows, vals)
		ins.RowNulls = append(ins.RowNulls, nulls)
	}
	if s.DoNothing {
		ins.ConflictPolicy = "IGNORE"
	}
	if len(s.DoUpdate) > 0 {
		for _, set := range s.DoUpdate {
			if len(subqueriesOf(set.x)) > 0 {
				return nil, fmt.Errorf("subqueries in ON CONFLICT DO UPDATE SET are not supported")
			}
		}
		ins.ConflictPolicy = "UPDATE"
		ins.ConflictSets = map[string]ConflictSetVal{}
		self := s.Alias
		if self == "" {
			self = name
		}
		envFor := func(prev, cand segment.Document) *genv {
			return &genv{x: x, row: []gbind{
				{name: self, table: name, meta: meta, row: docRow(prev, meta), id: prev.ID},
				{name: "excluded", table: "excluded", meta: meta, row: docRow(cand, meta)},
			}}
		}
		for _, set := range s.DoUpdate {
			set := set
			aff := affNum
			if j, ok := meta.idx[set.col]; ok {
				aff = meta.aff[j]
			}
			ins.ConflictSets[set.col] = ConflictSetVal{Fn: func(prev, cand segment.Document) (string, bool, error) {
				v, err := set.x.eval(envFor(prev, cand))
				if err != nil {
					return "", true, err
				}
				str, isNull := storeText(v, aff)
				return str, isNull, nil
			}}
		}
		if s.DoUpdateWhere != nil {
			w := s.DoUpdateWhere
			ins.ConflictWhereFn = func(prev, cand segment.Document) (bool, error) {
				v, err := w.eval(envFor(prev, cand))
				if err != nil {
					return false, err
				}
				b, ok := v.truth()
				return ok && b, nil
			}
		}
	}
	if len(ins.Rows) == 0 {
		return &Result{Command: "INSERT"}, nil
	}
	return c.execOnTableTx(name, ins, tx)
}

// genMatches picks the rows of a table a WHERE selects.
func (c *Catalog) genMatches(x *gexec, table, alias string, where gExpr, each func(i int, env *genv) error) (*gtable, map[uint64]struct{}, error) {
	t, err := x.table(table)
	if err != nil {
		return nil, nil, err
	}
	name := alias
	if name == "" {
		name = table
	}
	ids := map[uint64]struct{}{}
	for i, r := range t.rows {
		env := &genv{x: x, row: []gbind{{name: name, table: table, meta: t.meta, row: r, id: t.ids[i]}}}
		if where != nil {
			v, err := where.eval(env)
			if err != nil {
				return nil, nil, err
			}
			if b, ok := v.truth(); !ok || !b {
				continue
			}
		}
		ids[t.ids[i]] = struct{}{}
		if each != nil {
			if err := each(i, env); err != nil {
				return nil, nil, err
			}
		}
	}
	return t, ids, nil
}

func (c *Catalog) execGenUpdate(s *GenUpdateStmt, tx *TxState) (*Result, error) {
	name := strings.ToLower(s.Table)
	x := c.newGexec(tx)
	t, err := x.table(name)
	if err != nil {
		return nil, err
	}
	for _, set := range s.Sets {
		if _, ok := t.meta.idx[set.col]; !ok && len(t.meta.cols) > 0 {
			return nil, fmt.Errorf("no such column: %s", set.col)
		}
	}
	vals := map[uint64]map[string]gval{}
	_, ids, err := c.genMatches(x, name, s.Alias, s.Where, func(i int, env *genv) error {
		m := make(map[string]gval, len(s.Sets))
		for _, set := range s.Sets {
			v, err := set.x.eval(env)
			if err != nil {
				return err
			}
			m[set.col] = v
		}
		vals[t.ids[i]] = m
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return &Result{Command: "UPDATE"}, nil
	}
	up := &UpdateStmt{Table: s.Table, Sets: map[string]string{}, SetNulls: map[string]bool{}, SetExprs: map[string]ScalarExpr{}, Where: &docIDSet{ids: ids}}
	for _, set := range s.Sets {
		aff := affNum
		if j, ok := t.meta.idx[set.col]; ok {
			aff = t.meta.aff[j]
		}
		up.Sets[set.col] = "" // the storage path walks Sets; the value comes from SetExprs
		up.SetExprs[set.col] = &gPrecomputed{col: set.col, aff: aff, vals: vals}
	}
	return c.execOnTableTx(name, up, tx)
}

// genDelete turns a general DELETE into one by document ids (nil: nothing to delete).
func (c *Catalog) genDelete(s *GenDeleteStmt, tx *TxState) (*DeleteStmt, error) {
	name := strings.ToLower(s.Table)
	x := c.newGexec(tx)
	_, ids, err := c.genMatches(x, name, s.Alias, s.Where, nil)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	return &DeleteStmt{Table: s.Table, Where: &docIDSet{ids: ids}}, nil
}

func (c *Catalog) execPragma(s *PragmaStmt, tx *TxState) (*Result, error) {
	switch s.Name {
	case "table_info", "table_xinfo":
		x := c.newGexec(tx)
		mt, err := x.managed(s.Arg)
		if err != nil {
			return toResult([]string{"cid", "name", "type", "notnull", "dflt_value", "pk"}, nil), nil
		}
		var rows [][]gval
		for i, col := range mt.spec.Columns {
			pk := int64(0)
			for j, k := range mt.spec.PrimaryKey {
				if strings.EqualFold(k, col.Name) {
					pk = int64(j + 1)
				}
			}
			dflt := gNullVal
			if col.HasDefault {
				if _, num := parseNumber(col.Default); num || strings.HasPrefix(strings.ToUpper(col.Default), "CURRENT_") {
					dflt = gtext(col.Default)
				} else {
					dflt = gtext("'" + strings.ReplaceAll(col.Default, "'", "''") + "'")
				}
			}
			rows = append(rows, []gval{gint(int64(i)), gtext(strings.ToLower(col.Name)), gtext(col.Type), gbool(col.NotNull), dflt, gint(pk)})
		}
		return toResult([]string{"cid", "name", "type", "notnull", "dflt_value", "pk"}, rows), nil
	}
	return &Result{Command: "PRAGMA"}, nil
}

// preferGeneral: joins and groups run on the general executor (SQLite names, types and order),
// except GROUP BY on analytics and time-series tables, where the column store answers.
func (c *Catalog) preferGeneral(s *SelectStmt) bool {
	if len(s.Joins) > 0 || s.Join != nil {
		return true
	}
	c.mu.RLock()
	mt, ok := c.tables[strings.ToLower(s.Table)]
	c.mu.RUnlock()
	if !ok {
		return true
	}
	switch mt.spec.Type {
	case "analytics", "timeseries":
		return false
	}
	return true
}

// fastColumns names the result columns of a fast-path SELECT in order.
func (c *Catalog) fastColumns(s *SelectStmt) []string {
	var out []string
	for _, it := range s.Items {
		switch {
		case it.Col == "*" && it.Func == "":
			c.mu.RLock()
			mt, ok := c.tables[strings.ToLower(s.Table)]
			c.mu.RUnlock()
			if !ok {
				return nil
			}
			for _, cd := range mt.spec.Columns {
				out = append(out, strings.ToLower(cd.Name))
			}
		case it.Alias != "":
			out = append(out, it.Alias)
		case it.Func != "":
			out = append(out, strings.ToLower(it.Func)+"("+it.Col+")")
		default:
			out = append(out, it.Col)
		}
	}
	return out
}
