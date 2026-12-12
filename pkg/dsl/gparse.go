package dsl

import (
	"fmt"
	"strings"
)

// ---- general statements ----

// GenSelectStmt is a SELECT read by the general parser.
type GenSelectStmt struct{ sel *gSelect }

// GenInsertStmt is INSERT/REPLACE with expressions, INSERT ... SELECT or an
// ON CONFLICT ... DO UPDATE SET with expressions.
type GenInsertStmt struct {
	Table, Alias  string
	Policy        string // "" | REPLACE | IGNORE
	Cols          []string
	Values        [][]gExpr
	Sel           *gSelect
	ConflictCols  []string
	DoNothing     bool
	DoUpdate      []gSet
	DoUpdateWhere gExpr
}

// GenUpdateStmt is UPDATE with expressions in SET or WHERE.
type GenUpdateStmt struct {
	Table, Alias string
	Sets         []gSet
	Where        gExpr
}

// GenDeleteStmt is DELETE with a WHERE the fast path cannot read.
type GenDeleteStmt struct {
	Table, Alias string
	Where        gExpr
}

type gSet struct {
	col string
	x   gExpr
}

type gItem struct {
	x        gExpr
	alias    string
	name     string // output column name
	star     bool
	starQual string
}

type gSource struct {
	table string // lower case
	alias string
	sub   *gSelect
	join  string // "" for the first, INNER, LEFT, CROSS
	on    gExpr
	using []string
}

type gOrder struct {
	x      gExpr
	desc   bool
	nocase bool
}

type gCore struct {
	distinct bool
	items    []gItem
	from     []gSource
	where    gExpr
	groupBy  []gExpr
	having   gExpr
	aggs     []*gFunc
}

type gSelect struct {
	cores   []*gCore
	ops     []string // between cores: UNION, UNION ALL, EXCEPT, INTERSECT
	orderBy []gOrder
	limit   gExpr
	offset  gExpr
}

// needsGeneral: statements the fast parser reads but cannot run correctly.
func needsGeneral(st any) bool {
	if s, ok := st.(*SelectStmt); ok {
		switch strings.ToLower(s.Table) {
		case "sqlite_master", "sqlite_schema", "sqlite_temp_master", sequenceName:
			return true
		}
		if forceGeneralSelect {
			return true
		}
	}
	return false
}

// forceGeneralSelect sends every SELECT through the general executor (tests compare the two).
var forceGeneralSelect = false

func isGeneralStmtStart(kw string) bool {
	switch strings.ToUpper(kw) {
	case "SELECT", "INSERT", "REPLACE", "UPDATE", "DELETE", "PRAGMA":
		return true
	}
	return false
}

func (p *parser) parseGeneral() (any, error) {
	switch p.peekUpper() {
	case "SELECT":
		sel, err := p.gSelect()
		if err != nil {
			return nil, err
		}
		return &GenSelectStmt{sel: sel}, p.gEndOfStmt()
	case "INSERT", "REPLACE":
		st, err := p.gInsert()
		if err != nil {
			return nil, err
		}
		return st, p.gEndOfStmt()
	case "UPDATE":
		st, err := p.gUpdate()
		if err != nil {
			return nil, err
		}
		return st, p.gEndOfStmt()
	case "DELETE":
		st, err := p.gDelete()
		if err != nil {
			return nil, err
		}
		return st, p.gEndOfStmt()
	case "PRAGMA":
		st, err := p.gPragma()
		if err != nil {
			return nil, err
		}
		return st, p.gEndOfStmt()
	}
	return nil, fmt.Errorf("unsupported SQL statement %q", p.peekUpper())
}

func (p *parser) gEndOfStmt() error {
	if p.pos < len(p.toks) && p.toks[p.pos].val != ";" {
		return fmt.Errorf("near %q: syntax error", p.toks[p.pos].val)
	}
	return nil
}

func (p *parser) gIdent(what string) (string, error) {
	t, ok := p.next()
	if !ok || (t.kind != "ident" && t.kind != "str") {
		if !ok {
			return "", fmt.Errorf("expected %s, got end of statement", what)
		}
		return "", fmt.Errorf("expected %s, got %q", what, t.val)
	}
	return strings.ToLower(t.val), nil
}

// ---- SELECT ----

// aggregate calls found while reading the current SELECT core
type aggSink struct{ aggs []*gFunc }

func (p *parser) gSelect() (*gSelect, error) {
	sel := &gSelect{}
	for {
		core, err := p.gCore()
		if err != nil {
			return nil, err
		}
		sel.cores = append(sel.cores, core)
		switch p.peekUpper() {
		case "UNION":
			p.next()
			if p.matchUpper("ALL") {
				sel.ops = append(sel.ops, "UNION ALL")
			} else {
				sel.ops = append(sel.ops, "UNION")
			}
			continue
		case "EXCEPT", "INTERSECT":
			t, _ := p.next()
			sel.ops = append(sel.ops, strings.ToUpper(t.val))
			continue
		}
		break
	}
	last := sel.cores[len(sel.cores)-1]
	if p.matchUpper("ORDER") {
		if !p.matchUpper("BY") {
			return nil, fmt.Errorf("expected BY after ORDER")
		}
		for {
			x, err := p.gExprIn(last)
			if err != nil {
				return nil, err
			}
			o := gOrder{x: x, nocase: nocaseOf(x)}
			if p.matchUpper("DESC") {
				o.desc = true
			} else {
				p.matchUpper("ASC")
			}
			if p.matchUpper("NULLS") {
				p.next() // FIRST / LAST: SQLite default kept
			}
			sel.orderBy = append(sel.orderBy, o)
			if !p.matchUpper(",") {
				break
			}
		}
	}
	if p.matchUpper("LIMIT") {
		x, err := p.gExpr()
		if err != nil {
			return nil, err
		}
		sel.limit = x
		if p.matchUpper("OFFSET") {
			if sel.offset, err = p.gExpr(); err != nil {
				return nil, err
			}
		} else if p.matchUpper(",") { // LIMIT offset, count
			cnt, err := p.gExpr()
			if err != nil {
				return nil, err
			}
			sel.offset, sel.limit = sel.limit, cnt
		}
	}
	return sel, nil
}

var gStopWords = map[string]bool{
	"FROM": true, "WHERE": true, "GROUP": true, "HAVING": true, "ORDER": true, "LIMIT": true,
	"OFFSET": true, "UNION": true, "EXCEPT": true, "INTERSECT": true, "ON": true, "USING": true,
	"JOIN": true, "INNER": true, "LEFT": true, "CROSS": true, "NATURAL": true, "OUTER": true,
	"SET": true, "VALUES": true, "RETURNING": true, "DO": true, "AS": true, "AND": true, "OR": true,
	"NOT": true, "WINDOW": true,
}

// gAlias reads an optional [AS] alias.
func (p *parser) gAlias() (string, error) {
	if p.matchUpper("AS") {
		return p.gIdent("alias after AS")
	}
	if t, ok := p.peek(); ok && (t.kind == "ident" || (t.kind == "str" && t.val != "")) && !gStopWords[strings.ToUpper(t.val)] {
		p.next()
		return strings.ToLower(t.val), nil
	}
	return "", nil
}

func (p *parser) gCore() (*gCore, error) {
	if !p.matchUpper("SELECT") {
		return nil, fmt.Errorf("expected SELECT, got %q", p.peekUpper())
	}
	core := &gCore{}
	if p.matchUpper("DISTINCT") {
		core.distinct = true
	} else {
		p.matchUpper("ALL")
	}
	for {
		it, err := p.gItem(core)
		if err != nil {
			return nil, err
		}
		core.items = append(core.items, it)
		if !p.matchUpper(",") {
			break
		}
	}
	if p.matchUpper("FROM") {
		if err := p.gFrom(core); err != nil {
			return nil, err
		}
	}
	var err error
	if p.matchUpper("WHERE") {
		if core.where, err = p.gExpr(); err != nil {
			return nil, err
		}
	}
	if p.matchUpper("GROUP") {
		if !p.matchUpper("BY") {
			return nil, fmt.Errorf("expected BY after GROUP")
		}
		for {
			x, err := p.gExpr()
			if err != nil {
				return nil, err
			}
			core.groupBy = append(core.groupBy, x)
			if !p.matchUpper(",") {
				break
			}
		}
	}
	if p.matchUpper("HAVING") {
		if core.having, err = p.gExprIn(core); err != nil {
			return nil, err
		}
	}
	return core, nil
}

func (p *parser) gItem(core *gCore) (gItem, error) {
	t, ok := p.peek()
	if !ok {
		return gItem{}, fmt.Errorf("unexpected end of SELECT list")
	}
	if t.val == "*" && t.kind == "sym" {
		p.next()
		return gItem{star: true}, nil
	}
	if (t.kind == "ident" || t.kind == "str") && p.pos+2 < len(p.toks) && p.toks[p.pos+1].val == "." && p.toks[p.pos+2].val == "*" {
		p.pos += 3
		return gItem{star: true, starQual: strings.ToLower(t.val)}, nil
	}
	start := p.pos
	x, err := p.gExprIn(core)
	if err != nil {
		return gItem{}, err
	}
	it := gItem{x: x}
	if c, ok := x.(*gCol); ok {
		it.name = c.name
	} else {
		it.name = p.srcText(start, p.pos)
	}
	if it.alias, err = p.gAlias(); err != nil {
		return gItem{}, err
	}
	if it.alias != "" {
		it.name = it.alias
	}
	return it, nil
}

// srcText is the statement text of tokens [from, to).
func (p *parser) srcText(from, to int) string {
	if from >= to || to > len(p.toks) {
		return ""
	}
	a, b := p.toks[from].pos, p.toks[to-1].end
	if p.src != "" && a < b && b <= len(p.src) {
		return p.src[a:b]
	}
	parts := make([]string, 0, to-from)
	for _, t := range p.toks[from:to] {
		parts = append(parts, t.val)
	}
	return strings.Join(parts, " ")
}

func (p *parser) gFrom(core *gCore) error {
	src, err := p.gSource()
	if err != nil {
		return err
	}
	core.from = append(core.from, src)
	for {
		join := ""
		switch {
		case p.matchUpper(","):
			join = "CROSS"
		case p.peekUpper() == "JOIN":
			p.next()
			join = "INNER"
		case p.peekUpper() == "INNER" || p.peekUpper() == "CROSS":
			t, _ := p.next()
			join = strings.ToUpper(t.val)
			if !p.matchUpper("JOIN") {
				return fmt.Errorf("expected JOIN")
			}
		case p.peekUpper() == "LEFT":
			p.next()
			p.matchUpper("OUTER")
			if !p.matchUpper("JOIN") {
				return fmt.Errorf("expected JOIN after LEFT")
			}
			join = "LEFT"
		case p.peekUpper() == "NATURAL":
			return fmt.Errorf("NATURAL JOIN is not supported")
		}
		if join == "" {
			return nil
		}
		src, err := p.gSource()
		if err != nil {
			return err
		}
		src.join = join
		if p.matchUpper("ON") {
			if src.on, err = p.gExpr(); err != nil {
				return err
			}
		} else if p.matchUpper("USING") {
			cols, err := p.parseParenIdentList()
			if err != nil {
				return err
			}
			src.using = cols
		}
		core.from = append(core.from, src)
	}
}

func (p *parser) gSource() (gSource, error) {
	if p.matchUpper("(") {
		if p.peekUpper() != "SELECT" {
			return gSource{}, fmt.Errorf("expected SELECT in FROM (...)")
		}
		sub, err := p.gSelect()
		if err != nil {
			return gSource{}, err
		}
		if err := p.expectSym(")"); err != nil {
			return gSource{}, err
		}
		al, err := p.gAlias()
		if err != nil {
			return gSource{}, err
		}
		return gSource{sub: sub, alias: al}, nil
	}
	name, err := p.gIdent("table name")
	if err != nil {
		return gSource{}, err
	}
	if p.peekUpper() == "." { // schema.table: only main exists
		p.next()
		if name, err = p.gIdent("table name"); err != nil {
			return gSource{}, err
		}
	}
	al, err := p.gAlias()
	if err != nil {
		return gSource{}, err
	}
	return gSource{table: name, alias: al}, nil
}

// ---- expressions ----

// gExprIn reads an expression whose aggregate calls belong to core.
func (p *parser) gExprIn(core *gCore) (gExpr, error) {
	prev := p.aggs
	p.aggs = &aggSink{}
	x, err := p.gExpr()
	sink := p.aggs
	p.aggs = prev
	if err != nil {
		return nil, err
	}
	for _, f := range sink.aggs {
		f.id = len(core.aggs)
		core.aggs = append(core.aggs, f)
	}
	return x, nil
}

func (p *parser) gExpr() (gExpr, error) { return p.gOr() }

func (p *parser) gOr() (gExpr, error) {
	l, err := p.gAnd()
	if err != nil {
		return nil, err
	}
	for p.matchUpper("OR") {
		r, err := p.gAnd()
		if err != nil {
			return nil, err
		}
		l = &gBin{op: "OR", l: l, r: r}
	}
	return l, nil
}

func (p *parser) gAnd() (gExpr, error) {
	l, err := p.gNot()
	if err != nil {
		return nil, err
	}
	for p.matchUpper("AND") {
		r, err := p.gNot()
		if err != nil {
			return nil, err
		}
		l = &gBin{op: "AND", l: l, r: r}
	}
	return l, nil
}

func (p *parser) gNot() (gExpr, error) {
	if p.matchUpper("NOT") {
		x, err := p.gNot()
		if err != nil {
			return nil, err
		}
		return &gUnary{op: "NOT", x: x}, nil
	}
	return p.gEquality()
}

func (p *parser) gEquality() (gExpr, error) {
	l, err := p.gRelational()
	if err != nil {
		return nil, err
	}
	for {
		u := p.peekUpper()
		switch u {
		case "=", "!=", "<>":
			p.next()
			if u == "=" && p.peekUpper() == "=" { // ==
				p.next()
			}
			r, err := p.gRelational()
			if err != nil {
				return nil, err
			}
			op := u
			if op == "<>" {
				op = "!="
			}
			l = &gBin{op: op, l: l, r: r}
			continue
		case "IS":
			p.next()
			not := p.matchUpper("NOT")
			if p.matchUpper("NULL") {
				l = &gIsNull{x: l, not: not}
				continue
			}
			if p.matchUpper("DISTINCT") {
				if !p.matchUpper("FROM") {
					return nil, fmt.Errorf("expected FROM after IS DISTINCT")
				}
				not = !not
			}
			r, err := p.gRelational()
			if err != nil {
				return nil, err
			}
			op := "IS"
			if not {
				op = "ISNOT"
			}
			l = &gBin{op: op, l: l, r: r}
			continue
		case "ISNULL":
			p.next()
			l = &gIsNull{x: l}
			continue
		case "NOTNULL":
			p.next()
			l = &gIsNull{x: l, not: true}
			continue
		}
		not := false
		if u == "NOT" {
			nx := ""
			if p.pos+1 < len(p.toks) {
				nx = strings.ToUpper(p.toks[p.pos+1].val)
			}
			switch nx {
			case "IN", "LIKE", "GLOB", "BETWEEN", "NULL":
				p.next()
				not = true
				u = nx
			default:
				return l, nil
			}
		}
		switch u {
		case "NULL": // NOT NULL
			p.next()
			l = &gIsNull{x: l, not: true}
		case "IN":
			p.next()
			in, err := p.gInTail(l, not)
			if err != nil {
				return nil, err
			}
			l = in
		case "LIKE", "GLOB":
			p.next()
			pat, err := p.gRelational()
			if err != nil {
				return nil, err
			}
			lk := &gLike{x: l, pat: pat, not: not, glob: u == "GLOB"}
			if p.matchUpper("ESCAPE") {
				if lk.esc, err = p.gRelational(); err != nil {
					return nil, err
				}
			}
			l = lk
		case "BETWEEN":
			p.next()
			lo, err := p.gRelational()
			if err != nil {
				return nil, err
			}
			if !p.matchUpper("AND") {
				return nil, fmt.Errorf("expected AND in BETWEEN")
			}
			hi, err := p.gRelational()
			if err != nil {
				return nil, err
			}
			l = &gBetween{x: l, lo: lo, hi: hi, not: not}
		default:
			return l, nil
		}
	}
}

func (p *parser) gInTail(l gExpr, not bool) (gExpr, error) {
	in := &gIn{not: not}
	if rv, ok := l.(*gRowVal); ok {
		in.x = rv.xs
	} else {
		in.x = []gExpr{l}
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	if p.peekUpper() == "SELECT" {
		sub, err := p.gSelect()
		if err != nil {
			return nil, err
		}
		in.sub = sub
	} else if p.peekUpper() != ")" {
		if len(in.x) > 1 {
			return nil, fmt.Errorf("row value IN needs a subquery")
		}
		for {
			x, err := p.gExpr()
			if err != nil {
				return nil, err
			}
			in.list = append(in.list, x)
			if !p.matchUpper(",") {
				break
			}
		}
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return in, nil
}

func (p *parser) gRelational() (gExpr, error) {
	l, err := p.gAdd()
	if err != nil {
		return nil, err
	}
	for {
		u := p.peekUpper()
		if u != "<" && u != "<=" && u != ">" && u != ">=" {
			return l, nil
		}
		p.next()
		r, err := p.gAdd()
		if err != nil {
			return nil, err
		}
		l = &gBin{op: u, l: l, r: r}
	}
}

func (p *parser) gAdd() (gExpr, error) {
	l, err := p.gMul()
	if err != nil {
		return nil, err
	}
	for {
		u := p.peekUpper()
		if u != "+" && u != "-" {
			return l, nil
		}
		p.next()
		r, err := p.gMul()
		if err != nil {
			return nil, err
		}
		l = &gBin{op: u, l: l, r: r}
	}
}

func (p *parser) gMul() (gExpr, error) {
	l, err := p.gConcat()
	if err != nil {
		return nil, err
	}
	for {
		u := p.peekUpper()
		if u != "*" && u != "/" && u != "%" {
			return l, nil
		}
		p.next()
		r, err := p.gConcat()
		if err != nil {
			return nil, err
		}
		l = &gBin{op: u, l: l, r: r}
	}
}

func (p *parser) gConcat() (gExpr, error) {
	l, err := p.gUnary()
	if err != nil {
		return nil, err
	}
	for p.peekUpper() == "||" {
		p.next()
		r, err := p.gUnary()
		if err != nil {
			return nil, err
		}
		l = &gBin{op: "||", l: l, r: r}
	}
	return l, nil
}

func (p *parser) gUnary() (gExpr, error) {
	if t, ok := p.peek(); ok && t.kind == "sym" && (t.val == "-" || t.val == "+") {
		p.next()
		x, err := p.gUnary()
		if err != nil {
			return nil, err
		}
		return &gUnary{op: t.val, x: x}, nil
	}
	x, err := p.gPrimary()
	if err != nil {
		return nil, err
	}
	for p.matchUpper("COLLATE") {
		name, err := p.gIdent("collation name")
		if err != nil {
			return nil, err
		}
		x = &gCollate{x: x, nocase: strings.EqualFold(name, "nocase")}
	}
	return x, nil
}

var gAggNames = map[string]bool{"COUNT": true, "SUM": true, "TOTAL": true, "AVG": true, "GROUP_CONCAT": true, "MIN": true, "MAX": true}

func (p *parser) gPrimary() (gExpr, error) {
	t, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("unexpected end of expression")
	}
	switch t.kind {
	case "num":
		if v, ok := parseNumber(t.val); ok {
			return &gLit{v: v}, nil
		}
		return nil, fmt.Errorf("bad number %q", t.val)
	case "str":
		return &gLit{v: gtext(t.val)}, nil
	case "param":
		return nil, fmt.Errorf("missing bind parameter")
	}
	if t.val == "(" {
		if p.peekUpper() == "SELECT" {
			sub, err := p.gSelect()
			if err != nil {
				return nil, err
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			return &gSubq{sub: sub}, nil
		}
		x, err := p.gExpr()
		if err != nil {
			return nil, err
		}
		if p.matchUpper(",") {
			rv := &gRowVal{xs: []gExpr{x}}
			for {
				y, err := p.gExpr()
				if err != nil {
					return nil, err
				}
				rv.xs = append(rv.xs, y)
				if !p.matchUpper(",") {
					break
				}
			}
			x = rv
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return x, nil
	}
	if t.kind == "sym" {
		return nil, fmt.Errorf("near %q: syntax error", t.val)
	}
	up := strings.ToUpper(t.val)
	switch up {
	case "NULL":
		return &gLit{}, nil
	case "TRUE":
		return &gLit{v: gint(1)}, nil
	case "FALSE":
		return &gLit{v: gint(0)}, nil
	case "CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME":
		return &gFunc{name: up}, nil
	case "CASE":
		return p.gCase()
	case "CAST":
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		x, err := p.gExpr()
		if err != nil {
			return nil, err
		}
		if !p.matchUpper("AS") {
			return nil, fmt.Errorf("expected AS in CAST")
		}
		var typ []string
		for p.pos < len(p.toks) && p.peekUpper() != ")" {
			tt, _ := p.next()
			typ = append(typ, tt.val)
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return &gCast{x: x, typ: strings.Join(typ, " ")}, nil
	case "EXISTS":
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		sub, err := p.gSelect()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return &gExists{sub: sub}, nil
	case "NOT":
		if p.peekUpper() == "EXISTS" {
			x, err := p.gPrimary()
			if err != nil {
				return nil, err
			}
			ex := x.(*gExists)
			ex.not = !ex.not
			return ex, nil
		}
		x, err := p.gNot()
		if err != nil {
			return nil, err
		}
		return &gUnary{op: "NOT", x: x}, nil
	}
	if p.peekUpper() == "(" {
		return p.gCall(up)
	}
	name := strings.ToLower(t.val)
	if p.peekUpper() == "." {
		p.next()
		col, err := p.gIdent("column name after '.'")
		if err != nil {
			return nil, err
		}
		return &gCol{qual: name, name: col}, nil
	}
	return &gCol{name: name}, nil
}

func (p *parser) gCall(name string) (gExpr, error) {
	p.next() // (
	f := &gFunc{name: name}
	if p.matchUpper(")") {
		return p.gFinishCall(f)
	}
	if p.peekUpper() == "*" {
		p.next()
		f.star = true
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return p.gFinishCall(f)
	}
	if p.matchUpper("DISTINCT") {
		f.distinct = true
	}
	for {
		x, err := p.gExpr()
		if err != nil {
			return nil, err
		}
		f.args = append(f.args, x)
		if !p.matchUpper(",") {
			break
		}
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return p.gFinishCall(f)
}

func (p *parser) gFinishCall(f *gFunc) (gExpr, error) {
	if (p.peekUpper() == "FILTER" || p.peekUpper() == "OVER") && p.pos+1 < len(p.toks) && p.toks[p.pos+1].val == "(" {
		return nil, fmt.Errorf("%s ... %s is not supported", f.name, p.peekUpper())
	}
	isAgg := gAggNames[f.name]
	if (f.name == "MIN" || f.name == "MAX") && len(f.args) != 1 {
		isAgg = false
	}
	if f.star && f.name != "COUNT" {
		return nil, fmt.Errorf("%s(*) is not allowed", f.name)
	}
	if isAgg {
		f.agg = true
		if p.aggs == nil {
			return nil, fmt.Errorf("misuse of aggregate function %s()", strings.ToLower(f.name))
		}
		p.aggs.aggs = append(p.aggs.aggs, f)
		return f, nil
	}
	if f.distinct {
		return nil, fmt.Errorf("DISTINCT is only for aggregate functions")
	}
	if !knownScalarFunc(f.name) {
		return nil, fmt.Errorf("no such function: %s", f.name)
	}
	return f, nil
}

func (p *parser) gCase() (gExpr, error) {
	c := &gCase{}
	var err error
	if p.peekUpper() != "WHEN" {
		if c.base, err = p.gExpr(); err != nil {
			return nil, err
		}
	}
	for p.matchUpper("WHEN") {
		var w gWhen
		if w.cond, err = p.gExpr(); err != nil {
			return nil, err
		}
		if !p.matchUpper("THEN") {
			return nil, fmt.Errorf("expected THEN in CASE")
		}
		if w.then, err = p.gExpr(); err != nil {
			return nil, err
		}
		c.whens = append(c.whens, w)
	}
	if len(c.whens) == 0 {
		return nil, fmt.Errorf("expected WHEN in CASE")
	}
	if p.matchUpper("ELSE") {
		if c.els, err = p.gExpr(); err != nil {
			return nil, err
		}
	}
	if !p.matchUpper("END") {
		return nil, fmt.Errorf("expected END after CASE")
	}
	return c, nil
}

// ---- INSERT / UPDATE / DELETE ----

func (p *parser) gTableRef() (string, string, error) {
	name, err := p.gIdent("table name")
	if err != nil {
		return "", "", err
	}
	if p.peekUpper() == "." {
		p.next()
		if name, err = p.gIdent("table name"); err != nil {
			return "", "", err
		}
	}
	al := ""
	if p.matchUpper("AS") {
		if al, err = p.gIdent("alias"); err != nil {
			return "", "", err
		}
	}
	return name, al, nil
}

func (p *parser) gInsert() (*GenInsertStmt, error) {
	kw, _ := p.next()
	st := &GenInsertStmt{}
	if strings.EqualFold(kw.val, "REPLACE") {
		st.Policy = "REPLACE"
	} else if p.matchUpper("OR") {
		pol, err := p.gIdent("conflict policy after OR")
		if err != nil {
			return nil, err
		}
		switch strings.ToUpper(pol) {
		case "REPLACE", "IGNORE":
			st.Policy = strings.ToUpper(pol)
		case "ABORT", "FAIL", "ROLLBACK":
		default:
			return nil, fmt.Errorf("unsupported INSERT OR %s", pol)
		}
	}
	if !p.matchUpper("INTO") {
		return nil, fmt.Errorf("expected INTO")
	}
	var err error
	if st.Table, st.Alias, err = p.gTableRef(); err != nil {
		return nil, err
	}
	if p.peekUpper() == "(" {
		if st.Cols, err = p.parseParenIdentList(); err != nil {
			return nil, err
		}
	}
	switch {
	case p.matchUpper("VALUES"):
		for {
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			var row []gExpr
			for {
				x, err := p.gExpr()
				if err != nil {
					return nil, err
				}
				row = append(row, x)
				if !p.matchUpper(",") {
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			st.Values = append(st.Values, row)
			if !p.matchUpper(",") {
				break
			}
		}
	case p.peekUpper() == "SELECT":
		if st.Sel, err = p.gSelect(); err != nil {
			return nil, err
		}
	case p.matchUpper("DEFAULT"):
		if !p.matchUpper("VALUES") {
			return nil, fmt.Errorf("expected VALUES after DEFAULT")
		}
		st.Values = [][]gExpr{{}}
	default:
		return nil, fmt.Errorf("expected VALUES or SELECT")
	}
	if p.matchUpper("ON") {
		if !p.matchUpper("CONFLICT") {
			return nil, fmt.Errorf("expected CONFLICT after ON")
		}
		if p.peekUpper() == "(" {
			if st.ConflictCols, err = p.parseParenIdentList(); err != nil {
				return nil, err
			}
			if p.matchUpper("WHERE") { // partial-index target: not needed here
				if _, err := p.gExpr(); err != nil {
					return nil, err
				}
			}
		}
		if !p.matchUpper("DO") {
			return nil, fmt.Errorf("expected DO in ON CONFLICT")
		}
		switch {
		case p.matchUpper("NOTHING"):
			st.DoNothing = true
		case p.matchUpper("UPDATE"):
			if !p.matchUpper("SET") {
				return nil, fmt.Errorf("expected SET after DO UPDATE")
			}
			if st.DoUpdate, err = p.gSets(); err != nil {
				return nil, err
			}
			if p.matchUpper("WHERE") {
				if st.DoUpdateWhere, err = p.gExpr(); err != nil {
					return nil, err
				}
			}
		default:
			return nil, fmt.Errorf("expected NOTHING or UPDATE after DO")
		}
	}
	return st, nil
}

func (p *parser) gSets() ([]gSet, error) {
	var out []gSet
	for {
		col, err := p.gIdent("column name in SET")
		if err != nil {
			return nil, err
		}
		if err := p.expectSym("="); err != nil {
			return nil, err
		}
		x, err := p.gExpr()
		if err != nil {
			return nil, err
		}
		out = append(out, gSet{col: col, x: x})
		if !p.matchUpper(",") {
			return out, nil
		}
	}
}

func (p *parser) gUpdate() (*GenUpdateStmt, error) {
	p.next() // UPDATE
	if p.matchUpper("OR") {
		if _, err := p.gIdent("conflict policy after OR"); err != nil {
			return nil, err
		}
	}
	st := &GenUpdateStmt{}
	var err error
	if st.Table, st.Alias, err = p.gTableRef(); err != nil {
		return nil, err
	}
	if !p.matchUpper("SET") {
		return nil, fmt.Errorf("expected SET")
	}
	if st.Sets, err = p.gSets(); err != nil {
		return nil, err
	}
	if p.matchUpper("WHERE") {
		if st.Where, err = p.gExpr(); err != nil {
			return nil, err
		}
	}
	return st, nil
}

func (p *parser) gDelete() (*GenDeleteStmt, error) {
	p.next() // DELETE
	if !p.matchUpper("FROM") {
		return nil, fmt.Errorf("expected FROM after DELETE")
	}
	st := &GenDeleteStmt{}
	var err error
	if st.Table, st.Alias, err = p.gTableRef(); err != nil {
		return nil, err
	}
	if p.matchUpper("WHERE") {
		if st.Where, err = p.gExpr(); err != nil {
			return nil, err
		}
	}
	return st, nil
}

// PragmaStmt: PRAGMA table_info(t) answers like SQLite; other pragmas (foreign_keys,
// journal_mode, ...) are settings this engine always has, and answer nothing.
type PragmaStmt struct {
	Name  string
	Arg   string
	Value string
}

func (p *parser) gPragma() (*PragmaStmt, error) {
	p.next() // PRAGMA
	name, err := p.gIdent("pragma name")
	if err != nil {
		return nil, err
	}
	if p.peekUpper() == "." {
		p.next()
		if name, err = p.gIdent("pragma name"); err != nil {
			return nil, err
		}
	}
	st := &PragmaStmt{Name: name}
	switch {
	case p.matchUpper("("):
		t, ok := p.next()
		if !ok {
			return nil, fmt.Errorf("expected pragma argument")
		}
		st.Arg = strings.ToLower(t.val)
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	case p.matchUpper("="):
		t, ok := p.next()
		if !ok {
			return nil, fmt.Errorf("expected pragma value")
		}
		st.Value = t.val
	}
	return st, nil
}

func hasAggItem(s *SelectStmt) bool {
	for _, it := range s.Items {
		if it.Func != "" {
			return true
		}
	}
	return false
}
