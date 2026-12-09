package dsl

import (
	"fmt"
	"strings"
	"unicode"
)

type token struct {
	kind string // ident, str, num, sym
	val  string
}

func lex(s string) ([]token, error) {
	var out []token
	for i := 0; i < len(s); {
		ch := s[i]
		if unicode.IsSpace(rune(ch)) {
			i++
			continue
		}
		if ch == '-' && i+1 < len(s) && s[i+1] == '-' {
			for i < len(s) && s[i] != '\n' {
				i++
			}
			continue
		}
		if ch == '\'' || ch == '"' {
			q := ch
			i++
			var b strings.Builder
			closed := false
			for i < len(s) {
				if s[i] == '\\' && i+1 < len(s) {
					b.WriteByte(s[i+1])
					i += 2
					continue
				}
				if s[i] == q {
					if i+1 < len(s) && s[i+1] == q {
						b.WriteByte(q)
						i += 2
						continue
					}
					closed = true
					i++
					break
				}
				b.WriteByte(s[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated string literal")
			}
			out = append(out, token{kind: "str", val: b.String()})
			continue
		}
		if i+1 < len(s) {
			two := s[i : i+2]
			if two == "<=" || two == ">=" || two == "!=" || two == "<>" {
				out = append(out, token{kind: "sym", val: two})
				i += 2
				continue
			}
		}
		if strings.ContainsRune("(),=*;<>.", rune(ch)) {
			out = append(out, token{kind: "sym", val: string(ch)})
			i++
			continue
		}
		if (ch >= '0' && ch <= '9') || (ch == '-' && i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9') {
			start := i
			if ch == '-' {
				i++
			}
			hasDot := false
			for i < len(s) && ((s[i] >= '0' && s[i] <= '9') || (s[i] == '.' && !hasDot)) {
				if s[i] == '.' {
					hasDot = true
				}
				i++
			}
			out = append(out, token{kind: "num", val: s[start:i]})
			continue
		}
		if unicode.IsLetter(rune(ch)) || ch == '_' {
			start := i
			for i < len(s) && (unicode.IsLetter(rune(s[i])) || unicode.IsDigit(rune(s[i])) || s[i] == '_' || s[i] == '-' || s[i] == ':') {
				i++
			}
			out = append(out, token{kind: "ident", val: s[start:i]})
			continue
		}
		return nil, fmt.Errorf("unexpected character %q", ch)
	}
	return out, nil
}

type SelectItem struct {
	Func  string // "", COUNT, SUM, AVG, MIN, MAX
	Col   string // *, key, payload, doc_id, or field name
	Alias string
}

type OrderItem struct {
	Col  string
	Desc bool
}

type Expr interface {
	isExpr()
}

type BinaryExpr struct {
	Op    string // AND, OR
	Left  Expr
	Right Expr
}

func (*BinaryExpr) isExpr() {}

type NotExpr struct {
	Inner Expr
}

func (*NotExpr) isExpr() {}

type CompareExpr struct {
	Col string
	Op  string // =, !=, <, <=, >, >=, LIKE, CONTAINS, MATCH
	Val string
}

func (*CompareExpr) isExpr() {}

type InExpr struct {
	Col    string
	Negate bool
	Vals   []string
}

func (*InExpr) isExpr() {}

type BetweenExpr struct {
	Col    string
	Negate bool
	Low    string
	High   string
}

func (*BetweenExpr) isExpr() {}

type IsNullExpr struct {
	Col    string
	Negate bool
}

func (*IsNullExpr) isExpr() {}

type SelectStmt struct {
	Distinct bool
	Items    []SelectItem
	Table    string
	Where    Expr
	GroupBy  []string
	Having   Expr
	OrderBy  []OrderItem
	Limit    int
	Offset   int
}

type InsertStmt struct {
	Command string // INSERT | UPSERT | APPEND
	Table   string
	Cols    []string
	Rows    [][]string
}

type UpdateStmt struct {
	Table string
	Sets  map[string]string
	Where Expr
}

type DeleteStmt struct {
	Table string
	Where Expr
}

type SimpleStmt struct {
	Command string // CREATE | COMPACT | SEAL | VERIFY | STATS
	Table   string
}

type parser struct {
	toks []token
	pos  int
}

func (p *parser) peek() (token, bool) {
	if p.pos >= len(p.toks) {
		return token{}, false
	}
	return p.toks[p.pos], true
}

func (p *parser) peekUpper() string {
	if p.pos >= len(p.toks) {
		return ""
	}
	return strings.ToUpper(p.toks[p.pos].val)
}

func (p *parser) next() (token, bool) {
	if p.pos >= len(p.toks) {
		return token{}, false
	}
	t := p.toks[p.pos]
	p.pos++
	return t, true
}

func (p *parser) matchUpper(kw string) bool {
	if p.peekUpper() == kw {
		p.pos++
		return true
	}
	return false
}

func (p *parser) expectSym(sym string) error {
	t, ok := p.next()
	if !ok || t.val != sym {
		return fmt.Errorf("expected %q, got %q", sym, t.val)
	}
	return nil
}

func parseStatements(sql string) ([]any, error) {
	toks, err := lex(sql)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	var stmts []any
	for p.pos < len(p.toks) {
		if p.matchUpper(";") {
			continue
		}
		stmt, err := p.parseOne()
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, stmt)
		p.matchUpper(";")
	}
	return stmts, nil
}

func (p *parser) parseOne() (any, error) {
	kw := p.peekUpper()
	switch kw {
	case "SELECT":
		return p.parseSelect()
	case "INSERT", "UPSERT", "APPEND":
		return p.parseInsert()
	case "UPDATE":
		return p.parseUpdate()
	case "DELETE":
		return p.parseDelete()
	case "CREATE":
		p.next()
		for p.pos < len(p.toks) && p.peekUpper() != ";" {
			p.next()
		}
		return &SimpleStmt{Command: "CREATE"}, nil
	case "COMPACT", "SEAL", "VERIFY", "STATS":
		p.next()
		tbl := ""
		if t, ok := p.peek(); ok && t.val != ";" {
			tbl = t.val
			p.next()
		}
		return &SimpleStmt{Command: kw, Table: tbl}, nil
	default:
		return nil, fmt.Errorf("unsupported SQL statement %q", kw)
	}
}

func (p *parser) parseSelect() (*SelectStmt, error) {
	p.next() // SELECT
	st := &SelectStmt{Limit: 1000}
	if p.matchUpper("DISTINCT") {
		st.Distinct = true
	}
	for p.pos < len(p.toks) && p.peekUpper() != "FROM" {
		if p.matchUpper(",") {
			continue
		}
		item, err := p.parseSelectItem()
		if err != nil {
			return nil, err
		}
		st.Items = append(st.Items, item)
	}
	if !p.matchUpper("FROM") {
		return nil, fmt.Errorf("expected FROM")
	}
	tbl, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected table name after FROM")
	}
	st.Table = tbl.val

	if p.matchUpper("WHERE") {
		ex, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		st.Where = ex
	}
	if p.matchUpper("GROUP") {
		if !p.matchUpper("BY") {
			return nil, fmt.Errorf("expected BY after GROUP")
		}
		for p.pos < len(p.toks) {
			u := p.peekUpper()
			if u == "HAVING" || u == "ORDER" || u == "LIMIT" || u == "OFFSET" || u == ";" {
				break
			}
			if p.matchUpper(",") {
				continue
			}
			t, _ := p.next()
			st.GroupBy = append(st.GroupBy, strings.ToLower(t.val))
		}
	}
	if p.matchUpper("HAVING") {
		ex, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		st.Having = ex
	}
	if p.matchUpper("ORDER") {
		if !p.matchUpper("BY") {
			return nil, fmt.Errorf("expected BY after ORDER")
		}
		for p.pos < len(p.toks) {
			u := p.peekUpper()
			if u == "LIMIT" || u == "OFFSET" || u == ";" {
				break
			}
			if p.matchUpper(",") {
				continue
			}
			colTok, _ := p.next()
			desc := false
			if p.matchUpper("DESC") {
				desc = true
			} else {
				p.matchUpper("ASC")
			}
			st.OrderBy = append(st.OrderBy, OrderItem{Col: strings.ToLower(colTok.val), Desc: desc})
		}
	}
	if p.matchUpper("LIMIT") {
		t, ok := p.next()
		if !ok {
			return nil, fmt.Errorf("expected integer after LIMIT")
		}
		var n int
		_, _ = fmt.Sscanf(t.val, "%d", &n)
		if n > 0 {
			st.Limit = n
		}
	}
	if p.matchUpper("OFFSET") {
		t, ok := p.next()
		if !ok {
			return nil, fmt.Errorf("expected integer after OFFSET")
		}
		_, _ = fmt.Sscanf(t.val, "%d", &st.Offset)
	}
	return st, nil
}

func (p *parser) parseSelectItem() (SelectItem, error) {
	t, ok := p.next()
	if !ok {
		return SelectItem{}, fmt.Errorf("unexpected EOF in select list")
	}
	item := SelectItem{Col: strings.ToLower(t.val)}
	upper := strings.ToUpper(t.val)
	if (upper == "COUNT" || upper == "SUM" || upper == "AVG" || upper == "MIN" || upper == "MAX") && p.peekUpper() == "(" {
		p.next() // (
		argTok, ok := p.next()
		if !ok {
			return SelectItem{}, fmt.Errorf("expected column inside %s(...)", upper)
		}
		if err := p.expectSym(")"); err != nil {
			return SelectItem{}, err
		}
		item.Func = upper
		item.Col = strings.ToLower(argTok.val)
	}
	if p.matchUpper("AS") {
		al, ok := p.next()
		if !ok {
			return SelectItem{}, fmt.Errorf("expected alias after AS")
		}
		item.Alias = strings.ToLower(al.val)
	}
	return item, nil
}

func (p *parser) parseInsert() (*InsertStmt, error) {
	kw, _ := p.next()
	p.matchUpper("INTO")
	tbl, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected table name")
	}
	st := &InsertStmt{Command: strings.ToUpper(kw.val), Table: tbl.val}
	if p.matchUpper("(") {
		for p.pos < len(p.toks) && p.peekUpper() != ")" {
			if p.matchUpper(",") {
				continue
			}
			c, _ := p.next()
			st.Cols = append(st.Cols, strings.ToLower(c.val))
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	if !p.matchUpper("VALUES") {
		return nil, fmt.Errorf("expected VALUES")
	}
	for {
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		var row []string
		for p.pos < len(p.toks) && p.peekUpper() != ")" {
			if p.matchUpper(",") {
				continue
			}
			v, _ := p.next()
			row = append(row, v.val)
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		st.Rows = append(st.Rows, row)
		if !p.matchUpper(",") {
			break
		}
	}
	return st, nil
}

func (p *parser) parseUpdate() (*UpdateStmt, error) {
	p.next() // UPDATE
	tbl, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected table name")
	}
	if !p.matchUpper("SET") {
		return nil, fmt.Errorf("expected SET")
	}
	st := &UpdateStmt{Table: tbl.val, Sets: map[string]string{}}
	for p.pos < len(p.toks) && p.peekUpper() != "WHERE" && p.peekUpper() != ";" {
		if p.matchUpper(",") {
			continue
		}
		col, ok := p.next()
		if !ok {
			break
		}
		if err := p.expectSym("="); err != nil {
			return nil, err
		}
		val, ok := p.next()
		if !ok {
			return nil, fmt.Errorf("expected value in SET")
		}
		st.Sets[strings.ToLower(col.val)] = val.val
	}
	if p.matchUpper("WHERE") {
		ex, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		st.Where = ex
	}
	return st, nil
}

func (p *parser) parseDelete() (*DeleteStmt, error) {
	p.next() // DELETE
	p.matchUpper("FROM")
	tbl, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected table name")
	}
	st := &DeleteStmt{Table: tbl.val}
	if p.matchUpper("WHERE") {
		ex, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		st.Where = ex
	}
	return st, nil
}

func (p *parser) parseOr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchUpper("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "OR", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchUpper("AND") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "AND", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseNot() (Expr, error) {
	if p.matchUpper("NOT") {
		inner, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &NotExpr{Inner: inner}, nil
	}
	return p.parsePrimary()
}

func (p *parser) parsePrimary() (Expr, error) {
	if p.matchUpper("(") {
		ex, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return ex, nil
	}
	colTok, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("unexpected EOF in WHERE")
	}
	col := strings.ToLower(colTok.val)
	if p.peekUpper() == "(" {
		// e.g. COUNT(*) in HAVING
		p.next()
		argTok, _ := p.next()
		_ = p.expectSym(")")
		col = col + "(" + strings.ToLower(argTok.val) + ")"
	}

	if p.matchUpper("IS") {
		neg := p.matchUpper("NOT")
		if !p.matchUpper("NULL") {
			return nil, fmt.Errorf("expected NULL after IS")
		}
		return &IsNullExpr{Col: col, Negate: neg}, nil
	}

	neg := p.matchUpper("NOT")
	op := p.peekUpper()
	if op == "IN" {
		p.next()
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		var vals []string
		for p.pos < len(p.toks) && p.peekUpper() != ")" {
			if p.matchUpper(",") {
				continue
			}
			v, _ := p.next()
			vals = append(vals, v.val)
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return &InExpr{Col: col, Negate: neg, Vals: vals}, nil
	}
	if op == "BETWEEN" {
		p.next()
		low, ok1 := p.next()
		if !ok1 || !p.matchUpper("AND") {
			return nil, fmt.Errorf("expected BETWEEN low AND high")
		}
		high, ok2 := p.next()
		if !ok2 {
			return nil, fmt.Errorf("expected high bound in BETWEEN")
		}
		return &BetweenExpr{Col: col, Negate: neg, Low: low.val, High: high.val}, nil
	}

	opTok, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected operator after %q", col)
	}
	valTok, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected value after %q", opTok.val)
	}
	cmp := &CompareExpr{Col: col, Op: strings.ToUpper(opTok.val), Val: valTok.val}
	if neg {
		return &NotExpr{Inner: cmp}, nil
	}
	return cmp, nil
}
