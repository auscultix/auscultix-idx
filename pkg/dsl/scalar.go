package dsl

import (
	"fmt"
	"strconv"
	"strings"

	"auscultix-idx/pkg/segment"
)

// ScalarExpr evaluates a SQL scalar expression against a document row.
type ScalarExpr interface {
	Eval(d segment.Document) (val string, isNull bool)
	DefaultName() string
}

type scalarLit struct {
	val    string
	isNull bool
	isNum  bool
}

func (e *scalarLit) Eval(segment.Document) (string, bool) { return e.val, e.isNull }
func (e *scalarLit) DefaultName() string {
	if e.isNull {
		return "null"
	}
	return e.val
}

type scalarCol struct {
	col string
}

func (e *scalarCol) Eval(d segment.Document) (string, bool) {
	v, ok := docField(d, e.col)
	if !ok {
		return "", true
	}
	return v, false
}
func (e *scalarCol) DefaultName() string { return e.col }

type scalarBin struct {
	op    string
	left  ScalarExpr
	right ScalarExpr
}

func (e *scalarBin) Eval(d segment.Document) (string, bool) {
	lv, lNull := e.left.Eval(d)
	rv, rNull := e.right.Eval(d)
	if e.op == "||" {
		if lNull || rNull {
			return "", true
		}
		return lv + rv, false
	}
	if lNull || rNull {
		return "", true
	}
	lf, err1 := strconv.ParseFloat(lv, 64)
	rf, err2 := strconv.ParseFloat(rv, 64)
	if err1 != nil || err2 != nil {
		return "", true
	}
	var res float64
	switch e.op {
	case "+":
		res = lf + rf
	case "-":
		res = lf - rf
	case "*":
		res = lf * rf
	case "/":
		if rf == 0 {
			return "", true
		}
		res = lf / rf
	case "%":
		if int64(rf) == 0 {
			return "", true
		}
		return strconv.FormatInt(int64(lf)%int64(rf), 10), false
	}
	if res == float64(int64(res)) && !strings.Contains(lv, ".") && !strings.Contains(rv, ".") && e.op != "/" {
		return strconv.FormatInt(int64(res), 10), false
	}
	return strconv.FormatFloat(res, 'f', -1, 64), false
}

func (e *scalarBin) DefaultName() string {
	return e.left.DefaultName() + e.op + e.right.DefaultName()
}

type scalarFunc struct {
	name string
	args []ScalarExpr
}

func (e *scalarFunc) Eval(d segment.Document) (string, bool) {
	if v, isNull, ok := evalJSONFunc(e.name, e.args, d); ok {
		return v, isNull
	}
	switch e.name {
	case "COALESCE", "IFNULL":
		for _, a := range e.args {
			v, isNull := a.Eval(d)
			if !isNull {
				return v, false
			}
		}
		return "", true
	case "LOWER":
		if len(e.args) < 1 {
			return "", true
		}
		v, isNull := e.args[0].Eval(d)
		if isNull {
			return "", true
		}
		return strings.ToLower(v), false
	case "UPPER":
		if len(e.args) < 1 {
			return "", true
		}
		v, isNull := e.args[0].Eval(d)
		if isNull {
			return "", true
		}
		return strings.ToUpper(v), false
	case "LENGTH":
		if len(e.args) < 1 {
			return "", true
		}
		v, isNull := e.args[0].Eval(d)
		if isNull {
			return "", true
		}
		if n, ok := blobLen(v); ok {
			return strconv.Itoa(n), false
		}
		return strconv.Itoa(len([]rune(v))), false
	case "SUBSTR", "SUBSTRING":
		if len(e.args) < 2 {
			return "", true
		}
		v, isNull := e.args[0].Eval(d)
		if isNull {
			return "", true
		}
		sv, sNull := e.args[1].Eval(d)
		if sNull {
			return "", true
		}
		start, err := strconv.Atoi(sv)
		if err != nil {
			return "", true
		}
		runes := []rune(v)
		// SQL SUBSTR is 1-based; negative counts from end
		if start > 0 {
			start--
		} else if start < 0 {
			start = len(runes) + start
		}
		if start < 0 {
			start = 0
		}
		if start >= len(runes) {
			return "", false
		}
		if len(e.args) >= 3 {
			lv, lNull := e.args[2].Eval(d)
			if lNull {
				return "", true
			}
			ln, err := strconv.Atoi(lv)
			if err != nil || ln <= 0 {
				return "", false
			}
			end := start + ln
			if end > len(runes) {
				end = len(runes)
			}
			return string(runes[start:end]), false
		}
		return string(runes[start:]), false
	}
	return "", true
}

func (e *scalarFunc) DefaultName() string { return strings.ToLower(e.name) }

type caseWhenBranch struct {
	cond Expr       // for searched CASE WHEN cond THEN ...
	eq   ScalarExpr // for simple CASE target WHEN eq THEN ...
	then ScalarExpr
}

type scalarCase struct {
	target   ScalarExpr
	branches []caseWhenBranch
	elseExpr ScalarExpr
}

func (e *scalarCase) Eval(d segment.Document) (string, bool) {
	var tv string
	var tNull bool
	if e.target != nil {
		tv, tNull = e.target.Eval(d)
	}
	for _, b := range e.branches {
		matched := false
		if e.target == nil {
			matched = evalExpr(d, b.cond)
		} else if !tNull {
			wv, wNull := b.eq.Eval(d)
			if !wNull && tv == wv {
				matched = true
			}
		}
		if matched {
			return b.then.Eval(d)
		}
	}
	if e.elseExpr != nil {
		return e.elseExpr.Eval(d)
	}
	return "", true
}

func (e *scalarCase) DefaultName() string { return "case" }

var supportedScalarFuncs = map[string]bool{
	"COALESCE":  true,
	"IFNULL":    true,
	"LOWER":     true,
	"UPPER":     true,
	"SUBSTR":    true,
	"SUBSTRING": true,
	"LENGTH":    true,
	"PARSE":     true,
	"ANALYZE":   true,
}

func init() {
	for f := range jsonFuncs {
		supportedScalarFuncs[f] = true
	}
}

func (p *parser) parseScalarExpr() (ScalarExpr, error) {
	return p.parseScalarConcat()
}

func (p *parser) parseScalarConcat() (ScalarExpr, error) {
	left, err := p.parseScalarAdd()
	if err != nil {
		return nil, err
	}
	for p.peekUpper() == "||" {
		p.next()
		right, err := p.parseScalarAdd()
		if err != nil {
			return nil, err
		}
		left = &scalarBin{op: "||", left: left, right: right}
	}
	return left, nil
}

func (p *parser) parseScalarAdd() (ScalarExpr, error) {
	left, err := p.parseScalarMul()
	if err != nil {
		return nil, err
	}
	for {
		u := p.peekUpper()
		if u != "+" && u != "-" {
			break
		}
		p.next()
		right, err := p.parseScalarMul()
		if err != nil {
			return nil, err
		}
		left = &scalarBin{op: u, left: left, right: right}
	}
	return left, nil
}

func (p *parser) parseScalarMul() (ScalarExpr, error) {
	left, err := p.parseScalarPrimary()
	if err != nil {
		return nil, err
	}
	for {
		u := p.peekUpper()
		if u != "*" && u != "/" && u != "%" {
			break
		}
		p.next()
		right, err := p.parseScalarPrimary()
		if err != nil {
			return nil, err
		}
		left = &scalarBin{op: u, left: left, right: right}
	}
	return left, nil
}

func (p *parser) parseScalarPrimary() (ScalarExpr, error) {
	t, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("unexpected EOF in expression")
	}
	if t.val == "(" {
		inner, err := p.parseScalarExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return p.parsePathSuffix(inner)
	}
	if t.kind == "str" || t.kind == "num" {
		return &scalarLit{val: t.val, isNum: t.kind == "num"}, nil
	}
	up := strings.ToUpper(t.val)
	if up == "NULL" {
		return &scalarLit{isNull: true}, nil
	}
	if up == "CASE" {
		return p.parseCaseExpr()
	}
	if t.kind == "sym" {
		return nil, fmt.Errorf("unexpected symbol %q in expression", t.val)
	}
	// Function call
	if p.peekUpper() == "(" {
		if !supportedScalarFuncs[up] {
			return nil, fmt.Errorf("unsupported SQL function %q", up)
		}
		p.next() // (
		var args []ScalarExpr
		for p.pos < len(p.toks) && p.peekUpper() != ")" {
			if len(args) > 0 {
				if err := p.expectSym(","); err != nil {
					return nil, err
				}
			}
			a, err := p.parseScalarExpr()
			if err != nil {
				return nil, err
			}
			args = append(args, a)
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return p.parsePathSuffix(&scalarFunc{name: up, args: args})
	}
	col := strings.ToLower(t.val)
	if p.peekUpper() == "." {
		p.next()
		ct, ok := p.next()
		if !ok || ct.kind == "sym" {
			return nil, fmt.Errorf("expected column name after '.'")
		}
		col = col + "." + strings.ToLower(ct.val)
	}
	return p.parsePathSuffix(&scalarCol{col: col})
}

func (p *parser) parseCaseExpr() (ScalarExpr, error) {
	sc := &scalarCase{}
	if p.peekUpper() != "WHEN" {
		tgt, err := p.parseScalarExpr()
		if err != nil {
			return nil, err
		}
		sc.target = tgt
	}
	for p.matchUpper("WHEN") {
		var br caseWhenBranch
		if sc.target == nil {
			cond, err := p.parseOr()
			if err != nil {
				return nil, err
			}
			br.cond = cond
		} else {
			eq, err := p.parseScalarExpr()
			if err != nil {
				return nil, err
			}
			br.eq = eq
		}
		if !p.matchUpper("THEN") {
			return nil, fmt.Errorf("expected THEN in CASE expression")
		}
		thenEx, err := p.parseScalarExpr()
		if err != nil {
			return nil, err
		}
		br.then = thenEx
		sc.branches = append(sc.branches, br)
	}
	if len(sc.branches) == 0 {
		return nil, fmt.Errorf("expected WHEN in CASE expression")
	}
	if p.matchUpper("ELSE") {
		el, err := p.parseScalarExpr()
		if err != nil {
			return nil, err
		}
		sc.elseExpr = el
	}
	if !p.matchUpper("END") {
		return nil, fmt.Errorf("expected END after CASE expression")
	}
	return sc, nil
}
