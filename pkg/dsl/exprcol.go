package dsl

// Virtual columns: a JSON path on a column ("payload->>$.a.b") or any scalar expression
// ("=json_extract(parse(payload,'kv'),'$.src')") can stand where a column name stands:
// WHERE, ORDER BY, GROUP BY, aggregate arguments and CREATE INDEX. Their values are computed
// from the row; the names are canonical, so an index built on one is found again by the
// same text in a later query or after reopening.

import (
	"fmt"
	"strings"
	"sync"

	"auscultix-idx/pkg/segment"
)

var exprCols sync.Map // name -> ScalarExpr

func isExprCol(c string) bool    { return strings.HasPrefix(c, "=") }
func isVirtualCol(c string) bool { return isExprCol(c) || strings.Contains(c, "->") }

func lookupExprCol(name string) ScalarExpr {
	if v, ok := exprCols.Load(name); ok {
		return v.(ScalarExpr)
	}
	toks, err := lex(name[1:])
	if err != nil {
		return nil
	}
	p := &parser{toks: toks}
	ex, err := p.parseScalarExpr()
	if err != nil || p.pos != len(p.toks) {
		return nil
	}
	exprCols.Store(name, ex)
	return ex
}

// virtualField computes a virtual column; virtual=false when col is an ordinary column.
func virtualField(d segment.Document, col string) (v string, ok bool, virtual bool) {
	if isExprCol(col) {
		ex := lookupExprCol(col)
		if ex == nil {
			return "", false, true
		}
		val, isNull := ex.Eval(d)
		return val, !isNull, true
	}
	if strings.Contains(col, "->") {
		v, ok := jsonPathField(d, col)
		return v, ok, true
	}
	return "", false, false
}

// canonicalSQL joins tokens into the canonical text of an expression.
func canonicalSQL(toks []token) string {
	var b strings.Builder
	word := func(t token) bool { return t.kind == "ident" || t.kind == "num" }
	for i, t := range toks {
		if i > 0 && word(t) && word(toks[i-1]) {
			b.WriteByte(' ')
		}
		switch t.kind {
		case "str":
			b.WriteString("'" + strings.ReplaceAll(t.val, "'", "''") + "'")
		case "ident":
			b.WriteString(strings.ToLower(t.val))
		default:
			b.WriteString(t.val)
		}
	}
	return b.String()
}

// parseColRef reads a column reference: name, table.name, name->'path', name->>'path', or a
// scalar function expression.
func (p *parser) parseColRef() (string, error) {
	t, ok := p.peek()
	if !ok {
		return "", fmt.Errorf("expected column")
	}
	if t.kind == "ident" && p.pos+1 < len(p.toks) && p.toks[p.pos+1].val == "(" && supportedScalarFuncs[strings.ToUpper(t.val)] {
		start := p.pos
		ex, err := p.parseScalarExpr()
		if err != nil {
			return "", err
		}
		if sc, ok := ex.(*scalarCol); ok {
			return sc.col, nil
		}
		name := "=" + canonicalSQL(p.toks[start:p.pos])
		exprCols.LoadOrStore(name, ex)
		return name, nil
	}
	col, err := p.parseQualifiedIdent()
	if err != nil {
		return "", err
	}
	ex, err := p.parsePathSuffix(&scalarCol{col: col})
	if err != nil {
		return "", err
	}
	return ex.(*scalarCol).col, nil
}

// parsePathSuffix applies -> / ->> operators that follow an expression.
func (p *parser) parsePathSuffix(ex ScalarExpr) (ScalarExpr, error) {
	for {
		op := p.peekUpper()
		if op != "->" && op != "->>" {
			return ex, nil
		}
		p.next()
		pt, ok := p.next()
		if !ok || (pt.kind != "str" && pt.kind != "num") {
			return nil, fmt.Errorf("expected a path string after %s", op)
		}
		path := pt.val
		if pt.kind == "num" {
			path = "$[" + pt.val + "]"
		}
		if col, ok := ex.(*scalarCol); ok {
			base, prev := col.col, ""
			if b, rest, found := strings.Cut(col.col, "->"); found { // chained: a->'x'->>'y'
				base, prev = b, strings.TrimPrefix(rest, ">")
			}
			full, err := joinPaths(prev, path)
			if err != nil {
				return nil, err
			}
			name, err := jsonPathCol(base, op, full)
			if err != nil {
				return nil, err
			}
			ex = &scalarCol{col: name}
			continue
		}
		if _, err := parseJSONPath(path); err != nil {
			return nil, err
		}
		ex = &scalarPath{inner: ex, asText: op == "->>", path: path}
	}
}

func joinPaths(prev, next string) (string, error) {
	if prev == "" {
		return next, nil
	}
	n := strings.TrimSpace(next)
	switch {
	case strings.HasPrefix(n, "$"):
		n = n[1:]
	case strings.HasPrefix(n, "["):
	default:
		n = "." + n
	}
	return prev + n, nil
}

// scalarPath is a JSON path applied to the result of an expression.
type scalarPath struct {
	inner  ScalarExpr
	asText bool
	path   string
}

func (e *scalarPath) Eval(d segment.Document) (string, bool) {
	v, isNull := e.inner.Eval(d)
	if isNull {
		return "", true
	}
	root, ok := decodeJSON(v)
	if !ok {
		return "", true
	}
	segs, err := parseJSONPath(e.path)
	if err != nil {
		return "", true
	}
	got, ok := walkJSON(root, segs)
	if !ok {
		return "", true
	}
	if e.asText {
		s, ok := jsonScalarText(got)
		return s, !ok
	}
	return encodeJSON(got), false
}

func (e *scalarPath) DefaultName() string {
	op := "->"
	if e.asText {
		op = "->>"
	}
	return e.inner.DefaultName() + op + e.path
}
