package streamstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"
)

// A query chooses rows, in the manner of a search box:
//
//	name:Reading and temperature > 30 and not state:bad
//	"max temp" > 30   has:"max temp"   dir:0   "text as is"   temperature:[20 to 30]   name:(Reading or Alarm)   has:temperature   name:Read*
//
// Terms next to each other must all match (and). A word or quoted text alone is looked for in the fields and the
// name. A field is one of the row's own (name, proto, state, table, dir, conn, size, t), a table column, or a key of
// the fields (a.b for one inside another); a name with spaces or signs goes in quotes. Text compares without case; numbers compare as numbers.

// QueryError is a mistake in a query, with the place it was found (1-based, in characters).
type QueryError struct {
	At   int
	Text string
}

func (e *QueryError) Error() string { return fmt.Sprintf("%d: %s", e.At, e.Text) }

type qtok struct {
	kind byte // w word, s quoted text, o operator or punctuation, e end
	text string
	at   int
}

func qlex(src string) ([]qtok, error) {
	rs := []rune(src)
	var out []qtok
	for i := 0; i < len(rs); {
		c := rs[i]
		switch {
		case unicode.IsSpace(c):
			i++
		case c == '"':
			j, b := i+1, strings.Builder{}
			for ; j < len(rs) && rs[j] != '"'; j++ {
				if rs[j] == '\\' && j+1 < len(rs) {
					j++
				}
				b.WriteRune(rs[j])
			}
			if j >= len(rs) {
				return nil, &QueryError{i + 1, "따옴표가 닫히지 않았습니다"}
			}
			out = append(out, qtok{'s', b.String(), i + 1})
			i = j + 1
		case strings.ContainsRune("()[]:", c):
			out = append(out, qtok{'o', string(c), i + 1})
			i++
		case strings.ContainsRune("<>=!", c):
			j := i + 1
			if j < len(rs) && rs[j] == '=' {
				j++
			}
			op := string(rs[i:j])
			if op == "==" {
				op = "="
			}
			if op == "!" {
				return nil, &QueryError{i + 1, "! 다음에는 = 를 씁니다"}
			}
			out = append(out, qtok{'o', op, i + 1})
			i = j
		default:
			j := i
			for j < len(rs) && !unicode.IsSpace(rs[j]) && !strings.ContainsRune("()[]:\"<>=!", rs[j]) {
				j++
			}
			out = append(out, qtok{'w', string(rs[i:j]), i + 1})
			i = j
		}
	}
	return append(out, qtok{'e', "", len(rs) + 1}), nil
}

type qparser struct {
	toks   []qtok
	i      int
	tokens TokenSet
	need   [][]byte // text every chosen row holds; parts under or / not are taken back out
}

func (p *qparser) peek() qtok { return p.toks[p.i] }
func (p *qparser) next() qtok { t := p.toks[p.i]; p.i++; return t }
func (p *qparser) is(kind byte, text string) bool {
	t := p.peek()
	return t.kind == kind && (kind == 'w' && strings.EqualFold(t.text, text) || kind != 'w' && t.text == text)
}

// cond is a compiled part of a query.
type cond func(e *rowEnv) bool

// ParseQuery compiles a query; "" chooses every row.
func ParseQuery(src string) (func(*Row) bool, error) {
	m, _, err := ParseQueryTokens(src, nil)
	return m, err
}

// ParseQueryTokens compiles a query that may use tok.<name>:value with the given token rules. need is text every
// chosen row must hold (from tokens that all rows must have), for RowQuery.Need.
func ParseQueryTokens(src string, toks TokenSet) (func(*Row) bool, [][]byte, error) {
	m, need, err := parseQuery(src, toks)
	return m, need, err
}

func parseQuery(src string, toks TokenSet) (func(*Row) bool, [][]byte, error) {
	if strings.TrimSpace(src) == "" {
		return nil, nil, nil
	}
	if len(src) > 4000 {
		return nil, nil, &QueryError{1, "조회문이 너무 깁니다"}
	}
	lexed, err := qlex(src)
	if err != nil {
		return nil, nil, err
	}
	p := &qparser{toks: lexed, tokens: toks}
	c, err := p.or()
	if err != nil {
		return nil, nil, err
	}
	if t := p.peek(); t.kind != 'e' {
		return nil, nil, &QueryError{t.at, "여기서 조회문이 끝나야 합니다: " + t.text}
	}
	env := &rowEnv{}
	return func(r *Row) bool { env.set(r); return c(env) }, p.need, nil
}

func (p *qparser) or() (cond, error) {
	at := len(p.need)
	a, err := p.and()
	if err == nil && p.is('w', "or") {
		defer func() { p.need = p.need[:at] }() // one side is enough: none of the text is needed
	}
	for err == nil && p.is('w', "or") {
		p.next()
		var b cond
		if b, err = p.and(); err == nil {
			x, y := a, b
			a = func(e *rowEnv) bool { return x(e) || y(e) }
		}
	}
	return a, err
}

func (p *qparser) and() (cond, error) {
	a, err := p.not()
	for err == nil {
		if p.is('w', "and") {
			p.next()
		} else if t := p.peek(); t.kind == 'e' || t.text == ")" || p.is('w', "or") {
			break
		}
		var b cond
		if b, err = p.not(); err == nil {
			x, y := a, b
			a = func(e *rowEnv) bool { return x(e) && y(e) }
		}
	}
	return a, err
}

func (p *qparser) not() (cond, error) {
	if p.is('w', "not") {
		p.next()
		at := len(p.need)
		c, err := p.not()
		p.need = p.need[:at]
		if err != nil {
			return nil, err
		}
		return func(e *rowEnv) bool { return !c(e) }, nil
	}
	return p.primary()
}

func (p *qparser) primary() (cond, error) {
	t := p.next()
	switch {
	case t.kind == 'o' && t.text == "(":
		c, err := p.or()
		if err != nil {
			return nil, err
		}
		if !p.is('o', ")") {
			return nil, &QueryError{p.peek().at, "괄호가 닫히지 않았습니다"}
		}
		p.next()
		return c, nil
	case (t.kind == 's' || t.kind == 'w') && !p.is('o', ":") && !isCmp(p.peek()):
		if t.kind == 'w' && (strings.EqualFold(t.text, "and") || strings.EqualFold(t.text, "or")) {
			return nil, &QueryError{t.at, t.text + " 앞에 조건이 있어야 합니다"}
		}
		needle := Lower(t.text)
		return func(e *rowEnv) bool { return e.hasText(needle) }, nil
	case t.kind == 'w' || t.kind == 's':
		field := t.text
		if t.kind == 'w' && strings.EqualFold(field, "has") && p.is('o', ":") {
			p.next()
			f := p.next()
			if f.kind != 'w' && f.kind != 's' {
				return nil, &QueryError{f.at, "has: 다음에 칸 이름을 씁니다"}
			}
			name := f.text
			return func(e *rowEnv) bool { v, ok := e.get(name); return ok && v != nil }, nil
		}
		if name, ok := strings.CutPrefix(field, "tok."); ok && t.kind == 'w' && (p.is('o', ":") || p.is('o', "=")) {
			p.next()
			return p.tokenMatch(name)
		}
		op := p.next()
		if op.text == ":" {
			return p.match(field)
		}
		v := p.next()
		if v.kind != 'w' && v.kind != 's' {
			return nil, &QueryError{v.at, op.text + " 다음에 값을 씁니다"}
		}
		return compare(field, op.text, v), nil
	}
	if t.kind == 'e' {
		return nil, &QueryError{t.at, "조건이 더 있어야 합니다"}
	}
	return nil, &QueryError{t.at, "여기에 올 수 없습니다: " + t.text}
}

// tokenMatch is what comes after tok.<name>: or tok.<name>=: a value, value*, or (a or b).
func (p *qparser) tokenMatch(name string) (cond, error) {
	one := func() (cond, []byte, error) {
		v := p.next()
		if v.kind != 'w' && v.kind != 's' {
			return nil, nil, &QueryError{v.at, "tok." + name + " 다음에 값을 씁니다"}
		}
		return tokenCond(p.tokens, name, v)
	}
	if !p.is('o', "(") {
		c, need, err := one()
		if err == nil && need != nil {
			p.need = append(p.need, need)
		}
		return c, err
	}
	p.next()
	var cs []cond
	for {
		c, _, err := one()
		if err != nil {
			return nil, err
		}
		cs = append(cs, c)
		if p.is('o', ")") {
			p.next()
			break
		}
		if !p.is('w', "or") {
			return nil, &QueryError{p.peek().at, "값 사이에는 or 를 씁니다"}
		}
		p.next()
	}
	return func(e *rowEnv) bool {
		for _, c := range cs {
			if c(e) {
				return true
			}
		}
		return false
	}, nil
}

func isCmp(t qtok) bool {
	return t.kind == 'o' && (t.text == "<" || t.text == "<=" || t.text == ">" || t.text == ">=" || t.text == "=" || t.text == "!=")
}

// match is what comes after "field:": a value, a value with *, (a or b), or [a to b].
func (p *qparser) match(field string) (cond, error) {
	switch t := p.peek(); {
	case t.kind == 'o' && t.text == "(":
		p.next()
		var cs []cond
		for {
			v := p.next()
			if v.kind != 'w' && v.kind != 's' {
				return nil, &QueryError{v.at, "괄호 안에 값을 씁니다"}
			}
			cs = append(cs, equal(field, v))
			if p.is('o', ")") {
				p.next()
				break
			}
			if !p.is('w', "or") {
				return nil, &QueryError{p.peek().at, "값 사이에는 or 를 씁니다"}
			}
			p.next()
		}
		return func(e *rowEnv) bool {
			for _, c := range cs {
				if c(e) {
					return true
				}
			}
			return false
		}, nil
	case t.kind == 'o' && t.text == "[":
		p.next()
		a := p.next()
		if !p.is('w', "to") {
			return nil, &QueryError{p.peek().at, "[처음 to 끝] 으로 씁니다"}
		}
		p.next()
		b := p.next()
		if !p.is('o', "]") {
			return nil, &QueryError{p.peek().at, "] 가 있어야 합니다"}
		}
		p.next()
		lo, hi := compare(field, ">=", a), compare(field, "<=", b)
		if a.text == "*" {
			lo = func(*rowEnv) bool { return true }
		}
		if b.text == "*" {
			hi = func(*rowEnv) bool { return true }
		}
		return func(e *rowEnv) bool { return lo(e) && hi(e) }, nil
	case t.kind == 'w' || t.kind == 's':
		p.next()
		return equal(field, t), nil
	default:
		return nil, &QueryError{t.at, field + ": 다음에 값을 씁니다"}
	}
}

func equal(field string, v qtok) cond {
	if v.kind == 'w' && strings.HasSuffix(v.text, "*") && len(v.text) > 1 {
		pre := strings.ToLower(strings.TrimSuffix(v.text, "*"))
		return func(e *rowEnv) bool {
			x, ok := e.get(field)
			s, isText := x.(string)
			return ok && isText && strings.HasPrefix(strings.ToLower(s), pre)
		}
	}
	return compare(field, "=", v)
}

func compare(field, op string, v qtok) cond {
	num, err := strconv.ParseFloat(v.text, 64)
	// A numeric value compares numerically whether it is bare (size:100) or quoted (size:"100");
	// requiring an unquoted token here made a quoted number match nothing on a numeric column and
	// match everything under !=. (A non-numeric quoted value such as a version string still parses
	// as err != nil and falls to the string comparison below, as before.)
	isNum := err == nil
	low := strings.ToLower(v.text)
	b, isBool := map[string]bool{"true": true, "false": false}[low]
	return func(e *rowEnv) bool {
		x, ok := e.get(field)
		if !ok || x == nil { // a row without the value matches no comparison; "not a:b" takes it
			return false
		}
		var c int // x compared with v
		switch y := x.(type) {
		case float64:
			if !isNum {
				return op == "!="
			}
			c = cmpF(y, num)
		case bool:
			if !isBool {
				return op == "!="
			}
			if y == b {
				c = 0
			} else if !y {
				c = -1
			} else {
				c = 1
			}
		case string:
			c = strings.Compare(strings.ToLower(y), low)
			if isNum { // a number kept as text ("23.5")
				if f, err := strconv.ParseFloat(strings.TrimSpace(y), 64); err == nil {
					c = cmpF(f, num)
				}
			}
		default:
			return false
		}
		switch op {
		case "=":
			return c == 0
		case "!=":
			return c != 0
		case "<":
			return c < 0
		case "<=":
			return c <= 0
		case ">":
			return c > 0
		}
		return c >= 0
	}
}

func cmpF(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// rowEnv gives a row's values by name; the fields' JSON is read once per row and only when needed.
type rowEnv struct {
	r      *Row
	fields map[string]any
	read   bool
}

func (e *rowEnv) set(r *Row) { e.r, e.fields, e.read = r, nil, false }

// member finds a.b inside a, or a key that has the dot in its own name ("line no.").
func member(m map[string]any, name string) (any, bool) {
	if x, ok := m[name]; ok {
		return x, true
	}
	for i := 0; i < len(name); i++ {
		if name[i] != '.' {
			continue
		}
		if in, ok := m[name[:i]].(map[string]any); ok {
			if x, ok := member(in, name[i+1:]); ok {
				return x, true
			}
		}
	}
	return nil, false
}

// get: float64, string, bool or nil (a value that is there but empty); ok false when the row has no such field.
func (e *rowEnv) get(name string) (any, bool) {
	r := e.r
	switch name {
	case "name":
		return r.Name, true
	case "proto":
		return r.Proto, true
	case "state":
		return r.State, true
	case "table":
		return r.Table, true
	case "dir":
		return float64(r.Dir), true
	case "conn":
		return float64(r.Conn), true
	case "size":
		return float64(r.Size), true
	case "t":
		return float64(r.T), true
	}
	for i := range r.Vals {
		if v := &r.Vals[i]; v.Name == name {
			return valAny(v), true
		}
	}
	if !e.read {
		e.read = true
		_ = json.Unmarshal(r.Fields, &e.fields)
	}
	x, ok := member(e.fields, name)
	if !ok {
		return nil, false
	}
	switch y := x.(type) {
	case float64, string, bool, nil:
		return y, true
	}
	b, _ := json.Marshal(x)
	return string(b), true
}

func valAny(v *Val) any {
	if v.Null {
		return nil
	}
	switch v.Type {
	case 'i', 't':
		return float64(v.I)
	case 'f':
		if math.IsNaN(v.F) {
			return nil
		}
		return v.F
	case 'b':
		return v.I != 0
	}
	return v.S
}

func (e *rowEnv) hasText(needle []byte) bool {
	return ContainsFold(e.r.Fields, needle) || ContainsFold([]byte(e.r.Name), needle)
}

// Value is a row's value by name for counting: number (ok), text, or missing.
func (e *rowEnv) number(name string) (float64, bool) {
	x, ok := e.get(name)
	if !ok {
		return 0, false
	}
	switch y := x.(type) {
	case float64:
		return y, true
	case bool:
		if y {
			return 1, true
		}
		return 0, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(y), 64)
		return f, err == nil
	}
	return 0, false
}

var errLimit = errors.New("too many")
