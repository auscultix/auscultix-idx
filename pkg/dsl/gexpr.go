package dsl

// General SQL expressions (the "general path").
//
// The fast parser in ast.go reads a subset of SQL into statements the planner can drive
// through indexes. Statements outside that subset - expressions anywhere, aggregates over
// expressions, CASE inside aggregates, correlated subqueries, row values, INSERT ... SELECT,
// ON CONFLICT ... SET n = n + excluded.n, sqlite_master - are read here into a full
// expression tree and run by the executor in gexec.go. Values follow SQLite: NULL, integer,
// real and text, with column affinity from the declared type.

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

type gkind byte

const (
	gNull gkind = iota
	gInt
	gReal
	gText
)

type gval struct {
	k gkind
	i int64
	f float64
	s string
}

var gNullVal = gval{}

func gint(i int64) gval    { return gval{k: gInt, i: i} }
func greal(f float64) gval { return gval{k: gReal, f: f} }
func gtext(s string) gval  { return gval{k: gText, s: s} }
func gbool(b bool) gval {
	if b {
		return gint(1)
	}
	return gint(0)
}

func (v gval) isNull() bool { return v.k == gNull }
func (v gval) isNum() bool  { return v.k == gInt || v.k == gReal }

// formatNum writes a number the way a bound parameter should read: whole numbers without a
// fraction or exponent.
func formatNum(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e18 {
		return strconv.FormatInt(int64(f), 10)
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

// formatReal writes a REAL the way SQLite prints it (2.0, 0.3, 1.0e+21).
func formatReal(f float64) string {
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return strconv.FormatFloat(f, 'g', -1, 64)
	}
	if f == math.Trunc(f) && math.Abs(f) < 1e15 {
		return strconv.FormatFloat(f, 'f', 1, 64)
	}
	return strconv.FormatFloat(f, 'g', 15, 64)
}

// text is the value as SQLite would show it as text.
func (v gval) text() string {
	switch v.k {
	case gInt:
		return strconv.FormatInt(v.i, 10)
	case gReal:
		return formatReal(v.f)
	case gText:
		return v.s
	}
	return ""
}

func (v gval) float() float64 {
	switch v.k {
	case gInt:
		return float64(v.i)
	case gReal:
		return v.f
	case gText:
		n := numPrefix(v.s)
		return n.float()
	}
	return 0
}

// out is the value for a result row.
func (v gval) out() any {
	switch v.k {
	case gInt:
		return v.i
	case gReal:
		return v.f
	case gText:
		return v.s
	}
	return nil
}

// parseNumber reads s as a whole SQL number (integer or real), or ok=false.
func parseNumber(s string) (gval, bool) {
	t := strings.TrimSpace(s)
	if t == "" {
		return gNullVal, false
	}
	if i, err := strconv.ParseInt(t, 10, 64); err == nil {
		return gint(i), true
	}
	c := t[0]
	if !(c >= '0' && c <= '9') && c != '-' && c != '+' && c != '.' {
		return gNullVal, false
	}
	if f, err := strconv.ParseFloat(t, 64); err == nil && !math.IsInf(f, 0) && !math.IsNaN(f) {
		return greal(f), true
	}
	return gNullVal, false
}

// numPrefix converts text to a number the way SQLite does in arithmetic: the longest numeric
// prefix, or 0.
func numPrefix(s string) gval {
	t := strings.TrimLeft(s, " \t\n\r")
	end := 0
	seenDigit, seenDot, seenExp := false, false, false
	for end < len(t) {
		c := t[end]
		switch {
		case c >= '0' && c <= '9':
			seenDigit = true
		case (c == '-' || c == '+') && (end == 0 || t[end-1] == 'e' || t[end-1] == 'E'):
		case c == '.' && !seenDot && !seenExp:
			seenDot = true
		case (c == 'e' || c == 'E') && seenDigit && !seenExp:
			seenExp = true
		default:
			goto done
		}
		end++
	}
done:
	for end > 0 {
		if v, ok := parseNumber(t[:end]); ok {
			return v
		}
		end--
	}
	return gint(0)
}

// toNum is v as a number for arithmetic (NULL stays NULL).
func (v gval) toNum() gval {
	if v.k == gText {
		return numPrefix(v.s)
	}
	return v
}

// Column affinity from a declared type (SQLite rules).
const (
	affInt  byte = 'i'
	affReal byte = 'r'
	affNum  byte = 'n'
	affText byte = 't'
	affBlob byte = 'b'
)

func affinityOf(typ string) byte {
	t := strings.ToUpper(typ)
	switch {
	case strings.Contains(t, "INT"):
		return affInt
	case strings.Contains(t, "CHAR"), strings.Contains(t, "CLOB"), strings.Contains(t, "TEXT"), t == "STRING", t == "JSON":
		return affText
	case strings.Contains(t, "BLOB"):
		return affBlob
	case strings.Contains(t, "REAL"), strings.Contains(t, "FLOA"), strings.Contains(t, "DOUB"):
		return affReal
	case t == "":
		return affNum // untyped: the engine keeps text, so guess numbers back
	}
	return affNum
}

// fromStored reads a stored field (always text in this engine) with a column affinity.
func fromStored(s string, aff byte) gval {
	switch aff {
	case affText, affBlob:
		return gtext(s)
	case affInt, affNum:
		if n, ok := parseNumber(s); ok {
			if n.k == gReal && n.f == math.Trunc(n.f) && math.Abs(n.f) < 9e18 {
				return gint(int64(n.f))
			}
			return n
		}
		return gtext(s)
	case affReal:
		if n, ok := parseNumber(s); ok {
			return greal(n.float())
		}
		return gtext(s)
	}
	return gtext(s)
}

// storeText is v written into a column with affinity aff (null=true for NULL).
func storeText(v gval, aff byte) (string, bool) {
	switch v.k {
	case gNull:
		return "", true
	case gReal:
		if (aff == affInt || aff == affNum) && v.f == math.Trunc(v.f) && math.Abs(v.f) < 9e18 {
			return strconv.FormatInt(int64(v.f), 10), false
		}
	case gText:
		if aff == affInt || aff == affNum || aff == affReal {
			if n, ok := parseNumber(v.s); ok {
				if aff == affReal {
					return formatReal(n.float()), false
				}
				return storeText(n, aff)
			}
		}
	case gInt:
		if aff == affReal {
			return formatReal(float64(v.i)), false
		}
	}
	return v.text(), false
}

// gcompare orders two non-NULL values: numbers before text, text by bytes (or folded).
// A number compared with text that reads as a number compares as numbers.
func gcompare(a, b gval, nocase bool) int {
	if a.isNum() && b.k == gText {
		if n, ok := parseNumber(b.s); ok {
			b = n
		}
	} else if b.isNum() && a.k == gText {
		if n, ok := parseNumber(a.s); ok {
			a = n
		}
	}
	if a.isNum() && b.isNum() {
		if a.k == gInt && b.k == gInt {
			switch {
			case a.i < b.i:
				return -1
			case a.i > b.i:
				return 1
			}
			return 0
		}
		af, bf := a.float(), b.float()
		switch {
		case af < bf:
			return -1
		case af > bf:
			return 1
		}
		return 0
	}
	if a.isNum() {
		return -1
	}
	if b.isNum() {
		return 1
	}
	as, bs := a.s, b.s
	if nocase {
		as, bs = asciiLower(as), asciiLower(bs)
	}
	return strings.Compare(as, bs)
}

// gorder orders values for ORDER BY and GROUP BY: NULL first.
func gorder(a, b gval, nocase bool) int {
	switch {
	case a.isNull() && b.isNull():
		return 0
	case a.isNull():
		return -1
	case b.isNull():
		return 1
	}
	return gcompare(a, b, nocase)
}

func asciiLower(s string) string {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'A' && c <= 'Z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] >= 'A' && b[j] <= 'Z' {
					b[j] += 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return s
}

// hashKey is a key under which values that compare equal meet (numbers and numeric text alike).
// Several unequal texts may share a key; callers check the condition again.
func (v gval) hashKey() string {
	switch v.k {
	case gNull:
		return "\x00"
	case gInt:
		return "n" + strconv.FormatInt(v.i, 10)
	case gReal:
		if v.f == math.Trunc(v.f) && math.Abs(v.f) < 9e18 {
			return "n" + strconv.FormatInt(int64(v.f), 10)
		}
		return "n" + strconv.FormatFloat(v.f, 'g', -1, 64)
	}
	if n, ok := parseNumber(v.s); ok {
		return n.hashKey()
	}
	return "t" + v.s
}

// exactKey identifies a value for DISTINCT and GROUP BY (1 and '1' differ, as in SQLite).
func (v gval) exactKey(nocase bool) string {
	switch v.k {
	case gNull:
		return "\x00"
	case gInt:
		return "n" + strconv.FormatInt(v.i, 10)
	case gReal:
		if v.f == math.Trunc(v.f) && math.Abs(v.f) < 9e18 {
			return "n" + strconv.FormatInt(int64(v.f), 10)
		}
		return "n" + strconv.FormatFloat(v.f, 'g', -1, 64)
	}
	if nocase {
		return "t" + asciiLower(v.s)
	}
	return "t" + v.s
}

// truth is v as a condition: ok=false for NULL.
func (v gval) truth() (val, ok bool) {
	switch v.k {
	case gNull:
		return false, false
	case gInt:
		return v.i != 0, true
	case gReal:
		return v.f != 0, true
	}
	return numPrefix(v.s).float() != 0, true
}

// ---- expression nodes ----

type gExpr interface {
	eval(e *genv) (gval, error)
}

type gLit struct{ v gval }

type gCol struct {
	qual string // table or alias, lower case; "" when not qualified
	name string // lower case
}

type gUnary struct {
	op string // -, +, NOT
	x  gExpr
}

type gBin struct {
	op   string // + - * / % || = != < <= > >= AND OR IS ISNOT
	l, r gExpr
}

type gLike struct {
	x, pat, esc gExpr
	not, glob   bool
}

type gBetween struct {
	x, lo, hi gExpr
	not       bool
}

type gIn struct {
	x    []gExpr // more than one: a row value (a, b) IN (...)
	list []gExpr
	sub  *gSelect
	not  bool
}

type gIsNull struct {
	x   gExpr
	not bool
}

type gExists struct {
	sub *gSelect
	not bool
}

type gSubq struct{ sub *gSelect }

type gWhen struct{ cond, then gExpr }

type gCase struct {
	base  gExpr
	whens []gWhen
	els   gExpr
}

type gCast struct {
	x   gExpr
	typ string
}

type gCollate struct {
	x      gExpr
	nocase bool
}

type gRowVal struct{ xs []gExpr }

type gFunc struct {
	name     string // upper case
	args     []gExpr
	star     bool // COUNT(*)
	distinct bool
	agg      bool // an aggregate call (decided at parse time)
	id       int  // index of the aggregate inside its query
}

func (x *gLit) eval(*genv) (gval, error) { return x.v, nil }

func (x *gCol) eval(e *genv) (gval, error) { return e.lookup(x.qual, x.name) }

func (x *gUnary) eval(e *genv) (gval, error) {
	v, err := x.x.eval(e)
	if err != nil || v.isNull() {
		return gNullVal, err
	}
	switch x.op {
	case "NOT":
		b, _ := v.truth()
		return gbool(!b), nil
	case "-":
		n := v.toNum()
		if n.k == gInt {
			return gint(-n.i), nil
		}
		return greal(-n.f), nil
	}
	return v.toNum(), nil
}

func nocaseOf(x gExpr) bool {
	c, ok := x.(*gCollate)
	return ok && c.nocase
}

func (x *gBin) eval(e *genv) (gval, error) {
	switch x.op {
	case "AND":
		l, err := x.l.eval(e)
		if err != nil {
			return gNullVal, err
		}
		lb, lok := l.truth()
		if lok && !lb {
			return gint(0), nil
		}
		r, err := x.r.eval(e)
		if err != nil {
			return gNullVal, err
		}
		rb, rok := r.truth()
		if rok && !rb {
			return gint(0), nil
		}
		if !lok || !rok {
			return gNullVal, nil
		}
		return gint(1), nil
	case "OR":
		l, err := x.l.eval(e)
		if err != nil {
			return gNullVal, err
		}
		lb, lok := l.truth()
		if lok && lb {
			return gint(1), nil
		}
		r, err := x.r.eval(e)
		if err != nil {
			return gNullVal, err
		}
		rb, rok := r.truth()
		if rok && rb {
			return gint(1), nil
		}
		if !lok || !rok {
			return gNullVal, nil
		}
		return gint(0), nil
	}
	l, err := x.l.eval(e)
	if err != nil {
		return gNullVal, err
	}
	r, err := x.r.eval(e)
	if err != nil {
		return gNullVal, err
	}
	nocase := nocaseOf(x.l) || nocaseOf(x.r)
	switch x.op {
	case "IS", "ISNOT":
		var same bool
		switch {
		case l.isNull() || r.isNull():
			same = l.isNull() && r.isNull()
		default:
			same = gcompare(l, r, nocase) == 0
		}
		return gbool(same == (x.op == "IS")), nil
	}
	if l.isNull() || r.isNull() {
		return gNullVal, nil
	}
	switch x.op {
	case "=":
		return gbool(gcompare(l, r, nocase) == 0), nil
	case "!=":
		return gbool(gcompare(l, r, nocase) != 0), nil
	case "<":
		return gbool(gcompare(l, r, nocase) < 0), nil
	case "<=":
		return gbool(gcompare(l, r, nocase) <= 0), nil
	case ">":
		return gbool(gcompare(l, r, nocase) > 0), nil
	case ">=":
		return gbool(gcompare(l, r, nocase) >= 0), nil
	case "||":
		return gtext(l.text() + r.text()), nil
	}
	return arith(x.op, l.toNum(), r.toNum()), nil
}

func arith(op string, a, b gval) gval {
	if a.k == gInt && b.k == gInt {
		x, y := a.i, b.i
		switch op {
		case "+":
			s := x + y
			if (s > x) == (y > 0) {
				return gint(s)
			}
		case "-":
			s := x - y
			if (s < x) == (y > 0) {
				return gint(s)
			}
		case "*":
			if x == 0 || y == 0 {
				return gint(0)
			}
			s := x * y
			if s/y == x && !(x == -1 && y == math.MinInt64) && !(y == -1 && x == math.MinInt64) {
				return gint(s)
			}
		case "/":
			if y == 0 {
				return gNullVal
			}
			if !(x == math.MinInt64 && y == -1) {
				return gint(x / y)
			}
		case "%":
			if y == 0 {
				return gNullVal
			}
			if y == -1 {
				return gint(0)
			}
			return gint(x % y)
		}
	}
	af, bf := a.float(), b.float()
	switch op {
	case "+":
		return greal(af + bf)
	case "-":
		return greal(af - bf)
	case "*":
		return greal(af * bf)
	case "/":
		if bf == 0 {
			return gNullVal
		}
		return greal(af / bf)
	case "%":
		ai, bi := int64(af), int64(bf)
		if bi == 0 {
			return gNullVal
		}
		return greal(float64(ai % bi))
	}
	return gNullVal
}

func (x *gLike) eval(e *genv) (gval, error) {
	v, err := x.x.eval(e)
	if err != nil {
		return gNullVal, err
	}
	p, err := x.pat.eval(e)
	if err != nil {
		return gNullVal, err
	}
	if v.isNull() || p.isNull() {
		return gNullVal, nil
	}
	var esc rune = -1
	if x.esc != nil {
		ev, err := x.esc.eval(e)
		if err != nil {
			return gNullVal, err
		}
		if ev.isNull() {
			return gNullVal, nil
		}
		if r := []rune(ev.text()); len(r) == 1 {
			esc = r[0]
		} else {
			return gNullVal, fmt.Errorf("ESCAPE expression must be a single character")
		}
	}
	var hit bool
	if x.glob {
		hit = globMatch([]rune(v.text()), []rune(p.text()))
	} else {
		hit = likeMatch([]rune(v.text()), []rune(p.text()), esc)
	}
	return gbool(hit != x.not), nil
}

func lowerRune(r rune) rune {
	if r >= 'A' && r <= 'Z' {
		return r + ('a' - 'A')
	}
	return r
}

// likeMatch is SQL LIKE: % any run, _ one character, ASCII case folded, optional escape.
func likeMatch(s, p []rune, esc rune) bool {
	for len(p) > 0 {
		c := p[0]
		switch {
		case c == esc && len(p) > 1:
			if len(s) == 0 || lowerRune(s[0]) != lowerRune(p[1]) {
				return false
			}
			s, p = s[1:], p[2:]
		case c == '%':
			for len(p) > 0 && p[0] == '%' {
				p = p[1:]
			}
			if len(p) == 0 {
				return true
			}
			for i := 0; i <= len(s); i++ {
				if likeMatch(s[i:], p, esc) {
					return true
				}
			}
			return false
		case c == '_':
			if len(s) == 0 {
				return false
			}
			s, p = s[1:], p[1:]
		default:
			if len(s) == 0 || lowerRune(s[0]) != lowerRune(c) {
				return false
			}
			s, p = s[1:], p[1:]
		}
	}
	return len(s) == 0
}

// globMatch is SQL GLOB: * ? [set], case sensitive.
func globMatch(s, p []rune) bool {
	for len(p) > 0 {
		switch p[0] {
		case '*':
			for len(p) > 0 && p[0] == '*' {
				p = p[1:]
			}
			if len(p) == 0 {
				return true
			}
			for i := 0; i <= len(s); i++ {
				if globMatch(s[i:], p) {
					return true
				}
			}
			return false
		case '?':
			if len(s) == 0 {
				return false
			}
			s, p = s[1:], p[1:]
		case '[':
			if len(s) == 0 {
				return false
			}
			end := 1
			for end < len(p) && p[end] != ']' {
				end++
			}
			if end >= len(p) {
				return false
			}
			set, neg := p[1:end], false
			if len(set) > 0 && set[0] == '^' {
				neg, set = true, set[1:]
			}
			hit := false
			for i := 0; i < len(set); i++ {
				if i+2 < len(set) && set[i+1] == '-' {
					if s[0] >= set[i] && s[0] <= set[i+2] {
						hit = true
					}
					i += 2
				} else if set[i] == s[0] {
					hit = true
				}
			}
			if hit == neg {
				return false
			}
			s, p = s[1:], p[end+1:]
		default:
			if len(s) == 0 || s[0] != p[0] {
				return false
			}
			s, p = s[1:], p[1:]
		}
	}
	return len(s) == 0
}

func (x *gBetween) eval(e *genv) (gval, error) {
	v, err := x.x.eval(e)
	if err != nil {
		return gNullVal, err
	}
	lo, err := x.lo.eval(e)
	if err != nil {
		return gNullVal, err
	}
	hi, err := x.hi.eval(e)
	if err != nil {
		return gNullVal, err
	}
	nc := nocaseOf(x.x)
	ge := (&gBin{op: ">="}).cmp(v, lo, nc)
	le := (&gBin{op: "<="}).cmp(v, hi, nc)
	res := and3(ge, le)
	if x.not {
		return not3(res), nil
	}
	return res, nil
}

func (x *gBin) cmp(a, b gval, nocase bool) gval {
	if a.isNull() || b.isNull() {
		return gNullVal
	}
	c := gcompare(a, b, nocase)
	switch x.op {
	case ">=":
		return gbool(c >= 0)
	case "<=":
		return gbool(c <= 0)
	}
	return gbool(c == 0)
}

func and3(a, b gval) gval {
	ab, aok := a.truth()
	bb, bok := b.truth()
	if (aok && !ab) || (bok && !bb) {
		return gint(0)
	}
	if !aok || !bok {
		return gNullVal
	}
	return gint(1)
}

func not3(a gval) gval {
	b, ok := a.truth()
	if !ok {
		return gNullVal
	}
	return gbool(!b)
}

func (x *gIn) eval(e *genv) (gval, error) {
	left := make([]gval, len(x.x))
	for i, ex := range x.x {
		v, err := ex.eval(e)
		if err != nil {
			return gNullVal, err
		}
		left[i] = v
	}
	var res gval
	if x.sub != nil {
		r, err := e.x.inSubquery(x.sub, left, e)
		if err != nil {
			return gNullVal, err
		}
		res = r
	} else {
		if left[0].isNull() {
			return gNullVal, nil
		}
		nc := nocaseOf(x.x[0])
		sawNull := false
		res = gint(0)
		for _, le := range x.list {
			v, err := le.eval(e)
			if err != nil {
				return gNullVal, err
			}
			if v.isNull() {
				sawNull = true
				continue
			}
			if gcompare(left[0], v, nc) == 0 {
				res = gint(1)
				break
			}
		}
		if res.i == 0 && sawNull {
			res = gNullVal
		}
	}
	if x.not {
		return not3(res), nil
	}
	return res, nil
}

func (x *gIsNull) eval(e *genv) (gval, error) {
	v, err := x.x.eval(e)
	if err != nil {
		return gNullVal, err
	}
	return gbool(v.isNull() != x.not), nil
}

func (x *gExists) eval(e *genv) (gval, error) {
	ok, err := e.x.exists(x.sub, e)
	if err != nil {
		return gNullVal, err
	}
	return gbool(ok != x.not), nil
}

func (x *gSubq) eval(e *genv) (gval, error) { return e.x.scalarSubquery(x.sub, e) }

func (x *gCase) eval(e *genv) (gval, error) {
	var base gval
	if x.base != nil {
		v, err := x.base.eval(e)
		if err != nil {
			return gNullVal, err
		}
		base = v
	}
	for _, w := range x.whens {
		c, err := w.cond.eval(e)
		if err != nil {
			return gNullVal, err
		}
		hit := false
		if x.base != nil {
			hit = !base.isNull() && !c.isNull() && gcompare(base, c, false) == 0
		} else {
			hit, _ = c.truth()
		}
		if hit {
			return w.then.eval(e)
		}
	}
	if x.els != nil {
		return x.els.eval(e)
	}
	return gNullVal, nil
}

func (x *gCast) eval(e *genv) (gval, error) {
	v, err := x.x.eval(e)
	if err != nil || v.isNull() {
		return gNullVal, err
	}
	switch affinityOf(x.typ) {
	case affInt:
		n := v.toNum()
		if n.k == gReal {
			return gint(int64(n.f)), nil
		}
		return n, nil
	case affReal:
		return greal(v.toNum().float()), nil
	case affText:
		return gtext(v.text()), nil
	case affBlob:
		return gtext(v.text()), nil
	}
	n := v.toNum()
	if n.k == gReal && n.f == math.Trunc(n.f) && math.Abs(n.f) < 9e18 {
		return gint(int64(n.f)), nil
	}
	return n, nil
}

func (x *gCollate) eval(e *genv) (gval, error) { return x.x.eval(e) }

func (x *gRowVal) eval(*genv) (gval, error) {
	return gNullVal, fmt.Errorf("row value misused")
}

func (x *gFunc) eval(e *genv) (gval, error) {
	if x.agg {
		return e.aggregate(x)
	}
	args := make([]gval, len(x.args))
	for i, a := range x.args {
		v, err := a.eval(e)
		if err != nil {
			return gNullVal, err
		}
		args[i] = v
	}
	nc := false
	for _, a := range x.args {
		if nocaseOf(a) {
			nc = true
		}
	}
	return callScalar(x.name, args, nc, e)
}

// walkExpr calls fn on x and every expression under it, not entering subqueries.
func walkExpr(x gExpr, fn func(gExpr)) {
	if x == nil {
		return
	}
	fn(x)
	switch n := x.(type) {
	case *gUnary:
		walkExpr(n.x, fn)
	case *gBin:
		walkExpr(n.l, fn)
		walkExpr(n.r, fn)
	case *gLike:
		walkExpr(n.x, fn)
		walkExpr(n.pat, fn)
		walkExpr(n.esc, fn)
	case *gBetween:
		walkExpr(n.x, fn)
		walkExpr(n.lo, fn)
		walkExpr(n.hi, fn)
	case *gIn:
		for _, a := range n.x {
			walkExpr(a, fn)
		}
		for _, a := range n.list {
			walkExpr(a, fn)
		}
	case *gIsNull:
		walkExpr(n.x, fn)
	case *gCase:
		walkExpr(n.base, fn)
		for _, w := range n.whens {
			walkExpr(w.cond, fn)
			walkExpr(w.then, fn)
		}
		walkExpr(n.els, fn)
	case *gCast:
		walkExpr(n.x, fn)
	case *gCollate:
		walkExpr(n.x, fn)
	case *gRowVal:
		for _, a := range n.xs {
			walkExpr(a, fn)
		}
	case *gFunc:
		for _, a := range n.args {
			walkExpr(a, fn)
		}
	}
}

// subqueriesOf lists the subqueries directly inside x.
func subqueriesOf(x gExpr) []*gSelect {
	var out []*gSelect
	walkExpr(x, func(n gExpr) {
		switch s := n.(type) {
		case *gIn:
			if s.sub != nil {
				out = append(out, s.sub)
			}
		case *gExists:
			out = append(out, s.sub)
		case *gSubq:
			out = append(out, s.sub)
		}
	})
	return out
}
