package dsl

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"auscultix-idx/pkg/segment"
	"auscultix-idx/pkg/tokenizer"
)

var gScalarNames = map[string]bool{
	"COALESCE": true, "IFNULL": true, "NULLIF": true, "IIF": true, "MAX": true, "MIN": true,
	"ABS": true, "ROUND": true, "LENGTH": true, "LOWER": true, "UPPER": true, "TRIM": true,
	"LTRIM": true, "RTRIM": true, "REPLACE": true, "SUBSTR": true, "SUBSTRING": true,
	"INSTR": true, "TYPEOF": true, "PRINTF": true, "FORMAT": true, "HEX": true, "CHAR": true,
	"UNICODE": true, "SIGN": true, "LIKELY": true, "UNLIKELY": true, "QUOTE": true,
	"JULIANDAY": true, "DATE": true, "TIME": true, "DATETIME": true, "STRFTIME": true,
	"UNIXEPOCH": true, "CURRENT_TIMESTAMP": true, "CURRENT_DATE": true, "CURRENT_TIME": true,
}

func knownScalarFunc(name string) bool {
	return gScalarNames[name] || supportedScalarFuncs[name]
}

// gNow is the clock for 'now' (tests replace it).
var gNow = func() time.Time { return time.Now().UTC() }

func callScalar(name string, a []gval, nocase bool, e *genv) (gval, error) {
	arg := func(i int) gval {
		if i < len(a) {
			return a[i]
		}
		return gNullVal
	}
	need := func(n int) error {
		if len(a) < n {
			return fmt.Errorf("wrong number of arguments to function %s()", strings.ToLower(name))
		}
		return nil
	}
	switch name {
	case "COALESCE", "IFNULL":
		for _, v := range a {
			if !v.isNull() {
				return v, nil
			}
		}
		return gNullVal, nil
	case "NULLIF":
		if err := need(2); err != nil {
			return gNullVal, err
		}
		if !a[0].isNull() && !a[1].isNull() && gcompare(a[0], a[1], nocase) == 0 {
			return gNullVal, nil
		}
		return a[0], nil
	case "IIF":
		if err := need(3); err != nil {
			return gNullVal, err
		}
		if b, _ := a[0].truth(); b {
			return a[1], nil
		}
		return a[2], nil
	case "LIKELY", "UNLIKELY":
		return arg(0), nil
	case "MAX", "MIN": // scalar form, two or more arguments: NULL if any is NULL
		if err := need(2); err != nil {
			return gNullVal, err
		}
		best := a[0]
		for _, v := range a {
			if v.isNull() {
				return gNullVal, nil
			}
			c := gcompare(v, best, nocase)
			if (name == "MAX" && c > 0) || (name == "MIN" && c < 0) {
				best = v
			}
		}
		return best, nil
	case "ABS":
		v := arg(0)
		if v.isNull() {
			return v, nil
		}
		n := v.toNum()
		if n.k == gInt {
			if n.i < 0 {
				return gint(-n.i), nil
			}
			return n, nil
		}
		return greal(math.Abs(n.f)), nil
	case "SIGN":
		v := arg(0)
		if v.isNull() {
			return v, nil
		}
		f := v.toNum().float()
		switch {
		case f > 0:
			return gint(1), nil
		case f < 0:
			return gint(-1), nil
		}
		return gint(0), nil
	case "ROUND":
		v := arg(0)
		if v.isNull() {
			return v, nil
		}
		digits := int64(0)
		if len(a) > 1 && !a[1].isNull() {
			digits = a[1].toNum().i
			if a[1].toNum().k == gReal {
				digits = int64(a[1].toNum().f)
			}
		}
		p := math.Pow(10, float64(digits))
		f := v.toNum().float()
		r := math.Round(f*p) / p
		return greal(r), nil
	case "LENGTH":
		v := arg(0)
		switch v.k {
		case gNull:
			return v, nil
		case gText:
			if n, ok := blobLen(v.s); ok {
				return gint(int64(n)), nil
			}
			return gint(int64(utf8.RuneCountInString(v.s))), nil
		}
		return gint(int64(len(v.text()))), nil
	case "LOWER", "UPPER":
		v := arg(0)
		if v.isNull() {
			return v, nil
		}
		if name == "LOWER" {
			return gtext(tokenizer.ASCIILower(v.text())), nil
		}
		return gtext(strings.ToUpper(v.text())), nil
	case "TRIM", "LTRIM", "RTRIM":
		v := arg(0)
		if v.isNull() {
			return v, nil
		}
		cut := " "
		if len(a) > 1 {
			if a[1].isNull() {
				return gNullVal, nil
			}
			cut = a[1].text()
		}
		s := v.text()
		switch name {
		case "TRIM":
			s = strings.Trim(s, cut)
		case "LTRIM":
			s = strings.TrimLeft(s, cut)
		default:
			s = strings.TrimRight(s, cut)
		}
		return gtext(s), nil
	case "REPLACE":
		if err := need(3); err != nil {
			return gNullVal, err
		}
		if a[0].isNull() || a[1].isNull() || a[2].isNull() {
			return gNullVal, nil
		}
		if a[1].text() == "" {
			return gtext(a[0].text()), nil
		}
		return gtext(strings.ReplaceAll(a[0].text(), a[1].text(), a[2].text())), nil
	case "SUBSTR", "SUBSTRING":
		if err := need(2); err != nil {
			return gNullVal, err
		}
		if a[0].isNull() || a[1].isNull() || (len(a) > 2 && a[2].isNull()) {
			return gNullVal, nil
		}
		rs := []rune(a[0].text())
		start := int(a[1].toNum().float())
		n := len(rs) + 1
		if len(a) > 2 {
			n = int(a[2].toNum().float())
		}
		// SQLite: 1-based; 0 behaves as a position before the first character; negative from the end
		if start < 0 {
			start = len(rs) + start + 1
			if start < 1 {
				n += start - 1
				start = 1
			}
		} else if start == 0 {
			start = 1
			n--
		}
		if n < 0 {
			start += n
			n = -n
			if start < 1 {
				n += start - 1
				start = 1
			}
		}
		from := start - 1
		if from >= len(rs) || n <= 0 {
			return gtext(""), nil
		}
		to := from + n
		if to > len(rs) {
			to = len(rs)
		}
		return gtext(string(rs[from:to])), nil
	case "INSTR":
		if err := need(2); err != nil {
			return gNullVal, err
		}
		if a[0].isNull() || a[1].isNull() {
			return gNullVal, nil
		}
		i := strings.Index(a[0].text(), a[1].text())
		if i < 0 {
			return gint(0), nil
		}
		return gint(int64(utf8.RuneCountInString(a[0].text()[:i]) + 1)), nil
	case "TYPEOF":
		switch arg(0).k {
		case gInt:
			return gtext("integer"), nil
		case gReal:
			return gtext("real"), nil
		case gText:
			if _, ok := blobLen(arg(0).s); ok {
				return gtext("blob"), nil
			}
			return gtext("text"), nil
		}
		return gtext("null"), nil
	case "QUOTE":
		v := arg(0)
		switch v.k {
		case gNull:
			return gtext("NULL"), nil
		case gText:
			return gtext("'" + strings.ReplaceAll(v.s, "'", "''") + "'"), nil
		}
		return gtext(v.text()), nil
	case "HEX":
		v := arg(0)
		if v.isNull() {
			return gtext(""), nil
		}
		return gtext(strings.ToUpper(fmt.Sprintf("%x", v.text()))), nil
	case "CHAR":
		var b strings.Builder
		for _, v := range a {
			if !v.isNull() {
				b.WriteRune(rune(v.toNum().float()))
			}
		}
		return gtext(b.String()), nil
	case "UNICODE":
		v := arg(0)
		if v.isNull() || v.text() == "" {
			return gNullVal, nil
		}
		r, _ := utf8.DecodeRuneInString(v.text())
		return gint(int64(r)), nil
	case "PRINTF", "FORMAT":
		return gprintf(a)
	case "CURRENT_TIMESTAMP":
		return gtext(gNow().Format("2006-01-02 15:04:05")), nil
	case "CURRENT_DATE":
		return gtext(gNow().Format("2006-01-02")), nil
	case "CURRENT_TIME":
		return gtext(gNow().Format("15:04:05")), nil
	case "JULIANDAY", "DATE", "TIME", "DATETIME", "UNIXEPOCH":
		var t time.Time
		var ok bool
		if len(a) == 0 {
			t, ok = gNow(), true
		} else {
			t, ok = gTimeFrom(a)
		}
		if !ok {
			return gNullVal, nil
		}
		switch name {
		case "JULIANDAY":
			return greal(julian(t)), nil
		case "DATE":
			return gtext(t.Format("2006-01-02")), nil
		case "TIME":
			return gtext(t.Format("15:04:05")), nil
		case "UNIXEPOCH":
			return gint(t.Unix()), nil
		}
		return gtext(t.Format("2006-01-02 15:04:05")), nil
	case "STRFTIME":
		if err := need(1); err != nil {
			return gNullVal, err
		}
		if a[0].isNull() {
			return gNullVal, nil
		}
		var t time.Time
		var ok bool
		if len(a) == 1 {
			t, ok = gNow(), true
		} else {
			t, ok = gTimeFrom(a[1:])
		}
		if !ok {
			return gNullVal, nil
		}
		return gtext(strftime(a[0].text(), t)), nil
	}
	if supportedScalarFuncs[name] { // engine functions: JSON paths, parse(), analyze()
		args := make([]ScalarExpr, len(a))
		for i, v := range a {
			args[i] = &scalarLit{val: v.text(), isNull: v.isNull(), isNum: v.isNum()}
		}
		s, isNull := (&scalarFunc{name: name, args: args}).Eval(segment.Document{})
		if isNull {
			return gNullVal, nil
		}
		return gtext(s), nil
	}
	return gNullVal, fmt.Errorf("no such function: %s", strings.ToLower(name))
}

// gprintf supports %d %i %s %f %.Nf %x %% and widths, enough for printf()/format().
func gprintf(a []gval) (gval, error) {
	if len(a) == 0 || a[0].isNull() {
		return gNullVal, nil
	}
	f := a[0].text()
	args := a[1:]
	var b strings.Builder
	n := 0
	next := func() gval {
		if n < len(args) {
			n++
			return args[n-1]
		}
		return gNullVal
	}
	for i := 0; i < len(f); i++ {
		if f[i] != '%' {
			b.WriteByte(f[i])
			continue
		}
		j := i + 1
		for j < len(f) && strings.IndexByte("-+ 0#.123456789", f[j]) >= 0 {
			j++
		}
		if j >= len(f) {
			b.WriteString(f[i:])
			break
		}
		spec := f[i+1 : j]
		switch f[j] {
		case '%':
			b.WriteByte('%')
		case 'd', 'i':
			b.WriteString(fmt.Sprintf("%"+spec+"d", int64(next().toNum().float())))
		case 'f', 'e', 'g':
			b.WriteString(fmt.Sprintf("%"+spec+string(f[j]), next().toNum().float()))
		case 'x', 'X':
			b.WriteString(fmt.Sprintf("%"+spec+string(f[j]), int64(next().toNum().float())))
		case 's', 'q', 'Q':
			v := next()
			s := v.text()
			if f[j] != 's' {
				s = strings.ReplaceAll(s, "'", "''")
				if f[j] == 'Q' {
					if v.isNull() {
						s = "NULL"
					} else {
						s = "'" + s + "'"
					}
				}
			}
			b.WriteString(fmt.Sprintf("%"+spec+"s", s))
		default:
			b.WriteString(f[i : j+1])
		}
		i = j
	}
	return gtext(b.String()), nil
}

func julian(t time.Time) float64 {
	return float64(t.UnixNano())/86400e9 + 2440587.5
}

func fromJulian(j float64) time.Time {
	ns := (j - 2440587.5) * 86400e9
	return time.Unix(0, int64(math.Round(ns/1e6))*1e6).UTC()
}

// gTimeFrom reads a time value and applies modifiers (SQLite date and time functions).
func gTimeFrom(a []gval) (time.Time, bool) {
	v := a[0]
	if v.isNull() {
		return time.Time{}, false
	}
	mods := a[1:]
	unixMod := false
	for _, m := range mods {
		if strings.EqualFold(strings.TrimSpace(m.text()), "unixepoch") {
			unixMod = true
		}
	}
	var t time.Time
	switch {
	case v.isNum() && unixMod:
		f := v.float()
		t = time.Unix(0, int64(f*1e9)).UTC()
	case v.isNum():
		t = fromJulian(v.float())
	default:
		s := strings.TrimSpace(v.s)
		if strings.EqualFold(s, "now") {
			t = gNow()
		} else if n, ok := parseNumber(s); ok {
			if unixMod {
				t = time.Unix(0, int64(n.float()*1e9)).UTC()
			} else {
				t = fromJulian(n.float())
			}
		} else {
			var ok bool
			if t, ok = parseTimeText(s); !ok {
				return time.Time{}, false
			}
		}
	}
	for _, m := range mods {
		if m.isNull() {
			return time.Time{}, false
		}
		var ok bool
		if t, ok = applyTimeModifier(t, strings.TrimSpace(m.text())); !ok {
			return time.Time{}, false
		}
	}
	return t, true
}

// parseTimeText reads YYYY-MM-DD[( |T)HH:MM[:SS[.fff]]][Z|(+|-)HH:MM] or HH:MM[:SS].
func parseTimeText(s string) (time.Time, bool) {
	num := func(str string, n int) (int, bool) {
		if len(str) < n {
			return 0, false
		}
		v := 0
		for i := 0; i < n; i++ {
			c := str[i]
			if c < '0' || c > '9' {
				return 0, false
			}
			v = v*10 + int(c-'0')
		}
		return v, true
	}
	y, mo, d := 2000, 1, 1
	rest := s
	if len(s) >= 10 && s[4] == '-' && s[7] == '-' {
		var ok1, ok2, ok3 bool
		y, ok1 = num(s, 4)
		mo, ok2 = num(s[5:], 2)
		d, ok3 = num(s[8:], 2)
		if !ok1 || !ok2 || !ok3 {
			return time.Time{}, false
		}
		rest = s[10:]
		if rest == "" {
			return time.Date(y, time.Month(mo), d, 0, 0, 0, 0, time.UTC), true
		}
		if rest[0] != ' ' && rest[0] != 'T' && rest[0] != 't' {
			return time.Time{}, false
		}
		rest = strings.TrimLeft(rest[1:], " ")
	}
	h, ok1 := num(rest, 2)
	if !ok1 || len(rest) < 5 || rest[2] != ':' {
		return time.Time{}, false
	}
	mi, ok2 := num(rest[3:], 2)
	if !ok2 {
		return time.Time{}, false
	}
	rest = rest[5:]
	sec, nsec := 0, 0
	if len(rest) >= 3 && rest[0] == ':' {
		var ok bool
		if sec, ok = num(rest[1:], 2); !ok {
			return time.Time{}, false
		}
		rest = rest[3:]
		if len(rest) > 0 && rest[0] == '.' {
			j := 1
			frac := ""
			for j < len(rest) && rest[j] >= '0' && rest[j] <= '9' {
				frac += string(rest[j])
				j++
			}
			for len(frac) < 9 {
				frac += "0"
			}
			nsec, _ = strconv.Atoi(frac[:9])
			rest = rest[j:]
		}
	}
	rest = strings.TrimSpace(rest)
	loc := time.UTC
	offset := 0
	switch {
	case rest == "" || rest == "Z" || rest == "z":
	case (rest[0] == '+' || rest[0] == '-') && len(rest) >= 3:
		oh, ok := num(rest[1:], 2)
		if !ok {
			return time.Time{}, false
		}
		om := 0
		r := rest[3:]
		if strings.HasPrefix(r, ":") {
			r = r[1:]
		}
		if len(r) >= 2 {
			om, _ = num(r, 2)
		}
		offset = oh*3600 + om*60
		if rest[0] == '-' {
			offset = -offset
		}
	default:
		return time.Time{}, false
	}
	t := time.Date(y, time.Month(mo), d, h, mi, sec, nsec, loc)
	return t.Add(-time.Duration(offset) * time.Second), true
}

func applyTimeModifier(t time.Time, m string) (time.Time, bool) {
	lm := strings.ToLower(m)
	switch lm {
	case "unixepoch", "utc", "auto", "subsec", "subsecond":
		return t, true
	case "localtime":
		_, off := t.In(time.Local).Zone()
		return t.Add(time.Duration(off) * time.Second), true
	case "start of day":
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC), true
	case "start of month":
		return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC), true
	case "start of year":
		return time.Date(t.Year(), 1, 1, 0, 0, 0, 0, time.UTC), true
	}
	if strings.HasPrefix(lm, "weekday ") {
		n, err := strconv.Atoi(strings.TrimSpace(lm[8:]))
		if err != nil || n < 0 || n > 6 {
			return t, false
		}
		days := (n - int(t.Weekday()) + 7) % 7
		return t.AddDate(0, 0, days), true
	}
	f := strings.Fields(lm)
	if len(f) != 2 {
		return t, false
	}
	n, err := strconv.ParseFloat(f[0], 64)
	if err != nil {
		return t, false
	}
	unit := strings.TrimSuffix(f[1], "s")
	switch unit {
	case "day":
		return t.Add(time.Duration(n * 86400e9)), true
	case "hour":
		return t.Add(time.Duration(n * 3600e9)), true
	case "minute":
		return t.Add(time.Duration(n * 60e9)), true
	case "second":
		return t.Add(time.Duration(n * 1e9)), true
	case "month":
		return t.AddDate(0, int(n), 0), true
	case "year":
		return t.AddDate(int(n), 0, 0), true
	}
	return t, false
}

func strftime(f string, t time.Time) string {
	var b strings.Builder
	for i := 0; i < len(f); i++ {
		if f[i] != '%' || i+1 >= len(f) {
			b.WriteByte(f[i])
			continue
		}
		i++
		switch f[i] {
		case 'Y':
			b.WriteString(fmt.Sprintf("%04d", t.Year()))
		case 'm':
			b.WriteString(fmt.Sprintf("%02d", int(t.Month())))
		case 'd':
			b.WriteString(fmt.Sprintf("%02d", t.Day()))
		case 'H':
			b.WriteString(fmt.Sprintf("%02d", t.Hour()))
		case 'M':
			b.WriteString(fmt.Sprintf("%02d", t.Minute()))
		case 'S':
			b.WriteString(fmt.Sprintf("%02d", t.Second()))
		case 'f':
			b.WriteString(fmt.Sprintf("%02d.%03d", t.Second(), t.Nanosecond()/1e6))
		case 's':
			b.WriteString(strconv.FormatInt(t.Unix(), 10))
		case 'j':
			b.WriteString(fmt.Sprintf("%03d", t.YearDay()))
		case 'J':
			b.WriteString(strconv.FormatFloat(julian(t), 'f', -1, 64))
		case 'w':
			b.WriteString(strconv.Itoa(int(t.Weekday())))
		case 'u':
			w := int(t.Weekday())
			if w == 0 {
				w = 7
			}
			b.WriteString(strconv.Itoa(w))
		case 'W':
			yd := t.YearDay() - 1
			wd := (int(t.Weekday()) + 6) % 7
			b.WriteString(fmt.Sprintf("%02d", (yd+7-wd)/7))
		case '%':
			b.WriteByte('%')
		default:
			b.WriteByte('%')
			b.WriteByte(f[i])
		}
	}
	return b.String()
}
