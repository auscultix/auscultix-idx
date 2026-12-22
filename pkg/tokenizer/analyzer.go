package tokenizer

// Analyzers: the rules that turn a column's value into index terms, chosen per column and
// defined as data (the way Lucene analyzers are): one tokenizer, then filters in order.
//
//	tokenizer  standard   the original rules (words of letters, digits, - _ .; printable runs in binary)
//	           word       runs of letters and digits (any script, e.g. Hangul)
//	           whitespace split on spaces
//	           keyword    the whole value is one term
//	           pattern    pattern='regex': split on it, or with mode='match' each match (group 1 if
//	                      the pattern has a group) is a term
//	           ngram      every run of min..max characters (min, max; default 3)
//	           bytes      every run of min..max bytes of the raw value, for binary data (default 3)
//	filters    lower      lower-case (ASCII only for bytes)
//	           compound   also split terms on - _ . (min 2 characters)
//	           stop       drop words listed in stopwords='a,the,...'
//	           length     drop terms shorter than min_len or longer than max_len
//	           truncate   cut terms to max_len bytes
//
// An ngram or bytes analyzer with the lower filter (or on data without letters) can serve
// substring search (CONTAINS): every term of the needle occurs in a value that contains it.

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Spec is a stored analyzer definition.
type Spec struct {
	Name      string            `json:"name"`
	Tokenizer string            `json:"tokenizer"`
	Filters   []string          `json:"filters,omitempty"`
	Options   map[string]string `json:"options,omitempty"`
}

// Analyzer is a compiled Spec.
type Analyzer struct {
	Spec     Spec
	split    func([]byte) []string
	filters  []func([]string) []string
	lower    bool
	isNgram  bool
	min, max int
}

// Builtin analyzers, usable by name without CREATE ANALYZER.
var Builtin = map[string]Spec{
	"standard":   {Name: "standard", Tokenizer: "standard"},
	"word":       {Name: "word", Tokenizer: "word", Filters: []string{"lower"}},
	"whitespace": {Name: "whitespace", Tokenizer: "whitespace", Filters: []string{"lower"}},
	"keyword":    {Name: "keyword", Tokenizer: "keyword", Filters: []string{"lower"}},
	"trigram":    {Name: "trigram", Tokenizer: "ngram", Filters: []string{"lower"}, Options: map[string]string{"min": "3", "max": "3"}},
	"bigram":     {Name: "bigram", Tokenizer: "ngram", Filters: []string{"lower"}, Options: map[string]string{"min": "2", "max": "2"}},
	"bytes3":     {Name: "bytes3", Tokenizer: "bytes", Filters: []string{"lower"}, Options: map[string]string{"min": "3", "max": "3"}},
	"bytes4":     {Name: "bytes4", Tokenizer: "bytes", Filters: []string{"lower"}, Options: map[string]string{"min": "4", "max": "4"}},
}

func atoiOpt(o map[string]string, k string, def int) (int, error) {
	v, ok := o[k]
	if !ok || v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be a number", k)
	}
	return n, nil
}

// Compile checks and compiles an analyzer definition.
func Compile(s Spec) (*Analyzer, error) {
	a := &Analyzer{Spec: s}
	o := s.Options
	switch s.Tokenizer {
	case "standard":
		a.split = func(b []byte) []string {
			if utf8.Valid(b) {
				return extractTextTokens(string(b))
			}
			var out []string
			for _, p := range extractPrintable(b, 4) {
				out = append(out, extractTextTokens(p)...)
			}
			return out
		}
	case "word":
		a.split = func(b []byte) []string {
			return strings.FieldsFunc(string(b), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
		}
	case "whitespace":
		a.split = func(b []byte) []string { return strings.Fields(string(b)) }
	case "keyword":
		a.split = func(b []byte) []string {
			if len(b) == 0 {
				return nil
			}
			return []string{string(b)}
		}
	case "pattern":
		re, err := regexp.Compile(o["pattern"])
		if err != nil || o["pattern"] == "" {
			return nil, fmt.Errorf("pattern tokenizer needs a valid pattern='...'")
		}
		if o["mode"] == "match" {
			grp := 0
			if re.NumSubexp() > 0 {
				grp = 1
			}
			a.split = func(b []byte) []string {
				var out []string
				for _, m := range re.FindAllSubmatch(b, -1) {
					if len(m[grp]) > 0 {
						out = append(out, string(m[grp]))
					}
				}
				return out
			}
		} else {
			a.split = func(b []byte) []string {
				var out []string
				for _, p := range re.Split(string(b), -1) {
					if p != "" {
						out = append(out, p)
					}
				}
				return out
			}
		}
	case "ngram", "bytes":
		var err error
		if a.min, err = atoiOpt(o, "min", 3); err != nil {
			return nil, err
		}
		if a.max, err = atoiOpt(o, "max", a.min); err != nil {
			return nil, err
		}
		if a.min < 1 || a.max < a.min || a.max > 16 {
			return nil, fmt.Errorf("ngram sizes need 1 <= min <= max <= 16")
		}
		a.isNgram = true
		if s.Tokenizer == "bytes" {
			a.split = func(b []byte) []string {
				var out []string
				for n := a.min; n <= a.max; n++ {
					for i := 0; i+n <= len(b); i++ {
						out = append(out, string(b[i:i+n]))
					}
				}
				return out
			}
		} else {
			a.split = func(b []byte) []string {
				rs := []rune(strings.ToValidUTF8(string(b), "�"))
				var out []string
				for n := a.min; n <= a.max; n++ {
					for i := 0; i+n <= len(rs); i++ {
						out = append(out, string(rs[i:i+n]))
					}
				}
				return out
			}
		}
	default:
		return nil, fmt.Errorf("unknown tokenizer %q (want standard, word, whitespace, keyword, pattern, ngram or bytes)", s.Tokenizer)
	}
	for _, f := range s.Filters {
		switch f {
		case "lower":
			a.lower = true
			if s.Tokenizer == "bytes" {
				a.filters = append(a.filters, func(ts []string) []string {
					for i, t := range ts {
						ts[i] = ASCIILower(t)
					}
					return ts
				})
			} else {
				a.filters = append(a.filters, func(ts []string) []string {
					for i, t := range ts {
						ts[i] = strings.ToLower(t)
					}
					return ts
				})
			}
		case "compound":
			a.filters = append(a.filters, func(ts []string) []string {
				out := ts
				for _, t := range ts {
					if strings.ContainsAny(t, "-_.") {
						for _, p := range strings.FieldsFunc(t, func(r rune) bool { return r == '-' || r == '_' || r == '.' }) {
							if len(p) >= 2 {
								out = append(out, p)
							}
						}
					}
				}
				return out
			})
		case "stop":
			stop := map[string]bool{}
			for _, w := range strings.Split(o["stopwords"], ",") {
				if w = strings.TrimSpace(w); w != "" {
					stop[w] = true
					stop[strings.ToLower(w)] = true
				}
			}
			if len(stop) == 0 {
				return nil, fmt.Errorf("stop filter needs stopwords='a,b,...'")
			}
			a.filters = append(a.filters, func(ts []string) []string {
				out := ts[:0]
				for _, t := range ts {
					if !stop[t] {
						out = append(out, t)
					}
				}
				return out
			})
		case "length":
			lo, err := atoiOpt(o, "min_len", 1)
			if err != nil {
				return nil, err
			}
			hi, err := atoiOpt(o, "max_len", 256)
			if err != nil {
				return nil, err
			}
			a.filters = append(a.filters, func(ts []string) []string {
				out := ts[:0]
				for _, t := range ts {
					if n := utf8.RuneCountInString(t); n >= lo && n <= hi {
						out = append(out, t)
					}
				}
				return out
			})
		case "truncate":
			hi, err := atoiOpt(o, "max_len", 64)
			if err != nil || hi < 1 {
				return nil, fmt.Errorf("truncate needs max_len >= 1")
			}
			a.filters = append(a.filters, func(ts []string) []string {
				for i, t := range ts {
					if len(t) > hi {
						cut := hi
						for cut > 0 && !utf8.RuneStart(t[cut]) {
							cut--
						}
						ts[i] = t[:cut]
					}
				}
				return ts
			})
		default:
			return nil, fmt.Errorf("unknown filter %q (want lower, compound, stop, length or truncate)", f)
		}
	}
	return a, nil
}

// ASCIILower lowers A-Z only, leaving every other byte as it is (SQLite NOCASE and LOWER on ASCII).
// It returns s itself when there is nothing to change.
func ASCIILower(s string) string {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'A' && c <= 'Z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] >= 'A' && b[j] <= 'Z' {
					b[j] += 32
				}
			}
			return string(b)
		}
	}
	return s
}

// Terms returns the terms of a value, in order, with repeats.
func (a *Analyzer) Terms(v []byte) []string {
	ts := a.split(v)
	for _, f := range a.filters {
		ts = f(ts)
	}
	return ts
}

// SubstringTerms returns terms that every value containing needle has, so they can narrow a
// substring search (CONTAINS); ok is false when this analyzer cannot do that soundly: it is not
// an n-gram analyzer, a filter other than lower changes terms, the search ignores case but the
// terms do not, a case-insensitive byte search has non-ASCII letters, or the needle is shorter
// than the smallest n-gram. The longest n-grams are used: they are the most selective.
func (a *Analyzer) SubstringTerms(needle []byte, caseInsensitive bool) ([]string, bool) {
	if !a.isNgram {
		return nil, false
	}
	for _, f := range a.Spec.Filters {
		if f != "lower" {
			return nil, false
		}
	}
	if caseInsensitive && !a.lower {
		return nil, false
	}
	isBytes := a.Spec.Tokenizer == "bytes"
	if !isBytes && !utf8.Valid(needle) {
		return nil, false // character n-grams of text: binary needles scan
	}
	b := needle
	if a.lower {
		if isBytes {
			for _, c := range needle {
				if c >= utf8.RuneSelf && caseInsensitive && utf8.Valid(needle) {
					return nil, false // text: Unicode case folding is not byte-wise
				}
			}
			b = []byte(ASCIILower(string(needle)))
		} else {
			b = []byte(strings.ToLower(string(needle)))
		}
	}
	var units []string
	if isBytes {
		for i := range b {
			units = append(units, string(b[i:i+1]))
		}
	} else {
		for _, r := range string(b) {
			units = append(units, string(r))
		}
	}
	if len(units) < a.min {
		return nil, false
	}
	n := a.max
	if len(units) < n {
		n = len(units)
	}
	seen := map[string]bool{}
	var out []string
	for i := 0; i+n <= len(units); i++ {
		if t := strings.Join(units[i:i+n], ""); !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out, true
}

// Config says how a table's rows become index terms: which columns, and with which analyzer.
// Columns with their own analyzer get only column-scoped terms ("col:term"); the others keep
// the standard rules (plain and column-scoped terms).
type Config struct {
	Sel    Selection
	PerCol map[string]*Analyzer
}

// NewConfig compiles the full-text selection and per-column analyzers.
func NewConfig(fulltext string, analyzers map[string]Spec) (Config, error) {
	c := Config{Sel: Select(fulltext)}
	for col, sp := range analyzers {
		a, err := Compile(sp)
		if err != nil {
			return c, fmt.Errorf("analyzer for %s: %w", col, err)
		}
		if c.PerCol == nil {
			c.PerCol = map[string]*Analyzer{}
		}
		c.PerCol[strings.ToLower(col)] = a
	}
	return c, nil
}

// Has reports whether a column is in the full-text index (by selection or by an analyzer).
func (c Config) Has(col string) bool {
	if _, ok := c.PerCol[strings.ToLower(col)]; ok {
		return true
	}
	return c.Sel.Has(col)
}

// Tokenize returns term -> frequency for a row.
func (c Config) Tokenize(payload []byte, fields map[string]string) map[string]uint32 {
	if len(c.PerCol) == 0 {
		return TokenizeSelected(payload, fields, c.Sel)
	}
	rest := map[string]string{}
	for k, v := range fields {
		if _, ok := c.PerCol[strings.ToLower(k)]; !ok {
			rest[k] = v
		}
	}
	restPayload := payload
	if _, ok := c.PerCol["payload"]; ok {
		restPayload = nil
	}
	freqs := TokenizeSelected(restPayload, rest, c.Sel)
	if freqs == nil {
		freqs = map[string]uint32{}
	}
	for col, a := range c.PerCol {
		var v []byte
		if col == "payload" {
			v = payload
		} else {
			s, ok := fields[col]
			if !ok {
				for k, x := range fields {
					if strings.EqualFold(k, col) {
						s, ok = x, true
					}
				}
			}
			if !ok {
				continue
			}
			v = []byte(s)
		}
		for _, t := range a.Terms(v) {
			if t != "" && len(t) <= 0xffff-len(col)-1 {
				freqs[col+":"+t]++
			}
		}
	}
	return freqs
}
