package streamstore

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"

	"auscultix-idx/pkg/tokenizer"
)

// Tokens: named rules (tokenizer.Spec) that turn the text of chosen fields into tokens, for searching with
// tok.<name>:value in a query. Tokens are made when a query looks at a row, from the row as it is stored, so a
// rule can change at any time and old rows follow it; nothing extra is written. A rule may be an n-gram (the value
// is then found when all its n-grams are among the field's), words, a pattern (each match, or its first group, is a
// token: a user's regular expression, RE2, so it cannot run away), or the whole value.
//
// A token is a piece of the field's text, so a query that must have a token also tells the reader which text a
// row must hold: the three-byte filters of the parts then skip blocks without it (see RowQuery.Need).

// TokenDef is one rule as the caller gives it.
type TokenDef struct {
	Name     string         `json:"name"`
	Fields   []string       `json:"fields"`
	Analyzer tokenizer.Spec `json:"analyzer"`
}

type tokenRule struct {
	fields []string
	an     *tokenizer.Analyzer
	lower  bool
}

// TokenSet is the compiled rules by name.
type TokenSet map[string]*tokenRule

var tokenName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

const maxTokenDefs, maxPattern = 32, 500

// CompileTokens checks and compiles the rules; nil or empty gives an empty set.
func CompileTokens(defs []TokenDef) (TokenSet, error) {
	if len(defs) > maxTokenDefs {
		return nil, fmt.Errorf("토큰 규칙은 %d개까지입니다", maxTokenDefs)
	}
	out := TokenSet{}
	for _, d := range defs {
		if !tokenName.MatchString(d.Name) {
			return nil, fmt.Errorf("토큰 이름은 영문 소문자로 시작하는 32자 이하의 글자 · 숫자 · _ 입니다: %q", d.Name)
		}
		if out[d.Name] != nil {
			return nil, fmt.Errorf("같은 토큰 이름이 두 번 있습니다: %s", d.Name)
		}
		if len(d.Fields) == 0 || len(d.Fields) > 16 {
			return nil, fmt.Errorf("토큰 %s: 칸을 1 ~ 16개 고르세요", d.Name)
		}
		if len(d.Analyzer.Options["pattern"]) > maxPattern {
			return nil, fmt.Errorf("토큰 %s: 정규식은 %d자까지입니다", d.Name, maxPattern)
		}
		an, err := tokenizer.Compile(d.Analyzer)
		if err != nil {
			return nil, fmt.Errorf("토큰 %s: %v", d.Name, err)
		}
		lower := false
		for _, f := range d.Analyzer.Filters {
			lower = lower || f == "lower"
		}
		out[d.Name] = &tokenRule{fields: d.Fields, an: an, lower: lower}
	}
	return out, nil
}

// Of gives the tokens a row has under the rule, without repeats, in order. Only text values give tokens.
func (t TokenSet) Of(name string, r *Row) []string {
	rule := t[name]
	if rule == nil {
		return nil
	}
	e := &rowEnv{}
	e.set(r)
	return rule.of(e)
}

func (rule *tokenRule) of(e *rowEnv) []string {
	seen, out := map[string]bool{}, []string(nil)
	for _, f := range rule.fields {
		v, ok := e.get(f)
		s, isText := v.(string)
		if !ok || !isText || s == "" {
			continue
		}
		for _, tok := range rule.an.Terms([]byte(s)) {
			if !seen[tok] {
				seen[tok] = true
				out = append(out, tok)
			}
		}
	}
	return out
}

// Preview gives each rule's tokens of a text, for showing what a rule makes before it is used.
func (t TokenSet) Preview(text string) map[string][]string {
	out := map[string][]string{}
	for name, rule := range t {
		seen := map[string]bool{}
		list := []string{}
		for _, tok := range rule.an.Terms([]byte(text)) {
			if !seen[tok] {
				seen[tok] = true
				list = append(list, tok)
			}
		}
		out[name] = list
	}
	return out
}

// want turns a searched value into what a row's tokens must hold: for an n-gram rule all n-grams of the value,
// else the value itself (in lower case when the rule lowers).
func (rule *tokenRule) want(v string) []string {
	if terms, ok := rule.an.SubstringTerms([]byte(v), rule.lower); ok {
		return terms
	}
	if rule.lower {
		v = strings.ToLower(v)
	}
	return []string{v}
}

// tokenCond is tok.<name>:value (prefix with value*); need is text the row must hold, when it can be told.
func tokenCond(t TokenSet, name string, v qtok) (cond, []byte, error) {
	rule := t[name]
	if rule == nil {
		return nil, nil, &QueryError{v.at, "없는 토큰입니다: tok." + name}
	}
	prefix := v.kind == 'w' && strings.HasSuffix(v.text, "*") && len(v.text) > 1
	val := strings.TrimSuffix(v.text, "*")
	if !prefix {
		val = v.text
	}
	var need []byte
	if plainText(val) {
		need = Lower(val)
	}
	// A row without the text cannot have the token: look for it first (fast), make tokens only for rows that have it.
	holds := func(e *rowEnv) bool { return need == nil || e.hasText(need) }
	if prefix {
		pre := val
		if rule.lower {
			pre = strings.ToLower(pre)
		}
		return func(e *rowEnv) bool {
			if !holds(e) {
				return false
			}
			for _, tok := range rule.of(e) {
				if strings.HasPrefix(tok, pre) {
					return true
				}
			}
			return false
		}, need, nil
	}
	want := rule.want(val)
	return func(e *rowEnv) bool {
		if !holds(e) {
			return false
		}
		have := map[string]bool{}
		for _, tok := range rule.of(e) {
			have[tok] = true
		}
		for _, w := range want {
			if !have[w] {
				return false
			}
		}
		return len(want) > 0
	}, need, nil
}

// plainText: text that stands in the stored JSON as it is (so its pieces are in the filters): no quotes,
// backslashes, < > & or control characters, and no letters whose case Unicode folds apart from ASCII.
func plainText(s string) bool {
	if len(s) < 3 {
		return false
	}
	for _, r := range s {
		switch {
		case r < 0x20 || r == '"' || r == '\\' || r == '<' || r == '>' || r == '&' || r == 0x2028 || r == 0x2029:
			return false
		case r >= 0x80 && (unicode.IsUpper(r) || unicode.IsLower(r) || unicode.IsTitle(r)):
			return false
		}
	}
	return true
}
