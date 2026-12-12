package match

import (
	"bytes"
	"fmt"
	"regexp"
	"regexp/syntax"
	"sort"
	"unicode/utf8"
)

// Literal is a byte string a rule requires; NoCase compares ASCII letters case-insensitively.
type Literal struct {
	B      []byte
	NoCase bool
}

// Rule is one detection rule. It matches a record when its target contains every literal,
// the regular expression (RE2 syntax: linear time, no back-references) matches the target,
// and Cond (if set) accepts the record. A rule with none of these never matches.
type Rule struct {
	ID       string
	Target   string // what is scanned; the caller's get function resolves it
	Contains []Literal
	Regex    string
	NoCase   bool // for Regex
	Cond     func(rec any) bool
	Data     any // carried to the hit
}

// Hit is a matching rule and where it matched: the offset just past the regular expression's
// first match, else past the first occurrence of its prefilter literal (-1 for conditions).
type Hit struct {
	Rule *Rule
	End  int
}

type compiled struct {
	r      *Rule
	re     *regexp.Regexp
	lits   []Literal // NoCase literals lower-cased
	target int       // index into Set.targets, -1 for condition-only rules
}

type targetIndex struct {
	name       string
	cs, ci     *automaton
	csRules    [][]int32 // pattern -> rules that use it as their prefilter
	ciRules    [][]int32
	unfiltered []int32 // rules on this target with no usable literal (regex only)
}

// Set is a compiled rule set; it is read-only and safe for concurrent Match calls.
type Set struct {
	rules    []compiled
	targets  []*targetIndex
	condOnly []int32
	// Stats
	Rules, Filtered, Unfiltered int
}

// MinLiteral is the shortest literal used to prefilter; shorter ones match too often.
const MinLiteral = 3

func foldBytes(b []byte) []byte {
	out := make([]byte, len(b))
	for i, c := range b {
		out[i] = lower(c)
	}
	return out
}

func isASCII(b []byte) bool {
	for _, c := range b {
		if c >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// requiredLiteral returns the longest byte string every match of re must contain.
func requiredLiteral(re *syntax.Regexp) (lit []byte, fold bool) {
	switch re.Op {
	case syntax.OpLiteral:
		var b []byte
		for _, r := range re.Rune {
			b = utf8.AppendRune(b, r)
		}
		return b, re.Flags&syntax.FoldCase != 0
	case syntax.OpCapture:
		return requiredLiteral(re.Sub[0])
	case syntax.OpPlus:
		return requiredLiteral(re.Sub[0])
	case syntax.OpRepeat:
		if re.Min >= 1 {
			return requiredLiteral(re.Sub[0])
		}
	case syntax.OpConcat:
		var best []byte
		var bestFold bool
		for _, s := range re.Sub {
			if l, f := requiredLiteral(s); len(l) > len(best) || (len(l) == len(best) && bestFold && !f) {
				best, bestFold = l, f
			}
		}
		return best, bestFold
	}
	return nil, false
}

// Compile builds a rule set. Rules that do not compile are left out and reported.
func Compile(rules []*Rule) (*Set, []error) {
	s := &Set{}
	var errs []error
	tidx := map[string]int{}
	type patKey struct {
		t    int
		fold bool
		lit  string
	}
	pats := map[patKey]int32{}
	var csPats, ciPats [][][]byte
	for _, r := range rules {
		c := compiled{r: r, target: -1}
		if r.Regex != "" {
			expr := r.Regex
			if r.NoCase {
				expr = "(?i)" + expr
			}
			re, err := regexp.Compile(expr)
			if err != nil {
				errs = append(errs, fmt.Errorf("rule %s: %v", r.ID, err))
				continue
			}
			c.re = re
		}
		for _, l := range r.Contains {
			if len(l.B) == 0 {
				continue
			}
			if l.NoCase {
				l = Literal{B: foldBytes(l.B), NoCase: true}
			}
			c.lits = append(c.lits, l)
		}
		if c.re == nil && len(c.lits) == 0 {
			if r.Cond == nil {
				errs = append(errs, fmt.Errorf("rule %s: nothing to match (give contains, hex, regex or cond)", r.ID))
				continue
			}
			s.condOnly = append(s.condOnly, int32(len(s.rules)))
			s.rules = append(s.rules, c)
			continue
		}
		ti, ok := tidx[r.Target]
		if !ok {
			ti = len(s.targets)
			tidx[r.Target] = ti
			s.targets = append(s.targets, &targetIndex{name: r.Target})
			csPats, ciPats = append(csPats, nil), append(ciPats, nil)
		}
		c.target = ti
		// the prefilter literal: the longest required one
		var pre Literal
		for _, l := range c.lits {
			if len(l.B) > len(pre.B) {
				pre = l
			}
		}
		if len(pre.B) < MinLiteral && c.re != nil {
			if p, err := syntax.Parse(c.re.String(), syntax.Perl); err == nil {
				if b, f := requiredLiteral(p.Simplify()); len(b) > len(pre.B) && (!f || isASCII(b)) {
					pre = Literal{B: b, NoCase: f}
					if f {
						pre.B = foldBytes(b)
					}
				}
			}
		}
		id := int32(len(s.rules))
		s.rules = append(s.rules, c)
		t := s.targets[ti]
		if len(pre.B) < MinLiteral {
			t.unfiltered = append(t.unfiltered, id)
			s.Unfiltered++
			continue
		}
		s.Filtered++
		k := patKey{ti, pre.NoCase, string(pre.B)}
		pi, ok := pats[k]
		if !ok {
			if pre.NoCase {
				pi = int32(len(ciPats[ti]))
				ciPats[ti] = append(ciPats[ti], pre.B)
				t.ciRules = append(t.ciRules, nil)
			} else {
				pi = int32(len(csPats[ti]))
				csPats[ti] = append(csPats[ti], pre.B)
				t.csRules = append(t.csRules, nil)
			}
			pats[k] = pi
		}
		if pre.NoCase {
			t.ciRules[pi] = append(t.ciRules[pi], id)
		} else {
			t.csRules[pi] = append(t.csRules[pi], id)
		}
	}
	for i, t := range s.targets {
		t.cs = buildAutomaton(csPats[i], false)
		t.ci = buildAutomaton(ciPats[i], true)
	}
	s.Rules = len(s.rules)
	return s, errs
}

func (c *compiled) verify(text []byte, folded func() []byte, rec any, end int) (bool, int) {
	for _, l := range c.lits {
		if l.NoCase {
			if !bytes.Contains(folded(), l.B) {
				return false, 0
			}
		} else if !bytes.Contains(text, l.B) {
			return false, 0
		}
	}
	if c.re != nil {
		loc := c.re.FindIndex(text)
		if loc == nil {
			return false, 0
		}
		end = loc[1]
	}
	return c.r.Cond == nil || c.r.Cond(rec), end
}

// Match reports each rule that matches a record once, in rule order. get returns the bytes of
// a target for this record (false when the record has none); rec is passed to conditions.
func (s *Set) Match(get func(target string) ([]byte, bool), rec any, emit func(Hit)) {
	type cand struct {
		id  int32
		end int
	}
	var cands []cand
	for _, t := range s.targets {
		text, ok := get(t.name)
		if !ok {
			continue
		}
		var lowered []byte
		folded := func() []byte {
			if lowered == nil {
				lowered = foldBytes(text)
			}
			return lowered
		}
		n0 := len(cands)
		t.cs.scan(text, func(p int32, end int) {
			for _, id := range t.csRules[p] {
				cands = append(cands, cand{id, end})
			}
		})
		t.ci.scan(text, func(p int32, end int) {
			for _, id := range t.ciRules[p] {
				cands = append(cands, cand{id, end})
			}
		})
		for _, id := range t.unfiltered {
			cands = append(cands, cand{id, -1})
		}
		mine := cands[n0:]
		sort.SliceStable(mine, func(i, j int) bool { return mine[i].id < mine[j].id })
		w := n0
		for i, c := range mine {
			if i > 0 && c.id == mine[i-1].id {
				continue // first occurrence only
			}
			if ok, end := s.rules[c.id].verify(text, folded, rec, c.end); ok {
				cands[w] = cand{c.id, end}
				w++
			}
		}
		cands = cands[:w]
	}
	for _, id := range s.condOnly {
		if ok, _ := s.rules[id].verify(nil, func() []byte { return nil }, rec, -1); ok {
			cands = append(cands, cand{id, -1})
		}
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].id < cands[j].id })
	for _, c := range cands {
		emit(Hit{Rule: s.rules[c.id].r, End: c.end})
	}
}

// Rule returns the rule with this id (nil when there is none).
func (s *Set) Rule(id string) *Rule {
	for i := range s.rules {
		if s.rules[i].r.ID == id {
			return s.rules[i].r
		}
	}
	return nil
}
