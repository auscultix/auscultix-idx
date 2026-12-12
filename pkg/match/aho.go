// Package match finds which of many rules match a record, the way a percolator does: the rules
// are indexed, not the data. Every rule contributes one literal (its longest required byte
// string) to an Aho-Corasick automaton, so one pass over a record finds the few rules that can
// match; only those are checked in full (all literals, regular expression, field condition).
package match

import "sort"

type edge struct {
	b  byte
	to int32
}

// automaton is an Aho-Corasick automaton over bytes. With fold set, patterns are stored in
// lower case and input bytes are lower-cased (ASCII) while scanning.
type automaton struct {
	fold  bool
	root  [256]int32 // dense transitions out of the root (0 = stay at root)
	edges [][]edge   // sparse transitions of the other states, sorted by byte
	fail  []int32
	dict  []int32   // next state on the failure chain that ends a pattern (-1: none)
	out   [][]int32 // patterns ending in this state
	n     int       // number of patterns
}

func lower(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + 32
	}
	return c
}

func (a *automaton) child(s int32, c byte) (int32, bool) {
	if s == 0 {
		t := a.root[c]
		return t, t != 0
	}
	e := a.edges[s]
	if len(e) <= 8 {
		for _, x := range e {
			if x.b == c {
				return x.to, true
			}
		}
		return 0, false
	}
	i := sort.Search(len(e), func(i int) bool { return e[i].b >= c })
	if i < len(e) && e[i].b == c {
		return e[i].to, true
	}
	return 0, false
}

func (a *automaton) step(s int32, c byte) int32 {
	for {
		if t, ok := a.child(s, c); ok {
			return t
		}
		if s == 0 {
			return 0
		}
		s = a.fail[s]
	}
}

// buildAutomaton indexes patterns; pattern i is reported as i.
func buildAutomaton(patterns [][]byte, fold bool) *automaton {
	a := &automaton{fold: fold, n: len(patterns)}
	a.edges = [][]edge{nil}
	a.out = [][]int32{nil}
	for pi, p := range patterns {
		s := int32(0)
		for _, c := range p {
			if fold {
				c = lower(c)
			}
			t, ok := a.child(s, c)
			if !ok {
				t = int32(len(a.edges))
				a.edges = append(a.edges, nil)
				a.out = append(a.out, nil)
				if s == 0 {
					a.root[c] = t
				} else {
					e := a.edges[s]
					i := sort.Search(len(e), func(i int) bool { return e[i].b >= c })
					e = append(e, edge{})
					copy(e[i+1:], e[i:])
					e[i] = edge{c, t}
					a.edges[s] = e
				}
			}
			s = t
		}
		a.out[s] = append(a.out[s], int32(pi))
	}
	n := len(a.edges)
	a.fail = make([]int32, n)
	a.dict = make([]int32, n)
	a.dict[0] = -1
	queue := make([]int32, 0, n)
	for c := 0; c < 256; c++ {
		if t := a.root[c]; t != 0 {
			a.fail[t], a.dict[t] = 0, -1
			queue = append(queue, t)
		}
	}
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		for _, e := range a.edges[s] {
			f := a.step(a.fail[s], e.b)
			a.fail[e.to] = f
			if len(a.out[f]) > 0 {
				a.dict[e.to] = f
			} else {
				a.dict[e.to] = a.dict[f]
			}
			queue = append(queue, e.to)
		}
	}
	return a
}

// scan reports every occurrence: pattern id and the offset just past its end.
func (a *automaton) scan(text []byte, emit func(pat int32, end int)) {
	if a.n == 0 {
		return
	}
	s := int32(0)
	for i, c := range text {
		if a.fold {
			c = lower(c)
		}
		s = a.step(s, c)
		for o := s; o > 0; o = a.dict[o] {
			for _, p := range a.out[o] {
				emit(p, i+1)
			}
		}
	}
}
