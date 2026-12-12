package dsl

// Secondary column index: a sorted base (numbers and text kept apart, the way compareValues orders them)
// plus a small delta of recent changes that is folded into the base when it grows.
// Lookups return a superset of matching doc IDs; callers always re-check rows with evalExpr.

import (
	"sort"
	"strconv"
	"strings"
)

type numEnt struct {
	V  float64
	ID uint64
}

type txtEnt struct {
	V  string // lower-cased
	ID uint64
}

type colIndex struct {
	Nums  []numEnt
	Texts []txtEnt
	add   map[uint64]string   // doc ID -> raw value, changes since the base was built
	gone  map[uint64]struct{} // doc IDs whose base entry no longer counts
}

func newColIndex() *colIndex {
	return &colIndex{add: map[uint64]string{}, gone: map[uint64]struct{}{}}
}

func parseNum(v string) (float64, bool) {
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	return f, err == nil && f == f
}

// put records the current value of doc id (after a remove of its old value, if any).
func (ix *colIndex) put(id uint64, raw string) {
	ix.gone[id] = struct{}{}
	ix.add[id] = raw
	ix.maybeFold()
}

func (ix *colIndex) remove(id uint64) {
	ix.gone[id] = struct{}{}
	delete(ix.add, id)
	ix.maybeFold()
}

func (ix *colIndex) size() int { return len(ix.Nums) + len(ix.Texts) }

func (ix *colIndex) maybeFold() {
	lim := ix.size() / 4
	if lim < 2048 {
		lim = 2048
	}
	if len(ix.add)+len(ix.gone) > lim {
		ix.fold()
	}
}

// fold merges the delta into the sorted base.
func (ix *colIndex) fold() {
	if len(ix.add) == 0 && len(ix.gone) == 0 {
		return
	}
	nums := ix.Nums[:0:0]
	for _, e := range ix.Nums {
		if _, g := ix.gone[e.ID]; !g {
			nums = append(nums, e)
		}
	}
	texts := ix.Texts[:0:0]
	for _, e := range ix.Texts {
		if _, g := ix.gone[e.ID]; !g {
			texts = append(texts, e)
		}
	}
	addN, addT := 0, 0
	for id, raw := range ix.add {
		if f, ok := parseNum(raw); ok {
			nums = append(nums, numEnt{f, id})
			addN++
		} else {
			texts = append(texts, txtEnt{strings.ToLower(raw), id})
			addT++
		}
	}
	if addN > 0 {
		sort.Slice(nums, func(i, j int) bool {
			if nums[i].V != nums[j].V {
				return nums[i].V < nums[j].V
			}
			return nums[i].ID < nums[j].ID
		})
	}
	if addT > 0 {
		sort.Slice(texts, func(i, j int) bool {
			if texts[i].V != texts[j].V {
				return texts[i].V < texts[j].V
			}
			return texts[i].ID < texts[j].ID
		})
	}
	ix.Nums, ix.Texts = nums, texts
	ix.add, ix.gone = map[uint64]string{}, map[uint64]struct{}{}
}

// bound is one end of a range. A missing end is unbounded.
type bound struct {
	set bool
	v   string
	inc bool
}

// lookupEq returns doc IDs whose value may equal v (case-insensitive superset of "=" and IN).
func (ix *colIndex) lookupEq(v string, out map[uint64]struct{}) {
	if f, ok := parseNum(v); ok {
		i := sort.Search(len(ix.Nums), func(i int) bool { return ix.Nums[i].V >= f })
		for ; i < len(ix.Nums) && ix.Nums[i].V == f; i++ {
			ix.keep(ix.Nums[i].ID, out)
		}
	}
	lv := strings.ToLower(v)
	i := sort.Search(len(ix.Texts), func(i int) bool { return ix.Texts[i].V >= lv })
	for ; i < len(ix.Texts) && ix.Texts[i].V == lv; i++ {
		ix.keep(ix.Texts[i].ID, out)
	}
	for id, raw := range ix.add {
		if strings.EqualFold(raw, v) {
			out[id] = struct{}{}
		} else if f, ok := parseNum(v); ok {
			if g, ok2 := parseNum(raw); ok2 && g == f {
				out[id] = struct{}{}
			}
		}
	}
}

// lookupRange returns doc IDs whose value may fall between lo and hi under compareValues ordering.
// ok is false when the bounds mix numbers and text, in which case the caller scans instead.
func (ix *colIndex) lookupRange(lo, hi bound, out map[uint64]struct{}) bool {
	loN, loIsNum := parseNum(lo.v)
	hiN, hiIsNum := parseNum(hi.v)
	if lo.set && hi.set && loIsNum != hiIsNum {
		return false
	}
	numeric := (lo.set && loIsNum) || (hi.set && hiIsNum)
	inRange := func(raw string) bool {
		if lo.set {
			c := compareValues(raw, lo.v)
			if c < 0 || (c == 0 && !lo.inc) {
				return false
			}
		}
		if hi.set {
			c := compareValues(raw, hi.v)
			if c > 0 || (c == 0 && !hi.inc) {
				return false
			}
		}
		return true
	}
	if numeric {
		// numbers compare numerically
		i := 0
		if lo.set {
			i = sort.Search(len(ix.Nums), func(i int) bool { return ix.Nums[i].V >= loN })
		}
		for ; i < len(ix.Nums); i++ {
			if hi.set && ix.Nums[i].V > hiN {
				break
			}
			ix.keep(ix.Nums[i].ID, out)
		}
		// text values compare as lower-cased strings against the bound text
		ix.textRange(lo, hi, out)
	} else {
		ix.textRange(lo, hi, out)
		// numbers compare as strings against a text bound: no order to use, check each
		for _, e := range ix.Nums {
			if _, g := ix.gone[e.ID]; g {
				continue
			}
			if inRange(strconv.FormatFloat(e.V, 'f', -1, 64)) {
				out[e.ID] = struct{}{}
			}
		}
	}
	for id, raw := range ix.add {
		if inRange(raw) {
			out[id] = struct{}{}
		}
	}
	return true
}

func (ix *colIndex) textRange(lo, hi bound, out map[uint64]struct{}) {
	l, h := strings.ToLower(lo.v), strings.ToLower(hi.v)
	i := 0
	if lo.set {
		i = sort.Search(len(ix.Texts), func(i int) bool { return ix.Texts[i].V >= l })
	}
	for ; i < len(ix.Texts); i++ {
		if hi.set && ix.Texts[i].V > h {
			break
		}
		ix.keep(ix.Texts[i].ID, out)
	}
}

func (ix *colIndex) keep(id uint64, out map[uint64]struct{}) {
	if _, g := ix.gone[id]; !g {
		out[id] = struct{}{}
	}
}
