package posting

import (
	"encoding/binary"
	"math/rand"
	"reflect"
	"sort"
	"testing"
)

func list(ids ...uint64) []Entry {
	out := make([]Entry, len(ids))
	for i, id := range ids {
		out[i] = Entry{DocID: id, Freq: uint32(i%5 + 1)}
	}
	return out
}

func randomList(r *rand.Rand, n int, max uint64) []Entry {
	set := map[uint64]bool{}
	for len(set) < n {
		set[uint64(r.Int63n(int64(max)))] = true
	}
	ids := make([]uint64, 0, n)
	for id := range set {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]Entry, n)
	for i, id := range ids {
		out[i] = Entry{DocID: id, Freq: uint32(r.Intn(1000))}
	}
	return out
}

func TestRoundTrip(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for _, n := range []int{1, 2, BlockSize - 1, BlockSize, BlockSize + 1, 3*BlockSize + 7, 5000} {
		in := randomList(r, n, 1<<40)
		if got := Decode(Encode(in)); !reflect.DeepEqual(got, in) {
			t.Fatalf("n=%d: round trip differs", n)
		}
	}
	// large ids and gaps, frequency extremes
	in := []Entry{{0, 0}, {1, 1}, {1 << 32, 1<<32 - 1}, {1<<63 + 5, 7}, {1<<64 - 1, 1}}
	if got := Decode(Encode(in)); !reflect.DeepEqual(got, in) {
		t.Fatalf("extremes: %v", got)
	}
	if Encode(nil) != nil || Decode(nil) != nil {
		t.Fatal("empty list")
	}
}

func TestEncodingIsCompact(t *testing.T) {
	in := make([]Entry, 10000)
	for i := range in {
		in[i] = Entry{DocID: uint64(i * 3), Freq: 1}
	}
	if n := len(Encode(in)); n > 3*len(in) {
		t.Fatalf("dense list takes %d bytes for %d entries", n, len(in))
	}
}

func naive(a, b []Entry, op string) []Entry {
	ma, mb := map[uint64]uint32{}, map[uint64]uint32{}
	for _, e := range a {
		ma[e.DocID] = e.Freq
	}
	for _, e := range b {
		mb[e.DocID] = e.Freq
	}
	var out []Entry
	add := func(id uint64, f uint32) { out = append(out, Entry{id, f}) }
	switch op {
	case "and":
		for id, f := range ma {
			if g, ok := mb[id]; ok {
				add(id, f+g)
			}
		}
	case "or":
		for id, f := range ma {
			add(id, f+mb[id])
		}
		for id, g := range mb {
			if _, ok := ma[id]; !ok {
				add(id, g)
			}
		}
	case "not":
		for id, f := range ma {
			if _, ok := mb[id]; !ok {
				add(id, f)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DocID < out[j].DocID })
	return out
}

func same(a, b []Entry) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return reflect.DeepEqual(a, b)
}

func TestSetOperationsAgainstNaive(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	sizes := []int{0, 1, 5, 100, 1000}
	for _, na := range sizes {
		for _, nb := range sizes {
			for _, max := range []uint64{2000, 1 << 30} {
				if uint64(na) > max || uint64(nb) > max {
					continue
				}
				a, b := randomList(r, na, max), randomList(r, nb, max)
				if got := Intersect(a, b); !same(got, naive(a, b, "and")) {
					t.Fatalf("Intersect %d/%d/%d", na, nb, max)
				}
				if got := Union(a, b); !same(got, naive(a, b, "or")) {
					t.Fatalf("Union %d/%d/%d", na, nb, max)
				}
				if got := Difference(a, b); !same(got, naive(a, b, "not")) {
					t.Fatalf("Difference %d/%d/%d", na, nb, max)
				}
			}
		}
	}
	// galloping across a long run
	a := list(5, 9000)
	b := make([]Entry, 0, 9000)
	for i := uint64(0); i < 9000; i++ {
		b = append(b, Entry{DocID: i, Freq: 1})
	}
	if got := Intersect(a, b); len(got) != 1 || got[0].DocID != 5 || got[0].Freq != 2 {
		t.Fatalf("gallop: %v", got)
	}
}

// Damaged posting data must decode to a (possibly short) list, never panic or allocate without bound.
func TestDecodeHostile(t *testing.T) {
	good := Encode(list(1, 2, 3, 500, 70000))
	for i := 0; i <= len(good); i++ {
		Decode(good[:i]) // every truncation
	}
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], 1<<62) // claims a huge total
	huge := append(append([]byte{}, tmp[:n]...), good[1:]...)
	if got := Decode(huge); len(got) != 5 {
		t.Fatalf("huge total: %d entries", len(got))
	}
	// a block whose body length is beyond the data (and beyond int range)
	bad := append([]byte{}, good[:1]...)
	hdr := make([]byte, 10)
	binary.LittleEndian.PutUint16(hdr[8:], 3)
	bad = append(bad, hdr...)
	n = binary.PutUvarint(tmp[:], 1<<63+1)
	bad = append(bad, tmp[:n]...)
	bad = append(bad, make([]byte, 30)...)
	Decode(bad)
	r := rand.New(rand.NewSource(3))
	for i := 0; i < 20000; i++ {
		b := make([]byte, r.Intn(64))
		r.Read(b)
		Decode(b)
	}
}
