package bloom

import (
	"encoding/binary"
	"fmt"
	"math"
	"testing"
)

func TestNoFalseNegatives(t *testing.T) {
	f := New(5000)
	for i := 0; i < 5000; i++ {
		f.Add([]byte(fmt.Sprintf("term-%d", i)))
	}
	for i := 0; i < 5000; i++ {
		if !f.MayContain([]byte(fmt.Sprintf("term-%d", i))) {
			t.Fatalf("false negative for term-%d", i)
		}
	}
	// 10 bits per key, 7 hashes: about 1% false positives; allow a wide margin
	fp := 0
	for i := 0; i < 20000; i++ {
		if f.MayContain([]byte(fmt.Sprintf("other-%d", i))) {
			fp++
		}
	}
	if rate := float64(fp) / 20000; rate > 0.03 {
		t.Fatalf("false positive rate %.4f is too high", rate)
	}
}

func TestSmallAndEmpty(t *testing.T) {
	f := New(0) // raised to the minimum size
	if f.m == 0 || f.m%64 != 0 {
		t.Fatalf("m = %d", f.m)
	}
	if f.MayContain([]byte("x")) {
		t.Fatal("an empty filter claims a key")
	}
	f.Add(nil)
	if !f.MayContain(nil) || !f.MayContain([]byte{}) {
		t.Fatal("empty key added but not found")
	}
	var nilF *Filter
	if !nilF.MayContain([]byte("x")) {
		t.Fatal("a nil filter must not rule anything out")
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	f := New(1000)
	for i := 0; i < 1000; i += 3 {
		f.Add([]byte{byte(i), byte(i >> 8)})
	}
	g, err := UnmarshalBinary(f.MarshalBinary())
	if err != nil {
		t.Fatal(err)
	}
	if g.m != f.m || g.k != f.k || len(g.bits) != len(f.bits) {
		t.Fatalf("header changed: %d/%d %d/%d", g.m, f.m, g.k, f.k)
	}
	for i := range f.bits {
		if f.bits[i] != g.bits[i] {
			t.Fatalf("word %d differs", i)
		}
	}
	for i := 0; i < 1000; i++ {
		k := []byte{byte(i), byte(i >> 8)}
		if f.MayContain(k) != g.MayContain(k) {
			t.Fatalf("key %d answered differently after a round trip", i)
		}
	}
}

func header(k byte, m uint64, words int) []byte {
	b := make([]byte, 9+words*8)
	b[0] = k
	binary.LittleEndian.PutUint64(b[1:9], m)
	return b
}

// A damaged bloom.bin must be refused, never accepted as a filter that panics later.
func TestUnmarshalHostile(t *testing.T) {
	cases := map[string][]byte{
		"empty":              nil,
		"short header":       {7, 1, 2},
		"truncated bitset":   header(7, 640, 10)[:9+8*9],
		"zero bits":          header(7, 0, 0),
		"m wraps (max)":      header(7, math.MaxUint64, 0),
		"m wraps (near max)": header(7, math.MaxUint64-10, 1),
		"m huge":             header(7, 1<<62, 1),
	}
	for name, data := range cases {
		f, err := UnmarshalBinary(data)
		if err == nil {
			// if accepted it must be usable
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Errorf("%s: accepted, then panicked: %v", name, r)
					}
				}()
				f.MayContain([]byte("x"))
				f.Add([]byte("x"))
			}()
			t.Errorf("%s: accepted", name)
		}
	}
	// a filter whose m is not a whole number of words (not written by New) still works if the bits are there
	f, err := UnmarshalBinary(header(3, 100, 2))
	if err != nil {
		t.Fatal(err)
	}
	f.Add([]byte("a"))
	if !f.MayContain([]byte("a")) {
		t.Fatal("added key not found")
	}
}
