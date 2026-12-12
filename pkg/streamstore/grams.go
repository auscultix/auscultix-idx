package streamstore

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

// Text search. Each part keeps, for every gramRows rows, a small Bloom filter of the three-byte pieces (ASCII
// letters in lower case) of the rows' fields and names. A search for text of three bytes or more reads only those
// filters first: a block that lacks one of the text's pieces cannot hold the text and is skipped, and a part
// whose blocks are all skipped is not even read. Parts never change, so the filters are made once, when the part
// is written.

const (
	gramRows    = 4096    // rows per filter
	gramMinBits = 512     // smallest filter
	gramMaxBits = 1 << 15 // largest filter (4 KiB)
	gramFull    = 0.6     // a filter with more bits set than this says too little: it is not stored
)

var lowerASCII = func() (t [256]byte) {
	for i := range t {
		t[i] = byte(i)
		if 'A' <= i && i <= 'Z' {
			t[i] = byte(i + 'a' - 'A')
		}
	}
	return
}()

// Lower puts ASCII letters in lower case (other bytes stay as they are), as text search compares.
func Lower(s string) []byte {
	b := []byte(s)
	for i, c := range b {
		b[i] = lowerASCII[c]
	}
	return b
}

// gram gives the two bit numbers (before masking) of a three-byte piece.
func gram(a, b, c byte) (uint32, uint32) {
	h := (uint32(a) | uint32(b)<<8 | uint32(c)<<16) * 0x9E3779B1
	return h >> 8, (h ^ h>>15) * 0x85EBCA6B >> 8
}

func addGrams(f []uint64, mask uint32, s []byte) {
	if len(s) < 3 {
		return
	}
	a, b := lowerASCII[s[0]], lowerASCII[s[1]]
	for _, c := range s[2:] {
		c = lowerASCII[c]
		x, y := gram(a, b, c)
		x, y = x&mask, y&mask
		f[x>>6] |= 1 << (x & 63)
		f[y>>6] |= 1 << (y & 63)
		a, b = b, c
	}
}

// encodeGrams makes the filters of rows, one after another: per block the filter's length in bytes (0 = none)
// and its bits.
func encodeGrams(rows []Row) []byte {
	var out []byte
	for at := 0; at < len(rows); at += gramRows {
		block := rows[at:min(at+gramRows, len(rows))]
		n := 0
		for i := range block {
			n += len(block[i].Fields) + len(block[i].Name)
		}
		m := gramMinBits
		for m < n && m < gramMaxBits {
			m <<= 1
		}
		f := make([]uint64, m/64)
		for i := range block {
			addGrams(f, uint32(m-1), block[i].Fields)
			addGrams(f, uint32(m-1), []byte(block[i].Name))
		}
		set := 0
		for _, w := range f {
			set += bits.OnesCount64(w)
		}
		if float64(set) > gramFull*float64(m) {
			out = binary.AppendUvarint(out, 0)
			continue
		}
		out = binary.AppendUvarint(out, uint64(m/8))
		for _, w := range f {
			out = binary.LittleEndian.AppendUint64(out, w)
		}
	}
	return out
}

// decodeGrams splits the filters; a nil filter (block without one) lets everything through.
func decodeGrams(b []byte) ([][]uint64, error) {
	var out [][]uint64
	for len(b) > 0 {
		n, k := binary.Uvarint(b)
		if k <= 0 || n%8 != 0 || uint64(len(b)-k) < n || (n != 0 && (n*8)&(n*8-1) != 0) {
			return nil, errPart
		}
		b = b[k:]
		var f []uint64
		if n > 0 {
			f = make([]uint64, n/8)
			for i := range f {
				f[i] = binary.LittleEndian.Uint64(b[i*8:])
			}
		}
		out = append(out, f)
		b = b[n:]
	}
	return out, nil
}

// gramsOf gives the pieces of text that a block must have (bit numbers before masking, two per piece).
func gramsOf(text []byte) [][2]uint32 {
	var out [][2]uint32
	for i := 0; i+3 <= len(text); i++ {
		x, y := gram(lowerASCII[text[i]], lowerASCII[text[i+1]], lowerASCII[text[i+2]])
		out = append(out, [2]uint32{x, y})
	}
	return out
}

func mayHave(f []uint64, g [][2]uint32) bool {
	if f == nil {
		return true
	}
	mask := uint32(len(f)*64 - 1)
	for _, p := range g {
		x, y := p[0]&mask, p[1]&mask
		if f[x>>6]&(1<<(x&63)) == 0 || f[y>>6]&(1<<(y&63)) == 0 {
			return false
		}
	}
	return true
}

// ContainsFold tells whether needle (ASCII letters already in lower case, see Lower) is in hay, ASCII letters
// compared in any case.
func ContainsFold(hay, needle []byte) bool {
	if len(needle) == 0 {
		return true
	}
	if len(hay) < len(needle) {
		return false
	}
	lo := needle[0]
	up := lo
	if 'a' <= lo && lo <= 'z' {
		up = lo - ('a' - 'A')
	}
	letters := up != lo
	if !letters {
		for _, c := range needle {
			if 'a' <= c && c <= 'z' {
				letters = true
				break
			}
		}
		if !letters { // nothing to fold: the plain search is much faster
			return bytes.Contains(hay, needle)
		}
	}
	end := len(hay) - len(needle) + 1 // starts are below end
	rest := needle[1:]
	pl, pu := -1, -1 // next place of lo and of up at or after i (-1: not looked for yet, end: none)
	next := func(c byte, i int) int {
		j := bytes.IndexByte(hay[i:end], c)
		if j < 0 {
			return end
		}
		return i + j
	}
	for i := 0; i < end; {
		if pl < i {
			pl = next(lo, i)
		}
		j := pl
		if up != lo {
			if pu < i {
				pu = next(up, i)
			}
			j = min(pl, pu)
		}
		if j >= end {
			return false
		}
		ok := true
		for k, c := range rest {
			if lowerASCII[hay[j+1+k]] != c {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
		i = j + 1
	}
	return false
}
