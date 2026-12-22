// Package bloom implements a compact, serializable Bloom filter using
// Kirsch-Mitzenmacher 64-bit double hashing for O(1) negative term lookups.
package bloom

import (
	"encoding/binary"
	"errors"
)

const (
	defaultBitsPerKey = 10
	defaultK          = 7
)

type Filter struct {
	bits []uint64
	m    uint64 // total bits
	k    uint8
}

func New(expectedKeys int) *Filter {
	if expectedKeys < 64 {
		expectedKeys = 64
	}
	m := uint64(expectedKeys) * defaultBitsPerKey
	words := (m + 63) / 64
	return &Filter{
		bits: make([]uint64, words),
		m:    words * 64,
		k:    defaultK,
	}
}

func hashPair(key []byte) (uint64, uint64) {
	// FNV-1a 64-bit + SplitMix64 secondary mix
	var h1 uint64 = 14695981039346656037
	for _, b := range key {
		h1 ^= uint64(b)
		h1 *= 1099511628211
	}
	h2 := h1 ^ (h1 >> 30)
	h2 *= 0xbf58476d1ce4e5b9
	h2 ^= h2 >> 27
	h2 *= 0x94d049bb133111eb
	h2 ^= h2 >> 31
	if h2 == 0 {
		h2 = 0x9e3779b97f4a7c15
	}
	return h1, h2
}

func (f *Filter) Add(key []byte) {
	h1, h2 := hashPair(key)
	for i := uint8(0); i < f.k; i++ {
		pos := (h1 + uint64(i)*h2) % f.m
		f.bits[pos>>6] |= 1 << (pos & 63)
	}
}

func (f *Filter) MayContain(key []byte) bool {
	if f == nil || f.m == 0 {
		return true
	}
	h1, h2 := hashPair(key)
	for i := uint8(0); i < f.k; i++ {
		pos := (h1 + uint64(i)*h2) % f.m
		if (f.bits[pos>>6] & (1 << (pos & 63))) == 0 {
			return false
		}
	}
	return true
}

func (f *Filter) MarshalBinary() []byte {
	buf := make([]byte, 9+len(f.bits)*8)
	buf[0] = f.k
	binary.LittleEndian.PutUint64(buf[1:9], f.m)
	for i, w := range f.bits {
		binary.LittleEndian.PutUint64(buf[9+i*8:], w)
	}
	return buf
}

func UnmarshalBinary(data []byte) (*Filter, error) {
	if len(data) < 9 {
		return nil, errors.New("bloom: truncated header")
	}
	k := data[0]
	m := binary.LittleEndian.Uint64(data[1:9])
	// m comes from the file: refuse 0 (Add would divide by zero) and more bits than the data holds
	// (checked before rounding up, which would wrap around for m near 2^64)
	if m == 0 {
		return nil, errors.New("bloom: empty bitset")
	}
	if m > uint64(len(data)-9)*8 {
		return nil, errors.New("bloom: truncated bitset")
	}
	words := int((m + 63) / 64)
	if len(data) < 9+words*8 {
		return nil, errors.New("bloom: truncated bitset")
	}
	bits := make([]uint64, words)
	for i := 0; i < words; i++ {
		bits[i] = binary.LittleEndian.Uint64(data[9+i*8:])
	}
	return &Filter{bits: bits, m: m, k: k}, nil
}
