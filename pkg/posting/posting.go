// Package posting implements block-skipping, delta-uvarint compressed posting lists
// for high-compression inverted indexes and fast AND/OR/NOT set operations.
package posting

import (
	"encoding/binary"
)

const BlockSize = 128

type Entry struct {
	DocID uint64
	Freq  uint32
}

// Encode compresses a sorted slice of Entries into 128-entry skip blocks
// using delta-uvarint encoding for DocIDs and uvarint for frequencies.
func Encode(entries []Entry) []byte {
	if len(entries) == 0 {
		return nil
	}
	var out []byte
	var tmp [binary.MaxVarintLen64]byte

	n := binary.PutUvarint(tmp[:], uint64(len(entries)))
	out = append(out, tmp[:n]...)

	for i := 0; i < len(entries); i += BlockSize {
		end := i + BlockSize
		if end > len(entries) {
			end = len(entries)
		}
		block := entries[i:end]
		maxDoc := block[len(block)-1].DocID

		var body []byte
		prev := uint64(0)
		for _, e := range block {
			delta := e.DocID - prev
			prev = e.DocID
			n1 := binary.PutUvarint(tmp[:], delta)
			body = append(body, tmp[:n1]...)
			n2 := binary.PutUvarint(tmp[:], uint64(e.Freq))
			body = append(body, tmp[:n2]...)
		}

		// Block header: [maxDocID (8B LE)] [count (2B LE)] [bodyLen (uvarint)] [body...]
		var hdr [10]byte
		binary.LittleEndian.PutUint64(hdr[0:8], maxDoc)
		binary.LittleEndian.PutUint16(hdr[8:10], uint16(len(block)))
		out = append(out, hdr[:]...)
		n3 := binary.PutUvarint(tmp[:], uint64(len(body)))
		out = append(out, tmp[:n3]...)
		out = append(out, body...)
	}
	return out
}

// Decode decompresses an encoded posting list back into sorted Entries.
func Decode(data []byte) []Entry {
	if len(data) == 0 {
		return nil
	}
	total, pos := binary.Uvarint(data)
	if pos <= 0 || total == 0 {
		return nil
	}
	// total comes from the data: never reserve more than the data can hold (an entry takes at least 2 bytes)
	if max := uint64(len(data) / 2); total > max {
		total = max
	}
	out := make([]Entry, 0, total)
	for pos < len(data) {
		if pos+10 > len(data) {
			break
		}
		cnt := int(binary.LittleEndian.Uint16(data[pos+8 : pos+10]))
		pos += 10
		bodyLen, n := binary.Uvarint(data[pos:])
		if n <= 0 {
			break
		}
		pos += n
		if bodyLen > uint64(len(data)-pos) {
			break
		}
		end := pos + int(bodyLen)
		prev := uint64(0)
		p := pos
		for j := 0; j < cnt && p < end; j++ {
			delta, n1 := binary.Uvarint(data[p:])
			if n1 <= 0 {
				break
			}
			p += n1
			freq, n2 := binary.Uvarint(data[p:])
			if n2 <= 0 {
				break
			}
			p += n2
			prev += delta
			out = append(out, Entry{DocID: prev, Freq: uint32(freq)})
		}
		pos = end
	}
	return out
}

// Intersect returns entries present in both sorted slices a and b (AND), summing frequencies.
// Uses exponential galloping + binary search for O(min(N,M) * log(max(N,M)/min(N,M))) performance.
func Intersect(a, b []Entry) []Entry {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	out := make([]Entry, 0, len(a)/2+1)
	j := 0
	nb := len(b)
	for _, ea := range a {
		if j >= nb {
			break
		}
		target := ea.DocID
		if b[j].DocID < target {
			// Exponential gallop forward from j
			step := 1
			lo := j
			for j+step < nb && b[j+step].DocID < target {
				lo = j + step
				step <<= 1
			}
			hi := j + step
			if hi > nb {
				hi = nb
			}
			// Binary search in [lo, hi)
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if b[mid].DocID < target {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			j = lo
		}
		if j < nb && b[j].DocID == target {
			out = append(out, Entry{DocID: target, Freq: ea.Freq + b[j].Freq})
			j++
		}
	}
	return out
}

// Union returns entries present in either sorted slice a or b (OR).
func Union(a, b []Entry) []Entry {
	out := make([]Entry, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if a[i].DocID < b[j].DocID {
			out = append(out, a[i])
			i++
		} else if b[j].DocID < a[i].DocID {
			out = append(out, b[j])
			j++
		} else {
			out = append(out, Entry{DocID: a[i].DocID, Freq: a[i].Freq + b[j].Freq})
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	out = append(out, b[j:]...)
	return out
}

// Difference returns entries in a whose DocID is not in b (AND NOT).
func Difference(a, b []Entry) []Entry {
	if len(b) == 0 {
		return a
	}
	out := make([]Entry, 0, len(a))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if a[i].DocID < b[j].DocID {
			out = append(out, a[i])
			i++
		} else if b[j].DocID < a[i].DocID {
			j++
		} else {
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	return out
}
