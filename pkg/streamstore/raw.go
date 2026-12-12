// Package streamstore keeps received streams: the raw bytes as they came, in compressed frames that are only ever
// appended, and the rows parsed from them, in column parts that are written once and never changed.
//
// The raw segments are the log: a row can always be made again from them. A part carries the parse checkpoint
// (how far the raw data was read and the state of each connection) in the same file, so one rename stores both and
// a crash can neither lose rows nor make them twice. Readers in other processes see only complete frames and
// complete parts, so they need no lock.
//
// Folder layout:
//
//	raw-<first seq>.seg               frames of raw records (header, then zstd body)
//	rows-<first id>-<last id>.part    one part of parsed rows (header, then zstd columns)
//	conns.log                         connection events, one JSON per line
//	floor.json                        numbers already used, so they are not used again after a clear
//	meta-<name>.json                  small documents the writer keeps up to date (counts and the like)
package streamstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Kinds of raw record.
const (
	Data  = 0 // bytes received
	Lost  = 1 // bytes were lost here
	Close = 2 // the connection ended
)

// Raw is one received piece.
type Raw struct {
	Seq  int64 // given by the writer, increasing, never used twice
	Conn int64
	Kind uint8
	Dir  uint8
	T    int64 // µs
	Data []byte
}

const (
	frameMagic  = "AXRF"
	frameHeader = 48
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// frameHead is what a frame says about itself.
type frameHead struct {
	First      int64
	Count      int
	RawLen     int
	ZLen       int
	CRC        uint32
	TMin, TMax int64
}

func (h frameHead) last() int64 { return h.First + int64(h.Count) - 1 }

func putHead(b []byte, h frameHead) {
	copy(b, frameMagic)
	b[4] = 1
	binary.LittleEndian.PutUint64(b[8:], uint64(h.First))
	binary.LittleEndian.PutUint32(b[16:], uint32(h.Count))
	binary.LittleEndian.PutUint32(b[20:], uint32(h.RawLen))
	binary.LittleEndian.PutUint32(b[24:], uint32(h.ZLen))
	binary.LittleEndian.PutUint32(b[28:], h.CRC)
	binary.LittleEndian.PutUint64(b[32:], uint64(h.TMin))
	binary.LittleEndian.PutUint64(b[40:], uint64(h.TMax))
}

func getHead(b []byte) (frameHead, bool) {
	if len(b) < frameHeader || string(b[:4]) != frameMagic || b[4] != 1 {
		return frameHead{}, false
	}
	return frameHead{
		First:  int64(binary.LittleEndian.Uint64(b[8:])),
		Count:  int(binary.LittleEndian.Uint32(b[16:])),
		RawLen: int(binary.LittleEndian.Uint32(b[20:])),
		ZLen:   int(binary.LittleEndian.Uint32(b[24:])),
		CRC:    binary.LittleEndian.Uint32(b[28:]),
		TMin:   int64(binary.LittleEndian.Uint64(b[32:])),
		TMax:   int64(binary.LittleEndian.Uint64(b[40:])),
	}, true
}

// encodeRecords writes records without their numbers (they follow from the frame's first number).
func encodeRecords(dst []byte, rs []Raw, tmin int64) []byte {
	for i := range rs {
		r := &rs[i]
		dst = binary.AppendUvarint(dst, uint64(r.Conn))
		dst = append(dst, r.Kind, r.Dir)
		dst = binary.AppendUvarint(dst, uint64(r.T-tmin))
		dst = binary.AppendUvarint(dst, uint64(len(r.Data)))
		dst = append(dst, r.Data...)
	}
	return dst
}

var errCorrupt = errors.New("streamstore: damaged frame")

// decodeRecords calls fn for each record of a frame body; fn may keep Data only by copying it.
func decodeRecords(b []byte, h frameHead, fn func(Raw) bool) error {
	for i := 0; i < h.Count; i++ {
		var r Raw
		r.Seq = h.First + int64(i)
		v, n := binary.Uvarint(b)
		if n <= 0 || len(b) < n+2 {
			return errCorrupt
		}
		r.Conn, b = int64(v), b[n:]
		r.Kind, r.Dir, b = b[0], b[1], b[2:]
		v, n = binary.Uvarint(b)
		if n <= 0 {
			return errCorrupt
		}
		r.T, b = h.TMin+int64(v), b[n:]
		v, n = binary.Uvarint(b)
		if n <= 0 || uint64(len(b)-n) < v {
			return errCorrupt
		}
		r.Data, b = b[n:n+int(v)], b[n+int(v):]
		if !fn(r) {
			return nil
		}
	}
	return nil
}

// segment is one raw file.
type segment struct {
	path   string
	first  int64
	frames []frameAt // complete frames, in order
	end    int64     // byte offset after the last complete frame
}

type frameAt struct {
	frameHead
	off int64
}

func (s *segment) last() int64 {
	if len(s.frames) == 0 {
		return s.first - 1
	}
	return s.frames[len(s.frames)-1].last()
}

func (s *segment) rawBytes() (n int64) {
	for _, f := range s.frames {
		n += int64(f.RawLen)
	}
	return n
}

func segName(first int64) string { return fmt.Sprintf("raw-%016d.seg", first) }

// listSegments finds the raw files in order of their first number.
func listSegments(dir string) ([]*segment, error) {
	es, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []*segment
	for _, e := range es {
		n := e.Name()
		if !strings.HasPrefix(n, "raw-") || !strings.HasSuffix(n, ".seg") {
			continue
		}
		first, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(n, "raw-"), ".seg"), 10, 64)
		if err != nil {
			continue
		}
		out = append(out, &segment{path: filepath.Join(dir, n), first: first})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].first < out[j].first })
	return out, nil
}

// scan reads the frame headers of a segment and stops at the first frame that is not complete and intact. With
// check the body's checksum is tested too (after a crash); otherwise only that it is all there.
func (s *segment) scan(check bool) error {
	f, err := openFile(s.path)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	s.frames, s.end = s.frames[:0], 0
	return s.more(f, st.Size(), check)
}

// more reads the frames after s.end (the file grew).
func (s *segment) more(f *os.File, size int64, check bool) error {
	var hb [frameHeader]byte
	var body []byte
	for off := s.end; off+frameHeader <= size; {
		if _, err := f.ReadAt(hb[:], off); err != nil {
			return err
		}
		h, ok := getHead(hb[:])
		if !ok || off+frameHeader+int64(h.ZLen) > size || (len(s.frames) == 0 && h.First != s.first) ||
			(len(s.frames) > 0 && h.First != s.frames[len(s.frames)-1].last()+1) {
			break
		}
		if check {
			if cap(body) < h.ZLen {
				body = make([]byte, h.ZLen)
			}
			body = body[:h.ZLen]
			if _, err := f.ReadAt(body, off+frameHeader); err != nil && err != io.EOF {
				return err
			}
			if crc32.Checksum(body, crcTable) != h.CRC {
				break
			}
		}
		s.frames = append(s.frames, frameAt{h, off})
		off += frameHeader + int64(h.ZLen)
		s.end = off
	}
	return nil
}
