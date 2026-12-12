package segment

// Term dictionary, format 2 (termdict.dat + termidx.zst), in the manner of Lucene's block tree:
//
//   - terms are sorted and cut into blocks of up to 128; inside a block each term stores only
//     the bytes that differ from the previous one (shared-prefix length + suffix)
//   - short posting lists (df <= 4) are stored inline in the dictionary entry as doc-id deltas,
//     longer ones are in postings.dat (offset, length)
//   - a block is zstd-compressed when that saves at least a tenth
//   - only the block index (each block's first term and file position) is kept in memory;
//     a lookup reads one block (recently used blocks are cached)
//
// Format 1 (terms.zst, the whole dictionary loaded into memory) is still read.

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"auscultix-idx/pkg/posting"

	"github.com/klauspost/compress/zstd"
)

const (
	termBlockSize  = 128
	inlineMaxDF    = 4
	termCacheLimit = 512
	termDictFile   = "termdict.dat"
	termIdxFile    = "termidx.zst"
)

type termBlockRef struct {
	first string
	off   uint64
	n     uint32
}

type termDict struct {
	f      *os.File
	base   uint64 // inline doc ids are relative to this
	blocks []termBlockRef
	dec    *zstd.Decoder

	mu    sync.Mutex
	cache map[int][]byte
}

func putUvarint(b []byte, v uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	return append(b, tmp[:n]...)
}

func encodeInline(list []posting.Entry, base uint64) []byte {
	var out []byte
	prev := base
	for _, e := range list {
		out = putUvarint(out, e.DocID-prev)
		out = putUvarint(out, uint64(e.Freq))
		prev = e.DocID
	}
	return out
}

func decodeInline(b []byte, base uint64) ([]posting.Entry, error) {
	var out []posting.Entry
	prev := base
	for len(b) > 0 {
		d, n := binary.Uvarint(b)
		if n <= 0 {
			return nil, fmt.Errorf("corrupt inline postings")
		}
		b = b[n:]
		f, m := binary.Uvarint(b)
		if m <= 0 {
			return nil, fmt.Errorf("corrupt inline postings")
		}
		b = b[m:]
		prev += d
		out = append(out, posting.Entry{DocID: prev, Freq: uint32(f)})
	}
	return out, nil
}

// writeTermDict writes the dictionary of sorted terms; long posting lists go to postW.
// It returns the bytes written to the dictionary and to postings.
func writeTermDict(dir string, terms []string, inverted map[string][]posting.Entry, base uint64, postW io.Writer, enc *zstd.Encoder) (int64, int64, error) {
	f, err := os.Create(filepath.Join(dir, termDictFile))
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	var idx []byte
	var fileOff, postOff uint64
	var block []byte
	var first, prev string
	inBlock, nBlocks := 0, 0
	flush := func() error {
		if inBlock == 0 {
			return nil
		}
		data := append([]byte{0}, block...)
		if c := enc.EncodeAll(block, nil); len(c) < len(block)*9/10 {
			data = append([]byte{1}, c...)
		}
		if _, err := f.Write(data); err != nil {
			return err
		}
		idx = putUvarint(idx, uint64(len(first)))
		idx = append(idx, first...)
		idx = putUvarint(idx, fileOff)
		idx = putUvarint(idx, uint64(len(data)))
		fileOff += uint64(len(data))
		block, inBlock = block[:0], 0
		nBlocks++
		return nil
	}
	for _, t := range terms {
		if inBlock == termBlockSize {
			if err := flush(); err != nil {
				return 0, 0, err
			}
		}
		shared := 0
		if inBlock == 0 {
			first = t
		} else {
			for shared < len(t) && shared < len(prev) && t[shared] == prev[shared] {
				shared++
			}
		}
		list := inverted[t]
		sort.Slice(list, func(i, j int) bool { return list[i].DocID < list[j].DocID })
		block = putUvarint(block, uint64(shared))
		block = putUvarint(block, uint64(len(t)-shared))
		block = append(block, t[shared:]...)
		block = putUvarint(block, uint64(len(list)))
		if len(list) <= inlineMaxDF {
			in := encodeInline(list, base)
			block = putUvarint(block, uint64(len(in))<<1|1)
			block = append(block, in...)
		} else {
			enc := posting.Encode(list)
			if _, err := postW.Write(enc); err != nil {
				return 0, 0, err
			}
			block = putUvarint(block, uint64(len(enc))<<1)
			block = putUvarint(block, postOff)
			postOff += uint64(len(enc))
		}
		prev = t
		inBlock++
	}
	if err := flush(); err != nil {
		return 0, 0, err
	}
	head := putUvarint(nil, base)
	head = putUvarint(head, uint64(nBlocks))
	idxComp := enc.EncodeAll(append(head, idx...), nil)
	if err := os.WriteFile(filepath.Join(dir, termIdxFile), idxComp, 0644); err != nil {
		return 0, 0, err
	}
	return int64(fileOff) + int64(len(idxComp)), int64(postOff), f.Sync()
}

func openTermDict(dir string, dec *zstd.Decoder) (*termDict, error) {
	comp, err := os.ReadFile(filepath.Join(dir, termIdxFile))
	if err != nil {
		return nil, err
	}
	raw, err := dec.DecodeAll(comp, nil)
	if err != nil {
		return nil, err
	}
	rd := bytes.NewReader(raw)
	base, err := binary.ReadUvarint(rd)
	if err != nil {
		return nil, err
	}
	n, err := binary.ReadUvarint(rd)
	if err != nil || n > uint64(len(raw)) {
		return nil, fmt.Errorf("corrupt term index")
	}
	td := &termDict{base: base, blocks: make([]termBlockRef, 0, n), dec: dec, cache: map[int][]byte{}}
	for i := uint64(0); i < n; i++ {
		l, err := binary.ReadUvarint(rd)
		if err != nil || l > uint64(rd.Len()) {
			return nil, fmt.Errorf("corrupt term index")
		}
		buf := make([]byte, l)
		_, _ = io.ReadFull(rd, buf)
		off, err1 := binary.ReadUvarint(rd)
		ln, err2 := binary.ReadUvarint(rd)
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("corrupt term index")
		}
		td.blocks = append(td.blocks, termBlockRef{first: string(buf), off: off, n: uint32(ln)})
	}
	if td.f, err = os.Open(filepath.Join(dir, termDictFile)); err != nil {
		return nil, err
	}
	return td, nil
}

func (td *termDict) close() {
	if td != nil && td.f != nil {
		_ = td.f.Close()
		td.f = nil
	}
}

func (td *termDict) block(i int) ([]byte, error) {
	td.mu.Lock()
	if b, ok := td.cache[i]; ok {
		td.mu.Unlock()
		return b, nil
	}
	td.mu.Unlock()
	ref := td.blocks[i]
	data := make([]byte, ref.n)
	if _, err := td.f.ReadAt(data, int64(ref.off)); err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("empty term block")
	}
	body := data[1:]
	if data[0] == 1 {
		var err error
		if body, err = td.dec.DecodeAll(body, nil); err != nil {
			return nil, err
		}
	}
	td.mu.Lock()
	if len(td.cache) >= termCacheLimit {
		for k := range td.cache { // drop an arbitrary block
			delete(td.cache, k)
			break
		}
	}
	td.cache[i] = body
	td.mu.Unlock()
	return body, nil
}

type termHit struct {
	df          uint64
	inline      []byte
	off, length uint64
	isInline    bool
}

// scan calls fn for the terms of blocks from i on, in order, until fn returns false.
func (td *termDict) scan(i int, fn func(term string, h termHit) bool) error {
	for ; i < len(td.blocks); i++ {
		b, err := td.block(i)
		if err != nil {
			return err
		}
		var prev []byte
		for len(b) > 0 {
			shared, n1 := binary.Uvarint(b)
			if n1 <= 0 {
				return fmt.Errorf("corrupt term block")
			}
			b = b[n1:]
			sl, n2 := binary.Uvarint(b)
			if n2 <= 0 || shared > uint64(len(prev)) || sl > uint64(len(b)-n2) {
				return fmt.Errorf("corrupt term block")
			}
			b = b[n2:]
			term := append(append([]byte(nil), prev[:shared]...), b[:sl]...)
			b = b[sl:]
			df, n3 := binary.Uvarint(b)
			if n3 <= 0 {
				return fmt.Errorf("corrupt term block")
			}
			b = b[n3:]
			tag, n4 := binary.Uvarint(b)
			if n4 <= 0 {
				return fmt.Errorf("corrupt term block")
			}
			b = b[n4:]
			h := termHit{df: df, length: tag >> 1}
			if tag&1 == 1 {
				if h.length > uint64(len(b)) {
					return fmt.Errorf("corrupt term block")
				}
				h.isInline, h.inline = true, b[:h.length]
				b = b[h.length:]
			} else {
				off, n5 := binary.Uvarint(b)
				if n5 <= 0 {
					return fmt.Errorf("corrupt term block")
				}
				b = b[n5:]
				h.off = off
			}
			if !fn(string(term), h) {
				return nil
			}
			prev = term
		}
	}
	return nil
}

// startBlock is the block that would hold term (the last whose first term is <= term).
func (td *termDict) startBlock(term string) int {
	i := sort.Search(len(td.blocks), func(i int) bool { return td.blocks[i].first > term })
	if i > 0 {
		i--
	}
	return i
}

func (td *termDict) postings(h termHit, postF *os.File) ([]posting.Entry, error) {
	if h.isInline {
		return decodeInline(h.inline, td.base)
	}
	buf := make([]byte, h.length)
	if _, err := postF.ReadAt(buf, int64(h.off)); err != nil {
		return nil, err
	}
	return posting.Decode(buf), nil
}

func (td *termDict) lookup(term string, postF *os.File) ([]posting.Entry, error) {
	if len(td.blocks) == 0 {
		return nil, nil
	}
	var found *termHit
	err := td.scan(td.startBlock(term), func(t string, h termHit) bool {
		if t == term {
			found = &h
			return false
		}
		return t < term
	})
	if err != nil || found == nil {
		return nil, err
	}
	return td.postings(*found, postF)
}

func (td *termDict) lookupPrefix(prefix string, postF *os.File) ([]posting.Entry, error) {
	if len(td.blocks) == 0 {
		return nil, nil
	}
	var acc []posting.Entry
	var ferr error
	err := td.scan(td.startBlock(prefix), func(t string, h termHit) bool {
		if t < prefix {
			return true
		}
		if !strings.HasPrefix(t, prefix) {
			return false
		}
		list, err := td.postings(h, postF)
		if err != nil {
			ferr = err
			return false
		}
		acc = posting.Union(acc, list)
		return true
	})
	if err == nil {
		err = ferr
	}
	return acc, err
}
