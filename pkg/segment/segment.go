// Package segment implements immutable, Zstd-compressed inverted-index segments
// supporting unstructured payloads, Bloom filter pre-checks, delta-varint posting lists,
// and random-access block decompression for O(1)/O(log N) lookup.
package segment

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"auscultix-idx/pkg/bloom"
	"auscultix-idx/pkg/columnar"
	"auscultix-idx/pkg/fsutil"
	"auscultix-idx/pkg/posting"
	"github.com/klauspost/compress/zstd"
)

const docBlockTargetBytes = 32 * 1024

type Document struct {
	ID      uint64            `json:"id"`
	Key     string            `json:"key,omitempty"`
	Fields  map[string]string `json:"fields,omitempty"`
	Payload []byte            `json:"payload,omitempty"`
}

type Layout string

const (
	LayoutHybrid   Layout = "hybrid"
	LayoutRow      Layout = "row"
	LayoutColumnar Layout = "columnar"
)

type Meta struct {
	ID              string            `json:"id"`
	Layout          Layout            `json:"layout,omitempty"`
	DocCount        int               `json:"docCount"`
	TermCount       int               `json:"termCount"`
	RawBytes        int64             `json:"rawBytes"`
	CompressedBytes int64             `json:"compressedBytes"`
	Checksums       map[string]uint32 `json:"checksums,omitempty"`
}

type termEntry struct {
	Term   string
	Offset uint64
	Length uint32
	DF     uint32
}

type docLoc struct {
	DocID       uint64
	KeyHash     uint64
	BlockOffset uint64
	BlockLen    uint32
	IndexInBlk  uint16
}

type keyLoc struct {
	KeyHash uint64
	DocID   uint64
}

type Reader struct {
	Dir        string
	Meta       Meta
	Bloom      *bloom.Filter
	Terms      []termEntry
	Docs       []docLoc
	Keys       []keyLoc
	MinDocID   uint64
	MaxDocID   uint64
	MinKeyHash uint64
	MaxKeyHash uint64
	Dead       map[uint64]bool
	Cols       *columnar.Reader
	postF      *os.File
	dict       *termDict // format 2 term dictionary (nil: Terms holds format 1)
	docsF      *os.File
	zstdDec    *zstd.Decoder
	deadMu     sync.RWMutex
	refs       atomic.Int32
	obsolete   atomic.Bool
}

func HashKey(key string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= 1099511628211
	}
	return h
}

// Write builds an immutable segment at dir using the default hybrid (row + columnar) layout.
func Write(dir, id string, docs []Document, inverted map[string][]posting.Entry) (*Meta, error) {
	return WriteWithOptions(dir, id, docs, inverted, LayoutHybrid)
}

// WriteWithOptions builds an immutable segment at dir with the specified storage layout
// (hybrid, row, or columnar). All files are staged in a temporary directory, fsynced,
// and atomically renamed into place.
func WriteWithOptions(dir, id string, docs []Document, inverted map[string][]posting.Entry, layout Layout) (*Meta, error) {
	if layout == "" {
		layout = LayoutHybrid
	}
	parentDir := filepath.Dir(dir)
	if err := os.MkdirAll(parentDir, 0755); err != nil {
		return nil, err
	}
	tmpDir := fmt.Sprintf("%s.tmp.%d", dir, os.Getpid())
	_ = os.RemoveAll(tmpDir)
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(tmpDir)
		}
	}()
	sort.Slice(docs, func(i, j int) bool { return docs[i].ID < docs[j].ID })

	// 1. Write Zstd-compressed unstructured payload blocks + doc index
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedBetterCompression))
	if err != nil {
		return nil, err
	}
	defer enc.Close()

	var locs []docLoc
	var keys []keyLoc
	var rawTotal int64
	var blkOffset uint64

	if layout != LayoutColumnar {
		docsF, err := os.Create(filepath.Join(tmpDir, "docs.zst"))
		if err != nil {
			return nil, err
		}
		docsClosed := false
		defer func() {
			if !docsClosed {
				_ = docsF.Close()
			}
		}()

		var curBlk []byte
		var blkDocs []Document
		flushBlock := func() error {
			if len(blkDocs) == 0 {
				return nil
			}
			comp := enc.EncodeAll(curBlk, nil)
			if _, err := docsF.Write(comp); err != nil {
				return err
			}
			for idx, doc := range blkDocs {
				kh := uint64(0)
				if doc.Key != "" {
					kh = HashKey(doc.Key)
					keys = append(keys, keyLoc{KeyHash: kh, DocID: doc.ID})
				}
				locs = append(locs, docLoc{
					DocID:       doc.ID,
					KeyHash:     kh,
					BlockOffset: blkOffset,
					BlockLen:    uint32(len(comp)),
					IndexInBlk:  uint16(idx),
				})
			}
			blkOffset += uint64(len(comp))
			curBlk = curBlk[:0]
			blkDocs = blkDocs[:0]
			return nil
		}

		var hdr [14]byte
		for _, d := range docs {
			metaObj := struct {
				Key    string            `json:"k,omitempty"`
				Fields map[string]string `json:"f,omitempty"`
			}{Key: d.Key, Fields: d.Fields}
			metaBytes, _ := json.Marshal(metaObj)
			if string(metaBytes) == "{}" {
				metaBytes = nil
			}
			rawTotal += int64(len(d.Payload) + len(metaBytes))

			binary.LittleEndian.PutUint64(hdr[0:8], d.ID)
			binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(d.Payload)))
			binary.LittleEndian.PutUint16(hdr[12:14], uint16(len(metaBytes)))
			curBlk = append(curBlk, hdr[:]...)
			curBlk = append(curBlk, d.Payload...)
			curBlk = append(curBlk, metaBytes...)
			blkDocs = append(blkDocs, d)

			if len(curBlk) >= docBlockTargetBytes {
				if err := flushBlock(); err != nil {
					return nil, err
				}
			}
		}
		if err := flushBlock(); err != nil {
			return nil, err
		}
		if err := docsF.Sync(); err != nil {
			return nil, err
		}
		if err := docsF.Close(); err != nil {
			return nil, err
		}
		docsClosed = true
	} else {
		for _, d := range docs {
			rawTotal += int64(len(d.Payload))
			kh := uint64(0)
			if d.Key != "" {
				kh = HashKey(d.Key)
				keys = append(keys, keyLoc{KeyHash: kh, DocID: d.ID})
			}
			locs = append(locs, docLoc{DocID: d.ID, KeyHash: kh})
		}
	}

	// Write docidx.dat
	var docIdxBuf []byte
	var locRow [22]byte
	for _, l := range locs {
		binary.LittleEndian.PutUint64(locRow[0:8], l.DocID)
		binary.LittleEndian.PutUint64(locRow[8:16], l.BlockOffset)
		binary.LittleEndian.PutUint32(locRow[16:20], l.BlockLen)
		binary.LittleEndian.PutUint16(locRow[20:22], l.IndexInBlk)
		docIdxBuf = append(docIdxBuf, locRow[:]...)
	}
	docIdxComp := enc.EncodeAll(docIdxBuf, nil)
	if err := os.WriteFile(filepath.Join(tmpDir, "docidx.zst"), docIdxComp, 0644); err != nil {
		return nil, err
	}
	docIdxCompLen := int64(len(docIdxComp))

	// Write keyidx.zst (sorted by KeyHash for O(log N) key lookup)
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].KeyHash != keys[j].KeyHash {
			return keys[i].KeyHash < keys[j].KeyHash
		}
		return keys[i].DocID > keys[j].DocID
	})
	keyIdxBuf := make([]byte, 0, len(keys)*16)
	var kRow [16]byte
	for _, k := range keys {
		binary.LittleEndian.PutUint64(kRow[0:8], k.KeyHash)
		binary.LittleEndian.PutUint64(kRow[8:16], k.DocID)
		keyIdxBuf = append(keyIdxBuf, kRow[:]...)
	}
	keyIdxComp := enc.EncodeAll(keyIdxBuf, nil)
	if err := os.WriteFile(filepath.Join(tmpDir, "keyidx.zst"), keyIdxComp, 0644); err != nil {
		return nil, err
	}
	docIdxCompLen += int64(len(keyIdxComp))

	// 2. Write Bloom + Sorted Term Dictionary + Delta-Varint Postings (row / hybrid)
	var terms []string
	var postOff uint64
	var bloomBytes []byte
	var termsLen int64
	if layout != LayoutColumnar {
		terms = make([]string, 0, len(inverted))
		for t := range inverted {
			terms = append(terms, t)
		}
		sort.Strings(terms)

		bf := bloom.New(len(terms))
		postF, err := os.Create(filepath.Join(tmpDir, "postings.dat"))
		if err != nil {
			return nil, err
		}
		postClosed := false
		defer func() {
			if !postClosed {
				_ = postF.Close()
			}
		}()
		postW := bufio.NewWriterSize(postF, 1<<20)
		for _, term := range terms {
			bf.Add([]byte(term))
		}
		var base uint64
		if len(docs) > 0 {
			base = docs[0].ID
			for _, d := range docs {
				if d.ID < base {
					base = d.ID
				}
			}
		}
		dictLen, pl, err := writeTermDict(tmpDir, terms, inverted, base, postW, enc)
		if err != nil {
			return nil, err
		}
		postOff = uint64(pl)
		termsLen = dictLen
		if err := postW.Flush(); err != nil {
			return nil, err
		}
		if err := postF.Sync(); err != nil {
			return nil, err
		}
		if err := postF.Close(); err != nil {
			return nil, err
		}
		postClosed = true

		bloomBytes = bf.MarshalBinary()
		if err := os.WriteFile(filepath.Join(tmpDir, "bloom.bin"), bloomBytes, 0644); err != nil {
			return nil, err
		}
	}

	// 3. Write Columnar Zstd blocks + ZoneMaps (colmeta.json + columns.zst)
	var colBytes int64
	if layout != LayoutRow {
		colRows := make([]columnar.RowInput, len(docs))
		for i, d := range docs {
			colRows[i] = columnar.RowInput{
				DocID:   d.ID,
				Key:     d.Key,
				Fields:  d.Fields,
				Payload: d.Payload,
			}
		}
		var err error
		colBytes, err = columnar.Write(tmpDir, colRows)
		if err != nil {
			return nil, err
		}
	}

	compTotal := int64(blkOffset) + int64(postOff) + termsLen + docIdxCompLen + int64(len(bloomBytes)) + colBytes
	checksums, err := computeDirChecksums(tmpDir)
	if err != nil {
		return nil, err
	}
	meta := Meta{
		ID:              id,
		Layout:          layout,
		DocCount:        len(docs),
		TermCount:       len(terms),
		RawBytes:        rawTotal,
		CompressedBytes: compTotal,
		Checksums:       checksums,
	}
	metaBytes, _ := json.MarshalIndent(meta, "", "  ")
	if err := os.WriteFile(filepath.Join(tmpDir, "meta.json"), metaBytes, 0644); err != nil {
		return nil, err
	}
	if err := fsutil.SyncAllFiles(tmpDir); err != nil {
		return nil, err
	}
	if err := os.Rename(tmpDir, dir); err != nil {
		return nil, err
	}
	_ = fsutil.SyncDir(parentDir)
	committed = true
	return &meta, nil
}

// Open loads an immutable segment's Bloom filter, term dictionary, and doc index into memory.
func Open(dir string) (*Reader, error) {
	metaBytes, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err != nil {
		return nil, err
	}
	var meta Meta
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return nil, err
	}

	if meta.Layout == "" {
		meta.Layout = LayoutHybrid
	}
	for fname, wantCRC := range meta.Checksums {
		gotCRC, err := fileCRC32(filepath.Join(dir, fname))
		if err != nil {
			return nil, fmt.Errorf("verify checksum %s/%s: %w", dir, fname, err)
		}
		if gotCRC != wantCRC {
			return nil, fmt.Errorf("checksum mismatch in %s/%s: got %08x want %08x", dir, fname, gotCRC, wantCRC)
		}
	}

	dec, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}

	var bf *bloom.Filter
	var terms []termEntry
	var td *termDict
	if meta.Layout != LayoutColumnar {
		bfBytes, err := os.ReadFile(filepath.Join(dir, "bloom.bin"))
		if err != nil {
			dec.Close()
			return nil, err
		}
		bf, err = bloom.UnmarshalBinary(bfBytes)
		if err != nil {
			dec.Close()
			return nil, err
		}

		if _, err := os.Stat(filepath.Join(dir, termIdxFile)); err == nil {
			if td, err = openTermDict(dir, dec); err != nil {
				dec.Close()
				return nil, err
			}
		} else {
			dictComp, err := os.ReadFile(filepath.Join(dir, "terms.zst"))
			if err != nil {
				dec.Close()
				return nil, err
			}
			dictRaw, err := dec.DecodeAll(dictComp, nil)
			if err != nil {
				dec.Close()
				return nil, err
			}
			terms = make([]termEntry, 0, meta.TermCount)
			for pos := 0; pos+2 <= len(dictRaw); {
				tLen := int(binary.LittleEndian.Uint16(dictRaw[pos : pos+2]))
				pos += 2
				if pos+tLen+16 > len(dictRaw) {
					break
				}
				term := string(dictRaw[pos : pos+tLen])
				pos += tLen
				off := binary.LittleEndian.Uint64(dictRaw[pos : pos+8])
				length := binary.LittleEndian.Uint32(dictRaw[pos+8 : pos+12])
				df := binary.LittleEndian.Uint32(dictRaw[pos+12 : pos+16])
				pos += 16
				terms = append(terms, termEntry{Term: term, Offset: off, Length: length, DF: df})
			}
		}
	}

	idxComp, err := os.ReadFile(filepath.Join(dir, "docidx.zst"))
	if err != nil {
		dec.Close()
		return nil, err
	}
	idxRaw, err := dec.DecodeAll(idxComp, nil)
	if err != nil {
		dec.Close()
		return nil, err
	}
	locs := make([]docLoc, 0, len(idxRaw)/22)
	for pos := 0; pos+22 <= len(idxRaw); pos += 22 {
		locs = append(locs, docLoc{
			DocID:       binary.LittleEndian.Uint64(idxRaw[pos : pos+8]),
			BlockOffset: binary.LittleEndian.Uint64(idxRaw[pos+8 : pos+16]),
			BlockLen:    binary.LittleEndian.Uint32(idxRaw[pos+16 : pos+20]),
			IndexInBlk:  binary.LittleEndian.Uint16(idxRaw[pos+20 : pos+22]),
		})
	}

	var keyLocs []keyLoc
	if keyComp, err := os.ReadFile(filepath.Join(dir, "keyidx.zst")); err == nil {
		if keyRaw, err := dec.DecodeAll(keyComp, nil); err == nil {
			keyLocs = make([]keyLoc, 0, len(keyRaw)/16)
			for p := 0; p+16 <= len(keyRaw); p += 16 {
				keyLocs = append(keyLocs, keyLoc{
					KeyHash: binary.LittleEndian.Uint64(keyRaw[p : p+8]),
					DocID:   binary.LittleEndian.Uint64(keyRaw[p+8 : p+16]),
				})
			}
		}
	}

	var postF, docsF *os.File
	if meta.Layout != LayoutColumnar {
		postF, err = os.Open(filepath.Join(dir, "postings.dat"))
		if err != nil {
			td.close()
			dec.Close()
			return nil, err
		}
		docsF, err = os.Open(filepath.Join(dir, "docs.zst"))
		if err != nil {
			_ = postF.Close()
			td.close()
			dec.Close()
			return nil, err
		}
	}

	dead := map[uint64]bool{}
	tombPath := filepath.Join(dir, "tombstones.bin")
	if tombRaw, err := os.ReadFile(tombPath); err == nil {
		validBytes := 0
		for p := 0; p+12 <= len(tombRaw); p += 12 {
			id := binary.LittleEndian.Uint64(tombRaw[p : p+8])
			wantCRC := binary.LittleEndian.Uint32(tombRaw[p+8 : p+12])
			if crc32.ChecksumIEEE(tombRaw[p:p+8]) != wantCRC {
				break
			}
			dead[id] = true
			validBytes = p + 12
		}
		if validBytes < len(tombRaw) {
			_ = os.Truncate(tombPath, int64(validBytes))
		}
	}

	var colsReader *columnar.Reader
	if meta.Layout != LayoutRow {
		colsReader, _ = columnar.Open(dir)
	}

	r := &Reader{
		Dir:     dir,
		Meta:    meta,
		Bloom:   bf,
		Terms:   terms,
		dict:    td,
		Docs:    locs,
		Keys:    keyLocs,
		Dead:    dead,
		Cols:    colsReader,
		postF:   postF,
		docsF:   docsF,
		zstdDec: dec,
	}
	if len(locs) > 0 {
		r.MinDocID = locs[0].DocID
		r.MaxDocID = locs[len(locs)-1].DocID
	}
	if len(keyLocs) > 0 {
		r.MinKeyHash = keyLocs[0].KeyHash
		r.MaxKeyHash = keyLocs[len(keyLocs)-1].KeyHash
	}
	r.refs.Store(1)
	return r, nil
}

// Acquire increments the reference count if the segment has not been closed yet.
// Callers must pair a successful Acquire with Release.
func (r *Reader) Acquire() bool {
	if r == nil {
		return false
	}
	for {
		cur := r.refs.Load()
		if cur <= 0 {
			return false
		}
		if r.refs.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// MarkObsolete marks this segment directory to be deleted once all active readers release it.
func (r *Reader) MarkObsolete() {
	if r != nil {
		r.obsolete.Store(true)
	}
}

// Release decrements the reference count and closes underlying file handles (and removes
// the directory if marked obsolete) when the last reference is dropped.
func (r *Reader) Release() {
	if r == nil {
		return
	}
	if r.refs.Add(-1) != 0 {
		return
	}
	if r.Cols != nil {
		r.Cols.Close()
		r.Cols = nil
	}
	if r.postF != nil {
		_ = r.postF.Close()
		r.postF = nil
	}
	r.dict.close()
	if r.docsF != nil {
		_ = r.docsF.Close()
		r.docsF = nil
	}
	if r.zstdDec != nil {
		r.zstdDec.Close()
		r.zstdDec = nil
	}
	if r.obsolete.Load() && r.Dir != "" {
		_ = os.RemoveAll(r.Dir)
	}
}

// Close drops the owner's initial reference to the segment.
func (r *Reader) Close() {
	r.Release()
}

// IsDeleted returns true if docID has been tombstoned in this segment.
func (r *Reader) IsDeleted(docID uint64) bool {
	r.deadMu.RLock()
	dead := r.Dead[docID]
	r.deadMu.RUnlock()
	return dead
}

// DeadCount returns the number of tombstoned documents in this segment.
func (r *Reader) DeadCount() int {
	r.deadMu.RLock()
	n := len(r.Dead)
	r.deadMu.RUnlock()
	return n
}

// LookupTerm checks Bloom filter first, then binary-searches Terms and decodes the posting list.
func (r *Reader) LookupTerm(term string) ([]posting.Entry, error) {
	if r.Bloom == nil || r.postF == nil {
		return nil, nil
	}
	if !r.Bloom.MayContain([]byte(term)) {
		return nil, nil
	}
	if r.dict != nil {
		entries, err := r.dict.lookup(term, r.postF)
		if err != nil {
			return nil, err
		}
		return r.dropDead(entries), nil
	}
	idx := sort.Search(len(r.Terms), func(i int) bool {
		return r.Terms[i].Term >= term
	})
	if idx >= len(r.Terms) || r.Terms[idx].Term != term {
		return nil, nil
	}
	te := r.Terms[idx]
	buf := make([]byte, te.Length)
	if _, err := r.postF.ReadAt(buf, int64(te.Offset)); err != nil {
		return nil, err
	}
	entries := posting.Decode(buf)
	r.deadMu.RLock()
	if len(r.Dead) == 0 {
		r.deadMu.RUnlock()
		return entries, nil
	}
	live := entries[:0]
	for _, e := range entries {
		if !r.Dead[e.DocID] {
			live = append(live, e)
		}
	}
	r.deadMu.RUnlock()
	return live, nil
}

func (r *Reader) dropDead(entries []posting.Entry) []posting.Entry {
	r.deadMu.RLock()
	defer r.deadMu.RUnlock()
	if len(r.Dead) == 0 {
		return entries
	}
	live := entries[:0]
	for _, e := range entries {
		if !r.Dead[e.DocID] {
			live = append(live, e)
		}
	}
	return live
}

// LookupPrefix returns unioned postings for all terms starting with prefix.
func (r *Reader) LookupPrefix(prefix string) ([]posting.Entry, error) {
	if r.dict != nil && r.postF != nil {
		acc, err := r.dict.lookupPrefix(prefix, r.postF)
		if err != nil {
			return nil, err
		}
		return r.dropDead(acc), nil
	}
	if r.postF == nil || len(r.Terms) == 0 {
		return nil, nil
	}
	idx := sort.Search(len(r.Terms), func(i int) bool {
		return r.Terms[i].Term >= prefix
	})
	var acc []posting.Entry
	for i := idx; i < len(r.Terms) && strings.HasPrefix(r.Terms[i].Term, prefix); i++ {
		te := r.Terms[i]
		buf := make([]byte, te.Length)
		if _, err := r.postF.ReadAt(buf, int64(te.Offset)); err != nil {
			return nil, err
		}
		acc = posting.Union(acc, posting.Decode(buf))
	}
	r.deadMu.RLock()
	if len(r.Dead) == 0 {
		r.deadMu.RUnlock()
		return acc, nil
	}
	live := acc[:0]
	for _, e := range acc {
		if !r.Dead[e.DocID] {
			live = append(live, e)
		}
	}
	r.deadMu.RUnlock()
	return live, nil
}

// GetDoc binary-searches docidx.dat and decompresses only the single Zstd block holding docID.
func (r *Reader) GetDoc(docID uint64) (*Document, bool, error) {
	if r.docsF == nil || len(r.Docs) == 0 || docID < r.MinDocID || docID > r.MaxDocID || r.IsDeleted(docID) {
		return nil, false, nil
	}
	idx := sort.Search(len(r.Docs), func(i int) bool {
		return r.Docs[i].DocID >= docID
	})
	if idx >= len(r.Docs) || r.Docs[idx].DocID != docID {
		return nil, false, nil
	}
	loc := r.Docs[idx]
	comp := make([]byte, loc.BlockLen)
	if _, err := r.docsF.ReadAt(comp, int64(loc.BlockOffset)); err != nil {
		return nil, false, err
	}
	raw, err := r.zstdDec.DecodeAll(comp, nil)
	if err != nil {
		return nil, false, fmt.Errorf("zstd decode: %w", err)
	}
	pos := 0
	for i := uint16(0); i <= loc.IndexInBlk; i++ {
		if pos+14 > len(raw) {
			return nil, false, fmt.Errorf("corrupt doc block")
		}
		id := binary.LittleEndian.Uint64(raw[pos : pos+8])
		pLen := int(binary.LittleEndian.Uint32(raw[pos+8 : pos+12]))
		mLen := int(binary.LittleEndian.Uint16(raw[pos+12 : pos+14]))
		pos += 14
		if pos+pLen+mLen > len(raw) {
			return nil, false, fmt.Errorf("corrupt doc entry")
		}
		if i == loc.IndexInBlk {
			payload := append([]byte(nil), raw[pos:pos+pLen]...)
			doc := &Document{ID: id, Payload: payload}
			if mLen > 0 {
				var metaObj struct {
					Key    string            `json:"k"`
					Fields map[string]string `json:"f"`
				}
				if json.Unmarshal(raw[pos+pLen:pos+pLen+mLen], &metaObj) == nil {
					doc.Key = metaObj.Key
					doc.Fields = metaObj.Fields
				}
			}
			return doc, true, nil
		}
		pos += pLen + mLen
	}
	return nil, false, nil
}

// GetDocsBatch retrieves multiple documents in a single pass, decompressing each
// shared 32KB Zstd block at most once instead of once per hit.
func (r *Reader) GetDocsBatch(docIDs []uint64) (map[uint64]*Document, error) {
	if r.docsF == nil || len(docIDs) == 0 || len(r.Docs) == 0 {
		return nil, nil
	}
	type blkReq struct {
		loc docLoc
	}
	byBlock := make(map[uint64][]docLoc, len(docIDs))
	blockOrder := make([]uint64, 0, len(docIDs))
	for _, id := range docIDs {
		if id < r.MinDocID || id > r.MaxDocID || r.IsDeleted(id) {
			continue
		}
		idx := sort.Search(len(r.Docs), func(i int) bool {
			return r.Docs[i].DocID >= id
		})
		if idx >= len(r.Docs) || r.Docs[idx].DocID != id {
			continue
		}
		loc := r.Docs[idx]
		if _, seen := byBlock[loc.BlockOffset]; !seen {
			blockOrder = append(blockOrder, loc.BlockOffset)
		}
		byBlock[loc.BlockOffset] = append(byBlock[loc.BlockOffset], loc)
	}

	out := make(map[uint64]*Document, len(docIDs))
	var compBuf, rawBuf []byte
	for _, off := range blockOrder {
		reqs := byBlock[off]
		blkLen := reqs[0].BlockLen
		if cap(compBuf) < int(blkLen) {
			compBuf = make([]byte, blkLen)
		} else {
			compBuf = compBuf[:blkLen]
		}
		if _, err := r.docsF.ReadAt(compBuf, int64(off)); err != nil {
			return nil, err
		}
		var err error
		rawBuf, err = r.zstdDec.DecodeAll(compBuf, rawBuf[:0])
		if err != nil {
			return nil, fmt.Errorf("zstd decode: %w", err)
		}

		wantIdx := make(map[uint16]bool, len(reqs))
		var maxIdx uint16
		for _, req := range reqs {
			wantIdx[req.IndexInBlk] = true
			if req.IndexInBlk > maxIdx {
				maxIdx = req.IndexInBlk
			}
		}

		pos := 0
		for i := uint16(0); i <= maxIdx && pos+14 <= len(rawBuf); i++ {
			id := binary.LittleEndian.Uint64(rawBuf[pos : pos+8])
			pLen := int(binary.LittleEndian.Uint32(rawBuf[pos+8 : pos+12]))
			mLen := int(binary.LittleEndian.Uint16(rawBuf[pos+12 : pos+14]))
			pos += 14
			if pos+pLen+mLen > len(rawBuf) {
				break
			}
			if wantIdx[i] && !r.IsDeleted(id) {
				payload := append([]byte(nil), rawBuf[pos:pos+pLen]...)
				doc := &Document{ID: id, Payload: payload}
				if mLen > 0 {
					var metaObj struct {
						Key    string            `json:"k"`
						Fields map[string]string `json:"f"`
					}
					if json.Unmarshal(rawBuf[pos+pLen:pos+pLen+mLen], &metaObj) == nil {
						doc.Key = metaObj.Key
						doc.Fields = metaObj.Fields
					}
				}
				out[id] = doc
			}
			pos += pLen + mLen
		}
	}
	return out, nil
}

// FindDocIDByKey searches Keys by KeyHash and verifies exact key match to handle hash collisions.
func (r *Reader) FindDocIDByKey(key string) (uint64, bool, error) {
	if key == "" || len(r.Keys) == 0 {
		return 0, false, nil
	}
	kh := HashKey(key)
	if kh < r.MinKeyHash || kh > r.MaxKeyHash {
		return 0, false, nil
	}
	idx := sort.Search(len(r.Keys), func(i int) bool {
		return r.Keys[i].KeyHash >= kh
	})
	for i := idx; i < len(r.Keys) && r.Keys[i].KeyHash == kh; i++ {
		did := r.Keys[i].DocID
		if r.IsDeleted(did) {
			continue
		}
		d, ok, err := r.GetDoc(did)
		if err != nil {
			return 0, false, err
		}
		if ok && d.Key == key {
			return did, true, nil
		}
	}
	return 0, false, nil
}

// HasDoc returns true if docID exists in this segment's doc index.
func (r *Reader) HasDoc(docID uint64) bool {
	if len(r.Docs) == 0 || docID < r.MinDocID || docID > r.MaxDocID {
		return false
	}
	idx := sort.Search(len(r.Docs), func(i int) bool {
		return r.Docs[i].DocID >= docID
	})
	return idx < len(r.Docs) && r.Docs[idx].DocID == docID
}

// MarkDeletedMany tombstones every listed docID held by this segment, opening tombstones.bin once.
func (r *Reader) MarkDeletedMany(docIDs []uint64) error {
	var buf []byte
	r.deadMu.Lock()
	defer r.deadMu.Unlock()
	var marked []uint64
	for _, id := range docIDs {
		if !r.HasDoc(id) || r.Dead[id] {
			continue
		}
		var rec [12]byte
		binary.LittleEndian.PutUint64(rec[0:8], id)
		binary.LittleEndian.PutUint32(rec[8:12], crc32.ChecksumIEEE(rec[0:8]))
		buf = append(buf, rec[:]...)
		marked = append(marked, id)
	}
	if len(buf) == 0 {
		return nil
	}
	f, err := os.OpenFile(filepath.Join(r.Dir, "tombstones.bin"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	_, err = f.Write(buf)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	for _, id := range marked {
		r.Dead[id] = true
	}
	return nil
}

// MarkDeleted appends a CRC32-protected tombstone record to tombstones.bin for lazy purge on Compaction.
func (r *Reader) MarkDeleted(docID uint64) error {
	if !r.HasDoc(docID) {
		return nil
	}
	r.deadMu.Lock()
	if r.Dead[docID] {
		r.deadMu.Unlock()
		return nil
	}
	r.Dead[docID] = true
	f, err := os.OpenFile(filepath.Join(r.Dir, "tombstones.bin"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		r.deadMu.Unlock()
		return err
	}
	var buf [12]byte
	binary.LittleEndian.PutUint64(buf[0:8], docID)
	binary.LittleEndian.PutUint32(buf[8:12], crc32.ChecksumIEEE(buf[0:8]))
	_, err = f.Write(buf[:])
	_ = f.Close()
	r.deadMu.Unlock()
	return err
}

func fileCRC32(path string) (uint32, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	h := crc32.NewIEEE()
	if _, err := io.Copy(h, f); err != nil {
		return 0, err
	}
	return h.Sum32(), nil
}

func computeDirChecksums(dir string) (map[string]uint32, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	out := make(map[string]uint32, len(entries))
	for _, e := range entries {
		if e.IsDir() || e.Name() == "meta.json" || e.Name() == "tombstones.bin" {
			continue
		}
		sum, err := fileCRC32(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		out[e.Name()] = sum
	}
	return out, nil
}

// AllLiveDocs decompresses all blocks sequentially (used during Compaction).
// DocsFrom returns the live documents with id >= from, reading only the blocks that hold them.
func (r *Reader) DocsFrom(from uint64) ([]Document, error) {
	if from > r.MaxDocID {
		return nil, nil
	}
	if r.docsF == nil || from <= r.MinDocID {
		all, err := r.AllLiveDocs()
		if err != nil {
			return nil, err
		}
		out := all[:0]
		for _, d := range all {
			if d.ID >= from {
				out = append(out, d)
			}
		}
		return out, nil
	}
	i := sort.Search(len(r.Docs), func(i int) bool { return r.Docs[i].DocID >= from })
	ids := make([]uint64, 0, len(r.Docs)-i)
	for ; i < len(r.Docs); i++ {
		ids = append(ids, r.Docs[i].DocID)
	}
	m, err := r.GetDocsBatch(ids)
	if err != nil {
		return nil, err
	}
	out := make([]Document, 0, len(m))
	for _, id := range ids {
		if d, ok := m[id]; ok {
			out = append(out, *d)
		}
	}
	return out, nil
}

func (r *Reader) AllLiveDocs() ([]Document, error) {
	if r.docsF == nil {
		return r.allLiveDocsFromColumnar()
	}
	var out []Document
	seenBlk := map[uint64]bool{}
	for _, loc := range r.Docs {
		if seenBlk[loc.BlockOffset] {
			continue
		}
		seenBlk[loc.BlockOffset] = true
		comp := make([]byte, loc.BlockLen)
		if _, err := r.docsF.ReadAt(comp, int64(loc.BlockOffset)); err != nil {
			return nil, err
		}
		raw, err := r.zstdDec.DecodeAll(comp, nil)
		if err != nil {
			return nil, err
		}
		for pos := 0; pos+14 <= len(raw); {
			id := binary.LittleEndian.Uint64(raw[pos : pos+8])
			pLen := int(binary.LittleEndian.Uint32(raw[pos+8 : pos+12]))
			mLen := int(binary.LittleEndian.Uint16(raw[pos+12 : pos+14]))
			pos += 14
			if pos+pLen+mLen > len(raw) {
				break
			}
			if !r.IsDeleted(id) {
				doc := Document{ID: id, Payload: append([]byte(nil), raw[pos:pos+pLen]...)}
				if mLen > 0 {
					var metaObj struct {
						Key    string            `json:"k"`
						Fields map[string]string `json:"f"`
					}
					if json.Unmarshal(raw[pos+pLen:pos+pLen+mLen], &metaObj) == nil {
						doc.Key = metaObj.Key
						doc.Fields = metaObj.Fields
					}
				}
				out = append(out, doc)
			}
			pos += pLen + mLen
		}
	}
	return out, nil
}

func (r *Reader) allLiveDocsFromColumnar() ([]Document, error) {
	if r.Cols == nil {
		return nil, nil
	}
	out := make([]Document, 0, len(r.Docs))
	colCache := map[string]*columnar.ColumnData{}
	for _, name := range r.Cols.ColumnNames() {
		if cd, err := r.Cols.ReadColumn(name); err == nil {
			colCache[name] = cd
		}
	}
	for i, loc := range r.Docs {
		if r.IsDeleted(loc.DocID) {
			continue
		}
		fields := make(map[string]string, len(colCache))
		for name, cd := range colCache {
			if val, ok := cd.ValueAt(i); ok {
				fields[name] = val
			}
		}
		out = append(out, Document{
			ID:     loc.DocID,
			Fields: fields,
		})
	}
	return out, nil
}
