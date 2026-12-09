// Package segment implements immutable, Zstd-compressed inverted-index segments
// supporting unstructured payloads, Bloom filter pre-checks, delta-varint posting lists,
// and random-access block decompression for O(1)/O(log N) lookup.
package segment

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"auscultix-idx/pkg/bloom"
	"auscultix-idx/pkg/columnar"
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

type Meta struct {
	ID              string `json:"id"`
	DocCount        int    `json:"docCount"`
	TermCount       int    `json:"termCount"`
	RawBytes        int64  `json:"rawBytes"`
	CompressedBytes int64  `json:"compressedBytes"`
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
	Dir     string
	Meta    Meta
	Bloom   *bloom.Filter
	Terms   []termEntry
	Docs    []docLoc
	Keys    []keyLoc
	Dead    map[uint64]bool
	Cols    *columnar.Reader
	postF   *os.File
	docsF   *os.File
	zstdDec *zstd.Decoder
}

func HashKey(key string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= 1099511628211
	}
	return h
}

// Write builds an immutable segment at dir from sorted docs and term->postings map.
func Write(dir, id string, docs []Document, inverted map[string][]posting.Entry) (*Meta, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	sort.Slice(docs, func(i, j int) bool { return docs[i].ID < docs[j].ID })

	// 1. Write Zstd-compressed unstructured payload blocks + doc index
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedBetterCompression))
	if err != nil {
		return nil, err
	}
	defer enc.Close()

	docsF, err := os.Create(filepath.Join(dir, "docs.zst"))
	if err != nil {
		return nil, err
	}
	defer docsF.Close()

	var locs []docLoc
	var keys []keyLoc
	var rawTotal int64
	var curBlk []byte
	var blkDocs []Document
	var blkOffset uint64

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
	if err := os.WriteFile(filepath.Join(dir, "docidx.zst"), docIdxComp, 0644); err != nil {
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
	if err := os.WriteFile(filepath.Join(dir, "keyidx.zst"), keyIdxComp, 0644); err != nil {
		return nil, err
	}
	docIdxCompLen += int64(len(keyIdxComp))

	// 2. Write Bloom + Sorted Term Dictionary + Delta-Varint Postings
	terms := make([]string, 0, len(inverted))
	for t := range inverted {
		terms = append(terms, t)
	}
	sort.Strings(terms)

	bf := bloom.New(len(terms))
	postF, err := os.Create(filepath.Join(dir, "postings.dat"))
	if err != nil {
		return nil, err
	}
	defer postF.Close()

	var dictBuf []byte
	var postOff uint64
	var tmp8 [8]byte
	for _, term := range terms {
		bf.Add([]byte(term))
		plist := inverted[term]
		sort.Slice(plist, func(i, j int) bool { return plist[i].DocID < plist[j].DocID })
		encoded := posting.Encode(plist)
		if _, err := postF.Write(encoded); err != nil {
			return nil, err
		}

		// [termLen(2B)][term][offset(8B)][len(4B)][df(4B)]
		binary.LittleEndian.PutUint16(tmp8[0:2], uint16(len(term)))
		dictBuf = append(dictBuf, tmp8[0:2]...)
		dictBuf = append(dictBuf, term...)
		binary.LittleEndian.PutUint64(tmp8[0:8], postOff)
		dictBuf = append(dictBuf, tmp8[0:8]...)
		binary.LittleEndian.PutUint32(tmp8[0:4], uint32(len(encoded)))
		dictBuf = append(dictBuf, tmp8[0:4]...)
		binary.LittleEndian.PutUint32(tmp8[0:4], uint32(len(plist)))
		dictBuf = append(dictBuf, tmp8[0:4]...)

		postOff += uint64(len(encoded))
	}

	bloomBytes := bf.MarshalBinary()
	termsComp := enc.EncodeAll(dictBuf, nil)
	if err := os.WriteFile(filepath.Join(dir, "bloom.bin"), bloomBytes, 0644); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(dir, "terms.zst"), termsComp, 0644); err != nil {
		return nil, err
	}

	// 3. Write Columnar Zstd blocks + ZoneMaps (colmeta.json + columns.zst)
	colRows := make([]columnar.RowInput, len(docs))
	for i, d := range docs {
		colRows[i] = columnar.RowInput{
			DocID:   d.ID,
			Key:     d.Key,
			Fields:  d.Fields,
			Payload: d.Payload,
		}
	}
	if _, err := columnar.Write(dir, colRows); err != nil {
		return nil, err
	}

	compTotal := int64(blkOffset) + int64(postOff) + int64(len(termsComp)) + docIdxCompLen + int64(len(bloomBytes))
	meta := Meta{
		ID:              id,
		DocCount:        len(docs),
		TermCount:       len(terms),
		RawBytes:        rawTotal,
		CompressedBytes: compTotal,
	}
	metaBytes, _ := json.MarshalIndent(meta, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "meta.json"), metaBytes, 0644); err != nil {
		return nil, err
	}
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

	bfBytes, err := os.ReadFile(filepath.Join(dir, "bloom.bin"))
	if err != nil {
		return nil, err
	}
	bf, err := bloom.UnmarshalBinary(bfBytes)
	if err != nil {
		return nil, err
	}

	dec, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}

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
	terms := make([]termEntry, 0, meta.TermCount)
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

	postF, err := os.Open(filepath.Join(dir, "postings.dat"))
	if err != nil {
		return nil, err
	}
	docsF, err := os.Open(filepath.Join(dir, "docs.zst"))
	if err != nil {
		_ = postF.Close()
		dec.Close()
		return nil, err
	}

	dead := map[uint64]bool{}
	if tombRaw, err := os.ReadFile(filepath.Join(dir, "tombstones.bin")); err == nil {
		for p := 0; p+8 <= len(tombRaw); p += 8 {
			dead[binary.LittleEndian.Uint64(tombRaw[p:p+8])] = true
		}
	}

	colsReader, _ := columnar.Open(dir)

	return &Reader{
		Dir:     dir,
		Meta:    meta,
		Bloom:   bf,
		Terms:   terms,
		Docs:    locs,
		Keys:    keyLocs,
		Dead:    dead,
		Cols:    colsReader,
		postF:   postF,
		docsF:   docsF,
		zstdDec: dec,
	}, nil
}

func (r *Reader) Close() {
	if r.Cols != nil {
		r.Cols.Close()
	}
	if r.postF != nil {
		_ = r.postF.Close()
	}
	if r.docsF != nil {
		_ = r.docsF.Close()
	}
	if r.zstdDec != nil {
		r.zstdDec.Close()
	}
}

// LookupTerm checks Bloom filter first, then binary-searches Terms and decodes the posting list.
func (r *Reader) LookupTerm(term string) ([]posting.Entry, error) {
	if !r.Bloom.MayContain([]byte(term)) {
		return nil, nil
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
	if len(r.Dead) == 0 {
		return entries, nil
	}
	live := entries[:0]
	for _, e := range entries {
		if !r.Dead[e.DocID] {
			live = append(live, e)
		}
	}
	return live, nil
}

// LookupPrefix returns unioned postings for all terms starting with prefix.
func (r *Reader) LookupPrefix(prefix string) ([]posting.Entry, error) {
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
	if len(r.Dead) == 0 {
		return acc, nil
	}
	live := acc[:0]
	for _, e := range acc {
		if !r.Dead[e.DocID] {
			live = append(live, e)
		}
	}
	return live, nil
}

// GetDoc binary-searches docidx.dat and decompresses only the single Zstd block holding docID.
func (r *Reader) GetDoc(docID uint64) (*Document, bool, error) {
	if r.Dead[docID] {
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

// FindDocIDByKey searches Keys by KeyHash and verifies exact key match to handle hash collisions.
func (r *Reader) FindDocIDByKey(key string) (uint64, bool, error) {
	if key == "" || len(r.Keys) == 0 {
		return 0, false, nil
	}
	kh := HashKey(key)
	idx := sort.Search(len(r.Keys), func(i int) bool {
		return r.Keys[i].KeyHash >= kh
	})
	for i := idx; i < len(r.Keys) && r.Keys[i].KeyHash == kh; i++ {
		did := r.Keys[i].DocID
		if r.Dead[did] {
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
	idx := sort.Search(len(r.Docs), func(i int) bool {
		return r.Docs[i].DocID >= docID
	})
	return idx < len(r.Docs) && r.Docs[idx].DocID == docID
}

// MarkDeleted appends docID to tombstones.bin for lazy purge on Compaction.
func (r *Reader) MarkDeleted(docID uint64) error {
	if r.Dead[docID] || !r.HasDoc(docID) {
		return nil
	}
	r.Dead[docID] = true
	f, err := os.OpenFile(filepath.Join(r.Dir, "tombstones.bin"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], docID)
	_, err = f.Write(buf[:])
	return err
}

// AllLiveDocs decompresses all blocks sequentially (used during Compaction).
func (r *Reader) AllLiveDocs() ([]Document, error) {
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
			if !r.Dead[id] {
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
