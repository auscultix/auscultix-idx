// Package appendlog implements a pure Append-Only (WORM) big-data storage and
// inverted-index engine optimized for maximum sequential write throughput, high Zstd
// compression, zero tombstone overhead, and SHA-256 hash-chained segment integrity.
package appendlog

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"auscultix-idx/pkg/fsutil"
	"auscultix-idx/pkg/posting"
	"auscultix-idx/pkg/segment"
	"auscultix-idx/pkg/store"
	"auscultix-idx/pkg/tokenizer"
)

const defaultPartDocs = 20000

type Options struct {
	PartThresholdDocs  int
	PartThresholdBytes int64
	Layout             segment.Layout
	SyncPolicy         fsutil.SyncPolicy
	FullText           string
}

type ChainLink struct {
	PartID   string `json:"partId"`
	PrevHash string `json:"prevHash"`
	PartHash string `json:"partHash"`
	DocCount int    `json:"docCount"`
}

type RecordInput struct {
	Key     string
	Payload []byte
	Fields  map[string]string
}

type Log struct {
	text     tokenizer.Selection
	mu       sync.RWMutex
	dir      string
	opts     Options
	lock     *fsutil.Lock
	walF     *os.File
	nextSeq  uint64
	memDocs  []segment.Document
	memIndex map[string][]posting.Entry
	memBytes int64
	parts    []*segment.Reader
	partSeq  int
	chain    []ChainLink
}

func Open(dir string, opts Options) (*Log, error) {
	if opts.PartThresholdDocs <= 0 {
		opts.PartThresholdDocs = defaultPartDocs
	}
	partsRoot := filepath.Join(dir, "parts")
	if err := os.MkdirAll(partsRoot, 0755); err != nil {
		return nil, err
	}
	lock, err := fsutil.AcquireLock(filepath.Join(dir, "LOCK"))
	if err != nil {
		return nil, err
	}

	fsutil.CleanupTempEntries(dir)
	fsutil.CleanupTempEntries(partsRoot)

	l := &Log{
		text:     tokenizer.Select(opts.FullText),
		dir:      dir,
		opts:     opts,
		lock:     lock,
		nextSeq:  1,
		memIndex: map[string][]posting.Entry{},
	}

	cleanupOnErr := func() {
		for _, r := range l.parts {
			r.Close()
		}
		if l.lock != nil {
			_ = l.lock.Release()
		}
	}

	chainPath := filepath.Join(dir, "chain.json")
	committedParts := map[string]bool{}
	hasChain := false
	if chainRaw, err := os.ReadFile(chainPath); err == nil {
		if err := json.Unmarshal(chainRaw, &l.chain); err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("corrupt chain.json: %w", err)
		}
		hasChain = true
		for _, link := range l.chain {
			committedParts[link.PartID] = true
		}
	} else if !os.IsNotExist(err) {
		cleanupOnErr()
		return nil, fmt.Errorf("read chain.json: %w", err)
	}

	entries, err := os.ReadDir(partsRoot)
	if err != nil {
		cleanupOnErr()
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "part-") {
			continue
		}
		if hasChain && !committedParts[e.Name()] {
			// Uncommitted part from interrupted seal before atomic chain.json write
			_ = os.RemoveAll(filepath.Join(partsRoot, e.Name()))
			continue
		}
		r, err := segment.Open(filepath.Join(partsRoot, e.Name()))
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("open part %s: %w", e.Name(), err)
		}
		l.parts = append(l.parts, r)
		var seq int
		_, _ = fmt.Sscanf(e.Name(), "part-%d", &seq)
		if seq > l.partSeq {
			l.partSeq = seq
		}
		if len(r.Docs) > 0 {
			last := r.Docs[len(r.Docs)-1].DocID
			if last >= l.nextSeq {
				l.nextSeq = last + 1
			}
		}
	}

	// Replay legacy append.wal and active generational WAL files (> l.partSeq);
	// remove older WAL files already sealed in chain.json.
	if err := l.replayWAL(filepath.Join(dir, "append.wal")); err != nil {
		cleanupOnErr()
		return nil, err
	}
	if walEntries, err := os.ReadDir(dir); err == nil {
		var walFiles []string
		for _, e := range walEntries {
			if e.IsDir() || !strings.HasPrefix(e.Name(), "append-") || !strings.HasSuffix(e.Name(), ".wal") {
				continue
			}
			var seq int
			if _, err := fmt.Sscanf(e.Name(), "append-%d.wal", &seq); err == nil {
				if seq <= l.partSeq {
					_ = os.Remove(filepath.Join(dir, e.Name()))
					continue
				}
				walFiles = append(walFiles, e.Name())
			}
		}
		sort.Strings(walFiles)
		for _, wfName := range walFiles {
			if err := l.replayWAL(filepath.Join(dir, wfName)); err != nil {
				cleanupOnErr()
				return nil, err
			}
		}
	}

	walPath := filepath.Join(dir, fmt.Sprintf("append-%06d.wal", l.partSeq+1))
	wf, err := os.OpenFile(walPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		cleanupOnErr()
		return nil, err
	}
	l.walF = wf
	return l, nil
}

func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.walF != nil {
		_ = l.walF.Close()
		l.walF = nil
	}
	for _, r := range l.parts {
		r.Close()
	}
	l.parts = nil
	if l.lock != nil {
		_ = l.lock.Release()
		l.lock = nil
	}
	return nil
}

// Append writes a single immutable unstructured record and returns its monotonic sequence ID.
func (l *Log) Append(key string, payload []byte, fields map[string]string) (uint64, error) {
	ids, err := l.AppendBatch([]RecordInput{{Key: key, Payload: payload, Fields: fields}})
	if err != nil {
		return 0, err
	}
	return ids[0], nil
}

// AppendBatch writes multiple records in a single lock/WAL batch for maximum throughput.
func (l *Log) AppendBatch(items []RecordInput) ([]uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	ids := make([]uint64, 0, len(items))
	var walBuf []byte
	for _, it := range items {
		seq := l.nextSeq
		l.nextSeq++
		doc := segment.Document{
			ID:      seq,
			Key:     it.Key,
			Fields:  it.Fields,
			Payload: append([]byte(nil), it.Payload...),
		}
		recBytes, err := json.Marshal(doc)
		if err != nil {
			return nil, err
		}
		var hdr [8]byte
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(recBytes)))
		binary.LittleEndian.PutUint32(hdr[4:8], crc32.ChecksumIEEE(recBytes))
		walBuf = append(walBuf, hdr[:]...)
		walBuf = append(walBuf, recBytes...)

		l.applyAppend(doc)
		ids = append(ids, seq)
	}
	if l.walF != nil && len(walBuf) > 0 {
		if _, err := l.walF.Write(walBuf); err != nil {
			return nil, err
		}
		if l.opts.SyncPolicy == fsutil.SyncAlways || l.opts.SyncPolicy == fsutil.SyncBatch {
			if err := l.walF.Sync(); err != nil {
				return nil, err
			}
		}
	}
	if len(l.memDocs) >= l.opts.PartThresholdDocs || (l.opts.PartThresholdBytes > 0 && l.memBytes >= l.opts.PartThresholdBytes) {
		if err := l.sealPartLocked(); err != nil {
			return ids, err
		}
	}
	return ids, nil
}

// Seal flushes buffered records into a sealed, hash-chained immutable Zstd part.
func (l *Log) Seal() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sealPartLocked()
}

func (l *Log) sealPartLocked() error {
	if len(l.memDocs) == 0 {
		return nil
	}
	l.partSeq++
	partID := fmt.Sprintf("part-%06d", l.partSeq)
	partDir := filepath.Join(l.dir, "parts", partID)

	meta, err := segment.WriteWithOptions(partDir, partID, l.memDocs, l.memIndex, l.opts.Layout)
	if err != nil {
		return err
	}
	r, err := segment.Open(partDir)
	if err != nil {
		return err
	}
	l.parts = append(l.parts, r)

	prevHash := "GENESIS"
	if len(l.chain) > 0 {
		prevHash = l.chain[len(l.chain)-1].PartHash
	}
	partHash, err := hashPartDir(partDir, prevHash)
	if err != nil {
		return err
	}
	l.chain = append(l.chain, ChainLink{
		PartID:   partID,
		PrevHash: prevHash,
		PartHash: partHash,
		DocCount: meta.DocCount,
	})
	chainBytes, _ := json.MarshalIndent(l.chain, "", "  ")
	if err := fsutil.WriteFileAtomic(filepath.Join(l.dir, "chain.json"), chainBytes, 0644); err != nil {
		return err
	}

	l.memDocs = nil
	l.memIndex = map[string][]posting.Entry{}
	l.memBytes = 0
	if l.walF != nil {
		if l.opts.SyncPolicy == fsutil.SyncBatch || l.opts.SyncPolicy == fsutil.SyncAlways {
			_ = l.walF.Sync()
		}
		_ = l.walF.Close()
	}
	newWalPath := filepath.Join(l.dir, fmt.Sprintf("append-%06d.wal", l.partSeq+1))
	wf, err := os.OpenFile(newWalPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	l.walF = wf
	_ = os.Remove(filepath.Join(l.dir, "append.wal"))
	_ = os.Remove(filepath.Join(l.dir, fmt.Sprintf("append-%06d.wal", l.partSeq)))
	return nil
}

// VerifyIntegrity validates the SHA-256 hash chain across all sealed parts.
func (l *Log) VerifyIntegrity() (bool, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	prev := "GENESIS"
	for _, link := range l.chain {
		if link.PrevHash != prev {
			return false, fmt.Errorf("chain break at %s: prev=%s want=%s", link.PartID, link.PrevHash, prev)
		}
		got, err := hashPartDir(filepath.Join(l.dir, "parts", link.PartID), prev)
		if err != nil {
			return false, err
		}
		if got != link.PartHash {
			return false, fmt.Errorf("tampered part %s: hash=%s want=%s", link.PartID, got, link.PartHash)
		}
		prev = got
	}
	return true, nil
}

func (l *Log) Get(seqID uint64) (*segment.Document, bool, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.getLocked(seqID)
}

func (l *Log) getLocked(seqID uint64) (*segment.Document, bool, error) {
	if len(l.memDocs) > 0 {
		idx := sort.Search(len(l.memDocs), func(i int) bool { return l.memDocs[i].ID >= seqID })
		if idx < len(l.memDocs) && l.memDocs[idx].ID == seqID {
			cp := l.memDocs[idx]
			return &cp, true, nil
		}
	}
	for i := len(l.parts) - 1; i >= 0; i-- {
		if d, ok, err := l.parts[i].GetDoc(seqID); err == nil && ok {
			return d, true, nil
		}
	}
	return nil, false, nil
}

func (l *Log) Search(query string, limit int, loadPayload bool) ([]store.SearchHit, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if limit == 0 {
		limit = 50
	}
	tokens := strings.Fields(strings.ToLower(strings.TrimSpace(query)))
	if len(tokens) == 0 {
		return nil, nil
	}

	var result []posting.Entry
	hasBase := false
	nextOr := false

	for _, rawTok := range tokens {
		if rawTok == "or" {
			nextOr = true
			continue
		}
		if rawTok == "and" {
			continue
		}
		negate := false
		tok := rawTok
		if strings.HasPrefix(tok, "-") && len(tok) > 1 {
			negate = true
			tok = tok[1:]
		}
		isPrefix := false
		if strings.HasSuffix(tok, "*") && len(tok) > 1 {
			isPrefix = true
			tok = tok[:len(tok)-1]
		}

		var entries []posting.Entry
		if isPrefix {
			for k, list := range l.memIndex {
				if strings.HasPrefix(k, tok) {
					entries = posting.Union(entries, list)
				}
			}
			for _, p := range l.parts {
				pe, err := p.LookupPrefix(tok)
				if err != nil {
					return nil, err
				}
				entries = posting.Union(entries, pe)
			}
		} else {
			if list, ok := l.memIndex[tok]; ok {
				entries = posting.Union(entries, list)
			}
			for _, p := range l.parts {
				pe, err := p.LookupTerm(tok)
				if err != nil {
					return nil, err
				}
				entries = posting.Union(entries, pe)
			}
		}

		if negate {
			if hasBase {
				result = posting.Difference(result, entries)
			}
			continue
		}
		if !hasBase {
			result = entries
			hasBase = true
		} else if nextOr {
			result = posting.Union(result, entries)
			nextOr = false
		} else {
			result = posting.Intersect(result, entries)
		}
	}

	sort.Slice(result, func(i, j int) bool {
		if result[i].Freq != result[j].Freq {
			return result[i].Freq > result[j].Freq
		}
		return result[i].DocID > result[j].DocID // newest first for append logs
	})

	if limit > 0 && len(result) > limit {
		result = result[:limit]
	}

	hits := make([]store.SearchHit, 0, len(result))
	if !loadPayload {
		for _, e := range result {
			hits = append(hits, store.SearchHit{DocID: e.DocID, Score: e.Freq})
		}
		return hits, nil
	}

	docMap := make(map[uint64]*segment.Document, len(result))
	var needIDs []uint64
	for _, e := range result {
		if len(l.memDocs) > 0 {
			idx := sort.Search(len(l.memDocs), func(i int) bool { return l.memDocs[i].ID >= e.DocID })
			if idx < len(l.memDocs) && l.memDocs[idx].ID == e.DocID {
				cp := l.memDocs[idx]
				docMap[e.DocID] = &cp
				continue
			}
		}
		needIDs = append(needIDs, e.DocID)
	}
	for i := len(l.parts) - 1; i >= 0 && len(needIDs) > 0; i-- {
		batch, err := l.parts[i].GetDocsBatch(needIDs)
		if err != nil {
			return nil, err
		}
		if len(batch) == 0 {
			continue
		}
		rem := needIDs[:0]
		for _, id := range needIDs {
			if d, ok := batch[id]; ok {
				docMap[id] = d
			} else {
				rem = append(rem, id)
			}
		}
		needIDs = rem
	}
	for _, e := range result {
		hit := store.SearchHit{DocID: e.DocID, Score: e.Freq}
		if d, ok := docMap[e.DocID]; ok {
			hit.Key = d.Key
			hit.Fields = d.Fields
			hit.Payload = d.Payload
		}
		hits = append(hits, hit)
	}
	return hits, nil
}

// AllDocs returns all records across MemTable and sealed parts.
func (l *Log) AllDocs() ([]segment.Document, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	var out []segment.Document
	for _, p := range l.parts {
		live, err := p.AllLiveDocs()
		if err != nil {
			return nil, err
		}
		out = append(out, live...)
	}
	out = append(out, l.memDocs...)
	return out, nil
}

func (l *Log) SegmentsSnapshot() ([]*segment.Reader, []segment.Document) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	cp := make([]*segment.Reader, 0, len(l.parts))
	for _, p := range l.parts {
		if p.Acquire() {
			cp = append(cp, p)
		}
	}
	return cp, append([]segment.Document(nil), l.memDocs...)
}

func (l *Log) Stats() store.Stats {
	l.mu.RLock()
	defer l.mu.RUnlock()

	st := store.Stats{
		NextDocID:    l.nextSeq,
		MemDocs:      len(l.memDocs),
		SegmentCount: len(l.parts),
	}
	for _, d := range l.memDocs {
		st.TotalDocs++
		st.RawBytes += int64(len(d.Payload))
	}
	for _, p := range l.parts {
		st.TotalDocs += p.Meta.DocCount
		st.TotalTerms += p.Meta.TermCount
		st.RawBytes += p.Meta.RawBytes
		st.CompressedBytes += p.Meta.CompressedBytes
	}
	if st.CompressedBytes > 0 {
		st.CompressionRate = float64(st.RawBytes) / float64(st.CompressedBytes)
	}
	return st
}

func (l *Log) applyAppend(doc segment.Document) {
	l.memDocs = append(l.memDocs, doc)
	l.memBytes += int64(len(doc.Payload) + len(doc.Key))
	for k, v := range doc.Fields {
		l.memBytes += int64(len(k) + len(v))
	}
	for tok, freq := range tokenizer.TokenizeSelected(doc.Payload, doc.Fields, l.text) {
		l.memIndex[tok] = append(l.memIndex[tok], posting.Entry{DocID: doc.ID, Freq: freq})
	}
}

func (l *Log) replayWAL(walPath string) error {
	f, err := os.Open(walPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}

	var lastGoodOffset int64
	needTruncate := false
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			if err != io.EOF {
				needTruncate = true
			}
			break
		}
		length := int(binary.LittleEndian.Uint32(hdr[0:4]))
		wantCRC := binary.LittleEndian.Uint32(hdr[4:8])
		if length < 0 || length > 64*1024*1024 {
			needTruncate = true
			break
		}
		body := make([]byte, length)
		if _, err := io.ReadFull(f, body); err != nil {
			needTruncate = true
			break
		}
		if crc32.ChecksumIEEE(body) != wantCRC {
			needTruncate = true
			break
		}
		var doc segment.Document
		if json.Unmarshal(body, &doc) != nil {
			needTruncate = true
			break
		}
		lastGoodOffset += int64(8 + length)
		if doc.ID >= l.nextSeq {
			l.nextSeq = doc.ID + 1
		}
		l.applyAppend(doc)
	}
	_ = f.Close()
	if needTruncate {
		if err := os.Truncate(walPath, lastGoodOffset); err != nil {
			return err
		}
	}
	return nil
}

func hashPartDir(partDir, prevHash string) (string, error) {
	metaBytes, err := os.ReadFile(filepath.Join(partDir, "meta.json"))
	if err != nil {
		return "", err
	}
	var meta segment.Meta
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return "", err
	}
	if meta.Layout == "" {
		meta.Layout = segment.LayoutHybrid
	}

	files := []string{"meta.json", "docidx.zst"}
	if meta.Layout != segment.LayoutColumnar {
		files = append(files, "bloom.bin", "terms.zst", "postings.dat", "docs.zst")
	}
	if meta.Layout != segment.LayoutRow {
		files = append(files, "colmeta.json", "columns.zst")
	}

	h := sha256.New()
	_, _ = h.Write([]byte(prevHash))
	for _, name := range files {
		f, err := os.Open(filepath.Join(partDir, name))
		if err != nil {
			return "", err
		}
		_, copyErr := io.Copy(h, f)
		_ = f.Close()
		if copyErr != nil {
			return "", copyErr
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// GetMany returns the documents among ids, in ascending ID order.
// ProjectMany: see store.Store.ProjectMany.
func (l *Log) ProjectMany(ids []uint64, cols []string) ([]segment.Document, bool, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]segment.Document, 0, len(ids))
	var need []uint64
	for _, id := range ids {
		idx := sort.Search(len(l.memDocs), func(i int) bool { return l.memDocs[i].ID >= id })
		if idx < len(l.memDocs) && l.memDocs[idx].ID == id {
			out = append(out, l.memDocs[idx])
		} else {
			need = append(need, id)
		}
	}
	found, _, ok, err := segment.Project(l.parts, need, cols)
	if !ok || err != nil {
		return nil, false, err
	}
	out = append(out, found...)
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, true, nil
}

func (l *Log) GetMany(ids []uint64) ([]segment.Document, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]segment.Document, 0, len(ids))
	for _, id := range ids {
		d, ok, err := l.getLocked(id)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, *d)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// TextIndexed reports whether a column's text is in the full-text index.
func (l *Log) TextIndexed(col string) bool { return l.text.Has(col) }
