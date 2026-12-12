// Package store implements the high-speed LSM/inverted-index storage engine
// with CRC32-protected WAL, in-memory MemTable, immutable Zstd segments,
// background/manual Compaction, and boolean/prefix/field-scoped search.
package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"auscultix-idx/pkg/fsutil"
	"auscultix-idx/pkg/posting"
	"auscultix-idx/pkg/segment"
	"auscultix-idx/pkg/tokenizer"
)

const (
	defaultFlushDocs = 10000
	manifestVersion  = 1
)

type Manifest struct {
	Version  int      `json:"version"`
	SegSeq   int      `json:"segSeq"`
	WalSeq   int      `json:"walSeq,omitempty"`
	NextID   uint64   `json:"nextId"`
	Segments []string `json:"segments"`
}

type Options struct {
	FlushThresholdDocs   int
	FlushThresholdBytes  int64
	Layout               segment.Layout
	SyncPolicy           fsutil.SyncPolicy
	AutoCompactSegments  int
	AutoCompactDeadRatio float64
	FullText             string                    // which fields to put in the full-text index (tokenizer.Select)
	Analyzers            map[string]tokenizer.Spec // per-column tokenizing rules (column -> analyzer)
	// ReadOnly opens without the lock and changes no file: no WAL file, no clean-up, no repair.
	// For data that is only replaced whole, read by several processes at once. Writes are refused
	// by the caller (dsl.OpenCatalogReadOnly).
	ReadOnly bool
}

type BatchItem struct {
	Key     string
	Payload []byte
	Fields  map[string]string
}

type Stats struct {
	NextDocID       uint64  `json:"nextDocId"`
	MemDocs         int     `json:"memDocs"`
	SegmentCount    int     `json:"segmentCount"`
	TotalDocs       int     `json:"totalDocs"`
	TotalTerms      int     `json:"totalTerms"`
	RawBytes        int64   `json:"rawBytes"`
	CompressedBytes int64   `json:"compressedBytes"`
	CompressionRate float64 `json:"compressionRatio"` // RawBytes / CompressedBytes
}

type SearchHit struct {
	DocID   uint64            `json:"docId"`
	Score   uint32            `json:"score"`
	Key     string            `json:"key,omitempty"`
	Fields  map[string]string `json:"fields,omitempty"`
	Payload []byte            `json:"payload,omitempty"`
}

type Store struct {
	text       tokenizer.Config
	mu         sync.RWMutex
	compactMu  sync.Mutex
	compactWg  sync.WaitGroup
	compacting atomic.Bool
	closed     atomic.Bool
	walSyncMu  sync.Mutex
	walGroupMu sync.Mutex
	walWaiters []chan error
	walSyncing bool
	dir        string
	opts       Options
	lock       *fsutil.Lock
	walF       *os.File
	walSeq     int
	nextID     uint64
	memDocs    map[uint64]segment.Document
	memIndex   map[string][]posting.Entry
	memDead    map[uint64]bool
	memKeys    map[string]uint64
	memBytes   int64
	segments   []*segment.Reader
	segSeq     int
}

func Open(dir string, opts Options) (*Store, error) {
	textCfg, err := tokenizer.NewConfig(opts.FullText, opts.Analyzers)
	if err != nil {
		return nil, err
	}
	if opts.FlushThresholdDocs <= 0 {
		opts.FlushThresholdDocs = defaultFlushDocs
	}
	segRoot := filepath.Join(dir, "segments")
	var lock *fsutil.Lock
	if opts.ReadOnly {
		if _, err := os.Stat(segRoot); err != nil {
			return nil, err
		}
	} else {
		if err := os.MkdirAll(segRoot, 0755); err != nil {
			return nil, err
		}
		var err error
		if lock, err = fsutil.AcquireLock(filepath.Join(dir, "LOCK")); err != nil {
			return nil, err
		}
		fsutil.CleanupTempEntries(dir)
		fsutil.CleanupTempEntries(segRoot)
	}

	s := &Store{
		text:     textCfg,
		dir:      dir,
		opts:     opts,
		lock:     lock,
		walSeq:   1,
		nextID:   1,
		memDocs:  map[uint64]segment.Document{},
		memIndex: map[string][]posting.Entry{},
		memDead:  map[uint64]bool{},
		memKeys:  map[string]uint64{},
	}

	cleanupOnErr := func() {
		for _, r := range s.segments {
			r.Close()
		}
		if s.lock != nil {
			_ = s.lock.Release()
		}
	}

	// Load committed segments from MANIFEST.json if present, otherwise scan segments/ (legacy migration).
	manifestPath := filepath.Join(dir, "MANIFEST.json")
	if mRaw, err := os.ReadFile(manifestPath); err == nil {
		var m Manifest
		if err := json.Unmarshal(mRaw, &m); err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("corrupt MANIFEST.json: %w", err)
		}
		s.segSeq = m.SegSeq
		if m.WalSeq > s.walSeq {
			s.walSeq = m.WalSeq
		}
		if m.NextID > s.nextID {
			s.nextID = m.NextID
		}
		active := make(map[string]bool, len(m.Segments))
		for _, segName := range m.Segments {
			active[segName] = true
			r, err := segment.Open(filepath.Join(segRoot, segName))
			if err != nil {
				cleanupOnErr()
				return nil, fmt.Errorf("open manifest segment %s: %w", segName, err)
			}
			s.segments = append(s.segments, r)
			var seq int
			_, _ = fmt.Sscanf(segName, "seg-%d", &seq)
			if seq > s.segSeq {
				s.segSeq = seq
			}
			for _, d := range r.Docs {
				if d.DocID >= s.nextID {
					s.nextID = d.DocID + 1
				}
			}
		}
		// Garbage-collect orphan segments left behind by interrupted flush/compaction
		if entries, err := os.ReadDir(segRoot); err == nil && !opts.ReadOnly {
			for _, e := range entries {
				if e.IsDir() && strings.HasPrefix(e.Name(), "seg-") && !active[e.Name()] {
					_ = os.RemoveAll(filepath.Join(segRoot, e.Name()))
				}
			}
		}
	} else if !os.IsNotExist(err) {
		cleanupOnErr()
		return nil, fmt.Errorf("read MANIFEST.json: %w", err)
	} else {
		entries, err := os.ReadDir(segRoot)
		if err != nil {
			cleanupOnErr()
			return nil, err
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		for _, e := range entries {
			if !e.IsDir() || !strings.HasPrefix(e.Name(), "seg-") {
				continue
			}
			r, err := segment.Open(filepath.Join(segRoot, e.Name()))
			if err != nil {
				cleanupOnErr()
				return nil, fmt.Errorf("open segment %s: %w", e.Name(), err)
			}
			s.segments = append(s.segments, r)
			var seq int
			_, _ = fmt.Sscanf(e.Name(), "seg-%d", &seq)
			if seq > s.segSeq {
				s.segSeq = seq
			}
			for _, d := range r.Docs {
				if d.DocID >= s.nextID {
					s.nextID = d.DocID + 1
				}
			}
		}
		if len(s.segments) > 0 && !opts.ReadOnly {
			if err := s.writeManifestLocked(); err != nil {
				cleanupOnErr()
				return nil, err
			}
		}
	}

	// Replay legacy wal.log and active generational WAL files (>= s.walSeq);
	// remove older WAL files already committed in MANIFEST.json.
	if err := s.replayWAL(filepath.Join(dir, "wal.log")); err != nil {
		cleanupOnErr()
		return nil, err
	}
	if walEntries, err := os.ReadDir(dir); err == nil {
		var walFiles []string
		for _, e := range walEntries {
			if e.IsDir() || !strings.HasPrefix(e.Name(), "wal-") || !strings.HasSuffix(e.Name(), ".log") {
				continue
			}
			var seq int
			if _, err := fmt.Sscanf(e.Name(), "wal-%d.log", &seq); err == nil {
				if seq < s.walSeq {
					if !opts.ReadOnly {
						_ = os.Remove(filepath.Join(dir, e.Name()))
					}
					continue
				}
				walFiles = append(walFiles, e.Name())
			}
		}
		sort.Strings(walFiles)
		for _, wfName := range walFiles {
			if err := s.replayWAL(filepath.Join(dir, wfName)); err != nil {
				cleanupOnErr()
				return nil, err
			}
		}
	}

	if opts.ReadOnly {
		return s, nil
	}
	walPath := filepath.Join(dir, fmt.Sprintf("wal-%06d.log", s.walSeq))
	wf, err := os.OpenFile(walPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		cleanupOnErr()
		return nil, err
	}
	s.walF = wf
	return s, nil
}

func (s *Store) writeManifestLocked() error {
	names := make([]string, len(s.segments))
	for i, seg := range s.segments {
		names[i] = filepath.Base(seg.Dir)
	}
	m := Manifest{
		Version:  manifestVersion,
		SegSeq:   s.segSeq,
		WalSeq:   s.walSeq,
		NextID:   s.nextID,
		Segments: names,
	}
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return fsutil.WriteFileAtomic(filepath.Join(s.dir, "MANIFEST.json"), raw, 0644)
}

func (s *Store) Close() error {
	s.closed.Store(true)
	s.compactWg.Wait()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.walF != nil {
		_ = s.walF.Close()
		s.walF = nil
	}
	for _, r := range s.segments {
		r.Close()
	}
	s.segments = nil
	if s.lock != nil {
		_ = s.lock.Release()
		s.lock = nil
	}
	return nil
}

// Put stores or updates an unstructured payload (text, JSON, or binary) with optional metadata fields.
// If key is non-empty and already exists, the previous version is tombstoned (upsert semantics).
// Under SyncAlways, concurrent Put calls coalesce into a single Group Commit fsync.
func (s *Store) Put(key string, payload []byte, fields map[string]string) (uint64, error) {
	return s.put(key, payload, fields, true)
}

// PutDeferred is Put without waiting for the disk: the caller calls Sync once after a group of writes.
func (s *Store) PutDeferred(key string, payload []byte, fields map[string]string) (uint64, error) {
	return s.put(key, payload, fields, false)
}

// Sync makes the writes so far durable when the policy is "always" (the policy under which Put
// waits for the disk); other policies sync on flush. Concurrent callers share one fsync.
func (s *Store) Sync() error {
	if s.opts.SyncPolicy != fsutil.SyncAlways {
		return nil
	}
	err := s.syncWALGroup()
	if errors.Is(err, os.ErrClosed) {
		return nil // the WAL was rotated by a flush, which synced it
	}
	return err
}

func (s *Store) put(key string, payload []byte, fields map[string]string, wait bool) (uint64, error) {
	s.mu.Lock()
	if key != "" {
		if oldID, ok := s.findDocIDByKeyLocked(key); ok {
			_ = s.deleteLocked(oldID, key)
		}
	}

	docID := s.nextID
	s.nextID++
	doc := segment.Document{
		ID:      docID,
		Key:     key,
		Fields:  fields,
		Payload: append([]byte(nil), payload...),
	}
	if err := s.appendWALNoSync(1, doc); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	s.applyPut(doc)

	flushed := false
	if len(s.memDocs) >= s.opts.FlushThresholdDocs || (s.opts.FlushThresholdBytes > 0 && s.memBytes >= s.opts.FlushThresholdBytes) {
		if err := s.flushLocked(); err != nil {
			s.mu.Unlock()
			return docID, err
		}
		flushed = true
	}
	syncAlways := wait && s.opts.SyncPolicy == fsutil.SyncAlways
	s.mu.Unlock()

	if syncAlways && !flushed {
		if err := s.syncWALGroup(); err != nil {
			return docID, err
		}
	}
	return docID, nil
}

// PutBatch inserts or upserts multiple documents in a single lock acquisition and single WAL write/fsync.
func (s *Store) PutBatch(items []BatchItem) ([]uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	ids := make([]uint64, 0, len(items))
	var walBuf []byte
	for _, it := range items {
		if it.Key != "" {
			if oldID, ok := s.findDocIDByKeyLocked(it.Key); ok {
				_ = s.deleteLocked(oldID, it.Key)
			}
		}
		docID := s.nextID
		s.nextID++
		doc := segment.Document{
			ID:      docID,
			Key:     it.Key,
			Fields:  it.Fields,
			Payload: append([]byte(nil), it.Payload...),
		}
		rec, err := encodeWALRecord(1, doc)
		if err != nil {
			return nil, err
		}
		walBuf = append(walBuf, rec...)
		s.applyPut(doc)
		ids = append(ids, docID)
	}
	if s.walF != nil && len(walBuf) > 0 {
		if _, err := s.walF.Write(walBuf); err != nil {
			return nil, err
		}
		if s.opts.SyncPolicy == fsutil.SyncAlways || s.opts.SyncPolicy == fsutil.SyncBatch {
			s.walSyncMu.Lock()
			err := s.walF.Sync()
			s.walSyncMu.Unlock()
			if err != nil {
				return nil, err
			}
		}
	}
	if len(s.memDocs) >= s.opts.FlushThresholdDocs || (s.opts.FlushThresholdBytes > 0 && s.memBytes >= s.opts.FlushThresholdBytes) {
		if err := s.flushLocked(); err != nil {
			return ids, err
		}
	}
	return ids, nil
}

// GetByKey retrieves the latest live document for key in O(log N).
func (s *Store) GetByKey(key string) (*segment.Document, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	id, ok := s.findDocIDByKeyLocked(key)
	if !ok {
		return nil, false, nil
	}
	return s.getLocked(id)
}

// DeleteByKey marks the latest document matching key as deleted.
func (s *Store) DeleteByKey(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	id, ok := s.findDocIDByKeyLocked(key)
	if !ok {
		return nil
	}
	return s.deleteLocked(id, key)
}

func (s *Store) findDocIDByKeyLocked(key string) (uint64, bool) {
	if key == "" {
		return 0, false
	}
	if id, ok := s.memKeys[key]; ok && !s.memDead[id] {
		return id, true
	}
	for i := len(s.segments) - 1; i >= 0; i-- {
		if id, ok, err := s.segments[i].FindDocIDByKey(key); err == nil && ok {
			return id, true
		}
	}
	return 0, false
}

// Delete marks docID as deleted (tombstone in MemTable & owning segment).
func (s *Store) Delete(docID uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteLocked(docID, "")
}

// DeleteMany deletes several rows: one WAL write and one tombstone append per segment.
func (s *Store) DeleteMany(ids []uint64) error {
	if len(ids) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var buf []byte
	for _, id := range ids {
		rec, err := encodeWALRecord(2, segment.Document{ID: id})
		if err != nil {
			return err
		}
		buf = append(buf, rec...)
	}
	if s.walF != nil {
		if _, err := s.walF.Write(buf); err != nil {
			return err
		}
		if s.opts.SyncPolicy == fsutil.SyncAlways {
			s.walSyncMu.Lock()
			err := s.walF.Sync()
			s.walSyncMu.Unlock()
			if err != nil {
				return err
			}
		}
	}
	for _, id := range ids {
		s.memDead[id] = true
		if d, ok := s.memDocs[id]; ok {
			if d.Key != "" {
				delete(s.memKeys, d.Key)
			}
			delete(s.memDocs, id)
		}
	}
	for _, seg := range s.segments {
		if err := seg.MarkDeletedMany(ids); err != nil {
			return err
		}
	}
	if s.opts.AutoCompactDeadRatio > 0 && len(s.segments) > 0 {
		total, dead := 0, 0
		for _, seg := range s.segments {
			total += seg.Meta.DocCount
			dead += seg.DeadCount()
		}
		if total > 0 && float64(dead)/float64(total) >= s.opts.AutoCompactDeadRatio {
			s.TriggerCompact()
		}
	}
	return nil
}

func (s *Store) deleteLocked(docID uint64, key string) error {
	if err := s.appendWAL(2, segment.Document{ID: docID, Key: key}); err != nil {
		return err
	}
	s.memDead[docID] = true
	if d, ok := s.memDocs[docID]; ok {
		if d.Key != "" {
			delete(s.memKeys, d.Key)
		}
		delete(s.memDocs, docID)
	}
	if key != "" {
		delete(s.memKeys, key)
	}
	for _, seg := range s.segments {
		_ = seg.MarkDeleted(docID)
	}
	if s.opts.AutoCompactDeadRatio > 0 && len(s.segments) > 0 {
		total, dead := 0, 0
		for _, seg := range s.segments {
			total += seg.Meta.DocCount
			dead += seg.DeadCount()
		}
		if total > 0 && float64(dead)/float64(total) >= s.opts.AutoCompactDeadRatio {
			s.TriggerCompact()
		}
	}
	return nil
}

// Flush persists the current MemTable into an immutable Zstd-compressed segment and resets WAL.
func (s *Store) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushLocked()
}

func (s *Store) flushLocked() error {
	if len(s.memDocs) == 0 {
		return nil
	}
	s.segSeq++
	segID := fmt.Sprintf("seg-%06d", s.segSeq)
	segDir := filepath.Join(s.dir, "segments", segID)

	docs := make([]segment.Document, 0, len(s.memDocs))
	for _, d := range s.memDocs {
		if !s.memDead[d.ID] {
			docs = append(docs, d)
		}
	}
	if len(docs) == 0 {
		s.memDocs = map[uint64]segment.Document{}
		s.memIndex = map[string][]posting.Entry{}
		return nil
	}

	if _, err := segment.WriteWithOptions(segDir, segID, docs, s.memIndex, s.opts.Layout); err != nil {
		return err
	}
	r, err := segment.Open(segDir)
	if err != nil {
		return err
	}
	s.segments = append(s.segments, r)
	prevWalSeq := s.walSeq
	s.walSeq++
	if err := s.writeManifestLocked(); err != nil {
		return err
	}

	// Reset MemTable & rotate WAL generation
	s.memDocs = map[uint64]segment.Document{}
	s.memIndex = map[string][]posting.Entry{}
	s.memDead = map[uint64]bool{}
	s.memKeys = map[string]uint64{}
	s.memBytes = 0
	if s.walF != nil {
		if s.opts.SyncPolicy == fsutil.SyncBatch || s.opts.SyncPolicy == fsutil.SyncAlways {
			_ = s.walF.Sync()
		}
		_ = s.walF.Close()
	}
	newWalPath := filepath.Join(s.dir, fmt.Sprintf("wal-%06d.log", s.walSeq))
	wf, err := os.OpenFile(newWalPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	s.walF = wf
	_ = os.Remove(filepath.Join(s.dir, "wal.log"))
	_ = os.Remove(filepath.Join(s.dir, fmt.Sprintf("wal-%06d.log", prevWalSeq)))
	if s.opts.AutoCompactSegments > 0 && len(s.segments) >= s.opts.AutoCompactSegments {
		s.TriggerCompact()
	}
	return nil
}

// TriggerCompact starts a non-blocking background compaction of existing immutable segments.
func (s *Store) TriggerCompact() {
	if s.closed.Load() || !s.compacting.CompareAndSwap(false, true) {
		return
	}
	s.compactWg.Add(1)
	go func() {
		defer s.compactWg.Done()
		defer s.compacting.Store(false)
		_ = s.compactSegments(false)
	}()
}

// Compact flushes MemTable and merges all immutable segments into one compacted segment,
// purging deleted tombstones and maximizing Zstd compression across the entire dataset.
func (s *Store) Compact() error {
	return s.compactSegments(true)
}

func (s *Store) compactSegments(flushFirst bool) error {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	s.mu.Lock()
	if s.closed.Load() {
		s.mu.Unlock()
		return nil
	}
	if flushFirst {
		if err := s.flushLocked(); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	if len(s.segments) == 0 {
		s.mu.Unlock()
		return nil
	}
	if len(s.segments) == 1 && s.segments[0].DeadCount() == 0 {
		s.mu.Unlock()
		return nil
	}

	targetSegs := make([]*segment.Reader, 0, len(s.segments))
	for _, seg := range s.segments {
		if seg.Acquire() {
			targetSegs = append(targetSegs, seg)
		}
	}
	targetCount := len(targetSegs)
	s.segSeq++
	newID := fmt.Sprintf("seg-%06d", s.segSeq)
	newDir := filepath.Join(s.dir, "segments", newID)
	layout := s.opts.Layout
	s.mu.Unlock()

	releaseAcquired := func() {
		for _, seg := range targetSegs {
			seg.Release()
		}
	}

	var allDocs []segment.Document
	for _, r := range targetSegs {
		live, err := r.AllLiveDocs()
		if err != nil {
			releaseAcquired()
			return err
		}
		allDocs = append(allDocs, live...)
	}

	inverted := map[string][]posting.Entry{}
	if layout != segment.LayoutColumnar {
		for _, d := range allDocs {
			for tok, freq := range s.text.Tokenize(d.Payload, d.Fields) {
				inverted[tok] = append(inverted[tok], posting.Entry{DocID: d.ID, Freq: freq})
			}
		}
	}

	if _, err := segment.WriteWithOptions(newDir, newID, allDocs, inverted, layout); err != nil {
		releaseAcquired()
		return err
	}
	newReader, err := segment.Open(newDir)
	if err != nil {
		releaseAcquired()
		return err
	}

	s.mu.Lock()
	// Propagate any deletes that occurred while compaction was running outside s.mu
	for _, d := range allDocs {
		deleted := s.memDead[d.ID]
		if !deleted {
			for _, old := range targetSegs {
				if old.IsDeleted(d.ID) {
					deleted = true
					break
				}
			}
		}
		if deleted {
			_ = newReader.MarkDeleted(d.ID)
		}
	}
	oldPrefix := s.segments[:targetCount]
	tailSegs := append([]*segment.Reader(nil), s.segments[targetCount:]...)
	s.segments = append([]*segment.Reader{newReader}, tailSegs...)
	if err := s.writeManifestLocked(); err != nil {
		s.segments = append(append([]*segment.Reader(nil), oldPrefix...), tailSegs...)
		s.mu.Unlock()
		newReader.MarkObsolete()
		newReader.Close()
		releaseAcquired()
		return err
	}
	s.mu.Unlock()

	for _, old := range targetSegs {
		old.MarkObsolete()
		old.Release() // drop acquisition from compactSegments
		old.Close()   // drop Store's ownership reference
	}
	return nil
}

// Get retrieves a document by DocID in O(log N) by decompressing only its single Zstd block.
// Segment I/O runs outside s.mu using Acquire/Release reference counting.
func (s *Store) Get(docID uint64) (*segment.Document, bool, error) {
	s.mu.RLock()
	if s.memDead[docID] {
		s.mu.RUnlock()
		return nil, false, nil
	}
	if d, ok := s.memDocs[docID]; ok {
		cp := d
		s.mu.RUnlock()
		return &cp, true, nil
	}
	segs := make([]*segment.Reader, 0, len(s.segments))
	for _, seg := range s.segments {
		if seg.Acquire() {
			segs = append(segs, seg)
		}
	}
	s.mu.RUnlock()
	defer func() {
		for _, seg := range segs {
			seg.Release()
		}
	}()

	for i := len(segs) - 1; i >= 0; i-- {
		d, found, err := segs[i].GetDoc(docID)
		if err != nil {
			return nil, false, err
		}
		if found {
			return d, true, nil
		}
	}
	return nil, false, nil
}

// Search executes boolean/prefix/field-scoped inverted-index queries (e.g. "severity:critical log4j -test*").
// Terms separated by spaces are ANDed; "OR" unions clauses; "-" prefix excludes; "*" suffix runs prefix match.
func (s *Store) Search(query string, limit int, loadPayload bool) ([]SearchHit, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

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

		entries, err := s.lookupAcrossAll(tok, isPrefix)
		if err != nil {
			return nil, err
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

	return s.hitsLocked(result, limit, loadPayload)
}

// SearchTerms returns the live documents that have every one of the given index terms, exactly
// as stored (no query syntax, so terms may hold any bytes, e.g. "payload:" + an n-gram).
func (s *Store) SearchTerms(terms []string, limit int, loadPayload bool) ([]SearchHit, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(terms) == 0 {
		return nil, nil
	}
	var result []posting.Entry
	for i, t := range terms {
		entries, err := s.lookupAcrossAll(t, false)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			result = entries
		} else {
			result = posting.Intersect(result, entries)
		}
		if len(result) == 0 {
			return nil, nil
		}
	}
	return s.hitsLocked(result, limit, loadPayload)
}

func (s *Store) hitsLocked(result []posting.Entry, limit int, loadPayload bool) ([]SearchHit, error) {
	sort.Slice(result, func(i, j int) bool {
		if result[i].Freq != result[j].Freq {
			return result[i].Freq > result[j].Freq
		}
		return result[i].DocID < result[j].DocID
	})

	if limit > 0 && len(result) > limit {
		result = result[:limit]
	}

	hits := make([]SearchHit, 0, len(result))
	if !loadPayload {
		for _, e := range result {
			hits = append(hits, SearchHit{DocID: e.DocID, Score: e.Freq})
		}
		return hits, nil
	}

	docMap := make(map[uint64]*segment.Document, len(result))
	var needIDs []uint64
	for _, e := range result {
		if s.memDead[e.DocID] {
			continue
		}
		if d, ok := s.memDocs[e.DocID]; ok {
			cp := d
			docMap[e.DocID] = &cp
		} else {
			needIDs = append(needIDs, e.DocID)
		}
	}
	for i := len(s.segments) - 1; i >= 0 && len(needIDs) > 0; i-- {
		batch, err := s.segments[i].GetDocsBatch(needIDs)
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
		hit := SearchHit{DocID: e.DocID, Score: e.Freq}
		if d, ok := docMap[e.DocID]; ok {
			hit.Key = d.Key
			hit.Fields = d.Fields
			hit.Payload = d.Payload
		}
		hits = append(hits, hit)
	}
	return hits, nil
}

// AllDocs returns all live documents across MemTable and immutable segments.
func (s *Store) AllDocs() ([]segment.Document, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var out []segment.Document
	for _, r := range s.segments {
		live, err := r.AllLiveDocs()
		if err != nil {
			return nil, err
		}
		out = append(out, live...)
	}
	for _, d := range s.memDocs {
		if !s.memDead[d.ID] {
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// SegmentsSnapshot returns the live segments (acquired; Release each) and a copy of the
// in-memory rows, both taken under one read lock.
func (s *Store) SegmentsSnapshot() ([]*segment.Reader, []segment.Document) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cp := make([]*segment.Reader, 0, len(s.segments))
	for _, seg := range s.segments {
		if seg.Acquire() {
			cp = append(cp, seg)
		}
	}
	mem := make([]segment.Document, 0, len(s.memDocs))
	for _, d := range s.memDocs {
		mem = append(mem, d)
	}
	sort.Slice(mem, func(i, j int) bool { return mem[i].ID < mem[j].ID })
	return cp, mem
}

func (s *Store) getLocked(docID uint64) (*segment.Document, bool, error) {
	if s.memDead[docID] {
		return nil, false, nil
	}
	if d, ok := s.memDocs[docID]; ok {
		return &d, true, nil
	}
	for i := len(s.segments) - 1; i >= 0; i-- {
		if d, ok, err := s.segments[i].GetDoc(docID); err == nil && ok {
			return d, true, nil
		}
	}
	return nil, false, nil
}

func (s *Store) lookupAcrossAll(term string, isPrefix bool) ([]posting.Entry, error) {
	var acc []posting.Entry
	if isPrefix {
		for k, list := range s.memIndex {
			if strings.HasPrefix(k, term) {
				acc = posting.Union(acc, s.filterLiveMem(list))
			}
		}
		for _, seg := range s.segments {
			entries, err := seg.LookupPrefix(term)
			if err != nil {
				return nil, err
			}
			acc = posting.Union(acc, entries)
		}
		return acc, nil
	}

	if list, ok := s.memIndex[term]; ok {
		acc = posting.Union(acc, s.filterLiveMem(list))
	}
	for _, seg := range s.segments {
		entries, err := seg.LookupTerm(term)
		if err != nil {
			return nil, err
		}
		acc = posting.Union(acc, entries)
	}
	return acc, nil
}

func (s *Store) filterLiveMem(list []posting.Entry) []posting.Entry {
	if len(s.memDead) == 0 {
		return list
	}
	out := make([]posting.Entry, 0, len(list))
	for _, e := range list {
		if !s.memDead[e.DocID] {
			out = append(out, e)
		}
	}
	return out
}

func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	st := Stats{
		NextDocID:    s.nextID,
		MemDocs:      len(s.memDocs),
		SegmentCount: len(s.segments),
	}
	for _, d := range s.memDocs {
		st.TotalDocs++
		st.RawBytes += int64(len(d.Payload))
	}
	for _, seg := range s.segments {
		st.TotalDocs += seg.Meta.DocCount - seg.DeadCount()
		st.TotalTerms += seg.Meta.TermCount
		st.RawBytes += seg.Meta.RawBytes
		st.CompressedBytes += seg.Meta.CompressedBytes
	}
	if st.CompressedBytes > 0 {
		st.CompressionRate = float64(st.RawBytes) / float64(st.CompressedBytes)
	}
	return st
}

func (s *Store) applyPut(doc segment.Document) {
	s.memDocs[doc.ID] = doc
	s.memBytes += int64(len(doc.Payload) + len(doc.Key))
	for k, v := range doc.Fields {
		s.memBytes += int64(len(k) + len(v))
	}
	if doc.Key != "" {
		s.memKeys[doc.Key] = doc.ID
	}
	for tok, freq := range s.text.Tokenize(doc.Payload, doc.Fields) {
		s.memIndex[tok] = append(s.memIndex[tok], posting.Entry{DocID: doc.ID, Freq: freq})
	}
}

func encodeWALRecord(op byte, doc segment.Document) ([]byte, error) {
	buf := make([]byte, 9, 9+64+len(doc.Payload)+len(doc.Key))
	buf[0] = op
	buf = segment.AppendWALBody(buf, doc)
	binary.LittleEndian.PutUint32(buf[1:5], uint32(len(buf)-9))
	binary.LittleEndian.PutUint32(buf[5:9], crc32.ChecksumIEEE(buf[9:]))
	return buf, nil
}

func (s *Store) appendWALNoSync(op byte, doc segment.Document) error {
	if s.walF == nil {
		return nil
	}
	buf, err := encodeWALRecord(op, doc)
	if err != nil {
		return err
	}
	_, err = s.walF.Write(buf)
	return err
}

func (s *Store) appendWAL(op byte, doc segment.Document) error {
	if err := s.appendWALNoSync(op, doc); err != nil {
		return err
	}
	if s.walF != nil && s.opts.SyncPolicy == fsutil.SyncAlways {
		s.walSyncMu.Lock()
		err := s.walF.Sync()
		s.walSyncMu.Unlock()
		return err
	}
	return nil
}

func (s *Store) syncWALGroup() error {
	s.walGroupMu.Lock()
	if s.walSyncing {
		ch := make(chan error, 1)
		s.walWaiters = append(s.walWaiters, ch)
		s.walGroupMu.Unlock()
		return <-ch
	}
	s.walSyncing = true
	s.walGroupMu.Unlock()

	s.walSyncMu.Lock()
	var err error
	if s.walF != nil {
		err = s.walF.Sync()
	}
	s.walSyncMu.Unlock()

	s.walGroupMu.Lock()
	waiters := s.walWaiters
	s.walWaiters = nil
	s.walSyncing = false
	s.walGroupMu.Unlock()

	for _, ch := range waiters {
		ch <- err
	}
	return err
}

func (s *Store) replayWAL(walPath string) error {
	f, err := os.Open(walPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}

	var lastGoodOffset int64
	needTruncate := false
	var hdr [9]byte
	for {
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			if err != io.EOF {
				needTruncate = true
			}
			break
		}
		op := hdr[0]
		length := int(binary.LittleEndian.Uint32(hdr[1:5]))
		wantCRC := binary.LittleEndian.Uint32(hdr[5:9])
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
		doc, derr := segment.DecodeWALBody(body)
		if derr != nil {
			needTruncate = true
			break
		}
		lastGoodOffset += int64(9 + length)
		if doc.ID >= s.nextID {
			s.nextID = doc.ID + 1
		}
		if op == 1 {
			s.applyPut(doc)
		} else if op == 2 {
			s.memDead[doc.ID] = true
			if d, ok := s.memDocs[doc.ID]; ok && d.Key != "" {
				delete(s.memKeys, d.Key)
			}
			delete(s.memDocs, doc.ID)
		}
	}
	_ = f.Close()
	if needTruncate && !s.opts.ReadOnly {
		if err := os.Truncate(walPath, lastGoodOffset); err != nil {
			return err
		}
	}
	return nil
}

// GetMany returns the live documents among ids, in ascending ID order, reading each compressed block once.
// ProjectMany is GetMany for callers that need only cols: rows in segments are rebuilt from
// those columns' pages (ID and Fields only). ok=false when a segment cannot, and the caller
// should use GetMany.
func (s *Store) ProjectMany(ids []uint64, cols []string) ([]segment.Document, bool, error) {
	s.mu.RLock()
	out := make([]segment.Document, 0, len(ids))
	var need []uint64
	for _, id := range ids {
		if s.memDead[id] {
			continue
		}
		if d, ok := s.memDocs[id]; ok {
			out = append(out, d)
		} else {
			need = append(need, id)
		}
	}
	segs := make([]*segment.Reader, 0, len(s.segments))
	for _, seg := range s.segments {
		if seg.Acquire() {
			segs = append(segs, seg)
		}
	}
	s.mu.RUnlock()
	defer func() {
		for _, seg := range segs {
			seg.Release()
		}
	}()
	found, _, ok, err := segment.Project(segs, need, cols)
	if !ok || err != nil {
		return nil, false, err
	}
	out = append(out, found...)
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, true, nil
}

func (s *Store) GetMany(ids []uint64) ([]segment.Document, error) {
	s.mu.RLock()
	out := make([]segment.Document, 0, len(ids))
	var need []uint64
	for _, id := range ids {
		if s.memDead[id] {
			continue
		}
		if d, ok := s.memDocs[id]; ok {
			out = append(out, d)
		} else {
			need = append(need, id)
		}
	}
	segs := make([]*segment.Reader, 0, len(s.segments))
	for _, seg := range s.segments {
		if seg.Acquire() {
			segs = append(segs, seg)
		}
	}
	s.mu.RUnlock()
	defer func() {
		for _, seg := range segs {
			seg.Release()
		}
	}()
	for i := len(segs) - 1; i >= 0 && len(need) > 0; i-- {
		batch, err := segs[i].GetDocsBatch(need)
		if err != nil {
			return nil, err
		}
		if len(batch) == 0 {
			continue
		}
		rem := need[:0]
		for _, id := range need {
			if d, ok := batch[id]; ok {
				out = append(out, *d)
			} else {
				rem = append(rem, id)
			}
		}
		need = rem
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// TextIndexed reports whether a column's text is in the full-text index, so a term search can stand in for a scan.
func (s *Store) TextIndexed(col string) bool { return s.text.Has(col) }

// ColumnAnalyzer is the column's own tokenizing rule (nil: standard rules).
func (s *Store) ColumnAnalyzer(col string) *tokenizer.Analyzer {
	return s.text.PerCol[strings.ToLower(col)]
}
