// Package appendlog implements a pure Append-Only (WORM) big-data storage and
// inverted-index engine optimized for maximum sequential write throughput, high Zstd
// compression, zero tombstone overhead, and SHA-256 hash-chained segment integrity.
package appendlog

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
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
	Analyzers          map[string]tokenizer.Spec // per-column tokenizing rules
}

type ChainLink struct {
	PartID   string `json:"partId"`
	PrevHash string `json:"prevHash"`
	PartHash string `json:"partHash"`
	DocCount int    `json:"docCount"`
	Dropped  bool   `json:"dropped,omitempty"` // every record removed and the part's files deleted (see retention.go)
}

type RecordInput struct {
	Key     string
	Payload []byte
	Fields  map[string]string
}

type Log struct {
	text tokenizer.Config
	// group commit: writeGen counts WAL writes (under mu); syncedGen is the last one made durable (under syncMu)
	syncMu    sync.Mutex
	writeGen  uint64
	syncedGen uint64
	durableID atomic.Uint64 // highest record id known to be on disk (or accepted, under sync=never)
	mu        sync.RWMutex
	dir       string
	opts      Options
	lock      *fsutil.Lock
	walF      *os.File
	nextSeq   uint64
	memDocs   []segment.Document
	memIndex  map[string][]posting.Entry
	memBytes  int64

	// Background sealing: memDocs[:frozenN] (indexed by frozenIdx) are being written as a part
	// while new appends go to the rest of memDocs and memIndex. One seal runs at a time.
	sealing     bool
	sealDone    chan struct{} // closed when the running seal ends
	frozenN     int
	frozenIdx   map[string][]posting.Entry
	frozenBytes int64
	retryWALs   []string // WAL files of a failed seal, still to be covered by the next part
	sealErr     error    // last background seal failure, reported by Seal and Close
	parts       []*segment.Reader
	partSeq     int
	chain       []ChainLink

	dead     map[uint64]bool // removed records (retention.go)
	delF     *os.File
	delDirty bool
}

func Open(dir string, opts Options) (*Log, error) {
	textCfg, err := tokenizer.NewConfig(opts.FullText, opts.Analyzers)
	if err != nil {
		return nil, err
	}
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
		text:     textCfg,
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

	if err := l.loadDeleted(); err != nil {
		cleanupOnErr()
		return nil, err
	}
	walPath := filepath.Join(dir, fmt.Sprintf("append-%06d.wal", l.partSeq+1))
	wf, err := os.OpenFile(walPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		_ = l.delF.Close()
		cleanupOnErr()
		return nil, err
	}
	l.walF = wf
	l.markDurable(l.nextSeq - 1)
	return l, nil
}

func (l *Log) markDurable(id uint64) {
	for {
		cur := l.durableID.Load()
		if id <= cur || l.durableID.CompareAndSwap(cur, id) {
			return
		}
	}
}

// LastID is the id of the newest record (0 when empty).
func (l *Log) LastID() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.nextSeq - 1
}

// DurableID is the newest record id that a crash cannot take back: records up to it were
// synced (or, under sync=never, written). Followers read only up to here, so an id they have
// processed is never reused for another record after a crash.
func (l *Log) DurableID() uint64 { return l.durableID.Load() }

func (l *Log) Close() error {
	l.waitSeal()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.walF != nil {
		_ = l.walF.Close()
		l.walF = nil
	}
	if l.delF != nil {
		_ = l.delF.Close()
		l.delF = nil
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
	ids, err := l.appendBatch(items)
	if err != nil {
		return ids, err
	}
	if l.opts.SyncPolicy == fsutil.SyncAlways || l.opts.SyncPolicy == fsutil.SyncBatch {
		return ids, l.Sync()
	}
	return ids, nil
}

// AppendDeferred appends without waiting for the disk: the caller calls Sync once after a group of writes.
func (l *Log) AppendDeferred(key string, payload []byte, fields map[string]string) (uint64, error) {
	ids, err := l.appendBatch([]RecordInput{{Key: key, Payload: payload, Fields: fields}})
	if err != nil {
		return 0, err
	}
	return ids[0], nil
}

// Sync makes every append so far durable under the "batch" and "always" policies (the ones
// under which AppendBatch waits for the disk). It runs outside the write lock, so appends
// continue meanwhile, and concurrent callers share one fsync.
func (l *Log) Sync() error {
	if l.opts.SyncPolicy != fsutil.SyncBatch && l.opts.SyncPolicy != fsutil.SyncAlways {
		l.markDurable(l.LastID())
		return nil
	}
	if err := l.syncDeleted(); err != nil {
		return err
	}
	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	l.mu.RLock()
	f, target, last := l.walF, l.writeGen, l.nextSeq-1
	l.mu.RUnlock()
	if f == nil || l.syncedGen >= target {
		l.markDurable(last)
		return nil // an fsync that started after these writes has already finished
	}
	err := f.Sync()
	if errors.Is(err, os.ErrClosed) {
		err = nil // rotated by a seal, which synced it
	}
	if err == nil {
		l.syncedGen = target
		l.markDurable(last)
	}
	return err
}

func (l *Log) appendBatch(items []RecordInput) ([]uint64, error) {
	l.mu.Lock()
	ids, job, wait, err := l.appendLocked(items)
	l.mu.Unlock()
	if job != nil {
		go func() { _ = l.runSeal(job) }()
	}
	if wait != nil {
		<-wait // backpressure: the buffer reached twice the part size while a seal runs
	}
	return ids, err
}

func (l *Log) appendLocked(items []RecordInput) (ids []uint64, job *sealJob, wait chan struct{}, err error) {
	ids = make([]uint64, 0, len(items))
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
		start := len(walBuf)
		walBuf = append(walBuf, 0, 0, 0, 0, 0, 0, 0, 0)
		walBuf = segment.AppendWALBody(walBuf, doc)
		body := walBuf[start+8:]
		binary.LittleEndian.PutUint32(walBuf[start:start+4], uint32(len(body)))
		binary.LittleEndian.PutUint32(walBuf[start+4:start+8], crc32.ChecksumIEEE(body))

		l.applyAppend(doc)
		ids = append(ids, seq)
	}
	if l.walF != nil && len(walBuf) > 0 {
		if _, err := l.walF.Write(walBuf); err != nil {
			return nil, nil, nil, err
		}
		l.writeGen++
	}
	pending := len(l.memDocs) - l.frozenN
	if pending >= l.opts.PartThresholdDocs || (l.opts.PartThresholdBytes > 0 && l.memBytes >= l.opts.PartThresholdBytes) {
		if !l.sealing {
			job, err = l.freezeLocked()
			return ids, job, nil, err
		}
		if pending >= 2*l.opts.PartThresholdDocs {
			return ids, nil, l.sealDone, nil
		}
	}
	return ids, nil, nil, nil
}

// Seal writes every buffered record into a sealed, hash-chained part and waits for it.
func (l *Log) Seal() error {
	for {
		l.mu.Lock()
		if l.sealing {
			ch := l.sealDone
			l.mu.Unlock()
			<-ch
			continue
		}
		job, err := l.freezeLocked()
		if job == nil && err == nil {
			err, l.sealErr = l.sealErr, nil
		}
		l.mu.Unlock()
		if job == nil || err != nil {
			return err
		}
		return l.runSeal(job)
	}
}

// waitSeal waits until no seal is running.
func (l *Log) waitSeal() {
	for {
		l.mu.Lock()
		ch := l.sealDone
		busy := l.sealing
		l.mu.Unlock()
		if !busy {
			return
		}
		<-ch
	}
}

// testSealHook, set by tests only, runs after a part is written and before it is committed.
var testSealHook func(partDir string) error

type sealJob struct {
	partID   string
	docs     []segment.Document
	index    map[string][]posting.Entry
	prevHash string
	wals     []string
}

// freezeLocked hands the buffered records to a seal job and starts a new WAL for later appends.
func (l *Log) freezeLocked() (*sealJob, error) {
	n := len(l.memDocs)
	if n == 0 || l.sealing {
		return nil, nil
	}
	if l.walF != nil {
		if l.opts.SyncPolicy == fsutil.SyncBatch || l.opts.SyncPolicy == fsutil.SyncAlways {
			if err := l.walF.Sync(); err != nil {
				return nil, err
			}
		}
		_ = l.walF.Close()
		l.walF = nil
		l.markDurable(l.nextSeq - 1)
	}
	l.partSeq++
	wals := append(l.retryWALs, fmt.Sprintf("append-%06d.wal", l.partSeq))
	l.retryWALs = nil
	wf, err := os.OpenFile(filepath.Join(l.dir, fmt.Sprintf("append-%06d.wal", l.partSeq+1)), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	l.walF = wf
	prevHash := "GENESIS"
	if len(l.chain) > 0 {
		prevHash = l.chain[len(l.chain)-1].PartHash
	}
	job := &sealJob{
		partID:   fmt.Sprintf("part-%06d", l.partSeq),
		docs:     append([]segment.Document(nil), l.memDocs...), // the writer sorts its input
		index:    l.memIndex,
		prevHash: prevHash,
		wals:     wals,
	}
	l.frozenN, l.frozenIdx, l.frozenBytes = n, l.memIndex, l.memBytes
	l.memIndex, l.memBytes = map[string][]posting.Entry{}, 0
	l.sealing, l.sealDone = true, make(chan struct{})
	return job, nil
}

// runSeal writes the job's part without holding the lock, then commits it to the chain.
// On failure the records stay buffered (and in their WAL files) for the next seal.
func (l *Log) runSeal(job *sealJob) error {
	partDir := filepath.Join(l.dir, "parts", job.partID)
	meta, err := segment.WriteWithOptions(partDir, job.partID, job.docs, job.index, l.opts.Layout)
	if err == nil && testSealHook != nil {
		err = testSealHook(partDir)
	}
	var r *segment.Reader
	var partHash string
	if err == nil {
		r, err = segment.Open(partDir)
	}
	if err == nil {
		partHash, err = hashPartDir(partDir, job.prevHash)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if err == nil {
		l.chain = append(l.chain, ChainLink{PartID: job.partID, PrevHash: job.prevHash, PartHash: partHash, DocCount: meta.DocCount})
		chainBytes, _ := json.MarshalIndent(l.chain, "", "  ")
		if err = fsutil.WriteFileAtomic(filepath.Join(l.dir, "chain.json"), chainBytes, 0644); err != nil {
			l.chain = l.chain[:len(l.chain)-1]
		}
	}
	if err != nil {
		if r != nil {
			r.Close()
		}
		_ = os.RemoveAll(partDir)
		for tok, list := range l.frozenIdx {
			l.memIndex[tok] = append(append([]posting.Entry(nil), list...), l.memIndex[tok]...)
		}
		l.memBytes += l.frozenBytes
		l.retryWALs = job.wals
		l.sealErr = err
	} else {
		if len(l.dead) > 0 { // removed while the part was being written
			var ids []uint64
			for id := range l.dead {
				if id >= r.MinDocID && id <= r.MaxDocID {
					ids = append(ids, id)
				}
			}
			_ = r.MarkDeletedMany(ids)
		}
		l.parts = append(l.parts, r)
		l.memDocs = append([]segment.Document(nil), l.memDocs[l.frozenN:]...)
		_ = os.Remove(filepath.Join(l.dir, "append.wal"))
		for _, w := range job.wals {
			_ = os.Remove(filepath.Join(l.dir, w))
		}
	}
	l.frozenN, l.frozenIdx, l.frozenBytes = 0, nil, 0
	l.sealing = false
	close(l.sealDone)
	return err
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
		if link.Dropped { // removed by retention: its recorded hash links the next part
			prev = link.PartHash
			continue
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
	if l.dead[seqID] {
		return nil, false, nil
	}
	if idx, ok := l.memIndexOf(seqID); ok {
		cp := l.memDocs[idx]
		return &cp, true, nil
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
			for _, idx := range []map[string][]posting.Entry{l.frozenIdx, l.memIndex} {
				for k, list := range idx {
					if strings.HasPrefix(k, tok) {
						entries = posting.Union(entries, list)
					}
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
			if list, ok := l.frozenIdx[tok]; ok {
				entries = posting.Union(entries, list)
			}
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

	return l.hitsLocked(result, limit, loadPayload)
}

func (l *Log) lookupTermLocked(tok string) ([]posting.Entry, error) {
	var entries []posting.Entry
	if list, ok := l.frozenIdx[tok]; ok {
		entries = posting.Union(entries, list)
	}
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
	return entries, nil
}

// SearchTerms returns the records that have every one of the given index terms, exactly as
// stored (no query syntax, so terms may hold any bytes).
func (l *Log) SearchTerms(terms []string, limit int, loadPayload bool) ([]store.SearchHit, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(terms) == 0 {
		return nil, nil
	}
	var result []posting.Entry
	for i, t := range terms {
		entries, err := l.lookupTermLocked(t)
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
	return l.hitsLocked(result, limit, loadPayload)
}

func (l *Log) hitsLocked(result []posting.Entry, limit int, loadPayload bool) ([]store.SearchHit, error) {
	if len(l.dead) > 0 {
		live := make([]posting.Entry, 0, len(result))
		for _, e := range result {
			if !l.dead[e.DocID] {
				live = append(live, e)
			}
		}
		result = live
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
		if idx, ok := l.memIndexOf(e.DocID); ok {
			cp := l.memDocs[idx]
			docMap[e.DocID] = &cp
			continue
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
	out = append(out, l.liveMem()...)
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
	return cp, l.liveMem()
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
		if !l.dead[d.ID] {
			st.TotalDocs++
		}
		st.RawBytes += int64(len(d.Payload))
	}
	for _, p := range l.parts {
		st.TotalDocs += p.Meta.DocCount - p.DeadCount()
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
	for tok, freq := range l.text.Tokenize(doc.Payload, doc.Fields) {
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
		doc, derr := segment.DecodeWALBody(body)
		if derr != nil {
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
		files = append(files, "bloom.bin", "postings.dat", "docs.zst")
		if _, err := os.Stat(filepath.Join(partDir, "termidx.zst")); err == nil {
			files = append(files, "termidx.zst", "termdict.dat")
		} else {
			files = append(files, "terms.zst")
		}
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
		if l.dead[id] {
			continue
		}
		if idx, ok := l.memIndexOf(id); ok {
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
	var need []uint64
	for _, id := range ids {
		if l.dead[id] {
			continue
		}
		if idx, ok := l.memIndexOf(id); ok {
			out = append(out, l.memDocs[idx])
		} else {
			need = append(need, id)
		}
	}
	// one pass per part, unpacking each block once
	for i := len(l.parts) - 1; i >= 0 && len(need) > 0; i-- {
		batch, err := l.parts[i].GetDocsBatch(need)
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

// TextIndexed reports whether a column's text is in the full-text index.
func (l *Log) TextIndexed(col string) bool { return l.text.Has(col) }

// ColumnAnalyzer is the column's own tokenizing rule (nil: standard rules).
func (l *Log) ColumnAnalyzer(col string) *tokenizer.Analyzer {
	return l.text.PerCol[strings.ToLower(col)]
}
