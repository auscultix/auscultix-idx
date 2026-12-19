package streamstore

import (
	"bufio"
	"encoding/json"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"

	"auscultix-idx/pkg/fsutil"
)

// Options of a writer. Zero values take the defaults.
type Options struct {
	SegmentBytes int64         // a raw file is closed after this many stored bytes (64 MiB)
	SegmentRaw   int64         // or after this many raw bytes before compression (256 MiB); old data is deleted a file at a time
	FrameBytes   int           // raw bytes gathered into one frame (1 MiB)
	SyncEvery    time.Duration // longest time between fsyncs of the raw file (500 ms)
	JoinParts    int           // this many parts of one size are joined into one (16)
	MaxPartRows  int           // parts are not joined beyond this (1 << 20)
}

func (o *Options) fill() {
	if o.SegmentBytes <= 0 {
		o.SegmentBytes = 64 << 20
	}
	if o.SegmentRaw <= 0 {
		o.SegmentRaw = 256 << 20
	}
	if o.FrameBytes <= 0 {
		o.FrameBytes = 1 << 20
	}
	if o.SyncEvery <= 0 {
		o.SyncEvery = 500 * time.Millisecond
	}
	if o.JoinParts < 2 {
		o.JoinParts = 16
	}
	if o.MaxPartRows <= 0 {
		o.MaxPartRows = 1 << 20
	}
}

// ConnEvent is a line of conns.log.
type ConnEvent struct {
	ID        int64  `json:"id"`
	Ev        string `json:"ev"` // open, close
	Transport string `json:"transport,omitempty"`
	A         string `json:"a,omitempty"`
	B         string `json:"b,omitempty"`
	T         int64  `json:"t"`
	Why       string `json:"why,omitempty"`
}

// Floor records numbers already given out and the raw records that were deleted.
type Floor struct {
	Raw int64 `json:"raw"` // last raw number given out
	Row int64 `json:"row"` // last row id given out
	Cut int64 `json:"cut"` // raw records up to here are gone; rows made from them are not shown
}

// Writer adds to one stream folder. Only one writer may have a folder open; its methods may be called from several
// goroutines.
type Writer struct {
	mu       sync.Mutex
	dir      string
	opt      Options
	enc      *zstd.Encoder
	segs     []*segment // in order; the last one is written to
	f        *os.File   // the last segment, open for appending
	next     int64      // next raw number
	pend     []Raw
	arena    []byte // the pending records' data
	buf      []byte
	dirty    bool
	synced   time.Time
	rows     []Row
	nextID   int64
	conns    map[int64]*ConnEvent // open connections
	connsF   *os.File
	connsW   *bufio.Writer
	floor    Floor
	lock     *fsutil.Lock
	delMu    sync.Mutex
	pruneErr []string // files that could not be deleted yet (a reader had them open)

	joinMu   sync.Mutex // held while parts are joined, and by everything else that deletes parts
	jenc     *zstd.Encoder
	sealMu   sync.Mutex
	senc     *zstd.Encoder
	joinWake chan struct{}
	joinDone chan struct{}
	joinErr  error
}

// ErrBusy: another writer has the folder.
var ErrBusy = errors.New("streamstore: the folder is open in another writer")

// Open opens or creates a stream folder for writing. A raw file left incomplete by a crash is cut back to its last
// intact frame.
func Open(dir string, opt Options) (*Writer, error) {
	opt.fill()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := fsutil.AcquireLock(filepath.Join(dir, "writer.lock"))
	if err != nil {
		return nil, ErrBusy
	}
	w := &Writer{dir: dir, opt: opt, lock: lock, conns: map[int64]*ConnEvent{}}
	if err := w.load(); err != nil {
		w.Close()
		return nil, err
	}
	return w, nil
}

func (w *Writer) load() error {
	var err error
	if w.enc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1), zstd.WithLowerEncoderMem(true)); err != nil {
		return err
	}
	if b, err := os.ReadFile(filepath.Join(w.dir, "floor.json")); err == nil {
		_ = json.Unmarshal(b, &w.floor)
	}
	es, _ := os.ReadDir(w.dir)
	for _, e := range es { // files a crash left half written
		if strings.Contains(e.Name(), ".tmp.") {
			_ = os.Remove(filepath.Join(w.dir, e.Name()))
		}
	}
	if w.segs, err = listSegments(w.dir); err != nil {
		return err
	}
	for i, s := range w.segs {
		if err := s.scan(i == len(w.segs)-1); err != nil {
			return err
		}
	}
	w.next = w.floor.Raw + 1
	if n := len(w.segs); n > 0 {
		s := w.segs[n-1]
		if w.f, err = os.OpenFile(s.path, os.O_RDWR, 0o644); err != nil {
			return err
		}
		if err := w.f.Truncate(s.end); err != nil {
			return err
		}
		if _, err := w.f.Seek(s.end, 0); err != nil {
			return err
		}
		w.next = max(w.next, s.last()+1)
	}
	parts, err := listParts(w.dir)
	if err != nil {
		return err
	}
	w.nextID = w.floor.Row + 1
	if n := len(parts); n > 0 {
		w.nextID = max(w.nextID, parts[n-1].last+1)
	}
	if err := w.readConns(); err != nil {
		return err
	}
	w.synced = time.Now()
	if w.jenc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1)); err != nil {
		return err
	}
	if w.senc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1)); err != nil {
		return err
	}
	if err := w.reconcileSums(); err != nil {
		return err
	}
	w.joinWake, w.joinDone = make(chan struct{}, 1), make(chan struct{})
	go w.joiner()
	return nil
}

// joiner joins small parts in the background, so sealing does not wait for it.
func (w *Writer) joiner() {
	defer close(w.joinDone)
	for range w.joinWake {
		for {
			w.joinMu.Lock()
			did, err := w.join()
			w.joinMu.Unlock()
			if err != nil {
				w.mu.Lock()
				w.joinErr = err
				w.mu.Unlock()
			}
			if !did || err != nil {
				break
			}
		}
	}
}

// readConns replays conns.log and rewrites it with the connections still open.
func (w *Writer) readConns() error {
	p := filepath.Join(w.dir, "conns.log")
	all, err := readConnLog(p)
	if err != nil {
		return err
	}
	for _, e := range all {
		e := e
		if e.Ev == "open" {
			w.conns[e.ID] = &e
		} else {
			delete(w.conns, e.ID)
		}
	}
	if w.connsF, err = os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); err != nil {
		return err
	}
	w.connsW = bufio.NewWriterSize(w.connsF, 64<<10)
	return nil
}

func readConnLog(p string) ([]ConnEvent, error) {
	b, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []ConnEvent
	for _, l := range strings.Split(string(b), "\n") {
		var e ConnEvent
		if l != "" && json.Unmarshal([]byte(l), &e) == nil { // a line cut short by a crash is skipped
			out = append(out, e)
		}
	}
	return out, nil
}

// Conn records a connection event.
func (w *Writer) Conn(e ConnEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if e.Ev == "open" {
		c := e
		w.conns[e.ID] = &c
	} else {
		delete(w.conns, e.ID)
	}
	b, _ := json.Marshal(e)
	_, err := w.connsW.Write(append(b, '\n'))
	w.dirty = true
	return err
}

// Append adds raw records and gives each its number (in rs). The data is copied.
func (w *Writer) Append(rs []Raw) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := range rs {
		r := &rs[i]
		r.Seq = w.next
		w.next++
		at := len(w.arena)
		w.arena = append(w.arena, r.Data...)
		x := *r
		x.Data = nil
		if len(r.Data) > 0 {
			x.Data = w.arena[at:len(w.arena):len(w.arena)]
		}
		w.pend = append(w.pend, x)
		if len(w.arena) >= w.opt.FrameBytes {
			if err := w.writeFrame(); err != nil {
				return err
			}
		}
	}
	return nil
}

// writeFrame stores the pending records as one frame.
func (w *Writer) writeFrame() error {
	if len(w.pend) == 0 {
		return nil
	}
	h := frameHead{First: w.pend[0].Seq, Count: len(w.pend), TMin: w.pend[0].T, TMax: w.pend[0].T}
	for i := range w.pend {
		h.TMin, h.TMax = min(h.TMin, w.pend[i].T), max(h.TMax, w.pend[i].T)
	}
	body := encodeRecords(w.buf[:0], w.pend, h.TMin)
	h.RawLen = len(body)
	w.buf = body
	out := make([]byte, frameHeader, frameHeader+len(body)/2)
	out = w.enc.EncodeAll(body, out)
	h.ZLen = len(out) - frameHeader
	h.CRC = crc32.Checksum(out[frameHeader:], crcTable)
	putHead(out, h)
	s := w.active()
	if s == nil || (s.end > 0 && (s.end+int64(len(out)) > w.opt.SegmentBytes || s.rawBytes()+int64(h.RawLen) > w.opt.SegmentRaw)) {
		if err := w.roll(h.First); err != nil {
			return err
		}
		s = w.active()
	}
	if _, err := w.f.Write(out); err != nil {
		return err
	}
	s.frames = append(s.frames, frameAt{h, s.end})
	s.end += int64(len(out))
	w.pend, w.arena = w.pend[:0], w.arena[:0]
	w.dirty = true
	return nil
}

func (w *Writer) active() *segment {
	if len(w.segs) == 0 {
		return nil
	}
	return w.segs[len(w.segs)-1]
}

// roll closes the raw file and starts the next one.
func (w *Writer) roll(first int64) error {
	if w.f != nil {
		if err := w.f.Sync(); err != nil {
			return err
		}
		if err := w.f.Close(); err != nil {
			return err
		}
	}
	s := &segment{path: filepath.Join(w.dir, segName(first)), first: first}
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		w.f = nil
		return err
	}
	w.f = f
	w.segs = append(w.segs, s)
	_ = fsutil.SyncDir(w.dir)
	return nil
}

// Flush writes what is pending so readers see it, and fsyncs when the last fsync is older than SyncEvery or when
// sync is set.
func (w *Writer) Flush(sync bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flush(sync)
}

func (w *Writer) flush(sync bool) error {
	if err := w.writeFrame(); err != nil {
		return err
	}
	if err := w.connsW.Flush(); err != nil {
		return err
	}
	if !w.dirty || (!sync && time.Since(w.synced) < w.opt.SyncEvery) {
		return nil
	}
	if w.f != nil {
		if err := w.f.Sync(); err != nil {
			return err
		}
	}
	if err := w.connsF.Sync(); err != nil {
		return err
	}
	w.dirty, w.synced = false, time.Now()
	return nil
}

// Last is the number of the last raw record given out.
func (w *Writer) Last() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.next - 1
}

// AddRows queues parsed rows and gives each its id (in rows). Fields and Units are copied. They are stored with the
// next Seal.
func (w *Writer) AddRows(rows []Row) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for i := range rows {
		n += len(rows[i].Fields) + len(rows[i].Units)
	}
	arena := make([]byte, 0, n) // one copy for the whole batch
	for i := range rows {
		r := rows[i]
		r.ID = w.nextID
		rows[i].ID = w.nextID
		w.nextID++
		at := len(arena)
		arena = append(arena, r.Fields...)
		r.Fields = arena[at:len(arena):len(arena)]
		if len(r.Units) > 0 {
			at = len(arena)
			arena = append(arena, r.Units...)
			r.Units = arena[at:len(arena):len(arena)]
		}
		if len(r.Vals) > 0 {
			r.Vals = append([]Val(nil), r.Vals...)
		}
		w.rows = append(w.rows, r)
	}
}

// Pending is the number of rows waiting for Seal.
func (w *Writer) Pending() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.rows)
}

// Seal stores the queued rows as a part together with the checkpoint. The raw records are made durable first, so a
// stored row never points at raw data that a crash could lose. Without queued rows nothing is written: after a crash
// parsing goes on from the last stored checkpoint and makes the same rows again.
func (w *Writer) Seal(cp Checkpoint) error {
	s, err := w.Cut(cp)
	if err != nil || s == nil {
		return err
	}
	return s.Write()
}

// Sealing is a part cut off but not written yet.
type Sealing struct {
	w    *Writer
	rows []Row
	cp   Checkpoint
}

// Cut takes the queued rows with their checkpoint and makes the raw records durable, at once; Write then compresses
// and stores them, also in another goroutine while more is added. Parts must be written in the order they were cut.
// Without queued rows it returns nil.
func (w *Writer) Cut(cp Checkpoint) (*Sealing, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.rows) == 0 {
		return nil, w.flush(false)
	}
	if err := w.flush(true); err != nil {
		return nil, err
	}
	s := &Sealing{w, w.rows, cp}
	w.rows = nil
	return s, nil
}

// Write stores the part.
func (s *Sealing) Write() error {
	w := s.w
	w.sealMu.Lock()
	b := encodePart(s.rows, s.cp, w.senc)
	err := fsutil.WriteFileAtomic(filepath.Join(w.dir, partName(s.rows[0].ID, s.rows[len(s.rows)-1].ID)), b, 0o644)
	if err == nil {
		err = w.writeSums(s.rows)
	}
	w.sealMu.Unlock()
	if err != nil {
		return err
	}
	select {
	case w.joinWake <- struct{}{}:
	default:
	}
	w.mu.Lock()
	err = w.joinErr
	w.joinErr = nil
	w.mu.Unlock()
	return err
}

// level groups parts by size for joining: 0 up to 1k rows, 1 up to 16k, and so on.
func (w *Writer) level(n int64) int {
	l := 0
	for lim := int64(1024); n > lim; lim *= int64(w.opt.JoinParts) {
		l++
	}
	return l
}

// join joins the oldest run of JoinParts parts of the same size into one, so the folder does not fill with small
// parts. Readers that still see the small ones skip them once the joined part is there.
func (w *Writer) join() (bool, error) {
	parts, err := listParts(w.dir)
	if err != nil {
		return false, err
	}
	w.retryDeletes()
	for i := 0; i+w.opt.JoinParts <= len(parts); i++ {
		run := parts[i : i+w.opt.JoinParts]
		l, total := w.level(run[0].last-run[0].first+1), int64(0)
		ok := true
		for _, p := range run {
			n := p.last - p.first + 1
			total += n
			if w.level(n) != l {
				ok = false
				break
			}
		}
		if !ok || total > int64(w.opt.MaxPartRows) {
			continue
		}
		dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
		if err != nil {
			return false, err
		}
		var rows []Row
		var cp Checkpoint
		for _, p := range run {
			b, err := os.ReadFile(p.path)
			if err != nil {
				dec.Close()
				return false, err
			}
			pt, err := decodePart(b, dec)
			if err != nil {
				dec.Close()
				return false, err
			}
			rows = append(rows, pt.rows...)
			cp = pt.head.Checkpoint
		}
		dec.Close()
		b := encodePart(rows, cp, w.jenc)
		if err := fsutil.WriteFileAtomic(filepath.Join(w.dir, partName(run[0].first, run[len(run)-1].last)), b, 0o644); err != nil {
			return false, err
		}
		for _, p := range run {
			w.remove(p.path)
		}
		return true, w.joinSums(run[0].first, run[len(run)-1].last)
	}
	return false, nil
}

func (w *Writer) remove(p string) {
	if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
		w.delMu.Lock()
		w.pruneErr = append(w.pruneErr, p) // a reader has it open (Windows): try again later
		w.delMu.Unlock()
	}
}

func (w *Writer) retryDeletes() {
	w.delMu.Lock()
	left := w.pruneErr
	w.pruneErr = nil
	w.delMu.Unlock()
	for _, p := range left {
		w.remove(p)
	}
}

func (w *Writer) saveFloor() error {
	w.floor.Raw, w.floor.Row = max(w.floor.Raw, w.next-1), max(w.floor.Row, w.nextID-1)
	b, _ := json.Marshal(w.floor)
	return fsutil.WriteFileAtomic(filepath.Join(w.dir, "floor.json"), b, 0o644)
}

// RawBytes is the size of the raw data kept (as received, before compression).
func (w *Writer) RawBytes() (n int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, s := range w.segs {
		n += s.rawBytes()
	}
	return n
}

// Prune deletes whole raw files, oldest first, until the raw data kept is at most keep bytes, but never past raw
// record limit (pass the parse checkpoint so unread data stays, or Last() to force) and never the file being written.
// Parts whose rows all come from deleted raw data go too. It returns the last deleted raw number (0 = none).
func (w *Writer) Prune(keep, limit int64) (int64, error) {
	w.joinMu.Lock()
	defer w.joinMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.retryDeletes()
	var total int64
	for _, s := range w.segs {
		total += s.rawBytes()
	}
	cut := int64(0)
	for len(w.segs) > 1 && total > keep {
		s := w.segs[0]
		if s.last() > limit {
			break
		}
		total -= s.rawBytes()
		cut = s.last()
		w.remove(s.path)
		w.segs = w.segs[1:]
	}
	if cut == 0 {
		return 0, nil
	}
	w.floor.Cut = max(w.floor.Cut, cut)
	if err := w.saveFloor(); err != nil {
		return cut, err
	}
	return cut, w.dropParts(func(h *partHead) bool { return h.RawMax <= cut })
}

func (w *Writer) dropParts(gone func(*partHead) bool) error {
	parts, err := listParts(w.dir)
	if err != nil {
		return err
	}
	for _, p := range parts {
		h, err := readHeadFile(p.path)
		if err != nil {
			continue
		}
		if !gone(h) {
			break
		}
		w.remove(p.path)
	}
	return nil
}

// ForgetRows deletes every part, so parsing starts again from the first raw record. Ids are not used again. The
// summaries of rows that parsing makes again go too; those of rows whose raw data was pruned stay.
func (w *Writer) ForgetRows() error {
	w.joinMu.Lock()
	defer w.joinMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.rows = nil
	if err := w.saveFloor(); err != nil {
		return err
	}
	if err := w.forgetSums(); err != nil {
		return err
	}
	es, _ := os.ReadDir(w.dir)
	for _, e := range es {
		if strings.HasPrefix(e.Name(), "rows-") {
			w.remove(filepath.Join(w.dir, e.Name()))
		}
	}
	return nil
}

// Clear deletes all raw data and rows. Connections still open stay in conns.log. Numbers are not used again.
func (w *Writer) Clear() error {
	w.joinMu.Lock()
	defer w.joinMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.writeFrame(); err != nil {
		return err
	}
	w.rows = nil
	w.floor.Cut = w.next - 1
	if err := w.saveFloor(); err != nil {
		return err
	}
	if w.f != nil {
		_ = w.f.Close()
		w.f = nil
	}
	for _, s := range w.segs {
		w.remove(s.path)
	}
	w.segs = nil
	es, _ := os.ReadDir(w.dir)
	for _, e := range es {
		if strings.HasPrefix(e.Name(), "rows-") || strings.HasPrefix(e.Name(), "sums-") {
			w.remove(filepath.Join(w.dir, e.Name()))
		}
	}
	// conns.log keeps only the open connections
	if err := w.connsW.Flush(); err != nil {
		return err
	}
	_ = w.connsF.Close()
	var b []byte
	for _, c := range w.conns {
		j, _ := json.Marshal(c)
		b = append(append(b, j...), '\n')
	}
	p := filepath.Join(w.dir, "conns.log")
	if err := fsutil.WriteFileAtomic(p, b, 0o644); err != nil {
		return err
	}
	var err error
	if w.connsF, err = os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); err != nil {
		return err
	}
	w.connsW.Reset(w.connsF)
	return nil
}

// SetMeta stores a small document that readers can get with Reader.Meta.
func (w *Writer) SetMeta(name string, b []byte) error {
	return fsutil.WriteFileAtomic(filepath.Join(w.dir, "meta-"+name+".json"), b, 0o644)
}

// Close writes what is pending (rows not sealed are dropped: parsing makes them again from the checkpoint) and lets
// the folder go.
func (w *Writer) Close() error {
	if w.joinWake != nil {
		close(w.joinWake)
		<-w.joinDone
		w.joinWake = nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	var err error
	if w.connsW != nil {
		err = w.flush(true)
	}
	if w.f != nil {
		err = errors.Join(err, w.f.Close())
	}
	if w.connsF != nil {
		err = errors.Join(err, w.connsF.Close())
	}
	if w.enc != nil {
		w.enc.Close()
	}
	if w.jenc != nil {
		w.jenc.Close()
	}
	if w.senc != nil {
		w.sealMu.Lock()
		w.senc.Close()
		w.sealMu.Unlock()
	}
	if w.lock != nil {
		err = errors.Join(err, w.lock.Release())
	}
	return err
}
