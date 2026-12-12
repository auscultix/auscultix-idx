package streamstore

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
)

// Reader reads a stream folder, also while a writer in another process adds to it. It sees complete frames and
// complete parts only. Safe for use from several goroutines.
type Reader struct {
	dir   string
	mu    sync.Mutex
	dec   *zstd.Decoder
	cache map[string]*part // decoded parts (files never change, so the name is the key)
	order []string
}

const cacheParts = 8

// NewReader opens a folder for reading. The folder need not exist yet.
func NewReader(dir string) (*Reader, error) {
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
	if err != nil {
		return nil, err
	}
	return &Reader{dir: dir, dec: dec, cache: map[string]*part{}}, nil
}

// Close lets go of the decoder.
func (r *Reader) Close() { r.dec.Close() }

// Floor gives the numbers already used and the raw records deleted.
func (r *Reader) Floor() Floor {
	var f Floor
	if b, err := os.ReadFile(filepath.Join(r.dir, "floor.json")); err == nil {
		_ = json.Unmarshal(b, &f)
	}
	return f
}

// Meta gives a document stored with Writer.SetMeta (nil when there is none).
func (r *Reader) Meta(name string) []byte {
	b, _ := os.ReadFile(filepath.Join(r.dir, "meta-"+name+".json"))
	return b
}

// Conns gives the connection events in order.
func (r *Reader) Conns() ([]ConnEvent, error) { return readConnLog(filepath.Join(r.dir, "conns.log")) }

// openFile opens a file that a writer in another process may be renaming or deleting at that moment. On Windows that
// shows as "in use" or "access denied" for a short time: try again, and report a file that has gone as not existing.
func openFile(p string) (*os.File, error) {
	for i := 0; ; i++ {
		f, err := os.Open(p)
		if err == nil || os.IsNotExist(err) {
			return f, err
		}
		if _, serr := os.Stat(p); os.IsNotExist(serr) {
			return nil, os.ErrNotExist
		}
		if i >= 100 {
			return nil, err
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func readFile(p string) ([]byte, error) {
	f, err := openFile(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	b := make([]byte, st.Size())
	_, err = f.ReadAt(b, 0)
	return b, err
}

func readHeadFile(p string) (*partHead, error) {
	f, err := openFile(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var b [8]byte
	if _, err := f.ReadAt(b[:], 0); err != nil {
		return nil, err
	}
	n := int(binary.LittleEndian.Uint32(b[4:]))
	buf := make([]byte, 8+n)
	if _, err := f.ReadAt(buf, 0); err != nil {
		return nil, err
	}
	h, _, err := readPartHead(buf)
	return h, err
}

// Checkpoint is the checkpoint stored with the newest part (zero when there is no part).
func (r *Reader) Checkpoint() (Checkpoint, error) {
	parts, err := listParts(r.dir)
	if err != nil || len(parts) == 0 {
		return Checkpoint{}, err
	}
	for i := len(parts) - 1; i >= 0; i-- {
		h, err := readHeadFile(parts[i].path)
		if err == nil {
			return h.Checkpoint, nil
		}
		if !os.IsNotExist(err) {
			return Checkpoint{}, err
		}
	}
	return Checkpoint{}, nil
}

// segments lists the raw files with their complete frames.
func (r *Reader) segments() ([]*segment, error) {
	segs, err := listSegments(r.dir)
	if err != nil {
		return nil, err
	}
	out := segs[:0]
	for _, s := range segs {
		if err := s.scan(false); err != nil {
			if os.IsNotExist(err) {
				continue // deleted while we looked
			}
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// Last is the number of the newest raw record readers can see (0 = none), and the raw bytes kept.
func (r *Reader) Last() (last int64, bytes int64, err error) {
	segs, err := r.segments()
	if err != nil {
		return 0, 0, err
	}
	for _, s := range segs {
		bytes += s.rawBytes()
		if len(s.frames) > 0 {
			last = s.last()
		}
	}
	return last, bytes, nil
}

// Raw calls fn for the raw records numbered from..to (inclusive), oldest first, or newest first with desc, until fn
// returns false. A record's Data is only valid during the call.
func (r *Reader) Raw(from, to int64, desc bool, fn func(Raw) bool) error {
	segs, err := r.segments()
	if err != nil {
		return err
	}
	type pick struct {
		s *segment
		f frameAt
	}
	var picks []pick
	for _, s := range segs {
		for _, f := range s.frames {
			if f.last() >= from && f.First <= to {
				picks = append(picks, pick{s, f})
			}
		}
	}
	if desc {
		for i, j := 0, len(picks)-1; i < j; i, j = i+1, j-1 {
			picks[i], picks[j] = picks[j], picks[i]
		}
	}
	var open *os.File
	var openPath string
	defer func() {
		if open != nil {
			open.Close()
		}
	}()
	var zb, body []byte
	for _, p := range picks {
		if openPath != p.s.path {
			if open != nil {
				open.Close()
			}
			if open, err = openFile(p.s.path); err != nil {
				if os.IsNotExist(err) {
					open = nil
					continue
				}
				return err
			}
			openPath = p.s.path
		}
		if cap(zb) < p.f.ZLen {
			zb = make([]byte, p.f.ZLen)
		}
		zb = zb[:p.f.ZLen]
		if _, err := open.ReadAt(zb, p.f.off+frameHeader); err != nil {
			return err
		}
		r.mu.Lock()
		body, err = r.dec.DecodeAll(zb, body[:0])
		r.mu.Unlock()
		if err != nil {
			return errCorrupt
		}
		var recs []Raw
		stop := false
		err = decodeRecords(body, p.f.frameHead, func(x Raw) bool {
			if x.Seq < from || x.Seq > to {
				return true
			}
			if desc {
				recs = append(recs, x)
				return true
			}
			if !fn(x) {
				stop = true
				return false
			}
			return true
		})
		if err != nil {
			return err
		}
		for i := len(recs) - 1; i >= 0 && !stop; i-- {
			stop = !fn(recs[i])
		}
		if stop {
			return nil
		}
	}
	return nil
}

// RowQuery chooses rows. Zero values do not limit.
type RowQuery struct {
	Desc          bool  // newest first
	After, Before int64 // ids: After < id < Before
	RawAfter      int64 // RawAfter < RawFrom
	RawUpto       int64 // RawFrom <= RawUpto
	TFrom, TTo    int64 // TFrom <= T <= TTo
	Name          string
	States        []string // one of these
	Match         func(*Row) bool
}

// Rows calls fn for each chosen row until it returns false. Rows made from deleted raw data are left out. A row
// must be copied to be kept after the call.
func (r *Reader) Rows(q RowQuery, fn func(*Row) bool) error {
	parts, err := listParts(r.dir)
	if err != nil {
		return err
	}
	cut := r.Floor().Cut
	if q.Desc {
		for i, j := 0, len(parts)-1; i < j; i, j = i+1, j-1 {
			parts[i], parts[j] = parts[j], parts[i]
		}
	}
	for _, pf := range parts {
		if (q.After > 0 && pf.last <= q.After) || (q.Before > 0 && pf.first >= q.Before) {
			continue
		}
		var h *partHead
		if q.TFrom != 0 || q.TTo != 0 || q.RawAfter != 0 || q.RawUpto != 0 || q.Name != "" || cut != 0 {
			if h, err = r.head(pf.path); err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return err
			}
			if (q.TTo != 0 && h.TMin > q.TTo) || (q.TFrom != 0 && h.TMax < q.TFrom) || (q.RawUpto != 0 && h.RawMin > q.RawUpto) ||
				(q.RawAfter != 0 && h.RawMax <= q.RawAfter) || h.RawMax <= cut || (q.Name != "" && !has(h.Names, q.Name)) {
				continue
			}
		}
		pt, err := r.part(pf.path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return err
		}
		lo, hi := 0, len(pt.rows) // rows lo..hi-1 can match
		if pt.head.TSorted {
			if q.TFrom != 0 {
				lo = sort.Search(len(pt.rows), func(i int) bool { return pt.rows[i].T >= q.TFrom })
			}
			if q.TTo != 0 {
				hi = sort.Search(len(pt.rows), func(i int) bool { return pt.rows[i].T > q.TTo })
			}
		}
		for k := lo; k < hi; k++ {
			i := k
			if q.Desc {
				i = hi - 1 - (k - lo)
			}
			x := &pt.rows[i]
			if (q.After > 0 && x.ID <= q.After) || (q.Before > 0 && x.ID >= q.Before) || x.RawFrom <= cut ||
				(q.RawAfter != 0 && x.RawFrom <= q.RawAfter) || (q.RawUpto != 0 && x.RawFrom > q.RawUpto) ||
				(q.TFrom != 0 && x.T < q.TFrom) || (q.TTo != 0 && x.T > q.TTo) || (q.Name != "" && x.Name != q.Name) ||
				(len(q.States) > 0 && !has(q.States, x.State)) || (q.Match != nil && !q.Match(x)) {
				continue
			}
			if !fn(x) {
				return nil
			}
		}
	}
	return nil
}

func has(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

func (r *Reader) head(p string) (*partHead, error) {
	r.mu.Lock()
	pt := r.cache[filepath.Base(p)]
	r.mu.Unlock()
	if pt != nil {
		return pt.head, nil
	}
	return readHeadFile(p)
}

func (r *Reader) part(p string) (*part, error) {
	key := filepath.Base(p)
	r.mu.Lock()
	defer r.mu.Unlock()
	if pt := r.cache[key]; pt != nil {
		return pt, nil
	}
	b, err := readFile(p)
	if err != nil {
		return nil, err
	}
	pt, err := decodePart(b, r.dec)
	if err != nil {
		return nil, err
	}
	if len(r.order) >= cacheParts {
		delete(r.cache, r.order[0])
		r.order = r.order[1:]
	}
	r.cache[key], r.order = pt, append(r.order, key)
	return pt, nil
}
