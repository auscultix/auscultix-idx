package appendlog

// Retention: records are never changed, but old ones can be removed (DeleteMany). A removed
// id is written to deleted.log, hidden from every read, and tombstoned in its sealed part.
// When the oldest parts hold nothing but removed records, Compact drops their files; their
// chain links stay (marked dropped) so the hash chain of the remaining parts still verifies.

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"

	"auscultix-idx/pkg/fsutil"
	"auscultix-idx/pkg/segment"
)

const deletedFile = "deleted.log"

// loadDeleted reads deleted.log (records: uint32 count, uint32 crc, count x uint64 ids) into
// l.dead, dropping a torn tail, and opens it for appending.
func (l *Log) loadDeleted() error {
	path := filepath.Join(l.dir, deletedFile)
	l.dead = map[uint64]bool{}
	if f, err := os.Open(path); err == nil {
		var good int64
		var hdr [8]byte
		for {
			if _, err := io.ReadFull(f, hdr[:]); err != nil {
				break
			}
			n := int(binary.LittleEndian.Uint32(hdr[0:4]))
			if n < 0 || n > 1<<24 {
				break
			}
			body := make([]byte, 8*n)
			if _, err := io.ReadFull(f, body); err != nil || crc32.ChecksumIEEE(body) != binary.LittleEndian.Uint32(hdr[4:8]) {
				break
			}
			for i := 0; i < n; i++ {
				l.dead[binary.LittleEndian.Uint64(body[8*i:])] = true
			}
			good += int64(8 + len(body))
		}
		st, _ := f.Stat()
		_ = f.Close()
		if st != nil && st.Size() > good {
			if err := os.Truncate(path, good); err != nil {
				return err
			}
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if len(l.dead) > 0 {
		ids := l.deadIDs()
		for _, p := range l.parts {
			if err := p.MarkDeletedMany(ids); err != nil {
				return err
			}
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	l.delF = f
	return nil
}

func (l *Log) deadIDs() []uint64 {
	ids := make([]uint64, 0, len(l.dead))
	for id := range l.dead {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func encodeDeleted(ids []uint64) []byte {
	body := make([]byte, 8*len(ids))
	for i, id := range ids {
		binary.LittleEndian.PutUint64(body[8*i:], id)
	}
	rec := make([]byte, 8, 8+len(body))
	binary.LittleEndian.PutUint32(rec[0:4], uint32(len(ids)))
	binary.LittleEndian.PutUint32(rec[4:8], crc32.ChecksumIEEE(body))
	return append(rec, body...)
}

// DeleteMany removes records. Ids that do not exist or are already removed are ignored.
func (l *Log) DeleteMany(ids []uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var fresh []uint64
	for _, id := range ids {
		if id == 0 || id >= l.nextSeq || l.dead[id] {
			continue
		}
		fresh = append(fresh, id)
	}
	if len(fresh) == 0 {
		return nil
	}
	for i := 0; i < len(fresh); i += 1 << 20 {
		end := i + 1<<20
		if end > len(fresh) {
			end = len(fresh)
		}
		if _, err := l.delF.Write(encodeDeleted(fresh[i:end])); err != nil {
			return err
		}
	}
	l.delDirty = true
	for _, id := range fresh {
		l.dead[id] = true
	}
	for _, p := range l.parts {
		if err := p.MarkDeletedMany(fresh); err != nil {
			return err
		}
	}
	return nil
}

// syncDeleted makes removals durable (with the WAL, under the batch and always policies).
func (l *Log) syncDeleted() error {
	l.mu.Lock()
	f, dirty := l.delF, l.delDirty
	l.delDirty = false
	l.mu.Unlock()
	if !dirty || f == nil {
		return nil
	}
	return f.Sync()
}

func (l *Log) liveMem() []segment.Document {
	if len(l.dead) == 0 {
		return append([]segment.Document(nil), l.memDocs...)
	}
	out := make([]segment.Document, 0, len(l.memDocs))
	for _, d := range l.memDocs {
		if !l.dead[d.ID] {
			out = append(out, d)
		}
	}
	return out
}

func (l *Log) memIndexOf(id uint64) (int, bool) {
	if l.dead[id] {
		return 0, false
	}
	i := sort.Search(len(l.memDocs), func(i int) bool { return l.memDocs[i].ID >= id })
	return i, i < len(l.memDocs) && l.memDocs[i].ID == id
}

// dropDeadPartsLocked removes the files of the oldest parts whose records are all removed
// (never the newest part, which fixes the next id after a restart) and forgets their ids.
func (l *Log) dropDeadPartsLocked() error {
	n := 0
	for n < len(l.parts)-1 {
		p := l.parts[n]
		if p.Meta.DocCount == 0 || p.DeadCount() < p.Meta.DocCount {
			break
		}
		n++
	}
	if n == 0 {
		return nil
	}
	gone := l.parts[:n]
	ids := map[string]bool{}
	for _, p := range gone {
		ids[filepath.Base(p.Dir)] = true
	}
	for i := range l.chain {
		if ids[l.chain[i].PartID] {
			l.chain[i].Dropped = true
		}
	}
	chainBytes, _ := json.MarshalIndent(l.chain, "", "  ")
	if err := fsutil.WriteFileAtomic(filepath.Join(l.dir, "chain.json"), chainBytes, 0644); err != nil {
		for i := range l.chain {
			if ids[l.chain[i].PartID] {
				l.chain[i].Dropped = false
			}
		}
		return err
	}
	for _, p := range gone {
		for _, d := range p.Docs {
			delete(l.dead, d.DocID)
		}
		p.MarkObsolete()
		p.Close()
	}
	l.parts = append([]*segment.Reader(nil), l.parts[n:]...)
	return l.rewriteDeletedLocked()
}

// rewriteDeletedLocked writes deleted.log again with the ids still in use.
func (l *Log) rewriteDeletedLocked() error {
	path := filepath.Join(l.dir, deletedFile)
	if l.delF != nil { // Windows cannot replace a file that is open
		_ = l.delF.Close()
		l.delF = nil
	}
	if err := fsutil.WriteFileAtomic(path, encodeDeleted(l.deadIDs()), 0644); err != nil {
		if f, oerr := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644); oerr == nil {
			l.delF = f
		}
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		l.delF = nil
		return fmt.Errorf("reopen %s: %w", deletedFile, err)
	}
	l.delF, l.delDirty = f, false
	return nil
}

// Compact seals buffered records and drops the files of fully removed old parts.
func (l *Log) Compact() error {
	if err := l.Seal(); err != nil {
		return err
	}
	l.waitSeal()
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.dropDeadPartsLocked()
}
