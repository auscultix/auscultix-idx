package dsl

// Secondary and unique indexes, kept in a B+tree file per table (index.bt).
//
// Recent changes stay in memory (a delta) and are written to the tree in one commit when the
// delta grows and when the table closes. Before each commit the table itself is synced, and
// the commit records the table's next row id (the stamp): every row below it is in the tree.
// On open only rows from the stamp on are indexed again, instead of every row.
//
// After a crash the tree may still hold entries of rows deleted after its last commit. That
// is harmless by design: column lookups return a superset of rows and every row is checked
// against the WHERE clause again, and a unique-key entry read from the tree is confirmed
// against the row before it counts as a conflict.

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"auscultix-idx/pkg/btree"
	"auscultix-idx/pkg/segment"
)

const (
	indexFile    = "index.bt"
	indexVersion = "idx2"
	maxIndexText = 200 // longer text values are indexed by their first bytes (lookups stay a superset)
)

type colIndex struct {
	t    *btree.Tree
	pfx  []byte              // "c" + column + 0
	add  map[uint64]string   // doc ID -> raw value, not yet in the tree
	gone map[uint64][]string // doc ID -> raw values whose tree entries no longer count
}

func newColIndex(t *btree.Tree, col string) *colIndex {
	return &colIndex{t: t, pfx: append(append([]byte("c"), col...), 0),
		add: map[uint64]string{}, gone: map[uint64][]string{}}
}

func parseNum(v string) (float64, bool) {
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	return f, err == nil && f == f
}

func sortableFloat(f float64) []byte {
	if f == 0 {
		f = 0 // -0 and 0 are one key
	}
	b := math.Float64bits(f)
	if b>>63 == 0 {
		b ^= 1 << 63
	} else {
		b = ^b
	}
	var out [8]byte
	binary.BigEndian.PutUint64(out[:], b)
	return out[:]
}

func unsortableFloat(k []byte) float64 {
	b := binary.BigEndian.Uint64(k)
	if b>>63 == 1 {
		b ^= 1 << 63
	} else {
		b = ^b
	}
	return math.Float64frombits(b)
}

// escText lower-cases, cuts and escapes text so that byte order is kept and a terminator
// (0,0) can follow: 0 becomes 0,1.
func escText(v string) []byte {
	v = strings.ToLower(v)
	if len(v) > maxIndexText {
		v = v[:maxIndexText]
	}
	out := make([]byte, 0, len(v)+2)
	for i := 0; i < len(v); i++ {
		if v[i] == 0 {
			out = append(out, 0, 1)
		} else {
			out = append(out, v[i])
		}
	}
	return out
}

func (ix *colIndex) numPrefix() []byte { return append(append([]byte(nil), ix.pfx...), 'N') }
func (ix *colIndex) txtPrefix() []byte { return append(append([]byte(nil), ix.pfx...), 'T') }

func idBytes(id uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], id)
	return b[:]
}

func (ix *colIndex) key(raw string, id uint64) []byte {
	if f, ok := parseNum(raw); ok {
		return append(append(ix.numPrefix(), sortableFloat(f)...), idBytes(id)...)
	}
	return append(append(append(ix.txtPrefix(), escText(raw)...), 0, 0), idBytes(id)...)
}

// put records the value of a new doc id.
func (ix *colIndex) put(id uint64, raw string) { ix.add[id] = raw }

// remove takes the value raw of doc id out of the index.
func (ix *colIndex) remove(id uint64, raw string) {
	delete(ix.add, id)
	ix.gone[id] = append(ix.gone[id], raw)
}

func (ix *colIndex) pending() int { return len(ix.add) + len(ix.gone) }

// treeOp is one change to apply; changes go in key order, so neighbouring keys share pages.
type treeOp struct {
	key, val []byte
	del      bool
}

func applyOps(t *btree.Tree, ops []treeOp) error {
	sort.SliceStable(ops, func(i, j int) bool { return bytes.Compare(ops[i].key, ops[j].key) < 0 })
	for _, op := range ops {
		if op.del {
			if _, err := t.Delete(op.key); err != nil {
				return err
			}
		} else if err := t.Put(op.key, op.val); err != nil {
			return err
		}
	}
	return nil
}

// flush writes the delta into the tree (not yet committed).
func (ix *colIndex) flush() error {
	ops := make([]treeOp, 0, len(ix.add)+len(ix.gone))
	for id, raws := range ix.gone {
		for _, raw := range raws {
			ops = append(ops, treeOp{key: ix.key(raw, id), del: true})
		}
	}
	for id, raw := range ix.add {
		ops = append(ops, treeOp{key: ix.key(raw, id)})
	}
	return applyOps(ix.t, ops)
}

func (ix *colIndex) clearDelta() {
	ix.add, ix.gone = map[uint64]string{}, map[uint64][]string{}
}

func (ix *colIndex) keep(id uint64, out map[uint64]struct{}) {
	if _, g := ix.gone[id]; !g {
		out[id] = struct{}{}
	}
}

// scan visits tree entries from from while they start with pfx and stop(k) is false.
func (ix *colIndex) scan(from, pfx []byte, stop func(k []byte) bool, out map[uint64]struct{}) bool {
	err := ix.t.Ascend(from, func(k, _ []byte) bool {
		if !bytes.HasPrefix(k, pfx) || (stop != nil && stop(k)) || len(k) < 8 {
			return false
		}
		ix.keep(binary.BigEndian.Uint64(k[len(k)-8:]), out)
		return true
	})
	return err == nil
}

// lookupEq adds doc IDs whose value may equal v (case-insensitive superset of "=" and IN).
// ok is false when the index could not be read; the caller scans instead.
func (ix *colIndex) lookupEq(v string, out map[uint64]struct{}) bool {
	if f, ok := parseNum(v); ok {
		p := append(ix.numPrefix(), sortableFloat(f)...)
		if !ix.scan(p, p, nil, out) {
			return false
		}
	}
	p := append(append(ix.txtPrefix(), escText(v)...), 0, 0)
	if !ix.scan(p, p, nil, out) {
		return false
	}
	for id, raw := range ix.add {
		if strings.EqualFold(raw, v) {
			out[id] = struct{}{}
		} else if f, ok := parseNum(v); ok {
			if g, ok2 := parseNum(raw); ok2 && g == f {
				out[id] = struct{}{}
			}
		}
	}
	return true
}

// lookupEqCap is lookupEq that gives up once more than limit rows are found: ok is false then
// (or when the index could not be read). Used to pick the most selective of several equalities.
func (ix *colIndex) lookupEqCap(v string, limit int, out map[uint64]struct{}) bool {
	over := false
	scan := func(p []byte) bool {
		err := ix.t.Ascend(p, func(k, _ []byte) bool {
			if !bytes.HasPrefix(k, p) || len(k) < 8 {
				return false
			}
			ix.keep(binary.BigEndian.Uint64(k[len(k)-8:]), out)
			if len(out) > limit {
				over = true
				return false
			}
			return true
		})
		return err == nil && !over
	}
	if f, ok := parseNum(v); ok {
		if !scan(append(ix.numPrefix(), sortableFloat(f)...)) {
			return false
		}
	}
	if !scan(append(append(ix.txtPrefix(), escText(v)...), 0, 0)) {
		return false
	}
	for id, raw := range ix.add {
		if strings.EqualFold(raw, v) {
			out[id] = struct{}{}
		} else if f, ok := parseNum(v); ok {
			if g, ok2 := parseNum(raw); ok2 && g == f {
				out[id] = struct{}{}
			}
		}
	}
	return len(out) <= limit
}

// bound is one end of a range. A missing end is unbounded.
type bound struct {
	set bool
	v   string
	inc bool
}

// lookupRange adds doc IDs whose value may fall between lo and hi under compareValues ordering.
// ok is false when the bounds mix numbers and text or the index could not be read; the caller
// scans instead.
func (ix *colIndex) lookupRange(lo, hi bound, out map[uint64]struct{}) bool {
	loN, loIsNum := parseNum(lo.v)
	hiN, hiIsNum := parseNum(hi.v)
	if lo.set && hi.set && loIsNum != hiIsNum {
		return false
	}
	numeric := (lo.set && loIsNum) || (hi.set && hiIsNum)
	inRange := func(raw string) bool {
		if lo.set {
			c := compareValues(raw, lo.v)
			if c < 0 || (c == 0 && !lo.inc) {
				return false
			}
		}
		if hi.set {
			c := compareValues(raw, hi.v)
			if c > 0 || (c == 0 && !hi.inc) {
				return false
			}
		}
		return true
	}
	np := ix.numPrefix()
	if numeric {
		from := np
		if lo.set {
			from = append(append([]byte(nil), np...), sortableFloat(loN)...)
		}
		var stop func([]byte) bool
		if hi.set {
			lim := sortableFloat(hiN)
			stop = func(k []byte) bool { return len(k) >= len(np)+8 && bytes.Compare(k[len(np):len(np)+8], lim) > 0 }
		}
		if !ix.scan(from, np, stop, out) {
			return false
		}
		// text values compare as lower-cased strings against the bound text
		if !ix.textRange(lo, hi, out) {
			return false
		}
	} else {
		if !ix.textRange(lo, hi, out) {
			return false
		}
		// numbers compare as strings against a text bound: no order to use, check each
		err := ix.t.Ascend(np, func(k, _ []byte) bool {
			if !bytes.HasPrefix(k, np) || len(k) != len(np)+16 {
				return false
			}
			id := binary.BigEndian.Uint64(k[len(np)+8:])
			if _, g := ix.gone[id]; !g && inRange(strconv.FormatFloat(unsortableFloat(k[len(np):]), 'f', -1, 64)) {
				out[id] = struct{}{}
			}
			return true
		})
		if err != nil {
			return false
		}
	}
	for id, raw := range ix.add {
		if inRange(raw) {
			out[id] = struct{}{}
		}
	}
	return true
}

func (ix *colIndex) textRange(lo, hi bound, out map[uint64]struct{}) bool {
	tp := ix.txtPrefix()
	from := tp
	if lo.set {
		from = append(append([]byte(nil), tp...), escText(lo.v)...)
	}
	var stop func([]byte) bool
	if hi.set {
		lim := append(append(append(append([]byte(nil), tp...), escText(hi.v)...), 0, 0), bytes.Repeat([]byte{0xff}, 8)...)
		stop = func(k []byte) bool { return bytes.Compare(k, lim) > 0 }
	}
	return ix.scan(from, tp, stop, out)
}

// uniqueIndex maps the values of a unique key to the row that has them.
type uniqueIndex struct {
	t    *btree.Tree
	pfx  []byte // "u" + constraint + 0
	over map[string]uniqEnt
}

type uniqEnt struct {
	id  uint64
	del bool
}

func newUniqueIndex(t *btree.Tree, ck string) *uniqueIndex {
	return &uniqueIndex{t: t, pfx: append(append([]byte("u"), ck...), 0), over: map[string]uniqEnt{}}
}

func (u *uniqueIndex) key(kv string) []byte {
	if len(kv) <= 400 {
		return append(append(append([]byte(nil), u.pfx...), 'r'), kv...)
	}
	h := sha256.Sum256([]byte(kv))
	return append(append(append([]byte(nil), u.pfx...), 'h'), h[:]...)
}

// get returns the row holding kv; fromTree tells that it came from the tree (it may be stale
// after a crash and must be confirmed against the row).
func (u *uniqueIndex) get(kv string) (id uint64, fromTree, ok bool) {
	if e, ok := u.over[kv]; ok {
		return e.id, false, !e.del
	}
	v, found, err := u.t.Get(u.key(kv))
	if err != nil || !found || len(v) != 8 {
		return 0, false, false
	}
	return binary.BigEndian.Uint64(v), true, true
}

func (u *uniqueIndex) set(kv string, id uint64) { u.over[kv] = uniqEnt{id: id} }

func (u *uniqueIndex) del(kv string, id uint64) {
	if cur, _, ok := u.get(kv); ok && cur == id {
		u.over[kv] = uniqEnt{del: true}
	}
}

func (u *uniqueIndex) flush() error {
	ops := make([]treeOp, 0, len(u.over))
	for kv, e := range u.over {
		if e.del {
			ops = append(ops, treeOp{key: u.key(kv), del: true})
		} else {
			ops = append(ops, treeOp{key: u.key(kv), val: idBytes(e.id)})
		}
	}
	return applyOps(u.t, ops)
}

// --- table level ---

// indexLoad tells how the last table open filled its indexes (for tests and timing).
type indexLoad struct {
	resumed bool // from the index file, else rebuilt from every row
	rows    int  // rows indexed while opening
}

var lastIndexLoad indexLoad

func (mt *managedTable) indexSchema() string {
	cols := mt.indexedColumns()
	sort.Strings(cols)
	cons := []string{}
	for _, ck := range mt.constraintListLocked() {
		cons = append(cons, ck.id)
	}
	return indexVersion + "|" + strings.Join(cols, ",") + "|" + strings.Join(cons, ";")
}

func (mt *managedTable) indexPending() int {
	n := 0
	for _, ix := range mt.fieldIdx {
		n += ix.pending()
	}
	for _, u := range mt.uniqueIdx {
		n += len(u.over)
	}
	return n
}

// maybeCommitIndexLocked commits the delta when it has grown. Holds idxMu.
func (mt *managedTable) maybeCommitIndexLocked() {
	if mt.idxTree == nil {
		return
	}
	lim := 4096
	if c := int(mt.idxTree.Count() / 4); c > lim {
		lim = c
	}
	if mt.indexPending() > lim {
		_ = mt.commitIndexLocked() // on failure the delta stays in memory and is tried again
	}
}

// commitIndexLocked syncs the table, then writes the delta and the stamp in one commit.
func (mt *managedTable) commitIndexLocked() error {
	if mt.idxTree == nil || mt.idxTree.ReadOnly() {
		return nil // read-only: changes since the file's last commit stay in memory
	}
	if err := mt.target.Sync(); err != nil {
		return err
	}
	stamp := mt.target.Stats().NextDocID
	apply := func() error {
		for _, ix := range mt.fieldIdx {
			if err := ix.flush(); err != nil {
				return err
			}
		}
		for _, u := range mt.uniqueIdx {
			if err := u.flush(); err != nil {
				return err
			}
		}
		if err := mt.idxTree.Put([]byte("m:schema"), []byte(mt.indexSchema())); err != nil {
			return err
		}
		if err := mt.idxTree.Put([]byte("m:stamp"), idBytes(stamp)); err != nil {
			return err
		}
		return mt.idxTree.Put([]byte("m:nextseq"), idBytes(mt.spec.NextSeq))
	}
	if err := apply(); err != nil {
		_ = mt.idxTree.Rollback()
		return err
	}
	if err := mt.idxTree.Commit(); err != nil {
		return err // rolled back by the tree; the delta is still here
	}
	for _, ix := range mt.fieldIdx {
		ix.clearDelta()
	}
	for _, u := range mt.uniqueIdx {
		u.over = map[string]uniqEnt{}
	}
	return nil
}

// closeIndex commits what is left and closes the file; called before the table closes.
func (mt *managedTable) closeIndex() error {
	mt.idxMu.Lock()
	defer mt.idxMu.Unlock()
	if mt.idxTree == nil {
		return nil
	}
	err := mt.commitIndexLocked()
	if cerr := mt.idxTree.Close(); err == nil {
		err = cerr
	}
	mt.idxTree = nil
	return err
}

// abandonIndex closes the index file without writing the delta.
func (mt *managedTable) abandonIndex() {
	mt.idxMu.Lock()
	defer mt.idxMu.Unlock()
	if mt.idxTree != nil {
		_ = mt.idxTree.Close()
		mt.idxTree = nil
	}
}

// openIndexTreeLocked opens the index file. resumeFrom is the first row id it lacks; ok is
// false when the file was new, unreadable or made for other indexes (then it starts empty).
func (mt *managedTable) openIndexTreeLocked() (resumeFrom uint64, ok bool, err error) {
	if mt.idxTree != nil {
		_ = mt.idxTree.Close()
		mt.idxTree = nil
	}
	path := ""
	if mt.dir != "" {
		path = filepath.Join(mt.dir, indexFile)
		if !mt.readOnly {
			_ = os.Remove(filepath.Join(mt.dir, "index.snap")) // the earlier snapshot format
		}
	}
	var t *btree.Tree
	if mt.readOnly {
		t, err = btree.OpenReadOnly(path)
	} else {
		t, err = btree.Open(path)
	}
	if err == nil {
		schema, found, gerr := t.Get([]byte("m:schema"))
		stamp, found2, gerr2 := t.Get([]byte("m:stamp"))
		seq, _, _ := t.Get([]byte("m:nextseq"))
		if gerr == nil && gerr2 == nil && found && found2 && string(schema) == mt.indexSchema() && len(stamp) == 8 {
			mt.idxTree = t
			if len(seq) == 8 {
				if n := binary.BigEndian.Uint64(seq); n > mt.spec.NextSeq {
					mt.spec.NextSeq = n
				}
			}
			return binary.BigEndian.Uint64(stamp), true, nil
		}
		_ = t.Close()
	}
	if mt.readOnly { // no usable index file: build the indexes in memory
		path = ""
	}
	if path != "" {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return 0, false, err
		}
	}
	if t, err = btree.Open(path); err != nil {
		return 0, false, err
	}
	mt.idxTree = t
	return 0, false, nil
}

// docsFrom returns the live rows with id >= from.
func docsFrom(target Target, from uint64) ([]segment.Document, error) {
	segs, mem := target.SegmentsSnapshot()
	defer func() {
		for _, s := range segs {
			s.Release()
		}
	}()
	var out []segment.Document
	for _, s := range segs {
		if s.MaxDocID < from {
			continue
		}
		live, err := s.DocsFrom(from)
		if err != nil {
			return nil, err
		}
		out = append(out, live...)
	}
	var ids []uint64
	for _, d := range mem {
		if d.ID >= from {
			ids = append(ids, d.ID)
		}
	}
	if len(ids) > 0 {
		live, err := target.GetMany(ids) // the in-memory copy may include deleted rows
		if err != nil {
			return nil, err
		}
		out = append(out, live...)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// confirmUnique tells whether row id still holds kv for the constraint columns.
func (mt *managedTable) confirmUnique(id uint64, cols []string, kv string) bool {
	docs, err := mt.target.GetMany([]uint64{id})
	if err != nil {
		return true // cannot tell: keep the conflict
	}
	if len(docs) != 1 || docs[0].ID != id {
		return false
	}
	got, ok := compositeKeyValue(cols, docs[0])
	return ok && got == kv
}
