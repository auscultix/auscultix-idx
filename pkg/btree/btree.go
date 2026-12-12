// Package btree is an ordered key/value B+tree kept in one file, safe against crashes.
//
// Changes are copy-on-write: a node is never rewritten in place. Commit writes the changed
// nodes to free pages, syncs, then writes a meta page (two of them, used in turn) and syncs
// again. A crash at any point leaves the previous meta and every page it reaches untouched,
// so opening always finds the last complete commit. Each page carries a CRC32 checksum.
//
// Pages freed by a commit are reused only by later commits, never by the one that freed them
// (the previous tree must stay whole until the new meta is on disk).
//
// One writer at a time: Put, Delete, Commit and Rollback must not run alongside anything else.
// Get and Ascend may run together with each other.
package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"sort"
	"sync"
)

const (
	PageSize    = 4096
	MaxEntry    = 1000 // largest key+value; keeps at least 4 entries per page
	hdrSize     = 16
	metaMagic   = 0x31425841 // "AXB1"
	typeLeaf    = 1
	typeBranch  = 2
	typeFree    = 3
	virtBase    = uint64(1) << 62
	cacheLimit  = 2048
	minFill     = PageSize / 4
	freePerPage = (PageSize - hdrSize) / 8
)

var ErrCorrupt = errors.New("btree: damaged file")

type node struct {
	leaf bool
	keys [][]byte
	vals [][]byte // leaf
	kids []uint64 // branch: page ids, or virtual ids of changed nodes
	id   uint64   // page id, or virtual id when changed
}

// Keys in a page share their common start, which is stored once (keys of an index column
// all begin with the column's name, for example).
func commonPrefix(keys [][]byte) int {
	if len(keys) < 2 {
		return 0
	}
	a, b := keys[0], keys[len(keys)-1]
	n := 0
	for n < len(a) && n < len(b) && a[n] == b[n] {
		n++
	}
	return n
}

func sizeOf(leaf bool, keys, vals [][]byte) int {
	pl := commonPrefix(keys)
	s := hdrSize + pl
	for i, k := range keys {
		if leaf {
			s += 4 + len(k) - pl + len(vals[i])
		} else {
			s += 2 + len(k) - pl + 8
		}
	}
	return s
}

func (n *node) size() int { return sizeOf(n.leaf, n.keys, n.vals) }

type meta struct {
	txid, root, free, high, count uint64
}

type Tree struct {
	f         *os.File          // nil: in memory
	mem       map[uint64][]byte // pages of an in-memory tree
	m         meta              // last commit
	root      uint64            // current root (virtual while changed)
	high      uint64            // pages in use (file length / PageSize)
	free      []uint64          // reusable pages (sorted)
	pend      []uint64          // pages freed in this commit
	freePages []uint64          // pages holding the free list of the last commit
	dirty     map[uint64]*node
	nextVirt  uint64
	count     uint64

	mu    sync.Mutex // guards cache
	cache map[uint64]*node

	readOnly bool
}

// Open opens or creates a tree file; path "" makes a tree that lives in memory.
func Open(path string) (*Tree, error) {
	t := &Tree{dirty: map[uint64]*node{}, cache: map[uint64]*node{}, nextVirt: virtBase}
	if path == "" {
		t.mem = map[uint64][]byte{}
		return t, t.create()
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, err
	}
	t.f = f
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if st.Size() == 0 {
		if err := t.create(); err != nil {
			f.Close()
			return nil, err
		}
		return t, nil
	}
	if err := t.load(); err != nil {
		f.Close()
		return nil, err
	}
	return t, nil
}

// OpenReadOnly opens an existing tree file for reading. Changes stay in memory: Commit fails.
func OpenReadOnly(path string) (*Tree, error) {
	t := &Tree{dirty: map[uint64]*node{}, cache: map[uint64]*node{}, nextVirt: virtBase, readOnly: true}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	t.f = f
	if err := t.load(); err != nil {
		f.Close()
		return nil, err
	}
	return t, nil
}

// ReadOnly: opened with OpenReadOnly.
func (t *Tree) ReadOnly() bool { return t.readOnly }

func (t *Tree) create() error {
	leaf := &node{leaf: true, id: 2}
	if err := t.writePage(2, encodeNode(leaf)); err != nil {
		return err
	}
	m := meta{txid: 0, root: 2, high: 3}
	if err := t.writeMeta(1, m); err != nil {
		return err
	}
	m.txid = 1
	if err := t.writeMeta(0, m); err != nil {
		return err
	}
	if err := t.sync(); err != nil {
		return err
	}
	return t.load()
}

func (t *Tree) Close() error {
	if t.f == nil {
		return nil
	}
	err := t.f.Close()
	t.f = nil
	return err
}

// Count is the number of keys (including uncommitted changes).
func (t *Tree) Count() uint64 { return t.count }

// TxID is the number of the last commit.
func (t *Tree) TxID() uint64 { return t.m.txid }

func (t *Tree) sync() error {
	if t.f == nil {
		return nil
	}
	return t.f.Sync()
}

func (t *Tree) readPage(id uint64) ([]byte, error) {
	if t.mem != nil {
		p, ok := t.mem[id]
		if !ok {
			return nil, ErrCorrupt
		}
		return p, nil
	}
	p := make([]byte, PageSize)
	if _, err := t.f.ReadAt(p, int64(id)*PageSize); err != nil {
		return nil, fmt.Errorf("%w: page %d: %v", ErrCorrupt, id, err)
	}
	return p, nil
}

func (t *Tree) writePage(id uint64, p []byte) error {
	binary.LittleEndian.PutUint32(p[4:8], 0)
	binary.LittleEndian.PutUint32(p[4:8], crc32.ChecksumIEEE(p))
	if t.mem != nil {
		t.mem[id] = append([]byte(nil), p...)
		return nil
	}
	_, err := t.f.WriteAt(p, int64(id)*PageSize)
	return err
}

func checkPage(p []byte) bool {
	want := binary.LittleEndian.Uint32(p[4:8])
	binary.LittleEndian.PutUint32(p[4:8], 0)
	got := crc32.ChecksumIEEE(p)
	binary.LittleEndian.PutUint32(p[4:8], want)
	return got == want
}

func (t *Tree) writeMeta(slot uint64, m meta) error {
	p := make([]byte, PageSize)
	binary.LittleEndian.PutUint32(p[8:12], metaMagic)
	binary.LittleEndian.PutUint32(p[12:16], PageSize)
	for i, v := range []uint64{m.txid, m.root, m.free, m.high, m.count} {
		binary.LittleEndian.PutUint64(p[16+8*i:], v)
	}
	return t.writePage(slot, p)
}

func (t *Tree) readMeta(slot uint64) (meta, bool) {
	p, err := t.readPage(slot)
	if err != nil || !checkPage(p) || binary.LittleEndian.Uint32(p[8:12]) != metaMagic || binary.LittleEndian.Uint32(p[12:16]) != PageSize {
		return meta{}, false
	}
	var v [5]uint64
	for i := range v {
		v[i] = binary.LittleEndian.Uint64(p[16+8*i:])
	}
	return meta{txid: v[0], root: v[1], free: v[2], high: v[3], count: v[4]}, true
}

// load reads the newest valid meta and its free list.
func (t *Tree) load() error {
	m0, ok0 := t.readMeta(0)
	m1, ok1 := t.readMeta(1)
	switch {
	case ok0 && (!ok1 || m0.txid > m1.txid):
		t.m = m0
	case ok1:
		t.m = m1
	default:
		return fmt.Errorf("%w: no valid meta page", ErrCorrupt)
	}
	t.root, t.high, t.count = t.m.root, t.m.high, t.m.count
	t.free, t.freePages, t.pend = nil, nil, nil
	t.dirty = map[uint64]*node{}
	for id := t.m.free; id != 0; {
		if id >= t.high {
			return fmt.Errorf("%w: free list page %d", ErrCorrupt, id)
		}
		p, err := t.readPage(id)
		if err != nil {
			return err
		}
		if !checkPage(p) || p[0] != typeFree {
			return fmt.Errorf("%w: free list page %d", ErrCorrupt, id)
		}
		t.freePages = append(t.freePages, id)
		n := int(binary.LittleEndian.Uint16(p[2:4]))
		if n > freePerPage {
			return ErrCorrupt
		}
		for i := 0; i < n; i++ {
			t.free = append(t.free, binary.LittleEndian.Uint64(p[hdrSize+8*i:]))
		}
		id = binary.LittleEndian.Uint64(p[8:16])
	}
	sort.Slice(t.free, func(i, j int) bool { return t.free[i] < t.free[j] })
	return nil
}

func encodeNode(n *node) []byte {
	p := make([]byte, PageSize)
	if n.leaf {
		p[0] = typeLeaf
	} else {
		p[0] = typeBranch
	}
	binary.LittleEndian.PutUint16(p[2:4], uint16(len(n.keys)))
	pl := commonPrefix(n.keys)
	binary.LittleEndian.PutUint16(p[8:10], uint16(pl))
	o := hdrSize
	if pl > 0 {
		o += copy(p[o:], n.keys[0][:pl])
	}
	for i, k := range n.keys {
		k = k[pl:]
		binary.LittleEndian.PutUint16(p[o:], uint16(len(k)))
		if n.leaf {
			binary.LittleEndian.PutUint16(p[o+2:], uint16(len(n.vals[i])))
			o += 4
			o += copy(p[o:], k)
			o += copy(p[o:], n.vals[i])
		} else {
			o += 2
			o += copy(p[o:], k)
			binary.LittleEndian.PutUint64(p[o:], n.kids[i])
			o += 8
		}
	}
	return p
}

func decodeNode(id uint64, p []byte) (*node, error) {
	if !checkPage(p) || (p[0] != typeLeaf && p[0] != typeBranch) {
		return nil, fmt.Errorf("%w: page %d", ErrCorrupt, id)
	}
	n := &node{leaf: p[0] == typeLeaf, id: id}
	cnt := int(binary.LittleEndian.Uint16(p[2:4]))
	pl := int(binary.LittleEndian.Uint16(p[8:10]))
	if hdrSize+pl > len(p) {
		return nil, ErrCorrupt
	}
	prefix := p[hdrSize : hdrSize+pl]
	o := hdrSize + pl
	buf := make([]byte, 0, cnt*pl+PageSize)
	full := func(suffix []byte) []byte {
		start := len(buf)
		buf = append(append(buf, prefix...), suffix...)
		return buf[start:len(buf):len(buf)]
	}
	for i := 0; i < cnt; i++ {
		if o+2 > len(p) {
			return nil, ErrCorrupt
		}
		kl := int(binary.LittleEndian.Uint16(p[o:]))
		if n.leaf {
			if o+4 > len(p) {
				return nil, ErrCorrupt
			}
			vl := int(binary.LittleEndian.Uint16(p[o+2:]))
			o += 4
			if o+kl+vl > len(p) {
				return nil, ErrCorrupt
			}
			n.keys = append(n.keys, full(p[o:o+kl]))
			n.vals = append(n.vals, p[o+kl:o+kl+vl:o+kl+vl])
			o += kl + vl
		} else {
			o += 2
			if o+kl+8 > len(p) {
				return nil, ErrCorrupt
			}
			n.keys = append(n.keys, full(p[o:o+kl]))
			n.kids = append(n.kids, binary.LittleEndian.Uint64(p[o+kl:]))
			o += kl + 8
		}
	}
	return n, nil
}

// cacheLocked keeps a decoded page, dropping others when the cache is full. Holds mu.
func (t *Tree) cacheLocked(id uint64, n *node) {
	if len(t.cache) >= cacheLimit {
		for k := range t.cache {
			delete(t.cache, k)
			if len(t.cache) < cacheLimit*3/4 {
				break
			}
		}
	}
	t.cache[id] = n
}

func (t *Tree) node(id uint64) (*node, error) {
	if id >= virtBase {
		n := t.dirty[id]
		if n == nil {
			return nil, fmt.Errorf("btree: lost node %d", id)
		}
		return n, nil
	}
	t.mu.Lock()
	n := t.cache[id]
	t.mu.Unlock()
	if n != nil {
		return n, nil
	}
	if id < 2 || id >= t.high {
		return nil, fmt.Errorf("%w: page %d out of range", ErrCorrupt, id)
	}
	p, err := t.readPage(id)
	if err != nil {
		return nil, err
	}
	if n, err = decodeNode(id, p); err != nil {
		return nil, err
	}
	t.mu.Lock()
	t.cacheLocked(id, n)
	t.mu.Unlock()
	return n, nil
}

// childIndex is the child of branch n that may hold key (keys[0] counts as the lowest key).
func childIndex(n *node, key []byte) int {
	i := sort.Search(len(n.keys), func(i int) bool { return bytes.Compare(n.keys[i], key) > 0 })
	if i > 0 {
		i--
	}
	return i
}

func leafIndex(n *node, key []byte) (int, bool) {
	i := sort.Search(len(n.keys), func(i int) bool { return bytes.Compare(n.keys[i], key) >= 0 })
	return i, i < len(n.keys) && bytes.Equal(n.keys[i], key)
}

// Get returns the value of key.
func (t *Tree) Get(key []byte) ([]byte, bool, error) {
	n, err := t.node(t.root)
	for err == nil && !n.leaf {
		if len(n.kids) == 0 {
			return nil, false, ErrCorrupt
		}
		n, err = t.node(n.kids[childIndex(n, key)])
	}
	if err != nil {
		return nil, false, err
	}
	i, ok := leafIndex(n, key)
	if !ok {
		return nil, false, nil
	}
	return n.vals[i], true, nil
}

// Ascend calls fn for each key >= from in order until fn returns false. The slices are only
// valid during the call.
func (t *Tree) Ascend(from []byte, fn func(k, v []byte) bool) error {
	_, err := t.ascend(t.root, from, fn)
	return err
}

func (t *Tree) ascend(id uint64, from []byte, fn func(k, v []byte) bool) (bool, error) {
	n, err := t.node(id)
	if err != nil {
		return false, err
	}
	if n.leaf {
		i, _ := leafIndex(n, from)
		for ; i < len(n.keys); i++ {
			if !fn(n.keys[i], n.vals[i]) {
				return false, nil
			}
		}
		return true, nil
	}
	for i := childIndex(n, from); i < len(n.kids); i++ {
		more, err := t.ascend(n.kids[i], from, fn)
		if err != nil || !more {
			return false, err
		}
	}
	return true, nil
}

type step struct {
	n   *node
	idx int // index of n in its parent
}

// path descends to the leaf for key, making every node on the way writable.
func (t *Tree) path(key []byte) ([]step, error) {
	var p []step
	id, idx := t.root, -1
	for {
		n, err := t.node(id)
		if err != nil {
			return nil, err
		}
		if n.id < virtBase { // copy on write
			c := &node{leaf: n.leaf, id: t.nextVirt,
				keys: append([][]byte(nil), n.keys...)}
			if n.leaf {
				c.vals = append([][]byte(nil), n.vals...)
			} else {
				c.kids = append([]uint64(nil), n.kids...)
			}
			t.nextVirt++
			t.dirty[c.id] = c
			t.pend = append(t.pend, n.id)
			if idx < 0 {
				t.root = c.id
			} else {
				p[len(p)-1].n.kids[idx] = c.id
			}
			n = c
		}
		p = append(p, step{n, idx})
		if n.leaf {
			return p, nil
		}
		if len(n.kids) == 0 {
			return nil, ErrCorrupt
		}
		idx = childIndex(n, key)
		id = n.kids[idx]
	}
}

// Put sets key to val.
func (t *Tree) Put(key, val []byte) error {
	if len(key)+len(val) > MaxEntry || len(key) == 0 {
		return fmt.Errorf("btree: entry of %d bytes (1..%d)", len(key)+len(val), MaxEntry)
	}
	p, err := t.path(key)
	if err != nil {
		return err
	}
	leaf := p[len(p)-1].n
	k := append([]byte(nil), key...)
	v := append([]byte(nil), val...)
	// a branch's first key bounds its first child from below: keep it the smallest key, so
	// every page stays sorted (pages store the start their keys share once)
	for lvl := 0; lvl < len(p)-1; lvl++ {
		if br := p[lvl].n; p[lvl+1].idx == 0 && bytes.Compare(k, br.keys[0]) < 0 {
			br.keys[0] = k
		}
	}
	i, found := leafIndex(leaf, key)
	if found {
		leaf.vals[i] = v
		t.splitUp(p, i)
		return nil
	}
	leaf.keys = append(leaf.keys, nil)
	leaf.vals = append(leaf.vals, nil)
	copy(leaf.keys[i+1:], leaf.keys[i:])
	copy(leaf.vals[i+1:], leaf.vals[i:])
	leaf.keys[i], leaf.vals[i] = k, v
	t.count++
	t.splitUp(p, i)
	return nil
}

// splitUp splits the nodes on the path that no longer fit in a page, bottom up. pos is where
// the new entry went in the lowest node: an entry added after every key of the tree (keys
// arriving in order) leaves the left node full instead of half full.
func (t *Tree) splitUp(p []step, pos int) {
	rightEdge := true
	for lvl := 1; lvl < len(p); lvl++ {
		if p[lvl].idx != len(p[lvl-1].n.kids)-1 {
			rightEdge = false
		}
	}
	for lvl := len(p) - 1; lvl >= 0; lvl-- {
		n := p[lvl].n
		if n.size() <= PageSize {
			return
		}
		limit := PageSize / 2
		if rightEdge && pos == len(n.keys)-1 {
			limit = PageSize - MaxEntry/4
		}
		cuts := splitPoints(n, limit)
		var parts []*node
		for g := len(cuts) - 1; g >= 0; g-- { // new nodes for every group after the first
			from, to := cuts[g], len(n.keys)
			r := &node{leaf: n.leaf, id: t.nextVirt, keys: append([][]byte(nil), n.keys[from:to]...)}
			t.nextVirt++
			if n.leaf {
				r.vals = append([][]byte(nil), n.vals[from:to]...)
				n.vals = n.vals[:from:from]
			} else {
				r.kids = append([]uint64(nil), n.kids[from:to]...)
				n.kids = n.kids[:from:from]
			}
			n.keys = n.keys[:from:from]
			t.dirty[r.id] = r
			parts = append([]*node{r}, parts...)
		}
		if lvl == 0 {
			root := &node{id: t.nextVirt, keys: [][]byte{n.keys[0]}, kids: []uint64{n.id}}
			t.nextVirt++
			for _, r := range parts {
				root.keys = append(root.keys, r.keys[0])
				root.kids = append(root.kids, r.id)
			}
			t.dirty[root.id] = root
			t.root = root.id
			if root.size() > PageSize { // only with very many parts: grow one more level
				t.splitUp([]step{{root, -1}}, -1)
			}
			return
		}
		par, at := p[lvl-1].n, p[lvl].idx+1
		pos = at + len(parts) - 1
		keys := make([][]byte, 0, len(par.keys)+len(parts))
		kids := make([]uint64, 0, len(par.kids)+len(parts))
		keys = append(keys, par.keys[:at]...)
		kids = append(kids, par.kids[:at]...)
		for _, r := range parts {
			keys = append(keys, r.keys[0])
			kids = append(kids, r.id)
		}
		par.keys = append(keys, par.keys[at:]...)
		par.kids = append(kids, par.kids[at:]...)
	}
}

// splitPoints cuts the entries of n into groups that each fit in limit bytes (a group of one
// entry always fits a page); it returns the start of every group after the first.
func splitPoints(n *node, limit int) []int {
	ent := func(i int) int {
		if n.leaf {
			return 4 + len(n.keys[i]) + len(n.vals[i])
		}
		return 2 + len(n.keys[i]) + 8
	}
	var cuts []int
	start, sum := 0, 0
	for i := range n.keys {
		pl := 0
		if i > start {
			a, b := n.keys[start], n.keys[i]
			for pl < len(a) && pl < len(b) && a[pl] == b[pl] {
				pl++
			}
		}
		if i > start && hdrSize+pl+sum+ent(i)-(i-start+1)*pl > limit {
			cuts = append(cuts, i)
			start, sum = i, 0
		}
		sum += ent(i)
	}
	// a small last group joins the one before when they fit together
	if k := len(cuts); k > 0 {
		from := 0
		if k > 1 {
			from = cuts[k-2]
		}
		var vals [][]byte
		if n.leaf {
			vals = n.vals[from:]
		}
		if sizeOf(n.leaf, n.keys[from:], vals) <= PageSize {
			cuts = cuts[:k-1]
		}
	}
	if len(cuts) == 0 { // never leave the node whole: it did not fit
		cuts = []int{len(n.keys) / 2}
	}
	return cuts
}

// Delete removes key; it reports whether the key was there.
func (t *Tree) Delete(key []byte) (bool, error) {
	if ok, err := t.has(key); err != nil || !ok {
		return false, err
	}
	p, err := t.path(key)
	if err != nil {
		return false, err
	}
	leaf := p[len(p)-1].n
	i, _ := leafIndex(leaf, key)
	leaf.keys = append(leaf.keys[:i], leaf.keys[i+1:]...)
	leaf.vals = append(leaf.vals[:i], leaf.vals[i+1:]...)
	t.count--
	return true, t.shrinkUp(p)
}

func (t *Tree) has(key []byte) (bool, error) {
	_, ok, err := t.Get(key)
	return ok, err
}

// shrinkUp removes empty nodes and merges small ones with a neighbour, bottom up.
func (t *Tree) shrinkUp(p []step) error {
	for lvl := len(p) - 1; lvl > 0; lvl-- {
		n, par, idx := p[lvl].n, p[lvl-1].n, p[lvl].idx
		if len(n.keys) == 0 {
			delete(t.dirty, n.id)
			par.keys = append(par.keys[:idx], par.keys[idx+1:]...)
			par.kids = append(par.kids[:idx], par.kids[idx+1:]...)
			continue
		}
		if n.size() >= minFill || len(par.kids) < 2 {
			break
		}
		li, ri := idx, idx+1 // merge n with its right neighbour, or its left one with n
		if ri >= len(par.kids) {
			li, ri = idx-1, idx
		}
		left, err := t.writable(par, li)
		if err != nil {
			return err
		}
		right, err := t.writable(par, ri)
		if err != nil {
			return err
		}
		rk := append([][]byte(nil), right.keys...)
		if !right.leaf {
			rk[0] = par.keys[ri] // the separator is the true lower bound of the right branch
		}
		mk := append(append([][]byte(nil), left.keys...), rk...)
		var mv [][]byte
		if left.leaf {
			mv = append(append([][]byte(nil), left.vals...), right.vals...)
		}
		if sizeOf(left.leaf, mk, mv) > PageSize {
			break
		}
		left.keys = append(left.keys, rk...)
		if left.leaf {
			left.vals = append(left.vals, right.vals...)
		} else {
			left.kids = append(left.kids, right.kids...)
		}
		delete(t.dirty, right.id)
		par.keys = append(par.keys[:ri], par.keys[ri+1:]...)
		par.kids = append(par.kids[:ri], par.kids[ri+1:]...)
	}
	// a root branch with one child is replaced by that child
	for {
		r, err := t.node(t.root)
		if err != nil {
			return err
		}
		if r.leaf || len(r.kids) != 1 {
			if !r.leaf && len(r.kids) == 0 { // everything deleted
				delete(t.dirty, r.id)
				leaf := &node{leaf: true, id: t.nextVirt}
				t.nextVirt++
				t.dirty[leaf.id] = leaf
				t.root = leaf.id
			}
			return nil
		}
		delete(t.dirty, r.id)
		t.root = r.kids[0]
	}
}

// writable returns child i of the (writable) branch par, copied if needed.
func (t *Tree) writable(par *node, i int) (*node, error) {
	n, err := t.node(par.kids[i])
	if err != nil || n.id >= virtBase {
		return n, err
	}
	c := &node{leaf: n.leaf, id: t.nextVirt, keys: append([][]byte(nil), n.keys...)}
	if n.leaf {
		c.vals = append([][]byte(nil), n.vals...)
	} else {
		c.kids = append([]uint64(nil), n.kids...)
	}
	t.nextVirt++
	t.dirty[c.id] = c
	t.pend = append(t.pend, n.id)
	par.kids[i] = c.id
	return c, nil
}

func (t *Tree) alloc() uint64 {
	if len(t.free) > 0 {
		id := t.free[0]
		t.free = t.free[1:]
		return id
	}
	id := t.high
	t.high++
	return id
}

// Dirty reports whether there are uncommitted changes.
func (t *Tree) Dirty() bool { return len(t.dirty) > 0 || t.root != t.m.root }

// Commit makes the changes durable as one step.
func (t *Tree) Commit() error {
	if t.readOnly {
		return errors.New("btree: opened read-only")
	}
	if !t.Dirty() {
		return nil
	}
	written := map[uint64]*node{}
	var write func(id uint64) (uint64, error)
	write = func(id uint64) (uint64, error) {
		if id < virtBase {
			return id, nil
		}
		n := t.dirty[id]
		if n == nil {
			return 0, fmt.Errorf("btree: lost node %d", id)
		}
		if !n.leaf {
			for i, k := range n.kids {
				pid, err := write(k)
				if err != nil {
					return 0, err
				}
				n.kids[i] = pid
			}
		}
		if n.size() > PageSize {
			return 0, fmt.Errorf("btree: node of %d bytes", n.size())
		}
		pid := t.alloc()
		n.id = pid
		if err := t.writePage(pid, encodeNode(n)); err != nil {
			return 0, err
		}
		written[pid] = n
		return pid, nil
	}
	root, err := write(t.root)
	if err != nil {
		return t.fail(err)
	}
	// the new free list: what is still free, plus what this commit freed (usable from the next one)
	freed := append(append(append([]uint64(nil), t.free...), t.pend...), t.freePages...)
	sort.Slice(freed, func(i, j int) bool { return freed[i] < freed[j] })
	nPages := (len(freed) + freePerPage - 1) / freePerPage
	var listPages []uint64
	for i := 0; i < nPages; i++ {
		listPages = append(listPages, t.high)
		t.high++
	}
	for i, pid := range listPages {
		p := make([]byte, PageSize)
		p[0] = typeFree
		chunk := freed[i*freePerPage:]
		if len(chunk) > freePerPage {
			chunk = chunk[:freePerPage]
		}
		binary.LittleEndian.PutUint16(p[2:4], uint16(len(chunk)))
		if i+1 < len(listPages) {
			binary.LittleEndian.PutUint64(p[8:16], listPages[i+1])
		}
		for j, f := range chunk {
			binary.LittleEndian.PutUint64(p[hdrSize+8*j:], f)
		}
		if err := t.writePage(pid, p); err != nil {
			return t.fail(err)
		}
	}
	if err := t.sync(); err != nil {
		return t.fail(err)
	}
	m := meta{txid: t.m.txid + 1, root: root, high: t.high, count: t.count}
	if len(listPages) > 0 {
		m.free = listPages[0]
	}
	if testCrashBeforeMeta != nil && testCrashBeforeMeta() {
		return t.fail(errors.New("btree: test crash"))
	}
	if err := t.writeMeta(m.txid%2, m); err != nil {
		return t.fail(err)
	}
	if err := t.sync(); err != nil {
		return t.fail(err)
	}
	t.m, t.root = m, root
	t.free, t.freePages, t.pend = freed, listPages, nil
	t.dirty = map[uint64]*node{}
	t.mu.Lock()
	for _, id := range freed { // reused pages must not be served from the cache
		delete(t.cache, id)
	}
	for id, n := range written {
		if !n.leaf { // branches are read on every lookup; leaves come back when needed
			t.cacheLocked(id, n)
		}
	}
	t.mu.Unlock()
	return nil
}

var testCrashBeforeMeta func() bool

// fail drops the changes and returns to the last commit.
func (t *Tree) fail(err error) error {
	if rerr := t.Rollback(); rerr != nil {
		return fmt.Errorf("%v (and reload: %v)", err, rerr)
	}
	return err
}

// Rollback drops the uncommitted changes.
func (t *Tree) Rollback() error {
	t.mu.Lock()
	t.cache = map[uint64]*node{}
	t.mu.Unlock()
	return t.load()
}

// Stats: pages in the file and free pages.
func (t *Tree) Stats() (pages, free uint64) { return t.high, uint64(len(t.free)) }

// Check walks the whole tree and verifies its structure: every page sorted, within the bounds
// its parent gives it, small enough for a page, and the key count.
func (t *Tree) Check() error {
	var count uint64
	var walk func(id uint64, lo, hi []byte, depth int, leafDepth *int) error
	walk = func(id uint64, lo, hi []byte, depth int, leafDepth *int) error {
		n, err := t.node(id)
		if err != nil {
			return err
		}
		if n.size() > PageSize {
			return fmt.Errorf("btree check: page %d holds %d bytes", id, n.size())
		}
		for i := range n.keys {
			if i > 0 && bytes.Compare(n.keys[i-1], n.keys[i]) >= 0 {
				return fmt.Errorf("btree check: page %d not sorted at %d", id, i)
			}
			if (n.leaf || i > 0) && lo != nil && bytes.Compare(n.keys[i], lo) < 0 {
				return fmt.Errorf("btree check: page %d key below its bound", id)
			}
			if hi != nil && bytes.Compare(n.keys[i], hi) >= 0 {
				return fmt.Errorf("btree check: page %d key above its bound", id)
			}
		}
		if n.leaf {
			if *leafDepth < 0 {
				*leafDepth = depth
			} else if *leafDepth != depth {
				return fmt.Errorf("btree check: leaves at depths %d and %d", *leafDepth, depth)
			}
			count += uint64(len(n.keys))
			return nil
		}
		if len(n.kids) == 0 || len(n.kids) != len(n.keys) {
			return fmt.Errorf("btree check: branch %d with %d keys, %d children", id, len(n.keys), len(n.kids))
		}
		for i, k := range n.kids {
			clo, chi := lo, hi
			if i > 0 {
				clo = n.keys[i]
			}
			if i+1 < len(n.keys) {
				chi = n.keys[i+1]
			}
			if err := walk(k, clo, chi, depth+1, leafDepth); err != nil {
				return err
			}
		}
		return nil
	}
	ld := -1
	if err := walk(t.root, nil, nil, 0, &ld); err != nil {
		return err
	}
	if count != t.count {
		return fmt.Errorf("btree check: %d keys, count says %d", count, t.count)
	}
	return nil
}
