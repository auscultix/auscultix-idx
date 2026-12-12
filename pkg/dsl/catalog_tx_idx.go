package dsl

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"auscultix-idx/pkg/segment"
)

const synthIDBase uint64 = 1 << 62

type undoEntry struct {
	table   string
	docID   uint64
	prevDoc *segment.Document
	prevSeq uint64
}

type tableStage struct {
	puts      map[uint64]segment.Document
	deletes   map[uint64]bool
	uniqueIdx map[string]map[string]uint64
	nextSeq   uint64
	seqInit   bool
	affected  int
}

func (st *tableStage) putDoc(mt *managedTable, doc segment.Document) {
	st.puts[doc.ID] = doc
	if st.uniqueIdx == nil {
		st.uniqueIdx = map[string]map[string]uint64{}
	}
	for _, ck := range mt.constraintListLocked() {
		if kv, ok := compositeKeyValue(ck.cols, doc); ok {
			if st.uniqueIdx[ck.id] == nil {
				st.uniqueIdx[ck.id] = map[string]uint64{}
			}
			st.uniqueIdx[ck.id][kv] = doc.ID
		}
	}
}

func (st *tableStage) deleteStagedDoc(mt *managedTable, id uint64) {
	old, ok := st.puts[id]
	if !ok {
		return
	}
	delete(st.puts, id)
	if st.uniqueIdx == nil {
		return
	}
	for _, ck := range mt.constraintListLocked() {
		if kv, ok := compositeKeyValue(ck.cols, old); ok {
			if m := st.uniqueIdx[ck.id]; m != nil && m[kv] == id {
				delete(m, kv)
			}
		}
	}
}

// TxState tracks staged writes (for isolation & crash safety) and undo records
// for an active atomic transaction so any failure or ROLLBACK reverts all writes
// while allowing Read-Your-Own-Writes.
type TxState struct {
	mu       sync.Mutex
	active   bool
	aborted  bool
	synthSeq uint64
	staged   map[string]*tableStage
	undos    []undoEntry
	system   bool // may write system tables (the engine's own writes)
}

func (c *Catalog) NewTxState() *TxState {
	return &TxState{}
}

func (tx *TxState) begin() {
	tx.mu.Lock()
	tx.active = true
	tx.aborted = false
	tx.synthSeq = 0
	tx.staged = map[string]*tableStage{}
	tx.undos = nil
	tx.mu.Unlock()
}

func (tx *TxState) IsActive() bool {
	if tx == nil {
		return false
	}
	tx.mu.Lock()
	a := tx.active
	tx.mu.Unlock()
	return a
}

func (tx *TxState) isAborted() bool {
	if tx == nil {
		return false
	}
	tx.mu.Lock()
	a := tx.aborted
	tx.mu.Unlock()
	return a
}

func (tx *TxState) setAborted(v bool) {
	if tx == nil {
		return
	}
	tx.mu.Lock()
	tx.aborted = v
	tx.mu.Unlock()
}

func (tx *TxState) nextSynthID() uint64 {
	tx.mu.Lock()
	tx.synthSeq++
	id := synthIDBase + tx.synthSeq
	tx.mu.Unlock()
	return id
}

func (tx *TxState) stageForLocked(mt *managedTable) *tableStage {
	if tx.staged == nil {
		tx.staged = map[string]*tableStage{}
	}
	st, ok := tx.staged[mt.spec.Name]
	if !ok {
		st = &tableStage{
			puts:    map[uint64]segment.Document{},
			deletes: map[uint64]bool{},
			nextSeq: mt.spec.NextSeq,
			seqInit: true,
		}
		tx.staged[mt.spec.Name] = st
	}
	return st
}

// hasStaged: the open transaction has written rows of table not yet committed.
func (tx *TxState) hasStaged(table string) bool {
	if tx == nil || !tx.IsActive() {
		return false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	st := tx.staged[strings.ToLower(table)]
	return st != nil && (len(st.deletes) > 0 || len(st.puts) > 0)
}

func (tx *TxState) overlayDocs(table string, docs []segment.Document, filter Expr) []segment.Document {
	if tx == nil || !tx.IsActive() {
		return docs
	}
	tx.mu.Lock()
	st := tx.staged[strings.ToLower(table)]
	if st == nil || (len(st.deletes) == 0 && len(st.puts) == 0) {
		tx.mu.Unlock()
		return docs
	}
	deletes := make(map[uint64]bool, len(st.deletes))
	for k, v := range st.deletes {
		deletes[k] = v
	}
	puts := make([]segment.Document, 0, len(st.puts))
	for _, d := range st.puts {
		puts = append(puts, d)
	}
	tx.mu.Unlock()

	out := make([]segment.Document, 0, len(docs)+len(puts))
	for _, d := range docs {
		if !deletes[d.ID] {
			out = append(out, d)
		}
	}
	for _, d := range puts {
		if filter == nil || evalExpr(d, filter) {
			out = append(out, d)
		}
	}
	return out
}

// acquireWriteLock waits (up to BusyTimeout) while another transaction holds the write lock,
// like SQLite's busy timeout, instead of failing at once.
func (c *Catalog) acquireWriteLock(tx *TxState) error {
	wait := time.Duration(0)
	deadline := time.Now().Add(c.busyTimeout())
	for {
		c.txLockMu.Lock()
		if c.activeWriter == nil || c.activeWriter == tx {
			if tx != nil && tx.IsActive() {
				c.activeWriter = tx
			}
			c.txLockMu.Unlock()
			return nil
		}
		c.txLockMu.Unlock()
		if time.Now().After(deadline) {
			return fmt.Errorf("database is locked: another write transaction is active")
		}
		if wait < 10*time.Millisecond {
			wait += 500 * time.Microsecond
		}
		time.Sleep(wait)
	}
}

func (c *Catalog) busyTimeout() time.Duration {
	if c.BusyTimeout > 0 {
		return c.BusyTimeout
	}
	return 10 * time.Second
}

func (c *Catalog) releaseWriteLock(tx *TxState) {
	c.txLockMu.Lock()
	if c.activeWriter == tx {
		c.activeWriter = nil
	}
	c.txLockMu.Unlock()
}

type commitJournalEntry struct {
	Table    string             `json:"table"`
	Deletes  []uint64           `json:"deletes,omitempty"`
	Puts     []segment.Document `json:"puts,omitempty"`
	NextSeq  uint64             `json:"nextSeq,omitempty"`
	PreCount int                `json:"preCount,omitempty"`
}

type commitJournal struct {
	Entries []commitJournalEntry `json:"entries"`
}

func (c *Catalog) journalPath() string {
	return filepath.Join(c.dir, "tx_commit_journal.json")
}

func docContentSignature(d segment.Document) string {
	var b strings.Builder
	b.WriteString(d.Key)
	b.WriteByte(0)
	b.Write(d.Payload)
	b.WriteByte(0)
	if len(d.Fields) > 0 {
		keys := make([]string, 0, len(d.Fields))
		for k := range d.Fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			b.WriteString(k)
			b.WriteByte('=')
			b.WriteString(d.Fields[k])
			b.WriteByte(0)
		}
	}
	return b.String()
}

// applyCommitJournal applies a commit. seqAhead: a table's next number can no longer be told
// from its rows (a row deleted for good, or a number handed out without a row), so catalog.json
// must be written now; otherwise reopening finds the number again from the rows and the index.
func (c *Catalog) applyCommitJournal(j *commitJournal, recovering bool) (total int, seqAhead bool, err error) {
	for _, ent := range j.Entries {
		c.mu.RLock()
		mt, ok := c.tables[strings.ToLower(ent.Table)]
		c.mu.RUnlock()
		if !ok {
			continue
		}
		mt.idxMu.Lock()
		var putSeq map[string]bool
		if col := mt.spec.AutoIncCol; col != "" {
			putSeq = map[string]bool{}
			var top uint64
			for _, d := range ent.Puts {
				if v, ok := docField(d, col); ok {
					putSeq[v] = true
					if n, err := strconv.ParseUint(v, 10, 64); err == nil && n > top {
						top = n
					}
				}
			}
			if ent.NextSeq > top+1 {
				seqAhead = true
			}
		}
		if len(ent.Deletes) > 0 { // one read and one delete write for the whole set
			cur, gerr := mt.target.GetMany(ent.Deletes)
			if gerr != nil {
				mt.idxMu.Unlock()
				return total, seqAhead, gerr
			}
			if putSeq != nil {
				for _, d := range cur {
					if v, ok := docField(d, mt.spec.AutoIncCol); ok && !putSeq[v] {
						seqAhead = true
					}
				}
			}
			ids := make([]uint64, 0, len(cur))
			for _, d := range cur {
				mt.unindexDocLocked(d)
				ids = append(ids, d.ID)
			}
			if err := mt.target.DeleteMany(ids); err != nil {
				mt.idxMu.Unlock()
				return total, seqAhead, err
			}
			total += len(ids)
		}

		hasConstraints := len(mt.constraintListLocked()) > 0
		skipPuts := 0
		if recovering && !hasConstraints && len(ent.Puts) > 0 {
			existingDocs, err := mt.target.AllDocs()
			if err != nil {
				mt.idxMu.Unlock()
				return total, seqAhead, err
			}
			alreadyPut := len(existingDocs) - (ent.PreCount - len(ent.Deletes))
			if alreadyPut > 0 {
				skipPuts = alreadyPut
			}
		}

		for idx, doc := range ent.Puts {
			if recovering {
				if hasConstraints {
					if _, _, conflict := mt.findConflictLocked(doc, nil); conflict {
						continue
					}
				} else if idx < skipPuts {
					continue
				}
			}
			newID, err := mt.target.PutDeferred(doc.Key, doc.Payload, doc.Fields)
			if err != nil {
				mt.idxMu.Unlock()
				return total, seqAhead, err
			}
			doc.ID = newID
			mt.indexDocLocked(doc)
			total++
		}
		if err := mt.target.Sync(); err != nil { // durable before the journal is removed
			mt.idxMu.Unlock()
			return total, seqAhead, err
		}
		mt.signal()
		if ent.NextSeq > mt.spec.NextSeq {
			mt.spec.NextSeq = ent.NextSeq
		}
		mt.idxMu.Unlock()
	}
	return total, seqAhead, nil
}

func (c *Catalog) recoverCommitJournal() error {
	var j *commitJournal
	legacy := false
	raw, err := os.ReadFile(c.journalPath()) // left by an engine before the commit log
	switch {
	case err == nil:
		j, legacy = &commitJournal{}, true
		if err := json.Unmarshal(raw, j); err != nil {
			return fmt.Errorf("corrupt tx_commit_journal.json: %w", err)
		}
	case !os.IsNotExist(err):
		return fmt.Errorf("read tx_commit_journal.json: %w", err)
	default:
		if j, err = readTxLog(c.txLogPath()); err != nil {
			return err
		}
	}
	if j != nil {
		if _, _, err := c.applyCommitJournal(j, true); err != nil {
			return err
		}
		c.mu.Lock()
		err = c.persistLocked()
		c.mu.Unlock()
		if err != nil {
			return err
		}
	}
	if legacy {
		return os.Remove(c.journalPath())
	}
	if err := os.Truncate(c.txLogPath(), 0); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (c *Catalog) commitTx(tx *TxState) (int, error) {
	tx.mu.Lock()
	staged := tx.staged
	tx.staged = nil
	tx.undos = nil
	tx.active = false
	tx.aborted = false
	tx.mu.Unlock()
	defer c.releaseWriteLock(tx)

	if len(staged) == 0 {
		c.mu.Lock()
		err := c.persistLocked()
		c.mu.Unlock()
		return 0, err
	}

	// Build complete Redo journal BEFORE mutating any table on disk.
	var j commitJournal
	tblNames := make([]string, 0, len(staged))
	for tbl := range staged {
		tblNames = append(tblNames, tbl)
	}
	sort.Strings(tblNames)

	for _, tbl := range tblNames {
		st := staged[tbl]
		ent := commitJournalEntry{Table: tbl}
		c.mu.RLock()
		mt, ok := c.tables[tbl]
		c.mu.RUnlock()
		if ok && len(mt.constraintListLocked()) == 0 {
			if existing, err := mt.target.AllDocs(); err == nil {
				ent.PreCount = len(existing)
			}
		}
		if st.seqInit {
			ent.NextSeq = st.nextSeq
		}
		if len(st.deletes) > 0 {
			ent.Deletes = make([]uint64, 0, len(st.deletes))
			for delID := range st.deletes {
				ent.Deletes = append(ent.Deletes, delID)
			}
			sort.Slice(ent.Deletes, func(i, k int) bool { return ent.Deletes[i] < ent.Deletes[k] })
		}
		if len(st.puts) > 0 {
			ent.Puts = make([]segment.Document, 0, len(st.puts))
			for _, d := range st.puts {
				ent.Puts = append(ent.Puts, d)
			}
			sort.Slice(ent.Puts, func(i, k int) bool { return ent.Puts[i].ID < ent.Puts[k].ID })
		}
		j.Entries = append(j.Entries, ent)
	}

	if err := c.writeTxLog(&j); err != nil {
		return 0, fmt.Errorf("write commit log: %w", err)
	}

	total, seqAhead, err := c.applyCommitJournal(&j, false)
	if err != nil {
		return 0, err
	}

	c.mu.Lock()
	if seqAhead {
		err = c.persistLocked()
		c.seqDirty = err != nil
	} else {
		c.seqDirty = true
	}
	c.mu.Unlock()
	if err != nil {
		return 0, err
	}
	c.clearTxLog()
	return total, nil
}

func (tx *TxState) recordUndo(table string, docID uint64, prev *segment.Document, prevSeq uint64) {
	if tx == nil || !tx.active {
		return
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	var cp *segment.Document
	if prev != nil {
		d := *prev
		if prev.Fields != nil {
			d.Fields = make(map[string]string, len(prev.Fields))
			for k, v := range prev.Fields {
				d.Fields[k] = v
			}
		}
		if prev.Payload != nil {
			d.Payload = append([]byte(nil), prev.Payload...)
		}
		cp = &d
	}
	tx.undos = append(tx.undos, undoEntry{
		table:   table,
		docID:   docID,
		prevDoc: cp,
		prevSeq: prevSeq,
	})
}

func (c *Catalog) RollbackTx(tx *TxState) error {
	return c.rollbackTx(tx)
}

func (c *Catalog) rollbackTx(tx *TxState) error {
	if tx == nil || !tx.IsActive() {
		return fmt.Errorf("no active transaction to ROLLBACK")
	}
	tx.mu.Lock()
	undos := tx.undos
	tx.undos = nil
	tx.staged = nil
	tx.active = false
	tx.aborted = false
	tx.mu.Unlock()
	c.releaseWriteLock(tx)

	for i := len(undos) - 1; i >= 0; i-- {
		u := undos[i]
		c.mu.RLock()
		mt, ok := c.tables[u.table]
		c.mu.RUnlock()
		if !ok {
			continue
		}
		mt.idxMu.Lock()
		if u.docID > 0 {
			if cur, found, _ := mt.target.Get(u.docID); found && cur != nil {
				mt.unindexDocLocked(*cur)
			}
			_ = mt.target.Delete(u.docID)
		}
		if u.prevDoc != nil {
			if newID, err := mt.target.Put(u.prevDoc.Key, u.prevDoc.Payload, u.prevDoc.Fields); err == nil {
				restored := *u.prevDoc
				restored.ID = newID
				mt.indexDocLocked(restored)
			}
		}
		if u.prevSeq > 0 {
			mt.spec.NextSeq = u.prevSeq
		}
		mt.idxMu.Unlock()
	}
	return nil
}

func (mt *managedTable) initIndexes() error {
	mt.idxMu.Lock()
	defer mt.idxMu.Unlock()

	mt.colTypes = make(map[string]string, len(mt.spec.Columns))
	for _, col := range mt.spec.Columns {
		mt.colTypes[strings.ToLower(col.Name)] = strings.ToUpper(col.Type)
	}
	from, resumed, err := mt.openIndexTreeLocked()
	if err != nil {
		return err
	}
	mt.fieldIdx = map[string]*colIndex{}
	mt.uniqueIdx = map[string]*uniqueIndex{}
	for _, col := range mt.indexedColumns() {
		mt.fieldIdx[col] = newColIndex(mt.idxTree, col)
	}
	for _, ck := range mt.constraintListLocked() {
		mt.uniqueIdx[ck.id] = newUniqueIndex(mt.idxTree, ck.id)
	}

	// a tree that is up to date to row `from` only needs the rows after it
	var docs []segment.Document
	if resumed {
		docs, err = docsFrom(mt.target, from)
	} else {
		docs, err = mt.target.AllDocs()
	}
	if err != nil {
		return err
	}
	lastIndexLoad = indexLoad{resumed: resumed, rows: len(docs)}
	for _, d := range docs {
		mt.indexDocLocked(d)
		if mt.spec.AutoIncCol != "" {
			if v, ok := docField(d, mt.spec.AutoIncCol); ok {
				if n, err := strconv.ParseUint(v, 10, 64); err == nil && n >= mt.spec.NextSeq {
					mt.spec.NextSeq = n + 1
				}
			}
		}
	}
	if mt.spec.AutoIncCol != "" && mt.spec.NextSeq == 0 {
		mt.spec.NextSeq = 1
	}
	if !resumed || len(docs) > 0 {
		return mt.commitIndexLocked()
	}
	return nil
}

type uniqueConstraint struct {
	id   string
	cols []string
}

func (mt *managedTable) constraintListLocked() []uniqueConstraint {
	var out []uniqueConstraint
	if len(mt.spec.PrimaryKey) > 0 {
		out = append(out, uniqueConstraint{
			id:   "pk:" + strings.Join(mt.spec.PrimaryKey, ","),
			cols: mt.spec.PrimaryKey,
		})
	}
	for _, uk := range mt.spec.UniqueKeys {
		if len(uk) > 0 {
			out = append(out, uniqueConstraint{
				id:   "uk:" + strings.Join(uk, ","),
				cols: uk,
			})
		}
	}
	return out
}

func compositeKeyValue(cols []string, doc segment.Document) (string, bool) {
	parts := make([]string, len(cols))
	for i, c := range cols {
		v, ok := docField(doc, c)
		if !ok {
			return "", false
		}
		parts[i] = v
	}
	return strings.Join(parts, "\x00"), true
}

func (mt *managedTable) indexDocLocked(d segment.Document) {
	for col, ix := range mt.fieldIdx {
		if v, ok := docField(d, col); ok {
			ix.put(d.ID, v)
		}
	}
	for _, ck := range mt.constraintListLocked() {
		if kv, ok := compositeKeyValue(ck.cols, d); ok {
			if u := mt.uniqueIdx[ck.id]; u != nil {
				u.set(kv, d.ID)
			}
		}
	}
	mt.maybeCommitIndexLocked()
}

func (mt *managedTable) unindexDocLocked(d segment.Document) {
	for col, ix := range mt.fieldIdx {
		if v, ok := docField(d, col); ok {
			ix.remove(d.ID, v)
		}
	}
	for _, ck := range mt.constraintListLocked() {
		if kv, ok := compositeKeyValue(ck.cols, d); ok {
			if u := mt.uniqueIdx[ck.id]; u != nil {
				u.del(kv, d.ID)
			}
		}
	}
	mt.maybeCommitIndexLocked()
}

func (mt *managedTable) findConflictLocked(doc segment.Document, conflictCols []string) (uint64, string, bool) {
	return mt.findConflictWithStageLocked(doc, conflictCols, nil, 0)
}

func (mt *managedTable) findConflictWithStageLocked(doc segment.Document, conflictCols []string, stage *tableStage, ignoreID uint64) (uint64, string, bool) {
	for _, ck := range mt.constraintListLocked() {
		if len(conflictCols) > 0 && !sameCols(ck.cols, conflictCols) {
			continue
		}
		kv, ok := compositeKeyValue(ck.cols, doc)
		if !ok {
			continue
		}
		if u := mt.uniqueIdx[ck.id]; u != nil {
			existingID, fromTree, exists := u.get(kv)
			if exists && existingID != ignoreID && (stage == nil || !stage.deletes[existingID]) &&
				(!fromTree || mt.confirmUnique(existingID, ck.cols, kv)) {
				return existingID, ck.id, true
			}
		}
		if stage != nil && stage.uniqueIdx != nil {
			if sid, sexists := stage.uniqueIdx[ck.id][kv]; sexists && sid != ignoreID {
				return sid, ck.id, true
			}
		}
	}
	return 0, "", false
}

func sameCols(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !strings.EqualFold(a[i], b[i]) {
			return false
		}
	}
	return true
}

func (c *Catalog) execCreateIndex(s *CreateIndexStmt) (*Result, error) {
	c.mu.Lock()
	mt, ok := c.tables[strings.ToLower(s.Table)]
	if !ok {
		c.mu.Unlock()
		return nil, fmt.Errorf("table %q does not exist", s.Table)
	}
	if s.Unique {
		c.mu.Unlock()
		return c.execCreateUniqueIndex(mt, s)
	}
	// More than one column: each column gets an index of its own (a lookup on several of them
	// takes the rows all their indexes allow); rows are always checked against the whole
	// condition, so the indexes only narrow the search.
	cols := s.Columns
	if len(cols) == 0 {
		cols = []string{s.Column}
	}
	var add []string
	for _, col := range cols {
		col = strings.ToLower(col)
		have := false
		for _, ex := range append(mt.spec.Indexes, add...) {
			have = have || ex == col
		}
		if !have {
			add = append(add, col)
		}
	}
	if len(add) == 0 {
		c.mu.Unlock()
		if s.IfNotExists || len(cols) > 1 {
			return &Result{Command: "CREATE INDEX", Affected: 0}, nil
		}
		return nil, fmt.Errorf("index on %s(%s) already exists", s.Table, strings.ToLower(cols[0]))
	}
	mt.spec.Indexes = append(mt.spec.Indexes, add...)
	if err := c.persistLocked(); err != nil {
		mt.spec.Indexes = mt.spec.Indexes[:len(mt.spec.Indexes)-len(add)]
		c.mu.Unlock()
		return nil, err
	}
	c.mu.Unlock()

	if err := mt.initIndexes(); err != nil {
		return nil, err
	}
	return &Result{Command: "CREATE INDEX", Affected: 1}, nil
}

// execCreateUniqueIndex adds a UNIQUE constraint over the columns, after checking the rows
// already there.
func (c *Catalog) execCreateUniqueIndex(mt *managedTable, s *CreateIndexStmt) (*Result, error) {
	key := strings.Join(s.Columns, ",")
	c.mu.Lock()
	for _, uk := range append([][]string{mt.spec.PrimaryKey}, mt.spec.UniqueKeys...) {
		if strings.Join(uk, ",") == key {
			c.mu.Unlock()
			if s.IfNotExists {
				return &Result{Command: "CREATE INDEX"}, nil
			}
			return nil, fmt.Errorf("a unique index on %s(%s) already exists", s.Table, key)
		}
	}
	c.mu.Unlock()
	if err := c.acquireWriteLock(nil); err != nil {
		return nil, err
	}
	docs, err := mt.target.AllDocs()
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, d := range docs {
		if kv, ok := compositeKeyValue(s.Columns, d); ok {
			if seen[kv] {
				return nil, fmt.Errorf("UNIQUE constraint failed: %s(%s) has duplicate rows", s.Table, key)
			}
			seen[kv] = true
		}
	}
	c.mu.Lock()
	mt.idxMu.Lock()
	mt.spec.UniqueKeys = append(mt.spec.UniqueKeys, append([]string(nil), s.Columns...))
	mt.idxMu.Unlock()
	if err := c.persistLocked(); err != nil {
		mt.idxMu.Lock()
		mt.spec.UniqueKeys = mt.spec.UniqueKeys[:len(mt.spec.UniqueKeys)-1]
		mt.idxMu.Unlock()
		c.mu.Unlock()
		return nil, err
	}
	c.mu.Unlock()
	if err := mt.initIndexes(); err != nil {
		return nil, err
	}
	return &Result{Command: "CREATE INDEX", Affected: 1}, nil
}

// execInsertTable writes the rows without waiting for the disk and then syncs once, so a
// multi-row INSERT costs one fsync instead of one per row.
func (c *Catalog) execInsertTable(mt *managedTable, s *InsertStmt, tx *TxState) (*Result, error) {
	if err := c.checkInsertFKs(mt, s, tx); err != nil {
		return nil, err
	}
	res, err := c.execInsertRows(mt, s, tx)
	if tx == nil || !tx.IsActive() {
		if serr := mt.target.Sync(); err == nil && serr != nil {
			return nil, serr
		}
		mt.signal()
	}
	return res, err
}

func (c *Catalog) execInsertRows(mt *managedTable, s *InsertStmt, tx *TxState) (*Result, error) {
	cols := s.Cols
	if len(cols) == 0 && len(mt.spec.Columns) > 0 { // INSERT INTO t VALUES (...): every declared column, in order
		for _, col := range mt.spec.Columns {
			cols = append(cols, col.Name)
		}
		named := *s
		named.Cols = cols
		s = &named
	} else if len(cols) == 0 {
		cols = []string{"key", "payload"} // a table without declared columns: document key and payload
	}
	if err := validateInsertSchema(mt.spec.Columns, s); err != nil {
		return nil, err
	}
	if err := c.acquireWriteLock(tx); err != nil {
		return nil, err
	}

	mt.idxMu.Lock()
	defer mt.idxMu.Unlock()

	stagedMode := tx != nil && tx.IsActive()
	var stage *tableStage
	if stagedMode {
		stage = tx.stageForLocked(mt)
	}

	rows := make([]map[string]any, 0, len(s.Rows))
	var lastID uint64
	affected := 0

	for rIdx, vals := range s.Rows {
		if len(cols) != len(vals) {
			return nil, fmt.Errorf("column count (%d) != value count (%d)", len(cols), len(vals))
		}
		var key string
		var payload []byte
		fields := map[string]string{}
		for i, col := range cols {
			isNull := s.RowNulls != nil && rIdx < len(s.RowNulls) && i < len(s.RowNulls[rIdx]) && s.RowNulls[rIdx][i]
			if isNull {
				continue
			}
			switch mt.pseudo(col) {
			case "key":
				key = vals[i]
			case "payload":
				payload = []byte(vals[i])
			default:
				fields[col] = vals[i]
			}
		}
		if err := mt.checkPayload(payload); err != nil {
			return nil, fmt.Errorf("row %d: %w", rIdx+1, err)
		}

		var prevSeq uint64
		if stagedMode {
			prevSeq = stage.nextSeq
		} else {
			prevSeq = mt.spec.NextSeq
		}
		var assignedAutoID uint64
		if mt.spec.AutoIncCol != "" {
			if cur, exists := fields[mt.spec.AutoIncCol]; !exists || cur == "" || cur == "0" {
				if stagedMode {
					if stage.nextSeq == 0 {
						stage.nextSeq = 1
					}
					assignedAutoID = stage.nextSeq
					stage.nextSeq++
				} else {
					if mt.spec.NextSeq == 0 {
						mt.spec.NextSeq = 1
					}
					assignedAutoID = mt.spec.NextSeq
					mt.spec.NextSeq++
				}
				fields[mt.spec.AutoIncCol] = strconv.FormatUint(assignedAutoID, 10)
			} else if parsed, err := strconv.ParseUint(cur, 10, 64); err == nil {
				assignedAutoID = parsed
				if stagedMode {
					if parsed >= stage.nextSeq {
						stage.nextSeq = parsed + 1
					}
				} else if parsed >= mt.spec.NextSeq {
					mt.spec.NextSeq = parsed + 1
				}
			}
		}
		if err := mt.applyDefaults(cols, fields); err != nil {
			return nil, err
		}
		if len(fields) == 0 {
			fields = nil
		}

		cand := segment.Document{Key: key, Fields: fields, Payload: payload}
		if existingID, ckName, conflict := mt.findConflictWithStageLocked(cand, s.ConflictCols, stage, 0); conflict {
			switch s.ConflictPolicy {
			case "IGNORE":
				if assignedAutoID > 0 {
					if stagedMode {
						stage.nextSeq = prevSeq
					} else {
						mt.spec.NextSeq = prevSeq
					}
				}
				continue
			case "REPLACE":
				if mt.target.IsAppendOnly() {
					return nil, fmt.Errorf("append-only table does not support REPLACE")
				}
				if stagedMode {
					if existingID >= synthIDBase {
						stage.deleteStagedDoc(mt, existingID)
					} else {
						stage.deletes[existingID] = true
					}
					newID := tx.nextSynthID()
					cand.ID = newID
					stage.putDoc(mt, cand)
					affected++
					lastID = assignedAutoID
					if lastID == 0 {
						lastID = newID
					}
					rows = append(rows, map[string]any{"doc_id": newID, "id": lastID})
					continue
				}
				prevDoc, found, _ := mt.target.Get(existingID)
				if found && prevDoc != nil {
					mt.unindexDocLocked(*prevDoc)
					_ = mt.target.Delete(existingID)
				}
				newID, err := mt.target.PutDeferred(key, payload, fields)
				if err != nil {
					return nil, err
				}
				cand.ID = newID
				mt.indexDocLocked(cand)
				affected++
				lastID = assignedAutoID
				if lastID == 0 {
					lastID = newID
				}
				rows = append(rows, map[string]any{"doc_id": newID, "id": lastID})
				continue
			case "UPDATE":
				if mt.target.IsAppendOnly() {
					return nil, fmt.Errorf("append-only table does not support DO UPDATE")
				}
				if assignedAutoID > 0 {
					if stagedMode {
						stage.nextSeq = prevSeq
					} else {
						mt.spec.NextSeq = prevSeq
					}
				}
				var prevDoc *segment.Document
				var found bool
				if stagedMode && existingID >= synthIDBase {
					if sd, ok := stage.puts[existingID]; ok {
						cp := sd
						prevDoc = &cp
						found = true
					}
				} else {
					prevDoc, found, _ = mt.target.Get(existingID)
				}
				if !found || prevDoc == nil {
					continue
				}
				if s.ConflictWhere != nil && !evalExpr(*prevDoc, s.ConflictWhere) {
					continue
				}
				if s.ConflictWhereFn != nil {
					ok, err := s.ConflictWhereFn(*prevDoc, cand)
					if err != nil {
						return nil, err
					}
					if !ok {
						continue
					}
				}
				newFields := map[string]string{}
				for k, v := range prevDoc.Fields {
					newFields[k] = v
				}
				newPayload := prevDoc.Payload
				newKey := prevDoc.Key
				for k, sv := range s.ConflictSets {
					val := sv.Literal
					isNull := sv.IsNull
					if sv.Fn != nil {
						v, n, err := sv.Fn(*prevDoc, cand)
						if err != nil {
							return nil, err
						}
						val, isNull = v, n
					} else if sv.ExcludedCol != "" {
						if ev, ok := docField(cand, sv.ExcludedCol); ok {
							val = ev
							isNull = false
						} else {
							val = ""
							isNull = true
						}
					}
					switch mt.pseudo(k) {
					case "key":
						newKey = val
					case "payload":
						if isNull {
							newPayload = nil
						} else {
							newPayload = []byte(val)
						}
					default:
						if isNull {
							delete(newFields, k)
						} else {
							newFields[k] = val
						}
					}
				}
				if stagedMode {
					if existingID >= synthIDBase {
						stage.deleteStagedDoc(mt, existingID)
					} else {
						stage.deletes[existingID] = true
					}
					newID := tx.nextSynthID()
					stage.putDoc(mt, segment.Document{ID: newID, Key: newKey, Fields: newFields, Payload: newPayload})
					affected++
					rows = append(rows, map[string]any{"doc_id": newID})
					continue
				}
				mt.unindexDocLocked(*prevDoc)
				_ = mt.target.Delete(existingID)
				newID, err := mt.target.PutDeferred(newKey, newPayload, newFields)
				if err != nil {
					return nil, err
				}
				updated := segment.Document{ID: newID, Key: newKey, Fields: newFields, Payload: newPayload}
				mt.indexDocLocked(updated)
				affected++
				rows = append(rows, map[string]any{"doc_id": newID})
				continue
			default:
				if assignedAutoID > 0 {
					if stagedMode {
						stage.nextSeq = prevSeq
					} else {
						mt.spec.NextSeq = prevSeq
					}
				}
				return nil, fmt.Errorf("UNIQUE/PRIMARY KEY constraint failed (%s)", ckName)
			}
		}

		if stagedMode {
			id := tx.nextSynthID()
			cand.ID = id
			stage.putDoc(mt, cand)
			affected++
			if assignedAutoID > 0 {
				lastID = assignedAutoID
			} else {
				lastID = id
			}
			rows = append(rows, map[string]any{"doc_id": id, "id": lastID, "key": key})
			continue
		}

		id, err := mt.target.PutDeferred(key, payload, fields)
		if err != nil {
			return nil, err
		}
		cand.ID = id
		mt.indexDocLocked(cand)
		affected++
		if assignedAutoID > 0 {
			lastID = assignedAutoID
		} else {
			lastID = id
		}
		rows = append(rows, map[string]any{"doc_id": id, "id": lastID, "key": key})
	}

	return &Result{
		Command:      s.Command,
		Affected:     affected,
		LastInsertID: lastID,
		Rows:         rows,
	}, nil
}

// fetchTableCandidates returns a superset of the rows matching where, using the secondary indexes when it can.
func fetchTableCandidates(mt *managedTable, where Expr) ([]segment.Document, error) {
	return fetchTableCandidatesCols(mt, where, nil)
}

// fetchTableCandidatesCols is fetchTableCandidates for a caller that reads only cols (nil = whole rows).
func fetchTableCandidatesCols(mt *managedTable, where Expr, cols []string) ([]segment.Document, error) {
	if docs, ok, err := mt.indexedCandidatesCols(where, cols); ok || err != nil {
		return docs, err
	}
	if ce, ok := where.(*CompareExpr); ok && ce.Op == "=" && mt.pseudo(ce.Col) != ce.Col {
		return fetchCandidates(mt.target, nil) // a declared column named key: not the store's lookup key
	}
	return fetchCandidates(mt.target, where)
}

func (c *Catalog) execUpdateTable(mt *managedTable, s *UpdateStmt, tx *TxState) (*Result, error) {
	if err := c.checkUpdateFKs(mt, s, tx); err != nil {
		return nil, err
	}
	res, err := c.execUpdateRows(mt, s, tx)
	if tx == nil || !tx.IsActive() {
		if serr := mt.target.Sync(); err == nil && serr != nil {
			return nil, serr
		}
	}
	return res, err
}

func (c *Catalog) execUpdateRows(mt *managedTable, s *UpdateStmt, tx *TxState) (*Result, error) {
	if mt.target.IsAppendOnly() {
		return nil, fmt.Errorf("append-only store is immutable (UPDATE not allowed)")
	}
	if err := validateUpdateSchema(mt.spec.Columns, s); err != nil {
		return nil, err
	}
	if err := c.acquireWriteLock(tx); err != nil {
		return nil, err
	}
	stagedMode := tx != nil && tx.IsActive()
	var cands []segment.Document
	var err error
	cands, err = fetchTableCandidates(mt, s.Where)
	if err != nil {
		return nil, err
	}
	cands = tx.overlayDocs(mt.spec.Name, cands, s.Where)

	mt.idxMu.Lock()
	defer mt.idxMu.Unlock()

	var stage *tableStage
	if stagedMode {
		stage = tx.stageForLocked(mt)
	}

	affected := 0
	for _, d := range cands {
		if s.Where != nil && !evalExpr(d, s.Where) {
			continue
		}
		prev := d

		newFields := map[string]string{}
		for k, v := range d.Fields {
			newFields[k] = v
		}
		newPayload := d.Payload
		newKey := d.Key
		for k, v := range s.Sets {
			isNull := s.SetNulls != nil && s.SetNulls[k]
			if s.SetExprs != nil && s.SetExprs[k] != nil {
				v, isNull = s.SetExprs[k].Eval(d)
				if !isNull {
					for _, col := range mt.spec.Columns {
						if strings.EqualFold(col.Name, k) {
							if err := validateColumnValue(k, col.Type, v); err != nil {
								return nil, err
							}
							break
						}
					}
				}
			}
			switch mt.pseudo(k) {
			case "key":
				newKey = v
			case "payload":
				if isNull {
					newPayload = nil
				} else {
					newPayload = []byte(v)
					if err := mt.checkPayload(newPayload); err != nil {
						return nil, err
					}
				}
			default:
				if isNull {
					delete(newFields, k)
				} else {
					newFields[k] = v
				}
			}
		}

		updated := segment.Document{Key: newKey, Fields: newFields, Payload: newPayload}
		if err := mt.checkNotNull(newFields); err != nil {
			return nil, err
		}
		if _, ckName, conflict := mt.findConflictWithStageLocked(updated, nil, stage, d.ID); conflict {
			return nil, fmt.Errorf("UNIQUE/PRIMARY KEY constraint failed (%s)", ckName)
		}

		if stagedMode {
			if d.ID >= synthIDBase {
				stage.deleteStagedDoc(mt, d.ID)
			} else {
				stage.deletes[d.ID] = true
			}
			newID := tx.nextSynthID()
			updated.ID = newID
			stage.putDoc(mt, updated)
			affected++
			continue
		}

		mt.unindexDocLocked(prev)
		if err := mt.target.Delete(d.ID); err != nil {
			mt.indexDocLocked(prev)
			return nil, err
		}
		newID, err := mt.target.PutDeferred(newKey, newPayload, newFields)
		if err != nil {
			return nil, err
		}
		updated.ID = newID
		mt.indexDocLocked(updated)
		affected++
	}
	return &Result{Command: "UPDATE", Affected: affected}, nil
}

func (c *Catalog) execDeleteTable(mt *managedTable, s *DeleteStmt, tx *TxState) (*Result, error) {
	res, err := c.execDeleteTableDepth(mt, s, tx, 0)
	if err == nil && res.Affected > 0 && (tx == nil || !tx.IsActive()) {
		// a deleted row may have held the highest number: write the numbers commits left unwritten
		c.mu.Lock()
		if c.seqDirty {
			if err = c.persistLocked(); err == nil {
				c.seqDirty = false
			}
		}
		c.mu.Unlock()
	}
	return res, err
}

func (c *Catalog) execDeleteTableDepth(mt *managedTable, s *DeleteStmt, tx *TxState, depth int) (*Result, error) {
	if mt.target.IsAppendOnly() && !mt.spec.deletable() {
		return nil, fmt.Errorf("append-only store is immutable (DELETE not allowed; a stream table allows deleting old rows)")
	}
	if err := c.acquireWriteLock(tx); err != nil {
		return nil, err
	}
	stagedMode := tx != nil && tx.IsActive()
	var cands []segment.Document
	var err error
	cands, err = fetchTableCandidates(mt, s.Where)
	if err != nil {
		return nil, err
	}
	cands = tx.overlayDocs(mt.spec.Name, cands, s.Where)
	matched := cands[:0:0]
	for _, d := range cands {
		if s.Where == nil || evalExpr(d, s.Where) {
			matched = append(matched, d)
		}
	}
	if err := c.deleteActions(mt, matched, tx, depth); err != nil { // before the rows go
		return nil, err
	}

	mt.idxMu.Lock()
	defer mt.idxMu.Unlock()

	var stage *tableStage
	if stagedMode {
		stage = tx.stageForLocked(mt)
	}

	affected := 0
	var gone []segment.Document
	for _, d := range matched {
		if stagedMode {
			if d.ID >= synthIDBase {
				stage.deleteStagedDoc(mt, d.ID)
			} else {
				stage.deletes[d.ID] = true
			}
			affected++
			continue
		}
		gone = append(gone, d)
	}
	if len(gone) > 0 {
		ids := make([]uint64, len(gone))
		for i, d := range gone {
			ids[i] = d.ID
			mt.unindexDocLocked(d)
		}
		if err := mt.target.DeleteMany(ids); err != nil {
			for _, d := range gone {
				mt.indexDocLocked(d)
			}
			return nil, err
		}
		affected += len(gone)
	}
	return &Result{Command: "DELETE", Affected: affected}, nil
}

func (c *Catalog) execSelectTable(mt *managedTable, s *SelectStmt) (*Result, error) {
	return c.execSelectTableTx(mt, s, nil)
}

func (c *Catalog) execSelectTableTx(mt *managedTable, s *SelectStmt, tx *TxState) (*Result, error) {
	if err := checkSelectColumns(mt, s); err != nil {
		return nil, err
	}
	hasStage := false
	if tx != nil && tx.IsActive() {
		tx.mu.Lock()
		st := tx.staged[mt.spec.Name]
		hasStage = st != nil && (len(st.puts) > 0 || len(st.deletes) > 0)
		tx.mu.Unlock()
	}

	mt.idxMu.RLock()
	colTypes := mt.colTypes
	mt.idxMu.RUnlock()
	if hasStage {
		cands, err := fetchTableCandidates(mt, s.Where)
		if err != nil {
			return nil, err
		}
		cands = tx.overlayDocs(mt.spec.Name, cands, s.Where)
		var matched []segment.Document
		for _, d := range cands {
			if s.Where == nil || evalExpr(d, s.Where) {
				matched = append(matched, d)
			}
		}
		return projectAndShapeSelect(matched, s, colTypes), nil
	}
	cols, _ := selectColumns(s) // nil: whole rows
	if docs, ok, err := mt.indexedCandidatesCols(s.Where, cols); err != nil {
		return nil, err
	} else if ok {
		matched := docs[:0]
		for _, d := range docs {
			if evalExpr(d, s.Where) {
				matched = append(matched, d)
			}
		}
		return projectAndShapeSelect(matched, s, colTypes), nil
	}
	if n, ok := selectScanLimit(s); ok && !mt.target.IsAppendOnly() {
		// LIMIT without ORDER BY: read rows in order until enough of them match
		matched, err := scanLimit(mt.target, s.Where, n)
		if err != nil {
			return nil, err
		}
		return projectAndShapeSelect(matched, s, colTypes), nil
	}
	if mt.pseudo("key") == "" {
		return execSelectWithTypes(declaredKey{mt.target}, s, colTypes)
	}
	return execSelectWithTypes(mt.target, s, colTypes)
}

// selectScanLimit: the rows s needs are the first n matching rows in row order (a LIMIT with
// no ORDER BY, DISTINCT, GROUP BY or aggregate).
func selectScanLimit(s *SelectStmt) (int, bool) {
	if s.Limit < 0 || len(s.OrderBy) > 0 || len(s.GroupBy) > 0 || s.Distinct {
		return 0, false
	}
	for _, it := range s.Items {
		if it.Func != "" {
			return 0, false
		}
	}
	return s.Limit + s.Offset, true
}

// scanLimit reads live rows in row-number order until n of them satisfy where (nil: any), so
// that a LIMIT does not read the whole table. Returns them in row order.
func scanLimit(target Target, where Expr, n int) ([]segment.Document, error) {
	if n <= 0 {
		return nil, nil
	}
	segs, mem := target.SegmentsSnapshot()
	defer func() {
		for _, sg := range segs {
			sg.Release()
		}
	}()
	var matched []segment.Document
	keep := func(docs []segment.Document) {
		for _, d := range docs {
			if where == nil || evalExpr(d, where) {
				matched = append(matched, d)
			}
		}
	}
	if len(mem) > 0 {
		ids := make([]uint64, len(mem))
		for i, d := range mem {
			ids[i] = d.ID
		}
		live, err := target.GetMany(ids) // the in-memory copy may include deleted rows
		if err != nil {
			return nil, err
		}
		keep(live)
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].MinDocID < segs[j].MinDocID })
	for _, sg := range segs {
		if len(matched) >= n {
			sort.Slice(matched, func(i, j int) bool { return matched[i].ID < matched[j].ID })
			matched = matched[:n]
			if sg.MinDocID > matched[n-1].ID {
				break // this and later segments hold only later rows
			}
		}
		live, err := sg.AllLiveDocs()
		if err != nil {
			return nil, err
		}
		keep(live)
	}
	sort.Slice(matched, func(i, j int) bool { return matched[i].ID < matched[j].ID })
	if len(matched) > n {
		matched = matched[:n]
	}
	return matched, nil
}

func projectAndShapeSelect(matched []segment.Document, s *SelectStmt, colTypes map[string]string) *Result {
	hasAgg := len(s.GroupBy) > 0
	for _, it := range s.Items {
		if it.Func != "" {
			hasAgg = true
			break
		}
	}
	var rows []map[string]any
	if hasAgg {
		rows = aggregateDocs(matched, s, colTypes)
	} else {
		if len(s.OrderBy) > 0 {
			sortDocs(matched, s.OrderBy, colTypes)
		}
		if s.Offset > 0 {
			if s.Offset >= len(matched) {
				matched = nil
			} else {
				matched = matched[s.Offset:]
			}
		}
		if s.Limit >= 0 && len(matched) > s.Limit {
			matched = matched[:s.Limit]
		}
		rows = make([]map[string]any, 0, len(matched))
		for _, d := range matched {
			rows = append(rows, projectDoc(&d, s.Items, colTypes))
		}
	}
	return &Result{
		Command: "SELECT",
		Count:   len(rows),
		Rows:    rows,
	}
}

// checkSelectColumns reports a column the table does not have, as SQLite does, for tables that
// hold only their declared columns (plainColumns). Others keep reading any name (as NULL when
// absent); the engine's own key, payload, doc_id, JSON paths and expressions are always allowed.
func checkSelectColumns(mt *managedTable, s *SelectStmt) error {
	if !plainColumns(mt) {
		return nil
	}
	have := make(map[string]bool, len(mt.spec.Columns))
	for _, cd := range mt.spec.Columns {
		have[strings.ToLower(cd.Name)] = true
	}
	alias := map[string]bool{}
	for _, it := range s.Items {
		if it.Alias != "" {
			alias[strings.ToLower(it.Alias)] = true
		}
	}
	check := func(c string) error {
		c = strings.ToLower(c)
		if i := strings.LastIndexByte(c, '.'); i >= 0 && !strings.Contains(c, "->") {
			c = c[i+1:]
		}
		switch c {
		case "", "*", "key", "payload", "doc_id":
			return nil
		}
		if have[c] || alias[c] || isVirtualCol(c) || strings.ContainsAny(c, "-> \"'(") {
			return nil
		}
		return fmt.Errorf("no such column: %s", c)
	}
	for _, it := range s.Items {
		if it.Expr == nil {
			if err := check(it.Col); err != nil {
				return err
			}
		}
	}
	need := map[string]bool{}
	if collectWhereCols(s.Where, need) {
		for c := range need {
			if err := check(c); err != nil {
				return err
			}
		}
	}
	return nil
}

// plainColumns: a table that holds only its declared columns: a plain or record table, mutable,
// declared with columns, whose payload is not parsed into fields. Document, log and other typed
// tables, and those a pipeline fills, may hold fields of their own.
func plainColumns(mt *managedTable) bool {
	if len(mt.spec.Columns) == 0 || mt.spec.Parse != "" || mt.spec.Mode == "append_only" || mt.fedByPipeline {
		return false
	}
	return mt.spec.Type == "" || mt.spec.Type == "record"
}
