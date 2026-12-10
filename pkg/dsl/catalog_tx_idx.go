package dsl

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"auscultix-idx/pkg/fsutil"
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
	nextSeq   uint64
	seqInit   bool
	affected  int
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

func (c *Catalog) acquireWriteLock(tx *TxState) error {
	c.txLockMu.Lock()
	defer c.txLockMu.Unlock()
	if c.activeWriter != nil && c.activeWriter != tx {
		return fmt.Errorf("database is locked: another write transaction is active")
	}
	if tx != nil && tx.IsActive() {
		c.activeWriter = tx
	}
	return nil
}

func (c *Catalog) releaseWriteLock(tx *TxState) {
	c.txLockMu.Lock()
	if c.activeWriter == tx {
		c.activeWriter = nil
	}
	c.txLockMu.Unlock()
}

type commitJournalEntry struct {
	Table   string             `json:"table"`
	PrevSeq uint64             `json:"prevSeq"`
	Restore []segment.Document `json:"restore,omitempty"`
	NewIDs  []uint64           `json:"newIDs,omitempty"`
}

type commitJournal struct {
	Entries []commitJournalEntry `json:"entries"`
}

func (c *Catalog) journalPath() string {
	return filepath.Join(c.dir, "tx_commit_journal.json")
}

func (c *Catalog) recoverCommitJournal() error {
	raw, err := os.ReadFile(c.journalPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var j commitJournal
	if err := json.Unmarshal(raw, &j); err != nil {
		_ = os.Remove(c.journalPath())
		return nil
	}
	for _, ent := range j.Entries {
		mt, ok := c.tables[strings.ToLower(ent.Table)]
		if !ok {
			continue
		}
		mt.idxMu.Lock()
		for _, nid := range ent.NewIDs {
			if cur, found, _ := mt.target.Get(nid); found && cur != nil {
				mt.unindexDocLocked(*cur)
			}
			_ = mt.target.Delete(nid)
		}
		for _, prev := range ent.Restore {
			if newID, perr := mt.target.Put(prev.Key, prev.Payload, prev.Fields); perr == nil {
				restored := prev
				restored.ID = newID
				mt.indexDocLocked(restored)
			}
		}
		mt.spec.NextSeq = ent.PrevSeq
		mt.idxMu.Unlock()
	}
	c.mu.Lock()
	_ = c.persistLocked()
	c.mu.Unlock()
	_ = os.Remove(c.journalPath())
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
		_ = c.persistLocked()
		c.mu.Unlock()
		return 0, nil
	}

	// Build crash-recovery journal for deletes/seq before mutating mt.target
	var j commitJournal
	for tbl, st := range staged {
		c.mu.RLock()
		mt, ok := c.tables[tbl]
		c.mu.RUnlock()
		if !ok {
			continue
		}
		ent := commitJournalEntry{Table: tbl, PrevSeq: mt.spec.NextSeq}
		for delID := range st.deletes {
			if prev, found, _ := mt.target.Get(delID); found && prev != nil {
				ent.Restore = append(ent.Restore, *prev)
			}
		}
		j.Entries = append(j.Entries, ent)
	}
	if jRaw, err := json.Marshal(j); err == nil {
		_ = fsutil.WriteFileAtomic(c.journalPath(), jRaw, 0644)
	}

	total := 0
	for tbl, st := range staged {
		c.mu.RLock()
		mt, ok := c.tables[tbl]
		c.mu.RUnlock()
		if !ok {
			continue
		}
		mt.idxMu.Lock()
		for delID := range st.deletes {
			if cur, found, _ := mt.target.Get(delID); found && cur != nil {
				mt.unindexDocLocked(*cur)
			}
			if err := mt.target.Delete(delID); err != nil {
				mt.idxMu.Unlock()
				return 0, err
			}
			total++
		}
		for _, doc := range st.puts {
			newID, err := mt.target.Put(doc.Key, doc.Payload, doc.Fields)
			if err != nil {
				mt.idxMu.Unlock()
				return 0, err
			}
			doc.ID = newID
			mt.indexDocLocked(doc)
			total++
		}
		if st.seqInit && st.nextSeq > mt.spec.NextSeq {
			mt.spec.NextSeq = st.nextSeq
		}
		mt.idxMu.Unlock()
	}

	c.mu.Lock()
	err := c.persistLocked()
	c.mu.Unlock()
	_ = os.Remove(c.journalPath())
	return total, err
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
	mt.fieldIdx = map[string]map[string]map[uint64]bool{}
	mt.uniqueIdx = map[string]map[string]uint64{}

	for _, col := range mt.spec.Indexes {
		mt.fieldIdx[strings.ToLower(col)] = map[string]map[uint64]bool{}
	}
	if len(mt.spec.PrimaryKey) == 1 {
		c := strings.ToLower(mt.spec.PrimaryKey[0])
		if _, ok := mt.fieldIdx[c]; !ok {
			mt.fieldIdx[c] = map[string]map[uint64]bool{}
		}
	}
	for _, uk := range mt.spec.UniqueKeys {
		if len(uk) == 1 {
			c := strings.ToLower(uk[0])
			if _, ok := mt.fieldIdx[c]; !ok {
				mt.fieldIdx[c] = map[string]map[uint64]bool{}
			}
		}
	}
	for _, ck := range mt.constraintListLocked() {
		mt.uniqueIdx[ck.id] = map[string]uint64{}
	}

	docs, err := mt.target.AllDocs()
	if err != nil {
		return err
	}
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
	for col, valMap := range mt.fieldIdx {
		if v, ok := docField(d, col); ok {
			set := valMap[v]
			if set == nil {
				set = map[uint64]bool{}
				valMap[v] = set
			}
			set[d.ID] = true
		}
	}
	for _, ck := range mt.constraintListLocked() {
		if kv, ok := compositeKeyValue(ck.cols, d); ok {
			if mt.uniqueIdx[ck.id] == nil {
				mt.uniqueIdx[ck.id] = map[string]uint64{}
			}
			mt.uniqueIdx[ck.id][kv] = d.ID
		}
	}
}

func (mt *managedTable) unindexDocLocked(d segment.Document) {
	for col, valMap := range mt.fieldIdx {
		if v, ok := docField(d, col); ok {
			if set := valMap[v]; set != nil {
				delete(set, d.ID)
				if len(set) == 0 {
					delete(valMap, v)
				}
			}
		}
	}
	for _, ck := range mt.constraintListLocked() {
		if kv, ok := compositeKeyValue(ck.cols, d); ok {
			if m := mt.uniqueIdx[ck.id]; m != nil {
				if cur, exists := m[kv]; exists && cur == d.ID {
					delete(m, kv)
				}
			}
		}
	}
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
		if existingID, exists := mt.uniqueIdx[ck.id][kv]; exists && existingID != ignoreID {
			if stage == nil || !stage.deletes[existingID] {
				return existingID, ck.id, true
			}
		}
		if stage != nil {
			for sid, sd := range stage.puts {
				if sid == ignoreID {
					continue
				}
				if skv, sok := compositeKeyValue(ck.cols, sd); sok && skv == kv {
					return sid, ck.id, true
				}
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
	col := strings.ToLower(s.Column)
	for _, ex := range mt.spec.Indexes {
		if ex == col {
			c.mu.Unlock()
			if s.IfNotExists {
				return &Result{Command: "CREATE INDEX", Affected: 0}, nil
			}
			return nil, fmt.Errorf("index on %s(%s) already exists", s.Table, col)
		}
	}
	mt.spec.Indexes = append(mt.spec.Indexes, col)
	if err := c.persistLocked(); err != nil {
		mt.spec.Indexes = mt.spec.Indexes[:len(mt.spec.Indexes)-1]
		c.mu.Unlock()
		return nil, err
	}
	c.mu.Unlock()

	if err := mt.initIndexes(); err != nil {
		return nil, err
	}
	return &Result{Command: "CREATE INDEX", Affected: 1}, nil
}

func (c *Catalog) execInsertTable(mt *managedTable, s *InsertStmt, tx *TxState) (*Result, error) {
	if err := validateInsertSchema(mt.spec.Columns, s); err != nil {
		return nil, err
	}
	if err := c.acquireWriteLock(tx); err != nil {
		return nil, err
	}
	cols := s.Cols
	if len(cols) == 0 {
		cols = []string{"key", "payload"}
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
			switch col {
			case "key":
				key = vals[i]
			case "payload":
				payload = []byte(vals[i])
			default:
				fields[col] = vals[i]
			}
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
						delete(stage.puts, existingID)
					} else {
						stage.deletes[existingID] = true
					}
					newID := tx.nextSynthID()
					cand.ID = newID
					stage.puts[newID] = cand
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
				newID, err := mt.target.Put(key, payload, fields)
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
				newFields := map[string]string{}
				for k, v := range prevDoc.Fields {
					newFields[k] = v
				}
				newPayload := prevDoc.Payload
				newKey := prevDoc.Key
				for k, sv := range s.ConflictSets {
					val := sv.Literal
					isNull := sv.IsNull
					if sv.ExcludedCol != "" {
						if ev, ok := docField(cand, sv.ExcludedCol); ok {
							val = ev
							isNull = false
						} else {
							val = ""
							isNull = true
						}
					}
					switch k {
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
						delete(stage.puts, existingID)
					} else {
						stage.deletes[existingID] = true
					}
					newID := tx.nextSynthID()
					stage.puts[newID] = segment.Document{ID: newID, Key: newKey, Fields: newFields, Payload: newPayload}
					affected++
					rows = append(rows, map[string]any{"doc_id": newID})
					continue
				}
				mt.unindexDocLocked(*prevDoc)
				_ = mt.target.Delete(existingID)
				newID, err := mt.target.Put(newKey, newPayload, newFields)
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
			stage.puts[id] = cand
			affected++
			if assignedAutoID > 0 {
				lastID = assignedAutoID
			} else {
				lastID = id
			}
			rows = append(rows, map[string]any{"doc_id": id, "id": lastID, "key": key})
			continue
		}

		id, err := mt.target.Put(key, payload, fields)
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

func fetchTableCandidates(mt *managedTable, where Expr) ([]segment.Document, error) {
	if ce, ok := where.(*CompareExpr); ok && ce.Op == "=" {
		mt.idxMu.RLock()
		valMap, indexed := mt.fieldIdx[ce.Col]
		var ids []uint64
		if indexed {
			for id := range valMap[ce.Val] {
				ids = append(ids, id)
			}
		}
		mt.idxMu.RUnlock()
		if indexed {
			docs := make([]segment.Document, 0, len(ids))
			for _, id := range ids {
				if d, found, err := mt.target.Get(id); err == nil && found && d != nil {
					docs = append(docs, *d)
				}
			}
			return docs, nil
		}
	}
	return fetchCandidates(mt.target, where)
}

func (c *Catalog) execUpdateTable(mt *managedTable, s *UpdateStmt, tx *TxState) (*Result, error) {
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
	if stagedMode {
		cands, err = mt.target.AllDocs()
	} else {
		cands, err = fetchTableCandidates(mt, s.Where)
	}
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
			switch k {
			case "key":
				newKey = v
			case "payload":
				if isNull {
					newPayload = nil
				} else {
					newPayload = []byte(v)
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
		if _, ckName, conflict := mt.findConflictWithStageLocked(updated, nil, stage, d.ID); conflict {
			return nil, fmt.Errorf("UNIQUE/PRIMARY KEY constraint failed (%s)", ckName)
		}

		if stagedMode {
			if d.ID >= synthIDBase {
				delete(stage.puts, d.ID)
			} else {
				stage.deletes[d.ID] = true
			}
			newID := tx.nextSynthID()
			updated.ID = newID
			stage.puts[newID] = updated
			affected++
			continue
		}

		mt.unindexDocLocked(prev)
		if err := mt.target.Delete(d.ID); err != nil {
			mt.indexDocLocked(prev)
			return nil, err
		}
		newID, err := mt.target.Put(newKey, newPayload, newFields)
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
	if mt.target.IsAppendOnly() {
		return nil, fmt.Errorf("append-only store is immutable (DELETE not allowed)")
	}
	if err := c.acquireWriteLock(tx); err != nil {
		return nil, err
	}
	stagedMode := tx != nil && tx.IsActive()
	var cands []segment.Document
	var err error
	if stagedMode {
		cands, err = mt.target.AllDocs()
	} else {
		cands, err = fetchTableCandidates(mt, s.Where)
	}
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
		if stagedMode {
			if d.ID >= synthIDBase {
				delete(stage.puts, d.ID)
			} else {
				stage.deletes[d.ID] = true
			}
			affected++
			continue
		}
		prev := d
		mt.unindexDocLocked(d)
		if err := mt.target.Delete(d.ID); err != nil {
			mt.indexDocLocked(prev)
			return nil, err
		}
		affected++
	}
	return &Result{Command: "DELETE", Affected: affected}, nil
}

func (c *Catalog) execSelectTable(mt *managedTable, s *SelectStmt) (*Result, error) {
	return c.execSelectTableTx(mt, s, nil)
}

func (c *Catalog) execSelectTableTx(mt *managedTable, s *SelectStmt, tx *TxState) (*Result, error) {
	hasStage := false
	if tx != nil && tx.IsActive() {
		tx.mu.Lock()
		st := tx.staged[mt.spec.Name]
		hasStage = st != nil && (len(st.puts) > 0 || len(st.deletes) > 0)
		tx.mu.Unlock()
	}

	mt.idxMu.RLock()
	colTypes := mt.colTypes
	if hasStage {
		mt.idxMu.RUnlock()
		all, err := mt.target.AllDocs()
		if err != nil {
			return nil, err
		}
		all = tx.overlayDocs(mt.spec.Name, all, nil)
		var matched []segment.Document
		for _, d := range all {
			if s.Where == nil || evalExpr(d, s.Where) {
				matched = append(matched, d)
			}
		}
		return projectAndShapeSelect(matched, s, colTypes), nil
	}

	// P0-7: Exact-value secondary index lookup for `col = 'val'` when indexed
	if ce, ok := s.Where.(*CompareExpr); ok && ce.Op == "=" {
		if valMap, indexed := mt.fieldIdx[ce.Col]; indexed {
			idSet := valMap[ce.Val]
			ids := make([]uint64, 0, len(idSet))
			for id := range idSet {
				ids = append(ids, id)
			}
			mt.idxMu.RUnlock()

			docs := make([]segment.Document, 0, len(ids))
			for _, id := range ids {
				if d, found, err := mt.target.Get(id); err == nil && found && d != nil {
					docs = append(docs, *d)
				}
			}
			return projectAndShapeSelect(docs, s, colTypes), nil
		}
	}
	mt.idxMu.RUnlock()

	return execSelectWithTypes(mt.target, s, colTypes)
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
		rows = aggregateDocs(matched, s)
	} else {
		if len(s.OrderBy) > 0 {
			sortDocs(matched, s.OrderBy)
		}
		if s.Offset > 0 {
			if s.Offset >= len(matched) {
				matched = nil
			} else {
				matched = matched[s.Offset:]
			}
		}
		if s.Limit > 0 && len(matched) > s.Limit {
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
