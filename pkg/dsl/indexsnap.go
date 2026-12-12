package dsl

// Index snapshot: the secondary and unique indexes are saved when a table closes cleanly and loaded on the
// next open instead of reading every row again. The first index change after opening deletes the file, so a
// crash never leaves a stale snapshot behind; a stamp of the table's counters is checked as a second guard.

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"auscultix-idx/pkg/fsutil"
)

const snapName = "index.snap"

type indexSnapshot struct {
	Version int
	Stamp   string
	NextSeq uint64
	Cols    map[string]*colIndex
	Unique  map[string]map[string]uint64
}

func (mt *managedTable) snapStamp() string {
	st := mt.target.Stats()
	cons := []string{}
	for _, ck := range mt.constraintListLocked() {
		cons = append(cons, ck.id)
	}
	cols := mt.indexedColumns()
	sort.Strings(cols)
	return fmt.Sprintf("v1|%d|%d|%d|%d|%d|%s|%s", st.NextDocID, st.TotalDocs, st.SegmentCount, st.MemDocs, st.RawBytes,
		strings.Join(cols, ","), strings.Join(cons, ";"))
}

// loadSnapshotLocked fills the indexes from the snapshot file when it matches the table. Holds idxMu.
func (mt *managedTable) loadSnapshotLocked() bool {
	if mt.dir == "" {
		return false
	}
	raw, err := os.ReadFile(filepath.Join(mt.dir, snapName))
	if err != nil {
		return false
	}
	var snap indexSnapshot
	if gob.NewDecoder(bytes.NewReader(raw)).Decode(&snap) != nil || snap.Version != 1 || snap.Stamp != mt.snapStamp() {
		return false
	}
	for col := range mt.fieldIdx {
		ix := snap.Cols[col]
		if ix == nil {
			return false
		}
		ix.add, ix.gone = map[uint64]string{}, map[uint64]struct{}{}
		mt.fieldIdx[col] = ix
	}
	for id, m := range snap.Unique {
		mt.uniqueIdx[id] = m
	}
	if snap.NextSeq > mt.spec.NextSeq {
		mt.spec.NextSeq = snap.NextSeq
	}
	return true
}

// saveSnapshot writes the indexes; called when the table closes.
func (mt *managedTable) saveSnapshot() error {
	if mt.dir == "" {
		return nil
	}
	mt.idxMu.Lock()
	defer mt.idxMu.Unlock()
	for _, ix := range mt.fieldIdx {
		ix.fold()
	}
	snap := indexSnapshot{Version: 1, Stamp: mt.snapStamp(), NextSeq: mt.spec.NextSeq, Cols: mt.fieldIdx, Unique: mt.uniqueIdx}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(&snap); err != nil {
		return err
	}
	if err := fsutil.WriteFileAtomic(filepath.Join(mt.dir, snapName), buf.Bytes(), 0644); err != nil {
		return err
	}
	mt.snapGone = false
	return nil
}

// dropSnapshotLocked removes the snapshot before the first change after opening. Holds idxMu.
func (mt *managedTable) dropSnapshotLocked() {
	if mt.snapGone || mt.dir == "" {
		return
	}
	_ = os.Remove(filepath.Join(mt.dir, snapName))
	mt.snapGone = true
}
