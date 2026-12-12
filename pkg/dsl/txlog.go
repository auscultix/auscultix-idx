package dsl

// Commit log. A commit is written as one binary record over tx_commit.log and synced once,
// then applied to the tables, which sync their own files; the log is then emptied. Only the
// latest commit can be in the log, so after a crash it is replayed as the JSON journal was
// (tx_commit_journal.json, still read when an older engine left one).

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const txLogName = "tx_commit.log"

func (c *Catalog) txLogPath() string { return filepath.Join(c.dir, txLogName) }

// writeTxLog makes the commit durable: one write and one fsync of an already open file.
func (c *Catalog) writeTxLog(j *commitJournal) error {
	var body bytes.Buffer
	body.Write(make([]byte, 8))
	if err := gob.NewEncoder(&body).Encode(j); err != nil {
		return fmt.Errorf("encode commit: %w", err)
	}
	rec := body.Bytes()
	binary.LittleEndian.PutUint32(rec[0:4], uint32(len(rec)-8))
	binary.LittleEndian.PutUint32(rec[4:8], crc32.ChecksumIEEE(rec[8:]))
	if c.txLog == nil {
		f, err := os.OpenFile(c.txLogPath(), os.O_CREATE|os.O_RDWR, 0644)
		if err != nil {
			return err
		}
		c.txLog = f
	}
	if err := c.txLog.Truncate(0); err != nil { // the previous commit is applied and synced
		return err
	}
	if _, err := c.txLog.WriteAt(rec, 0); err != nil {
		return err
	}
	return c.txLog.Sync()
}

// clearTxLog empties the log once the commit is applied (no fsync: replaying an applied commit
// changes nothing, see applyCommitJournal).
func (c *Catalog) clearTxLog() {
	if c.txLog != nil {
		_ = c.txLog.Truncate(0)
	}
}

// readTxLog returns the logged commit, or nil when the log is empty or its record is torn
// (a torn record was never acknowledged, and nothing of it was applied).
func readTxLog(path string) (*commitJournal, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) || (err == nil && len(raw) < 8) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	n := int(binary.LittleEndian.Uint32(raw[0:4]))
	if n > len(raw)-8 || crc32.ChecksumIEEE(raw[8:8+n]) != binary.LittleEndian.Uint32(raw[4:8]) {
		return nil, nil
	}
	var j commitJournal
	if err := gob.NewDecoder(bytes.NewReader(raw[8 : 8+n])).Decode(&j); err != nil && err != io.EOF {
		return nil, fmt.Errorf("corrupt %s: %w", txLogName, err)
	}
	return &j, nil
}

// commitPending: a commit that may not be fully applied yet.
func (c *Catalog) commitPending() bool {
	if _, err := os.Stat(c.journalPath()); err == nil {
		return true
	}
	st, err := os.Stat(c.txLogPath())
	return err == nil && st.Size() > 0
}
