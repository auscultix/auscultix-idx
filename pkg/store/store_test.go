package store

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"auscultix-idx/pkg/fsutil"
)

func TestUnstructuredStorageInvertedIndexWALAndCompaction(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{FlushThresholdDocs: 3})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// 1. Plain unstructured text
	id1, err := st.Put("log-1", []byte("Kernel panic in module nvme0n1 timeout"), map[string]string{"host": "db01"})
	if err != nil {
		t.Fatal(err)
	}
	// 2. Semi-structured JSON
	id2, err := st.Put("json-2", []byte(`{"severity":"CRITICAL","msg":"Log4Shell CVE-2021-44228 exploit attempt"}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	// 3. Raw binary blob (non-UTF8 + printable signature) -> triggers auto-flush at 3 docs
	binBlob := append([]byte{0x00, 0xff, 0xfe}, []byte("OpenSSL 1.1.1w binary blob")...)
	binBlob = append(binBlob, 0x00, 0xab)
	id3, err := st.Put("bin-3", binBlob, map[string]string{"type": "firmware"})
	if err != nil {
		t.Fatal(err)
	}
	// 4. Stays in WAL/MemTable until reopen/flush
	id4, err := st.Put("log-4", []byte("CRITICAL disk error on db02"), nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// Reopen -> tests Segment load + WAL replay for id4
	st, err = Open(dir, Options{FlushThresholdDocs: 100})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer st.Close()

	// Verify exact binary blob round-trip
	gotBin, ok, err := st.Get(id3)
	if err != nil || !ok || !bytes.Equal(gotBin.Payload, binBlob) {
		t.Fatalf("binary blob mismatch: ok=%v err=%v", ok, err)
	}

	// Field-scoped + full-text AND query
	hits, err := st.Search("severity:critical cve-2021-44228", 10, true)
	if err != nil || len(hits) != 1 || hits[0].DocID != id2 {
		t.Fatalf("expected hit id2=%d, got %+v (err=%v)", id2, hits, err)
	}

	// Prefix + OR + NOT query
	hits, err = st.Search("kern* OR disk -db02", 10, false)
	if err != nil || len(hits) != 1 || hits[0].DocID != id1 {
		t.Fatalf("expected hit id1=%d, got %+v (err=%v)", id1, hits, err)
	}

	// Binary printable token search
	hits, err = st.Search("openssl type:firmware", 10, false)
	if err != nil || len(hits) != 1 || hits[0].DocID != id3 {
		t.Fatalf("expected binary hit id3=%d, got %+v", id3, hits)
	}

	// Delete id4 and Compact
	if err := st.Delete(id4); err != nil {
		t.Fatal(err)
	}
	if err := st.Compact(); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := st.Get(id4); ok {
		t.Fatalf("expected deleted id4 to be absent after Compact")
	}
	if hits, _ := st.Search("db02", 10, false); len(hits) != 0 {
		t.Fatalf("expected 0 hits for deleted id4 after Compact, got %+v", hits)
	}
	if stats := st.Stats(); stats.TotalDocs != 3 || stats.SegmentCount != 1 {
		t.Fatalf("unexpected stats after Compact: %+v", stats)
	}

	// Key-based Upsert & DeleteByKey
	if _, err := st.Put("comp:openssl", []byte("OpenSSL 1.1.1w"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Put("comp:openssl", []byte("OpenSSL 3.0.13"), nil); err != nil {
		t.Fatal(err)
	}
	gotK, ok, err := st.GetByKey("comp:openssl")
	if err != nil || !ok || string(gotK.Payload) != "OpenSSL 3.0.13" {
		t.Fatalf("expected updated OpenSSL 3.0.13, got ok=%v doc=%+v err=%v", ok, gotK, err)
	}
	if hits, _ := st.Search("1.1.1w", 10, false); len(hits) != 1 || hits[0].DocID != id3 {
		t.Fatalf("expected only id3=%d for 1.1.1w (old comp:openssl tombstoned), got %+v", id3, hits)
	}
	if err := st.DeleteByKey("comp:openssl"); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := st.GetByKey("comp:openssl"); ok {
		t.Fatalf("expected comp:openssl to be deleted")
	}
}

func TestStoreLockManifestAndCrashCleanup(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{FlushThresholdDocs: 10})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// 1. Exclusive directory lock prevents concurrent Open
	if _, err := Open(dir, Options{}); err == nil {
		t.Fatalf("expected second Open on locked directory to fail")
	}

	if _, err := st.Put("k1", []byte("hello world"), map[string]string{"env": "prod"}); err != nil {
		t.Fatal(err)
	}
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Simulate interrupted Flush/Compaction leaving .tmp and orphan seg-*
	tmpDir := filepath.Join(dir, "segments", "seg-000099.tmp.12345")
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "partial"), []byte("junk"), 0644); err != nil {
		t.Fatal(err)
	}
	orphanDir := filepath.Join(dir, "segments", "seg-000098")
	if err := os.MkdirAll(orphanDir, 0755); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen after crash artifacts: %v", err)
	}
	defer st2.Close()

	if _, err := os.Stat(tmpDir); !os.IsNotExist(err) {
		t.Fatalf("expected leftover .tmp dir to be cleaned up")
	}
	if _, err := os.Stat(orphanDir); !os.IsNotExist(err) {
		t.Fatalf("expected orphan seg-000098 not in MANIFEST.json to be cleaned up")
	}
	if got, ok, err := st2.GetByKey("k1"); err != nil || !ok || string(got.Payload) != "hello world" {
		t.Fatalf("expected k1 after reopen, got ok=%v doc=%+v err=%v", ok, got, err)
	}
}

func TestStoreWALTailRecoveryAndSegmentCRC(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{
		FlushThresholdDocs: 100,
		SyncPolicy:         fsutil.SyncAlways,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if _, err := st.Put("s1", []byte("flushed segment doc"), nil); err != nil {
		t.Fatal(err)
	}
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Put("w1", []byte("wal doc before crash"), nil); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate partial/torn WAL write at tail of wal-000002.log
	wal2 := filepath.Join(dir, "wal-000002.log")
	infoBefore, err := os.Stat(wal2)
	if err != nil {
		t.Fatalf("expected wal-000002.log after WAL rotation: %v", err)
	}
	f, err := os.OpenFile(wal2, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{1, 50, 0, 0, 0, 0xde, 0xad, 0xbe, 0xef, '{', '"'})
	_ = f.Close()

	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen after torn WAL tail: %v", err)
	}
	if got, ok, err := st2.GetByKey("w1"); err != nil || !ok || string(got.Payload) != "wal doc before crash" {
		st2.Close()
		t.Fatalf("expected w1 recovered from WAL, got ok=%v doc=%+v err=%v", ok, got, err)
	}
	infoAfter, err := os.Stat(wal2)
	if err != nil || infoAfter.Size() != infoBefore.Size() {
		st2.Close()
		t.Fatalf("expected WAL tail truncated back to %d, got %d", infoBefore.Size(), infoAfter.Size())
	}
	_ = st2.Close()

	// Corrupt bloom.bin inside seg-000001 and verify Open fails loudly on CRC32 mismatch
	bloomPath := filepath.Join(dir, "segments", "seg-000001", "bloom.bin")
	bRaw, err := os.ReadFile(bloomPath)
	if err != nil {
		t.Fatal(err)
	}
	bRaw[0] ^= 0xFF
	if err := os.WriteFile(bloomPath, bRaw, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("expected checksum mismatch error on corrupted segment, got: %v", err)
	}
}

func TestSegmentRefCountDeferredDeletionAndBackgroundCompact(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{
		FlushThresholdDocs:  2,
		AutoCompactSegments: 3,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	for i := 1; i <= 4; i++ {
		if _, err := st.Put(fmt.Sprintf("k%d", i), []byte(fmt.Sprintf("payload %d", i)), nil); err != nil {
			st.Close()
			t.Fatal(err)
		}
	}

	// Hold an active reader snapshot across Compact()
	snap, _ := st.SegmentsSnapshot()
	if len(snap) == 0 {
		st.Close()
		t.Fatalf("expected non-empty snapshot")
	}
	heldDirs := make([]string, len(snap))
	for i, seg := range snap {
		heldDirs[i] = seg.Dir
	}

	if _, err := st.Put("k5", []byte("payload 5"), nil); err != nil {
		for _, seg := range snap {
			seg.Release()
		}
		st.Close()
		t.Fatal(err)
	}
	if err := st.Compact(); err != nil {
		for _, seg := range snap {
			seg.Release()
		}
		st.Close()
		t.Fatal(err)
	}

	// While snapshot is held, old segment directories must remain readable on Windows
	for _, seg := range snap {
		if _, err := seg.AllLiveDocs(); err != nil {
			t.Fatalf("expected held snapshot segment %s to remain readable during Compact: %v", seg.Dir, err)
		}
	}

	// Release snapshot -> deferred deletion must now remove obsolete dirs
	for _, seg := range snap {
		seg.Release()
	}
	for _, d := range heldDirs {
		if _, err := os.Stat(d); !os.IsNotExist(err) {
			t.Fatalf("expected obsolete segment %s to be deleted after final Release()", d)
		}
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer st2.Close()
	if stats := st2.Stats(); stats.TotalDocs != 5 || stats.SegmentCount != 1 {
		t.Fatalf("expected 5 docs in 1 compacted segment, got %+v", stats)
	}
}

func TestStoreGroupCommitBatchAndFencePointers(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{
		FlushThresholdDocs:   5,
		SyncPolicy:           fsutil.SyncAlways,
		AutoCompactDeadRatio: 0.5,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// 1. Concurrent Group Commit Put under SyncAlways
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if _, err := st.Put(fmt.Sprintf("gc-%d", id), []byte("group commit payload"), nil); err != nil {
				t.Errorf("Put gc-%d: %v", id, err)
			}
		}(g)
	}
	wg.Wait()

	// 2. PutBatch across multiple segments (tests Fence Pointers MinDocID/MaxDocID)
	batch := make([]BatchItem, 10)
	for i := 0; i < 10; i++ {
		batch[i] = BatchItem{
			Key:     fmt.Sprintf("b-%d", i),
			Payload: []byte(fmt.Sprintf("batch item %d", i)),
		}
	}
	ids, err := st.PutBatch(batch)
	if err != nil || len(ids) != 10 {
		t.Fatalf("PutBatch: len=%d err=%v", len(ids), err)
	}
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}

	// Verify Fence Pointer lookup across multiple segments
	got, ok, err := st.Get(ids[9])
	if err != nil || !ok || got.Key != "b-9" {
		t.Fatalf("expected b-9 via fence-pointer lookup, got ok=%v doc=%+v err=%v", ok, got, err)
	}
	if _, ok, _ := st.Get(999999); ok {
		t.Fatalf("expected out-of-range docID to be pruned by fence pointers")
	}
}
