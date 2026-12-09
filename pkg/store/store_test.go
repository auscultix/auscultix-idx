package store

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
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
