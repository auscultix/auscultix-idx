package fsutil

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWriteFileAtomic(t *testing.T) {
	d := t.TempDir()
	p := filepath.Join(d, "sub", "dir", "meta.json") // parent folders are made
	if err := WriteFileAtomic(p, []byte("one"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := WriteFileAtomic(p, []byte("two"), 0o644); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(p); string(b) != "two" {
		t.Fatalf("content %q", b)
	}
	ents, _ := os.ReadDir(filepath.Dir(p))
	if len(ents) != 1 {
		t.Fatalf("temporary files left: %v", ents)
	}
	// a target that is a folder fails and leaves nothing behind
	if err := WriteFileAtomic(filepath.Join(d, "sub"), []byte("x"), 0o644); err == nil {
		t.Fatal("wrote over a folder")
	}
	ents, _ = os.ReadDir(d)
	for _, e := range ents {
		if strings.Contains(e.Name(), ".tmp") {
			t.Fatalf("temporary file left: %s", e.Name())
		}
	}
}

func TestCleanupTempEntries(t *testing.T) {
	d := t.TempDir()
	keep := []string{"seg-0001", "meta.json", "tmpfile", "x.tmpl"}
	drop := []string{"meta.json.tmp.123", "seg-0002.tmp.9", "old.tmp"}
	for _, n := range append(append([]string{}, keep...), drop...) {
		if strings.HasPrefix(n, "seg-") {
			if err := os.MkdirAll(filepath.Join(d, n, "inner"), 0o755); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.WriteFile(filepath.Join(d, n), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	CleanupTempEntries(d)
	for _, n := range keep {
		if _, err := os.Stat(filepath.Join(d, n)); err != nil {
			t.Errorf("%s was removed", n)
		}
	}
	for _, n := range drop {
		if _, err := os.Stat(filepath.Join(d, n)); err == nil {
			t.Errorf("%s was kept", n)
		}
	}
	CleanupTempEntries(filepath.Join(d, "missing")) // no folder: nothing happens
}

func TestSyncHelpers(t *testing.T) {
	d := t.TempDir()
	for _, n := range []string{"a", "b"} {
		if err := os.WriteFile(filepath.Join(d, n), []byte(n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(d, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := SyncAllFiles(d); err != nil {
		t.Fatal(err)
	}
	if err := SyncDir(d); err != nil {
		t.Fatal(err)
	}
	if err := SyncAllFiles(filepath.Join(d, "missing")); err == nil {
		t.Fatal("no error for a missing folder")
	}
}

func TestLockIsExclusive(t *testing.T) {
	p := filepath.Join(t.TempDir(), "LOCK")
	l, err := AcquireLock(p)
	if err != nil {
		t.Fatal(err)
	}
	if l2, err := AcquireLock(p); err == nil {
		l2.Release()
		t.Fatal("a second lock on the same file was granted")
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	if err := l.Release(); err != nil { // releasing twice is harmless
		t.Fatal(err)
	}
	l3, err := AcquireLock(p)
	if err != nil {
		t.Fatalf("lock not free after release: %v", err)
	}
	l3.Release()
	var nilLock *Lock
	if err := nilLock.Release(); err != nil {
		t.Fatal(err)
	}
	if _, err := AcquireLock(filepath.Join(t.TempDir(), "no", "dir", "LOCK")); err == nil {
		t.Fatal("lock in a missing folder")
	}
}
