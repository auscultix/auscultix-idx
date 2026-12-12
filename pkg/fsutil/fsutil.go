// Package fsutil provides crash-safe atomic file/directory operations and
// cross-platform exclusive directory locking for auscultix-idx.
package fsutil

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// SyncPolicy controls WAL fsync durability vs write throughput.
type SyncPolicy string

const (
	SyncNever  SyncPolicy = "never"  // rely on OS page cache (fastest)
	SyncBatch  SyncPolicy = "batch"  // fsync on Flush / Seal / AppendBatch
	SyncAlways SyncPolicy = "always" // fsync every single WAL write
)

// WriteFileAtomic writes data to a temporary file, fsyncs it, and atomically
// renames it into place so readers never observe a half-written file.
func WriteFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	tmpPath := fmt.Sprintf("%s.tmp.%d", path, os.Getpid())
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := renameRetry(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	_ = SyncDir(dir)
	return nil
}

// SyncAllFiles fsyncs all regular files inside dir so staged segment files are
// durable on disk prior to an atomic directory rename.
func SyncAllFiles(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		f, err := os.OpenFile(filepath.Join(dir, e.Name()), os.O_RDWR, 0)
		if err != nil {
			return err
		}
		syncErr := f.Sync()
		_ = f.Close()
		if syncErr != nil {
			return syncErr
		}
	}
	return nil
}

// CleanupTempEntries removes leftover *.tmp* files or directories from prior crashes.
func CleanupTempEntries(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if strings.HasSuffix(name, ".tmp") || strings.Contains(name, ".tmp.") {
			_ = os.RemoveAll(filepath.Join(dir, name))
		}
	}
}

// renameRetry: on Windows a scanner or indexer may hold the target open for a moment
// ("Access is denied"); try again for up to two seconds before giving up.
func renameRetry(from, to string) error {
	var err error
	for i := 0; i < 40; i++ {
		if err = os.Rename(from, to); err == nil || runtime.GOOS != "windows" ||
			!(os.IsPermission(err) || strings.Contains(err.Error(), "used by another process")) {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
	return err
}
