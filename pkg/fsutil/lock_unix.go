//go:build !windows

package fsutil

import (
	"fmt"
	"os"
	"syscall"
)

// Lock represents an exclusive process-level lock on a directory.
type Lock struct {
	f    *os.File
	path string
}

// AcquireLock opens lockPath and acquires a non-blocking exclusive flock.
func AcquireLock(lockPath string) (*Lock, error) {
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("open lock file %s: %w", lockPath, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("directory %s is locked by another process: %w", lockPath, err)
	}
	return &Lock{f: f, path: lockPath}, nil
}

// Release unlocks and closes the lock file.
func (l *Lock) Release() error {
	if l == nil || l.f == nil {
		return nil
	}
	_ = syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	err := l.f.Close()
	l.f = nil
	return err
}

// SyncDir flushes directory entry metadata to disk.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	_ = d.Sync()
	return nil
}
