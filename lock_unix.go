//go:build unix

package gocask

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

type dirLock struct{ f *os.File }

// lockDir takes an exclusive, non-blocking flock on <dir>/LOCK
func lockDir(dir string) (*dirLock, error) {
	f, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}

	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: %v", ErrLocked, err)
		}
		return nil, err
	}

	return &dirLock{f: f}, nil
}

// unlock releases the lock. Closing the descriptor drops the flock.
func (l *dirLock) unlock() error { return l.f.Close() }