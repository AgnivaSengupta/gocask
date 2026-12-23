//go:build windows

package gocask

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"unsafe"
)

var (
	modkernel32      = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = modkernel32.NewProc("LockFileEx")
	procUnlockFileEx = modkernel32.NewProc("UnlockFileEx")
)

const (
	lockfileExclusiveLock   = 0x00000002
	lockfileFailImmediately = 0x00000001
	errLockViolation        = syscall.Errno(33) // ERROR_LOCK_VIOLATION
)

type dirLock struct{ f *os.File }

// lockDir takes an exclusive, non-blocking lock on <dir>/LOCK.
func lockDir(dir string) (*dirLock, error) {
	f, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}

	var ol syscall.Overlapped
	r1, _, e1 := procLockFileEx.Call(
		f.Fd(),
		uintptr(lockfileExclusiveLock|lockfileFailImmediately),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&ol)),
	)
	if r1 == 0 {
		f.Close()
		if e1 == errLockViolation {
			return nil, fmt.Errorf("%w: %v", ErrLocked, e1)
		}
		return nil, e1
	}

	return &dirLock{f: f}, nil
}

// unlock releases the file lock and closes the handle.
func (l *dirLock) unlock() error {
	var ol syscall.Overlapped
	procUnlockFileEx.Call(
		l.f.Fd(),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&ol)),
	)
	return l.f.Close()
}