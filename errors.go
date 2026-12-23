package gocask

import "errors"

var (
	ErrCorrupt        = errors.New("gocask: corrupt record")
	ErrTornRecord     = errors.New("gocask: torn record (unexpected end of file)")
	ErrInvalidKey     = errors.New("gocask: invalid key")
	ErrRecordTooLarge = errors.New("gocask: key or value too large")
	ErrNilRecord      = errors.New("gocask: nil record")
	ErrReadOnly       = errors.New("gocask: data file is read-only")
	ErrKeyNotFound         = errors.New("gocask: key not found")
	ErrClosed              = errors.New("gocask: database is closed")
	ErrRecoveryUnsupported = errors.New("gocask: directory already has data files; recovery is not implemented yet")
	ErrLocked = errors.New("gocask: directory is locked by another DB instance")
)