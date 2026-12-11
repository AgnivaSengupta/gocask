package gocask

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	// "path/filepath"
	"sync"
	"time"
)

type Options struct {
	// SyncOnPut fsyncs after every write: durable, but much slower.
	SyncOnPut bool

	// RepairCorruptTail makes Open truncate the newest file at the first
	// corrupt record instead of failing. DANGER: if the corruption is in the
	// middle of the file (bit rot, not a crash), every record after it is
	// discarded. Leave off unless you accept that.
	RepairCorruptTail bool
}

type DB struct {
	mu	sync.RWMutex
	dir string
	opts Options
	active *DataFile
	files	map[uint32]*DataFile
	keydir	*keydir
	lastTS	uint64
	closed	bool
}

func Open(dir string, opts Options) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	ids, err := listDataFileIDs(dir)
	if err != nil {
		return nil, err
	}

	db := &DB{
		dir:    dir,
		opts:   opts,
		files:  make(map[uint32]*DataFile),
		keydir: newKeydir(),
	}

	fresh := len(ids) == 0
	if fresh {
		ids = []uint32{1}
	}

	for i, id := range ids {
		newest := i == len(ids)-1 // only the newest file is writable

		df, err := openDataFile(dir, id, newest)
		if err != nil {
			db.closeFiles()
			return nil, err
		}
		db.files[id] = df

		if err := db.recoverFile(df, newest); err != nil {
			db.closeFiles()
			return nil, err
		}
		if newest {
			db.active = df
		}
	}

	if fresh {
		if err := syncDir(dir); err != nil { // make the new file's directory entry durable
			db.closeFiles()
			return nil, err
		}
	}
	return db, nil
}

func (db *DB) closeFiles() {
	for _, f := range db.files {
		f.Close()
	}
}

// nextTimestamp returns a strictly increasing timestamp. Caller holds mu (write).
func (db *DB) nextTimestamp() uint64 {
	now := uint64(time.Now().UnixNano())
	if now <= db.lastTS {
		now = db.lastTS + 1
	}
	db.lastTS = now
	return now
}

func (db *DB) Put(key, value []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}

	rec := &Record{Timestamp: db.nextTimestamp(), Key: key, Value: value}
	offset, size, err := db.active.Append(rec)
	if err != nil {
		return err
	}
	if db.opts.SyncOnPut {
		if err := db.active.Sync(); err != nil {
			return err
		}
	}

	db.keydir.put(key, entry{ // 2. ...then the index
		fileID:    db.active.ID(),
		offset:    offset,
		size:      uint32(size),
		timestamp: rec.Timestamp,
	})
	return nil
}

func (db *DB) Get (key []byte) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}

	e, ok := db.keydir.get(key)
	if !ok {
		return nil, ErrKeyNotFound
	}
	df, ok := db.files[e.fileID]
	if !ok {
		return nil, fmt.Errorf("%w: keydir references missing file %d", ErrCorrupt, e.fileID)
	}
	rec, err := df.ReadRecord(e.offset, int(e.size)) // verifies the CRC
	if err != nil {
		return nil, err
	}
	// Defensive: the record must be the one we think it is.
	if rec.Tombstone || !bytes.Equal(rec.Key, key) {
		return nil, fmt.Errorf("%w: keydir points at the wrong record", ErrCorrupt)
	}
	return rec.Value, nil
}

func (db *DB) Delete (key []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if _, ok := db.keydir.get(key); !ok {
		return nil // nothing to delete, so write nothing
	}

	rec := &Record{Timestamp: db.nextTimestamp(), Key: key, Tombstone: true}
	if _, _, err := db.active.Append(rec); err != nil {
		return err
	}
	if db.opts.SyncOnPut {
		if err := db.active.Sync(); err != nil {
			return err
		}
	}
	db.keydir.delete(key)
	return nil
}

// Len returns the number of live keys.
func (db *DB) Len() int {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.keydir.len()
}

// Sync flushes the active file to stable storage.
func (db *DB) Sync() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	return db.active.Sync()
}

func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true

	var errs []error
	if err := db.active.Sync(); err != nil {
		errs = append(errs, err)
	}
	for _, f := range db.files {
		if err := f.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}