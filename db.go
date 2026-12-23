package gocask

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const DefaultMaxFileSize = 64 << 20		// 64 MiB

type Options struct {
	// SyncOnPut fsyncs after every write: durable, but much slower.
	SyncOnPut bool

	// MaxFileSize is the size at which the active file is sealed and a new
	// one started. A single record larger than this gets a file to itself.
	// Zero means DefaultMaxFileSize.
	MaxFileSize int64
	
	// RepairCorruptTail makes Open truncate the newest file at the first
	// corrupt record instead of failing. DANGER: if the corruption is in the
	// middle of the file (bit rot, not a crash), every record after it is
	// discarded. Leave off unless you accept that.
	RepairCorruptTail bool
}

func (o Options) withDefaults() Options {
	if o.MaxFileSize <= 0 {
		o.MaxFileSize = DefaultMaxFileSize
	}
	return o
}

type DB struct {
	mu	sync.RWMutex
	dir string
	opts Options
	lock *dirLock
	active *DataFile
	files	map[uint32]*DataFile
	keydir	*keydir
	lastTS	uint64
	closed	bool
	failed	error
}

func (db *DB) checkWritable() error {
	if db.closed {
		return ErrClosed
	}
	return db.failed
}

func (db *DB) poison(err error) error {
	db.failed = fmt.Errorf("gocask: store is read-only after a failed merge (reopen to recover): %w", err)
	return db.failed
}

func Open(dir string, opts Options) (*DB, error) {
	opts = opts.withDefaults()
	
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	// lock before touching any file
	lock, err := lockDir(dir)
	if err != nil {
		return nil, err
	}

	// Leftovers from a merge that crashed before committing. Recovery never
	// reads them and the inputs they were copied from are intact, so delete.
	if tmps, err := filepath.Glob(filepath.Join(dir, "*"+dataFileExt+".tmp")); err == nil {
		for _, p := range tmps {
			os.Remove(p)
		}
	}
	
	db := &DB{
		dir:    dir,
		opts:   opts,
		lock: 	lock,
		files:  make(map[uint32]*DataFile),
		keydir: newKeydir(),
	}
	// any failure below releases the lock
	committed := false
	defer func() {
		if !committed {
			db.closeFiles()
			lock.unlock()
		}
	}()
	
	ids, err := listDataFileIDs(dir)
	if err != nil {
		return nil, err
	}
	fresh := len(ids) == 0
	if fresh {
		ids = []uint32{1}
	}

	for i, id := range ids {
		newest := i == len(ids)-1 // only the newest file is writable

		df, err := openDataFile(dir, id, newest)
		if err != nil {
			return nil, err
		}
		db.files[id] = df

		if err := db.recoverFile(df, newest); err != nil {
			return nil, err
		}
		if newest {
			db.active = df
		}
	}

	if fresh {
		if err := syncDir(dir); err != nil { // make the new file's directory entry durable
			return nil, err
		}
	}
	committed = true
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

// appendRecord writes  rec to active file, rotating if it does not fit.
// Caller holds the db.mu (write). Returns the keydir entry for the record.
func (db *DB) appendRecord(rec *Record) (entry, error){
	if err := rec.Validate(); err != nil {
		return entry{}, err
	}

	need := int64(HeaderSize+ len(rec.Key) + len(rec.Value))
	if db.active.Size() > 0 && db.active.Size()+need > db.opts.MaxFileSize {
		if err := db.rotate(); err != nil {
			return entry{}, err
		}
	}

	offset, size, err := db.active.Append(rec)
	if err != nil{
		return entry{}, err
	}
	if db.opts.SyncOnPut{
		if err := db.active.Sync(); err != nil{
			return entry{}, err
		}
	}

	return entry{
		fileID: db.active.ID(),
		offset: offset,
		size: uint32(size),
		timestamp: rec.Timestamp,
	}, nil
}


// rotate seals the active file and starts a new one. Caller holds the db.mu (write)
func (db *DB) rotate() error {
	old := db.active
	if err := old.Sync(); err != nil {
		return err
	}

	newFile, err := openDataFile(db.dir, old.ID()+1, true)
	if err != nil {
		return err
	}
	undo := func(){
		newFile.Close()
		os.Remove(newFile.path)
	}

	if err := syncDir(db.dir); err != nil {
		undo()
		return err
	}

	readOnly, err := openDataFile(db.dir, old.ID(), false)
	if err != nil {
		undo()
		return err
	}

	db.files[old.ID()] = readOnly
	db.files[newFile.ID()] = newFile
	db.active = newFile
	old.Close()
	return nil
}

func (db *DB) Put(key, value []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkWritable(); err != nil {
		return err
	}

	rec := &Record{Timestamp: db.nextTimestamp(), Key: key, Value: value}
	e, err := db.appendRecord(rec)
	if err != nil {
		return err
	}
	db.keydir.put(key, e)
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
	if err := db.checkWritable(); err != nil {
		return err
	}
	if _, ok := db.keydir.get(key); !ok {
		return nil // nothing to delete, so write nothing
	}

	rec := &Record{Timestamp: db.nextTimestamp(), Key: key, Tombstone: true}
	if _, err := db.appendRecord(rec); err != nil {
		return err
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
	if err := db.lock.unlock(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}