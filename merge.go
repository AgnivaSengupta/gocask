package gocask

import (
	"errors"
	"fmt"
	"os"
	"slices"
)

// Stats describe the disk usage. Garbage= TotalBytes - LiveBytes.
type Stats struct {
	Keys	int
	Files	int
	TotalBytes	int64
	LiveBytes	int64
}

// Returns the DB stats.
func (db *DB) Stats() Stats {
	db.mu.RLock()
	defer db.mu.RUnlock()
	s := Stats{Keys: db.keydir.len(), Files: len(db.files)}
	for _, f := range db.files {
		s.TotalBytes += int64(f.Size())
	}
	for _, e := range db.keydir.m { 
		s.LiveBytes += int64(e.size)
	}

	return s
}

func (db *DB) sortedFileIDs() []uint32 {
	ids := make([]uint32, 0, len(db.files))
	for id := range db.files {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// mergeWriter writes compacted records into temp files, rolling at maxSize.
type mergeWriter struct {
	dir		string
	maxSize	int64
	nextID	uint32
	cur		*DataFile
	done	[]*DataFile 
}

func (w *mergeWriter) write(rec *Record) (entry, error) {
	need := int64(HeaderSize + len(rec.Key) + len(rec.Value))
	if w.cur != nil && w.cur.Size() > 0 && w.cur.Size()+need > w.maxSize{
		if err := w.finish(); err != nil {
			return entry{}, err
		}
	}
	if w.cur == nil {
		tmp := dataFileName(w.dir, w.nextID) + ".tmp"
		os.Remove(tmp) // to prevent append to a stale tmp from an earlier attempt
		df, err := openDataFileAt(tmp, w.nextID, true)
		if err != nil {
			return entry{}, err
		}
		w.nextID++
		w.cur = df
	}
	off, size, err := w.cur.Append(rec)
	if err != nil {
		return entry{}, err
	}
	return entry{fileID: w.cur.ID(), offset: off, size: uint32(size), timestamp: rec.Timestamp}, nil
}

// finish seals the current output: fsync and close it so rename is safe on all platforms.
func (w *mergeWriter) finish() error {
	if w.cur == nil {
		return nil
	}
	if err := w.cur.Sync(); err != nil {
		return err
	}
	if err := w.cur.Close(); err != nil {
		return err
	}
	w.done = append(w.done, w.cur)
	w.cur = nil
	return nil
}

// abort dicard all the tmp outputs. Only valid before commit phase
func (w *mergeWriter) abort() {
	if w.cur != nil {
		w.done =  append(w.done, w.cur)
		w.cur =  nil
	}

	for _, f := range w.done {
		f.Close()
		os.Remove(f.path)
	}
	w.done = nil
}


// copyLive copies every live input from the input files into temp files
func (db *DB) copyLive(inputs []uint32, w *mergeWriter, moved map[string]entry) error {
	for _, id := range inputs {
		df := db.files[id]
		s := df.NewScanner()
		for s.Next(){
			rec := s.Record()
			if rec.Tombstone {
				continue
			}
			cur, ok := db.keydir.get(rec.Key)
			if !ok || cur.fileID != id || cur.offset != s.Offset() {
				continue
			}
			e, err := w.write(&Record{Timestamp: rec.Timestamp, Key: rec.Key, Value: rec.Value})
			if err != nil {
				return err
			}
			moved[string(rec.Key)] = e
		}
		if err := s.Err(); err != nil {
			return fmt.Errorf("gocask: merge: reading %s: %w", df.path, err)
		}
	}
	return nil
}

// Merge compacts all the datafile into ones holding the live records
// It blocks all reads and writes while it runs
func (db *DB) Merge() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkWritable(); err != nil{
		return err
	}
	if err := db.active.Sync(); err != nil {
		return err
	}

	inputs := db.sortedFileIDs()
	w := &mergeWriter{
		dir:	db.dir,
		maxSize: db.opts.MaxFileSize,
		nextID: inputs[len(inputs)-1] +1, // above every existing files
	}
	moved := make(map[string]entry, db.keydir.len())

	// 1. copy to the tmp files
	if err := db.copyLive(inputs, w, moved); err != nil {
		w.abort()
		return err
	}
	if err := w.finish(); err != nil {
		w.abort()
		return err
	}
	if len(moved) != db.keydir.len() {
		w.abort()
		return fmt.Errorf("%w: merge copied %d records for %d live keys", ErrCorrupt, len(moved), db.keydir.len())
	}

	// 2. commit on disk
	outputs := w.done
	committed, newActive, err := db.commit(outputs, w.nextID)
	if err != nil {
		for _, f := range committed {
			f.Close()
		}
		if newActive != nil {
			newActive.Close()
		}
		return db.poison(err)
	}

	// 3. switch in memory, then delete old files
	old := db.files
	db.files = map[uint32]*DataFile{newActive.ID(): newActive}
	for _, f := range committed {
		db.files[f.ID()] = f
	}
	db.active = newActive
	for k, e := range moved {
		db.keydir.m[k] = e
	}

	var errs []error
	for _, id := range inputs { // OLDEST FIRST, and stop at the first failure:
		f := old[id] // what remains must always be a suffix, or a value could outlive its tombstone
		f.Close()
		if err := os.Remove(f.path); err != nil {
			errs = append(errs, err)
			break
		}
	}
	if err := syncDir(db.dir); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// commit renames the closed temp outputs into place, reopens them read-only,
// and creates a new active file.
func (db *DB) commit(outputs []*DataFile, activeID uint32) ([]*DataFile, *DataFile, error) {
	committed := make([]*DataFile, 0, len(outputs))
	for _, f := range outputs { // ascending IDs
		final := dataFileName(db.dir, f.ID())
		if err := os.Rename(f.path, final); err != nil {
			return committed, nil, err
		}
		ro, err := openDataFile(db.dir, f.ID(), false)
		if err != nil {
			return committed, nil, err
		}
		committed = append(committed, ro)
	}
	na, err := openDataFile(db.dir, activeID, true)
	if err != nil {
		return committed, nil, err
	}
	if err := syncDir(db.dir); err != nil { // renames + creation become durable together
		return committed, na, err
	}
	return committed, na, nil
}