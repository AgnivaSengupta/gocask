package gocask

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
)

// listDataFileIDs returns the IDs of all data files in dir, ascending.
func listDataFileIDs(dir string) ([]uint32, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []uint32
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, dataFileExt){
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(name, dataFileExt), 10, 32)
		if err != nil || n == 0{
			return nil, fmt.Errorf("gocask: unrecognized data file name %q", name)
		}
		ids = append(ids, uint32(n))
	}

	slices.Sort(ids)
	return ids, nil
}

// recoverFile replays one file into the keydir.
// Files must be passed in assending order so that later records win
func (db *DB) recoverFile(df *DataFile, newest bool) error {
	s := df.NewScanner()
	for s.Next(){
		rec := s.Record()

		if rec.Timestamp > db.lastTS {
			db.lastTS = rec.Timestamp
		}
		if rec.Tombstone {
			db.keydir.delete(rec.Key)
			continue
		}
		db.keydir.put(rec.Key, entry{
			fileID:    df.ID(),
			offset:    s.Offset(),
			size:      uint32(s.Size()),
			timestamp: rec.Timestamp,
		})
	}

	err := s.Err()
	if err == nil {
		return nil // file ended cleanly
	}

	repairable := errors.Is(err, ErrTornRecord) ||
		(errors.Is(err, ErrCorrupt) && db.opts.RepairCorruptTail)
	if newest && repairable {
		// Cut the file back to the last good record, and make that durable,
		// so the next append starts on a clean boundary.
		if terr := df.Truncate(s.ValidEnd()); terr != nil {
			return terr
		}
		return df.Sync()
	}
	return fmt.Errorf("gocask: recovering %s at offset %d: %w", df.path, s.ValidEnd(), err)
}

// syncDir fsyncs a directory so file creations/renames in it are durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}