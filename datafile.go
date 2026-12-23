package gocask

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
)

const dataFileExt = ".data"

func dataFileName(dir string, id uint32) string {
	return filepath.Join(dir, fmt.Sprintf("%06d%s", id, dataFileExt))
}

type DataFile struct {
	id	uint32
	path string
	f	*os.File
	size atomic.Int64
	writable bool
}

func openDataFile(dir string, id uint32, writable bool) (*DataFile, error){
	return openDataFileAt(dataFileName(dir, id), id, writable)
}

//openDataFileAt is openDataFile with an explicit path 
func openDataFileAt(path string, id uint32, writable bool) (*DataFile, error) {
	flag := os.O_RDONLY
	if writable {
		flag = os.O_RDWR | os.O_CREATE | os.O_APPEND
	}
	f, err := os.OpenFile(path, flag, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	d := &DataFile{id: id, path: path, f: f, writable: writable}
	d.size.Store(st.Size())
	return d, nil
}
//seal marks the merged file read-only. Used for merge outputs after they are final.
func (d *DataFile) seal() {d.writable = false}

func (d *DataFile) ID() uint32 {return d.id}

func (d *DataFile) Size() int64 { return d.size.Load() }

func (d *DataFile) Append(rec *Record) (offset int64, size int, err error){
	if !d.writable {
		return 0, 0, ErrReadOnly
	}

	buf, err := rec.Encode()
	if err != nil {
		return 0, 0, err
	}

	offset = d.size.Load()
	n, err := d.f.Write(buf)  // one write call per record
	if err != nil {
		// A partial record may now be on disk. Roll back to the last good
		// offset so our bookkeeping stays true. If we can't, stop writing.
		if n > 0 {
			if terr := d.f.Truncate(offset); terr != nil {
				d.writable = false
				return 0, 0, errors.Join(err, terr)
			}
		}
		return 0, 0, err
	}
	d.size.Store(offset + int64(n))
	return offset, n, nil
}

// reads and verifies the record at (offset, size).
func (d *DataFile) ReadRecord(offset int64, size int) (*Record, error){
	if offset < 0 || size < HeaderSize || offset+int64(size) > d.size.Load(){
		return nil, fmt.Errorf("%w: position out of range", ErrCorrupt)
	}

	buf := make([]byte, size)
	if _, err := d.f.ReadAt(buf, offset); err != nil {
		return nil, err
	}

	rec, n, err := Decode(bytes.NewReader(buf))
	if err != nil {
		return nil,err
	}
	if n != int64(size) {
		return nil, fmt.Errorf("%w: record size mismatch", ErrCorrupt)
	}
	return rec, nil
}

// Sync flushes the file to a stable storage
func (d *DataFile) Sync () error { return d.f.Sync()}

// Truncate cuts the file to size. Recovery uses this to drop a torn tail.
func (d *DataFile) Truncate(size int64) error {
	if !d.writable {
		return ErrReadOnly
	}
	if err := d.f.Truncate(size); err != nil {
		return err
	}
	d.size.Store(size)
	return nil
}

func (d *DataFile) Close() error { return d.f.Close() }

// Scanner reads a data file sequentially from start.
// 
// s := d.NewScanner()
// for s.Next() {use s.Record(), s.Offset, s.Size()}
// if err := s.Err(); err != nil { /* torn or corrupt; truncate at s.ValidEnd() */ }
type Scanner struct {
	r			*bufio.Reader
	rec			*Record
	recOffset	int64
	recSize		int
	validEnd	int64
	err			error
	done		bool
}

func (d *DataFile) NewScanner() *Scanner {
	sr := io.NewSectionReader(d.f, 0, d.Size())
	return &Scanner{r: bufio.NewReaderSize(sr, 256<<10)}
}

func (s *Scanner) Next() bool {
	if s.done {
		return false
	}
	rec, n, err := Decode(s.r)
	if err != nil {
		s.done = true
		if err != io.EOF { // io.EOF = clean end, not an error
			s.err = err
		}
		return false
	}
	s.rec = rec
	s.recOffset = s.validEnd
	s.recSize = int(n)
	s.validEnd += n
	return true
}

func (s *Scanner) Record() *Record { return s.rec }
func (s *Scanner) Offset() int64   { return s.recOffset } // where the current record starts
func (s *Scanner) Size() int       { return s.recSize }
func (s *Scanner) ValidEnd() int64 { return s.validEnd }  // end of last good record
func (s *Scanner) Err() error      { return s.err }       // nil on a clean end of file