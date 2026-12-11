package gocask

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"errors"
)

const (
	HeaderSize = 21
	MaxKeySize = 1 << 20 // 1 MB
	MaxValueSize = 64 << 20 // 64 MB
)

const (
	FlagNormal	byte = 0
	FlagTombstone	byte = 1
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type Record struct {
	Timestamp	uint64
	Key			[]byte
	Value		[]byte
	Tombstone	bool
}

// validates whether a record is correct and can be encoded
func (rec *Record) Validate() error {
	if rec == nil {
		return errors.New("gocask nil record")
	}
	if len(rec.Key) == 0 {
		return ErrInvalidKey
	}

	if len(rec.Key) > MaxKeySize || len(rec.Value) > MaxValueSize {
		return ErrRecordTooLarge
	}

	if rec.Tombstone && len(rec.Value) != 0 {
		return errors.New("bitcask: tombstone cannot contain a value")
	}

	return nil
}


func (rec *Record) Encode() ([]byte, error) {
	if err := rec.Validate(); err != nil {
		return nil, err
	}

	buf := make([]byte, HeaderSize + len(rec.Key) + len(rec.Value))

	// Timestamp: bytes 4-11
	binary.LittleEndian.PutUint64(buf[4:12], rec.Timestamp)
	// Flag : byte 12
	if rec.Tombstone {
		buf[12]= FlagTombstone
	} else {
		buf[12] = FlagNormal
	}

	// KeySize: bytes 13-16
	binary.LittleEndian.PutUint32(buf[13:17], uint32(len(rec.Key)))
	// Value size: bytes 17-20
	binary.LittleEndian.PutUint32(buf[17:21], uint32(len(rec.Value)))

	// variable length data
	copy(buf[HeaderSize:], rec.Key)
	copy(buf[HeaderSize+len(rec.Key):], rec.Value)

	checksum := crc32.Checksum(buf[4:], crcTable)
	binary.LittleEndian.PutUint32(buf[0:4], checksum)

	return buf, nil
}


// Decode reads one record. Returns io.EOF at clean boundary.
// ErrTornRecord if the input ends mid-record, ErrCorrupt if invalid.
// Real I/O errors are returned unchanged.
func Decode (r io.Reader) (*Record, int64, error) {
	var header [HeaderSize]byte
	n, err := io.ReadFull(r, header[:])

	if err != nil {
		switch {
		case err == io.EOF:
			return nil, 0, io.EOF
		case errors.Is(err, io.ErrUnexpectedEOF):
			return nil, int64(n), ErrTornRecord
		default:
			return nil, int64(n), err
		}
	}

	// stored crc32
	storedCRC := binary.LittleEndian.Uint32(header[0:4])
	timestamp := binary.LittleEndian.Uint64(header[4:12])
	flags := header[12]
	keySize := binary.LittleEndian.Uint32(header[13:17])
	valueSize := binary.LittleEndian.Uint32(header[17:21])

	// Validate.
	if flags != FlagNormal && flags != FlagTombstone {
		return nil, HeaderSize, ErrCorrupt
	}
	if keySize == 0 || keySize > MaxKeySize || valueSize > MaxValueSize {
		return nil, HeaderSize, ErrCorrupt
	}
	if flags == FlagTombstone && valueSize != 0 {
		return nil, HeaderSize, ErrCorrupt
	}

	body := make([]byte, int(keySize)+int(valueSize))
	nbody, err := io.ReadFull(r, body)
	bytesRead := int64(HeaderSize + nbody)
	if err != nil {
		if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, bytesRead, ErrTornRecord
		}
		return nil, bytesRead, err
	}

	// Reconstruct the complete record for checksum validation.
	crc := crc32.Update(0, crcTable, header[4:])
	crc = crc32.Update(crc, crcTable, body)
	if crc != storedCRC {
		return nil, bytesRead, ErrCorrupt
	}

	// Extract key and value.
	key := make([]byte, int(keySize))
	value := make([]byte, int(valueSize))

	copy(key, body[:keySize])
	copy(value, body[keySize:])

	return &Record{
		Timestamp: timestamp,
		Key:       body[:keySize:keySize], // cap limits append from overwriting the value
		Value:     body[keySize:],
		Tombstone: flags == FlagTombstone,
	}, bytesRead, nil
}