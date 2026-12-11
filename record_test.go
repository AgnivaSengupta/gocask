package gocask

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"testing/iotest"
)

func mustEncode(t testing.TB, r *Record) []byte {
	t.Helper()
	b, err := r.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	return b
}

func sameRecord(a, b *Record) bool {
	return a.Timestamp == b.Timestamp && a.Tombstone == b.Tombstone &&
		bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value)
}

func TestRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		rec  Record
	}{
		{"normal", Record{Timestamp: 42, Key: []byte("hello"), Value: []byte("world")}},
		{"empty value is valid", Record{Timestamp: 1, Key: []byte("k"), Value: []byte{}}},
		{"tombstone", Record{Timestamp: 7, Tombstone: true, Key: []byte("gone")}},
		{"binary bytes", Record{Timestamp: 5, Key: []byte{0, 1, 255}, Value: []byte{255, 0, 0}}},
		// Catches reading the timestamp with Uint32 instead of Uint64.
		{"timestamp above 32 bits", Record{Timestamp: 1 << 60, Key: []byte("k"), Value: []byte("v")}},
		{"1 MiB value", Record{Timestamp: 3, Key: []byte("big"), Value: bytes.Repeat([]byte("x"), 1<<20)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc := mustEncode(t, &tc.rec)
			if want := HeaderSize + len(tc.rec.Key) + len(tc.rec.Value); len(enc) != want {
				t.Fatalf("encoded %d bytes, want %d", len(enc), want)
			}
			got, n, err := Decode(bytes.NewReader(enc))
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if n != int64(len(enc)) {
				t.Errorf("consumed %d bytes, want %d", n, len(enc))
			}
			if !sameRecord(got, &tc.rec) {
				t.Errorf("mismatch:\n got %+v\nwant %+v", got, &tc.rec)
			}
		})
	}
}

func TestEncodeValidation(t *testing.T) {
	var nilRec *Record
	if _, err := nilRec.Encode(); !errors.Is(err, ErrNilRecord) {
		t.Errorf("nil record: got %v", err)
	}
	if _, err := (&Record{}).Encode(); !errors.Is(err, ErrInvalidKey) {
		t.Errorf("empty key: got %v", err)
	}
	if _, err := (&Record{Key: make([]byte, MaxKeySize+1)}).Encode(); !errors.Is(err, ErrRecordTooLarge) {
		t.Errorf("huge key: got %v", err)
	}
	if _, err := (&Record{Key: []byte("k"), Value: make([]byte, MaxValueSize+1)}).Encode(); !errors.Is(err, ErrRecordTooLarge) {
		t.Errorf("huge value: got %v", err)
	}
	if _, err := (&Record{Key: []byte("k"), Value: []byte("v"), Tombstone: true}).Encode(); err == nil {
		t.Error("tombstone with a value should be rejected")
	}
}

// Records back to back, as in a real file. Summing n yields each record's offset.
func TestDecodeSequence(t *testing.T) {
	recs := []Record{
		{Timestamp: 1, Key: []byte("a"), Value: []byte("1")},
		{Timestamp: 2, Key: []byte("bb"), Value: []byte("22")},
		{Timestamp: 3, Tombstone: true, Key: []byte("a")},
	}
	var file []byte
	var starts []int64
	for i := range recs {
		starts = append(starts, int64(len(file)))
		file = append(file, mustEncode(t, &recs[i])...)
	}

	rd := bytes.NewReader(file)
	var off int64
	for i := range recs {
		if off != starts[i] {
			t.Fatalf("record %d starts at %d, want %d", i, off, starts[i])
		}
		got, n, err := Decode(rd)
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		if !sameRecord(got, &recs[i]) {
			t.Fatalf("record %d mismatch: %+v", i, got)
		}
		off += n
	}
	if _, n, err := Decode(rd); err != io.EOF || n != 0 {
		t.Fatalf("after last record: n=%d err=%v, want 0, io.EOF", n, err)
	}
}

// A crash can stop the write at any byte. Every proper, non-empty prefix of a
// record must be reported as torn, with n equal to the bytes actually present.
func TestDecodeTornAtEveryOffset(t *testing.T) {
	enc := mustEncode(t, &Record{Timestamp: 9, Key: []byte("key"), Value: []byte("some value")})

	for cut := 1; cut < len(enc); cut++ {
		_, n, err := Decode(bytes.NewReader(enc[:cut]))
		if !errors.Is(err, ErrTornRecord) {
			t.Errorf("cut %d/%d: got %v, want ErrTornRecord", cut, len(enc), err)
		}
		if n != int64(cut) {
			t.Errorf("cut %d/%d: n=%d, want %d", cut, len(enc), n, cut)
		}
	}
	if _, _, err := Decode(bytes.NewReader(nil)); err != io.EOF {
		t.Errorf("empty input: got %v, want io.EOF", err)
	}
}

// Flip every bit of a valid record, one at a time. None may decode as valid.
func TestDecodeDetectsEveryBitFlip(t *testing.T) {
	enc := mustEncode(t, &Record{Timestamp: 9, Key: []byte("key"), Value: []byte("some value")})

	for i := range enc {
		for bit := 0; bit < 8; bit++ {
			mut := bytes.Clone(enc)
			mut[i] ^= 1 << bit

			rec, _, err := Decode(bytes.NewReader(mut))
			if err == nil {
				t.Fatalf("byte %d bit %d: decoded OK as %+v", i, bit, rec)
			}
			// A grown size field reads past the end (torn); anything else is corrupt.
			if !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrTornRecord) {
				t.Fatalf("byte %d bit %d: unexpected error %v", i, bit, err)
			}
		}
	}
}

func TestDecodeRejectsBadHeaders(t *testing.T) {
	base := mustEncode(t, &Record{Timestamp: 1, Key: []byte("k"), Value: []byte("v")})

	t.Run("huge valueSize", func(t *testing.T) {
		b := bytes.Clone(base)
		b[17], b[18], b[19], b[20] = 0xff, 0xff, 0xff, 0xff
		if _, _, err := Decode(bytes.NewReader(b)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})
	t.Run("zero keySize", func(t *testing.T) {
		b := bytes.Clone(base)
		b[13], b[14], b[15], b[16] = 0, 0, 0, 0
		if _, _, err := Decode(bytes.NewReader(b)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})
	t.Run("unknown flag", func(t *testing.T) {
		b := bytes.Clone(base)
		b[12] = 0x80
		if _, _, err := Decode(bytes.NewReader(b)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got %v, want ErrCorrupt", err)
		}
	})
}

// A genuine I/O error must not be mistaken for a torn tail, or recovery
// could truncate good data after a transient disk failure.
func TestDecodePropagatesIOErrors(t *testing.T) {
	boom := errors.New("boom")

	_, _, err := Decode(iotest.ErrReader(boom))
	if !errors.Is(err, boom) || errors.Is(err, ErrTornRecord) {
		t.Errorf("header read: got %v, want boom", err)
	}

	enc := mustEncode(t, &Record{Timestamp: 1, Key: []byte("k"), Value: []byte("v")})
	rd := io.MultiReader(bytes.NewReader(enc[:HeaderSize]), iotest.ErrReader(boom))
	_, _, err = Decode(rd)
	if !errors.Is(err, boom) || errors.Is(err, ErrTornRecord) {
		t.Errorf("body read: got %v, want boom", err)
	}
}

// Decoded Key must not alias Value's memory: appending to Key must not corrupt Value.
func TestKeyAppendDoesNotClobberValue(t *testing.T) {
	enc := mustEncode(t, &Record{Timestamp: 1, Key: []byte("key"), Value: []byte("value")})
	rec, _, err := Decode(bytes.NewReader(enc))
	if err != nil {
		t.Fatal(err)
	}
	_ = append(rec.Key, 'X', 'Y', 'Z')
	if string(rec.Value) != "value" {
		t.Fatalf("value was clobbered: %q", rec.Value)
	}
}

func FuzzDecode(f *testing.F) {
	seed, _ := (&Record{Timestamp: 1, Key: []byte("k"), Value: []byte("v")}).Encode()
	f.Add(seed)
	f.Add([]byte{})
	f.Add(bytes.Repeat([]byte{0xff}, 64))

	f.Fuzz(func(t *testing.T, data []byte) {
		rec, n, err := Decode(bytes.NewReader(data))
		if err != nil {
			return // any error is fine; the rule is: never panic
		}
		again, err := rec.Encode()
		if err != nil {
			t.Fatalf("decoded record fails to re-encode: %v", err)
		}
		if !bytes.Equal(again, data[:n]) {
			t.Fatalf("re-encode differs from input")
		}
	})
}