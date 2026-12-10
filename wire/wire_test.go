package wire

import (
	"bytes"
	"math"
	"reflect"
	"testing"
)

// ---- local encoders for building wire fixtures in tests ----

func encVarint(v uint64) []byte {
	var b []byte
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

func encTag(num uint32, wt WireType) []byte {
	return encVarint(uint64(num)<<3 | uint64(wt))
}

func assertDE(t *testing.T, err error, kind ErrorKind, off uint64, phase Phase) *DecodeError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected DecodeError(kind=%v off=%d phase=%v), got nil", kind, off, phase)
	}
	de, ok := AsDecodeError(err)
	if !ok {
		t.Fatalf("expected *DecodeError, got %T: %v", err, err)
	}
	if de.Kind != kind {
		t.Errorf("Kind = %v, want %v (err=%v)", de.Kind, kind, err)
	}
	if de.Offset != off {
		t.Errorf("Offset = %d, want %d (err=%v)", de.Offset, off, err)
	}
	if de.Phase != phase {
		t.Errorf("Phase = %v, want %v (err=%v)", de.Phase, phase, err)
	}
	return de
}

// streamErr feeds data through a fresh Decoder in fixed chunks and finishes.
func streamErr(t *testing.T, data []byte, chunk int) error {
	t.Helper()
	d := NewDecoder(func(Field) {})
	for off := 0; off < len(data); off += chunk {
		end := off + chunk
		if end > len(data) {
			end = len(data)
		}
		if err := d.Feed(data[off:end]); err != nil {
			return err
		}
	}
	return d.Finish()
}

func TestReadVarintVectors(t *testing.T) {
	tenMax := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}
	redundant10 := []byte{0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00}
	cases := []struct {
		name      string
		data      []byte
		wantValue uint64
		wantNext  int
		wantBad   int
		wantEOF   bool
	}{
		{"zero", []byte{0x00}, 0, 1, -1, false},
		{"one", []byte{0x01}, 1, 1, -1, false},
		{"max-7bit", []byte{0x7f}, 127, 1, -1, false},
		{"128", []byte{0x80, 0x01}, 128, 2, -1, false},
		{"max-uint64-10bytes", tenMax, math.MaxUint64, 10, -1, false},
		{"redundant-zero-tail-10", redundant10, 1, 10, -1, false},
		{"redundant-zero-tail-9", []byte{0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00}, 1, 9, -1, false},
		{"redundant-max64", append(append([]byte{}, tenMax[:9]...), 0x01), math.MaxUint64, 10, -1, false},
		{"overflow-10th-payload", []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}, 0, 10, 9, false},
		{"continuation-on-10th", []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x80}, 0, 10, 9, false},
		{"eleven-bytes-never-read", []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00}, 0, 10, 9, false},
		{"eof-mid-varint", []byte{0x80}, 0, 1, -1, true},
		{"eof-after-nine", []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, 0, 9, -1, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := readVarint(tc.data, 0)
			if got.next != tc.wantNext || got.badAt != tc.wantBad || got.eof != tc.wantEOF {
				t.Fatalf("readVarint = %+v, want next=%d badAt=%d eof=%v", got, tc.wantNext, tc.wantBad, tc.wantEOF)
			}
			if tc.wantBad < 0 && !tc.wantEOF && got.value != tc.wantValue {
				t.Fatalf("value = %d, want %d", got.value, tc.wantValue)
			}
		})
	}
}

func TestFieldNumberBoundaries(t *testing.T) {
	// Legal boundaries with several wire types.
	legal := [][]byte{
		append(encTag(1, WireVarint), 0x00),
		append(encTag(MaxFieldNumber, WireVarint), 0x00),
		append(encTag(MaxFieldNumber, WireFixed32), 1, 2, 3, 4),
		append(encTag(MaxFieldNumber, WireFixed64), 1, 2, 3, 4, 5, 6, 7, 8),
		append(encTag(MaxFieldNumber, WireLengthDelimited), 0x00),
	}
	for i, data := range legal {
		if _, err := Collect(data); err != nil {
			t.Errorf("legal case %d failed: %v\nbytes=%x", i, err, data)
		}
		// Same bytes through the 1-byte streaming path must agree.
		if err := streamErr(t, data, 1); err != nil {
			t.Errorf("legal case %d streaming failed: %v", i, err)
		}
	}

	// Field number 0 is illegal at the tag's last (only) byte.
	_, err := Collect([]byte{0x00})
	assertDE(t, err, ErrInvalid, 0, PhaseTag)
	if serr := streamErr(t, []byte{0x00}, 1); serr != nil {
		assertDE(t, serr, ErrInvalid, 0, PhaseTag)
	}

	// Field number 2^29 is one past the max; its 5-byte tag ends at index 4.
	tooBigTag := encVarint(uint64(MaxFieldNumber+1) << 3) // 1<<32 -> 80 80 80 80 10
	if len(tooBigTag) != 5 || tooBigTag[4] != 0x10 {
		t.Fatalf("unexpected tag encoding: %x", tooBigTag)
	}
	_, err = Collect(tooBigTag)
	assertDE(t, err, ErrInvalid, 4, PhaseTag)
	for _, chunk := range []int{1, 2, 3, 7, 4096} {
		assertDE(t, streamErr(t, tooBigTag, chunk), ErrInvalid, 4, PhaseTag)
	}
}

func TestIllegalWireTypes(t *testing.T) {
	cases := []struct {
		name string
		data []byte
		off  uint64
	}{
		{"wt6-single", []byte{0x0E}, 0},              // (1<<3)|6
		{"wt7-single", []byte{0x0F}, 0},              // (1<<3)|7
		{"wt6-multibyte-tag", []byte{0x86, 0x01}, 1}, // field 16, wt6
		{"wt7-after-valid-field", []byte{0x08, 0x01, 0x0F}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Collect(tc.data)
			assertDE(t, err, ErrInvalid, tc.off, PhaseTag)
			for _, chunk := range []int{1, 7, len(tc.data)} {
				assertDE(t, streamErr(t, tc.data, chunk), ErrInvalid, tc.off, PhaseTag)
			}
		})
	}
}

func TestTruncationTable(t *testing.T) {
	cases := []struct {
		name  string
		data  []byte
		clean bool
		off   uint64
		phase Phase
	}{
		{"empty stream is clean", nil, true, 0, 0},
		{"tag varint partial", []byte{0x80}, false, 1, PhaseTag},
		{"length varint partial", []byte{0x0A, 0x80}, false, 2, PhaseLength},
		{"value varint missing", []byte{0x08}, false, 1, PhaseValue},
		{"value varint partial", []byte{0x08, 0x80}, false, 2, PhaseValue},
		{"fixed64 short", []byte{0x09, 0x01, 0x02}, false, 3, PhaseValue},
		{"fixed32 short", []byte{0x0D, 0x01, 0x02, 0x03}, false, 4, PhaseValue},
		{"length-delimited payload short", []byte{0x0A, 0x05, 0x01, 0x02}, false, 4, PhaseValue},
		{"huge declared length few bytes", []byte{0x0A, 0xFF, 0xFF, 0xFF, 0x07, 0x01, 0x02}, false, 7, PhaseValue},
		{"unclosed group", []byte{0x0B}, false, 1, PhaseValue},
		{"complete scalar is clean", []byte{0x08, 0x01}, true, 0, 0},
		{"complete empty ld is clean", []byte{0x0A, 0x00}, true, 0, 0},
		{"complete nested group is clean", []byte{0x0B, 0x08, 0x01, 0x0C}, true, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.clean {
				if _, err := Collect(tc.data); err != nil {
					t.Errorf("Decode: expected clean, got %v", err)
				}
				if err := streamErr(t, tc.data, 1); err != nil {
					t.Errorf("stream bytewise: expected clean, got %v", err)
				}
				if err := streamErr(t, tc.data, 7); err != nil {
					t.Errorf("stream chunk7: expected clean, got %v", err)
				}
				return
			}
			_, err := Collect(tc.data)
			assertDE(t, err, ErrTruncated, tc.off, tc.phase)
			for _, chunk := range []int{1, 2, 3, 7, 4096} {
				serr := streamErr(t, tc.data, chunk)
				assertDE(t, serr, ErrTruncated, tc.off, tc.phase)
			}
		})
	}
}

func TestLengthPrefixLimits(t *testing.T) {
	// Exactly 2GiB-1 = 0x7FFFFFFF encodes as FF FF FF 07 (4 length bytes).
	// Syntactically valid; with no payload it truncates in the value phase and
	// must not allocate the declared size.
	maxLenHeader := []byte{0x0A, 0xFF, 0xFF, 0xFF, 0x07}
	_, err := Collect(maxLenHeader)
	assertDE(t, err, ErrTruncated, 5, PhaseValue)
	assertDE(t, streamErr(t, maxLenHeader, 1), ErrTruncated, 5, PhaseValue)

	// 2GiB = 0x80000000 encodes as 80 80 80 80 08 (5 length bytes); one over
	// the limit is illegal at the last length byte (absolute index 5).
	overLen := []byte{0x0A, 0x80, 0x80, 0x80, 0x80, 0x08}
	_, err = Collect(overLen)
	assertDE(t, err, ErrInvalid, 5, PhaseLength)
	assertDE(t, streamErr(t, overLen, 1), ErrInvalid, 5, PhaseLength)

	// Redundant 10-byte length encoding of zero is accepted as an empty field.
	redundantZeroLen := []byte{0x0A, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00}
	recs, err := Collect(redundantZeroLen)
	if err != nil {
		t.Fatalf("redundant zero length: %v", err)
	}
	if len(recs) != 1 || recs[0].Number != 1 || recs[0].Wire != WireLengthDelimited || len(recs[0].Bytes) != 0 {
		t.Fatalf("unexpected records: %+v", recs)
	}
}

func TestGroupsNestingAndMismatch(t *testing.T) {
	// 64 nested groups all number 1, properly closed: accepted.
	var deep bytes.Buffer
	for i := 0; i < MaxGroupDepth; i++ {
		deep.WriteByte(0x0B) // start group field 1
	}
	for i := 0; i < MaxGroupDepth; i++ {
		deep.WriteByte(0x0C) // end group field 1
	}
	recs, err := Collect(deep.Bytes())
	if err != nil {
		t.Fatalf("64-level group: %v", err)
	}
	if len(recs) != 2*MaxGroupDepth {
		t.Fatalf("markers = %d, want %d", len(recs), 2*MaxGroupDepth)
	}
	if err := streamErr(t, deep.Bytes(), 1); err != nil {
		t.Fatalf("64-level group bytewise stream: %v", err)
	}

	// Opening the 65th level fails at that start tag (byte index 64).
	var tooDeep bytes.Buffer
	for i := 0; i < MaxGroupDepth+1; i++ {
		tooDeep.WriteByte(0x0B)
	}
	assertDE(t, streamErr(t, tooDeep.Bytes(), 1), ErrInvalid, uint64(MaxGroupDepth), PhaseTag)
	_, err = Collect(tooDeep.Bytes())
	assertDE(t, err, ErrInvalid, uint64(MaxGroupDepth), PhaseTag)

	// End without start.
	assertDE(t, streamErr(t, []byte{0x0C}, 1), ErrInvalid, 0, PhaseTag)
	// Start f1 then end f2 (0x14 = (2<<3)|4): mismatch at byte 1.
	mismatch := []byte{0x0B, 0x14}
	assertDE(t, streamErr(t, mismatch, 1), ErrInvalid, 1, PhaseTag)
	_, err = Collect(mismatch)
	assertDE(t, err, ErrInvalid, 1, PhaseTag)
	// Mismatch deep inside a group stack.
	deepMismatch := []byte{0x0B, 0x0B, 0x14} // open f1, open f1, end f2
	assertDE(t, streamErr(t, deepMismatch, 7), ErrInvalid, 2, PhaseTag)
}

func TestRepeatedFieldsKeptInOrder(t *testing.T) {
	data := []byte{
		0x08, 0x01, // field 1 varint = 1
		0x08, 0x02, // field 1 varint = 2 (repeat, must not merge)
		0x12, 0x01, 0xAA, // field 2 bytes = 0xAA (invalid UTF-8 kept raw)
		0x12, 0x00, // field 2 empty
		0x08, 0x03, // field 1 again
	}
	want := []Record{
		{Number: 1, Wire: WireVarint, U64: 1},
		{Number: 1, Wire: WireVarint, U64: 2},
		{Number: 2, Wire: WireLengthDelimited, Bytes: []byte{0xAA}},
		{Number: 2, Wire: WireLengthDelimited, Bytes: []byte{}},
		{Number: 1, Wire: WireVarint, U64: 3},
	}
	got, err := Collect(data)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("whole records mismatch:\n got=%+v\nwant=%+v", got, want)
	}
	// Bytewise streaming reassembles the same sequence.
	var c Collector
	d := NewDecoder(c.Handle)
	for i := range data {
		if err := d.Feed(data[i : i+1]); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Finish(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(c.Records, want) {
		t.Fatalf("stream records mismatch:\n got=%+v\nwant=%+v", c.Records, want)
	}
}

func TestRawBytesNotUTF8Checked(t *testing.T) {
	raw := []byte{0xFF, 0xFE, 0x00, 0x80, 0xC3, 0x28}
	data := append(encTag(7, WireLengthDelimited), encVarint(uint64(len(raw)))...)
	data = append(data, raw...)
	recs, err := Collect(data)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(recs[0].Bytes, raw) {
		t.Fatalf("raw bytes altered: %x", recs[0].Bytes)
	}
}

// TestFastPathFieldNumberValidation guards the fused empty-LD fast path: a
// one-byte tag with wire type 2 and field number 0 (byte 0x02) must be rejected
// at byte 0 instead of being emitted as an empty field. Found by fuzzing.
func TestFastPathFieldNumberValidation(t *testing.T) {
	bad := [][]byte{
		{0x02},             // tag key 2 -> num 0, wire 2
		{0x02, 0x00},       // looks like the fused empty pattern but num is 0
		{0x02, 0x00, 0x30}, // fuzz-found divergence input
	}
	for _, data := range bad {
		_, err := Collect(data)
		assertDE(t, err, ErrInvalid, 0, PhaseTag)
		for _, chunk := range []int{1, 2, 3, 7, 4096} {
			_, serr := runChunked(t, data, func(off, _ int) int { return chunk })
			assertDE(t, serr, ErrInvalid, 0, PhaseTag)
		}
	}

	// The fused fast path must still accept valid single-byte-tag empty fields.
	for _, tb := range []byte{0x0A, 0x12, 0x1A, 0x7A} { // numbers 1,2,3,15 wt2
		data := []byte{tb, 0x00}
		wantNum := uint32(tb >> 3)
		recs, err := Collect(data)
		if err != nil || len(recs) != 1 || recs[0].Number != wantNum || recs[0].Wire != WireLengthDelimited {
			t.Fatalf("tb=%#x whole: recs=%+v err=%v", tb, recs, err)
		}
		got, err := runChunked(t, data, func(off, _ int) int { return 1 })
		if err != nil || len(got) != 1 || got[0].Number != wantNum {
			t.Fatalf("tb=%#x bytewise: got=%+v err=%v", tb, got, err)
		}
	}
}

// TestSameCallDelivery asserts the field is delivered by the Feed call that
// carries its final byte (0-based call index).
func TestSameCallDelivery(t *testing.T) {
	msg := []byte{0x08, 0x01} // field 1 varint = 1; last byte at call index 1
	var calls []int
	currentCall := -1
	d := NewDecoder(func(f Field) {
		calls = append(calls, currentCall)
	})
	for i := range msg {
		currentCall = i
		if err := d.Feed(msg[i : i+1]); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Finish(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(calls, []int{1}) {
		t.Fatalf("field delivered during calls %v, want [1]", calls)
	}
}
