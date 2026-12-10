package wire

import (
	"reflect"
	"testing"

	"github.com/myProject666999/task-50021/internal/msgfixture"
)

// completeRecorder is a Handler that canonicalizes the stream into complete
// Records. Length-delimited values are committed only when their Last segment
// arrives: a value still in flight when Finish reports truncation is
// intentionally delivered as progressive segments by Decoder but is not a
// completed field, so it must not appear in the canonical field sequence
// compared against the one-shot Decode (which withholds the incomplete field).
type completeRecorder struct {
	records []Record
	pending Record
	has     bool
}

func (r *completeRecorder) Handle(f Field) {
	switch f.Wire {
	case WireLengthDelimited:
		if f.Flags&FlagDataFirst != 0 {
			r.pending = Record{Number: f.Number, Wire: f.Wire, Bytes: []byte{}}
			r.has = true
		}
		if r.has && len(f.Bytes) != 0 {
			r.pending.Bytes = append(r.pending.Bytes, f.Bytes...)
		}
		if f.Flags&FlagDataLast != 0 && r.has {
			r.records = append(r.records, r.pending)
			r.has = false
			r.pending = Record{}
		}
	default:
		r.records = append(r.records, Record{Number: f.Number, Wire: f.Wire, U64: f.U64, U32: f.U32})
	}
}

// FuzzDecodeStreamingParity checks the central invariant: for every byte
// sequence, the resumable Decoder fed with arbitrary chunk boundaries (plus
// Finish) must deliver the same canonical sequence of *completed* fields and
// the same terminal error (kind/offset/phase) as the one-shot Decode of the
// whole buffer.
func FuzzDecodeStreamingParity(f *testing.F) {
	f.Add([]byte{0x08, 0x01})
	f.Add([]byte{0x0A, 0x00})
	f.Add([]byte{0x08, 0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00})
	f.Add([]byte{0x0B, 0x08, 0x01, 0x0C})
	f.Add([]byte{0x0E})
	f.Add([]byte{0x0A, 0xFF, 0xFF, 0xFF, 0x7F, 0x01, 0x02})
	f.Add([]byte{0x80})
	f.Add([]byte{0x0A, 0x05, 0x01, 0x02})
	f.Add([]byte{0x02, 0x00, 0x30}) // fast-path field-number-0 regression
	sc := msgfixture.Scenario()
	f.Add(sc[:64])
	f.Add(sc)

	f.Fuzz(func(t *testing.T, data []byte) {
		// Reference: whole-buffer decode.
		var whole Collector
		wholeErr := Decode(data, whole.Handle)

		// Streaming with deterministic pseudo-random chunk boundaries.
		var stream completeRecorder
		d := NewDecoder(stream.Handle)
		first := byte(0)
		if len(data) > 0 {
			first = data[0]
		}
		x := uint64(len(data))*1000003 + uint64(first) | 1
		off := 0
		var streamErr error
		for off < len(data) {
			x ^= x << 13
			x ^= x >> 7
			x ^= x << 17
			size := int(x%64) + 1
			if off+size > len(data) {
				size = len(data) - off
			}
			if err := d.Feed(data[off : off+size]); err != nil {
				streamErr = err
				break
			}
			off += size
		}
		if streamErr == nil {
			streamErr = d.Finish()
		}

		we, wok := AsDecodeError(wholeErr)
		se, sok := AsDecodeError(streamErr)
		if wok != sok {
			t.Fatalf("error presence differs: whole=%v stream=%v", wholeErr, streamErr)
		}
		if wok {
			if we.Kind != se.Kind || we.Offset != se.Offset || we.Phase != se.Phase {
				t.Fatalf("error differs: whole=%+v stream=%+v\ndata=%x", we, se, data)
			}
		}
		if !reflect.DeepEqual(stream.records, whole.Records) {
			t.Fatalf("records differ for data=%x\nwhole=%+v\nstream=%+v", data, whole.Records, stream.records)
		}
	})
}
