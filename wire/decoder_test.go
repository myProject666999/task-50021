package wire

import (
	"math/rand"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"github.com/myProject666999/task-50021/internal/msgfixture"
)

// runChunked feeds data to a Decoder whose Collector is returned. split decides
// each chunk size; a nil split means fixed chunk size 1.
func runChunked(t *testing.T, data []byte, split func(off, remaining int) int) ([]Record, error) {
	t.Helper()
	var c Collector
	d := NewDecoder(c.Handle)
	off := 0
	for off < len(data) {
		size := 1
		if split != nil {
			size = split(off, len(data)-off)
		}
		if size <= 0 {
			size = 1
		}
		if size > len(data)-off {
			size = len(data) - off
		}
		if err := d.Feed(data[off : off+size]); err != nil {
			return c.Records, err
		}
		off += size
	}
	if err := d.Finish(); err != nil {
		return c.Records, err
	}
	return c.Records, nil
}

// buildRichMessage exercises every wire construct, including large length
// delimited values that cross 4096 segment boundaries and nested groups.
func buildRichMessage(seed int64) []byte {
	r := rand.New(rand.NewSource(seed))
	var b []byte

	// Scalar fields of every type, repeated with the same number.
	for i := 0; i < 40; i++ {
		num := uint32(1 + i%9)
		switch i % 4 {
		case 0:
			b = append(b, encTag(num, WireVarint)...)
			b = append(b, encVarint(uint64(r.Uint64()))...)
		case 1:
			b = append(b, encTag(num, WireFixed64)...)
			var v [8]byte
			r.Read(v[:])
			b = append(b, v[:]...)
		case 2:
			b = append(b, encTag(num, WireFixed32)...)
			var v [4]byte
			r.Read(v[:])
			b = append(b, v[:]...)
		case 3:
			n := []int{0, 1, 10, 4095, 4096, 4097, 8192}[r.Intn(7)]
			b = append(b, encTag(num, WireLengthDelimited)...)
			b = append(b, encVarint(uint64(n))...)
			payload := make([]byte, n)
			r.Read(payload)
			b = append(b, payload...)
		}
	}

	// Nested groups three levels deep with fields inside.
	b = append(b, 0x0B) // start group 1
	b = append(b, encTag(10, WireVarint)...)
	b = append(b, encVarint(42)...)
	b = append(b, 0x2B) // start group 5 (0x2B = (5<<3)|3)
	b = append(b, encTag(11, WireFixed32)...)
	b = append(b, 0x01, 0x02, 0x03, 0x04)
	b = append(b, 0x2C) // end group 5
	b = append(b, 0x0C) // end group 1

	// A redundant 10-byte varint tag/value pair.
	b = append(b, encTag(20, WireVarint)...)
	b = appendRedundantForTest(b, 7, 10)

	return b
}

// appendRedundantForTest mirrors msgfixture's redundant encoder for test use.
func appendRedundantForTest(buf []byte, v uint64, width int) []byte {
	for k := 0; k < width; k++ {
		c := byte((v >> (7 * k)) & 0x7f)
		if k < width-1 {
			c |= 0x80
		}
		buf = append(buf, c)
	}
	return buf
}

func TestStreamingParityAcrossChunkSizes(t *testing.T) {
	corpora := map[string][]byte{
		"scenario-8429": msgfixture.Scenario(),
		"rich-seed-1":   buildRichMessage(1),
		"rich-seed-2":   buildRichMessage(2),
		"rich-seed-99":  buildRichMessage(99),
		"empty":         nil,
		"one-byte":      []byte{0x08, 0x01},
		"empty-fields":  msgfixture.EmptyFieldBlock(5000),
	}

	for name, data := range corpora {
		t.Run(name, func(t *testing.T) {
			want, err := Collect(data)
			if err != nil {
				t.Fatalf("whole decode failed: %v", err)
			}
			// Every fixed chunk size from 1 to 64 plus the whole buffer.
			for chunk := 1; chunk <= 64; chunk++ {
				got, err := runChunked(t, data, func(off, _ int) int { return chunk })
				if err != nil {
					t.Fatalf("chunk=%d streaming error: %v", chunk, err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("chunk=%d records differ: want %d got %d", chunk, len(want), len(got))
				}
			}
			// Deterministic random boundaries.
			for seed := int64(1); seed <= 64; seed++ {
				r := rand.New(rand.NewSource(seed))
				got, err := runChunked(t, data, func(off, rem int) int {
					return 1 + r.Intn(64)
				})
				if err != nil {
					t.Fatalf("random seed=%d error: %v", seed, err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("random seed=%d records differ", seed)
				}
			}
		})
	}
}

func TestStreamingErrorPositionsMatchWhole(t *testing.T) {
	bad := [][]byte{
		{0x0E},
		{0x00},
		{0x08, 0x80},
		{0x0A, 0x80},
		{0x0A, 0x05, 0x01, 0x02},
		{0x0B, 0x14},
		{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02},
		{0x0A, 0x80, 0x80, 0x80, 0x80, 0x08}, // length 2GiB -> illegal at index 5
	}
	for idx, data := range bad {
		_, wholeErr := Collect(data)
		if wholeErr == nil {
			t.Fatalf("case %d: expected whole error", idx)
		}
		we := wholeErr.(*DecodeError)
		for _, chunk := range []int{1, 2, 7, 3, 4096} {
			_, serr := runChunked(t, data, func(off, _ int) int { return chunk })
			se, ok := AsDecodeError(serr)
			if !ok {
				t.Fatalf("case %d chunk %d: expected DecodeError, got %v", idx, chunk, serr)
			}
			if se.Kind != we.Kind || se.Offset != we.Offset || se.Phase != we.Phase {
				t.Fatalf("case %d chunk %d: stream=%+v whole=%+v", idx, chunk, se, we)
			}
		}
	}
}

func TestErrorDeliversPrefixThenTerminates(t *testing.T) {
	// A complete field before the bad byte must be delivered; after the error
	// the stream delivers nothing more and stays terminal.
	data := []byte{0x08, 0x01, 0x0E, 0x08, 0x02}
	var c Collector
	d := NewDecoder(c.Handle)
	err := d.Feed(data)
	assertDE(t, err, ErrInvalid, 2, PhaseTag)
	if len(c.Records) != 1 || c.Records[0].Number != 1 || c.Records[0].U64 != 1 {
		t.Fatalf("prefix records = %+v", c.Records)
	}
	again := d.Feed([]byte{0x08, 0x02})
	if again != err {
		t.Fatalf("subsequent Feed should return the same terminal error; got %v", again)
	}
	if ferr := d.Finish(); ferr != err {
		t.Fatalf("Finish after error should return same error; got %v", ferr)
	}
	if len(c.Records) != 1 {
		t.Fatalf("handler delivered after error: %+v", c.Records)
	}

	// Errors are per-stream: a second decoder on valid data is unaffected.
	var c2 Collector
	d2 := NewDecoder(c2.Handle)
	if err := d2.Feed([]byte{0x08, 0x01, 0x08, 0x02}); err != nil {
		t.Fatal(err)
	}
	if err := d2.Finish(); err != nil {
		t.Fatal(err)
	}
	if len(c2.Records) != 2 {
		t.Fatalf("isolated decoder records = %+v", c2.Records)
	}
}

type segRecord struct {
	num     uint32
	length  int
	first   bool
	last    bool
	payload []byte
}

func TestSegmenterCoalesces4096Blocks(t *testing.T) {
	payload := make([]byte, 10)
	for i := range payload {
		payload[i] = byte(i)
	}
	msg := append([]byte{0x0A, 0x0A}, payload...) // field 1, LD len 10

	var got []segRecord
	down := func(f Field) {
		got = append(got, segRecord{
			num: f.Number, length: len(f.Bytes),
			first:   f.Flags&FlagDataFirst != 0,
			last:    f.Flags&FlagDataLast != 0,
			payload: append([]byte(nil), f.Bytes...),
		})
	}
	seg := NewSegmenter(down, 4)
	d := NewDecoder(seg.Handle)
	for i := range msg { // 1-byte arrivals: Decoder emits 1-byte segments
		if err := d.Feed(msg[i : i+1]); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Finish(); err != nil {
		t.Fatal(err)
	}
	wantLens := []int{4, 4, 2}
	if len(got) != len(wantLens) {
		t.Fatalf("blocks = %d (%v), want %d", len(got), got, len(wantLens))
	}
	var reassembled []byte
	for i, g := range got {
		if g.length != wantLens[i] {
			t.Errorf("block %d len=%d want %d", i, g.length, wantLens[i])
		}
		reassembled = append(reassembled, g.payload...)
	}
	if !reflect.DeepEqual(reassembled, payload) {
		t.Fatalf("reassembled payload mismatch: %x", reassembled)
	}
	if !got[0].first || got[0].last {
		t.Errorf("block0 flags first=%v last=%v", got[0].first, got[0].last)
	}
	if got[1].first || got[1].last {
		t.Errorf("block1 flags first=%v last=%v", got[1].first, got[1].last)
	}
	if got[2].first || !got[2].last {
		t.Errorf("block2 flags first=%v last=%v", got[2].first, got[2].last)
	}

	// Value ending exactly on a block boundary: last full block gets Last.
	exact := make([]byte, 8)
	msgExact := append([]byte{0x0A, 0x08}, exact...)
	var got2 []segRecord
	seg2 := NewSegmenter(func(f Field) {
		got2 = append(got2, segRecord{length: len(f.Bytes), first: f.Flags&FlagDataFirst != 0, last: f.Flags&FlagDataLast != 0})
	}, 4)
	d2 := NewDecoder(seg2.Handle)
	if err := d2.Feed(msgExact); err != nil { // one big Feed
		t.Fatal(err)
	}
	if err := d2.Finish(); err != nil {
		t.Fatal(err)
	}
	if len(got2) != 2 || got2[0].length != 4 || !got2[0].first || got2[0].last ||
		got2[1].length != 4 || got2[1].first || !got2[1].last {
		t.Fatalf("boundary blocks wrong: %+v", got2)
	}

	// Empty LD through the segmenter stays one empty First|Last event.
	var got3 []segRecord
	seg3 := NewSegmenter(func(f Field) {
		got3 = append(got3, segRecord{length: len(f.Bytes), first: f.Flags&FlagDataFirst != 0, last: f.Flags&FlagDataLast != 0})
	}, 4096)
	d3 := NewDecoder(seg3.Handle)
	if err := d3.Feed([]byte{0x0A, 0x00}); err != nil {
		t.Fatal(err)
	}
	if err := d3.Finish(); err != nil {
		t.Fatal(err)
	}
	if len(got3) != 1 || got3[0].length != 0 || !got3[0].first || !got3[0].last {
		t.Fatalf("empty segment wrong: %+v", got3)
	}
}

func TestDecoderStateSize(t *testing.T) {
	sz := unsafe.Sizeof(Decoder{})
	t.Logf("unsafe.Sizeof(Decoder) = %d bytes (limit 512)", sz)
	if sz > 512 {
		t.Fatalf("Decoder state is %d bytes, exceeds 512", sz)
	}
}

// parkedStreams roots the 100k parked decoders the way a connection manager
// would (a long-lived collection), so the GC cannot collect them mid-measure.
var parkedStreams []*Decoder

func Test100kStreamsParkedMemory(t *testing.T) {
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	const n = 100000
	parkedStreams = make([]*Decoder, n)
	parkByte := []byte{0x80} // incomplete tag varint: parked mid-"编号"
	var noop Handler = func(Field) {}
	for i := 0; i < n; i++ {
		d := NewDecoder(noop)
		if err := d.Feed(parkByte); err != nil {
			t.Fatal(err)
		}
		parkedStreams[i] = d
	}
	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	delta := after.HeapAlloc - before.HeapAlloc
	structBytes := uint64(n) * uint64(unsafe.Sizeof(Decoder{}))
	t.Logf("RAW before.HeapAlloc=%d after.HeapAlloc=%d before.Sys=%d after.Sys=%d",
		before.HeapAlloc, after.HeapAlloc, before.HeapSys, after.HeapSys)
	t.Logf("sizeof(Decoder)=%d; raw structs=%.1f MiB; measured HeapAlloc delta=%.2f MiB (limit 64 MiB)",
		unsafe.Sizeof(Decoder{}), float64(structBytes)/1048576, float64(delta)/1048576)
	if delta > 64<<20 {
		t.Fatalf("100k parked streams added %d heap bytes (%.1f MiB), limit 64 MiB", delta, float64(delta)/1048576)
	}
	if len(parkedStreams) != n || parkedStreams[n-1] == nil { // keep alive
		t.Fatal("parked streams slice changed")
	}
	parkedStreams = nil // release after the assertion
}

func TestConcurrentStreamsAreIndependent(t *testing.T) {
	msg := msgfixture.Scenario()
	want, err := Collect(msg)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(seed)*7919 + 1))
			var c Collector
			d := NewDecoder(c.Handle)
			off := 0
			for off < len(msg) {
				size := 1 + r.Intn(40)
				if off+size > len(msg) {
					size = len(msg) - off
				}
				if err := d.Feed(msg[off : off+size]); err != nil {
					t.Errorf("goroutine %d feed: %v", seed, err)
					return
				}
				off += size
			}
			if err := d.Finish(); err != nil {
				t.Errorf("goroutine %d finish: %v", seed, err)
				return
			}
			if !reflect.DeepEqual(c.Records, want) {
				t.Errorf("goroutine %d records differ", seed)
			}
		}(g)
	}
	wg.Wait()
}

func TestProgressReporting(t *testing.T) {
	d := NewDecoder(func(Field) {})
	valid := []byte{0x0A, 0x10} // field 1, length-delimited, declared length 16
	if err := d.Feed(valid); err != nil {
		t.Fatal(err)
	}
	if decl, recv := d.Progress(); decl != 16 || recv != 0 {
		t.Fatalf("progress after header = (%d,%d), want (16,0)", decl, recv)
	}
	if err := d.Feed(make([]byte, 7)); err != nil {
		t.Fatal(err)
	}
	if decl, recv := d.Progress(); decl != 16 || recv != 7 {
		t.Fatalf("progress after 7 bytes = (%d,%d), want (16,7)", decl, recv)
	}
}
