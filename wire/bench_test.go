package wire

import (
	"testing"

	"github.com/myProject666999/task-50021/internal/msgfixture"
)

// BenchmarkDecode12BFields measures the whole-buffer path with an average of
// 12 bytes per field (repeated field 1, wire type 2: tag+length+10 payload).
// The acceptance target is >= 900 MB/s single-threaded.
func BenchmarkDecode12BFields(b *testing.B) {
	const fields = 200000
	buf := msgfixture.TwelveByteFieldBlock(fields) // 2.4 MiB
	b.SetBytes(int64(len(buf)))
	var events uint64
	h := func(Field) { events++ }
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := Decode(buf, h); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(events)/float64(b.N), "events/iter")
}

// BenchmarkDecoderFeed4KiB measures the streaming Feed path with 4 KiB calls
// (the latency SLO is measured per call in cmd/protostream-slo).
func BenchmarkDecoderFeed4KiB(b *testing.B) {
	buf := msgfixture.TwelveByteFieldBlock(200000) // 2.4 MiB
	const chunk = 4096
	var events uint64
	d := NewDecoder(func(Field) { events++ })
	b.SetBytes(int64(len(buf)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for off := 0; off < len(buf); off += chunk {
			end := off + chunk
			if end > len(buf) {
				end = len(buf)
			}
			if err := d.Feed(buf[off:end]); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(events)/float64(b.N), "events/iter")
}

// BenchmarkDecoderOneByte measures the worst chunking rhythm: one byte per
// Feed call. The acceptance target is >= 15 MB/s.
func BenchmarkDecoderOneByte(b *testing.B) {
	buf := msgfixture.TwelveByteFieldBlock(1000) // 12 KiB, cycled
	var events uint64
	d := NewDecoder(func(Field) { events++ })
	b.SetBytes(1) // one byte per operation
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := i % len(buf)
		if err := d.Feed(buf[idx : idx+1]); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(events)/float64(b.N), "events/iter")
}

// BenchmarkEmptyFields measures 2048 consecutive zero-length fields per 4 KiB
// block (the 100M-fields SLO is enforced exactly in cmd/protostream-slo).
func BenchmarkEmptyFieldsBlock(b *testing.B) {
	block := msgfixture.EmptyFieldBlock(2048) // exactly 4096 bytes
	var events uint64
	d := NewDecoder(func(Field) { events++ })
	b.SetBytes(int64(len(block)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := d.Feed(block); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(events)/float64(b.N), "fields/iter")
}
