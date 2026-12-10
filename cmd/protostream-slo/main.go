// Command protostream-slo runs the quantitative acceptance checks from the task
// specification against the wire package on this machine and prints a PASS/FAIL
// report. It is intended as executable evidence for the performance and
// memory contracts; the correctness contracts are covered by `go test`.
//
// Run (with the module's Go toolchain):
//
//	go run ./cmd/protostream-slo
//
// Exit code is 0 only when every hard threshold is met.
package main

import (
	"fmt"
	"math"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"time"
	"unsafe"

	"github.com/myProject666999/task-50021/internal/msgfixture"
	"github.com/myProject666999/task-50021/wire"
)

type report struct {
	name string
	ok   bool
	got  string
	want string
}

var reports []report

func check(name string, ok bool, got, want string) {
	reports = append(reports, report{name, ok, got, want})
	mark := "PASS"
	if !ok {
		mark = "FAIL"
	}
	fmt.Printf("[%s] %-42s 实测: %-28s 要求: %s\n", mark, name, got, want)
}

func appendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

type counter struct{ n uint64 }

func (c *counter) handle(wire.Field) { c.n++ }

// slowStreams roots 100k parked decoders like a real connection table.
var slowStreams []*wire.Decoder

// hugeStream/hugePayload root the single huge-declared-length stream so the
// forced GCs below cannot collect the objects whose footprint we measure.
var hugeStream *wire.Decoder
var hugePayload []byte

var noopHandler = wire.Handler(func(wire.Field) {})

func feedAll(d *wire.Decoder, buf []byte, chunk int) {
	for off := 0; off < len(buf); off += chunk {
		end := off + chunk
		if end > len(buf) {
			end = len(buf)
		}
		if err := d.Feed(buf[off:end]); err != nil {
			panic(err)
		}
	}
}

func main() {
	fmt.Printf("protostream SLO check  go=%s GOMAXPROCS=%d  time=%s\n\n",
		runtime.Version(), runtime.GOMAXPROCS(0), time.Now().Format("2006-01-02 15:04:05"))
	debug.SetGCPercent(100)

	// ---- 1. Whole-block throughput, avg 12 bytes/field: >= 900 MB/s ----
	wholeMBps := benchWholeThroughput()
	check("整块吞吐(均12B/字段)", wholeMBps >= 900,
		fmt.Sprintf("%.0f MB/s (best of 5)", wholeMBps), ">= 900 MB/s")

	// ---- 2. One byte per Feed: >= 15 MB/s ----
	oneMBps := benchOneByteThroughput()
	check("1字节/次 流式吞吐", oneMBps >= 15,
		fmt.Sprintf("%.1f MB/s", oneMBps), ">= 15 MB/s")

	// ---- 3. Feed calls carrying <=4KiB: mean <=6us, p99.9 <=20us ----
	mean, p50, p99, p999, maxD := benchFeedLatency()
	check("4KiB调用平均耗时", mean <= 6*time.Microsecond,
		fmt.Sprintf("%.2f us", float64(mean)/1e3), "<= 6 us")
	check("4KiB调用 p99.9 尾延迟", p999 <= 20*time.Microsecond,
		fmt.Sprintf("p50=%.2f p99=%.2f p99.9=%.2f max=%.2f us",
			float64(p50)/1e3, float64(p99)/1e3, float64(p999)/1e3, float64(maxD)/1e3),
		"p99.9 <= 20 us")

	// ---- 4. Per-stream state <= 512 bytes ----
	sz := unsafe.Sizeof(wire.Decoder{})
	check("单路 Decoder 状态大小", sz <= 512,
		fmt.Sprintf("%d B", sz), "<= 512 B")

	// ---- 5. 100k streams parked mid-field: total <= 64 MiB ----
	memDelta := bench100kMemory()
	check("10万路停在字段中间总内存", memDelta <= 64<<20,
		fmt.Sprintf("HeapAlloc 增量 %.2f MiB (裸结构 %.1f MiB)",
			float64(memDelta)/1048576, float64(100000*sz)/1048576), "<= 64 MiB")

	// ---- 6. Huge declared length, only 100 bytes arrived: extra <= 4KiB+100 ----
	hugeDelta, decl, recv := benchHugeDeclared()
	check("声明2GiB-1仅到100B的额外内存", hugeDelta <= 4096+100,
		fmt.Sprintf("累计分配增量 %d B (decl=%d received=%d)", hugeDelta, decl, recv),
		"<= 4196 B")

	// ---- 7. 4096-byte segment availability latency < 1ms ----
	segMax, gotBlock := benchSegmentLatency()
	check("前4096字节段在1ms内可取(整块)", gotBlock && segMax < time.Millisecond,
		fmt.Sprintf("最大Feed %.2f us, 收到4096块=%v", float64(segMax)/1e3, gotBlock), "< 1 ms 且产出4096段")

	// ---- 8. Coalesced 4096 segments under 1-byte arrivals ----
	oneByteMax, firstBlock := benchSegmentOneByte()
	check("1字节节奏下4096定长段", firstBlock == 4096 && oneByteMax < time.Millisecond,
		fmt.Sprintf("Segmenter首块=%dB, 末次Feed最大 %.2f us", firstBlock, float64(oneByteMax)/1e3),
		"首块=4096B 且 <1ms")

	// ---- 9. 100M consecutive zero-length empty fields <= 3 s ----
	emptyOK, emptyElapsed, emptyCount, emptyRate := bench100MEmpty()
	check("1亿个空字段连续解码", emptyOK,
		fmt.Sprintf("%.3fs, 计数=%d, %.1f M字段/s", emptyElapsed.Seconds(), emptyCount, emptyRate/1e6),
		"<= 3.000 s 且恰好 100,000,000 字段")

	// ---- 10. 100k slow holders resident: fast-stream throughput unaffected ----
	fastWithHolders := benchWholeThroughput()
	ratio := fastWithHolders / wholeMBps
	check("慢连接常驻不影响快连接吞吐", ratio >= 0.9,
		fmt.Sprintf("有10万常驻 %.0f MB/s / 基线 %.0f MB/s = %.0f%%",
			fastWithHolders, wholeMBps, ratio*100), ">= 90% 基线")

	fmt.Println()
	failed := 0
	for _, r := range reports {
		if !r.ok {
			failed++
		}
	}
	if failed == 0 {
		fmt.Printf("ALL %d SLO CHECKS PASSED\n", len(reports))
		os.Exit(0)
	}
	fmt.Printf("%d/%d CHECKS FAILED\n", failed, len(reports))
	os.Exit(1)
}

func benchWholeThroughput() float64 {
	buf := msgfixture.TwelveByteFieldBlock(1_000_000) // 12 MiB, avg 12 B/field
	var c counter
	h := c.handle
	if err := wire.Decode(buf, h); err != nil { // warmup / correctness
		panic(err)
	}
	best := 0.0
	for rep := 0; rep < 5; rep++ {
		t0 := time.Now()
		if err := wire.Decode(buf, h); err != nil {
			panic(err)
		}
		d := time.Since(t0)
		if mbps := float64(len(buf)) / d.Seconds() / 1e6; mbps > best {
			best = mbps
		}
	}
	return best
}

func benchOneByteThroughput() float64 {
	buf := msgfixture.TwelveByteFieldBlock(200_000) // 2.4 MiB
	var c counter
	d := wire.NewDecoder(c.handle)
	t0 := time.Now()
	for i := 0; i < len(buf); i++ {
		if err := d.Feed(buf[i : i+1]); err != nil {
			panic(err)
		}
	}
	if err := d.Finish(); err != nil {
		panic(err)
	}
	return float64(len(buf)) / time.Since(t0).Seconds() / 1e6
}

func benchFeedLatency() (mean, p50, p99, p999, maxD time.Duration) {
	buf := msgfixture.TwelveByteFieldBlock(400_000) // 4.8 MiB
	const chunk = 4096
	var c counter
	d := wire.NewDecoder(c.handle)
	feedAll(d, buf, chunk) // warmup pass
	var durs []time.Duration
	for pass := 0; pass < 8; pass++ {
		for off := 0; off < len(buf); off += chunk {
			end := off + chunk
			if end > len(buf) {
				end = len(buf)
			}
			t0 := time.Now()
			if err := d.Feed(buf[off:end]); err != nil {
				panic(err)
			}
			durs = append(durs, time.Since(t0))
		}
	}
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	var sum time.Duration
	for _, x := range durs {
		sum += x
	}
	n := len(durs)
	mean = sum / time.Duration(n)
	p50 = durs[int(0.5*float64(n))]
	p99 = durs[min(n-1, int(math.Ceil(0.99*float64(n)))-1)]
	p999 = durs[min(n-1, int(math.Ceil(0.999*float64(n)))-1)]
	maxD = durs[n-1]
	return
}

func bench100kMemory() uint64 {
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	const n = 100000
	slowStreams = make([]*wire.Decoder, n)
	park := []byte{0x80}
	noop := wire.Handler(func(wire.Field) {})
	for i := 0; i < n; i++ {
		d := wire.NewDecoder(noop)
		if err := d.Feed(park); err != nil {
			panic(err)
		}
		slowStreams[i] = d
	}
	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	return after.HeapAlloc - before.HeapAlloc
}

func benchHugeDeclared() (allocDelta uint64, decl, recv uint64) {
	// Use the monotonic cumulative allocation counter: the point of this check
	// is that accepting a 2GiB-1 declaration and 100 payload bytes allocates
	// only the small decoder/input footprint (never anything proportional to
	// the declared length). HeapAlloc deltas around forced GCs are noisy here
	// because check 5 keeps 100k parked decoders (~37 MiB) live.
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	hugeStream = wire.NewDecoder(noopHandler)
	hdr := []byte{0x0A}
	hdr = appendVarint(hdr, wire.MaxLength) // 2GiB-1
	if err := hugeStream.Feed(hdr); err != nil {
		panic(err)
	}
	hugePayload = make([]byte, 100)
	for i := range hugePayload {
		hugePayload[i] = byte(i)
	}
	if err := hugeStream.Feed(hugePayload); err != nil {
		panic(err)
	}
	decl, recv = hugeStream.Progress()

	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc, decl, recv
}

func benchSegmentLatency() (maxFeed time.Duration, got4096 bool) {
	hdr := []byte{0x0A}
	hdr = appendVarint(hdr, wire.MaxLength)
	d := wire.NewDecoder(func(f wire.Field) {
		if f.Wire == wire.WireLengthDelimited && len(f.Bytes) == 4096 {
			got4096 = true
		}
	})
	if err := d.Feed(hdr); err != nil {
		panic(err)
	}
	block := make([]byte, 4096)
	for rep := 0; rep < 4; rep++ {
		t0 := time.Now()
		if err := d.Feed(block); err != nil {
			panic(err)
		}
		if dt := time.Since(t0); dt > maxFeed {
			maxFeed = dt
		}
	}
	return
}

func benchSegmentOneByte() (maxFeed time.Duration, firstBlock int) {
	hdr := []byte{0x0A}
	hdr = appendVarint(hdr, wire.MaxLength)
	var blockLens []int
	seg := wire.NewSegmenter(func(f wire.Field) {
		if f.Wire == wire.WireLengthDelimited {
			blockLens = append(blockLens, len(f.Bytes))
		}
	}, wire.SegmentSize)
	d := wire.NewDecoder(seg.Handle)
	if err := d.Feed(hdr); err != nil {
		panic(err)
	}
	block := make([]byte, 4096)
	for i := 0; i < 4096; i++ {
		t0 := time.Now()
		if err := d.Feed(block[i : i+1]); err != nil {
			panic(err)
		}
		if dt := time.Since(t0); dt > maxFeed {
			maxFeed = dt
		}
	}
	if len(blockLens) > 0 {
		firstBlock = blockLens[0]
	}
	return
}

func bench100MEmpty() (ok bool, elapsed time.Duration, count uint64, rate float64) {
	block := msgfixture.EmptyFieldBlock(2048) // 4096 bytes = 2048 fields
	tail := msgfixture.EmptyFieldBlock(256)   // 512 bytes = 256 fields
	var events uint64
	d := wire.NewDecoder(func(wire.Field) { events++ })
	for i := 0; i < 200; i++ { // warmup
		if err := d.Feed(block); err != nil {
			panic(err)
		}
	}
	events = 0
	runtime.GC()
	t0 := time.Now()
	const fullBlocks = 48828 // 48828*2048 = 99,999,744
	for i := 0; i < fullBlocks; i++ {
		if err := d.Feed(block); err != nil {
			panic(err)
		}
	}
	if err := d.Feed(tail); err != nil { // +256 => exactly 100,000,000
		panic(err)
	}
	elapsed = time.Since(t0)
	if err := d.Finish(); err != nil {
		panic(err)
	}
	count = events
	rate = float64(count) / elapsed.Seconds()
	ok = elapsed <= 3*time.Second && count == 100_000_000
	return
}
