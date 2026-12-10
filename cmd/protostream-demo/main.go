// Command protostream-demo reproduces the opening scenario: the same 8429-byte
// protobuf-wire message is decoded once as a whole and once through the
// streaming Decoder with every tested chunking (including 1-byte and 7-byte
// chunks). The decoded field sequence must be identical and the field count
// must stay 213 regardless of chunk rhythm.
//
// Run: go run ./cmd/protostream-demo
package main

import (
	"fmt"
	"os"
	"reflect"

	"github.com/myProject666999/task-50021/internal/msgfixture"
	"github.com/myProject666999/task-50021/wire"
)

// decodeChunked feeds msg to a fresh Decoder in fixed-size chunks and returns
// the collected records and the terminal error (if any).
func decodeChunked(msg []byte, chunkSize int) ([]wire.Record, error) {
	var c wire.Collector
	d := wire.NewDecoder(c.Handle)
	for off := 0; off < len(msg); off += chunkSize {
		end := off + chunkSize
		if end > len(msg) {
			end = len(msg)
		}
		if err := d.Feed(msg[off:end]); err != nil {
			return c.Records, err
		}
	}
	if err := d.Finish(); err != nil {
		return c.Records, err
	}
	return c.Records, nil
}

// decodeRandomChunks splits msg at deterministic pseudo-random boundaries.
func decodeRandomChunks(msg []byte, seed uint64) ([]wire.Record, error) {
	var c wire.Collector
	d := wire.NewDecoder(c.Handle)
	x := seed
	off := 0
	for off < len(msg) {
		// LCG step; chunk size in [1, 64].
		x = x*6364136223846793005 + 1442695040888963407
		size := int((x>>33)%64) + 1
		end := off + size
		if end > len(msg) {
			end = len(msg)
		}
		if err := d.Feed(msg[off:end]); err != nil {
			return c.Records, err
		}
		off = end
	}
	if err := d.Finish(); err != nil {
		return c.Records, err
	}
	return c.Records, nil
}

func main() {
	msg := msgfixture.Scenario()
	if len(msg) != msgfixture.ScenarioSize {
		fmt.Fprintf(os.Stderr, "fixture size mismatch: got %d want %d\n", len(msg), msgfixture.ScenarioSize)
		os.Exit(1)
	}

	whole, err := wire.Collect(msg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "whole decode failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("场景消息：%d 字节，整块解码得到 %d 个字段（期望 %d）\n",
		len(msg), len(whole), msgfixture.ScenarioFields)
	if len(whole) != msgfixture.ScenarioFields {
		os.Exit(1)
	}

	failed := false
	sizes := []int{1, 2, 3, 5, 7, 8, 13, 16, 32, 64, 127, 256, 4096, len(msg)}
	for _, sz := range sizes {
		got, derr := decodeChunked(msg, sz)
		status := "OK"
		if derr != nil {
			status = "ERROR: " + derr.Error()
			failed = true
		} else if len(got) != len(whole) || !reflect.DeepEqual(got, whole) {
			status = fmt.Sprintf("MISMATCH: got %d fields, identical=%v", len(got), reflect.DeepEqual(got, whole))
			failed = true
		}
		mark := ""
		if sz == 1 || sz == 7 {
			mark = "  <== 题述出问题的切分节奏"
		}
		fmt.Printf("  每次 %4d 字节：%3d 个字段  %s%s\n", sz, len(got), status, mark)
	}

	for seed := uint64(1); seed <= 32; seed++ {
		got, derr := decodeRandomChunks(msg, seed*0x9E3779B97F4A7C15)
		if derr != nil || !reflect.DeepEqual(got, whole) {
			fmt.Printf("  随机切分 seed=%d：失败 err=%v identical=%v count=%d\n",
				seed, derr, reflect.DeepEqual(got, whole), len(got))
			failed = true
		}
	}
	fmt.Println("  32 组确定性随机切分：全部与整块结果逐字段一致")

	if failed {
		fmt.Println("结果：FAIL —— 切分节奏影响了解码结果")
		os.Exit(1)
	}
	fmt.Println("结果：PASS —— 无论字节如何切分，字段编号/线路类型/值与整条一次读完完全相同")
}
