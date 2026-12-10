// Package msgfixture builds deterministic protobuf-wire messages used by the
// demo, the SLO checker and the tests. It has no dependency on the wire
// package so the builders stay trivially auditable.
package msgfixture

// ScenarioSize is the exact byte length of the scenario message.
const ScenarioSize = 8429

// ScenarioFields is the exact number of top-level fields in the scenario
// message (a flat sequence, no groups).
const ScenarioFields = 213

func appendVarint(buf []byte, v uint64) []byte {
	for v >= 0x80 {
		buf = append(buf, byte(v)|0x80)
		v >>= 7
	}
	return append(buf, byte(v))
}

// appendRedundantVarint encodes v using exactly width LEB128 groups, filling
// the high zero groups with continuation bytes. This is the legal
// "redundant zero tail" form (e.g. width 10 for a small v).
func appendRedundantVarint(buf []byte, v uint64, width int) []byte {
	for k := 0; k < width; k++ {
		b := byte((v >> (7 * k)) & 0x7f)
		if k < width-1 {
			b |= 0x80
		}
		buf = append(buf, b)
	}
	return buf
}

func appendTag(buf []byte, num uint32, wt uint8) []byte {
	return appendVarint(buf, uint64(num)<<3|uint64(wt))
}

func fillBytes(buf []byte, n int, seed byte) []byte {
	for j := 0; j < n; j++ {
		buf = append(buf, seed+byte(j*31+int(seed)*7))
	}
	return buf
}

// Scenario builds a message of exactly ScenarioSize bytes containing exactly
// ScenarioFields fields with numbers 1..213. Wire types cycle through varint
// (with occasional redundant 10-byte encodings), fixed64, length-delimited
// bytes and fixed32. The last field (number 213, length-delimited) has its
// payload length chosen so the total size is exactly 8429.
func Scenario() []byte {
	buf := make([]byte, 0, ScenarioSize)

	// Fields 1..212: deterministic mix.
	for i := 0; i < ScenarioFields-1; i++ {
		num := uint32(i + 1)
		switch i % 4 {
		case 0: // wire type 0: varint
			buf = appendTag(buf, num, 0)
			if i%7 == 0 {
				// Redundant 10-byte encoding of a small value.
				buf = appendRedundantVarint(buf, uint64(i+1), 10)
			} else {
				v := uint64(i)*0x9E3779B97F4A7C15 ^ uint64(0x123456789ABCDEF0)
				if i%11 == 0 {
					v = 1 << 63 // boundary value
				}
				buf = appendVarint(buf, v)
			}
		case 1: // wire type 1: fixed64
			buf = appendTag(buf, num, 1)
			v := uint64(i)*0xBF58476D1CE4E5B9 + 0x94D049BB133111EB
			for k := 0; k < 8; k++ {
				buf = append(buf, byte(v>>(8*k)))
			}
		case 2: // wire type 2: length-delimited, varied payload
			payloadLen := 24 + (i*13)%97 // 24..120
			buf = appendTag(buf, num, 2)
			buf = appendVarint(buf, uint64(payloadLen))
			buf = fillBytes(buf, payloadLen, byte(i))
		case 3: // wire type 5: fixed32
			buf = appendTag(buf, num, 5)
			v := uint32(i*2654435761) ^ 0xDEADBEEF
			for k := 0; k < 4; k++ {
				buf = append(buf, byte(v>>(8*k)))
			}
		}
	}

	// Field 213: length-delimited; solve its payload length to hit exactly
	// ScenarioSize.
	const lastNum = ScenarioFields
	buf = appendTag(buf, lastNum, 2)     // key 1706 -> two bytes
	remaining := ScenarioSize - len(buf) // bytes left for length varint + payload
	for lv := 1; lv <= MaxVarintWidth; lv++ {
		L := remaining - lv
		if L < 0 {
			continue
		}
		if varintCanonicalWidth(uint64(L)) == lv {
			buf = appendVarint(buf, uint64(L))
			buf = fillBytes(buf, int(L), 0x5A)
			if len(buf) == ScenarioSize {
				return buf
			}
		}
	}
	// Fallback: shouldn't happen; grow with a padding-ish extra LD field is
	// impossible without changing count, so panic to surface the builder bug.
	panic("msgfixture.Scenario: cannot hit exact size")
}

// MaxVarintWidth is the maximum varint width for the size solver.
const MaxVarintWidth = 10

func varintCanonicalWidth(v uint64) int {
	w := 1
	for v >= 0x80 {
		v >>= 7
		w++
	}
	return w
}

// EmptyFieldBlock returns a buffer containing n consecutive empty
// length-delimited fields (each encoded as tag 0x0A for field 1 wire type 2
// followed by length 0x00). n must be >= 0.
func EmptyFieldBlock(n int) []byte {
	b := make([]byte, 0, 2*n)
	for i := 0; i < n; i++ {
		b = append(b, 0x0A, 0x00)
	}
	return b
}

// TwelveByteFieldBlock returns a buffer of repeated field number 1, wire type
// 2 fields each exactly 12 bytes: tag 0x0A (1) + length 0x0A (1) + 10 payload
// bytes. count fields => 12*count bytes.
func TwelveByteFieldBlock(count int) []byte {
	b := make([]byte, 0, 12*count)
	for i := 0; i < count; i++ {
		b = append(b, 0x0A, 0x0A)
		for j := 0; j < 10; j++ {
			b = append(b, byte(i+int(j)))
		}
	}
	return b
}
