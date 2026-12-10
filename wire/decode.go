package wire

// Fast whole-buffer decoder. This is the reference implementation of the wire
// semantics; the streaming Decoder must produce the same event sequence for
// every chunking.

// varintRead is the result of reading one LEB128 varint from a contiguous
// buffer.
type varintRead struct {
	value uint64
	next  int  // position just after the consumed varint bytes
	badAt int  // absolute index of the illegal byte, or -1 when the varint is valid
	eof   bool // the buffer ended before the terminating byte
}

// readVarint reads a protobuf varint at data[pos:].
//
// Rules (official encoding + task constraints):
//   - at most 10 bytes;
//   - non-minimal encodings with redundant zero high groups are accepted;
//   - the 10th byte may only carry bit 63 (payload value <= 1); a continuation
//     bit on the 10th byte or any higher payload bit is an illegal byte at the
//     10th byte's index.
func readVarint(data []byte, pos int) varintRead {
	var v uint64
	for k := 0; k < MaxVarintBytes; k++ {
		if pos >= len(data) {
			return varintRead{next: pos, badAt: -1, eof: true}
		}
		b := data[pos]
		if k == MaxVarintBytes-1 {
			if b&0x80 != 0 {
				return varintRead{value: v, next: pos + 1, badAt: pos}
			}
			if b&0x7e != 0 { // bits 64..69 of the 7-bit group do not fit uint64
				return varintRead{value: v, next: pos + 1, badAt: pos}
			}
			v |= uint64(b&0x01) << 63
			return varintRead{value: v, next: pos + 1, badAt: -1}
		}
		v |= uint64(b&0x7f) << (7 * k)
		pos++
		if b&0x80 == 0 {
			return varintRead{value: v, next: pos, badAt: -1}
		}
	}
	return varintRead{next: pos, badAt: pos} // unreachable
}

// Decode parses the complete message in data and invokes h for every decoded
// field/segment in stream order. Length-delimited values are delivered as a
// single Field whose Bytes slice aliases data and is valid only during the
// callback.
//
// It returns a *DecodeError for illegal content or truncation. On error, all
// fields completed before the offending byte have already been delivered.
func Decode(data []byte, h Handler) error {
	if h == nil {
		h = func(Field) {}
	}
	pos := 0
	n := len(data)

	var groups [MaxGroupDepth]uint32
	depth := 0

	for pos < n {
		// ---- field key / tag varint (part "编号") ----
		// Fast path: a single tag byte (< 0x80) is a complete one-byte varint.
		var key uint64
		var tagEnd int
		if b := data[pos]; b < 0x80 {
			key = uint64(b)
			tagEnd = pos
			pos++
		} else {
			tr := readVarint(data, pos)
			if tr.eof {
				return &DecodeError{Kind: ErrTruncated, Offset: uint64(n), Phase: PhaseTag}
			}
			if tr.badAt >= 0 {
				return &DecodeError{Kind: ErrInvalid, Offset: uint64(tr.badAt), Phase: PhaseTag,
					Reason: "varint is longer than 10 bytes or exceeds 64 bits"}
			}
			key = tr.value
			tagEnd = tr.next - 1 // index of the tag's last byte
			pos = tr.next
		}

		num := uint32(key >> 3)
		wt := WireType(key & 0x7)

		if wt == 6 || wt == 7 { // wire types 6 and 7 are reserved and illegal
			return &DecodeError{Kind: ErrInvalid, Offset: uint64(tagEnd), Phase: PhaseTag,
				Number: num, Wire: wt, Reason: "wire type 6 and 7 are reserved and illegal"}
		}
		if num < 1 || num > MaxFieldNumber {
			return &DecodeError{Kind: ErrInvalid, Offset: uint64(tagEnd), Phase: PhaseTag,
				Number: num, Wire: wt, Reason: "field number must be in [1, 536870911]"}
		}

		switch wt {
		case WireVarint:
			var v uint64
			if pos >= n {
				return &DecodeError{Kind: ErrTruncated, Offset: uint64(n), Phase: PhaseValue, Number: num, Wire: wt}
			}
			if b := data[pos]; b < 0x80 {
				v = uint64(b)
				pos++
			} else {
				vr := readVarint(data, pos)
				if vr.eof {
					return &DecodeError{Kind: ErrTruncated, Offset: uint64(n), Phase: PhaseValue, Number: num, Wire: wt}
				}
				if vr.badAt >= 0 {
					return &DecodeError{Kind: ErrInvalid, Offset: uint64(vr.badAt), Phase: PhaseValue, Number: num, Wire: wt,
						Reason: "varint is longer than 10 bytes or exceeds 64 bits"}
				}
				pos = vr.next
				v = vr.value
			}
			h(Field{Number: num, Wire: wt, U64: v})

		case WireFixed64:
			if n-pos < 8 {
				return &DecodeError{Kind: ErrTruncated, Offset: uint64(n), Phase: PhaseValue, Number: num, Wire: wt}
			}
			var v uint64
			for k := 0; k < 8; k++ {
				v |= uint64(data[pos+k]) << (8 * k)
			}
			pos += 8
			h(Field{Number: num, Wire: wt, U64: v})

		case WireFixed32:
			if n-pos < 4 {
				return &DecodeError{Kind: ErrTruncated, Offset: uint64(n), Phase: PhaseValue, Number: num, Wire: wt}
			}
			var v uint32
			for k := 0; k < 4; k++ {
				v |= uint32(data[pos+k]) << (8 * k)
			}
			pos += 4
			h(Field{Number: num, Wire: wt, U32: v})

		case WireLengthDelimited:
			var length uint64
			var lenLast int
			if pos >= n {
				return &DecodeError{Kind: ErrTruncated, Offset: uint64(n), Phase: PhaseLength, Number: num, Wire: wt}
			}
			if b := data[pos]; b < 0x80 {
				length = uint64(b)
				lenLast = pos
				pos++
			} else {
				lr := readVarint(data, pos)
				if lr.eof {
					return &DecodeError{Kind: ErrTruncated, Offset: uint64(n), Phase: PhaseLength, Number: num, Wire: wt}
				}
				if lr.badAt >= 0 {
					return &DecodeError{Kind: ErrInvalid, Offset: uint64(lr.badAt), Phase: PhaseLength, Number: num, Wire: wt,
						Reason: "length varint is longer than 10 bytes or exceeds 64 bits"}
				}
				pos = lr.next
				length = lr.value
				lenLast = lr.next - 1
			}
			if length > MaxLength {
				return &DecodeError{Kind: ErrInvalid, Offset: uint64(lenLast), Phase: PhaseLength, Number: num, Wire: wt,
					Reason: "length-prefixed content exceeds 2GiB-1"}
			}
			if uint64(n-pos) < length {
				return &DecodeError{Kind: ErrTruncated, Offset: uint64(n), Phase: PhaseValue, Number: num, Wire: wt,
					Reason: "length-delimited value is shorter than its prefix declares"}
			}
			start := pos
			pos += int(length)
			h(Field{Number: num, Wire: wt, Bytes: data[start:pos], Flags: FlagDataFirst | FlagDataLast})

		case WireStartGroup:
			if depth >= MaxGroupDepth {
				return &DecodeError{Kind: ErrInvalid, Offset: uint64(tagEnd), Phase: PhaseTag, Number: num, Wire: wt,
					Reason: "group nesting exceeds 64 levels"}
			}
			groups[depth] = num
			depth++
			h(Field{Number: num, Wire: wt})

		case WireEndGroup:
			if depth == 0 || groups[depth-1] != num {
				return &DecodeError{Kind: ErrInvalid, Offset: uint64(tagEnd), Phase: PhaseTag, Number: num, Wire: wt,
					Reason: "end-group number does not match the open start-group"}
			}
			depth--
			h(Field{Number: num, Wire: wt})
		}
	}
	// A buffer ending while groups are still open is a truncation inside the
	// group value (the missing end-group marker), matching Decoder.Finish.
	if depth > 0 {
		return &DecodeError{Kind: ErrTruncated, Offset: uint64(n), Phase: PhaseValue,
			Number: groups[depth-1], Wire: WireStartGroup, Reason: "unclosed group at end of message"}
	}
	return nil
}
