package wire

// Decoder is a resumable, chunk-independent streaming protobuf wire decoder.
//
// A Decoder is bound to one byte stream (one network connection). Feed may be
// called with arbitrarily small pieces of the stream — including one byte at a
// time — and the decoder keeps only a compact fixed-size parse state. Every
// completed field is delivered to the Handler synchronously inside the Feed
// call in which its final byte arrives.
//
// A Decoder is not safe for concurrent use by multiple goroutines; use one
// Decoder per connection and distribute connections across goroutines.
// Decoders are fully independent: an error on one never affects another.

type decState uint8

const (
	stTag       decState = iota // reading the field-key varint (d.vn/d.key accumulate)
	stValueVar                  // reading a wire-0 value varint (d.vn/d.val)
	stFixed64                   // reading 8 fixed bytes (d.n/d.u64)
	stFixed32                   // reading 4 fixed bytes (d.n/d.u32)
	stLengthVar                 // reading a wire-2 length varint (d.vn/d.ln)
	stPayload                   // reading wire-2 payload bytes (d.have/d.length)
)

// Decoder is the per-stream parser state. Its size is part of the memory
// contract: see TestDecoderStateSize and cmd/protostream-slo.
type Decoder struct {
	h Handler

	// Persistent parse state.
	st decState
	vn uint8 // number of varint bytes accumulated for the current varint
	n  uint8 // number of fixed-width bytes accumulated

	// Varint accumulators (only the one matching d.st is live).
	key uint64 // tag/key varint
	val uint64 // wire-0 value varint
	ln  uint64 // length prefix varint

	// Fixed-width accumulators.
	u64 uint64
	u32 uint32

	// Current field context.
	num uint32
	wt  WireType

	// Length-delimited progress and 4096 segment alignment.
	length uint64
	have   uint64
	seg    uint32 // bytes already placed in the current 4096-byte segment

	// Deprecated group stack: at most MaxGroupDepth open groups.
	groups [MaxGroupDepth]uint32
	depth  uint8

	// base is the total number of stream bytes ingested in all earlier Feed
	// calls; a byte at index i of the current Feed has global index base+i.
	base uint64

	// Terminal error (illegal content or Finish truncation).
	err *DecodeError

	// finished is set by a clean Finish; later Feed calls are rejected.
	finished bool
}

// zeroBytes is shared for empty length-delimited events (never mutated).
var zeroBytes = []byte{}

// NewDecoder creates a streaming decoder that delivers events to h. A nil h is
// replaced by a no-op handler (useful when only validation/position matters).
func NewDecoder(h Handler) *Decoder {
	if h == nil {
		h = func(Field) {}
	}
	return &Decoder{h: h}
}

// Err returns the terminal decode error, or nil while the stream is still
// accepting bytes. After an error Feed and Finish return the same error and
// no further events are delivered.
func (d *Decoder) Err() error {
	if d.err != nil {
		return d.err
	}
	return nil
}

// Progress reports the declared length and the number of payload bytes already
// consumed for the current length-delimited field. It is zero outside a
// wire-type-2 field.
func (d *Decoder) Progress() (declared, received uint64) {
	if d.st == stPayload || (d.wt == WireLengthDelimited && d.st == stLengthVar) {
		return d.length, d.have
	}
	return 0, 0
}

// Feed ingests one chunk of stream bytes and processes as much of it as the
// current parse state allows. Fields completed by these bytes are delivered to
// d.h before Feed returns; the call that contains a field's last byte always
// delivers that field within the same call.
//
// Feed returns nil when the chunk was consumed (possibly leaving the decoder
// waiting for more bytes). It returns a *DecodeError for illegal content; the
// decoder then becomes terminal.
//
// The hot loop is intentionally a single inline state machine: per-construct
// helper calls dominated the profile of earlier versions.
func (d *Decoder) Feed(p []byte) error {
	if d.err != nil {
		return d.err
	}
	if d.finished {
		return ErrClosed
	}
	n := len(p)
	if n == 0 {
		return nil
	}

	base0 := d.base
	i := 0

	for i < n {
		switch d.st {
		case stTag:
			// General fast path: a one-byte tag for a length-delimited field
			// (field numbers 1..15) immediately followed by a zero length
			// prefix is a complete empty field. This is the hottest encoding
			// in log pipelines (millions of empty/absent fields) and keeps
			// the common two-byte pattern to one loop iteration + one callback.
			// The num==0 tag (0x02) is excluded so it reaches the validated
			// dispatch and reports an error at its own byte.
			if d.vn == 0 && i+1 < n {
				tb := p[i]
				if tb < 0x80 && tb&0x07 == uint8(WireLengthDelimited) && tb>>3 >= 1 && p[i+1] == 0x00 {
					d.h(Field{Number: uint32(tb >> 3), Wire: WireLengthDelimited,
						Bytes: zeroBytes, Flags: FlagDataFirst | FlagDataLast})
					i += 2
					continue
				}
			}

			// Common one-byte tag fast path (the byte itself is a complete
			// varint; the strict multi-byte path below handles the rest).
			done := false
			var key uint64
			var tagEnd uint64
			if d.vn == 0 && i < n && p[i] < 0x80 {
				tagEnd = base0 + uint64(i)
				key = uint64(p[i])
				i++
				done = true
			}
			// Inline accumulation of multi-byte field-key varints (strict
			// 10-byte / 64-bit rules; redundant zero high groups accepted).
			for !done && i < n {
				b := p[i]
				k := d.vn
				if k == MaxVarintBytes-1 {
					off := base0 + uint64(i)
					if b&0x80 != 0 {
						d.fail(ErrInvalid, off, PhaseTag, d.num, d.wt, "varint longer than 10 bytes")
						return d.err
					}
					if b&0x7e != 0 {
						d.fail(ErrInvalid, off, PhaseTag, d.num, d.wt, "varint value exceeds 64 bits")
						return d.err
					}
					d.key |= uint64(b&0x01) << 63
					d.vn = MaxVarintBytes
					i++
					key = d.key
					tagEnd = off
					done = true
					break
				}
				d.key |= uint64(b&0x7f) << (7 * k)
				d.vn++
				i++
				if b&0x80 == 0 {
					key = d.key
					tagEnd = base0 + uint64(i-1)
					d.key = 0
					d.vn = 0
					done = true
					break
				}
			}
			if !done {
				break // buffer exhausted mid-tag; state is preserved in d.key/d.vn
			}
			d.key = 0
			d.vn = 0

			num := uint32(key >> 3)
			wt := WireType(key & 0x7)
			d.num = num
			d.wt = wt

			if wt == 6 || wt == 7 {
				d.fail(ErrInvalid, tagEnd, PhaseTag, num, wt, "wire type 6 and 7 are reserved and illegal")
				return d.err
			}
			if num < 1 || num > MaxFieldNumber {
				d.fail(ErrInvalid, tagEnd, PhaseTag, num, wt, "field number must be in [1, 536870911]")
				return d.err
			}

			switch wt {
			case WireVarint:
				d.st = stValueVar
				d.val = 0
				d.vn = 0
			case WireFixed64:
				d.st = stFixed64
				d.u64 = 0
				d.n = 0
			case WireFixed32:
				d.st = stFixed32
				d.u32 = 0
				d.n = 0
			case WireLengthDelimited:
				d.st = stLengthVar
				d.ln = 0
				d.vn = 0
			case WireStartGroup:
				if d.depth >= MaxGroupDepth {
					d.fail(ErrInvalid, tagEnd, PhaseTag, num, wt, "group nesting exceeds 64 levels")
					return d.err
				}
				d.groups[d.depth] = num
				d.depth++
				d.h(Field{Number: num, Wire: wt})
				d.st = stTag
			case WireEndGroup:
				if d.depth == 0 || d.groups[d.depth-1] != num {
					d.fail(ErrInvalid, tagEnd, PhaseTag, num, wt, "end-group number does not match the open start-group")
					return d.err
				}
				d.depth--
				d.h(Field{Number: num, Wire: wt})
				d.st = stTag
			}

		case stValueVar:
			done := false
			var v uint64
			if d.vn == 0 && i < n && p[i] < 0x80 {
				v = uint64(p[i])
				i++
				done = true
			}
			for !done && i < n {
				b := p[i]
				k := d.vn
				if k == MaxVarintBytes-1 {
					off := base0 + uint64(i)
					if b&0x80 != 0 {
						d.fail(ErrInvalid, off, PhaseValue, d.num, d.wt, "varint longer than 10 bytes")
						return d.err
					}
					if b&0x7e != 0 {
						d.fail(ErrInvalid, off, PhaseValue, d.num, d.wt, "varint value exceeds 64 bits")
						return d.err
					}
					d.val |= uint64(b&0x01) << 63
					d.vn = MaxVarintBytes
					i++
					v = d.val
					done = true
					break
				}
				d.val |= uint64(b&0x7f) << (7 * k)
				d.vn++
				i++
				if b&0x80 == 0 {
					v = d.val
					d.val = 0
					d.vn = 0
					done = true
					break
				}
			}
			if !done {
				break
			}
			d.val = 0
			d.vn = 0
			d.h(Field{Number: d.num, Wire: WireVarint, U64: v})
			d.st = stTag

		case stFixed64:
			for i < n && d.n < 8 {
				d.u64 |= uint64(p[i]) << (8 * d.n)
				d.n++
				i++
			}
			if d.n == 8 {
				d.h(Field{Number: d.num, Wire: WireFixed64, U64: d.u64})
				d.u64 = 0
				d.n = 0
				d.st = stTag
			}

		case stFixed32:
			for i < n && d.n < 4 {
				d.u32 |= uint32(p[i]) << (8 * d.n)
				d.n++
				i++
			}
			if d.n == 4 {
				d.h(Field{Number: d.num, Wire: WireFixed32, U32: d.u32})
				d.u32 = 0
				d.n = 0
				d.st = stTag
			}

		case stLengthVar:
			done := false
			var length uint64
			var lenEnd uint64
			if d.vn == 0 && i < n && p[i] < 0x80 {
				lenEnd = base0 + uint64(i)
				length = uint64(p[i])
				i++
				done = true
			}
			for !done && i < n {
				b := p[i]
				k := d.vn
				if k == MaxVarintBytes-1 {
					off := base0 + uint64(i)
					if b&0x80 != 0 {
						d.fail(ErrInvalid, off, PhaseLength, d.num, WireLengthDelimited, "length varint longer than 10 bytes")
						return d.err
					}
					if b&0x7e != 0 {
						d.fail(ErrInvalid, off, PhaseLength, d.num, WireLengthDelimited, "length varint exceeds 64 bits")
						return d.err
					}
					d.ln |= uint64(b&0x01) << 63
					d.vn = MaxVarintBytes
					i++
					length = d.ln
					lenEnd = off
					done = true
					break
				}
				d.ln |= uint64(b&0x7f) << (7 * k)
				d.vn++
				i++
				if b&0x80 == 0 {
					length = d.ln
					lenEnd = base0 + uint64(i-1)
					d.ln = 0
					d.vn = 0
					done = true
					break
				}
			}
			if !done {
				break
			}
			d.ln = 0
			d.vn = 0
			if length > MaxLength {
				d.fail(ErrInvalid, lenEnd, PhaseLength, d.num, WireLengthDelimited, "length-prefixed content exceeds 2GiB-1")
				return d.err
			}
			d.length = length
			d.have = 0
			d.seg = 0
			if length == 0 {
				// Empty length-delimited field: one event, both segment flags.
				d.h(Field{Number: d.num, Wire: WireLengthDelimited, Bytes: zeroBytes, Flags: FlagDataFirst | FlagDataLast})
				d.st = stTag
			} else {
				d.st = stPayload
			}

		case stPayload:
			remaining := d.length - d.have
			avail := uint64(n - i)
			take := remaining
			if avail < take {
				take = avail
			}
			end := i + int(take)
			for i < end {
				room := uint32(SegmentSize) - d.seg
				cl := end - i
				if uint32(cl) > room {
					cl = int(room)
				}
				chunk := p[i : i+cl]

				first := d.have == 0
				d.have += uint64(cl)
				d.seg += uint32(cl)
				last := d.have == d.length
				if d.seg == SegmentSize {
					d.seg = 0
				}

				var flags uint8
				if first {
					flags |= FlagDataFirst
				}
				if last {
					flags |= FlagDataLast
				}
				d.h(Field{Number: d.num, Wire: WireLengthDelimited, Bytes: chunk, Flags: flags})
				i += cl
			}
			if d.have == d.length {
				d.length = 0
				d.st = stTag
			}
		}
	}

	d.base += uint64(n)
	return nil
}

// Finish marks the end of the byte stream. A complete message boundary is a
// clean return (a protobuf message is a sequence of fields and may end after
// any completed field). If the decoder is stopped in the middle of a field it
// returns an *DecodeError with Kind == ErrTruncated, the number of processed
// bytes and the phase (tag/length/value) where it stopped. Finish is safe to
// call once; after a terminal error it returns that error.
func (d *Decoder) Finish() error {
	if d.err != nil {
		return d.err
	}
	switch d.st {
	case stTag:
		if d.vn != 0 {
			d.err = &DecodeError{Kind: ErrTruncated, Offset: d.base, Phase: PhaseTag}
			return d.err
		}
		// If a group is open at a field boundary, the missing end-group marker
		// means the group value was cut off.
		if d.depth > 0 {
			d.err = &DecodeError{Kind: ErrTruncated, Offset: d.base, Phase: PhaseValue,
				Number: d.groups[d.depth-1], Wire: WireStartGroup, Reason: "unclosed group at end of stream"}
			return d.err
		}
		d.finished = true
		return nil
	case stLengthVar:
		d.err = &DecodeError{Kind: ErrTruncated, Offset: d.base, Phase: PhaseLength, Number: d.num, Wire: WireLengthDelimited}
		return d.err
	default:
		// stValueVar / stFixed64 / stFixed32 / stPayload: stopped in a value.
		d.err = &DecodeError{Kind: ErrTruncated, Offset: d.base, Phase: PhaseValue, Number: d.num, Wire: d.wt}
		return d.err
	}
}
