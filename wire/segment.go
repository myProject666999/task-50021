package wire

// Segmenter is a Handler that coalesces the arrival-sized segments of
// length-delimited fields into fixed-size blocks (default SegmentSize = 4096
// bytes) before forwarding them to a downstream Handler.
//
// It gives callers exactly the "one segment per 4096 received bytes" delivery
// shape: the first 4096 payload bytes produce one forwarded Field (carrying
// FlagDataFirst; FlagDataLast is added only when the value ends on that
// boundary), every later full block is forwarded as it fills, and the final
// short block carries FlagDataLast. Blocks are emitted synchronously inside
// the Handle call that completes them, so the latency from the 4096th byte to
// the segment callback is the call's own processing time.
//
// The forwarded Field.Bytes aliases the Segmenter's reusable block buffer and
// is valid only during the downstream callback (copy if retention is needed).
// Memory use is one block buffer of blockSize bytes, allocated lazily on the
// first length-delimited segment. The core Decoder stays free of this buffer
// and within the per-stream state budget.
type Segmenter struct {
	next      Handler
	blockSize int

	buf    []byte // coalescing buffer, length == blockSize once allocated
	off    int    // valid bytes accumulated in buf
	held   bool   // buf[:blockSize] is a full block waiting for the end/next chunk
	num    uint32 // number of the LD field currently being coalesced
	active bool
	first  bool
}

// NewSegmenter wraps next with fixed-block coalescing. blockSize <= 0 selects
// SegmentSize (4096).
func NewSegmenter(next Handler, blockSize int) *Segmenter {
	if next == nil {
		next = func(Field) {}
	}
	if blockSize <= 0 {
		blockSize = SegmentSize
	}
	return &Segmenter{next: next, blockSize: blockSize}
}

// Handle implements Handler; pass seg.Handle to NewDecoder.
func (s *Segmenter) Handle(f Field) {
	if f.Wire != WireLengthDelimited {
		s.next(f)
		return
	}

	if f.Flags&FlagDataFirst != 0 {
		s.num = f.Number
		s.active = true
		s.first = true
		s.off = 0
		s.held = false
	}
	if !s.active {
		// Robustness for Handlers fed segments without a First marker.
		s.num = f.Number
		s.active = true
		s.first = true
		s.off = 0
		s.held = false
	}

	isLast := f.Flags&FlagDataLast != 0

	// A full block held from the previous chunk is known to have more data
	// arriving now: flush it before copying the new bytes.
	if s.held && len(f.Bytes) > 0 {
		s.emitBlock(0) // no Last; First handled inside
		s.held = false
		s.off = 0
	}

	rest := f.Bytes
	for len(rest) > 0 {
		if s.buf == nil {
			s.buf = make([]byte, s.blockSize)
		}
		room := s.blockSize - s.off
		cl := len(rest)
		if cl > room {
			cl = room
		}
		copy(s.buf[s.off:], rest[:cl])
		s.off += cl
		rest = rest[cl:]

		if s.off == s.blockSize {
			// The block is full. If this input chunk still has bytes (or the
			// field is not ending), emit immediately; otherwise hold it until
			// the Last marker resolves whether it is also the final block.
			if len(rest) > 0 || !isLast {
				s.emitBlock(0)
				s.off = 0
			} else {
				s.held = true
			}
		}
	}

	if isLast {
		if s.held {
			// Value ended exactly on a block boundary: emit the held full
			// block as the final block.
			s.emitBlock(FlagDataLast)
			s.held = false
			s.off = 0
		} else if s.off > 0 {
			// Final short tail.
			s.emitBlock(FlagDataLast)
			s.off = 0
		} else if len(f.Bytes) == 0 && f.Flags&FlagDataFirst != 0 {
			// Empty length-delimited value: one empty event with both flags.
			flags := FlagDataFirst | FlagDataLast
			s.next(Field{Number: s.num, Wire: WireLengthDelimited, Bytes: []byte{}, Flags: flags})
		}
		s.active = false
		s.first = false
	}
}

// emitBlock forwards buf[:s.off] (or the full block when off == blockSize)
// with the given extra flags, adding FlagDataFirst for the first block.
func (s *Segmenter) emitBlock(extra uint8) {
	flags := extra
	if s.first {
		flags |= FlagDataFirst
		s.first = false
	}
	data := s.buf[:s.off]
	if s.off == 0 {
		data = s.buf[:s.blockSize]
	}
	s.next(Field{Number: s.num, Wire: WireLengthDelimited, Bytes: data, Flags: flags})
}
