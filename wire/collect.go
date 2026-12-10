package wire

// Record is one fully materialized field. For WireLengthDelimited the complete
// value is copied into Bytes (unlike the zero-copy segments delivered directly
// by Decoder). Group markers appear as records with Wire == WireStartGroup or
// WireEndGroup and nil Bytes.
type Record struct {
	Number uint32
	Wire   WireType
	U64    uint64
	U32    uint32
	Bytes  []byte
}

// Collector is a Handler that reassembles length-delimited segments and stores
// every field as a Record. It is intended for small/medium messages where the
// caller wants the complete value; for very large length-delimited content use
// Decoder directly (or Segmenter) to avoid buffering the whole value.
type Collector struct {
	// Records is the ordered list of decoded fields.
	Records []Record
	cur     int // index in Records of the length-delimited field being assembled
}

// Handle implements Handler.
func (c *Collector) Handle(f Field) {
	switch f.Wire {
	case WireLengthDelimited:
		if f.Flags&FlagDataFirst != 0 {
			// Bytes starts non-nil so an empty value is Record{Bytes: []byte{}}
			// rather than a nil slice.
			c.Records = append(c.Records, Record{Number: f.Number, Wire: f.Wire, Bytes: []byte{}})
			c.cur = len(c.Records) - 1
		}
		if len(f.Bytes) != 0 {
			c.Records[c.cur].Bytes = append(c.Records[c.cur].Bytes, f.Bytes...)
		}
		if f.Flags&FlagDataLast != 0 {
			c.cur = -1
		}
	default:
		c.Records = append(c.Records, Record{
			Number: f.Number,
			Wire:   f.Wire,
			U64:    f.U64,
			U32:    f.U32,
		})
	}
}

// Collect decodes a complete contiguous message and returns all fields as
// Records in order. Length-delimited values are copied. It returns the
// DecodeError for illegal or truncated input together with the records decoded
// before the failure (which is useful for diagnostics).
func Collect(data []byte) ([]Record, error) {
	var c Collector
	err := Decode(data, c.Handle)
	return c.Records, err
}
