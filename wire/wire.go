// Package wire implements a schema-less, streaming decoder for the protobuf
// wire format as defined by the official encoding documentation
// (https://protobuf.dev/programming-guides/encoding/).
//
// The decoder knows nothing about message definitions: it only walks the byte
// stream and reports field numbers, wire types and values. Two entry points are
// provided:
//
//   - Decode decodes a complete, contiguous message in one call. It is the
//     fastest path and is used as the reference oracle.
//   - Decoder is a resumable state machine. Bytes may arrive in arbitrarily
//     sized chunks (one byte at a time is fine); Feed processes each chunk and
//     invokes the Handler synchronously for every field (and every segment of
//     a length-delimited value). Finish reports a clean end-of-stream or a
//     truncation error. The sequence of events is identical to Decode and is
//     independent of chunk boundaries.
//
// All byte slices handed to a Handler (Field.Bytes) alias the slice passed to
// Feed (or to Decode) and are only valid for the duration of the callback;
// copy them if they must outlive the call. The decoder itself never buffers a
// length-delimited value, so a declared length of 2GiB-1 costs no memory
// proportional to the declaration.
package wire

import (
	"errors"
	"fmt"
)

// WireType is the low three bits of a protobuf field key (tag varint).
type WireType uint8

const (
	// WireVarint is wire type 0: a varint value (int32/int64/uint32/uint64/
	// bool/enum/sint*).
	WireVarint WireType = 0
	// WireFixed64 is wire type 1: eight little-endian bytes.
	WireFixed64 WireType = 1
	// WireLengthDelimited is wire type 2: a varint length followed by that
	// many raw bytes (string/bytes/embedded message/packed repeated fields).
	WireLengthDelimited WireType = 2
	// WireStartGroup is wire type 3: deprecated group start marker.
	WireStartGroup WireType = 3
	// WireEndGroup is wire type 4: deprecated group end marker.
	WireEndGroup WireType = 4
	// WireFixed32 is wire type 5: four little-endian bytes.
	WireFixed32 WireType = 5
)

// String returns the canonical name of the wire type.
func (w WireType) String() string {
	switch w {
	case WireVarint:
		return "varint"
	case WireFixed64:
		return "fixed64"
	case WireLengthDelimited:
		return "length-delimited"
	case WireStartGroup:
		return "start-group"
	case WireEndGroup:
		return "end-group"
	case WireFixed32:
		return "fixed32"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(w))
	}
}

// Limits imposed by the task specification and the protobuf encoding.
const (
	// MaxFieldNumber is the largest legal field number: 2^29 - 1.
	MaxFieldNumber uint32 = 536870911
	// MaxVarintBytes is the maximum number of bytes in a uint64 varint.
	MaxVarintBytes = 10
	// MaxLength is the largest legal length-prefixed content: 2GiB - 1.
	MaxLength uint64 = 1<<31 - 1
	// MaxGroupDepth is the maximum permitted nesting depth of groups.
	MaxGroupDepth = 64
	// SegmentSize is the logical block size used for length-delimited
	// segment boundaries.
	SegmentSize = 4096
)

// Field flags describing a length-delimited segment.
const (
	// FlagDataFirst marks the first segment of a WireLengthDelimited field.
	FlagDataFirst uint8 = 1 << iota
	// FlagDataLast marks the final segment of a WireLengthDelimited field.
	FlagDataLast
)

// Field is one decoded unit delivered to a Handler.
//
// For wire types WireVarint/WireFixed64 the value is in U64; for
// WireFixed32 it is in U32. For WireStartGroup/WireEndGroup the Field is a
// group marker with no value. For WireLengthDelimited the value is delivered
// as one or more segments: every callback has Wire == WireLengthDelimited and
// Bytes holding a segment (always <= SegmentSize); FlagDataFirst/FlagDataLast
// mark the ends. An empty length-delimited field produces exactly one
// callback with Bytes empty and both flags set.
type Field struct {
	// Number is the field number, always in [1, MaxFieldNumber].
	Number uint32
	// Wire is the wire type.
	Wire WireType
	// U64 holds the decoded value for WireVarint and WireFixed64.
	U64 uint64
	// U32 holds the decoded value for WireFixed32.
	U32 uint32
	// Bytes is a length-delimited segment. It aliases input memory and is
	// valid only during the Handler call.
	Bytes []byte
	// Flags is a bitmask of FlagDataFirst/FlagDataLast for length-delimited
	// segments; zero for all other wire types.
	Flags uint8
}

// Handler receives decoded fields and value segments synchronously while
// Decode or Decoder.Feed runs.
type Handler func(Field)

// Phase identifies which part of a field was incomplete when the stream ended
// before a field could be completed.
type Phase uint8

const (
	// PhaseTag is the field key/tag varint (which encodes number and wire
	// type). The task calls this part "编号" (number).
	PhaseTag Phase = iota
	// PhaseLength is the length prefix varint of a length-delimited field.
	PhaseLength
	// PhaseValue is the field value: a scalar varint, fixed-width bytes,
	// the payload of a length-delimited field, or the body of an open group.
	PhaseValue
)

// String names the incomplete part in Chinese, matching the specification.
func (p Phase) String() string {
	switch p {
	case PhaseTag:
		return "编号(tag)"
	case PhaseLength:
		return "长度(length)"
	case PhaseValue:
		return "值(value)"
	default:
		return "未知"
	}
}

// ErrorKind distinguishes illegal content from a clean end-of-stream while a
// field is still incomplete.
type ErrorKind uint8

const (
	// ErrInvalid means the received bytes can no longer be a legal protobuf
	// message prefix. Offset is the 0-based stream index of the first byte
	// that makes the prefix impossible. The decoder is terminal: no further
	// fields are delivered on this stream.
	ErrInvalid ErrorKind = iota + 1
	// ErrTruncated means the stream ended (Finish called) in the middle of a
	// field. Offset is the number of bytes processed/ingested so far and
	// Phase says which part was incomplete.
	ErrTruncated
)

// DecodeError is the error returned by Decode, Decoder.Feed and
// Decoder.Finish. Use errors.As to inspect it.
type DecodeError struct {
	// Kind is ErrInvalid or ErrTruncated.
	Kind ErrorKind
	// Offset is the offending byte index for ErrInvalid (first byte, 0-based,
	// that makes the received prefix impossible), or the count of processed
	// bytes for ErrTruncated.
	Offset uint64
	// Phase is the incomplete part for ErrTruncated (zero for ErrInvalid).
	Phase Phase
	// Number is the field number currently being parsed when known.
	Number uint32
	// Wire is the wire type currently being parsed when known.
	Wire WireType
	// Reason is a human-readable explanation.
	Reason string
}

// Error implements error.
func (e *DecodeError) Error() string {
	switch e.Kind {
	case ErrInvalid:
		s := fmt.Sprintf("protostream: illegal protobuf wire content at byte %d", e.Offset)
		if e.Number != 0 || e.Wire != 0 {
			s += fmt.Sprintf(" (field %d, wire %s)", e.Number, e.Wire)
		}
		if e.Reason != "" {
			s += ": " + e.Reason
		}
		return s
	case ErrTruncated:
		return fmt.Sprintf("protostream: truncated message after %d processed byte(s), stopped in %s (field %d, wire %s)",
			e.Offset, e.Phase, e.Number, e.Wire)
	default:
		return "protostream: unknown decode error"
	}
}

// AsDecodeError reports whether err is a *DecodeError and returns it.
func AsDecodeError(err error) (*DecodeError, bool) {
	var de *DecodeError
	if errors.As(err, &de) {
		return de, true
	}
	return nil, false
}

// Sentinel errors for decoder lifecycle misuse (not wire-content errors).
var (
	// ErrClosed is returned by Feed after Finish has completed a clean stream.
	ErrClosed = errors.New("protostream: decoder already finished")
)

func (d *Decoder) fail(kind ErrorKind, off uint64, phase Phase, num uint32, wt WireType, reason string) *DecodeError {
	d.err = &DecodeError{Kind: kind, Offset: off, Phase: phase, Number: num, Wire: wt, Reason: reason}
	return d.err
}
