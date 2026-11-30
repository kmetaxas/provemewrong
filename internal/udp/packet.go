// Package udp defines the wire format for the UDP probe, the record structs
// (Sent and Recv), and their Arrow schemas. It contains no I/O: the sender,
// listener, and any dataset/sink integration live elsewhere.
//
// # Wire format
//
// Every datagram is a fixed 40-byte header in big-endian (network) order,
// immediately followed by payload_len bytes of payload:
//
//	offset  size  field
//	0       u32   magic      = 0x504D5755 (ASCII "PMWU")
//	4       u8    version    = 1
//	5       u8    flags      = 0
//	6       u16   header_len = 40
//	8       u64   stream_id
//	16      u64   seq
//	24      i64   sent_ns    (sender wall clock, ns since Unix epoch)
//	32      u32   payload_len
//	36      u32   crc32      (over the payload bytes only)
//
// The CRC is CRC-32 (Castagnoli), i.e. hash/crc32.Castagnoli, computed over the
// payload bytes only.
package udp

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
)

const (
	// HeaderLen is the fixed size in bytes of the datagram header.
	HeaderLen = 40
	// Magic is the 4-byte magic value at offset 0, ASCII "PMWU".
	Magic = 0x504D5755
	// Version is the protocol version written into the header.
	Version = 1
	// MaxPayloadLen is the largest UDP payload that fits a single IPv4
	// datagram (65,507 bytes).
	MaxPayloadLen = 65507
)

// Sentinel errors returned by Decode.
var (
	// ErrTooShort is returned when the datagram has fewer than HeaderLen bytes.
	ErrTooShort = errors.New("udp: datagram shorter than header")
	// ErrBadMagic is returned when the magic field does not match Magic.
	ErrBadMagic = errors.New("udp: bad magic")
	// ErrBadVersion is returned when the version field is not Version.
	ErrBadVersion = errors.New("udp: bad version")
	// ErrBadHeaderLen is returned when the header_len field is not HeaderLen.
	ErrBadHeaderLen = errors.New("udp: bad header length")
	// ErrPayloadMismatch is returned when the remaining bytes do not equal
	// the payload_len field.
	ErrPayloadMismatch = errors.New("udp: payload length mismatch")
	// ErrBadCRC is returned when the crc32 field does not match the payload.
	ErrBadCRC = errors.New("udp: bad crc32")
)

// crcTable is the shared CRC-32C (Castagnoli) table used for payload checksums.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Packet is a decoded (or to-be-encoded) UDP probe packet.
type Packet struct {
	StreamID uint64
	Seq      uint64
	SentNS   int64
	Payload  []byte
}

// Encode returns a fresh byte slice: the 40-byte header (with crc32 computed
// over p.Payload) followed by p.Payload.
func Encode(p Packet) []byte {
	b := make([]byte, HeaderLen+len(p.Payload))
	binary.BigEndian.PutUint32(b[0:], Magic)
	b[4] = Version
	b[5] = 0 // flags
	binary.BigEndian.PutUint16(b[6:], HeaderLen)
	binary.BigEndian.PutUint64(b[8:], p.StreamID)
	binary.BigEndian.PutUint64(b[16:], p.Seq)
	binary.BigEndian.PutUint64(b[24:], uint64(p.SentNS))
	binary.BigEndian.PutUint32(b[32:], uint32(len(p.Payload)))
	binary.BigEndian.PutUint32(b[36:], crc32.Checksum(p.Payload, crcTable))
	copy(b[HeaderLen:], p.Payload)
	return b
}

// Meta is the result of parsing a datagram header WITHOUT CRC verification. It
// lets a listener recover stream_id/seq/sent_ns even for a packet whose payload
// failed the CRC check (corruption), so the damaged packet can still be
// attributed to its stream and sequence number.
type Meta struct {
	StreamID   uint64
	Seq        uint64
	SentNS     int64
	PayloadLen int
	Payload    []byte
	CRC        uint32 // the CRC stored in the header (over the payload)
}

// DecodeMeta parses and validates a datagram's fixed header (magic, version,
// header_len, payload_len) and extracts the payload, but does NOT verify the
// CRC. It returns one of ErrTooShort, ErrBadMagic, ErrBadVersion,
// ErrBadHeaderLen, or ErrPayloadMismatch on failure (never ErrBadCRC). On
// success the returned Payload shares no memory with b.
func DecodeMeta(b []byte) (Meta, error) {
	if len(b) < HeaderLen {
		return Meta{}, ErrTooShort
	}
	if magic := binary.BigEndian.Uint32(b[0:]); magic != Magic {
		return Meta{}, ErrBadMagic
	}
	if version := b[4]; version != Version {
		return Meta{}, ErrBadVersion
	}
	if headerLen := binary.BigEndian.Uint16(b[6:]); int(headerLen) != HeaderLen {
		return Meta{}, ErrBadHeaderLen
	}
	payloadLen := binary.BigEndian.Uint32(b[32:])
	if uint64(len(b)-HeaderLen) != uint64(payloadLen) {
		return Meta{}, ErrPayloadMismatch
	}
	payload := make([]byte, payloadLen)
	copy(payload, b[HeaderLen:])
	return Meta{
		StreamID:   binary.BigEndian.Uint64(b[8:]),
		Seq:        binary.BigEndian.Uint64(b[16:]),
		SentNS:     int64(binary.BigEndian.Uint64(b[24:])),
		PayloadLen: int(payloadLen),
		Payload:    payload,
		CRC:        binary.BigEndian.Uint32(b[36:]),
	}, nil
}

// Decode parses and validates a datagram, including the CRC. It returns one of
// the sentinel errors on any failure. On success the returned Packet's Payload
// shares no memory with b (it is copied).
func Decode(b []byte) (Packet, error) {
	m, err := DecodeMeta(b)
	if err != nil {
		return Packet{}, err
	}
	if crc32.Checksum(m.Payload, crcTable) != m.CRC {
		return Packet{}, ErrBadCRC
	}
	return Packet{
		StreamID: m.StreamID,
		Seq:      m.Seq,
		SentNS:   m.SentNS,
		Payload:  m.Payload,
	}, nil
}

// Sent is one UDP packet the sender transmitted (one row in the udp_sent dataset).
type Sent struct {
	StreamID   uint64
	Seq        uint64
	SentAt     time.Time // wall-clock send time
	Dest       string    // destination host:port as configured
	DestIP     string    // resolved destination IP string; "" if none
	LocalAddr  string    // sender's local socket addr; "" if unknown
	PayloadLen int32
	PacketLen  int32   // HeaderLen + PayloadLen
	SendMS     float64 // duration of the write in fractional ms
	SendError  string  // "" if no error
}

// Recv is one UDP datagram the listener received (one row in the udp_recv dataset).
// Zero values indicate the corresponding field is null in the dataset.
type Recv struct {
	StreamID   uint64
	Seq        uint64
	SentAt     time.Time // sender's clock, from the packet header; zero if unparseable
	RecvAt     time.Time // listener wall-clock receive time
	SrcAddr    string    // source IP:port of the datagram
	PayloadLen int32     // expected payload length, from the header; 0 if unparseable
	ActualLen  int32     // datagram bytes actually received
	Valid      bool      // magic + version + header_len all OK
	CRCOK      bool      // crc32 matched (meaningful only when Valid)
	ParseError string    // "" if the datagram parsed; otherwise a short reason
	OneWayMS   float64   // (RecvAt - SentAt) in fractional ms; 0 when SentAt is zero
}

// SentSchema returns the Arrow schema for the udp_sent dataset.
func SentSchema() *arrow.Schema {
	fields := []arrow.Field{
		{Name: "stream_id", Type: arrow.PrimitiveTypes.Uint64, Nullable: false},
		{Name: "seq", Type: arrow.PrimitiveTypes.Uint64, Nullable: false},
		{Name: "sent_at", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}, Nullable: false},
		{Name: "dest", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "dest_ip", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "local_addr", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "payload_len", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "packet_len", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "send_ms", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
		{Name: "send_error", Type: arrow.BinaryTypes.String, Nullable: true},
	}
	return arrow.NewSchema(fields, nil)
}

// RecvSchema returns the Arrow schema for the udp_recv dataset.
func RecvSchema() *arrow.Schema {
	fields := []arrow.Field{
		{Name: "stream_id", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
		{Name: "seq", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
		{Name: "sent_at", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}, Nullable: true},
		{Name: "recv_at", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}, Nullable: false},
		{Name: "src_addr", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "payload_len", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "actual_len", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "valid", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "crc_ok", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "parse_error", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "one_way_ms", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}
	return arrow.NewSchema(fields, nil)
}
