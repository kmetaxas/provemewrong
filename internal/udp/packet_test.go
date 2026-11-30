package udp

import (
	"bytes"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	p := Packet{
		StreamID: 0xdeadbeefcafebabe,
		Seq:      42,
		SentNS:   1700000000000000000,
		Payload:  []byte("hello, provemewrong"),
	}

	b := Encode(p)
	got, err := Decode(b)
	if err != nil {
		t.Fatalf("Decode() error = %v, want nil", err)
	}
	if got.StreamID != p.StreamID {
		t.Errorf("StreamID = %x, want %x", got.StreamID, p.StreamID)
	}
	if got.Seq != p.Seq {
		t.Errorf("Seq = %d, want %d", got.Seq, p.Seq)
	}
	if got.SentNS != p.SentNS {
		t.Errorf("SentNS = %d, want %d", got.SentNS, p.SentNS)
	}
	if !bytes.Equal(got.Payload, p.Payload) {
		t.Errorf("Payload = %q, want %q", got.Payload, p.Payload)
	}
}

func TestDecodeCRC(t *testing.T) {
	p := Packet{StreamID: 1, Seq: 2, SentNS: 3, Payload: []byte("payload")}
	b := Encode(p)

	// Flip a payload byte.
	b[HeaderLen] ^= 0xff
	if _, err := Decode(b); err != ErrBadCRC {
		t.Errorf("Decode() error = %v, want ErrBadCRC", err)
	}
}

func TestDecodeTruncated(t *testing.T) {
	p := Packet{StreamID: 1, Seq: 2, SentNS: 3, Payload: []byte("this payload is longer than what is left")}
	b := Encode(p)

	// Cut trailing payload bytes short.
	cut := b[:HeaderLen+4]
	if _, err := Decode(cut); err != ErrPayloadMismatch {
		t.Errorf("Decode() error = %v, want ErrPayloadMismatch", err)
	}
}

func TestDecodeTooShort(t *testing.T) {
	if _, err := Decode([]byte{0x50, 0x4D, 0x57}); err != ErrTooShort {
		t.Errorf("Decode() error = %v, want ErrTooShort", err)
	}
}

func TestDecodeBadMagic(t *testing.T) {
	p := Packet{StreamID: 1, Seq: 2, SentNS: 3, Payload: []byte("x")}
	b := Encode(p)
	b[0] ^= 0xff
	if _, err := Decode(b); err != ErrBadMagic {
		t.Errorf("Decode() error = %v, want ErrBadMagic", err)
	}
}

func TestDecodeBadVersion(t *testing.T) {
	p := Packet{StreamID: 1, Seq: 2, SentNS: 3, Payload: []byte("x")}
	b := Encode(p)
	b[4] = Version + 1
	if _, err := Decode(b); err != ErrBadVersion {
		t.Errorf("Decode() error = %v, want ErrBadVersion", err)
	}
}

func TestDecodeEmptyPayload(t *testing.T) {
	p := Packet{StreamID: 7, Seq: 8, SentNS: 9}
	b := Encode(p)
	if len(b) != HeaderLen {
		t.Fatalf("Encode() len = %d, want %d", len(b), HeaderLen)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatalf("Decode() error = %v, want nil", err)
	}
	if len(got.Payload) != 0 {
		t.Errorf("Payload len = %d, want 0", len(got.Payload))
	}
	if got.StreamID != p.StreamID || got.Seq != p.Seq || got.SentNS != p.SentNS {
		t.Errorf("round-trip mismatch: got %+v, want %+v", got, p)
	}
}

func TestEncodeLength(t *testing.T) {
	payload := make([]byte, 100)
	p := Packet{StreamID: 1, Seq: 2, SentNS: 3, Payload: payload}
	b := Encode(p)
	if len(b) != HeaderLen+len(payload) {
		t.Errorf("Encode() len = %d, want %d", len(b), HeaderLen+len(payload))
	}
}

func TestDecodeCopiesPayload(t *testing.T) {
	p := Packet{StreamID: 1, Seq: 2, SentNS: 3, Payload: []byte("shared")}
	b := Encode(p)
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	b[HeaderLen] ^= 0xff
	if got.Payload[0] == b[HeaderLen] {
		t.Errorf("Decode payload shares memory with input buffer")
	}
}
