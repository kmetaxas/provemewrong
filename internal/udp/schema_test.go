package udp

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
)

func TestSentSchema(t *testing.T) {
	sc := SentSchema()
	fields := sc.Fields()

	want := []struct {
		name     string
		typ      arrow.DataType
		nullable bool
	}{
		{"stream_id", arrow.PrimitiveTypes.Uint64, false},
		{"seq", arrow.PrimitiveTypes.Uint64, false},
		{"sent_at", &arrow.TimestampType{Unit: arrow.Nanosecond}, false},
		{"dest", arrow.BinaryTypes.String, false},
		{"dest_ip", arrow.BinaryTypes.String, true},
		{"local_addr", arrow.BinaryTypes.String, true},
		{"payload_len", arrow.PrimitiveTypes.Int32, false},
		{"packet_len", arrow.PrimitiveTypes.Int32, false},
		{"send_ms", arrow.PrimitiveTypes.Float64, false},
		{"send_error", arrow.BinaryTypes.String, true},
	}

	if len(fields) != len(want) {
		t.Fatalf("SentSchema() has %d fields, want %d", len(fields), len(want))
	}
	for i, w := range want {
		f := fields[i]
		if f.Name != w.name {
			t.Errorf("field %d name = %q, want %q", i, f.Name, w.name)
		}
		if !arrow.TypeEqual(f.Type, w.typ) {
			t.Errorf("field %d (%s) type = %v, want %v", i, f.Name, f.Type, w.typ)
		}
		if f.Nullable != w.nullable {
			t.Errorf("field %d (%s) nullable = %v, want %v", i, f.Name, f.Nullable, w.nullable)
		}
	}
}

func TestRecvSchema(t *testing.T) {
	sc := RecvSchema()
	fields := sc.Fields()

	want := []struct {
		name     string
		typ      arrow.DataType
		nullable bool
	}{
		{"stream_id", arrow.PrimitiveTypes.Uint64, true},
		{"seq", arrow.PrimitiveTypes.Uint64, true},
		{"sent_at", &arrow.TimestampType{Unit: arrow.Nanosecond}, true},
		{"recv_at", &arrow.TimestampType{Unit: arrow.Nanosecond}, false},
		{"src_addr", arrow.BinaryTypes.String, false},
		{"payload_len", arrow.PrimitiveTypes.Int32, true},
		{"actual_len", arrow.PrimitiveTypes.Int32, false},
		{"valid", arrow.FixedWidthTypes.Boolean, false},
		{"crc_ok", arrow.FixedWidthTypes.Boolean, true},
		{"parse_error", arrow.BinaryTypes.String, true},
		{"one_way_ms", arrow.PrimitiveTypes.Float64, true},
	}

	if len(fields) != len(want) {
		t.Fatalf("RecvSchema() has %d fields, want %d", len(fields), len(want))
	}
	for i, w := range want {
		f := fields[i]
		if f.Name != w.name {
			t.Errorf("field %d name = %q, want %q", i, f.Name, w.name)
		}
		if !arrow.TypeEqual(f.Type, w.typ) {
			t.Errorf("field %d (%s) type = %v, want %v", i, f.Name, f.Type, w.typ)
		}
		if f.Nullable != w.nullable {
			t.Errorf("field %d (%s) nullable = %v, want %v", i, f.Name, f.Nullable, w.nullable)
		}
	}
}
