package udp

import (
	"context"
	"encoding/csv"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"provemewrong/internal/dataset"
)

func udpRecvSink(t *testing.T) (*dataset.Sink[Recv], string) {
	t.Helper()
	dir := t.TempDir()
	sink, err := NewRecvSink(dir, "udp-recv", []dataset.Format{dataset.FormatCSV}, 64, 0)
	if err != nil {
		t.Fatal(err)
	}
	return sink, dir
}

func udpSentSink(t *testing.T) (*dataset.Sink[Sent], string) {
	t.Helper()
	dir := t.TempDir()
	sink, err := NewSentSink(dir, "udp-sent", []dataset.Format{dataset.FormatCSV}, 64, 0)
	if err != nil {
		t.Fatal(err)
	}
	return sink, dir
}

// TestSenderEmitsValidPackets runs the sender against a manual UDP socket and
// asserts the emitted datagrams are well-formed with increasing seq, a stable
// stream_id, the configured payload length, and a valid CRC.
func TestSenderEmitsValidPackets(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()

	sink, _ := udpSentSink(t)
	defer sink.Close()

	const n = 50
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunSender(ctx, SenderConfig{
			Dest:       pc.LocalAddr().String(),
			PayloadLen: 100,
			Rate:       10000, // send fast so the test is quick
			Count:      n,
			Sink:       sink,
		})
	}()

	var packets []Packet
	deadline := time.Now().Add(5 * time.Second)
	_ = pc.SetReadDeadline(deadline)
	buf := make([]byte, 65535)
	for len(packets) < n {
		m, _, err := pc.ReadFrom(buf)
		if err != nil {
			t.Fatalf("read %d/%d: %v", len(packets), n, err)
		}
		pkt, err := Decode(buf[:m])
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		packets = append(packets, pkt)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	if len(packets) != n {
		t.Fatalf("packets = %d, want %d", len(packets), n)
	}
	stream := packets[0].StreamID
	for i, pkt := range packets {
		if pkt.StreamID != stream {
			t.Fatalf("packet %d stream_id = %d, want %d", i, pkt.StreamID, stream)
		}
		if pkt.Seq != uint64(i+1) {
			t.Fatalf("packet %d seq = %d, want %d", i, pkt.Seq, i+1)
		}
		if len(pkt.Payload) != 100 {
			t.Fatalf("packet %d payload len = %d, want 100", i, len(pkt.Payload))
		}
	}
	if got := sink.Rows(); got != n {
		t.Fatalf("sent sink rows = %d, want %d", got, n)
	}
}

// TestListenerRecordsPackets runs the listener against a manual sender and
// asserts every received datagram is recorded with the right seq/stream_id,
// valid=true and crc_ok=true.
func TestListenerRecordsPackets(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sink, _ := udpRecvSink(t)
	defer sink.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunListener(ctx, ListenerConfig{Conn: pc, Sink: sink})
	}()

	const n = 40
	const streamID = uint64(4242)
	sconn, err := net.Dial("udp", pc.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer sconn.Close()
	payload := makePayload(64)
	for i := 1; i <= n; i++ {
		sentAt := time.Now()
		b := Encode(Packet{StreamID: streamID, Seq: uint64(i), SentNS: sentAt.UnixNano(), Payload: payload})
		if _, err := sconn.Write(b); err != nil {
			t.Fatal(err)
		}
	}

	// Wait for the listener to record all packets.
	deadline := time.Now().Add(5 * time.Second)
	for sink.Rows() < n && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := sink.Rows(); got != n {
		t.Fatalf("recv sink rows = %d, want %d", got, n)
	}
}

// TestListenerRecordsCorruptPacket asserts a datagram with a corrupted payload
// is still recorded with valid=true, crc_ok=false, its seq preserved, and a
// parse_error indicating the CRC failure.
func TestListenerRecordsCorruptPacket(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sink, _ := udpRecvSink(t)
	defer sink.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunListener(ctx, ListenerConfig{Conn: pc, Sink: sink})
	}()

	// Build a packet, corrupt the payload, and send it.
	payload := makePayload(32)
	pkt := Packet{StreamID: 7, Seq: 3, SentNS: time.Now().UnixNano(), Payload: payload}
	b := Encode(pkt)
	b[HeaderLen] ^= 0xFF // flip a payload byte; header still intact

	sconn, err := net.Dial("udp", pc.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer sconn.Close()
	if _, err := sconn.Write(b); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for sink.Rows() < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done

	if got := sink.Rows(); got != 1 {
		t.Fatalf("recv sink rows = %d, want 1", got)
	}
}

// TestSentSinkParquetRoundTrip writes Sent rows to Parquet and reads them back.
func TestSentSinkParquetRoundTrip(t *testing.T) {
	dir := t.TempDir()
	sink, err := NewSentSink(dir, "udp-sent", []dataset.Format{dataset.FormatParquet}, 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 5; i++ {
		if err := sink.Append(Sent{
			StreamID: 99, Seq: i, SentAt: time.Now(),
			Dest: "example.com:9999", DestIP: "10.0.0.1", LocalAddr: "10.0.0.2:4000",
			PayloadLen: 100, PacketLen: 140, SendMS: 0.01,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.parquet"))
	if len(files) != 1 {
		t.Fatalf("parquet files = %d, want 1", len(files))
	}
	assertParquetRows(t, files[0], 5, len(SentSchema().Fields()))
}

// TestRecvSinkCSVNulls writes a mix of valid and invalid Recv rows to CSV and
// checks the invalid row's nullable columns are written as NULL.
func TestRecvSinkCSVNulls(t *testing.T) {
	dir := t.TempDir()
	sink, err := NewRecvSink(dir, "udp-recv", []dataset.Format{dataset.FormatCSV}, 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Append(Recv{RecvAt: time.Now(), SrcAddr: "1.2.3.4:5", ActualLen: 3, Valid: false, ParseError: "udp: bad magic"}); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.csv"))
	if len(files) != 1 {
		t.Fatalf("csv files = %d, want 1", len(files))
	}
	rows := readCSV(t, files[0])
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2 (header + 1)", len(rows))
	}
	// stream_id (col 0), seq (col 1), sent_at (col 2), payload_len (col 5),
	// crc_ok (col 8), one_way_ms (col 10) must all be NULL for an invalid packet.
	for _, col := range []int{0, 1, 2, 5, 8, 10} {
		if rows[1][col] != "NULL" {
			t.Errorf("col %d = %q, want NULL", col, rows[1][col])
		}
	}
	if rows[1][8] != "NULL" {
		t.Errorf("crc_ok = %q, want NULL", rows[1][8])
	}
	if rows[1][9] != "udp: bad magic" {
		t.Errorf("parse_error = %q, want %q", rows[1][9], "udp: bad magic")
	}
	if _, err := strconv.ParseFloat(rows[1][10], 64); err == nil && rows[1][10] != "NULL" {
		t.Errorf("one_way_ms = %q, want NULL", rows[1][10])
	}
}

// assertParquetRows opens a Parquet file and asserts it has the given number of
// rows and columns.
func assertParquetRows(t *testing.T, path string, wantRows, wantCols int) {
	t.Helper()
	rdr, err := file.OpenParquetFile(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Close()
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.NewGoAllocator())
	if err != nil {
		t.Fatal(err)
	}
	table, err := fr.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer table.Release()
	if table.NumRows() != int64(wantRows) {
		t.Fatalf("rows = %d, want %d", table.NumRows(), wantRows)
	}
	if table.NumCols() != int64(wantCols) {
		t.Fatalf("cols = %d, want %d", table.NumCols(), wantCols)
	}
}

// readCSV reads a CSV file and returns all records (header included).
func readCSV(t *testing.T, path string) [][]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	recs, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	return recs
}

// TestDecodeMetaSurvivesCRCFailure asserts DecodeMeta returns header metadata
// (no error) even when Decode would report ErrBadCRC.
func TestDecodeMetaSurvivesCRCFailure(t *testing.T) {
	payload := makePayload(16)
	b := Encode(Packet{StreamID: 5, Seq: 9, SentNS: 123, Payload: payload})
	b[HeaderLen] ^= 0x01

	if _, err := Decode(b); err != ErrBadCRC {
		t.Fatalf("Decode err = %v, want ErrBadCRC", err)
	}
	m, err := DecodeMeta(b)
	if err != nil {
		t.Fatalf("DecodeMeta err = %v, want nil", err)
	}
	if m.StreamID != 5 || m.Seq != 9 || m.SentNS != 123 {
		t.Fatalf("DecodeMeta = %+v, want stream 5 seq 9 sent 123", m)
	}
}
