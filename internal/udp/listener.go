package udp

import (
	"context"
	"fmt"
	"hash/crc32"
	"log"
	"net"
	"time"

	"provemewrong/internal/dataset"
)

// ListenerConfig configures one UDP listener. It records every datagram it
// receives — including ones that fail to parse or fail the CRC — so packet loss,
// out-of-order delivery, duplicates, corruption, and stray traffic are all
// observable in the dataset.
type ListenerConfig struct {
	Addr       string         // [HOST:]PORT to bind
	Conn       net.PacketConn // optional pre-bound socket (used by tests); if set, Addr is ignored
	BufferSize int            // SO_RCVBUF bytes; 0 = OS default
	Sink       *dataset.Sink[Recv]
	Verbose    bool
}

// RunListener binds a UDP socket (or uses cfg.Conn) and records each received
// datagram until ctx is cancelled.
func RunListener(ctx context.Context, cfg ListenerConfig) error {
	var pc net.PacketConn
	var err error
	if cfg.Conn != nil {
		pc = cfg.Conn
	} else {
		pc, err = net.ListenPacket("udp", cfg.Addr)
		if err != nil {
			return fmt.Errorf("udp listener: %q: %w", cfg.Addr, err)
		}
		defer pc.Close()
	}

	if cfg.BufferSize > 0 {
		if uc, ok := pc.(*net.UDPConn); ok {
			if err := uc.SetReadBuffer(cfg.BufferSize); err != nil {
				log.Printf("udp listener: set read buffer: %v", err)
			}
		}
	}

	// Unblock ReadFrom when ctx is cancelled (closing the socket makes the
	// blocking read return immediately).
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			pc.Close()
		case <-done:
		}
	}()
	defer close(done)

	logf := func(format string, args ...any) {
		if cfg.Verbose {
			log.Printf(format, args...)
		}
	}

	buf := make([]byte, 65535) // largest possible UDP datagram
	for {
		n, src, err := pc.ReadFrom(buf)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("udp listener: read: %w", err)
		}
		recv := buildRecv(buf[:n], src)
		if err := cfg.Sink.Append(recv); err != nil {
			return err
		}
		logf("udp recv src=%s len=%d seq=%d stream=%d valid=%v", src, n, recv.Seq, recv.StreamID, recv.Valid)
	}
}

// buildRecv turns one received datagram into a Recv row, recovering header
// metadata (stream_id/seq/sent_at) even when the payload CRC fails.
func buildRecv(b []byte, src net.Addr) Recv {
	r := Recv{
		RecvAt:    time.Now(),
		SrcAddr:   src.String(),
		ActualLen: int32(len(b)),
		Valid:     false,
	}
	meta, err := DecodeMeta(b)
	if err != nil {
		r.ParseError = err.Error()
		return r
	}
	r.Valid = true
	r.StreamID = meta.StreamID
	r.Seq = meta.Seq
	r.SentAt = time.Unix(0, meta.SentNS)
	r.PayloadLen = int32(meta.PayloadLen)
	r.CRCOK = crc32.Checksum(meta.Payload, crcTable) == meta.CRC
	if !r.CRCOK {
		r.ParseError = ErrBadCRC.Error()
	}
	if !r.SentAt.IsZero() {
		r.OneWayMS = float64(r.RecvAt.Sub(r.SentAt)) / float64(time.Millisecond)
	}
	return r
}
