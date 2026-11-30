package udp

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"time"

	"provemewrong/internal/dataset"
)

// SenderConfig configures one UDP sending stream. Each sender generates its own
// random stream_id, so (stream_id, seq) uniquely identifies every packet it
// emits and the listener can group arrivals per stream for loss analysis.
type SenderConfig struct {
	Dest       string        // host:port to send to
	PayloadLen int           // payload bytes per packet (1..MaxPayloadLen)
	Rate       float64       // packets per second
	Jitter     time.Duration // random extra delay in [0,J) added to each interval
	Count      int64         // total packets to send; 0 = unlimited
	BufferSize int           // SO_SNDBUF bytes; 0 = OS default
	Sink       *dataset.Sink[Sent]
	Verbose    bool
}

// RunSender sends UDP packets to cfg.Dest until ctx is cancelled or Count
// packets have been sent. Each transmitted packet is recorded to cfg.Sink.
func RunSender(ctx context.Context, cfg SenderConfig) error {
	host, port, err := net.SplitHostPort(cfg.Dest)
	if err != nil {
		return fmt.Errorf("udp sender: %q: %w", cfg.Dest, err)
	}

	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return fmt.Errorf("udp sender: resolve %q: %w", host, err)
	}
	if len(ips) == 0 {
		return fmt.Errorf("udp sender: no addresses for %q", host)
	}
	ip := ips[0]
	raddr := net.JoinHostPort(ip.String(), port)

	conn, err := net.Dial("udp", raddr)
	if err != nil {
		return fmt.Errorf("udp sender: dial %s: %w", raddr, err)
	}
	defer conn.Close()

	if cfg.BufferSize > 0 {
		if uc, ok := conn.(*net.UDPConn); ok {
			if err := uc.SetWriteBuffer(cfg.BufferSize); err != nil {
				log.Printf("udp sender: set write buffer: %v", err)
			}
		}
	}

	streamID, err := randomUint64()
	if err != nil {
		return fmt.Errorf("udp sender: stream id: %w", err)
	}
	payload := makePayload(cfg.PayloadLen)
	localAddr := conn.LocalAddr().String()

	logf := func(format string, args ...any) {
		if cfg.Verbose {
			log.Printf(format, args...)
		}
	}

	var seq uint64
	period := time.Duration(float64(time.Second) / cfg.Rate)

	for ctx.Err() == nil {
		if cfg.Count > 0 && int64(seq) >= cfg.Count {
			break
		}
		seq++
		sentAt := time.Now()
		b := Encode(Packet{StreamID: streamID, Seq: seq, SentNS: sentAt.UnixNano(), Payload: payload})

		t0 := time.Now()
		_, werr := conn.Write(b)
		sendMS := float64(time.Since(t0)) / float64(time.Millisecond)
		sendErr := ""
		if werr != nil {
			sendErr = werr.Error()
		}

		sent := Sent{
			StreamID:   streamID,
			Seq:        seq,
			SentAt:     sentAt,
			Dest:       cfg.Dest,
			DestIP:     ip.String(),
			LocalAddr:  localAddr,
			PayloadLen: int32(cfg.PayloadLen),
			PacketLen:  int32(HeaderLen + cfg.PayloadLen),
			SendMS:     sendMS,
			SendError:  sendErr,
		}
		if err := cfg.Sink.Append(sent); err != nil {
			return err
		}
		logf("udp send dest=%s seq=%d stream=%d", cfg.Dest, seq, streamID)

		delay := period
		if cfg.Jitter > 0 {
			delay += time.Duration(rand.Int64N(int64(cfg.Jitter)))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
	return nil
}

// makePayload fills a deterministic, non-zero payload so the CRC is stable and
// content is non-trivial (e.g. not all-zero, which some links compress).
func makePayload(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i * 31)
	}
	return b
}

// randomUint64 returns a cryptographically-random uint64 (used for stream_id).
func randomUint64() (uint64, error) {
	var b [8]byte
	if _, err := crand.Read(b[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(b[:]), nil
}
