package udp

import (
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"provemewrong/internal/dataset"
)

// NewSentSink creates a dataset.Sink that writes udp.Sent rows (the sender's
// record of each transmitted packet).
func NewSentSink(dir, base string, formats []dataset.Format, batchSize int, maxFileSize int64) (*dataset.Sink[Sent], error) {
	return dataset.NewSink(dir, base, formats, batchSize, maxFileSize, func() dataset.Appender[Sent] {
		return newSentAppender(memory.NewGoAllocator(), SentSchema())
	})
}

// NewRecvSink creates a dataset.Sink that writes udp.Recv rows (the listener's
// record of each received datagram).
func NewRecvSink(dir, base string, formats []dataset.Format, batchSize int, maxFileSize int64) (*dataset.Sink[Recv], error) {
	return dataset.NewSink(dir, base, formats, batchSize, maxFileSize, func() dataset.Appender[Recv] {
		return newRecvAppender(memory.NewGoAllocator(), RecvSchema())
	})
}

// sentAppender accumulates udp.Sent rows into Arrow builders.
type sentAppender struct {
	sc *arrow.Schema
	n  int

	streamID   *array.Uint64Builder
	seq        *array.Uint64Builder
	sentAt     *array.TimestampBuilder
	dest       *array.StringBuilder
	destIP     *array.StringBuilder
	localAddr  *array.StringBuilder
	payloadLen *array.Int32Builder
	packetLen  *array.Int32Builder
	sendMS     *array.Float64Builder
	sendError  *array.StringBuilder
}

func newSentAppender(mem memory.Allocator, sc *arrow.Schema) *sentAppender {
	ts := &arrow.TimestampType{Unit: arrow.Nanosecond}
	return &sentAppender{
		sc:         sc,
		streamID:   array.NewUint64Builder(mem),
		seq:        array.NewUint64Builder(mem),
		sentAt:     array.NewTimestampBuilder(mem, ts),
		dest:       array.NewStringBuilder(mem),
		destIP:     array.NewStringBuilder(mem),
		localAddr:  array.NewStringBuilder(mem),
		payloadLen: array.NewInt32Builder(mem),
		packetLen:  array.NewInt32Builder(mem),
		sendMS:     array.NewFloat64Builder(mem),
		sendError:  array.NewStringBuilder(mem),
	}
}

func (a *sentAppender) Schema() *arrow.Schema { return a.sc }
func (a *sentAppender) Append(s Sent) {
	a.streamID.Append(s.StreamID)
	a.seq.Append(s.Seq)
	a.sentAt.Append(arrow.Timestamp(s.SentAt.UnixNano()))
	a.dest.Append(s.Dest)
	appendStr(a.destIP, s.DestIP)
	appendStr(a.localAddr, s.LocalAddr)
	a.payloadLen.Append(s.PayloadLen)
	a.packetLen.Append(s.PacketLen)
	a.sendMS.Append(s.SendMS)
	appendStr(a.sendError, s.SendError)
	a.n++
}
func (a *sentAppender) Len() int { return a.n }
func (a *sentAppender) Build() arrow.Record {
	rec := array.NewRecord(a.sc, []arrow.Array{
		a.streamID.NewArray(), a.seq.NewArray(), a.sentAt.NewArray(),
		a.dest.NewArray(), a.destIP.NewArray(), a.localAddr.NewArray(),
		a.payloadLen.NewArray(), a.packetLen.NewArray(), a.sendMS.NewArray(),
		a.sendError.NewArray(),
	}, int64(a.n))
	a.n = 0
	return rec
}

// recvAppender accumulates udp.Recv rows into Arrow builders.
type recvAppender struct {
	sc *arrow.Schema
	n  int

	streamID   *array.Uint64Builder
	seq        *array.Uint64Builder
	sentAt     *array.TimestampBuilder
	recvAt     *array.TimestampBuilder
	srcAddr    *array.StringBuilder
	payloadLen *array.Int32Builder
	actualLen  *array.Int32Builder
	valid      *array.BooleanBuilder
	crcOK      *array.BooleanBuilder
	parseError *array.StringBuilder
	oneWayMS   *array.Float64Builder
}

func newRecvAppender(mem memory.Allocator, sc *arrow.Schema) *recvAppender {
	ts := &arrow.TimestampType{Unit: arrow.Nanosecond}
	return &recvAppender{
		sc:         sc,
		streamID:   array.NewUint64Builder(mem),
		seq:        array.NewUint64Builder(mem),
		sentAt:     array.NewTimestampBuilder(mem, ts),
		recvAt:     array.NewTimestampBuilder(mem, ts),
		srcAddr:    array.NewStringBuilder(mem),
		payloadLen: array.NewInt32Builder(mem),
		actualLen:  array.NewInt32Builder(mem),
		valid:      array.NewBooleanBuilder(mem),
		crcOK:      array.NewBooleanBuilder(mem),
		parseError: array.NewStringBuilder(mem),
		oneWayMS:   array.NewFloat64Builder(mem),
	}
}

func (a *recvAppender) Schema() *arrow.Schema { return a.sc }
func (a *recvAppender) Append(r Recv) {
	if r.Valid {
		a.streamID.Append(r.StreamID)
	} else {
		a.streamID.AppendNull()
	}
	if r.Valid {
		a.seq.Append(r.Seq)
	} else {
		a.seq.AppendNull()
	}
	if r.Valid {
		a.sentAt.Append(arrow.Timestamp(r.SentAt.UnixNano()))
	} else {
		a.sentAt.AppendNull()
	}
	a.recvAt.Append(arrow.Timestamp(r.RecvAt.UnixNano()))
	a.srcAddr.Append(r.SrcAddr)
	if r.Valid {
		a.payloadLen.Append(r.PayloadLen)
	} else {
		a.payloadLen.AppendNull()
	}
	a.actualLen.Append(r.ActualLen)
	a.valid.Append(r.Valid)
	if r.Valid {
		a.crcOK.Append(r.CRCOK)
	} else {
		a.crcOK.AppendNull()
	}
	appendStr(a.parseError, r.ParseError)
	if r.Valid && !r.SentAt.IsZero() {
		a.oneWayMS.Append(r.OneWayMS)
	} else {
		a.oneWayMS.AppendNull()
	}
	a.n++
}
func (a *recvAppender) Len() int { return a.n }
func (a *recvAppender) Build() arrow.Record {
	rec := array.NewRecord(a.sc, []arrow.Array{
		a.streamID.NewArray(), a.seq.NewArray(), a.sentAt.NewArray(),
		a.recvAt.NewArray(), a.srcAddr.NewArray(), a.payloadLen.NewArray(),
		a.actualLen.NewArray(), a.valid.NewArray(), a.crcOK.NewArray(),
		a.parseError.NewArray(), a.oneWayMS.NewArray(),
	}, int64(a.n))
	a.n = 0
	return rec
}

// appendStr appends s to b, or a null when s is empty.
func appendStr(b *array.StringBuilder, s string) {
	if s != "" {
		b.Append(s)
	} else {
		b.AppendNull()
	}
}
