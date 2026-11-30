package dataset

import (
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"provemewrong/internal/probe"
)

// ProbeSink is a Sink specialized for probe.Result values (the TCP probe
// record).
type ProbeSink = Sink[*probe.Result]

// NewProbeSink creates a Sink that writes probe.Result values to CSV and/or
// Parquet.
func NewProbeSink(dir, base string, formats []Format, batchSize int, maxFileSize int64) (*ProbeSink, error) {
	return NewSink(dir, base, formats, batchSize, maxFileSize, func() Appender[*probe.Result] {
		return newAppender(memory.NewGoAllocator(), Schema())
	})
}

// appender accumulates probe.Result rows into Arrow builders.
type appender struct {
	mem memory.Allocator
	sc  *arrow.Schema
	n   int

	testID     *array.Int64Builder
	startedAt  *array.TimestampBuilder
	hostname   *array.StringBuilder
	port       *array.Int32Builder
	scheme     *array.StringBuilder
	attemptSeq *array.Int32Builder
	ip         *array.StringBuilder
	localAddr  *array.StringBuilder

	dnsMS       *array.Float64Builder
	dnsError    *array.StringBuilder
	resolvedIPs *array.StringBuilder
	dnsServer   *array.StringBuilder
	dnsRCode    *array.StringBuilder
	dnsAttempts *array.Int32Builder

	tcpMS  *array.Float64Builder
	tcpErr *array.StringBuilder

	tlsMS      *array.Float64Builder
	tlsErr     *array.StringBuilder
	tlsVersion *array.StringBuilder
	tlsCipher  *array.StringBuilder
	tlsALPN    *array.StringBuilder

	probeSent  *array.BooleanBuilder
	ttfbMS     *array.Float64Builder
	httpStatus *array.Int32Builder
	httpReadMS *array.Float64Builder
	probeErr   *array.StringBuilder

	closeMS  *array.Float64Builder
	closeErr *array.StringBuilder

	totalMS *array.Float64Builder
}

// Schema, Append, Len and Build satisfy the Appender[*probe.Result] interface.
func (a *appender) Schema() *arrow.Schema { return a.sc }
func (a *appender) Append(res *probe.Result) {
	a.appendResult(res)
}
func (a *appender) Len() int            { return a.n }
func (a *appender) Build() arrow.Record { return a.build() }

func newAppender(mem memory.Allocator, sc *arrow.Schema) *appender {
	ts := &arrow.TimestampType{Unit: arrow.Nanosecond}
	return &appender{
		mem: mem, sc: sc,
		testID:      array.NewInt64Builder(mem),
		startedAt:   array.NewTimestampBuilder(mem, ts),
		hostname:    array.NewStringBuilder(mem),
		port:        array.NewInt32Builder(mem),
		scheme:      array.NewStringBuilder(mem),
		attemptSeq:  array.NewInt32Builder(mem),
		ip:          array.NewStringBuilder(mem),
		localAddr:   array.NewStringBuilder(mem),
		dnsMS:       array.NewFloat64Builder(mem),
		dnsError:    array.NewStringBuilder(mem),
		resolvedIPs: array.NewStringBuilder(mem),
		dnsServer:   array.NewStringBuilder(mem),
		dnsRCode:    array.NewStringBuilder(mem),
		dnsAttempts: array.NewInt32Builder(mem),
		tcpMS:       array.NewFloat64Builder(mem),
		tcpErr:      array.NewStringBuilder(mem),
		tlsMS:       array.NewFloat64Builder(mem),
		tlsErr:      array.NewStringBuilder(mem),
		tlsVersion:  array.NewStringBuilder(mem),
		tlsCipher:   array.NewStringBuilder(mem),
		tlsALPN:     array.NewStringBuilder(mem),
		probeSent:   array.NewBooleanBuilder(mem),
		ttfbMS:      array.NewFloat64Builder(mem),
		httpStatus:  array.NewInt32Builder(mem),
		httpReadMS:  array.NewFloat64Builder(mem),
		probeErr:    array.NewStringBuilder(mem),
		closeMS:     array.NewFloat64Builder(mem),
		closeErr:    array.NewStringBuilder(mem),
		totalMS:     array.NewFloat64Builder(mem),
	}
}

func (a *appender) appendResult(res *probe.Result) {
	port, _ := strconv.Atoi(res.Port)
	total := float64(res.Total) / float64(time.Millisecond)
	startedAt := arrow.Timestamp(res.StartedAt.UnixNano())

	var resolved []string
	for _, ip := range res.ResolvedIPs {
		resolved = append(resolved, ip.String())
	}
	resolvedStr := strings.Join(resolved, ",")

	dnsStr := res.DNSServer

	rows := res.Attempts
	if len(rows) == 0 {
		// DNS failure (or empty resolution): emit one row with no attempt data.
		a.appendRow(startedAt, total, res, dnsStr, resolvedStr, nil, port)
		return
	}
	for i := range rows {
		a.appendRow(startedAt, total, res, dnsStr, resolvedStr, &rows[i], port)
	}
}

func (a *appender) appendRow(startedAt arrow.Timestamp, total float64, res *probe.Result, dnsStr, resolvedStr string, att *probe.Attempt, port int) {
	base := []array.Builder{
		a.testID, a.startedAt, a.hostname, a.port, a.scheme, a.attemptSeq,
		a.ip, a.localAddr, a.dnsMS, a.dnsError, a.resolvedIPs, a.dnsServer,
		a.dnsRCode, a.dnsAttempts,
		a.tcpMS, a.tcpErr, a.tlsMS, a.tlsErr, a.tlsVersion, a.tlsCipher,
		a.tlsALPN, a.probeSent, a.ttfbMS, a.httpStatus, a.httpReadMS,
		a.probeErr, a.closeMS, a.closeErr, a.totalMS,
	}
	if len(base) != len(a.sc.Fields()) {
		panic("dataset: appender field mismatch")
	}

	a.testID.Append(res.TestID)
	a.startedAt.Append(startedAt)
	a.hostname.Append(res.Host)
	a.port.Append(int32(port))
	a.scheme.Append(string(res.Scheme))
	if dnsStr != "" {
		a.dnsServer.Append(dnsStr)
	} else {
		a.dnsServer.AppendNull()
	}
	a.totalMS.Append(total)

	if res.DNSRan {
		a.dnsMS.Append(res.DNSMS)
		if res.DNSError != "" {
			a.dnsError.Append(res.DNSError)
		} else {
			a.dnsError.AppendNull()
		}
		if res.DNSRCode != "" {
			a.dnsRCode.Append(res.DNSRCode)
		} else {
			a.dnsRCode.AppendNull()
		}
		if res.DNSAttempts > 0 {
			a.dnsAttempts.Append(int32(res.DNSAttempts))
		} else {
			a.dnsAttempts.AppendNull()
		}
	} else {
		a.dnsMS.AppendNull()
		a.dnsError.AppendNull()
		a.dnsRCode.AppendNull()
		a.dnsAttempts.AppendNull()
	}
	if resolvedStr != "" {
		a.resolvedIPs.Append(resolvedStr)
	} else {
		a.resolvedIPs.AppendNull()
	}

	if att == nil {
		a.attemptSeq.Append(0)
		a.ip.AppendNull()
		a.localAddr.AppendNull()
		a.tcpMS.AppendNull()
		a.tcpErr.AppendNull()
		a.tlsMS.AppendNull()
		a.tlsErr.AppendNull()
		a.tlsVersion.AppendNull()
		a.tlsCipher.AppendNull()
		a.tlsALPN.AppendNull()
		a.probeSent.Append(false)
		a.ttfbMS.AppendNull()
		a.httpStatus.AppendNull()
		a.httpReadMS.AppendNull()
		a.probeErr.AppendNull()
		a.closeMS.AppendNull()
		a.closeErr.AppendNull()
		a.n++
		return
	}

	a.attemptSeq.Append(int32(att.Seq))
	if att.IP.IsValid() {
		a.ip.Append(att.IP.String())
	} else {
		a.ip.AppendNull()
	}
	if att.LocalAddr != "" {
		a.localAddr.Append(att.LocalAddr)
	} else {
		a.localAddr.AppendNull()
	}

	appendDur := func(b *array.Float64Builder, ran bool, v float64) {
		if ran {
			b.Append(v)
		} else {
			b.AppendNull()
		}
	}
	appendStr := func(b *array.StringBuilder, s string) {
		if s != "" {
			b.Append(s)
		} else {
			b.AppendNull()
		}
	}

	appendDur(a.tcpMS, true, att.TCPMS)
	appendStr(a.tcpErr, att.TCPError)

	ranTLS := att.TLSError != "" || att.TLSMS > 0 || att.TLSVersion != ""
	appendDur(a.tlsMS, ranTLS, att.TLSMS)
	appendStr(a.tlsErr, att.TLSError)
	appendStr(a.tlsVersion, att.TLSVersion)
	appendStr(a.tlsCipher, att.TLSCipher)
	appendStr(a.tlsALPN, att.TLSALPN)

	a.probeSent.Append(att.ProbeSent)
	appendDur(a.ttfbMS, att.ProbeSent, att.TTFBMS)
	if att.ProbeSent && att.HTTPStatus > 0 {
		a.httpStatus.Append(int32(att.HTTPStatus))
	} else {
		a.httpStatus.AppendNull()
	}
	appendDur(a.httpReadMS, att.ProbeSent && att.HTTPReadMS > 0, att.HTTPReadMS)
	appendStr(a.probeErr, att.ProbeError)

	appendDur(a.closeMS, att.Closed, att.CloseMS)
	appendStr(a.closeErr, att.CloseError)
	a.n++
}

// build materializes the current batch as a Record and resets all builders.
func (a *appender) build() arrow.Record {
	arrays := []arrow.Array{
		a.testID.NewArray(), a.startedAt.NewArray(), a.hostname.NewArray(),
		a.port.NewArray(), a.scheme.NewArray(), a.attemptSeq.NewArray(),
		a.ip.NewArray(), a.localAddr.NewArray(), a.dnsMS.NewArray(),
		a.dnsError.NewArray(), a.resolvedIPs.NewArray(), a.dnsServer.NewArray(),
		a.dnsRCode.NewArray(), a.dnsAttempts.NewArray(),
		a.tcpMS.NewArray(), a.tcpErr.NewArray(), a.tlsMS.NewArray(),
		a.tlsErr.NewArray(), a.tlsVersion.NewArray(), a.tlsCipher.NewArray(),
		a.tlsALPN.NewArray(), a.probeSent.NewArray(), a.ttfbMS.NewArray(),
		a.httpStatus.NewArray(), a.httpReadMS.NewArray(), a.probeErr.NewArray(),
		a.closeMS.NewArray(), a.closeErr.NewArray(), a.totalMS.NewArray(),
	}
	rec := array.NewRecord(a.sc, arrays, int64(a.n))
	a.n = 0
	return rec
}
