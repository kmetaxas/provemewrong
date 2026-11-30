// Command provemewrong continuously probes TCP/TLS endpoints, measures each
// connection phase with strict separation (DNS ≠ TCP ≠ TLS), and writes a
// CSV/Parquet dataset for offline analysis.
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/alecthomas/kong"

	"provemewrong/internal/daemon"
	"provemewrong/internal/dataset"
	"provemewrong/internal/probe"
	"provemewrong/internal/udp"
)

// version is overridable via -ldflags "-X main.version=...".
var version = "0.1.0"

var cli struct {
	Endpoints []string      `name:"endpoint" help:"Endpoint to monitor: [tcp://|tls://]HOST:PORT. Repeatable and comma-separable."`
	Scheme    string        `help:"Default scheme when an endpoint has no scheme prefix (one of: tcp, tls)" enum:"tcp,tls" default:"tls"`
	HTTP      bool          `help:"After connect/handshake send an HTTP/1.1 HEAD request; measures ttfb_ms, http_read_ms and http_status"`
	Interval  time.Duration `help:"Time between tests per endpoint" default:"1s"`
	Jitter    time.Duration `help:"Random extra delay in [0,J) added to each interval (avoids lockstep sampling)" default:"0"`
	Duration  time.Duration `help:"Stop after this long (0 = run until stopped)" default:"0"`
	Once      bool          `help:"Run one test per endpoint and exit (cron-friendly)"`

	OutputDir   string   `name:"output" help:"Directory for dataset files" default:"./data" type:"path"`
	Format      []string `help:"Output format(s), may be given multiple times (one of: csv, parquet)" enum:"csv,parquet" default:"csv"`
	BatchSize   int      `help:"Rows buffered in memory before flushing to disk" default:"256"`
	MaxFileSize int64    `help:"Rotate the output file after this many bytes (0 = never rotate)" default:"0"`

	Resolver    string `help:"DNS resolver (one of: dnsx, system)" enum:"dnsx,system" default:"dnsx"`
	DNSServer   string `help:"Pin DNS queries to this server (host[:port]); default: /etc/resolv.conf nameservers"`
	DNSAttempts int    `help:"DNS query rounds before giving up (1 = no retry); dnsx only" default:"1"`
	DNSTCP      bool   `name:"dns-tcp" help:"Send DNS queries over TCP only (dnsx only); useful when UDP packets are being dropped"`
	Family      string `help:"IP family to connect over (one of: any, v4, v6)" enum:"any,v4,v6" default:"any"`
	ServerName  string `help:"TLS SNI override (default: the endpoint host)"`
	Insecure    bool   `help:"Skip TLS certificate verification (diagnostics only)"`

	DNSTimeout     time.Duration `help:"Per-query DNS deadline (applied directly; no hidden resolver timeout)" default:"3s"`
	ConnectTimeout time.Duration `help:"Per-attempt TCP connect budget" default:"3s"`
	TLSTimeout     time.Duration `help:"Per-attempt TLS handshake budget" default:"5s"`
	ProbeTimeout   time.Duration `help:"HTTP probe read/write budget" default:"10s"`
	TestTimeout    time.Duration `help:"Total budget for one test" default:"20s"`

	UDPListen string        `name:"udp-listen" help:"Listen for provemewrong UDP packets on [HOST:]PORT and record arrivals (UDP listener mode)"`
	UDPSend   []string      `name:"udp-send" help:"Send UDP packets to HOST:PORT (repeatable, comma-separable; UDP sender mode)"`
	UDPSize   int           `name:"udp-size" help:"UDP payload size in bytes (1..65507)" default:"100"`
	UDPRate   float64       `name:"udp-rate" help:"UDP send rate in packets per second" default:"10"`
	UDPJitter time.Duration `name:"udp-jitter" help:"Random extra delay in [0,J) added to each UDP send" default:"0"`
	UDPCount  int64         `name:"udp-count" help:"Total packets to send per endpoint (0 = unlimited)" default:"0"`
	UDPBuffer int           `name:"udp-buffer" help:"Socket SO_SNDBUF/SO_RCVBUF bytes (0 = OS default)" default:"0"`

	Verbose bool `help:"Log every test to stderr"`
	Version bool `help:"Print version and exit"`
}

type endpoint struct {
	host, port string
	scheme     probe.Scheme
}

func parseEndpoint(s string, defaultScheme probe.Scheme) (endpoint, error) {
	scheme := defaultScheme
	rest := s
	if i := strings.Index(s, "://"); i >= 0 {
		switch strings.ToLower(s[:i]) {
		case "tcp":
			scheme = probe.SchemeTCP
		case "tls", "https":
			scheme = probe.SchemeTLS
		default:
			return endpoint{}, fmt.Errorf("endpoint %q: unknown scheme %q", s, s[:i])
		}
		rest = s[i+3:]
	}
	host, port, err := net.SplitHostPort(rest)
	if err != nil {
		return endpoint{}, fmt.Errorf("endpoint %q: expected HOST:PORT: %w", s, err)
	}
	if _, err := strconv.Atoi(port); err != nil {
		return endpoint{}, fmt.Errorf("endpoint %q: port %q is not numeric", s, port)
	}
	return endpoint{host: host, port: port, scheme: scheme}, nil
}

func main() {
	kong.Parse(&cli,
		kong.Name("provemewrong"),
		kong.Description("Continuously probe TCP/TLS endpoints and record per-phase timing datasets (DNS, TCP connect, TLS handshake, TTFB, close) to CSV/Parquet."),
		kong.UsageOnError(),
	)
	if cli.Version {
		fmt.Println("provemewrong", version)
		return
	}

	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	defaultScheme := probe.Scheme(cli.Scheme)

	var endpoints []endpoint
	for _, arg := range cli.Endpoints {
		for _, part := range strings.Split(arg, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			ep, err := parseEndpoint(part, defaultScheme)
			if err != nil {
				log.Fatalf("error: %v", err)
			}
			endpoints = append(endpoints, ep)
		}
	}
	udpMode := len(cli.UDPSend) > 0 || cli.UDPListen != ""
	if len(endpoints) == 0 && !udpMode {
		log.Fatal("error: no endpoints given (use --endpoint, --udp-send, or --udp-listen)")
	}

	var formats []dataset.Format
	for _, f := range cli.Format {
		formats = append(formats, dataset.Format(f))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var cfgs []daemon.Config
	var sinks []*dataset.ProbeSink
	for _, ep := range endpoints {
		sink, err := dataset.NewProbeSink(
			cli.OutputDir,
			fmt.Sprintf("provemewrong-%s_%s_%s", ep.scheme, ep.host, ep.port),
			formats, cli.BatchSize, cli.MaxFileSize)
		if err != nil {
			log.Fatalf("error: %v", err)
		}
		sinks = append(sinks, sink)
		cfgs = append(cfgs, daemon.Config{
			Probe: probe.Config{
				Host:         ep.host,
				Port:         ep.port,
				Scheme:       ep.scheme,
				ServerName:   cli.ServerName,
				Insecure:     cli.Insecure,
				Family:       cli.Family,
				HTTP:         cli.HTTP,
				ResolverKind: cli.Resolver,
				DNSServer:    cli.DNSServer,
				DNSAttempts:  cli.DNSAttempts,
				DNSTCP:       cli.DNSTCP,
				Timeouts: probe.Timeouts{
					DNS:     cli.DNSTimeout,
					Connect: cli.ConnectTimeout,
					TLS:     cli.TLSTimeout,
					Probe:   cli.ProbeTimeout,
					Test:    cli.TestTimeout,
				},
			},
			Interval: cli.Interval,
			Jitter:   cli.Jitter,
			Duration: cli.Duration,
			Once:     cli.Once,
			Sink:     sink,
			Verbose:  cli.Verbose,
		})
		log.Printf("monitoring %s://%s:%s -> %s (%s)",
			ep.scheme, ep.host, ep.port, cli.OutputDir, strings.Join(cli.Format, "+"))
	}

	// UDP sender / listener mode.
	var udpSenders []udp.SenderConfig
	var udpListeners []udp.ListenerConfig
	var sentSinks []*dataset.Sink[udp.Sent]
	var recvSinks []*dataset.Sink[udp.Recv]

	if cli.UDPSize < 1 || cli.UDPSize > udp.MaxPayloadLen {
		log.Fatalf("error: --udp-size must be in [1, %d]", udp.MaxPayloadLen)
	}
	if cli.UDPRate <= 0 {
		log.Fatal("error: --udp-rate must be > 0")
	}
	for _, arg := range cli.UDPSend {
		for _, part := range strings.Split(arg, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			if _, _, err := net.SplitHostPort(part); err != nil {
				log.Fatalf("error: --udp-send %q: %v", part, err)
			}
			sink, err := udp.NewSentSink(cli.OutputDir,
				"udp-sent-"+part, formats, cli.BatchSize, cli.MaxFileSize)
			if err != nil {
				log.Fatalf("error: %v", err)
			}
			sentSinks = append(sentSinks, sink)
			udpSenders = append(udpSenders, udp.SenderConfig{
				Dest:       part,
				PayloadLen: cli.UDPSize,
				Rate:       cli.UDPRate,
				Jitter:     cli.UDPJitter,
				Count:      cli.UDPCount,
				BufferSize: cli.UDPBuffer,
				Sink:       sink,
				Verbose:    cli.Verbose,
			})
			log.Printf("udp-send %s (payload=%dB rate=%.1f/s) -> %s (%s)",
				part, cli.UDPSize, cli.UDPRate, cli.OutputDir, strings.Join(cli.Format, "+"))
		}
	}
	if cli.UDPListen != "" {
		addr := cli.UDPListen
		if _, _, err := net.SplitHostPort(addr); err != nil {
			addr = net.JoinHostPort("", addr) // bare PORT -> :PORT (all interfaces)
		}
		sink, err := udp.NewRecvSink(cli.OutputDir, "udp-recv", formats, cli.BatchSize, cli.MaxFileSize)
		if err != nil {
			log.Fatalf("error: %v", err)
		}
		recvSinks = append(recvSinks, sink)
		udpListeners = append(udpListeners, udp.ListenerConfig{
			Addr:       addr,
			BufferSize: cli.UDPBuffer,
			Sink:       sink,
			Verbose:    cli.Verbose,
		})
		log.Printf("udp-listen %s -> %s (%s)", addr, cli.OutputDir, strings.Join(cli.Format, "+"))
	}

	// Run TCP probing and UDP traffic concurrently. Each subsystem is only
	// started when it has work; the first one to finish (normally or with an
	// error) cancels the shared context so the rest shut down cleanly.
	var runners []func(context.Context) error
	if len(cfgs) > 0 {
		runners = append(runners, func(ctx context.Context) error { return daemon.RunAll(ctx, cfgs) })
	}
	if len(udpSenders) > 0 || len(udpListeners) > 0 {
		runners = append(runners, func(ctx context.Context) error { return udp.RunAll(ctx, udpSenders, udpListeners) })
	}
	err := runConcurrent(ctx, runners)
	for _, s := range sinks {
		if cerr := s.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	for _, s := range sentSinks {
		if cerr := s.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	for _, s := range recvSinks {
		if cerr := s.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	if err != nil {
		log.Fatalf("error: %v", err)
	}
	log.Print("shutdown complete")
}

// runConcurrent runs each runner in its own goroutine and returns the first
// error. The first runner to finish — normally or with an error — cancels the
// shared context so the others stop, then it waits for all to return.
func runConcurrent(ctx context.Context, runners []func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	errCh := make(chan error, len(runners))
	for _, r := range runners {
		r := r
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r(ctx); err != nil {
				errCh <- err
			}
			cancel()
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		return err
	}
	return nil
}
