package dataset

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/csv"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// Format is an output file format.
type Format string

const (
	FormatCSV     Format = "csv"
	FormatParquet Format = "parquet"
)

func ext(f Format) string { return string(f) }

// Appender accumulates rows of type T into Arrow builders and materializes
// record batches. A fresh Appender is obtained per batch via a factory.
type Appender[T any] interface {
	Schema() *arrow.Schema
	Append(T)
	Len() int
	Build() arrow.Record // returns the current batch as a Record and resets builders; caller must Release()
}

// Sink accumulates values via Appender batches and writes them to CSV and/or
// Parquet, rotating files by size. One Sink per logical stream; a Sink is not
// safe for concurrent use.
//
// Files are named <BaseName>-<UTC timestamp>-<seq>.<ext>. Rotation is
// size-based: once MaxFileSize bytes are exceeded (checked between batches),
// the current files are closed and a new set is opened.
type Sink[T any] struct {
	dir         string
	baseName    string
	formats     []Format
	batchSize   int
	maxFileSize int64 // 0 = never rotate

	alloc  memory.Allocator
	newApp func() Appender[T]

	mu      sync.Mutex
	app     Appender[T]
	files   []*openFile
	seq     int
	closed  bool
	rows    int64
	lastErr error
}

type openFile struct {
	path string
	file *os.File
	cw   *countingWriter
	csv  *csv.Writer
	pq   *pqarrow.FileWriter
}

// NewSink validates the configuration and creates the output directory. newApp
// returns a fresh, empty Appender for each batch; it is called once to create
// the initial appender and again after every flush.
func NewSink[T any](dir, base string, formats []Format, batchSize int, maxFileSize int64, newApp func() Appender[T]) (*Sink[T], error) {
	if len(formats) == 0 {
		return nil, fmt.Errorf("dataset: no output formats")
	}
	if batchSize <= 0 {
		return nil, fmt.Errorf("dataset: batch size must be > 0")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("dataset: create output dir: %w", err)
	}
	s := &Sink[T]{
		dir:         dir,
		baseName:    sanitize(base),
		formats:     formats,
		batchSize:   batchSize,
		maxFileSize: maxFileSize,
		alloc:       memory.NewGoAllocator(),
		newApp:      newApp,
	}
	s.app = newApp()
	return s, nil
}

// Append adds one value to the in-memory batch, flushing to disk when the
// batch is full.
func (s *Sink[T]) Append(v T) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("dataset: append on closed sink")
	}
	if err := s.ensureFiles(); err != nil {
		return err
	}
	s.app.Append(v)
	s.rows++
	if s.app.Len() >= s.batchSize {
		return s.flushLocked()
	}
	return nil
}

// Flush writes any pending rows to disk.
func (s *Sink[T]) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	return s.flushLocked()
}

// Close flushes pending rows and closes all output files.
func (s *Sink[T]) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.app.Len() > 0 {
		if err := s.flushLocked(); err != nil {
			return err
		}
	}
	return s.closeFilesLocked()
}

// Rows returns the number of values appended so far.
func (s *Sink[T]) Rows() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rows
}

func (s *Sink[T]) ensureFiles() error {
	if len(s.files) > 0 {
		return nil
	}
	ts := time.Now().UTC().Format("20060102T150405")
	schema := s.app.Schema()
	for _, f := range s.formats {
		path := filepath.Join(s.dir, fmt.Sprintf("%s-%s-%03d.%s", s.baseName, ts, s.seq, ext(f)))
		of, err := openFileFor(path, f, s.alloc, schema)
		if err != nil {
			_ = s.closeFilesLocked()
			return err
		}
		s.files = append(s.files, of)
	}
	s.seq++
	return nil
}

func (s *Sink[T]) flushLocked() error {
	if s.app.Len() == 0 {
		return nil
	}
	rec := s.app.Build()
	defer rec.Release()
	s.app = s.newApp()

	// Write the batch to every open file before considering rotation so no
	// batch is ever split across two files.
	written := []*openFile{}
	for _, of := range s.files {
		if err := of.write(rec); err != nil {
			s.lastErr = err
			return err
		}
		written = append(written, of)
	}

	if s.maxFileSize > 0 {
		rotating := false
		for _, of := range written {
			if of.cw.n >= s.maxFileSize {
				rotating = true
			}
		}
		if rotating {
			// Close the rotated files but do not eagerly open the next set:
			// the next Append reopens lazily, so a run that ends right after
			// rotation never leaves an empty trailing file behind.
			if err := s.closeFilesLocked(); err != nil {
				s.lastErr = err
				return err
			}
		}
	}
	return nil
}

func (s *Sink[T]) closeFilesLocked() error {
	var first error
	for _, of := range s.files {
		if err := of.close(); err != nil && first == nil {
			first = err
		}
	}
	s.files = nil
	return first
}

func openFileFor(path string, f Format, alloc memory.Allocator, schema *arrow.Schema) (*openFile, error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("dataset: create %s: %w", path, err)
	}
	of := &openFile{path: path, file: file, cw: &countingWriter{w: file}}
	switch f {
	case FormatCSV:
		of.csv = csv.NewWriter(of.cw, schema, csv.WithHeader(true))
	case FormatParquet:
		props := parquet.NewWriterProperties(
			parquet.WithCompression(compress.Codecs.Snappy),
			parquet.WithVersion(parquet.V2_LATEST),
		)
		of.pq, err = pqarrow.NewFileWriter(schema, of.cw, props, pqarrow.DefaultWriterProps())
		if err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("dataset: parquet writer %s: %w", path, err)
		}
	default:
		_ = file.Close()
		return nil, fmt.Errorf("dataset: unknown format %q", f)
	}
	return of, nil
}

func (of *openFile) write(rec arrow.Record) error {
	switch {
	case of.csv != nil:
		if err := of.csv.Write(rec); err != nil {
			return fmt.Errorf("dataset: csv write %s: %w", of.path, err)
		}
	case of.pq != nil:
		if err := of.pq.Write(rec); err != nil {
			return fmt.Errorf("dataset: parquet write %s: %w", of.path, err)
		}
	}
	return nil
}

func (of *openFile) close() error {
	var first error
	if of.csv != nil {
		if err := of.csv.Flush(); err != nil && first == nil {
			first = fmt.Errorf("dataset: csv flush %s: %w", of.path, err)
		}
		if err := of.csv.Error(); err != nil && first == nil {
			first = fmt.Errorf("dataset: csv %s: %w", of.path, err)
		}
	}
	if of.pq != nil {
		if err := of.pq.Close(); err != nil && first == nil {
			first = fmt.Errorf("dataset: parquet close %s: %w", of.path, err)
		}
	}
	if err := of.file.Close(); err != nil && first == nil {
		first = fmt.Errorf("dataset: close %s: %w", of.path, err)
	}
	return first
}

// countingWriter tracks the number of bytes written.
type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

func sanitize(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			return r
		default:
			return '_'
		}
	}, s)
}
