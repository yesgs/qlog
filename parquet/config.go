// Package parquet writes typed snapshots to immutable, minute-partitioned
// Parquet files. Admission is best effort. Only sealed files may be consumed.
package parquet

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	pq "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/yesgs/qlog/internal/diagnostic"
	"github.com/yesgs/qlog/internal/segment"
)

type Compression uint8

const (
	Snappy Compression = iota
	Zstd
	Uncompressed
)

// Config controls a single stream. Zero limits select the documented defaults.
// Snapshot is required, runs concurrently on the caller's goroutine and must
// detach all mutable or borrowed storage. It must not wait for Shutdown.
// R is a struct whose parquet tags specify column names and encodings.
type Config[T, R any] struct {
	BaseDir, Name    string
	Location         *time.Location // nil selects time.Local
	QueueRecords     int            // 16384, including reservations. No payload byte limit.
	BatchRecords     int            // 1024
	FlushInterval    time.Duration  // 100ms, submits batches, does not close row groups
	RowGroupRecords  int            // 8192
	RowGroupBytes    int64          // 16 MiB, estimated soft threshold checked every 64 rows
	RecoveryInterval time.Duration  // initial backoff, default 100ms
	Compression      Compression
	Snapshot         func(T) (R, error)
	ErrorLogger      *slog.Logger
}

func (c *Config[T, R]) normalize() error {
	// Reserve space for three separators, minute, writer ID, sequence and suffix.
	const maxName = 255 - 3 - 12 - 32 - 20 - len(".snappy.parquet.active")
	if c.BaseDir == "" || !utf8.ValidString(c.BaseDir) || strings.ContainsRune(c.BaseDir, 0) || !segment.ValidName(c.Name, maxName) {
		return errors.New("parquet: invalid BaseDir or stream Name")
	}
	dir, err := filepath.Abs(c.BaseDir)
	if err != nil {
		return fmt.Errorf("parquet: resolve BaseDir: %w", err)
	}
	if !utf8.ValidString(dir) {
		return errors.New("parquet: invalid absolute BaseDir")
	}
	c.BaseDir = dir
	if c.Snapshot == nil {
		return errors.New("parquet: Snapshot is required")
	}
	if c.Location == nil {
		c.Location = time.Local
	}
	if c.ErrorLogger == nil {
		c.ErrorLogger = slog.New(slog.NewTextHandler(diagnostic.Stderr{File: os.Stderr}, nil))
	}
	if c.QueueRecords == 0 {
		c.QueueRecords = 16384
	}
	if c.BatchRecords == 0 {
		c.BatchRecords = 1024
	}
	if c.FlushInterval == 0 {
		c.FlushInterval = 100 * time.Millisecond
	}
	if c.RowGroupRecords == 0 {
		c.RowGroupRecords = 8192
	}
	if c.RowGroupBytes == 0 {
		c.RowGroupBytes = 16 << 20
	}
	if c.RecoveryInterval == 0 {
		c.RecoveryInterval = 100 * time.Millisecond
	}
	if c.QueueRecords < 1 || c.BatchRecords < 1 || c.RowGroupRecords < 1 || c.RowGroupBytes < 1 || c.FlushInterval < 0 || c.RecoveryInterval < 0 {
		return errors.New("parquet: limits and durations must be positive")
	}
	// Guard allocation of the fixed slot arrays, excluding referenced payloads.
	const budget = 1 << 30
	slot := int64(reflect.TypeFor[entry[R]]().Size())
	row := max(1, int64(reflect.TypeFor[R]().Size()))
	if int64(c.QueueRecords) > budget/slot || int64(c.BatchRecords) > (budget-int64(c.QueueRecords)*slot)/row {
		return errors.New("parquet: fixed queue and batch buffers exceed 1 GiB")
	}
	return nil
}

func encoderOptions[R any](compression Compression) (opts []pq.WriterOption, suffix string, err error) {
	var codec compress.Codec
	switch compression {
	case Snappy:
		codec, suffix = &pq.Snappy, ".snappy.parquet"
	case Zstd:
		codec, suffix = &pq.Zstd, ".zstd.parquet"
	case Uncompressed:
		codec, suffix = &pq.Uncompressed, ".parquet"
	default:
		return nil, "", fmt.Errorf("parquet: unsupported compression %d", compression)
	}
	if reflect.TypeFor[R]().Kind() != reflect.Struct {
		return nil, "", errors.New("parquet: storage row must be a struct")
	}
	// parquet-go reports malformed tags and unsupported types by panicking.
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("parquet: invalid schema for %v: %v", reflect.TypeFor[R](), p)
		}
	}()
	opts = []pq.WriterOption{pq.Compression(codec)}
	schema := pq.NewGenericWriter[R](io.Discard, opts...).Schema()
	if len(schema.Columns()) == 0 {
		return nil, "", errors.New("parquet: row has no exported columns")
	}
	if err := validateNode(schema, "", codec); err != nil {
		return nil, "", err
	}
	return opts, suffix, nil
}

func validateNode(n pq.Node, path string, codec compress.Codec) error {
	if c := n.Compression(); c != nil && c.CompressionCodec() != codec.CompressionCodec() {
		return fmt.Errorf("parquet: %s compression %s conflicts with %s", path, c, codec)
	}
	fields := n.Fields()
	seen := make(map[string]bool, len(fields))
	for _, f := range fields {
		name := f.Name()
		if seen[name] {
			return fmt.Errorf("parquet: duplicate column %s.%s", path, name)
		}
		seen[name] = true
		if err := validateNode(f, strings.TrimPrefix(path+"."+name, "."), codec); err != nil {
			return err
		}
	}
	return nil
}
