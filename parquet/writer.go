package parquet

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	pq "github.com/parquet-go/parquet-go"
	"github.com/yesgs/qlog"
	"github.com/yesgs/qlog/internal/diagnostic"
	"github.com/yesgs/qlog/internal/segment"
)

type Admission = qlog.Admission

const (
	AdmissionQueued   = qlog.AdmissionQueued
	AdmissionDropped  = qlog.AdmissionDropped
	AdmissionRejected = qlog.AdmissionRejected
)

var (
	ErrClosed        = qlog.ErrClosed
	ErrNilContext    = qlog.ErrNilContext
	ErrWorkerPanic   = qlog.ErrWorkerPanic
	ErrSnapshotPanic = errors.New("parquet: Snapshot panicked")
	errFull          = errors.New("parquet: queue full")
)

type entry[R any] struct {
	row    R
	minute int64
}

// Writer is safe for concurrent use. Construct with New and do not copy.
type Writer[T, R any] struct {
	cfg             Config[T, R]
	dir, id, suffix string
	options         []pq.WriterOption
	now             func() time.Time
	open            func(string) (file, error)
	publish         func(string) error
	diag            *diagnostic.Reporter
	wake, done      chan struct{}

	mu                    sync.Mutex
	ring                  []entry[R]
	head, count, reserved int
	generation            uint64
	probing               bool
	nextAttempt, since    time.Time
	backoff               time.Duration
	failedAtStart         uint64
	failure               error
	stats                 Stats

	// Owned exclusively by the worker, including across recovery.
	seq   uint64
	batch []R
}

func New[T, R any](cfg Config[T, R]) (*Writer[T, R], error) {
	return newWriter(cfg, time.Now, openFile, segment.Seal)
}

func newWriter[T, R any](cfg Config[T, R], now func() time.Time, open func(string) (file, error), publish func(string) error) (*Writer[T, R], error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	opts, suffix, err := encoderOptions[R](cfg.Compression)
	if err != nil {
		return nil, err
	}
	var id [16]byte
	_, _ = rand.Read(id[:])
	w := &Writer[T, R]{
		cfg: cfg, dir: filepath.Join(cfg.BaseDir, cfg.Name), id: fmt.Sprintf("%x", id), suffix: suffix, options: opts,
		ring: make([]entry[R], cfg.QueueRecords), batch: make([]R, cfg.BatchRecords),
		now: now, open: open, publish: publish, wake: make(chan struct{}, 1), done: make(chan struct{}),
	}
	w.diag = diagnostic.New(cfg.ErrorLogger, w.dir, cfg.Name)
	go w.run()
	return w, nil
}

func (w *Writer[T, R]) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Write returns nil on best-effort drops. Use TryWrite to observe admission.
func (w *Writer[T, R]) Write(record T) error {
	_, err := w.TryWrite(record)
	return err
}

func snapshot[T, R any](fn func(T) (R, error), record T) (row R, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%w (%T)", ErrSnapshotPanic, p)
		}
	}()
	return fn(record)
}

// TryWrite reserves capacity before copying. Commit order and minute are
// determined after Snapshot returns. No callback executes under the queue lock.
func (w *Writer[T, R]) TryWrite(record T) (Admission, error) {
	w.mu.Lock()
	s := &w.stats
	if s.Closing {
		s.ReceivedRecords++
		s.RejectedRecords++
		w.mu.Unlock()
		return AdmissionRejected, ErrClosed
	}
	if s.Degraded && (w.probing || time.Now().Before(w.nextAttempt)) {
		s.DegradedDroppedRecords++
		w.dropLocked()
		w.mu.Unlock()
		return AdmissionDropped, nil
	}
	if w.count+w.reserved == len(w.ring) {
		s.QueueDroppedRecords++
		w.dropLocked()
		w.diag.Record("enqueue", errFull, s.FailedRecords, 0, false)
		w.mu.Unlock()
		return AdmissionDropped, nil
	}
	gen, probe := w.generation, s.Degraded
	if probe {
		w.probing = true
	}
	w.reserved++
	w.mu.Unlock()

	row, err := snapshot(w.cfg.Snapshot, record)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.reserved--
	if s.Closing && w.reserved == 0 {
		w.signal()
	}
	if err != nil {
		if probe && gen == w.generation {
			w.probing = false
		}
		s.ReceivedRecords++
		s.RejectedRecords++
		s.SnapshotErrors++
		w.diag.Record("snapshot", err, s.FailedRecords, 0, false)
		return AdmissionRejected, err
	}
	if gen != w.generation {
		s.DegradedDroppedRecords++
		w.dropLocked()
		return AdmissionDropped, nil
	}
	minute := w.now().Unix() / 60
	tail := (w.head + w.count) % len(w.ring)
	w.ring[tail] = entry[R]{row: row, minute: minute}
	w.count++
	s.ReceivedRecords++
	s.QueuedRecords++
	if probe {
		s.RecoveryAttempts++
	}
	if probe || w.count >= len(w.batch) || minute != w.ring[w.head].minute || s.Closing {
		w.signal()
	}
	return AdmissionQueued, nil
}

func (w *Writer[T, R]) dropLocked() {
	w.stats.ReceivedRecords++
	w.stats.DroppedRecords++
	w.stats.FailedRecords++
}

// Shutdown closes admission and waits for outstanding snapshots and publication.
// A canceled context bounds only this wait. Completed calls return the same
// final error. Recovered failures and previously dropped records are excluded.
func (w *Writer[T, R]) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	w.mu.Lock()
	w.stats.Closing = true
	w.signal()
	w.mu.Unlock()
	select {
	case <-w.done:
	case <-ctx.Done():
		select {
		case <-w.done:
		default:
			return ctx.Err()
		}
	}
	return w.Err()
}

func (w *Writer[T, R]) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.failure
}
