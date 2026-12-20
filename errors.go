package qlog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

var errQueueFull = errors.New("qlog: queue full")

type ioFailure struct {
	operation string
	err       error
}

// Keep at most one unresolved failure for each internal I/O operation.
func (w *Writer) recordIOError(operation string, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	first := w.recovery.phase == healthy
	w.degradeLocked()
	w.stats.IOErrors++
	if !slices.ContainsFunc(w.failures, func(f ioFailure) bool { return f.operation == operation }) {
		w.failures = append(w.failures, ioFailure{operation, fmt.Errorf("qlog: %s: %w", operation, err)})
	}
	w.diagnostics.record(operation, err, w.stats.FailedRecords, w.stats.FailedBytes, first)
}

func (w *Writer) clearFailure(operation string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.failures = slices.DeleteFunc(w.failures, func(f ioFailure) bool { return f.operation == operation })
}

// recordTransientIOError counts a one-shot failure and emits a diagnostic, but
// does not leave an unresolved failure in Err(), Stats.Failed or qlog_failed.
// Cleanup/Stat failures have no later "successful cleanup" that could clear
// them, so treating them as persistent keeps the failure alert firing forever.
func (w *Writer) recordTransientIOError(operation string, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stats.IOErrors++
	w.queueErrorLocked(operation, err)
}

func (w *Writer) firstFailureLocked() error {
	if w.workerErr != nil {
		return w.workerErr
	}
	if len(w.failures) == 0 {
		return nil
	}
	return w.failures[0].err
}

func (w *Writer) queueErrorLocked(operation string, err error) {
	w.diagnostics.record(operation, err, w.stats.FailedRecords, w.stats.FailedBytes, operation == "worker")
}

type recoveryReport struct {
	duration              time.Duration
	records, bytes, count uint64
}

// The reporter owns only a bounded summary, logger and labels, never the Writer
// or its payload buffers. A blocked handler cannot stall writing or Shutdown.
type diagnostics struct {
	logger                     *slog.Logger
	dir, stream                string
	mu                         sync.Mutex
	operation                  string
	err                        error
	events                     uint64
	urgent                     bool
	recovery                   recoveryReport
	lastWasRecovery            bool
	nextError                  time.Time // reporter only
	panics                     atomic.Uint64
	failedRecords, failedBytes uint64
	wake, stop, done           chan struct{}
}

func newDiagnostics(logger *slog.Logger, dir, stream string) *diagnostics {
	d := &diagnostics{
		logger: logger, dir: dir, stream: stream,
		wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}),
	}
	go d.run()
	return d
}

func (d *diagnostics) record(operation string, err error, failedRecords, failedBytes uint64, urgent bool) {
	d.mu.Lock()
	first := d.events == 0
	d.urgent = d.urgent || urgent
	d.lastWasRecovery = false
	d.operation, d.err = operation, err
	d.events++
	d.failedRecords, d.failedBytes = failedRecords, failedBytes
	d.mu.Unlock()
	// One wakeup per pending summary, even when producers discard continuously.
	if first || urgent {
		d.notify()
	}
}

func (d *diagnostics) recovered(report recoveryReport) {
	d.mu.Lock()
	// Coalesce while a handler is blocked. Never queue an unbounded list of
	// transitions or retain the Writer in the reporter.
	d.recovery.count++
	d.recovery.duration += report.duration
	d.recovery.records += report.records
	d.recovery.bytes += report.bytes
	d.lastWasRecovery = true
	d.mu.Unlock()
	d.notify()
}

func (d *diagnostics) notify() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

func (d *diagnostics) run() {
	defer close(d.done)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		select {
		case <-d.stop:
			d.emit(true)
			return
		case <-d.wake:
		case <-timer.C:
		}
		if delay := d.emit(false); delay > 0 {
			timer.Reset(delay)
		}
	}
}

func (d *diagnostics) emit(stopping bool) time.Duration {
	d.mu.Lock()
	report := d.recovery
	delay := time.Until(d.nextError)
	if !stopping && !d.urgent && report.count == 0 && delay > 0 {
		d.mu.Unlock()
		return delay
	}
	// A blocked handler may have fallen behind by an entire outage. Preserve
	// the latest transition so an old INFO never follows a fresh failure.
	recoveryLast := d.lastWasRecovery
	emitError := d.events > 0 && (d.urgent || delay <= 0 || !recoveryLast)
	operation, err, events := d.operation, d.err, d.events
	failedRecords, failedBytes := d.failedRecords, d.failedBytes
	d.operation, d.err, d.events = "", nil, 0
	d.urgent, d.recovery = false, recoveryReport{}
	d.mu.Unlock()
	if report.count > 0 && !recoveryLast {
		d.logRecovery(report)
	}
	if emitError {
		d.log(slog.LevelError, "qlog: logging failure; records may be discarded",
			"directory", d.dir, "stream", d.stream, "last_operation", operation,
			"error", err, "diagnostic_events", events,
			"cumulative_failed_records", failedRecords, "cumulative_failed_bytes", failedBytes)
		d.nextError = time.Now().Add(10 * time.Second)
	}
	if report.count > 0 && recoveryLast {
		d.logRecovery(report)
	}
	return 0
}

func (d *diagnostics) logRecovery(report recoveryReport) {
	d.log(slog.LevelInfo, "qlog: writing resumed",
		"directory", d.dir, "stream", d.stream, "recoveries", report.count,
		"degraded_seconds", report.duration.Seconds(),
		"failed_records", report.records, "failed_bytes", report.bytes)
}

func (d *diagnostics) log(level slog.Level, msg string, args ...any) {
	// The handler belongs to the caller. Isolate each invocation, including
	// the final flush, and rate-limit failed attempts just like successful ones.
	defer func() {
		if recover() != nil {
			d.panics.Add(1)
		}
	}()
	d.logger.Log(context.Background(), level, msg, args...)
}
