package diagnostic

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

type Recovery struct {
	Duration              time.Duration
	Records, Bytes, Count uint64
}

// The reporter owns only a bounded summary, logger and labels, never the Writer
// or its payload buffers. A blocked handler cannot stall writing or Shutdown.
type Reporter struct {
	logger                     *slog.Logger
	dir, stream                string
	mu                         sync.Mutex
	operation                  string
	err                        error
	events                     uint64
	urgent                     bool
	recovery                   Recovery
	lastWasRecovery            bool
	nextError                  time.Time // reporter only
	Panics                     atomic.Uint64
	failedRecords, failedBytes uint64
	wake, Stop, Done           chan struct{}
}

func New(logger *slog.Logger, dir, stream string) *Reporter {
	d := &Reporter{
		logger: logger, dir: dir, stream: stream,
		wake: make(chan struct{}, 1), Stop: make(chan struct{}), Done: make(chan struct{}),
	}
	go d.run()
	return d
}

func (d *Reporter) Record(operation string, err error, failedRecords, failedBytes uint64, urgent bool) {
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

func (d *Reporter) Recovered(report Recovery) {
	d.mu.Lock()
	// Coalesce while a handler is blocked. Never queue an unbounded list of
	// transitions or retain the Writer in the reporter.
	d.recovery.Count++
	d.recovery.Duration += report.Duration
	d.recovery.Records += report.Records
	d.recovery.Bytes += report.Bytes
	d.lastWasRecovery = true
	d.mu.Unlock()
	d.notify()
}

func (d *Reporter) notify() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

func (d *Reporter) run() {
	defer close(d.Done)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		select {
		case <-d.Stop:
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

func (d *Reporter) emit(stopping bool) time.Duration {
	d.mu.Lock()
	report := d.recovery
	delay := time.Until(d.nextError)
	if !stopping && !d.urgent && report.Count == 0 && delay > 0 {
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
	d.urgent, d.recovery = false, Recovery{}
	d.mu.Unlock()
	if report.Count > 0 && !recoveryLast {
		d.logRecovery(report)
	}
	if emitError {
		d.log(slog.LevelError, "qlog: logging failure; records may be discarded",
			"directory", d.dir, "stream", d.stream, "last_operation", operation,
			"error", err, "diagnostic_events", events,
			"cumulative_failed_records", failedRecords, "cumulative_failed_bytes", failedBytes)
		d.nextError = time.Now().Add(10 * time.Second)
	}
	if report.Count > 0 && recoveryLast {
		d.logRecovery(report)
	}
	return 0
}

func (d *Reporter) logRecovery(report Recovery) {
	d.log(slog.LevelInfo, "qlog: writing resumed",
		"directory", d.dir, "stream", d.stream, "recoveries", report.Count,
		"degraded_seconds", report.Duration.Seconds(),
		"failed_records", report.Records, "failed_bytes", report.Bytes)
}

func (d *Reporter) log(level slog.Level, msg string, args ...any) {
	// The handler belongs to the caller. Isolate each invocation, including
	// the final flush, and rate-limit failed attempts just like successful ones.
	defer func() {
		if recover() != nil {
			d.Panics.Add(1)
		}
	}()
	d.logger.Log(context.Background(), level, msg, args...)
}
