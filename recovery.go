package qlog

import (
	"time"

	"github.com/yesgs/qlog/internal/diagnostic"
	"github.com/yesgs/qlog/internal/segment"
)

type writerPhase uint8

const (
	healthy writerPhase = iota
	degraded
	recovering
	restarting // No admission until panic cleanup and restart backoff finish.
)

// The worker changes phases under w.mu. Producers can reserve one recovery
// record by filling the empty queue once the monotonic deadline has passed.
type recoveryState struct {
	phase                      writerPhase
	since, next                time.Time
	delay                      time.Duration
	failedRecords, failedBytes uint64
}

// Share one backoff across disk errors and worker panics. An error followed
// by a panic in the same cleanup must not double a still-active delay.
func (w *Writer) backoffLocked(phase writerPhase) {
	r := &w.recovery
	now := time.Now()
	if r.phase == healthy {
		r.since = now
		r.failedRecords, r.failedBytes = w.stats.FailedRecords, w.stats.FailedBytes
	}
	if r.phase != degraded || !now.Before(r.next) {
		r.delay = segment.NextBackoff(w.cfg.RecoveryInterval, r.delay)
		r.next = now.Add(r.delay)
	}
	r.phase = phase
}

// A second failure during cleanup must not double the delay or discard a probe.
func (w *Writer) degradeLocked() {
	if w.recovery.phase == degraded {
		return
	}
	w.backoffLocked(degraded)

	// Only the worker enters this path, so fill cannot be copying. Drop the
	// queued backlog in O(1). resolve accounts for the in-flight batch and
	// any complete prefix of a partial write separately.
	w.stats.FailedRecords += uint64(w.count)
	w.stats.FailedBytes += uint64(w.used)
	w.read, w.head = w.write, w.tail
	w.used, w.count = 0, 0
}

func (w *Writer) recoveredLocked() {
	r := &w.recovery
	w.workerErr = nil
	w.stats.Recoveries++
	w.diagnostics.Recovered(diagnostic.Recovery{
		Duration: time.Since(r.since),
		Records:  w.stats.FailedRecords - r.failedRecords,
		Bytes:    w.stats.FailedBytes - r.failedBytes,
	})
	*r = recoveryState{}
}
