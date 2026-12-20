package qlog

import "time"

type writerPhase uint8

const (
	healthy writerPhase = iota
	degraded
	recovering
)

// The worker changes phases under w.mu. Producers can reserve one recovery
// record by filling the empty queue once the monotonic deadline has passed.
type recoveryState struct {
	phase                      writerPhase
	since, next                time.Time
	delay                      time.Duration
	failedRecords, failedBytes uint64
}

func nextBackoff(initial, previous time.Duration) time.Duration {
	// Respect an explicitly configured minimum longer than the default cap.
	if previous == 0 || initial >= time.Second {
		return initial
	}
	return min(2*previous, time.Second)
}

// A second failure during cleanup must not double the delay or discard a probe.
func (w *Writer) degradeLocked() {
	r := &w.recovery
	if r.phase == degraded {
		return
	}
	now := time.Now()
	if r.phase == healthy {
		r.since = now
		r.failedRecords, r.failedBytes = w.stats.FailedRecords, w.stats.FailedBytes
	}
	r.phase = degraded
	r.delay = nextBackoff(w.cfg.RecoveryInterval, r.delay)
	r.next = now.Add(r.delay)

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
	w.stats.Recoveries++
	w.diagnostics.recovered(recoveryReport{
		duration: time.Since(r.since),
		records:  w.stats.FailedRecords - r.failedRecords,
		bytes:    w.stats.FailedBytes - r.failedBytes,
	})
	*r = recoveryState{}
}
