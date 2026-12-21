package qlog

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"time"

	"github.com/yesgs/qlog/internal/segment"
)

type batch struct {
	data    []byte
	lengths []int
	minute  int64
}

// fill copies queued records into one contiguous batch, releasing queue capacity.
// All records in a batch target the same minute file. Only this worker consumes
// the queue; producers cannot reuse occupied slots until the copy is committed.
//
// INVARIANT: Between the two mu acquisitions this function reads exactly the
// snapshot range [head, head+queued) of w.records and [read, read+size) of
// w.ring, and zeroes only those record slots. Producers append at w.tail,
// which equals (head+queued) mod len at snapshot time, so the accessed ranges
// never overlap. Any code added to the unlocked section must preserve this
// non-overlap property or it will race with concurrent producers.
func (w *Writer) fill(b *batch) (ready, stop bool) {
	w.mu.Lock()
	head, read, queued := w.head, w.read, w.count
	w.mu.Unlock()

	// Snapshot slots stay occupied while producers append to the free portion.
	// Scan metadata and copy at most two contiguous spans without holding mu.
	start := len(b.data)
	taken, size := 0, 0
	for taken < queued {
		r := w.records[head]
		if start+size > 0 && (b.minute != r.minute || start+size+r.size > cap(b.data) || len(b.lengths) == cap(b.lengths)) {
			ready = true
			break
		}
		b.minute = r.minute
		b.lengths = append(b.lengths, r.size)
		size += r.size
		taken++
		w.records[head] = record{}
		head = (head + 1) % len(w.records)
	}
	b.data = b.data[:start+size]
	n := copy(b.data[start:], w.ring[read:min(read+size, len(w.ring))])
	if n < size {
		copy(b.data[start+n:], w.ring[:size-n])
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	w.read = (read + size) % len(w.ring)
	w.used -= size
	w.head = head
	w.count -= taken
	// The sole record accepted after backoff is flushed immediately, even
	// when FlushInterval is long. Transition before reopening the queue.
	if w.recovery.phase == degraded && taken != 0 {
		w.recovery.phase = recovering
		w.stats.RecoveryAttempts++
		ready = true
	}
	return ready || len(b.data) == cap(b.data) || len(b.lengths) == cap(b.lengths) || w.closing, w.closing && w.count == 0
}

// records/bytes count the fully written records of this segment. They are
// committed to Sealed* only when sync, close and .log publication succeed, so bytes
// written into a damaged .active segment are never reported as transferable.
func (w *Writer) closeFile(current *diskFile, path string, healthy, hasData bool, records, bytes uint64) bool {
	f := *current
	// A failed write/sync makes the segment unsafe to publish even if a later
	// sync succeeds. Close it once and leave its .active name for inspection.
	if healthy && w.syncFile(f) != nil {
		healthy = false
	}
	var empty os.FileInfo
	if !healthy && !hasData {
		if file, ok := f.(interface{ Stat() (os.FileInfo, error) }); ok {
			w.startIO()
			info, err := file.Stat()
			w.finishIO()
			if err != nil {
				w.recordTransientIOError("cleanup", err)
			} else if info.Mode().IsRegular() && info.Size() == 0 {
				empty = info
			}
		}
	}
	// Never retry Close: the descriptor may have been released despite the error.
	// Disarm panic cleanup before calling Close, even if Close itself panics.
	*current = nil
	if err := w.runIO(f.Close); err != nil {
		w.recordIOError("close", err)
		healthy = false
	} else {
		w.clearFailure("close")
		if empty != nil {
			if err := w.runIO(func() error { return removeEmptyLogFile(path, empty) }); err != nil {
				w.recordTransientIOError("cleanup", err)
			}
		}
	}
	if healthy {
		if err := w.runIO(func() error { return w.seal(path) }); err != nil {
			var cleanupErr *segment.CleanupError
			if !errors.As(err, &cleanupErr) {
				w.recordIOError("seal", err)
				return false
			}
			w.recordTransientIOError("cleanup", cleanupErr.Unwrap())
		}
		w.clearFailure("seal")
		w.mu.Lock()
		w.stats.SealedRecords += records
		w.stats.SealedBytes += bytes
		w.mu.Unlock()
	}
	return healthy
}

func untilNextMinute(now time.Time) time.Duration {
	return now.Truncate(time.Minute).Add(time.Minute).Sub(now)
}

// A panic can interrupt fill or a disk operation at any point. Use the
// admission totals instead of inspecting potentially incomplete queue slots.
func (w *Writer) failWorker(cause any) {
	// Avoid invoking Error or String on an arbitrary panic value.
	err := fmt.Errorf("%w (%T)\n%s", ErrWorkerPanic, cause, debug.Stack())
	w.mu.Lock()
	defer w.mu.Unlock()
	w.backoffLocked(restarting)
	w.workerErr = ErrWorkerPanic
	w.ioStarted = time.Time{}
	s := &w.stats
	pendingRecords := s.AcceptedRecords - s.WrittenRecords - s.FailedRecords
	pendingBytes := s.AcceptedBytes - s.WrittenBytes - s.FailedBytes
	s.WorkerPanics++
	s.WorkerPanicDroppedRecords += pendingRecords
	s.WorkerPanicDroppedBytes += pendingBytes
	s.FailedRecords += pendingRecords
	s.FailedBytes += pendingBytes
	w.read, w.write, w.used = 0, 0, 0
	w.head, w.tail, w.count = 0, 0, 0
	w.b = batch{data: w.b.data[:0], lengths: w.b.lengths[:0]}
	w.queueErrorLocked("worker", err)
}

// Only the supervisor ends the Writer's lifetime. A failed run unwinds all of
// its timers and file ownership before the same goroutine attempts a restart.
func (w *Writer) run() {
	defer func() {
		close(w.diagnostics.Stop)
		w.closed.Store(true)
		close(w.done)
	}()
	for w.runWorker() {
		if !w.waitForRestart() {
			return
		}
	}
}

func (w *Writer) waitForRestart() bool {
	// Only this goroutine changes the deadline. A queued wakeup from before
	// the panic must not shorten backoff, and Shutdown must interrupt it.
	timer := time.NewTimer(time.Until(w.recovery.next))
	defer timer.Stop()
	for {
		w.mu.Lock()
		if w.closing {
			w.mu.Unlock()
			return false
		}
		if !time.Now().Before(w.recovery.next) {
			w.recovery.phase = degraded
			w.stats.WorkerRestarts++
			w.mu.Unlock()
			return true
		}
		w.mu.Unlock()
		select {
		case <-timer.C:
		case <-w.wake:
		}
	}
}

// runWorker returns true only when a panic interrupted this lifetime.
func (w *Writer) runWorker() (panicked bool) {
	var current diskFile
	defer func() {
		if cause := recover(); cause != nil {
			panicked = true
			w.failWorker(cause)
			// Never sync or publish a possibly damaged segment. A second panic
			// during best-effort close must not escape or hide the first one.
			if current != nil {
				defer func() { _ = recover() }()
				_ = w.runIO(current.Close)
			}
		}
	}()
	ticker := time.NewTicker(w.cfg.FlushInterval)
	defer ticker.Stop()
	rotation := time.NewTimer(untilNextMinute(w.now()))
	defer rotation.Stop()
	var currentPath string
	var currentMinute int64
	var currentHasData bool
	// Fully written records of the current segment, committed to Sealed* only
	// after the segment is successfully sealed.
	var segmentRecords, segmentBytes uint64
	force := false
	for {
		ready, stop := w.fill(&w.b)
		// A different admission minute, or an empty batch after the minute ends,
		// completes this segment. A racing producer always gets a new segment.
		if current != nil && ((len(w.b.data) > 0 && w.b.minute != currentMinute) ||
			(len(w.b.data) == 0 && (stop || w.now().Unix()/60 != currentMinute))) {
			if !w.closeFile(&current, currentPath, true, currentHasData, segmentRecords, segmentBytes) {
				// A failed rotation may already have copied the next minute's
				// batch. Drop it before accepting a fresh recovery attempt.
				w.resolve(w.b.lengths, 0, false)
				w.b.data, w.b.lengths = w.b.data[:0], w.b.lengths[:0]
				force = false
				continue
			}
		}
		// I/O can span a minute boundary and opening rearms the rotation timer.
		// Drain a batch from another minute without waiting for the next tick.
		if len(w.b.data) > 0 && (ready || force || w.b.minute != w.now().Unix()/60) {
			if current == nil {
				var err error
				w.sequence++
				currentPath = filepath.Join(w.dir, w.segmentName(w.b.minute, w.sequence))
				current, err = w.openFile(currentPath)
				if err == nil {
					currentHasData = false
					currentMinute = w.b.minute
					segmentRecords, segmentBytes = 0, 0
					rotation.Reset(untilNextMinute(w.now()))
				}
			}
			written := 0
			writeOK := false
			if current != nil {
				var err error
				written, err = w.writeBatch(current, w.b.data)
				currentHasData = currentHasData || written > 0
				if err == nil && w.cfg.SyncEveryBatch {
					err = w.syncFile(current)
				}
				if err != nil {
					if w.cfg.SyncEveryBatch {
						written = 0
					}
					w.closeFile(&current, currentPath, false, currentHasData, 0, 0)
				} else {
					writeOK = true
				}
			}
			records, bytes := w.resolve(w.b.lengths, written, writeOK)
			// Only complete, healthy batches can end up in a published .log file.
			if writeOK {
				segmentRecords += records
				segmentBytes += bytes
			}
			w.b.data, w.b.lengths = w.b.data[:0], w.b.lengths[:0]
			force = false
			continue
		}
		if stop {
			return false
		}
		select {
		case <-w.wake:
		case <-ticker.C:
			force = true
		case <-rotation.C:
			force = true
			rotation.Reset(untilNextMinute(w.now()))
		}
	}
}
