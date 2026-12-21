package parquet

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime/debug"
	"time"

	pq "github.com/parquet-go/parquet-go"
	"github.com/yesgs/qlog/internal/diagnostic"
	"github.com/yesgs/qlog/internal/segment"
)

type file interface {
	io.Writer
	Sync() error
	Close() error
}

func openFile(path string) (file, error) {
	f, err := segment.Open(path)
	if err != nil {
		return nil, err
	}
	return f, nil
}

type active[R any] struct {
	path        string
	minute      int64
	disk        file
	encoder     *pq.GenericWriter[R]
	groupRows   int
	groupStart  int64
	rows, bytes uint64
}

// Count real bytes including the header, dictionaries and footer.
func (a *active[R]) Write(p []byte) (int, error) {
	n, err := a.disk.Write(p)
	a.bytes += uint64(n)
	if n != len(p) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}

func (w *Writer[T, R]) start(a *active[R], minute int64) error {
	w.seq++
	stamp := time.Unix(minute*60, 0).In(w.cfg.Location).Format("200601021504")
	a.minute = minute
	a.path = filepath.Join(w.dir, fmt.Sprintf("%s_%s_%s_%06d%s.active", w.cfg.Name, stamp, w.id, w.seq, w.suffix))
	f, err := w.open(a.path)
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}
	a.disk = f
	a.encoder = pq.NewGenericWriter[R](a, w.options...)
	return nil
}

func (w *Writer[T, R]) flush(a *active[R]) error {
	if a.groupRows == 0 {
		return nil
	}
	if err := a.encoder.Flush(); err != nil {
		return fmt.Errorf("flush row group: %w", err)
	}
	w.mu.Lock()
	w.stats.WrittenRecords += uint64(a.groupRows)
	w.stats.RowGroups++
	w.mu.Unlock()
	a.groupRows = 0
	a.groupStart = a.encoder.Size()
	return nil
}

func (w *Writer[T, R]) encode(a *active[R], rows []R) error {
	const chunk = 64
	for len(rows) > 0 {
		n := min(len(rows), chunk, w.cfg.RowGroupRecords-a.groupRows)
		count, err := a.encoder.Write(rows[:n:n])
		if err != nil {
			return fmt.Errorf("encode: %w", err)
		}
		if count != n {
			return io.ErrShortWrite
		}
		clear(rows[:n])
		rows = rows[n:]
		w.mu.Lock()
		w.stats.EncodedRecords += uint64(n)
		w.mu.Unlock()
		a.rows += uint64(n)
		a.groupRows += n
		if a.groupRows == w.cfg.RowGroupRecords || a.encoder.Size()-a.groupStart >= w.cfg.RowGroupBytes {
			if err := w.flush(a); err != nil {
				return err
			}
		}
	}
	return nil
}

// seal never publishes a failed segment. A successful hard link followed by
// a cleanup error is a publication, so it must not trigger a replay.
func (w *Writer[T, R]) seal(a *active[R]) error {
	if err := w.flush(a); err != nil {
		return err
	}
	if err := a.encoder.Close(); err != nil {
		return fmt.Errorf("footer: %w", err)
	}
	if err := a.disk.Sync(); err != nil {
		return fmt.Errorf("sync: %w", err)
	}
	f := a.disk
	a.disk = nil
	if err := f.Close(); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	err := w.publish(a.path)
	var cleanup *segment.CleanupError
	if err != nil && !errors.As(err, &cleanup) {
		return fmt.Errorf("publish: %w", err)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	s := &w.stats
	s.SealedRecords += a.rows
	s.SealedBytes += a.bytes
	s.SealedFiles++
	if cleanup != nil {
		s.IOErrors++
		w.diag.Record("cleanup", cleanup, s.FailedRecords, 0, false)
	}
	if w.probing {
		w.diag.Recovered(diagnostic.Recovery{Duration: time.Since(w.since), Records: s.FailedRecords - w.failedAtStart})
		s.Recoveries++
		s.Degraded = false
		w.probing = false
		w.failure = nil
		w.backoff = 0
	}
	*a = active[R]{}
	return nil
}

// take copies a single minute into the worker-owned batch. The last partial
// batch is eligible on a tick, minute boundary, probe or shutdown.
func (w *Writer[T, R]) take(a *active[R], force bool) (minute int64, n int, seal, stop, probe bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now().Unix() / 60
	if w.count == 0 {
		stop = w.stats.Closing && w.reserved == 0
		seal = a.disk != nil && (stop || a.minute != now)
		return
	}
	minute = w.ring[w.head].minute
	if a.disk != nil && minute != a.minute {
		seal = true
		return
	}
	probe = w.probing
	if !force && !w.stats.Closing && !probe && w.count < len(w.batch) && minute == now && minute == w.ring[(w.head+w.count-1)%len(w.ring)].minute {
		return
	}
	for n < len(w.batch) && w.count > 0 {
		e := &w.ring[w.head]
		if e.minute != minute {
			break
		}
		w.batch[n] = e.row
		*e = entry[R]{}
		n++
		w.head = (w.head + 1) % len(w.ring)
		w.count--
	}
	return
}

// Each lifetime owns its encoder, file and timers. On failure account for
// everything not yet published, including all previously flushed row groups.
func (w *Writer[T, R]) fail(err error, panicked bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	s := &w.stats
	first := !s.Degraded
	if first {
		w.since = now
		w.failedAtStart = s.FailedRecords
	}
	s.Degraded = true
	w.probing = false
	w.failure = err
	w.generation++
	w.backoff = segment.NextBackoff(w.cfg.RecoveryInterval, w.backoff)
	w.nextAttempt = now.Add(w.backoff)
	s.AbandonedRecords = s.QueuedRecords - s.SealedRecords
	s.FailedRecords = s.AbandonedRecords + s.DroppedRecords
	op := "write"
	if panicked {
		s.WorkerPanics++
		op = "worker"
	} else {
		s.IOErrors++
	}
	clear(w.ring)
	w.head, w.count = 0, 0
	w.diag.Record(op, err, s.FailedRecords, 0, first)
}

func (w *Writer[T, R]) run() {
	defer func() {
		w.mu.Lock()
		w.stats.Closed = true
		w.mu.Unlock()
		close(w.diag.Stop)
		close(w.done)
	}()
	for w.lifetime() {
	}
}

func (w *Writer[T, R]) lifetime() (restart bool) {
	var a active[R]
	var err error
	defer func() {
		recovered := recover()
		if recovered != nil {
			err = fmt.Errorf("%w (%T)\n%s", ErrWorkerPanic, recovered, debug.Stack())
		}
		if err == nil {
			return
		}
		w.fail(err, recovered != nil)
		clear(w.batch)
		restart = true
		// Do not retry Close or finalize any potentially damaged encoder.
		if a.disk != nil {
			defer func() { _ = recover() }()
			_ = a.disk.Close()
		}
	}()
	tick := time.NewTicker(w.cfg.FlushInterval)
	defer tick.Stop()
	untilMinute := func() time.Duration { now := w.now(); return now.Truncate(time.Minute).Add(time.Minute).Sub(now) }
	rotation := time.NewTimer(untilMinute())
	defer rotation.Stop()
	force := false
	for {
		minute, n, seal, stop, probe := w.take(&a, force)
		if seal {
			if err = w.seal(&a); err != nil {
				return
			}
			continue
		}
		if stop {
			return
		}
		if n > 0 {
			if a.disk == nil {
				if err = w.start(&a, minute); err != nil {
					return
				}
			}
			if err = w.encode(&a, w.batch[:n]); err != nil {
				return
			}
			if probe {
				if err = w.seal(&a); err != nil {
					return
				}
			}
			force = false
			continue
		}
		select {
		case <-w.wake:
			force = false
		case <-tick.C:
			force = true
		case <-rotation.C:
			rotation.Reset(untilMinute())
			force = true
		}
	}
}
