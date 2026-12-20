package qlog

import (
	"io"
	"time"
)

// The sole disk worker never holds mu across a potentially blocking syscall.
func (w *Writer) startIO() time.Time {
	w.mu.Lock()
	start := time.Now()
	w.ioStarted = start
	w.mu.Unlock()
	return start
}

func (w *Writer) finishIO() {
	w.mu.Lock()
	w.ioStarted = time.Time{}
	w.mu.Unlock()
}

func (w *Writer) runIO(fn func() error) error {
	w.startIO()
	defer w.finishIO()
	return fn()
}

func (w *Writer) openFile(path string) (diskFile, error) {
	w.startIO()
	f, err := w.open(path)
	w.finishIO()
	if err != nil {
		w.recordIOError("open", err)
		return nil, err
	}
	w.clearFailure("open")
	return f, nil
}

// writeBatch attempts one write. A short or failed write abandons the segment;
// its complete prefix records may still count as written in buffered mode.
func (w *Writer) writeBatch(f diskFile, p []byte) (int, error) {
	start := w.startIO()
	n, err := f.Write(p)
	elapsed := time.Since(start).Seconds()
	validCount := n >= 0 && n <= len(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	w.mu.Lock()
	w.ioStarted = time.Time{}
	w.stats.WriteCalls++
	w.stats.WriteSeconds += elapsed
	if err != nil {
		w.stats.PartialWriteBytes += uint64(max(0, min(n, len(p))))
	}
	w.mu.Unlock()
	if err != nil {
		w.recordIOError("write", err)
	} else {
		w.clearFailure("write")
	}
	if !validCount {
		return 0, err
	}
	return n, err
}

func (w *Writer) syncFile(f diskFile) error {
	start := w.startIO()
	err := f.Sync()
	w.mu.Lock()
	w.ioStarted = time.Time{}
	w.stats.SyncCalls++
	w.stats.SyncSeconds += time.Since(start).Seconds()
	w.mu.Unlock()
	if err != nil {
		w.recordIOError("sync", err)
	} else {
		w.clearFailure("sync")
	}
	return err
}
