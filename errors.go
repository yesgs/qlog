package qlog

import (
	"errors"
	"fmt"
	"slices"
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
	w.diagnostics.Record(operation, err, w.stats.FailedRecords, w.stats.FailedBytes, first)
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
	w.diagnostics.Record(operation, err, w.stats.FailedRecords, w.stats.FailedBytes, operation == "worker")
}
