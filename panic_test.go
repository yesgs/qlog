package qlog

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestDiagnosticPanicDoesNotStopReporting(t *testing.T) {
	cfg := testConfig(t)
	var calls int
	cfg.ErrorLogger = slog.New(slog.NewTextHandler(errorSinkFunc(func(p []byte) (int, error) {
		calls++
		if calls == 1 {
			panic("broken diagnostic sink")
		}
		return len(p), nil
	}), nil))
	w := newTestWriter(t, cfg, time.Now, func(string) (diskFile, error) { return &testFile{}, nil })
	w.recordTransientIOError("cleanup", os.ErrPermission)
	waitFor(t, func() bool { return w.Stats().DiagnosticPanics == 1 })
	w.recordTransientIOError("cleanup", os.ErrPermission)
	if _, err := w.Write([]byte("still running")); err != nil {
		t.Fatal(err)
	}
	if err := shutdown(t, w); err != nil {
		t.Fatal(err)
	}
	awaitDiagnostics(t, w)
	if s := w.Stats(); calls != 2 || s.DiagnosticPanics != 1 || s.Failed || s.SealedRecords != 1 {
		t.Fatalf("calls=%d stats=%+v", calls, s)
	}
	checkPanicMetrics(t, w, 0, 1)
}

func TestWorkerPanicResolvesBatchAndQueue(t *testing.T) {
	cfg := testConfig(t)
	cfg.BatchRecords, cfg.QueueRecords = 1, 1
	cfg.RecoveryInterval = time.Millisecond
	var logs bytes.Buffer
	cfg.ErrorLogger = slog.New(slog.NewTextHandler(&logs, nil))
	entered, release := make(chan struct{}), make(chan struct{})
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	var closes int
	w, err := newWriter(cfg, func() time.Time { return time.Unix(0, 0) }, func(path string) (diskFile, error) {
		f, err := openLogFile(path)
		if err != nil {
			return nil, err
		}
		return &hookedDiskFile{
			diskFile: f,
			writeFn: func(p []byte) (int, error) {
				if string(p) == "bad\n" {
					close(entered)
					<-release
					panic("write failed")
				}
				return f.Write(p)
			},
			closeFn: func() error {
				closes++
				return f.Close()
			},
		}, nil
	}, sealLogFile)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(t, w) })
	submit := func(p string, want Admission) {
		t.Helper()
		if _, got, err := w.TryWrite([]byte(p)); err != nil || got != want {
			t.Fatalf("submit %q: admission=%v error=%v", p, got, err)
		}
	}
	submit("ok", AdmissionQueued)
	waitFor(t, func() bool { return w.Stats().WrittenRecords == 1 })
	submit("bad", AdmissionQueued)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("write never started")
	}
	submit("queued", AdmissionQueued)
	submit("lost", AdmissionDropped)
	unblock.Do(func() { close(release) })
	waitFor(t, func() bool { return w.Stats().WorkerRestarts == 1 })
	select {
	case <-w.done:
		t.Fatal("restart signalled final shutdown")
	case <-w.diagnostics.done:
		t.Fatal("restart stopped diagnostics")
	default:
	}
	if !errors.Is(w.Err(), ErrWorkerPanic) {
		t.Fatalf("worker failure not reported: %v", w.Err())
	}
	s := w.Stats()
	if s.Closed || s.Closing || !s.Failed || !s.Degraded || s.QueueBytes != 0 || s.QueueRecords != 0 ||
		s.PendingRecords != 0 || s.PendingBytes != 0 || s.FailedRecords != 3 || s.FailedBytes != 16 ||
		s.WorkerPanics != 1 || s.WorkerPanicDroppedRecords != 2 || s.WorkerPanicDroppedBytes != 11 ||
		s.WrittenRecords != 1 || s.WrittenBytes != 3 || s.SealedRecords != 0 || s.RejectedRecords != 0 {
		t.Fatalf("panic accounting: %+v", s)
	}
	active := logPaths(t, w, "*_000001.log.active")
	if closes != 1 || len(logPaths(t, w, "*.log")) != 0 || len(active) != 1 || readLog(t, active[0]) != "ok\n" {
		t.Fatalf("unexpected segment cleanup, closes=%d", closes)
	}
	checkPanicMetrics(t, w, 1, 0)
	submit("resumed", AdmissionQueued)
	waitFor(t, func() bool { return w.Stats().Recoveries == 1 })
	if w.Err() != nil || w.Stats().Degraded || w.Stats().Failed {
		t.Fatalf("stale panic after recovery: %+v", w.Stats())
	}
	submit("after", AdmissionQueued)
	if err := shutdown(t, w); err != nil {
		t.Fatal(err)
	}
	awaitDiagnostics(t, w)
	ready := logPaths(t, w, "*_000002.log")
	if closes != 2 || len(ready) != 1 || readLog(t, ready[0]) != "resumed\nafter\n" ||
		readLog(t, active[0]) != "ok\n" || w.Stats().SealedRecords != 2 {
		t.Fatalf("wrong files after restart: %v stats=%+v", ready, w.Stats())
	}
	if !strings.Contains(logs.String(), "last_operation=worker") || !strings.Contains(logs.String(), "writing resumed") {
		t.Fatalf("missing worker diagnostics: %s", logs.String())
	}
	checkPanicMetrics(t, w, 0, 0)
}

func TestWorkerPanicDuringShutdown(t *testing.T) {
	for _, op := range []string{"open", "write-and-close", "sync", "close", "seal"} {
		t.Run(op, func(t *testing.T) {
			cfg := testConfig(t)
			var closes, seals int
			f := &hookedDiskFile{diskFile: &testFile{}, closeFn: func() error {
				closes++
				if op == "close" || op == "write-and-close" {
					panic("close")
				}
				return nil
			}}
			if op == "write-and-close" {
				f.writeFn = func([]byte) (int, error) { panic("write") }
			}
			if op == "sync" {
				f.syncFn = func() error { panic("sync") }
			}
			w, err := newWriter(cfg, func() time.Time { return time.Unix(0, 0) }, func(string) (diskFile, error) {
				if op == "open" {
					panic("open")
				}
				return f, nil
			}, func(string) error { seals++; panic("seal") })
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write([]byte("record")); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			results := make(chan error, 2)
			for range 2 {
				go func() { results <- w.Shutdown(ctx) }()
			}
			for range 2 {
				if err := <-results; !errors.Is(err, ErrWorkerPanic) {
					t.Fatalf("Shutdown: %v", err)
				}
			}
			cancel()
			if err := w.Shutdown(ctx); !errors.Is(err, ErrWorkerPanic) {
				t.Fatalf("completed shutdown: %v", err)
			}
			awaitDiagnostics(t, w)
			if (op == "open" && closes != 0) || (op != "open" && closes != 1) ||
				(op == "seal" && seals != 1) || (op != "seal" && seals != 0) {
				t.Fatalf("closes=%d seals=%d", closes, seals)
			}
			if s := w.Stats(); !s.Failed || !s.Closed || s.SealedRecords != 0 || s.PendingRecords != 0 ||
				s.WorkerPanics != 1 || s.WorkerRestarts != 0 {
				t.Fatalf("unexpected shutdown stats: %+v", s)
			}
		})
	}
}

func TestWorkerPanicShutdownInterruptsBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		cfg.RecoveryInterval, cfg.BatchRecords = time.Hour, 1
		w := newTestWriter(t, cfg, time.Now, func(string) (diskFile, error) { panic("open") })
		if _, err := w.Write([]byte("first")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if n, a, err := w.TryWrite([]byte("drop")); err != nil || a != AdmissionDropped || n != 4 {
			t.Fatalf("backoff: n=%d admission=%v error=%v", n, a, err)
		}
		start := time.Now()
		if err := shutdown(t, w); !errors.Is(err, ErrWorkerPanic) || time.Since(start) != 0 {
			t.Fatalf("shutdown waited for restart: %v", err)
		}
		awaitDiagnostics(t, w)
		if s := w.Stats(); !s.Closed || !s.Closing || s.WorkerRestarts != 0 || s.WorkerPanics != 1 ||
			s.FailedRecords != 2 || s.WorkerPanicDroppedRecords != 1 || s.DegradedDroppedRecords != 1 {
			t.Fatalf("unexpected shutdown: %+v", s)
		}
		if _, a, err := w.TryWrite([]byte("late")); a != AdmissionRejected || !errors.Is(err, ErrClosed) {
			t.Fatalf("late write: admission=%v error=%v", a, err)
		}
	})
}
