package qlog

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestBackoffAndRepeatedRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		cfg.BatchBytes = 64
		var logs bytes.Buffer
		cfg.ErrorLogger = slog.New(slog.NewTextHandler(&logs, nil))
		var opens int
		broken := true
		w := newTestWriter(t, cfg, time.Now, func(string) (diskFile, error) {
			opens++
			if broken {
				return nil, syscall.ENOSPC
			}
			return &testFile{writeFn: func(p []byte) (int, error) {
				if broken {
					return 0, syscall.ENOSPC
				}
				return len(p), nil
			}}, nil
		})
		send := func(text string, want Admission) {
			t.Helper()
			if n, a, err := w.TryWrite([]byte(text)); err != nil || a != want || n != len(text) {
				t.Fatalf("submission: n=%d admission=%v err=%v, want %v", n, a, err, want)
			}
			synctest.Wait()
		}
		send(strings.Repeat("a", 63), AdmissionQueued)
		if !w.Stats().Degraded || opens != 1 || !strings.Contains(logs.String(), "level=ERROR") {
			t.Fatalf("initial failure: %+v %s", w.Stats(), logs.String())
		}
		if _, a, err := w.TryWrite(make([]byte, 64)); a != AdmissionRejected || !errors.Is(err, ErrRecordTooLarge) {
			t.Fatalf("oversized while degraded: %v, %v", a, err)
		}
		for i, ms := range []int{100, 200, 400, 800, 1000, 1000} {
			time.Sleep(time.Duration(ms)*time.Millisecond - time.Nanosecond)
			send("d\r\n", AdmissionDropped)
			if s := w.Stats(); s.PendingRecords != 0 || s.QueueBytes != 0 || opens != i+1 {
				t.Fatalf("early attempt: opens=%d stats=%+v", opens, s)
			}
			time.Sleep(time.Nanosecond)
			broken = i != 5
			// A single small probe must bypass the one-hour flush interval.
			send("p", AdmissionQueued)
			if opens != i+2 {
				t.Fatalf("step %d: opens=%d", i, opens)
			}
		}
		if s := w.Stats(); s.Degraded || s.Failed || s.RecoveryAttempts != 6 || s.Recoveries != 1 ||
			s.DegradedDroppedRecords != 6 || s.FailedRecords != 12 || s.FailedBytes != 86 || s.WrittenRecords != 1 {
			t.Fatalf("recovered: %+v", s)
		}
		if !strings.Contains(logs.String(), "degraded_seconds=3.5 failed_records=12 failed_bytes=86") {
			t.Fatalf("invalid recovery summary: %s", logs.String())
		}
		// A fresh incident starts at 100ms even after the previous cap.
		broken = true
		send(strings.Repeat("b", 63), AdmissionQueued)
		time.Sleep(100 * time.Millisecond)
		broken = false
		send("again", AdmissionQueued)
		if err := shutdown(t, w); err != nil {
			t.Fatal(err)
		}
		awaitDiagnostics(t, w)
		if s := w.Stats(); s.Recoveries != 2 || s.SealedRecords != 1 || strings.Count(logs.String(), "writing resumed") != 2 {
			t.Fatalf("second recovery: %+v %s", s, logs.String())
		}
	})
}

func TestSingleRecoveryProbeWhileSyncBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		cfg.BatchRecords, cfg.SyncEveryBatch = 1, true
		release := make(chan struct{})
		var unblock sync.Once
		defer unblock.Do(func() { close(release) })
		var opens int
		w := newTestWriter(t, cfg, time.Now, func(string) (diskFile, error) {
			opens++
			if opens == 1 {
				return nil, syscall.EIO
			}
			return &ioTestFile{syncFn: func() error { <-release; return nil }}, nil
		})
		if _, err := w.Write([]byte("lost")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(time.Minute)
		if opens != 1 || w.Stats().RecoveryAttempts != 0 {
			t.Fatal("idle writer opened a segment without a record")
		}
		var admitted atomic.Int64
		var producers sync.WaitGroup
		for range 100 {
			producers.Go(func() {
				_, a, err := w.TryWrite([]byte("probe"))
				if err != nil {
					t.Error(err)
				}
				if a == AdmissionQueued {
					admitted.Add(1)
				}
			})
		}
		producers.Wait()
		synctest.Wait()
		time.Sleep(time.Minute)
		if _, a, err := w.TryWrite([]byte("blocked")); err != nil || a != AdmissionDropped {
			t.Fatalf("during recovery: admission=%v err=%v", a, err)
		}
		s := w.Stats()
		if !s.Degraded || admitted.Load() != 1 || opens != 2 || s.RecoveryAttempts != 1 ||
			s.Recoveries != 0 || s.DegradedDroppedRecords != 100 || s.IOInflightSeconds != 60 ||
			s.QueueRecords != 0 || s.PendingRecords != 1 || s.WrittenRecords != 0 {
			t.Fatalf("in-flight probe: %+v, opens=%d admitted=%d", s, opens, admitted.Load())
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := w.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("blocked shutdown: %v", err)
		}
		unblock.Do(func() { close(release) })
		if err := shutdown(t, w); err != nil {
			t.Fatal(err)
		}
		if s := w.Stats(); s.Degraded || s.Recoveries != 1 || s.IOInflightSeconds != 0 || s.SealedRecords != 1 {
			t.Fatalf("after sync: %+v", s)
		}
	})
}

func TestDegradedMinuteOfWriteAndCloseFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		cfg.BatchRecords = 1
		var logs bytes.Buffer
		cfg.ErrorLogger = slog.New(slog.NewTextHandler(&logs, nil))
		broken := true
		w := newTestWriter(t, cfg, time.Now, func(string) (diskFile, error) {
			if broken {
				return &testFile{
					writeFn:  func([]byte) (int, error) { return 0, syscall.ENOSPC },
					closeErr: syscall.EIO,
				}, nil
			}
			return &testFile{}, nil
		})
		// A failed Close in the same attempt must not extend backoff again.
		for range 600 {
			if _, err := w.Write([]byte("x")); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(100 * time.Millisecond)
		}
		synctest.Wait()
		s := w.Stats()
		if s.RecoveryAttempts != 62 || s.WriteCalls != 63 || s.IOErrors != 126 ||
			s.DegradedDroppedRecords != 537 || s.FailedRecords != 600 || s.PendingRecords != 0 {
			t.Fatalf("unexpected backoff or accounting: %+v", s)
		}
		if n := strings.Count(logs.String(), "level=ERROR"); n != 7 {
			t.Fatalf("want initial error and six summaries, got %d: %s", n, logs.String())
		}
		broken = false
		time.Sleep(500 * time.Millisecond)
		if _, err := w.Write([]byte("ok")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if s := w.Stats(); s.Degraded || s.Recoveries != 1 || !errors.Is(w.Err(), syscall.EIO) {
			t.Fatalf("write recovery must leave close failure visible: %+v", s)
		}
		if err := shutdown(t, w); err != nil {
			t.Fatal(err)
		}
		awaitDiagnostics(t, w)
		if s := w.Stats(); s.Failed || s.SealedRecords != 1 ||
			!strings.Contains(logs.String(), "failed_records=600 failed_bytes=1200") {
			t.Fatalf("bad recovery summary: %+v %s", s, logs.String())
		}
	})
}

func TestDegradedRotationDropsCopiedBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		cfg.BatchRecords = 1
		minute := int64(0)
		fail := true
		w := newTestWriter(t, cfg, func() time.Time { return time.Unix(minute*60, 0) }, func(string) (diskFile, error) {
			if fail {
				return &testFile{syncErr: syscall.EIO}, nil
			}
			return &testFile{}, nil
		})
		for _, text := range []string{"before", "next"} {
			if _, err := w.Write([]byte(text)); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			minute++
		}
		if s := w.Stats(); !s.Degraded || s.FailedRecords != 1 || s.FailedBytes != 5 || s.PendingRecords != 0 {
			t.Fatalf("copied batch not resolved: %+v", s)
		}
		fail = false
		time.Sleep(100 * time.Millisecond)
		if _, err := w.Write([]byte("after")); err != nil {
			t.Fatal(err)
		}
		if err := shutdown(t, w); err != nil {
			t.Fatal(err)
		}
		if s := w.Stats(); s.Recoveries != 1 || s.WrittenRecords != 2 || s.SealedRecords != 1 || s.Failed {
			t.Fatalf("rotation recovery: %+v", s)
		}
	})
}

func TestBlockedReporterPreservesLatestFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		cfg.BatchRecords = 1
		var logs bytes.Buffer
		release := make(chan struct{})
		var unblock sync.Once
		defer unblock.Do(func() { close(release) })
		cfg.ErrorLogger = slog.New(slog.NewTextHandler(errorSinkFunc(func(p []byte) (int, error) {
			<-release
			return logs.Write(p)
		}), nil))
		var writes int
		w := newTestWriter(t, cfg, time.Now, func(string) (diskFile, error) {
			return &testFile{writeFn: func(p []byte) (int, error) {
				writes++
				if writes != 2 {
					return 0, syscall.EIO
				}
				return len(p), nil
			}}, nil
		})
		for range 3 {
			if _, err := w.Write([]byte("record")); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(100 * time.Millisecond)
		}
		if err := shutdown(t, w); err != nil {
			t.Fatal(err)
		}
		unblock.Do(func() { close(release) })
		awaitDiagnostics(t, w)
		if s := w.Stats(); !s.Failed || s.Recoveries != 1 || strings.Count(logs.String(), "level=INFO") != 1 ||
			strings.LastIndex(logs.String(), "level=ERROR") < strings.LastIndex(logs.String(), "level=INFO") {
			t.Fatalf("latest failure hidden: %+v %s", s, logs.String())
		}
	})
}
