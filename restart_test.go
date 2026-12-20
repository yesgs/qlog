package qlog

import (
	"errors"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestWorkerPanicRestartAcrossOperations(t *testing.T) {
	for _, op := range []string{"open", "write-and-close", "batch-sync", "rotation-sync", "close", "seal", "stat"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := testConfig(t)
				cfg.BatchRecords = 1
				cfg.SyncEveryBatch = op == "batch-sync"
				rotate := op == "rotation-sync" || op == "close" || op == "seal"
				var paths []string
				var closes, seals int
				first := &hookedDiskFile{diskFile: &testFile{}}
				first.closeFn = func() error {
					closes++
					if op == "close" || op == "write-and-close" {
						panic("close")
					}
					return nil
				}
				switch op {
				case "write-and-close":
					first.writeFn = func([]byte) (int, error) { panic("write") }
				case "batch-sync", "rotation-sync":
					first.syncFn = func() error { panic("sync") }
				case "stat":
					first.writeFn = func([]byte) (int, error) { return 0, syscall.EIO }
					first.statFn = func() (os.FileInfo, error) { panic("stat") }
				}
				replacement := &testFile{}
				w, err := newWriter(cfg, time.Now, func(path string) (diskFile, error) {
					paths = append(paths, path)
					if len(paths) > 1 {
						return replacement, nil
					}
					if op == "open" {
						panic("open")
					}
					return first, nil
				}, func(string) error {
					seals++
					if op == "seal" && seals == 1 {
						panic("seal")
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = shutdown(t, w) })
				if _, err := w.Write([]byte("old")); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if rotate {
					time.Sleep(time.Minute)
					synctest.Wait()
				}
				if s := w.Stats(); s.WorkerPanics != 1 || s.WorkerRestarts != 0 || !s.Degraded ||
					s.PendingRecords != 0 || s.IOInflightSeconds != 0 || !errors.Is(w.Err(), ErrWorkerPanic) {
					t.Fatalf("panic: %+v, err=%v", s, w.Err())
				}
				if (op == "open" && closes != 0) || (op != "open" && closes != 1) ||
					(op == "seal" && seals != 1) || (op != "seal" && seals != 0) {
					t.Fatalf("unsafe cleanup: closes=%d seals=%d", closes, seals)
				}
				time.Sleep(100 * time.Millisecond)
				synctest.Wait()
				if _, a, err := w.TryWrite([]byte("new")); a != AdmissionQueued || err != nil {
					t.Fatalf("probe: %v, %v", a, err)
				}
				synctest.Wait()
				if err := shutdown(t, w); err != nil {
					t.Fatal(err)
				}
				if len(paths) != 2 || !strings.HasSuffix(paths[1], "_000002.log.active") ||
					(rotate && minuteFileName(paths[0]) == minuteFileName(paths[1])) {
					t.Fatalf("incorrect segment sequence: %v", paths)
				}
				s := w.Stats()
				if s.WorkerRestarts != 1 || s.Recoveries != 1 || s.RecoveryAttempts != 1 || s.Failed || s.Degraded ||
					s.SealedRecords != 1 || replacement.String() != "new\n" || replacement.closes != 1 ||
					(rotate && s.WorkerPanicDroppedRecords != 0) || (!rotate && s.WorkerPanicDroppedRecords != 1) {
					t.Fatalf("recovery: %+v, data=%q", s, replacement.String())
				}
			})
		})
	}
}

func TestWorkerPanicRestartBackoffAtStartup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		var starts int
		w := newTestWriter(t, cfg, func() time.Time {
			// Until initialization succeeds, only the worker invokes now.
			if starts < 100 {
				starts++
				panic("initialization")
			}
			return time.Now()
		}, func(string) (diskFile, error) { return &testFile{}, nil })
		synctest.Wait()
		for i := 1; i <= 100; i++ {
			delay := []time.Duration{100, 200, 400, 800, 1000}[min(i-1, 4)] * time.Millisecond
			time.Sleep(delay - time.Nanosecond)
			synctest.Wait()
			if s := w.Stats(); s.WorkerPanics != uint64(i) || s.WorkerRestarts != uint64(i-1) ||
				s.Closing || s.Closed || !s.Degraded || s.RecoveryAttempts != 0 {
				t.Fatalf("attempt %d before deadline: %+v", i, s)
			}
			time.Sleep(time.Nanosecond)
			synctest.Wait()
		}
		if s := w.Stats(); s.WorkerRestarts != 100 || !s.Failed || s.WorkerPanicDroppedRecords != 0 {
			t.Fatalf("before first real write: %+v", s)
		}
		if _, err := w.Write([]byte("recovered")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := shutdown(t, w); err != nil {
			t.Fatal(err)
		}
		awaitDiagnostics(t, w)
		if s := w.Stats(); s.Failed || s.Recoveries != 1 || s.SealedRecords != 1 || s.FailedRecords != 0 {
			t.Fatalf("after restart: %+v", s)
		}
	})
}

func TestWorkerPanicAndIOErrorShareBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		cfg.BatchRecords = 1
		var opens int
		w := newTestWriter(t, cfg, time.Now, func(string) (diskFile, error) {
			opens++
			switch opens {
			case 1, 3:
				panic("open")
			case 2:
				return nil, syscall.ENOSPC
			default:
				return &testFile{}, nil
			}
		})
		submit := func(want Admission) {
			t.Helper()
			if _, got, err := w.TryWrite([]byte("x")); got != want || err != nil {
				t.Fatalf("admission=%v want=%v err=%v", got, want, err)
			}
			synctest.Wait()
		}
		submit(AdmissionQueued)
		for _, delay := range []time.Duration{100, 200, 400} {
			time.Sleep(delay*time.Millisecond - time.Nanosecond)
			submit(AdmissionDropped)
			time.Sleep(time.Nanosecond)
			synctest.Wait()
			if !errors.Is(w.Err(), ErrWorkerPanic) || !w.Stats().Degraded {
				t.Fatalf("premature recovery after %d opens: %+v", opens, w.Stats())
			}
			submit(AdmissionQueued)
		}
		if err := shutdown(t, w); err != nil {
			t.Fatal(err)
		}
		if s := w.Stats(); s.Failed || s.WorkerPanics != 2 || s.WorkerRestarts != 2 ||
			s.RecoveryAttempts != 3 || s.Recoveries != 1 || s.IOErrors != 1 || s.SealedRecords != 1 ||
			s.FailedRecords != 6 || s.WorkerPanicDroppedRecords != 2 || s.DegradedDroppedRecords != 3 {
			t.Fatalf("mixed failures: %+v", s)
		}
	})
}

func TestWorkerPanicConcurrentProducers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const producers = 128
		cfg := testConfig(t)
		cfg.QueueBytes, cfg.QueueRecords, cfg.BatchRecords = 4096, producers, 1
		start, release := make(chan struct{}), make(chan struct{})
		var opens int
		w := newTestWriter(t, cfg, time.Now, func(string) (diskFile, error) {
			opens++
			if opens == 1 {
				return &testFile{writeFn: func([]byte) (int, error) {
					<-start
					panic("write")
				}}, nil
			}
			return &testFile{writeFn: func(p []byte) (int, error) {
				<-release
				return len(p), nil
			}}, nil
		})
		submit := func() {
			if _, err := w.Write([]byte("x")); err != nil {
				t.Error(err)
			}
		}
		submit()
		synctest.Wait()
		var group sync.WaitGroup
		for range producers {
			group.Go(func() { <-start; submit() })
		}
		close(start)
		group.Wait()
		synctest.Wait()
		s := w.Stats()
		if s.PendingRecords != 0 || s.FailedRecords != producers+1 || s.WorkerPanics != 1 ||
			s.WorkerPanicDroppedRecords+s.DegradedDroppedRecords != s.FailedRecords ||
			s.WorkerPanicDroppedBytes != 2*s.WorkerPanicDroppedRecords {
			t.Fatalf("concurrent drops: %+v", s)
		}
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		for range producers {
			group.Go(submit)
		}
		group.Wait()
		synctest.Wait()
		s = w.Stats()
		close(release)
		if !s.Degraded || s.PendingRecords != 1 || s.RecoveryAttempts != 1 || s.WorkerRestarts != 1 ||
			s.FailedRecords != 2*producers || s.FailedBytes != 4*producers {
			t.Fatalf("expected exactly one in-flight probe: %+v", s)
		}
		if err := shutdown(t, w); err != nil {
			t.Fatal(err)
		}
		if s := w.Stats(); opens != 2 || s.Failed || s.Recoveries != 1 || s.SealedRecords != 1 || s.PendingRecords != 0 {
			t.Fatalf("after probe: %+v", s)
		}
	})
}
