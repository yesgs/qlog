package qlog

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Run explicitly to exercise real filesystem errors and a full minute of
// production-clock backoff without slowing down every go test invocation.
func TestMinuteDiskOutage(t *testing.T) {
	if os.Getenv("QLOG_TEST_MINUTE_OUTAGE") != "1" {
		t.Skip("set QLOG_TEST_MINUTE_OUTAGE=1 to run the one-minute integration test")
	}
	cfg := testConfig(t)
	cfg.BatchRecords = 1
	var logs bytes.Buffer
	cfg.ErrorLogger = slog.New(slog.NewTextHandler(&logs, nil))
	// A regular file in place of the stream directory forces every open to
	// fail without changing permissions or filling a real disk.
	path := filepath.Join(cfg.BaseDir, cfg.Name)
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	w, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = shutdown(t, w) })
	send := func(text string) Admission {
		t.Helper()
		n, a, err := w.TryWrite([]byte(text))
		if err != nil || n != len(text) {
			t.Fatalf("submission: %d %v", n, err)
		}
		return a
	}
	send("first")
	waitFor(t, func() bool { return w.Stats().Degraded })
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	start := time.Now()
	for time.Since(start) < time.Minute {
		<-ticker.C
		send("lost")
	}
	waitFor(t, func() bool { return w.Stats().PendingRecords == 0 })
	s := w.Stats()
	if !s.Degraded || s.FailedRecords != s.AcceptedRecords || s.FailedBytes != s.AcceptedBytes ||
		s.DegradedDroppedRecords == 0 || s.RecoveryAttempts < 50 || s.RecoveryAttempts > 63 ||
		s.IOErrors != s.RecoveryAttempts+1 || s.Recoveries != 0 {
		t.Fatalf("unexpected outage stats: %+v", s)
	}
	if err := os.Rename(path, path+".blocker"); err != nil {
		t.Fatal(err)
	}
	restored := time.Now()
	for send("resumed") != AdmissionQueued {
		if time.Since(restored) > 2*time.Second {
			t.Fatal("recovery attempt overdue")
		}
		<-ticker.C
	}
	waitFor(t, func() bool { return w.Stats().Recoveries == 1 })
	latency := time.Since(restored)
	send("healthy")
	if err := shutdown(t, w); err != nil {
		t.Fatal(err)
	}
	awaitDiagnostics(t, w)
	final := w.Stats()
	if final.Degraded || final.Failed || final.SealedRecords != 2 || final.PendingRecords != 0 ||
		final.FailedRecords+2 != final.AcceptedRecords || final.FailedBytes+final.WrittenBytes != final.AcceptedBytes {
		t.Fatalf("unexpected recovery: %+v", final)
	}
	var data string
	for _, p := range logPaths(t, w, "*.log") {
		data += readLog(t, p)
	}
	if data != "resumed\nhealthy\n" || strings.Count(logs.String(), "writing resumed") != 1 {
		t.Fatalf("data=%q diagnostics=%s", data, logs.String())
	}
	t.Logf("60s outage: failures=%d attempts=%d admission drops=%d recovery=%s sealed=%d",
		s.IOErrors, s.RecoveryAttempts, s.DegradedDroppedRecords, latency, final.SealedRecords)
}
