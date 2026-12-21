//go:build unix

package qlog

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/yesgs/qlog/internal/diagnostic"
)

func TestDiagnosticStderrKeepsOriginalPipe(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	defer func() { _ = writer.Close() }()
	sink := diagnostic.Stderr{File: writer}
	if _, err := sink.Write([]byte("one")); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("two")); err != nil {
		t.Fatal(err)
	}
	var buf [6]byte
	if _, err := io.ReadFull(reader, buf[:]); err != nil || string(buf[:]) != "onetwo" {
		t.Fatalf("pipe read: %q, %v", buf, err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write([]byte("three")); !errors.Is(err, syscall.EPIPE) {
		t.Fatalf("broken pipe: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write([]byte("four")); err == nil {
		t.Fatal("write succeeded on a closed descriptor")
	}
}

// Only an actual process writing to descriptor 2 exercises Go's SIGPIPE path.
func TestBrokenStderrPipe(t *testing.T) {
	const child = "QLOG_TEST_BROKEN_STDERR"
	if os.Getenv(child) == "1" {
		cfg := testConfig(t)
		cfg.ErrorLogger = nil
		w := newTestWriter(t, cfg, time.Now, func(string) (diskFile, error) { return nil, os.ErrPermission })
		if _, err := w.Write([]byte("record")); err != nil {
			t.Fatal(err)
		}
		if err := shutdown(t, w); err != nil {
			t.Fatal(err)
		}
		awaitDiagnostics(t, w)
		if s := w.Stats(); s.IOErrors != 1 || s.FailedRecords != 1 || s.DiagnosticPanics != 0 {
			t.Fatalf("unexpected stats: %+v", s)
		}
		return
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Close() }()
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBrokenStderrPipe$")
	cmd.Env = append(os.Environ(), child+"=1")
	cmd.Stderr = writer
	if out, err := cmd.Output(); err != nil {
		t.Fatalf("broken stderr terminated the child: %v\n%s", err, out)
	}
}
