package parquet

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pq "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/yesgs/qlog/internal/segment"
)

type row struct {
	ID    int64  `parquet:"id,delta"`
	Host  string `parquet:"host,dict"`
	Price *int64 `parquet:"price,optional"`
}

func config(t *testing.T) Config[row, row] {
	return Config[row, row]{Name: "request", BaseDir: t.TempDir(), Location: time.FixedZone("UTC+8", 8*3600), ErrorLogger: slog.New(slog.DiscardHandler), Snapshot: func(r row) (row, error) {
		if r.Price != nil {
			r.Price = new(*r.Price)
		}
		return r, nil
	}}
}
func eventually(t *testing.T, check func() bool) {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for !check() {
		if time.Now().After(end) {
			t.Fatal("condition did not become true")
		}
		time.Sleep(time.Millisecond)
	}
}
func paths(t *testing.T, c Config[row, row], pattern string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(c.BaseDir, c.Name, pattern))
	if err != nil {
		t.Fatal(err)
	}
	return files
}
func TestCodecsAndGroups(t *testing.T) {
	for _, tc := range []struct {
		codec Compression
		want  format.CompressionCodec
		ext   string
	}{
		{Snappy, format.Snappy, ".snappy.parquet"}, {Zstd, format.Zstd, ".zstd.parquet"}, {Uncompressed, format.Uncompressed, ".parquet"},
	} {
		t.Run(tc.ext, func(t *testing.T) {
			c := config(t)
			c.Compression = tc.codec
			c.RowGroupRecords = 77
			c.BatchRecords = 105
			ts := time.Date(2026, 12, 20, 16, 0, 2, 0, time.UTC)
			w, err := newWriter(c, func() time.Time { return ts }, openFile, segment.Seal)
			if err != nil {
				t.Fatal(err)
			}
			reg := prometheus.NewRegistry()
			reg.MustRegister(NewCollector(w))
			if w.cfg.QueueRecords != 16384 || w.cfg.RowGroupBytes != 16<<20 {
				t.Fatal("defaults")
			}
			var value int64
			for i := range 205 {
				r := row{ID: 1<<54 + int64(i), Host: "001"}
				if i%2 == 0 {
					value = int64(i)
					r.Price = &value
				}
				if got, err := w.TryWrite(r); err != nil || got != AdmissionQueued {
					t.Fatal(got, err)
				}
			}
			if err = w.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			files := paths(t, c, "*")
			if len(files) != 1 || !strings.Contains(files[0], "request_202612210000_") || !strings.HasSuffix(files[0], "_000001"+tc.ext) {
				t.Fatal(files)
			}
			in, err := os.Open(files[0])
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = in.Close() }()
			info, _ := in.Stat()
			f, err := pq.OpenFile(in, info.Size())
			if err != nil {
				t.Fatal(err)
			}
			if len(f.RowGroups()) != 3 || f.RowGroups()[0].NumRows() != 77 {
				t.Fatal("row group sizing")
			}
			for _, group := range f.Metadata().RowGroups {
				for _, col := range group.Columns {
					if col.MetaData.Codec != tc.want {
						t.Fatal(col.MetaData.Codec)
					}
				}
			}
			rows, err := pq.ReadFile[row](files[0])
			if err != nil || len(rows) != 205 {
				t.Fatalf("rows=%d err=%v", len(rows), err)
			}
			for i, r := range rows {
				if r.ID != 1<<54+int64(i) || r.Host != "001" || (i%2 == 0) != (r.Price != nil) || (r.Price != nil && *r.Price != int64(i)) {
					t.Fatalf("%d: %+v", i, r)
				}
			}
			if s := w.Stats(); s.PendingRecords != 0 || s.SealedRecords != 205 || s.SealedBytes != uint64(info.Size()) || s.RowGroups != 3 || s.FailedRecords != 0 || s.WrittenRecords != 205 || s.EncodedRecords != 205 || !s.Closed {
				t.Fatalf("%+v", s)
			}
			if m, err := reg.Gather(); err != nil || len(m) != len(metrics) {
				t.Fatalf("metrics %d: %v", len(m), err)
			}
		})
	}
}
func TestConfiguration(t *testing.T) {
	type nested struct {
		Value string `parquet:"value,zstd"`
	}
	type bad struct {
		K int64 `parquet:"k,unknown"`
	}
	type dup struct {
		A int64 `parquet:"k"`
		B int64 `parquet:"k"`
	}
	if _, _, err := encoderOptions[struct{ N nested }](Snappy); err == nil {
		t.Fatal("conflict")
	}
	if _, _, err := encoderOptions[nested](Zstd); err != nil {
		t.Fatal(err)
	}
	if _, _, err := encoderOptions[bad](Snappy); err == nil {
		t.Fatal("tag")
	}
	if _, _, err := encoderOptions[dup](Snappy); err == nil {
		t.Fatal("duplicate")
	}
	if _, _, err := encoderOptions[int](Snappy); err == nil {
		t.Fatal("scalar")
	}
	for i := range 5 {
		c := config(t)
		switch i {
		case 0:
			c.Name = "../x"
		case 1:
			c.Snapshot = nil
		case 2:
			c.BatchRecords = 1 << 30
		case 3:
			c.RecoveryInterval = -1
		case 4:
			c.Compression = 99
		}
		if _, err := New(c); err == nil {
			t.Fatalf("accepted %d", i)
		}
	}
}
func TestSnapshotShutdown(t *testing.T) {
	c := config(t)
	c.QueueRecords = 1
	start, finish := make(chan struct{}), make(chan struct{})
	c.Snapshot = func(r row) (row, error) {
		switch r.ID {
		case 0:
			return row{}, io.EOF
		case 1:
			panic("bad")
		case 2:
			close(start)
			<-finish
		}
		return r, nil
	}
	w, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Write(row{}); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if got, err := w.TryWrite(row{ID: 1}); got != AdmissionRejected || !errors.Is(err, ErrSnapshotPanic) {
		t.Fatal(got, err)
	}
	go func() { _ = w.Write(row{ID: 2}) }()
	<-start
	if got, err := w.TryWrite(row{}); got != AdmissionDropped || err != nil {
		t.Fatal(got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = w.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !errors.Is(w.Write(row{}), ErrClosed) {
		t.Fatal("open after shutdown")
	}
	close(finish)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := w.Shutdown(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if s := w.Stats(); s.ReservedRecords != 0 || s.SealedRecords != 1 || s.SnapshotErrors != 2 || s.DroppedRecords != 1 || s.RejectedRecords != 3 {
		t.Fatalf("%+v", s)
	}
}
func TestMinuteRotation(t *testing.T) {
	c := config(t)
	c.FlushInterval = time.Hour
	c.RowGroupBytes = 1
	var sec atomic.Int64
	now := func() time.Time { return time.Unix(sec.Load(), 0) }
	w, err := newWriter(c, now, openFile, segment.Seal)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 70 {
		_ = w.Write(row{ID: int64(i)})
	}
	sec.Store(60)
	_ = w.Write(row{ID: 100})
	eventually(t, func() bool { return w.Stats().SealedRecords == 70 })
	if err = w.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if s := w.Stats(); s.SealedFiles != 2 || s.RowGroups != 3 {
		t.Fatalf("%+v", s)
	}
}

type brokenFile struct {
	*os.File
	op string
}

func (f brokenFile) Sync() error {
	if f.op == "sync" {
		return io.ErrClosedPipe
	}
	return f.File.Sync()
}
func (f brokenFile) Close() error {
	err := f.File.Close()
	if f.op == "close" {
		return io.ErrClosedPipe
	}
	return err
}
func (f brokenFile) Write(p []byte) (int, error) {
	switch f.op {
	case "short":
		return 0, nil
	case "write":
		return 0, io.ErrClosedPipe
	case "panic":
		panic("broken")
	}
	return f.File.Write(p)
}
func TestFinalFailure(t *testing.T) {
	for _, op := range []string{"open", "sync", "close", "write", "short", "panic", "seal", "cleanup"} {
		t.Run(op, func(t *testing.T) {
			c := config(t)
			c.RowGroupRecords = 1
			c.FlushInterval = time.Hour
			w, err := newWriter(c, time.Now, func(path string) (file, error) {
				if op == "open" {
					return nil, io.ErrClosedPipe
				}
				f, err := segment.Open(path)
				return brokenFile{f, op}, err
			}, func(path string) error {
				if op == "seal" {
					return io.ErrClosedPipe
				}
				if err := segment.Seal(path); err != nil {
					return err
				}
				if op == "cleanup" {
					return &segment.CleanupError{Err: io.ErrClosedPipe}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			for range 5 {
				_ = w.Write(row{})
			}
			err = w.Shutdown(t.Context())
			s := w.Stats()
			if op == "cleanup" {
				if err != nil || s.SealedRecords != 5 || s.FailedRecords != 0 || s.IOErrors != 1 {
					t.Fatal(err, s)
				}
			} else if err == nil || w.Shutdown(t.Context()) != err || s.FailedRecords != 5 || s.SealedRecords != 0 || s.PendingRecords != 0 || len(paths(t, c, "*.parquet")) != 0 {
				t.Fatal(err, s)
			}
		})
	}
}

func TestInvalidateAndProbe(t *testing.T) {
	for _, panics := range []bool{false, true} {
		c := config(t)
		c.BatchRecords = 1
		c.RecoveryInterval = 5 * time.Millisecond
		start, finish, late := make(chan struct{}), make(chan struct{}), make(chan Admission)
		c.Snapshot = func(r row) (row, error) {
			if r.ID == 1 {
				close(start)
				<-finish
			}
			return r, nil
		}
		attempts := 0
		w, err := newWriter(c, time.Now, func(path string) (file, error) {
			attempts++
			if attempts == 1 {
				if panics {
					panic("disk")
				}
				return nil, io.ErrClosedPipe
			}
			return openFile(path)
		}, segment.Seal)
		if err != nil {
			t.Fatal(err)
		}
		go func() { result, _ := w.TryWrite(row{ID: 1}); late <- result }()
		<-start
		_ = w.Write(row{ID: 2})
		eventually(t, func() bool { return w.Stats().Degraded })
		eventually(t, func() bool { a, _ := w.TryWrite(row{ID: 3}); return a == AdmissionQueued })
		eventually(t, func() bool { return w.Stats().Recoveries == 1 })
		close(finish)
		if <-late != AdmissionDropped {
			t.Fatal("late snapshot committed")
		}
		_ = w.Write(row{ID: 4})
		if err = w.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		files := paths(t, c, "*.parquet")
		if s := w.Stats(); len(files) != 2 || s.RecoveryAttempts != 1 || s.SealedRecords != 2 || s.AbandonedRecords != 1 || s.PendingRecords != 0 || s.ReservedRecords != 0 || s.ReceivedRecords != s.QueuedRecords+s.DroppedRecords+s.RejectedRecords {
			t.Fatal(files, s)
		}
		for i, path := range files {
			rows, err := pq.ReadFile[row](path)
			if err != nil || len(rows) != 1 || rows[0].ID != int64(i+3) {
				t.Fatal(rows, err)
			}
		}
	}
}

func TestTimedPartialAndIdleSeal(t *testing.T) {
	c := config(t)
	c.FlushInterval = 2 * time.Millisecond
	var current atomic.Int64
	current.Store(int64(time.Minute - 150*time.Millisecond))
	w, err := newWriter(c, func() time.Time { return time.Unix(0, current.Load()) }, openFile, segment.Seal)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Write(row{ID: 7}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return w.Stats().EncodedRecords == 1 })
	if s := w.Stats(); s.SealedFiles != 0 || s.PendingRecords != 1 {
		t.Fatal(s)
	}
	current.Store(int64(time.Minute))
	eventually(t, func() bool { return w.Stats().SealedRecords == 1 })
	if err = w.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(paths(t, c, "*")) != 1 {
		t.Fatal("idle stream should not create empty files")
	}
}

func TestCommitOrderAcrossMinute(t *testing.T) {
	c := config(t)
	var second atomic.Int64
	started, release := make(chan struct{}), make(chan struct{})
	c.Snapshot = func(r row) (row, error) {
		if r.ID == 1 {
			close(started)
			<-release
		}
		return r, nil
	}
	w, err := newWriter(c, func() time.Time { return time.Unix(second.Load(), 0) }, openFile, segment.Seal)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = w.Write(row{ID: 1}) }()
	<-started
	if err = w.Write(row{ID: 2}); err != nil {
		t.Fatal(err)
	}
	second.Store(60)
	close(release)
	if err = w.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	files := paths(t, c, "*.parquet")
	if len(files) != 2 {
		t.Fatal(files)
	}
	for i, path := range files {
		rows, err := pq.ReadFile[row](path)
		if err != nil || len(rows) != 1 || rows[0].ID != int64(2-i) {
			t.Fatal(path, rows, err)
		}
	}
}
