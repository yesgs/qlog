package qlog

import (
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func checkPanicMetrics(t *testing.T, w *Writer, failed, diagnosticPanics float64) {
	t.Helper()
	registry := prometheus.NewPedanticRegistry()
	if err := registry.Register(NewCollector(w)); err != nil {
		t.Fatal(err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	s := w.Stats()
	want := map[string]float64{
		"qlog_failed":                             failed,
		"qlog_diagnostic_panics_total":            diagnosticPanics,
		"qlog_worker_panics_total":                float64(s.WorkerPanics),
		"qlog_worker_restarts_total":              float64(s.WorkerRestarts),
		"qlog_worker_panic_dropped_records_total": float64(s.WorkerPanicDroppedRecords),
		"qlog_worker_panic_dropped_bytes_total":   float64(s.WorkerPanicDroppedBytes),
	}
	for _, family := range families {
		name := family.GetName()
		value, ok := want[name]
		if !ok {
			continue
		}
		got := family.Metric[0].GetCounter().GetValue()
		if name == "qlog_failed" {
			got = family.Metric[0].GetGauge().GetValue()
		}
		if got != value {
			t.Errorf("%s = %g, want %g", name, got, value)
		}
		delete(want, name)
	}
	if len(want) > 0 {
		t.Fatalf("missing metrics: %v", want)
	}
}

func TestCollectorReportsInvalidDescriptors(t *testing.T) {
	w := newTestWriter(t, testConfig(t), time.Now, openLogFile)
	c := NewCollector(w)
	failure := errors.New("invalid descriptor")
	bad := prometheus.NewInvalidDesc(failure)
	c.counters[0].stream, c.scalars[0].desc = bad, bad
	if err := prometheus.NewRegistry().Register(c); !errors.Is(err, failure) {
		t.Fatalf("registration error: %v", err)
	}
	// A direct Collect call bypasses registry validation.
	ch := make(chan prometheus.Metric, len(c.counters)+len(c.scalars))
	c.Collect(ch)
	close(ch)
	invalid := 0
	for m := range ch {
		if m.Desc() == bad {
			if err := m.Write(nil); !errors.Is(err, failure) {
				t.Fatalf("metric error: %v", err)
			}
			invalid++
		}
	}
	if invalid != 2 {
		t.Fatalf("got %d invalid metrics, want 2", invalid)
	}
}

func TestCollectorReportsIOFailure(t *testing.T) {
	failure := errors.New("disk failure")
	file := &testFile{writeFn: func([]byte) (int, error) { return 0, failure }}
	w := newTestWriter(t, testConfig(t), time.Now, func(string) (diskFile, error) { return file, nil })
	registry := prometheus.NewPedanticRegistry()
	if err := registry.Register(NewCollector(w)); err != nil {
		t.Fatal(err)
	}
	checkFailed := func(want float64) {
		t.Helper()
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, family := range families {
			if family.GetName() == "qlog_failed" {
				if len(family.Metric) != 1 || family.Metric[0].GetGauge().GetValue() != want {
					t.Fatalf("qlog_failed: got %v, want %g", family, want)
				}
				return
			}
		}
		t.Fatal("missing qlog_failed metric")
	}
	checkFailed(0)
	if _, err := w.Write([]byte("record")); err != nil {
		t.Fatal(err)
	}
	if err := shutdown(t, w); err != nil {
		t.Fatalf("unexpected shutdown error: %v", err)
	}
	checkFailed(1)
}

func TestDashboardMetricsExist(t *testing.T) {
	w := newTestWriter(t, testConfig(t), time.Now, func(string) (diskFile, error) { return &testFile{}, nil })
	registry := prometheus.NewPedanticRegistry()
	if err := registry.Register(NewCollector(w)); err != nil {
		t.Fatal(err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	names := make(map[string]bool)
	for _, family := range families {
		names[family.GetName()] = true
	}
	data, err := os.ReadFile("monitoring/grafana-dashboard.json")
	if err != nil {
		t.Fatal(err)
	}
	var dashboard struct {
		Templating struct {
			List []struct {
				Name  string `json:"name"`
				Query string `json:"query"`
			} `json:"list"`
		} `json:"templating"`
		Panels []struct {
			Title   string `json:"title"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(data, &dashboard); err != nil {
		t.Fatal(err)
	}
	metric := regexp.MustCompile(`\bqlog_[a-zA-Z0-9_]+`)
	used := make(map[string]bool)
	check := func(t *testing.T, query string) {
		t.Helper()
		for _, name := range metric.FindAllString(query, -1) {
			used[name] = true
			if !names[name] {
				t.Errorf("query references unexported metric %s", name)
			}
		}
	}
	for _, variable := range dashboard.Templating.List {
		t.Run("variable/"+variable.Name, func(t *testing.T) { check(t, variable.Query) })
	}
	for _, panel := range dashboard.Panels {
		t.Run("panel/"+panel.Title, func(t *testing.T) {
			for _, target := range panel.Targets {
				check(t, target.Expr)
			}
		})
	}
	if !used["qlog_failed"] {
		t.Error("dashboard does not query unresolved I/O failures")
	}
}
