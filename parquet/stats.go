package parquet

import "github.com/prometheus/client_golang/prometheus"

// Stats distinguishes pipeline progress from final outcomes. Counts are per
// writer lifetime. DroppedRecords occur before commit, AbandonedRecords after.
type Stats struct {
	ReceivedRecords, QueuedRecords, DroppedRecords, RejectedRecords        uint64
	QueueDroppedRecords, DegradedDroppedRecords, SnapshotErrors            uint64
	EncodedRecords, WrittenRecords, RowGroups                              uint64
	SealedRecords, SealedBytes, SealedFiles                                uint64
	PendingRecords, AbandonedRecords, FailedRecords                        uint64
	RecoveryAttempts, Recoveries, IOErrors, WorkerPanics, DiagnosticPanics uint64
	QueueRecords, ReservedRecords, QueueCapacityRecords                    int
	Degraded, Closing, Closed                                              bool
}

func (w *Writer[T, R]) Stats() Stats {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := w.stats
	s.PendingRecords = s.QueuedRecords - s.SealedRecords - s.AbandonedRecords
	s.QueueRecords = w.count
	s.ReservedRecords = w.reserved
	s.QueueCapacityRecords = len(w.ring)
	s.DiagnosticPanics = w.diag.Panics.Load()
	return s
}

type metric struct {
	name, help string
	kind       prometheus.ValueType
	value      func(Stats) float64
}

var metrics = []metric{
	{"received_records_total", "Completed admission attempts.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.ReceivedRecords) }},
	{"queued_records_total", "Snapshots committed to the queue.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.QueuedRecords) }},
	{"rejected_records_total", "Rejected calls including snapshot errors.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.RejectedRecords) }},
	{"snapshot_errors_total", "Snapshot errors and panics.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.SnapshotErrors) }},
	{"queue_dropped_records_total", "Records dropped at queue capacity.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.QueueDroppedRecords) }},
	{"degraded_dropped_records_total", "Records dropped during recovery or invalidated by failure.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.DegradedDroppedRecords) }},
	{"abandoned_records_total", "Queued rows lost before publication.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.AbandonedRecords) }},
	{"failed_records_total", "Pre-queue drops and abandoned rows, counted once.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.FailedRecords) }},
	{"encoded_records_total", "Rows submitted to the encoder.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.EncodedRecords) }},
	{"written_records_total", "Rows in flushed row groups, not necessarily sealed.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.WrittenRecords) }},
	{"row_groups_total", "Flushed row groups.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.RowGroups) }},
	{"sealed_records_total", "Rows in published files.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.SealedRecords) }},
	{"sealed_bytes_total", "Actual bytes in published files including footer.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.SealedBytes) }},
	{"sealed_files_total", "Published Parquet files.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.SealedFiles) }},
	{"io_errors_total", "Background write, seal and cleanup failures.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.IOErrors) }},
	{"worker_panics_total", "Recovered worker panics.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.WorkerPanics) }},
	{"diagnostic_panics_total", "Recovered logger panics.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.DiagnosticPanics) }},
	{"recovery_attempts_total", "Single-row probe attempts.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.RecoveryAttempts) }},
	{"recoveries_total", "Published recovery files.", prometheus.CounterValue, func(s Stats) float64 { return float64(s.Recoveries) }},
	{"queue_records", "Committed records waiting for the worker.", prometheus.GaugeValue, func(s Stats) float64 { return float64(s.QueueRecords) }},
	{"reserved_records", "Slots reserved by running snapshots.", prometheus.GaugeValue, func(s Stats) float64 { return float64(s.ReservedRecords) }},
	{"queue_capacity_records", "Maximum queue slots including reservations.", prometheus.GaugeValue, func(s Stats) float64 { return float64(s.QueueCapacityRecords) }},
	{"pending_records", "Queued records awaiting publication or failure.", prometheus.GaugeValue, func(s Stats) float64 { return float64(s.PendingRecords) }},
	{"degraded", "Admission suspended except for recovery probes.", prometheus.GaugeValue, func(s Stats) float64 {
		if s.Degraded {
			return 1
		}
		return 0
	}},
}

// Collector takes one consistent snapshot per scrape.
type Collector struct {
	stats func() Stats
	desc  []*prometheus.Desc
}

func NewCollector[T, R any](w *Writer[T, R]) *Collector {
	c := &Collector{stats: w.Stats}
	labels := prometheus.Labels{"directory": w.dir, "stream": w.cfg.Name}
	for _, m := range metrics {
		c.desc = append(c.desc, prometheus.NewDesc("qlog_parquet_"+m.name, m.help, nil, labels))
	}
	return c
}
func (c *Collector) Describe(out chan<- *prometheus.Desc) {
	for _, d := range c.desc {
		out <- d
	}
}
func (c *Collector) Collect(out chan<- prometheus.Metric) {
	s := c.stats()
	for i, m := range metrics {
		out <- prometheus.MustNewConstMetric(c.desc[i], m.kind, m.value(s))
	}
}
