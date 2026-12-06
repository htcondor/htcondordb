package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// gatherValues collects every sample the registry exports, keyed "<name>{<schedule>}".
func gatherValues(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			key := mf.GetName()
			for _, l := range m.GetLabel() {
				switch l.GetName() {
				case "schedule":
					key += "{" + l.GetValue() + "}"
				case "reason":
					key += "[" + l.GetValue() + "]"
				}
			}
			switch {
			case m.GetCounter() != nil:
				out[key] = m.GetCounter().GetValue()
			case m.GetGauge() != nil:
				out[key] = m.GetGauge().GetValue()
			}
		}
	}
	return out
}

// A failing schedule is visible on /metrics: its failure counter, and a lag that keeps growing
// from the last success rather than resetting.
func TestScheduleCollector(t *testing.T) {
	now := time.Unix(1_800_010_000, 0)
	stats := ScheduleStats{Active: true, Schedules: []Schedule{
		{Name: "daily", Target: "project_daily", Runs: 5, Failures: 2, Skips: 1,
			LastDuration: 1500 * time.Millisecond, CoveredThrough: now.Add(-3 * time.Hour),
			CreatedAt: now.Add(-48 * time.Hour)},
		{Name: "never", Target: "t2", Runs: 1, Failures: 1, Running: true, CreatedAt: now.Add(-10 * time.Minute),
			RetentionExceeded: true},
	}, Unusable: map[string]int{"statement": 2, "interval": 0}}
	c := newScheduleCollector(func() ScheduleStats { return stats }, func() time.Time { return now })
	reg := prometheus.NewRegistry()
	reg.MustRegister(c)

	got := gatherValues(t, reg)
	want := map[string]float64{
		"htcondordb_schedule_active":                                   1,
		"htcondordb_schedule_runs_total{daily}":                        5,
		"htcondordb_schedule_failures_total{daily}":                    2,
		"htcondordb_schedule_skips_total{daily}":                       1,
		"htcondordb_schedule_last_duration_seconds{daily}":             1.5,
		"htcondordb_schedule_covered_through_timestamp_seconds{daily}": float64(now.Add(-3 * time.Hour).Unix()),
		"htcondordb_schedule_lag_seconds{daily}":                       10800,
		"htcondordb_schedule_running{daily}":                           0,
		"htcondordb_schedule_failures_total{never}":                    1,
		"htcondordb_schedule_covered_through_timestamp_seconds{never}": 0,
		"htcondordb_schedule_lag_seconds{never}":                       600,
		"htcondordb_schedule_running{never}":                           1,
		"htcondordb_schedule_retention_exceeded{daily}":                0,
		"htcondordb_schedule_retention_exceeded{never}":                1,
		"htcondordb_schedule_unusable[statement]":                      2,
		"htcondordb_schedule_unusable[interval]":                       0,
	}
	for k, v := range want {
		if g, ok := got[k]; !ok || g != v {
			t.Errorf("%s = %v (present %v), want %v", k, g, ok, v)
		}
	}

	// A node that does not run schedules exports only that fact.
	stats = ScheduleStats{}
	got = gatherValues(t, reg)
	if len(got) != 1 || got["htcondordb_schedule_active"] != 0 {
		t.Fatalf("an inactive node exported %v, want only active=0", got)
	}
}
