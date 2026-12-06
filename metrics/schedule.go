package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// ScheduleStats is what the metrics endpoint needs to know about the scheduled roll-ups. The
// daemon adapts the scheduler's state into it, so this package does not import the scheduler.
type ScheduleStats struct {
	// Active is whether this node runs schedules (it accepts writes under its HA mode).
	Active    bool
	Schedules []Schedule
	// Unusable counts the stored schedules that will not run because their row failed its
	// check, by class of reason. A class with none is reported as 0 when it is present here.
	Unusable map[string]int
	// NotAdopted is 1 for the class of reason the existing schedules table is not run at all
	// (none of its rows), 0 for the other classes; nil reports nothing.
	NotAdopted map[string]int
}

// Schedule is one schedule's counters. Runs, Failures and Skips are totals since the schedule
// was created: they are stored with it, so a restart does not reset them.
type Schedule struct {
	Name, Target          string
	Running               bool
	Runs, Failures, Skips int64
	LastDuration          time.Duration
	CoveredThrough        time.Time // zero: no run has succeeded
	CreatedAt             time.Time
	// RetentionExceeded: the latest run was refused because its window reaches past the
	// source archive's retention.
	RetentionExceeded bool
}

// scheduleCollector exports the scheduler's state, one series per schedule.
//
// The series to alert on is lag_seconds: how far behind now the latest successful run's start
// is. It grows by one interval between runs and resets on each success, so an alert at a few
// intervals catches a schedule that keeps failing, keeps being skipped, or stopped running. A
// schedule that has never succeeded reports the time since it was created.
type scheduleCollector struct {
	stats func() ScheduleStats
	now   func() time.Time

	active, running, runs, failures, skips, duration, covered, lag *prometheus.Desc
	retention, unusable, notAdopted                                *prometheus.Desc
}

// NewScheduleCollector builds the schedule collector. Pass it to Handler as an extra collector.
func NewScheduleCollector(stats func() ScheduleStats) prometheus.Collector {
	return newScheduleCollector(stats, time.Now)
}

func newScheduleCollector(stats func() ScheduleStats, now func() time.Time) *scheduleCollector {
	labels := []string{"schedule", "target"}
	d := func(name, help string, l []string) *prometheus.Desc {
		return prometheus.NewDesc(namespace+"_schedule_"+name, help, l, nil)
	}
	return &scheduleCollector{
		stats:    stats,
		now:      now,
		active:   d("active", "1 if this node runs schedules (it accepts writes under its HA mode), else 0.", nil),
		running:  d("running", "1 while a run of the schedule is in progress.", labels),
		runs:     d("runs_total", "Runs started since the schedule was created.", labels),
		failures: d("failures_total", "Runs that returned an error since the schedule was created.", labels),
		skips: d("skips_total",
			"Intervals that came due while the previous run was still going, and were skipped.", labels),
		duration: d("last_duration_seconds", "Wall-clock seconds the latest finished run took.", labels),
		covered: d("covered_through_timestamp_seconds",
			"Unix time of the latest successful run's start; every source row written before it was "+
				"visible to that run. 0 if no run has succeeded.", labels),
		lag: d("lag_seconds",
			"Seconds between now and covered_through (or the schedule's creation, if no run has "+
				"succeeded). Alert on it exceeding a few intervals.", labels),
		retention: d("retention_exceeded",
			"1 if the latest run was refused because the schedule's window reaches further back than "+
				"the source archive's retention now keeps, else 0.", labels),
		notAdopted: d("not_adopted",
			"1 for the reason the existing schedules table is not this scheduler's and none of its rows run "+
				"(foreign: no schedule_meta record; no_token: recorded by v0.33/v0.34; trust_file: the "+
				"daemon's trust file is missing or unreadable; mismatch: the record's token is not the trust "+
				"file's), else 0. ADOPT SCHEDULES takes a table that is this daemon's.", []string{"reason"}),
		unusable: d("unusable",
			"Stored schedules that will not run because their row failed its check, by class of reason. "+
				"DROP SCHEDULE removes one.", []string{"reason"}),
	}
}

func (c *scheduleCollector) Describe(chan<- *prometheus.Desc) {}

func (c *scheduleCollector) Collect(ch chan<- prometheus.Metric) {
	if c.stats == nil {
		return
	}
	s := c.stats()
	active := 0.0
	if s.Active {
		active = 1
	}
	ch <- prometheus.MustNewConstMetric(c.active, prometheus.GaugeValue, active)
	for reason, n := range s.Unusable {
		ch <- prometheus.MustNewConstMetric(c.unusable, prometheus.GaugeValue, float64(n), reason)
	}
	for reason, n := range s.NotAdopted {
		ch <- prometheus.MustNewConstMetric(c.notAdopted, prometheus.GaugeValue, float64(n), reason)
	}
	now := c.now()
	for _, sc := range s.Schedules {
		lv := []string{sc.Name, sc.Target}
		running := 0.0
		if sc.Running {
			running = 1
		}
		covered, since := 0.0, sc.CreatedAt
		if !sc.CoveredThrough.IsZero() {
			covered, since = float64(sc.CoveredThrough.Unix()), sc.CoveredThrough
		}
		lag := 0.0
		if !since.IsZero() {
			lag = now.Sub(since).Seconds()
		}
		ch <- prometheus.MustNewConstMetric(c.running, prometheus.GaugeValue, running, lv...)
		ch <- prometheus.MustNewConstMetric(c.runs, prometheus.CounterValue, float64(sc.Runs), lv...)
		ch <- prometheus.MustNewConstMetric(c.failures, prometheus.CounterValue, float64(sc.Failures), lv...)
		ch <- prometheus.MustNewConstMetric(c.skips, prometheus.CounterValue, float64(sc.Skips), lv...)
		ch <- prometheus.MustNewConstMetric(c.duration, prometheus.GaugeValue, sc.LastDuration.Seconds(), lv...)
		ch <- prometheus.MustNewConstMetric(c.covered, prometheus.GaugeValue, covered, lv...)
		ch <- prometheus.MustNewConstMetric(c.lag, prometheus.GaugeValue, lag, lv...)
		retention := 0.0
		if sc.RetentionExceeded {
			retention = 1
		}
		ch <- prometheus.MustNewConstMetric(c.retention, prometheus.GaugeValue, retention, lv...)
	}
}
