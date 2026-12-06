// Package schedule stores and runs scheduled roll-ups: INSERT ... SELECT statements the daemon
// reruns on an interval (CREATE SCHEDULE).
//
// Each schedule is one row of repl.ScheduleTable, keyed by its folded name, holding both its
// definition and its status. The daemon owns that table, so it changes only through the
// administrative command and the scheduler; any reader may SELECT from it.
//
// A run is the stored statement's text executed by a repl.Executor over a DAEMON-level session
// to this daemon, so it takes exactly the server-side INSERT ... SELECT path a client's
// statement takes. Only that statement kind is accepted, because only it converges: the
// target's PRIMARY KEY makes a rerun replace the rows the last run wrote. A missed run, a
// repeated run and overlapping windows are therefore all harmless, which is what lets the
// scheduler collapse missed intervals into one run and skip rather than queue a run that would
// overlap the one still going.
package schedule

import (
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"
)

// Attribute names of a schedule's row. The first group is the definition, written by CREATE
// SCHEDULE and never changed by a run; the second is the status, rewritten by every run.
const (
	AttrName      = "Name"
	AttrEvery     = "Every" // seconds
	AttrEveryText = "EveryText"
	AttrStatement = "Statement"
	AttrTarget    = "Target"
	AttrSource    = "Source"
	AttrDialect   = "Dialect"
	AttrCreatedBy = "CreatedBy"
	AttrCreatedAt = "CreatedAt"

	AttrLastStart           = "LastStart"
	AttrLastFinish          = "LastFinish"
	AttrLastSuccess         = "LastSuccess"
	AttrLastRows            = "LastRows"
	AttrLastDurationSeconds = "LastDurationSeconds"
	AttrLastError           = "LastError"
	AttrRuns                = "Runs"
	AttrFailures            = "Failures"
	AttrSkips               = "Skips"
	AttrCoveredThrough      = "CoveredThrough"

	// AttrFormat marks a row as written by this scheduler (value: rowFormat). A pre-existing
	// table named schedules whose rows lack it is not adopted.
	AttrFormat = "ScheduleFormat"
	// AttrUnusable is why a stored row will not be run; absent on a usable row.
	AttrUnusable = "Unusable"
	// AttrResume marks a run a clean shutdown stopped before it was sent: due at the next load.
	AttrResume = "ResumeAtStart"
	// AttrCrashes counts consecutive runs the daemon did not live to finish.
	AttrCrashes = "ConsecutiveCrashes"
	// AttrInProgress is true from a run's start until its outcome is stored.
	AttrInProgress = "RunInProgress"
	// AttrRetentionWarning is why the latest run's window could not be shown to stay within the
	// source archive's retention, or, with AttrRetentionExceeded, why the run was refused.
	AttrRetentionWarning = "RetentionWarning"
	// AttrRetentionExceeded is true when the latest run was refused because its window reaches
	// further back than the source archive's age retention keeps.
	AttrRetentionExceeded = "RetentionExceeded"
)

// rowFormat is the current value of AttrFormat.
const rowFormat = 1

// Definition is what CREATE SCHEDULE stored.
type Definition struct {
	Name      string
	Every     time.Duration
	EveryText string
	Statement string // the INSERT ... SELECT, as written
	Target    string // the table it writes
	Source    string // the table it reads
	Dialect   string // "classad" or "ansi": how the WHERE clause is read
	CreatedBy string
	CreatedAt time.Time
}

// Status is what the runs have done. Times are zero until the event first happens.
type Status struct {
	// LastStart is when the latest run began, and LastFinish when the latest finished run
	// ended. LastStart after LastFinish means a run is in progress (or the daemon stopped
	// during one).
	LastStart  time.Time
	LastFinish time.Time
	// LastSuccess is when the latest successful run ended.
	LastSuccess time.Time
	// CoveredThrough is the start of the latest successful run. Every source row committed
	// before this instant was visible to that run, so every summary row whose window ends
	// before it -- and which that run's WHERE still reached -- reflects all of them.
	CoveredThrough time.Time
	// LastRows is how many rows the latest successful run wrote.
	LastRows int64
	// LastDuration is how long the latest finished run took, successful or not.
	LastDuration time.Duration
	// LastError is the latest finished run's error, and empty once a run succeeds.
	LastError string
	// Runs counts runs started, Failures runs that returned an error or did not finish, and
	// Skips the intervals that came due while the previous run was still going.
	Runs, Failures, Skips int64
	// Crashes counts consecutive runs the daemon stopped during (a crash, a kill); it backs
	// off their retries. Reset by any finished run.
	Crashes int64
	// Resume is set when a clean shutdown stopped a run before it was sent.
	Resume bool
	// InProgress is set from a run's start until its outcome is stored. Read back set, with no
	// Resume, it means the daemon stopped during the run.
	InProgress bool
	// RetentionWarning is the latest run's retention check, re-made before every run against the
	// source's current retention: why the window cannot be shown to stay within it, or why it
	// reaches past it (RetentionExceeded, and the run was refused). Empty when the window is safe.
	RetentionWarning  string
	RetentionExceeded bool
}

// Key is the row key of a schedule: its name folded, since names are matched without case.
func Key(name string) string { return strings.ToLower(name) }

// ad renders a schedule's row.
func ad(def Definition, st Status) *classad.ClassAd {
	a := classad.New()
	a.InsertAttr(AttrFormat, rowFormat)
	a.InsertAttrString(AttrName, def.Name)
	a.InsertAttr(AttrEvery, int64(def.Every/time.Second))
	a.InsertAttrString(AttrEveryText, def.EveryText)
	a.InsertAttrString(AttrStatement, def.Statement)
	a.InsertAttrString(AttrTarget, def.Target)
	a.InsertAttrString(AttrSource, def.Source)
	a.InsertAttrString(AttrDialect, def.Dialect)
	a.InsertAttrString(AttrCreatedBy, def.CreatedBy)
	putTime(a, AttrCreatedAt, def.CreatedAt)

	putTime(a, AttrLastStart, st.LastStart)
	putTime(a, AttrLastFinish, st.LastFinish)
	putTime(a, AttrLastSuccess, st.LastSuccess)
	putTime(a, AttrCoveredThrough, st.CoveredThrough)
	if !st.LastSuccess.IsZero() {
		a.InsertAttr(AttrLastRows, st.LastRows)
	}
	if !st.LastFinish.IsZero() {
		a.InsertAttrFloat(AttrLastDurationSeconds, st.LastDuration.Seconds())
	}
	if st.LastError != "" {
		a.InsertAttrString(AttrLastError, st.LastError)
	}
	a.InsertAttr(AttrRuns, st.Runs)
	a.InsertAttr(AttrFailures, st.Failures)
	a.InsertAttr(AttrSkips, st.Skips)
	if st.Crashes > 0 {
		a.InsertAttr(AttrCrashes, st.Crashes)
	}
	if st.Resume {
		a.InsertAttrBool(AttrResume, true)
	}
	a.InsertAttrBool(AttrInProgress, st.InProgress)
	if st.RetentionWarning != "" {
		a.InsertAttrString(AttrRetentionWarning, st.RetentionWarning)
	}
	if st.RetentionExceeded {
		a.InsertAttrBool(AttrRetentionExceeded, true)
	}
	return a
}

// fromAd reads a schedule's row back.
func fromAd(a *classad.ClassAd) (Definition, Status) {
	var def Definition
	def.Name, _ = a.EvaluateAttrString(AttrName)
	every, _ := a.EvaluateAttrInt(AttrEvery)
	def.Every = time.Duration(every) * time.Second
	def.EveryText, _ = a.EvaluateAttrString(AttrEveryText)
	def.Statement, _ = a.EvaluateAttrString(AttrStatement)
	def.Target, _ = a.EvaluateAttrString(AttrTarget)
	def.Source, _ = a.EvaluateAttrString(AttrSource)
	def.Dialect, _ = a.EvaluateAttrString(AttrDialect)
	def.CreatedBy, _ = a.EvaluateAttrString(AttrCreatedBy)
	def.CreatedAt = getTime(a, AttrCreatedAt)

	var st Status
	st.LastStart = getTime(a, AttrLastStart)
	st.LastFinish = getTime(a, AttrLastFinish)
	st.LastSuccess = getTime(a, AttrLastSuccess)
	st.CoveredThrough = getTime(a, AttrCoveredThrough)
	st.LastRows, _ = a.EvaluateAttrInt(AttrLastRows)
	if secs, ok := a.EvaluateAttrNumber(AttrLastDurationSeconds); ok {
		st.LastDuration = time.Duration(secs * float64(time.Second))
	}
	st.LastError, _ = a.EvaluateAttrString(AttrLastError)
	st.Runs, _ = a.EvaluateAttrInt(AttrRuns)
	st.Failures, _ = a.EvaluateAttrInt(AttrFailures)
	st.Skips, _ = a.EvaluateAttrInt(AttrSkips)
	st.Crashes, _ = a.EvaluateAttrInt(AttrCrashes)
	st.Resume, _ = a.EvaluateAttrBool(AttrResume)
	st.InProgress, _ = a.EvaluateAttrBool(AttrInProgress)
	st.RetentionWarning, _ = a.EvaluateAttrString(AttrRetentionWarning)
	st.RetentionExceeded, _ = a.EvaluateAttrBool(AttrRetentionExceeded)
	return def, st
}

// putTime writes t as unix seconds, and nothing for the zero time, so a reader can tell
// "never" from a date.
func putTime(a *classad.ClassAd, name string, t time.Time) {
	if !t.IsZero() {
		a.InsertAttr(name, t.Unix())
	}
}

func getTime(a *classad.ClassAd, name string) time.Time {
	if n, ok := a.EvaluateAttrInt(name); ok {
		return time.Unix(n, 0)
	}
	return time.Time{}
}
