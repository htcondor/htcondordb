package scheddsync

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
)

// Job resource-usage sampling.
//
// The schedd's shadow pushes a job's resource counters into the job queue on every update it
// makes -- periodic (SHADOW_QUEUE_UPDATE_INTERVAL, default 900s), on every job-state change, on
// each checkpoint, and at termination -- because HTCondor's whitelist of queue-updatable
// attributes (QmgrJobUpdater::common_job_queue_attrs) is included in EVERY update type, not just
// the periodic one. JobSync already parses all of those commits, so a resource-usage time series
// costs no new polling: one sample per committed transaction that moved a usage attribute,
// appended to an archive table that rotates oldest-first.
//
// Two properties of HTCondor's counters shape everything here, and both are counter-intuitive:
//
//   - The memory numbers are HIGH-WATER MARKS, not gauges. MemoryUsage / ResidentSetSize /
//     ImageSize only ever ratchet up (the starter maxes them, then the shadow maxes them again),
//     so a "memory over time" plot is a staircase. Worse, the shadow SEEDS them from the previous
//     run's value, so for RunInstanceID > 0 they are a whole-job maximum wearing this run's
//     timestamp -- that run's real peak was never written anywhere. Consumers must filter to
//     RunInstanceID == 0 to ask a per-run memory question.
//   - The counters do NOT all reset at run start. RemoteUserCpu/RemoteSysCpu are explicitly
//     zeroed; DiskUsage effectively resets on the first starter report; BytesSent/BytesRecvd are
//     deliberately carried across runs; the memory marks are carried too. So a delta is only
//     meaningful within one RunInstanceID, except for the few attributes classed
//     classCrossRunCounter below.
//
// Rates are therefore derived HERE, at ingest, and not at query time: the SQL surface has no
// window functions, no LAG and no self-join, so rate(counter) is simply not expressible as a
// query, and the sampler is the one place that holds both the current and the previous
// observation.

const (
	// SampleTimeAttr is the observation instant: the starter's own clock for when it gathered
	// the numbers (StatsLastUpdateTimeStarter), NOT our ingest clock. Using the starter's
	// timestamp absorbs the shadow's flush delay and this tailer's lag, both of which would
	// otherwise smear the series. It falls back to the ingest clock only when the job carries no
	// starter stats (a universe that publishes none, or a very old shadow).
	SampleTimeAttr = "SampleTime"
	// SampleIntervalAttr is the seconds between this observation and the previous one for the
	// same run, with suspended time subtracted -- the denominator every derived rate uses. Absent
	// on a run's first observation.
	SampleIntervalAttr = "SampleInterval"
	// SampleIntervalClockAttr names the clock SampleInterval was measured on: "starter" (the
	// starter's StatsLastUpdateTimeStarter), "lifetime" (the starter's StatsLifetimeStarter
	// uptime counter) or "ingest" (when this tailer read the commits). Written with
	// SampleInterval; a row with SampleInterval and no SampleIntervalClock predates it, and its
	// interval is the starter's clock unless SampleTimeFromIngest is set.
	SampleIntervalClockAttr = "SampleIntervalClock"
	// SampleTriggerAttr names what caused the commit this sample was taken from, so a panel can
	// narrow to an even series ("periodic") or find run endpoints ("terminal") without a join.
	SampleTriggerAttr = "SampleTrigger"
	// SampleBaselineAttr marks an observation that has no usable predecessor and therefore
	// carries no derived rates: a run's first sample, or the first one after a daemon restart.
	// It is set rather than left implicit so a gap in a rate series is explainable from the data.
	SampleBaselineAttr = "SampleBaseline"
	// SampleLogSeqAttr records the job_queue.log generation (the schedd's op-107
	// LogHistoricalSequenceNumber, bumped on every compaction) the sample came from. Provenance
	// only -- what suppresses a re-read is the flush position, not the record's contents (see
	// flush).
	SampleLogSeqAttr = "LogSeq"
	// SampleLogOffsetAttr records the byte offset, within the LogSeq generation, just past the
	// entry that closed the sample's transaction -- the flush position of flush, which is how the
	// sampler itself recognises a sample it already wrote. A transaction samples each job at most
	// once, so (LogSeq, LogOffset, Key) names one sample: a federation hub dedups replayed samples
	// by it, where (job, run, SampleTime, trigger) is not unique -- ingest-clock samples of one job
	// read in one pass share a SampleTime.
	SampleLogOffsetAttr = "LogOffset"
)

// DefaultJobMetricsTable is the archive table job samples are appended to.
const DefaultJobMetricsTable = "job_metrics"

// numShadowStartsAttr is the schedd-maintained count of shadows spawned for a job. HTCondor's own
// epoch writer derives the run-instance id from it as NumShadowStarts-1
// (job_ad_instance_recording.cpp), so deriving RunInstanceID the same way is what lets a sample
// series and an epoch_history record refer to the same run without translation.
const numShadowStartsAttr = "NumShadowStarts"

// statsClockAttr is the starter's own "when I gathered these" timestamp, renamed by the shadow so
// it does not collide with schedd statistics of the same name.
//
// It is rarely there. The starter publishes StatsLastUpdateTime only at the VERBOSE level
// (StarterStatistics::Publish, vanilla_proc.cpp), and its default publish flags are BASIC|RECENT
// unless STATISTICS_TO_PUBLISH asks for STARTER:2 -- so although the shadow renames it and the
// schedd's queue-update list (qmgr_job_updater.cpp) carries it, a default starter never sends it.
// On ap2001 not one of a million samples had it.
const statsClockAttr = "StatsLastUpdateTimeStarter"

// statsLifetimeAttr is the starter's uptime counter, seconds since the starter's job object was
// created (generic_stats_Tick: now - InitTime, ticked as the update ad is built). It is published
// at the BASIC level, so every update carries it beside the counters it was gathered with, and
// its difference between two updates is the starter's own elapsed time between them: the
// interval clock when statsClockAttr is absent. It restarts with each starter, so a value seen
// across a run boundary is the previous run's -- which the run-boundary rule already refuses.
const statsLifetimeAttr = "StatsLifetimeStarter"

// intervalClock is the clock an observation's interval is measured on.
type intervalClock uint8

const (
	// clockIngest is when this tailer read the commit. Its differences are tailer timing: a
	// batch of commits read within a second divides a five-minute counter delta by one.
	clockIngest intervalClock = iota
	// clockStarter is StatsLastUpdateTimeStarter, the starter's own timestamp.
	clockStarter
	// clockLifetime is StatsLifetimeStarter, the starter's uptime counter.
	clockLifetime
)

func (c intervalClock) String() string {
	switch c {
	case clockStarter:
		return "starter"
	case clockLifetime:
		return "lifetime"
	}
	return "ingest"
}

// attrClass says how an attribute behaves over time, which decides whether differentiating it is
// meaningful and across what span.
type attrClass uint8

const (
	// classContext is identity, axes and denominators: copied verbatim, never differentiated.
	classContext attrClass = iota
	// classHWM is a high-water mark: monotone, and for the memory family carried across runs.
	// Copied verbatim; a ratio against its Request* denominator is derived, but never a rate.
	classHWM
	// classRunCounter is cumulative WITHIN a run and reset at run start. Differentiating it
	// across a RunInstanceID boundary is meaningless, so the sampler refuses to.
	classRunCounter
	// classCrossRunCounter is cumulative across runs by design (the shadow seeds it from the job
	// ad). A delta spanning a run boundary is correct for these, and only these.
	classCrossRunCounter
	// classGauge is instantaneous, or already a rate over the starter's own recent window.
	// Copied verbatim and plotted directly.
	classGauge
)

// sampleAttrs is the projection: every attribute copied from the job row into a sample, and how it
// behaves. Keeping it a fixed, flat, all-scalar set is deliberate -- it is what lets the archive's
// columnar segments carry essentially the whole record in columns (nested ClassAds such as
// TransferInputStats fall back to row form, which is why they are excluded).
//
// Units, because they are not uniform and a ratio built from the wrong pair is silently wrong:
// MemoryUsage is MiB; ResidentSetSize / ProportionalSetSize / ImageSize / DiskUsage are KiB;
// RequestMemory is MiB and RequestDisk is KiB (so MemoryUsage/RequestMemory and
// DiskUsage/RequestDisk are the two ratios whose units agree); CPU is seconds; block I/O is bytes
// (the *Kbytes variants are KiB); NetworkIn/NetworkOut are MB and are only populated for
// container universes.
var sampleAttrs = map[string]attrClass{
	// identity, axes, denominators
	"ClusterId":                    classContext,
	"ProcId":                       classContext,
	"GlobalJobId":                  classContext,
	"Owner":                        classContext,
	"User":                         classContext,
	"RemoteHost":                   classContext,
	"JobStatus":                    classContext,
	"JobUniverse":                  classContext,
	"JobCurrentStartExecutingDate": classContext,
	"NumJobStarts":                 classContext,
	numShadowStartsAttr:            classContext,
	"RequestCpus":                  classContext,
	"RequestMemory":                classContext,
	"RequestDisk":                  classContext,
	"RequestGpus":                  classContext,
	"TotalSuspensions":             classContext,
	statsLifetimeAttr:              classContext,

	// high-water marks
	"MemoryUsage":         classHWM,
	"ResidentSetSize":     classHWM,
	"ProportionalSetSize": classHWM,
	"ImageSize":           classHWM,
	"DiskUsage":           classHWM,
	"ScratchDirFileCount": classHWM,

	// cumulative within a run
	"RemoteUserCpu":      classRunCounter,
	"RemoteSysCpu":       classRunCounter,
	"BlockReadBytes":     classRunCounter,
	"BlockWriteBytes":    classRunCounter,
	"BlockReads":         classRunCounter,
	"BlockWrites":        classRunCounter,
	"NetworkIn":          classRunCounter,
	"NetworkOut":         classRunCounter,
	"JobCpuInstructions": classRunCounter,

	// cumulative across runs
	"CumulativeRemoteUserCpu":  classCrossRunCounter,
	"CumulativeRemoteSysCpu":   classCrossRunCounter,
	"BytesSent":                classCrossRunCounter,
	"BytesRecvd":               classCrossRunCounter,
	"CumulativeSuspensionTime": classCrossRunCounter,
	"CommittedTime":            classCrossRunCounter,
	"CommittedSlotTime":        classCrossRunCounter,
	"CumulativeTransferTime":   classCrossRunCounter,

	// instantaneous, or already windowed by the starter
	//
	// CurrentResidentSetSize is the one number in this table that is a true memory GAUGE rather
	// than a ratchet -- the RSS the starter measured, before the high-water maxes are applied.
	// It does not exist in HTCondor yet (see the design doc's upstream asks); recording it here
	// costs nothing on a pool that does not publish it, because an absent attribute is simply not
	// written, and means a pool that gains it starts plotting real working-set curves with no
	// change here.
	"CurrentResidentSetSize":     classGauge,
	"IOWait":                     classGauge,
	"JobVMCpuUtilization":        classGauge,
	"CpusUsage":                  classGauge,
	"GPUsAverageUsage":           classGauge,
	"RecentBlockReadBytes":       classGauge,
	"RecentBlockWriteBytes":      classGauge,
	"RecentBlockReads":           classGauge,
	"RecentBlockWrites":          classGauge,
	"RecentStatsLifetimeStarter": classGauge,
}

// derivedRate is one rate column computed at ingest: the summed delta of In over the sample
// interval. CrossRun marks the few whose inputs accumulate across runs (classCrossRunCounter), so
// a delta spanning a run boundary is still correct; every other rate is suppressed at the seam.
type derivedRate struct {
	Out string
	In  []string
	// Doc is what the column means, kept next to the definition so the docs and the code cannot
	// drift apart. Not emitted.
	Doc string
}

var derivedRates = []derivedRate{
	{Out: "CpuUtil", In: []string{"RemoteUserCpu", "RemoteSysCpu"},
		Doc: "cores used over the interval (CPU-seconds per second)"},
	{Out: "BlockReadRate", In: []string{"BlockReadBytes"}, Doc: "bytes/s read from disk"},
	{Out: "BlockWriteRate", In: []string{"BlockWriteBytes"}, Doc: "bytes/s written to disk"},
	{Out: "BlockReadOpRate", In: []string{"BlockReads"}, Doc: "read ops/s"},
	{Out: "BlockWriteOpRate", In: []string{"BlockWrites"}, Doc: "write ops/s"},
	{Out: "NetworkInRate", In: []string{"NetworkIn"}, Doc: "MB/s in (container universes only)"},
	{Out: "NetworkOutRate", In: []string{"NetworkOut"}, Doc: "MB/s out (container universes only)"},
	{Out: "InstructionRate", In: []string{"JobCpuInstructions"}, Doc: "CPU instructions/s (Linux)"},
	// Split rather than summed: a multi-input rate needs EVERY input reported (see sumDelta), so
	// summing these would make the transfer rate vanish whenever only one direction was active.
	// They also accumulate across runs, which is what makes them safe to differentiate at a seam.
	{Out: "BytesSentRate", In: []string{"BytesSent"},
		Doc: "bytes/s sent to the execute node (input transfer)"},
	{Out: "BytesRecvdRate", In: []string{"BytesRecvd"},
		Doc: "bytes/s received from the execute node (output transfer)"},
}

// derivedRatio is a fraction of a resource's usage to its request. No predecessor is needed, so
// these are emitted on every sample including a baseline one.
//
// Scale converts the numerator into the denominator's units, and exists because the units in this
// table are NOT uniform -- MemoryUsage is MiB while ResidentSetSize is KiB, against a RequestMemory
// in MiB -- so a ratio built from the wrong pair is silently wrong by a factor of 1024 rather than
// visibly broken. Doing the conversion once here, next to the declaration, is the point.
type derivedRatio struct {
	Out, Num, Den string
	Scale         float64 // multiplies Num before dividing; 0 means 1
}

var derivedRatios = []derivedRatio{
	// Both MiB. This is a HIGH-WATER-MARK ratio (see the package comment): for RunInstanceID > 0
	// the numerator is the maximum over all of the job's runs, not this one's.
	{Out: "MemUtil", Num: "MemoryUsage", Den: "RequestMemory"},
	// KiB over MiB. The gauge counterpart of MemUtil, and the only one of the two that can go
	// down -- so it is the one to plot against a memory request over time.
	{Out: "CurrentMemUtil", Num: "CurrentResidentSetSize", Den: "RequestMemory", Scale: 1.0 / 1024},
	// Both KiB.
	{Out: "DiskUtil", Num: "DiskUsage", Den: "RequestDisk"},
}

// sampleTrigger classifies the commit a sample was taken from. Ordered by precedence: when one
// transaction carries several kinds of change, the highest wins, because that is the one a reader
// would name it by.
type sampleTrigger uint8

const (
	triggerNone sampleTrigger = iota
	// triggerChirp: only an admin-configured extra attribute moved -- i.e. the job wrote its own
	// metric via condor_chirp and nothing else changed.
	triggerChirp
	// triggerUpdate: a usage attribute moved with no other signal (the shadow flushed without the
	// starter's stats clock advancing).
	triggerUpdate
	// triggerPeriodic: the starter's stats clock advanced, so these are genuinely fresh numbers.
	triggerPeriodic
	// triggerStatus: the job changed state (started executing, suspended, began/finished a
	// transfer, reconnected).
	triggerStatus
	// triggerCheckpoint: a checkpoint completed.
	triggerCheckpoint
	// triggerTerminal: the run ended (completed, evicted, held, removed). The sample taken from
	// this commit is the run's endpoint -- the reason a resource plot needs no epoch_history
	// lookup to find where a run finished.
	triggerTerminal
)

func (t sampleTrigger) String() string {
	switch t {
	case triggerChirp:
		return "chirp"
	case triggerUpdate:
		return "update"
	case triggerPeriodic:
		return "periodic"
	case triggerStatus:
		return "status"
	case triggerCheckpoint:
		return "checkpoint"
	case triggerTerminal:
		return "terminal"
	}
	return "none"
}

// triggerFor classifies one attribute name. Attributes not named here and not in sampleAttrs
// contribute nothing (triggerNone) unless the admin configured them, which the caller handles.
//
// This runs on every SetAttribute in job_queue.log, so the name is case-folded into a stack
// buffer rather than through strings.ToLower, which allocates for every CamelCase name -- that
// is to say, for all of them.
func triggerFor(name string) sampleTrigger {
	var buf [maxFoldName]byte
	b, ok := foldAttr(name, &buf)
	if !ok {
		return triggerForFolded(strings.ToLower(name))
	}
	return triggerForFolded(string(b))
}

// triggerForFolded is triggerFor with the name already lowercased. Taking a string the caller
// built from a stack buffer is what keeps the lookups below allocation-free: the compiler
// special-cases a string([]byte) conversion used only as a map key.
func triggerForFolded(lower string) sampleTrigger {
	if t, ok := triggerByName[lower]; ok {
		return t
	}
	// Only a USAGE attribute makes an otherwise-unremarkable commit worth sampling. The context
	// attributes (Owner, RequestMemory, ClusterId, ...) are carried on every sample but are not
	// themselves observations, and treating them as triggers would sample every job at submit
	// time -- a record per job in a 100k-job submit burst, none of which has run yet.
	if canon, ok := attrFold[lower]; ok && sampleAttrs[canon] != classContext {
		return triggerUpdate
	}
	return triggerNone
}

// triggerByName is the attribute-name half of triggerFor, keyed by the lowercased name.
var triggerByName = func() map[string]sampleTrigger {
	m := map[string]sampleTrigger{}
	add := func(t sampleTrigger, names ...string) {
		for _, n := range names {
			m[strings.ToLower(n)] = t
		}
	}
	// The starter's two clocks. Either one advancing is a fresh report, and that is the whole of
	// what makes a sample periodic: a job can run for hours moving no counter at all -- blocked
	// on a read, wedged, waiting on a lock -- and those are the hours an operator most wants a
	// series for. Without this, nothing in such a flush has moved and the job falls out of the
	// data entirely, leaving a gap indistinguishable from a dead tailer.
	//
	// StatsLifetimeStarter is the one that is always there (BASIC level, in the schedd's
	// queue-update whitelist); StatsLastUpdateTimeStarter is a verbose-level statistic a default
	// starter never sends. Neither advances when the SAME update is committed twice, which is
	// what keeps a replayed commit from counting as a second observation.
	add(triggerPeriodic, statsClockAttr, statsLifetimeAttr)
	// Deliberately NOT CompletionDate: the schedd writes it as 0 at SUBMIT, so it is a terminal
	// signal only by its value, never by being set. JobStatus and ExitCode carry the real
	// transition.
	add(triggerTerminal, "ExitCode", "ExitBySignal", "ExitSignal", "ExitReason", "JobExitStatus",
		"TerminationPending", "RemoveReason", "HoldReason", "HoldReasonCode",
		"VacateReason", "LastVacateTime")
	add(triggerCheckpoint, "JobCheckpointNumber", "LastCheckpointTime", "NumCkpts")
	add(triggerStatus, "JobStatus", "TransferringInput", "TransferringOutput", "TransferQueued",
		"LastSuspensionTime", "NumJobStarts", numShadowStartsAttr,
		"JobCurrentStartExecutingDate", "JobCurrentReconnectAttempt")
	return m
}()

// maxFoldName bounds the stack buffer foldAttr lowercases into. ClassAd attribute names are short
// identifiers; a longer one takes the allocating path, which is correct, just slower.
const maxFoldName = 128

// foldAttr lowercases an ASCII attribute name into buf and returns the prefix holding it, so that
// a lookup written as m[string(b)] does not allocate -- the compiler special-cases a string([]byte)
// conversion used only as a map key. Reports false for a name that is non-ASCII or too long, where
// the caller must lower it properly: Unicode lowercasing is not length-preserving and cannot be
// done in place.
func foldAttr(name string, buf *[maxFoldName]byte) ([]byte, bool) {
	n := len(name)
	if n == 0 || n > maxFoldName {
		return nil, false
	}
	b := buf[:n]
	for i := 0; i < n; i++ {
		ch := name[i]
		if ch >= 0x80 {
			return nil, false
		}
		if 'A' <= ch && ch <= 'Z' {
			ch += 'a' - 'A'
		}
		b[i] = ch
	}
	return b, true
}

// canonAttr resolves an attribute name to the spelling used as a key in sampleAttrs. ClassAd
// names are case-insensitive but Go maps are not, so a lookup has to go through here.
func canonAttr(name string) string {
	if _, ok := sampleAttrs[name]; ok {
		return name
	}
	var buf [maxFoldName]byte
	if b, ok := foldAttr(name, &buf); ok {
		if c, found := attrFold[string(b)]; found {
			return c
		}
		return name
	}
	if c, ok := attrFold[strings.ToLower(name)]; ok {
		return c
	}
	return name
}

var attrFold = func() map[string]string {
	m := make(map[string]string, len(sampleAttrs))
	for k := range sampleAttrs {
		m[strings.ToLower(k)] = k
	}
	return m
}()

// usageSuffixes are the endings HTCondor's shadow itself uses to decide that an attribute from the
// starter is a resource metric worth forwarding to the queue (remoteresource.cpp). Matching them
// here is what picks up custom machine resources -- GPUsUsage, GPUsAverageUsage and any
// STARTD_CRON metric -- without naming each one, since which of them exist depends on how the
// pool's GPU monitor is configured.
var usageSuffixes = []string{"Usage", "AverageUsage"}

func hasUsageSuffix(name string) bool {
	for _, s := range usageSuffixes {
		if len(name) > len(s) && strings.HasSuffix(name, s) {
			return true
		}
	}
	return false
}

// prevObservation is the last sample emitted for one job: everything needed to differentiate the
// next one. It is a CACHE, not a record -- it is rebuilt from the stream after a restart (the
// first post-restart sample per job is simply a baseline with no rates), and nothing durable
// depends on it. Bounded by the number of RUNNING jobs, not by queue size: entries are dropped
// when a run ends or the job leaves the queue.
type prevObservation struct {
	run        int64
	sampleTime int64
	suspended  float64            // CumulativeSuspensionTime, to net out suspended time
	elapsed    float64            // SampleTime - JobCurrentStartExecutingDate, for de-averaging GPU
	counters   map[string]float64 // raw values of every classRunCounter/classCrossRunCounter present
	gpuAvg     float64
	hasGPU     bool
	jobStatus  int64
	// clock records WHICH CLOCK the interval to the next observation is measured on.
	// Differentiating a starter-clock instant against an ingest-clock one measures the AP/EP skew
	// as if it were elapsed time: with the AP behind, the interval can even go negative and
	// silently drop every rate in the window. No two clocks are comparable, so an interval
	// spanning two is refused.
	clock intervalClock
	// lifetime is StatsLifetimeStarter, for clockLifetime.
	lifetime float64
	// staleLifetime marks a lifetime that may be the PREVIOUS starter's: the value a run's first
	// observation carries (the job ad still holds the last run's until the new starter reports),
	// and that same value carried forward until it changes. Measured from it, an interval spans
	// two starters' uptimes -- too short whenever the previous run was shorter than the new
	// starter's first report -- so no rate is derived from a stale base.
	staleLifetime bool
}

// JobMetricsConfig configures the sampler.
type JobMetricsConfig struct {
	// Archive is the table samples are appended to. Nil disables sampling entirely.
	Archive *db.ArchiveTable
	// Attrs names ADDITIONAL job attributes to copy into every sample -- an AccountingGroup, a
	// ProjectName, or a metric the job sets with condor_chirp. Naming one here is the whole cost
	// of turning it into a plottable series, because it is already flowing through
	// job_queue.log; the sampler simply was not looking at it.
	Attrs []string
	// Derived names an extra column per entry, computed by evaluating a ClassAd expression
	// against the finished sample. Unlike Attrs, which copies an attribute the job already has,
	// this computes one that does not exist anywhere -- which is what a GROUP BY dimension needs,
	// because a computed group key is evaluated CLIENT-side (every matching row crosses the wire)
	// while a stored attribute groups server-side and can carry a categorical index.
	//
	// The expression sees the whole sample, including the rates derived above, so
	// `CpuUtil / RequestCpus` works -- and that one cannot be written as a query at all, since an
	// aggregate's argument may not contain an expression and subqueries are unsupported.
	Derived []DerivedColumn
	// MinInterval throttles redundant samples for one job: a periodic/update/chirp commit closer
	// than this to the job's previous sample is dropped. It is a volume backstop, not a filter --
	// a state change, a run change and a terminal sample are NEVER dropped, because the endpoint
	// and transition guarantees depend on them. 0 disables the throttle.
	MinInterval time.Duration
	// Store persists the position through which samples have been flushed, so a restart does not
	// re-append the window the tailer re-reads. Nil keeps the sampler in-memory only.
	Store  PositionStore
	Logger *slog.Logger
}

// DerivedColumn is one admin-configured computed column: a name and the ClassAd expression whose
// value it takes, evaluated once per sample.
type DerivedColumn struct {
	Name string
	Expr string
}

// compiledDerived is a DerivedColumn with its expression parsed once at construction rather than
// per sample -- this runs on every commit for every running job.
type compiledDerived struct {
	name string
	src  string
	expr *classad.Expr
}

// compileDerived parses the configured expressions, returning the usable ones and a description of
// each that failed. A bad expression is dropped rather than fataling the daemon: sampling is a
// diagnostic, and one mistyped column is not a reason to stop mirroring a schedd. The caller logs
// the failures, so it is not silent either.
func compileDerived(cols []DerivedColumn) ([]compiledDerived, []string) {
	var out []compiledDerived
	var bad []string
	for _, c := range cols {
		name := strings.TrimSpace(c.Name)
		src := strings.TrimSpace(c.Expr)
		if name == "" || src == "" {
			continue
		}
		// Refusing to shadow a built-in column: a derived MemUtil that disagreed with the one
		// this file computes would be indistinguishable in the archive afterwards.
		if _, taken := sampleAttrs[canonAttr(name)]; taken || isBuiltinDerived(name) {
			bad = append(bad, fmt.Sprintf("%s (name is already a built-in column)", name))
			continue
		}
		expr, err := classad.ParseExpr(src)
		if err != nil {
			bad = append(bad, fmt.Sprintf("%s = %q (%v)", name, src, err))
			continue
		}
		out = append(out, compiledDerived{name: name, src: src, expr: expr})
	}
	return out, bad
}

// isBuiltinDerived reports whether name is one of the columns this file computes.
func isBuiltinDerived(name string) bool {
	for _, r := range derivedRates {
		if strings.EqualFold(r.Out, name) {
			return true
		}
	}
	for _, r := range derivedRatios {
		if strings.EqualFold(r.Out, name) {
			return true
		}
	}
	switch strings.ToLower(name) {
	case "gpuutil", strings.ToLower(SampleTimeAttr), strings.ToLower(SampleIntervalAttr),
		strings.ToLower(SampleIntervalClockAttr),
		strings.ToLower(SampleTriggerAttr), strings.ToLower(SampleBaselineAttr),
		strings.ToLower(SampleLogSeqAttr), strings.ToLower(RunInstanceAttr), strings.ToLower(KeyAttr):
		return true
	}
	return false
}

// jobMetrics samples running jobs' resource counters out of the job_queue.log stream. It is owned
// by a JobSync and is only ever touched from that syncer's goroutine, so it needs no locking of
// its own; the atomic counters exist only because Status() reads them from another one.
type jobMetrics struct {
	archive     *db.ArchiveTable
	log         *slog.Logger
	extra       []string
	extraFold   map[string]struct{}
	derived     []compiledDerived
	minInterval int64 // seconds
	now         func() time.Time

	// pending accumulates, for the transaction currently being replayed, which job keys moved and
	// the strongest trigger seen for each. Collected at commit and cleared on commit or abort.
	pending map[string]sampleTrigger

	// preimage holds, per job key, the row as it stood before the transaction currently being
	// replayed first wrote a sample-triggering attribute of it -- what note compares an incoming
	// write against to tell a value that MOVED from one that was merely re-sent. A nil entry
	// records that there is nothing to compare against, either because the key is not in the view
	// or because this transaction replaced the whole ad (see resetPre). Lives for one
	// transaction: cleared with pending, at commit or abort.
	preimage map[string]*classad.ClassAd

	// prev is the per-job predecessor cache described on prevObservation.
	prev map[string]*prevObservation

	// ended records, per job, the last RunInstanceID whose endpoint sample was already emitted.
	//
	// It exists because HTCondor starts a run in TWO transactions and bumps NumShadowStarts in the
	// SECOND one: Scheduler::start_std calls mark_serial_job_running() -- its own transaction,
	// setting JobStatus=2 and nothing else of interest -- before add_shadow_rec(), which is where
	// NumShadowStarts moves (schedd.cpp). So on the JobStatus=2 commit the row still reports the
	// id of the run that just ENDED, and without this the sampler emits an extra sample for that
	// finished run, after its own endpoint, carrying the previous run's counters.
	//
	// This is the same shape as the endpoint rule itself: a logical state change that HTCondor
	// spreads over several commits cannot be read from any one of them.
	ended map[string]int64

	// mark is the log position through which samples have been flushed, restored at startup from
	// store. Everything at or before it has already been written; see flush.
	mark  logPos
	store PositionStore

	lastAppendWarn time.Time
	warnedSave     bool

	mAppended    atomic.Int64
	mThrottled   atomic.Int64
	mAfterEnd    atomic.Int64
	mClockMix    atomic.Int64
	mStalled     atomic.Int64
	mBaseline    atomic.Int64
	mResets      atomic.Int64
	mInherited   atomic.Int64
	mDeduped     atomic.Int64
	mAppendFails atomic.Int64
	mUnchanged   atomic.Int64
	// mUnsampledBytes and mUnsampledUnknown count log commits applied without being sampled. See
	// MetricsStatus.
	mUnsampledBytes   atomic.Int64
	mUnsampledUnknown atomic.Int64
}

// newJobMetrics builds a sampler. A nil cfg.Archive returns nil, and every call site tolerates a
// nil receiver, so sampling is compiled in but costs nothing when unconfigured.
func newJobMetrics(cfg JobMetricsConfig) *jobMetrics {
	if cfg.Archive == nil {
		return nil
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	m := &jobMetrics{
		archive:     cfg.Archive,
		log:         log,
		extra:       splitMetricAttrs(cfg.Attrs),
		minInterval: int64(cfg.MinInterval / time.Second),
		now:         nowFn,
		pending:     map[string]sampleTrigger{},
		preimage:    map[string]*classad.ClassAd{},
		prev:        map[string]*prevObservation{},
		ended:       map[string]int64{},
		store:       cfg.Store,
	}
	m.restoreMark()
	derived, badDerived := compileDerived(cfg.Derived)
	m.derived = derived
	for _, b := range badDerived {
		log.Error("job metrics: ignoring an unusable derived column", "column", b)
	}
	m.extraFold = make(map[string]struct{}, len(m.extra))
	for _, a := range m.extra {
		m.extraFold[strings.ToLower(a)] = struct{}{}
	}
	return m
}

// splitMetricAttrs normalizes a configured attribute list: trimmed, non-empty, de-duplicated
// case-insensitively, order preserved.
func splitMetricAttrs(in []string) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, a := range in {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		k := strings.ToLower(a)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, a)
	}
	return out
}

// candidateTrigger classifies one attribute write for sampling: what it would label a sample, or
// triggerNone if a write of it is not an observation at all. It is triggerFor plus the two classes
// that depend on this sampler's configuration rather than on the attribute name alone.
func (m *jobMetrics) candidateTrigger(attr string) sampleTrigger {
	if t := triggerFor(attr); t != triggerNone {
		return t
	}
	switch {
	case m.isExtra(attr):
		return triggerChirp
	case hasUsageSuffix(attr):
		// A custom machine resource (GPUsUsage, a STARTD_CRON metric). Treat it as a real usage
		// update rather than a chirp: it comes from the starter, on the starter's cadence.
		return triggerUpdate
	}
	return triggerNone
}

// note records that key's attribute MOVED in the transaction being replayed. Called for every
// SetAttribute that routes to the jobs table; cheap in the common case, because an attribute that
// could not trigger a sample is rejected by a map lookup before anything is read.
//
// pre must read the row as it stood BEFORE this write -- so the ingest path calls note ahead of
// applying it, not after. Comparing against the stored value is the difference between "the
// shadow sent an update" and "the update said something new", and HTCondor gives no other way to
// tell: QmgrJobUpdater re-sends its whole whitelist on every flush, and the schedd logs a
// SetAttribute for each one whether or not the value moved. Without the comparison, a JobStatus 2
// rewritten as 2 is a "status" sample -- a transition that never happened, labelled as one, and
// exempt from the throttle because transitions are exempt by design.
func (m *jobMetrics) note(pre rowReader, key, attr, value string) {
	if m == nil {
		return
	}
	t := m.candidateTrigger(attr)
	if t == triggerNone || m.alreadyAt(key, t) {
		return
	}
	if old, had := m.preAttr(pre, key, attr); had && sameValue(old, value) {
		m.mUnchanged.Add(1)
		return
	}
	m.noteTrigger(key, t)
}

// noteDelete is note for a DeleteAttribute. A delete IS an observation -- HTCondor's CopyAttribute
// deletes a starter-sourced counter that an update omitted, so the attribute going away is how the
// starter reports it stopped publishing it -- but only when the attribute was actually there.
func (m *jobMetrics) noteDelete(pre rowReader, key, attr string) {
	if m == nil {
		return
	}
	t := m.candidateTrigger(attr)
	if t == triggerNone || m.alreadyAt(key, t) {
		return
	}
	if _, had := m.preAttr(pre, key, attr); !had {
		m.mUnchanged.Add(1)
		return
	}
	m.noteTrigger(key, t)
}

// alreadyAt reports that this transaction has already noted key at t or stronger, so whether this
// write moved anything cannot change the outcome: the sample is being taken either way, and the
// label is the strongest trigger, which t cannot raise. Skipping the comparison there is most of
// what makes the comparison affordable -- a shadow flush re-sends two dozen attributes and the
// first one that moved settles the question for every weaker one behind it.
//
// The cost is that Unchanged counts only the writes actually examined, which is why it is a ratio
// against Appended and not a census of the log.
func (m *jobMetrics) alreadyAt(key string, t sampleTrigger) bool {
	cur, ok := m.pending[key]
	return ok && t <= cur
}

func (m *jobMetrics) noteTrigger(key string, t sampleTrigger) {
	if cur, ok := m.pending[key]; !ok || t > cur {
		m.pending[key] = t
	}
}

// preAttr returns attr as the row bound it before this transaction's first candidate write to key,
// and whether it was bound at all.
//
// The row is read once per key per transaction and held, because reading one attribute out of the
// store costs a full decode of the job ad: a shadow flush sets a few dozen whitelisted attributes
// in one transaction, and asking the store per attribute would decode the same multi-KB ad a few
// dozen times over. Holding it is safe for exactly as long as this transaction has not replaced
// the whole ad, which is what resetPre is for -- past that point the store hands back the ad it
// buffered, and the writes that follow edit it in place.
func (m *jobMetrics) preAttr(pre rowReader, key, attr string) (*classad.Expr, bool) {
	ad, ok := m.preimage[key]
	if !ok {
		if pre != nil {
			ad, _ = pre.LookupClassAd(key)
		}
		m.preimage[key] = ad
	}
	if ad == nil {
		return nil, false
	}
	return ad.Lookup(attr)
}

// resetPre drops key's pre-image and refuses one for the rest of the transaction. Called when the
// transaction writes or destroys the whole ad, which is both of the cases where comparing against
// a pre-image is wrong: a replaced ad makes everything in it new, and a destroyed one leaves
// nothing to compare against. It is also what keeps the held ad safe to hold.
func (m *jobMetrics) resetPre(key string) {
	if m == nil {
		return
	}
	m.preimage[key] = nil
}

// sameValue reports whether a job_queue.log value is the one the row already holds. old is the
// expression bound in the row; value is the log's text for the incoming one. The cheap string
// compare settles it whenever the two spellings agree -- which they do for the integers and
// floats the shadow re-sends -- and the parse is the fallback for the rest, so that a value the
// store merely RE-SPELLED is not mistaken for a value that moved.
func sameValue(old *classad.Expr, value string) bool {
	if old == nil {
		return false
	}
	text := old.String()
	if text == value {
		return true
	}
	e, err := classad.ParseExprOld(value)
	if err != nil {
		return false // unparseable: the ingest path refuses it too, but do not call it unchanged
	}
	return text == e.String()
}

func (m *jobMetrics) isExtra(attr string) bool {
	if len(m.extraFold) == 0 {
		return false // the common case: no admin extras configured, so nothing to fold for
	}
	var buf [maxFoldName]byte
	if b, ok := foldAttr(attr, &buf); ok {
		_, found := m.extraFold[string(b)]
		return found
	}
	_, found := m.extraFold[strings.ToLower(attr)]
	return found
}

// forget drops a job's predecessor cache entry -- called when the job leaves the queue, so the
// cache tracks running jobs rather than growing with everything the tailer has ever seen.
func (m *jobMetrics) forget(key string) {
	if m == nil {
		return
	}
	delete(m.prev, key)
	delete(m.pending, key)
	delete(m.preimage, key)
	delete(m.ended, key)
}

// discard drops the pending set without sampling. Used when a transaction is aborted, and when a
// reconcile reload takes over: a reconcile replays the whole log after a compaction and would
// otherwise emit a duplicate sample for every running job, but a compaction is not new
// information about any of them.
func (m *jobMetrics) discard() {
	if m == nil {
		return
	}
	clear(m.pending)
	clear(m.preimage)
}

// collect builds the samples for the transaction about to be committed, reading each touched job
// back through the open transaction -- so the row is the merged, post-update ad, carrying the
// context attributes (Owner, RequestMemory, NumShadowStarts) that the transaction itself did not
// mention.
//
// It is called BEFORE the commit, and BOTH its results -- the samples and the predecessor-cache
// updates -- are applied only once that commit has landed. Returning the cache updates rather
// than applying them here is the whole point: a sample that gets discarded must not move the
// cache it would have been measured from, and for a TERMINAL sample the update deletes the
// predecessor -- after which a re-applied pass finds none, does not recognise the endpoint, and
// emits nothing for it. The run would lose its endpoint permanently and silently.
//
// Each key appears at most once per transaction (pending is keyed by job), so no sample in a
// batch depends on another's cache update.
func (m *jobMetrics) collect(read rowReader, logSeq int64) ([]*classad.ClassAd, []prevUpdate) {
	if m == nil {
		return nil, nil
	}
	// The pre-image belongs to the transaction that is ending, whether or not anything in it was
	// worth sampling -- and a transaction where NOTHING moved is the common one, since that is
	// what the unchanged-write rule exists to recognise. Leaving it behind would both hold a copy
	// of every row the transaction touched and compare the NEXT transaction's writes against a
	// snapshot that is no longer the row.
	defer clear(m.preimage)
	if len(m.pending) == 0 {
		return nil, nil
	}
	out := make([]*classad.ClassAd, 0, len(m.pending))
	var updates []prevUpdate
	for key, trig := range m.pending {
		ad, ok := read.LookupClassAd(key)
		if !ok || ad == nil {
			// The row is gone (destroyed in this same transaction). Nothing to sample.
			continue
		}
		if s := m.build(key, trig, ad, logSeq, &updates); s != nil {
			out = append(out, s)
		}
	}
	clear(m.pending)
	return out, updates
}

// commitPending applies the cache updates from a collect whose transaction actually committed.
func (m *jobMetrics) commitPending(updates []prevUpdate) {
	if m == nil {
		return
	}
	for _, u := range updates {
		if u.next == nil {
			delete(m.prev, u.key)
		} else {
			m.prev[u.key] = u.next
		}
		if u.haveEnded {
			m.ended[u.key] = u.endedRun
		}
	}
}

// rowReader is the read side of whatever holds the job rows -- a *db.Txn during a commit, a
// *db.DB in tests. Narrowed to the one method the sampler needs.
type rowReader interface {
	LookupClassAd(key string) (*classad.ClassAd, bool)
}

// build turns one job row into a sample, advancing the predecessor cache. Returns nil when the
// sample is throttled away.
func (m *jobMetrics) build(key string, trig sampleTrigger, job *classad.ClassAd, logSeq int64, pending *[]prevUpdate) *classad.ClassAd {
	run, haveRun := runInstanceOf(job)
	sampleTime, fromStarter := m.sampleTimeOf(job)
	prev := m.prev[key]
	status, _ := job.EvaluateAttrInt("JobStatus")

	// What counts as the end of a run, and why it is not "the commit that set ExitCode".
	//
	// The schedd spreads a completion across SEVERAL transactions, and the one carrying the
	// terminal-looking attributes is NOT the one that changes the status. Observed against a real
	// schedd, in order: a transaction setting ExitCode/ExitBySignal/MemoryUsage while JobStatus is
	// still 2; then more transactions of transfer timings and committed time; then, separately,
	// the one that sets JobStatus to 4. So no single commit is both terminal-looking and
	// terminally-statused, and a rule requiring both emits no endpoint at all.
	//
	// The reliable signal is the TRANSITION: this tailer was sampling the run (it holds a
	// predecessor for it), and the job is no longer executing. That is the run's last sample
	// whatever attribute happened to trigger the commit, and by then the row has accumulated the
	// final numbers the earlier transactions wrote.
	wasSampling := prev != nil
	if done, ok := m.ended[key]; ok && run <= done {
		// This run's endpoint has already been emitted. Anything still arriving under its id is
		// either the pre-bump window of the NEXT run (see the `ended` field) or late bookkeeping
		// on a finished one; neither is an observation of it.
		m.mAfterEnd.Add(1)
		return nil
	}
	switch {
	case !haveRun:
		return nil // never ran; nothing to observe
	case isExecuting(status):
		// An attribute name is a hint about a commit, not a verdict on the job: a vacate time
		// from an earlier run, or a hold reason being cleared, can ride along with ordinary
		// updates. Labelling that "terminal" would put an endpoint mid-run, which is worse than
		// cosmetic -- a consumer filtering to terminal samples relies on there being one per run.
		if trig == triggerTerminal {
			trig = triggerStatus
		}
	case wasSampling:
		// The run ended (completed, evicted back to idle, or held). Requires a predecessor
		// DELIBERATELY: a terminal-looking attribute alone is not evidence a run ended here.
		// condor_hold and condor_rm set HoldReason/RemoveReason together with JobStatus in one
		// transaction, and they do that for IDLE jobs too -- a job that ran earlier still carries
		// NumShadowStarts, so without this a held-while-idle job produced a second "terminal"
		// record for a run that had already ended, at the same SampleTime, with the old run's
		// counters. A run whose samples we never saw has no endpoint to record.
		trig = triggerTerminal
	default:
		// Not executing and not a run we were following: schedd bookkeeping on an idle or held
		// job, which is not an observation of resource usage.
		return nil
	}

	// Throttle: only ever drops a sample that carries no transition. A state change, a new run
	// and the run's endpoint always get through, because a plot's annotations and the endpoint
	// guarantee depend on them.
	if m.minInterval > 0 && prev != nil && trig <= triggerPeriodic &&
		prev.run == run && prev.jobStatus == status &&
		sampleTime-prev.sampleTime < m.minInterval {
		m.mThrottled.Add(1)
		return nil
	}

	s := classad.New()
	// Project the fixed attribute set, then the admin's extras. Absent attributes are simply not
	// written -- an undefined column is how a gap renders, and writing a zero would invent data.
	for name, class := range sampleAttrs {
		_ = class
		copyAttr(s, job, name)
	}
	for _, name := range m.extra {
		copyAttr(s, job, name)
	}
	// Custom machine-resource metrics (GPUsUsage, STARTD_CRON metrics): discovered by the same
	// suffix rule HTCondor itself uses, because which ones exist depends on pool configuration.
	for _, name := range job.GetAttributes() {
		if hasUsageSuffix(name) {
			copyAttr(s, job, name)
		}
	}

	// The storage key, always. ClusterId reaches a proc row only through cluster-ad chaining, so a
	// row that never got chained yields a sample with no ClusterId and no GlobalJobId -- with no
	// way to tell whose it is, and no key to repair it by in an append-only table. It is in hand
	// here for free.
	_ = s.Set(KeyAttr, key)
	// The job id is the key, so an unchained row's sample still carries ClusterId and ProcId -- what
	// a reader (and a federation hub's structured job id) selects a job by. GlobalJobId and User
	// cannot be derived and stay absent on such a row.
	if cluster, proc, ok := parseJobKey(key); ok {
		if _, has := s.Lookup("ClusterId"); !has {
			_ = s.Set("ClusterId", int64(cluster))
		}
		if _, has := s.Lookup("ProcId"); !has {
			_ = s.Set("ProcId", int64(proc))
		}
	}
	_ = s.Set(SampleTimeAttr, sampleTime)
	_ = s.Set(SampleTriggerAttr, trig.String())
	_ = s.Set(SampleLogSeqAttr, logSeq)
	if haveRun {
		_ = s.Set(RunInstanceAttr, run)
	}
	if !fromStarter {
		// Be explicit that this sample's clock is ours, not the starter's: its position on the
		// time axis is only as good as the tailer's lag.
		_ = s.Set("SampleTimeFromIngest", true)
	}

	// Ratios need no predecessor.
	for _, r := range derivedRatios {
		num, ok1 := job.EvaluateAttrNumber(r.Num)
		den, ok2 := job.EvaluateAttrNumber(r.Den)
		if ok1 && ok2 && den > 0 {
			scale := r.Scale
			if scale == 0 {
				scale = 1
			}
			_ = s.Set(r.Out, num*scale/den)
		}
	}

	cur := m.observe(job, run, sampleTime, fromStarter)
	if cur.clock == clockLifetime {
		firstOfRun := prev == nil || prev.run != run
		cur.staleLifetime = firstOfRun ||
			(prev.clock == clockLifetime && prev.staleLifetime && prev.lifetime == cur.lifetime)
	}
	if m.deriveRates(s, prev, cur, run, haveRun) {
		if prev != nil && prev.run != run {
			// A new run whose counters did not restart: the sample carries values inherited from
			// the previous run (the shadow has not yet pushed its reset). Observe-only -- the
			// rates were suppressed anyway by the run-boundary rule -- but a climbing count means
			// the window between the schedd bumping NumShadowStarts and the shadow's first update
			// is wider than expected on this pool.
			if inheritedCounters(prev, cur) {
				m.mInherited.Add(1)
			}
		}
		_ = s.Set(SampleBaselineAttr, true)
		m.mBaseline.Add(1)
	}

	// Admin-configured columns last, so an expression can see everything above it -- the copied
	// attributes, the ratios and the derived rates.
	m.applyDerived(s)

	// The caller applies this only if the transaction commits -- see collect. Advancing the cache
	// here would survive a failed commit whose sample was discarded, and for a terminal sample it
	// would DELETE the predecessor, after which the re-applied pass finds wasSampling false and
	// emits no endpoint at all. The run would silently lose it.
	upd := prevUpdate{key: key, next: cur}
	if trig == triggerTerminal {
		upd.next = nil // the run ended; the next one starts a fresh series
		upd.endedRun, upd.haveEnded = run, true
	}
	*pending = append(*pending, upd)
	return s
}

// prevUpdate is one deferred change to the predecessor cache, applied by commitPending once the
// transaction the sample came from has actually committed.
type prevUpdate struct {
	key       string
	next      *prevObservation // nil deletes the entry (the run ended)
	endedRun  int64
	haveEnded bool
}

// applyDerived evaluates each configured expression against the finished sample and stores the
// result as an ordinary column.
//
// Undefined and error results are NOT written, which is the same rule copyAttr follows: an absent
// column is how a gap renders, and materializing one would turn "could not be computed" into data.
// It matters more here than elsewhere, because the usual reason an expression is undefined is that
// a rate it references was suppressed -- at a run boundary, across a clock change, after a counter
// reset -- and those are exactly the samples whose numbers should not be trusted.
//
// A column that is undefined on more than a tenth of samples will also fall out of the segment
// schema and be stored as rows, losing the columnar fast path it was created to get. That is worth
// knowing when writing the expression: prefer one that is total over one that is conditional.
func (m *jobMetrics) applyDerived(s *classad.ClassAd) {
	for _, d := range m.derived {
		v := s.EvaluateExprWithTarget(d.expr, nil)
		switch {
		case v.IsUndefined() || v.IsError():
			continue
		case v.IsInteger():
			if n, err := v.IntValue(); err == nil {
				_ = s.Set(d.name, n)
			}
		case v.IsNumber():
			if f, err := v.NumberValue(); err == nil {
				_ = s.Set(d.name, f)
			}
		case v.IsString():
			if str, err := v.StringValue(); err == nil {
				_ = s.Set(d.name, str)
			}
		default:
			if b, err := v.BoolValue(); err == nil {
				_ = s.Set(d.name, b)
			}
		}
	}
}

// observe snapshots the counters this sample will be differentiated from next time.
//
// Its interval clock is the starter's timestamp when the job has one, else the starter's uptime
// counter, else the ingest clock. SampleTime itself stays on the ingest clock in the second case:
// the uptime counter starts when the starter creates the job's process object, which is near but
// not at any instant the job ad records (JobCurrentStartExecutingDate is the shadow's clock when
// it heard execution began), so anchoring a time axis on it would invent precision.
func (m *jobMetrics) observe(job *classad.ClassAd, run, sampleTime int64, fromStarter bool) *prevObservation {
	o := &prevObservation{run: run, sampleTime: sampleTime, clock: clockIngest,
		counters: map[string]float64{}}
	if fromStarter {
		o.clock = clockStarter
	} else if lt, ok := job.EvaluateAttrNumber(statsLifetimeAttr); ok {
		o.clock, o.lifetime = clockLifetime, lt
	}
	for name, class := range sampleAttrs {
		if class != classRunCounter && class != classCrossRunCounter {
			continue
		}
		if v, ok := job.EvaluateAttrNumber(name); ok {
			o.counters[name] = v
		}
	}
	o.suspended, _ = job.EvaluateAttrNumber("CumulativeSuspensionTime")
	o.jobStatus, _ = job.EvaluateAttrInt("JobStatus")
	if start, ok := job.EvaluateAttrNumber("JobCurrentStartExecutingDate"); ok && start > 0 {
		o.elapsed = float64(sampleTime) - start
	}
	o.gpuAvg, o.hasGPU = job.EvaluateAttrNumber("GPUsAverageUsage")
	return o
}

// deriveRates writes the derived rate columns onto s. It reports whether the sample is a BASELINE
// -- no usable predecessor, so no rates were written -- which is the one case a consumer has to be
// able to tell from a genuine zero.
func (m *jobMetrics) deriveRates(s *classad.ClassAd, prev, cur *prevObservation, run int64, haveRun bool) (baseline bool) {
	if prev == nil || !haveRun {
		return true
	}
	// No rate spans a run boundary, including the counters that accumulate across runs.
	//
	// Those used to derive one, on the reasoning that their inputs do not restart so the delta is
	// sound. The delta is -- but the DENOMINATOR is not: the interval between a run's last sample
	// and the next run's first spans however long the job sat idle in between. A job that
	// transferred 1 MB in 100s, six hours after its previous run ended, recorded 46 B/s and was
	// not marked baseline, so nothing distinguished it from a genuinely slow transfer. A rate
	// averaged over time the job was not running is not a rate.
	if prev.run != run {
		return true
	}
	// An interval may not span two different clocks: the starter's timestamp, the starter's
	// uptime counter, and the ingest clock measure different things, and the gap between a
	// starter instant and an ingest one is AP/EP skew, not elapsed time. With the AP behind, the
	// difference even goes negative and silently drops every rate in the window; ahead, every
	// rate is understated by the skew with nothing on the record.
	if prev.clock != cur.clock {
		m.mClockMix.Add(1)
		return true
	}
	elapsed := float64(cur.sampleTime - prev.sampleTime)
	if cur.clock == clockLifetime {
		// The starter's own elapsed time between the two updates. Not more than zero means the
		// same starter update committed again -- a checkpoint commit and its follow-ups, or the
		// shadow flushing between starter reports -- so the counters have not moved either and
		// there is no interval to divide by. (The ingest clock divided by whatever second the
		// tailer read each copy in: 276 CPU-seconds over "1 s" read as 276 cores.)
		elapsed = cur.lifetime - prev.lifetime
		if elapsed <= 0 {
			m.mStalled.Add(1)
			return true
		}
		if prev.staleLifetime {
			return true // may be the previous starter's uptime; see staleLifetime
		}
	}
	// Elapsed time less the time the job spent suspended: a suspended interval advances the
	// clock while the counters stand still, and dividing by the raw elapsed time would report a
	// spuriously low rate rather than no rate.
	interval := elapsed - (cur.suspended - prev.suspended)
	if interval <= 0 {
		return true
	}
	_ = s.Set(SampleIntervalAttr, interval)
	_ = s.Set(SampleIntervalClockAttr, cur.clock.String())

	wrote := false
	for _, r := range derivedRates {
		delta, ok := sumDelta(m, prev, cur, r.In)
		if !ok {
			continue
		}
		_ = s.Set(r.Out, delta/interval)
		wrote = true
	}
	// GPU is a LIFETIME average, not a counter: GPUsAverageUsage is built by the startd as
	// (Uptime - StartOfJobUptime)/(LastUpdate - FirstUpdate). Recovering the per-interval value
	// means un-averaging it over the two elapsed times.
	if cur.hasGPU && prev.hasGPU && cur.elapsed > 0 && prev.elapsed > 0 {
		used := cur.gpuAvg*cur.elapsed - prev.gpuAvg*prev.elapsed
		if used >= 0 {
			_ = s.Set("GpuUtil", used/interval)
			wrote = true
		} else {
			m.mResets.Add(1)
		}
	}
	// A same-run sample whose every input was missing is still a baseline: nothing was derived,
	// and saying so is what keeps an empty rate distinguishable from a zero one.
	return !wrote
}

// sumDelta adds up the change in attrs between two observations. ok is false unless every input
// was present in BOTH, which is deliberate in two directions:
//
//   - An input that vanished: HTCondor DELETES a starter-sourced attribute from the job ad when
//     an update omits it (CopyAttribute), so a partial sum would be a wrong number rather than a
//     smaller one.
//   - An input that only just appeared: the tempting shortcut is to read "absent in the previous
//     observation" as zero, since HTCondor does zero the per-run counters at run start. It is not
//     worth it. The predecessor there is usually the run's spawn commit, and the interval from it
//     spans input file transfer -- time the job was not running -- so a rate measured across it
//     would be wrong (too low) even with a correct zero. And for a job the daemon first sees
//     mid-run, "absent" does not mean zero at all, and the invented baseline would show up as a
//     spike. The cost of refusing is one rate-less sample per run; the cost of guessing is a
//     fabricated number in a dashboard.
func sumDelta(m *jobMetrics, prev, cur *prevObservation, attrs []string) (float64, bool) {
	var sum float64
	for _, a := range attrs {
		p, ok1 := prev.counters[a]
		c, ok2 := cur.counters[a]
		if !ok1 || !ok2 {
			return 0, false
		}
		// Each input is guarded SEPARATELY. Guarding only the sum lets one input's reset hide
		// inside another's progress: RemoteUserCpu 100->160 with RemoteSysCpu 50->0 sums to +10,
		// which is positive, so it was written as a rate of 0.1 cores against a true value of at
		// least 0.6 -- neither suppressed nor counted, which is precisely what the reset counter
		// exists to make visible.
		d := c - p
		if d < 0 {
			// A counter went backwards: a reset we did not predict, or the starter stopped
			// reporting and started again. Emit no rate rather than a wrong one, and count it --
			// a climbing value means the reset table in this file is missing a case.
			m.mResets.Add(1)
			return 0, false
		}
		sum += d
	}
	return sum, true
}

// inheritedCounters reports whether a new run's counters look like the previous run's, i.e. the
// shadow has not yet pushed its zeroing update. Diagnostic only.
func inheritedCounters(prev, cur *prevObservation) bool {
	p, ok1 := prev.counters["RemoteUserCpu"]
	c, ok2 := cur.counters["RemoteUserCpu"]
	return ok1 && ok2 && c > 0 && c >= p
}

// isExecuting reports whether a job status means the job is on an execute node accumulating
// usage: Running, Transferring Output, or Suspended (suspended still holds the slot, and its
// counters stand still -- which the interval arithmetic nets out rather than ignoring).
func isExecuting(status int64) bool {
	switch status {
	case 2, 6, 7:
		return true
	}
	return false
}

// runInstanceOf derives the run-attempt id the way HTCondor's epoch writer does, so a sample and
// an epoch_history record name the same run.
func runInstanceOf(job *classad.ClassAd) (int64, bool) {
	if n, ok := job.EvaluateAttrInt(numShadowStartsAttr); ok && n > 0 {
		return n - 1, true
	}
	return 0, false
}

// sampleTimeOf returns the observation instant and whether it came from the starter's clock.
func (m *jobMetrics) sampleTimeOf(job *classad.ClassAd) (int64, bool) {
	if t, ok := job.EvaluateAttrInt(statsClockAttr); ok && t > 0 {
		return t, true
	}
	return m.now().Unix(), false
}

// copyAttr copies one attribute if the job has it, preserving its literal value. Undefined and
// error values are skipped: an absent column is how a gap renders, and materializing one would
// turn "not reported" into data.
func copyAttr(dst, src *classad.ClassAd, name string) {
	v := src.EvaluateAttr(name)
	if v.IsUndefined() {
		return
	}
	switch {
	case v.IsInteger():
		if i, ok := src.EvaluateAttrInt(name); ok {
			_ = dst.Set(name, i)
		}
	case v.IsNumber():
		if f, ok := src.EvaluateAttrNumber(name); ok {
			_ = dst.Set(name, f)
		}
	case v.IsString():
		if s, ok := src.EvaluateAttrString(name); ok {
			_ = dst.Set(name, s)
		}
	default:
		if b, ok := src.EvaluateAttrBool(name); ok {
			_ = dst.Set(name, b)
		}
	}
}

// flush appends collected samples, skipping any the archive already holds while in recovery.
// logPos is where in the job_queue.log stream a batch of samples came from: the log generation
// (the schedd's op-107 sequence number, bumped on every compaction) and the byte offset just past
// the entry that closed the transaction. Offsets are absolute within a generation, so the same
// entry yields the same position however far back the pass began -- which is what lets a position
// be compared against a durable mark.
type logPos struct {
	Seq    int64 `json:"seq"`
	Offset int64 `json:"offset"`
	// TS is the queue creation timestamp of the log's op-107 header, which every generation of
	// one queue carries unchanged; 0 when unknown.
	TS int64 `json:"ts,omitempty"`
}

// after reports whether p is strictly past mark, i.e. not already flushed. Within a generation it
// compares offsets. Across generations of one queue (both timestamps known and equal) a later
// generation is past an earlier one, so re-reading an older generation after a crash -- a saved
// copy drained again -- is recognised as flushed. Otherwise a different generation is never
// comparable (a queue recreated from scratch restarts its sequence), so it counts as new.
func (p logPos) after(mark logPos) bool {
	if p.Seq != mark.Seq {
		if p.TS != 0 && p.TS == mark.TS {
			return p.Seq > mark.Seq
		}
		return true
	}
	return p.Offset > mark.Offset
}

// flush appends the samples from one committed transaction, unless that transaction's position has
// already been flushed.
//
// WHY A POSITION AND NOT THE RECORD'S CONTENTS. Appends are not idempotent, and the log is re-read
// in two ordinary situations: a commit conflict rewinds the pass to the last durable offset, and a
// restart resumes from it. The first design recognised an already-written sample by querying the
// archive for one with the same (job, run, SampleTime, trigger). That cannot work, because
// SampleTime falls back to the INGEST CLOCK whenever the job carries no starter stats -- which is
// most samples, since a status commit carries none -- so the replayed sample simply had a
// different timestamp, matched nothing, and was appended again. Worse, the check switched itself
// off after one miss, so that single unmatched sample disabled suppression for the whole replayed
// window.
//
// The position has none of those properties: it is assigned by the log, not by us, and it
// reproduces exactly.
//
// The mark is persisted BEFORE the append, so a crash in between loses samples rather than
// duplicating them -- the same direction the rest of this table prefers, since a gap renders as a
// gap while a duplicate silently distorts an average.
func (m *jobMetrics) flush(samples []*classad.ClassAd, pos logPos) {
	if m == nil || len(samples) == 0 {
		return
	}
	if !pos.after(m.mark) {
		// Already flushed: a rewind or a restart is re-reading this region.
		m.mDeduped.Add(int64(len(samples)))
		return
	}
	m.mark = pos
	m.saveMark()
	for _, s := range samples {
		_ = s.Set(SampleLogOffsetAttr, pos.Offset)
		if err := m.archive.Append(s); err != nil {
			m.mAppendFails.Add(1)
			m.logAppendFailure(err)
			continue
		}
		m.mAppended.Add(1)
	}
}

// saveMark persists the flush mark. A nil store leaves the sampler in-memory only, which is what
// tests and an unconfigured deployment get; the cost of losing it is a replayed window's worth of
// duplicates after a restart, not corruption.
func (m *jobMetrics) saveMark() {
	if m.store == nil {
		return
	}
	blob, err := json.Marshal(m.mark)
	if err != nil {
		return
	}
	if serr := m.store.Save(blob); serr != nil && !m.warnedSave {
		m.warnedSave = true
		m.log.Warn("job metrics: saving the flush position failed; a restart may duplicate "+
			"samples for the replayed window", "err", serr.Error())
	}
}

// restoreMark loads the persisted flush position. Absent or unreadable leaves it zero, which
// treats everything as new -- the safe direction for a first run, and for a restart the cost is
// bounded by how much log the tailer re-reads.
func (m *jobMetrics) restoreMark() {
	if m.store == nil {
		return
	}
	blob, ok, err := m.store.Load()
	if err != nil || !ok {
		return
	}
	var mark logPos
	if json.Unmarshal(blob, &mark) == nil {
		m.mark = mark
	}
}

// resetMark forgets the flush position. Called when the log is replaced under us (a compaction
// the sequence number did not distinguish), since offsets in the new file mean nothing against a
// mark from the old one -- and comparing them would suppress real samples rather than duplicates.
func (m *jobMetrics) resetMark() {
	if m == nil {
		return
	}
	m.mark = logPos{}
	m.saveMark()
}

// logAppendFailure rate-limits the append warning. A persistently failing archive (a full disk)
// otherwise produces one line per sample per poll, which makes a disk problem worse.
func (m *jobMetrics) logAppendFailure(err error) {
	now := m.now()
	if now.Sub(m.lastAppendWarn) < time.Minute {
		return
	}
	m.lastAppendWarn = now
	m.log.Warn("job metrics: append failed", "err", err.Error(),
		"failures_total", m.mAppendFails.Load())
}

// MetricsStatus is the sampler's counters, surfaced through the job syncer's SyncStatus so an
// operator sees sample volume and the two "our model of HTCondor is wrong" signals (Resets,
// InheritedCounters) next to the tailer's own health.
type MetricsStatus struct {
	Appended          int64 // samples written to the archive
	Throttled         int64 // samples dropped by MinInterval
	Baseline          int64 // samples with no derived rates (no usable predecessor)
	Resets            int64 // rate suppressed because a counter went backwards
	InheritedCounters int64 // new run still carrying the previous run's counters
	Deduped           int64 // samples skipped as already present (restart replay)
	AppendFailures    int64
	// AfterEnd counts commits arriving under a RunInstanceID whose endpoint was already emitted.
	// A steady trickle is normal: HTCondor bumps NumShadowStarts one transaction AFTER it sets
	// JobStatus=2, so every re-run has a brief window still reporting the previous run's id.
	AfterEnd int64
	// ClockMix counts rates suppressed because the interval would have spanned two clocks (the
	// starter's timestamp, its uptime counter, the ingest clock). A few per run are normal: a
	// run's spawn commit carries no starter stats.
	ClockMix int64
	// Stalled counts rates suppressed because the starter's uptime counter did not advance
	// between two samples: the same starter update committed more than once.
	Stalled int64
	// Unchanged counts attribute writes that set a value the row already held, and so were not
	// treated as observations. It is large and expected to be: the shadow re-sends its whole
	// update whitelist on every flush. What it is for is the ratio against Appended -- a pool
	// where it collapses is one where something upstream started moving values that used to sit
	// still, and sample volume will have climbed with it.
	Unchanged int64
	// UnsampledBytes is how many bytes of job_queue.log were applied without being sampled: commits
	// past the tailer's position that a reconcile replayed, or that a compaction replaced before
	// the tailer read them and that could not be read from the schedd's saved copy. Each commit in
	// them that moved a usage attribute is a sample job_metrics does not have.
	UnsampledBytes int64
	// UnsampledUnknown counts compactions after which how much of the replaced log went unread is
	// not known: the daemon was down across the compaction, or the tailer did not have the old
	// file open, and the schedd kept no saved copy (MAX_JOB_QUEUE_LOG_ROTATIONS = 0).
	UnsampledUnknown int64
}

func (m *jobMetrics) status() MetricsStatus {
	if m == nil {
		return MetricsStatus{}
	}
	return MetricsStatus{
		Appended:          m.mAppended.Load(),
		Throttled:         m.mThrottled.Load(),
		Baseline:          m.mBaseline.Load(),
		Resets:            m.mResets.Load(),
		InheritedCounters: m.mInherited.Load(),
		Deduped:           m.mDeduped.Load(),
		AppendFailures:    m.mAppendFails.Load(),
		AfterEnd:          m.mAfterEnd.Load(),
		ClockMix:          m.mClockMix.Load(),
		Stalled:           m.mStalled.Load(),
		Unchanged:         m.mUnchanged.Load(),
		UnsampledBytes:    m.mUnsampledBytes.Load(),
		UnsampledUnknown:  m.mUnsampledUnknown.Load(),
	}
}

// JobMetricsZoneAttrs / JobMetricsValueAttrs / JobMetricsCategoricalAttrs are the index set the
// table is created with. SampleTime must be zone-mapped both because every dashboard query filters
// on it (so a time range prunes whole segments instead of scanning) and because age-based
// retention measures against a zone-mapped attribute.
//
// The read that matters most is one job's series -- `ClusterId == N && ProcId == M`, on every job
// page -- so both halves of the job id are value-indexed. ClusterId alone narrows to a cluster,
// which on a large submission is thousands of procs times their samples; ProcId is what turns
// that into one job's rows. It is cheap: a small integer repeated across every cluster.
// Owner is the scope every non-admin read is ANDed with.
var (
	JobMetricsZoneAttrs        = []string{SampleTimeAttr, "ClusterId"}
	JobMetricsValueAttrs       = []string{"ClusterId", "ProcId"}
	JobMetricsCategoricalAttrs = []string{"Owner"}
)
