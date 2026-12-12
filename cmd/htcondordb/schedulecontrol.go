package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/cedar/message"
	cedarserver "github.com/htcondor/cedar/server"

	"github.com/htcondor/htcondordb/command"
	"github.com/htcondor/htcondordb/metrics"
	"github.com/htcondor/htcondordb/repl"
	"github.com/htcondor/htcondordb/schedule"
	"github.com/htcondor/htcondordb/server"
)

// ownerSchedules is the in-process writer that owns the schedules table. Ownership is what keeps
// a WRITE-level session from adding a row that the scheduler would run with the daemon's
// authority: the only way in is DBScheduleControl, at ADMINISTRATOR.
const ownerSchedules = "schedules"

// scheduleTick is how often the scheduler looks for a due schedule. Intervals are at least a
// minute, so a run starts within this much of its due time.
const scheduleTick = 5 * time.Second

// claimScheduleTable claims the schedules table and the scheduler's meta table.
func claimScheduleTable(owners *server.TableOwners) error {
	return owners.Claim(ownerSchedules, []string{repl.ScheduleTable, schedule.MetaTable})
}

// claimScheduleMeta claims only the meta table: what the daemon holds while a schedules table it
// did not create is left to its users. The meta table records which schedules table the
// scheduler created, so it is owned from start-up in every case -- otherwise a client could write
// that record and have its own table adopted.
func claimScheduleMeta(owners *server.TableOwners) error {
	return owners.Claim(ownerSchedules, []string{schedule.MetaTable})
}

// adoptSchedules takes the schedules table for sched. Neither way it can fail stops the daemon:
//
//   - A pre-existing table of that name that the scheduler did not create and that holds rows,
//     with no schedule_meta record of it, is left to its users, unclaimed; CREATE/DROP SCHEDULE
//     say so, and claim it once it has been dropped or emptied (see Scheduler.Adoptable).
//   - A table schedule_meta records but the daemon does not trust (written by v0.33/v0.34, or a
//     trust file lost) is claimed and not run: no session can change its rows while an
//     administrator decides whether to ADOPT SCHEDULES.
//   - Another writer in this daemon holding the name disables schedules until a restart.
func adoptSchedules(sched *schedule.Scheduler, owners *server.TableOwners) {
	claim := claimScheduleTable
	if sched.Adoptable() != "" && !sched.HasMetaRecord() {
		claim = claimScheduleMeta
	}
	if err := claim(owners); err != nil {
		sched.Disable(err.Error() + "; schedules stay off until the daemon restarts")
	}
}

// newScheduler builds the daemon's scheduler. Each run is the checked statement executed over an
// in-process WRITE-level session: the run's authority is the daemon's, not its creator's, and it
// is no more than an INSERT ... SELECT needs -- no private attributes, no administrative
// requests. The owner gate applies, so a schedule cannot write a table an in-process writer
// maintains.
func newScheduler(svc *server.Service, trust *schedule.TrustStore, active func() bool, log *slog.Logger) *schedule.Scheduler {
	opts := scheduleServeOptions(svc)
	return schedule.New(schedule.Config{
		Catalog: svc.Catalog(),
		Owned:   svc.Owners().Owned,
		Claim:   func() error { return claimScheduleTable(svc.Owners()) },
		Run:     schedule.LoopbackRunner(svc.RPC(), opts),
		Active:  active,
		Logger:  log,
		Trust:   trust,
	})
}

// scheduleServeOptions is the authority every run is served with: WRITE, with no private
// attributes and none of the ADMINISTRATOR or DAEMON surface, and the owner gate.
func scheduleServeOptions(svc *server.Service) dbrpc.ServeOptions {
	opts := svc.ServeOptions(server.LevelWrite, "")
	opts.IncludePrivate = false
	// A run reads its source as the daemon, not as a session subject to table privileges; the
	// owner gate (TableWritable) still decides what it may write, as before table ACLs.
	opts.TableAccess = nil
	opts.Virtual = nil
	return opts
}

// runsSchedules reports whether this node runs schedules: always in standalone, on the leader in
// leader-follower, and never in consistent mode (see restrictSchedules). It reads only fields
// fixed before the scheduler starts.
func (h *haRuntime) runsSchedules() bool {
	switch h.mode {
	case modeStandalone:
		return true
	case modeLeaderFollower:
		return h.role == "leader"
	default:
		return false
	}
}

// errConsistentSchedules is why consistent mode runs no schedules.
const errConsistentSchedules = "schedules are not supported in consistent HA mode: a server-side " +
	"INSERT ... SELECT and the schedules table are written to the local store, not proposed through " +
	"raft, so the other nodes would not have them; use standalone or leader-follower"

// restrictSchedules disables schedules in an HA mode that cannot run them correctly, so CREATE
// SCHEDULE is refused with the reason rather than accepted and never run.
func (h *haRuntime) restrictSchedules(sched *schedule.Scheduler) {
	if h.mode == modeConsistent {
		sched.Disable(errConsistentSchedules)
	}
}

// scheduleController answers DBScheduleControl requests.
//
// Request attributes:
//
//	Action = "create"   Name, Every (the interval as written, e.g. "1d"), Statement, Dialect
//	Action = "drop"     Name
//	Action = "adopt"    (take an existing schedules table as the scheduler's; see Scheduler.Adopt)
//
// Response: Ok (bool); on failure Error (string); on success Note (string).
//
// There is no listing action: the schedules table is readable over the ordinary session.
type scheduleController struct {
	sched *schedule.Scheduler
}

func (sc *scheduleController) handle(reqAd *classad.ClassAd, who string) *classad.ClassAd {
	resp := classad.New()
	action, _ := reqAd.EvaluateAttrString("Action")
	name, _ := reqAd.EvaluateAttrString("Name")
	var note string
	var err error
	switch action {
	case "create":
		req := schedule.Request{Name: name}
		req.EveryText, _ = reqAd.EvaluateAttrString("Every")
		req.Statement, _ = reqAd.EvaluateAttrString("Statement")
		req.Dialect, _ = reqAd.EvaluateAttrString("Dialect")
		note, err = sc.sched.Create(req, who)
	case "drop":
		note, err = sc.sched.Drop(name)
	case "adopt":
		note, err = sc.sched.Adopt(who)
	default:
		err = fmt.Errorf("unknown schedule action %q (want create, drop or adopt)", action)
	}
	if err != nil {
		return fail(resp, err.Error())
	}
	resp.InsertAttrBool("Ok", true)
	resp.InsertAttrString("Note", note)
	return resp
}

// registerScheduleControl installs the DBScheduleControl handler on srv, at ADMINISTRATOR.
func registerScheduleControl(srv *cedarserver.Server, sc *scheduleController) {
	srv.Handle(command.DBScheduleControl, func(hctx context.Context, c *cedarserver.Conn) error {
		reqAd, err := message.NewMessageFromStream(c.Stream).GetClassAd(hctx)
		if err != nil {
			return err
		}
		respAd := sc.handle(reqAd, peerIdentity(c))
		resp := message.NewMessageForStream(c.Stream)
		if err := resp.PutClassAd(hctx, respAd); err != nil {
			return err
		}
		return resp.FinishMessage(hctx) // flush the frame (EOM); PutClassAd only buffers
	}, "ADMINISTRATOR")
}

// scheduleMetrics adapts the scheduler's state for the metrics endpoint.
func scheduleMetrics(sched *schedule.Scheduler) func() metrics.ScheduleStats {
	return func() metrics.ScheduleStats {
		out := metrics.ScheduleStats{Active: sched.Active()}
		snaps := sched.Snapshots()
		if out.Active {
			out.Unusable = map[string]int{}
			for _, class := range schedule.UnusableClasses() {
				out.Unusable[class] = 0
			}
			out.NotAdopted = map[string]int{}
			for _, class := range schedule.NotAdoptedClasses() {
				out.NotAdopted[class] = 0
			}
			if class, _ := sched.AdoptionState(); class != "" {
				out.NotAdopted[class] = 1
			}
		}
		for _, s := range snaps {
			out.Schedules = append(out.Schedules, metrics.Schedule{
				Name: s.Name, Target: s.Target, Running: s.Running,
				Runs: s.Runs, Failures: s.Failures, Skips: s.Skips,
				LastDuration: s.LastDuration, CoveredThrough: s.CoveredThrough, CreatedAt: s.CreatedAt,
				RetentionExceeded: s.RetentionExceeded,
			})
			if s.Unusable != "" && out.Unusable != nil {
				out.Unusable[s.UnusableClass]++
			}
		}
		return out
	}
}

// fileExists reports whether path names an existing file.
func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
