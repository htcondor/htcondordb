package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/PelicanPlatform/classad/classad"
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

func claimScheduleTable(owners *server.TableOwners) error {
	return owners.Claim(ownerSchedules, []string{repl.ScheduleTable})
}

// adoptSchedules takes the schedules table for sched, or disables sched -- logged, and reported
// by CREATE/DROP SCHEDULE -- when it cannot: a pre-existing table of that name holds rows the
// scheduler did not write (left to its users, unclaimed), or another writer in this daemon holds
// it. Neither stops the daemon starting.
func adoptSchedules(sched *schedule.Scheduler, owners *server.TableOwners) {
	if reason := sched.Adoptable(); reason != "" {
		sched.Disable(reason)
		return
	}
	if err := claimScheduleTable(owners); err != nil {
		sched.Disable(err.Error())
	}
}

// newScheduler builds the daemon's scheduler. Each run is the checked statement executed over an
// in-process WRITE-level session: the run's authority is the daemon's, not its creator's, and it
// is no more than an INSERT ... SELECT needs -- no private attributes, no administrative
// requests. The owner gate applies, so a schedule cannot write a table an in-process writer
// maintains.
func newScheduler(svc *server.Service, active func() bool, log *slog.Logger) *schedule.Scheduler {
	opts := svc.ServeOptions(server.LevelWrite, "")
	opts.IncludePrivate = false
	return schedule.New(schedule.Config{
		Catalog: svc.Catalog(),
		Owned:   svc.Owners().Owned,
		Run:     schedule.LoopbackRunner(svc.RPC(), opts),
		Active:  active,
		Logger:  log,
	})
}

// acceptsWrites reports whether this node takes writes under its HA mode, which is where
// schedules run: always in standalone, on the leader in leader-follower, and on the current raft
// leader in consistent mode.
func (h *haRuntime) acceptsWrites() bool {
	switch h.mode {
	case modeLeaderFollower:
		return h.role == "leader"
	case modeConsistent:
		return h.coord != nil && h.coord.IsLeader()
	default:
		return true
	}
}

// scheduleController answers DBScheduleControl requests.
//
// Request attributes:
//
//	Action = "create"   Name, Every (the interval as written, e.g. "1d"), Statement, Dialect
//	Action = "drop"     Name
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
	default:
		err = fmt.Errorf("unknown schedule action %q (want create or drop)", action)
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
		for _, s := range sched.Snapshots() {
			out.Schedules = append(out.Schedules, metrics.Schedule{
				Name: s.Name, Target: s.Target, Running: s.Running,
				Runs: s.Runs, Failures: s.Failures, Skips: s.Skips,
				LastDuration: s.LastDuration, CoveredThrough: s.CoveredThrough, CreatedAt: s.CreatedAt,
			})
		}
		return out
	}
}
