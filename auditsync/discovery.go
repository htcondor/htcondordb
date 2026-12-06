package auditsync

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/htcondor/htcondordb/federate"
)

// Source is one daemon whose audit journal is followed.
type Source struct {
	// Name is the source's key: its audit_sources row and its cursor file. A discovered source is
	// "<Subsys>/<DaemonName>", the name lowercased; a static one is its configured name.
	Name    string
	Address string
	// Host, Subsys and DaemonName are the identity written into every row from this source.
	Host       string
	Subsys     string
	DaemonName string
	// Static marks a source the administrator listed (HTCONDORDB_AUDIT_SOURCES). Its identity is
	// configuration; it skips host validation.
	Static bool
	// StreamID, HeadSeq and OldestSeq are what the collector ad last said (AuditStreamId,
	// AuditSeqHead, AuditSeqOldest); zero for a static source.
	StreamID  string
	HeadSeq   int64
	OldestSeq int64
}

func (s Source) identity() Identity {
	return Identity{Source: s.Name, Host: s.Host, Subsys: s.Subsys, DaemonName: s.DaemonName}
}

// DefaultConstraint selects every daemon that publishes an audit stream.
const DefaultConstraint = "AuditStreamId =!= undefined"

// Rejection is a collector ad that was not followed, and why.
type Rejection struct {
	Name    string
	Address string
	Reason  string // RejectHostMismatch | RejectNoAddress
	Detail  string
}

// Rejection reasons (also the rejected_sources_total label).
const (
	RejectHostMismatch = "host_mismatch"
	RejectNoAddress    = "no_address"
)

// Discovery finds audit sources: daemons whose collector ads match Constraint, plus Static.
type Discovery struct {
	// Collector answers the constraint; nil means static sources only.
	Collector federate.CollectorQuerier
	// Constraint selects daemon ads of any type; it is ANDed with DefaultConstraint.
	Constraint string
	Static     []Source
	// Resolve looks up a host name for host validation; nil means the system resolver.
	Resolve func(ctx context.Context, host string) ([]string, error)
}

// Snapshot is one discovery pass. Known is false when the collector could not be asked: absence
// from Sources then says nothing about the pool.
type Snapshot struct {
	Sources  map[string]Source
	Known    bool
	Rejected []Rejection
}

var sourceProjection = []string{"Name", "MyType", "Machine", "MyAddress", "AuditStreamId", "AuditSeqHead", "AuditSeqOldest"}

// subsysOf maps a daemon ad's MyType to the subsystem name its journal records.
var subsysOf = map[string]string{
	"scheduler":    "SCHEDD",
	"daemonmaster": "MASTER",
	"collector":    "COLLECTOR",
	"negotiator":   "NEGOTIATOR",
	"machine":      "STARTD",
	"slot":         "STARTD",
	"startdaemon":  "STARTD",
	"htcondordb":   "HTCONDORDB",
	"credd":        "CREDD",
}

// SubsysOf returns the subsystem of a daemon ad's MyType: the known ones mapped, any other
// uppercased.
func SubsysOf(myType string) string {
	if s, ok := subsysOf[strings.ToLower(myType)]; ok {
		return s
	}
	return strings.ToUpper(myType)
}

// Discover runs one pass. It returns an error only when the collector could not be asked;
// static sources are in the snapshot either way.
func (d *Discovery) Discover(ctx context.Context) (Snapshot, error) {
	snap := Snapshot{Sources: map[string]Source{}, Known: true}
	var err error
	if d.Collector != nil {
		constraint := DefaultConstraint
		if c := strings.TrimSpace(d.Constraint); c != "" && c != DefaultConstraint {
			constraint = "(" + c + ") && " + DefaultConstraint
		}
		ads, qerr := d.Collector.Query(ctx, "Any", constraint, sourceProjection)
		if qerr != nil {
			snap.Known, err = false, fmt.Errorf("auditsync: querying the collector: %w", qerr)
		}
		// One journal can be published in several ads (a startd's slots): keep one per stream,
		// the lowest name, so the choice is stable.
		byStream := map[string]Source{}
		for _, ad := range ads {
			var s Source
			name, _ := ad.EvaluateAttrString("Name")
			myType, _ := ad.EvaluateAttrString("MyType")
			s.Address, _ = ad.EvaluateAttrString("MyAddress")
			s.StreamID, _ = ad.EvaluateAttrString("AuditStreamId")
			s.HeadSeq, _ = ad.EvaluateAttrInt("AuditSeqHead")
			s.OldestSeq, _ = ad.EvaluateAttrInt("AuditSeqOldest")
			if name == "" || s.StreamID == "" {
				continue
			}
			s.DaemonName = name
			s.Subsys = SubsysOf(myType)
			s.Host, _ = ad.EvaluateAttrString("Machine")
			if s.Host == "" {
				s.Host = hostPart(name)
			}
			s.Name = s.Subsys + "/" + strings.ToLower(name)
			if s.Address == "" {
				snap.Rejected = append(snap.Rejected, Rejection{Name: s.Name, Reason: RejectNoAddress, Detail: "the ad has no MyAddress"})
				continue
			}
			if why, ok := federate.ValidateHost(ctx, s.Address, s.Host, d.Resolve); !ok {
				snap.Rejected = append(snap.Rejected, Rejection{Name: s.Name, Address: s.Address, Reason: RejectHostMismatch, Detail: why})
				continue
			}
			if prev, dup := byStream[s.StreamID]; !dup || s.Name < prev.Name {
				byStream[s.StreamID] = s
			}
		}
		for _, s := range byStream {
			snap.Sources[s.Name] = s
		}
	}
	for _, s := range d.Static {
		s.Static = true
		snap.Sources[s.Name] = s
	}
	sort.Slice(snap.Rejected, func(i, j int) bool { return snap.Rejected[i].Name < snap.Rejected[j].Name })
	return snap, err
}

// hostPart is HTCondor's get_host_part: what follows the last '@', or the whole name.
func hostPart(name string) string {
	if i := strings.LastIndexByte(name, '@'); i >= 0 {
		return name[i+1:]
	}
	return name
}
