package auditsync

import (
	"context"
	"errors"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
)

type fakeCollector struct {
	ads        []*classad.ClassAd
	err        error
	adType     string
	constraint string
}

func (f *fakeCollector) Query(_ context.Context, adType, constraint string, _ []string) ([]*classad.ClassAd, error) {
	f.adType, f.constraint = adType, constraint
	return f.ads, f.err
}

func daemonAd(name, myType, machine, addr, stream string) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString("Name", name)
	ad.InsertAttrString("MyType", myType)
	ad.InsertAttrString("Machine", machine)
	ad.InsertAttrString("MyAddress", addr)
	ad.InsertAttrString("AuditStreamId", stream)
	ad.InsertAttr("AuditSeqHead", 42)
	return ad
}

// Discovery follows each stream once, takes the identity from the ad, rejects an address that is
// not the ad's Machine, and keeps static sources whatever the collector says.
func TestDiscovery(t *testing.T) {
	fc := &fakeCollector{ads: []*classad.ClassAd{
		daemonAd("ap1.example.org", "Scheduler", "ap1.example.org", "<ap1.example.org:9618>", "s-ap1"),
		daemonAd("slot2@ep1.example.org", "Machine", "ep1.example.org", "<ep1.example.org:9618>", "s-ep1"),
		daemonAd("slot1@ep1.example.org", "Machine", "ep1.example.org", "<ep1.example.org:9618>", "s-ep1"),
		daemonAd("cm.example.org", "Collector", "cm.example.org", "<10.9.9.9:9618>", "s-cm"),
	}}
	resolve := func(_ context.Context, host string) ([]string, error) {
		return nil, errors.New("no such host " + host)
	}
	d := &Discovery{Collector: fc, Constraint: `Machine != "x"`, Resolve: resolve,
		Static: []Source{{Name: "behind-ccb", Address: "<10.0.0.5:9618>", Subsys: "SCHEDD"}}}
	snap, err := d.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fc.adType != "Any" || fc.constraint != `(Machine != "x") && `+DefaultConstraint {
		t.Errorf("query %q %q", fc.adType, fc.constraint)
	}
	ap1, ok := snap.Sources["SCHEDD/ap1.example.org"]
	if !ok || ap1.Host != "ap1.example.org" || ap1.Subsys != "SCHEDD" || ap1.DaemonName != "ap1.example.org" || ap1.HeadSeq != 42 {
		t.Errorf("schedd source %+v", ap1)
	}
	if ep, ok := snap.Sources["STARTD/slot1@ep1.example.org"]; !ok || ep.StreamID != "s-ep1" {
		t.Errorf("startd source %+v (sources %v)", ep, snap.Sources)
	}
	if _, dup := snap.Sources["STARTD/slot2@ep1.example.org"]; dup {
		t.Error("one stream followed twice")
	}
	if len(snap.Rejected) != 1 || snap.Rejected[0].Reason != RejectHostMismatch {
		t.Errorf("rejected %+v; want the collector whose address is not its Machine", snap.Rejected)
	}
	if s, ok := snap.Sources["behind-ccb"]; !ok || !s.Static {
		t.Errorf("static source %+v", s)
	}

	fc.err = errors.New("collector down")
	snap, err = d.Discover(context.Background())
	if err == nil || snap.Known {
		t.Errorf("a failed query reported Known %t, err %v", snap.Known, err)
	}
	if _, ok := snap.Sources["behind-ccb"]; !ok {
		t.Error("static source lost when the collector failed")
	}
}
