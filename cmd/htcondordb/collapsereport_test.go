package main

import (
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
)

type fakeParked struct {
	n      int
	sample []db.ParkedCollapse
}

func (f *fakeParked) UnresolvedCollapses() int { return f.n }

func (f *fakeParked) ParkedCollapseSample(n int) []db.ParkedCollapse {
	if len(f.sample) > n {
		return f.sample[:n]
	}
	return f.sample
}

func TestCollapseReportNamesParkedKeys(t *testing.T) {
	lg, read := closeLogger(t)
	since := time.Date(2026, 12, 22, 15, 4, 5, 0, time.UTC)
	jobs := &fakeParked{n: 454, sample: []db.ParkedCollapse{
		{Key: []byte("123.0"), Reason: "delta-chain-broken", Unresolved: true, Since: since,
			Read: db.KeyReadCheck{OK: true, Via: "chain", Delta: true}},
		{Key: []byte("124.0"), Reason: "delta-no-base", Unresolved: true, Since: since,
			Read: db.KeyReadCheck{Reason: "not-visible"}},
	}}
	quiet := &fakeParked{}
	r := newCollapseReporter(lg, func() []collapseTable {
		return []collapseTable{{"jobs", jobs}, {"quiet", quiet}}
	})

	t0 := time.Now()
	r.check(t0)
	out := read()
	for _, want := range []string{
		"delta-chain collapse could not finish keys", "jobs", "454",
		"123.0 unresolved reason=delta-chain-broken parked=2026-12-22T15:04:05Z read=ok via=chain delta=true",
		"124.0 unresolved reason=delta-no-base parked=2026-12-22T15:04:05Z read=not-visible via=- delta=false",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the first report lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "quiet") {
		t.Errorf("a table with nothing parked was reported:\n%s", out)
	}

	lines := func() int { return strings.Count(read(), "\n") }
	n0 := lines()
	r.check(t0.Add(collapseReportMinGap + time.Minute))
	if lines() != n0 {
		t.Errorf("an unchanged count was reported again:\n%s", read())
	}

	jobs.n = 455
	r.check(t0.Add(time.Minute))
	if lines() != n0 {
		t.Errorf("a change was reported within %v of the last report:\n%s", collapseReportMinGap, read())
	}
	r.check(t0.Add(collapseReportMinGap))
	if lines() != n0+1 || !strings.Contains(read(), "455") {
		t.Errorf("a change was not reported once the gap had passed:\n%s", read())
	}

	jobs.n, jobs.sample = 0, nil
	r.check(t0.Add(2 * collapseReportMinGap))
	if lines() != n0+2 || !strings.Contains(read(), "no keys left parked as unresolved") {
		t.Errorf("the count reaching zero was not reported:\n%s", read())
	}
}
