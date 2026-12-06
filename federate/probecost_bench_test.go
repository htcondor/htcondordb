package federate

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/db/replicate"
)

// A dedup-probe store shaped like a production hub archive: twelve APs appending interleaved into
// many small sealed segments, high-cardinality identity strings, a columnar schema with string
// dictionaries, and -- in the second half -- a thirteenth AP replaying old records into new
// segments, which widens their zone maps on the time attribute the probe pins.
const (
	probeSchedds   = 12
	probeSegBytes  = 64 << 10
	probeHistPer   = 8000 // history records per AP
	probeJobsPer   = 400  // job_metrics jobs per AP
	probeSamplesPJ = 20   // samples per job, spread over the whole run
)

func probeSchedd(s int) string { return fmt.Sprintf("ap%02d.example.org", s) }

func probeHistText(schedd string, i int) string {
	return fmt.Sprintf(`[GlobalJobId = "%s#%d.0#%d"; ClusterId = %d; ProcId = 0; Owner = "user%d"; User = "user%d@example.org";
		Cmd = "/home/user%d/projects/run_%d.sh"; Iwd = "/home/user%d/projects/dir%d"; Arguments = "--seed %d --out out_%d.dat";
		LastRemoteHost = "slot1_%d@e%d.chtc.wisc.edu"; JobStatus = 4; ExitCode = 0; RequestCpus = %d; RequestMemory = %d;
		RemoteWallClockTime = %d.0; CompletionDate = %d; EnteredHistoryTime = %d; QDate = %d; JobStartDate = %d;
		AcctGroup = "group%d"; JobBatchName = "batch_%d"; Out = "out_%d.log"; Err = "err_%d.log"; UserLog = "/home/user%d/log_%d.log";
		NumJobStarts = 1; JobUniverse = 5; DiskUsage = %d; ResidentSetSize = %d; ImageSize = %d; ScheddName = "%s"]`,
		schedd, i, 1_700_000_000+i/10, i, i%300, i%300, i%300, i, i%300, i%5000, i, i, i%40, i%2000, 1+i%8, 1024+(i%32)*512,
		100+i%9000, 1_700_000_000+i, 1_700_000_000+i, 1_699_990_000+i, 1_699_995_000+i, i%50, i/100, i, i, i%300, i,
		i%100000, i%5000000, i%9000000, schedd)
}

// probeMetricsText is sample k of job j: samples of one job are spread over the whole run, so a
// job's Key posting reaches across many segments, as a long-running job's does.
func probeMetricsText(schedd string, j, k int) string {
	t := 1_700_000_000 + k*probeJobsPer + j
	return fmt.Sprintf(`[Key = "%d.0"; ClusterId = %d; ProcId = 0; RunInstanceID = 1; SampleTime = %d; SampleTrigger = "periodic";
		LogSeq = 3; LogOffset = %d; Owner = "user%d"; User = "user%d@example.org"; RemoteHost = "slot1_%d@e%d.chtc.wisc.edu";
		ResidentSetSize = %d; ImageSize = %d; DiskUsage = %d; CpusUsage = %d.25; RemoteUserCpu = %d.0; ScheddName = "%s"]`,
		j, j, t, t*7, j%300, j%300, j%40, j%2000, (k*j)%5000000, (k*j)%9000000, (k+j)%100000, k%8, k*j, schedd)
}

type probeStore struct {
	cat   *db.Catalog
	a     *db.ArchiveTable
	table string
}

// buildProbeStore builds the production-shaped store for table under dir. The caller is the
// parent benchmark, so the store outlives the sub-benchmarks that share it.
func buildProbeStore(b *testing.B, table, dir string) *probeStore {
	b.Helper()
	cat, err := db.OpenCatalog(dir)
	if err != nil {
		b.Fatal(err)
	}
	var wg sync.WaitGroup
	ht, err := ensureTables(cat, []string{table}, ArchiveOptions{SegmentSize: probeSegBytes}, discard, &wg)
	if err != nil {
		b.Fatal(err)
	}
	wg.Wait()
	a := ht.archives[table]
	add := func(text string) {
		ad, err := classad.Parse(text)
		if err != nil {
			b.Fatal(err)
		}
		if err := a.AppendDeferred(ad); err != nil {
			b.Fatal(err)
		}
	}
	switch table {
	case TableHistory:
		for i := 0; i < probeHistPer; i++ {
			for s := 0; s < probeSchedds; s++ {
				add(probeHistText(probeSchedd(s), i))
			}
			// The replaying AP: old records into new segments, from the second half on.
			if i >= probeHistPer/2 && i%2 == 0 {
				add(probeHistText("replay.example.org", (i*7919)%probeHistPer))
			}
		}
	case TableJobMetrics:
		for k := 0; k < probeSamplesPJ; k++ {
			for j := 0; j < probeJobsPer; j++ {
				for s := 0; s < probeSchedds; s++ {
					add(probeMetricsText(probeSchedd(s), j, k))
				}
				if k >= probeSamplesPJ/2 && j%4 == 0 {
					add(probeMetricsText("replay.example.org", (j*7919)%probeJobsPer, (k*31)%probeSamplesPJ))
				}
			}
		}
	}
	if err := a.Flush(); err != nil {
		b.Fatal(err)
	}
	// Columnarize every sealed segment, as maintenance does over its passes.
	for pass := 0; ; pass++ {
		if !a.BuildAndEnableSchemaScan(4000, 8) {
			b.Fatal("no columnar schema")
		}
		info := a.SchemaScanInfo()
		if info.ColumnarSegments >= info.SealedSegments || pass > 200 {
			break
		}
	}
	b.Cleanup(func() { _ = cat.Close() })
	return &probeStore{cat: cat, a: a, table: table}
}

// probeRecordAd is record i of the most recent tenth of the store -- where the tail of a held
// batch is: a resume's overlap is what the previous session appended -- held, or not (absent).
func probeRecordAd(b *testing.B, table string, i int, held bool) (*classad.ClassAd, string) {
	b.Helper()
	schedd := probeSchedd(3)
	var text string
	switch table {
	case TableHistory:
		text = probeHistText(schedd, probeHistPer-1-i%(probeHistPer/10))
	case TableJobMetrics:
		text = probeMetricsText(schedd, i%probeJobsPer, probeSamplesPJ-1-(i/probeJobsPer)%(probeSamplesPJ/10))
	}
	if !held {
		// The record just past a boundary: a time the store's zones cover, an identity it does
		// not hold.
		text = strings.Replace(strings.Replace(text, "#", "#9", 1), `Key = "`, `Key = "9`, 1)
	}
	ad, err := classad.Parse(text)
	if err != nil {
		b.Fatal(err)
	}
	return ad, schedd
}

// legacyConstraint is the probe constraint as it was: ScheddName first, then the identity in
// identitySpecs order, then the timestamp term.
func legacyConstraint(id recordIdentity, schedd, term string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s == %s", ScheddNameAttr, stringLit(schedd))
	for i, p := range id.spec {
		v := id.vals[i]
		switch {
		case p.integer && v.set:
			fmt.Fprintf(&b, " && %s == %d", p.attr, v.i)
		case p.integer:
			fmt.Fprintf(&b, " && %s is undefined", p.attr)
		case v.set:
			fmt.Fprintf(&b, " && %s == %s", p.attr, stringLit(v.s))
		default:
			fmt.Fprintf(&b, ` && (%s is undefined || %s == "")`, p.attr, p.attr)
		}
	}
	if term != "" {
		b.WriteString(" && " + term)
	}
	return b.String()
}

// legacyTailProbe is holdsTail as it was: the full-ad Query, every match counted, identity terms
// first and the timestamp last. It returns the constraint it ran, for the harness to read the scan
// statistics of afterwards, untimed, through the projected path, which plans and walks alike.
func legacyTailProbe(a *db.ArchiveTable, table, schedd string, ad *classad.ClassAd) (int, string, error) {
	id, _ := archiveIdentity(table, ad)
	term, _ := retentionTerm(table, ad)
	c := legacyConstraint(id, schedd, term)
	seq, err := a.Query(c)
	if err != nil {
		return 0, c, err
	}
	n := 0
	for range seq {
		n++
	}
	return n, c, nil
}

// BenchmarkDedupTailProbe times one batch-tail probe on the production-shaped store, for a record
// the store holds and one just past a boundary that it does not, as the probe was (legacy) and as
// it is. Besides time it reports the probe's work: segments touched (index consulted or walked),
// records visited (each one verified from its columns), and bytes allocated, most of which is
// decompressed column streams and decoded ads.
//
//	go test -run '^$' -bench DedupTailProbe -benchtime 300x ./federate/
func BenchmarkDedupTailProbe(b *testing.B) {
	stores := map[string]*probeStore{}
	for _, table := range []string{TableHistory, TableJobMetrics} {
		stores[table] = buildProbeStore(b, table, b.TempDir())
	}
	for _, table := range []string{TableHistory, TableJobMetrics} {
		ps := stores[table]
		for _, held := range []bool{true, false} {
			name := fmt.Sprintf("%s/held=%v", table, held)
			b.Run(name+"/legacy", func(b *testing.B) {
				benchTailProbe(b, ps, table, held, func(schedd string, ad *classad.ClassAd) (int, collections.ScanStats, string, error) {
					n, c, err := legacyTailProbe(ps.a, table, schedd, ad)
					return n, collections.ScanStats{}, c, err
				})
			})
			b.Run(name+"/probe", func(b *testing.B) {
				m := NewMetrics()
				s, err := newArchiveSink(context.Background(), ps.a, table, probeSchedd(3), &replicate.MemCursorStore{}, m, discard, nil, nil)
				if err != nil {
					b.Fatal(err)
				}
				benchTailProbe(b, ps, table, held, func(_ string, ad *classad.ClassAd) (int, collections.ScanStats, string, error) {
					segs0, recs0 := tableTotal(m.DedupProbeSegments, table), tableTotal(m.DedupProbeRecords, table)
					ok, err := s.holdsTail([]replicate.Change{{Kind: replicate.KindUpsert, Ad: ad}})
					st := collections.ScanStats{
						SegmentsIndexed: int(tableTotal(m.DedupProbeSegments, table) - segs0),
						RecordsVisited:  int(tableTotal(m.DedupProbeRecords, table) - recs0),
					}
					if ok {
						return 1, st, "", err
					}
					return 0, st, "", err
				})
			})
		}
	}
}

func benchTailProbe(b *testing.B, ps *probeStore, table string, held bool,
	probe func(schedd string, ad *classad.ClassAd) (n int, st collections.ScanStats, statsFrom string, err error)) {
	const distinct = 64
	ads := make([]*classad.ClassAd, distinct)
	var schedd string
	for i := range ads {
		ads[i], schedd = probeRecordAd(b, table, 7*i, held)
	}
	// One untimed pass for the work each probe does.
	var segs, visited float64
	for _, ad := range ads {
		n, st, statsFrom, err := probe(schedd, ad)
		if err != nil {
			b.Fatal(err)
		}
		if (n > 0) != held {
			b.Fatalf("probe found %d, held=%v", n, held)
		}
		if statsFrom != "" {
			st = collections.ScanStats{}
			seq, err := ps.a.QueryProjectStats(statsFrom, []string{floorAttr(table)}, &st)
			if err != nil {
				b.Fatal(err)
			}
			for range seq {
			}
			st.SegmentsIndexed = segmentsTouched(&st)
		}
		segs += float64(st.SegmentsIndexed)
		visited += float64(st.RecordsVisited)
	}
	var ms0, ms1 runtime.MemStats
	runtime.ReadMemStats(&ms0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, err := probe(schedd, ads[i%distinct]); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	runtime.ReadMemStats(&ms1)
	b.ReportMetric(segs/distinct, "segs/op")
	b.ReportMetric(visited/distinct, "visited/op")
	b.ReportMetric(float64(ms1.TotalAlloc-ms0.TotalAlloc)/float64(b.N), "allocB/op")
	b.ReportMetric(float64(ps.a.Stats().Segments), "segments")
}

// BenchmarkCatchupProbes counts the probes, and the time they take, that whole catch-ups cost on
// the production-shaped history store, in two shapes seen on a hub:
//
//   - slow-resume: a resume re-delivers 2,000 held records and then 200 new ones, at 20 records
//     between flushes -- a stream slower than a batch a second, as one is behind a busy hub;
//   - reconnects: 20 sessions in a row, each delivering 100 new records and ending cleanly -- a
//     stream that reconnects often.
//
// "eager" turns off two of the savings to show what they buy: a flush drains the batch every time
// (drainAge 0, as flushes used to) and every session starts by probing (frontier never set).
//
//	go test -run '^$' -bench CatchupProbes -benchtime 1x ./federate/
func BenchmarkCatchupProbes(b *testing.B) {
	ps := buildProbeStore(b, TableHistory, b.TempDir())
	schedd := probeSchedd(3)
	next := probeHistPer // the next record number no AP has sent
	rec := func(i int) replicate.Change {
		ad, err := classad.Parse(probeHistText(schedd, i))
		if err != nil {
			b.Fatal(err)
		}
		return replicate.Change{Kind: replicate.KindUpsert, Key: "r", Ad: ad, Cursor: []byte("c" + strconv.Itoa(i))}
	}
	run := func(b *testing.B, eager bool, body func(s *archiveSink)) {
		for i := 0; i < b.N; i++ {
			m := NewMetrics()
			s, err := newArchiveSink(context.Background(), ps.a, TableHistory, schedd, &replicate.MemCursorStore{}, m, discard, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
			if eager {
				s.drainAge = 0
			}
			body(s)
			b.ReportMetric(tableTotal(m.DedupProbes, TableHistory), "probes")
			b.ReportMetric(tableTotal(m.DedupProbeSeconds, TableHistory)*1e3, "probe-ms")
			b.ReportMetric(tableTotal(m.DedupProbeSegments, TableHistory), "probe-segments")
		}
	}
	session := func(b *testing.B, s *archiveSink, eager bool, changes []replicate.Change, flushEvery int, synced bool) {
		if eager {
			s.frontier = false
		}
		s.BeginSession()
		for i, c := range changes {
			if err := s.Apply(c); err != nil {
				b.Fatal(err)
			}
			if flushEvery > 0 && (i+1)%flushEvery == 0 {
				if err := s.Flush(); err != nil {
					b.Fatal(err)
				}
			}
		}
		if synced {
			if err := s.Apply(replicate.Change{Kind: replicate.KindSynced, Cursor: []byte("synced")}); err != nil {
				b.Fatal(err)
			}
		}
		if err := s.Flush(); err != nil { // the runner's final flush
			b.Fatal(err)
		}
		s.EndSession()
	}
	for _, eager := range []bool{true, false} {
		mode := map[bool]string{true: "eager", false: "new"}[eager]
		b.Run("slow-resume/"+mode, func(b *testing.B) {
			run(b, eager, func(s *archiveSink) {
				var cs []replicate.Change
				for i := probeHistPer - 2000; i < probeHistPer; i++ {
					cs = append(cs, rec(i))
				}
				for range 200 {
					cs = append(cs, rec(next))
					next++
				}
				session(b, s, eager, cs, 20, true)
			})
		})
		b.Run("reconnects/"+mode, func(b *testing.B) {
			run(b, eager, func(s *archiveSink) {
				// The stream is caught up: a session reached Synced.
				session(b, s, eager, nil, 0, true)
				for range 20 {
					var cs []replicate.Change
					for range 100 {
						cs = append(cs, rec(next))
						next++
					}
					session(b, s, eager, cs, 50, false)
				}
			})
		})
	}
}
