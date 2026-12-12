package repl

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
)

// runDiagMeta handles the diagnostic and index/hot-set management meta-commands.
// It returns false if cmd is not one of them (so the caller can report "unknown").
func (s *session) runDiagMeta(console io.Writer, cmd, arg string) bool {
	switch cmd {
	case ".tables":
		s.showTables(console)
	case ".use":
		s.useTable(console, arg)
	case ".stats":
		// Archives now report the same rich diagnostics as mutable tables (opDiag is
		// archive-aware), so both render through showStats (which adapts for an archive).
		s.withBasicDiag(console, s.tableArg(arg), s.showStats)
	case ".indexes", ".index":
		// Archives report their index set over the wire like any other table; only the
		// rendering differs (zone maps and sealed-segment reach instead of a hot set and
		// demand-based suggestions).
		if t := s.tableArg(arg); s.exec.isArchive(t) {
			s.withDiag(console, t, s.showArchiveIndexes)
		} else {
			s.withDiag(console, t, s.showIndexes)
		}
	case ".schema":
		s.schemaCmd(console, arg)
	case ".hot":
		if t := s.tableArg(arg); s.exec.isArchive(t) {
			s.withBasicDiag(console, t, s.showArchiveHot)
		} else {
			s.withBasicDiag(console, t, s.showHot)
		}
	case ".slow":
		// Deliberately NOT scoped to the current table by default: the question is about
		// the daemon, not about whichever table the session last .use'd.
		s.slow(console, arg)
	case ".suggest":
		s.suggest(console, arg)
	case ".explain":
		s.explain(console, arg)
	case ".addindex":
		s.addIndex(console, arg)
	case ".dropindex":
		s.dropIndex(console, arg)
	case ".reindex":
		s.maintenance(console, arg, "index.reindex")
	case ".addhot":
		s.admin(console, "hot.add", splitAttrs(arg)...)
	case ".refreshhot":
		s.refreshHot(console, arg)
	case ".compact":
		s.maintenance(console, arg, "compact")
	case ".rewrite":
		s.maintenance(console, arg, "rewrite")
	case ".retrain":
		s.maintenance(console, arg, "codec.retrain")
	case ".analyze":
		// On-demand self-tuning: refresh the hot set from query demand, reconcile
		// auto-indexes, and roll out selectivity histograms (an archive just reindexes).
		// ANALYZE decides; .rewrite realizes (re-encodes ads under the refreshed hot set).
		s.maintenance(console, arg, "analyze")
	case ".rotate":
		s.maintenance(console, arg, "rotate")
	case ".retention":
		s.retention(console, arg)
	case ".truncate":
		s.truncate(console, arg)
	case ".memory":
		s.convertToMemory(console, arg)
	case ".views":
		s.showViews(console)
	case ".schedules":
		s.showSchedules(console)
	case ".acl":
		s.showACL(console, arg)
	case ".access":
		s.accessExplain(console, arg)
	case ".export":
		s.exportViews(console, arg)
	case ".timetravel":
		s.timeTravel(console, arg)
	case ".exporters":
		s.showExporters(console)
	case ".exporter":
		s.showExporter(console, arg)
	case ".resync":
		s.resync(console, arg)
	case ".backup":
		s.backup(console, arg)
	case ".verify":
		s.verify(console, arg)
	case ".retire":
		s.retire(console, arg)
	default:
		return false
	}
	return true
}

// resync asks the daemon to re-read/re-export a sync source from the start: a schedd-sync tailer
// ("jobs" heals the mirror from the current job_queue.log; "history" re-reads the history file,
// deduping against the archive) or a managed exporter by name (re-export from the start). Unlike
// `.truncate`, it is non-destructive -- it never wipes the target, only re-reads the source and
// writes real deltas. DAEMON-authorized; delivered over the DBSyncControl command.
func (s *session) resync(console io.Writer, arg string) {
	target := strings.TrimSpace(arg)
	if target == "" {
		fmt.Fprintln(console, "usage: .resync <jobs|history|epoch|exporter-name>   (re-read/re-export a sync source from the start; non-destructive)")
		return
	}
	if err := s.exec.Resync(target); err != nil {
		fmt.Fprintln(console, "error:", err.Error())
		return
	}
	fmt.Fprintf(console, "resync requested for %q\n", target)
}

// backup asks the daemon to write a snapshot now, rather than waiting for the next tick of the
// periodic timer. With no argument it writes a timestamped file into the daemon's configured
// snapshot directory, so an on-demand backup sorts and prunes alongside the periodic ones; with a
// path it writes exactly there and prunes nothing.
//
// The snapshot holds the MUTABLE tables only -- archives are not in it -- so the report names the
// archives that were skipped. DAEMON-authorized; delivered over the DBBackupControl command.
func (s *session) backup(console io.Writer, arg string) {
	path := strings.TrimSpace(arg)
	out, err := s.exec.Backup(path)
	if err != nil {
		fmt.Fprintln(console, "error:", err.Error())
		return
	}
	fmt.Fprint(console, out)
}

// verify checks snapshots against the sidecar manifests written beside them: size first, then a
// sha256 over the whole file. With no argument it checks every snapshot in the daemon's configured
// snapshot directory.
//
// A snapshot with no manifest is reported as unverifiable rather than as damage -- one written
// before manifests existed is intact, it simply cannot be checked this way.
func (s *session) verify(console io.Writer, arg string) {
	path := strings.TrimSpace(arg)
	out, err := s.exec.Verify(path)
	if err != nil {
		fmt.Fprintln(console, "error:", err.Error())
		return
	}
	fmt.Fprint(console, out)
}

// retire asks a federation hub to retire a source now: delete its rows from the hub's mutable
// tables (jobs, syncstatus, federation_sources) and forget its cursors. Archive rows are kept and
// age out with retention. DAEMON-authorized; delivered over the DBSyncControl command.
func (s *session) retire(console io.Writer, arg string) {
	schedd := strings.TrimSpace(arg)
	if schedd == "" {
		fmt.Fprintln(console, "usage: .retire <schedd-name>   (federation hub: delete that AP's rows from the mutable tables now)")
		return
	}
	note, err := s.exec.Retire(schedd)
	if err != nil {
		fmt.Fprintln(console, "error:", err.Error())
		return
	}
	if note == "" {
		note = fmt.Sprintf("retired %q", schedd)
	}
	fmt.Fprintln(console, note)
}

// timeTravel handles ".timetravel on <window> [checkpoint] | off" for the current
// table, dispatching to the timetravel.* admin actions (ADMINISTRATOR or DAEMON). Durations are Go
// duration strings (e.g. 168h, 1m); enabling is not retroactive.
func (s *session) timeTravel(console io.Writer, arg string) {
	fields := strings.Fields(arg)
	if len(fields) == 0 {
		fmt.Fprintln(console, "usage: .timetravel on <window> [checkpoint] | off   (e.g. .timetravel on 168h 1m)")
		return
	}
	secs := func(d time.Duration) string { return fmt.Sprintf("%d", int(d/time.Second)) }
	switch strings.ToLower(fields[0]) {
	case "off", "disable":
		s.admin(console, "timetravel.disable")
	case "on", "enable":
		if len(fields) < 2 {
			fmt.Fprintln(console, "usage: .timetravel on <window> [checkpoint]  (e.g. .timetravel on 168h 1m)")
			return
		}
		maxD, err := time.ParseDuration(fields[1])
		if err != nil || maxD <= 0 {
			fmt.Fprintf(console, "error: bad window %q (use a duration like 168h)\n", fields[1])
			return
		}
		args := []string{secs(maxD)}
		if len(fields) > 2 {
			ckpt, err := time.ParseDuration(fields[2])
			if err != nil || ckpt < 0 {
				fmt.Fprintf(console, "error: bad checkpoint interval %q\n", fields[2])
				return
			}
			args = append(args, secs(ckpt))
		}
		s.admin(console, "timetravel.enable", args...)
	default:
		fmt.Fprintf(console, "unknown .timetravel subcommand %q (use: on <window> [checkpoint] | off)\n", fields[0])
	}
}

// tableArg returns arg as the target table if given, else the current table.
func (s *session) tableArg(arg string) string {
	if t := strings.TrimSpace(arg); t != "" {
		return t
	}
	return s.table
}

func (s *session) showTables(console io.Writer) {
	names, err := s.exec.Tables()
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	for _, n := range names {
		marker := "  "
		if n == s.table {
			marker = "* " // the current table
		}
		fmt.Fprintf(console, "%s%s\n", marker, n)
	}
}

func (s *session) useTable(console io.Writer, arg string) {
	t := strings.TrimSpace(arg)
	if t == "" {
		fmt.Fprintf(console, "current table: %s\n", s.table)
		return
	}
	s.table = t
	fmt.Fprintf(console, "using table: %s\n", s.table)
}

// withDiag fetches a table's FULL diagnostics and hands them to fn (reporting errors). For a
// view that prints the index suggestions or the per-attribute index sizes.
func (s *session) withDiag(console io.Writer, table string, fn func(io.Writer, *dbrpc.Diagnostics)) {
	d, err := s.exec.Diagnostics(table)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	fn(console, d)
}

// withBasicDiag is withDiag for a view that prints none of the sampled or per-sidecar
// measurements -- which is most of them. Those cost more than everything else in the report put
// together, and paying for them to print a storage summary is what made .stats on a large
// archive take tens of seconds.
//
// Use it only where fn reads no field Diagnostics.Detail gates: Suggestions, DropSuggestions,
// IndexSizes, or SidecarSizes.MPHBytes/BloomBytes. Those come back zero here, which is not the
// same as measured-and-zero, so a view that grew a line printing one would quietly report
// nothing rather than fail.
func (s *session) withBasicDiag(console io.Writer, table string, fn func(io.Writer, *dbrpc.Diagnostics)) {
	d, err := s.exec.DiagnosticsBasic(table)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	fn(console, d)
}

// retention shows or sets an archive's retention bounds:
//
//	.retention [table]                                            show current bounds
//	.retention [table] <maxSegments> <maxBytes> [attr ageSeconds] set them (0 = no bound)
//
// maxBytes accepts a size suffix (KiB/MiB/GiB/TiB or KB/MB/GB/TB). The change is persisted
// and takes effect on the next rotation (run .rotate to apply it now).
func (s *session) retention(console io.Writer, arg string) {
	table, rest := s.peelTable(strings.Fields(arg))
	if len(rest) == 0 {
		d, err := s.exec.DiagnosticsBasic(table)
		if err != nil {
			fmt.Fprintf(console, "error: %v\n", err)
			return
		}
		if !d.Archive {
			fmt.Fprintf(console, "%s is not an archive; retention applies to append-only history tables\n", table)
			return
		}
		r := db.Retention{}
		if d.Retention != nil {
			r = *d.Retention
		}
		fmt.Fprintf(console, "retention (%s): %s\n", table, retentionSummary(r))
		fmt.Fprintf(console, "  set: .retention %s <maxSegments> <maxBytes> [maxAgeAttr maxAgeSeconds]   (0 = no bound)\n", table)
		return
	}
	s.adminTable(console, table, "retention.set", rest...)
}

// showArchiveIndexes renders an append-only history archive's index configuration: the
// per-segment attribute indexes, the zone-mapped attributes (whose range queries prune whole
// segments, not just postings), the sidecar footprint, and how much of the archive a runtime
// index change has actually reached. Unlike a mutable table there is no hot set and no
// demand-based suggestion pass, so those sections are omitted rather than shown empty.
func (s *session) showArchiveIndexes(w io.Writer, d *dbrpc.Diagnostics) {
	fmt.Fprintln(w, "append-only history archive")
	fmt.Fprintf(w, "categorical (string eq/membership): %s\n", orNone(d.CategoricalIndexes))
	fmt.Fprintf(w, "value       (numeric + range):      %s\n", orNone(d.ValueIndexes))
	fmt.Fprintf(w, "text        (words, MATCH AGAINST): %s\n", orNone(textIndexLabels(d.TextIndexes)))
	fmt.Fprintf(w, "zone-mapped (whole-segment prune):  %s\n", orNone(d.ZoneAttrs))
	if len(d.ZoneAttrs) > 0 {
		fmt.Fprintln(w, "  a range query on a zone-mapped attribute skips segments whose [min,max] cannot match")
	}
	printIndexSizes(w, d.IndexSizes)
	if d.SidecarSizes.MappedBytes > 0 {
		fmt.Fprintf(w, "sidecar index: %s mapped (sealed segments; pageable, off-heap)\n",
			humanBytes(d.SidecarSizes.MappedBytes))
	}
	if d.SealedSegments > 0 {
		fmt.Fprintf(w, "sealed segments: %d", d.SealedSegments)
		if d.StaleIndexSegments > 0 {
			// .addindex/.dropindex rebuild every sealed segment's sidecar as they go, so a
			// leftover count means some rebuild did not complete. Say what to run rather
			// than leaving the operator to wonder why the new index did not help.
			fmt.Fprintf(w, " (%d still on a previous index set -- run .reindex to rebuild them)", d.StaleIndexSegments)
		}
		fmt.Fprintln(w)
	}
	if d.BackfillPendingSegments > 0 {
		// An index change reaches only the newest segments at once; maintenance carries it to
		// the rest a slice per pass. Until then a query on the new attribute scans these.
		_, _ = fmt.Fprintf(w, "index backfill: %d older segment(s) (%s) lack an indexed attribute and scan in full on it; "+
			"maintenance covers them a slice per pass, .reindex <table> covers them now\n",
			d.BackfillPendingSegments, humanBytes(d.BackfillPendingBytes))
	}
	fmt.Fprintln(w, "manage: .addindex <table> value|categorical <attr>...  |  .dropindex <table> <attr>...  |  .reindex <table>")
	fmt.Fprintln(w, "  an index change rebuilds each segment's index sidecar in place; segment data is not rewritten")
}

// showStats renders one table's storage and timing report. ONE path for both table kinds: an archive
// and a mutable table are the same storage engine, so they are reported in the same terms, in the same
// order, under the same labels. The two used to diverge line by line -- a different count label, sidecar
// and disk lines only for the archive, the columnar section only for the mutable table -- which made two
// tables that differ in one respect look like two different systems.
//
// What genuinely differs is kept, and only that: how dead bytes come back (compaction vs rotation),
// retention (a mutable table does not rotate), and zone maps.
func (s *session) showStats(w io.Writer, d *dbrpc.Diagnostics) {
	st := d.Stats
	kind := "mutable table"
	if d.Archive {
		kind = "append-only history archive"
	}
	fmt.Fprintf(w, "kind:       %s\n", kind)
	fmt.Fprintf(w, "ads:        %d\n", st.Ads)
	fmt.Fprintf(w, "segments:   %d\n", st.Segments)
	fmt.Fprintf(w, "arena:      %s (reserved)\n", humanBytes(st.ArenaBytes))
	fmt.Fprintf(w, "used:       %s\n", humanBytes(st.UsedBytes))
	fmt.Fprintf(w, "live:       %s\n", humanBytes(st.LiveBytes()))
	// Always shown, including zero: "dead: 0 B" is information, and suppressing the line on one kind was
	// one of the ways the two reports stopped lining up.
	reclaim := "reclaimable by compaction"
	if d.Archive {
		reclaim = "reclaimed on next retrain/rewrite; rotation drops whole segments"
	}
	fmt.Fprintf(w, "dead:       %s (%s)\n", humanBytes(st.DeadBytes), reclaim)
	if d.SidecarSizes.MappedBytes > 0 {
		fmt.Fprintf(w, "sidecar:    %s (index; mmap-backed, evictable)\n", humanBytes(d.SidecarSizes.MappedBytes))
	}
	fmt.Fprintf(w, "disk:       %s (segments + index sidecars)\n",
		humanBytes(st.ArenaBytes+d.SidecarSizes.MappedBytes))
	cs := d.Codec
	retrain := "never (compression not retrained this run)"
	if !cs.LastRetrain.IsZero() {
		retrain = cs.LastRetrain.Format("2006-01-02 15:04:05")
	}
	fmt.Fprintf(w, "codec:      %s", cs.Codec)
	if cs.DictBytes > 0 {
		fmt.Fprintf(w, " (dict %s)", humanBytes(cs.DictBytes))
	}
	if cs.SampleRecords > 0 {
		fmt.Fprintf(w, ", %.2fx compression (sampled %d recs)", cs.Ratio, cs.SampleRecords)
	}
	fmt.Fprintf(w, "\nretrained:  %s\n", retrain)
	if cs.Codec == "identity" {
		fmt.Fprintln(w, "  (no compression configured; enable ZSTD or run .retrain to train a dictionary)")
	}
	// Encryption at rest. An archive is never sealed (its open path passes no data key), so a table
	// can report "on" while its history reports "off".
	if d.EncryptionEnabled {
		enc := "on"
		if len(d.EncryptedAttrs) > 0 {
			enc += fmt.Sprintf(" (sealing %s)", strings.Join(d.EncryptedAttrs, ", "))
		}
		fmt.Fprintf(w, "encrypted:  %s\n", enc)
	} else {
		fmt.Fprintln(w, "encrypted:  off")
	}
	// The per-segment columnar accelerator, for both kinds: an archive carries columnar blocks too, and
	// gating this on the table kind made history look like it had no accelerator at all.
	if ss := d.SchemaScan; ss.Enabled {
		fmt.Fprintf(w, "columnar:   on — %d/%d sealed segments covered, %d schema fields\n",
			ss.CoveredSegments, ss.SealedSegments, ss.SchemaFields)
		// COVERED IS NOT CONVERTED, and the difference is what a slow read is made of. A
		// covered segment has a columnar block beside its records; a CONVERTED one stores the
		// schema's values in the segment itself, which is also where an expression-valued
		// attribute's computed result lives. Until a segment is converted, every row of such
		// an attribute is read from the record -- measured at about 6us a row against 0.3 --
		// and the conversion runs to a per-pass budget, so a large backlog is hours of reads
		// at twenty times the cost with "covered" already reading as complete.
		// A server that predates the count reports zero, which is indistinguishable from a
		// store where nothing has been converted -- and that is the case most worth saying
		// out loud -- so zero is reported as the ambiguity it is rather than as either one.
		switch back := ss.SealedSegments - ss.ColumnarSegments; {
		case ss.ColumnarSegments == 0 && ss.SealedSegments > 0:
			fmt.Fprintf(w, "  backlog:  none of %d sealed segments converted, or this server "+
				"does not report it\n", ss.SealedSegments)
		case back > 0:
			fmt.Fprintf(w, "  backlog:  %d of %d sealed segments still row-native; "+
				"expression-valued attributes read from records until converted\n",
				back, ss.SealedSegments)
		}
		if line := heldSummary(ss); line != "" {
			_, _ = fmt.Fprintf(w, "  held:     %s\n", line)
		}
		if len(ss.HotFields) > 0 {
			fmt.Fprintf(w, "  hot cols: %s (COUNT(*) WHERE on these takes the columnar fast path)\n",
				strings.Join(ss.HotFields, ", "))
		}
	} else {
		fmt.Fprintln(w, "columnar:   off (numeric COUNT(*) WHERE uses the row path; enabled by maintenance / .analyze)")
	}
	if len(d.ZoneAttrs) > 0 {
		fmt.Fprintf(w, "zone maps:  %s (a range query skips segments whose [min,max] cannot match)\n",
			strings.Join(d.ZoneAttrs, ", "))
	}
	if d.Archive && d.Retention != nil {
		fmt.Fprintf(w, "retention:  %s\n", retentionSummary(*d.Retention))
	}
	showOpStats(w, d.OpStats)
}

// heldSummary describes how the converted segments answer "is this cell kept in the record": from
// the held section in the payload, or from a scan of every remnant that the first reader in each
// process pays. Every converted segment is one or the other, so both counts zero means the server
// predates them, and that returns "" rather than a line of zeros.
func heldSummary(ss db.SchemaScanInfo) string {
	total := ss.HeldSectionSegments + ss.HeldScanSegments
	if total == 0 {
		return ""
	}
	s := fmt.Sprintf("%d/%d converted segments carry held bitmaps", ss.HeldSectionSegments, total)
	if ss.HeldSectionSegments > 0 {
		s += fmt.Sprintf(" (%s)", humanBytes(ss.HeldSectionBytes))
	}
	if ss.HeldScanSegments > 0 {
		s += fmt.Sprintf("; %d fall back to the remnant scan (built %d so far", ss.HeldScanSegments, ss.HeldScansBuilt)
		if ss.HeldScansBuilt > 0 {
			s += fmt.Sprintf(", %s in memory", humanBytes(ss.HeldScanBytes))
		}
		s += ")"
	}
	return s
}

// retentionSummary renders an archive's retention bounds for display.
func retentionSummary(r db.Retention) string {
	if (r == db.Retention{}) {
		return "unbounded (keep everything; set with .retention <table> ...)"
	}
	var parts []string
	if r.MaxSegments > 0 {
		parts = append(parts, fmt.Sprintf("max %d segments", r.MaxSegments))
	}
	if r.MaxBytes > 0 {
		parts = append(parts, "max "+humanBytes(r.MaxBytes))
	}
	if r.MaxAgeAttr != "" && r.MaxAge > 0 {
		parts = append(parts, fmt.Sprintf("age %s > %.0fs", r.MaxAgeAttr, r.MaxAge))
	}
	return strings.Join(parts, ", ")
}

// fmtDur formats a duration with at most two fractional digits of its natural unit, so
// operator timings read "2.24ms" / "375.55ms" / "3h2m17.62s" instead of nanosecond noise
// like "2.23993ms". It rounds to 1% of the unit time.Duration.String would choose (10ms
// within seconds, 10µs within milliseconds, 10ns within microseconds).
func fmtDur(d time.Duration) string {
	switch {
	case d >= time.Second:
		return d.Round(10 * time.Millisecond).String()
	case d >= time.Millisecond:
		return d.Round(10 * time.Microsecond).String()
	case d >= time.Microsecond:
		return d.Round(10 * time.Nanosecond).String()
	default:
		return d.String() // sub-microsecond: whole nanoseconds, no fraction
	}
}

// showOpStats prints the cumulative operational timing counters -- where the store
// spent time blocked in, or holding, each stall point -- so an operator can see what
// is "blocking the world" (long shard-write holds, slow syncs, expensive maintenance).
//
// "commit (durability)" is the only row whose Count is a number of COMMITS. Every other
// row counts an internal event: shard write wait/hold count write-lock acquisitions, and
// sync counts per-shard msyncs, so a commit spanning several shards contributes several
// syncs and a group-coalesced batch of commits contributes ONE. Without the commit row
// there is no way to tell 97k commits with no batching apart from 12k commits fanning out
// over 8 shards -- the counts look identical either way, which is exactly the question an
// operator asks of these numbers.
//
// It is only recorded for the transactional path (Begin/Commit). A bare Put goes through
// the shard's group-commit queue and never reports it, so a Put-only workload shows n=0
// here while still producing syncs.
func showOpStats(w io.Writer, o db.OpStats) {
	rows := []struct {
		label string
		s     db.OpStat
	}{
		{"shard write wait", o.ShardWriteWait},
		{"shard write hold", o.ShardWriteHold},
		{"segment alloc", o.SegmentAlloc},
		{"commit (durability)", o.CommitSync},
		{"sync (msync)", o.Sync},
		{"compact", o.Compact},
		{"retrain", o.Retrain},
		{"reindex", o.Reindex},
		{"index backfill", o.IndexBackfill},
		{"snapshot lock", o.SnapshotLock},
	}
	fmt.Fprintln(w, "operational timings (cumulative):")
	for _, r := range rows {
		if r.label == "commit (durability)" && r.s.Count == 0 {
			continue // not a transactional workload; the row would only mislead
		}
		mean := time.Duration(0)
		if r.s.Count > 0 {
			mean = time.Duration(r.s.Nanos / r.s.Count)
		}
		fmt.Fprintf(w, "  %-17s n=%-8d total=%-11s mean=%-10s max=%s\n",
			r.label, r.s.Count, fmtDur(time.Duration(r.s.Nanos)), fmtDur(mean), fmtDur(time.Duration(r.s.MaxNanos)))
		// The mean hides tail stalls (a slow msync or a long retrain averages out to
		// milliseconds while its worst case is seconds). Show the latency histogram when
		// the tail is non-trivial, so the distribution -- not just the average -- is visible.
		if r.s.MaxNanos > int64(100*time.Millisecond) {
			if line := histLine(r.s.Buckets); line != "" {
				fmt.Fprintf(w, "  %17s %s\n", "", line)
			}
		}
	}
	// The ratio the two rows exist to be read together: how many shard msyncs each commit
	// costs. It is the commit's shard fan-out, and it is what says whether the durability
	// work is amortized across a commit's writes or paid per shard on every one.
	if o.CommitSync.Count > 0 && o.Sync.Count > 0 {
		fmt.Fprintf(w, "  %-17s %.1f msync(s) per commit (%d syncs / %d commits)\n",
			"durability ratio", float64(o.Sync.Count)/float64(o.CommitSync.Count),
			o.Sync.Count, o.CommitSync.Count)
	}
}

// histLine renders a latency histogram as "<=1ms:60000 <=1s:80 >30s:8", showing only
// non-empty buckets. buckets[i] counts occurrences <= bound[i]; the final entry counts
// occurrences above the last bound.
func histLine(buckets []int64) string {
	if len(buckets) == 0 {
		return ""
	}
	bounds := collections.LatencyBucketBoundsNanos()
	var parts []string
	for i, c := range buckets {
		if c == 0 {
			continue
		}
		var label string
		if i < len(bounds) {
			label = "<=" + time.Duration(bounds[i]).String()
		} else if len(bounds) > 0 {
			label = ">" + time.Duration(bounds[len(bounds)-1]).String()
		}
		parts = append(parts, fmt.Sprintf("%s:%d", label, c))
	}
	return strings.Join(parts, " ")
}

func (s *session) showIndexes(w io.Writer, d *dbrpc.Diagnostics) {
	fmt.Fprintf(w, "categorical (string eq/membership): %s\n", orNone(d.CategoricalIndexes))
	fmt.Fprintf(w, "value       (numeric + range):      %s\n", orNone(d.ValueIndexes))
	fmt.Fprintf(w, "text        (words, MATCH AGAINST): %s\n", orNone(textIndexLabels(d.TextIndexes)))
	printIndexSizes(w, d.IndexSizes)
	if len(d.Suggestions) > 0 {
		fmt.Fprintln(w, "suggested indexes (by observed demand):")
		printSuggestions(w, d.Suggestions)
	}
}

// printIndexSizes renders the per-attribute index footprint against live data. Shared by
// the mutable-table and archive index views, which report the same accounting.
func printIndexSizes(w io.Writer, sz db.IndexSizes) {
	if len(sz.PerIndex) == 0 {
		return
	}
	fmt.Fprintf(w, "index memory: %s total, %.1f%% of %s live data\n",
		humanBytes(sz.TotalBytes), sz.Frac*100, humanBytes(sz.DataBytes))
	fmt.Fprintln(w, "  attribute                 kind         owner  size        pct-data")
	for _, s := range sz.PerIndex {
		owner := "human"
		if s.Auto {
			owner = "auto"
		}
		fmt.Fprintf(w, "  %-25s %-12s %-6s %-11s %.1f%%\n",
			s.Attr, s.Kind, owner, humanBytes(s.Bytes), s.Frac*100)
	}
}

// showArchiveHot renders an archive's hot set. An archive has one exactly as a mutable table
// does; what differs is how fast a change to it spreads, so the output says so. The hot
// header is written per record: a refreshed set governs records appended from then on, and
// already-sealed ones pick it up as maintenance merges their segments (a merge re-encodes
// under the current set). Without those lines an operator who runs .refreshhot and then
// measures an old query has no way to tell a working feature from a broken one.
func (s *session) showArchiveHot(w io.Writer, d *dbrpc.Diagnostics) {
	if len(d.Hot) == 0 {
		fmt.Fprintln(w, "hot attributes: (none; run .refreshhot to compute the hot set from a sample)")
		return
	}
	fmt.Fprintf(w, "hot attributes: %s\n", orNone(d.Hot))
	fmt.Fprintln(w, "  applies to records appended from now on; already-sealed segments keep the set")
	fmt.Fprintln(w, "  they were written with until maintenance merges them (.rewrite forces the rest,")
	fmt.Fprintln(w, "  reading the whole history back)")
}

func (s *session) showHot(w io.Writer, d *dbrpc.Diagnostics) {
	if len(d.Hot) == 0 {
		fmt.Fprintln(w, "hot attributes: (none; run .refreshhot to compute the hot set from a sample)")
		return
	}
	fmt.Fprintf(w, "hot attributes: %s\n", orNone(d.Hot))
}

// suggest shows index suggestions, or -- with a leading -i / apply -- reviews them
// interactively, prompting to accept each and applying the accepted ones. Usage:
// `.suggest [table]` or `.suggest -i [table]`.
func (s *session) suggest(console io.Writer, arg string) {
	fields := strings.Fields(arg)
	interactive := false
	if len(fields) > 0 && (fields[0] == "-i" || strings.EqualFold(fields[0], "apply")) {
		interactive = true
		fields = fields[1:]
	}
	table := s.table
	if len(fields) > 0 {
		table = fields[0]
	}
	if !interactive {
		s.withDiag(console, table, s.showSuggest)
		return
	}
	s.suggestInteractive(console, table)
}

// suggestInteractive prompts to accept each add/drop suggestion and applies the ones
// accepted (via the same index management the daemon exposes). It needs an input
// source; without one it falls back to just printing.
func (s *session) suggestInteractive(console io.Writer, table string) {
	d, err := s.exec.Diagnostics(table)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	if len(d.Suggestions) == 0 && len(d.DropSuggestions) == 0 {
		fmt.Fprintln(console, "no index suggestions (need observed query demand)")
		return
	}
	if s.readLine == nil {
		s.showSuggest(console, d) // no input to prompt on: just show them
		return
	}
	fmt.Fprintf(console, "reviewing suggestions for %q: [y]es apply / [N]o skip / [a]ll / [q]uit\n", table)
	applied, all := 0, false
	for _, sg := range d.Suggestions {
		if !all {
			fmt.Fprintf(console, "  add %s index on %s? (eq=%d range=%d distinct=%d) [y/N/a/q] ",
				sg.Kind, sg.Attr, sg.QueriesEq, sg.QueriesRange, sg.DistinctValues)
			ans, err := s.readLine()
			if err != nil {
				return
			}
			switch strings.ToLower(strings.TrimSpace(ans)) {
			case "q", "quit":
				fmt.Fprintf(console, "%d index(es) applied.\n", applied)
				return
			case "a", "all":
				all = true
			case "y", "yes":
			default:
				continue
			}
		}
		action := "index.add.value"
		if sg.Kind == "categorical" {
			action = "index.add.categorical"
		}
		if msg, err := s.exec.Admin(table, action, sg.Attr); err != nil {
			fmt.Fprintf(console, "    error: %v\n", err)
		} else {
			applied++
			fmt.Fprintf(console, "    %s\n", msg)
		}
	}
	for _, ds := range d.DropSuggestions {
		fmt.Fprintf(console, "  drop the %s index on %s (%s)? [y/N/q] ", ds.Kind, ds.Attr, ds.Reason)
		ans, err := s.readLine()
		if err != nil {
			return
		}
		switch strings.ToLower(strings.TrimSpace(ans)) {
		case "q", "quit":
			fmt.Fprintf(console, "%d change(s) applied.\n", applied)
			return
		case "y", "yes":
			if msg, err := s.exec.Admin(table, "index.drop", ds.Attr); err != nil {
				fmt.Fprintf(console, "    error: %v\n", err)
			} else {
				applied++
				fmt.Fprintf(console, "    %s\n", msg)
			}
		}
	}
	fmt.Fprintf(console, "%d change(s) applied.\n", applied)
}

func (s *session) showSuggest(w io.Writer, d *dbrpc.Diagnostics) {
	if len(d.Suggestions) == 0 {
		fmt.Fprintln(w, "no index suggestions (need observed query demand)")
	} else {
		fmt.Fprintln(w, "add indexes:")
		printSuggestions(w, d.Suggestions)
	}
	for _, ds := range d.DropSuggestions {
		fmt.Fprintf(w, "drop %-20s %-11s  reason: %s\n", ds.Attr, "("+ds.Kind+")", ds.Reason)
	}
}

func printSuggestions(w io.Writer, sugs []db.IndexSuggestion) {
	for _, sg := range sugs {
		fmt.Fprintf(w, "  %-20s %-11s  eq=%d range=%d distinct=%d\n",
			sg.Attr, "("+sg.Kind+")", sg.QueriesEq, sg.QueriesRange, sg.DistinctValues)
	}
}

func (s *session) explain(console io.Writer, arg string) {
	arg = strings.TrimSpace(arg)
	if arg == "" {
		fmt.Fprintln(console, "usage: .explain <ClassAd constraint>")
		fmt.Fprintln(console, "       .explain MATCH KEY '<key>' IN <requests> TO <resources>")
		return
	}
	// A matchmaking form: .explain MATCH KEY '1.0' IN jobs TO machines
	if fields := strings.Fields(arg); len(fields) > 0 && strings.EqualFold(fields[0], "MATCH") {
		s.explainMatch(console, arg)
		return
	}
	ex, err := s.exec.Explain(s.table, arg)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	fmt.Fprintf(console, "table:        %s\n", s.table)
	fmt.Fprintf(console, "plan:         %s\n", ex.Plan)
	fmt.Fprintf(console, "wire-native:  %v\n", ex.Native)
	fmt.Fprintf(console, "index-usable: %d of %d probe(s)\n", ex.IndexUsable, len(ex.Probes))
	fmt.Fprintf(console, "parallelism:  %d worker(s) over %d shard(s)\n", ex.Parallelism, ex.Shards)
	fmt.Fprintf(console, "ads:          %d\n", ex.TotalAds)
	// The per-segment breakdown is what tells a working index from one that exists on paper: an
	// archive index added after most of its segments were sealed is "usable" by every probe line
	// below while hundreds of segments carry no postings for it and are read in full. Only an
	// indexed plan fills these in, so a scan prints no segment line rather than a row of zeros.
	if n := ex.IndexSegments + ex.IndexSkippedSegments + ex.UnindexedSegments; n > 0 {
		fmt.Fprintf(console, "segments:     %d of %d answer from the index, %d ruled out by it, %d unindexed (scanned in full)\n",
			ex.IndexSegments, n, ex.IndexSkippedSegments, ex.UnindexedSegments)
		fmt.Fprintf(console, "candidates:   ~%d record(s) from the indexed segments\n", ex.EstCandidates)
	}
	if ex.Reason != "" {
		fmt.Fprintf(console, "reason:       %s\n", ex.Reason)
	}
	if len(ex.Probes) > 0 {
		fmt.Fprintln(console, "probes:")
		for _, p := range ex.Probes {
			kind := p.Kind
			if kind == "" {
				kind = "not indexed"
			}
			state := "scan"
			if p.Indexed {
				state = "INDEX"
			}
			sel := ""
			if p.HasSelectivity {
				// estimated fraction of ads the index visits (lower = more selective)
				sel = fmt.Sprintf("  est ~%.1f%% (~%d of %d)",
					p.Selectivity*100, p.EstCandidates, ex.TotalAds)
			}
			fmt.Fprintf(console, "  %-20s %-4s %-6s (%s)%s%s\n", p.Attr, p.Op, state, kind, sel, mergeNote(p))
		}
	}
}

// mergeNote marks a range conjunct the planner folded into another probe on the same
// attribute -- the opposite bound, or a tighter same-side bound that subsumes it. The
// selectivity printed beside it belongs to the merged probe, so without the note it would
// look wrong for the conjunct as written.
func mergeNote(p db.ProbeExplain) string {
	if p.Coalesced {
		return "  [merged with another bound on this attribute]"
	}
	return ""
}

// explainMatch handles `.explain MATCH ... TO ...`: it parses the MATCH statement and
// reports how matchmaking the identified request against the resource table would run
// -- the job's Requirements rewritten over the slot (constants baked in) and which
// probes prune via a resource-table index.
func (s *session) explainMatch(console io.Writer, arg string) {
	st, err := Parse(arg)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	if st.Kind != StmtMatch {
		fmt.Fprintln(console, "usage: .explain MATCH KEY '<key>' IN <requests> TO <resources>")
		return
	}
	ex, err := s.exec.MatchExplain(st)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	fmt.Fprintf(console, "request:       %s\n", st.Table)
	fmt.Fprintf(console, "resource:      %s\n", st.MatchResource)
	if !ex.HasRequirements {
		fmt.Fprintln(console, "the request has no Requirements: every resource is a candidate (full scan)")
	} else {
		fmt.Fprintf(console, "slot predicate: %s\n", ex.SlotPredicate)
	}
	fmt.Fprintf(console, "plan:          %s\n", ex.Plan)
	fmt.Fprintf(console, "index-usable:  %d of %d probe(s)\n", ex.IndexUsable, len(ex.Probes))
	fmt.Fprintf(console, "parallelism:   %d worker(s) over %d shard(s)\n", ex.Parallelism, ex.Shards)
	fmt.Fprintf(console, "resources:     %d\n", ex.TotalResources)
	if len(ex.Probes) > 0 {
		fmt.Fprintln(console, "probes (job Requirements over the slot):")
		for _, p := range ex.Probes {
			kind := p.Kind
			if kind == "" {
				kind = "not indexed"
			}
			state := "scan"
			if p.Indexed {
				state = "INDEX"
			}
			sel := ""
			if p.HasSelectivity {
				sel = fmt.Sprintf("  est ~%.1f%% (~%d of %d)",
					p.Selectivity*100, p.EstCandidates, ex.TotalResources)
			}
			fmt.Fprintf(console, "  %-20s %-4s %-6s (%s)%s%s\n", p.Attr, p.Op, state, kind, sel, mergeNote(p))
		}
	}
	if len(ex.EvalOrder) > 0 {
		fmt.Fprintln(console, "evaluation order (index probes prune first, most-selective; then per-candidate re-checks):")
		for _, ce := range ex.EvalOrder {
			role := "re-check"
			switch {
			case ce.Probed:
				role = "PROBE" // prunes candidates (job Requirements or pushed-down WHERE TARGET)
			case ce.ResourceSide:
				role = "filter" // WHERE TARGET / NOPREEMPT that no index covers: re-checked only
			case ce.Indexed:
				role = "re-check (indexed)" // estimable but not a pushdown probe (e.g. a bool flag)
			}
			sel := ""
			if ce.HasSelectivity {
				sel = fmt.Sprintf("  ~%.1f%% true", ce.TrueFrac*100)
			}
			src := ""
			if ce.ResourceSide {
				src = "  [WHERE TARGET]" // from NOPREEMPT / WHERE TARGET, applied as a post-filter
			}
			fmt.Fprintf(console, "  %-18s %s%s%s\n", role, ce.Text, sel, src)
		}
	}
}

func (s *session) addIndex(console io.Writer, arg string) {
	// Optional leading table name (`.addindex [table] value|categorical <attr>...`), so an
	// archive such as `history` can be indexed directly; defaults to the current table.
	table, toks := s.peelTable(strings.Fields(arg))
	if len(toks) < 2 {
		fmt.Fprintln(console, "usage: .addindex [table] value|categorical|text <attr>[, <attr>...]  (text * = every string attribute)")
		return
	}
	var action string
	switch strings.ToLower(toks[0]) {
	case "value", "val", "v":
		action = "index.add.value"
	case "categorical", "cat", "c":
		action = "index.add.categorical"
	case "text", "fulltext", "t":
		action = "index.add.text"
	default:
		fmt.Fprintf(console, "unknown index kind %q (want value, categorical or text)\n", toks[0])
		return
	}
	attrs := splitAttrs(strings.Join(toks[1:], " "))
	s.adminTable(console, table, action, attrs...)
}

// dropIndex removes indexes from a table: `.dropindex [table] <attr>[, <attr>...]`, or a text
// index: `.dropindex [table] text <attr>[, <attr>...]` (the attributes it searches together, or *).
func (s *session) dropIndex(console io.Writer, arg string) {
	table, toks := s.peelTable(strings.Fields(arg))
	action := "index.drop"
	if len(toks) > 1 && strings.EqualFold(toks[0], "text") {
		action, toks = "index.drop.text", toks[1:]
	}
	attrs := splitAttrs(strings.Join(toks, " "))
	if len(attrs) == 0 {
		fmt.Fprintln(console, "usage: .dropindex [table] [text] <attr>[, <attr>...]")
		return
	}
	s.adminTable(console, table, action, attrs...)
}

func (s *session) refreshHot(console io.Writer, arg string) {
	fields := strings.Fields(arg)
	all := false
	if len(fields) > 0 && (fields[0] == "-all" || strings.EqualFold(fields[0], "all")) {
		all, fields = true, fields[1:]
	}
	sampleMax, topN := "2000", "32"
	if len(fields) == 2 {
		sampleMax, topN = fields[0], fields[1]
	} else if len(fields) != 0 {
		fmt.Fprintln(console, "usage: .refreshhot [-all] [<sampleMax> <topN>]")
		return
	}
	if all {
		tables, err := s.exec.Tables()
		if err != nil {
			fmt.Fprintf(console, "error: %v\n", err)
			return
		}
		for _, tbl := range tables {
			fmt.Fprintf(console, "[%s] ", tbl)
			s.adminTable(console, tbl, "hot.refresh", sampleMax, topN)
		}
		return
	}
	s.admin(console, "hot.refresh", sampleMax, topN)
}

// admin runs a management action on the current table and prints the result.
func (s *session) admin(console io.Writer, action string, args ...string) {
	s.adminTable(console, s.table, action, args...)
}

// convertToMemory drops a table's on-disk backing, keeping its data in RAM only. It targets
// the argument table, or the current table if none is given. Requires ADMINISTRATOR or DAEMON
// authorization at the daemon; best run during low write activity (a racing write can be lost).
func (s *session) convertToMemory(console io.Writer, arg string) {
	table := s.tableArg(arg)
	if err := s.exec.ConvertTableToMemory(table); err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		if h := HintFor(err); h != "" {
			fmt.Fprintf(console, "  hint: %s\n", h)
		}
		return
	}
	fmt.Fprintf(console, "table %q is now memory-only (on-disk backing dropped; data gone after a daemon restart)\n", table)
}

// adminTable runs a management action on a named table and prints the result.
//
// The data-removing actions (truncate, rotate, retention.set) on a table a writer inside the
// daemon owns are refused on every dbrpc session (dbrpc.ErrTableReadOnly); for those the request
// is re-sent to the daemon's sync control, which carries it out through the owner -- e.g. a
// schedd-sync history truncate wipes the archive and re-reads the history file in one step -- or
// refuses it saying why and what to run instead. The admin path is tried first so an unowned
// table needs no second connection and a non-DAEMON session keeps its authorization error.
func (s *session) adminTable(console io.Writer, table, action string, args ...string) {
	msg, err := s.exec.Admin(table, action, args...)
	if err != nil && errors.Is(err, dbrpc.ErrTableReadOnly) && ownerRoutedAction(action) && s.exec.HasSyncControl() {
		note, cerr := s.exec.SyncControl(action, table, args...)
		if cerr != nil {
			fmt.Fprintf(console, "error: %v\n", cerr)
			return
		}
		fmt.Fprintln(console, note)
		return
	}
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		if h := HintFor(err); h != "" {
			fmt.Fprintf(console, "  hint: %s\n", h)
		}
		s.explainOwner(console, err)
		return
	}
	fmt.Fprintln(console, msg)
}

// ownerRoutedAction reports whether an admin action refused on an owned table is carried out
// through the owner (DBSyncControl) rather than reported as refused.
func ownerRoutedAction(action string) bool {
	switch action {
	case "truncate", "rotate", "retention.set":
		return true
	}
	return false
}

// maintenance runs a maintenance action on a table, or on every table when the argument
// leads with "-all" (or "all"). An optional leading token that names a table (mutable or an
// append-only archive such as `history`) targets that table; the remaining tokens are the
// action args. So `.retrain`, `.retrain 500`, `.retrain history`, `.retrain history 500`,
// and `.retrain -all` all work. Used by .reindex/.retrain/.compact/.rewrite.
func (s *session) maintenance(console io.Writer, arg, action string) {
	fields := strings.Fields(arg)
	if len(fields) > 0 && (fields[0] == "-all" || strings.EqualFold(fields[0], "all")) {
		tables, err := s.exec.Tables()
		if err != nil {
			fmt.Fprintf(console, "error: %v\n", err)
			return
		}
		if len(tables) == 0 {
			fmt.Fprintln(console, "no tables")
			return
		}
		for _, tbl := range tables {
			fmt.Fprintf(console, "[%s] ", tbl)
			s.adminTable(console, tbl, action, fields[1:]...)
		}
		return
	}
	table, rest := s.peelTable(fields)
	s.adminTable(console, table, action, rest...)
}

// peelTable consumes a leading table name from toks when present: if toks[0] names an
// existing table (mutable or archive), it returns that table and the remaining tokens;
// otherwise it returns the current table and all tokens unchanged. This lets a maintenance
// meta-command take an explicit `[table]` argument (e.g. `.retrain history`) while still
// defaulting to the session's current table.
// truncate empties a table: `.truncate <table>`. It is destructive and DAEMON-authorized
// (the server refuses it on an unprivileged connection). A table name is required -- unlike
// the read-only diagnostics, truncate never defaults to the current table, so a stray
// `.truncate` can't wipe data by accident. A table a writer inside the daemon owns refuses the
// direct truncate; adminTable then routes it to the owner. For the schedd-sync history archive
// that means the history tailer itself wipes the archive and re-reads the history file from the
// start (a from-scratch re-sync without stopping the daemon).
func (s *session) truncate(console io.Writer, arg string) {
	fields := strings.Fields(arg)
	if len(fields) == 0 {
		fmt.Fprintln(console, "usage: .truncate <table>   (empties the table; DAEMON-authorized, destructive)")
		return
	}
	table := fields[0]
	if !s.exec.tableExists(table) {
		fmt.Fprintf(console, "no such table: %s\n", table)
		return
	}
	s.adminTable(console, table, "truncate")
}

func (s *session) peelTable(toks []string) (string, []string) {
	if len(toks) > 0 && s.exec.tableExists(toks[0]) {
		return toks[0], toks[1:]
	}
	return s.table, toks
}

// splitAttrs splits a comma/space-separated attribute list, dropping empties.
func splitAttrs(s string) []string {
	fields := strings.FieldsFunc(s, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t'
	})
	out := fields[:0]
	for _, f := range fields {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

func orNone(ss []string) string {
	if len(ss) == 0 {
		return "(none)"
	}
	return strings.Join(ss, ", ")
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// Prometheus column-alias prefixes: a projected column named label_<x> becomes a Prometheus
// label <x>; metric_<y> becomes a sample of the metric <view>_<y>. Columns without either
// prefix are ignored by the exporter.
const (
	viewLabelPrefix  = "label_"
	viewMetricPrefix = "metric_"
)

// showViews lists the materialized view names.
// showExporters lists the registered external-sink exporters (name + kind). This works on
// an unprivileged connection; the config is not fetched.
func (s *session) showExporters(console io.Writer) {
	infos, err := s.exec.ListExporters()
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	if len(infos) == 0 {
		fmt.Fprintln(console, "no exporters")
		return
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].Name < infos[j].Name })
	for _, in := range infos {
		fmt.Fprintf(console, "  %-24s %s\n", in.Name, in.Kind)
	}
}

// showExporter prints one exporter's definition and whether it has checkpointed resume
// state. Fetching the full definition (including config, which may hold credentials) and the
// state is DAEMON-gated by the server, so an unprivileged session gets an authorization
// error here. The config is shown verbatim -- the CLI does not interpret exporter kinds.
func (s *session) showExporter(console io.Writer, arg string) {
	name := strings.TrimSpace(arg)
	if name == "" {
		fmt.Fprintln(console, "usage: .exporter <name>")
		return
	}
	def, ok, err := s.exec.Exporter(name)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	if !ok {
		fmt.Fprintf(console, "no exporter named %q\n", name)
		return
	}
	fmt.Fprintf(console, "name:   %s\n", def.Name)
	fmt.Fprintf(console, "kind:   %s\n", def.Kind)
	if len(def.Config) > 0 {
		var buf bytes.Buffer
		if err := json.Indent(&buf, def.Config, "        ", "  "); err == nil {
			fmt.Fprintf(console, "config: %s\n", buf.String())
		} else {
			fmt.Fprintf(console, "config: %s\n", string(def.Config))
		}
	}
	switch n, ok, err := s.exec.ExporterStateSize(name); {
	case err != nil:
		fmt.Fprintf(console, "state:  (error: %v)\n", err)
	case ok:
		fmt.Fprintf(console, "state:  present (%d bytes)\n", n)
	default:
		fmt.Fprintln(console, "state:  none (not yet checkpointed)")
	}
}

func (s *session) showViews(console io.Writer) {
	names, err := s.exec.ListViews()
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	if len(names) == 0 {
		fmt.Fprintln(console, "no materialized views")
		return
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(console, "  %s\n", n)
	}
}

// exportViews writes the Prometheus text exposition for one view (arg) or, if arg is empty,
// every view. Each view's rows are rendered from its label_*/metric_* columns.
func (s *session) exportViews(console io.Writer, arg string) {
	var names []string
	if arg = strings.TrimSpace(arg); arg != "" {
		names = []string{arg}
	} else {
		var err error
		names, err = s.exec.ListViews()
		if err != nil {
			fmt.Fprintf(console, "error: %v\n", err)
			return
		}
		sort.Strings(names)
	}
	for _, name := range names {
		if err := s.exportView(console, name); err != nil {
			fmt.Fprintf(console, "# error exporting %s: %v\n", name, err)
		}
	}
}

func (s *session) exportView(console io.Writer, name string) error {
	rows, err := s.exec.ViewRows(name)
	if err != nil {
		return err
	}
	type promSample struct {
		labels string // pre-rendered `{k="v",...}` (or "" when the row has no labels)
		value  float64
	}
	samples := map[string][]promSample{}
	var metricOrder []string
	for _, ad := range rows {
		attrs := ad.GetAttributes()
		sort.Strings(attrs)

		// Build this row's label set from its label_* columns.
		var lbl strings.Builder
		nlabels := 0
		for _, a := range attrs {
			if !strings.HasPrefix(a, viewLabelPrefix) {
				continue
			}
			key := strings.TrimPrefix(a, viewLabelPrefix)
			val, ok := ad.EvaluateAttrString(a)
			if !ok {
				val = ad.EvaluateAttr(a).String()
			}
			if nlabels == 0 {
				lbl.WriteByte('{')
			} else {
				lbl.WriteByte(',')
			}
			fmt.Fprintf(&lbl, "%s=%q", key, promEscape(val))
			nlabels++
		}
		if nlabels > 0 {
			lbl.WriteByte('}')
		}
		labels := lbl.String()

		// Emit one sample per metric_* column.
		for _, a := range attrs {
			if !strings.HasPrefix(a, viewMetricPrefix) {
				continue
			}
			metric := name + "_" + strings.TrimPrefix(a, viewMetricPrefix)
			v, ok := ad.EvaluateAttrNumber(a)
			if !ok {
				continue
			}
			if _, seen := samples[metric]; !seen {
				metricOrder = append(metricOrder, metric)
			}
			samples[metric] = append(samples[metric], promSample{labels: labels, value: v})
		}
	}
	sort.Strings(metricOrder)
	for _, metric := range metricOrder {
		fmt.Fprintf(console, "# HELP %s Materialized view %q metric.\n", metric, name)
		fmt.Fprintf(console, "# TYPE %s gauge\n", metric)
		for _, smp := range samples[metric] {
			fmt.Fprintf(console, "%s%s %s\n", metric, smp.labels, strconv.FormatFloat(smp.value, 'g', -1, 64))
		}
	}
	return nil
}

// promEscape escapes a Prometheus label value (backslash, double-quote, newline).
func promEscape(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	return s
}

// textIndexLabels renders each text index as the attributes it searches together: "Cmd+Args", "*".
func textIndexLabels(idx [][]string) []string {
	out := make([]string, 0, len(idx))
	for _, l := range idx {
		out = append(out, strings.Join(l, "+"))
	}
	return out
}
