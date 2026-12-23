package main

// The quarantine-copies subcommand: with the daemon stopped, find the segment files of an archive
// table whose every record also exists in another kept segment -- judged by the attributes the
// caller names as the record's identity -- and move them under the archive's quarantine/
// directory, where the store does not load them. Nothing is deleted; a manifest of the exact
// moves is written first, and -restore moves them back.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
	"github.com/htcondor/golang-htcondor/config"

	"github.com/htcondor/htcondordb/dbdir"
	"github.com/htcondor/htcondordb/internal/atrest"
	"github.com/htcondor/htcondordb/internal/dblock"
)

const quarantineCopiesCmd = "quarantine-copies"

// quarantineSubdir is the directory under an archive that collections.QuarantineSegments moves
// segments into; the manifests are written beside its shard subdirectories.
const quarantineSubdir = "quarantine"

// manifestFormat names the manifest's layout.
const manifestFormat = "htcondordb-quarantine-copies/1"

// Manifest states.
const (
	manifestPlanned     = "planned"     // written; nothing moved yet
	manifestQuarantined = "quarantined" // every listed segment moved
	manifestFailed      = "failed"      // the move stopped; Segments lists what moved
	manifestRestoring   = "restoring"   // -restore -apply began; it can be run again
	manifestRestored    = "restored"    // moved back by -restore -apply
)

// quarantineArgs is one parsed quarantine-copies command line.
type quarantineArgs struct {
	table    string
	identity []string
	apply    bool
	restore  string // manifest to restore from
	// localName is the daemon's -local-name: configuration is read as that daemon reads it.
	localName string
}

// parseQuarantineArgs reads the subcommand's own flags out of what the global parser left
// behind. -dir and -table are global flags, read by the caller.
func parseQuarantineArgs(args []string) (quarantineArgs, error) {
	var qa quarantineArgs
	for i := 0; i < len(args); i++ {
		next := func() (string, bool) {
			if i+1 < len(args) {
				i++
				return args[i], true
			}
			return "", false
		}
		switch args[i] {
		case "-identity", "--identity":
			v, ok := next()
			if !ok {
				return qa, fmt.Errorf("-identity needs a comma-separated list of attributes")
			}
			attrs, err := parseIdentityAttrs(v)
			if err != nil {
				return qa, err
			}
			qa.identity = attrs
		case "-apply", "--apply":
			qa.apply = true
		case "-local-name", "--local-name":
			v, ok := next()
			if !ok || strings.TrimSpace(v) == "" {
				return qa, fmt.Errorf("-local-name needs the daemon's local name")
			}
			qa.localName = strings.TrimSpace(v)
		case "-restore", "--restore":
			v, ok := next()
			if !ok {
				return qa, fmt.Errorf("-restore needs a manifest path")
			}
			qa.restore = v
		default:
			return qa, fmt.Errorf("%s: unexpected argument %q", quarantineCopiesCmd, args[i])
		}
	}
	if qa.restore != "" && len(qa.identity) > 0 {
		return qa, fmt.Errorf("-restore takes the identity from the manifest; do not pass -identity")
	}
	return qa, nil
}

// parseIdentityAttrs splits a comma-separated attribute list. ClassAd attribute names are
// case-insensitive, so a name given twice in any case is refused.
func parseIdentityAttrs(s string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	for _, f := range strings.Split(s, ",") {
		name := strings.TrimSpace(f)
		if name == "" {
			return nil, fmt.Errorf("-identity %q: empty attribute name", s)
		}
		if strings.ContainsAny(name, " \t\"'") {
			return nil, fmt.Errorf("-identity %q: %q is not an attribute name", s, name)
		}
		if seen[strings.ToLower(name)] {
			return nil, fmt.Errorf("-identity %q: %s is named twice", s, name)
		}
		seen[strings.ToLower(name)] = true
		out = append(out, name)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("-identity needs at least one attribute")
	}
	return out, nil
}

// runQuarantineCommand is the subcommand's entry from main: it resolves the database directory
// and encryption at rest from the configuration as the daemon does (subsystem HTCONDORDB, and
// the daemon's -local-name when given).
func runQuarantineCommand(out io.Writer, fs *flags) error {
	qa, err := parseQuarantineArgs(fs.args[1:])
	if err != nil {
		return err
	}
	qa.table = strings.TrimSpace(fs.loadTable)
	cfg, err := config.NewWithOptions(config.ConfigOptions{Subsystem: "HTCONDORDB", LocalName: qa.localName})
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}
	dir := strings.TrimSpace(fs.fsckDir)
	if dir == "" {
		dir = dbdir.Resolve(cfg)
	}
	if dir == "" {
		return fmt.Errorf("no database directory: pass -dir, or set HTCONDORDB_DIR or SPOOL")
	}
	if qa.restore != "" {
		return runRestoreQuarantined(out, dir, qa)
	}
	poolKeys, encAttrs, err := atrest.Config(cfg)
	if err != nil {
		return err
	}
	return runQuarantineCopies(out, db.CatalogConfig{Dir: dir, PoolKeys: poolKeys, EncryptedAttrs: encAttrs}, qa)
}

// lockDatabase takes the daemon's lock on the database directory, which must exist and hold an
// archives directory: the lock file is not created anywhere else.
func lockDatabase(dir string) (func(), error) {
	st, err := os.Stat(filepath.Join(dir, dbdir.Archives))
	if err != nil {
		return nil, fmt.Errorf("database directory %s: %w", dir, err)
	}
	if !st.IsDir() {
		return nil, fmt.Errorf("database directory %s: %s is not a directory", dir, dbdir.Archives)
	}
	release, err := dblock.Lock(dir)
	if err != nil {
		return nil, fmt.Errorf("%s needs htcondordb stopped: %w", quarantineCopiesCmd, err)
	}
	return release, nil
}

// runQuarantineCopies scans archive qa.table of the catalog ccfg describes, plans, prints the
// plan and the library's dry-run report, and with qa.apply writes a manifest and moves the
// segments. The catalog must be closed; the daemon's lock is held throughout.
func runQuarantineCopies(out io.Writer, ccfg db.CatalogConfig, qa quarantineArgs) error {
	if qa.table == "" {
		return fmt.Errorf("%s: -table names the archive table (e.g. audit)", quarantineCopiesCmd)
	}
	if len(qa.identity) == 0 {
		return fmt.Errorf("%s: -identity is required: the attributes that together identify a record", quarantineCopiesCmd)
	}
	abs, err := filepath.Abs(ccfg.Dir)
	if err != nil {
		return err
	}
	ccfg.Dir = abs
	release, err := lockDatabase(ccfg.Dir)
	if err != nil {
		return err
	}
	defer release()

	adir, err := db.ArchiveDir(ccfg, qa.table)
	if err != nil {
		return err
	}
	p := newCopyPlanner(qa.identity)
	if err := scanArchiveSegments(ccfg, qa.table, p.visit); err != nil {
		return fmt.Errorf("reading archive %s: %w", qa.table, err)
	}
	dry, err := planAndCheck(adir, p)
	if err != nil {
		return err
	}
	t, err := p.totals()
	if err != nil {
		return err
	}
	pr := &printer{w: out}
	writeQuarantinePlan(out, adir, p, t)
	pr.printf("\n")
	pr.printf("%s", dry.String())

	paths := p.removePaths()
	if len(paths) == 0 {
		pr.printf("nothing to quarantine\n")
		return nil
	}
	if missing := missingKeptDictionaries(adir, p); len(missing) > 0 {
		pr.printf("\nrefusing: kept segments are written under dictionaries dicts/ does not hold, and "+
			"may be readable only through a copy carried in a segment that would be moved:\n  %s\n",
			strings.Join(missing, "\n  "))
		return fmt.Errorf("kept segments need dictionaries missing from %s", filepath.Join(adir, "dicts"))
	}
	if !qa.apply {
		pr.printf("dry run: nothing was moved; pass -apply to move these segments\n")
		return nil
	}

	m := &quarantineManifest{
		Format:      manifestFormat,
		State:       manifestPlanned,
		Created:     time.Now().UTC(),
		DatabaseDir: ccfg.Dir,
		Archive:     qa.table,
		ArchiveDir:  dry.Dir,
		Identity:    qa.identity,
		Totals:      t,
	}
	m.Updated = m.Created
	m.setSegments(p, dry)
	m.Dictionaries = movedDictionaries(p)
	mpath, err := m.create(dry.Dir)
	if err != nil {
		return fmt.Errorf("writing the manifest (nothing was moved): %w", err)
	}
	// The manifest keeps the planned moves: a restore finds where each file is, so one that
	// did not move is simply already in place.
	rep, qerr := collections.QuarantineSegments(adir, paths, collections.QuarantineOptions{})
	m.State = manifestQuarantined
	if qerr != nil {
		m.State, m.Error = manifestFailed, qerr.Error()
	}
	m.Updated = time.Now().UTC()
	serr := m.save(mpath)
	pr.printf("\n")
	if rep != nil {
		pr.printf("%s", rep.String())
	}
	pr.printf("manifest: %s\n", mpath)
	if qerr != nil {
		return errors.Join(fmt.Errorf("quarantine stopped: %w; the manifest lists what moved", qerr), serr)
	}
	if serr != nil {
		return fmt.Errorf("the segments moved, but updating the manifest failed: %w", serr)
	}

	// Read the archive again, still under the lock, and check it against the first scan with
	// nothing from the plan: every identity is still there, and so is the number of records
	// the plan said would be. Anything else undoes the moves.
	post := newCopyPlanner(qa.identity)
	verr := scanArchiveSegments(ccfg, qa.table, post.visit)
	if verr == nil {
		verr = checkAfterMove(p, post, t.After)
	}
	if verr != nil {
		pr.printf("\nthe archive after the move does not hold what it held before: %v\nmoving the segments back\n", verr)
		rerr := restoreFromManifest(pr, dry.Dir, m, mpath, true)
		m.State, m.Error = manifestFailed, "after the move: "+verr.Error()
		if rerr != nil {
			m.Error += "; moving back: " + rerr.Error()
		}
		m.Updated = time.Now().UTC()
		serr := m.save(mpath)
		return errors.Join(fmt.Errorf("the check after the move failed: %w", verr), rerr, serr)
	}
	pr.printf("checked after the move: %d record(s), every one of the %d identities present\n", t.After, t.Distinct)
	pr.printf("undo with: htcondordb-cli %s -dir %s -restore %s -apply\n", quarantineCopiesCmd, ccfg.Dir, mpath)
	return nil
}

// scanArchiveSegments reads an archive's segments with the catalog closed; a variable so a test
// can stand in for the scan after the move.
var scanArchiveSegments = db.ScanArchiveSegments

// missingKeptDictionaries lists each kept segment written under a dictionary that dicts/ does
// not hold as a file. Such a segment can only be decoded through a copy of the dictionary
// carried in some segment's trailer, which may be one about to move.
func missingKeptDictionaries(adir string, p *copyPlanner) []string {
	var out []string
	for _, ps := range p.segs {
		if ps.remove || ps.info.DictID == 0 {
			continue
		}
		path := filepath.Join(adir, "dicts", fmt.Sprintf("%d.zst", ps.info.DictID))
		if _, err := os.Stat(path); err != nil {
			out = append(out, fmt.Sprintf("%s needs %s: %v", ps.info.Path, path, err))
		}
	}
	return out
}

// movedDictionaries lists the dictionaries the quarantined segments are written under.
func movedDictionaries(p *copyPlanner) []uint32 {
	var out []uint32
	for _, ps := range p.segs {
		if ps.remove && ps.info.DictID != 0 && !slices.Contains(out, ps.info.DictID) {
			out = append(out, ps.info.DictID)
		}
	}
	slices.Sort(out)
	return out
}

// planAndCheck plans and verifies, then has QuarantineSegments check the list in a dry run. A
// segment it refuses as its shard's write target is kept and the plan made again.
func planAndCheck(adir string, p *copyPlanner) (*collections.QuarantineReport, error) {
	exclude := map[string]string{}
	for {
		p.plan(exclude)
		if err := p.verify(); err != nil {
			return nil, err
		}
		paths := p.removePaths()
		rep, err := collections.QuarantineSegments(adir, paths, collections.QuarantineOptions{DryRun: true})
		if err == nil {
			return rep, nil
		}
		if !errors.Is(err, collections.ErrWriteTarget) {
			return nil, err
		}
		found := false
		for _, path := range paths {
			if _, ok := exclude[path]; ok {
				continue
			}
			_, perr := collections.QuarantineSegments(adir, []string{path}, collections.QuarantineOptions{DryRun: true})
			if errors.Is(perr, collections.ErrWriteTarget) {
				exclude[path] = "the shard's write target, which the store appends to"
				found = true
			}
		}
		if !found {
			return nil, err
		}
	}
}

// writeQuarantinePlan prints the verdict on every segment, the totals and the per-group summary.
func writeQuarantinePlan(out io.Writer, adir string, p *copyPlanner, t planTotals) {
	pr := &printer{w: out}
	pr.printf("%s %s\n", quarantineCopiesCmd, adir)
	pr.printf("identity: %s\n\n", strings.Join(p.attrs, ", "))

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	tp := &printer{w: tw}
	tp.printf("SEGMENT\tFILE\tRECORDS\tSEQ\tVERDICT\tREASON\n")
	for _, ps := range p.segs {
		seq := "-"
		if ps.info.Records > 0 {
			seq = fmt.Sprintf("%d-%d", ps.info.MinSeq, ps.info.MaxSeq)
		}
		verdict, reason := "keep", ps.reason
		if ps.remove {
			verdict = "quarantine"
			nums, n := p.keepersOf(ps, 5)
			strs := make([]string, len(nums))
			for i, num := range nums {
				strs[i] = fmt.Sprint(num)
			}
			reason = "every identity is also held by kept segment(s) " + strings.Join(strs, ", ")
			if n > len(nums) {
				reason += fmt.Sprintf(" (%d in all)", n)
			}
		}
		tp.printf("%s\t%d\t%d\t%s\t%s\t%s\n", ps.info.Path, ps.info.FileNum, ps.info.Records, seq, verdict, reason)
	}
	_ = tw.Flush()

	pr.printf("\n")
	pr.printf("segments:                  %d scanned, %d to quarantine, %d kept\n",
		t.Segments, t.Quarantined, t.Segments-t.Quarantined)
	pr.printf("records scanned:           %d\n", t.RecordsScanned)
	pr.printf("distinct identities:       %d\n", t.Distinct)
	pr.printf("records after quarantine:  %d\n", t.After)
	if rem := t.After - t.Distinct; rem == 0 {
		pr.printf("  equal to the distinct identities: every record is kept exactly once\n")
	} else {
		pr.printf("  %d more than the distinct identities: %d without a complete identity, "+
			"%d repeating an identity within one kept segment, %d in more than one kept segment\n",
			rem, t.KeptNoIdentity, t.KeptRepeats, t.KeptCross)
	}
	pr.printf("check: every identity remains in a kept segment, and every identity of a " +
		"quarantined segment in one clean kept segment at least as many times\n")

	rows := p.groupSummary()
	withID := 0
	for _, r := range rows {
		withID += r.Records
	}
	pr.printf("\nby %s:\n", strings.Join(p.attrs[:p.groupN], ", "))
	tw = tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	tp = &printer{w: tw}
	tp.printf("%s\tRECORDS\tDISTINCT\tAFTER\n", strings.Join(p.attrs[:p.groupN], "\t"))
	for _, r := range rows {
		tp.printf("%s\t%d\t%d\t%d\n", strings.Join(r.Label, "\t"), r.Records, r.Distinct, r.After)
	}
	if none := t.RecordsScanned - withID; none > 0 {
		tp.printf("(no complete identity)%s\t%d\t-\t%d\n", strings.Repeat("\t", p.groupN-1), none, t.KeptNoIdentity)
	}
	_ = tw.Flush()
}

// printer writes a report, keeping the first write error.
type printer struct {
	w   io.Writer
	err error
}

func (p *printer) printf(format string, a ...any) {
	if p.err == nil {
		_, p.err = fmt.Fprintf(p.w, format, a...)
	}
}

// quarantineManifest records one quarantine-copies -apply: what was planned, and the exact
// moves made.
type quarantineManifest struct {
	Format      string     `json:"format"`
	State       string     `json:"state"`
	Error       string     `json:"error,omitempty"`
	Created     time.Time  `json:"created"`
	Updated     time.Time  `json:"updated"`
	DatabaseDir string     `json:"database_dir"`
	Archive     string     `json:"archive"`
	ArchiveDir  string     `json:"archive_dir"`
	Identity    []string   `json:"identity"`
	Totals      planTotals `json:"totals"`
	// Segments are the segments to move (state planned) or moved; To is each one's path under
	// quarantine/.
	Segments         []manifestSegment `json:"segments"`
	DroppedSnapshots []string          `json:"dropped_snapshots,omitempty"`
	// Dictionaries are the compression dictionaries the quarantined segments are written
	// under (dicts/<id>.zst); a restore needs each of them back in dicts/.
	Dictionaries []uint32 `json:"dictionaries,omitempty"`
	// Restored lists the moves -restore -apply made, dictionaries brought back from
	// dicts/attic/ included.
	Restored []manifestMove `json:"restored,omitempty"`
}

// manifestMove is one file moved, with exact paths.
type manifestMove struct {
	From string `json:"from"`
	To   string `json:"to"`
}

func manifestMoves(moves []collections.QuarantineMove) []manifestMove {
	out := make([]manifestMove, len(moves))
	for i, mv := range moves {
		out[i] = manifestMove{From: mv.From, To: mv.To}
	}
	return out
}

type manifestSegment struct {
	From    string         `json:"from"`
	To      string         `json:"to"`
	FileNum uint64         `json:"file_num"`
	Records int            `json:"records"`
	MinSeq  uint64         `json:"min_seq"`
	MaxSeq  uint64         `json:"max_seq"`
	Moves   []manifestMove `json:"moves"`
}

// setSegments records rep's segments, with what the scan found in each.
func (m *quarantineManifest) setSegments(p *copyPlanner, rep *collections.QuarantineReport) {
	// The report's paths have the directory's symlinks resolved; match on shard and file name.
	byName := map[string]*planSeg{}
	key := func(path string) string { return filepath.Join(filepath.Base(filepath.Dir(path)), filepath.Base(path)) }
	for _, ps := range p.segs {
		byName[key(ps.info.Path)] = ps
	}
	m.Segments = m.Segments[:0]
	for _, s := range rep.Segments {
		ms := manifestSegment{From: s.From, To: s.To, Moves: manifestMoves(s.Moves)}
		if ps, ok := byName[key(s.From)]; ok {
			ms.FileNum, ms.Records, ms.MinSeq, ms.MaxSeq = ps.info.FileNum, ps.info.Records, ps.info.MinSeq, ps.info.MaxSeq
		}
		m.Segments = append(m.Segments, ms)
	}
	m.DroppedSnapshots = rep.DroppedSnapshots
}

// create writes the manifest as a new file in adir/quarantine/ and syncs it and the directories
// it was created in, returning its path.
func (m *quarantineManifest) create(adir string) (string, error) {
	qdir := filepath.Join(adir, quarantineSubdir)
	if err := os.MkdirAll(qdir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(qdir, "copies-"+m.Created.Format("20060102T150405.000000000Z")+".json")
	if err := writeSynced(path, m, os.O_CREATE|os.O_EXCL|os.O_WRONLY); err != nil {
		return "", err
	}
	if err := syncDirPath(qdir); err != nil {
		return "", err
	}
	return path, syncDirPath(adir)
}

// save replaces the manifest at path: a synced temporary file renamed over it.
func (m *quarantineManifest) save(path string) error {
	tmp := path + ".tmp"
	if err := os.Remove(tmp); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := writeSynced(tmp, m, os.O_CREATE|os.O_EXCL|os.O_WRONLY); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDirPath(filepath.Dir(path))
}

func writeSynced(path string, m *quarantineManifest, flag int) error {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, flag, 0o640)
	if err != nil {
		return err
	}
	_, werr := f.Write(append(b, '\n'))
	serr := f.Sync()
	cerr := f.Close()
	return errors.Join(werr, serr, cerr)
}

func syncDirPath(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	serr := d.Sync()
	return errors.Join(serr, d.Close())
}

func readManifest(path string) (*quarantineManifest, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m quarantineManifest
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if m.Format != manifestFormat {
		return nil, fmt.Errorf("%s is not a %s manifest (format %q)", path, quarantineCopiesCmd, m.Format)
	}
	return &m, nil
}
