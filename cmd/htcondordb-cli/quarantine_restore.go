package main

// Moving a quarantine-copies manifest's segments back, from wherever a quarantine or an earlier
// restore stopped.

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
)

// shardSnapshotName is the directory snapshot a collections shard keeps beside its segments. It
// describes the segment set it was written over, and Open rebuilds it when it is absent.
const shardSnapshotName = "dir.snap"

// runRestoreQuarantined moves the segments a manifest lists back into the archive under the
// daemon's lock. Dry run unless qa.apply.
func runRestoreQuarantined(out io.Writer, dbDir string, qa quarantineArgs) error {
	abs, err := filepath.Abs(dbDir)
	if err != nil {
		return err
	}
	release, err := lockDatabase(abs)
	if err != nil {
		return err
	}
	defer release()

	m, err := readManifest(qa.restore)
	if err != nil {
		return err
	}
	if qa.table != "" && qa.table != m.Archive {
		return fmt.Errorf("the manifest is for archive %s, not %s", m.Archive, qa.table)
	}
	switch m.State {
	case manifestPlanned, manifestQuarantined, manifestFailed, manifestRestoring:
	case manifestRestored:
		return fmt.Errorf("the manifest's segments were restored at %s", m.Updated.Format(time.RFC3339))
	default:
		return fmt.Errorf("the manifest is in an unknown state %q", m.State)
	}
	adir, err := db.ArchiveDir(db.CatalogConfig{Dir: abs}, m.Archive)
	if err != nil {
		return err
	}
	resolved, err := filepath.EvalSymlinks(adir)
	if err != nil {
		return err
	}
	if resolved != m.ArchiveDir {
		return fmt.Errorf("the manifest is for %s; this database's archive %s is %s", m.ArchiveDir, m.Archive, resolved)
	}
	return restoreFromManifest(&printer{w: out}, resolved, m, qa.restore, qa.apply)
}

// restorePlan is where each of a manifest's files is.
type restorePlan struct {
	segments []string       // segment files to hand RestoreQuarantined (their To paths)
	sidecars []manifestMove // sidecars still in quarantine/ whose segment is back
	retired  []string       // dictionaries the segments need that dicts/ no longer holds
	inPlace  []string       // files already back where they came from
	shards   []string       // the shard directories the manifest touches
}

func exists(path string) (bool, error) {
	_, err := os.Lstat(path)
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, err
}

// planRestore finds where each file the manifest moved is now. A file in quarantine/ and not at
// its origin goes back; one at its origin and not in quarantine/ is already back; one in both
// places or in neither is refused. Every refusal is collected before anything moves.
func planRestore(adir string, m *quarantineManifest) (*restorePlan, error) {
	rp := &restorePlan{}
	var refused []string
	shards := map[string]bool{}
	for _, s := range m.Segments {
		moves := s.Moves
		if len(moves) == 0 {
			moves = []manifestMove{{From: s.From, To: s.To}}
		}
		if moves[0].From != s.From || moves[0].To != s.To {
			return nil, fmt.Errorf("manifest: %s's first move is not the segment file", s.From)
		}
		shards[filepath.Dir(s.From)] = true
		segBack := false
		for i, mv := range moves {
			atFrom, err := exists(mv.From)
			if err != nil {
				return nil, err
			}
			atTo, err := exists(mv.To)
			if err != nil {
				return nil, err
			}
			switch {
			case atTo && !atFrom:
				switch {
				case i == 0:
					rp.segments = append(rp.segments, mv.To)
				case segBack:
					rp.sidecars = append(rp.sidecars, mv)
				}
				// Otherwise the segment goes back through RestoreQuarantined, which moves the
				// sidecars it finds in quarantine/ with it.
			case atFrom && !atTo:
				rp.inPlace = append(rp.inPlace, mv.From)
				if i == 0 {
					segBack = true
				}
			case atFrom && atTo:
				refused = append(refused, fmt.Sprintf("%s is both in quarantine/ (%s) and back in place", mv.From, mv.To))
			default:
				refused = append(refused, fmt.Sprintf("%s is neither in quarantine/ (%s) nor in place", mv.From, mv.To))
			}
		}
	}
	for d := range shards {
		rp.shards = append(rp.shards, d)
	}
	slices.Sort(rp.shards)
	for _, id := range m.Dictionaries {
		name := fmt.Sprintf("%d.zst", id)
		live, err := exists(filepath.Join(adir, "dicts", name))
		if err != nil {
			return nil, err
		}
		if live {
			continue
		}
		where := "dicts/attic/" + name
		if ok, err := exists(filepath.Join(adir, "dicts", "attic", name)); err != nil {
			return nil, err
		} else if !ok {
			where = "nowhere"
		}
		rp.retired = append(rp.retired, fmt.Sprintf("dicts/%s is missing; it is in %s", name, where))
	}
	if len(refused) > 0 {
		return nil, fmt.Errorf("refusing to restore; nothing was moved:\n  %s", strings.Join(refused, "\n  "))
	}
	return rp, nil
}

// restoreFromManifest moves back everything m lists that is still in quarantine/.
// RestoreQuarantined brings back from dicts/attic/ a dictionary the store set aside while the
// segments were away. It can be run again after any interruption. With apply false it reports and moves nothing. The lock
// must be held.
func restoreFromManifest(pr *printer, adir string, m *quarantineManifest, mpath string, apply bool) error {
	rp, err := planRestore(adir, m)
	if err != nil {
		return err
	}
	pr.printf("restore %s: %d segment(s) to move back, %d file(s) already in place\n",
		adir, len(rp.segments), len(rp.inPlace))
	verb := "move"
	if !apply {
		verb = "would move"
	}
	for _, r := range rp.retired {
		pr.printf("  %s\n", r)
	}
	for _, sc := range rp.sidecars {
		pr.printf("  %s %s -> %s\n", verb, sc.To, sc.From)
	}
	if !apply {
		if len(rp.segments) > 0 {
			rep, rerr := collections.RestoreQuarantined(adir, rp.segments, collections.QuarantineOptions{DryRun: true})
			if rep != nil {
				pr.printf("%s", rep.String())
			}
			if rerr != nil {
				return rerr
			}
		}
		pr.printf("dry run: nothing was moved; pass -apply to move these back\n")
		return nil
	}

	m.State, m.Error, m.Updated = manifestRestoring, "", time.Now().UTC()
	if err := m.save(mpath); err != nil {
		return fmt.Errorf("updating the manifest before restoring (nothing was moved): %w", err)
	}
	rerr := applyRestore(pr, adir, m, rp)
	if rerr == nil {
		m.State = manifestRestored
	} else {
		m.Error = "restore: " + rerr.Error()
	}
	m.Updated = time.Now().UTC()
	serr := m.save(mpath)
	if rerr != nil {
		return errors.Join(fmt.Errorf("restore stopped: %w; run the restore again to finish it", rerr), serr)
	}
	if serr != nil {
		return fmt.Errorf("everything moved back, but updating the manifest failed: %w", serr)
	}
	pr.printf("manifest: %s (%s)\n", mpath, m.State)
	return nil
}

// applyRestore makes rp's moves, recording each in m.Restored: the segments (and any
// dictionary RestoreQuarantined brings back from dicts/attic/), then the sidecars of segments
// already back. A directory snapshot of each shard the manifest
// touches is dropped, since an interrupted move may have left one describing another segment
// set; Open rebuilds it.
func applyRestore(pr *printer, adir string, m *quarantineManifest, rp *restorePlan) error {
	if len(rp.segments) > 0 {
		rep, err := collections.RestoreQuarantined(adir, rp.segments, collections.QuarantineOptions{})
		if rep != nil {
			pr.printf("%s", rep.String())
			m.Restored = append(m.Restored, manifestMoves(rep.Dictionaries)...)
			for _, s := range rep.Segments {
				m.Restored = append(m.Restored, manifestMoves(s.Moves)...)
			}
		}
		if err != nil {
			return err
		}
	}
	for _, sc := range rp.sidecars {
		if err := renameSynced(sc.To, sc.From); err != nil {
			return err
		}
		pr.printf("  moved %s -> %s\n", sc.To, sc.From)
		m.Restored = append(m.Restored, manifestMove{From: sc.To, To: sc.From})
	}
	for _, shard := range rp.shards {
		snap := filepath.Join(shard, shardSnapshotName)
		err := os.Remove(snap)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		if err := syncDirPath(shard); err != nil {
			return err
		}
		pr.printf("  dropped %s (rebuilt on the next open)\n", snap)
	}
	return nil
}

// renameSynced renames from to to, refusing to replace anything, and syncs both directories.
func renameSynced(from, to string) error {
	if ok, err := exists(to); err != nil {
		return err
	} else if ok {
		return fmt.Errorf("%s already exists; not moving %s over it", to, from)
	}
	if err := os.Rename(from, to); err != nil {
		return err
	}
	if err := syncDirPath(filepath.Dir(to)); err != nil {
		return err
	}
	return syncDirPath(filepath.Dir(from))
}
