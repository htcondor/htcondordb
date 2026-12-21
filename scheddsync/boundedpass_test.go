package scheddsync

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/PelicanPlatform/classad/db"
)

// txnLog is a log of n single-job submissions, each its own explicit transaction of several
// operations, so a pass bounded at one byte must still read each transaction whole.
func txnLog(n int) string {
	var b strings.Builder
	b.WriteString("107 1 CreationTimestamp 1700000000\n")
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, "105\n101 %d.0 Job Machine\n103 %d.0 ClusterId %d\n103 %d.0 ProcId 0\n103 %d.0 JobStatus 1\n106\n",
			i, i, i, i, i)
	}
	return b.String()
}

// boundaries are the offsets a bounded pass may stop at in a txnLog: after the sequence header
// and after each transaction.
func boundaries(log string) []int64 {
	var out []int64
	off := 0
	for _, line := range strings.SplitAfter(log, "\n") {
		off += len(line)
		if strings.HasPrefix(line, "107 ") || line == "106\n" {
			out = append(out, int64(off))
		}
	}
	return out
}

// A pass stops at its byte bound, at the end of the transaction that crossed it, checkpoints
// there (whatever the save throttle) and publishes; the next poll goes on from there.
func TestJobSyncPassStopsAtByteBound(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	content := txnLog(3)
	header := content[:strings.Index(content, "\n")+1]
	writeFile(t, logPath, header)
	store := &FileStore{Path: filepath.Join(dir, "jobs.pos")}
	target, err := db.Open("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = target.Close() })
	s := NewJobSync(target, JobSyncConfig{Filename: logPath, Store: store, PassMaxBytes: 1,
		PassMaxDuration: -1, SaveInterval: time.Hour})
	ctx := context.Background()
	// With no saved position the first poll rebuilds from the log, which holds only the header.
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	appendFile(t, logPath, content[len(header):])

	bounds := boundaries(content)
	for k, want := range bounds {
		if k == 0 {
			continue
		}
		if err := s.Poll(ctx); err != nil {
			t.Fatal(err)
		}
		if got := s.parser.GetNextOffset(); got != want {
			t.Fatalf("pass %d stopped at %d, want %d", k, got, want)
		}
		if s.explicit {
			t.Fatalf("pass %d stopped inside a transaction", k)
		}
		if got := target.Len(); got != k {
			t.Fatalf("after pass %d the table holds %d jobs, want %d (whole transactions only)", k, got, k)
		}
		blob, ok, err := store.Load()
		if err != nil || !ok {
			t.Fatalf("no saved position after pass %d: %v", k, err)
		}
		pos, err := decodeJobPosition(blob)
		if err != nil {
			t.Fatal(err)
		}
		if pos.Offset != want {
			t.Fatalf("saved position after pass %d = %d, want %d", k, pos.Offset, want)
		}
		st := s.Status()
		if st.Offset != want {
			t.Fatalf("published offset after pass %d = %d, want %d", k, st.Offset, want)
		}
		if k < len(bounds)-1 && (st.CaughtUp || st.LagBytes != int64(len(content))-want) {
			t.Fatalf("after pass %d: CaughtUp=%v LagBytes=%d, want false/%d", k, st.CaughtUp, st.LagBytes,
				int64(len(content))-want)
		}
	}
	if !s.Status().CaughtUp {
		t.Fatal("not caught up after reading the whole log")
	}
}

// The time bound: a pass stops at the first transaction boundary once it has run that long.
func TestJobSyncPassStopsAtTimeBound(t *testing.T) {
	clock := time.Unix(base, 0)
	real := nowFn
	t.Cleanup(func() { nowFn = real })
	nowFn = func() time.Time {
		clock = clock.Add(time.Second) // every reading of the clock is a second later
		return clock
	}
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	content := txnLog(50)
	writeFile(t, logPath, content)
	s := NewJobSync(persistentDB(t), JobSyncConfig{Filename: logPath, PassMaxBytes: -1,
		PassMaxDuration: 5 * time.Second})
	if err := s.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	off := s.parser.GetNextOffset()
	if off == 0 || off >= int64(len(content)) {
		t.Fatalf("pass stopped at %d of %d, want a cut short of the end", off, len(content))
	}
	if !s.passCut {
		t.Fatal("passCut not set")
	}
	for _, b := range boundaries(content) {
		if b == off {
			return
		}
	}
	t.Fatalf("pass stopped at %d, not at a transaction boundary", off)
}

// A resync requested during a long catch-up runs at the next pass boundary rather than after
// the whole backlog.
func TestJobSyncResyncRunsBetweenBoundedPasses(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	content := txnLog(5)
	writeFile(t, logPath, content)
	s := NewJobSync(persistentDB(t), JobSyncConfig{Filename: logPath, PassMaxBytes: 1, PassMaxDuration: -1})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	// Requested while the first pass's commits land, as an operator's .resync would be.
	prev := commitErrorHook
	t.Cleanup(func() { commitErrorHook = prev })
	commitErrorHook = func(err error, _ int) error {
		s.Resync()
		return err
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	commitErrorHook = prev
	if got := s.Status().Reconciles; got != 0 {
		t.Fatalf("%d reconciles during the pass, want 0", got)
	}
	if off := s.parser.GetNextOffset(); off >= int64(len(content)) {
		t.Fatalf("the pass read to the end (%d) before the resync could run", off)
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.Status().Reconciles; got != 1 {
		t.Fatalf("%d reconciles after the next poll, want 1", got)
	}
}

// Run polls again at once after a pass that stopped at its bound, instead of waiting out the
// poll interval with the log unread.
func TestJobSyncRunContinuesAfterACutPass(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	content := txnLog(5)
	writeFile(t, logPath, content)
	target, err := db.Open("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = target.Close() })
	synctest.Test(t, func(t *testing.T) {
		s := NewJobSync(target, JobSyncConfig{Filename: logPath, PassMaxBytes: 1, PassMaxDuration: -1,
			PollInterval: time.Second, DisableNotify: true})
		ctx, cancel := context.WithCancel(context.Background())
		start := time.Now()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = s.Run(ctx)
		}()
		synctest.Wait() // Run is idle: waiting on its timer
		if got := s.Status().Offset; got != int64(len(content)) {
			t.Errorf("idle at offset %d, want %d (the end)", got, len(content))
		}
		if el := time.Since(start); el != 0 {
			t.Errorf("reaching the end took %v of poll-interval waits, want none", el)
		}
		cancel()
		<-done
	})
}
