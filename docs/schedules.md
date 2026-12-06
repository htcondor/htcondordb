# Scheduled roll-ups

A schedule is an `INSERT … SELECT` that the daemon reruns on an interval. It
keeps a summary table current without a cron job, a credential on another host,
or a client staying connected.

```sql
CREATE SCHEDULE <name> EVERY '<interval>' AS INSERT INTO <table> SELECT …;
DROP SCHEDULE <name>;
ADOPT SCHEDULES;
```

In the shell, `.schedules` lists every schedule and its status.

## A daily per-project roll-up

The summary table declares the key a rerun replaces rows by:

```sql
CREATE TABLE project_daily PRIMARY KEY (Day, ProjectName);
```

The schedule recomputes the last two days of history every hour:

```sql
CREATE SCHEDULE project_daily_rollup EVERY '1h' AS
  INSERT INTO project_daily
  SELECT time_bucket(EnteredHistoryTime, '1d') AS Day, ProjectName,
         COUNT(*) AS Jobs,
         COUNT(*) FILTER (WHERE ExitCode == 0) AS Succeeded,
         SUM(RemoteWallClockTime) AS WallSec,
         SUM(RemoteWallClockTime * RequestCpus) AS CoreSec
  FROM history
  WHERE EnteredHistoryTime >= time() - 2*86400
  GROUP BY Day, ProjectName;
```

`time()` is evaluated when each run starts, so the statement describes its own
trailing window. Each run rewrites the rows for yesterday and today; older days
keep the values their last run wrote.

The summary is an ordinary table. Ratios are computed when reading, from the
stored sums:

```sql
-- per project over the last 30 days
SELECT ProjectName,
       SUM(CoreSec) / 3600 AS CoreHours,
       SUM(WallSec) / SUM(Jobs) AS AvgWallSec,
       100.0 * SUM(Succeeded) / SUM(Jobs) AS SuccessPct
FROM project_daily
WHERE Day >= time() - 30*86400
GROUP BY ProjectName
ORDER BY CoreHours DESC;
```

Store sums and counts, not ratios. A ratio of ratios is not the ratio over the
whole period, and an `INSERT … SELECT` refuses an expression over aggregates
anyway. ClassAd divides integers as integers: write `100.0 * …` or `real(…)`
where a fraction is wanted.

## What may be scheduled

- **Only `INSERT … SELECT`.** Anything else is refused at `CREATE`, naming the
  statement given. The `SELECT` takes every rule of an
  [`INSERT … SELECT`](repl.md): a `GROUP BY` or an aggregate, an alias on every
  aggregate, no `ORDER BY`/`LIMIT`/`HAVING`/`DISTINCT`. A scheduled statement
  also may not contain a subquery or a `JOIN`.
- **The target** must exist, be a mutable table (not an archive or a view),
  declare a `PRIMARY KEY` whose columns the `SELECT` produces, and not be
  maintained by a writer inside the daemon (a schedd-sync table, a replica).
- **One schedule per target table.** A rerun replaces whole rows, so two
  schedules writing one table would erase each other's columns. A second
  schedule naming the same target is refused.
- **The interval** is a count with `s`, `m`, `h`, `d` or `w` (`'15m'`, `'1d'`),
  from one minute to 366 days. An upper-case `M` is refused: it could mean
  minutes or months.

`CREATE` checks all of this against the catalog, so a schedule that is accepted
starts out runnable. A table dropped or a key changed later shows up as a
failing run.

To change a schedule, `DROP` it and `CREATE` it again. A run in progress when
the schedule is dropped still finishes on the server and its rows land; rows
already written stay. A `CREATE` on the same table is refused until that run
has finished (see below).

## When it runs

- A new schedule runs within a few seconds of `CREATE`, then once per interval,
  measured from the start of its last run.
- **Missed intervals collapse to one run.** A daemon that was down for three
  intervals runs the schedule once when it comes back. Because the statement
  converges, that one run brings the table to the same state the missed runs
  would have.
- **Runs of one schedule never overlap.** An interval that comes due while the
  previous run is still going is skipped and counted in `Skips`; the next
  attempt is one interval later.
- **A failed run is retried sooner**: one minute after the failure, then after
  a delay that doubles with each consecutive failure, never longer than the
  interval. A success puts the schedule back on its interval.
- **A clean shutdown is not a failure.** A run reading a mutable table or a
  view is stopped and retried as soon as the daemon starts again. A run reading
  an archive that has already reached the server finishes first, because the
  server cannot stop it; the daemon waits for it.
- **A run the daemon did not live through is a failure.** If the daemon dies
  (or leadership moves) during a run, the next load counts a failure, says so in
  `LastError`, and retries at once. If that retry dies too, retries back off
  like failed runs, so a run that takes the daemon down does not do so at every
  restart. `ConsecutiveCrashes` counts them; any finished run resets it.
- A `LastStart` in the future, written by a clock that was running fast, delays
  the next run by at most one interval.
- **A run that has started finishes.** Once its request reaches the server, a
  server-side `INSERT … SELECT` runs to the end and writes, whatever happens to
  the schedule. After `DROP SCHEDULE`, or the node stepping down, the run's
  outcome is not recorded, but its rows still land, and until the server has
  finished no run starts on that table and `CREATE SCHEDULE` naming it is
  refused.
- **A run's write is not atomic for readers.** The rows of one run become
  visible as they are written, so a reader during a run can see some groups
  with this run's values and others with the last run's.
- **Only where writes are accepted and replicate:** always on a standalone
  daemon, and on the leader in `leader-follower` mode. A follower runs nothing
  and refuses `CREATE`/`DROP`; a follower promoted to leader picks the
  schedules up from the replicated `schedules` table. `consistent` mode does
  not support schedules (see below).

A run executes the stored statement inside the daemon, through the same
server-side `INSERT … SELECT` a client's statement takes, over a session at
WRITE level: no private attributes and no administrative requests. It does not
depend on the credential of whoever created the schedule.

Before every run, and when the daemon loads the table, the stored row is
checked again: it must still be an `INSERT … SELECT` that passes the `CREATE`
checks, with an interval in range, writing the target its row names. A row that
fails is never run. It is listed with an `Unusable` reason, keeps its name and
target, and `DROP SCHEDULE` removes it. A target that has since been dropped,
lost its key, or come under a writer in the daemon fails that run without
executing it.

## Status: the `schedules` table

Each schedule is one row of `schedules`, holding its definition and its status.
It is readable like any other table, so `.schedules` and `SELECT … FROM
schedules` need only READ. No session can write it, at any level: it changes
only through `CREATE`/`DROP SCHEDULE` and the scheduler.

The scheduler records that it created the `schedules` table in
`schedule_meta`, a table the daemon owns from start-up so that no session can
write it; it replicates to followers with the rest. The record carries a random
token, and the daemon also keeps that token outside the catalog, in
`schedule_meta.trust` in the database directory. A record is trusted only when
the two match. A `schedule_meta` table a client created before the daemon owned
the name is therefore not taken as the scheduler's, whatever it holds. The
daemon writes its copy of the token when the scheduler writes the record, when a
follower receives the record from its leader (a follower re-reads
`schedule_meta` from the leader each time it connects, replacing its copy in
place), when `HTCONDORDB_RESTORE_FILE` restores a snapshot that holds a
`schedule_meta` record at start-up (restoring the daemon's own snapshot also
heals a lost trust file), and on `ADOPT SCHEDULES`. During a restore the
existing record is kept in `schedule_meta.restore-held`, next to the trust
file; if the daemon stops before the restore finishes, the next start puts it
back.

When the existing `schedules` table holds rows and is not the scheduler's, none
of its rows run, `CREATE` and `DROP SCHEDULE` say why, and
`htcondordb_schedule_not_adopted{reason}` is 1 for the reason:

- **`foreign`**: `schedule_meta` has no record of it. The daemon leaves the
  table to its users, and `ADOPT SCHEDULES` refuses it: any session could have
  written its rows. Once it is dropped or emptied, the next `CREATE` takes the
  name and carries on, with no restart.
- **`no_token`**: the record has no token (written by v0.33 or v0.34; see
  [below](#upgrading-from-v033-or-v034)).
- **`trust_file`**: `schedule_meta.trust` is missing, unreadable or does not hold
  a token. The reason names the file.
- **`mismatch`**: the record's token is not the one in `schedule_meta.trust`.

In the last three cases the daemon keeps the table claimed, so no session can
change its rows. Read them (`SELECT * FROM schedules`). `DROP SCHEDULE <name>`
removes a row (every row of that name) without adopting the table, so a row you
do not want never runs.
`ADOPT SCHEDULES` takes the table as it stands, definitions and status, with no
restart; nothing runs at that moment, and each adopted schedule's next run is
one interval later. Both require ADMINISTRATOR, like `CREATE SCHEDULE`, and
each row is still checked before it runs.

If another writer in the daemon holds the name, schedules stay off until the
daemon restarts. None of these stops the daemon.

| Attribute | Meaning |
|-----------|---------|
| `Name`, `EveryText`, `Every` | The schedule's name and interval (`Every` in seconds). |
| `Statement`, `Target`, `Source` | The `INSERT … SELECT` as written, the table it writes, and the table it reads. |
| `Dialect` | How the `WHERE` clause is read (`classad` or `ansi`): the dialect of the session that created it. |
| `CreatedBy`, `CreatedAt` | The authenticated identity that created it, and when. |
| `LastStart` | When the latest run began. |
| `RunInProgress` | True from a run's start until its outcome is stored. |
| `ConsecutiveCrashes` | Runs in a row the daemon stopped during. Absent when zero. |
| `LastFinish` | When the latest finished run ended, successful or not. |
| `LastSuccess` | When the latest successful run ended. |
| `LastRows` | How many rows the latest successful run wrote. |
| `LastDurationSeconds` | How long the latest finished run took. |
| `LastError` | The latest finished run's error. Absent once a run succeeds. |
| `Runs`, `Failures`, `Skips` | Runs started, runs that failed or did not finish, and intervals skipped because a run was still going. Totals since the schedule was created. |
| `CoveredThrough` | The start of the latest successful run (see below). |
| `Unusable` | Why the stored row will not be run. Absent on a usable schedule. |
| `RetentionWarning` | The latest run's retention check (see [Archive retention](#archive-retention)): why its window cannot be shown to stay within the source's retention, or why it reaches past it. Absent when the window is safe. |
| `RetentionExceeded` | True when the latest run was refused because its window reaches past the source's age retention. Absent otherwise. |
| `ScheduleFormat` | The row format version. |

Times are Unix seconds and are absent until the event first happens.

### `CoveredThrough`

`CoveredThrough` is the instant the latest successful run started. Every source
row committed to htcondordb before that instant was visible to that run. For an
archive that includes rows appended but not yet flushed to disk, which is how
schedd sync appends history: an appended row is readable at once, whichever way
the archive answers the aggregate (an index, the columnar accelerator, or a
scan).

What a reader may conclude, for a summary row whose bucket ends before
`CoveredThrough` and which the run's `WHERE` still reached:

- the row reflects every source row in that bucket that htcondordb held at
  `CoveredThrough`;
- a key that has **no row** had no source rows at `CoveredThrough`. That is
  "no jobs", as opposed to "the roll-up did not run", which shows as an old
  `CoveredThrough`.

What it does not say:

- **Nothing about what htcondordb had not yet received.** For a schedd-sync
  mirror, a job that finished at the schedd but had not yet reached `history` is
  not covered. The mirror's own lag is reported by the `syncstatus` table and
  the sync metrics; add the two.
- **Nothing about buckets the window no longer reaches.** A row for a day older
  than the window keeps what its last covering run wrote, so a source row that
  arrives later than the window is never counted.
- **Rows are never removed.** If a group disappears from the source (rows
  deleted, or rotated out of an archive), its old summary row stays.

### Archive retention

A window that reaches past the source archive's age retention is a hazard: once
rotation has dropped part of an old bucket, a rerun recomputes that bucket from
what is left and replaces the complete row with a partial one.

`CREATE` checks for this where it can be derived, on an archive source and on
a continuous-aggregate view's sealed history. Every top-level `Attr >= <bound>`
(or `>`) in the `WHERE` clause whose bound is arithmetic over numbers and
`time()`/`CurrentTime` is a lower bound; the tightest one on the attribute the
age retention is measured against is the window. When that window reaches
further back than the age retention keeps, the schedule is refused. The
schedule is accepted with a warning when the window cannot be shown safe: no
such bound, bounds only on other attributes, or any retention that is not by
age (a size or segment cap, or a GC floor), which can drop rows inside any
window.

The check runs again before every run, against the archive's retention at that
moment. If retention has been shortened so that the window now reaches past it,
the run is refused: `LastError` says why, `RetentionExceeded` is set and
`htcondordb_schedule_retention_exceeded` is 1. Fix the window (drop and create
the schedule again) or the retention; the next run that passes clears them. A
window that can no longer be shown safe still runs, with the reason in
`RetentionWarning`.

Keep the window shorter than the archive's retention, with room for how late
rows can arrive.

## Metrics

On the daemon's `/metrics` endpoint, one series per schedule, labelled
`schedule` and `target`:

| Metric | Meaning |
|--------|---------|
| `htcondordb_schedule_active` | 1 if this node runs schedules, else 0 (unlabelled). |
| `htcondordb_schedule_running` | 1 while a run is in progress. |
| `htcondordb_schedule_runs_total` | Runs started. |
| `htcondordb_schedule_failures_total` | Runs that failed. |
| `htcondordb_schedule_skips_total` | Intervals skipped because a run was still going. |
| `htcondordb_schedule_last_duration_seconds` | Duration of the latest finished run. |
| `htcondordb_schedule_covered_through_timestamp_seconds` | `CoveredThrough`; 0 if no run has succeeded. |
| `htcondordb_schedule_lag_seconds` | Now minus `CoveredThrough`, or minus the creation time if no run has succeeded. |
| `htcondordb_schedule_retention_exceeded` | 1 if the latest run was refused because its window reaches past the source's retention. |
| `htcondordb_schedule_not_adopted` | 1 for the reason the existing `schedules` table is not run at all (`foreign`, `no_token`, `trust_file`, `mismatch`; see [Status](#status-the-schedules-table)), 0 for the others. |
| `htcondordb_schedule_unusable` | Stored schedules that will not run (`Unusable` set), labelled `reason`: `name`, `interval`, `dialect`, `statement` or `mismatch` (the statement's tables are not the ones the row names). Unlabelled by schedule; every reason is reported, 0 when none. |

Alert on `htcondordb_schedule_lag_seconds` exceeding a few intervals. It
catches a schedule that keeps failing, keeps being skipped, or stopped running.
Only the node that runs schedules exports the per-schedule series.

## Authorization

`CREATE SCHEDULE`, `DROP SCHEDULE` and `ADOPT SCHEDULES` travel over the `DBScheduleControl`
command, which requires ADMINISTRATOR. DAEMON alone is not enough. Reading the
`schedules` table follows the ordinary read policy.

### Upgrading from v0.33 or v0.34

Those releases wrote `schedule_meta` without a token, and a record a client
wrote before the daemon owned the name looks the same. After the upgrade, a
`schedules` table that holds rows does not run until an administrator adopts
it: `not_adopted{reason="no_token"}` is 1, and the table stays claimed. Check
the rows, then run `ADOPT SCHEDULES` once on the leader (or standalone daemon):

```sql
SELECT Name, EveryText, Target, Statement, CreatedBy FROM schedules;
DROP SCHEDULE unwanted_rollup;   -- optional: rows you do not want
ADOPT SCHEDULES;
```

Followers receive the new record from the leader. Restoring a snapshot with
`HTCONDORDB_RESTORE_FILE` adopts the snapshot's schedules without this step.

## HA notes

In `leader-follower` mode the `schedules` table and the roll-up's writes
replicate to followers like any other table, and so do the targets' `PRIMARY
KEY` declarations. A promoted follower runs the schedules as the leader did.

`consistent` mode does not support schedules: `CREATE SCHEDULE` is refused, and
nothing runs. A server-side `INSERT … SELECT` and the `schedules` table are
written to the local store rather than proposed through raft, so the other
nodes would have neither the definitions nor the summary rows. Use `standalone`
or `leader-follower` for schedules.
