# Schedd sync mode (`HTCONDORDB_SYNC_SCHEDD`)

A read model of a local `condor_schedd`: htcondordb tails the schedd's on-disk
files and mirrors them into its own tables, so the live queue and the job history
become queryable through the REPL / dbrpc without polling `condor_q`/`condor_history`.
Two independent tailers run, and **both** are active when their source is present
— sync mode covers *both* the live queue and the history archive:

- **Live jobs** — tails `JOB_QUEUE_LOG` (the schedd's transaction log, via the
  `classadlog` reader) and mirrors the active queue into the mutable **`jobs`**
  table, applying each new / modified / deleted job as the log grows and following
  a log rotation.
- **History** — tails the `HISTORY` file and appends each completed job into the
  **`history`** *archive* table (append-only, zone-mapped on `CompletionDate` for
  fast time-range queries). Retention is enforced by the periodic archive rotation
  (`HTCONDORDB_ARCHIVE_ROTATE_INTERVAL`, default hourly).

- **Job resource usage** (optional, `HTCONDORDB_JOB_METRICS`) — samples running jobs'
  resource counters out of the *same* parsed `job_queue.log` stream and appends them to
  the **`job_metrics`** archive: one record per committed transaction that moved a usage
  attribute, with per-interval rates derived at ingest. See
  [Job resource metrics](#job-resource-metrics) below.

At least one of the two sources must be configured; enable either or both. Paths
default to HTCondor's standard `JOB_QUEUE_LOG` / `HISTORY` and can be overridden
with `HTCONDORDB_JOB_QUEUE_LOG` / `HTCONDORDB_HISTORY`.

> **Never runs as root.** The schedd's `job_queue.log` / `history` are owned by the
> condor user; following them as root risks reading through an attacker-planted
> symlink to a privileged file. Sync refuses to start while still root — the daemon
> must have dropped to the condor user first (do not combine `HTCONDORDB_SYNC_SCHEDD`
> with `DROP_PRIVILEGES=false`).

## Quickstart

Mirror a local schedd's queue and history into a queryable database. Run
htcondordb on the **same host as the schedd**, under `condor_master`, so it
inherits the condor config and drops to the condor user.

1. **Install** the RPM from the latest release (see [Install](../README.md#install)).
   It puts the daemon at `/usr/sbin/htcondordb`, the shell `htcondordb-cli` on
   your `PATH`, and its configuration in `/etc/condor/config.d/50-htcondordb.conf`.

2. **Configure.** In `/etc/condor/config.d/50-htcondordb.conf`, uncomment the
   lines that start the daemon and turn on sync (`HTCONDORDB_SYNC_SCHEDD` tails
   `job_queue.log` into `jobs` and `history` into `history`). The
   `HTCONDORDB_*` file paths default to the schedd's own `$(JOB_QUEUE_LOG)` /
   `$(HISTORY)`, so on the schedd host this is the whole minimum:

   ```conf
   DAEMON_LIST     = $(DAEMON_LIST), HTCONDORDB
   DC_DAEMON_LIST  = $(DC_DAEMON_LIST) +HTCONDORDB

   HTCONDORDB_SYNC_SCHEDD = true
   ```

   `DC_DAEMON_LIST` is required for any non-stock daemon: without it the master
   won't treat htcondordb as a DaemonCore daemon (no address file, no
   ready/keepalive), even though `DAEMON_LIST` starts it. The `+` appends to
   the built-in list.

   If the schedd's files aren't at the standard `$(JOB_QUEUE_LOG)` /
   `$(HISTORY)` locations, point the tailers explicitly (they read local files,
   so htcondordb still runs beside the schedd):

   ```conf
   HTCONDORDB_JOB_QUEUE_LOG = /var/lib/condor/spool/job_queue.log
   HTCONDORDB_HISTORY       = /var/lib/condor/spool/history
   ```

3. **Start it.** Restart the master — a `condor_reconfig` is **not** enough,
   because `DC_DAEMON_LIST` is only consulted when daemons start:

   ```sh
   condor_restart -master
   ```

   The daemon publishes its command address to `$(LOG)/.htcondordb_address`.

4. **Query.** The two tables fill as the tailers catch up — the live queue in
   `jobs`, completed jobs in `history`:

   ```sh
   htcondordb-cli -e "SELECT COUNT(*) FROM jobs"
   htcondordb-cli -e "SELECT Owner, COUNT(*) FROM jobs GROUP BY Owner ORDER BY COUNT(*) DESC"
   htcondordb-cli -e "SELECT ClusterId, ProcId, JobStatus FROM jobs WHERE Owner == \"alice\""
   htcondordb-cli -e "SELECT COUNT(*) FROM history WHERE CompletionDate > 1700000000"
   ```

   `htcondordb-cli` with no arguments opens the interactive shell and auto-locates
   the daemon via the address file (see the [REPL reference](repl.md)). Reading
   requires READ authorization; the sync itself writes in-process and needs no
   client credentials.

## The mirror is read-only to clients

While sync is on, the tables it writes (`syncstatus`, `jobs`, `users`, `jobsets`,
`clusters`, `header`, `clusterprivate`, `logmeta`, plus `job_metrics`, `history`
and `epoch_history` when their source is configured) belong to it: every client —
WRITE and DAEMON alike — may query and `WATCH` them, but writes are refused with
`read-only table "<name>"`. Ownership follows the configuration: disable sync, or
drop a source, and `condor_reconfig` makes those tables ordinary again. See
[Authorization](authorization.md#owned-tables).

Repairing the mirror goes through the sync itself (DAEMON-authorized, over
`DBSyncControl`; the REPL routes these on its own):

| Command | Effect |
|---------|--------|
| `.resync jobs` | Rebuild the job_queue.log tables from the current log, non-destructively. |
| `.resync history` / `.resync epoch` | Re-read the history / epoch file from its start, appending only what the archive is missing. |
| `.truncate history` / `.truncate epoch_history` | From-scratch re-sync: wipe the archive and re-read the file from its start, in one step on the tailer (records that rotated out of the file are not recovered). |
| `.truncate job_metrics` | Drop every sample; sampling continues. |
| `.truncate jobs` (or another job_queue.log table) | Refused — use `.resync jobs`. |
| `.rotate <archive>`, `.retention <archive> …` | Apply / change retention now. The configured `*_MAX_BYTES` cap is re-applied on restart or when a reconfigure changes it. |

## Related configuration

| Knob | Default | Meaning |
|------|---------|---------|
| `HTCONDORDB_SYNC_SCHEDD` | `false` | Mirror a local schedd: `job_queue.log`→`jobs` table + `history`→`history` archive. |
| `HTCONDORDB_JOB_QUEUE_LOG` | `$(JOB_QUEUE_LOG)` | Schedd job-queue log to tail (live `jobs`). |
| `HTCONDORDB_HISTORY` | `$(HISTORY)` | Schedd history file to tail (`history` archive). |
| `HTCONDORDB_ARCHIVE_ROTATE_INTERVAL` | `3600` | Archive-table retention sweep interval (seconds; `0` disables). |
| `HTCONDORDB_ARCHIVE_CATEGORICAL_ATTRS` / `HTCONDORDB_ARCHIVE_VALUE_ATTRS` | — | Indexes on `history` and `epoch_history` in addition to the [built-in set](#built-in-indexes). |
| `HTCONDORDB_SCHEMA_REQUIRE_ATTRS` | resource-usage attributes (see [Configuration](configuration.md)) | Attributes the columnar schema must carry on `jobs`, `history` and `epoch_history` regardless of how often they appear. When unset, `history` also requires `CompletionDate` and `epoch_history` also requires `VacateReasonCode`; a configured list replaces the defaults. `none` requires nothing. Re-asserted on every start and `condor_reconfig`; a change is adopted by the next maintenance pass and the sealed segments are rewritten onto it a budgeted number per pass. |
| `HTCONDORDB_ARCHIVE_MAX_BYTES` | — | On-disk size cap applied to both archives; oldest whole segments drop past the cap on the sweep. Accepts `10 GB` / `500MiB` / plain bytes; unset = no limit. |
| `HTCONDORDB_HISTORY_MAX_BYTES` | inherits default | Per-table size cap for `history` (overrides the shared default; `0` uncaps). |
| `HTCONDORDB_EPOCH_HISTORY_MAX_BYTES` | inherits default | Per-table size cap for `epoch_history`. |
| `HTCONDORDB_JOB_METRICS` | `false` | Sample running jobs' resource usage into the `job_metrics` archive. |
| `HTCONDORDB_JOB_METRICS_ATTRS` | — | Additional job attributes to record on every sample (e.g. `ProjectName`, a chirp-published metric). |
| `HTCONDORDB_JOB_METRICS_CATEGORICAL_ATTRS` | — | Categorical indexes on `job_metrics` in addition to the [built-in set](#built-in-indexes) (an unindexed `GROUP BY` is a full scan). Applies to an existing archive: a newly-named one is backfilled in the background. |
| `HTCONDORDB_JOB_METRICS_MIN_INTERVAL` | `0` | Throttles redundant samples per job (bare number = seconds, or `5m`). Never drops a state change or a run endpoint. |
| `HTCONDORDB_JOB_METRICS_SEGMENT_SIZE` | library default | Segment size (create-time only), e.g. `8 MiB`. Measured best as-is; see [Sizing](#sizing). |
| `HTCONDORDB_JOB_METRICS_MAX_BYTES` | inherits default | Per-table size cap for `job_metrics`. |
| `HTCONDORDB_JOB_METRICS_MAX_AGE` | — | Age cap against `SampleTime`, e.g. `30d`. |
| `HTCONDORDB_JOB_METRICS_GROUP_SCHEMAS` | `true` | Group schemas for attributes only some jobs have (GPU, container networking). **Create-time only.** See [Sizing](#sizing). |
| `HTCONDORDB_MIRRORED_SCHEDD_NAME` | the schedd's own `Name` | Which schedd this mirror claims (`MirroredScheddName`). See [Naming the mirrored schedd](#naming-the-mirrored-schedd). |
| `HTCONDORDB_MIRRORED_SCHEDD_ADDRESS_FILE` | `SCHEDD_ADDRESS_FILE` | The mirrored schedd's address file: its address (`MirroredScheddAddress`) and, from HTCondor 25.x, its `Name`. Set it for a schedd other than the host's primary one. |
| `HTCONDORDB_SYNCSTATUS_INTERVAL` | `5` | Whole seconds between `syncstatus` heartbeat rows. A sub-second value (`500ms`) is rejected (logged) and the default used. |
| `HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES` | `64 MiB` | Bytes of `job_queue.log` one read pass applies before it stops at the next transaction boundary. `0` removes the bound. See [Catching up](#catching-up). |
| `HTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS` | `10` | Seconds one read pass of `job_queue.log` runs before it stops at the next transaction boundary. `0` removes the bound. |
| `HTCONDORDB_SCHEDDSYNC_DRAIN_MAX_PERCENT` | `25` | With `HTCONDORDB_JOB_METRICS` on, the largest unread remainder of a compacted log, as a percentage of the new log's size, that is read before the reconcile. See [Compactions and reconciles](#compactions-and-reconciles). |

### Built-in indexes

Every table the sync creates is indexed for the reads the web API, `condor_history`
and the dashboards issue, without waiting for demand-driven auto-indexing:

| Table | Categorical | Value | Zone-mapped |
|-------|-------------|-------|-------------|
| `history` | `Owner` | `ClusterId`, `ProcId`, `JobStatus`, `CompletionDate`, `QDate` | `CompletionDate`, `EnteredHistoryTime` (+ the value indexes) |
| `epoch_history` | `Owner` | `ClusterId`, `ProcId` | `EpochWriteDate`, `EnteredHistoryTime` (+ the value indexes) |
| `job_metrics` | `Owner` | `ClusterId`, `ProcId` | `SampleTime`, `ClusterId` (+ the value indexes) |
| `jobs` | `Owner` | `ClusterId`, `JobStatus`, `EnteredCurrentStatus` | — |

`EnteredHistoryTime` has a zone map but no value index: the sync stamps it at
ingest, so it rises with append order and the zone map already narrows any range
on it to the segments that hold it. On `history` the set costs about 86 bytes of
index per record (on disk and page cache, not heap) against about 12 for
`ClusterId` + `Owner`. The sync overwrites any `EnteredHistoryTime` already on a
record: HTCondor never sets it, and the schedd lets a user set it at submit or
with `condor_qedit`.

The set is applied when a table is created and re-asserted on every start and
`condor_reconfig`, so an existing table gains whatever it lacks; the
`*_CATEGORICAL_ATTRS` / `*_VALUE_ATTRS` knobs add to it rather than replace it.
Reconciliation only adds: an index created by hand, or by the auto-tuner, is
never dropped, and the auto-tuner keeps adding indexes on top. An index the
auto-tuner created that the built-in set names is re-recorded as configured, so
the tuner's memory-budget trimmer can no longer drop it.

An index added to an archive that already has data is backfilled only as far as
the archive's backfill horizon (the newest 1 GiB). Older sealed segments keep the
index they were sealed with and are read in full for the new attribute. When that
leaves segments uncovered, the start-up log says so per attribute
(`archive indexes do not cover every segment`, with `unindexed_segments`), and
`.explain` in the [REPL](repl.md) shows the same count for a given query.

### Bounding disk usage

The archives grow without bound by default. To cap them from the HTCondor config (so a fleet
manages it via configuration management rather than per-database commands), set a byte ceiling:

```conf
# applies to both history and epoch_history
HTCONDORDB_ARCHIVE_MAX_BYTES = 20 GB
# optional per-table override
HTCONDORDB_EPOCH_HISTORY_MAX_BYTES = 5 GB
```

The periodic retention sweep (`HTCONDORDB_ARCHIVE_ROTATE_INTERVAL`) drops the oldest whole
segments once a table exceeds its cap. The caps are applied on every start and `condor_reconfig`,
so a configuration-management change takes effect without recreating the database.

See [Configuration](configuration.md) for the full knob list.

### Restarting

The history and epoch tailers save their position (`history.pos`, `epoch.pos`): a file's device,
inode, a hash of its first 4 KiB, and an offset. On start a tailer resumes from it only if the file
at that inode still has that hash and the offset follows a record's `***` banner line. Otherwise,
or with no position file, it re-reads the rotated files and the current file, skipping records the
archive already holds; nothing is duplicated. If the saved file was deleted by rotation while
htcondordb was down, the jobs it held after the saved offset are lost; this is logged and counted
as a gap (`GapDetected`). Positions saved by releases without the hash are not trusted.

### Catching up

The job tailer reads `job_queue.log` in passes. A pass stops at the first transaction boundary
after it has applied `HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES` or run
`HTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS`. It then saves its position and publishes its status and
metrics, and the next pass starts at once. A `.resync jobs` request and a compaction of the log are
acted on between passes. A reconcile (after a compaction, on `.resync jobs`, or on a start with no
usable position) reads the whole log in one step and is not bounded.

`JobQueueLagBytes` and `htcondordb_sync_lag_bytes` are the size of `job_queue.log` minus the
tailer's offset. When that offset was read in a file the path no longer names (the schedd compacted
the log and the tailer has not reconciled yet), or is past the end of the current file, the lag is
the whole current file and the source is not caught up.

### Naming the mirrored schedd

While schedd sync runs, the collector ad and the `DBSyncStatus` reply carry
`MirroredScheddName` -- the schedd whose files this daemon reads -- and, when the schedd's
address file is readable, `MirroredScheddAddress`. A consumer pairs a mirror with its schedd by
this name instead of guessing from the host. With schedd sync off neither attribute is published.

The address file is `HTCONDORDB_MIRRORED_SCHEDD_ADDRESS_FILE`, else the primary schedd's
`SCHEDD_ADDRESS_FILE`. A second schedd on the host, configured under a local name (`SCHEDD2`, say),
writes its own (`SCHEDD2.SCHEDD_ADDRESS_FILE`): a spoke mirroring it sets
`HTCONDORDB_MIRRORED_SCHEDD_ADDRESS_FILE` to that path. `MirroredScheddAddress` is the file's first
line, which is what the schedd writes there: its *private* network address when it has one, else
its public one -- an address for clients on the schedd's own network, not necessarily the one it
advertises to the collector.

The name, in order of precedence:

1. `HTCONDORDB_MIRRORED_SCHEDD_NAME`, when set.
2. The `Name` the schedd writes into its address file. Since HTCondor 25.x the schedd appends a
   ClassAd after the address, version and platform lines carrying its own `Name` (and `Machine`);
   this is the schedd's own answer, local names and `-name` included. It is re-read with the
   address, so a schedd restarted under another name is followed.
3. Derived from configuration, following the schedd's own rule (`build_valid_daemon_name` /
   `default_daemon_name` in HTCondor): `SCHEDD.SCHEDD_NAME` or `SCHEDD_NAME` verbatim when it
   contains `@`; the full hostname when it names this host; otherwise `name@$(FULL_HOSTNAME)`.
   With no `SCHEDD_NAME` it is `$(FULL_HOSTNAME)` when this daemon runs as root or the condor
   user (as it does under `condor_master`), else `user@$(FULL_HOSTNAME)` (a personal condor). With
   no `FULL_HOSTNAME` no name is advertised. HTCondor resolves a configured name through DNS to
   decide "names this host", and qualifies an unqualified hostname with `DEFAULT_DOMAIN_NAME`;
   htcondordb does neither (it compares with `FULL_HOSTNAME` and `HOSTNAME`), so a DNS alias of
   this host, or a pre-25 schedd relying on `DEFAULT_DOMAIN_NAME`, needs
   `HTCONDORDB_MIRRORED_SCHEDD_NAME`.

The chosen name, the rule that produced it, and whether the address file was found are logged when
sync starts.

### The syncstatus heartbeat

Schedd sync also keeps a one-row mutable table, `syncstatus` (key `status`), rewritten every
`HTCONDORDB_SYNCSTATUS_INTERVAL` seconds. It carries `MirroredScheddName`,
`MirroredScheddAddress` (when the schedd's address file is readable), `HeartbeatSeq` (continues
across restarts), `HeartbeatTime` (this host's clock, informational), `HeartbeatIntervalSeconds`,
and for each source the collector ad's health fields -- `JobQueueCaughtUp`/`LagBytes`,
`HistoryCaughtUp`/`LagBytes`/`GapDetected`, the `Epoch` equivalents, and `<Source>LastSyncTime`
(this host's clock, informational) -- plus `<Source>LagSeconds`, an upper bound on how old the newest state the mirror
is guaranteed to hold is. While the source is caught up (the ad's `CaughtUp` definition) that is
the ad's `<Source>SecondsSinceSync`, taken when the row is written; while it is behind it is the
time since it was last caught up, and keeps growing -- a tailer working through a backlog applies
records on every pass, so time since the last pass would read a mirror gigabytes behind as fresh.
`SpokeLagSeconds` is the largest of them. It is absent while any source's lag is unknown: before
the source is first seen caught up by this process, so a daemon that restarts behind reports no
lag until it catches up -- and while the job_queue.log does not exist (a stopped or removed
schedd, or a wrong path). A history or epoch file that does not exist has nothing to be behind on
and does not hold it back. A missing file is reported as `<Source>FilePresent = false`. A source
whose latest read pass failed carries the error as `<Source>LastError` (also on the collector ad),
until a pass succeeds: a source failing every pass is never caught up, so its lag stays unknown. A
federation hub replicates the row and
computes freshness from it; see [Federation](federation.md).

### Values too deep to store

The store refuses a value nested more than 1000 levels deep (a chain of 1001 `||` terms with no
parentheses is the longest an attribute can hold), because no reader could read it back. The
refusal is permanent, so the sync skips such a value rather than retrying it: on `job_queue.log` it
drops that one attribute and mirrors the rest of the job (the attribute keeps whatever value the row
held before); on the history and epoch files it skips the record. Each skip is logged with the key
and attribute and counted in the collector ad's `<Source>TooDeep` and in
`htcondordb_sync_too_deep_total{kind,source}`. A history-import job skips such a record and moves
its cursor past it, counted in `ImportJob_<name>_SkippedTooDeepTotal` and
`htcondordb_import_job_skipped_too_deep_total{import_job}`.

### Keys the store cannot read

If the store holds a key from `job_queue.log` but cannot read the record behind it, it refuses
every update to that key. The sync rewrites such a key whole, from the key's ad in the log, which
makes it readable again. The rewritten row is the one a fresh load of the log would produce: the
`Key` stamp, and for a proc its cluster ad's attributes.

- **A reconcile** rewrites each key it cannot read once it has replayed the log, and deletes the
  key if the log no longer has it. It holds the ad for each such key in memory until the replay
  ends, so with many of them it can need up to another copy of the queue. A reconcile logs one
  WARN line giving the number of keys found, the number rewritten, and a sample of any it could
  not write.
- **Between reconciles**, the store refuses an update to such a key, and the refusal is logged
  as before. The tailer then reads `job_queue.log` from the start to its position and rewrites
  the key. This read takes as long as reading the whole log. It waits at least a minute after
  the previous one, and at least ten times as long as that read took. Keys refused in the
  meantime are rewritten together by the next read. If the log was compacted in the
  meantime, the reconcile that follows rewrites them instead. The tailer applies nothing else
  while this read runs. A key the store refuses to take whole after two reads is logged once
  and left to the next reconcile. A key missed for another reason, such as a conflict or a
  failed commit, stays queued for the next read.

Rewritten keys are counted in `<Source>Repaired` on the collector ad and in
`htcondordb_sync_repaired_keys_total{kind,source}`. Keys a reconcile found it could not read are
counted in `<Source>ReconcileLookupMiss`. These metrics show the state of the store's delta chains:

- `htcondordb_store_delta_chain_gaps_unclosed_total` counts reads refused because a chain was
  missing a version between its whole record and its newest record. The ad's
  `DeltaUnreadableChainGap` counts updates refused for the same reason. It is zero on a healthy
  store.
- `htcondordb_store_reclaim_kept_for_delta_chains_total` counts the times compaction kept a dead
  segment because a chain still read from it. A healthy store counts some: a delta written
  between the collapse and the reclaim keeps its segment until the next one. A count that
  climbs while the store is quiet means chains are not being collapsed.
- `htcondordb_store_unresolved_collapses{table}` is the number of keys whose delta chain the
  collapse could not merge for a reason a retry will not change. A key leaves the count when it is
  written whole or deleted. It is zero on a healthy store.
- `htcondordb_store_collapse_failures_total{reason,outcome}` counts the times a collapse could not
  finish a key, by the reason the merge failed (`commit-conflict` for a commit that kept losing
  to a concurrent writer). `outcome` is `unresolved` (counted in
  `htcondordb_store_unresolved_collapses`), `retry` (tried again by the next pass) or `dropped`
  (the key has no live version). A key is counted once per pass that tries it.
- `htcondordb_store_corrupt_chain_links_by_kind_total{kind,site}` splits
  `htcondordb_store_corrupt_chain_links_total` by what was wrong with the link
  (`segment-out-of-range`, `segment-reaped`, `offset-outside-segment`) and by the walk that found
  it (`find-current`, `find-visible`, `conflict-check`, `chain-versions`, `resolve`,
  `newest-whole`, `dir-rebuild`, `other`).

A minute after start, and then whenever a table's unresolved count changes (at most every five
minutes), the daemon logs a WARN line `delta-chain collapse could not finish keys` with the table,
the count, and up to ten parked keys:

```
table=jobs unresolved=454 sample="123.0 unresolved reason=delta-no-base parked=2026-12-22T15:04:05Z read=ok via=chain delta=true; ..."
```

`reason` is why the collapse could not merge the key, `parked` is when it was first parked, and
`read`, `via` and `delta` are the result of a point read of the key when the line was written:
`ok` or the reason the read failed, where the current record was found (`chain`, `sealed-index`,
or `-` for none), and whether that record is a delta. The line also carries the nonzero
`collapse_failures` and `corrupt_chain_links` counts. When the count returns to zero, an INFO line
`delta-chain collapse: no keys left parked as unresolved` is logged.

### Values a history-import job cannot send

A history-import job sends each record to a v0.35.0 or later server exactly, as a
wire record. An older server takes records only as old-ClassAd text, which cannot
hold a string containing a newline, a carriage return or `/*`, or a string ending
in a backslash, at the top level or inside a list, a nested ad or an expression.
Any server refuses a top-level attribute name that old-ClassAd text cannot write,
such as one holding a newline. The job skips a record it cannot send exactly
rather than store a changed value, logs it with its key, and counts it in
`ImportJob_<name>_SkippedNotExactTotal` and
`htcondordb_import_job_skipped_not_exact_total{import_job}`. Schedd sync writes in
process and stores these values exactly.

The job keeps each skipped record, exactly, before it moves its cursor past it: in
an archive dropbox at `$(LOG)/history-import-<name>.skipped` (`-skipped-dir`
overrides it), one framed batch of wire records per schedd and cycle. If the record
cannot be kept, the cursor stays and the next cycle meets it again.

To import the kept records into a v0.35.0 or later server:

```
htcondordb-restore-dropbox -dir $(LOG)/history-import-<name>.skipped -table <table>
```

For an epoch-history job add `-skip-dedup`: the restore dedups on `GlobalJobId`,
which every epoch of a job shares. A restore with `-skip-dedup` run twice appends
the records twice. An older server cannot take them: the restore reports them as
`NOT RESTORED` and leaves them in the directory.

## Job resource metrics

`HTCONDORDB_JOB_METRICS = true` turns on a resource-usage time series for running jobs:
memory, CPU, disk, block I/O, network, and GPU, plotted over time without standing up a
metrics stack. It costs **no new polling** — the shadow already pushes these counters into
the job queue, and the live-jobs tailer is already parsing every one of those commits.

```conf
HTCONDORDB_SYNC_SCHEDD    = true
HTCONDORDB_JOB_METRICS    = true
# keep 30 days
HTCONDORDB_JOB_METRICS_MAX_AGE = 30d
# extra grouping dimension
HTCONDORDB_JOB_METRICS_ATTRS   = ProjectName
```

```sql
-- CPU efficiency by project, hourly
SELECT time_bucket(SampleTime, '1h') AS time,
       ProjectName                   AS label_project,
       AVG(CpuUtil / RequestCpus)    AS metric_cpu_efficiency
FROM job_metrics
WHERE SampleTime >= 1700000000
GROUP BY time_bucket(SampleTime, '1h'), ProjectName;

-- Right-sizing: how much of requested memory jobs actually used
SELECT Owner AS label_owner, AVG(MemUtil) AS metric_mem_fraction
FROM job_metrics WHERE RunInstanceID == 0 GROUP BY Owner;
```

### Sizing

Measured on a production-shaped population (20k concurrently running jobs, every job sampled in
the same round, so a segment holds one sample each from thousands of different jobs):

| | bytes/record |
|---|---|
| as appended | ~810 |
| after the archive maintenance pass | **~250** |

At 20k running jobs sampling at the 900s floor that is **~480 MiB/day, ~14 GiB for 30 days**,
before whatever the event-driven triggers add on an eventful pool. Budget with
`HTCONDORDB_JOB_METRICS_MAX_BYTES` / `_MAX_AGE`; the retention sweep drops the oldest whole
segments once either binds.

Three notes that follow from the table:

- **Keep archive maintenance enabled.** The 3x comes from the per-segment columnar build, which
  the maintenance pass does (`HTCONDORDB_ARCHIVE_ROTATE_INTERVAL`, hourly by default). With it
  disabled, samples stay in row form and the table is roughly three times bigger.
- **Do not tune the segment size without measuring.** Bytes per record is not monotone in it —
  8 MiB measured best of 2/8/32/64 MiB, and 2 MiB cost 1.5x the storage for a 4% faster
  recent-range query.
- **Grouping the heterogeneous tail is not free.** Attributes only *some* jobs carry — the GPU
  metrics, a container universe's `NetworkIn`/`NetworkOut` — are below the 90% presence a field
  needs to enter a segment's base schema, so they are captured by *secondary* (group) schemas
  instead. Measured on a pool that is a fifth containers and a seventh GPUs, that cost **+60%
  bytes per record** versus leaving the tail in row form, because it fragments into one small
  group per exact co-occurrence pattern. What it buys is the columnar fast path on those
  attributes, which row form does not give at all, and a pool with neither GPUs nor containers
  pays nothing either way because the attributes are simply absent. Set
  `HTCONDORDB_JOB_METRICS_GROUP_SCHEMAS = false` if you have measured your own mix and do not
  need those panels -- **before you first enable sampling**. Unlike the categorical indexes, this
  one is read only when the archive is created and the storage layer exposes no runtime setter
  for it, so on an existing archive the only way to change it is to drop the table.
- **Watch the baseline share.** If
  `job_metrics_samples_total{outcome="baseline"} / {outcome="appended"}` exceeds ~10%, the
  derived rate columns stop being stored columnar (a column needs to be present on 90% of
  records to enter the segment schema, and a rate is absent on a run's first samples). A pool of
  very short jobs -- sampled only two or three times each before they finish -- is the case that
  trips it, and the cost is both size and the fast path for the columns dashboards aggregate.
  Lowering `SHADOW_QUEUE_UPDATE_INTERVAL` so short jobs get more samples is the lever.

### Computed columns

An attribute you intend to `GROUP BY` should be a stored column, not an expression in the query.
A computed group key is evaluated **client-side**, so every matching row is streamed to the
client; a stored column groups server-side and can carry a categorical index.

```conf
HTCONDORDB_JOB_METRICS_DERIVED = CpuEff, SizeClass
HTCONDORDB_JOB_METRICS_DERIVED_CPUEFF    = CpuUtil / RequestCpus
HTCONDORDB_JOB_METRICS_DERIVED_SIZECLASS = ifThenElse(RequestMemory >= 4096, "large", "small")
```

Each expression is evaluated once per sample, against the finished sample — so it can reference
the derived rates as well as the copied attributes. `AVG(CpuEff)` is then an ordinary query;
`AVG(CpuUtil / RequestCpus)` is not expressible at all, because an aggregate's argument may not
contain an expression and subqueries are unsupported.

Three things worth knowing when writing one:

- **Undefined results are not stored.** The usual reason an expression is undefined is that a rate
  it references was suppressed — at a run boundary, across a clock change, after a counter reset —
  and those are exactly the samples whose numbers should not be trusted.
- **Prefer a total expression to a conditional one.** A column undefined on more than a tenth of
  samples falls out of the segment schema and is stored as rows, losing the columnar fast path it
  was created to get.
- **Keep the cardinality low.** It wants to be a label, not an identifier.

If the value can be computed by HTCondor instead — a submit-file `+Attr`, `SUBMIT_ATTRS`, or a
`condor_chirp` write — naming it in `HTCONDORDB_JOB_METRICS_ATTRS` is cheaper still: the sampler
evaluates an expression-valued job attribute and stores the resulting literal.

### When a sample is taken

One per committed transaction that moved a usage attribute on a job that is **executing**
(running, transferring output, or suspended) — plus the run's terminal commit whatever status
it leaves the job in. HTCondor includes its queue-update attribute whitelist in *every* kind
of shadow update, not just the periodic one, so samples arrive on:

| Trigger (`SampleTrigger`) | When |
|---|---|
| `periodic` | a starter clock advanced (`StatsLifetimeStarter`, or `StatsLastUpdateTimeStarter` where the starter publishes it) — `SHADOW_QUEUE_UPDATE_INTERVAL`, default 900s |
| `status` | job state change: began executing, suspended, transfer start/finish, reconnect |
| `checkpoint` | a checkpoint completed |
| `terminal` | the run ended — completed, evicted, held or removed |
| `update` | a usage attribute moved with no other signal |
| `chirp` | only an admin-configured extra attribute moved |

The periodic timer is therefore a **floor**, not a sampling window: an eventful job gets more
points, exactly where a plot wants them. Lowering `SHADOW_QUEUE_UPDATE_INTERVAL` raises the
floor but multiplies the schedd's job-queue write traffic for *every* whitelisted attribute,
so prefer `HTCONDORDB_JOB_METRICS_MIN_INTERVAL` to bound volume rather than raising cadence to
chase resolution.

The run's final counters reach the queue before the job leaves it, so the **last sample of a run
is its endpoint** — a resource plot needs no `epoch_history` lookup to find where a run finished.
(The endpoint is detected from the job leaving the executing states, not from any one attribute:
the schedd sets `ExitCode` and `JobStatus 4` in *different* transactions.)

### The shipped dashboard

The Grafana plugin bundles **HTCondorDB Job Resource Usage** (`htcondordb-job-metrics`), so the
plots exist without writing any of the queries above: CPU cores used and memory high-water mark
over time by owner, disk I/O rate, the requested-vs-used memory bar chart, a breakdown of what
triggered each sample, and a table of the jobs with the largest peak memory. Import it from the
datasource's dashboard list. The memory panels restrict themselves to `RunInstanceID == 0` for
the reason in the next section.

### Reading the columns correctly

Two properties of HTCondor's counters will mislead a dashboard built without them:

- **`CurrentResidentSetSize` / `CurrentMemUtil` are the exception** — a true memory gauge that
  can go down, recorded whenever the pool publishes the attribute. HTCondor does not publish it
  yet; until it does, these columns are simply absent and the high-water marks below are all
  there is.
- **The other memory numbers are high-water marks, not gauges.** `MemoryUsage`, `ResidentSetSize`
  and `ImageSize` only ratchet up, so a memory series is a staircase, not a working-set trace.
  Worse, the shadow **seeds them from the previous run**, so for `RunInstanceID > 0` they are
  a whole-*job* maximum wearing this run's timestamp — that run's real peak was never written
  anywhere. **Filter to `RunInstanceID == 0` to ask a per-run memory question.**
- **Rates are derived at ingest, not at query time.** `CpuUtil`, `BlockReadRate`,
  `NetworkInRate`, `GpuUtil` and friends are computed from consecutive observations when the
  sample is written, because the SQL surface has no window functions or `LAG`. They are
  **undefined, never zero**, when there is no usable predecessor — a run's first sample, the
  first after a daemon restart, or an interval spanning a run boundary (counters restart).
  `SampleBaseline = true` marks those, and `time_bucket` drops undefined rows, so a series
  shows a gap rather than a false zero.

`SampleInterval` is elapsed time **net of suspension**, so a suspended interval reports the
rate over the time the job was actually running.

`SampleIntervalClock` names the clock it was measured on: `starter`
(`StatsLastUpdateTimeStarter`, when the starter publishes it), else `lifetime` (the
difference of `StatsLifetimeStarter`, the starter's uptime, which every update carries), else
`ingest` (when the tailer read the commits). A default starter publishes no
`StatsLastUpdateTimeStarter` -- it is a verbose-level statistic -- so `lifetime` is the usual
case. An `ingest` interval is only as good as the tailer's timing: commits read within one
second divide minutes of counter growth by one. Rows written before `SampleIntervalClock`
existed have none; their interval was on the ingest clock when `SampleTimeFromIngest` is set.
To count the rate rows whose interval came from the ingest clock and was short enough to be
suspect:

```sql
SELECT Owner, COUNT(*), MAX(CpuUtil) FROM job_metrics
WHERE SampleInterval < 60 && (SampleIntervalClock =?= "ingest" || (SampleIntervalClock =?= undefined && SampleTimeFromIngest =?= true))
GROUP BY Owner ORDER BY COUNT(*) DESC;
```

### Watching it

`htcondordb_job_metrics_samples_total{outcome=...}` counts samples by outcome. Two of the
outcomes are bug signals rather than workload signals and should stay at zero:

- `reset` — a rate was suppressed because its counter went backwards, i.e. HTCondor reset a
  counter in a way the sampler does not model.
- `inherited` — a new run was still carrying the previous run's counters when first observed.

`stalled` counts intervals refused because the starter's uptime did not advance: the same
starter update committed more than once, as a self-checkpointing job's checkpoint commits do.
`clock_mix` counts intervals refused because they would span two clocks; a run's spawn commit,
which carries no starter statistics, makes one per run.

`deduped` counts samples suppressed because their log position had already been flushed — a
restart or a commit-conflict rewind re-reading a region. `baseline` is expected at a low rate (roughly one or two per run); `throttled` is whatever
`HTCONDORDB_JOB_METRICS_MIN_INTERVAL` is dropping; `deduped` should be nonzero only just after
a restart.

`unchanged` counts attribute writes that set a value the row already held, which are not
observations and produce no sample. It is normally far larger than `appended`: the shadow
re-sends its whole update whitelist on every flush, and the schedd logs each one whether or
not the value moved. Read it as a ratio against `appended` — it climbing is the tailer doing
its job, while it collapsing means something upstream started moving values that used to sit
still, and sample volume will have climbed with it.

See [the design sketch](design/job-metrics.md) for why each of these rules exists, with
citations into the HTCondor source.

#### Compactions and reconciles

A reconcile rebuilds the mirror from the whole log and takes no samples. Any commit it applies
that the tailer had not read yet is mirrored but never sampled; if it was a run's terminal
commit, the run has no endpoint in `job_metrics`.

- **A compaction.** Before it compacts, the schedd saves the old log as `job_queue.log.<seq>`
  when `MAX_JOB_QUEUE_LOG_ROTATIONS` is above zero (the default is 1). The tailer reads the
  commits it had not reached from that copy, sampling them, and then reconciles. This also
  applies after a restart when the log was compacted while the daemon was down. When more than
  one compaction happened, the generations in between are read from their saved copies too.
  A copy that is not a hard link to the file the tailer read is used only if it has the same
  sequence number and queue creation timestamp, and the same bytes where the tailer read.
  The reconcile then applies the new log's compacted state (up to its first transaction), and
  the transactions the schedd wrote after compacting are read and sampled as usual, after a
  restart as well as live.
- **A large unread remainder.** The saved copies are read only when their unread bytes total at
  most 1 MiB or at most `HTCONDORDB_SCHEDDSYNC_DRAIN_MAX_PERCENT` percent (default 25) of the new
  log's size. Otherwise the tailer reconciles from the new log without reading them, live and after
  a restart: their commits are applied without samples, counted, and logged at WARN. With `0`,
  only a remainder within 1 MiB is read.
- **An mtime change.** With sampling on, if the log's mtime changes but its size does not, the
  tailer compares the bytes it has read with the file before deciding the log was compacted.
  If they are unchanged, it carries on without a reconcile. With sampling off it reconciles,
  as it always has.

A reconcile that does not finish (an error, or the daemon shutting down) saves no position: the
next poll, or the next start, runs it again -- at once the first time, then after a delay that
doubles from one second to five minutes while it keeps failing. Each one is counted in
`htcondordb_sync_reconcile_failures_total{kind,source}` (`JobQueueReconcileFailures` in the
daemon ad).

A commit the tailer loses to another writer in the daemon (a write-write conflict) is re-applied
from the last saved position: the first at once, then after a delay that doubles from one second
to thirty seconds while commits from that position keep conflicting. If the log was replaced or
compacted since it was read, the first is not re-applied; the next poll reconciles instead. While it waits, the tailer
reads nothing past that position. Once the conflicts from one position have gone on for five
minutes and numbered at least ten, the tailer reconciles. Each conflict is logged at WARN with the
delay and counted in `htcondordb_sync_commit_conflicts_total{kind,source}`
(`JobQueueCommitConflicts` in the daemon ad); each reconcile it starts is counted in
`htcondordb_sync_conflict_reconciles_total{kind,source}` (`JobQueueConflictReconciles`).

When commits cannot be sampled, two counters record it:

- `htcondordb_job_metrics_unsampled_bytes_total` counts the bytes of log applied without
  sampling: unread commits replayed by a reconcile of the same file (an operator resync, or
  commit-conflict escalation), replaced by a compaction with no saved copy to read, or left
  unread because they were over the drain limit.
- `htcondordb_job_metrics_unsampled_unknown_total` counts compactions where the amount is
  unknown: the daemon was down across the compaction, and the schedd kept no saved copy.

Both also appear as `UnsampledBytes` and `UnsampledUnknown` in each source's `Metrics` status,
and each event is logged at WARN.
