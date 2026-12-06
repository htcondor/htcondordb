# Federation hub (`HTCONDORDB_FEDERATE_*`)

A federation hub is an htcondordb that fans the per-AP mirrors of many access points into one
catalog, so one query -- a dashboard aggregate, a `GROUP BY`, a paged job list -- covers every AP.

```
  AP 1:  schedd ── job_queue.log/history ──▶ htcondordb (spoke) ──┐
  AP 2:  schedd ── job_queue.log/history ──▶ htcondordb (spoke) ──┤  dbrpc Watch over CEDAR
   …                                                              ├───────────────────────▶ htcondordb (hub)
  AP N:  schedd ── job_queue.log/history ──▶ htcondordb (spoke) ──┘
```

- A **spoke** is the htcondordb already running [schedd sync](schedd-sync.md) next to its schedd.
  Its local store is the durable buffer: a hub outage or a WAN blip costs a resume, not a re-read
  of the schedd's files.
- The **hub** is a separate htcondordb (its own `HTCONDORDB_DIR`, normally its own local name). It
  runs one replication stream per (spoke, table) and writes the hub's tables in process.

A daemon is a hub *or* runs schedd sync, never both: both write `jobs`, `history` and
`syncstatus`, under different keys. A daemon configured for both refuses to start (and a reconfig
into both is refused, leaving whichever was running alone). A reconfig from one to the other works.

The hub's tables -- each federated table and `federation_sources` -- are
[owned by the hub](authorization.md#tables-owned-by-an-in-process-writer): clients, DAEMON
included, may query and watch them but not write, delete or drop them, so no client can plant a
row under an AP's name or a spoke address for the hub to dial. `.rotate` and `.retention` on the
hub's archives still work (routed through the daemon); `.truncate` is refused -- use
`.retire <schedd>`.

## Spoke side

Nothing to configure beyond schedd sync itself. With schedd sync on, a spoke:

- advertises `MirroredScheddName` (and `MirroredScheddAddress` when the schedd's address file is
  readable) in its collector ad and `DBSyncStatus` reply -- see
  [naming the mirrored schedd](schedd-sync.md#naming-the-mirrored-schedd);
- rewrites a heartbeat row in its `syncstatus` table every `HTCONDORDB_SYNCSTATUS_INTERVAL`
  seconds (default 5) -- see [the syncstatus heartbeat](schedd-sync.md#the-syncstatus-heartbeat).

A spoke has `job_metrics` only with `HTCONDORDB_JOB_METRICS = true` (see
[job metrics](design/job-metrics.md)), and `epoch_history` only when it syncs an epoch history
file. A hub federating either from a spoke without it reports the table missing for that AP; see
[Optional tables](#optional-tables).

The hub must be allowed to read the spoke: grant the hub's identity READ on the spoke
(`ALLOW_READ`). The hub dials an ordinary `DBSession`.

## Configuration

Enable a hub with either or both of:

```conf
# Discover the AP set from the collector (COLLECTOR_HOST).
HTCONDORDB_FEDERATE_SCHEDD_CONSTRAINT = regexp("^ap[0-9]+\\.example\\.org$", Name)

# Or name spokes explicitly. Static spokes skip host validation: the admin asserted them. Use them
# for spokes behind CCB or NAT, and on networks where collector ads cannot be trusted.
HTCONDORDB_FEDERATE_SPOKES = ap1 ap2
HTCONDORDB_FEDERATE_SPOKE_AP1_ADDRESS = <10.0.0.1:9620>
HTCONDORDB_FEDERATE_SPOKE_AP1_SCHEDD  = ap1.example.org
HTCONDORDB_FEDERATE_SPOKE_AP2_ADDRESS = <10.0.0.2:9620>
HTCONDORDB_FEDERATE_SPOKE_AP2_SCHEDD  = ap2.example.org
```

| Knob | Default | Meaning |
|------|---------|---------|
| `HTCONDORDB_FEDERATE_SCHEDD_CONSTRAINT` | unset | ScheddAd constraint defining the AP set. Requires `COLLECTOR_HOST`. |
| `HTCONDORDB_FEDERATE_SPOKES` | unset | Names of static spokes. Each needs `HTCONDORDB_FEDERATE_SPOKE_<NAME>_ADDRESS` (the spoke's command address) and may set `_SCHEDD` (the schedd it mirrors; default `<NAME>`). |
| `HTCONDORDB_FEDERATE_TABLES` | `jobs history syncstatus` | Spoke tables to fan in. `epoch_history` and `job_metrics` are also supported. Without `syncstatus` no source can be measured fresh. |
| `HTCONDORDB_FEDERATE_RETIRE_AFTER` | `7d` | How long a source may go unseen, or stay unmatched after the constraint changed, before its rows are deleted. Seconds, or a suffix (`36h`, `7d`). |
| `HTCONDORDB_FEDERATE_FRESH_SECONDS` | `60` | Staleness at or under this is `fresh`. |
| `HTCONDORDB_FEDERATE_DISCOVER_INTERVAL` | `60` | Seconds between collector discovery passes. |
| `HTCONDORDB_FEDERATE_STATE_INTERVAL` | `5` | Seconds between recomputations of source state (`federation_sources`, the collector ad summary, metrics). |
| `HTCONDORDB_FEDERATE_TOKEN_FILE` | unset | The only IDTOKEN the hub offers its spokes. Unset, it offers the first usable token in `SEC_TOKEN_DIRECTORY`, the same one it advertises to the collector with. Set it when the spokes should see an identity of the hub's own. |

The hub's archives take the same tuning knobs as schedd sync's: `HTCONDORDB_ARCHIVE_MAX_BYTES`,
`HTCONDORDB_HISTORY_MAX_BYTES`, `HTCONDORDB_EPOCH_HISTORY_MAX_BYTES`,
`HTCONDORDB_JOB_METRICS_MAX_BYTES` (each per-table cap defaults to `HTCONDORDB_ARCHIVE_MAX_BYTES`),
`HTCONDORDB_JOB_METRICS_MAX_AGE` (seconds or a suffix such as `30d`, against `SampleTime`; unset or
unparseable is no age cap), `HTCONDORDB_ARCHIVE_SEGMENT_SIZE`, and extra index attributes in
`HTCONDORDB_ARCHIVE_CATEGORICAL_ATTRS` / `HTCONDORDB_ARCHIVE_VALUE_ATTRS`. `job_metrics` is stored
as a spoke stores it, with the spoke's knobs and defaults instead of those three:
`HTCONDORDB_JOB_METRICS_SEGMENT_SIZE` (default: the library's), `HTCONDORDB_JOB_METRICS_CATEGORICAL_ATTRS`
(default `Owner`) and `HTCONDORDB_JOB_METRICS_GROUP_SCHEMAS` (default on); see
[job metrics §3.5](design/job-metrics.md#35-indexes-zone-maps-retention). The segment size and group
schemas apply when the archive is created. The hub's own indexes are added in every case. A hub's history grows
with the sum of every AP's completions, and its job_metrics with every AP's running jobs;
**set a size cap**. A hub needs a persistent database
(`HTCONDORDB_DIR` or `SPOOL`): archives and resume cursors live on disk.

All of it is reapplied on `condor_reconfig`. A configuration change restarts the hub's streams;
each resumes from its cursor. A change to security settings alone (`SEC_*`) does not restart them:
each spoke session reads them when it connects, so it applies from the next reconnect.

## Discovery

Every `HTCONDORDB_FEDERATE_DISCOVER_INTERVAL` the hub queries the collector for the ScheddAds
matching the constraint, for all ScheddAds (to tell "no longer matches" from "gone"), and for
`HTCondorDB` ads carrying `MirroredScheddName`. It pairs them by name:

- **Validation.** A spoke's claim is accepted only if the host of the spoke's *primary* address
  (`MyAddress`'s host:port, not its `alias=` or `addrs=` parameters) is the schedd's host -- the
  part of its `Name` after `@` -- by name, or is an address the hub's resolver returns for that
  name. A spoke on another host claiming an AP is rejected and logged
  (`rejected_spokes_total{reason="host_mismatch"}`); a schedd whose every claimant was rejected is
  reported `untrusted`. Static spokes skip it.

  Trust in a spoke's ad is HTCondor's usual trust in collector ads: whoever may advertise to the
  collector is trusted for what it advertises, as the negotiator trusts schedd ads, and the
  collector's `ALLOW_ADVERTISE_*` / `ALLOW_DAEMON` policy decides who that is. Validation catches
  misconfiguration -- a spoke copied to another host still claiming its old AP. Alias and `addrs`
  parameters are not consulted because the spoke writes them itself, and an address shared with the
  schedd's is not consulted because private addresses repeat across hosts (two APs behind
  different NATs can both be `172.17.0.2`). A spoke reached only through CCB or NAT, or whose
  primary address is not what its AP's name resolves to on the hub, fails validation: pair it
  statically (`HTCONDORDB_FEDERATE_SPOKES`).
- **HA pairs.** Two valid spokes claiming one schedd: the one reporting `Syncing` and caught up
  wins; if both or neither are, the hub declines rather than guess (`reason="ha_tie"`).
- **Validated pairings are sticky.** `untrusted` (every claimant rejected) and a declined HA tie
  apply only to a schedd with no previously validated spoke. A schedd that had one keeps streaming
  from that address -- a rejected claimant or a tie does not stop an established stream; only a new
  *valid* claim moves it. To force a re-pairing, `.retire` the schedd.
- `rejected_spokes_total` counts rejections per discovery pass: one misconfigured spoke adds one
  every `HTCONDORDB_FEDERATE_DISCOVER_INTERVAL`, so read it as a rate, not a count of spokes.
- A failed collector query is not an empty AP set: the constraint's part of the pass is skipped.
  Static spokes are configuration, not collector data: they are federated whether or not the
  collector answers.

## Tables

| Hub table | Kind | From | Identity | Indexes |
|---|---|---|---|---|
| `jobs` | mutable | spoke `jobs` | (schedd, spoke key) | categorical `ScheddName`, `User`; value `JobStatus` |
| `syncstatus` | mutable | spoke `syncstatus` | schedd | -- |
| `history` | archive | spoke `history` | `GlobalJobId` | categorical `ScheddName`, `Owner`, `User`, `GlobalJobId`; value `ClusterId`; zones `CompletionDate`, `EnteredHistoryTime` |
| `epoch_history` | archive | spoke `epoch_history` | `GlobalJobId` + `RunInstanceID` + `EpochAdType` | as history; zones `EpochWriteDate`, `EnteredHistoryTime` |
| `job_metrics` | archive | spoke `job_metrics` | `Key` + `RunInstanceID` + `SampleTime` + `SampleTrigger` + `LogSeq` + `LogOffset` | as history; zone `SampleTime` |
| `federation_sources` | mutable | computed | schedd name, lowercased (the key) | -- |

Every replicated row carries `ScheddName`, **overwritten** from the source's validated identity --
a row cannot claim another AP. Select an AP's rows with `ScheddName == "..."` and a job with
`ScheddName`, `ClusterId` and `ProcId`.

A `job_metrics` row is one resource sample of one run of one job, as the spoke's sampler wrote it
(the attributes are in [job metrics](design/job-metrics.md#32-record-shape)), plus `ScheddName`. Every
sample carries `Key`, `ClusterId`, `ProcId`, `RunInstanceID`, `SampleTime` and `SampleTrigger`;
`User`, `Owner` and `GlobalJobId` are copied from the job and are missing only on a sample of a
proc row the spoke never chained to its cluster ad -- so a reader scoped by `User` does not see it.
`LogSeq` and `LogOffset` are the spoke's job_queue.log position of the commit sampled; a spoke
older than `LogOffset` writes `LogSeq` alone. A schedd's identity is case-insensitive, as in HTCondor:
two spellings of one schedd name are one AP -- one source, one `federation_sources` row (keyed by
the lowercased name; `ScheddName` keeps the spelling the hub first saw), one set of cursors.

A hub upgraded from a release that keyed sources by spelling merges the rows of an AP known under
several spellings into one at startup, and drops cursors it kept under a capitalised spelling: such
an AP replays once (correct -- the replay reconciles -- but a full replay).

The storage keys of the hub's mutable tables are an internal encoding of (schedd, spoke key); it
may change between releases (which would mean rebuilding the hub from its spokes), so never parse
or construct one. The spoke's own `Key`
attribute is carried through unchanged and is unique only within its AP.

`clusters`, `jobsets`, `users`, `header` and the other spoke-internal tables are not replicated:
`jobs` rows already carry their cluster's attributes, because the spoke chains them at write time.

## Guarantees

- **No collisions.** Two APs' job `123.0` are two rows; a delete from one AP never touches the
  other's.
- **No phantoms.** When a spoke restarts (a mutable table's watch epoch changes with every spoke
  process) or the hub falls out of its delete journal, the spoke replays its whole table (a
  Reset). The hub records which rows the
  replay touched, writes only rows that differ from what it holds, and at the end of the replay
  deletes that AP's rows the replay did not include. An AP's rows never vanish mid-replay (no
  clear-then-replay), and a replay of an unchanged queue writes nothing. A Reset clears the AP's
  resume cursor before the replay is applied, so a replay cut off before it completes deletes
  nothing and the next session replays in full and finishes the job. A replayed row whose ad
  cannot be decoded counts as delivered: the hub keeps the row it holds (`undecodable_total`).
- **No archive duplicates.** From the start of each session until the spoke says it is caught up
  -- a Reset replay, or the overlap a resume re-delivers -- each archive record is checked against
  what the hub held before the session, by identity and by count. An identity is not unique (a run
  instance writes a CHECKPOINT epoch record per checkpoint and a COMMON one per common-files group),
  so if the hub held k records of an identity, the first k replayed are dropped and the rest
  appended. A `job_metrics` sample's identity is the spoke's own name for it: the log position of
  the commit it came from (`LogSeq`, `LogOffset`) and the job (`Key`) -- a commit samples a job at
  most once. Job, run, `SampleTime` and trigger alone are not unique (ingest-clock samples of one
  job read in one pass share a `SampleTime`), and in a resume's overlap a new sample matching a held
  one on them would be dropped; they are in the identity for samples from a spoke that predates
  `LogOffset`, which are deduplicated by them alone. A Reset replay checks record by record and,
  past 256 records, loads the AP's identity counts once (bounded; past the bound it goes back to
  checking record by record rather than growing the set until the daemon dies) and checks in
  memory. A resume's overlap is skipped by batch instead: an archive is append-only and single
  shard, so the overlap arrives in append order and what the hub already holds is a prefix of it.
  The hub buffers a few MiB of it at a time (draining a partly filled batch only after 30 seconds,
  or when the session ends) and probes only the LAST record of each batch -- if it holds that one
  it holds the whole batch and drops it unprobed -- until a batch's last record is missing. That
  batch holds the boundary, which is found in strides of 32 and then 4 records the same way, and
  then record by record; everything after the first miss is new and is appended without a check. A
  resume checks a record by its identity and its timestamp (`EnteredHistoryTime`, `EpochWriteDate`,
  `SampleTime`), not by counting the identity: the copies of an identity before the cursor are not
  re-delivered, so a count would drop a new CHECKPOINT epoch record whose run instance has one
  before it. Two records with the same identity and the same timestamp ("twins": two COMMON or
  transfer epoch records of one run instance written in the same second; two `job_metrics`
  samples from a spoke too old to write `LogOffset` that share a `SampleTime`) are counted: the
  hub holds the second only if it holds both. The count covers the batch being checked and the
  last 4,096 records the stream handled in this hub process. It cannot cover a twin handled by an
  earlier hub process: if the hub stops or crashes with the committed cursor between two twins,
  the restarted hub finds the first in its archive and drops the second. A record with no
  timestamp (an epoch record from a spoke too old to write `EpochWriteDate`) is checked by
  counting its identity, so after a restart any earlier record of the same identity can make the
  hub drop it. An AP whose cursor has not
  advanced in a day therefore costs the hub hundreds of queries on reconnect instead of hundreds of
  thousands. A stream that reconnects after a session that committed the cursor of everything it
  handled costs none: nothing past that cursor can be in the hub (the first session after a hub
  restart still probes; so does every session after one that failed). Live records are appended
  without a check. The hub runs at most two dedup probes at a time across all streams, and one
  identity-set load on a separate limit, so catch-up waits rather than crowding out queries and a
  probe never waits behind a load. A record with no `GlobalJobId` (or, for epochs, no
  `RunInstanceID`; for samples, no `Key`, `RunInstanceID` or `SampleTime`) is appended unchecked
  and counted in `missing_identity_total`.
- **Bounded replay after a hub restart, no gap after a crash.** Writes are batched into one
  durable transaction per flush (about a second); archive appends are durable when they return.
  The resume cursor is written (and fsynced) only after the data it covers is durable, so neither a
  process nor an OS crash can leave a committed cursor covering lost data. A crash re-applies at
  most the last flush window, idempotently. A batch that fails to commit is never covered by a
  saved cursor: the stream stops with the error (`<Table>LastError`), backs off, and re-delivers
  the batch on reconnect; a write that keeps failing stalls the stream instead of being skipped.
- **Replays respect the hub's cap.** When a spoke restart replays into a hub archive that is
  size-capped and at its cap (or age-capped), records older than the oldest the hub still holds
  for that AP (by `EnteredHistoryTime`; `EpochWriteDate` for epochs, `SampleTime` for samples) are
  skipped
  (`below_retention_total`): the cap already dropped them, and re-appending them would evict other
  APs' recent history.

## Freshness

Each spoke heartbeats into `syncstatus`; the hub stamps each new live heartbeat with its own clock on
receipt (`HubReceivedTime`; a redelivered heartbeat keeps its first receipt time; a heartbeat first
seen during catch-up -- a replay or a resume's overlap -- is not stamped, so the AP is stale until
the next live heartbeat). Staleness uses
the hub's clock only, so clock skew between hosts never becomes staleness:

```
staleness = (hub_now - HubReceivedTime) + SpokeLagSeconds + HeartbeatIntervalSeconds
```

`SpokeLagSeconds` grows while the spoke is behind its schedd (it counts from the last time the
spoke was caught up, not from its last read pass), so a spoke replaying a large backlog is stale
however promptly it heartbeats. An idle AP keeps heartbeating and stays fresh; a stopped heartbeat
is staleness that grows. No heartbeat yet, or a spoke that cannot state its lag (one that restarted
behind and has not caught up, or one with a source failing every read pass), is `stale` with no
`StalenessSeconds` -- never fresh. Its `Reason` names each spoke source with no lag, and the
source's `LastError` when the spoke sends one. So is a
heartbeat received "in the future" (the hub's clock stepped backwards since) until the clock passes
the receipt time again.

The heartbeat measures the `syncstatus` stream only. A source is `fresh` only if, in addition, each
of its mutable tables' streams (`jobs`, `syncstatus`) is caught up (`<Table>Synced`, below);
otherwise it is `stale` with a `Reason` naming the stream that is not connected or is catching up.
A replay -- possibly into a table holding none of the AP's rows -- is not bounded by the heartbeat.
Archive streams do not hold a source back from `fresh`: a history replay can take hours. Their
`<Table>Synced` is published all the same.

## Catch-up and absence

Each federated table is streamed separately, and each stream is either caught up or not.
`<Table>Synced` in `federation_sources` is true only while that table's stream for the AP has
reached the end of its current session's catch-up (Synced: a Reset replay applied in full,
including the sweep of rows it did not deliver, or a resume's re-delivered overlap) and nothing has
sent it back since. It is false from the moment a session opens, through a Reset or a resync, while
the stream is disconnected, and in the row a restarted hub inherits until its first state pass
(written before restored spokes are revalidated). `<Table>SyncedAt` is when the stream last reached
Synced; it stays after the flag turns false, and is absent until the hub's current stream for the
table has reached Synced (a hub restart, a retirement or a changed spoke address starts a new one).

**An AP's row missing from a table means "gone at the AP" only while that table's `<Table>Synced`
is true.** While it is false the table may be part-way through a replay -- a new source, one
retired and rediscovered, a rebuilt hub table, a second hub catching up -- and a job missing from
`jobs` may simply not have been replayed yet. A consumer that infers a job finished from its
absence should:

1. read the AP's `federation_sources` row and require `JobsSynced = true`;
2. query `jobs`;
3. read the row again and require `JobsSynced = true` with the same `JobsSyncedAt`.

Rows are added during a catch-up, never cleared first; the only deletions are live deletes, a
completed Reset's sweep (both real removals at the AP) and retirement, which deletes the
`federation_sources` row before the AP's data rows. A missing row is also not vouched for, so the
check in 3 catches a retirement between 1 and 2.

The flag is computed from the stream's live state and written at the next state pass
(`HTCONDORDB_FEDERATE_STATE_INTERVAL`), not on the once-a-minute refresh of clock-driven fields.

## Optional tables

`job_metrics` and `epoch_history` exist on a spoke only when it is configured to keep them. A spoke
without one answers the hub's watch with "no such table"; for these two tables that is not a stream
failure. The AP's `federation_sources` row then carries, for that table (`JobMetrics*` or
`EpochHistory*`):

| Attribute | Value |
|---|---|
| `<Table>Missing` | `true`; absent once the stream connects, or when an attempt fails for another reason (the spoke unreachable, say), which is then reported as an ordinary fault |
| `<Table>Connected`, `<Table>Synced` | `false` |
| `<Table>SyncedAt` | absent, unless this hub's stream for the table reached Synced earlier |
| `<Table>LastError` | `the spoke has no job_metrics table (HTCONDORDB_JOB_METRICS is not enabled on it)` (for `epoch_history`: `the spoke has no epoch_history table (it does not sync an epoch history file)`) |
| `<Table>Rows` | the AP's rows the hub already holds, if any |

Nothing else about the AP changes: its other streams run, and `State` is unaffected (archive
streams never hold a source back from `fresh`). The hub asks again every 5 minutes, with one
warning when the table goes missing rather than one per attempt, so a spoke that turns
`HTCONDORDB_JOB_METRICS` on starts streaming within that time with no hub restart. Read "this AP
has no job metrics" as `JobMetricsMissing =?= true`; `JobMetricsConnected` false without it is an
ordinary stream fault, with `JobMetricsLastError` saying what. A spoke that turned job metrics off
after having them keeps its table: it reads as connected and caught up, with no new samples.

`jobs`, `history` and `syncstatus` are not optional: every spoke running schedd sync has them. A
spoke answering "no such table" for one is broken, and that stream fails like any other -- the
server's error in `<Table>LastError`, retried at the error backoff, a warning per attempt, no
`<Table>Missing` -- and a failing `jobs` or `syncstatus` stream keeps the source from `fresh`.

## Membership is sticky

`federation_sources` holds one row per schedd: `State` (`fresh`, `stale`, `absent`, `untrusted`,
`retiring`), `Reason`, `StalenessSeconds`, `LastSeen` (the later of the last collector sighting
and the last live stream), `LastCollectorSeen`, `LastContact`, `LastReset`, `RetiringSince`,
`SpokeAddress`, `SpokeName`, `Static`, and per table `<Table>Connected`, `<Table>Synced`,
`<Table>SyncedAt` (see [Catch-up and absence](#catch-up-and-absence)), `<Table>LastError`,
`<Table>Missing` (`JobMetrics` and `EpochHistory` only; see [Optional tables](#optional-tables)),
`<Table>Rows` (where an index can count them). `<Table>` is `Jobs`, `History`, `EpochHistory`, `JobMetrics` or `SyncStatus`.

A row is rewritten at the next state pass whenever anything but its clock-driven fields changes --
`State`, `Reason`, a stream connecting, failing or reaching Synced, a row count.
`StalenessSeconds`, `LastSeen`, `LastCollectorSeen` and `LastContact` move on every state pass, so
on their own they are refreshed at most once a minute: a watcher of `federation_sources` sees state
changes promptly without an event per source every few seconds. The collector ad's summary and
`/metrics` carry the live values.

- A schedd missing from the collector is **absent**: its rows are kept and its streams keep
  running against the last validated spoke address. A collector restart makes every AP vanish at
  once; nothing is deleted for it.
- The table is persisted, so a hub restarting into an empty collector still knows every member and
  when it was last seen. Nothing is retired before the restarted hub's first discovery pass. A
  restarted hub resumes streaming from a persisted `SpokeAddress` only if it is a configured static
  spoke or passes host validation again (the persisted `Static` flag is not trusted); otherwise the
  source is `untrusted` and streams nothing until discovery pairs it with a spoke again.
- A schedd still advertising but no longer matching a changed constraint, or a static spoke removed
  from the configuration, is **retiring**: its streams stop and its rows stay until
  `HTCONDORDB_FEDERATE_RETIRE_AFTER` has passed. Matching again before then cancels retirement.
- Rows are deleted only by **retirement**: once an absent source has gone unseen for
  `HTCONDORDB_FEDERATE_RETIRE_AFTER` *while the hub was running* (time the hub was down does not
  count, so after a hub restart the delay starts over from the restart; and a spoke the hub's
  streams reach is seen, whatever the collector says), `HTCONDORDB_FEDERATE_RETIRE_AFTER` after
  `RetiringSince` (retiring), or at once with the admin command
  `.retire <schedd>` in `htcondordb-cli` (DAEMON). Retirement deletes the AP's cursors, then its
  `federation_sources` row, then its rows in the other mutable tables (`jobs`, `syncstatus`).
  **Archive rows (`history`, `epoch_history`, `job_metrics`) are not deleted**: archives are append-only and age out with their retention. A
  retired AP that is still in the AP set comes back at the next discovery and is replayed from
  scratch.

## Monitoring

The hub's collector ad carries a summary only -- `FederationConstraint` (the constraint, with
static spokes OR'd in by name), `SourcesTotal`, `SourcesFresh`, `SourcesStale`, `SourcesAbsent`,
`SourcesRetiring`, `SourcesUntrusted`, `MaxSourceStaleness` (absent until some source has a measured
staleness). Per-source detail is in `federation_sources`, which a consumer can watch.

`/metrics` adds `htcondordb_federate_*`: `events_applied_total`, `identical_skips_total`,
`resets_total`, `dedup_hits_total`, `missing_identity_total`, `phantom_deletes_total`,
`undecodable_total`, `below_retention_total`, `too_deep_total` (each by `table` and `schedd`, the
source AP -- sum by `table` for the whole federation; `too_deep_total` counts archive records
holding a value nested deeper than the hub can store, skipped), the archive dedup probes' cost --
`dedup_probes_total`, `dedup_probe_seconds_total`, `dedup_probe_wait_seconds_total` (waiting for
one of the two probe slots), `dedup_probe_segments_total` (segments whose index a probe consulted
or that it walked) and `dedup_probe_records_total` (records it verified), each by `table`,
`schedd` and `kind` (`tail`, `record`, `identity_set`) -- `rejected_spokes_total` (by reason:
`host_mismatch`, `ha_tie`), `retired_total`, `source_staleness_seconds` (by schedd), and `sources`
(by state). The series are registered on every htcondordb, so a daemon can become a hub on
reconfig; on one that is not a hub they stay at zero or absent.

## What is not guaranteed

- **Spoke chaining gaps are inherited.** The hub has no cluster ads to repair partial job rows from.
- **Replays are correct, not cheap.** Every spoke restart replays its mutable tables (`jobs`,
  `syncstatus`: their watch epochs are per process). An archive (`history`, `epoch_history`,
  `job_metrics`) keeps its epoch across a clean spoke restart and resumes; a spoke that crashed or
  was killed replays it too. The hub writes almost nothing for an unchanged spoke, but an archive
  replay still streams and checks the spoke's whole retained archive.

  Past its first 256 records, an archive replay checks against an in-memory set of every identity
  the hub holds for that AP, kept until the replay ends: memory and a scan proportional to the AP's
  held records. `job_metrics` is where this is large, since it holds a record per running job per
  shadow update. Measured (`BenchmarkJobMetricsIdentitySet`, Apple M2 Pro, 1M held samples): about
  56 bytes of heap and 2.3 µs of scan per held sample. An AP with 10,000 running jobs sampled 4
  times an hour and 30 days retained holds about 29M samples, so an unclean restart of its spoke
  costs the hub about 1.6 GB and a 70-second scan before the replay can continue. Each AP replaying
  at once holds its own set, so size the hub's memory for the APs that can crash together (a site
  power event takes them all), or bound `job_metrics` with `HTCONDORDB_JOB_METRICS_MAX_AGE` /
  `_MAX_BYTES`. The set is bounded by the AP's held records, not by the number of replays.
- **Archive ingest pays one msync per record.** classad's archive has no non-durable append and no
  batch sync, so the hub cannot defer durability to the once-per-flush point it uses for tables.
- **Absent sources keep their last state.** `absent` says the collector does not list the AP; the
  rows are as fresh as `StalenessSeconds` says, no fresher.
- **Freshness needs `syncstatus`.** A spoke too old to heartbeat is always `stale`.
- Two hubs fed from the same spokes converge independently; there is no coordination between them.
