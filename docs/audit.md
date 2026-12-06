# Collecting audit journals (`HTCONDORDB_AUDIT_*`)

A Go HTCondor daemon keeps an audit journal: one hash-chained record per security event
(handshakes, authentication, sessions, authorization decisions) and per application event, in
rotating files beside its log. It serves the journal read-only over the `AUDIT_READ` command and
publishes `AuditStreamId`, `AuditSeqHead` and `AuditSeqOldest` in its collector ad.

An htcondordb with `HTCONDORDB_AUDIT_COLLECT = true` follows those journals into two tables. A
host-local htcondordb and a hub can follow the same daemon at once: each keeps its own cursor.

```
  schedd ── AuditLog ──┐
  collector ── AuditLog ┼── AUDIT_READ (Follow) over CEDAR ──▶ htcondordb: audit, audit_sources
  startd ── AuditLog ──┘
```

## Authorization

`AUDIT_READ` is registered at **DAEMON** on the source. Grant the collecting htcondordb's identity
DAEMON there (`ALLOW_DAEMON`); `HTCONDORDB_AUDIT_TOKEN_FILE` gives it a token for this alone.
A refused read shows in `audit_sources` as `State = "error"` with the daemon's refusal in
`LastError`.

## Sources

- **Discovered.** Every daemon ad (of any type) that matches `HTCONDORDB_AUDIT_SOURCES_CONSTRAINT`
  and carries `AuditStreamId`, from `COLLECTOR_HOST`. The ad's address must be its `Machine`, by
  name or by what the name resolves to -- the federation hub's host check -- or the ad is
  skipped (`htcondordb_audit_rejected_sources_total`). Several ads publishing one stream (a
  startd's slots) are followed once. A source that leaves the collector is stopped and marked
  `absent`; its cursor is kept, so it resumes if it returns.
- **Static.** `HTCONDORDB_AUDIT_SOURCES` names sources outside a collector, or behind CCB or NAT.
  Their identity is what the configuration says.

Each source is read with `Follow` from its cursor: the stream id and the next `Seq`.

## Tables

Both tables are [owned](authorization.md#tables-owned-by-an-in-process-writer): clients, DAEMON
included, may query and watch them but not write, delete, truncate or drop them.

**`audit`** (archive). One row per record: the record's own attributes (see golang-htcondor's
`audit` package), plus

| Attribute | |
|-----------|-|
| `Host`, `Subsys`, `DaemonName` | The identity the collector verified, **replacing** the record's own: a discovered source's `Machine`, the subsystem of its ad's `MyType`, and its `Name`; a static source's configuration. One daemon cannot write records in another's name. |
| `LineHash` | Hex SHA-256 of the record's line, newline included. With `PrevHash` the chain can be checked again inside the table. |
| `Source` | The source's `audit_sources` key. |
| `IngestTime` | When the row was stored, Unix seconds. Retention is measured against it. |

A record is identified by (`StreamId`, `Seq`). Delivery is at least once and the cursor is
committed after the rows it covers; a resumed read skips the rows the archive already holds, so
a replay stores nothing twice.

The collector adds rows of its own to the same table, identified by (`StreamId`, `Seq`, `Type`):

| `Type` | Written when | Attributes |
|--------|--------------|------------|
| `audit.chain_break` | A record fails a check | `Breaks` (the kinds below), `Detail`, `RecordSeq`, `RecordType`, `LineHash` |
| `audit.gap` | Records cannot be read | `FirstSeq`, `LastSeq`, `Reason` = `expired` (the source no longer holds them) or `write_error` (the source lost them, and said so) |
| `audit.stream_changed` | The source started a new stream | `PrevStreamId`, `RecordSeq` (the last `Seq` applied of the old one) |

**`audit_sources`** (mutable, keyed by `Source`). One row per source: `Address`, `Host`,
`Subsys`, `DaemonName`, `Static`, `StreamId`, `AppliedSeq`, `HeadSeq`, `OldestSeq`,
`LagRecords`, `RotationSeq` (the last seen), `Records`, `Gaps`, `GapRecords`, `ChainBreaks`,
`StreamChanges`, `LastRecordTime`, `State` (`connecting`, `catching_up`, `following`, `error`,
`absent`), `Connected`, `LastError`, `LastErrorTime`, `LastConnected`, `UpdateTime`.

## Checks

For each record, as it arrives:

- `PrevHash` is the SHA-256 of the previous line (of the stream id, for `Seq` 1);
- `Seq` is one more than the previous record's;
- a rotation's `RotationSeq` is one more than the last, and the next file opens with the same one;
- a closing rotation record's `FirstSeq` is the file's first record, its `LastSeq` is its own
  `Seq`, and its `FileHash` is the hash of the file's lines (when the whole file was read).

A failed check writes an `audit.chain_break` row and counts it; ingestion continues with the
next record. A record repeating a `Seq` already stored is reported and not stored again.

Expected discontinuities are not breaks:

- the read starts before the oldest record the source keeps (the header's `Gap`): an
  `audit.gap` row with `Reason = "expired"`;
- an `audit.discontinuity` record with `Found = "write_error"` whose `LostFirstSeq`-`LostLastSeq`
  is exactly the missing range: an `audit.gap` row with `Reason = "write_error"`;
- the source started a new stream: an `audit.stream_changed` row, and the cursor moves to `Seq` 1
  of the new stream.

## Lag

Lag is counted in records: the newest `Seq` the source has reported (the read's header, its
collector ad's `AuditSeqHead`, or the newest record received) minus the applied `Seq`. A
heartbeat would show a stalled source as healthy, so none is used. It is `LagRecords` in
`audit_sources` and `htcondordb_audit_lag_records{source}` in `/metrics`, beside
`htcondordb_audit_records_total`, `_chain_breaks_total`, `_gaps_total`, `_gap_records_total`,
`_stream_changes_total`, `_connected` and `_sources{state}`. Lag is the window in which a host's
records exist only on that host: alert on it.

## Retention

`HTCONDORDB_AUDIT_MAX_BYTES` and `HTCONDORDB_AUDIT_MAX_AGE` cap the `audit` archive, evicting by
`IngestTime`. `.rotate audit` and `.retention audit ...` work as on any owned archive (routed
through `DBSyncControl`, at DAEMON); `.truncate audit` is refused. Set retention to the site's
records policy, and no longer: records hold user names, addresses and credential identifiers.

## Exporting

The Kafka exporter takes any table, so an exporter with `"table": "audit"` ships the trail to a
broker unchanged. The OpenSearch exporter applies the `condor_adstash` job-ad transform, which
skips ads without `JobStatus` and `GlobalJobId`: it exports nothing from `audit`.

## Configuration

```conf
HTCONDORDB_AUDIT_COLLECT = true
# Discovered: every daemon in COLLECTOR_HOST that publishes a journal (the default).
# HTCONDORDB_AUDIT_SOURCES_CONSTRAINT = MyType == "Scheduler" || MyType == "Collector"

# Static: a daemon behind CCB.
HTCONDORDB_AUDIT_SOURCES = ap9
HTCONDORDB_AUDIT_SOURCE_AP9_ADDRESS = <10.0.0.9:9618?sock=schedd>
HTCONDORDB_AUDIT_SOURCE_AP9_HOST = ap9.example.org
HTCONDORDB_AUDIT_SOURCE_AP9_SUBSYS = SCHEDD
HTCONDORDB_AUDIT_SOURCE_AP9_DAEMON_NAME = ap9.example.org

HTCONDORDB_AUDIT_MAX_AGE = 400d
```

Every knob is in [Configuration](configuration.md#knobs).
