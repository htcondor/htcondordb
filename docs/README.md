# htcondordb documentation

Start with the [project README](../README.md) for what htcondordb is and a
quickstart. These pages cover the details:

- **[Schedd sync mode](schedd-sync.md)** — mirror a local `condor_schedd`'s live
  queue and history into queryable tables (the primary use case).
- **[REPL reference](repl.md)** — the full SQL-like language: tables, indexes,
  `SELECT`/aggregates, `MATCH` matchmaking, formatting, diagnostics/index tuning,
  and bulk-loading ads.
- **[Scheduled roll-ups](schedules.md)** — `CREATE SCHEDULE … EVERY '1h' AS
  INSERT … SELECT`: the daemon keeps a summary table current, with a status
  table and metrics saying how far it covers.
- **[Configuration](configuration.md)** — every `HTCONDORDB_*` knob and address
  resolution.
- **[Authorization & security](authorization.md)** — READ/WRITE/ADMINISTRATOR/DAEMON access
  levels, the command set, and how to get WRITE.
- **[Arrow Flight SQL](arrow-flight-sql.md)** — serve tables to Arrow-native
  clients (ADBC, pandas, Polars, DuckDB): turning it on, who may read what, the
  SQL it accepts, and why `WHERE` is ANSI here rather than ClassAd.
- **[Federation hub](federation.md)** — fan many access points' mirrors into one
  catalog: discovery, sticky membership, per-AP freshness.
- **[Audit journals](audit.md)** — collect daemons' audit journals over
  `AUDIT_READ`: the tables, the chain checks, lag and retention.
- **[High availability](ha.md)** — `standalone`, `leader-follower`, and raft-based
  `consistent` modes.
- **[Backup and restore](backup-restore.md)** — what snapshots do and do not
  cover (archives do not), configuring them, key escrow, restoring, and verifying.
- **[Profile-guided optimization](pgo.md)** — the daemon's PGO profile and how to
  refresh it from a production daemon.

## Design notes

Draft design sketches (not user documentation):

- [Time-series over history](design/time-series.md)
- [Continuous aggregates](design/continuous-aggregates.md)
- [Continuous archive backup](design/archive-continuous-backup.md)
