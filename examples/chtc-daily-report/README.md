# CHTC daily per-project report in htcondordb

The "Projects" table of JobAccounting's CHTC daily email (`ChtcScheddCpuFilter`), computed
inside htcondordb and kept current by a schedule. Requires htcondordb v0.36.1 or later.

| File | What it is |
|---|---|
| `chtc-report.cas` | The per-job logic as ClassAd Script functions (short job, good/bad CPU time, job units, transfer stats, …). |
| `50-chtc-report.conf` | Registers those functions. Install on the daemon **and** where `htcondordb-cli` runs. |
| `project-daily-schedule.sql` | `CREATE SCHEDULE chtc_project_daily`: rewrites the last two days of `project_daily` every hour. |
| `project-daily-report.sql` | Yesterday's report from `project_daily`, with the email's ratios and percentages. |

## Setup

```sh
cp chtc-report.cas /etc/condor/scripts/
cp 50-chtc-report.conf /etc/condor/config.d/
condor_restart -daemon htcondordb      # functions load at start-up

htcondordb-cli -e 'CREATE TABLE project_daily PRIMARY KEY (Day, Project)'
htcondordb-cli -e "$(grep -v '^[[:space:]]*--' project-daily-schedule.sql)"   # needs ADMINISTRATOR
htcondordb-cli -e "$(grep -v '^[[:space:]]*--' project-daily-report.sql)"
```

`-e` runs one statement, which may span lines; the `grep` drops the files' comment lines,
which a statement cannot contain.

Run it on the federation hub to cover every CHTC access point; the `ScheddName` test in the
schedule keeps CHTC's schedds.

## How it maps to the Python

- **Per-row logic → script functions.** Each `if` in the filter's `project_filter` and
  `compute_custom_columns` became a pure function the query calls per row, e.g.
  `SUM(RemoteWallClockTime * cpus(RequestCpus, CpusProvisioned))` for "All CPU Hours".
- **Lists of values → aggregates.** Where Python appends to a list and then sums, takes the
  max, the median or a percentile, the query uses `SUM`, `MAX`, `MEDIAN`, `PERCENTILE(x, p)`,
  `STDDEV` and `COUNT(*) FILTER (WHERE …)`. `PERCENTILE` uses the report's rule,
  `sorted[floor(p·n)]`.
- **The summary table stores sums and counts**; ratios are computed when reading, so a week
  or month can also be rolled up from the daily rows (except distinct users and
  medians/percentiles, which don't add across days).
- Checked against the Python on 20,000 synthetic CHTC-shaped jobs: all 52 columns agree for
  every project.

## Differences from the email

- **Day boundaries are UTC.** The Python report uses the server's local midnight.
- **Missing-value placeholders.** Where Python prints `-999` or `-` (no transfer stats, every
  job older than HTCondor 9.7), the SQL gives `undefined` or 0.
- **`RecordTime`** is adstash's field; the functions recompute it as CompletionDate, else
  EnteredCurrentStatus. The Floored request fields are recomputed the same way.
- **`TransferInputStats` is read as a nested ad**, so the ES workaround for truncated strings
  is gone.
