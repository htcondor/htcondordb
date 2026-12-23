# REPL reference

`htcondordb-cli` is the SQL-like shell over the database.

```
htcondordb-cli                       # interactive, auto-locate the daemon
htcondordb-cli -addr '<host:port>'   # against a specific daemon
htcondordb-cli -pool cm.example.com -name db.example.com   # locate via a collector
htcondordb-cli -e "SELECT COUNT(*) FROM ads"   # one-shot
```

## Finding the daemon

Three ways name the daemon, in descending order of directness.

- `-addr <host:port>` is the address itself, and consults nothing else.
- `-pool <host:port>` / `-name <name>` ask a collector, the way `condor_status
  -pool ... -name ...` locates any other daemon: the daemon advertises an
  `HTCondorDB` ad carrying its address, and the CLI reads the address out of it.
  `-pool` defaults to `COLLECTOR_HOST`, so `-name` alone works within a pool.
  `-name` takes either the advertised name or the host: unless `HTCONDORDB_NAME`
  is set, a daemon calls itself `htcondordb@<host>`, and `-name <host>` finds it
  anyway. With several databases in the pool and no `-name`, the CLI lists them
  and stops rather than picking one.
- With neither, the daemon is whichever one this host is configured for:
  `HTCONDORDB_ADDRESS_FILE` (by default `$(LOG)/.htcondordb_address`), else
  `HTCONDORDB_HOST`. Both can be set in the environment or the HTCondor
  configuration; the environment wins, and wins as a pair.

`-addr` together with `-pool`/`-name` is an error: they can name different
daemons, and running the query against the wrong database is worse than a
refusal.

The database holds one or more **tables**, each an independent ClassAd
collection with its own indexes, hot set, and persisted config; a `JOIN` reads
across them. The
default table is `ads`; create more with DDL. Each row's primary key lives in a
key attribute (default `Key`): `INSERT` stamps it into the ad so `SELECT` can
show it and `UPDATE`/`DELETE` can recover the key of every matched row.

```sql
CREATE TABLE machines;
CREATE VALUE INDEX ON machines (Cpus);          -- or CATEGORICAL for string eq
DROP INDEX ON machines (Cpus);   DROP TABLE machines;

SELECT * FROM machines WHERE Cpus >= 8 ORDER BY Cpus DESC LIMIT 10;
SELECT DISTINCT Owner FROM jobs ORDER BY Owner;
SELECT COUNT(*), AVG(Cpus), MAX(Memory) FROM machines WHERE State == "Unclaimed";
SELECT Owner, COUNT(*), SUM(RequestCpus) FROM jobs GROUP BY Owner ORDER BY COUNT(*) DESC;
INSERT INTO jobs (Key, Owner, RequestCpus) VALUES ('1.0', 'alice', 4);

CREATE TABLE daily_summaries PRIMARY KEY (Day, Owner);
INSERT INTO daily_summaries
  SELECT time_bucket(EnteredHistoryTime, '1d') AS Day, Owner,
         COUNT(*) AS Jobs, SUM(RemoteWallClockTime) AS WallSec
  FROM history GROUP BY Day, Owner;        -- re-running replaces these rows
UPDATE jobs SET JobStatus = 2 WHERE Owner == "alice";
DELETE FROM jobs WHERE JobStatus == 4;
```

- **Tables**: `CREATE TABLE t` / `DROP TABLE t`; `FROM`/`INTO`/`UPDATE`/`DELETE`
  route to the named table. Each table is isolated on disk under
  `<db>/tables/<name>` and persists across restarts. In the shell, `.tables`
  lists them and `.use <t>` sets the table the diagnostic/management commands act
  on.
- **Indexes as DDL**: `CREATE [VALUE|CATEGORICAL] INDEX ON t (a, b)` /
  `DROP INDEX ON t (a)`. `CREATE INDEX` builds over existing rows immediately and
  persists. Full-text indexes are `CREATE TEXT INDEX` / `DROP TEXT INDEX`; see
  [Full-text search](#full-text-search).
- **`IN` is not supported**, in either the list or the sub-select form: ClassAd spells
  membership as a function, so write `member(x, {a, b})` (and `!member(...)` for `NOT IN`).
  Both forms are refused with that pointer.
- **`WHERE` is a ClassAd expression**, captured verbatim and evaluated by the
  store's engine — the full ClassAd language is available (`==`, `=?=`, `=!=`,
  `undefined`, `member()`, `regexp()`, `?:`, …), not a SQL dialect. String
  literals use double quotes (`Owner == "alice"`). The right-hand side of an
  `UPDATE … SET` is likewise a ClassAd expression.
- **Aggregates**: `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, with `GROUP BY` over one or
  more columns. Aggregation runs **server-side** (hash-map grouping): only the
  grouped result crosses the wire, not every matched ad. SUM/AVG/MIN/MAX use the
  ClassAd library's own coercion rules (`classad.Sum`/`Avg`/`Min`/`Max`) — integer
  sums stay exact, an int+real mix promotes to real, booleans coerce to 0/1,
  undefined is skipped, an error propagates, and `MIN`/`MAX` are numeric (a string
  argument yields `error`).

  **Distribution aggregates**: `MEDIAN(x)` (Python's `statistics.median`: the mean of the
  middle two for an even count), `PERCENTILE(x, p)` (the value ranked `floor(p·n)`, clamped;
  `p` a number in [0, 1]), `STDDEV(x)` (sample standard deviation), and the bounded-memory
  `APPROX_MEDIAN(x)` / `APPROX_PERCENTILE(x, p)` (within 1% of the same rank, from a sketch).
  Values that are not numbers are skipped. The exact forms keep every number until the end
  and refuse a query past the server's cap rather than answer from a sample. A site aggregate
  registered under one of these names takes precedence over the built-in, so one installed
  before these were built in keeps its meaning; the built-in applies where nothing is
  registered under the name. The precedence is decided by the CLIENT's registry: an aggregate
  stored only on the server under such a name is not seen by a client that does not load it,
  which then asks for the built-in -- as with every server-stored aggregate.

  An aggregate's argument may be an **expression**, evaluated by the server per row:
  `SUM(RemoteWallClockTime * RequestCpus)`, `COUNT(Memory > 4096 ? 1 : undefined)`. So may
  a `GROUP BY` key (`GROUP BY ProjectName ?: "UNKNOWN"`) and the first argument of
  `time_bucket` (`time_bucket(CompletionDate ?: EnteredCurrentStatus, '1d')`). A `GROUP BY`
  term or `time_bucket` repeated in `GROUP BY` must match the `SELECT` item's text exactly,
  or name its alias. Outside a join an expression may not qualify an attribute with the
  FROM table's name or alias; `Ad.Attr` over any other name is a nested ad's attribute. Against a server too old to evaluate expressions, a
  mutable table's query is reduced client-side over the projected rows, and an archive's is
  refused, naming the missing server feature.
- **`PRIMARY KEY`**: `CREATE TABLE t PRIMARY KEY (a, b)` declares the attributes whose
  values derive each row's storage key. It is optional and no existing table has one;
  without it nothing changes, and `INSERT … VALUES` keeps generating keys as before.
  Declaring one is what gives `INSERT … SELECT` a key to write rows under. A private
  attribute is refused, because storage keys are not private data.

  An existing table gains one with `ALTER TABLE t ADD PRIMARY KEY (a, b)`, and
  `ALTER TABLE t DROP PRIMARY KEY` removes it. `ADD` refuses to overwrite a declaration
  that is already there (re-declaring the *same* one is accepted, so setup scripts stay
  re-runnable), so changing a key is `DROP` then `ADD` — two deliberate statements, because
  the key decides which writes are the same row. `CREATE TABLE` likewise refuses to change
  the key of a table that already exists, and points here.

  **A declaration governs later writes only — it never rekeys what is already stored.** A
  row's key is its address, so the rule cannot move rows written under the old one. On a
  populated table that matters: the stored rows keep their existing keys, and a roll-up run
  afterwards derives new keys and writes *beside* them rather than replacing them.
  `ALTER TABLE … ADD PRIMARY KEY` says how many rows it is leaving behind when the table is
  not empty.
- **`INSERT … SELECT`** runs a **roll-up entirely on the server**: the scan, the
  grouping and the write all happen where the data is, and only a row count comes back.
  The target must declare a `PRIMARY KEY` whose columns the SELECT produces.

  Because each row's key is derived from its own values, **re-running converges**: the
  same group lands on the same key and replaces its previous row instead of adding a
  copy. That is what makes it usable as a scheduled roll-up — run it hourly over an
  open-ended window and the summary table stays correct rather than growing duplicates.

  Every column needs a name that can be a ClassAd attribute, so aggregates must be
  aliased (`COUNT(*) AS Jobs`) — `COUNT(*)` is a fine column header and cannot be an
  attribute. The source may be a table, a view or an **archive** (`history`), and the
  aggregate takes whatever fast path it normally would, including the archive's
  zone-map-pruned grouped counts.

  It serves the grouped shape only. A plain row copy (`INSERT INTO t2 SELECT a, b FROM
  t1`) is refused rather than served by grouping on every column, which would silently
  collapse duplicate rows. `DISTINCT`, `HAVING`, `QUALIFY`, `ORDER BY`, `LIMIT`,
  `AS OF`, window functions and `JOIN` are each refused with a message saying which it
  was; writing into the table being read is refused too. The server reads one source
  table, so a joined roll-up is not supported. A computed column is accepted as a
  group key (a primary-key column included) and an aggregate may take an expression; the
  server evaluates both. A subquery in the `WHERE` is answered before the roll-up is sent,
  as it is for a `SELECT`.

  To have the daemon rerun one on an interval, see
  [Scheduled roll-ups](schedules.md): `CREATE SCHEDULE <name> EVERY '1h' AS INSERT
  INTO … SELECT …`, `DROP SCHEDULE <name>`, and `.schedules` to list them.
- **Table privileges**: `GRANT`/`REVOKE {SELECT|INSERT|UPDATE|DELETE|DECRYPT|ALL} ON t
  {TO|FROM} {PUBLIC|'<identity>'}` and `ALTER TABLE t OWNER TO {'<identity>'|SESSION_USER|NONE}`;
  `.acl t` prints a table's ACL, `.access explain <identity>[/host] t [op]` explains it. See
  [Table privileges](authorization.md#table-privileges).
- **`DISTINCT`** over explicit columns is `GROUP BY` those columns. Plain columns
  de-duplicate server-side (only the distinct values cross the wire), and so does a
  computed column, which the server evaluates as it does a computed `GROUP BY` key.
  `DISTINCT *` de-duplicates whole ads.
  The key is the VALUE, not the text it prints as, so the string `"4"` and the number
  `4` are two rows; two `undefined` rows are one, as SQL's `DISTINCT` treats `NULL`s.
- **`ORDER BY`** one or more columns/aggregates, each `ASC` (default) or `DESC`;
  numeric values sort numerically, applied before `LIMIT`.
- **`JOIN`** reads two or more tables; see [JOIN](#join--several-tables-one-row).
  Subqueries are still rejected with a clear error.
- **Window functions**: `ROW_NUMBER`, `RANK` and `DENSE_RANK` `OVER (PARTITION BY … ORDER
  BY …)`, filtered with `QUALIFY` — the "top N per group" query. See
  [window functions](#window-functions--ranking-rows-within-a-partition).
- **`time_bucket(attr, 'width')`** groups rows by a floored unix-epoch timestamp
  attribute for time-series output. See the [time-series design](design/time-series.md).

## JOIN — several tables, one row

```sql
SELECT <items>
FROM <table> [[AS] alias]
  [INNER | LEFT [OUTER] | CROSS] JOIN <table> [[AS] alias] ON <classad-expr>
[WHERE ...] [ORDER BY ...] [LIMIT n]
```

**The joined row is itself a ClassAd**, with each side under its alias:

```
[ j = [ ClusterId = 42; Owner = "alice"; ... ];
  h = [ ClusterId = 42; ExitCode = 0;    ... ] ]
```

so `j.ClusterId == h.ClusterId` is not new syntax — it is the ClassAd select operator
over a nested ad. **`ON` is a ClassAd expression, exactly as `WHERE` is**, which means a
join condition can be anything the language can say, not just an equality:

```sql
SELECT j.Owner, h.ExitCode
  FROM jobs j JOIN hist h ON j.ClusterId == h.ClusterId
  WHERE j.Owner == "alice";

-- non-equi conditions are first class:
SELECT j.Owner, m.Name FROM jobs j JOIN machines m
  ON j.RequestMemory <= m.Memory && j.RequestCpus <= m.Cpus;
```

**`BETWEEN` declares a range to window on**, and is the one SQL spelling here that is not
simply ClassAd text:

```sql
-- every event that happened during each run
SELECT r.ClusterId, e.Ts, e.Kind
  FROM runs r JOIN events e ON e.Ts BETWEEN r.Start AND r.End;
```

Written this way the store sorts the folded side once and searches each row's window,
instead of comparing every row with every row — which is what a join with no equality to
hash on otherwise does, and what the pair guard rail below stops at a few thousand rows a
side.

A window is **over numbers**, and that is narrower than the two comparisons it reads like:
if the attribute or either bound evaluates to a string, a list or `undefined`, the row
falls outside the window rather than being ordered or raising an error. ClassAd's own `>=`
orders strings against strings, so write the comparisons when that is the question:

```sql
-- ClassAd's ordering, compared pair by pair
... ON e.Ts >= r.Start && e.Ts <= r.End;
```

Both ends are inclusive. The left side names one attribute of the table its `JOIN` folds
in; the bounds may read any table above it, or be constants. `BETWEEN` is written as a
whole conjunct of `ON` — not nested inside a larger expression, and not in `WHERE` — and
there is no `NOT BETWEEN`, because the complement of a range is not a range.

Three things follow from the row being a ClassAd:

- **An unmatched `LEFT JOIN` row has no member for the right side**, so every `h.X`
  reads as `undefined` — ClassAd's own spelling of SQL's `NULL`, with no new rule.
- **`==` propagates undefined**, so rows missing the join key match nothing, as in SQL.
  `=?=` is the operator that does equate two undefined values (SQL's
  `IS NOT DISTINCT FROM`).
- **Every attribute must be alias-qualified.** `WHERE ExitCode == 0` is refused, naming
  the aliases, rather than being read as one side and silently returning nothing. An
  alias defaults to the table's own name, so `jobs.ClusterId` works unaliased.

`SELECT *` returns every attribute of both sides, alias-qualified so like-named
attributes stay distinct; `SELECT h.*` returns one side's.

**Where the work happens.** The rows are paired either in the store or here, decided per
statement and reported by `EXPLAIN`. Pairing here uses only query operations that predate
joins, so it works against any server; what makes it affordable is that the `&&` spine of
`ON` and `WHERE` is split — conjuncts naming one table become server-side constraints on
that table's scan, each side fetches only the attributes the statement reads from it, and
an equality on a bare attribute lets the right-hand scan be narrowed to the key values the
left side actually has. Pairing in the store ships only the joined rows and holds one side
rather than both, which is the better trade unless the join expands enough that repeating
the left side costs more than the link can spare. `EXPLAIN` prints the arithmetic either
way.

Outer joins push asymmetrically, which is worth knowing because it is the usual source of
wrong join results: for a `LEFT JOIN`, `ON` conjuncts push only to the right (inner) side,
and `WHERE` conjuncts only to the left (preserved) side. An `INNER JOIN` pushes both ways.

**Aggregates and `GROUP BY` work over a join**, with the aggregate's argument qualified like
any other attribute:

```sql
-- every run attempt of each owner's jobs completed in the last day
SELECT h.Owner, COUNT(*) AS attempts,
       COUNT(*) FILTER (WHERE e.ExitCode == 0) AS succeeded
  FROM history h JOIN epoch e ON h.ClusterId == e.ClusterId && h.ProcId == e.ProcId
  WHERE h.CompletionDate > CurrentTime - 86400
  GROUP BY h.Owner
  HAVING COUNT(*) > 1
  ORDER BY attempts DESC;
```

The grouping runs **in the store**, which joins and reduces in one request so that one row
per group crosses the wire rather than one row per pair. That is ahead of any question about
where the rows get paired: a reduction ships no copy of either side, so the link capacity the
unreduced join is placed on does not come into it. A server that cannot reduce a join, a
`*` beside an aggregate, a `time_bucket` group, or a session that has forced the pairing here
all fall back to folding the joined rows in this process, and `EXPLAIN` says which ran and
why. Over a single table an aggregate still takes a bare attribute name, since there is no
second table for a qualified one to refer to.

Each `JOIN` after the first folds in another table, up to eight in one statement; beyond
that the statement is refused, because the join order is the order the tables are written
and no planner reorders them.

**Not supported**, each refused with the reason: `RIGHT`/`FULL OUTER` (swap the tables
and use `LEFT JOIN`), `NATURAL JOIN` and `USING` (write the condition with `ON`),
comma-separated `FROM` lists (write `CROSS JOIN`, so an unbounded pairing is asked for
rather than typed by accident), sub-selects, and window functions over a join.

**Guard rails.** A join refuses rather than runs away when it would examine too many
candidate pairs — either because the `ON` clause has no equality between the tables, so
every row is compared with every row, or because the join key has too few distinct values
to separate the rows. Note that a per-table row count does not bound the pair count, and
neither does hashing: a key with one distinct value puts every row in one bucket, and that
bucket is the cross product. There is a second cap on output rows, because the rows are
built before `LIMIT` applies.

**"Live jobs plus completed jobs" is not a join.** A job is in the queue *or* in history,
never both, so joining `jobs` to `history` finds nothing to pair — a `LEFT JOIN` returns
every live job with an entirely undefined right side. That question is a set union; see
[UNION](#union--stacking-two-results) below. The genuine join over history is to a second
archive, e.g. one row per run attempt:

```sql
-- every run attempt of each job completed in the last day
SELECT h.ClusterId, e.RunInstanceId, e.ExitCode
  FROM history h
  JOIN epoch e ON h.ClusterId == e.ClusterId && h.ProcId == e.ProcId
  WHERE h.CompletionDate > CurrentTime - 86400;
```

`JOIN` is not `MATCH`. A join is unilateral and says its own condition; matchmaking is
bilateral and takes the condition from the ads themselves. Both are below.

## EXISTS and IN — filtering by what another table holds

```sql
SELECT <items> FROM <table> [<alias>]
 WHERE [NOT] EXISTS (SELECT 1 FROM <table> <alias> WHERE <alias>.<attr> == <outer>.<attr> [AND ...])
SELECT <items> FROM <table> WHERE <expr> [NOT] IN (SELECT <attr> FROM <table> [WHERE ...])
SELECT <items> FROM <table> WHERE <expr> [NOT] IN (<value>, <value>, ...)
```

A join **pairs** rows and brings the other table's columns along. `EXISTS` and `IN` only
**ask a question** about the other table: they filter the rows, contribute no column, and
keep each row once however many rows the subquery matches. So the result is shaped exactly
like the same query without them, and nothing else in the statement has to change.

```sql
-- Held jobs that never actually ran.
SELECT ClusterId, ProcId, HoldReason FROM jobs
 WHERE JobStatus == 5
   AND NOT EXISTS (SELECT 1 FROM epoch_history e WHERE e.GlobalJobId == jobs.GlobalJobId);

-- Jobs belonging to users who are over their priority.
SELECT ClusterId, Owner FROM jobs
 WHERE Owner IN (SELECT Owner FROM users WHERE Priority > 100);

-- Machines running a job of alice's.
SELECT Name FROM machines m
 WHERE EXISTS (SELECT 1 FROM jobs j WHERE j.GlobalJobId == m.JobId AND j.Owner == "alice");
```

Inside the subquery a bare attribute name is the **subquery's**; a reference to the outer row
is written with the outer table's alias, which defaults to its own name (`jobs.GlobalJobId`
above). SQL would resolve an unmatched bare name outward; this does not, because ClassAd rows
are heterogeneous and a typo would silently become a correlation.

A subquery that names **one value** is written where that value goes, and is folded into the
predicate before the outer read happens — so the scan sees an ordinary constraint:

```sql
-- Jobs asking for more memory than the average completed job used.
SELECT ClusterId, RequestMemory FROM jobs
 WHERE RequestMemory > (SELECT AVG(MemoryUsage) FROM history);
```

It has to be an aggregate (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`), which yields exactly one row
whatever the table holds, and it may not read the outer row — that would name a different
value per row, which is a per-row aggregate rather than a constant. An aggregate over nothing
is `undefined`, and a comparison against it holds for no row.

`IN` also takes a plain list — `WHERE JobStatus IN (1, 5)` — which is ClassAd's
`member(JobStatus, {1, 5})` written the SQL way. Both forms are read as a whole conjunct of
`WHERE`, joined to the rest with `AND`; inside parentheses, in a projection or as one arm of
an `OR`, write `member(...)` yourself.

### Undefined

These follow ClassAd's reading, not SQL's three-valued logic, and the difference is visible:

- A row whose own correlation key is **undefined** matches nothing, so `EXISTS` drops it and
  `NOT EXISTS` keeps it. **The two partition the table** — a job with no `ClusterId` *is*
  reported by a `NOT EXISTS` as a job that never ran.
- An undefined value in the **subquery's** column contributes nothing to the set, so `NOT IN`
  keeps the rows that are not in what remains. SQL would return no rows at all, because the
  set contains a `NULL`.

### What is not supported

An aggregate, `LIMIT` or `ORDER BY` inside an `EXISTS`/`IN` subquery; a correlation on
anything but one equality; a condition inside a negated subquery that reads only the outer
row (`NOT EXISTS (... AND jobs.Owner == 'alice')` means "`Owner` is not alice **or** nothing
matched", so write it outside the subquery where it says what it looks like); a correlated
scalar subquery; a subquery in a projection or in an
`UPDATE`/`DELETE`; an `EXISTS`/`IN` as one arm of an `OR`; and `WITH`. Each is refused with
the reason and, where there is one, the spelling to use instead. For `FROM (SELECT ...)` see
[derived tables](#derived-tables--a-select-in-the-from-clause) below.

### Where it runs

`EXPLAIN` names the arm. The predicate is normally sent to the store as a semi or anti join,
where neither table's rows cross the wire. When the store cannot take it — an older server,
`AS OF`, or a read inside a transaction — the subquery's key column is read and inlined into
the outer constraint instead, up to a cap (`HTCONDORDB_MAX_IN_LIST`-equivalent
`MaxInListValues`, default 1000), which is about where the two stop being worth swapping.
Past the cap the query is refused rather than quietly degrading to a full scan carrying a
very large constraint. Both arms return the same rows.

A **grouped** query goes to the store as the same semi join plus its reduction, so one row
per group comes back and the cap never applies: the key set is not shipped at all. That needs
every group column and aggregate argument to be a plain attribute, since the store evaluates
them against the joined row; an expression, or a `FILTER (WHERE ...)` on an aggregate, falls
back to the inlined constraint and the single-table aggregate, which is capped as above.

## Derived tables — a SELECT in the FROM clause

```
FROM ( SELECT ... ) [AS] <name>
```

A derived table is a `SELECT` used where a table name goes, named so the outer statement can
refer to its columns. The name is required: a derived table has none of its own.

```sql
SELECT Owner FROM (SELECT Owner, JobStatus FROM jobs WHERE JobStatus == 5) recent
  WHERE Owner == 'alice';

SELECT j.Owner FROM jobs j
  JOIN (SELECT ClusterId FROM epochs WHERE Restarts > 0) restarted
    ON j.ClusterId == restarted.ClusterId;
```

- **It is merged into the statement that reads it**, rather than run separately: the two
  filters are combined, the columns renamed, and what runs is the single query you would have
  written by hand. Nothing is held in memory, and `EXPLAIN` shows the merged plan because that
  is what executes. A derived table used as a join side reaches the store exactly as a plain
  joined table does.
- **It exposes only the columns it selects.** Naming anything else is an error where you wrote
  it, rather than an undefined value in the output. `SELECT *` exposes whatever the inner
  table carries.
- **A column that is not a plain attribute needs `AS`**, since the outer statement refers to it
  by name: write `SELECT ClusterId * 2 AS doubled`, not the expression alone.
- **Its own `ORDER BY` is dropped**, because a derived table is a relation and the outer
  statement's ordering is what survives. Order the outer statement instead.
- **On the nullable side of a `LEFT JOIN`**, its filter applies before the pairing, so outer
  rows that match nothing are still returned — the same as writing the condition in `ON`.

A derived table that **aggregates, groups, is `DISTINCT`, has a `LIMIT` or a window function,
is itself a join or a `UNION`, carries a subquery predicate, or reads `AS OF`** cannot be
merged, because its row set depends on its own boundary: combining the outer filter into it
would filter a different set of rows than you wrote. Each is refused by naming the clause
responsible. Run it as its own statement, or define it as a materialized view and select from
that.

## UNION — stacking two results

```sql
SELECT <items> FROM <table> [WHERE ...]
UNION [ALL]
SELECT <items> FROM <table> [WHERE ...]
[ORDER BY ...] [LIMIT n]
```

A union **stacks** rows; a join **pairs** them. "One user's live jobs plus their completed
ones" is a union, because a job is in the queue or in history, never both:

```sql
SELECT 'live' AS src, ClusterId, Owner FROM jobs    WHERE Owner == "alice"
UNION ALL
SELECT 'done' AS src, ClusterId, Owner FROM history WHERE Owner == "alice"
ORDER BY ClusterId;
```

The literal column is the SQL idiom for saying which branch a row came from.

- **Rows are ClassAds**, so `SELECT * FROM jobs UNION ALL SELECT * FROM history` works even
  though the two tables carry different attributes: the column set is the union of what the
  branches carry, and a row from a branch lacking an attribute shows `undefined` rather than
  shifting the columns.
- **Named columns match by position**, and the first branch's headers name the output. A
  branch selecting a different number of columns is refused, as is mixing `SELECT *` with
  named columns. Every branch reports under those headers in every format, carrying the
  values its items evaluated to, whatever each branch calls its own columns.
- **`UNION` de-duplicates, `UNION ALL` does not.** De-duplication compares rendered rows, so
  two `undefined` values count as alike — matching SQL's `DISTINCT`, which treats `NULL`s as
  alike, rather than `==`, under which `undefined == undefined` is undefined. The two forms
  may not be mixed in one chain.
- **`ORDER BY` and `LIMIT` apply to the whole union**, not to the branch they follow, and
  may not appear on an earlier branch.
- Each branch is an ordinary `SELECT` with its own pushdowns, and may itself be a `JOIN` or
  carry a subquery predicate. A branch chooses its own arm, so one branch may pair in the
  store while another scans; `EXPLAIN` describes each branch under its own heading.

`INTERSECT` and `EXCEPT` are not supported.

## Window functions — ranking rows within a partition

```sql
SELECT <items>, <FUNC>() OVER ([PARTITION BY <cols>] ORDER BY <terms>) [[AS] alias]
FROM <table> [WHERE ...]
[QUALIFY <expression>]
[ORDER BY ...] [LIMIT n]
```

"The five most recent jobs for every owner" has no other spelling here. `GROUP BY` collapses
each owner to a single row, and `LIMIT` cuts the result as a whole rather than per owner — so
without a window the query becomes one `SELECT` per owner. A ranking window numbers the rows
**within** each partition and leaves them as rows; `QUALIFY` then keeps the first few of every
one, in a single pass:

```sql
SELECT Owner, ClusterId, QDate,
       ROW_NUMBER() OVER (PARTITION BY Owner ORDER BY QDate DESC) AS n
FROM jobs
QUALIFY n <= 5
ORDER BY Owner, n;
```

- **Three functions**, taking no arguments and differing only on ties:

  | function | a four-row partition whose 2nd and 3rd rows tie | |
  |---|---|---|
  | `ROW_NUMBER()` | 1, 2, 3, 4 | always distinct |
  | `RANK()` | 1, 2, 2, 4 | ties share a number, and skip the ones they consumed |
  | `DENSE_RANK()` | 1, 2, 2, 3 | ties share a number, and the next is the next integer |

- **`ORDER BY` inside `OVER` is required.** SQL permits leaving it out, but then the numbering
  follows whatever order the rows arrived in, and the same query over the same data can answer
  differently each time. Its terms are columns or expressions, each `ASC` (default) or `DESC`,
  and need not be selected — `ORDER BY QDate DESC` ranks by a `QDate` the output never shows.
- **`PARTITION BY` is optional**; without it the whole result is one partition, which is how to
  ask for the overall top N by a computed order. Its columns need not be selected either.
- **`QUALIFY` filters on the window column**, and only on window columns — it is to a window
  what `HAVING` is to an aggregate. `WHERE n <= 5` is what everyone reaches for first and is
  not legal SQL (`WHERE` chooses rows before the numbering exists); here it would also be
  evaluated by the store, which knows no attribute `n`, so the query would quietly return
  nothing. It is refused with a pointer to `QUALIFY` instead. A condition on the rows
  themselves still belongs in `WHERE`, where the store applies it before the rows are fetched.
- **The ranking is computed client-side, and `LIMIT` is not pushed to the server.** A
  server-side cap would truncate the rows *before* they were ranked, making the answer a
  ranking of an arbitrary prefix. So every row matching `WHERE` crosses the wire (projected to
  the attributes the query names — `.explain` shows which). Narrow a windowed query with
  `WHERE`, not with `LIMIT`.
- **The statement's own `ORDER BY` and `LIMIT` apply last**, after the numbering and after
  `QUALIFY`, so `ORDER BY n` sorts by the window column. In a windowed query they may only
  name selected columns.
- **Not combinable** with aggregates or `GROUP BY` (a window is per row; an aggregate collapses
  rows), with `SELECT *` (project explicit columns), or with `JOIN`.
- **No frame clause and no aggregate or offset windows** — `SUM(x) OVER (...)`, `LAG`, `LEAD`
  and `NTILE` are not supported. A running total is better expressed as a continuous-aggregate
  view or a Grafana transform.

## Full-text search

Text attributes -- `HoldReason`, `Cmd`, `Args`, `LastRemoteHost` -- are searched by word:

```sql
SELECT ClusterId, HoldReason FROM history
  WHERE MATCH(HoldReason) AGAINST ('memory limit');
SELECT ClusterId FROM history WHERE MATCH(Cmd, Args) AGAINST ('"run_42" csv');
SELECT ClusterId FROM history WHERE MATCH(*) AGAINST ('e2340 -quota');
```

`MATCH(a) AGAINST ('q')` is the ClassAd call `textMatch(a, "q")`, `MATCH(a, b)` is
`textMatch({a, b}, "q")`, and `MATCH(*)` is `textMatchAll("q")`. The functions can be written
directly, and work anywhere an expression does.

**Words.** A word is a run of letters and digits, compared case-insensitively, so
`/home/alice/run_42.sh` holds `home`, `alice`, `run`, `42` and `sh`. Words longer than 64
bytes are compared on their first 64.

**Queries.** Every term must match:

| term | matches |
|---|---|
| `memory` | the word appears |
| `mem*` | some word begins with `mem` |
| `"gone over"` | the words appear together, in that order, in one attribute |
| `run_42` | same as `"run 42"`: a term that splits into several words is a phrase |
| `-quota` | the term must not match |

A query with no term that must match (`-quota` alone) matches nothing. `IN BOOLEAN MODE` is
accepted and changes nothing; MySQL's natural-language mode is refused.

**What is searched.** `MATCH(a, b)` searches the values of `a` and `b`, evaluated, so an
attribute holding an expression is searched by what it evaluates to; a list contributes its
string elements. `MATCH(*)` searches every attribute whose value is a string literal, as stored
(expressions, including a parenthesized string, are not evaluated), and leaves out the private attributes (`ClaimId`,
`Capability`, `_condor_priv*`, ...).

### Text indexes

Without an index a text search reads every row. An index records which rows hold each word:

```sql
CREATE TEXT INDEX ON history (HoldReason);   -- one attribute
CREATE TEXT INDEX ON history (Cmd, Args);    -- several, searched together
CREATE TEXT INDEX ON history (*);            -- every string attribute, for MATCH(*)
DROP TEXT INDEX ON history (Cmd, Args);
```

`FULLTEXT` is accepted for `TEXT`. In the shell, `.addindex [table] text <attr>[, ...]` and
`.dropindex [table] text <attr>[, ...]` do the same.

- `MATCH(a, b)` uses the indexes that between them hold `a` and `b`: an index on `(Cmd, Args)`
  also serves `MATCH(Cmd)`, and indexes on `(HoldReason)` and `(Cmd, Args)` together serve
  `MATCH(HoldReason, Cmd)`.
- `MATCH(*)` uses only the `(*)` index.
- An index narrows the rows read; every row it returns is checked against the query, so
  results are the same with or without one. A phrase, a `-term` and a row whose attribute is
  an expression are all decided by that check.
- An attribute encrypted at rest is not indexed: rows carrying one are always checked.
- Adding an index to a large archive builds it over the newest data first; older segments are
  read in full until maintenance (or `.reindex`) reaches them.

## MATCH — matchmaking between two tables

`MATCH` is HTCondor bilateral matchmaking, not a join: a request (e.g. a job) and
a resource (e.g. a machine) match when each one's `Requirements` is satisfied with
the other as `TARGET`, ranked by the request's `Rank`.

```sql
MATCH <requestTable> TO <resourceTable>
  [USING (attr, ...)]             -- significant attrs: autocluster identical requests
  [WHERE <request-filter>]        -- which requests to matchmake
  [WHERE TARGET <resource-filter>] -- filter resources (resource side)
  [LIMIT <k>];                    -- assign only the first k requests (default: all)

-- single request:
MATCH KEY '<key>' IN <requestTable> TO <resourceTable> [LIMIT k];
```

It emits **one row per request**: the best-ranked resource that no earlier request
has already been given, or an empty resource when the request could not be placed.
Assignment consumes resources, so two requests never receive the same one, and each
request's candidate list is computed in full rather than truncated — a later request
may need one ranked past every resource an earlier request claimed. `LIMIT k` bounds
how many *requests* are assigned (the first `k` in scan order), not how many
resources a request is offered. Output columns are `Request`, `Resource`, `Rank`.

The order requests are assigned in is the store's scan order, which is **not** a
priority order. If assignment order matters to you, treat the current behaviour as
unspecified rather than as a guarantee.

Two things make it cheap on real (repetitive) workloads:

- **Requirements pushdown.** The request's `Requirements` prunes candidate
  resources through any covering index (the same index-aware match the negotiator
  uses), so a match visits index candidates, not every resource. The `WHERE
  TARGET` clause (resource side, using `TARGET` — ClassAd's name for "the other
  ad") further filters the ranked matches.
- **Autoclustering (`USING`).** Real pools have thousands of *identical* jobs.
  `USING (attrs)` lists the attributes significant to matchmaking (the request's
  `Requirements`/`Rank` and the request attributes resources examine); requests
  whose significant attributes are textually equal share **one** candidate
  computation — the match runs once per distinct signature and is reused for every
  identical request (HTCondor autocluster semantics, via the store's
  `ProjectionChecksum`). Omit `USING` to match each request individually.

```sql
-- For each of alice's jobs, its best X86_64 machine:
MATCH jobs TO machines WHERE Owner == "alice" WHERE TARGET Arch == "X86_64" LIMIT 1;

-- Request | Resource   | Rank
-- 1.0     | slot1@ep7  | 16
```

It is a dry run: it reports matches, it does not claim/consume resources.

## Formatting and control commands (interactive)

```
.help                 show help
.format <mode>        table (default) | json | classad | classad-new
.dialect <d>          classad (default) | ansi -- how WHERE expressions are read
.output <file>        redirect query output to a file; .output stdout to restore
.quit                 exit
```

The interactive shell has line editing and command history (arrow keys, Ctrl-A/E,
Ctrl-R), persisted to `~/.htcondordb_history`.

`.format json` emits one JSON object per ad (JSONL); `.format classad` /
`classad-new` emit each ad in old / new ClassAd format. Every format answers the
question the `SELECT` asked: a column list serializes one ad per row holding
exactly the columns it named, under the headers the table prints, each carrying
the value its item evaluated to -- so a string that reads as a number stays a
string. `SELECT *` serializes the whole matched ad, which is its projection, and
an aggregate serializes its group rows. One-shot mode takes `-format`:

```sh
htcondordb-cli -format json    -e "SELECT * FROM machines WHERE Cpus >= 8"
htcondordb-cli -format classad -e 'SELECT * FROM jobs WHERE Owner == "alice"'
```

### Site-specific functions

Beyond the built-in ClassAd functions, a site can install its own as sandboxed
WebAssembly modules, and they are then callable in a `WHERE` clause or a `SELECT` item
like any other function. See [User functions](user-functions.md); what you need to know
at the query prompt is that the modules have to be configured for **this** process too,
not only for the daemon, because a `SELECT` item is computed here.

### `.dialect` — which language a WHERE clause is in

A `WHERE` clause is a **ClassAd** expression by default, which is why the full ClassAd
language works in one (`=?=`, `undefined`, `member()`, `regexp()`, `?:`). ClassAd compares
strings **case-insensitively**, so this matches `alice`, `ALICE` and `Alice` alike:

```sql
SELECT Owner FROM jobs WHERE Owner == "alice"
```

The Arrow Flight SQL endpoint cannot read it that way. A client writing `WHERE Owner =
'alice'` means SQL's `=`, which does **not** fold case, so the same text selects different
rows over the two doors — each correct for its reader, with nothing in the results to say
which you got. `.dialect ansi` reads a predicate the way that endpoint does:

```
> .dialect ansi
dialect: ansi
  string comparisons are now case-sensitive, and a predicate this dialect cannot lower
  faithfully is refused. `.dialect classad` to go back.

> SELECT Owner FROM jobs WHERE Owner = 'alice'   -- matches "alice" only
> .dialect classad
```

Use it to check what a Flight SQL or ADBC client will get, without needing one to hand.

**It is deliberately less capable.** The ANSI dialect lowers only what it can prove
equivalent and refuses the rest rather than approximating it, because a half-understood
query returns rows that look right. `WHERE Owner > 'R'` works in the ClassAd dialect and is
refused here: ClassAd's fold-order and SQL's byte-order results are neither a subset nor a
superset of one another, and the stored dictionaries are fold-sorted, so no index could
serve a byte-ordered range anyway. Also refused: inequality on a string column, a negated
string equality, a comparison whose literal cannot be what the column holds, a predicate on
an attribute with no scalar form (a policy expression), and any `JOIN` or set operation —
a bare column there could belong to either table.

What it adds over the default: `IN` and `BETWEEN`, neither of which the ClassAd dialect
parses. `IS [NOT] NULL` is **not** an addition — it is already translated in both dialects and
means the same thing in each.

Column types come from the same derivation the Flight SQL endpoint uses, read fresh per
statement, so an attribute that appeared since the session started is usable immediately.
One-shot mode takes `-dialect`:

```sh
htcondordb-cli -dialect ansi -e "SELECT Owner FROM jobs WHERE Owner = 'alice'"
```

## Diagnostics and index tuning

The shell can introspect the store's storage engine — the hot set, indexes, and
query planner — and manage them:

```
.stats                storage stats (ads, segments, arena/live/dead bytes)
.indexes              configured categorical/value indexes + demand suggestions
.hot                  hot attributes (front-loaded in each ad's hot header)
.suggest              index add/drop suggestions from observed query demand
.slow [table] [n]     costliest query shapes, ranked by total time
.slow reset [table]   clear the aggregation window (needs ADMINISTRATOR or DAEMON)
.explain <expr>       how the planner would run a ClassAd constraint

.addindex value|categorical|text <attr>[, ...]  create an index (needs ADMINISTRATOR or DAEMON)
.dropindex [text] <attr>[, ...]                 drop an index
.reindex                                     rebuild indexes (an archive: every segment)
.addhot <attr>[, ...]                        pin hot attributes
.refreshhot [<sampleMax> <topN>]             recompute the hot set from sampling
```

`.explain` shows the chosen access path (`indexed` / `parallel-scan` /
`serial-scan`), whether evaluation is wire-native (no per-ad ClassAd built), and
per-probe which conjuncts can prune via an index:

```
htcondordb> .addindex value Cpus
value index on Cpus (changed)
htcondordb> .explain Cpus >= 8 && Owner == "alice"
plan:         indexed
wire-native:  true
index-usable: 1 of 2 probe(s)
parallelism:  4 worker(s) over 8 shard(s)
ads:          120000
segments:     6 of 8 answer from the index, 1 ruled out by it, 1 unindexed (scanned in full)
candidates:   ~45600 record(s) from the indexed segments
reason:       index probe on Cpus: 6 of 8 segments answer from postings, ~45600 candidate records; 1 segments ruled out by their index; 1 segments have no index on it and are scanned in full
probes:
  Cpus                 >=   INDEX  (value)  est ~38.0% (~45600 of 120000)
  Owner                ==   scan   (not indexed)
```

For an indexed plan the `segments:` line says how many segments actually carry
the index. An attribute can be listed as indexed while most segments have no
postings for it: an index added to an existing archive is carried back only as
far as the archive's backfill horizon (1 GiB by default), and every older
segment keeps the index it was sealed with. Those segments are counted as
`unindexed` and read in full. `reason:` is the planner's one-line account of the
plan, including why it chose a scan.

For an index-usable probe, `.explain` also shows the planner's **selectivity
estimate** — how many ads the index expects to visit (from the segment indexes'
per-value stats), so you can see which conjunct actually prunes. (It appears once
the relevant segments have built indexes; a brand-new/tiny store may not have
stats yet.)

### `.slow` — which queries cost

`.slow` answers "what are my slowest queries?". The daemon buckets every query
it serves by **shape** — the opcode, the table, a fingerprint of the constraint,
whether a LIMIT was sent, and, for an aggregate, how it groups — and ranks the
buckets by **total** time, because the query worth fixing is usually a cheap one
run constantly rather than one slow outlier.

The fingerprint is the constraint with its literals replaced by `?` and its
attribute names lowercased, taken from the parsed and constant-folded
expression. So `CompletionDate >= 1761300000` and `CompletionDate >= 1729764000`
are one shape, and so are `owner == "a"`, `Owner == "b"` and
`Owner == "a" || Owner == "b" || Owner == "c"`.

Each shape also carries the **slowest actual queries** that matched it. That is
the point of keeping both: in this engine the literal decides the work — a
one-hour window prunes to a couple of sealed segments on their zone maps while a
one-year window reads every one of them, and the two are the same shape. The
bucket says which pattern costs; the exemplar gives you the constraint to paste
into `.explain`.

```
htcondordb> .slow
query shapes (all tables): 18204 queries aggregated over 4h12m, 23 shape(s) tracked
  ordered by TOTAL time -- a cheap query run constantly outranks one slow outlier

#1  QueryRawWire jobs   count 8421   total 12m4s   mean 86ms   max 1.4s   rows 2101340
    where: (completiondate >= ? && owner == ?)
    projection: none -- every attribute of every matched ad crossed the wire
    segments: 101052 scanned, 0 pruned (0% pruned) over 8421 measured instance(s)
    slowest: 1.4s  rows 18420  user alice@example  segments 12/12 scanned  at 09:40:11
      CompletionDate >= 1761300000 && Owner == "alice"
```

Two of those lines are what make the report diagnostic rather than descriptive:
`projection:` says whether the client pulled whole ads instead of projecting
server-side, and `segments:` says how much of the scan the zone maps pruned — which
separates "slow because the window is big" from "slow because nothing pruned".
An ordered top-K (`ORDER BY ... LIMIT`) also skips the segments whose bound on
the order attribute cannot beat the rows already in hand; those are not in the
`segments:` ratio, and an exemplar names them (`segments 3/67 scanned, 64
skipped by order`). `EXPLAIN ANALYZE` reports them as `skipped-by-order=`.

An aggregate (a `GROUP BY`, or any query that reduces rather than returns rows)
is reported with its grouping, because here the grouping decides the work rather
than only the output — a single raw numeric group column is answered from the
columnar blocks, while grouping by an expression, or by a column the accelerator
does not cover, rebuilds every matched record:

```
#2  ArchiveAggregate history   count 288   total 6m2s   mean 1.2s   max 4.1s   groups 11520
    where: (enteredhistorytime >= ?)
    group by: owner, enteredhistorytime/3600   aggregates: count(*), sum(remotewallclocktime)
    segments: 228096 scanned, 0 pruned (0% pruned) over 288 measured instance(s)
    slowest: 4.1s  groups 40  user alice@example  segments 792/792 scanned  tier scan  at 09:41:02
      EnteredHistoryTime >= 1761300000
```

A group column that carries a bucket width prints it after a slash
(`enteredhistorytime/3600` is hourly), and two widths over one attribute are two
shapes: hourly and daily differ by 24x in how many groups come back and often by
which strategy answers. The count beside the duration is **groups**, not rows —
twelve groups can be the product of reading every record in the table — and
`tier` on an exemplar names the strategy that answered it (`index` and
`columnar` read no records; `scan` rebuilt them). There is no `projection:` line,
because an aggregate streams no ads.

Shapes carry no literals and no identities, so any reader may see them.
Exemplars quote the real constraint and name the user who ran it, so they
require DAEMON. `.slow reset` requires ADMINISTRATOR or DAEMON.

Aggregation is on by default and writes nothing to the log; set
`HTCONDORDB_QUERY_STATS = false` to turn it off. It is independent of
`HTCONDORDB_LOG_QUERIES`, which logs every query individually.

Index suggestions come from the store's own demand tracker (it records which
attributes queries filter on) and a sample of live ads, so `.suggest` recommends
exactly the indexes your workload would benefit from. The management commands
(and thus `.addindex`/`.dropindex`/`.reindex`/`.addhot`) require WRITE, so a
read-only connection can observe but not retune.

`.addindex` builds the new index over the existing ads immediately (it reindexes),
so it prunes and reports selectivity right away — not only for future writes. The
index configuration and hot set are **persisted** in the database directory
(`indexcfg.json`), so runtime `.addindex`/`.dropindex`/`.addhot` changes survive a
daemon restart (and the indexes are rebuilt over the loaded ads on open).

### Tables owned by a writer in the daemon

A table that schedd sync, replication or a managed history importer maintains is
read-only to every session (see [Authorization](authorization.md#owned-tables)).
A refused write prints the reason, and — on a DAEMON-authorized session — which
writer owns the table. `.truncate`, `.rotate` and `.retention` on such a table are
sent to the owner over `DBSyncControl` automatically: `.truncate history` wipes
the archive and has schedd sync re-read the history file; a truncate the owner
cannot rebuild from (a job_queue.log table, a replica, an import target) is
refused with what to run instead.

## Loading ads from a collector or schedd

`INSERT` is impractical for real 50-attribute machine/job ads, so the CLI has a
`load` subcommand that ingests the native `-long` ClassAd stream (ads separated
by blank lines) straight from a pipe. Each ad is keyed by `-key` (default `Name`),
and that value is stamped into the row's `Key` attribute so `SELECT`/`UPDATE`/
`DELETE` can address it.

```sh
# Machine ads from the collector into the "machines" table (keyed by Name):
condor_status -long | htcondordb-cli load -table machines

# Job ads from the schedd into "jobs" (keyed by GlobalJobId):
condor_q -global -long | htcondordb-cli load -table jobs -key GlobalJobId

# A mixed stream, auto-routed to a table per MyType (Machine->machines,
# Job->jobs, Scheduler->schedulers, ...), auto-creating tables:
condor_status -any -long | htcondordb-cli load -auto
```

`-table <name>` sends every ad to one table (created if absent); `-auto` routes
each ad to a table named for its `MyType` (lowercased and pluralized). With
neither, ads go to the default `ads` table. The summary reports the per-table
counts. Then query:

```sh
htcondordb-cli -e "SELECT Name, Cpus, Memory FROM machines WHERE Cpus >= 8"
htcondordb-cli -e 'SELECT COUNT(*), AVG(Memory) FROM machines WHERE Arch == "X86_64"'
```

Ads without the chosen key attribute are skipped (reported in the summary). The
load commits per table in batches; use `-key` to match the ad type (`Name` for
machine/daemon ads, `GlobalJobId` or another unique attribute for jobs).

For mirroring a live schedd automatically (rather than a one-shot load), see
[Schedd sync mode](schedd-sync.md).

## Quarantining archive segments that repeat records

`htcondordb-cli quarantine-copies` finds the segment files of an archive table
whose every record also exists in another segment that is kept, and moves them
under the archive's `quarantine/` directory, where the store does not load
them. Records are matched by the attributes given with `-identity`; there is
no default. It reads the files directly and takes the daemon's lock on the
database directory (`htcondordb.lock`), so htcondordb must be stopped. It is a
dry run unless `-apply` is given.

```sh
# the audit archive written by htcondor-auditd
htcondordb-cli quarantine-copies -table audit -identity Source,StreamId,Seq,Type
htcondordb-cli quarantine-copies -table audit -identity Source,StreamId,Seq,Type -apply

# move the segments a manifest lists back
htcondordb-cli quarantine-copies -restore <manifest> -apply
```

`-dir` names the database directory; the default is `HTCONDORDB_DIR`, else
`$(SPOOL)/htcondordb`, read from the configuration as the daemon reads it, as
is the encryption-at-rest configuration (`HTCONDORDB_ENCRYPT_AT_REST`,
`HTCONDORDB_ENCRYPT_ATTRS`, the pool signing keys). For a daemon started with
`-local-name <name>`, pass the same `-local-name <name>`.

A segment is kept when:

- it cannot be read, is damaged, or holds no records;
- any of its records does not decode, is not a whole ad, is superseded, or is
  in the system keyspace;
- any of its records lacks an identity attribute, or has one whose expression
  is not a string, integer, real or boolean literal (a number may have a leading
  minus); expressions are not evaluated;
- one of its identities is held by no other kept segment that read cleanly, or
  by none as many times as it occurs in this one;
- it is its shard's write target.

The remaining segments are considered lowest file number first; each is
quarantined only if each identity in it is held, at least as many times, by
some other clean segment that is still kept; different identities may be held
by different segments. The plan is then checked again from
scratch: every identity must remain in a kept segment, and every identity of a
quarantined segment in one clean kept segment at least as many times.

The output lists every segment with its file number, record count, sequence
range, verdict and reason; the records scanned, the distinct identities, and
the records left after quarantine, with the difference broken down; counts per
value of the first two identity attributes; and the moves.

Nothing moves while a kept segment names a compression dictionary that
`dicts/` does not hold.

With `-apply`, a manifest (`quarantine/copies-<time>.json`) listing every move
and the dictionaries the moved segments are written under is written and
synced before anything moves, and updated afterwards. After the moves, still
holding the lock, the archive is read again and checked against the first read
alone: every identity must still be present, in one segment as many times as
any segment held it before, and the record count must equal the plan's. If not, the segments are moved back, the manifest is marked
`failed`, and the command exits non-zero.

`-restore <manifest>` moves the segments it lists back, with their sidecars; it
is also a dry run unless `-apply` is given. It moves back only what is still
under `quarantine/`, so a restore can be run again after an interrupted
quarantine or restore. It moves nothing if a file is both under `quarantine/`
and in place, or in neither. A dictionary the daemon moved to `dicts/attic/`
while the segments were away is moved back to `dicts/`.
