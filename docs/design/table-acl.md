# Design sketch: table privileges and row-level security, managed in SQL

**Status:** phases 0 and 1 (§15) are built; phase 2 is built except as §17 lists; phase 3 is not.
**Problem owner:** "setting table owners and read/write/decrypt permissions programmatically in
addition to config file. Seems like all these rules are going to be fiddly for a human to get
right." Review direction: lay the ACLs out the way PostgreSQL does.
**Grounded in** `server/owners.go`, `server/owner_identity.go`, `server/server.go`
(`ServeOptionsFor`, `serveOptionsFor`), `cmd/htcondordb/{tableowners,schedulecontrol,
userfunccontrol}.go`, `schedule/trust.go`, `repl/{sql,schedule,exec}.go`,
`flightsvc/{session,analytic}.go`, `ha/consistent/{control,fsm}.go`,
`ha/leaderfollower/replicator.go`, and classad's `dbrpc/{server,table_gate,authz,errors,frameext,
protocol_version}.go` and `db/encrypt.go` at v0.54.1.
**Siblings:** [authorization.md](../authorization.md) (what exists),
[stored-user-functions.md](stored-user-functions.md), [ha.md](../ha.md),
[federation.md](../federation.md).

## 1. What exists, and what is missing

Access is decided in two places today.

**Per connection, once.** `effectiveLevel` picks READ, WRITE, ADMINISTRATOR or DAEMON from
`ALLOW_*`/`DENY_*` and the credential's bounding set. `serveOptionsFor` turns that into
`dbrpc.ServeOptions`: `ReadOnly` below WRITE, `IncludePrivate` only at DAEMON. Private stripping
is per connection: every table, every ad, the same answer.

**Per table, for writes only.** `TableOwners` (one registry, several owners) backs
`ServeOptions.TableWritable`, which `dbrpc` consults through `tableWriteTarget` for every
mutating opcode. An owner is either an in-process writer (schedd sync, federation, replication,
schedules, history import) or, through `HTCONDORDB_TABLE_<NAME>_OWNER`, a list of identities
matched as `ALLOW_WRITE` user entries. A refusal carries the `read-only table "<T>"` prefix, which
every client maps to `dbrpc.ErrTableReadOnly`.

**Where SQL runs.** The SQL dialect is parsed by the client: `repl` (htcondordb-cli, capi, the
Grafana plugin) translates each statement into `dbrpc` operations whose filters are ClassAd
expressions. `dbrpc` carries no SQL text. The one server-side parser is the Arrow Flight SQL
endpoint, which accepts only `SELECT` (`flightsvc/analytic.go`). Statements that the daemon must
decide rather than the store already exist: `CREATE SCHEDULE`/`DROP SCHEDULE` are parsed by
`repl` and carried to the daemon on `DBScheduleControl` through `ExecConfig.ScheduleControl`.
There is no `CREATE FUNCTION`; stored user functions are managed by `htcondordb-cli function`
over `DBUserFuncControl`. `ALTER TABLE` today supports only `ADD`/`DROP PRIMARY KEY`.

Missing:

- any per-table read rule: every READ session reads every table;
- row-level scoping, for reads or writes;
- per-table private-attribute visibility (`encrypt.set` chooses *what* is sealed, DAEMON-only;
  *who* sees sealed values is fixed at DAEMON);
- any way to set ownership except a config line on the htcondordb host;
- any way to ask "what can identity X do to table Y, and why";
- any way for a service to read on behalf of an end user and be confined to that user's rows.

**The driving cases.** htcondor-iri keeps eight `iri_*` tables. Its package ships
`HTCONDORDB_TABLE_IRI_*_OWNER = condor@$(UID_DOMAIN)` for each. A host whose config was written by
hand, or whose htcondordb runs on a different machine from the package, misses them, and the
tables are writable by any WRITE identity. `iri_metrics` holds per-user rows (`Kind ==
"userhour"`, `User`) beside instance totals, and every READ identity reads all of them. Second,
web portals (htcondor-api, htcondor-iri's web UI, Grafana) read as one service identity and
must answer each end user with only that user's rows.

## 2. The model, after PostgreSQL

| PostgreSQL | htcondordb |
|------------|------------|
| role | a principal: an identity entry matched like an `ALLOW_*` user entry (§3), or `PUBLIC` |
| table owner | `Owner`: an entry list; from config, an in-process writer, or SQL |
| `GRANT`/`REVOKE` table privileges | the same statements, privileges `SELECT INSERT UPDATE DELETE` plus `DECRYPT` |
| superuser / `BYPASSRLS` | a DAEMON-level session (not acting for anyone, §7) |
| row-level security, `CREATE POLICY` | the same statements; expressions are ClassAd (§5.2) |
| `SET ROLE`, `current_user`/`session_user` | the same, phase 2 (§7) |
| `pg_class.relacl`, `pg_policies` | virtual tables `htcondordb_acl`, `htcondordb_policies` (§10) |

Two layers decide every request, in this order:

1. **The level** from `ALLOW_*`, unchanged. The ACL only narrows it: a privilege never raises a
   session's level. A `SELECT` grant to an identity without `ALLOW_READ` reads nothing; an
   `INSERT` grant to one without `ALLOW_WRITE` writes nothing; an owner still needs
   ADMINISTRATOR for `truncate`. The one exception is `DECRYPT`, which grants what only DAEMON has
   today and so only DAEMON may grant it.
2. **The table's ACL**: ownership, privileges, row-level security.

### 2.1 The default ACL

A table with no stored ACL has a *default* one, and it is today's behaviour expressed as grants,
the way PostgreSQL's `acldefault` stands in for a null `relacl`:

| Table | Default |
|-------|---------|
| unowned | `PUBLIC`: `SELECT, INSERT, UPDATE, DELETE` |
| owned through config or SQL | owner: all; `PUBLIC`: `SELECT` |
| owned by an in-process writer | `PUBLIC`: `SELECT`; no session writes rows (unchanged) |
| unowned materialized view | `PUBLIC`: `SELECT`; its rows come from its base |

PostgreSQL's default gives `PUBLIC` nothing; here it gives `PUBLIC` what every session has now,
so nothing changes until someone acts. The first `GRANT` or `REVOKE` on a table stores its ACL by
copying the default and applying the change. A config owner's entries are not copied: its rights
come from the config while it names it, so a config entry list or pattern never becomes a stored
principal. To make a table private:
`REVOKE ALL ON iri_secrets FROM PUBLIC`.

`PUBLIC` means every session `ALLOW_*` admits, authenticated or not. A named entry never matches
an unauthenticated session.

### 2.2 How a request is decided

For a session at level L, connected as S, acting as A (A = S unless §7 applies), on table T:

**Read.**
1. L is DAEMON and A = S: every row, private attributes included. Followers, raft members and
   the replication surface depend on this.
2. A holds no `SELECT` on T: refused, `not readable table "<T>"`.
3. Row-level security is on for T and A is subject to it (§5.5): the rows the `SELECT` policies
   admit.
4. Otherwise every row.

**Private attributes.** Visible when step 1 applies, or A holds `DECRYPT` on T, on the rows step
3 or 4 admitted.

**Row writes.** L ≥ WRITE (unchanged). An in-process-owned table refuses as today. Otherwise A
needs the privilege for the operation (§4.3), and row-level security checks the rows (§5.4).

**DDL and data removal** (`CREATE`/`DROP`, `truncate`, `rotate`, `retention.set`, restore,
convert-to-memory, `ALTER ... PRIMARY KEY`): not grantable, as in PostgreSQL. L as today, and on
an owned table A must match `Owner`. On an unowned table with stored privileges L must be
ADMINISTRATOR or DAEMON: dropping and re-creating the table would otherwise discard its rules.

**ADMINISTRATOR** is not a superuser. It is subject to privileges and policies like any
non-DAEMON session, and it may change any table's ACL (§4.2), so its access is always explicit
and audited.

### 2.3 When a change applies

Levels are decided at connect time. ACL decisions are not: the gates read a lock-free snapshot of
the registry on every request, as `TableOwners.WriteGate` does now. A change applies to the next
request on an existing connection. A query already streaming finishes under the rights it started
with. A watch on a table whose ACL or policies changed ends with the error
`access to table "<T>" changed`; the client re-opens it under the new rules.

## 3. Principals and identity matching

A principal in a statement is one of:

- a single-quoted identity, `'user@domain'`, matched as `HTCONDORDB_TABLE_<NAME>_OWNER` entries
  are, by `identityMatcher` (`server/owner_identity.go`): an `authz.Policy` whose only setting is
  `ALLOW_WRITE = <entry>`. The match ignores case. Config entries may also use `*` globs and an
  optional `/host` part;
- `PUBLIC`;
- `CURRENT_USER` or `SESSION_USER`, resolved to the exact identity when the statement runs;
- `GROUP '<name>'`, reserved for phase 3 (§15). The AP's SCIM groups are placementd projects
  (golang-htcondor `design_notes/AP_SCIM.md`); a group principal would match an identity whose
  account lists that project.

Entries never name levels (`DAEMON`, `ADMINISTRATOR`): levels come from `ALLOW_*`. The
per-connection match cache the write gate keeps is shared by every privilege. Entries match without
regard to case, so `GRANT` and `REVOKE` find an existing grant to an entry whatever case it was
written in. A stored owner, a claimer and a grantee are each one identity, `user@domain`, with no
entry list, `/host` part, bare host or network, or pattern (`*`, `?`, `[`): stored entries are
joined into one `ALLOW_WRITE` policy, where any of those would match identities the statement did
not name. `REVOKE` accepts any entry. Config owners keep the full entry syntax.

## 4. Privileges and ownership in SQL

### 4.1 Statements

```sql
GRANT  privilege[, ...] ON [TABLE] <table>[, ...] TO   principal[, ...]
REVOKE privilege[, ...] ON [TABLE] <table>[, ...] FROM principal[, ...]
    privilege := SELECT | INSERT | UPDATE | DELETE | DECRYPT | ALL [PRIVILEGES]

ALTER TABLE <table> OWNER TO principal[, ...]
ALTER TABLE <table> OWNER TO SESSION_USER          -- the claim, §8
ALTER TABLE <table> OWNER TO NONE                  -- release
```

`ALL` is `SELECT, INSERT, UPDATE, DELETE`; `DECRYPT` is always named on its own. `GRANT` and
`REVOKE` are new top-level keywords for `repl`'s `parseStatement`; `OWNER` is a new action beside
`ADD`/`DROP` in `parseAlter`. Table names are identifiers as elsewhere.

### 4.2 Who may run them

| Statement | Who |
|-----------|-----|
| `GRANT`/`REVOKE` `SELECT INSERT UPDATE DELETE` | T's owner, ADMINISTRATOR, DAEMON |
| `GRANT`/`REVOKE DECRYPT` | DAEMON (the level of `encrypt.set`) |
| `ALTER TABLE ... OWNER TO <principal>` | ADMINISTRATOR, DAEMON |
| `ALTER TABLE ... OWNER TO SESSION_USER` on an unowned name | WRITE, allowed by the claim knobs (§8) |
| `ALTER TABLE ... OWNER TO NONE` | T's owner, ADMINISTRATOR, DAEMON |
| RLS and policy statements (§5) | T's owner, ADMINISTRATOR, DAEMON |

`ALTER TABLE ... OWNER TO` moves the old owner's stored privileges to the new owner, as
PostgreSQL's does, except `DECRYPT`: only DAEMON grants it, so it moves only when DAEMON or local
root makes the transfer, and otherwise ends with the old owner's ownership.

An owner must also be at WRITE. With `HTCONDORDB_TABLE_<NAME>_ACL_LOCKED = true` only
ADMINISTRATOR and DAEMON may change T's ACL. A DAEMON-level session, and a session authenticated
by FS on the htcondordb host as root (uid 0, not the daemon's own account), may always run every ACL statement
on every table, locked or not. No `WITH GRANT OPTION`: only owners and operators grant.

A refused statement changes nothing. Errors carry a stable code (`NotOwner`, `ConfigControlled`,
`DaemonOwned`, `Locked`, `RevisionMismatch`, `ClaimNotAllowed`, `NotFinalized`, `BadPolicy`,
`Unsupported`) beside the text.

### 4.3 What each privilege covers

`dbrpc` writes are per key, inside a transaction bound to one table. At `Commit` the server knows
each key's pre-image, so:

| Operation | Privilege |
|-----------|-----------|
| a key that does not exist is written (`NewClassAd`, batch and wire forms), `ArchiveAppend` | `INSERT` |
| an existing key is replaced or changed (`NewClassAd`, `SetAttribute`, `DeleteAttribute`) | `UPDATE` |
| `DestroyClassAd`, `DeleteWhere` with no constraint (`true`) | `DELETE` |
| `DeleteWhere` with a constraint | `DELETE` and `SELECT`, as PostgreSQL's `DELETE ... WHERE` |
| server-side `INSERT ... SELECT` | `INSERT`, plus `UPDATE` when its `PRIMARY KEY` replaces rows |
| every read opcode | `SELECT` |
| `CREATE VIEW` | `SELECT` on its base table |
| a read through a view | `SELECT` on the view and on its base table |

`repl`'s `UPDATE` and `DELETE` first read the matching keys, so through SQL they also need
`SELECT`, as in PostgreSQL when a `WHERE` clause reads the table.

## 5. Row-level security

### 5.1 Statements

```sql
ALTER TABLE <table> {ENABLE | DISABLE} ROW LEVEL SECURITY
ALTER TABLE <table> [NO] FORCE ROW LEVEL SECURITY

CREATE POLICY <name> ON <table>
    [AS {PERMISSIVE | RESTRICTIVE}]
    [FOR {ALL | SELECT | INSERT | UPDATE | DELETE}]
    [TO principal[, ...]]
    [USING (<expr>)]
    [WITH CHECK (<expr>)]
ALTER POLICY <name> ON <table> [TO principal[, ...]] [USING (<expr>)] [WITH CHECK (<expr>)]
DROP POLICY <name> ON <table>
```

Defaults are PostgreSQL's: `PERMISSIVE`, `FOR ALL`, `TO PUBLIC`. `FOR SELECT` and `FOR DELETE`
take only `USING`; `FOR INSERT` only `WITH CHECK`. A policy name follows the schedule-name rule
(letters, digits, `_`) and is unique per table. `ALTER POLICY` replaces in one step, so there is
no window between a `DROP` and a `CREATE`.

Example, iri's per-user rows:

```sql
-- iri owns iri_metrics after its claim (§8), so PUBLIC already holds only SELECT
ALTER TABLE iri_metrics ENABLE ROW LEVEL SECURITY;
CREATE POLICY instance_totals ON iri_metrics FOR SELECT USING (Kind != "userhour");
CREATE POLICY own_rows ON iri_metrics FOR SELECT USING (same_user(User, current_user()));
```

### 5.2 Policy expressions are ClassAd expressions

A policy expression is a ClassAd expression, evaluated by the store's engine against the row.
Reasons:

- the server only ever evaluates ClassAd: every filter `dbrpc` carries is one, and the planner's
  index extraction works on ClassAd conjuncts, so a policy joins the request's constraint with
  no translation on the server;
- `WHERE` in this dialect is already ClassAd by default, so a policy reads like a query;
- an SQL expression language on the server would mean a second evaluator to keep identical.

The expression is parsed by the same `parseWhere` path as a `WHERE` clause, in the session's
`.dialect`: an `ansi` session's SQL spellings (`=`, `<>`, `AND`, `IS NULL`, single-quoted strings,
`CASE`) are translated as in a query. `parseWhere` already refuses subqueries outside a `SELECT`.
The record stores the canonical ClassAd text, the text as written, and the dialect, as a schedule
records its dialect. The daemon re-parses the ClassAd text and validates it (§5.6); the client's
parse is a convenience.

A row is admitted when the expression evaluates to boolean `true`. `undefined`, `error` and
non-booleans admit nothing, as in a `WHERE`.

### 5.3 Identity functions

| Function | Value |
|----------|-------|
| `current_user()` | the acting identity `user@domain` (§7), no host part; `undefined` if unauthenticated |
| `session_user()` | the connected identity; equal to `current_user()` until phase 2 |
| `current_user_name()`, `current_user_domain()` | the two parts of `current_user()` |
| `same_user(a, b)` | HTCondor's comparison (`authz.SameUser`): user part case-sensitive, domain case-insensitive; `false` unless both are strings of that form |
| `in_group('<name>')` | reserved, phase 3 |

ClassAd string `==` ignores case, and `=?=` compares both parts case-sensitively; `same_user` is
the comparison HTCondor uses for fully qualified users and is the one to write.

**Binding.** When the server binds a policy for a request it substitutes the identity values as
literals, so `same_user(User, current_user())` reaches the planner as
`same_user(User, "alice@example.org")`. The bound form is cached per (policy revision, acting
identity). The scalar registry's append-only rule (stored-user-functions.md §3) is untouched:
these are built-ins resolved at bind time, not registered functions.

### 5.4 Combination and what each command checks

Policies combine as in PostgreSQL: for each command, the permissive policies that apply to A are
OR'd, the restrictive ones AND'd, and a row needs at least one permissive policy to pass. With
row-level security on and no permissive policy for a command, that command sees or changes no
rows. We keep both kinds: restrictive policies are how a site layers a rule ("never rows with
`Hidden`") over a service's own policies, and the combination is one boolean expression.

For a write the server judges each key at `Commit`, pre-image O, post-image N:

| Operation | Rows it may touch (`USING`) | Rows it may produce (`WITH CHECK`) |
|-----------|-----------------------------|------------------------------------|
| read | O passes `SELECT` policies | — |
| insert | — | N passes `INSERT` policies |
| update | O passes `UPDATE` and `SELECT` policies | N passes `UPDATE` `WITH CHECK` (its `USING` when omitted) |
| delete | O passes `DELETE` and `SELECT` policies | — |

`DeleteWhere` and server-side `INSERT ... SELECT` conjoin the `USING` side into their constraint,
so rows that fail it are skipped, as PostgreSQL skips rows its `UPDATE` cannot see. An explicit
key write whose O fails `USING`, or whose N fails `WITH CHECK`, fails the whole commit; nothing in
it is applied. The refusal uses the `read-only table "<T>"` prefix with the sub-reason
`row-level security: policy "<name>"`, so existing clients see `ErrTableReadOnly` and new clients
can tell it apart (`ErrRowPolicy`).

### 5.5 Who is subject

- **DAEMON** (not acting) bypasses row-level security, as a PostgreSQL superuser or `BYPASSRLS`
  role does. Replication, raft and in-process writers are unaffected.
- **The table owner bypasses its own policies unless `FORCE ROW LEVEL SECURITY`**, as in
  PostgreSQL. A service that owns a table writes and reads every row of it without a policy
  naming itself; `FORCE` is there for an owner that wants to be held to its own rules. A service
  acting for a user (§7) is not the owner for that request: `current_user()` is the user.
- **Everyone else**, ADMINISTRATOR included.

### 5.6 Rules for a policy expression

Checked at `CREATE`/`ALTER POLICY`, and again when a stored policy is loaded:

- **Pure and deterministic.** Built-in ClassAd functions that depend only on their arguments,
  plus §5.3. Refused: `time()` and other clock or random functions; `eval()` (the expression it
  runs is not known when the policy is checked); stored and configured user functions (the code
  behind a name can be replaced; stored-user-functions.md §3); references outside the row
  (`TARGET.`, `parent`).
- **No subqueries** in phase 2. A policy reads one row.
- **Bounded.** At most 4 KiB of text and the store's existing expression depth cap.

A stored policy that fails the load-time check (for example a function the running build no
longer has) makes T admit nothing for sessions subject to that command, logged at Error and
listed in `htcondordb_acl_lint`. It fails closed; safe mode (§11.2) is the repair path.

### 5.7 Planner and explain

For (T, command, A) the server builds `(p1 || p2 || ...) && r1 && ...` from the bound policies and
ANDs it with the request's constraint before planning. The planner's existing conjunct extraction
then applies: an equality between an attribute and a literal is an index probe.
`same_user(Attr, "lit")` is rewritten to the probe `Attr == "lit"` (case-insensitive, a superset)
plus `same_user` as a residual on the candidates. A disjunction of permissive policies is an index
probe only when each arm is; otherwise it is a filter. Fast paths that answer from table-wide
counts are not taken.

On a mutable table, a policy that compares an attribute with an identity function adds a
categorical index on it with provenance `policy`, which the auto-tuner's trimmer and unused-index
drop leave alone; it is dropped with the last policy that needs it. On an archive, segment pruning
is whatever the attribute already has; lint reports a policy attribute with no per-segment filter.

`EXPLAIN` shows the contribution:

```
row security on jobs FOR SELECT, acting as alice@example.org (not owner, RLS enabled)
  permissive  own_jobs     same_user(User, "alice@example.org")   index User (categorical) + residual
  restrictive hide_hidden  Hidden =!= true                         filter
```

### 5.8 Read paths

| Path | Behaviour under policies |
|------|--------------------------|
| Query, projected or raw, any wire form | Admitted rows only. `LIMIT` counts admitted rows. |
| Aggregates, `GROUP BY`, user aggregates | Over admitted rows. |
| TopK | Ranked among admitted rows. |
| Joins | Each side under its own table's privileges, policies and `DECRYPT`. `priv` becomes one decision per table read, so `BeginRedacted`/`WatchRedacted` are chosen per table. |
| `AS OF` / time travel | Today's policies applied to the historical rows. Policies are not versioned. |
| Transactions (`LookupAd`, txn query) | An admitted-nothing key reads as not found. Writes are checked at `Commit`, which already re-checks `TableWritable`. |
| `INSERT ... SELECT`, sub-selects, derived tables | The source is read under A's `SELECT` policies; the target checks `INSERT` policies. |
| Watch | §5.9. |
| Snapshot of T | Refused unless A is not subject to policies on T. |
| `ListTables`, Flight `GetTables` | Tables A holds `SELECT` on. |
| Diagnostics that return values (`analyze`, value distributions, index suggestions with values, slow-query exemplars) | Refused when A is subject to policies on T. Counts and sizes (`.stats`) stay. |
| Schema (attribute names and types, Flight schema inference) | Table-wide. |

**Materialized views** are read as a PostgreSQL view declared `security_invoker` is: a read
through a view needs `SELECT` on the view and on its base table, and `DECRYPT` on both for private
attributes, so revoking `SELECT` on a base closes every view of it to that identity. Creating a view
needs `SELECT` on its base. An unowned view's default ACL is `PUBLIC: SELECT` (§2.1).

**Daemon-maintained derivatives** (continuous aggregates, schedule outputs) read their base as the
daemon and are separate tables with their own ACL, as a PostgreSQL materialized view is. Created over a base with row-level security on, a derivative starts with it
on and a copy of each base `SELECT` policy whose referenced attributes are all group columns; if
any policy cannot be copied, `SELECT` on the derivative is revoked from `PUBLIC` instead. Lint
reports derivatives readable more widely than their base.

### 5.9 Watch streams

A watch binds its policies when it opens, per subscriber. Per event the server evaluates the
bound `SELECT` expression on the post-image: admitted, the upsert is delivered; not admitted, it
is delivered as a delete of the key, so a row that leaves the client's view disappears from its
copy. A row that becomes visible arrives as an upsert. Deletes are delivered for every key
(§16 Q1). The cost is one more conjunct per event per watch, the same as a watch's own `WHERE`;
N subscribers with N identities cost N evaluations per event. A policy or privilege change ends
the watch (§2.3).

## 6. DECRYPT

Today private attributes (always sealed) and `encrypt.set` attributes are visible only to DAEMON
sessions. `GRANT DECRYPT ON T TO p` lets sessions acting as p see them in T, on the rows they
may read. DAEMON always does. Without a grant nothing changes. Only DAEMON grants it (§4.2). Lint
reports `DECRYPT` on a table with nothing sealed. `DECRYPT` alone reads nothing; it needs
`SELECT`.

## 7. Impersonation: designed now, shipped in phase 2

### 7.1 Model

PostgreSQL's `SET ROLE`: the connected identity (`session_user`) stays the service; the *acting*
identity (`current_user`) is the user, and privileges and policies are checked against it.

```sql
GRANT  IMPERSONATE ON USERS '<entry>'[, ...] TO   '<service identity>'
REVOKE IMPERSONATE ON USERS '<entry>'[, ...] FROM '<service identity>'
SET [LOCAL] ROLE '<user@domain>'
RESET ROLE
```

- `IMPERSONATE` is daemon-wide, granted by ADMINISTRATOR or DAEMON only. Its entries say which
  users the service may act as (`'*@example.org'`).
- `SET ROLE` names one exact identity covered by a grant to the connected identity. `SET LOCAL
  ROLE` lasts until the transaction ends. `RESET ROLE` returns to the service.
- There is no `SET SESSION AUTHORIZATION`: `session_user()` is always the connected identity.
- **An acting session can do no more than the service could and no more than the user could.**
  Its level is the lower of the service's and the user's (`ALLOW_*` user entries evaluated for
  the user, with the service's host). It never bypasses row-level security and never sees
  private attributes unless the user holds `DECRYPT`. It may not run ACL statements.
- A service that is the table's owner gets no owner bypass while acting: owner checks use
  `current_user()`.

The portal case: htcondor-api, iri's web UI and Grafana connect as their service identity and act
as the signed-in user per request. Every query they build, however it is written, runs under the
user's privileges and policies, so a badly built query returns at most that user's rows.

### 7.2 Wire

`SET ROLE` changes what the connection's reads return, so it rides the `DBSession` connection,
not the ACL transport (§9). `dbrpc` request extensions are advisory by contract: an older server
skips an unknown one (`frameext.go`: "Anything that changes results is an opcode or a request
flag, which a server refuses when it does not know them"). The acting identity is therefore:

- a new opcode that sets or clears the connection's acting identity (`SET ROLE`/`RESET ROLE`);
- a per-request field for the client libraries' `WithActingUser(ctx, user)`, carried as a request
  flag plus field, so a pooled connection serves concurrent requests for different users;
- advertised as the feature `actinguser`. The client refuses to send either to a server that did
  not advertise it, and an older server refuses the opcode, so an acting request never runs
  unconfined.

### 7.3 Data model from phase 1

`server.Peer` carries both identities from phase 1: `Session` (from the CEDAR session) and `Acting`
(equal to `Session` until phase 2). Every ACL decision reads `Acting`; `session_user()` reads
`Session`; `QueryLog` and the audit journal record both. Phase 2 then only adds the ways to set
`Acting`.

### 7.4 Audit

`SET ROLE`, a per-request acting identity first seen on a connection, and every refusal of either
are journal events (`app.htcondordb.role.set`, `app.htcondordb.role.refused`) with both
identities. Queries are recorded in `QueryLog` with `User` (session) and `ActingUser`, not
journalled one by one.

## 8. Service self-registration

### 8.1 The claim

`ALTER TABLE T OWNER TO SESSION_USER` is the claim. For a session without ADMINISTRATOR or DAEMON
it succeeds only when T has no owner of any source and the session passes `HTCONDORDB_ACL_CLAIM`
and `_CLAIM_TABLES`. It records `Owner` = the session's exact authenticated identity (no globs,
no host part); privileges stay at the owned-table default (§2.1). First claim wins.

It works on a name with no table, which reserves it (only the owner may then create it; a
deliberate extension of PostgreSQL's `ALTER TABLE`), and on an existing unowned table, which gives
the claimer nothing WRITE did not already give it: any WRITE session can drop and re-create an
unowned table today. `CREATE TABLE` does not confer ownership, because today any WRITE session
creates tables and must not start locking others out.

Outcomes:
- claimed: the record is written and audited;
- already owned by the caller (stored or config): success, no write, no audit record;
- owned by anyone else, or by an in-process writer: `NotOwner` / `DaemonOwned`, naming the owner's
  source but, for a non-admin caller, not its identities;
- locked, or not allowed by the claim knobs: refused.

### 8.2 Atomicity

- **standalone and leader-follower leader:** `TableACLs` serializes ACL writes under one mutex;
  the check and the row write happen inside it. Followers refuse with the leader's address.
- **consistent:** the leader takes the same mutex, calls raft `Barrier()` so every committed entry
  is applied to its FSM (and therefore to its registry), checks, and proposes the batch. A leader
  change between check and propose fails the propose (not leader), and the new leader's
  `Barrier()` includes anything the old leader committed. No new raft op kind is needed; a
  conditional op applied in the FSM would change the raft log format and need the
  `HTCONDORDB_RAFT_WIRE_WRITES`-style upgrade dance.

Every ACL statement takes the same path and bumps the record's `Revision`, so two
administrators editing at once serialize rather than lose an update.

### 8.3 What a service does

htcondor-iri at startup, for each `iri_*` table:

```sql
ALTER TABLE iri_jobs OWNER TO SESSION_USER;   -- no-op if already ours; NotOwner is fatal
CREATE TABLE iri_jobs PRIMARY KEY (Id);        -- if absent
```

then its grants and policies (§5.1), which are idempotent to re-run when written as `REVOKE` /
`GRANT` / `ALTER POLICY`. The Go side is a thin helper that parses with `repl` and sends over the
ACL transport. The packaged `HTCONDORDB_TABLE_IRI_*_OWNER` lines stay valid and become redundant
once every supported htcondordb accepts the claim (lint reports "config owner agrees with stored
owner").

## 9. Transport and surfaces

**ACL statements ride a CEDAR command, `DBTableACL` (74009), as transport only.** This is the
`CREATE SCHEDULE` pattern: `repl` parses the statement, `ExecConfig.ACLControl` carries a
structured ClassAd request (kind, table, principals, privileges, policy with ClassAd text, text
as written and dialect) to the daemon, and the daemon re-validates everything and decides. There
are no new `htcondordb-cli` subcommands; htcondordb-cli runs SQL and wires `ACLControl` as it wires
`ScheduleControl`. capi wires it the same way.

Why not the `DBSession` path: `dbrpc` carries no SQL, so "the query path" would mean new admin
actions in `dbrpc`. Their levels are static per action (`requestLevels`), while these decisions
depend on ownership, `ALLOW_*` identity matching, the audit journal and finalization, all
of which live in htcondordb; and they would add to a protocol other people's clients speak. The
cost is that the REPL dials a second connection for an ACL statement, as it does for
`CREATE SCHEDULE`. `SET ROLE` is the exception (§7.2).

ACL statements are refused inside `BEGIN ... COMMIT`: each is its own atomic change.

| Surface | ACL statements | Enforcement |
|---------|----------------|-------------|
| REPL / htcondordb-cli | yes, via `DBTableACL` | server-side |
| capi | yes, via `DBTableACL` | server-side |
| Arrow Flight SQL | no: the endpoint is read-only (`flightsvc/analytic.go`) | must build options through the server's `ServeOptionsFor` (today `flightsvc/session.go` builds its own in `levelOptions`), so privileges, policies and `DECRYPT` apply, including to the in-process `LocalSession` reader |
| Grafana plugin | no (read-only) | server-side |

**REPL dot-commands**, for convenience only:

- `.acl <table>` prints owner, privileges, row-level security flags and policies, each with its
  source. The stored part is printed as the SQL statements that recreate it, and config or
  daemon parts as comments, including the equivalent `HTCONDORDB_TABLE_<NAME>_OWNER` line. This
  is also the export format.
- `.access explain <identity>[/host] <table> [select|insert|update|delete|decrypt|ddl|acl]` asks
  the daemon (only it has the `ALLOW_*` policy and the registry), over `DBTableACL`.

When a statement is refused or row-filtered, the REPL prints one line saying so, as it does today
for an owned table's write refusal.

**Discovery.** The daemon advertises `HTCondorDBTableACL = <version>` in its collector ad and its
`DBSyncStatus` reply, and the `dbrpc` feature `actinguser` from phase 2. A client facing a daemon
that advertises nothing reports "ACL statements are not supported by this server"; "command not
found" means the same.

## 10. Introspection

### 10.1 Catalog tables

Virtual, read-only tables built from the node's effective registry snapshot on each read, never
stored or replicated, so each node shows its own config overlay. They are ordinary `SELECT`
targets (served through a `dbrpc` catalog hook over an in-memory collection), read by name:
`ListTables` does not list them, because a listing is what a follower or exporter copies table by
table and a virtual table can be neither watched nor snapshotted. A follower also skips the names
whatever a leader lists, and drops an empty local table under one at start-up.

| Table | One row per | Columns |
|-------|-------------|---------|
| `htcondordb_acl` | (table, principal, privilege), `OWNER` included | `Table`, `Principal`, `Privilege`, `Source` (`default`, `stored`, `config`, `daemon`), `GrantedBy`, `GrantedAt` |
| `htcondordb_policies` | policy | `Table`, `Name`, `Kind`, `Command`, `Roles`, `Using`, `WithCheck`, `Written`, `Dialect`, `GrantedBy`, `GrantedAt`, `Valid` |
| `htcondordb_rls` | table with RLS settings | `Table`, `Enabled`, `Forced`, `Revision`, `ChangedBy`, `ChangedAt` |
| `htcondordb_impersonation` | grant (phase 2) | `Grantee`, `Users`, `GrantedBy`, `GrantedAt` |
| `htcondordb_acl_lint` | finding | `Table`, `Check`, `Message`, `Fix` |

The first four are readable by every session, as PostgreSQL's catalogs are;
`htcondordb_acl_lint` only at ADMINISTRATOR and DAEMON.

### 10.2 Explain

```
identity  iri@ap1.example.org   level (ALLOW_*): WRITE   (a token's scopes can lower this)
table     iri_metrics           owner: condor@example.org (stored, claimed 2026-12-01)

select    ROWS    granted to PUBLIC (default); RLS on; policies instance_totals, own_rows
decrypt   NO      no DECRYPT grant
insert    NO      revoked from PUBLIC (stored, rev 4)
ddl       NO      not owner
acl       NO      not owner, not ADMINISTRATOR/DAEMON
```

Each line names the rule and its source. With a `/host` part the host entries are evaluated;
without one, entries with a host part are reported as "depends on host".

### 10.3 Lint checks

- an unowned table written by exactly one non-administrative identity since start (the registry
  counts writer identities per unowned table in memory): "claim it, or set the `_OWNER` knob";
- a config knob naming a table that does not exist and has no stored record (likely a typo);
- a grant to an entry no `ALLOW_*` entry at the needed level admits;
- a stored owner shadowed by config or an in-process writer;
- RLS enabled with no permissive policy for some command (that command sees nothing);
- a policy that failed its load-time check;
- a policy attribute absent from sampled rows, or with no index or segment filter;
- a whole-table watch held by a session subject to policies (a hub or replicator that should
  have its own permissive policy);
- a derivative readable more widely than its base;
- `DECRYPT` on a table with nothing sealed;
- table ACLs not finalized (unfinalized or unverified);
- HA members whose effective-ACL digest differs (each node reports its digest in `DBSyncStatus`);
- enforcement off (§11.2).

## 11. Config and safe mode

### 11.1 Config and SQL together

Config decides who owns a table and whether its ACL may be changed by its owner; SQL decides what
owners and operators grant. Per-table knobs:

```
HTCONDORDB_TABLE_<NAME>_OWNER       = <entries>          # existing; unchanged meaning
HTCONDORDB_TABLE_<NAME>_ACL_LOCKED  = true|false         # only ADMINISTRATOR/DAEMON change T's ACL
```

**A config-set owner locks the owner.** `ALTER TABLE ... OWNER TO` on T is refused with
`ConfigControlled` and the knob's name. A stored owner underneath is kept, not overwritten;
`.acl` and explain show both; unset the knob and reconfigure, and the stored owner applies again.
Privileges and policies have no config knobs: config is per node, and grants and policies must be
the same on every node of a cluster.

The earlier draft's `_WRITERS`, `_READERS`, `_ROW_SCOPE` and `_DECRYPT` knobs are dropped; each
is a `GRANT` or a policy now. No suffix is a suffix of another, so
`HTCONDORDB_TABLE_FOO_ACL_LOCKED_OWNER` is unambiguously the owner of `foo_acl_locked`.

Alternatives considered for config versus stored records:

- *Config seeds the stored record at startup, then SQL wins.* A reconfigure would not be
  authoritative. Rejected.
- *Config overwrites the stored record.* With HA, nodes with different config would rewrite a
  replicated row against each other. Rejected.
- *The stored record wins over config.* An owner would override the site's config file. Rejected:
  the site decides.

Daemon-wide knobs:

| Knob | Default | Meaning |
|------|---------|---------|
| `HTCONDORDB_ACL_ENFORCE` | `true` | §11.2. |
| `HTCONDORDB_ACL_CLAIM` | `*` | Identity entries that may claim. Empty disables claims. |
| `HTCONDORDB_ACL_CLAIM_TABLES` | `*` | Table-name globs that may be claimed. |

### 11.2 Safe mode

`HTCONDORDB_ACL_ENFORCE = false` ignores every stored owner, grant, policy, RLS flag and
impersonation grant, and serves today's behaviour: config owners and in-process writers only. It:

- takes effect on reconfigure, in both directions;
- is logged at Error on every reconfigure and every hour while off, and shown as
  `ACLEnforcement = "off"` in the `DBSyncStatus` reply and the collector ad;
- keeps the stored records, untouched, so turning it back on restores them;
- refuses `SET ROLE` and acting requests, so a portal that confines itself through them stops
  answering rather than answering for its service identity;
- still lets DAEMON and local root (§4.2) run ACL statements, to repair what made it necessary.

The knob is per node. Lint and the HA digest report a cluster whose members disagree.

## 12. Storage, replication, backup

### 12.1 A daemon-owned table

ACL records live in a mutable table, `table_acls`, owned by an in-process writer (owner name
`acl`, alongside `schedd-sync`, `federation`, …), so no session writes it; records change only
through `DBTableACL`. Direct reads of `table_acls` are DAEMON-only; everyone else reads the
catalog tables (§10.1).

One row per table, keyed `t:<folded name>`: `Owner`, the privilege map (principal → set),
`RLSEnabled`, `RLSForced`, the policy list, `Revision`, `ChangedBy` (session and acting
identities) and `ChangedAt`. Impersonation grants are rows keyed `i:<grantee>`. A row per table,
not per grant, so one statement is one row write and needs no multi-row transaction in any mode.

Why a table rather than per-table metadata files (`indexcfg.json`, `archiveconfig.json`):

- **Replication comes free.** Followers replicate every mutable table's rows; consistent mode
  applies every write batch on every node. Per-table metadata replicates in neither (a
  `PRIMARY KEY` declaration is polled out of band every 5 s, see [ha.md](../ha.md)).
- **Backup comes free.** A snapshot covers mutable tables and not per-table config files
  ([backup-restore.md](../backup-restore.md)).
- **An ACL must exist before its table does** (the claim, §8), and must survive `DROP`. Metadata
  in a table's directory does neither.

**Finalization.** `table_acls` reaches a node by replication, through the raft log and in
snapshots, and a daemon from before table ACLs treats it as an ordinary table that any WRITE
session can fill. So stored rules are legitimate only after *finalization*, the upgrade step after
which only an ACL-aware daemon writes `table_acls`, in the manner of CockroachDB's cluster-version
finalization:

- **Standalone and a leader-follower leader** finalize when they first create `table_acls`
  themselves, at start-up: they write its meta row (`Finalized`, a random `Nonce`) and record the
  nonce in `table_acls.finalized` under `HTCONDORDB_DIR`. That file is written through an
  `os.Root` by an exclusively created, synced temporary file renamed into place, and is used only
  when it is a regular file owned by the daemon's user and not open to others.
- **A leader-follower follower** takes its configured leader's word: it opens each replication
  session on `DBReplicate` with a hello stating its table-ACL version, and the leader answers with
  its own state and nonce. The follower records the nonce once the replicated meta row carries it.
  A `CMD_NOT_FOUND` from the leader's address means a leader from before table ACLs (or a
  standalone daemon, which does not serve `DBReplicate`), and its rows are ignored -- unless the
  replicated `table_acls` carries, or since the follower started has carried, a finalized meta row,
  which contradicts it, and the follower fails closed. A CEDAR client does not learn the server's identity (HTCondor's
  clients do not either), so the follower binds the hello to its configured leader's address and
  cannot check that address against `HTCONDORDB_HA_MEMBERS`; likewise the raft leader trusts the
  `aclstate` answer from a voter's registered address. Where every daemon of a pool shares one
  identity (`condor@<pool>`), `HTCONDORDB_HA_MEMBERS` cannot single out HTCondorDB either; give
  the HTCondorDB daemons their own token identity to make it meaningful.
- **A consistent cluster** finalizes by a raft entry (`Batch.Finalize`), and its finalization is
  FSM state, not data: a record (the entry's log index and nonce) the FSM holds beside the
  catalog, sets only when it applies a Finalize entry or restores an FSM snapshot carrying the
  record, writes into the snapshots it produces (ahead of the catalog's own snapshot, which is
  all a snapshot holds before finalization), and keeps in `acl_finalized.json` under the raft data
  directory so a restarted node has it before raft replays its log; at start-up a record the raft
  state does not hold -- past the end of its log and snapshots, or naming an entry that is not its
  Finalize -- is discarded and logged. No batch op can set it, so a
  meta row in `table_acls` is informational only. The leader, after a raft `Barrier` so that a
  Finalize entry an earlier leader committed is seen, marks itself finalizing -- registration
  then refuses a member that does not state table-ACL support; a registration already past that
  check finishes adding its voter first, under the same lock -- asks every voter at its
  registered raft address (`aclstate`, a `DBControl` request answered only for a member, which
  reports the voter's version and changes nothing), and proposes Finalize once all support table
  ACLs. The FSM applies the first Finalize entry only: it empties `table_acls` -- rows or a meta
  row written before finalization are not rules -- writes the meta row and sets the record; a
  later one, proposed by a leader that had not yet applied the first, changes nothing. After that,
  the FSM applies an op on `table_acls` only from an ACL statement batch (`Batch.ACL`, refused on
  `DBControl` and dropped by older decoders); any other is skipped on every member, and the rest
  of its batch applies. A member restoring a snapshot serves nothing below DAEMON until the
  restore ends, and re-reads `table_acls` as soon as a batch changes it. A restarted member also
  serves nothing below DAEMON until its FSM has applied the last command its raft log held at
  start-up: raft first restores its latest snapshot, which takes the snapshot's tables (and
  `table_acls`, and the record) back in time while a table the snapshot lacks keeps its rows, so
  until the log replays a table's rows can be present without its rule. A member that cannot reach
  a quorum stays closed until it does; one whose last entry was never committed (a crashed leader's
  tail that the next leader overwrote) stays closed until the cluster commits a write at or past
  that index. `HTCONDORDB_RESTORE_FILE` on a member, which loads the catalog before raft starts,
  does not load `table_acls`: it is emptied after the restore, and raft rebuilds it. Finalization needs
  `HTCONDORDB_HA_MEMBERS` (§14).

  The FSM does not re-check the voter set when it applies Finalize: raft hands an FSM its
  configuration only for configuration entries it applies, not when it restores a snapshot, so
  members could disagree on whether to apply the entry. The leader's finalizing mark and the
  `Barrier` registration takes close the window instead.

Statements are refused (`NotFinalized`) until a node is finalized. A node's state is one of:

| State | When | Effect |
|-------|------|--------|
| finalized | standalone or leader-follower: its record's nonce is the one the meta row carries; consistent: the FSM holds the record | records apply |
| unfinalized | no finalization happened that it knows of, and either `table_acls` holds no rules, its leader is known not to have finalized, or (consistent) the FSM holds no record | rows are ignored |
| unverified | rules may exist but it cannot establish them: a lost record, a restored snapshot from before table ACLs or another daemon, a leader that did not answer, a replicated meta row its leader's answer contradicts, a raft snapshot being restored, a restarted member replaying its raft log | nothing applies, and below DAEMON every table the rows name is refused (every table, when a row names none, while a restore runs or while the log replays); logged at Error |

Ignoring rows where no rule can be legitimate does not widen anything: a leader from before table
ACLs, and a cluster that has not finalized, ignore those rows themselves. Where a rule may be
legitimate but cannot be established, the node fails closed. `HTCONDORDB_ACL_ENFORCE = false`
ignores all of it, as it ignores every stored record.

Recovery is an explicit DAEMON (or local root) action, audited whether refused or done:
`.acl unverified` lists `table_acls` with a count and digest of its rows; `.acl finalize <digest>`
records exactly those rows as finalized -- a different digest is refused, so what is adopted is what
was inspected -- and `.acl discard` removes its rows, logging each, and finalizes it empty. A
consistent member runs neither: its cluster finalizes by itself, and that empties `table_acls` of
whatever was written before; replicated rows are never removed by one node's recovery. A follower
runs neither either; it follows its leader, and a leader's finalize or discard ends its followers'
replication sessions so each says hello again.

Downgrading below the release that finalized is not supported, as in CockroachDB: an older daemon
would treat `table_acls` as an ordinary table. Phase 2 adds rows (policies, RLS flags,
impersonation grants) to the same table under the same finalization.

### 12.2 The registry

`TableOwners` grows into `TableACLs`: the effective ACL per folded table name, published as an
immutable snapshot. Inputs, in increasing precedence: stored records, config, in-process owners.
The stored input is maintained by a local `Watch` on `table_acls`, not by the code path that wrote
the row, so the same code is correct in every mode: standalone or leader (the row came from
`DBTableACL`), follower (replication), consistent (the raft FSM). Each node's registry follows its
own copy.

### 12.3 Precedence with existing owners

| Source | Owns | Can SQL change it? |
|--------|------|--------------------|
| In-process writer (schedd sync, federation, replication, schedules, history import, `user_functions`, `table_acls`) | the tables it maintains; no session writes rows | owner: no (`DaemonOwned`); `SELECT`, `DECRYPT`, RLS and policies: yes |
| Config (`_OWNER`, `_ACL_LOCKED`) | the owner, the lock | no (`ConfigControlled`) |
| Stored (`table_acls`) | the rest | yes |

Grants and policies on in-process-owned tables are the main use outside iri: a policy on `jobs`
and `history` lets users read their own jobs. A stored owner for a table that later gets an
in-process writer is shadowed, not an error; explain and lint report it. Config-versus-in-process
conflicts keep today's behaviour (refused: at startup the daemon exits, on reconfigure the running
writer keeps the table). Audit tables written by an audit collector keep
`HTCONDORDB_TABLE_AUDIT_OWNER`; `REVOKE SELECT ON audit FROM PUBLIC` restricts who reads them.

### 12.4 HA and federation

- **leader-follower.** ACL statements go to the leader. Followers enforce the replicated records.
  `table_acls` joins `schedule_meta` in `ReplicatorConfig.Order` ahead of every other table and in
  `Replay`, so a follower never serves a table's rows before it holds the table's ACL, and an
  upgraded follower sees records that arrived before it ran an ACL-aware build. A change takes
  effect on a follower when its row replicates (normally under a second).
- **consistent.** An ACL statement is a raft batch on `table_acls`, proposed by the leader.
  Known limit: row writes are decided on the leader before their batch is proposed, against the
  leader's store at that moment (dbrpc `refuseCommitAccess`, the `DBControl` batch gate). A key
  read as absent there can be created by another writer before the batch applies, and the batch
  then replaces it, so a writer holding `INSERT` but not `UPDATE` can overwrite a row created in
  that window. Closing it needs the decision in the FSM's apply, as an insert-if-absent op: a raft
  log change that every member must understand before a leader emits it, so it waits for an
  announced member capability (follow-up). Leader-follower and standalone commits are exact: the
  store's optimistic commit refuses a key changed since the transaction read it.
- **Config differs per node.** Owners and locks from config are per node; stored records are
  cluster-wide. Lint compares a digest of the effective ACL across members.
- **Federation.** ACLs are not federated. A hub's tables are owned by the hub, and their grants
  and policies are set on the hub. `table_acls` is refused in `HTCONDORDB_FEDERATE_TABLES` and
  `HTCONDORDB_REPLICATE_SOURCES`. A spoke with policies on a federated table must give the hub's
  identity `SELECT` and a permissive policy `USING (true)`, or the hub mirrors only the rows the
  hub may see.

## 13. Audit

Every ACL statement that changes a record, and every refusal of one, is a journal event recorded
with `RecordApp` (golang-htcondor `audit.AppEvent`, readable over `AUDIT_READ`):
`app.htcondordb.acl.changed` or `app.htcondordb.acl.refused`. Details: table, the statement as
written, session and acting identities, level, the record before and after, revision, and the
refusal code. Turning safe mode on or off is `app.htcondordb.acl.enforcement`. The same facts go
to the daemon log at Info. With no journal configured (`HTCONDORDB_AUDIT_LOG` empty) the log line
and the record's `ChangedBy`/`ChangedAt`/`Revision` remain.

## 14. Backward compatibility

- **Nothing changes until configured.** With no stored record, no new knob and enforcement on,
  every table's ACL is the default (§2.1), and the `ServeOptions` each level gets equal today's. A
  golden parity test asserts it (§15).
- **Older clients.** A refused write carries the `read-only table "<T>"` prefix, which every client
  maps to `ErrTableReadOnly`. A refused read is a `*ServerError` with a new prefix,
  `not readable table "<T>"`; older clients see a deterministic server error (not retried), newer
  ones also get `ErrTableNotReadable`. Row filtering needs nothing from a client. An older REPL
  reports ACL statements as unsupported. Nothing an older client sends gains or loses meaning.
- **Readers that assumed full visibility.** Grafana, Flight SQL clients and htcondor-api's mirror
  cache read as one identity today and get whole tables. Once a table has policies, answers
  differ per identity: a service sees what its own identity may see. Any cache shared across users
  must key on the acting identity, or on nothing finer than what every user may see. Per-viewer
  answers through a shared service identity need impersonation (§7).
- **Mixed-version HA.** `HTCONDORDB_HA_MEMBERS` names the identities of the cluster's HTCondorDB
  daemons; `DBReplicate` hellos, `DBRaft` connections, `DBControl` registration and the leader's `aclstate` request are
  served only to them (a DAEMON session alone is not enough: every HTCondor daemon in a pool may
  hold DAEMON). Unset, those admit any DAEMON peer as before, and a consistent cluster does not
  finalize. A registration never moves an existing voter to another address.
  A leader-follower follower identifies itself in its replication hello; the leader serves that
  session as an identified replica. On a leader-follower leader -- the only node an older follower
  replicates from -- any other DAEMON session that copies tables (watch, watch head, snapshot),
  except the daemon's own children (`condor@parent`, `condor@family`), is unidentified: it is refused the copy of every table whose
  reads are narrowed (`PUBLIC` lacks `SELECT`, a `DECRYPT` grant, or an unverified `table_acls`
  names it), a watch it opened before its table was narrowed ends, and while one is connected the
  leader refuses the statements that narrow reads (`REVOKE SELECT`, `GRANT DECRYPT`, later RLS),
  naming it. Sessions are tracked per connection, bounded, and forgotten when they close; queries
  at DAEMON are unaffected. A consistent cluster finalizes only when every voter supports table ACLs
  and refuses older members afterwards, so it needs no such gate. Write-side rules need no gate:
  writes go to the leader.
  A standalone daemon gates no copier either. An ACL-aware follower pointed at one gets
  `CMD_NOT_FOUND` for its hello and, once the replicated meta row shows finalization, fails closed
  on the tables the rules name (§12.1). An older follower pointed at one is not refused: on a
  standalone daemon every DAEMON session reads every table, and an older follower's session is
  indistinguishable from those, so gating it would refuse them too. Followers need a leader running
  in leader-follower mode.
- **Leader-follower ordering across tables.** `table_acls` is replicated ahead of every other table
  when a session starts, but afterwards each table streams on its own. A statement that narrows a
  table's reads followed by a write to that table can reach a follower write-first; until the
  follower applies the `table_acls` change, the new rows are served under the earlier rule. The
  window is the replication lag between the two streams, and only rows written after the statement
  are in it.
- **Federation.** ACLs are per daemon, so hub and spokes upgrade independently.
- **Backup and restore to an older version.** A snapshot includes `table_acls`. A release without
  ACL support treats it as a table and enforces only config owners; read-side rules have no older
  equivalent. Before rolling back, `.acl` prints the `_OWNER` lines that keep owners enforced.
- **Phases 0 and 1 land together.** `table_acls` is daemon-owned and the catalog names
  (`htcondordb_acl`, `htcondordb_policies`, `htcondordb_rls`, `htcondordb_impersonation`,
  `htcondordb_acl_lint`) and the `htcondordb_` prefix are reserved for new tables in the same
  release that reads `table_acls`. Mixed versions are handled by finalization (§12.1), not by
  release ordering: a row an older release let a client write into `table_acls` is either ignored
  (no rule could be legitimate there) or, where rules may exist, makes the node fail closed.
  Existing tables with the prefix keep working and are listed by lint.
- **`HTCONDORDB_TABLE_<NAME>_OWNER`** keeps its meaning and becomes the config source of `Owner`.

## 15. Phased plan and tests

**Phase 0 — reserve and explain (htcondordb only), released with phase 1.** `table_acls`
daemon-owned, written only after finalization (§12.1); catalog names and prefix reserved; `server.Peer` split into `Session`/`Acting` (§7.3);
catalog tables over today's config and in-process owners; `.acl`, `.access explain`; `repl` parses
the new statements and reports them unsupported. No behaviour change.

**Phase 1 — ownership and table privileges.** `TableOwners` becomes `TableACLs`; `DBTableACL`;
`ALTER TABLE ... OWNER`, claims, `GRANT`/`REVOKE` including `DECRYPT`; `_ACL_LOCKED`, claim knobs,
`HTCONDORDB_ACL_ENFORCE`; audit. classad `dbrpc`: `ServeOptions.TableAccess` (per-table read,
`DECRYPT` and write-kind decisions, replacing the per-connection `IncludePrivate` on every path
that names a table), a read inventory `tableReadTargets` beside `tableWriteTarget` (an opcode in
neither, nor in an explicit "names no table" list, is refused for a session with any non-full
answer), `ErrTableNotReadable`, watch termination on change, the catalog hook. Flight builds
options through the server. HA ordering, replay, the replication hello and finalization. htcondor-iri claims
its tables.

**Phase 2 — row-level security and impersonation.** RLS flags, policies, identity functions,
bind-time substitution, pushdown and the `policy` index, explain, watch filtering, commit-time
`USING`/`WITH CHECK`, derivative inheritance, diagnostics gating. `IMPERSONATE`, `SET ROLE`, the
`dbrpc` acting-identity opcode, request flag and `actinguser` feature; `WithActingUser` in the Go
client; htcondor-api and iri adopt it.

**Phase 3 — groups and lint depth.** `GROUP` principals and `in_group()` from SCIM/placementd
projects; writer counting, HA digests, derivative and archive-filter checks.

**Tests.**

- **Parity.** With nothing configured, `ServeOptionsFor` for every level equals today's (golden),
  and the existing authorization and owner suites pass unchanged. Safe mode on with stored records
  present gives the same golden answers.
- **Grammar.** Round trip: every statement `.acl` prints re-parses to the record it came from.
  Fuzz the parser with the new statements, and the `HTCONDORDB_TABLE_*` suffix parser (every
  generated knob maps to exactly one table and field).
- **Precedence matrix.** Every combination of in-process, config and stored sources for owner,
  lock and privileges; table-driven, like `owners_test.go`.
- **Identity matching.** Entries against identities and hosts, checked against `authz.Policy`
  directly, as `owner_identity_test.go` does; `same_user` cases (user case, domain case, missing
  `@`, non-strings).
- **Inventory.** Enumerates every `dbrpc` opcode and fails if one is in neither inventory nor the
  "names no table" list.
- **Differential.** For random tables, identities, policies and requests, a session's answer
  equals a full reader's answer on a copy of the table holding only the rows the bound policies
  admit, with private attributes redacted unless `DECRYPT`. classad's `aggfuzz` generators drive
  aggregates, `GROUP BY` and TopK; the repl join-arm suites drive joins.
- **Policy fuzzing.** Random policy expressions from the allowed grammar over random rows: the
  pushed-down plan (index probe plus residual) admits exactly the rows a per-row evaluation does;
  refused constructs (`time()`, `eval()`, user functions, `TARGET.`) are always refused; write
  sequences never leave a row that fails `WITH CHECK` for the writer.
- **Watch.** Random upsert/delete sequences that move rows in and out of view; the client's copy
  equals a policy-bound query at the end.
- **Impersonation.** For random query texts issued as a service acting for U, results are a
  subset of U's differential answer; an older server refuses the acting opcode; safe mode refuses
  `SET ROLE`.
- **Claim races.** N concurrent claims, standalone and in a 3-node consistent cluster with a forced
  leader change mid-claim: exactly one owner, one `acl.changed` event.
- **HA mixed-version.** A change on the leader is enforced on the follower after replication; a
  promoted follower keeps it; an unidentified copying session blocks read-narrowing statements and
  is refused narrowed tables; a consistent cluster finalizes only when every voter supports table
  ACLs, and then refuses an older member.
- **Finalization.** A `table_acls` written by a client -- before an upgrade, through an older leader
  or raft leader, or in a restored snapshot -- and a lost finalization record never widen reads:
  rows are ignored where no rule can be legitimate and fail closed otherwise; the daemon still
  starts, and `.acl finalize` / `.acl discard` recover.
- **Audit.** Every change and refusal yields exactly one journal record with both identities.

## 16. Open questions for Brian

Phase 2 settled questions 1, 3, 4, 5 and 6 as the body proposes, and question 2 as a documented
template; §17 records each.

1. **Watch deletes under policies:** deliver deletes for every key (stateless; a subscriber sees
   the keys of deleted rows it never saw) or keep a per-watch set of delivered keys (memory per
   watch, lost on resume).
2. **A stock policy for `jobs` and `history`:** ship `same_user(User, current_user())` as a
   documented template only, or as a one-statement opt-in (`ALTER TABLE jobs ENABLE ROW LEVEL
   SECURITY` with a built-in policy present but inert until enabled).
3. **Clock functions in policies:** refused in phase 2; a "visible for 30 days" rule would need
   them, and would make rows leave a watch's view with no event to carry it.
4. **User functions in policies:** allow later if a policy pins the function's instance checksum
   (stored-user-functions.md §2), or keep them out.
5. **`DECRYPT` at ADMINISTRATOR:** DAEMON-only as proposed, or also ADMINISTRATOR.
6. **One connection for ACL statements:** keep `DBTableACL` (proposed) or later route them through
   a `dbrpc` extension hook to save the REPL's second dial.

## 17. Phase 2 as built

### 17.1 Where each part lives

- **classad `dbrpc`** combines and applies policies. `TableAccess.Rows` carries the policies that
  apply to a connection on a table, already bound to its identity (`RowSecurity`, `RowPolicy`).
  The acting opcodes are `opSetRole` and `opAs`, and the feature is `actinguser` (protocol 18).
  `ServeOptions.Act` decides an acting request.
- **htcondordb `server`** holds the policy model and its storage (`rls.go`), the expression rules and
  binding (`rls_expr.go`), the statements (`rls_decide.go`), binding per identity (`rls_access.go`),
  `.acl`, lint and the catalog tables (`rls_show.go`), and the `Act` hook (`impersonate.go`).
- **`repl`** parses the statements (`rls.go`). `cmd/htcondordb/tableacl_rls.go` carries them over
  `DBTableACL` and stores impersonation rows.

### 17.2 Decisions

1. **Watch deletes (Q1):** stateless. A row the policies do not admit is delivered as a delete of
   its key.
   - A subscriber therefore sees the key, and the time, of every change to a row it cannot see.
     That includes a replay from a cursor, which streams every such key.
   - Sending a delete only for a row that was visible needs each event's pre-image. `db` and
     `collections` watch events do not carry one. Carrying it is a change to those modules (an
     event field, filled at commit), released and pinned before dbrpc can use it.
   - The cost is one evaluation of the bound `SELECT` expression per event per subscriber.
     `BenchmarkWatchRowPolicy` measures about 75 ns for one equality policy and 0.5 µs for three,
     with no allocation.
2. **Stock policy for `jobs` and `history` (Q2):** a documented template only:
   `CREATE POLICY own_jobs ON jobs FOR SELECT USING (same_user(User, current_user()))`. Nothing is
   built in.
3. **Clock functions (Q3):** refused: `time`, `formatTime`, `random`, and the attribute
   `CurrentTime` in any scope, which the engine answers from the clock.
   - Selecting it by name is also refused, in any case, whatever the record (`Rec.CurrentTime`).
   - Record literals are refused in policies altogether.
   - A subscript must be a constant integer position into a list: a string or computed index
     could name `CurrentTime` in a record.
   - A real literal with no printed form (`1e999`) is refused.
   - `MY`, `TARGET` or `PARENT` as a value (`size(MY)`, `(MY).Owner`) is refused: a select is only
     from a row attribute. dbrpc also reads `(MY).A` as the attribute `A` for the literal guard,
     and a policy using a scope name as a value admits nothing.
4. **User functions (Q4):** refused. A policy may call only built-ins, less those that evaluate in
   another scope or read an expression (`eval`, `unparse`, `countMatches`, `evalInEachContext`,
   `textMatchAll`).
5. **`DECRYPT` at ADMINISTRATOR (Q5):** DAEMON only, unchanged.
6. **One connection for ACL statements (Q6):** `DBTableACL` stays. `SET ROLE` rides the query
   connection.
7. **Combination.** Permissive policies are OR'd and restrictive ones AND'd. A command with no
   permissive policy admits nothing.
   - Policies and the request's constraint are each parsed on their own. A constraint that is not
     one complete expression is refused.
   - The constraint is kept as written, beside the printed policy, and the combined text is parsed
     back and checked to be exactly the two. Reprinting the constraint could change it: `1e999`
     parses as +Inf, which has no literal.
   - A join or match refuses the request when any arm's constraint is refused. On a refusal every
     arm under policies is left admitting nothing.
   - One permissive policy is conjoined as written, so its equalities reach the planner.
   - Two or more are each tested `=?= true`, because ClassAd's `error || true` is `error`. They are
     then a filter, which `EXPLAIN` says.
   - `UPDATE` and `DELETE` USING also require the `SELECT` policies (§5.4).
   - WITH CHECK falls back to USING for `FOR ALL` and `FOR UPDATE`.
8. **What a policy sees.**
   - It is evaluated on the row as the session reads it: with sealed values only under `DECRYPT`.
     A policy over a sealed attribute admits nothing to a session without `DECRYPT`.
   - Every attribute a policy reads must hold a literal value: a string, number, boolean,
     `undefined` or `error`, or a list of those. A row holding an expression there is admitted by no
     policy, whoever wrote it, because such a value can depend on the clock, on other attributes,
     or on what the reader may decrypt.
   - A subject's write that leaves an expression in such an attribute is refused.
9. **Binding.** `current_user()`, `session_user()`, `current_user_name()` and
   `current_user_domain()` become literals.
   - A policy that calls one, bound for a session whose identity it needs is unauthenticated,
     binds to `false`, so it admits nothing.
   - `same_user(A, "lit")` becomes `((A == "lit") && (substr(A, 0, n) =?= "user@"))`: a probe, then
     the exact user part.
   - `same_user(A, B)` with neither side known checks both forms and compares the user parts with
     `split`.
   - Bound sets are cached per record revision and identity, up to 4096 per record.
10. **Fail closed.** A stored policy that fails the expression rules when it is loaded, or names
    a role that is not `PUBLIC` or one identity, stays in the record, marked invalid. Every
    command it covers then admits nothing for the sessions it applies to. Lint reports it, and
    `htcondordb_policies.Valid` is false.
11. **Who is exempt.**
    - DAEMON not acting is exempt.
    - The owner is exempt unless FORCE, but only an owner entry that names one identity counts,
      compared as HTCondor compares users. A configuration owner written as a pattern owns the
      table, but the identities it matches are subject to its policies. Lint reports it
      (`rls-owner-pattern`).
    - Policy roles are compared the same way.
12. **Paths.**
    - Every read opcode takes the `SELECT` expression into its constraint or filters per row.
      `TestRowSecurityInventory` fails for a read opcode that does neither, and for one that
      `TestRowSecurityBehaviour` does not issue against a table whose hidden rows carry a marker.
    - `MatchSorted` passes the policy as the resource filter, so `LIMIT` counts admitted slots.
    - Refused under policies: Snapshot, as §5.8 says; `Diag`, `.stats` included, because its codec
      and index statistics sample values (§5.8 kept `.stats`; this is stricter); the attribute
      profile (`AttrTypes`), which names attributes of hidden rows; and `WatchHead`, which moves
      with writes to them.
    - `EXPLAIN` keeps the plan and withholds table-wide counts and estimates (`TotalAds`,
      `EstCandidates`, `EstVisited`, probe selectivities). So do join plans (each side's read, the
      step and hash estimates, the costs and reasons quoting them) and match plans
      (`TotalResources`, every selectivity and fraction).
    - A scan-stats trailer (EXPLAIN ANALYZE) keeps only `RowsMatched`, and join statistics are
      not sent.
    - Query-shape statistics (`QueryStats`) are aggregated over every session. Below DAEMON they
      cover only tables the session may `SELECT` and is held to no policies on.
    - A request whose constraint is empty reads every admitted row; without policies the store
      refuses an empty constraint.
    - **Views.** Until derivative inheritance exists (§17.3), a view whose base table holds the
      session to policies is refused to it. Its rows are groups computed over every base row,
      where neither a count nor a restrictive policy means what it means on the base. The base's
      owner and DAEMON read it as before. Creating a view is a definition and still needs
      `SELECT` on the base.
13. **Writes.**
    - A write in a transaction to a key whose committed row exists is checked when it is made,
      before it is buffered. The row must pass `SELECT` and `UPDATE` USING, or `DELETE` for a
      destroy, as PostgreSQL's `UPDATE` and `DELETE` never reach a row their policies hide.
      Otherwise a transaction could write a hidden row and read its own write back.
    - On the transaction's first write to a key, the key's image in the transaction's own snapshot
      is judged the same way. The transaction reads at that snapshot, so a row deleted, or changed
      out of view, since the snapshot was taken would otherwise be written as an insert and read
      back with its old attributes beneath the new ones.
    - Archive rotation is refused to a session under the archive's policies: it removes rows the
      session may not see and says how many.
    - Every write refused over a row the session cannot see gets one message (`write of key "k"
      not permitted`). It names neither the policy nor whether the write would have been an
      update. That such a key exists is the residue PostgreSQL also has: a key conflict says so.
    - A row the write leaves (WITH CHECK) is the session's own, and its refusal names the policy.
    - `Commit` judges every key against its pre-image and post-image again, and one failing key
      fails the whole commit.
    - `DeleteWhere` conjoins the `DELETE` expression, so rows it does not admit are skipped.
    - Archive appends must pass `INSERT` WITH CHECK.
    - Server-side `INSERT ... SELECT` under the target's policies reads each key's row and writes
      in one transaction, so a row another writer changes in between makes the commit conflict. A
      row copy over the store's row limit is refused, not cut short.
14. **Acting.**
    - The level is the lower of the service's and the user's. The user's is its `ALLOW_*` entries
      from the service's host, inside the service credential's bounding set. A user without
      `ALLOW_READ` is refused.
    - Per table, the service and the user must both hold each privilege. `DECRYPT` needs both; a
      DAEMON service counts as holding it.
    - Rows are held to the user's policies with the service's own beneath them.
    - dbrpc never serves an acting request `Privileged` or `IncludePrivate`.
    - A revoked `IMPERSONATE` grant takes effect on the next request: every table refuses, and
      watches end.
    - Safe mode refuses every acting request.
    - `SET ROLE` applies in frame order: a request takes the role in force when its frame was read.
    - A transaction is used only under the identity that began it. `SET LOCAL ROLE` must come
      before a transaction's first statement. When the transaction ends, the role in force before
      it applies again.
15. **`IMPERSONATE` grants.**
    - Each is a row `i:<grantee>` of `table_acls`, under the same finalization as table records.
      It is written only by the ACL statement path (`aclStore.write`, an ACL batch in consistent
      mode, which the FSM requires of any change to `table_acls`). Statements before
      finalization are refused with `NotFinalized`.
    - The grantee is one `user@domain`. Each entry names one user: `user@domain`, where only the
      domain may be a glob.
    - An entry whose domain can match a daemon identity (`family`, `parent`, `unmapped`, `child`,
      `execute-side`) is refused, and no connection acts for such an identity.
    - Identities compare as HTCondor compares users (`authz.SameUser`): the user part exactly, the
      domain without regard to case. That holds for the grantee, the users and the row key.
    - Revoking every user keeps the row, so its revision carries on.
    - Changes are journalled as `app.htcondordb.acl.impersonation.changed`. Acting decisions are
      `app.htcondordb.role.set` (first use per connection and user) and
      `app.htcondordb.role.refused`, with both identities.
16. **Mixed versions.** Phase 2 is table-ACL version 2: `ACLProtocolVersion` and
    `consistent.TableACLVersion`.
    - A leader-follower follower whose hello states 1 is still served. It is refused the copy of
      every table with row-level security on, and its watches of one end.
    - Row-level security statements are refused (`MemberNotReady`) while such a follower is
      connected.
    - In consistent mode they are refused unless every voter, asked at its registered address,
      states 2. A member below 2 cannot register once the cluster has finalized.
    - `ENABLE` and `FORCE ROW LEVEL SECURITY`, and any policy change while RLS is on, are also
      read-narrowing statements for the HA gate. A table with RLS on is narrowed for the copy rules
      of §14.
    - An older client sees a refused row write as `ErrTableReadOnly`; a newer one also gets
      `ErrRowPolicy`.

### 17.3 Not built yet

- The `policy`-provenance categorical index (§5.7). An equality policy uses whatever index the
  attribute already has.
- Derivative inheritance (§5.8): continuous aggregates and schedule outputs do not copy their
  base's policies yet.
- Acting through Flight SQL, and adoption in htcondor-api and htcondor-iri. The Go client has
  `WithActingUser` and `SetRole`.
- Lint for policy attributes absent from sampled rows, for whole-table watches held by subject
  sessions, and for derivatives readable more widely than their base.
