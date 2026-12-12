# Design sketch: per-table access control stored in the database

**Status:** draft for review. Nothing here is built.
**Problem owner:** "setting table owners and read/write/decrypt permissions programmatically in
addition to config file. Seems like all these rules are going to be fiddly for a human to get
right."
**Grounded in** `server/owners.go`, `server/owner_identity.go`, `server/server.go`
(`ServeOptionsFor`, `serveOptionsFor`), `cmd/htcondordb/tableowners.go`,
`cmd/htcondordb/userfunccontrol.go`, `schedule/trust.go`, `ha/consistent/{control,fsm}.go`,
`ha/leaderfollower/replicator.go`, and classad's `dbrpc/{server,table_gate,authz}.go` and
`db/encrypt.go` at v0.54.1.
**Siblings:** [authorization.md](../authorization.md) (what exists),
[stored-user-functions.md](stored-user-functions.md) (the same "a daemon-owned table, written
through an administrative command" shape), [ha.md](../ha.md), [federation.md](../federation.md).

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
matched as `ALLOW_WRITE` user entries.

Missing:

- any per-table read rule: every READ session reads every table;
- row-level read scoping;
- per-table private-attribute visibility (`encrypt.set` chooses *what* is sealed, DAEMON-only;
  *who* sees sealed values is fixed at DAEMON);
- any way to set ownership except a config line on the htcondordb host;
- any way to ask "what can identity X do to table Y, and why".

**The driving case.** htcondor-iri keeps eight `iri_*` tables. Its package ships
`HTCONDORDB_TABLE_IRI_*_OWNER = condor@$(UID_DOMAIN)` for each. A host whose config was written by
hand, or whose htcondordb runs on a different machine from the package, misses them, and the
tables are writable by any WRITE identity. `iri_metrics` holds per-user upload/download rows
(`Kind == "userhour"`, `User`) beside instance totals, and every READ identity reads all of them.

## 2. The model

### 2.1 The ACL record

Every table has an *effective ACL*. Fields:

| Field | Meaning | Default (no record, no config) |
|-------|---------|-------------------------------|
| `Owner` | Identity entries that own the table: write rows, `CREATE`/`DROP`, data-removing admin actions, edit the ACL's owner-editable fields. | none (unowned) |
| `Writers` | Identity entries that may write rows (ad writes, commits, `DELETE`, archive appends). Not `CREATE`/`DROP`/`truncate`/`rotate`/`retention.set`/restore/`ALTER ... PRIMARY KEY`, and not ACL edits. | none |
| `Readers` | Identity entries that read every row. | absent = every session that may open `DBSession` |
| `RowScope` | An attribute name and a match form (§7). When set, a session admitted at READ that is not a full reader sees only rows whose attribute names it. | none |
| `Decrypt` | Identity entries that see private and encrypted attributes of this table's rows. | none (DAEMON only, as today) |
| `Locked` | When true, only ADMINISTRATOR or DAEMON may change the ACL; claim and release are refused. | false |

`Readers` present and empty means only the owner, writers and DAEMON read the table. Each field
carries a **source**: `default`, `stored` (from the database), `config`, or `daemon`
(an in-process writer). Stored records also carry `Revision` (incremented on every change),
`ChangedBy` and `ChangedAt`.

### 2.2 How a request is decided

For a session at level L with authenticated identity I, on table T:

**Read.**
1. L is DAEMON: every row, private attributes included. (Followers, raft members and the
   replication surface depend on this; it is not configurable.)
2. `Readers` and `RowScope` both absent: every row (today's behaviour).
3. I matches `Owner`, `Writers` or `Readers`: every row.
4. `RowScope` set: the rows I's identity selects (§7).
5. Otherwise: refused, `not readable table "<T>"`.

**Private attributes.** Visible if L is DAEMON, or I matches `Decrypt` and step 1–4 admitted the
read. A `Decrypt` identity under a row scope sees private attributes of its visible rows only.

**Row writes.** L ≥ WRITE (unchanged), then:
- T has an in-process owner: only through that writer (unchanged).
- T has `Owner` or `Writers`: I must match one of them.
- Neither: allowed (today's behaviour).

**DDL and data removal** (`CREATE`/`DROP`, `truncate`, `rotate`, `retention.set`, restore,
convert-to-memory, `ALTER ... PRIMARY KEY`): L as today, and when T is owned, I must match `Owner`.

**Invariant: the ACL only narrows.** No field raises a session's level. A `Readers` entry whose
identity lacks `ALLOW_READ` reads nothing; an `Owner` entry without `ALLOW_WRITE` writes nothing;
an `Owner` still needs ADMINISTRATOR for `truncate`. The single exception is `Decrypt`, which
grants something only DAEMON has today, and is therefore settable only at DAEMON (the level of
`encrypt.set`, which decides what is sealed).

**ADMINISTRATOR is subject to `Readers` and `RowScope`** like any non-DAEMON session. An
administrator can change the ACL, and every change is audited (§6.4), so access is never silent.

### 2.3 When a change applies

Levels are decided at connect time. ACL decisions are not: the gates read a lock-free snapshot of
the registry on every request, as `TableOwners.WriteGate` does now. So an ACL change applies to
the next request on an existing connection. A query already streaming finishes under the rights it
started with. A running watch on a table whose rights changed for that session ends with an
error (`access to table "<T>" changed`); the client re-opens it and gets the new rights.

## 3. Identity matching

`Owner`, `Writers`, `Readers` and `Decrypt` entries are matched exactly as
`HTCONDORDB_TABLE_<NAME>_OWNER` entries are now, by the existing `identityMatcher`
(`server/owner_identity.go`): an `authz.Policy` whose only setting is `ALLOW_WRITE = <entries>`.
So: `user@domain`, `*` globs, the domain case-insensitive, an optional `/host` part. A session
that did not authenticate matches no entry, `*` included. The per-connection match cache the
write gate keeps is shared by all four fields.

Entries never name levels (`DAEMON`, `ADMINISTRATOR`): levels come from `ALLOW_*`, and §2.2
already says what each level gets.

`RowScope` matching is different, because it compares a value in a row with the session's
identity rather than an identity with a pattern; §7.2 gives its rules.

## 4. Storage, replication, backup

### 4.1 A daemon-owned system table

ACL records live in a mutable table, `table_acls`, one row per table that has a stored ACL, keyed
by the folded table name. It is owned by an in-process writer (owner name `acl`, alongside
`schedd-sync`, `federation`, …), so no session writes it directly; records change only through
the command in §5. Direct reads of `table_acls` are DAEMON-only (a built-in rule, not a
record); everyone else reads ACLs through `acl.get`.

Why a table rather than per-table metadata files (`indexcfg.json`, `archiveconfig.json`):

- **Replication comes free.** Followers replicate every mutable table's rows; consistent mode
  applies every write batch on every node. Per-table metadata replicates in neither (a
  `PRIMARY KEY` declaration is polled out of band every 5 s, see [ha.md](../ha.md)).
- **Backup comes free.** A snapshot covers mutable tables and not per-table config files
  ([backup-restore.md](../backup-restore.md)).
- **An ACL must exist before its table does** (claiming a name, §6), and must survive `DROP`.
  Metadata in a table's directory does neither.

A row per table, not a row per grant, so one change is one row write and needs no multi-row
transaction in any mode.

**Adoption.** A `table_acls` a client created before the daemon claimed the name looks the same as
the daemon's. The scheduler solved this for `schedule_meta` (`schedule/trust.go`): a meta record
carries a random token, and the daemon trusts the table only when the token matches the one in a
file under `HTCONDORDB_DIR`. `table_acls` uses the same `TrustStore`. A `table_acls` holding rows
and no trusted token is not adopted: the daemon logs it at Error, serves config-only ACLs, reports
it in `access lint`, and refuses every ACL write until an administrator drops or renames the table.
It does not stop the daemon (the same reasoning as a bad stored user function: a daemon that will
not start cannot be used to repair what stops it).

### 4.2 The registry

`TableOwners` grows into `TableACLs`: it holds the effective ACL per folded table name, published
as an immutable snapshot. Inputs, in increasing precedence: stored records, config fields,
in-process owners (§4.4). The stored input is maintained by a local `Watch` on `table_acls`, not
by the code path that wrote the row. So the same code is correct in every mode: on a standalone
daemon or a leader the row came from `acl.set`; on a follower it arrived by replication; in
consistent mode the raft FSM applied it. Each node's registry follows its own copy of the table.

### 4.3 HA and federation

- **leader-follower.** ACL writes go to the leader (followers are read-only, so `acl.set` on a
  follower is refused with the leader's address). Followers enforce the replicated records.
  `table_acls` joins `schedule_meta` in `ReplicatorConfig.Order` ahead of every other table and
  in `Replay`, so a follower never serves a table's rows before it holds the table's ACL, and an
  upgraded follower sees records that arrived before it ran an ACL-aware build. A narrowing takes
  effect on a follower when its row replicates (normally under a second).
- **consistent.** An ACL change is a raft batch on `table_acls`, proposed by the leader. Every
  node applies it and its registry picks it up through the local watch. §6.2 covers the
  check-then-write that claim needs.
- **Config differs per node.** Config overlays are per node; stored records are cluster-wide. Two
  nodes with different `HTCONDORDB_TABLE_*` settings enforce different effective ACLs. `access
  lint` (§9) compares a digest of the effective ACL across members.
- **Federation.** ACLs are not federated. A hub's tables are owned by the hub, and `Readers`,
  `RowScope` and `Decrypt` on them are set on the hub. `table_acls` is refused as a value in
  `HTCONDORDB_FEDERATE_TABLES` and `HTCONDORDB_REPLICATE_SOURCES`. A spoke that row-scopes a
  federated table must list the hub's identity in `Readers`, or the hub mirrors only the rows that
  name the hub; lint flags a whole-table watch from a scoped session for this reason.

### 4.4 Precedence with existing owners

| Source | Owns | ACL fields it controls | Can the API change it? |
|--------|------|------------------------|------------------------|
| In-process writer (schedd sync, federation, replication, schedules, history import, `user_functions`, `table_acls`) | the tables it maintains | `Owner` (`daemon:<writer>`); `Writers` is empty | no; claim refused |
| Config (`HTCONDORDB_TABLE_<NAME>_*`) | the fields it sets | each field set in config | no for those fields (§5.4) |
| Stored (`table_acls`) | the remaining fields | the rest | yes |

`Readers`, `RowScope` and `Decrypt` are settable on tables an in-process writer owns. That is the
main use outside iri: `RowScope` on `jobs` and `history` lets users see their own jobs.

A stored `Owner` for a table that later gets an in-process writer (a table claimed, then made a
replication target) is shadowed, not an error; explain and lint report it. Config-vs-in-process
conflicts keep today's behaviour (refused: at startup the daemon exits, on reconfigure the running
writer keeps the table).

Audit tables written by an audit collector keep working unchanged:
`HTCONDORDB_TABLE_AUDIT_OWNER` stays the owner. Adding `HTCONDORDB_TABLE_AUDIT_READERS` restricts
who reads them.

### 4.5 Backup and restore

Snapshots include `table_acls`, so restoring a snapshot at startup restores stored ACLs; config
overlays apply on top as usual. A restore of `table_acls` over `dbrpc` into a running daemon is
refused (it is daemon-owned). For moving ACLs between deployments or keeping them in version
control: `htcondordb-cli table acl export` writes the stored records as ClassAds, and `table acl
import` applies them through `acl.set` (ADMINISTRATOR or DAEMON, each record audited).

## 5. API

### 5.1 A command, not dbrpc admin actions

ACL operations travel on a new CEDAR command, `DBTableACL` (74009), a ClassAd request/response like
`DBUserFuncControl`. It is registered at READ; the handler checks the level and identity each
action needs. Reasons for a command rather than `AdminTable` actions in `dbrpc`:

- the decision depends on identity matching, `ALLOW_*` policy, the audit journal and the adoption
  token, which all live in htcondordb, not in classad;
- `dbrpc`'s `requestLevels` is a static level per action, and `acl.set`'s requirement depends on
  who owns the table;
- it adds no opcode to a protocol other people's clients speak.

The read-side enforcement does need `dbrpc` changes (§7.4, §8), but those are server-side
`ServeOptions` hooks with no wire change.

### 5.2 Actions

| Action | Who | What |
|--------|-----|------|
| `get` | any session that may read T | Owner, the session's own rights and whether a row scope applies to it. The full record, with sources, to ADMINISTRATOR, DAEMON and T's owner. |
| `list` | ADMINISTRATOR, DAEMON | Every effective ACL that differs from the default, with sources. |
| `claim` | WRITE, authenticated, allowed by `HTCONDORDB_ACL_CLAIM` / `_CLAIM_TABLES` | §6. |
| `set` | ADMINISTRATOR or DAEMON for any field except `Decrypt`; DAEMON for `Decrypt`; T's owner for `Writers`, `Readers`, `RowScope` when not `Locked` | Replace the named fields. Optional `IfRevision` makes it compare-and-set. |
| `release` | T's owner when not `Locked`; ADMINISTRATOR, DAEMON | Clear `Owner` and `Writers`. Read-side fields stay. |
| `lock` / `unlock` | ADMINISTRATOR, DAEMON | Set `Locked`. |
| `reset` | ADMINISTRATOR, DAEMON | Delete the stored record (config and in-process fields remain). |
| `explain` | ADMINISTRATOR, DAEMON for any identity; any session for itself | §9. |
| `lint` | ADMINISTRATOR, DAEMON | §9. |

Every field set through `set` is validated before anything is written: identity entries parse as
`ALLOW_WRITE` entries, `RowScope` names one attribute (no expression) and a known form, and no
field controlled by config or an in-process writer is named. A refused request changes nothing.

Responses carry `Result`, `ErrorString`, a stable `ErrorCode` (`NotOwner`, `Locked`,
`ConfigControlled`, `DaemonOwned`, `RevisionMismatch`, `ClaimNotAllowed`, `NotAdopted`) and the
record after the change.

### 5.3 Surfaces

**CLI.**

```
htcondordb-cli table acl show [<table>]
htcondordb-cli table acl set <table> [-owner E] [-writers E] [-readers E|-readers-any]
                                     [-row-scope Attr[:fqu|:user]|-no-row-scope] [-decrypt E]
                                     [-if-revision N]
htcondordb-cli table acl claim <table> [-readers E] [-row-scope ...] [-create mutable|archive]
htcondordb-cli table acl release|lock|unlock|reset <table>
htcondordb-cli table acl export [-as-config] > acls.ad
htcondordb-cli table acl import acls.ad
htcondordb-cli access explain <identity>[/host] <table> [read|write|ddl|private|acl]
htcondordb-cli access lint
```

`E` is a comma- or space-separated entry list as in config. `export -as-config` prints the
equivalent `HTCONDORDB_TABLE_*` lines (§10.3 uses it for rollback).

**Go client.** A small package (`tableacl`) wraps the command for the CLI and for services such as
htcondor-iri, with `Claim(ctx, table, opts)` returning the effective record.

**REPL.** `.acl [table]` shows; `.acl set|claim|release ...` mirror the CLI and dial
`DBTableACL` the way `.resync` dials `DBSyncControl`. No `GRANT`/`REVOKE` SQL: the REPL's SQL runs
over `dbrpc`, and the ACL is not a `dbrpc` concept (§5.1). When a query is refused or row-scoped,
the REPL prints one line saying so, as it does today for an owned table's write refusal.

**Arrow Flight SQL.** Read-only, so no ACL surface. The endpoint must build its `ServeOptions`
through the server's `ServeOptionsFor` (today `flightsvc/session.go` builds its own in
`levelOptions`), so the read gate, row scope and per-table private visibility apply, including to
the in-process `LocalSession` reader. `CommandGetTables` omits tables the session may not read.

**Discovery.** A client asks before calling: the daemon advertises `HTCondorDBTableACL = 1` in its
collector ad and `DBSyncStatus` reply. A daemon that advertises nothing is `SupportUnknown`; the
client may try the command and treats "command not found" as unsupported.

### 5.4 Config

Per-table knobs, all optional, each controlling one field:

```
HTCONDORDB_TABLE_<NAME>_OWNER       = <entries>          # existing
HTCONDORDB_TABLE_<NAME>_WRITERS     = <entries>
HTCONDORDB_TABLE_<NAME>_READERS     = <entries>
HTCONDORDB_TABLE_<NAME>_ROW_SCOPE   = <Attr>[:fqu|:user]
HTCONDORDB_TABLE_<NAME>_DECRYPT     = <entries>
HTCONDORDB_TABLE_<NAME>_ACL_LOCKED  = true|false
```

No suffix is a suffix of another, so `HTCONDORDB_TABLE_FOO_READERS_OWNER` is unambiguously the
owner of `foo_readers`. (A knob ending `_ROW_OWNER` would have parsed as the owner of table
`<name>_row` under today's parser, which is why the field is `ROW_SCOPE`.)

Daemon-wide knobs:

| Knob | Default | Meaning |
|------|---------|---------|
| `HTCONDORDB_ACL_CLAIM` | `*` | Identity entries that may `claim`. Empty disables claims. |
| `HTCONDORDB_ACL_CLAIM_TABLES` | `*` | Table-name globs that may be claimed. |
| `HTCONDORDB_ACL_ROW_SCOPE_DOMAINS` | `$(UID_DOMAIN)` | Domains accepted by the `user` row-scope form (§7.2). |

**A config-set field locks that field.** `set` naming it is refused with `ConfigControlled` and
the knob's name. The stored value underneath is kept, not overwritten; explain shows both; unset
the knob and reconfigure, and the stored value applies again.

Alternatives considered:

- *Config seeds the stored record at startup, then the API wins.* A reconfigure would not be
  authoritative, and a host's config would silently stop meaning anything after the first API
  edit. Rejected.
- *Config overwrites the stored record.* With HA, nodes with different config would rewrite a
  replicated row against each other on every restart. Rejected.
- *The stored record wins over config.* An administrator's config file would be overridden by any
  owner. Rejected: Brian's stance is that the site decides.

**Startup.** Open or adopt `table_acls`; build the stored input from its rows; overlay config;
overlay in-process owners as each manager claims its tables; publish. Config fields that name a
table with no stored record and no live table are kept (the table is owned before it exists, as
today) and reported by lint, which catches typos such as `IRI_INCIDENT` for `iri_incidents`.

**Reconfigure.** Re-read the config overlay, re-publish. Stored records are untouched. The new
snapshot applies to the next request on every connection (§2.3).

## 6. Service self-registration

### 6.1 Claim

`claim T` succeeds when T has no owner of any source and the session passes
`HTCONDORDB_ACL_CLAIM`/`_CLAIM_TABLES`. It writes a record with `Owner` = the session's exact
authenticated identity (no globs, no host part), `Writers` empty, `Readers` and `RowScope` as the
request gives them (absent = default), `Decrypt` empty, `Locked` false. With `-create`, the daemon
also creates T as a mutable table or archive if it does not exist.

A claim works on a name that does not exist (the table is then owned before it exists, and only the
owner may create it) and on an existing unowned table. Claiming an existing unowned table gives
the claimer nothing WRITE did not already give it: any WRITE session can drop and re-create an
unowned table today.

Outcomes:
- claimed: the record is written and audited;
- already owned by the caller (stored or config): success, no write, no audit record;
- owned by anyone else, or by an in-process writer: `NotOwner` / `DaemonOwned`, naming the owner's
  source but not, for a non-admin caller, its identities;
- `Locked` or not allowed by the claim knobs: refused.

### 6.2 Atomicity: first claim wins

- **standalone and leader-follower leader:** `TableACLs` serializes ACL writes under one mutex;
  the check and the row write happen inside it. Followers refuse.
- **consistent:** the leader takes the same mutex, calls raft `Barrier()` so every committed entry
  is applied to its FSM (and therefore to its registry), checks, and proposes the batch. A leader
  change between check and propose fails the propose (not leader), and the new leader's
  `Barrier()` includes anything the old leader committed. No new raft op kind is needed. The
  alternative, a conditional op applied in the FSM, changes the raft log format and needs the
  `HTCONDORDB_RAFT_WIRE_WRITES`-style upgrade dance; not worth it for this.

`set` with `IfRevision` uses the same path, so two administrators editing at once get
`RevisionMismatch` rather than a lost update.

### 6.3 What a service does

htcondor-iri at startup, for each `iri_*` table:

```go
rec, err := tableacl.Claim(ctx, t, tableacl.ClaimOptions{Create: kindOf(t)})
```

with `iri_metrics` (or a split-out per-user table, §12 Q4) claimed with `RowScope: "User:fqu"`.
`err == nil` whether it claimed now, claimed before, or is the owner by config. `NotOwner` is
fatal for that table and logged with the owner's source. The packaged
`HTCONDORDB_TABLE_IRI_*_OWNER` lines remain valid and are redundant once every supported htcondordb claims (lint reports "config owner
agrees with stored owner").

### 6.4 Audit

Every `claim`, `set`, `release`, `lock`, `unlock`, `reset` and `import` that changes a record, and
every refusal of one, is recorded in the daemon's journal with `RecordApp` (golang-htcondor
`audit.AppEvent`, readable over `AUDIT_READ`), as `app.htcondordb.acl.changed` or
`app.htcondordb.acl.refused`. Details: table, action, actor identity, actor level, the fields
before and after, revision, and the refusal code. The same facts go to the daemon log at Info. The
record itself keeps `ChangedBy`/`ChangedAt`/`Revision`. With no journal configured
(`HTCONDORDB_AUDIT_LOG` empty) only the log line and the record remain.

An administrator takes a table back with `set -owner`, `reset`, or `lock`.

## 7. Row-level read scoping

### 7.1 Declaration

`RowScope = <Attr>[:<form>]`, one attribute, no expression: an attribute keeps the predicate
pushable into the planner (§7.5) and explainable in one line. Forms:

- `fqu` (default): the attribute holds `user@domain`. HTCondor's `User` job attribute has this
  form.
- `user`: the attribute holds a bare user name, like HTCondor's `Owner`. It matches a session only
  when the session's domain is in `HTCONDORDB_ACL_ROW_SCOPE_DOMAINS`.

### 7.2 Matching

For a session authenticated as `u@d`:

- `fqu`: a row is visible when its attribute is a string `u'@d'` with `u'` identical to `u`
  (case-sensitive) and `d'` equal to `d` ignoring case. This is `authz.SameUser`, the comparison
  HTCondor uses for fully qualified users.
- `user`: a row is visible when `d` is in the configured domains (case-insensitive) and the
  attribute is a string identical to `u`.
- A row whose attribute is missing, undefined, an error or not a string is not visible to a scoped
  session.
- An unauthenticated session sees no rows.

No host part, no globs: a scope compares a row with one identity.

### 7.3 What each read path does

The scope is a predicate the server conjoins to whatever the request reads from T, before
anything else happens to the rows.

| Path | Behaviour under a scope |
|------|-------------------------|
| Query, projected or raw, any wire form | Only visible rows. `LIMIT` counts visible rows. |
| Aggregates, `GROUP BY`, `COUNT`/`SUM`/…, user aggregates | Over visible rows only. Fast paths that answer from table-wide counts are not taken, because the constraint is no longer empty. |
| TopK | Ranked among visible rows. |
| Joins | Each side gets its own table's scope and private visibility. |
| `AS OF` / time travel | The current ACL applied to the historical rows. |
| Transaction reads (`LookupAd`, txn query) | An invisible key reads as not found. |
| `INSERT ... SELECT`, sub-selects, derived tables | The source side is read under the session's scope. |
| Watch | Upserts of visible rows are delivered. An upsert of a row that is not visible is delivered as a delete of its key, so a row that leaves the scope disappears from the client's copy. Deletes are delivered for every key. |
| Snapshot of T | Refused unless the session is a full reader. |
| `ListTables`, Flight `GetTables` | T listed (the session may read part of it). |
| Diagnostics that return values (`analyze`, value distributions, index suggestions with values, slow-query exemplars) | Refused unless full reader. Counts and sizes (`.stats`) stay visible. |
| `EXPLAIN` | Shows the injected predicate as `row scope: User = <you>`. |
| Schema (attribute names and types, Flight schema inference) | Table-wide: a scoped session sees which attributes exist. |

**Daemon-maintained derivatives** (materialized views, continuous aggregates, schedule outputs)
read their base as the daemon and are separate tables with their own ACL. Creating one over a
table with `Readers` or `RowScope` copies `Readers` to it, and copies `RowScope` when the scope
attribute is a group column or projected; otherwise its readers are the base's full readers. Lint
reports derivatives readable more widely than their base.

### 7.4 Where it is implemented

In classad's `dbrpc`, as server-side hooks with no wire change:

- `ServeOptions.TableAccess func(table string) TableAccess` returning `{Read: None|Scoped|Full,
  Private bool, Scope *RowScope}`, replacing the per-connection `IncludePrivate` decision on every
  path that names a table (`priv` today is one boolean per connection; it becomes one per table
  read, so a join reads each side with its own answer, and `BeginRedacted`/`WatchRedacted` are
  chosen per table).
- A read inventory, `tableReadTargets(o, body)`, parallel to `tableWriteTarget`: every opcode
  that reads a table names the tables it reads. An opcode with no entry is refused for a session
  with any non-`Full` answer, so a new opcode fails closed, as an unclassified admin action does
  in `authz.go`.
- `TableWritable` gains the write kind (`rows` vs `ddl`), which `tableWriteTarget` already knows,
  so `Writers` can write rows but not drop the table.
- A refusal is an error response with the text `not readable table "<T>": ...`, and a new
  `dbrpc.ErrTableNotReadable` sentinel, introduced the way `ErrTableReadOnly` was.

htcondordb builds `TableAccess` from the registry snapshot and the per-connection identity match
cache.

### 7.5 Cost

For full readers and unscoped tables: one atomic load and a map lookup per request, as the write
gate costs today.

For scoped reads the predicate is an equality the planner already handles. It is pushed as
`Attr == "<value>"` (ClassAd string `==` ignores case, so this is a superset that an index serves)
plus a residual exact check of the user part (§7.2) on the candidates. On a mutable table, setting
`RowScope` adds a categorical index on the attribute, recorded with provenance `acl` so the
auto-tuner's trimmer and unused-index drop leave it alone; removing the scope drops it. On an
archive, segment pruning is whatever the attribute already has; lint reports a scoped archive
whose attribute has no per-segment filter, since a scoped read of it scans every segment in the
time range.

A scoped watch evaluates the residual check per event; the cost is the per-event match only.

## 8. Decrypt

Today: private attributes (always sealed) and `encrypt.set` attributes are visible only to DAEMON
sessions. With `Decrypt` set on T, sessions matching it also see them, in T only. DAEMON always
does. With `Decrypt` unset nothing changes. `Decrypt` is DAEMON-only to set (§2.2) and may be
config-controlled (`HTCONDORDB_TABLE_<NAME>_DECRYPT`). Lint reports `Decrypt` on a table with no
encrypted attributes.

## 9. Explain and lint

**`access explain <identity> <table> [op]`** runs on the daemon, because only it has the `ALLOW_*`
policy and the registry. It reports, for each of `read`, `private`, `write`, `ddl`, `acl`:

```
identity  iri@ap1.example.org   level (ALLOW_*): WRITE   (a token's scopes can lower this)
table     iri_metrics           owner: condor@example.org (stored, claimed 2026-12-01 by condor@example.org)

read      SCOPED  RowScope User:fqu (config HTCONDORDB_TABLE_IRI_METRICS_ROW_SCOPE); not in Readers
private   NO      not DAEMON; Decrypt unset
write     NO      not Owner, Writers unset
ddl       NO      not Owner
acl       NO      not Owner, not ADMINISTRATOR/DAEMON
```

Each line names the rule and the source that decided it. With a `/host` part the host entries
are evaluated; without one, entries with a host part are reported as "depends on host".

**`access lint`** checks, each a warning with the fix:

- an unowned table written by exactly one non-administrative identity since start (the registry
  counts writer identities per unowned table in memory) — "claim it, or set
  `HTCONDORDB_TABLE_<NAME>_OWNER`";
- a config knob naming a table that does not exist and has no stored record (likely a typo);
- an `Owner`/`Writers` entry no `ALLOW_WRITE` entry admits; a `Readers` entry no `ALLOW_READ`
  entry admits;
- a stored owner shadowed by config or an in-process writer;
- a row-scoped table whose attribute is absent from sampled rows, or has no index/segment filter;
- a whole-table watch held by a scoped session (a hub or replicator that should be in `Readers`);
- a derivative readable more widely than its base;
- `Decrypt` on a table with nothing sealed;
- `table_acls` not adopted;
- HA members whose effective-ACL digest differs (each node reports its digest in `DBSyncStatus`).

## 10. Migration and compatibility

### 10.1 Defaults

With no stored record and no new knob, every effective ACL is today's: `Readers` absent, no
scope, `Decrypt` empty, owners from config and in-process writers. The `ServeOptions` a session
gets are equivalent to today's; a test asserts it (§11). Nothing changes until someone claims,
sets, or configures.

### 10.2 Mixed versions

- **Old clients** keep working. On tables with read-side fields they see either a refusal (an
  error string) or fewer rows. They cannot call `DBTableACL`; they do not need to.
- **New clients, old daemon.** No advertisement, and the command is not found; the client treats
  that as unsupported. htcondor-iri keeps its packaged `_OWNER` lines until its minimum
  htcondordb version claims.
- **leader-follower, mixed.** An old follower replicates `table_acls` as an ordinary table and
  enforces none of it, so its reads are unscoped. Upgrade followers before setting any read-side
  field. To enforce that rather than document it, a follower would announce ACL support when it
  opens its replication session (a new client-side session attribute; today the server learns
  nothing about a client's version), and the leader would refuse `set` of `Readers`, `RowScope`
  or `Decrypt` while a connected follower has not (§12 Q7).
- **consistent, mixed.** The same rule, with members announcing support when they register
  (`DBControl`): read-side fields are refused until every member has.
- **Federation.** ACLs are per daemon, so hub and spokes upgrade independently.

### 10.3 Rollback

A release without ACL support treats `table_acls` as an unowned table and enforces only config
owners. Before rolling back, `table acl export -as-config` prints `_OWNER` lines (the field old
releases understand) to keep owners enforced; read-side fields have no older equivalent.

Rows written to `table_acls` by clients while an older release ran would be trusted on
re-upgrade, because the adoption token is per table, not per row. Phase 0 therefore ships the
name reservation (daemon owns `table_acls`) one release before anything reads its rows, so a
rollback inside the supported window never leaves the table writable.

## 11. Phased plan

**Phase 0 — reserve and explain (htcondordb only).** The daemon owns `table_acls` and creates it
with its adoption token. `DBTableACL` with `get`, `list`, `explain`, `lint` over today's
config and in-process owners. CLI `table acl show`, `access explain`, `access lint`. No behaviour
change.

**Phase 1 — stored ownership and claim.** `TableOwners` becomes `TableACLs` with stored and config
inputs; `Owner`, `Writers`, `Locked`; `claim`, `set`, `release`, `lock`, `unlock`, `reset`,
`export`, `import`; audit events; the `_WRITERS` and `_ACL_LOCKED` knobs; the claim knobs.
classad `dbrpc`: write kind in `TableWritable`. HA ordering and replay. htcondor-iri claims its
tables.

**Phase 2 — table-level reads and Decrypt.** classad `dbrpc`: `TableAccess`, the read inventory,
per-table private visibility, `ErrTableNotReadable`, watch termination on change. `_READERS` and
`_DECRYPT` knobs. Flight builds options through the server. Mixed-version refusal (§10.2).

**Phase 3 — row scope.** Predicate injection and residual check, watch filtering, diagnostics
gating, `acl`-provenance index, derivative ACL inheritance, `_ROW_SCOPE` knob.

**Phase 4 — lint depth.** Writer counting, HA digests, derivative checks, archive filter checks.

### Tests

- **Parity.** With no ACL configured, `ServeOptionsFor` for every level equals today's (golden),
  and the existing authorization and owner suites pass unchanged.
- **Precedence matrix.** Every combination of in-process / config / stored for each field, the
  resulting effective ACL and its sources; table-driven, like `owners_test.go`.
- **Identity matching.** Entries against identities and hosts, checked against `authz.Policy`
  directly, as `owner_identity_test.go` does; `SameUser` cases for row scope (user case, domain
  case, missing `@`, non-string values).
- **Config parser.** Fuzz the `HTCONDORDB_TABLE_*` suffix parser: every generated knob maps to
  exactly one (table, field).
- **Inventory.** A test enumerates every `dbrpc` opcode and fails if one is in neither the read
  nor the write inventory nor an explicit "names no table" list.
- **Differential (row scope).** For random tables, identities and requests, the answer a scoped
  session gets equals the answer a full reader gets from a copy of the table holding only the
  visible rows. Drive it with classad's `aggfuzz` generators for aggregates, `GROUP BY` and TopK,
  and the repl join-arm suites for joins. The same harness checks `Decrypt` against a redacted
  copy.
- **Watch.** Random upsert/delete sequences that move rows in and out of scope; the client's
  materialized copy must equal a scoped query at the end.
- **Claim races.** N concurrent claims, standalone and in a 3-node consistent cluster with a forced
  leader change mid-claim: exactly one owner, one `acl.changed` event.
- **HA.** Set on the leader, enforced on the follower after replication; a promoted follower keeps
  the ACLs; an old-version follower blocks read-side `set`.
- **Adoption.** A pre-existing foreign `table_acls` is not adopted and the daemon still starts.
- **Audit.** Every mutation and refusal yields exactly one journal record with before/after.

## 12. Open questions for Brian

1. **May an owner set `Readers` and `RowScope`?** Recommended yes, unless `Locked`: the default is
   already "every READ identity", so an owner can only narrow it, and `lock` takes it away. The
   alternative is ADMINISTRATOR-only, which makes a service unable to protect its own per-user rows
   without a human.
2. **Claim existing unowned tables by default?** Recommended yes (§6.1: no power beyond WRITE).
   The alternative is new names only, which forces iri's existing deployments through an admin.
3. **Watch under a scope:** deliver deletes for every key (recommended, stateless) or keep a
   per-watch set of delivered keys so deletes of never-visible rows are suppressed (costs memory
   per watch and loses its state on resume).
4. **Rows without the scope attribute** are hidden from scoped sessions. `iri_metrics` mixes
   per-user and instance rows; recommended: iri moves per-user rows to their own table rather than
   adding a "missing attribute is public" option.
5. **ADMINISTRATOR subject to `Readers`?** Recommended yes (§2.2).
6. **`jobs`/`history` scope attribute:** `User:fqu` (recommended) or `Owner:user`.
7. **Mixed-version HA:** add the follower/member announcement and refuse read-side `set` while an
   old member is connected (recommended), or document the upgrade order only.
8. **Command vs `dbrpc` admin actions:** a separate command (recommended, §5.1), at the cost of the
   REPL dialing a second connection for `.acl`.
