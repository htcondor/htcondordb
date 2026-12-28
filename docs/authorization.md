# Authorization & security

## Access levels

One authenticated CEDAR connection carries an entire `dbrpc` multiplex. The
access level is decided once, at connect time, from the authenticated identity
(re-evaluated per connection, so a reconfigure takes effect on the next
connection):

- **READ** — read-only, and every returned ad has its private (secret)
  attributes stripped (claim ids, capabilities, transfer keys).
- **WRITE** — read/write of ads in tables that have no owner, or whose owner
  is the session's identity (see below). Private attributes are still stripped: a submitter can add and update
  jobs without seeing other principals' secrets.
- **ADMINISTRATOR** — WRITE plus operator maintenance: the administrative table
  actions other than `encrypt.set` and `backup.key` (index/hot/compact/rewrite/
  retrain/schema/analyze, time travel, truncate, retention, rotate),
  convert-to-memory, snapshot of an encrypted table, restore, and resetting
  query statistics. Private attributes are still stripped.
- **DAEMON** — WRITE plus private attributes, every administrative table action
  (operator maintenance, encryption, backup key), exporter management, and the
  HA/replication surface (commit stream, raft transport, cluster control).

Neither ADMINISTRATOR nor DAEMON implies the other in HTCondor; an identity
authorized at both is served at DAEMON, which admits everything ADMINISTRATOR
does.

The command is registered at READ; the handler escalates to
WRITE/ADMINISTRATOR/DAEMON by re-checking the `ALLOW_`/`DENY_` policy on the peer. Private stripping and
read-only enforcement are implemented in `dbrpc` via per-connection
`ServeOptions`.

### Token scopes

A level counts only if it is inside the session's authorization bounding set,
as in HTCondor's daemons. The bounding set comes from the credential:

- An IDTOKEN's `condor:/<LEVEL>` scopes. A token with no such scope has no
  bounding set, and its identity's `ALLOW_` levels alone decide; other scopes
  are ignored.
- A SciToken's condor scopes (a WLCG token's `compute.*` scopes count as READ
  and WRITE). A SciToken is always bounded: one with no condor scope may not
  open a session at all.

Each level brings the levels it implies: `DAEMON` brings WRITE and READ,
`ADMINISTRATOR` brings WRITE and READ, `WRITE` brings READ. So a token scoped
to `condor:/READ` gets a READ session (read-only, private attributes stripped,
admin actions refused) even when `ALLOW_DAEMON` names its identity; the
DAEMON-level commands (`DBSyncControl`, `DBRaft`) are refused to it outright.
The bounding set is kept with the cached session, so a resumed session —
including one persisted by `SEC_PERSIST_SESSIONS` — keeps it.

A session the bounding set lowered logs it at Debug —
`htcondordb session level bounded by the credential's authorization limits …
allow_level=DAEMON level=READ limits=[READ]`. The Flight SQL endpoint applies
the same rule to the SciToken it verifies.

## Owned tables

Some tables have an owner: a writer inside the daemon, or the identities a
setting names. Every client other than the owner — DAEMON included — may only
read them:

| Owner | Tables | While |
|-------|--------|-------|
| schedd sync | `syncstatus` (the heartbeat); `jobs`, `users`, `jobsets`, `clusters`, `header`, `clusterprivate`, `logmeta` (job_queue.log); `job_metrics` (`HTCONDORDB_JOB_METRICS`); `history`; `epoch_history` | `HTCONDORDB_SYNC_SCHEDD` is on (`syncstatus`), and the source file is configured (the rest) |
| federation hub | `federation_sources` and each table in `HTCONDORDB_FEDERATE_TABLES` (`jobs`, `history`, `syncstatus`, `epoch_history`) | `HTCONDORDB_FEDERATE_SCHEDD_CONSTRAINT` or `HTCONDORDB_FEDERATE_SPOKES` is set |
| replication (cedar-sync) | each `HTCONDORDB_REPLICATE_<NAME>_TARGET` | the source is listed in `HTCONDORDB_REPLICATE_SOURCES` |
| schedules | `schedules` (definitions and status of [scheduled roll-ups](schedules.md)) and `schedule_meta` | always (`schedules` only once the scheduler created or adopted it) |
| history import | each managed `HTCONDORDB_HISTORY_IMPORT_<NAME>_TABLE` | the job is configured and the daemon runs the importer (not with `HTCONDORDB_MANAGE_HISTORY_IMPORT = false` or no `htcondordb-history-import` binary) |
| identities | each table `<name>` with a non-empty `HTCONDORDB_TABLE_<NAME>_OWNER` | the setting is non-empty |

Ownership follows configuration: it is re-evaluated on every reconfigure, and a
table is an ordinary table again once its writer is disabled. Names match
case-insensitively. A table has at most one owner: a configuration that gives
one table to two writers (a replication target named `jobs` on a hub, say) is
refused for whichever is applied second -- at startup the daemon exits, on a
reconfigure the writer already running keeps the table. A reconfigure that
moves a table from one writer to another (a hub becoming schedd sync) works in
one step: the taker is applied after the giver has let go.

Other clients may query and `WATCH` an owned table, but every write is refused with
`read-only table "<name>": … not permitted` (`dbrpc.ErrTableReadOnly`, a
deterministic error — do not retry): ad writes and commits, `DELETE`,
`CREATE`/`DROP` of that name, archive appends, convert-to-memory, restore, and
the admin actions that remove data (`truncate`, `rotate`, `retention.set`). The
row-preserving admin actions (index, hot set, compact, rewrite, retrain, schema,
analyze) still work. The consistent-mode `DBControl` write path applies the same
rule. The managed history importer writes its own tables over a session minted
for it; nothing else can.

### Tables owned by identities

`HTCONDORDB_TABLE_<NAME>_OWNER` gives table `<name>` to the clients that
authenticate as one of the identities it lists, such as an audit collector
writing over `dbrpc`. `<NAME>` is the table name upper-cased
(`HTCONDORDB_TABLE_AUDIT_SOURCES_OWNER` for `audit_sources`); the value is a
comma- or space-separated list of fully qualified users:

```
HTCONDORDB_TABLE_AUDIT_OWNER = auditd@pool.example
HTCONDORDB_TABLE_AUDIT_SOURCES_OWNER = auditd@pool.example
```

Entries match as the user entries of `ALLOW_WRITE` do: `*` globs, the domain
case-insensitively, and an optional `/host` part. A session that did not
authenticate matches no entry, `*` included.

Such a table is owned even before it exists: an owner creates it, as a mutable
table or an archive, and every other client is refused the name. An owner's
session still needs the usual level for each request: WRITE for ad writes,
`DELETE`, archive appends and `CREATE`/`DROP`; ADMINISTRATOR or DAEMON for
convert-to-memory, restore and the data-removing admin actions. Every other
session gets the refusals listed above, on `dbrpc` and on the consistent-mode
`DBControl` path alike. `DBSyncControl` does not act for the identities:
`truncate`, `rotate` and `retention.set` through it are refused, and `owner`
names the identities. To take the table back, unset the setting and
`condor_reconfig`.

### Operator actions on an owned table

Operators reach the data-removing actions on a table an in-process writer owns
through that writer, over `DBSyncControl`; the REPL does this on its own when
the direct action is refused:

- `.truncate history` / `.truncate epoch_history` — schedd sync wipes the
  archive and re-reads the history file from the start, in one step.
  `.truncate job_metrics` wipes the samples (they are not re-derived).
- `.truncate` of a job_queue.log table is refused: run `.resync jobs`, which
  rebuilds them from the current log.
- `.truncate syncstatus` is refused: it is one heartbeat row, rewritten every
  `HTCONDORDB_SYNCSTATUS_INTERVAL`.
- `.truncate` of a replica or import target is refused, since neither source
  resends what its cursor has passed: remove the source/job from the config and
  `condor_reconfig` first (and delete its cursor file to fill the table again).
- `.truncate` of a hub table is refused for the same reason. To remove one
  access point's rows use `.retire <schedd>`.
- `.rotate` and `.retention` work on any owned archive. For a schedd-sync
  archive the configured size cap (`HTCONDORDB_*_MAX_BYTES`) is re-applied when
  the daemon restarts or a reconfigure changes it.

## Table privileges

Each table has an owner and privileges, managed in SQL as in PostgreSQL. The
design is [docs/design/table-acl.md](design/table-acl.md); row-level security
and acting for another user are not built yet.

The level from `ALLOW_*` comes first, and the privileges only narrow it: a
`SELECT` grant to an identity without `ALLOW_READ` reads nothing, an `INSERT`
grant to one without `ALLOW_WRITE` writes nothing. `DECRYPT` is the exception:
it shows private and encrypted attributes on one table, which otherwise only
DAEMON sees.

### Statements

```sql
GRANT  privilege[, ...] ON [TABLE] <table>[, ...] TO   principal[, ...]
REVOKE privilege[, ...] ON [TABLE] <table>[, ...] FROM principal[, ...]
    privilege := SELECT | INSERT | UPDATE | DELETE | DECRYPT | ALL [PRIVILEGES]
    principal := PUBLIC | '<identity entry>' | CURRENT_USER | SESSION_USER

ALTER TABLE <table> OWNER TO '<identity entry>'[, ...]
ALTER TABLE <table> OWNER TO SESSION_USER     -- claim an unowned table
ALTER TABLE <table> OWNER TO NONE             -- release
```

`ALL` is `SELECT, INSERT, UPDATE, DELETE`; `DECRYPT` is never part of it. An
identity entry matches as an `ALLOW_WRITE` user entry does. `PUBLIC` is every
session `ALLOW_*` admits; a named entry never matches a session that did not
authenticate. The REPL sends each statement to the daemon on `DBTableACL`; a
statement is refused inside `BEGIN ... COMMIT`.

| Statement | Who |
|-----------|-----|
| `GRANT`/`REVOKE` `SELECT INSERT UPDATE DELETE` | the table's owner at WRITE, ADMINISTRATOR, DAEMON |
| `GRANT`/`REVOKE DECRYPT` | DAEMON |
| `ALTER TABLE ... OWNER TO '<entry>'` | ADMINISTRATOR, DAEMON |
| `ALTER TABLE ... OWNER TO SESSION_USER` on an unowned name | WRITE, as `HTCONDORDB_ACL_CLAIM` and `HTCONDORDB_ACL_CLAIM_TABLES` allow |
| `ALTER TABLE ... OWNER TO NONE` | the table's owner, ADMINISTRATOR, DAEMON |

With `HTCONDORDB_TABLE_<NAME>_ACL_LOCKED = true` only ADMINISTRATOR and DAEMON
change the table's ACL. A DAEMON session, and an FS session from this host as
root (uid 0), may run every statement on every table; the daemon's own account
is not enough.

Creating, dropping or otherwise reshaping an unowned table needs only WRITE,
as before, until privileges are stored for it; then it needs ADMINISTRATOR or
DAEMON.

A claim records the session's exact identity as owner. The first claim wins; a
repeated claim by the owner changes nothing. A claim works on a name no table
has yet; only the owner may then create it.

An owner, a claimer and a grantee are each one identity written `user@domain`:
an entry list, a `/host` part, a bare host or network, and a pattern (`*`, `?`,
`[`) are refused. `REVOKE` accepts any entry, to remove one stored earlier.
Config owners (`HTCONDORDB_TABLE_<NAME>_OWNER`) keep the full entry syntax.

`OWNER TO` moves the old owner's stored privileges to the new owner, except
`DECRYPT`, which moves only when DAEMON or local root makes the transfer.
`GRANT` and `REVOKE` find an existing grant to an entry whatever its case, as
entries match.

A refusal carries a code: `NotOwner`, `ConfigControlled`, `DaemonOwned`,
`Locked`, `RevisionMismatch`, `ClaimNotAllowed`, `NotFinalized`, `NotLeader`,
`MemberNotReady`, `EnforcementOff` or `BadRequest`.

### The default

A table with no stored privileges has the default, which is the behaviour
before table privileges existed:

| Table | Default |
|-------|---------|
| unowned | `PUBLIC`: `SELECT, INSERT, UPDATE, DELETE` |
| owned through `HTCONDORDB_TABLE_<NAME>_OWNER` or a stored owner | owner: all; `PUBLIC`: `SELECT` |
| owned by a writer inside the daemon | `PUBLIC`: `SELECT`; no session writes rows |
| unowned materialized view | `PUBLIC`: `SELECT` |

The first `GRANT` or `REVOKE` on a table stores the default with the change
applied. A config owner's rights are not stored: they come from
`HTCONDORDB_TABLE_<NAME>_OWNER` while it names the owner, and end when it no
longer does. A loaded record's owner or principal that is not one identity is
ignored and logged. `REVOKE ALL ON t FROM PUBLIC` makes a table private.

### What each privilege covers

| Operation | Privilege |
|-----------|-----------|
| any read of the table | `SELECT` (DAEMON reads every table) |
| writing a key that does not exist; archive append | `INSERT` |
| replacing or changing an existing key | `UPDATE` |
| destroying a key; `DELETE` with no `WHERE` | `DELETE` |
| `DELETE ... WHERE` | `DELETE` and `SELECT` |
| `INSERT ... SELECT` | `INSERT` and `UPDATE` on the target, `SELECT` on the source |
| `CREATE VIEW` | `SELECT` on the base table |
| any read through a view | `SELECT` on the view and on its base table |
| private and encrypted attributes in what the session may read | `DECRYPT` (through a view, on both) |

The REPL's `UPDATE` and `DELETE` read the matching keys first, so they also
need `SELECT`. Creating, dropping, truncating, rotating, retention and primary
key changes are not grantable: they need the level they always did, and on an
owned table the owner.

A refused read is `not readable table "<name>": … not permitted`
(`dbrpc.ErrTableNotReadable`); a refused write keeps the `read-only table`
prefix (`dbrpc.ErrTableReadOnly`). A change applies to the next request on an
open connection; a `WATCH` on a table whose ACL changed ends with
`access to table "<name>" changed`.

### Precedence

| Source | Owns | Changed by SQL |
|--------|------|----------------|
| a writer inside the daemon | the tables it maintains | owner: no (`DaemonOwned`); `SELECT` and `DECRYPT`: yes |
| `HTCONDORDB_TABLE_<NAME>_OWNER`, `_ACL_LOCKED` | the owner, the lock | no (`ConfigControlled`) |
| stored (`table_acls`) | the rest | yes |

A stored owner under a config owner is kept and applies again once the setting
is removed.

### Storage

The records are rows of `table_acls`, one per table. The daemon owns the table:
no session writes, creates or drops it, and only DAEMON reads it directly.
Leader-follower followers replicate it before every other table; in consistent
mode a statement is a raft batch proposed by the leader. Other nodes refuse
statements with `NotLeader` and the leader's address.

Stored rules apply only once table ACLs are *finalized* on a node, and
statements are refused (`NotFinalized`) until then:

- standalone, and a leader-follower leader, finalize when they first create
  `table_acls`, and record it in `table_acls.finalized` under the database
  directory;
- a leader-follower follower opens its replication session on `DBReplicate`
  with a hello, and follows the finalization its leader reports;
- a consistent cluster's leader finalizes, by a raft entry, once every voter
  reports that it supports table ACLs; that entry empties `table_acls`, and the
  finalization is kept in raft state, not in any table. After it, only ACL
  statements change `table_acls`, and a member without table-ACL support cannot
  register. This needs `HTCONDORDB_HA_MEMBERS`. Rows written into `table_acls`
  before finalization, a meta row claiming finalization included, are ignored
  and then removed; there is no recovery step to run on a consistent cluster.
  After a restart, a member serves nothing below DAEMON until it has replayed
  the raft log it held when it stopped.

A node that cannot establish its `table_acls` -- its finalization record lost,
a snapshot from before table ACLs or another daemon restored, a leader that did
not answer the hello -- applies none of its rules, refuses below DAEMON every
table they name, logs at Error, and reports it in `htcondordb_acl_lint`. Rows a
client wrote into `table_acls` where no rule can be legitimate (a cluster that
has not finalized, a leader from before table ACLs) are ignored, as that leader
ignores them. To recover, a DAEMON or local root session lists the rows with
`.acl unverified` (they end with a count and a digest), then runs
`.acl finalize <digest>` to keep exactly those rows, or `.acl discard` to remove
them, each logged. Every recovery attempt, refused or not, is audited. On a
leader-follower leader, finalize and discard end every follower's replication
session, so each follower says hello again and takes the new finalization. A
consistent member does not run them. Downgrading below the release that
finalized is not supported.

On a leader-follower leader, a DAEMON session that copies tables without the
hello -- an older follower -- is refused the copy of every table whose reads
are narrowed, and while one is connected the leader refuses statements that
narrow reads. The daemon's own children (exporters, as `condor@parent` or
`condor@family`) are not counted, and a standalone daemon or consistent cluster
gates no copier: run a leader with followers in leader-follower mode. A follower
applies each table's changes as they stream, so for as long as `table_acls`
lags, rows written after a statement that narrows reads are served under the
earlier rule.

New tables may not take a name beginning `htcondordb_`, or `table_acls`.
Existing tables with such a name keep working and are listed by lint.

### Catalog tables

| Table | One row per | Columns |
|-------|-------------|---------|
| `htcondordb_acl` | (table, principal, privilege), `OWNER` included | `Table`, `Principal`, `Privilege`, `Source` (`default`, `stored`, `config`, `daemon`), `GrantedBy`, `GrantedAt` |
| `htcondordb_acl_lint` | finding | `Table`, `Check`, `Message`, `Fix` |
| `htcondordb_policies` | policy | `Table`, `Name`, `Kind`, `Command`, `Roles`, `Using`, `WithCheck`, `Written`, `Dialect`, `GrantedBy`, `GrantedAt`, `Valid` |
| `htcondordb_rls` | table with row-level security settings | `Table`, `Enabled`, `Forced`, `Revision`, `ChangedBy`, `ChangedAt` |
| `htcondordb_impersonation` | `IMPERSONATE` grant | `Grantee`, `Users`, `GrantedBy`, `GrantedAt` |

They are computed on each read from this node's registry, and read-only. They
are read by name and not listed by `ListTables` (`.tables`), and followers do
not replicate them. `htcondordb_acl_lint` is served at ADMINISTRATOR and DAEMON
only.

In the REPL, `.acl <table>` prints a table's ACL as the statements that
recreate it, with the config and daemon parts as comments, and
`.access explain <identity>[/host] <table> [op]` reports what an identity may do
and the rule that decides it. Explaining another identity needs ADMINISTRATOR.

### Row-level security

```sql
ALTER TABLE iri_metrics ENABLE ROW LEVEL SECURITY;
CREATE POLICY instance_totals ON iri_metrics FOR SELECT USING (Kind != "userhour");
CREATE POLICY own_rows ON iri_metrics FOR SELECT USING (same_user(User, current_user()));
```

Once row-level security is enabled on a table, a session subject to it reads
and changes only the rows its policies admit. Permissive policies (the
default) are OR'd and `AS RESTRICTIVE` ones AND'd; a command no permissive
policy covers sees no rows. `FOR SELECT` and `FOR DELETE` take `USING`,
`FOR INSERT` takes `WITH CHECK`, and `FOR ALL` and `FOR UPDATE` take both (`WITH
CHECK` defaults to `USING`). `TO` names the identities a policy applies to
(default `PUBLIC`). `ALTER POLICY` replaces the parts it names; `DROP POLICY`
removes one. The table's owner, ADMINISTRATOR and DAEMON run these statements.

A policy is a ClassAd expression over one row. It may call built-in functions
and `current_user()`, `session_user()`, `current_user_name()`,
`current_user_domain()` and `same_user(a, b)`, HTCondor's comparison of two
`user@domain` names. It may not read the clock, call `eval()` or a user
function, or refer to `TARGET.` or `PARENT.`. A stored policy that a later build
cannot apply admits no rows; lint reports it. Every attribute a policy reads must
hold a literal value: a row holding an expression there is admitted by no policy,
and a write that would leave one, by a session subject to the policies, is
refused.

DAEMON sessions are not subject to row-level security, and neither is an
owner named as one identity unless `ALTER TABLE ... FORCE ROW LEVEL SECURITY`. ADMINISTRATOR
is. Reads, aggregates, top-K, joins (each side under its own table), matches,
time travel, archives and Flight SQL all
answer from the admitted rows; a watch delivers a row that leaves the view as a
delete. A write whose row fails a policy is refused as a write to a read-only
table, naming the policy. A snapshot, `.stats`, the attribute profile and the
watch head of a table, and any view over it, are refused to a session subject to
its policies.

### Acting for a user

```sql
GRANT IMPERSONATE ON USERS 'alice@example.org', 'bob@example.org' TO 'portal@example.org';   -- ADMINISTRATOR or DAEMON
SET ROLE 'alice@example.org';     -- on the portal's connection
RESET ROLE;
```

Each entry names one user (only its domain may be a glob), and none may name a
daemon identity. A service holding `IMPERSONATE` may run requests as the users its entries name:
`SET [LOCAL] ROLE` in the REPL, or per request with the Go client's
`dbrpc.WithActingUser`. Such a request is checked against the user: its level
is the lower of the service's and the user's, it holds a privilege only when
both do, `DECRYPT` only when both do, and it reads under the user's policies
(and the service's own). A server that does not support acting users refuses
these requests rather than answering as the service. Revoking the grant takes
effect on the connection's next request. Each acting identity a connection
takes, and each refusal, is an `app.htcondordb.role.set` or
`app.htcondordb.role.refused` journal event naming both identities.

### Turning enforcement off

`HTCONDORDB_ACL_ENFORCE = false` ignores every stored owner and privilege and
serves config owners and in-process writers only. It takes effect on
`condor_reconfig` in both directions, is logged at Error on every reconfigure
and every hour while off, and shows as `ACLEnforcement = "off"` in the
collector ad and the `DBSyncStatus` reply. The stored records are kept. While
it is off, only DAEMON and local root sessions run ACL statements, and no
connection acts for a user.

### Mixed versions in HA

Set `HTCONDORDB_HA_MEMBERS` to the identities of the cluster's HTCondorDB
daemons before using table ACLs in HA. A leader-follower follower identifies
itself in its `DBReplicate` hello. A DAEMON session that copies tables without
one -- an older follower -- is refused the copy of each table whose reads are
narrowed, and while one is connected the leader refuses `REVOKE SELECT` and
`GRANT DECRYPT` with `MemberNotReady`, naming it. A consistent cluster finalizes
only once every voter supports table ACLs, and afterwards refuses to register
a member that does not.

### Audit

Every change is an `app.htcondordb.acl.changed` journal event, every refusal
`app.htcondordb.acl.refused`, and turning enforcement on or off
`app.htcondordb.acl.enforcement`. Each carries the statement, the session and
acting identities, the level, and for a change the record before and after.
The daemon log gets the same facts at Info.

## Commands (from the retired transferd block)

| Command | Int | Level | Purpose |
|---------|-----|-------|---------|
| `DBSession` | 74000 | READ | The multiplexed DB RPC session. |
| `DBReplicate` | 74001 | DAEMON (`HTCONDORDB_HA_MEMBERS`) | a leader-follower follower's replication session: a hello, then dbrpc ([table privileges](#mixed-versions-in-ha)). |
| `DBRaft` | 74002 | DAEMON (`HTCONDORDB_HA_MEMBERS`) | Raft transport tunneled over CEDAR. |
| `DBControl` | 74003 | WRITE | Consistent-mode control (leader discovery, peer registration, write-batch apply). |
| `DBSyncControl` | 74004 | DAEMON | Sync control: `resync` a schedd-sync tailer or exporter; `truncate`/`rotate`/`retention.set` an owned table through its owner; `owner` (who owns a table); `retire` a federation hub's source. |
| `DBSyncStatus` | 74005 | READ | Sync health ad. |
| `DBUserFuncControl` | 74006 | DAEMON or ADMINISTRATOR | Register, replace, remove and list stored user functions. |
| `DBBackupControl` | 74007 | DAEMON | Take a snapshot now; verify snapshots. |
| `DBScheduleControl` | 74008 | ADMINISTRATOR | `CREATE SCHEDULE` / `DROP SCHEDULE` ([scheduled roll-ups](schedules.md)). |
| `DBTableACL` | 74009 | READ (each statement decides) | `GRANT`, `REVOKE`, `ALTER TABLE ... OWNER TO`, `.acl`, `.access explain` ([table privileges](#table-privileges)). |
| `AUDIT_READ` | 74500 | READ and `ALLOW_AUDIT` (DAEMON while `ALLOW_AUDIT` is unset) | Read the daemon's audit journal. Served only while the journal is on (`HTCONDORDB_AUDIT_LOG`). |

## Getting WRITE

Two independent things must both hold for a client to write (INSERT/UPDATE/DELETE):

1. **The client is authenticated**, so the daemon has an identity to authorize.
   HTCondor's default `SEC_*_AUTHENTICATION` is `OPTIONAL`, and OPTIONAL on both
   ends negotiates to *no* authentication — leaving the peer anonymous (`user=""`)
   and read-only. htcondordb therefore *prefers* authentication by default (it
   runs whenever a mutually-supported method exists, e.g. `FS` for a local client,
   and still admits a peer with no method as read-only). You normally don't need
   to set anything; to force it, `SEC_DEFAULT_AUTHENTICATION = REQUIRED`.

2. **The identity is authorized for WRITE.** With `ALLOW_WRITE` unset, WRITE is
   fail-closed (denied), even for an authenticated user — so you must grant it.

Quick start for **local development** (anonymous writes, no auth needed):

```
ALLOW_WRITE  = *
ALLOW_DAEMON = *          # only if you use an HA mode
```

**Identity-based** (recommended for real use): let FS/TOKEN/SSL map the user and
authorize that identity:

```
SEC_DEFAULT_AUTHENTICATION = PREFERRED      # (htcondordb already prefers it)
ALLOW_WRITE  = you@your.uid.domain
ALLOW_DAEMON = other-daemon@your.uid.domain
```

The daemon logs each connection's outcome at Info —
`htcondordb session opened … user=<fqu> level=READ|WRITE|DAEMON` — which is the
quickest way to see the identity you mapped to and the level it was granted.

Standard `SEC_*` and `ALLOW_`/`DENY_` knobs configure security and authorization.
