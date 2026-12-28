# High availability (`HTCONDORDB_HA_MODE`)

htcondordb runs as a single daemon unless you tell it otherwise. Two replicated
modes are available; pick by what you need.

| Mode | Pick it to | Writes go to | Reads served by |
|------|-----------|--------------|-----------------|
| `standalone` (default) | run one daemon | the daemon | the daemon |
| `leader-follower` | spread read load, keep a warm standby | the leader | the leader and every follower |
| `consistent` | never lose an acknowledged write | the leader (clients are redirected there) | any node |

`leader-follower` replicates asynchronously: a follower can be behind, and a
write acknowledged by a leader that then dies may not have reached one. Use
`consistent` where that matters.

## `leader-follower`

### On the leader

An ordinary read/write daemon, plus the mode. Followers connect at DAEMON level,
so authorize them:

```conf
HTCONDORDB_HA_MODE = leader-follower
HTCONDORDB_ROLE    = leader

ALLOW_DAEMON = $(ALLOW_DAEMON), condor@users.htcondor.org/db2.example.org, condor@users.htcondor.org/db3.example.org
```

### On each follower

```conf
HTCONDORDB_HA_MODE = leader-follower
HTCONDORDB_ROLE    = follower
HTCONDORDB_LEADER  = <db1.example.org:9618?sock=htcondordb>

# Where the replication cursor is kept, so a restart resumes instead of re-reading.
# Defaults to $(SPOOL)/htcondordb/.replica_cursor.
#HTCONDORDB_CURSOR_FILE = /var/lib/condor/spool/htcondordb/.replica_cursor
```

A follower serves reads from its own copy and refuses writes. It replicates
every mutable table's rows, and each table's `PRIMARY KEY` declaration, which
it re-reads from the leader every few seconds. Send writes to the leader:

```sh
# read from the nearest follower
htcondordb-cli -addr '<db2.example.org:9618?sock=htcondordb>' -e "SELECT COUNT(*) FROM jobs"

# write to the leader
htcondordb-cli -addr '<db1.example.org:9618?sock=htcondordb>' -e "DELETE FROM machines WHERE Name == \"old.example.org\""
```

A `PRIMARY KEY` declaration is table metadata, not a row, so no change event
carries it. A follower reads every table's key from the leader when its session
opens, then again every `DiscoverInterval` (5 seconds). An `ALTER TABLE … PRIMARY
KEY` on the leader therefore reaches followers up to 5 seconds after its rows'
writes do. A follower promoted inside that window keeps the old key: its
`INSERT … SELECT` and schedule runs derive row keys from the old declaration.
Promotion is a restart with `HTCONDORDB_ROLE = leader`; if the old leader was
lost within seconds of an `ALTER`, repeat it on the new leader
(`ALTER TABLE t DROP PRIMARY KEY`, then `ALTER TABLE t ADD PRIMARY KEY (…)`).

### Check it

Each daemon logs its mode as it starts:

```
htcondordb starting ... ha_mode=leader-follower role=follower read_only=true
starting leader-follower replication leader=<db1.example.org:9618?sock=htcondordb>
```

Compare a row count on the leader and a follower to see how far behind it is.

## `consistent`

A write is proposed to a raft log and applied by every node once a quorum has
durably accepted it, so no acknowledged write is lost while a quorum survives.
Replication is tunneled over CEDAR, so it uses the same HTCondor authentication
and encryption as everything else — and every node needs DAEMON on every other.

### A three-node cluster

Bring up one node with `HTCONDORDB_RAFT_BOOTSTRAP` and point the rest at it;
each joiner registers itself, so you do not enumerate members by hand.

On `db1` (the one that bootstraps):

```conf
HTCONDORDB_HA_MODE       = consistent
HTCONDORDB_RAFT_BOOTSTRAP = true
HTCONDORDB_RAFT_SIZE      = 3
HTCONDORDB_NODE_ID        = db1
HTCONDORDB_HA_MEMBERS     = condor@users.htcondor.org

ALLOW_DAEMON = $(ALLOW_DAEMON), condor@users.htcondor.org/db2.example.org, condor@users.htcondor.org/db3.example.org
```

On `db2` and `db3` (same but for the id, and no bootstrap):

```conf
HTCONDORDB_HA_MODE = consistent
HTCONDORDB_RAFT_SEED = <db1.example.org:9618?sock=htcondordb>
HTCONDORDB_NODE_ID   = db2
HTCONDORDB_HA_MEMBERS = condor@users.htcondor.org

ALLOW_DAEMON = $(ALLOW_DAEMON), condor@users.htcondor.org/db1.example.org, condor@users.htcondor.org/db3.example.org
```

The bootstrap node admits the first `HTCONDORDB_RAFT_SIZE - 1` peers that
register and refuses the rest, so the quorum size is configured once, on one
node.

`HTCONDORDB_HA_MEMBERS` names the identities the cluster's HTCondorDB daemons
authenticate as, in the form of an `ALLOW_*` user entry (append `/host` to hold
one to a host). Only they may join or speak raft; unset, any DAEMON peer may.
Set the same list on every node, naming every member, itself included. The
leader refuses a joiner whose own list leaves the leader out, or that it cannot
reach, and the joiner logs why and tries again.

A `condor_reconfig` applies a changed list to new connections; one already open
stays open.

To fix membership at bootstrap instead, name every member on the bootstrap node
and leave `HTCONDORDB_RAFT_SEED` unset everywhere:

```conf
HTCONDORDB_RAFT_PEERS = db1@<db1.example.org:9618?sock=htcondordb> db2@<db2.example.org:9618?sock=htcondordb> db3@<db3.example.org:9618?sock=htcondordb>
```

### Reading and writing

Any node answers a read. A write needs `-consistent`, which routes it through
the cluster and follows the redirect to whichever node is leader — so the same
command works against any of them:

```sh
htcondordb-cli -addr '<db2.example.org:9618?sock=htcondordb>' -e "SELECT COUNT(*) FROM jobs"
htcondordb-cli -addr '<db2.example.org:9618?sock=htcondordb>' -consistent load -table machines < machines.ads
```

### Check it

```
consistent HA (raft over CEDAR) started node_id=db1 bootstrap=true cluster_size=3 peers=0
consistent HA: self-joining cluster ...
consistent HA: joined cluster ...
```

A joiner retries until the seed is up and has elected a leader, so
`waiting to join cluster` during a rolling start is expected rather than an
error.

### Upgrading

Where `HTCONDORDB_HA_MEMBERS` is already set, check before upgrading that it
names every existing member on every node: raft connections are now held to it,
and a member left out can no longer replicate.

A node reads snapshots and raft log entries only in the formats of its own
release or an older one. During a rolling upgrade, set this on each node as you
upgrade it:

```
HTCONDORDB_RAFT_WIRE_WRITES = false
```

Upgrading from a release before v0.35.0, also set:

```
HTCONDORDB_SNAPSHOT_WRITE_VERSION = 1
```

When every node runs the new release, remove the settings and restart the nodes
one at a time. Set them again before rolling back. While either is set, a
`NewClassAd` write in wire form is refused; text writes are unaffected.

## Knobs

| Knob | Default | Meaning |
|------|---------|---------|
| `HTCONDORDB_HA_MODE` | `standalone` | `standalone`, `leader-follower` or `consistent`. |
| `HTCONDORDB_ROLE` | `leader` | Leader-follower only: `leader` or `follower`. |
| `HTCONDORDB_LEADER` | — | Leader-follower only, required on a follower: the leader's address. |
| `HTCONDORDB_CURSOR_FILE` | `$(SPOOL)/htcondordb/.replica_cursor` | Where a follower keeps its stream position. |
| `HTCONDORDB_RAFT_BOOTSTRAP` | `false` | Consistent only: this node initializes a fresh cluster. Set it on exactly one. |
| `HTCONDORDB_RAFT_SIZE` | `0` | Consistent only, on the bootstrap node: the number of members to admit. |
| `HTCONDORDB_RAFT_SEED` | — | Consistent only, on a joiner: any existing member's address to register through. |
| `HTCONDORDB_RAFT_PEERS` | — | Consistent only: an explicit `id@address` member list, instead of seed-based joining. |
| `HTCONDORDB_HA_MEMBERS` | — | The identities of the cluster's HTCondorDB daemons; see [A three-node cluster](#a-three-node-cluster). |
| `HTCONDORDB_RAFT_WIRE_WRITES` | `true` | Consistent only: put wire records in the raft log. Set `false` during a rolling upgrade; see [Upgrading](#upgrading). |
| `HTCONDORDB_NODE_ID` | the advertised address | This node's stable identity in the cluster. |

Raft state is kept under `<HTCONDORDB_DIR>/raft/`, so a restarted node rejoins
with its committed log rather than bootstrapping again. Both modes need a
persistent `HTCONDORDB_DIR`.

[Scheduled roll-ups](schedules.md) run in `standalone` and on the leader in
`leader-follower`. `consistent` mode refuses them.

See [Configuration](configuration.md) for every knob and
[Authorization](authorization.md) for the DAEMON-level replication surface.
