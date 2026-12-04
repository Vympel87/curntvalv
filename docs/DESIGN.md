# curntValv — Design Document

Status: draft v0.1 · Working name: **curntValv**

## 1. What curntValv is

curntValv is a Postgres change data capture (CDC) server with a built-in, replicated
event log. It runs as a small cluster (usually 3 nodes) of one Go binary.

One sentence: **Kafka-grade replay and durability for Postgres changes, without
running Kafka.**

curntValv does three jobs in one process:

1. **Capture** — reads row changes from Postgres logical replication.
2. **Store** — keeps those changes in an ordered log, replicated with Raft.
3. **Deliver** — pushes changes to sinks (ClickHouse, webhook, ...) and lets
   applications subscribe directly.

### Goals

- No extra infrastructure: no Kafka, no ZooKeeper, no JVM, no external store.
- Survive the loss of one node (in a 3-node cluster) with no lost change.
- Replay: a new sink can start from the oldest retained change, without
  re-reading tables from Postgres.
- A slow or broken sink must never make the Postgres replication slot grow.
- Correctness is proven by automated fault tests, not by claims.

### Non-goals

- Not a general-purpose message broker. Only curntValv itself writes to the log.
- One source per cluster: Postgres, or MySQL since 1.1 (D35). Other
  databases may follow.
- No stream processing (joins, windows). Only simple filter/transform later.
- Not built for huge scale. Target: one Postgres, thousands of changes/second.

## 2. Architecture

```
                    Postgres (wal_level = logical)
                         │  replication slot, pgoutput
                         ▼
┌──────────────────────── curntValv node (leader) ────────────────────────┐
│                                                                    │
│  Source ──propose──► Raft ──replicate──► followers (2 other nodes) │
│  (leader only)        │                                            │
│                       ▼ committed entries                          │
│                 ┌───────────┐      ┌──────────────────────────┐    │
│                 │ Log (WAL) │      │ State machine (metadata) │    │
│                 │ = events  │      │ source LSN, sink offsets,│    │
│                 └─────┬─────┘      │ pipeline config, schemas │    │
│                       │            └──────────────────────────┘    │
│          ┌────────────┼─────────────┐                              │
│          ▼            ▼             ▼                              │
│     Sink runner   Sink runner   Subscribe API (gRPC)               │
│     ClickHouse    Webhook       any node can serve reads           │
│                                                                    │
│  HTTP: dashboard (embedded), /metrics, /healthz · CLI: `curntvalv ...`  │
└────────────────────────────────────────────────────────────────────┘
```

Every node runs the same binary and holds the same log. Only the **leader**
talks to Postgres and runs sinks. Followers replicate, serve subscribe reads,
and are ready to take over.

### Components

| Package (planned)      | Job |
|------------------------|-----|
| `internal/wal`         | Segmented append-only log on disk (CRC, crash repair, truncate, compact) |
| `internal/raft`        | Raft: election, log replication, snapshots. Written from scratch |
| `internal/fsm`         | State machine: metadata KV applied from committed entries |
| `internal/source/pg`   | Postgres logical replication reader (pgoutput) |
| `internal/event`       | Turns committed entries into row changes; shared JSON form |
| `internal/sink`        | Sink runner (offsets, retries) + ClickHouse and webhook sinks |
| `internal/retention`   | How much log to keep: age, size and block-sink limits (D5) |
| `internal/transport`   | Raft messages between nodes over gRPC (D10) |
| `internal/pb`          | Generated protobuf/gRPC code (from `proto/`) |
| `internal/server`      | Client-facing gRPC (admin, subscribe) |
| `internal/web`         | HTTP: health, Prometheus metrics, cluster view, change feed, dashboard (D13) |
| `client`               | Public Go package: subscribe to changes with failover (the only public API) |
| `cmd/curntvalv`             | Single binary: `curntvalv server`, `curntvalv status`, `curntvalv subscribe`, ... |

## 3. Key design decisions

### D1. The Raft log *is* the event log

We do not keep a second copy of events. Each committed Raft entry is one of:

- `TxBatch` — the row changes of one Postgres transaction (large transactions
  are split into several entries, the last one is marked `final`)
- `Meta` — a metadata command (sink offset update, config change, ...)
- `Noop` — written by a new leader at the start of its term

A consumer **offset is a Raft index**. Offsets can have gaps (because of
`Meta`/`Noop` entries); consumers must only assume they grow.

Why: one write path, one fsync, one thing to reason about. This is the same
idea as Kafka KRaft and Redpanda. Cost: log retention and Raft compaction are
now the same problem (see D5).

### D2. Raft is written from scratch

Libraries exist (`etcd-io/raft`, `hashicorp/raft`). We write our own because
(a) understanding consensus deeply is a goal of this project and (b) D1 needs
control over how the log is stored and truncated. The public test suite of the
project is the safety net. We follow the Raft paper closely and do not invent
protocol changes.

Raft core talks to the world through three small interfaces — `LogStore`,
`StableStore` (term + vote), `Transport` — so tests can run a whole cluster
in memory with a fake network.

### D3. Ingest is effectively-once (source → log)

- Each `TxBatch` carries the transaction's commit LSN.
- The state machine stores `source_lsn` = commit LSN of the last applied
  transaction. Because it is updated by applying the same entry, the event and
  the checkpoint are atomic.
- The leader acknowledges an LSN to Postgres **only after** the transaction is
  committed in Raft (stored on a majority).
- After a leader change, the new leader starts replication from `source_lsn`
  and drops any transaction with commit LSN ≤ `source_lsn`.

Result: a transaction is never lost (Postgres keeps it until a majority has
it) and never stored twice (LSN de-duplication). For transactions split into
several entries the state machine also records how far a partly stored
transaction got, so even its events are stored exactly once (D11).

Fencing: Postgres allows one active connection per slot. A new leader
terminates the old connection before it starts. The old leader cannot commit
anything anyway — its Raft term is stale.

### D4. Delivery is at-least-once, with idempotency keys (log → sink)

- Each sink has an offset stored in the state machine (through Raft).
- A sink runner reads entries after its offset, delivers them, then advances
  the offset. If it crashes between the two steps, some events are delivered
  again.
- Every event has a stable key: `(commit LSN, position in transaction)`.
  Sinks use it to make redelivery harmless (ClickHouse changelog table as a
  `ReplacingMergeTree` keyed by it, the webhook's event `id`; see D12).

We say "no lost events, no visible duplicates for idempotent sinks". We do
not claim exactly-once in general.

### D5. Retention and compaction

- Snapshots contain **only metadata** (the state machine), never events.
- Retention is by age and/or size, per node: `--retention-age 7d`,
  `--retention-bytes 10GB`. The default keeps everything. The log is stored
  in segments (`--wal-segment-bytes`, default 64MB) and only whole segments
  are removed, never the active one. A segment is removable when its last
  write is older than the age limit, or while the log is larger than the
  size limit (oldest first). Age is measured from the local write time, so a
  node keeps *at least* the retention window.
- The log may be cut only at a snapshot index at or below that limit (Raft
  §7: compaction is a local decision of each server; the protocol does not
  change). A node that is far behind (or new) installs the leader's base
  snapshot and then replays the retained log — it ends up with the same
  history as everyone else.
- If a sink is further behind than retention, policy is per sink
  (`policy=` in `--sink`): `block` (default) keeps the log — the cut point
  never passes the sink's stored offset, and a block sink without an offset
  keeps the whole log — or `drop` cuts anyway; the sink then stops with
  state `failed` until it is reset (D12).
- Implementation: `internal/retention` computes the limit from the segment
  list of `wal` and the sink offsets in the state machine; Raft asks for it
  (`Config.Retention`) after every snapshot and every 100 ticks, so an idle
  cluster is cleaned up too. Snapshots newer than the cut point are kept as
  future cut points: one small metadata file per `SnapshotEntries` entries
  inside the retention window.
- Subscribe clients keep their own position and never hold the log back.

### D6. Slow sinks never hold back Postgres

The Postgres slot is acknowledged from Raft commit (D3), not from sink
progress. Sink lag is absorbed by the curntValv log. Only a cluster without a
majority stops acknowledging.

### D7. Postgres failover

curntValv continues after a Postgres failover when that is safe and stops
loudly when it is not; it never continues silently. The danger is not only
a lost slot: after a failover to a standby that lagged, the new primary
writes new transactions at LSNs the cluster has already stored from the old
primary, and LSN de-duplication (D3) would drop them as "already stored".

- **Identity.** Every `TxBatch` carries the system identifier and timeline
  of the server it was read from (`IDENTIFY_SYSTEM`); the state machine keeps
  them with the position (snapshot version 5). Batches of v0.2 carry none;
  the first batch that does sets them. A batch of another system identifier
  is an anomaly; only a reset may switch.
- **Checks at every session start**, before the slot is touched (so a slot
  synced to a promoted standby is not trusted blindly):
  - the server is in recovery (a standby, e.g. while a virtual IP or DNS
    still moves): retried, not fatal;
  - another system identifier: `ErrSourceChanged`;
  - an older timeline than the stored one (an old primary came back):
    `ErrDiverged`;
  - a newer timeline: the server's `TIMELINE_HISTORY` says where the stored
    timeline ended; a stored position past that switch point is
    `ErrDiverged`, with both LSNs in the message;
  - a stored position past the server's flushed WAL: `ErrDiverged`;
  - then, as before, the slot: missing (`ErrSlotLost`) or ahead of the
    stored position (`ErrSlotAhead`); at or behind is safe, D3 drops what is
    sent again.
  The "stored position" is the end LSN, which includes idle positions from
  keepalives: if the old primary reported WAL the standby never got, the
  new primary may commit transactions there, so that is a divergence too.
- **Failover slots.** On Postgres 17 the slot is created with
  `FAILOVER true`, and an existing slot is altered to it, so standbys with
  `sync_replication_slots` keep a copy. The primary should list the
  standbys' physical slots in `synchronized_standby_slots`: then it does not
  send logical changes before the standbys have them, and a failover never
  diverges. Without it (or with asynchronous Patroni) a failover can diverge
  and stop ingest; the node logs this once. Postgres 14–16 work as before.
- **Recovery: `curntvalv source reset --to-slot`.** The fatal errors above
  need an operator. A reset, on the leader whose source failed in this term,
  connects to Postgres, takes the slot's confirmed position (creating the
  slot if it is missing) and stores a `TxBatch` with one `OP_SOURCE_RESET`
  event carrying the old and new position, system identifier and timeline,
  and the error. The state machine replaces the position with it (commit
  LSN lsn-1, end LSN lsn, as for any position-only batch). The event goes
  through the log like a change: sinks and subscribers receive it whatever
  their table filter, so consumers learn that changes between the two
  positions may be missing (slot ahead, lost slot) or repeated (slot behind,
  replayed from the shared part of the history). Ingest then starts again
  on its own.
- **Connection.** For a virtual IP or DNS name nothing is needed; with
  several hosts use libpq's `target_session_attrs=primary`.
- **Testing.** `make test-failover` creates a Postgres 17 primary and a
  streaming standby with slot sync for each scenario and moves a TCP proxy
  (the virtual IP) after `pg_promote()`: with `synchronized_standby_slots`
  ingest continues and stores every row once; without it, after the
  standby was cut off, ingest stops with `ErrDiverged` instead of skipping
  the new primary's rows, and a reset continues; with it and the standby
  cut off, the primary holds the changes back and the failover is safe.
  Disabling the checks makes the second scenario fail.
- **Upgrading.** v0.2 nodes cannot read snapshot version 5 or later and do
  not know the reset event; upgrade all nodes before a reset.

### D8. Static membership first

v0.1 and v0.2 clusters are defined by `--peers` (a fixed list of nodes).
Since v0.3 nodes can be added and removed at runtime (D18); `--peers` is
then only the initial configuration.

### D9. Shape of the Raft implementation

- **Two layers.** `raft` (unexported) is the protocol as a synchronous state
  machine: `tick()`, `step(msg)`, `propose(data)` are plain calls with no
  goroutines and no clock. `Node` runs it in one goroutine (`Run(ctx)`) that
  owns all Raft state and is fed by channels (messages, proposals, ticks,
  status requests). No mutex guards protocol state.
- **Logical time.** Timeouts are counted in ticks (`ElectionTicks`,
  randomized in `[E, 2E)`, and `HeartbeatTicks`); `Node` turns ticks into
  wall time with `TickInterval`. Randomness comes from `Config.Seed`.
  Together this makes fault tests deterministic and reproducible by seed.
- **RPCs are one-way messages.** A `Message` is a request or a reply; the
  `Transport` may lose, delay, duplicate or reorder any of them. `Send` must
  not block.
- **Interfaces** (defined in `raft`): `LogStore` (Append, Read, FirstIndex,
  LastIndex, TruncateAfter, CompactBefore, Reset — seven methods, above the
  usual 1–3, so that `*wal.Log` fits without an adapter), `StableStore`
  (Load/Save of term + vote), `SnapshotStore` (List, Load, Save,
  DeleteBefore), `Transport` (Send), `Applier` (Apply, Snapshot, Restore).
  The file stores write to a temp file, fsync and rename it.
- **Entry encoding.** `| term u64 LE | type u8 | data |`; the index is the
  position in the `LogStore`. Raft only knows `Normal` and `Noop` entries;
  `TxBatch` vs `Meta` (D1) is decided by the layer above, inside `data`.
- **Propose blocks until commit** and returns the index. It fails with
  `NotLeaderError` (carries the known leader) or `ErrLeadershipLost` (the
  entry may still commit later; D3's LSN de-duplication covers the retry).
  `ProposeAsync(term, data)` queues a proposal and returns a handle to wait
  on; proposals from one caller are appended in call order, and queued
  proposals are appended together (one fsync, one round of
  AppendEntries). With a term set, a proposal is appended only while the
  node is leader of that term, so one caller's proposals of a term form a
  gap-free run in the log. This changes only how clients queue entries,
  not the protocol.
- **Persistence order.** Term/vote are saved and entries appended (fsync)
  before any message that depends on them is sent.
- **Restart.** `commitIndex` and `lastApplied` are volatile (Figure 2). A
  restarted node restores its latest snapshot and applies the entries after
  it. If the log does not continue that snapshot (a crash between saving an
  installed snapshot and resetting the log), the log is reset on start.
- **Snapshots (§7).** A snapshot is taken every `SnapshotEntries` applied
  entries. The log is cut at the newest snapshot allowed by
  `TrailingEntries` (at least that many entries behind; used by tests)
  and by `Retention` (the policies of D5); with neither the whole log is
  kept. InstallSnapshot is one message (the
  snapshot is metadata only, D5). The leader always sends its **base
  snapshot** — the oldest one the log continues from — not the latest, so a
  new or lagging node receives the same retained history as everyone else.
  Because `wal` compacts whole segments, the base can be a little after the
  first retained entry; such a node's history then starts a few entries
  later than the leader's.
- **AppendEntries into a compacted region.** If `prevLogIndex` is covered by
  the follower's snapshot (its term is no longer known), the follower
  replies success with its `commitIndex`: everything up to there is
  committed and therefore identical on every node.
- **Linearizable reads (§8).** `Node.ReadIndex` returns once the leader has
  committed an entry of its own term and a majority answered a heartbeat
  sent after the request (the request id travels as `ReadID` and is echoed
  in replies). The state machine is then read locally.
- **Rejection hint.** A rejected AppendEntries reply carries the follower's
  last index; the leader sets `nextIndex = min(nextIndex-1, hint+1)`. This is
  still "decrement and retry" (§5.3), it only skips indexes the follower
  cannot have. No other optimizations: no CheckQuorum, no pipelining of
  AppendEntries, no leader leases.
- **PreVote** (Ongaro's thesis §9.6, on by default, `--pre-vote=false`
  turns it off). When its election timeout fires, a node (also a candidate
  whose election failed, which first steps back to follower of its term)
  sends `MsgPreVote` with the term it would campaign in and its last log
  entry, without changing its own term or vote. A node grants it if that
  term is ahead of its own, the log is up to date (§5.4.1), and it has not
  heard from a leader for `ElectionTicks`; granting changes nothing on the
  granting node. Only with a majority of grants does the node start a real
  election. A refusal carrying a higher term makes the asker a follower of
  that term. So a node that was cut off keeps its term and rejoins without
  deposing a working leader. Pre-votes travel as two more message types
  over the same transport. A v0.1 node closes the stream when it gets one
  (the sender reconnects); during a rolling upgrade from v0.1, elections
  still succeed through the old nodes, which campaign directly, or turn
  PreVote off until every node is upgraded. From v0.2 on the transport
  drops message types it does not know and keeps the stream.
- **Membership** changes one server at a time (D18): the voters of the
  current configuration replace the fixed peer list in elections, commits
  and reads.
- **Broken invariants are fatal.** Two leaders in one term, truncating below
  `commitIndex`, or a log term above the current term stop the node with an
  error (`errSafety`) instead of continuing.

### D10. Node-to-node transport and APIs

- **gRPC + protobuf.** Definitions live in `proto/curntvalv/v1`; generated
  code in `internal/pb` is committed, so building needs no code generator.
  `make proto` regenerates it with buf v1.75.0, protoc-gen-go v1.36.12 and
  protoc-gen-go-grpc v1.6.2. Runtime dependencies: `google.golang.org/grpc`
  v1.80.0 (the newest release that still supports Go 1.24) and
  `google.golang.org/protobuf`. The Kafka sink adds franz-go (D20).
- **RaftService.Stream** is a client stream of one-way Raft messages. Every
  node opens one stream to each peer; replies come back on the peer's own
  stream. `Transport.Send` puts a message in a bounded per-peer queue and
  never blocks; when the queue is full or the peer is down the message is
  dropped (Raft retries). Broken streams reconnect with exponential backoff
  capped at 500ms by default; gRPC's own connection backoff (up to 120s by
  default) is capped the same way. The cap must stay well below the election
  timeout: a node that comes back and does not hear from the leader in time
  would start an election; PreVote (D9) keeps that from deposing the leader.
- **The receiver drops** messages that are not addressed to it or come from
  an id outside the configured peers.
- **AdminService** (status, put/get/delete on the metadata KV) is served on
  the same port. Writes and linearizable reads only work on the leader; other
  nodes answer `FAILED_PRECONDITION` naming the leader, and the CLI tries
  the next address.
- **SubscribeService** streams row changes to applications from any node
  (D12).
- **TLS and tokens** are optional (D15); without them a cluster must run on
  a trusted network.
- Maximum gRPC message size is 64 MiB (revisit with large transactions, M4).

### D11. Postgres ingest

- **Where it runs.** Only on the Raft leader. A supervisor polls the node's
  role; it starts a session when the node becomes leader and cancels it as
  soon as the node is no longer leader of that term.
- **Session start.** `ReadIndex` first (the state machine then reflects
  everything committed and we are still leader), then read the stored
  position. Check `wal_level = logical` and that the publication exists. If
  the slot is held by another connection, terminate it (fencing, D3) and
  wait until it is free.
- **Slot rules (D7).** The slot is created only when the cluster has stored
  nothing yet. A missing slot after that, or a slot whose confirmed position
  is past the stored `end_lsn`, stops ingest with an error and is not
  retried in the same term: changes may have been lost and an operator must
  decide.
- **Streaming.** pgoutput protocol version 1, and since Postgres 14 with
  `messages 'true'` for the backfill watermarks (D17); other logical
  decoding messages are ignored. Postgres sends a transaction
  only after it committed, and BEGIN already carries the commit LSN, so
  batches can be stored while the transaction is still arriving. A batch is
  closed at 1000 events or 1 MiB. Batches are proposed in order without
  waiting for each commit (`ProposeAsync` with the session's term), with
  at most 128 entries or 8 MiB in flight. Any failed proposal ends the
  session, and a session waits for the outcome of all its proposals before
  it ends, so the next session in the same term reads a position that
  includes them.
- **Exactly-once storage.** The state machine holds the last fully stored
  transaction (`commit_lsn`, `end_lsn`) and, while a large transaction is
  stored only in part, its LSN and next event sequence number. A new leader
  restarts replication at `end_lsn`, drops transactions at or below
  `commit_lsn`, and skips the events of the partial transaction that are
  already stored. A batch that does not continue the stored position exactly
  is ignored on every node and counted as an anomaly (never seen in tests);
  failing instead would make a poison entry that stops the cluster forever.
- **Acknowledgement.** Postgres is told `flush = end_lsn` of the last stored
  transaction, never more: the last final batch in the committed prefix of
  the proposals in flight. Since Postgres 15, transactions without published
  changes are not sent at all, so when idle the source also stores the WAL
  position from Postgres keepalives (as an empty batch, at most once per
  status interval, default 10s) and then acknowledges it. Without this, a
  database whose published tables are quiet would keep WAL forever (D6).
  Such a batch at WAL position P has commit LSN P-1 and end LSN P: a
  transaction still open at the keepalive may write its commit record
  exactly at P, Postgres sends it after a restart from P (it skips only
  commits before the start), and de-duplication must not take it as stored.
- **Errors.** Connection and Raft errors retry with backoff (1s to 30s).
- **Testing.** Tests that need Postgres read `CURNTVALV_TEST_PG_URL` and are
  skipped without it; `make test-pg` runs them against a throwaway Postgres
  17 in Docker, and CI runs a Postgres service. The end-to-end checker writes
  3000 numbered rows while killing the leader three times and verifies every
  row is stored exactly once, in commit order.
- **Throughput.** Proposals in flight share appends, fsyncs and
  AppendEntries rounds. Before pipelining, ingest managed about 25
  transactions a second on a laptop (macOS full fsync); in the chaos test
  an unpaced writer on one connection commits about 700 small transactions
  a second (20 rows each on average) and ingest keeps up, apart from the
  backlog built up during faults. Delivery to a webhook (about 750 entries
  a second there) is now the slower part.

### D12. Delivery: sinks and subscribe

- **Offsets.** A sink's offset is the last log index it has delivered,
  stored in the state machine by a `Meta` command. Applying an offset lower
  than the stored one changes nothing, so a late command from an old leader
  cannot move a sink backwards. Snapshots (format v3) include the offsets
  and the index of the last entry with row changes.
- **Where sinks run.** Like the source (D11): on the leader only, with the
  same leader-gated supervisor. A session starts with `ReadIndex`, reads the
  stored offset and delivers from the next index. Every node must be started
  with the same `--sink` flags; offsets are kept by sink name.
- **Delivery loop.** Read up to 100 committed entries after the offset, pass
  their changes to the sink in batches of at most 500, then store the
  offset of the last entry read. A failed batch is retried with backoff
  (100ms to 30s) until it succeeds or leadership moves; the source and
  Postgres are not affected (D6). A crash or leader change between delivery
  and storing the offset delivers those changes again (D4).
- **Skipped entries.** With a table filter, entries whose changes all fail
  the filter are not delivered, but the offset is still moved past them, at
  most once a second. Entries that are not transaction batches (no-ops,
  offsets of other sinks) never cause an offset update by themselves, so
  offset commands do not feed each other.
- **New sinks** start with the oldest retained entry, or with `start=latest`
  at the current commit index. A sink whose undelivered entries were removed
  by log compaction (only possible with `policy=drop`, D5) stops with an
  error (state `failed`) until it is reset, leadership changes or the node
  restarts.
- **Reset and replay.** `curntvalv sink reset NAME --to
  earliest|latest|INDEX` (`AdminService.ResetSink`, leader only, configured
  sinks only) stores a new offset through Raft — also a lower one — and
  starts a new *generation* of the sink's offsets. Offset commands carry the
  generation they were made for; one for another generation is ignored, so
  a runner that has not yet seen the reset cannot move the offset forward
  again. A runner checks the generation after every read and starts a new
  session when it changed. `earliest` is stored as offset 0: "from the
  oldest retained entry". Snapshot format v4 adds the generation; offset
  commands and snapshots from M5 (generation 0) are still read.
- **Webhook.** One POST per batch: `{"sink": NAME, "events": [...]}` with
  the shared JSON form of a change. 2xx means delivered. The
  `Idempotency-Key` header ("FIRST_ID..LAST_ID") is stable across retries of
  the same request, but a new leader may cut batches differently, so
  receivers de-duplicate on each event's `id` (`"<commit LSN>:<seq>"`).
- **ClickHouse.** Through the HTTP interface with the standard library, so
  no new dependency. One changelog table (default `curntvalv_events`),
  created if missing: event id, log index, LSN, seq, xid, commit time,
  source table, op, and `before`/`after` as JSON text. Engine
  `ReplacingMergeTree ORDER BY (source_table, lsn, seq)`: a redelivered
  change has the same key and disappears on merge; `FINAL` hides it before
  that. Mirror tables (one typed table per Postgres table with its current
  rows) are `mode=mirror` (D24).
- **Subscribe API.** `SubscribeService.Subscribe(from_index, tables)` is a
  server stream that any node can serve. It reads only entries the node has
  applied (so every schema is known), sends each schema once per stream,
  splits responses at about 1 MiB between log entries, and waits for new
  entries through a notification from the state machine instead of
  polling. Offsets are managed by the client: `next_index` in each response
  is where to resume, or the cluster keeps it for a named subscription
  (D22).
  The public Go package `client` wraps it: `Subscribe` returns an
  iterator of changes, moves to the next node when a stream fails and
  continues from the last `next_index`, and ends with `ErrCompacted` or
  `ErrInvalid` when retrying cannot help. Its `Change` marshals to the
  shared JSON form. It is the only package outside `internal/`, so it is
  the one API kept stable. `curntvalv subscribe` uses it and prints changes
  as JSON lines.
- **Status.** `curntvalv status` shows the source state and, per sink, its
  state on the leader, stored offset, lag (log entries between the offset and
  the newest entry with row changes, so 0 when nothing is left to deliver),
  changes delivered and last error.
- **Testing.** Runner tests use an in-memory node and cover retries, leader
  changes, filters, batching and compaction. The end-to-end checker also
  runs a webhook receiver that fails one request in five, a subscriber
  process and (with `CURNTVALV_TEST_CH_URL`, `make test-ch`) a ClickHouse
  sink; after de-duplication by event id each must hold every row exactly
  once.

### D13. HTTP: health, metrics, dashboard, change feed

- **One read-only HTTP server per node** (`internal/web`), on
  `--http-listen` (default `127.0.0.1:8080`, empty turns it off). Without a
  token (D15) it is open, so the default binds to localhost only; changes go
  through the gRPC admin API, never through HTTP.
- **Health.** `/healthz` answers 200 while the node's Raft loop answers;
  `/readyz` also needs a known leader, so a node cut off from the majority
  is not ready.
- **Metrics.** `/metrics` in the Prometheus text format (0.0.4), written
  with the standard library (no client library dependency). Values are
  read at scrape time from the local admin status plus counters kept by
  Raft (elections, snapshots), the source (entries, transactions, changes)
  and the sink runners (failures). Per-sink values come from the node that
  runs the sinks, i.e. the leader; scrape every node. Names start with
  `curntvalv_`; counters end in `_total`.
- **Cluster view.** `/api/status` asks every node for its admin status in
  parallel (2s timeout; an unreachable node is shown as such) and returns
  JSON: the nodes in `--peers` order and the leader's view of source, sinks
  and retention. Any node can serve it.
- **Change feed.** `/api/events[?table=T][&from=INDEX]` streams row changes
  of applied entries as server-sent events: the log index is the event id,
  the data is the shared JSON form (D12). Without `from` it starts with the
  next change; a reconnecting browser sends `Last-Event-ID`, which resends
  that whole entry, so clients de-duplicate on the change's `id`. A feed
  that falls behind retention continues with the oldest entry. At most 16
  feeds per node; idle feeds get a comment every 15s.
- **Dashboard.** Static HTML, CSS and plain JavaScript embedded in the
  binary (no build step, no CDN). It polls `/api/status` every 2s and
  follows the change feed.
- **Shutdown.** Requests use the node's context, so open feeds end when the
  node stops.

### D14. Local development: `curntvalv dev`

- **One node, same code.** `dev` builds an ordinary server configuration
  (node 1 of a one-node cluster) and runs it; there is no separate code
  path. Defaults are for a laptop: data in `./.curntvalv`, gRPC on
  `127.0.0.1:7001` (the CLI's first default address), dashboard on
  `127.0.0.1:8080`, Postgres from `--pg-url`, `CURNTVALV_PG_URL` or
  `DATABASE_URL`.
- **Fail early with the fix.** Before starting, `dev` checks `wal_level`
  and the publication (`pgsource.Check`, the same check a session runs)
  and prints the SQL to fix them, instead of retrying in the background
  like a server does.
- **Browser.** Once `/healthz` answers, the dashboard is opened with the
  platform's opener (`open`, `xdg-open`, `rundll32`); `--no-open` skips it.
- **Install.** `go install …/cmd/curntvalv@VERSION` or `go get -tool` (Go
  1.24+); without release `-ldflags` the version comes from the build info.

### D15. Security: TLS and tokens

- **Off by default**, so `dev` and the compose demo stay simple. Both are
  standard library plus grpc's `credentials` package; no new dependency
  (`internal/security`).
- **TLS** (`--tls-cert`, `--tls-key`, `--tls-ca`, all or none) covers the
  gRPC port and the HTTP port. On gRPC it is mutual between nodes: the
  listener asks for a client certificate and verifies it against the CA if
  one is presented (`VerifyClientCertIfGiven`), and Raft streams are
  accepted only with a verified one. Applications and the CLI connect
  without a certificate, so one port serves both. Any certificate the CA
  signed may join Raft traffic; peer ids are not bound to certificates.
  Clients verify the server's name against the certificate's SANs, so a
  node's certificate must list the names and IPs others use for it.
  Certificates are read at start; rotating them needs a restart.
- **Token** (`--auth-token-file` or `CURNTVALV_AUTH_TOKEN`, the same on
  every node; not a flag value, which `ps` would show). gRPC calls carry
  `authorization: Bearer TOKEN`; admin and subscribe calls need it. Raft
  streams need it too unless they come with a verified certificate, so a
  token without TLS still guards every port (in plain text: the node warns).
  HTTP accepts Basic (any user, the token as password: browsers ask for it
  and their EventSource sends it) or Bearer; `/healthz` and `/readyz` stay
  open for load balancers. Tokens are compared in constant time.
- **Clients.** The CLI takes `--tls-ca` / `CURNTVALV_TLS_CA` and
  `--token-file` / `CURNTVALV_TOKEN`; the Go client `client.WithTLS` and
  `client.WithToken`.
- **`curntvalv certs NODE...`** writes a CA and ECDSA P-256 node
  certificates (server and client use) for trying TLS; production setups
  should use their own CA.
- **Testing.** `internal/security` tests every combination (node and
  application certificates, wrong CA, missing or wrong token, plain text);
  an end-to-end test runs a 3-node cluster with TLS and a token through a
  leader kill and checks the CLI and HTTPS.

### D16. Configuration file

- **Format: `KEY = VALUE` lines, KEY a server flag name.** Read with the
  standard library: no YAML or TOML dependency, and nothing new to learn,
  since every key is documented by `curntvalv server -h`. `#` starts a
  comment line; an unquoted value ends at ` #`; a value may be double
  quoted in Go syntax. `sink` may repeat; any other key twice, an unknown
  key (`--id`, `colour`), or a bad value is an error naming the file and
  line. No sections, includes or variable expansion.
- **`--config FILE` or `CURNTVALV_CONFIG`.** The file only fills in flags
  the command line left unset, so precedence is flag > environment > file >
  default. The environment variables that set flags (`CURNTVALV_PG_URL`,
  `CURNTVALV_AUTH_TOKEN` in place of `auth-token-file`) override the file.
  A `--sink` on the command line replaces the file's sinks rather than
  adding to them, so one flag never merges with a hidden list.
- **All validation stays in one place.** File values go through
  `flag.FlagSet.Set` and then the same checks as flags; there is no second
  config struct to keep in sync.
- **Secrets.** The token stays in its own file. A Postgres URL with a
  password in a file others can read starts the node with a warning.
- **`--check`** parses everything, loads the TLS files and exits: 0 if the
  node would start, 2 on a usage error, 1 if a file cannot be loaded.
- **Not done.** `curntvalv dev` ignores `CURNTVALV_CONFIG`; there is no
  reload on SIGHUP (a restart applies changes, as with certificates).

### D17. Backfill

Rows that existed before the slot never pass through logical replication.
A backfill reads them from the table into the log, next to the stream.

- **Watermarks, not an exported snapshot.** Reading every table with the
  snapshot exported at slot creation would only work once, at the very
  first start, would hold one transaction open for the whole copy, and
  could not be resumed. Instead (the DBLog approach) the leader reads a
  table in primary key order, one chunk at a time, between two
  transactional logical decoding messages (`pg_logical_emit_message`,
  prefix `curntvalv.backfill`, sent by pgoutput with `messages 'true'`
  since Postgres 14):
  1. write the low watermark `low NONCE` and commit;
  2. `SELECT` the next rows after the stored key (`ORDER BY` the primary
     key, `LIMIT` 1000, stopping at 1 MiB), with the publication's row
     filter and column list, in text format, in a `REPEATABLE READ`
     transaction whose snapshot shows every committed transaction (below);
  3. write the high watermark `high NONCE`.
  The stream sees the watermarks in commit order with everything else.
  Between them it remembers the primary keys of the table's changes; at the
  high watermark it drops chunk rows with those keys and stores the rest as
  `OP_BACKFILL` events of the watermark's transaction.
- **A committed transaction the `SELECT` cannot see.** Postgres writes a
  transaction's commit record, then makes it visible. A transaction W
  whose commit record precedes the low watermark in the WAL but which is
  not yet visible when the `SELECT` takes its snapshot is stored before
  the window, so its keys are not dropped, yet the chunk holds the rows
  without W: a replay would end with the older value. CI hit this once
  (TestBackfillWithConcurrentWrites, v0.10 preparation); it is a window of
  microseconds and did not show in many local runs. The read therefore
  starts with `pg_snapshot_xip(pg_current_snapshot())` and
  `pg_xact_status`: a snapshot that lists a committed transaction as in
  progress is dropped and taken again (after 1 ms, at most 1000 times).
  Transactions still running are no concern: they commit after the low
  watermark, inside the window or after it.
- **Why that is correct.** A chunk row whose key did not change between
  the watermarks had the same value at the `SELECT` (which ran between
  them) and at the high watermark, so storing it at the high watermark puts
  it in the right place in the log: every earlier change of the row is
  before it, every later one after it. A row that did change is carried by
  the stream, with its newest version, before the high watermark. A change
  whose key cannot be known (a delete without the old key, an unchanged
  TOASTed key, a TRUNCATE) gives the chunk up; it is read again with new
  watermarks. A replayed consumer ends with exactly the table: the
  end-to-end test checks this while three writers update, delete, insert
  and move rows just ahead of the backfill.
- **Exactly once, through the existing machinery.** The chunk is one final
  `TxBatch` at the high watermark's commit LSN, so the de-duplication of D3
  applies as to any transaction. The batch carries the progress
  (`BackfillChunk`: table, backfill id, the key it started after, the last
  key read, done), which the state machine applies only if it continues the
  stored progress of the same pending backfill. A chunk is at most 1000 rows
  and about 1 MiB, so it is never split. A new leader does not know the
  previous leader's nonces: their watermarks are empty transactions, and the
  chunk is read again from the stored key. Rows inserted ahead of the stored
  key while the backfill runs are read too, so they arrive as an insert and
  as a backfill row.
- **State.** The state machine keeps one `Backfill` per table: id (index of
  the command that started it), state (pending, done, cancelled, failed),
  last key, rows, end index, error. A metadata command (`BackfillCommand`)
  starts, cancels or fails backfills; starting a table with a pending
  backfill keeps it, starting a finished one begins again. Snapshot format
  v6 adds the backfills; v5 snapshots are still read.
- **Running.** The oldest pending backfill runs on the leader beside the
  stream session, with its own Postgres connection; its errors are retried
  and never stop ingest. A table that cannot be read any more (dropped, no
  primary key, a permission or data error) is marked failed through Raft.
- **Requirements.** Postgres 14 or later, a plain table (partitioned tables
  are not supported yet) with a primary key, in the publication. The rows
  use the schema pgoutput would send, built from the catalog (same columns,
  types and replica identity flags), so a backfilled row and the same row
  from the stream have the same schema id and the same text values.
- **Interface.** `curntvalv backfill start TABLE...` and `curntvalv
  backfill cancel TABLE...` (`AdminService.StartBackfill` and
  `CancelBackfill`, leader only); `start` checks every table first. With
  `--backfill-initial`, a cluster that has stored nothing yet queues every
  published table with a primary key before it starts streaming. Progress
  is in `curntvalv status`, the dashboard and `/metrics`
  (`curntvalv_backfill_rows`, `curntvalv_backfill_state`). Consumers see
  `"op":"backfill"` (`client.OpBackfill`) with the row in `after`, and treat
  it as an upsert.
- **Testing.** Unit tests for the window logic and the state machine; with
  Postgres, chunking, resuming after a restart, cancel and validation,
  `--backfill-initial`, equality with stream rows for many types, and the
  concurrent-writers replay check, which fails when the window logic is
  disabled. End to end, the leader is killed halfway through a backfill of
  40,000 rows: every row is backfilled exactly once.

### D18. Cluster membership changes

- **One server at a time** (Ongaro's thesis §4), not joint consensus
  (paper §6). Any two majorities of configurations that differ by one
  server overlap, so no extra phase is needed; the thesis recommends it as
  the simpler mechanism.
- **Configuration in the log.** An `EntryConfig` entry holds the members
  (id, address, voter or learner). A node uses the latest configuration
  in its log at once, committed or not (§4.1); an entry removed by a
  conflicting leader takes its configuration with it. Snapshots carry the
  configuration at their index: raft prepends it to the state machine's
  data behind a magic prefix. Snapshots taken before the first change have
  none and stay as they were, so older nodes can still install them; a
  node without a stored configuration uses `--peers`. Only voters
  campaign, vote counts and commit majorities count only voters, and the
  leader replicates to every member.
- **Safety rules.** A leader starts a change only when the previous one
  is committed and it has committed an entry of its own term (the fix to
  the single-server algorithm Ongaro published in 2015: without it, a new
  leader's change and an old leader's uncommitted one could form disjoint
  majorities).
- **Learners first** (§4.2.1). `curntvalv member add` adds the server as a
  learner: it receives the log (and the base snapshot) but does not vote
  or count for a majority, so a cluster never waits for a server that is
  still copying. The leader promotes it once it is no more than one
  AppendEntries (`MaxEntriesPerMsg`) behind; the command returns then.
  Calling it again only finishes what is missing.
- **Removing the leader** (§4.2.2). It keeps leading, without counting
  itself, until the configuration without it is committed, tells the
  others, and steps down; it never campaigns again.
- **Disruptive servers** (§4.2.3). A server that heard from a leader
  within the minimum election timeout ignores RequestVote, so a removed
  server that no longer gets heartbeats cannot raise the term. With
  PreVote (D9) such a server does not even start elections that could
  win.
- **Operations.** A new node starts with `--join` (empty data directory,
  `--peers` listing the current members, `--listen` its own address) and
  waits without campaigning; `curntvalv member add ID=HOST:PORT` adds it,
  `curntvalv member remove ID` removes one, `curntvalv member list` and
  `status` show the configuration with each member's match index.
  Addresses travel in the configuration: every node updates its Raft
  transport and the senders it accepts from the configuration it holds
  (checked every 200ms). `--peers` and `--join` may stay in a node's flags
  after the change; a stored configuration always wins.
- **Testing.** In the deterministic harness: adding a learner that does
  not count for a majority, promotion, removing a follower that keeps
  running without PreVote, the leader removing itself, one change at a
  time, rollback of an overwritten configuration, restarts from the log
  and from snapshots, and random changes under loss, reordering,
  partitions and crashes with the invariants of Figure 3 checked every
  round. Disabling the vote rule, counting learners, or the rollback each
  makes a test fail. End to end: a node joins, the leader is killed, a
  node is removed and the leader removes itself while Postgres changes
  flow in; every row arrives.

### D19. NATS, Redis and Meilisearch sinks

- **No new dependencies.** NATS's client protocol, Redis's RESP and
  Meilisearch's REST API are small enough for the standard library, like
  the ClickHouse sink; each sink keeps one connection and opens a new one
  after any error. Kafka's protocol is not; its sink uses a library (D20).
- **NATS JetStream.** One message per change, subject
  `<prefix>.<namespace>.<table>` (names reduced to subject-safe tokens),
  header `Nats-Msg-Id` = the change id, published with a reply subject and
  counted as delivered only on JetStream's acknowledgement. Publishes of a
  batch are pipelined on one connection, so they keep their order. The
  duplicate window (2 minutes by default) covers the redelivery after a
  leader change. The stream is created on first use if missing. The server
  pings idle clients; the sink only reads while delivering, so it reconnects
  after 30 seconds without use.
- **Redis Streams.** The entry ID is `<log index>-<seq>`, which grows with
  the log, instead of `*`. Redis refuses an ID that is not above the
  stream's last entry, so a redelivered change is refused: the sink then
  checks that the entry is there (or older than the first entry, when
  MAXLEN trimmed it) and otherwise fails, because another writer is ahead.
  Result: each change exactly once per stream. A sink reset that replays
  into the same stream writes nothing new.
- **Meilisearch.** A mirror, not a changelog: documents keyed by the
  replica identity key (`curntvalv_key`: the key values joined by `-` when
  they are plain, else `-` and their base64url encoding, so the forms
  cannot collide); "add or update" keeps unchanged TOASTed columns; a key
  change deletes the old document; truncate deletes all documents. Columns
  are typed from their type OID. Meilisearch works asynchronously, so the
  sink waits until the batch's tasks succeeded (a delete on a missing index
  counts); tasks of an index run in order, so retries converge.
- **Testing.** Protocol parsing, key encoding and request planning in unit
  tests; against real NATS, Redis and Meilisearch with `make test-sinks`
  (also in CI); end to end with a leader kill, which redelivers: Redis and
  JetStream hold exactly one entry per change, and Meilisearch equals the
  table. With automatic Redis IDs the end-to-end test finds the duplicates.

### D20. Kafka sink

- **franz-go** (`github.com/twmb/franz-go`, pure Go, no cgo), the only
  dependency added for a sink: Kafka's protocol (metadata, partition
  leaders, batches, idempotent producer, SASL) is too large to write by
  hand. v1.21.7, the newest release that supports Go 1.25 (v1.22 needs Go
  1.26). Only `pkg/kgo` and `pkg/sasl` are used; it brings `kmsg`,
  `klauspost/compress` and `pierrec/lz4`.
- **Records.** One per change: the value is the shared JSON form, the key
  the replica identity key as a JSON object (`{"id":"5"}`), so the changes
  of a row land in one partition in order; truncates and resets have no
  key. Headers `curntvalv-id` and `curntvalv-op`. Topic
  `curntvalv.{table}` by default (`{table}` = "namespace.name", characters
  Kafka does not allow become `_`; resets go to `_source_reset`). Topics
  are created by the brokers if they allow it; create them yourself to
  choose partitions and replication.
- **Delivery.** `acks=all` and the idempotent producer, so the client's
  own retries never duplicate or reorder a record; a batch counts as
  delivered when every record is acknowledged. After an error the producer
  is replaced. A new curntValv leader has a new producer id, so the
  redelivery after a leader change can repeat records: at least once, and
  consumers de-duplicate on `curntvalv-id`. Transactions would fence an old
  leader's producer but not make the hand-over exactly once, because the
  sink offset lives in Raft, not in Kafka.
- **Tombstones** for log-compacted topics are opt-in (D25).
- **Testing.** Configuration, topics and keys in unit tests; against a
  real Kafka 3.9 (KRaft) with `make test-sinks`: order per key, headers, a
  reset, an unreachable broker. End to end with a leader kill: every change
  of the log is in the topic.

### D21. Filters and projections per sink

- **Where.** In the sink runner, after the log is read and the table filter
  applied, before delivery, so every sink type has them and the log keeps
  everything (a sink reset or a new sink can choose differently). Changes
  a sink's shape removes are skipped like other tables' changes: the
  offset moves past them, at most once a second while nothing passes.
- **Filters.** `op=` (repeatable) keeps those operations. `where=COL=VALUE`
  and `where=COL!=VALUE` (repeatable, all must hold) compare the column's
  Postgres text value on the new row, or the old row for a delete; NULL
  equals nothing, an unchanged TOASTed value is unknown and fails, a table
  without the column fails, truncates pass (they have no row). An update
  that moves a row out of the filter is not delivered, so a mirror keeps
  the row as last seen: filtering on the old row too would need REPLICA
  IDENTITY FULL, and the simple rule is predictable.
- **Projection.** `columns=A+B` keeps only these columns, `drop=A+B`
  removes them, in the row images and in the schema handed to the sink (a
  new content-derived schema id). Key columns are always kept, because
  sinks de-duplicate and mirror by them.
- **Source resets always pass**: they tell a consumer that changes may be
  missing, which a filter must not hide.
- **Expressions, renames and masks** followed in D23.

### D22. Named subscriptions

- **A position kept in the cluster** for a subscriber, under a name, like a
  sink offset (D12): `Subscription{offset, generation, drop}` in the state
  machine, changed by a metadata command (create, commit, reset, delete).
  Commits only move forward within a generation; a reset sets any offset
  and starts a new generation. Snapshot format v7 adds them.
- **RPCs.** `JoinSubscription` returns the stored position and creates the
  subscription if it is new (after a ReadIndex, so a second join never
  creates it again with other settings; `must_exist` refuses to create).
  `CommitSubscription` stores a position: ABORTED after a reset, NOT_FOUND
  after a delete. Both are leader only; the stream itself is still the
  ordinary Subscribe from `offset + 1`, served by any node.
  `AdminService.ResetSubscription` and `DeleteSubscription` manage them;
  `Status` lists them with their lag.
- **At least once.** The client counts a log entry as processed when the
  loop asks for a change of a later entry (or the stream moved past it),
  and stores that position about once a second and when the loop ends.
  After a crash the entry in progress is delivered again; `Change.ID`
  identifies the copies. `ManualCommit` and `Client.Commit` let the
  program decide instead. A reset is noticed on the next commit: the
  client joins again and continues from the new position. One consumer per
  name: two would each read everything and store the larger position.
- **Created on first use.** A new name creates the subscription, at the
  oldest retained entry or (StartLatest) at the current commit index.
- **Retention.** With policy block (the default) the log is not cut past
  the offset, as for block sinks (D5); `status` names the subscription
  holding it. Unused subscriptions must be deleted. With drop, a
  subscriber left behind gets ErrCompacted.
- **CLI.** `curntvalv subscribe --name NAME [--start latest] [--policy
  drop]`; `curntvalv subscription list|reset NAME --to ...|delete NAME`.
  Metrics `curntvalv_subscription_offset` and `_lag_entries`.
- **Testing.** State machine and retention unit tests; RPCs against an
  in-memory node; the client against servers where only one is the
  leader, with a reset and a delete while it runs; end to end a
  subscription continues exactly after the stored position across a
  leader kill, is replayed after a reset, and is deleted.

### D23. Filter expressions, renames and masks

- **`where` takes an expression**: comparisons `= != <> < <= > >=`,
  `[not] in (...)`, `[not] like` (`%`, `_`), `is [not] null`, combined with
  `and`, `or`, `not` and parentheses; values quoted `'...'` (`''` for a
  quote) or bare words and numbers; column names bare or `"quoted"`. A
  hand-written recursive-descent parser in `internal/sink`, no library.
  Repeated `where=` options must all hold.
- **Types.** Values are Postgres text; numeric columns compared with a
  number literal compare exactly as numbers (`big.Rat`), boolean columns
  take `true`/`false`, everything else compares as bytes.
- **NULL and unknown.** NULL is a value of its own, as in D21: `=`, `<`,
  `in`, `like` are false for it and `!=`, `not in`, `not like` true, so the
  first form keeps its meaning. A value that is not known (an unchanged
  TOASTed value, binary data, a column the table lacks) makes its test
  unknown, combined with SQL's three-valued logic; a row passes only if the
  whole expression is true.
- **Compatibility.** A `where` that is not an expression but has the first
  form `COLUMN=VALUE` / `COLUMN!=VALUE` keeps its literal value
  (`name=John Smith`, `note=`). `--sink` values are split at commas outside
  parentheses and quotes, so an `in` list fits in a flag.
- **`mask=A+B`** replaces values with `***` (NULL stays NULL) and gives the
  column type text in the schema the sink sees; key columns are never
  masked, because sinks de-duplicate and mirror by them.
- **`rename=OLD:NEW+...`** renames columns in what the sink receives, key
  columns too (they stay keys). A rename to a name the table already has
  is not applied for that table.
- **Order.** Filters, then projection, masks and renames; every option
  names columns by their Postgres names.

### D24. ClickHouse mirror tables

- **`mode=mirror`** on a ClickHouse sink keeps one typed table per Postgres
  table (`into=` is a name template, default `{namespace}_{table}`)
  holding its current rows, next to the changelog mode of D12.
- **Engine.** `ReplacingMergeTree(_version, _deleted) ORDER BY (key
  columns)`: each change inserts the whole row, `_version` from its log
  position (`index << 24 | seq`), so a redelivered change replaces itself
  and a later change wins; a delete inserts the key with `_deleted = 1`.
  `SELECT ... FINAL` shows each row once, without deleted ones (checked on
  ClickHouse 25.8). A key change deletes the old key; a truncate runs
  `TRUNCATE TABLE` in its place in the batch. Changes of one key in a batch
  are merged into its last version before inserting.
- **Types.** bool → Bool, int2/4/8 → Int16/32/64, float4/8 → Float32/64,
  numeric(p,s) → Decimal(p,s) (numeric without a precision → String, to
  stay exact), uuid → UUID, date → Date32, timestamp and timestamptz →
  DateTime64(6, 'UTC'); everything else → String in Postgres text form. Key
  columns are not nullable, the others are. Values ClickHouse cannot hold
  (infinity, NaN, BC dates) become NULL.
- **Unchanged TOAST.** An update that leaves a large value untouched does
  not carry it. The sink takes it from the previous version of the row in
  the same batch, from the old row with REPLICA IDENTITY FULL, or reads it
  back from the mirror (`FINAL`, matching the key's text form); a row the
  mirror does not have gets NULL.
- **Schema changes.** A column added in Postgres is added with `ADD COLUMN
  IF NOT EXISTS`; dropped or retyped columns stay as they are. Tables
  without a key cannot be mirrored (an error for the sink). Projections,
  masks and renames (D21, D23) apply first: the mirror has the columns the
  sink sees.
- **Testing.** Type mapping and value conversion in unit tests; against a
  real ClickHouse: backfill, a TOASTed value kept, merged changes in one
  batch, a key change, a delete, redelivery of everything, a new column, a
  truncate, a one-column and a two-column key. End to end with a leader
  kill: the mirror equals the Postgres table. A one-column key bug (ClickHouse
  does not take `('7')` as a tuple) was found only end to end.

### D25. Kafka tombstones

- **`tombstones=true`** on a Kafka sink follows each delete record with a
  tombstone (the row's key, no value), and precedes an update that changes
  the key with a tombstone for the old key, so a log-compacted topic drops
  deleted and moved rows. Without it records are as in D20.
- **Opt-in**, because the Kafka sink of v0.4.0 had none, and consumers that
  do not expect records without a value would break.
- A tombstone carries the change's `curntvalv-id` and `curntvalv-op:
  tombstone`; it goes to the key's partition, so it follows the key's other
  records. An update with REPLICA IDENTITY FULL whose key stays the same
  gets none. Truncates and tables without a key get none (there is no key).
- **Testing.** Against a real Kafka: the records of each key in order, with
  and without the option; end to end in the stream sinks test.

### D26. Hashed columns

- **`hash=A+B`** replaces values with the hex HMAC-SHA256 of their
  Postgres text, under a secret read from `hash_key_file=PATH` at start (at
  least 16 bytes, surrounding white space removed; the same file on every
  node, like the sink flags). Equal values stay equal, so a sink can still
  join or count by them, but they cannot be guessed without the key, which
  a plain hash of low-entropy data (e-mail addresses, phone numbers) would
  allow.
- **Key columns may be hashed**, unlike masks: the hash is deterministic
  and collisions are negligible, so sinks still de-duplicate and mirror by
  the hashed key (pseudonymous ids). The column becomes text in the schema
  the sink sees.
- NULL stays NULL; an unchanged TOASTed value stays unchanged (it is not
  known), and a ClickHouse mirror fills it from the hashed value it holds.
  A column cannot be both masked and hashed. Filters see the original
  values. Changing the key changes every hash: a mirror then holds rows
  under both.

### D27. Rows leaving a filter

- **`on_leave=delete`** (default `skip`) keeps a filtered mirror right. An
  update whose new row fails `where` is delivered as a delete, unless its
  old row is known to have failed too (then the sink never had the row);
  a delete passes unless its old row is known to fail. The delete carries
  the old row, or the key taken from the new row. Deleting a row a mirror
  does not hold is harmless; keeping one it should not is not, so an
  unknown old row counts as a match.
- **The old row is mostly unknown.** With the default replica identity
  Postgres sends only the key columns of the old row and NULL for the
  others; these NULLs are not values, so the filter sees them as unknown
  (also without `on_leave`). Before this, a delete was judged on them:
  `where=status!=paid` passed every delete and `where=status=paid` none.
  Now a delete whose filter needs a non-key column is skipped unless
  `on_leave=delete` (or REPLICA IDENTITY FULL tells).
- `op=` judges the change as it arrives: an update made a delete passes
  `op=update`.
- **Testing.** Every combination of old row known in, known out and
  unknown, for updates and deletes, with and without the option; end to
  end a ClickHouse mirror with `where=status = paid` equals `SELECT ...
  WHERE status = 'paid'` after rows leave, enter, are deleted and change
  key, and does not without the option.

### D28. Poison changes

- **The problem.** A change a sink can never accept (a document Meilisearch
  rejects, a value that does not fit a ClickHouse column, a message above
  NATS's max_payload) is retried forever, and every later change waits
  behind it.
- **`on_error=skip`** (default `retry`, the behaviour of D12). After a batch
  failed `MaxAttempts` times (5) the runner delivers it one change at a
  time. A change that still fails is passed over only if the sink accepts
  another one: first the canary, the last change it accepted (delivering
  it again is harmless, delivery is at least once), else the next change.
  If nothing is accepted the sink is taken to be down and the change is
  retried with backoff: an outage never skips anything.
- **Recorded through Raft** (`SinkSkip`: sink, log index, change id, error,
  time), the same on every node: a total per sink and the last 100. The
  change itself stays in the log, so `curntvalv subscribe --from INDEX`
  shows it. `curntvalv sink skipped NAME` (`AdminService.SinkSkips`) lists
  them; `status` has a SKIPPED column, `/metrics`
  `curntvalv_sink_skipped_total`.
- **Snapshots.** Skips need snapshot format v8, which v0.6 nodes cannot
  read; a snapshot is v8 only while a sink has skipped something (D29).
- **Testing.** Runner tests with a sink that refuses some rows (in the
  middle and as the very last change), one that is down (nothing skipped,
  delivery resumes) and the default (a poison change blocks); end to end a
  webhook refusing one row with a strict and a lenient sink.

### D29. Rolling upgrades

- **Snapshots in the oldest format that holds their state.** A node of the
  new release may send its snapshot to a node of the old one during a
  rolling upgrade. The state machine therefore writes the lowest version
  that represents the state: v8 only with recorded skips (D28), v7
  otherwise; Raft adds its configuration envelope only after a membership
  change (D18). New state needs a new section and the old version as long
  as the section is empty.
- **New log entries are another matter**: an old node stops on a command it
  does not know (deliberately, rather than diverge), so features that
  write new commands are used only once every node runs the new release;
  CHANGELOG says which ones.
- **`make test-upgrade`** builds old releases from their tags and runs
  TestRollingUpgrade: a cluster of the old release with Postgres and a
  webhook sink is upgraded one node at a time while rows are inserted; one
  old node is kept down until the log is cut past it and must install a
  snapshot from a new leader. Every row must arrive and every node apply
  the same log. With snapshots always in the newest format the test
  fails. Which releases, and TestStoppedUpgrade, are in D34. CI runs one
  job per release.

### D30. Whole transactions

- **The problem.** A Postgres transaction is stored in several batches
  when it is large (1000 changes or about 1 MB each, D3), and a runner cuts
  what it reads into deliveries of up to 500 changes. A receiver applying
  changes to its own database sees half of a transaction and has no way
  to know where one ends.
- **`transactions=true`** on a sink. The log reader reports, for every
  transaction batch it read, the commit LSN and whether the read covered
  the transaction's first batch (first sequence 0) and its final batch
  (`Final`). The runner holds the changes of a transaction whose final
  batch it has not read and delivers transactions only whole: several
  small ones may share a delivery (up to 500 changes), a large one goes
  alone, however large. Each change carries `tx_changes`: how many changes
  of its transaction this sink receives, after `table`, `op`, `where`; all
  of them are in the same delivery.
- **Offsets.** While a transaction is held the stored offset stays before
  its first batch, so a restart or a new leader reads it whole again.
- **Limits.** A transaction growing past `max_tx` changes for the sink
  (default 100000) is delivered in parts, as without the option, with a
  warning. So are the parts of a transaction whose start or end this
  runner did not read: one stored in part before a Postgres failover (D7)
  and never finished, or the rest of one already split. Their changes have
  no `tx_changes`: receivers must treat a change without it as on its own.
- **Atomic sinks.** A webhook receives one request per delivery, so it can
  apply a transaction in one database transaction. Kafka uses a
  transactional producer (`transactional_id`, default `curntvalv-NAME`):
  each delivery is one Kafka transaction, consumers with
  `isolation.level=read_committed` see all of it or nothing, and a new
  leader's producer fences the old one and aborts its open transaction.
  The id must be unique per producer, so two curntValv clusters writing to
  one Kafka need different ones. The other sinks get the grouping and
  `tx_changes` but write as before (NATS, Redis, Meilisearch and
  ClickHouse have no transaction over several writes that fits).
- **Subscribers.** `SubscribeRequest.transactions` makes the stream group
  the same way (the grouper is shared by runners and streams) and set
  `ChangeEvent.tx_changes`. A transaction may span several responses of
  about 1 MB; only the last moves `next_index` on, so a stream resumed from
  any `next_index` starts at a transaction's first batch and sends it
  whole. The Go client's `Options.Transactions` passes it through and, for
  a named subscription, commits only `next_index` positions (the index of
  a change can lie inside a transaction whose first batch had nothing for
  the subscriber). `Client.Transactions` yields one transaction at a time,
  dropping a part left by a broken stream when the transaction starts
  again; `curntvalv subscribe --transactions` prints them.
- **`on_error=skip`** (D28) then passes over whole transactions: the unit
  delivered one at a time is a transaction, and a refused one is recorded
  once, by its first change.
- **Compatibility.** Nothing new is stored: the option is a runner setting,
  so mixed-version clusters are fine. Without it nothing changes.
- **Testing.** Runner tests with transactions cut across reads and
  delivery batches, filtered tables, an open transaction across a restart
  (the offset must not pass it), one past `max_tx`, one never finished and
  one resumed, and a poison transaction; Kafka against a broker (commit,
  fencing, read_committed); a stream holding an open transaction and
  splitting a large one; the client's grouping after a broken stream, and
  a named subscription stopped inside a transaction whose first batch had
  nothing for it; end to end a 2500-row Postgres transaction reaching a
  webhook in one request and `subscribe --transactions`.

### D31. Schema changes

- **The problem.** After `ALTER TABLE` the changes of a table have other
  columns, and consumers find out only from the rows: a column appears in
  `after`, a value no longer fits.
- **Nothing new in the log.** pgoutput sends a Relation message before the
  first change of a table under a definition the session has not sent; the
  source stores a definition in the batch that first uses it only if the
  cluster has not stored it (D3). So a batch carrying a schema marks a
  definition new to the log: the reader turns it into a change with op
  `schema` before the first change that uses it, with that change's
  position and the id suffix `:schema` (`0/16B3748:2:schema`). Every node
  derives the same ones from the same entries, older logs included, and
  rolling upgrades are unaffected.
- **What counts.** Any change to what the definition holds: columns added,
  dropped, renamed or retyped, the key or the replica identity, the table's
  name or namespace; and a table's first definition. Postgres sends it
  with the table's next row change, not at the `ALTER TABLE`. A definition
  that comes back (a column dropped and added again with the same type) is
  not new and is not announced again. Rarely, after a leader change, one
  is announced twice.
- **Opt-in.** Sinks take `schema_changes=true` (webhook, Kafka, NATS:
  sinks whose consumers get the JSON form), subscribers
  `SubscribeRequest.schema_changes` / `Options.SchemaChanges` /
  `subscribe --schema-changes`. The JSON form has `columns`: name, type
  name for common types, type OID and modifier, key. Filters apply:
  `table`, `op` (`op=schema`), and `columns`/`drop`/`rename`/`mask`/`hash`
  reshape the announced definition as they reshape rows; `where` passes it.
  With `transactions=true` it counts in `tx_changes`. Elsewhere schema
  changes are dropped where the log is read. In Kafka it has no key, so it
  may land in another partition than the rows that follow it.
- **ClickHouse mirrors** already added new columns (D24). They now also
  follow type changes: for each new definition the mirror compares its
  columns' ClickHouse types (system.columns) with the wanted ones and runs
  `ALTER TABLE ... MODIFY COLUMN`, which converts the rows already there.
  Without it ClickHouse silently wraps a bigint value into an Int32
  column. A key column cannot change type in place (it orders the table):
  the sink stops with an error saying to drop the table and reset the
  sink. Dropped columns stay in the mirror, NULL in new rows.
- **Testing.** The reader's schema changes and their JSON; a runner with
  and without the option, reshaped and counted in a transaction; the
  subscribe stream and the client; a mirror retyping a column against
  ClickHouse (and refusing a key); end to end `ADD COLUMN` and `ALTER
  COLUMN TYPE` in Postgres reaching a webhook and a mirror.

### D32. S3 archive sink

- **What.** `type=s3` keeps every change in an S3-compatible object store,
  for audits, data lakes and replays older than the log's retention.
- **Objects.** A delivery writes, per table and hour of commit time, one
  gzipped JSON Lines object of the shared JSON form, under
  `PREFIX/NAMESPACE.TABLE/dt=YYYY-MM-DD/hour=HH/` (Hive-style partitions
  that Athena, Spark and DuckDB read), named `FIRST_LAST.jsonl.gz` after
  its first and last change as zero-padded log index and position, so
  names sort in log order. Source resets go under `_source_reset`.
- **Idempotency.** A delivery retried as it was cut rewrites the same
  objects. After a leader change the next runner may cut differently and
  write objects that overlap earlier ones: readers de-duplicate on `id`,
  as with every at-least-once sink. Objects are never deleted or appended
  to.
- **Fewer, larger objects** come from `batch` and `linger` (D33), whose
  defaults for this sink are 10000 changes and one minute.
- **No SDK.** Requests are signed with AWS Signature Version 4 by hand
  (about 100 lines, checked against the example in AWS's documentation),
  sent with net/http: AWS (virtual-hosted style) or any store at
  `endpoint` (path-style: MinIO, SeaweedFS, Ceph, Cloudflare R2, ...).
  Credentials come from the URL or the usual AWS environment variables;
  instance roles are not supported.
- **Testing.** The signer against AWS's example; object names and
  grouping; against SeaweedFS with signature checks (the bucket's
  objects, their lines, a rewrite, a wrong secret refused); end to end a
  cluster archiving Postgres rows with credentials from the environment.
  MinIO's images are no longer published, so tests use SeaweedFS.

### D33. Batching and pacing per sink

- **`batch`** (MaxBatch, default 500) bounds the changes of one delivery.
- **`linger`**: after a read the runner waits up to this long for more
  changes before delivering fewer than `batch`. Changes waiting are not
  delivered and their entries not stored as done, so a leader change only
  delivers them later. Default 0 (deliver what one read returns).
- **`max_rate`** (changes per second): after a delivery of n changes the
  next one waits until n/max_rate seconds after the previous could start,
  and `batch` is lowered to max_rate, so a backfill or a replay after
  `sink reset` cannot flood a search index or a webhook. Retries are not
  paced further (they back off anyway).
- **Testing.** Runner tests: changes collected until the linger ends, a
  full batch delivered at once with nothing stored before, 60 changes at
  20/s taking two seconds in batches of at most 20.

### D34. Compatibility within 1.x

From 1.0 on, minor and patch releases of 1.x keep what users and their
programs depend on. What breaks it waits for 2.0.

- **Data on disk.** A 1.x node reads every data directory an earlier 1.x
  release wrote (WAL, Raft state, snapshots, state machine commands and
  snapshots), and those of 0.x from 0.2.1 on. A cluster can be upgraded one
  node at a time from the previous minor release (and any patch of it),
  and stopped and started on any later 1.x. Snapshots stay in the oldest format that
  holds their state (D29). A feature that writes new log commands is used
  only once every node runs the release that knows them; CHANGELOG says
  which ("Upgrading from"). Downgrades are supported between patch
  releases only.
- **gRPC API** (`curntvalv.v1`, between clients and nodes and between
  nodes): no service, method, message, field or enum value is removed,
  renumbered, renamed or retyped, and existing fields keep their meaning.
  New ones may be added; old nodes and clients ignore them. A breaking
  change would be a new package, `curntvalv.v2`.
- **The JSON form of a change** (webhook, Kafka, NATS, Redis, S3, the CLI):
  fields are not removed, renamed or retyped; new fields may appear, so
  consumers ignore unknown ones. New kinds of events (like `schema`) come
  only to consumers that ask for them.
- **Command line and configuration**: commands, flags (which are also
  config file keys), environment variables, `--sink` keys and their values
  stay, as do exit codes (0 ok, 1 error, 2 usage). Text meant for people
  (`status` tables, log messages) may change. A default may change in a
  minor release when CHANGELOG says so.
- **Metrics**: names, types and labels stay; new ones may be added.
- **The Go client** (`github.com/Vympel87/curntvalv/client`) follows
  semantic versioning with the server: nothing exported is removed or
  changes signature. Packages under `internal/` are not covered.
- **Postgres**: 14 and later. Support for a Postgres major version ends
  only in a minor release after the community stopped supporting it, with
  notice in CHANGELOG one release before.
- **Deprecation**: something to be removed in 2.0 logs a warning, and
  says so in CHANGELOG, for at least one minor release first.
- **Enforced by tests, not by care.**
  - `compat/` lists the public surface, one item per line: the gRPC API
    (from the generated descriptors), the JSON form and the webhook body
    (from the struct tags), the Go client (from its source), commands,
    flags and environment variables (from `-h`), `--sink` keys and values,
    and metric families. A test per part fails when a listed line is
    missing, and also when a new one is not listed: `make baseline`
    records it, so it is protected from then on. Recording only adds
    lines; removing one takes an edit a reviewer sees.
  - `internal/fsm/testdata/v1` holds files written by 1.0: the data
    directory of a one-node cluster (entries of every kind, a membership
    change, a snapshot with its configuration, entries after it) and a
    state machine snapshot with every section. A node must restart from a
    copy, every WAL entry must apply to an empty state, and the snapshot
    must restore, each to the state in `expect.txt`. `make baseline`
    writes the files only when missing; they are never rewritten. Each
    later release that changes a format adds its own fixture next to them.
  - `make test-upgrade` upgrades from old releases built from their tags:
    TestRollingUpgrade (D29) and TestStoppedUpgrade, which stops a cluster
    of the old release after its log was cut behind snapshots and starts
    every node on the new build from the same data directories. For 1.0
    both run from every release from 0.4 to 0.10 (`UPGRADE_FROM`), for 1.1
    also from 1.0, for 1.2 also from 1.1, for 1.3 also from 1.2. Rolling
    upgrades from 0.2.1 and 0.3 cannot work, since those nodes cannot read
    the snapshot format a new leader sends (version 7, from 0.4), so only
    the stopped upgrade runs from them (`STOPPED_UPGRADE_FROM`). 0.1 and
    0.2.0 had a bug that lost a transaction committed at the stored idle
    position (fixed in 0.2.1); upgrade them to 0.2.1 first. Later 1.x
    releases add each new release to the list and keep 0.10, the last 0.x.

### D35. MySQL source

A cluster reads Postgres or MySQL, never both (`--mysql-url` instead of
`--pg-url`). The log, sinks and subscribers do not change: the MySQL source
writes the same TxBatch entries, and its values look like Postgres values.

- **Server setup.** MySQL 8.0 or later, with `gtid_mode = ON`,
  `binlog_format = ROW`, `binlog_row_image = FULL`, `binlog_row_metadata =
  FULL` (column names and the primary key are in the binlog, so no
  information_schema queries race with DDL) and no partial JSON updates.
  The account needs only `REPLICATION SLAVE` (tested on 8.4). The
  source checks all of it at the start of every session (ErrConfig, not
  retried). Tagged GTIDs (MySQL 8.3) are refused for now; MariaDB is
  D38.
- **Position.** MySQL has no slot: the server keeps binlogs for
  `binlog_expire_logs_seconds`, whoever reads them. The position is
  therefore kept by the cluster, as the set of GTIDs it has read
  (`SourceState.GTIDSet`, in MySQL's canonical text form, held by
  `internal/gtid`). A new leader asks the server for every transaction
  not in the set (COM_BINLOG_DUMP_GTID), so nothing stored is sent twice
  and nothing unread is skipped, also across a MySQL failover to a replica
  that has the same GTIDs. Transactions without captured changes are added
  to the set by a position-only batch (`gtid_set`, the whole set, which
  must contain the stored one) at most every 10s, so the set stays a few
  intervals long.
- **Order and exactly-once storage.** `commit_lsn` and `end_lsn` of a MySQL
  batch are a counter the leader gives each stored transaction (the stored
  value + 1, + 2, ...), so the existing checks hold: a batch must continue
  the stored position exactly (the next part of the partial transaction,
  or a newer number whose GTID is not stored yet) or it is an anomaly. A
  partly stored transaction keeps its number and GTID (`PartialGTID`):
  MySQL resends it whole, the source skips the events already stored, and
  numbering continues after it. Transactions with captured changes come
  in binlog order, so another one arriving first means the rest of the
  partial one is lost (ErrPartialLost). Event ids stay `<lsn>:<seq>`, with
  the counter as LSN; the JSON form adds `gtid`.
- **A new cluster** starts after the server's `gtid_executed` (possibly
  empty, hence `gtid_set` is an optional field and `SourceState.MySQL`
  marks the position). That start is stored and committed before reading,
  so a later session never starts at a newer "now" and skips what an
  earlier one read but did not store.
- **Checks at session start** (fatal, need an operator): the stored set
  must be within the server's `gtid_executed` (else the server is another
  one, or a replica that is behind: ErrDiverged), and every transaction in
  `gtid_purged` must be stored (else binlogs were removed before the
  cluster read them: ErrBinlogLost). With retention measured in days this
  only happens after a long outage; OPERATIONS.md says how to size it.
- **Types (design choice).** Every sink, filter and the JSON form already
  understand Postgres types, so the source maps MySQL types to their
  Postgres counterparts and writes values in Postgres text format:
  integers to int2/int4/int8 by range (unsigned ones one size up, `bigint
  unsigned` to numeric(20,0)), decimal to numeric(p,s), float/double,
  date, datetime to timestamp, timestamp to timestamptz (decoded in UTC,
  written with `+00`), time to interval (MySQL times reach ±838 hours),
  bit to varbit, json to jsonb (in MySQL's key order, without spaces:
  the binlog is decoded with MySQL's text rendering and compacted), enum and set to text (set as `a,c`),
  binary strings and blobs to bytea (`\x...`; `binary(n)` padded with the
  zero bytes the binlog leaves out), other strings to text
  (latin1 converted to UTF-8), geometry and vector to bytea. Zero dates
  (`0000-00-00`, or a zero month or day) have no Postgres value and become
  NULL. `Column.source_type` keeps the MySQL type (`int unsigned`,
  `datetime(3)`), shown as `source_type` in JSON.
- **Schemas.** From the TABLE_MAP event: namespace = database, replica
  identity full (whole old rows), key = primary key, relation OID 0, so a
  definition gets the same content id every time it is seen. A changed
  table gets a new id, which gives schema change events (D31) for free.
- **Statements.** DDL is its own transaction and stores nothing, except
  `TRUNCATE`, which becomes a truncate event with the table's latest
  schema (from this session, else the newest stored one; a table the log
  has never seen has no readers and is skipped).
- **Capture filter.** `--mysql-tables` patterns `db.table` with `*`; by
  default every table of the URL's database. MySQL's own databases are
  never captured.
- **Several readers.** Unlike a Postgres slot, a binlog may have any
  number of readers, so no fencing is needed: an old leader that still
  reads can no longer commit (stale term) and stops within a poll.
- **See also.** Backfill is D36, source reset D37, MariaDB D38, SQL Server D39.
- **Rolling upgrades.** Nodes of 1.0 do not know the MySQL fields and
  would apply MySQL batches as Postgres ones, so the MySQL source is used
  only once every node runs 1.1 (snapshot version 9 holds the GTID set
  and is written only when there is one). `internal/fsm/testdata/v1.1`
  holds MySQL log entries and a version 9 snapshot written by 1.1, which
  later releases must read (D34).
- **Library.** The binlog protocol and row decoding come from
  github.com/go-mysql-org/go-mysql (`replication`, `client`), with its
  automatic reconnects off: sessions, retries and positions stay ours.
- **Testing.** `make test-mysql` (MySQL 8.4 in Docker, `CURNTVALV_TEST_MYSQL_URL`):
  every type, a split transaction, restarts in the middle of split
  transactions, the position checks, and an end-to-end test that kills the
  leader three times while 3000 numbered rows are written.

### D36. MySQL backfill

The same method as D17 (DBLog: chunks in primary key order between
watermarks, rows changed in the window dropped), with the parts Postgres
gives for free built differently.

- **Watermarks in a table.** MySQL has no logical decoding messages. The
  reader writes the single row of a watermark table (`--mysql-watermark-table`,
  default `curntvalv_watermark` in the URL's database, created if missing:
  `id tinyint PRIMARY KEY, mark varchar(64)`) with `INSERT ... ON DUPLICATE
  KEY UPDATE mark = 'low NONCE'`, each its own transaction, so it appears in
  the binlog in commit order with everything else. The decoder recognises
  the table by name in TABLE_MAP events; it is never captured, and its
  transactions only move the GTID position.
- **The snapshot shows everything before the low watermark.** The chunk is
  read with `START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY`
  (REPEATABLE READ) after the low watermark's commit returned. With
  `binlog_order_commits = ON` (the default, checked) InnoDB commits
  transactions in binlog order, and the low watermark's own commit
  finished last, so every transaction before it in the binlog is visible:
  the Postgres race of D17 (committed in the WAL, not yet visible) cannot
  happen. A transaction visible to the snapshot but after the low
  watermark in the binlog is inside the window, and its keys are dropped.
- **Same schema and values as the stream.** The schema is built from
  information_schema (data type, unsigned, precision and scale, fractional
  seconds, character set, enum and set values, the PRIMARY index) into the
  same column descriptions a TABLE_MAP event gives, so the schema id is
  the stream's. Values from the text protocol are turned into the Go
  values the binlog decoder produces (a float column's value to float32, a
  bit field's bytes to a number; enum and set as their text) and go
  through the same conversion (D35). The session uses `time_zone = '+00:00'`
  and utf8mb4. A test compares a backfilled row with the same row from the
  stream for every type.
- **Window.** The decoder records the primary keys of the table's changes
  between the watermarks (from the converted rows, encoded the same way as
  the chunk's). TRUNCATE of the table, and any other DDL (which table it
  touches is not parsed), give the chunk up; so does a changed table
  definition at the high watermark. At the high watermark the chunk's
  remaining rows become the events of that transaction (the reader's own
  write, holding nothing else), with the progress in `BackfillChunk`: the
  state machine applies it exactly as for Postgres. Keys in `last_key` are
  MySQL text; the next chunk's condition is `(k1, k2) > (...)`, with
  numbers as numbers, binary keys as `X'..'` and other strings as
  `CONVERT(X'..' USING utf8mb4)`, so no escaping depends on `sql_mode`.
- **Keys.** A base table with a PRIMARY KEY. Key columns of type enum, set,
  float, double, bit, json, geometry or vector are refused: they compare
  or sort differently from their text.
- **Privileges.** `SELECT` on the tables and `INSERT, UPDATE` on the
  watermark table (`CREATE` once, unless it exists).
- **Interface.** As D17: `curntvalv backfill start|cancel`, names as
  `db.table` or a table of the URL's database, and `--backfill-initial`
  queues every captured base table with a primary key when a new cluster
  stores its start position.
- **Testing.** With MySQL: chunking, resume after a restart, start and
  cancel with validation, the initial backfill, equality with stream rows
  for every type, and three concurrent writers changing rows just ahead of
  the backfill, whose replay must equal the table (it fails when the
  window logic is disabled). End to end, the leader is killed halfway
  through 40,000 rows: every row is backfilled exactly once.

### D37. MySQL source reset

When the stored position does not fit the server (ErrBinlogLost,
ErrDiverged, ErrPartialLost), ingest stops and an operator decides, as for
Postgres (D7): `curntvalv source reset --to-server`.

- **Where it continues.** The new GTID set is the stored transactions the
  server has, plus those it purged: `(stored ∩ gtid_executed) ∪
  gtid_purged`. Only what is gone is skipped; every transaction the server
  still has and the cluster has not stored is read, and stored
  transactions the server lacks are forgotten (if it gets them later, they
  are read again). Missing changes cannot be recovered, repeated ones a
  consumer can absorb, so the reset prefers repeating. Pointed at an
  unrelated server, this means its whole retained binlog: the event says
  so, and `backfill start` is the way to rebuild a target instead.
- **The event.** One TxBatch with an `OP_SOURCE_RESET` event and the new
  set in `gtid_set`; its number is past the stored one. The state machine
  replaces the position whatever it was, clearing a partial transaction.
  `SourceReset` gains `previous_gtid_set` and `gtid_set` (`lsn` and
  `previous_lsn` are the transaction numbers); sinks and subscribers get
  `"op":"source_reset"` as for Postgres, also with a table filter.
- **Guards.** Only on the leader whose source failed in the current term
  for one of those three reasons; other failures (setup, protocol) need
  their cause fixed. The CLI asks the leader's status first and refuses
  `--to-slot` for MySQL and `--to-server` for Postgres, so a mistaken flag
  changes nothing.
- **Testing.** The new set for purged, missing and mixed cases (each
  passing the session checks); with MySQL, a position from another server
  stops ingest, the reset continues it, a row written afterwards arrives,
  and a second reset is refused.

### D38. MariaDB

The MySQL source reads MariaDB 10.5 or later with the same `--mysql-url`;
it tells them apart by `@@version` at every session. Everything of D35 to
D37 holds, with MariaDB's own GTIDs.

- **Positions.** A MariaDB GTID is `domain-server-sequence`, and a
  position is the last GTID of each domain (`0-1-100,1-2-7`), as
  `@@gtid_binlog_pos` prints it and `@slave_connect_state` takes it. With
  `gtid_strict_mode = ON` (required, checked) sequence numbers only grow
  within a domain, so a transaction is in the position when its sequence
  number is at most its domain's, whichever server wrote it.
  `internal/gtid` has `List` for these and `Pos`, which holds either
  flavor; the state machine keeps a `Pos`, tells the flavor from the text
  (a MySQL GTID has a colon), and refuses a GTID of the other flavor than
  the stored one as an anomaly. No new fields, no new snapshot version: the
  stored text is the position of either flavor.
- **What the server has and has lost.** `@@gtid_binlog_pos` stands for
  MySQL's `gtid_executed`. MariaDB has no `gtid_purged`; the GTID list
  event at the start of the oldest binlog (`SHOW BINARY LOGS`, then `SHOW
  BINLOG EVENTS`, which need `BINLOG MONITOR`) is the last GTID per domain
  before what the server still has. So: a stored domain ahead of the
  server's is ErrDiverged, a domain of that list the stored position is
  behind (or lacks) is ErrBinlogLost, and a reset (D37) takes per domain
  the stored sequence number, at most the server's, at least the list's.
  A position of the other flavor than the server is ErrDiverged.
- **Events.** MariaDB's GTID event begins a transaction (there is no BEGIN
  query); a standalone one (DDL, a statement on a non-transactional table)
  ends with its query, the others with XID or COMMIT. It has no commit
  time in microseconds, so `commit_time` has whole seconds. Annotate-rows,
  checkpoint and GTID-list events are ignored.
- **Backfill.** MariaDB has no `binlog_order_commits`: it always commits
  to InnoDB in binlog order (`commit_ordered`), which is what D36 needs;
  the concurrent-writers test passes on MariaDB too. The isolation level
  is set with `SET SESSION TRANSACTION ISOLATION LEVEL`, which both accept.
- **Types.** JSON is LONGTEXT in MariaDB: it arrives as text, as written.
  MariaDB's own UUID, INET4 and INET6 types come in the binlog as their
  stored bytes (bytea) and cannot be backfilled (refused); other types
  map as in D35.
- **Rolling upgrades.** Nodes of 1.1 cannot parse MariaDB GTIDs and would
  ignore MariaDB batches as anomalies, so MariaDB is used only once every
  node runs 1.2. `internal/fsm/testdata/v1.2` holds MariaDB log entries
  and a version 9 snapshot with a MariaDB position written by 1.2, which
  later releases must read (D34).
- **Testing.** `make test-mariadb` (MariaDB 11.4) runs the MySQL source's
  tests and its end-to-end tests (leader kills, backfill, ClickHouse
  mirror) against MariaDB; CI runs them too. Unit tests cover the
  position types, the checks and reset for both flavors, and MariaDB
  events in the decoder.

### D39. SQL Server source

A cluster may read SQL Server instead (`--mssql-url
sqlserver://USER:PASSWORD@HOST:1433?database=DB`), through SQL Server's
own change data capture (CDC): the capture job, run by SQL Server Agent,
copies changes of enabled tables from the transaction log into change
tables, and the source reads those. Reading the log directly is not
documented, so this is the supported way. The log, sinks and subscribers
do not change, as for MySQL (D35). Backfill is D40, source reset D41.

- **Server setup.** CDC on for the database (`sys.sp_cdc_enable_db`) and a
  capture instance per table (`sys.sp_cdc_enable_table`), SQL Server
  Agent running. The login needs `SELECT` on the captured tables and, if
  the instance has a gating role, membership in it; nothing else (tested
  with SQL Server 2022). The source checks that CDC is on at every
  session.
- **Reading.** Every poll (`PollInterval`, 500ms) reads
  `sys.fn_cdc_get_max_lsn()`, the LSN up to which the change tables are
  complete, then lists the capture instances
  (`sys.sp_cdc_help_change_data_capture`, which needs no more rights) and
  reads each captured table's changes after the position up to that LSN
  with `cdc.fn_cdc_get_all_changes_<instance>(from, to, 'all update old')`
  ordered by `__$start_lsn, __$seqval, __$operation`. The cursors are
  merged in that order, so transactions over several tables keep the
  order SQL Server wrote them in. Rows with one `__$start_lsn` (the
  transaction's commit LSN) are one transaction; operation 3 and 4 with
  one `__$seqval` are the old and new row of an update. The instances are
  listed after the max LSN is read: an instance created later has only
  changes after it.
- **Position.** An LSN is 10 bytes that compare as bytes, written as SQL
  Server prints binary(10) (`0x0000002A000001000003`). `internal/gtid`
  holds it as a third flavor of `Pos` (a `0x` prefix tells it apart), so
  the state machine, the snapshot and the checks of D35 serve unchanged:
  `gtid` of a batch is the transaction's commit LSN, `gtid_set` of a
  position-only batch the LSN up to which everything is read, and
  `commit_lsn` the cluster's counter. A transaction is stored once because
  its LSN must be after the stored one; a split transaction resumes
  through `PartialGTID` and `first_seq` as for MySQL. No new fields, no
  new snapshot version. A new cluster starts at the max LSN, stored before
  anything is read; while the capture job has recorded nothing yet (a
  database just enabled, or SQL Server Agent stopped) it waits at the
  poll interval, reporting `retrying`. The max LSN only moves with transactions that touch
  a table with a capture instance; when it moves past what the source
  captures (instances excluded by `--mssql-tables`), a position-only batch
  stores that at most every `StatusInterval` (10s).
- **Lost changes.** The CDC cleanup job deletes change rows older than
  its retention (3 days by default) and moves the instance's low end
  (`sys.fn_cdc_get_min_lsn`). If an instance starts after the position,
  either it started later (a new table or definition; it is then read
  from its start) or the cleanup removed changes the cluster has not read:
  ErrChangesLost, which stops ingest. They are told apart below. A stored position after the max LSN (another database, a
  restored backup) is ErrDiverged.
- **Definition changes.** A capture instance keeps the columns it was
  created with. To follow an `ALTER TABLE`, an operator creates a second
  instance and later drops the first (SQL Server allows two per table).
  For each table the source reads the newest instance that already
  covers the position, else the oldest, so it switches once the position
  passes the new instance's start, without losing or repeating a change.
  The schema comes from the change function's result columns
  (`database/sql` column types) and the instance's key columns; a new
  instance with other columns is a new schema (D31 announces it).
- **Types.** As for MySQL, values are written as their Postgres
  counterparts: bit as boolean, tinyint and smallint as int2, int as int4,
  bigint as int8, decimal, numeric, money and smallmoney as numeric(p,s),
  real and float as float4 and float8, date, time as time, datetime,
  datetime2 and smalldatetime as timestamp, datetimeoffset as timestamptz
  (in UTC), uniqueidentifier as uuid (in the usual byte order), the
  character types and xml as text, everything else (binary, varbinary,
  image, rowversion, the CLR types) as bytea. Temporal values keep
  microseconds: datetime2's seventh digit is dropped. `source_type` keeps
  the SQL Server type (`nvarchar(100)`, `decimal(10,3)`).
- **Commit time.** `cdc.lsn_time_mapping` has the commit time in the
  server's time zone with datetime precision (3 ms); the source subtracts
  the server's current offset from UTC. A change of daylight saving time
  shifts the times of the transactions read across it.
- **Several readers.** Change tables may be read by anyone, so no fencing
  is needed: an old leader can no longer commit (stale term).
- **Library.** github.com/microsoft/go-mssqldb, the driver Microsoft
  maintains, through `database/sql`.
- **Rolling upgrades.** Nodes of 1.2 cannot parse SQL Server positions
  and would skip its batches as anomalies, so `--mssql-url` is used only
  once every node runs 1.3. `internal/fsm/testdata/v1.3` holds SQL Server
  log entries (a start, a split transaction, a position-only batch, a
  reset to the zero LSN) and a version 9 snapshot written by 1.3, which
  later releases must read (D34).
- **Testing.** `make test-mssql` (SQL Server 2022 in Docker, amd64; on
  arm64 emulated) runs the source's tests: types, a transaction over two
  tables split into batches, resuming a partly stored transaction,
  restarts under a writer without loss or duplicates, a table enabled
  while running and a definition change through a second instance, the
  cleanup removing unread changes, a login with only `SELECT`; and the
  end-to-end tests: leader kills under a writer (log and subscriber have
  every row once, in order) and a ClickHouse mirror. CI runs them.
- **Lost changes, measured.** The cleanup job deletes change rows and the
  commit times of `cdc.lsn_time_mapping` below one low water mark (checked
  on SQL Server 2022: after a cleanup the table starts at it). So the
  check above asks whether the newest transaction read is still in the
  mapping (`sys.fn_cdc_map_lsn_to_time`, an exact match): yes means the
  cleanup has not passed the position, and an instance starting later
  started later (also a new cluster whose start is older than an instance
  the capture job had not reached yet); no means changes may be lost.
  The mapping also holds the capture job's scan markers (`tran_id` 0x00),
  which the job deletes again; `sys.fn_cdc_get_max_lsn()` may be one. So
  stored positions are always transactions: a new cluster starts at the
  newest transaction at or before the max LSN (waiting for one, as
  enabling a table is one), and a position-only batch stores the newest
  transaction read (`cdc.lsn_time_mapping`, readable with the source's
  rights). Found under load in the full test run: a start at a scan
  marker, deleted later, looked like a cleanup. The zero LSN (after a
  reset, D41) is never lost. A cleanup of one instance by hand
  (`sys.sp_cdc_cleanup_change_table`) leaves the mapping and is not
  caught.
- **Key columns.** `sp_cdc_help_change_data_capture` lists the previous
  instance's key columns for an instance without a key index (seen on
  2022), so keys are taken only when `index_name` is set.

### D40. SQL Server backfill

Backfill for the SQL Server source works as D36 does for MySQL: chunks in
key order between two watermarks, rows whose key changed in between
dropped, the rest stored at the high watermark's place in the log.

- **Watermarks.** The watermark table (`--mssql-watermark-table`, default
  `dbo.curntvalv_watermark`, `id tinyint PRIMARY KEY, mark varchar(64)`)
  needs a capture instance so the watermarks arrive through the change
  tables in commit order with everything else. Enabling CDC needs
  db_owner, so an operator creates it; the source checks for it and says
  what to run. The login needs `INSERT, UPDATE, SELECT` on it. Its rows
  are never events; the stream reads its instance whatever
  `--mssql-tables` says.
- **Consistency.** The chunk is read after the low watermark committed,
  with `READCOMMITTEDLOCK`: a row is visible only after the transaction
  that wrote it released its locks, which is after its commit record. So
  a change the read did not see commits after the low watermark, and one
  it saw commits before the high watermark; both cases put its key in the
  window, or before it with the read seeing it. SQL Server commits in log
  order, so commit LSN order is visibility order (MySQL needed
  `binlog_order_commits` for this). Under read committed snapshot the hint
  still takes locks.
- **Same schema.** The chunk is read with the capture instance's columns
  (`captured_column_list`) and keys, and typed by the same result-set
  types as the change function's, so backfilled and streamed rows have one
  schema id and the same values. A chunk read with another instance than
  the stream reads the table from at the high watermark (a definition
  change in progress) is read again.
- **Keys.** The instance's key index (primary key or the unique index
  given to `sp_cdc_enable_table`); key types must page as their text
  converts back: not xml, text, image, CLR types, and not temporal types
  with 100 ns digits (datetime2(7), the default, is refused). Composite
  keys page with `(k1 > v1) OR (k1 = v1 AND k2 > v2) ...`.
- **Initial backfill.** `--backfill-initial` queues every captured table
  with a key when a new cluster stores its start.
- **Testing.** Writers update, delete and insert while a table is
  backfilled, with a test hook that widens the gap between the read and
  the high watermark: the log replayed equals the table and no row is
  backfilled twice (removing the window check makes it fail). Composite
  typed keys, the schema id shared with the stream, the initial backfill,
  refusals (no watermark table, no instance, unpageable key) and an
  end-to-end backfill with a leader kill.

### D41. SQL Server source reset

`curntvalv source reset --to-server` (the MySQL flag, D37) moves a SQL
Server source stopped by its position to one the database can continue
from, and stores an OP_SOURCE_RESET event with the old and the new LSN
(`previous_gtid_set`, `gtid_set`).

- **When.** Only after ErrChangesLost (the cleanup removed changes not
  read), ErrDiverged (the stored position is past the database's end:
  another database, a restored backup) or ErrPartialLost, on the leader
  whose source failed in this term (ErrNotFailed otherwise), as for MySQL.
- **Where to.** The newest transaction the database has at or before the
  stored position (or its end, when the position is past it). After a
  cleanup it has none, so this is the zero LSN: everything the database
  still has is read (all of it after what the cluster stored), and only
  what is gone is skipped. After a position past the end (another
  database, a restored backup): the database's newest transaction, as a
  new cluster would start; changes from before are of another history. The FSM takes it like a MySQL reset: the
  stored LSN is replaced, the partial transaction forgotten.
- **Testing.** A cleanup that removes an unread change, then a reset:
  the removed row is skipped, the next one and later ones arrive, a
  second reset is refused. A cluster pointed at another database stops
  with ErrDiverged and continues there after a reset.

## 4. Data model

```
Event {
  key        (commit_lsn, seq)       // idempotency key
  table      "public.orders"
  op         insert | update | delete | truncate | source_reset (D7)
             | backfill (D17)
  before     row image (only with REPLICA IDENTITY FULL, else key columns)
  after      row image
  commit_ts  timestamp from Postgres
  schema_id  → schema registry in the state machine
}
```

Schemas (column names and types, from pgoutput `Relation` messages) are stored
once in the state machine and referenced by id. The id is derived from the
schema's content (first 8 bytes of a SHA-256), so every node computes the same
id and a changed table gets a new one. Entries are protobuf (`TxBatch` in
`proto/curntvalv/v1/event.proto`); JSON is produced at the edges (webhook,
CLI, dashboard).

Column values are kept exactly as pgoutput sends them: Postgres text format,
NULL, or "unchanged TOAST" (a large value an UPDATE did not touch; Postgres
does not send it). Converting text to typed values is the sinks' job.

## 5. Failure scenarios the tests must cover

| Scenario | Expected |
|---|---|
| Leader killed while ingesting | New leader within seconds; no lost / duplicated transaction in the log |
| Follower down for a while, comes back | Catches up from log, or snapshot + log |
| Network partition, leader in minority | Minority stops acknowledging Postgres; majority elects a leader; old leader's uncommitted entries are discarded |
| Crash during disk write (torn record) | Node restarts, repairs the tail, rejoins |
| Sink down for hours | Postgres slot does not grow; sink resumes from its offset |
| New sink added | Receives history from the oldest retained offset |
| Postgres primary failover | Continue if safe, stop loudly if not (D7) |
| Leader killed during a backfill | New leader continues from the stored key; every row backfilled once (D17) |
| Membership changes under faults | One configuration at a time; Figure 3 invariants hold; no lost change (D18) |

End-to-end checker: write N numbered rows while injecting faults, then verify
that the sink contains exactly rows 1..N.

The checker runs in two forms (`cmd/curntvalv`, with Postgres):

- `TestEndToEndPostgresNoLossNoDuplicates` (part of `make test-pg`): leader
  kills during a fixed workload; the log and every consumer hold each row
  exactly once.
- `TestChaos` (`make chaos`, `CHAOS_TIME`, default 2m): random faults from a
  logged seed (`CHAOS_SEED` repeats a run) — SIGKILL of the leader or any
  node, SIGSTOP of the leader or of a follower for up to 3s (a stand-in
  for a partition; real partitions are covered by the in-process Raft
  tests), a restart of all nodes, `pg_terminate_backend` on the walsender,
  and webhook outages — with small retention, so logs are cut and nodes
  install snapshots meanwhile. Every consumer (a webhook, a named
  subscription, a webhook with `transactions=true`) must hold exactly rows
  1..N after de-duplication by event id, the transactional one only whole
  transactions (D30), and every node the same log. The subscriber is named
  because only a named one holds retention back (D22): an anonymous
  subscriber reading from a paused follower is left behind when the
  leader cuts its log and the follower installs a snapshot, and then ends
  with ErrCompacted, as documented. The checks count distinct event ids
  while waiting and compare rows once, so a run of millions of rows does
  not copy them on every check. CI runs it nightly for
  30 minutes (`.github/workflows/chaos.yml`); the seed is an annotation.
- `TestEndToEndRetentionAndReplay` (part of `make test-pg`): size retention,
  a block sink holding the cut back, a drop sink that falls behind and is
  recovered with a reset, a sink added by a rolling restart, and a replay.

## 6. Open questions

- Entry encoding: the Raft entry header is hand-written binary (D9),
  node-to-node messages are protobuf (D10). The encoding of `TxBatch`
  payloads is decided in M4.
- In-memory offset index in `wal` costs 8 bytes per entry; switch to a sparse
  index if logs get very large.
- Delivery throughput: sinks read 100 entries at a time and small
  transactions are one entry each. Larger reads or merging small
  transactions into one entry may follow if needed.
