# D2 consensus decision: openraft v0

Current transport update: process-node Raft peers now use [typed gRPC v1](RAFT_GRPC.md);
the original prototype history below retains its historical TCP terminology. The
separate driver control port uses [typed control gRPC](CONTROL_GRPC.md). Mixed Raft wire versions are not supported.

Status: decision accepted; a three-node prototype is implemented in
`crates/d2-raft`, including a three-OS-process TCP integration test. The TCP node
uses a durable RocksDB Raft log and a persisted opaque key/value state machine
shaped for D1 batches; a three-node shutdown/reopen test is in
`tests/durable.rs`. `LogCommand::TxnBatch(Vec<WriteOp>)` carries arbitrary key and
value bytes, and `openraft::testing::Suite::test_all` passes against both durable
stores (`tests/conformance.rs`). A single-shard local D1 byte adapter exists in
`src/storage_node.rs`, and `src/graph_records.rs` maps graph records onto it;
`GraphEngine::from_storage_node` uses that record store through the
[replicated graph adapter](REPLICATED_GRAPH.md),
with later remote/routed and managed layers indexed in [CURRENT_STATUS.md](CURRENT_STATUS.md).
This document freezes the Raft library choice and preserves the original prototype
plan below; that plan is not the full current implementation inventory.

The next application-layer slice is now implemented as versioned `D1V1`
commands: shard/epoch fencing, conditional sequence, caller request-id dedup,
atomic metadata persistence and complete snapshot/restart retry identity. See
[`D2_D1_CONTRACT.md`](D2_D1_CONTRACT.md) for its bounded prototype contract and
upgrade restrictions. This is not a `StorageNode` implementation or graph-engine
wiring.

Related contracts: [`STORAGE_NODE_INTERFACE.md`](STORAGE_NODE_INTERFACE.md) (D1
storage-node seam), [`TRANSACTIONS.md`](TRANSACTIONS.md) (K3 single-shard
transaction boundary), and [`ROADMAP.md`](ROADMAP.md) (D2 scope).

## Decision

Use **openraft, pinned to exactly `=0.9.25`**, behind a project-owned
`Consensus` interface. Do not build a Raft implementation in D2, and do not
build on openraft 0.10-alpha yet.

Rationale:

- openraft is a complete replicated-state-machine framework: election, log
  matching, replication, compaction, snapshot transfer, joint membership, and
  linearizable-read support are in-crate. D1's partition operations map directly
  onto its `RaftStateMachine`.
- `openraft::testing::Suite::test_all` is a storage conformance suite. It lets
  the prototype prove the RocksDB log/state-machine adapter before a cluster is
  trusted, which is the riskiest D1/D2 seam.
- License is MIT OR Apache-2.0. It is used by Databend meta-service, CnosDB and
  Hiqlite; the project advertises deterministic-simulation and Jepsen testing.
- Pinning `=0.9.25` avoids the edition-2024 / network-v2 churn of 0.10 while
  keeping the bugfix branch. The exact version must be re-checked before adding
  the dependency (`Cargo.lock` change plus license note per R9).

Rejected alternatives:

| Option | Why not now |
|---|---|
| `raft-rs` 0.7 | Raw consensus only: we would own log store, apply driver, transport, snapshots, membership and ReadIndex. The crate release is from 2023; master is active but would require a git pin and TiKV-scale maintenance. |
| `async-raft` | Abandoned since 2021; openraft is its successor and documents the fixed safety bugs. |
| Self-built Raft | Correct joint consensus, snapshot install, vote persistence and crash recovery are months of work; keep only as an explicit fallback if the prototype exposes a fatal fit problem. |
| raft-lite / hiqlite / raft-rs forks | Educational or application-specific; not a framework for an external RocksDB state machine. |

## First prototype slice (one focused PR)

Create `crates/d2-raft` with:

- `types.rs`: `declare_raft_types!`; `LogCommand = TxnBatch(Vec<WriteOp>) | Noop`,
  `ApplyResult`, `NodeId = u64`, node address metadata, logical snapshot data.
- `log_store.rs`: `RaftLogStorage` + `RaftLogReader` over a **separate**
  `raft.db`; keys `raft/log/<index>`, `raft/vote`, `raft/last_purged`; append and
  vote writes use `sync=true`; truncate/purge use bounded range deletes.
- `state_machine.rs`: `RaftStateMachine` over the D1 partition. Apply one
  `WriteBatch` plus an applied-index marker, idempotent by log index; logical
  `scan` dump for snapshots; `install_snapshot` writes the dump and marker.
  Must pass `Suite::test_all`.
- `network.rs`: in-process `RaftNetworkFactory`/`RaftNetwork` dispatching to peer
  `Raft` handles; a `DropPolicy` (allow/deny/delay per from/to) for partitions
  and message loss.
- `tcp.rs`: TCP `RaftNetwork`/`RaftNetworkFactory`, one node per process, plus a
  control port and `d2-node`/`d2-ctl` binaries.
- `node.rs`: `Node::start(id, dir, peers)` / `shutdown()`.
- `tests/cluster.rs`: three in-process nodes; `tests/multi_process.rs`: three
  child processes over TCP, including leader kill and restart.

Prototype acceptance:

1. Bootstrap n1, add n2/n3 as learners, change membership to `{1,2,3}`.
2. Commit 100 single-shard transactions; every replica exposes the same logical
   scan and `ensure_linearizable()` succeeds on each node.
3. Force a snapshot, purge the log, wipe one follower's state machine, restart
   it; it installs the snapshot and converges.
4. Kill the leader while a writer is active; a new leader appears within roughly
   10 election timeouts; applied indexes stay monotonic and no committed entry
   is lost; the old leader rejoins and catches up.
5. Partition the new leader with `DropPolicy`; writes stop; heal; progress
   resumes. Tests use events/condition variables, not fixed sleeps.

Non-goals for this slice: gRPC, multi-partition placement, split/transfer,
joint membership, follower reads, backup/restore.

## Durable storage implementation

The TCP node always opens two separate RocksDB directories under `--data-dir`:

- `raft.db`: `raft/log/<index>` (big-endian index keys), `raft/vote`,
  `raft/committed`, and `raft/last_purged`. Append, vote, committed-index,
  truncate and purge writes use `sync=true`; purge and truncate use bounded
  RocksDB range deletes.
- `state.db`: `sm/data/<key>` values, `sm/applied`, `sm/membership`, and the
  latest logical `sm/snapshot`. One synchronous `WriteBatch` carries every apply
  mutation plus the applied index and membership. Snapshot install replaces the
  data range and metadata in one batch, so a crash cannot expose a partially
  installed snapshot.

At startup, both durable node constructors compare the persisted purge marker
with the applied log ID loaded from the state database before starting OpenRaft.
A purged index must be covered by the applied state. At the same index the
full IDs must match, and at an earlier index the purged ID must precede the
applied ID. An inconsistent pair fails startup before committed suffix replay
or startup log cleanup. A valid pair can still replay a retained committed
suffix or clean up to an already published snapshot.

Both durable node constructors bind the OpenRaft worker to its log store.
Startup cleanup checks the published cut immediately. A live purge ahead of
publication releases the state lock and waits for apply or snapshot installation.
The worker signals completion, cancellation, and exit. Before deletion the store
holds the state publication lock, the log lock, and a fresh state DB snapshot.
It checks the full applied ID, the published metadata bytes, and their raw ledger
rows through the existing structural walker. An interior endpoint must match a
retained log ID or the previous purge marker. At the exact applied ID a snapshot
can legitimately cover a hole or replace an uncommitted suffix. The existing
synchronous batch deletes the prefix and advances the marker together.
A storage error or wait expiry stops further bound purges until reopen.
Standalone `DurableLogStore::open` remains available for raw storage tools.

The provisional local wait ceiling is five seconds per purge, including lock
acquisition and validation. Notifications share the original deadline. A check
after synchronous validation prevents a new deletion once the deadline has
expired. A running RocksDB write can finish later. The original OpenRaft
200 ms final-install RPC budget still applies to the caller.
`cargo test --release --locked -p d2-raft --test raft_grpc eight_mib_snapshot_final_ack_and_reopen -- --ignored --exact --nocapture`
measures the final chunk ACK and checks the persisted boundary and reopened
value. For a two-target comparison on the same host, run
`cargo test --release --locked -p d2-raft --test raft_grpc concurrent_eight_mib_snapshot_acks_and_purges -- --ignored --exact --nocapture`.
Each target stages its own 8 MiB snapshot. A barrier releases the two final
requests together. The probe verifies their measured intervals overlap and
reports microseconds from each final request to its ACK and to observation of
the matching Raft purge marker. Both targets then reopen and check their
distinct 4 MiB values. The purge observation includes installation and metrics
delivery. The internal storage wait budget still needs separate qualification.

`coordinator_snapshot_purge_recovers_across_process_death` kills the writer
before snapshot sync, after sync, after the worker signals publication, after
log purge, and on each side of saving a later commit marker. It inspects both
databases before restart, then reopens a durable node and checks request IDs,
Plan bytes, cohort identity and the earlier coordinator terminal prefix.
Participant data reads at a fixed version and wait-budget qualification under
load remain tracked in [#124](https://github.com/ashione/VelaGraph/issues/124).

`Node::start_durable` / `Cluster::start_durable` expose the same stores for
in-process restart tests. `tests/durable.rs` initializes three voters, writes a
value, shuts all three nodes down, reopens the same directories without
bootstrap, verifies the value on every node, and commits another write after the
restart. `tests/multi_process.rs` restarts the killed leader against its original
`--data-dir` instead of an empty log.

Limitations: `state.db` stores opaque D1 byte batches rather than graph-schema
records; `GraphRecordStore` maps graph records onto a `StorageNode`, but the
Raft state machine and `GraphEngine` are not wired through it yet; and reopen
tests prove process-restart recovery, not power-loss behavior under every
RocksDB option.

## Multi-process validation

`crates/d2-raft/tests/multi_process.rs` spawns three `d2-node` OS processes on
localhost TCP ports. It initializes all three voters, commits 50 writes, checks
the value on every process, kills the leader, elects a new leader, writes again,
and restarts the old leader against its original durable directory to verify
recovery and catch-up. The node binaries can also be started on separate hosts;
`d2-node --bootstrap` uses the same `initialize_cluster`/`TcpNode::bootstrap` API
exposed by the crate, and `d2-ctl` drives status, writes and reads. The current peer and control endpoints use separate typed gRPC services; the
original newline-JSON prototype wire is no longer accepted.

This proves cross-process consensus, serialization and process-restart recovery,
not production network security or OS-crash durability. The transport has no
TLS or authentication, and the control port is an
operations/test helper. Bounded framing, admission, total deadlines and tracked
shutdown are specified in [D2 TCP limits](D2_TCP_LIMITS.md); these are resource
safeguards, not production authentication or authorization.

## Decisions to freeze before implementation

- **Runtime:** Tokio multi-thread, matching openraft defaults.
- **Log location:** separate `raft.db` so log purge/truncate never touches graph
  keys and graph snapshots never contain Raft log keys.
- **Snapshot form:** logical D1 `scan` dump first; RocksDB checkpoint/file
  streaming is a later optimization. The install path must say whether it swaps
  the partition handle; do not pretend a live handle can be mutated in place
  without coordination.
- **Placement:** static partition -> replica-set table in config; prototype is
  three replicas of one partition. Placement is not a Raft-library feature.
- **Bootstrap:** `initialize` one node, add learners, change membership; make
  restart recover membership from the log and make bootstrap re-runnable.
- **Command contract:** one Raft entry is one committed single-shard transaction
  batch; `LogCommand` is versioned and replay-deterministic. Apply must not read
  wall-clock or non-deterministic state.
- **Reads:** leader-only `ensure_linearizable()` then local read; followers
  return `ForwardToLeader`. D1 `get/scan` during election gets a bounded retry or
  a typed not-leader error, never a stale success.
- **Errors:** map `NotLeader { leader_hint }` into the D1 error surface.
- **Metrics:** expose `Raft::metrics()` (term, last log index, replication lag)
  before adding operational dashboards.

## Risks

- **High:** openraft 0.9 is bugfix-only and 0.10 is alpha. Keep `Consensus` thin
  and run an upgrade spike separately; do not build on 0.10-only APIs.
- **High:** openraft snapshots are full state-machine snapshots. A large
  RocksDB partition needs a checkpoint/streaming design; the prototype validates
  the chunked path.
- **Medium:** openraft assumes completed writes are durable. Missing `sync=true`
  on log/vote writes silently breaks Raft safety; crash/reopen tests are
  mandatory.
- **Medium:** `rocksdb 0.25` requires Rust 1.88 and a C++ toolchain; copy trait
  implementations, not dependency versions, from openraft examples.
- **Medium:** the TCP smoke test proves cross-process framing, leader failover
  and process-restart recovery, not multi-host network behavior, TLS, or
  OS-crash/WAL behavior. Those remain D3/D6 work. Durable storage uses separate
  `raft.db` and `state.db` directories, but the state machine still holds the D2
  byte-batch fixture rather than D1 graph records.

## Sources

- [openraft on crates.io](https://crates.io/crates/openraft)
- [openraft repository](https://github.com/databendlabs/openraft)
- [openraft `RaftStateMachine`](https://docs.rs/openraft/0.9.25/openraft/storage/trait.RaftStateMachine.html)
- [openraft getting started](https://docs.rs/openraft/0.9.25/openraft/docs/getting_started/index.html)
- [raft-rs on crates.io](https://crates.io/crates/raft)
- [tikv/raft-rs](https://github.com/tikv/raft-rs)
- [async-raft on crates.io](https://crates.io/crates/async-raft)


## Synchronous work and runtime scheduling

The TCP prototype uses a multithread Tokio runtime. State-machine apply still
stages and validates changed keys/new retry records, serializes incremental D1
retry metadata, syncs the
RocksDB batch, and only then publishes the in-memory state under the original
write lock. Durable log callbacks similarly retain their original mutex through
encoding, synchronous I/O and the log-flushed callback. These synchronous
sections now use `block_in_place` so Tokio can replace the occupied async worker
and continue scheduling heartbeats and unrelated RPCs. TCP JSON encode/decode
uses the same private helper while retaining the existing connection/outbound
admission and absolute deadline. The separate graph RPC transport has a
[bounded small-frame decode exception](SMALL_FRAME_DECODING.md): bodies of at
most 4 KiB parse inline, while larger decodes and encoding retain the helper.
The Raft TCP transport is unchanged by that optimization.

This is not detached background work, a new await point within a mutation, or a
cancellable persistence operation. It does not change flush ordering, record or
wire bytes, request identity, unknown-outcome handling, admission limits,
election timeouts, or frame limits. A current-thread executor or a caller outside
Tokio keeps the previous inline behavior; this change does not promise responsive
single-thread hosting. Snapshot build/install and some read-side cloning still
perform synchronous work on their existing paths; this patch is not a complete
blocking-work audit. Incremental apply now removes full-state cloning and historical-dedup rewrites
(see D2_D1_CONTRACT.md); full snapshots still have whole-state costs. This does
not guarantee availability under arbitrary CPU, I/O or network starvation.

A single-worker multithread regression checks that an explicitly spawned
synchronous task permits another explicitly spawned task to run. Compatibility
tests cover current-thread and non-runtime calls. An actual durable-apply test
pauses after fsync and before publication, aborts its caller, starts an old
snapshot install, then verifies publication, fencing and reopen consistency.
Bounded log reads seek to the requested lower index and stop at the upper
bound rather than scanning historical values. TCP encoding coalesces small
JSON tokens through a fixed 8 KiB scratch buffer; the existing encoded-frame
limit and final absolute deadline remain enforced before network transmission.
The scratch buffer is additional bounded allocation, not a larger wire limit.

The unchanged large paged snapshot scenario can be exercised on Linux with constrained CPU affinity:

```sh
taskset -c 0,1 cargo test --locked -p replicated-graph --test remote_process
```

Select two CPU IDs actually available to the process. The fixture retains all
page-size, sortedness, frozen-view, replay, post-mutation and Gremlin assertions;
context on seed rows and snapshot stages distinguishes write preparation failures
from page-transfer failures. No automatic replay or leader replacement is added.


## Local physical backup baseline

[Physical checkpoints](PHYSICAL_CHECKPOINT.md) capture the bound durable log and
state-machine pair and validate a new-directory offline restore. This is not
remote-durable ACK or safe live-cluster rejoin; restored old vote state is guarded
against ordinary startup. See #193 and the separate object-store roadmap #191.
