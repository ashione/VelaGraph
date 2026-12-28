# Process-node driver/control transport v1

> Current transport baseline: main `40e2b9a` (#279, 2026-11-14). Supported
> graph, coordinator, Gateway, managed-member, Raft and control network paths use
> typed gRPC; old JSON/TCP library listeners and fallback are retired. Public HTTP
> remains intentional. Historical transport details below are not a supported
> compatibility mode. See [current RPC audit](RPC_MIGRATION_STATUS.md).


Tracking: [#251](https://github.com/ashione/VelaGraph/issues/251), part of [#218](https://github.com/ashione/VelaGraph/issues/218).

The existing process-node `--control` endpoint and `d2-ctl`/`send_control` use
versioned typed gRPC/Protobuf. This replaces newline JSON on that same endpoint;
there is no protocol negotiation, legacy fallback or second compatibility
listener. Upgrade the node binary and control clients together. Raft peer traffic
uses its separate [Raft service](RAFT_GRPC.md). Neither migration changes durable
records, checkpoint/recovery or the consensus algorithm.

## Operations and semantics

The transport dispatches the original control handlers:

- `Status`: node, reported leader, applied index and last log index. Current
  nodes also return the local Raft term, role and 16-byte startup incarnation.
  Clients must allow the observation or incarnation to be absent. See
  [control status semantics](REMOTE_GRAPH.md#run).
- `Read`: leader-barrier (linearizable) read; `Get`: local state-machine read,
  deliberately not a linearizable read.
- `Write`: existing raw key/value test-driver write.
- `Initialize`, `AddLearner`, `ChangeMembership`: existing membership paths.
- `D1Capacity`, `D1SetCapacity`: existing D1 capacity query/change semantics,
  preserving structured success and application-error variants.

No JSON is embedded in protobuf fields. Missing operations, wrong versions,
malformed nested values and invalid collection shapes fail before dispatch.
The public Rust `ControlRequest`/`ControlResponse` domain types and CLI commands
remain, but their old network serialization is not accepted.

A timeout, lost reply or shutdown after dispatch is an **unknown outcome** for a
write or membership change. Cancellation does not undo a submitted Raft command.
`Write` has no caller idempotency key; do not automatically replay it. There is no
transparent application retry, leader forwarding or endpoint probing.

## Resource boundary

The migration retains the three-second total RPC budget, four admitted incoming
control operations and sixteen outbound exchanges per process. Protobuf wire
length and pre-decode allocation are bounded; admission includes decoding,
execution, encoding and response delivery rather than ending at handler return.
HTTP/2 multiplexing and flow control do not replace these application budgets.

The historical 64 MiB logical frame allowance (including its former LF byte) and
conservative control-write limit `(64 MiB - 1024) / 4` are preserved. Legacy JSON
size is internal accounting only, not a wire payload; compact protobuf cannot
silently admit a larger logical result. These ceilings are not whole-process RSS
limits. A separate 64 MiB pre-decode allocation budget conservatively accounts
for decoded collections (including 256 bytes per initialized member). Extremely
large collections of tiny members can therefore be rejected before reaching the
old logical frame ceiling; fitting an old frame is not a guarantee of acceptance.
This allocation budget and the logical/wire limits must all pass.
Synchronous storage, already submitted Raft work and allocator overhead
retain their separate limits. No speedup follows merely from using protobuf.

Shutdown closes listeners and tracked connections/handlers before Raft teardown.
Incomplete/slow clients must not keep a stopped node's database alive. Deadline
and cancellation tests cover both incomplete requests and response delivery.

## Trust and compatibility

This is still **unauthenticated plaintext for trusted isolated development
networks**, not production administration. Every reachable client can perform
all listed operations, including membership changes; supplied member addresses
can cause outbound connections. Loopback is not authentication. Preserve the
existing `--allow-insecure-development` guard and protect both peer and control
ports. The migration adds neither TLS nor authorization and does not relax any
OS/network setting.

Legacy newline JSON clients fail explicitly. All node/control clients in an
experiment must use the new binary; do not rely on mixed wire versions. The
in-process deterministic test transport and stored data formats are unchanged.
Remaining single-shard GraphService Probe/Metadata/Write envelopes and legacy
graph/library entrypoints are still tracked in #218. The separate Unix read
gateway is retired (#262). Typed snapshot/query services
do not by themselves migrate those mutation/probe envelopes.

## Verification

Codec tests cover typed command/result round trips, missing/invalid fields,
collection and allocation limits, and logical-budget boundaries. Socket tests
cover slow peers, outbound admission, old-protocol rejection and cleanup/reopen.
The existing multi-process cluster and D1 suites exercise actual control calls
through membership, writes/reads, failover, restart and capacity rejection.
These are correctness/resource checks, not a throughput or multi-host HA claim.

The following regression starts four loopback `graph-node` processes. It uses
the control server's blocking learner operation, then replaces the leader in
the voter set. The client sends each membership command once. After election,
the test compares the returned indexes with the new leader's committed log
and applied membership in RocksDB. The unsupported-version check sends the
same prospective voter set with version 2 before submitting it with version 1.

```sh
cargo test --locked -p replicated-graph --test grpc_shard_operations_process \
  typed_membership::replacing_leader_via_typed_control_preserves_fixed_graph_and_retry -- --exact --nocapture
```

The removed process can still page its original V1 snapshot and refuses a new
snapshot. The successor accepts the original graph mutation again at V1 and
exposes the next vertex at V2. Managed gateway voter filtering has a separate
regression, `fixed_membership::independent_gateway_refreshes_fixed_read_voters`
in `public_service_process`. The four-node run uses one source version.

**Expand a live graph from one voter to two**

```sh
cargo test --locked -p replicated-graph --test grpc_shard_operations_process \
  typed_membership::adding_required_voter_keeps_leader_and_pinned_graph -- --exact --nocapture
```

Two loopback `graph-node` processes use separate RocksDB directories. The
original leader keeps its term, process identity and open V1 snapshot while
an empty node catches up as a learner and becomes a required voter. Replaying
the prepared write keeps graph sequence 1. A new write advances it to 2.
The client reads both vertices through the leader and rereads the original
V1 page. The follower reports local V2 metadata but rejects a fresh snapshot
with `NotLeader`. After shutdown the test checks the new voter's learner,
joint and stable entries, commit and application indexes, roster and rows.
Both votes are necessary after expansion. This test assumes both stay online.

**Cold restart of a retired managed voter**

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  fixed_membership::retired_restart::cold_retired_voter_is_skipped_at_v1 -- --exact --nocapture
```

On one host, shard 7 elects node 1 in a child process. Nodes 2 and 3 run
in the test driver with separate RocksDB directories and loopback Raft gRPC.
After a public HTTP write and fixed V1 read, both survivors apply V1. The
driver stops node 1 and uses the Rust membership helper on the elected
successor to commit voters {2,3}. Node 1 restarts on its original disk and
Raft address with campaigning disabled. Its old roster still includes 1.
Its graph metadata RPC answers and its local V1 bytes match node 2, but the
managed listener cannot pass the leader barrier.

A fresh graph-service uses explicit fixed-read membership. Its public gRPC
open waits for a current voter proof, skips the counted primary ingress
(even a failed forwarding attempt would count) and reads vertex 7:11 via
node 2. With the proof endpoint stopped, a new V1 open fails while the
captured V1 remains readable. This covers selection after removal only.
It does not exercise re-admission, automatic discovery or multiple hosts.

To check explicit readmission on the original disk, run

```sh
cargo test --locked -p replicated-graph --test grpc_shard_operations_process \
  -- --exact typed_membership::voter_return::returning_voter_recovers_an_absent_write_identity --nocapture
```

Three local graph-node processes start as voters. A follower stops at V1.
After removing it, the remaining pair commits V2. The test checks the offline
disk before adding the same ID and address as a learner and restarting it.
Local V2 metadata and a rejected fresh snapshot open show that catch-up alone
does not grant leadership.

A second explicit membership change makes the returning member the sole voter
so it must answer the retry itself. The test checks both membership changes
on disk. The same prepared write appears twice in the Raft log but the graph
stays at V2. One new write advances to V3 while the original leader still
serves the held V1 page. This exercises direct shard clients on one host.
The final singleton has no redundancy. Managed gateway routing and automatic
readmission are outside this test.

To interrupt the v1 change after the joint configuration is committed, run:

```sh
cargo test --locked -p replicated-graph --test grpc_shard_operations_process \
  typed_membership::joint_interruption::typed_joint_survives_outgoing_leader_exit -- --exact --nocapture
```

This three-process loopback test removes the outgoing leader. Test relays
withhold its stable configuration from both survivors. After SIGKILL, its
RocksDB log contains the proposed stable entry, while the committed index and
applied membership still identify the joint entry. The survivors have both
majorities and elect a successor. The test sends a fresh v1 ChangeMembership
to finish the transition and checks the resulting entry on both disks.
Replaying the original graph request keeps V1; creating a second vertex
advances to V2 while the retained V1 view still reads the first vertex only.
The test also opens V1 on the outgoing leader before the cut, then uses the
same client to attempt a fresh open after both surviving nodes apply the
final membership. The old address is down and this open is unavailable.
The verified V1 view on the successor is newly captured there.

### A pinned page while promotion and a graph write overlap (Unix)

```sh
cargo test --locked -p replicated-graph --test grpc_shard_operations_process \
  typed_membership::joint_interruption::joint_overlap::retained_page_while_promotion_and_write_are_pending \
  -- --exact --nocapture
```

Two local graph-node processes expand from voter 1 to voters 1 and 2.
A test relay delays the stable entry after the joint entry commits. A
prepared vertex write then reaches the leader log behind that entry.
Before releasing the relay, the client must read the full original V1
page while both the change and the write are outstanding. The leader
must still report application through the joint entry only.

After release the typed change and the write must both succeed. Check
V2 before and after replay of the same request, the retained V1 page,
and both closed RocksDB logs and state machines. The retained page
does not grant a fresh read or prove that either pending operation
has committed. This case covers one build and a live leader on loopback.

### A single majority on the successor (Unix)

```sh
cargo test --locked -p replicated-graph --test grpc_shard_operations_process \
  typed_membership::joint_interruption::joint_quorum::new_majority_alone_cannot_commit_joint_writes \
  -- --exact --nocapture
```

Four local voters remove their leader. The same relays isolate its stable
proposal. After that process exits, three survivors elect a leader under
the joint configuration. Before explicitly finishing the change, stop a
follower. Two voters now form a majority of the proposed three but lack
the third vote required by the original four. A new V1 snapshot opens
before this loss. Its pages still work during the gap, while a fresh open
fails. The storage adapter reports `Timeout` with the original write ID.
That result leaves the outcome unresolved.

While the write is outstanding, each surviving follower answers a heartbeat
that references the proposed entry and still advertises the preceding
commit index. All live logs advance. The test then stops the witness
to inspect its closed RocksDB stores. The write is present beyond the
commit and application markers and the applied membership is still joint.
Reopening the two followers on their own disks restores both majorities.
V2 must be complete **before** replaying the write. The retry adds a log
entry with the same payload and leaves V2 unchanged. Explicit typed v1
completion installs the three voters. All three disks and the retained
V1 page are checked.

To keep only the **old** majority, run the expansion case separately.

```sh
cargo test --locked -p replicated-graph --test grpc_shard_operations_process \
  typed_membership::joint_interruption::joint_quorum::old_majority_alone_cannot_commit_joint_writes \
  -- --exact --nocapture
```

Three initial voters add three learners through blocking typed v1 calls.
Propose all six as voters. After the same interruption and re-election,
stop two newcomers other than the successor. Two original voters and one
newcomer remain, satisfying 2 of 3 but falling short at 3 of 6. This holds
even when a newcomer wins. Check the exact pending write on both live
follower links, the old V1 page and the fresh-open rejection. Stop one
original follower to inspect its durable joint state. Restart those three
followers on their own disks and check V2 before and after the retry.
Explicit completion installs all six voters. Five live disks must agree.
The outgoing leader stays offline and remains in the final roster.

Both tests isolate the interval before the successor proposes stable
membership. They do not cover a successor already replicating the final
configuration, mixed binaries or separate hosts.

### Mixed-build joint interruption on Unix

Use a separate clean worktree for the pre-#423 voter. Save its binary before
building the test, even when both worktrees share a Cargo target directory.

```sh
(
  set -eu
  scratch=$(mktemp -d)
  git worktree add --detach "$scratch/old" 9c2db27c7edfb7eaf1065bf6851884d3c4ef481d
  cargo build --locked --manifest-path "$scratch/old/Cargo.toml" \
    --target-dir "$scratch/target" -p replicated-graph --bin graph-node
  export VELA_PRE423_GRAPH_NODE="$scratch/pre423"
  cp "$scratch/target/debug/graph-node" "$VELA_PRE423_GRAPH_NODE"
  cargo test --locked --target-dir "$scratch/target" -p replicated-graph \
    --test grpc_shard_operations_process \
    typed_membership::joint_interruption::pre423_voter_survives_joint_leader_exit \
    -- --ignored --exact --nocapture
  sha256sum "$VELA_PRE423_GRAPH_NODE" "$scratch/target/debug/graph-node"
)
```

Voter 3 runs the older typed v1 server. Its control response must lack the
Raft observation and show the joint log index before the outgoing leader
exits. The joint entry can still be unapplied on that follower. Both surviving
nodes are needed for the original three-voter majority and the new two-voter
majority. If voter 3 wins, its current-build peer must report that leader ID
in a higher term. The same explicit continuation and graph checks above run
before inspecting both disks, including the older voter's V2 rows. This is a
loopback test of two source revisions. It does not qualify other protocol
versions, unattended upgrades or recovery across hosts.

## Stop the same peer before and after promotion

```sh
cargo test --locked -p replicated-graph --test grpc_shard_operations_process \
  typed_membership::voter_gap::same_peer_offline_before_and_after_promotion \
  -- --exact --nocapture
```

Two local `graph-node` processes use separate RocksDB directories. Once learner
2 has applied its membership entry, the test stops it. Voter 1 commits V2
while the learner's disk still holds V1. The learner reopens its original
directory and applies the missing entry before promotion.

After both voters install the stable configuration, the test stops 2 again.
The prepared write times out with its request ID. Node 1 has an extra log
entry, still reports V2 locally and rejects a fresh snapshot. Its existing
V2 page remains readable. The stopped voter's log ends at the stable entry,
so the new write lacks the second vote required to commit. Live control
status exposes the log tip and applied index. Only the offline checks read
the persisted commit markers.

On restart, the original write reaches V3 before the client retries it.
Both disks must agree on the original and retry entries, with identical
commands and a single graph version advance. A fresh read still shows V3
and the initial V1 handle still returns its original row. This exercises
one build on loopback with explicit membership changes.
