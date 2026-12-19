# D3a static catalog v1

This is a bounded **in-process metadata slice**, not completion of D3. It adds
persisted partition-to-shard and immutable shard-to-Raft-group placement.
Route caching, membership changes, shard migration, rollback, security, and
cross-partition queries remain unsupported. An additive static remote client is
now documented in [REMOTE_ROUTING.md](REMOTE_ROUTING.md); the original in-process
contract below remains unchanged.
The existing single-shard graph adapter remains available; the bounded resolver
below adds fixed-candidate in-process routing.

## Bootstrap and identity

Preconfigure a dedicated metadata D1 shard, group ID, ownership epoch and sorted
replica IDs. Initialize that group and activate D1 before constructing a
`replicated_graph::catalog::Catalog` on its hosting Tokio runtime. Use
`run_blocking` to invoke synchronous catalog operations. No catalog lookup is
needed to bootstrap the metadata group. The host must supply the correct static
voter configuration and independently initialize each data group with its
assigned shard/epoch. Registration records placement; it does not create nodes,
initialize data groups, or prove that the named replicas are currently healthy.

`Placement` contains `shard: u64`, `group: u64`, `epoch: u64`, and sorted unique
`replicas: Vec<u64>` (1–31 entries). Graph partitions retain their `u32` identity.
Multiple partitions may share a shard. A shard has exactly one immutable group,
epoch and replica set; a group has at most one data shard. The metadata shard and
metadata group are reserved and cannot be registered as data placement.

A fresh catalog validates the node's immutable group identity and inclusion in
the configured replica set. Every snapshot checks the actual D1 shard/epoch and
the persisted complete metadata identity against that configuration. Bootstrap
identity disagreement fails closed. Low-level raw D1/Raft handles are trusted
administrative access, not an authorization boundary: bypassing the catalog to
overwrite its bytes is outside the safe API contract.

## Selecting a graph and logical partition

See [graph selection across a gateway replacement](STATIC_GRAPH_INGRESS.md)
for the migration contract and the limits of unqualified managed retries.

The Rust D3 client can configure a fixed `routing::directory::GraphDirectory`
with 1–32 entries. Each entry associates a nonzero, operator-assigned `GraphId`
with its own metadata resolver, independent data groups and a
`VertexPartitionsV1` layout. The directory rejects duplicate graph IDs and any
metadata or data group ID shared across graphs. Replica IDs, logical partition
IDs and vertex IDs may repeat across graphs. The host must keep the same graph
identity and layout when reconstructing this in-memory configuration.

A `GraphGeneration` is a nonzero, host-assigned identity for one dataset of a
graph. The original `GraphDirectory::new` assigns generation 1 to every entry.
For a static cutover, the host constructs a new directory with
`GraphDirectory::with_generations`. Keep the same GraphId for a shadow rebuild,
assign it a fresh generation and supply the rebuilt resolver. Preserve the
generation, layout and resolver for each untouched graph. A normal restart of
the same dataset must reuse its configured generation. Never reassign a retired
generation to a different dataset, including on rollback. Replica elections,
shard epoch changes and ordinary writes do not advance the graph generation.

The replacement directory routes fresh lookups to the configured dataset.
Pinned views retain their original snapshot and deadline. In Rust,
`observe_vertex(graph, expected_generation, vertex, timeout)` returns the selected
generation and shard sequence with the point result, including a miss. An
explicit nonmatching generation fails before consulting metadata or any replica;
it does not select another route. The public [HTTP](PUBLIC_HTTP_PREVIEW.md#graph-qualified-d3-point-reads)
and [gRPC](PUBLIC_GRPC_SERVICE.md#graph-qualified-d3-point-reads) adapters expose opt-in
discovery or an explicit match condition. A shard's sequence must not be compared
across generations: independently built datasets can return the same sequence
for the same vertex with different data. A vertex-create
preparation from a different generation is rejected even if both configurations
name the same physical groups. The host owns durable configuration, verification
of the shadow dataset and the handoff between directories. It must drain old
writers before exposing a replacement. A still-running old directory continues
to serve its original configuration.

For a graph populated under v1 with a fixed count of 1–1024 logical partitions,
`read_view_for_vertex(graph, vertex, timeout)` selects partition
`1 + (vertex % count)` using unsigned 64-bit arithmetic. It invokes the normal
D3 resolver for a fresh quorum-verified placement and opens the pinned data
view under the caller's deadline. An unknown graph or unregistered target
partition is an error. Colocated partitions retain independent graph key
prefixes. Graph operations on the returned D3 view select its logical partition.
A vertex point lookup validates the retained view's shard and epoch once at the
data adapter before reading the value. On a remote data replica this costs one
metadata RPC for either a hit or a miss. Opening the view still performs the
catalog and data quorum reads described below.
A raw D1 range scan addresses its shard.
A scan cursor resumes on its original view or a clone. Another graph's view
rejects it. A view's sequence identifies one shard snapshot.

Existing callers can keep supplying their explicit partition IDs. Opting an
existing dataset into this directory requires verifying offline that every
vertex already uses the selected layout, or importing it into a matching
layout. Changing the partition count would remap vertex IDs, so the count stays
fixed for the lifetime of the dataset. The opt-in loopback HTTP listener uses
this directory for [graph-qualified D3 point reads](PUBLIC_HTTP_PREVIEW.md#graph-qualified-d3-point-reads).
The [opt-in gRPC listener](PUBLIC_GRPC_SERVICE.md#graph-qualified-d3-point-reads) shares the same lookup.
The in-process directory also supports vertex creation. Call
`prepare_create_vertex(graph, vertex, request_id, timeout)` and retain its
opaque result. Call `commit_create_vertex(graph, &prepared, timeout)` for the
first submission and each exact retry. The directory checks the graph ID,
generation and layout, then the resolver rechecks the original metadata identity and placement.
Each graph owns independent D1 dedup state, so two graphs can create the same
vertex with the same request ID and different payloads. Within a data shard,
reuse of an ID with different request bytes is an idempotency conflict.
Each preparation or commit uses its own bounded deadline. To recover an
uncertain outcome, retry the original preparation while D1 retains the request.

HTTP and gRPC expose point reads only through this directory. Durable directory
generations, a persistent retry journal and placement migration require separate
work. The fixed-cohort D2 backup transport supports
[graph-qualified offline restore](OBJECT_STORE_CHECKPOINT_API.md#selecting-a-graph-and-dataset-generation)
when the host supplies the same graph and generation assignment at publication
and selects the intended target at restore.

## Linearizable reads and registration

`snapshot` and `lookup` perform a fresh metadata leader quorum barrier using the
concrete adapter, followed by its atomic bounded D1 snapshot. The original
constructor uses `ReplicatedStorageNode`; `new_remote` uses identified
`RemoteStorageNode` and the remote server's quorum barrier.
They never accept an arbitrary `StorageNode` implementation claiming to be
linearizable. Follower, missing quorum, stopped node, incompatible execution
context and expired deadline remain typed failures. An absent partition is
returned only after a successful quorum read; no cached/empty fallback occurs.
A retained `CatalogSnapshot` is explicitly historical, and its local `placement`
lookups do not imply another quorum read.

All clones of a D3 resolver share the last CAT1 snapshot accepted from their
configured metadata group. Opening a routed view, starting a scan or experimental
read session, and rechecking a prepared v1 commit each read the catalog through
its quorum barrier. Reads and preparations on an already pinned view keep that
view's original placement. A late lower sequence yields
`StaleSnapshot`; different contents at the same sequence yield
`SnapshotConflict`. A higher sequence must preserve all previously accepted
partition and shard bindings. Rejection keeps the accepted snapshot intact and
returns an error to the caller. The public gRPC point read reports these
rejections as query unavailability. An already opened view retains its original
data and metadata sequence.

The [point-read regression](../crates/replicated-graph/src/managed_gateway_directory_conflict_tests.rs)
checks the entire directory even when the requested partition's route stays
unchanged. A test relay selects between two isolated CAT1 histories between
calls. An equal-sequence conflict and a higher sequence that omits a previously
accepted binding both fail before data dispatch. A resolver that has seen only
the second history can read the row. Returning to the original history restores
access for the first resolver. This models inconsistent inputs without changing
membership or moving data.

The version is the metadata shard's D1 sequence for one fixed authority. The
host continues to configure GraphID, dataset generation, members and endpoints.
Constructing a new resolver starts a separate in-memory history.

### Minimum catalog sequence on restart

A host that knows a trusted minimum D1 sequence for a **specific metadata
authority** can set it when constructing a resolver. Both
`RouteResolver::new` and `RouteResolver::new_remote` keep the zero default.
For example, before installing the resolver in a static graph directory:

```rust,ignore
let route = RouteResolver::new_remote_with_minimum_catalog_sequence(
    metadata, &metadata_replicas, &data_replicas, minimum_sequence,
)?;
```

Use `new_with_minimum_catalog_sequence` for local node handles. The bound is
inclusive and shared by all clones. Construction does not wait for catch-up.
Each operation needing a fresh route still obtains a quorum snapshot and
checks identity and CAT1 structure. Until the first snapshot at or above
the bound, a lower sequence returns `RouteError::Storage` with
`StorageNodeError::Unavailable` before placement lookup or data dispatch.
The public gRPC directory point read returns `UNAVAILABLE / QUERY_UNAVAILABLE`,
even for a vertex that would otherwise be a hit. The next request can
succeed on the same listener. Once a snapshot is accepted the full
successor checks above apply, including to late responses. Pinned views keep
their original snapshot and deadline.

Supply the bound again on every restart. Keep it with the trusted catalog
identity and dataset configuration, independently of the storage being
restored. An excessive bound can prevent service. A number alone cannot
detect a conflicting record at the same sequence across restarts or prove
that prior bindings survived. There is no automatic persistence of the
highest observed sequence. Never substitute a graph version, data shard
sequence, source offset, ownership epoch or Raft index. This option grants
no authority to move a partition or fence its writer.

The local regression restarts the gateway process while the same two
single-voter groups remain online. A fresh registration ID advances only
the metadata sequence. Test-only counters check dispatch at the data server.

```sh
cargo test --locked -p replicated-graph --lib \
  managed_gateway::tests::local_tests::http_directory::floor::restart_requires_catalog_floor_before_data_access \
  -- --exact --nocapture
```

### Registering a partition

`prepare_registration(request_id, partition, placement)` is read-only. It reads
one snapshot, validates immutable bindings and capacity, and returns a private
immutable `PreparedRegistration`: the exact catalog bytes, D1 identity, metadata
configuration, epoch and sequence condition. `commit_registration` submits one
D1 conditional batch without a new read or automatic retry. D1 serializes CAS,
data, sequence and dedup. Two preparations against the same sequence cannot
both change the catalog. A definitive sequence `Conflict` writes nothing and
permits re-preparation. The high-level registration call never silently retries
or overwrites a competing route.

A timeout or unavailable response can have an unknown write outcome. Retain the
prepared value and submit it unchanged to the current metadata leader. The
complete configuration must match. An exact committed retry returns D1's
original sequence and `Duplicate`, even after unrelated catalog writes,
snapshot transfer or reopen. Re-preparing the same request ID is **not** exact
retry: changed bytes or condition produce `IdempotencyConflict`. A new request
ID for an identical existing binding is permitted, consumes a D1 sequence and
retained dedup entry, and changes no logical mapping. Prepared values are not a
durable client journal; client-process recovery needs additional work.

`move_partition` always returns `Unsupported`. Changing an existing epoch,
replica set, group or partition's shard through registration returns
`BindingConflict`. A catalog epoch is **not** a cross-group fence: updating
metadata cannot revoke writes accepted by an independent old owner. Movement
requires a future stop/fence/transfer protocol; none is simulated here.

## Persistent deterministic format

The dedicated metadata D1 key is ASCII `catalog/v1/state`. It is separate from
`graph/v1` and does not change graph records or the Raft D1 envelope. Its value:

1. Four bytes `CAT1` (hex `43415431`).
2. Metadata placement: shard, group, epoch (each big-endian `u64`), replica count
   (`u8`), then that many strictly ascending big-endian `u64` replica IDs.
3. Shard count (`u32` big-endian), then placements in strictly ascending shard
   order, in the same placement encoding.
4. Partition count (`u32` big-endian), then strictly ascending pairs of partition
   (`u32` big-endian) and referenced shard (`u64` big-endian).

No padding, native-endian fields, JSON envelopes or trailing bytes. All shards
must be referenced; duplicate groups/shards/partitions/replicas, missing shard
references, reserved metadata identities, malformed counts, truncation and
unknown versions fail closed. Logical catalog revision is the containing D1
sequence, not a duplicated payload field. Absence is allowed only at D1
sequence zero; a missing record in nonempty history is corruption, not reset.

Golden vector (metadata shard=9/group=8/epoch=1/replica=1, data
shard=7/group=6/epoch=2/replica=2, partition=4):

```text
434154310000000000000009000000000000000800000000000000010100000000000000010000000100000000000000070000000000000006000000000000000201000000000000000200000001000000040000000000000007
```

Incompatible future changes need a new version and explicit migration. No
migration is needed from earlier releases, which had no catalog format. Do not
reinterpret a data group's history as metadata or downgrade a populated catalog
through an older client. Raft's existing snapshot format transports the opaque
catalog row and full D1 dedup unchanged.

## Group-scoped test transport and durable reopen

`Cluster::new().in_group(group_id)` and `Registry::in_group(group_id)` select
namespaces sharing the same in-process transport storage. Routing keys are
`(group_id, node_id)`; the same numeric replica ID in two groups is independent.
Directed fault policies are also group scoped. Group zero preserves the legacy
namespace. Duplicate live registrations are rejected rather than replaced;
shutdown uses its original registration identity, so a stale handle cannot
remove a replacement or a node in another group.

Durable nodes bind group and node identity in `raft-group.json` v1. Golden bytes:
`{"version":1,"group_id":7,"node_id":1}`. Mismatched, malformed or unsupported
identity fails reopen. Nonempty legacy directories without this identity can
only be adopted as group zero. The new marker is not a change to graph, D1
snapshot or Raft log format, and is not a cross-process directory lease.
Existing TCP transport is unchanged and has no multi-group routing support.

Source compatibility: `Registry::insert` now returns a fallible result and
cannot replace an existing entry. `NodeHandle` contains private registration
metadata and is constructed through `Node`/`Cluster`, not struct literals.

## Budgets and verification scope

The catalog has at most 1,024 partitions and 1,024 shards, with 31 replicas per
placement and a 320 KiB encoded record cap. Count and byte bounds are checked
before decode loops/allocation. All serialization and validation loops are
bounded by these limits. Every operation uses one D1 read or one conditional
write with the adapter deadline and shared 32-operation admission bound.
Preparation CPU work is bounded by catalog limits, but the deadline covers the
D1 call, not an arbitrary blocking closure. The catalog alone has no retry/discovery loop; the optional bounded resolver
below supplies a separate shared deadline and admission scope.

D1 retains at most 4,096 successful requests and 64 MiB accounted dedup bytes,
with no eviction. Whole-record updates amplify retained bytes, so the catalog
can hit D1's byte budget before its logical count limit. New writes then fail
closed; retained exact retries still work. Reads currently copy D1's bounded
map (64 MiB raw/1,000,000 rows), not a production incremental catalog index.
The catalog cap is not a process RSS bound and retained snapshots are
caller-owned. This intentionally prioritizes a small verifiable safety slice
rather than throughput or production capacity.

Unit tests cover golden bytes, canonical order, malformed records, binding
immutability and budgets. Durable three-voter integration tests cover CAS
races, exact retries, metadata leader failover, fresh-learner snapshot installation
(including decoded dedup state), purge/reopen and unavailable quorums. Additional
adversarial tests cover competing bootstrap identities, metadata epoch fencing,
and deletion of the catalog row without silently resetting its history. Separate group-isolation tests cover overlapping node IDs and durable
identity rejection. Fault injection is in-process; graceful reopen is not
power-loss evidence, and these tests do not establish production network safety.

## Bounded in-process route resolver

`replicated_graph::routing::RouteResolver` is an additive, static client. It
accepts the complete fixed metadata replica set and a bounded registry of
concrete data `NodeHandle`s on their hosting runtime. Registry keys include both
`(group_id, node_id)`; at most 31,744 data handles are accepted, with duplicate
keys and metadata-group data handles rejected. All replicas named by a selected
placement must be registered. The registry never changes from a leader hint,
and no hint supplies a remote address. Bootstrap and correct membership remain
the host's responsibility, not something the resolver proves.

Every `read_view(partition, timeout)` and `commit_prepared(prepared, timeout)`
performs a **fresh linearizable metadata snapshot**, even for repeated routes
or unknown partitions. No stale catalog or last-known-route fallback exists.
The catalog still has only immutable placement: no route cache, lease, watch,
reconfiguration, migration or cross-group fencing is added.

Candidate selection is deterministic: start at the lowest configured ID and
visit each fixed candidate at most once. A `NotLeader` hint can prioritize only
an unvisited member of that placement. Self, repeated, cyclic, unknown and
foreign-group hints cannot expand the set. Metadata reads, data view acquisition
and read-only pre-write leader probes may advance on `Unavailable`. A timeout
ends the operation. Before a write, a leader quorum probe does not read graph
records, change the validation sequence or prepare a new mutation. Once a write
is dispatched, only definite `NotLeader` can advance to another candidate;
`Timeout`, `Unavailable`, `Conflict`, `Fenced`, idempotency and capacity errors
are terminal. There is no internal retry of an ambiguous write outcome.

One absolute monotonic deadline covers metadata reads, all candidates, the data
barrier/probe and write dispatch. A positive timeout of at most 60 seconds is
required. Runtime queueing consumes that same budget; a queued task first polled
after expiry does not start the operation. Waits and successful return paths
check the deadline. Bounded synchronous decode, cloning, parser/query work and
destructors are cooperative, not preemptible: a call can return its timeout
later than the deadline, but cannot return a late successful routed result.
The ordinary adapter's per-operation duration API remains available separately.

Resolver clones share a 32-operation admission pool across **all groups and
replicas**, and a second shared cap of 32 in-flight adapter dispatches. A read
session retains its operation slot until every clone is dropped, including after
its deadline expires. An expired session must be dropped, not retained as a way
to reclaim its slot. Cancelled/timed-out dispatch tasks retain their dispatch
permit until they actually exit. Repeated adapter selection cannot create new
pools. Independently constructed resolvers have independent pools; these limits
are not a process-wide quota or RSS bound. Reuse one resolver's clones for a
single client budget.

### Pinned read sessions and exact graph retries

`RoutedReadView` exposes the catalog snapshot's `metadata_sequence`, data
sequence/epoch and immutable placement. Its point reads, `scan_page`, Gremlin and
all six graph `prepare_*` methods reuse exactly the original concrete adapter and
D1 view. They do not rediscover a leader, refresh metadata or obtain another data
snapshot. A changed sequence is visible only to a new session. Session clones
keep the same deadline; they do not renew it. Paged cursors remain bound to the
original view/range. Context and locally observed epoch checks still apply on
the original adapter, including after leadership changes. This retains the
existing limitation that an isolated old replica may not yet know a newer epoch;
metadata epochs are not instantaneous revocation of historical reads.

Preparation returns an opaque `RoutedPreparedMutation` carrying the full metadata
configuration, immutable data placement and original `PreparedGraphMutation`.
The latter retains exact bytes, request ID, epoch and expected sequence. It does
not hold the read session's admission slot or deadline. Drop the session when
finished, retain the preparation, and explicitly call `commit_prepared` with a
new bounded operation budget. Fresh metadata must match both metadata identity
and the original data placement. A matching newer catalog revision due to an
unrelated registration does not invalidate the exact retry. The authoritative
replicated D1 write still validates epoch and condition atomically.

After a timeout or lost response, retry **that same value**. Successful duplicate
retry keeps the original sequence and writes nothing again. Never call a fresh
`prepare_*` to recover an unknown outcome. A definitive `Conflict` requires an
explicit fresh session and preparation; the resolver never does it automatically.
These values are in-memory, not a durable retry journal. Resolver sessions cannot
commit arbitrary CRUD directly or expose a dynamically rerouting StorageNode.
No graph, catalog, D1 or Raft wire/storage encoding changes are introduced.

Verification adds bounded-selector/admission/deadline unit tests and real
three-voter metadata plus two data groups with overlapping numeric replica and
vertex IDs. Cases cover metadata quorum loss, unknown partitions, stopped first
candidates, leadership changes, retained pages/queries, all prepared CRUD, stale
epoch/conflict and an apply-lock timeout followed by an exact duplicate retry.
Independent adversarial cases also cover admission until the last session clone
is dropped, expired sessions retaining their slots, and metadata/data waits
sharing one deadline. These are in-process fault tests, not production network
or migration evidence.
