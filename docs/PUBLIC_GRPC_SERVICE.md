# Typed public managed gRPC slice

The loopback service exposes `velagraph.public.managed.v1.WriteService`
(Submit, Status, Abort), `QueryService` (Open, Fetch, Close),
`GraphService` (Execute), `FixedSessionService` (Open, Read, Traverse, Page, Close),
`ManagedQueryJobService` (Start, Get, Renew, Fetch, Cancel), and
[`ReadinessService` (Check)](FIXED_READ_READINESS.md#grpc). An embedding host
can also enable [`DirectoryService` (GetVertex)](#graph-qualified-d3-point-reads).
The schema is
[`public_managed.proto`](../crates/replicated-graph/proto/public_managed.proto);
generated Rust clients and messages are exported at
`replicated_graph::managed_gateway::public_proto`. This is an experimental
fixed-topology service, not a production release or the complete #218 migration.

Use [graph-service](PUBLIC_SERVICE_CLI.md) with explicit `--http` and `--grpc`
loopback addresses, or attach `Gateway::bind_grpc` to an already validated live
managed gateway. The returned service provides `local_addr` and `shutdown`.
The startup path cannot activate arbitrary nodes, install a checkpoint, remove an
offline restore guard or override graph readiness. No public Raft, participant,
raw Plan/KV, membership or administration service is registered.

## Graph-qualified D3 point reads

An embedding application can attach `Gateway::bind_grpc_with_graph_directory`
to expose `DirectoryService.GetVertex` on a loopback listener. The ordinary
`bind_grpc` listener returns `UNIMPLEMENTED` for this service.

Supply a nonzero `graph_id`, a present `vertex_id` (zero is valid), and
`timeout_millis` from 1 to 60000. Listener and transport deadlines can shorten
this budget. The response echoes both IDs and returns the selected shard's
snapshot sequence. A successful miss omits the vertex. A hit carries its labels
and typed properties. The sequence is local to that shard and generation.

Set `include_graph_generation = true` to discover the configured nonzero
`graph_generation`, or supply `expected_graph_generation` as a nonzero guard.
A guarded success also returns `graph_generation`, including on a miss.
An explicit zero is invalid; a different generation returns
`FAILED_PRECONDITION / IDENTITY_MISMATCH` before any route fetch. This is a
match against the listener's active configuration, not historical lookup.
If neither option is used, the response omits the generation (generated clients
read zero), preserving the original wire shape. An older strict server rejects
new request fields; callers requiring a generation must not fall back to an
unguarded query if the fields are rejected or the generation is missing.

HTTP and gRPC use the same static graph directory and pinned D3 read. Unknown
graphs return `NOT_FOUND / UNKNOWN_GRAPH`. Missing placements and unavailable
replicas return `UNAVAILABLE / QUERY_UNAVAILABLE`. Expiration of the storage read
or request budget returns `DEADLINE_EXCEEDED / QUERY_DEADLINE` while the transport
can still deliver a reply. The caller must handle these
errors separately from an absent vertex. Responses exceeding the 1 MiB wire
limit return `RESOURCE_EXHAUSTED`. Each listener uses its own response encoding,
so a vertex with heavily escaped text can fit in protobuf and exceed the JSON cap.
See the [D3 directory contract](D3_STATIC_CATALOG.md#selecting-a-graph-and-logical-partition).

## Ordered projection point reads

An embedding host registers one already admitted `ProjectionBinding` via
`Service::bind_grpc_with_reads` and `GrpcReadServices::projection`. The resulting
loopback listener exposes `velagraph.projection.v1.ProjectionService.ObservePoint`.
The same options can also register the D3 directory. A default listener returns
`UNIMPLEMENTED` for projection reads. The host withdraws the listener on demotion.

Supply the complete target (graph ID, logical generation, opaque build lineage,
16-byte source incarnation, pair and view), an inclusive minimum source offset,
lookup time, row ID and timeout in milliseconds (1–60000). Zero is valid for
the pair, minimum offset, lookup time and row ID. The read uses the listener's
admission limit and deadline. A target mismatch returns
`FAILED_PRECONDITION / IDENTITY_MISMATCH`. The client cannot select a checkpoint
path, replica address or replay source.

A successful reply carries the bound target, the local applied offset and
queryable partition version. `pending` means the replica has yet to reach
the minimum. A covered lookup returns `missing` or `present`; a present row
may contain zero visible IDs. The applied offset may exceed the requested
floor. Each retry returns a complete observation from its selected replica.
See the [wire schema](../crates/replicated-graph/proto/projection.proto) and
[checkpoint recovery and acceptance](PROJECTION_CHECKPOINT_REPLAY.md#single-partition-network-acceptance-362).
The generated Rust client is in `replicated_graph::managed_gateway::projection_proto`.

### Batch observations on one projection partition

Use `ProjectionService.ObserveBatch` with the same target, minimum offset,
lookup time and timeout as `ObservePoint`. Supply 1–32 row IDs in caller order.
The selected binding reads the applied source offset, local partition version and
all rows from one RocksDB snapshot. An uncovered floor yields one `pending`
with the observed offset and version. A covered floor yields one entry per
requested ID, including duplicates. A missing row and a present row with zero
visible IDs have distinct outcomes. The limit of 16,384 returned IDs counts
duplicates. An oversized batch fails with `RESOURCE_EXHAUSTED`.

A host may install a fixed binding or enable publication-based selection.
For a published batch the server resolves the coordinator's decided prefix
once, selects the recorded graph/generation and lineage, and keeps the
selected binding (including any local publisher lease) through the read.
A batch already pinned to the outgoing build can finish after publication
switches. A new call must match the selected target. A mismatched local
receipt, unavailable coordinator cut or uncertified release offset/version
fails the whole request. A later replica head is usable only when this
binding previously witnessed the exact release cut; the response reports the
actual observed offset and version. Once the release is certified, an unmet
caller floor yields a single pending response with no rows.
Separate calls may observe different cuts. Each response covers one physical partition.

#### Checking a published batch in one response

Start with the target and inclusive source offset supplied by a trusted
ingestion or publication record for this partition. Send that exact target
and set `minimum_offset` to the batch end. On a trusted published listener,
inspect the successful gRPC response before discarding its metadata.

```rust
use replicated_graph::managed_gateway::published_batch_graph_version;

let reply = client.observe_batch(request.clone()).await?;
let graph_version = published_batch_graph_version(&request, &reply);
let observation = reply.into_inner();
```

`Some(v)` identifies the fixed managed graph snapshot that selected the
release for these rows. Keep it with this response's target, applied offset
and native partition version. The server sends one canonical decimal u64 in
`velagraph-published-graph-version` only for a ready batch whose observed
offset **and** partition version exactly equal the selected release cut.
The version comes from the same captured session that read the release.
An unrelated graph write can advance it while the projection stays unchanged.
An in-flight call can finish with the previous release after a switch.

Other clients should check the same target (graph, generation, lineage, source,
pair and view), a covered floor, a ready row per requested ID, and exactly one
valid version header on that call. A missing or ambiguous version leaves the
association unknown. Older servers, fixed-only bindings, pending batches and
local replay ahead of a witnessed publication do not supply this evidence.
An ordinary ready result can still be used under its existing local contract.
Never substitute a write ordinal or a read from another call.

For example, a batch can read local offset 58 while the selected release
still covers offset 46. If publication reaches 58 before that call returns,
the earlier response still lacks a published graph version. A fresh call
can return identical rows, offset and partition version with a graph version.
Keep that version with the fresh response only.

The caller must establish the batch's membership and mapping independently.
This observation describes one configured release record in one managed cohort.
It does not attest to every source change, retain a graph session for future
reads, or authenticate an untrusted peer. The protobuf bodies are unchanged.

## Shared behavior, distinct wire formats

Both public adapters and the typed library Gateway use the same
`Invocation`, state, canonical mutation identity, original-Plan recovery,
certified fixed-V query executor, admission and retention budgets. There is no
extra TCP proxy hop between a public adapter and the business handler, and no
observed-read fallback. Internal managed/node and graph RPCs now also use typed gRPC after #279.

HTTP remains the isolated [preview JSON contract](PUBLIC_HTTP_PREVIEW.md), not
protobuf JSON. gRPC carries real typed protobuf messages, not opaque JSON bytes.
The same domain write ID/command replays across adapters, and a session can be
fetched or closed through either on its owner gateway for the data-local
`QueryService` contract. The separate `FixedSessionService` is gRPC-only; the
HTTP preview does not expose these fixed-snapshot operations. Converting tokens between
protobuf bytes and HTTP lowercase hex does not change their identity. A final
stable HTTP/protobuf-JSON contract and migration/removal of the preview schema
remain separate work; do not preserve two permanent business implementations.

Managed operations must supply `Context { version: 1, timeout_millis: ... }`, with a finite
positive budget at most 60000 ms. A gRPC timeout header may only shorten the
configured/context/method budget. Omitted or unsupported context is an error.
For generated clients, set request and response message caps explicitly to
64 KiB and 1 MiB respectively, reuse a bounded channel, and do not enable generic
application retry/hedging for mutations. Server caps and checked codecs apply
regardless of client configuration. The provided implementation does not enable
gRPC compression.

The read selector is a required oneof: latest certified, exact V (including
zero), or minimum V. Queries retain one immutable certified V and original
completeness through all pages. This is not linearizable latest or a certificate
that arbitrary trusted low-level writers preserved all adjacency. Every
unsupported Gremlin feature fails explicitly. Historical business time and arbitrary graph transactions are not exposed.
Version-2 identified library requests may explicitly select the existing bounded
Parity2MiBV1 or LocalRead8MiBV1 capture profile; this does not raise any budget.
Limits are unchanged from the existing managed execution path.

The managed mutation forms are typed. Scalar presence
is mandatory: Null, absent properties, integer/real and finite values remain
distinct. Properties/conditions reject duplicate keys, and semantic validation
still uses the existing domain rules. In particular, an empty conditional patch
is invalid rather than an unconditional write. The canonical durable command is
computed from the domain mutation, never from protobuf field order/bytes.
`Mutation.patch_vertices_if` accepts one to four ordered `ConditionalPatch` rows
on distinct vertices in one partition. `Mutation.patch_edges_if` (field 10)
uses `ConditionalEdgeBatch.rows` with the same limits. Each row's entity
identifies a distinct edge by source partition and edge ID. All source and
target endpoints must share one partition. The server checks every row at
one certified version and admits a single property-only transaction.
`Mutation.patch_mixed_if` (field 11) takes a `ConditionalMixedBatch` with
nonempty `vertices` and `edges` lists. Each contains ordered `ConditionalPatch`
rows. At most four rows combined may target one partition. Each edge's
target must also be local. IDs are unique per kind. The two lists produce
one plan and one receipt. Preserve both lists in order for replay.
Earlier wire tags are unchanged. Upgrade gateways before using field 11.
Rust consumers matching the public mutation enum exhaustively must handle
the additional variant when updating the library.

Submit, Status and Abort share the same
batch identity with the [HTTP preview](PUBLIC_HTTP_PREVIEW.md).

## GraphService.Execute

The experimental unary Graph API submits one ordered traversal and returns
`GraphExecuteResponse { version, data, identity }`. A Go caller can build the
chain locally and reuse the transport and traversal for subsequent requests.
Each Execute performs one public RPC. The gateway still contacts the managed
coordinator and graph shards to certify the version and execute the request.
See the [Go client SDK](../sdk/go/README.md) and the [cross-process fixture](../sdk/go/internal/interop/README.md#chainable-graph-api-coverage).

| V1 operation | Contract |
| --- | --- |
| Start | Supply the start partition and 1–32 explicit vertex IDs in the range 0 through 2^63−1. Missing vertices contribute no traverser. Repeated IDs are significant. |
| Hops | Zero to three `out` or `in` steps, each optionally filtered by one label matching `[A-Za-z_][A-Za-z_0-9]{0,63}`. Omitting the label selects all labels. |
| Result | Return vertex elements, or append one terminal `path` or `count`. Each hop in a path records the traversed edge and the next vertex, with qualified identities. Parallel edges, converging walks and repeated starts retain multiplicity. |
| Limits | Element/path results use the executor's default first 100 rows in traversal order. Count sees the entire admitted bag. Resource ceilings or deadlines fail the request. |
| Snapshot | Select latest certified, exact (including zero), or minimum V. All hops use the selected V. The result carries that V and the existing UNVERIFIED adjacency completeness. |
| Lifetime | The response holds the entire bounded result. No client session, cursor, page fetch or Close call is required. |

The server accepts packed and unpacked occurrences of `vertex_ids` in wire
order. The 32-ID limit applies across all occurrences, including duplicates.

V1 uses the default Parity2MiBV1 data-local capture profile. It shares the public
listener's binding rules and trusted-loopback security boundary. The server
clamps execution to five seconds or the shorter call deadline. Requests are
bounded at 64 KiB and replies at 1 MiB. Specify traversal version 1 separately from the RPC Context
version. An older server returns gRPC UNIMPLEMENTED for the method. Unknown
operations, invalid sequences, missing selectors and unsupported traversal
versions fail explicitly. There is no text fallback.

The protobuf message represents a small, closed set of logical Gremlin operations.
TinkerPop 3.x Bytecode also preserves instruction order. VelaGraph uses its own
protobuf schema and has no TinkerPop Bytecode, GraphSON or GraphBinary compatibility.
See the [TinkerPop 3.5.6 Bytecode API](https://tinkerpop.apache.org/javadocs/3.5.6/core/org/apache/tinkerpop/gremlin/process/traversal/Bytecode.html).
The wire format carries neither text nor internal shard fragments.
Scans, edge starts, property projections (including `values`), `repeat`,
`limit`, pagination and writes are outside V1. A caller can spell a fixed
length walk of up to three hops by appending those hops directly.

## Fixed-snapshot sessions: separate from data-local query sessions

[#266](https://github.com/ashione/VelaGraph/issues/266) adds typed access to the
existing fixed-snapshot operations. `FixedSessionService.Open` captures the
bounded complete managed cohort once. Omitted `version` means the latest safe
certified version at admission; `version: 0` means exact zero, not latest.
Subsequent Read, Traverse and Page requests retain that exact V even when later
writes or deletions become visible. No minimum-version wait is added here.

`FixedSession` and the existing data-local `Session` are different protobuf
messages and different server registries. They are not interchangeable. Unlike
`QueryService.Open`, fixed Open does not execute and retain one query: a client
can run multiple bounded queries against its captured snapshot. `Read` preserves
the earlier restricted single-start read subset; `Traverse` uses the existing
fixed traversal executor. Neither accepts arbitrary Gremlin or new grammar.
`Page` materializes one bounded traversal and binds its replayable cursor to the
session, query and page size. A different paged query on that same retained
result is rejected, not silently recomputed. Unpaged traversal does not replace
that result. Close, expiry, a wrong incarnation or restart invalidates the token;
requests never recapture latest automatically.

All methods share the original Invocation/admission/deadline and response
ownership machinery. Fixed snapshot acquisition, retained results and individual
messages keep their existing capacity limits. This is not a data-local scaling
improvement. HTTP parity for this FixedSession service remains future work. Managed jobs now
also expose the five lifecycle actions through the shared [HTTP preview](PUBLIC_HTTP_PREVIEW.md#managed-asynchronous-jobs); typed job RPCs are described below.
The library Gateway now binds this typed service instead of JSON/TCP; #218
remains open for cross-language, compatibility and service-surface evidence;
graph library transport retirement is complete in #279.

### Sharing a source offset across disjoint property updates

A Rust adapter can dedicate one existing vertex to a stream and update it
in the same `PatchVerticesIf` as one to three other vertices. For example,
if the first event updates vertices 2 and 3 and the second only updates 4,
checking vertex 4 alone cannot detect a missed first event. Use the same
marker for both events. Provision it with a nonempty text `dataset` and
nonnegative integer `generation` and `source_offset` properties.

```rust
use replicated_graph::managed_gateway::{Entity, Operation, VertexBatchProgress};

// rows contains the ordered ConditionalVertexPatch values for the data.
let progress = VertexBatchProgress {
    marker: Entity { partition: 7, id: 1 },
    dataset: "orders".into(),
    generation: 3,
    expected_offset: 17,
    next_offset: 41,
};
let write = progress.clone().into_write(external_id, rows)?;
let receipt = client.request(Operation::Submit(write.clone()), budget).await?;
```

For an event that changes edge properties, use
`progress.into_mixed_write(external_id, vertices, edges)?` with the same
`VertexBatchProgress` fields. This builds one `PatchMixedIf` (field 11).
The marker uses one of four slots. Supply one to three edge patches and
optionally vertex patches, with at most three data rows in total. An edge
may share the marker's numeric ID. A data vertex may not. The gateway
checks that each edge's target also belongs to the marker's partition.
Use `into_write` for events without edges.

Both builders prepend the marker and check row count, common partition,
distinct IDs per kind, conditions and increasing offsets. The encoded request
size limit and final patch checks still apply at submission. The gateway checks
all three marker properties and every data condition together.
Preserve the exact write for
`Operation::Status` and replay, including its external ID and row order.
Use one fixed session to read the marker and data at the same graph version.
An old receipt identifies its original decision even after later progress.

To check a stream's position in a retained view, keep the progress descriptor
and use the same session for the marker and your data queries.

```rust
// session is an open fixed Session on this gateway.
let observed = progress.observe_at(&client, &session, budget).await?;
if observed.reached {
    // At observed.graph_version, this dataset and generation have reached
    // at least progress.next_offset. Read the rows using the same session.
}
```

`observe_at` performs one bounded `Traverse` on the supplied session. The
marker ID must fit a nonnegative signed 64-bit Gremlin literal. A lower
position returns its actual `source_offset` with `reached == false`. Open a
new session explicitly to observe later progress. A different dataset or
generation returns `Identity` even when its offset is higher. Missing or
malformed markers return `Protocol`. An expired or closed session remains
unavailable. The traversal retains `Unverified` adjacency completeness.

A source floor can be reached by a later event. Check `Status` on the
original write for its own decision and visibility. To read a view that
includes that decision, require its committed ordinal to be at most the
session version and check the marker in that session.

The adapter must protect this ordinary vertex from unrelated writes, choose
stable unique request IDs and verify source continuity. The offset may jump
and does not encode a graph version. This convention covers one partition
and property changes on existing vertices and edges. It provides no global
ingestion status or independent proof of the source history.

### Guarding a caller-owned generation pointer

A host can model the published route in one managed vertex with four properties:
generation, complete source transaction position, mapping version and certified
data version. In the [synthetic cutover regression](../crates/replicated-graph/src/managed_gateway_cutover_tests.rs),
each generation uses distinct data records in the same cohort. The host reads
the candidate at an exact graph version and compares both rows with its source
transaction oracle. It publishes that verified version using `PatchVertexIf`
conditioned on the entire previously observed route. Active writers advance
the same pointer with the same conditions. If the active cut advances while
a candidate is being verified, the old conditional write fails. The host must
read the route again and validate the candidate against the new frontier.

A reader obtains the published tuple, opens its exact data version and keeps
that fixed session and generation for the request. A later pointer change
is visible to route selections at or beyond the publication ordinal. A latest
safe read retains its usual certified-prefix semantics. This fixture assumes a single source, retained
versions and exclusive use of the pointer protocol by participating readers
and writers. Source snapshot/CDC capture, verifying arbitrary transactions
and switching a live D3 directory remain separate work under #354.

## Errors and ownership

Application errors use gRPC status with a typed `ErrorDetail` reason. Preserve
Committed/Aborted ordinal and visibility separately, and Absent/Pending
observations. Lost response, cancellation or a transport deadline never proves a
write aborted. Recover/inspect the same original external ID and exact command,
including after a channel reconnect. A delayed request can still admit after an
Absent observation. Session identities are process-local, not credentials or
restartable bookmarks; wrong owner/restart/expiry is an error, not a new latest
query.

One shared eight-operation budget spans protobuf decoding, execution, encoding
and response-body ownership; accepted HTTP/2 connections are separately capped.
The gRPC checked codec scans the versioned schema before prost allocation. It
rejects malformed/unknown fields, duplicate singular/oneof fields, excessive
nesting and structural counts, as well as frame limits. Semantic DTO validation
still follows the scan. A successfully generated response also passes the same
structural budget, avoiding a server response its generated client must reject.
The optional generation script reproduces all checked-codec hooks; normal builds
do not run protoc or require a JVM.

For data-local `QueryService`, every future gRPC page envelope is checked
before the first gRPC page is returned. A successful proof is cached on the immutable retained result,
including the first gRPC use of an HTTP/library-created session. Subsequent fetches
still check liveness/expiry and encode their own page, without quadratic
whole-result revalidation. Failed checks are not cached.

## Deadline and slow-reader boundary

The remaining deadline decreases across body decoding, domain execution,
encoding and response ownership. Context and operation caps are published before
execution; session expiry shortens the response deadline. Blocking work keeps
its reservation until it actually stops.

A timer inside `Body::poll_frame` alone is insufficient: HTTP/2 can be waiting on
flow-control capacity without polling the body again. Each admitted RPC therefore
has a bounded owned watchdog independent of body polling. At deadline it
conservatively closes **that physical connection**, releasing stalled streams
and their owned state. Other concurrent RPCs on the same connection can also
fail; this preview does not promise per-stream-isolated deadline cancellation.
Writes affected by that close still have unknown outcomes. Successful normal
completion/drop cancels the watchdog; there is no detached unbounded task list.

A successful gRPC trailer handoff means transport consumption, not proof the
socket flushed or the application received the response. Unknown delivered
session descriptors remain governed by the original finite lease. Before that
handoff, dropped/erroring responses reclaim their newly opened session. Neither
case is a write rollback. Do not use these tests as a network-delivery SLA.

## Evidence required

The targeted suite includes strict type/identity mapping, malformed protobuf
preallocation checks and an actual raw h2 zero-window client. The latter keeps
the connection driver alive without releasing stream capacity, separately
exercises a short RPC budget and short retained lease, and checks shared permits
and undelivered sessions are reclaimed while a prior committed write is still
recoverable. The [process test](PUBLIC_SERVICE_CLI.md#process-acceptance-scope)
adds three independent data/control nodes, a separate dual-protocol service and
client process. Its fixed-session assertions cover a cross-partition edge at
V3 remaining visible after deletion at V4, complete Read/Traverse rows, duplicate
start bag pagination/replay, changed query/cursor/version/incarnation rejection,
closed sessions, an unavailable future V, and restart invalidation. Record
actual exact-commit results; source presence is not a pass.

Global checkpoint restoration, multi-replica failover, multi-host throughput,
authentication, browser-origin protection and stable final HTTP v1 remain out of
scope. Loopback is not an authorization boundary. Those capabilities are not implied by shipping this experimental slice. The
[v0.0.1 source prerelease](https://github.com/ashione/VelaGraph/releases/tag/v0.0.1)
records its released scope. The [release plan](RELEASE_PLAN.md) tracks later gates.

## Managed query jobs

`ManagedQueryJobService` adds typed Start/Get/Renew/Fetch/Cancel on this same
listener. Start uses a nonzero 16-byte operation ID, optional exact V (absence
selects latest at worker read-cut admission), Query, page size and JobPolicy.
Its JobHandle is distinct from synchronous and materialized session tokens.
Get exposes no partial rows; Fetch requires Ready and preserves immutable V,
query and page bindings. Renew is explicit and never refreshes the selected V.

A dropped Start reply does not cancel admitted work: replay the same ID and exact
arguments while retained. Do not generate a new ID after an uncertain reply.
Cancelled metadata retains its shared slot until hard lifetime; restart invalidates
handles. Capturing renewal is Busy, and a delayed renewal cannot revive expired
work. Every full page is preflighted against both logical and typed envelopes
before Ready. No JSON tunnel, extra listener or second execution engine is used.
See [the complete job contract and validation matrix](MANAGED_QUERY_JOBS.md).

## Gateway library migration (#276)

`Gateway::bind*` and `managed_gateway::request` retain their domain operations,
but the announced port now speaks typed gRPC only. Upgrade peers together; no
wire sniffing, JSON fallback or transparent write retry is provided. Public HTTP
remains intentional. `Gateway` binding now requires loopback, matching the public
adapter: a formerly non-loopback legacy address is explicitly rejected rather
than silently expanding public-service exposure.

The library client uses context version 2 with a nonzero call nonce and exact
authority/cohort/mapping binding. The server checks it before domain execution;
typed replies and application errors acknowledge the binding and nonce. This is
placement/correlation validation, not authentication. Old version-1 generated
clients omit identity and retain their existing contract. An older server rejects
version 2 instead of silently accepting a request without its required binding.

Use [`GatewayClient`](GATEWAY_CLIENT_CHANNEL.md) to reuse one bounded channel
across calls/clones pinned to an address and binding. The free `request` helper
remains one-shot. Neither retries failed RPCs or substitutes another endpoint.

One client admission permit covers connection setup, encoding, dispatch and
validation within the original absolute deadline. A timeout or lost response is
Unknown, not Abort: inspect/recover the original external ID and exact command.
The shared executor, fixed V, page/job/session ownership and delivery cleanup
are unchanged. No global snapshot, new transaction or higher throughput claim
follows from this transport migration.

## Fixed-session capture readiness

The additive `ReadinessService.Check` RPC observes a bounded default-profile
certified capture across every configured graph-query route. Its context follows
the existing identity/deadline contract. See [scope, protocol and limits](FIXED_READ_READINESS.md):
this is not `grpc.health.v1`, general write/restore readiness or a promise about a
future query.

### Membership checks for new fixed sessions

The loopback `graph-service` config accepts an optional `fixed_read_membership`
object with required fields `source` and `alternate`, and an optional
`fallback_source`. Each uses the same
`endpoint` and `identity` fields as the managed coordinator endpoint.
The alternate identifies a different node in one configured participant group.
The source must serve the same participant group, target, authority and cohort.

When enabled, gateway startup and each `FixedSessionService.Open` obtain the
applied stable voter configuration from the pinned source with a Raft quorum
read. Before and after each capture attempt, the gateway requires the data
node to be a voter in both this open's proof and the most recent voter set
accepted by the gateway. A concurrent open can disqualify a removed node,
but cannot make a newly promoted node eligible for an earlier open.
Snapshot acquisition still checks the complete cohort and requested version.
Without a fallback source, the configured source must reach the current leader.
For an explicitly versioned open, a configured fallback may supply the same
quorum-backed voter proof if the primary listener refuses the TCP connection
before dispatch. Configure its endpoint and complete participant identity
explicitly, with the same group, authority, cohort and target, and a distinct
node and address. Setting a data alternate alone grants no proof authority.
With this option, each explicit open dials the primary under bounded admission.
At most half the remaining time is available to establish that connection.
The proof and full capture share the original deadline. The fallback is tried
at most once. A reachable follower, timeout, unverifiable quorum, identity
error, joint membership, older index or conflicting equal-index roster fails
closed. Opens without an explicit version still require the primary proof source.
The startup V0 check uses the same proof rules as other fixed versions. There is no redirect following or background discovery.
Removing a voter does not invalidate pages already materialized by an open
session. QueryService, readiness, and write routes retain their static bindings.
Startup still connects the configured graph endpoints used by QueryService and
readiness. Omitting the option preserves static startup and fixed-session routing.
