# Managed service process preview

`graph-service` is a standalone default-loopback host for the
[managed HTTP preview](PUBLIC_HTTP_PREVIEW.md) and typed public managed gRPC,
using the same existing managed cohort execution and recovery identity. It is not a cluster bootstrap tool,
public production gateway, global restore controller or the final
v0.0.1 release. Both adapters share one managed gateway and its original
canonical commands, query sessions and resource budgets.

For a fresh loopback demonstration that creates its own isolated cohort, use the
[managed-service demo](MANAGED_SERVICE_DEMO.md). That fresh-only launcher is not
an activation or restore mode of this service host.

## Prerequisite and command

The coordinator and all configured members must already be live, activated and
bound to the same persisted managed authority/cohort. Each participant must have
its matching managed graph service. The CLI verifies the configured identities
through `Service::remote_local_queries_grpc` startup. It cannot
activate an arbitrary cohort, clear an offline restore marker or force READY.
No query falls back to observed per-shard views.

```sh
cargo run --locked -p replicated-graph --bin graph-service -- \
  --config service.json \
  --http 127.0.0.1:8080 \
  --grpc 127.0.0.1:8081 \
  --allow-insecure-development
```

All configuration endpoints and the gRPC listener must be loopback. HTTP is
loopback-only unless the separate `--allow-insecure-network` flag is supplied
with an explicit `--http ADDRESS:PORT` and `--allow-insecure-development`.
This is plaintext, unauthenticated trusted-network access, not production
exposure; use an authenticated TLS reverse proxy or a controlled private network.
No network/firewall settings or deployment are changed by these options.
`--http` is required; `--grpc` is optional and explicit (omit it for the
HTTP-only preview). The two flags bind separate ports; neither protocol silently
falls back to the other. The port is explicit; port 0 requests an ephemeral port on the selected interface. An optional
`--timeout-ms` (1..60000, default 15000) supplies the maximum request budget;
method limits, caller timeouts and session expiry can shorten it. Unknown or
repeated command flags fail before startup. No credentials or telemetry payloads
are logged.

The service writes one JSON line to stdout after both validated gateway and HTTP
listener bind, and, when requested, the gRPC listener also binds. The line
contains `pid`, `http`, `grpc` (null when omitted), `api`, and scope metadata.
A failed second bind shuts down the first listener and gateway before returning
a startup error. The state
`serving_live_managed_cohort` describes this process, **not** proof that a global
checkpoint was loaded or that future requests cannot fail. It explicitly reports
`restore_supported: false` and `production_ready: false`. The managed state lifecycle opens no compatibility TCP listener. Only the
configured public HTTP and optional gRPC listeners are bound.

Ctrl-C and, on Unix, SIGTERM start bounded drain on both public listeners
before waiting for admitted requests. `--drain-timeout-ms` (1..60000, default
5000) bounds this phase; original request deadlines still apply. New requests
are rejected and remaining work is cancelled at the deadline. The managed
gateway is then shut down. See [drain semantics and client obligations](SERVICE_DRAIN.md);
this is not session transfer or transparent rolling upgrade.
A startup identity mismatch or listener failure exits nonzero without publishing
a service announcement. No automatic restart, retry, graph reinitialization or
cohort replacement is performed.

## Server-owned configuration

The JSON file is at most 64 KiB, with exactly these top-level fields:

- `binding`: the existing `managed_gateway::Binding`, including authority,
  cohort and `PartitionEqualsShardV1` mapping.
- `coordinator`: `{ "endpoint": "127.0.0.1:PORT", "identity": ... }`.
- `members`: ordered entries
  `{ "endpoint": "127.0.0.1:PORT", "identity": ..., "graph_endpoint": "127.0.0.1:PORT" }`.

`identity` is the existing immutable managed RPC `Identity`: group/node,
versioned-read target, role, authority and cohort. `graph_endpoint` is the
corresponding participant's actual graph port; it is never guessed from the
managed port or accepted from a user query. The same identity supplies the graph
route's group/node. Member ordering and membership must match the binding.
Provide these values from the deployment that activated the nodes; do not copy
made-up identity values just to make a service start.

With `--grpc`, the CLI exposes `WriteService`, `QueryService`, `GraphService`,
`FixedSessionService`, `ManagedQueryJobService` and `ReadinessService` from the
[public schema](../crates/replicated-graph/proto/public_managed.proto).
The schema's [`DirectoryService.GetVertex`](PUBLIC_GRPC_SERVICE.md#graph-qualified-d3-point-reads)
requires an embedding host to configure a graph directory. The CLI binds the
ordinary listener, where that method returns `UNIMPLEMENTED`.
Rust clients are available under `managed_gateway::public_proto`. Generated public
clients use Context version 1; the identified library protocol also supports
version 2 with exact binding/call identity. All calls supply a finite timeout. gRPC carries typed protobuf
values and binary tokens, while HTTP `/preview1` retains its documented JSON
preview encoding. They are semantically equivalent adapters, not the same wire
format or a claim that HTTP is protobuf JSON. A session opened over either
protocol can be fetched/closed through the other on this same gateway.

This host exclusively uses typed gRPC for managed coordinator/member control and
graph fragment/session routes. Configure their gRPC listener addresses. The former
`--internal-grpc` switch is removed; legacy managed endpoints fail the startup identity probe, without fallback.
A connected graph channel does not prove typed-service readiness; a wrong graph
endpoint fails its first operation. The startup announcement is not a graph health
check. Library Gateway, coordinator and GraphService legacy wires are retired
in #275/#277/#279. Cross-language, HTTP-surface and readiness gates remain;
see [current RPC audit](RPC_MIGRATION_STATUS.md).

## Serving sealed projection checkpoints

The ordinary `graph-service` binary can serve two preinstalled, immutable RocksDB projection checkpoints on its loopback listeners. Omit `projection_checkpoints` to retain the usual service configuration. Enabling it requires both `--http` and `--grpc`. Successful startup adds `"projection_mode":"sealed_checkpoints"` to the announcement.

The CLI supports only unbound native replay format 2 and has no field for an expected definition digest. `projection_checkpoints` opens both candidates at startup. The optional Linux `projection_publisher` opens the selected copy when a request pins it. To serve a format 3 checkpoint, use the [Rust APIs with an independently configured definition](PROJECTION_CHECKPOINT_REPLAY.md#pinning-a-projection-definition).

Start with two trusted single-partition release JSON objects from the publisher. Each contains `graph`, `generation`, physical `lineage` as the native byte array, `applied` (source incarnation, pair, view and offset), and `partition_version`. Use absolute paths to the native checkpoint directories containing `CURRENT`. For example, this overlays a working cohort configuration with a release vertex and the two local paths:

```sh
jq --slurpfile old release-g3.json --slurpfile new release-g4.json \
   --arg a /srv/vela/g3/ready/accounts/db --arg b /srv/vela/g4/ready/accounts/db \
   '.projection_checkpoints = {record:{partition:7,id:1},
      candidates:[($old[0] + {path:$a}), ($new[0] + {path:$b})]}' \
   service.json > service-with-projections.json
```

Use the normal startup command with `--config service-with-projections.json`. Provision and verify artifact contents before launch, and keep both directories immutable while serving. The operator binds the logical graph and generation to each independently verified build. On one read-only native handle per candidate the server checks the format, exact source roster and sealed baseline, build identity, and native partition version. A replay cursor or mismatch rejects startup before either public listener opens. This mode opens existing files directly. Remote object transport, artifact digest verification and live source replay stay with the provisioning workflow.

The publisher creates the configured vertex and conditionally updates its `release` property through the managed write API. Store the complete serialized release JSON as a managed `Text` value, omitting the local `path` field. Configuring the checkpoint files alone leaves that vertex untouched. Each new `ProjectionService.ObservePoint` request checks its explicit target against that committed property. Protect publication writes using the trusted loopback deployment boundary. An unavailable release, a checkpoint behind its cut, or an unproved historical offset/version pair returns `UNAVAILABLE / QUERY_UNAVAILABLE`. A retired target under a valid release returns `FAILED_PRECONDITION / IDENTITY_MISMATCH`. After a valid publication has been verified, a higher caller minimum returns `Pending`. A fixed graph session keeps its pinned graph version across publication while its owning process lives. Restart opens the checkpoints again and requires fresh cut evidence. The service can verify the current sealed pair; a numerically later checkpoint cannot prove a prior pair.

An in-flight point read that has selected the old release and read its replica can finish with the old target, applied offset, partition version and row, even after another call on the same connection observes the new release. A fresh call requesting the retired target then receives `IDENTITY_MISMATCH`.

### Checking a release while a graph participant lags

Use `/preview1/writes:status` with the original publication ID and mutation
to check the graph decision. A committed ordinal with `visible:false` can
coexist with a readable older fixed graph. Wait for visibility before relying
on the new graph version. With the intended release target and source floor,
use [one published batch response](PUBLIC_GRPC_SERVICE.md#checking-a-published-batch-in-one-response)
to check the selected graph version, target, native partition version, offset
and rows together. A graph receipt alone says nothing about which source rows
are ready. To inspect the release independently, open its exact reported graph
version while retained.

The process regression holds shard 8 at graph V2 while shard 7 advances to
V3. During that gap both published targets reject new batches. After the
original request resumes, G4 at offset 41 returns Pending for a floor of 90
even though G3 served 90 and both checkpoints have native version 2. The
test also restarts the gateway with G3 and a different, valid G4 build
at the same offset and native version. Both status and an exact retry
still return the visible graph receipt. Fixed V3 names the original G4.
That target is absent from the local configuration (IDENTITY_MISMATCH).
Neither local build matches the release (QUERY_UNAVAILABLE). None of the
three batch errors carries a graph version. Restarting with the original
checkpoints restores the G4 rows before another Submit.
An unrelated write then advances the graph to V4. The same G4 checkpoint
still reports offset 41 and native version 2, now selected by graph V4.
These are operator-provisioned checkpoints for one partition. This test
does not establish source batch coverage or a global ingestion status.

```sh
cargo test --locked -p replicated-graph --test public_service_process   publication_guard::visibility::release_status_cannot_lend_a_retired_source_floor   -- --exact --nocapture
```

A second test terminates the gateway **during** the V3/V2 gap. The three
storage processes stay up. Before retrying, the replacement gateway returns
the same committed, non-visible receipt. A new fixed V2 session reads the G3
release record. Opening V3 and observing either projection still fail, with
no published graph version on either batch error. Retrying while shard 8 is
blocked still cannot publish the batch. Once unblocked, the same ID returns
the original transaction at ordinal 3 with visibility confirmed. G4 serves
offset 41 at graph V3, and the new V2 session keeps the G3 record.

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  publication_guard::visibility::gateway_restart_while_release_is_committed_but_not_visible \
  -- --exact --nocapture
```

The cold-cohort case stops the gateway, coordinator and both participants
during that same V3/V2 gap. All four exit before any restart. Each single-voter
node reopens its original Raft and state databases without bootstrapping.
The driver configures the replacement gateway with the new loopback endpoints
and the same two sealed checkpoints. It blocks shard 8 consumption again
before starting the gateway.

Before any resubmission the public status must return the original committed
transaction with visibility still unconfirmed. A fresh V2 session reads G3,
while V3 and both batch targets remain unavailable. A blocked retry preserves
that result. After catch-up an exact duplicate leaves both prefixes at V3.
G4 reports graph V3 only for a covered source floor, and the V2 session opened
after restart still reads G3. This checks process loss on one host. It does
not exercise power failure, automatic endpoint discovery or session migration.

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  publication_guard::visibility::cold_cohort_preserves_the_unpublished_release \
  -- --exact --nocapture
```

## Process acceptance scope

`public_service_process` starts three independent durable managed node processes
(coordinator plus two shards, each a single-replica group), a real `graph-service` process, and a separate HTTP/gRPC
client test process. The test explicitly checks five distinct PIDs. It exercises
cross-shard edge paths, HTTP-to-gRPC original-ID write replay, old fixed-V result
stability, minimum-V visibility, session fetch/close in both protocol directions,
graceful service restart and rejection of old process-local
session identities. A wrong cohort configuration or a failed second listener bind must exit
without announcing any listener.

The node activation helper is a private ignored test entrypoint for fresh test
directories. It is not a production activation or restore API. The test does not
install snapshots or bypass offline restore guards. Restarting only the service
while all data nodes remain live is **not** global recovery, node failover or
multi-host performance evidence. Run the exact submitted commit and record its
result before calling this acceptance passed:

```sh
cargo test --locked -p replicated-graph --bin graph-service
cargo test --locked -p replicated-graph --test public_service_process
```

## Deadline and delivery caveat

The public gRPC adapter uses an independent watchdog to reclaim a response
stalled by HTTP/2 flow control. At its RPC/session deadline it conservatively
closes that physical connection, so other multiplexed RPCs on the same channel
can also fail. This preview does not promise per-stream-isolated cancellation.
A disconnected/timed-out write has an unknown outcome, not an implicit rollback;
recover the same original external ID and exact mutation. A successful gRPC
trailer handoff means the transport consumed the body, not proof the socket
flushed or the client application received it. See
[the gRPC lifecycle and test boundary](PUBLIC_GRPC_SERVICE.md).

## Ingress ownership: two processes are not a session failover pair

A client chooses one public service endpoint before opening a query. Keep the
returned session and every continuation on that same process incarnation. HTTP
and gRPC on that process share state; a second service attached to the same
cohort does **not** share its session registry. Ingress selection is separate from
the service's fixed member/shard routing. There is no built-in load balancer,
owner-forwarder, portable session store or automatic routing discovery.

Do not place round-robin per-request balancing in front of session operations.
Applications must retain the original endpoint (or use externally verified
sticky routing). A wrong owner, stopped owner or restarted owner is not permission
to reopen the query at latest and append its rows to an older result. Wrong-owner
and stale-session requests to a reachable service return HTTP 410
`session_unavailable` / the typed gRPC `SessionUnavailable` detail; an unreachable
owner can instead fail at transport level. Clients must explicitly start a new
query if they choose to abandon the old fixed view.

Write recovery is different: the persisted original external ID plus exact
mutation can be submitted to the existing `writes:status` endpoint on another
service bound to the **same verified cohort**. This is a status lookup, not a
blanket license to retry a timed-out mutation, change its ID or route to an
unrelated cohort. A lost ACK remains unknown until status establishes its outcome.

The ordinary `public_service_process` regression
`two_gateways_preserve_owner_pages_and_original_write_status` starts two real
services with the same three-node cohort. It checks HTTP/gRPC rejection of a real
foreign continuation, whole-row fixed-V pages across another-ingress writes,
page replay, graceful owner removal, stale tokens after restart, and exact
original-ID status responses through the surviving ingress. It does not inject
a lost ACK, demonstrate crash/partition recovery or establish concurrent-write
throughput. The public CLI's existing startup checks still apply; this test is
not continuous readiness or load-balancer health discovery. Overload during removal, load-balancer discovery and
job recovery have separate acceptance criteria in
[#221](https://github.com/ashione/VelaGraph/issues/221).

To check multiple outstanding `QueryService.Fetch` calls on one connection:

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  session_capacity::multiplex::one_channel_preserves_each_fetch_identity_and_owner \
  -- --exact --show-output
```

A and B retain independent V4 results, each with edges [10, 11]. B also
opens V5 with [9, 10, 11]. A one-connection test relay to B holds four
complete HTTP/2 request streams before forwarding the original bytes.
B returns edge 11 for its V4 second page and edge 10 for its V5 second
page. A's session gets `SESSION_UNAVAILABLE`. Combining B's V4 session
with A's cursor gets `IDENTITY_MISMATCH`. Both errors use
`FAILED_PRECONDITION`. The client checks the v2 call identity on each
success and rejection, finishes V5 and replays V4 on the same connection.
A can still return its original page over HTTP.

This checks concurrent outstanding calls on one host. A opens via HTTP.
B opens both versions on a separate direct gRPC channel. Server execution
order, automatic forwarding and session migration are outside this regression.

To reproduce the two-process rolling-removal check on Linux, run this command
twice. Each invocation starts new gateways and backend state.

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  owner_replacement::warm_fixed_client_rejects_old_owner_after_same_address_replacement \
  -- --exact --nocapture --test-threads=1
```

An admitted HTTP body keeps A alive after SIGTERM closes both listeners.
Closing the listeners alone tells us nothing about an existing HTTP/2 stream.
A test relay warms one connection with a V3 traversal and holds the initial
graceful GOAWAY until it sees terminal response headers for the next stream.
The client sends one Submit while the notification is held. The relay forwards
the original bytes in order. The drain guard rejects before decoding a call
identity, so the Rust client reports `Identity`. The fixture then closes both relay sockets.
An explicit probe with the same ID and command returns `Unknown`.
Each call keeps its one-second budget.

Neither error establishes a write outcome. B must report `Absent` after each
probe and again after A exits. B commits a separate edge at V5 while its V4
session retains both original paths. Only an explicit submission to B may
commit the probed command at V6. A separate direct client checks the original
address after replacement, including rejection of A's old session and exact
V3 and V6 traversals. This single-host test controls notification delivery.
It does not identify the response from any earlier uninstrumented failure.

## Live versus fixed-read capture readiness

`GET /preview1/service` reports static process liveness. To actively probe one
bounded fixed-session read capture, use `POST /preview1/readiness` or the typed
`ReadinessService.Check` RPC. Read [the probe contract](FIXED_READ_READINESS.md)
before polling: it uses the default profile, can be expensive, and must not be
mistaken for general load-balancer, write, restore or production readiness.

### Public admission under coordinator quorum loss

The `public_interfaces_fail_closed_without_coordinator_quorum_and_recover`
process test adds three durable coordinator Raft voters **inside one node child
process**. Existing `DropPolicy` isolates all inter-voter links while the child,
managed RPC listener and public service stay alive. This is deterministic
in-process Raft fault injection across a real public HTTP/gRPC process boundary,
not an independent-voter-process network partition or multi-host availability test.

Both public query-open and write-submit protocols must return typed
`OutcomeUnknown`/HTTP 503 during the partition, rather than a successful read or
commit ACK. Recovery explicitly restores links and elects the statically
configured coordinator in the fixture; it does not demonstrate automatic leader
routing. The test reads original-ID status before deliberate exact-ID replay,
checks original committed decisions, one decision per ID, the complete result
oracle through both protocols, and the already-admitted old-V page. No request
budget, production retry policy or write cancellation semantics is changed.

This bounds a supported failure response and recovery scenario; it does not
identify the missing historical cause in #128 or #247 or waive their release
acceptance. The ordinary single-voter quickstart still does not provision a
cross-process multi-voter managed group. The current managed RPC server binds
`NodeHandle` (the in-process consensus network), not `TcpNode`; independent-voter
managed provisioning would need its own implementation and validation before it
can be advertised.
