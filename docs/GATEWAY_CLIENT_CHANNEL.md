# Owned gateway gRPC channel

`managed_gateway::GatewayClient` is the reusable Rust domain client for one
fixed public gateway address and one exact `Binding`. It is a connection-reuse
slice of #221, not a multi-gateway load balancer or session failover mechanism.

```rust,ignore
use replicated_graph::managed_gateway::GatewayClient;

let client = GatewayClient::new(address, binding);
let shared = client.clone();
let reply = shared.request(operation, deadline).await?;
client.close(); // Terminal for every clone; transport cleanup is asynchronous.
```

Construction performs no I/O. The first request lazily establishes a channel;
clones share that channel and a single cold-connection initializer. Keep the
client within the Tokio runtime that drives its transport. There is no global
endpoint cache or background discovery. Call `close()` when the endpoint is no
longer needed, including when a stalled peer retains admission leases. Dropping
a clone alone is not an explicit transport shutdown; an in-flight call may still
own its channel until it completes or is cancelled. Idle channels occupy a server
connection slot, so callers must bound their own set of client objects. Creating a client per operation defeats
reuse. The original free `managed_gateway::request` remains a one-shot helper
using the same implementation, not a second protocol.

## Bounds and identity

Every request still obtains the shared process-wide eight-call admission permit
before connection work, encoding and dispatch. Cold-channel waiting, connect,
HTTP/2 readiness, the RPC and response validation share the caller's original
absolute deadline for waiting on a result. The endpoint buffer and transport concurrency stay bounded
by the existing eight-call limit. A failed/cancelled initial connection does not
poison an open client: a later **explicit call** may try connection setup again. No
failed RPC is replayed by this client. A shared channel may still perform
background transport reconnection after one caller times out, bounded separately
by the transport connection timeout. The caller deadline bounds waiting for the
RPC result; it is not a promise that all channel background work has stopped.
A per-call body guard rejects DATA that Hyper has not yet polled when the call
expires or is cancelled. It cannot retract bytes already buffered by HTTP/2 or
the socket, and an expired call can still have an unknown write outcome.
The outbound body retains the admission lease until it is consumed or dropped,
even if its caller has already timed out. Thus a blocked transport cannot evade
the eight-call budget by accumulating abandoned request bodies. A saturated
channel fails admission rather than accumulating an unbounded backlog. This is
not a process-wide bound on all caller-owned idle channels. If the peer never
releases its stream quota, these leases can remain occupied until the transport
recovers or closes. Caller timeout is not immediate transport-resource cleanup.
The guard cannot retract a frame already returned to Hyper, including a race
where cancellation follows its final deadline check.

The address and binding cannot change after construction. Each operation gets
its own correlation nonce and sends context version 2. Successful replies and
typed errors carrying an identity must match the nonce and exact binding.
When the gateway exhausts its work permits before decoding the request, its
`RESOURCE_EXHAUSTED` detail can omit identity. The client checks the status
envelope, code and reason before returning `Capacity`. A supplied but mismatched
identity still fails validation. Capacity leaves a write's outcome unknown and
does not trigger a retry. Reconnection can create
a fresh socket only to the same address. It is not discovery of a new owner or
an authenticated peer identity check. A process reusing that address cannot make
an old cursor/session/job valid: the existing incarnation-bound token checks
still apply, with no re-open-at-latest fallback.

The public server may close a whole HTTP/2 connection when a response stalls at
its deadline. Sharing a channel therefore shares that failure domain: other
multiplexed calls can fail. The client does not convert that failure into success
or retry. A failed write can have an unknown outcome; follow the
[public write recovery procedure](SERVICE_WRITE_RECOVERY.md) and recover the original
external ID and exact command through the existing Status contract. Dropping a
client or timing out an RPC is not a write rollback.

## Explicit close

`close()` is an idempotent, synchronous terminal cancellation signal shared by
all clones. `is_closed()` exposes that terminal state. It cancels cold setup and
existing transport I/O; it is not graceful draining. New calls return `Unknown`
without connecting, and this client cannot be reopened. Pending calls also
return conservatively as `Unknown`. Resource release follows asynchronous
transport cleanup on the live Tokio runtime, not the return of `close()`. This
includes bodies retaining admission leases behind a peer that never releases
its HTTP/2 stream quota.

Close does not retract already-sent writes, close server-side sessions, or prove
that a write failed to execute. Use a separately, explicitly created client for
Status recovery with the original external ID and exact command; do not replay
a mutation merely because close interrupted its response.

## Acceptance boundary

The connection regression uses the real public gRPC adapter through a counting
TCP relay, so success responses alone cannot masquerade as channel reuse.
Tests cover repeated/clone calls, cold-call admission and deadlines, disconnect
without mutation replay, and the existing response/session identity contract.
The cold-cancellation regression uses a per-client test-only barrier before the
connector returns its socket, so the Channel cannot already own a request body.
TCP accept alone does not establish that phase. A separate body-lifetime assertion
checks that dropping the caller retains the exact admission lease until the
outbound body itself is disposed; cancellation is not immediate transport cleanup.
A single-stream HTTP/2 quota with acknowledged SETTINGS provides a real queued
body barrier: repeated expired Submit calls must not reach full body dispatch
after the quota is released. This controlled-peer test does not claim that a
request already delivered to a real gateway can be cancelled or rolled back.
Additional real-transport regressions close a quota-stalled connection without
peer quota recovery and check that all eight admission permits return, exercise
cold setup cancellation and repeated close across clones, and reject requests
on a client closed before first use. The stalled-close test establishes actual
admission saturation with bounded, distinct explicit calls: `Unknown` can also
mean expiry before enqueue, so a fixed count of timeouts is not proof of saturation. A full decoded Submit body is also observed
by a controlled peer before close: the interrupted caller gets `Unknown`, not
proof of non-execution. That peer does not model durable commit.
Record exact test results for the candidate before claiming this acceptance has
passed. No multi-machine throughput, dynamic routing, automatic retry, HA or
session migration is implied. Internal graph/member channels have their own
identity and resource contracts; this does not replace them.

To exercise saturation and same-address replacement with real Linux processes:

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  owner_replacement::saturated_owner_replacement_fences_cursor_on_same_client -- --exact --nocapture
```

The fixture holds seven shared gateway work permits and verifies a V4 continuation.
Holding the eighth produces `Capacity` on that read. After the old gateway exits,
the same client reconnects and the replacement rejects the old cursor. New
sessions read the exact expected paths at V4 (edges 10, 11) and V5 (9, 10, 11).
These are single-host checks against fixture rows. Public query completeness
remains `Unverified`. For a write interrupted after prepare, see the
[prepared gateway exit test](../scripts/raft-compose/README.md#prepared-write-at-gateway-exit).
