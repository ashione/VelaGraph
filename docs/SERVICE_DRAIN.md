# Bounded public service drain

The loopback `graph-service` host supports bounded removal of one service
process. This is request draining, not transparent gateway failover or a
mixed-version rolling-upgrade guarantee. The existing fixed cohort and server
configuration still apply. See [service ingress ownership](PUBLIC_SERVICE_CLI.md).

## Lifecycle

On Ctrl-C or Unix SIGTERM, the host starts drain on its HTTP and gRPC adapters
before awaiting either. The adapters stop accepting new connections and reject
new requests, including requests arriving on an existing connection after the
admission fence. Already admitted HTTP requests and gRPC calls may finish and
deliver their responses within the earlier of their original deadline and the
drain deadline. Draining never resets a caller deadline or extends a session
lease.

`--drain-timeout-ms` sets the maximum request-drain interval, from 1 through
60000 milliseconds; the default is 5000. Both listeners use the same removal
phase rather than serial full grace periods. At the deadline, remaining work
and response delivery are cancelled. Process scheduling and final task cleanup
mean this is not a real-time exit SLA. Dropping adapter handles or shutting down
the underlying gateway remains the immediate-stop fallback.

## Client obligations

- Finish active sessions before removing their owner if continued pagination is
  needed. Drain does not wait for a whole cursor lease or job lifecycle, persist
  jobs, transfer sessions, or forward an old token to another gateway.
- A response lost during removal does not prove that a mutation was rolled back.
  Recover its status using the same original request identity, not a new ID or
  automatic arbitrary mutation replay.
- A new gateway may open a new explicit view. It cannot relabel an old owner's
  cursor or silently substitute its current view.
- Remove the endpoint from ingress selection before termination in an external
  deployment. There is no built-in fleet load balancer, shared session store,
  restored-graph activation, or automatic health-based routing in this slice.

No public administration or drain HTTP/RPC endpoint is added. Process signals
and library adapter handles control termination; public APIs remain graph
operations. SIGKILL cannot perform graceful draining.

## Evidence and limits

The independent-process test
`process_drain_finishes_admitted_request_and_bounds_stalled_body` uses the real
`graph-service`, three managed node processes and another independent gateway.
HTTP `Expect: 100-continue` establishes that a request body is already being
read before SIGTERM. The test waits until both listeners reject new connections,
then finishes the body and checks the complete successful read-probe response.
It verifies that the other gateway remains usable. Separate cases leave a body
unfinished to verify bounded termination and a shorter caller timeout remains
shorter than the drain grace period. These are controlled loopback tests, not
multi-host failure, network partition, all-cancellation remote resource
reclamation, or write-ack delivery guarantees. Library adapter tests separately
cover protocol-level request admission and cancellation behavior.

## Two gateways during one rolling removal

Run the Unix process regression from the repository root with loopback
networking enabled.

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  session_capacity::rolling_drain_rejects_new_work_and_fences_same_address_pages \
  -- --exact --nocapture
```

Two real gateways share a coordinator and two data processes. Each gateway
owns a separate V4 session over the same labeled cross-shard paths. A TCP
connection to A is established and left idle. On a second connection, HTTP
100 Continue for a V4 fetch confirms admission before SIGTERM. The client
holds the fetch body until both A listeners refuse new connections and B
has served the checks below.

- The idle socket sends its first HTTP request only after listener closure.
  A valid V4 open must return HTTP 503 `rejected_outcome_uncertain` without
  data. A disconnect, timeout or a failed reconnect cannot satisfy this check.
  This HTTP/1 adapter serves one request per connection.
- B rejects A's cursor, commits edge 9 and serves all three V5 paths in edge
  order 9, 10, 11. B's retained V4 and A's admitted fetch still return edge
  11 on page two. With the same page size, V5 would return edge 10 there.
- After A exits successfully, a new process binds both original addresses
  with the same configuration. It can open its own V4 session and read V5.
  Both B and the replacement reject the old A cursor with HTTP 410 and gRPC
  `FAILED_PRECONDITION / SESSION_UNAVAILABLE`. B's V4 cursor still works.

The fixture chooses the gateways explicitly on one host. Sessions stay
owner-local. This exercise does not cover automatic balancing, session
migration or multi-host deployment.
