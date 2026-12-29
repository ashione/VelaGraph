# Fixed-session read readiness probe

Status: additive experimental service capability, tracked under #221. This is
not completion of gateway routing/load balancing, restore or high availability.

## What the observation proves

The HTTP and typed gRPC probes share the same gateway state and query-independent
fixed-session acquisition used by local fixed-version queries. A successful
response means that this attempt admitted one managed cohort cut, opened fixed
captures on **every configured graph-query route**, and checked their complete
retained proofs, version, profile and deployment identities. It returns that
observed certified version. It does not execute Gremlin or retain a public cursor.

Checking only the control RPC listener or obtaining an admission proof would not
be sufficient: the graph-query listener is separate and might be unavailable.
`GET /preview1/service` remains a cheap static process-liveness report, not this
probe. Neither that report nor this probe changes the global recovery state.

## HTTP

```sh
curl -X POST http://127.0.0.1:8080/preview1/readiness \
  -H 'Content-Type: application/json' -d '{}'
```

The body must be the empty JSON object. Unknown fields, including a query, are
rejected. The existing `x-velagraph-timeout-ms` request budget applies.
A successful response has this shape:

```json
{"state":"fixed_session_read_captured","version":1,"profile":"parity2_mib_v1","restore_supported":false,"production_ready":false}
```

Failures use the existing HTTP error envelope and a non-success status; an
unavailable route, an identity/proof mismatch, a timeout or an exhausted capacity
budget must not be reported as a successful capture.

## gRPC

`velagraph.public.managed.v1.ReadinessService/Check` accepts
`ReadinessRequest { context }` and returns `ReadinessResponse { version, identity }`.
The existing Context version 1/2 identity and deadline rules apply. The default
profile is the same `Parity2MiBV1` as the HTTP probe. This additive RPC is not the
standard `grpc.health.v1` inexpensive serving-status API, and old servers do not
implement it. Regenerate clients from the checked-in public schema to call it.

## Cost, limits and lifecycle

This is a deliberately **expensive fixed-session capture observation**, not a
cheap generic liveness or fleet-wide load-balancer health check. It uses the
existing default profile and aggregate capture budgets, including the 10,000-row
limit. A larger graph can fail this probe even when another API/profile can serve
it. In particular, it must not be used to claim that the 200,000-person CoreHR
fixture is universally queryable, or that the whole graph service is unavailable
solely because this profile was exhausted.

Only one probe runs per gateway at a time. It shares connection, memory and
execution admission with real work; saturation produces an error rather than an
unbounded queue. Operators must choose a low probe frequency and back off on
failures, not have every client repeatedly capture the entire cohort.

Acquisition respects the original request deadline. Known acquired node sessions
receive bounded best-effort close attempts after success/failure, including
cancellation cleanup. Failed close RPCs also rely on node TTL. Teardown has
its own bounded cleanup budget and holds admission while it runs; it does not
extend the caller's acquisition deadline. An Open reply lost before a trustworthy
descriptor reaches the gateway cannot be explicitly closed and expires by its
node TTL. Runtime/process exit can likewise leave TTL cleanup as the backstop.
The probe therefore does not promise zero retained resources after a network or
process failure.

A successful observation is not a lease or guarantee about a later query. Writes,
route failure, resource pressure or process exit can occur immediately afterward.
It is not a write-readiness probe, authorization system, restore controller,
production-readiness certificate, automatic load balancing or failover.

## Evidence

`public_service_process::fixed_readiness_observes_graph_listener_failure` uses
three real managed-node processes and a separate service process. It checks HTTP
and gRPC at V0 and after a committed write, rejects unknown fields and non-object HTTP bodies,
then stops only one node's graph listeners while keeping its managed control/Raft
process alive. The committed write status remains accessible but both probes
must fail. This is local multi-process evidence, not multi-host deployment or
partition-tolerance certification. Cancellation and cleanup checks are separate
lower-level tests; CI results must be recorded for the exact tested revision.

## Managed participant routing observations

A trusted router can poll a configured participant with
`managed_rpc::Client::observe_read_visibility` and call `read_eligibility`
for the requested graph version at selection time. The existing Visibility RPC
binds the endpoint to its group, node, shard, epoch, mode, authority and complete
cohort. It reads the participant's applied decision prefix without fetching
graph rows. A leader reports its term and startup incarnation only when it
observes the same leadership generation before the quorum barrier and after
reading the prefix.

A sample expires one second after the caller starts the poll, including queue
and transport time. A candidate must match the configured address and identity,
any supplied leadership generation, and have applied at least the requested
version. Missing, expired and older-peer observations yield `Unknown`.
Unactivated participants and participants with visibility disabled or behind
the requested version cannot be selected. Discard a sample on poll failure.
The caller controls polling and backoff. Each `observe_read_visibility`
call makes at most one request.

### Example caller backoff for one participant

Each `Client::observe_participant` poll sends at most one local probe
and at most one additional `Visibility` request. Validation or admission
can fail before dispatch. For repeated samples, keep one poll in flight
per configured endpoint, identity, known generation and target version.
This example polls on demand, with no service timer.
Measure the delay from completion. After a candidate, wait one second.
For a non-candidate sample or an `Unavailable` error, wait 1, 2, 4, then
8 seconds. Stay at 8 seconds for further failures.
A fresh qualifying sample resets the delay to one second. All other
errors stop this example schedule. Recheck the original sample lifetime
at selection time. A skipped poll supplies no new evidence. Never extend
the lifetime of an old sample to cover the waiting period.

The regression advances only this example caller's schedule. It keeps RPC
deadlines and sample expiry on real time. A dedicated proxy counts the
actual requests, including those whose replies it holds. The initial V4
observation and seven scheduled polls send eight local probes and seven
`Visibility` calls. The caller skips 24 early attempts without sending
a request. Even after a fresh V5 sample qualifies, a new gateway open
still requires shard 8's snapshot.
This policy does not limit other clients or affect the separate
minimum-version query loop.

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  restore_admission::expiry::backoff::operator_polling_backs_off_without_capturing_rows \
  -- --exact --nocapture
```

### Exercise expiry and missing capture separately

Run the single-host regression with one gateway and three independent
RocksDB processes (coordinator and two single-voter participants).

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  restore_admission::expiry::fresh_or_expired_advice_never_replaces_required_capture \
  -- --exact --nocapture
```

A test proxy holds a genuine shard 8 Visibility reply through the poll
deadline. The caller has no new sample and the previous participant
observation has expired. Both classify as `Unknown`. A successful refresh
on the same term and incarnation qualifies for V5 but cannot certify rows.

The public gateway never receives the operator's sample. Withhold shard 8's
request-time Visibility response and the HTTP query fails without rows.
Then arm a gate only for the managed snapshot reply. HTTP uses
the separate data-local graph route and still returns both exact paths.
After refresh the gRPC fixed open obtains a snapshot from shard 7 but must fail
when the proxy withholds shard 8's nonempty V5 snapshot. Delivering both
replies restores complete V5 results on the same gateway. The original
session retains its local and cross-shard paths throughout the test.
This regression changes neither polling nor routing.

### A write between the two participant replies

Run this opt-in process test on one host. A cross-shard write must fit
inside the existing one-second observation budget. An expired or incomplete
poll fails this test.

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  restore_admission::expiry::a_later_barrier_cannot_upgrade_the_local_sample \
  -- --ignored --exact --nocapture
```

A dedicated observer proxy holds shard 8's local V4 reply while a public
HTTP write commits the cross-shard edge at V5. The same poll then receives
a real V5 Visibility reply from the same leader term and incarnation.
The local sample still limits eligibility to V4. Before the next poll,
an independent HTTP query already returns both V5 paths. A fresh poll
then qualifies for V5.

The gateway gets no operator sample. Withholding the shard 8 snapshot
still fails a new gRPC V5 open. Once captures are available, HTTP and
gRPC return both V5 paths in order. The original V4 session still returns
only the local path. This uses a coordinator and two single-voter data
groups on loopback and makes no change to routing or polling.

### Same-address participant restart while replay is behind

On Linux, run the single-host process regression with

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  restore_admission::restart::fresh_advice_is_scoped_to_the_original_process \
  -- --exact --nocapture
```

The gateway holds a complete V3 session. A test proxy blocks shard 8's
retained advances while V4 and V5 commit. The test kills that participant,
opens its original RocksDB directory at the same control and graph addresses,
and obtains a new leader observation. Each group has one voter.

Only the operator's classification clock is frozen after the first poll.
The old V3 sample remains a candidate when the caller supplies the old
generation or leaves the expected generation unspecified. Supplying the
replacement's term and incarnation disqualifies it. The gateway receives
no operator sample and uses its own live checks.

Before allowing replay, the proxy checks the new leader's term, incarnation
and prefix on the gateway's first Visibility response from shard 8, then
discards it. A new gRPC fixed V3 open returns UNAVAILABLE / OUTCOME_UNKNOWN
without a session. The original session still returns the path through edge
11 to vertex 8:3. Delivering a fresh reply for the same open allows a new
session to capture shard 8 at V3 and return the same path. The gateway and
the participant's applied version stay unchanged across this comparison.

New HTTP and gRPC V5 opens still fail even though shard 7 already has a
local path. Releasing replay and resubmitting the original V5 command with
its original ID makes both paths and shard 8's new vertex readable. The
gateway retains its original V3 session throughout. The test leaves real
RPC deadlines, polling policy and route ownership unchanged.

## Explicit-version session failover

`Gateway::bind_remote_with_read_alternate` accepts one additional approved
managed endpoint for one data member. Startup validates the primary routes.
Once the gateway is running, a new materialized `OpenSession(Some(V))` tries
the configured primary first. An unavailable or timed-out capture, or a member
behind V, permits one more complete capture with that member's alternate. The
alternate must have a distinct address and node ID and match the primary's
group, shard, epoch, mode, authority and complete cohort.

Both attempts use the requested V and the original acquisition, request and
session time bounds. A healthy primary can use the full acquisition window,
including time spent reading the other required shard. A retryable failure
(such as an individual RPC timeout) starts the alternate only while time
remains. If the session TTL expires during either attempt, the open returns
`SessionUnavailable`. Each attempt may repeat admission and capture work up
to the existing per-capture limits. The gateway publishes a
session only after it verifies every required member. A retained session reads
its original materialized data. Writes, latest-version opens and data-local
query sessions continue to use their configured endpoints.

The gateway performs this fallback on demand. Only the test build has a
comparison mode that probes the alternate's bound Visibility RPC before
each explicit open and tries it first when eligible. Both arms use real
public gRPC listeners, a three-voter in-memory Raft group on shard 7, a
second required data shard and a coordinator on one host. Each arm keeps
its own public client and channel from the steady phase through leader loss.
Both see the same fault. Voter 3 replicates and votes without campaigning.
A separate voter RPC checks the same applied membership index and roster on
leaders 2 and 1 outside the measured intervals.

The loss clock starts immediately before stopping node 2. `open_us` stops at
the first successful V2 open. `complete_us` also includes both sequential
public reads and exact checks for 7:11 and 8:22 in that session. It excludes
close. Both arms have the same ten-second bound, 5 s session TTL and 20 ms
pause after an unknown open. A failed read or missing row fails the round.
The public completeness field stays `Unverified`. The fixture checks the
expected rows independently.

Run a pair in each order with the following commands. Each invocation uses a
fresh group. The test variable swaps gateway assignment and initial poll
order. The two futures then progress concurrently.

```sh
for first in 0 1; do
  VELAGRAPH_TEST_HINT_FIRST=$first cargo test --locked -p replicated-graph --lib \
    managed_gateway::tests::read_selection::explicit_version_read_selection_after_leader_loss \
    -- --exact --nocapture --test-threads=1
done
```

Count unsuccessful invocations as failed rounds. The log distinguishes
public opens and successful reads, failed capture attempts and extra probe
dispatches. Internal RPC counts cover the coordinator, primary, alternate
(excluding those probes) and shard 8. They count dispatches before transport,
including failed calls. No periodic poller runs. Outside timing, both arms
must reject a future version and fail a fresh V2 open after shard 7 loses
quorum, even though shard 8 can still serve its nonempty V2 snapshot. The
test also checks a retained session, the slow required shard and TTL expiry
during a retry.

Eight paired Linux runs (unoptimized test profile, alternating first arm)
all passed. After leader loss, median time through both V2 reads was
1,228.77 ms primary-first and 1,234.26 ms with the visibility probe.
The probe arm finished first in three of eight pairs. Its paired median
difference was +3.19 ms. It had 235 failed opens versus 246 and dispatched
243 extra probes versus zero. Each arm checked 16 row replies. These small
loopback samples give no consistent recovery advantage to probing on every
open. Keep primary-first as the default. Background polling and production
recovery costs remain unmeasured.

The following historical measurements used one-shot clients and ended at
open. They exclude the subsequent row checks.
Ten paired runs on one Apple Silicon host (Rust 1.100.0, debug profile) all
returned V2 and the expected rows from both shards. Latencies are medians;
failure and probe counts are totals across ten rounds.

| Phase | Selection | Time to complete open | Failed opens | Failed captures | Extra probe RPCs |
| --- | --- | ---: | ---: | ---: | ---: |
| Healthy | Primary first | 4.76 ms | 0 | 0 | 0 |
| Healthy | Probe alternate | 5.25 ms | 0 | 0 | 10 |
| Leader loss | Primary first | 1136.23 ms | 440 | 890 | 0 |
| Leader loss | Probe alternate | 1135.84 ms | 440 | 880 | 450 |

Both policies had 440 failed opens across ten recoveries. Primary-first saved
450 probe RPCs during recovery. The two recovery medians were within 0.4 ms
of each other in these loopback runs. Cached background observations and
multi-host recovery timing remain separate experiments.

### Paired reads with independent durable processes

This opt-in Linux regression runs the same V2 oracle and request budgets against
five local RocksDB processes (coordinator, three voters on 7 and one on 8).
Four test gateways use public gRPC clients. Before the fault, each possible
successor is the sole alternate for one primary-first and one probe-first arm.
All four run concurrently. The controller kills the current leader once and
independently checks advancing quorum records in a higher term. It never
updates the clients. Only the pair configured for the elected voter should
recover. The other pair must remain unsuccessful through the ten-second bound.
A subsequent loss of quorum must reject all fresh opens while the pinned
session and the independent nonempty shard 8 snapshot remain readable.
The test checks the failed captures, actual non-probe dispatches to the
elected alternate, loss of its voter proof and the coordinator's V2 prefix.

Run from the repository root in Bash with Python 3 and the normal Rust test
prerequisites. Use fresh processes for each invocation.

```bash
set -eo pipefail
export CARGO_BUILD_JOBS=1
member=$(cargo test --locked -p replicated-graph --test managed_process --no-run --message-format=json |
  python3 -c 'import sys,json
path, = [x["executable"] for x in map(json.loads,sys.stdin) if x.get("executable") and x["target"]["name"] == "managed_process"]
print(path)')
for first in 0 1 1 0; do
  VELAGRAPH_TEST_MEMBER="$member" VELAGRAPH_TEST_HINT_FIRST=$first \
    cargo test --locked -p replicated-graph --lib managed_gateway::tests::read_selection::process::paired_durable_leader_loss -- --ignored --exact --nocapture --test-threads=1
done
```

The shared clock starts just before requesting SIGKILL. `stop_ack_us` includes
the control pipe and wait for exit. Both reads must match before `complete_us`
stops. Count every failed invocation and keep `unrecovered=true` samples separate
from successful latency samples. `failed_opens` counts client-observed
`Error::Unknown`, which can include transport failures. The alternate's
managed listener opens only after it has led the group.
An unfinished open at cutoff is reported as `in_flight=1` and excluded from
dispatch totals. `probes` counts Visibility dispatches on completed requests,
including failed transports. No background refresh runs. The opt-in switch
belongs to the test build's explicit alternate path. This does not evaluate
the CLI voter-proof fallback, production polling or multi-host performance.

## Reproduce a missing admission reply

```sh
cargo test --locked -p replicated-graph --test public_service_process \
  session_capacity::read_capture::readiness_loss_is_local_to_new_captures \
  -- --exact --show-output
```

Two local gateways share three storage processes. A test proxy holds a real
shard 8 visibility response to gateway A at V5. While A's gRPC probe waits,
A reports live, serves its retained V4 page and rejects a second HTTP probe
with 429. Gateway B independently captures V5.

The proxy then drops selected replies to A after checking leader term,
incarnation and applied prefix. New readiness and exact V5 requests fail
with HTTP 503 or gRPC `UNAVAILABLE`. After forwarding resumes, A captures
V5 and returns all three paths. A still owns the original V4 page, and B
rejects its cursor throughout the ownership checks. This exercises lost
admission replies on one host. It does not simulate a lagging database,
automatic traffic routing or session migration.
