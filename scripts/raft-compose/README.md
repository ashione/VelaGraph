# Cross-partition graph reads during a container election

This single-host Docker Compose regression uses five graph-node containers.
A metadata group routes partition 10 to three fixed data voters and partition
20 to a separate single-voter data group. Each node has its own volume. Raft
peers communicate over the project bridge. Only graph and control ports are
published to random loopback ports. Use a trusted development machine.

## Run

Build or reuse graph-node for Linux and graph-client and d2-ctl for the host
from the same source revision. A native Linux build can produce all three
in the existing Cargo target directory:

```sh
cargo build --locked -p replicated-graph -p d2-raft --bin graph-node --bin graph-client --bin d2-ctl
python3 scripts/raft-compose/run.py
```

On a Mac with existing clients and a Linux x86-64 node, run:

```sh
python3 scripts/raft-compose/run.py --client-dir /path/to/host/bin \
  --node-binary /path/to/linux/graph-node --platform linux/amd64
```

Packaging copies just the node into Ubuntu 24.04. Use a compatible Linux
binary and runtime architecture. To reuse an existing local image, pass
`--image IMAGE` in place of `--node-binary` and `--platform`. The image must
provide graph-node on PATH. Each run creates a unique project, retains the
printed evidence directory, and tears down that project's containers and
volumes. The packaged node image remains available for reuse.

### Check the original write after election

Add `--write-retry` to either command above to exercise one conditional D1
write on the three-voter partition. This mode requires Cargo and the native
test build dependencies on the host. Set `CARGO_TARGET_DIR` to reuse a matching
build. The driver invokes the repository's Rust gRPC response gate before
killing the leader. The typed caller must time out with its original request ID,
and a separate leader-barrier read must find the committed witness value.

The replacement leader receives the same request file via `graph-client rpc write`.
If a voter reports `NotLeader`, `Unavailable`, or a timeout carrying the original
request ID, the driver checks the surviving voters again and reuses the same file.
Each attempt uses the time left in the original 30-second window. Other errors
fail the run immediately. The write must report `Duplicate` at sequence 5. A later retry with only the payload
changed must return `IdempotencyConflict` and preserve both the value and the
sequence. The evidence directory retains both request files, the response-gate
log, client responses and the two recovery times. Both timers start at SIGKILL
dispatch. The driver checks the duplicate response first, then completes the
three observed graph reads. Their elapsed times are upper bounds in that order.
The conflict and final value checks run after the timed reads.

## Assertions and evidence

Both partitions contain vertex 1 with different labels. Two edges owned by
different partitions also reuse edge ID 7. A second edge label and a self-loop
on the healthy partition test filtering and multiplicity. Through graph-client
the fixture checks catalog placement, exact forward and reverse paths and their
qualified vertex/edge IDs. Each read must return the expected shard positions
and Unverified completeness.

Add `--placement` to either mode for a physical inventory before leader loss and
again on the replacement leader after the timed reads. This option uses the
same Cargo test helper as `--write-retry`. It opens a typed read-only snapshot
on each data leader and compares the entire set of graph/v2 partition keys with
the documented layout: canonical vertex and source-owned edge records, outgoing
indexes on the source, and incoming indexes on the target. A repeated local ID
is qualified by its partition. Direct `g.V().label()` queries verify vertex
labels on each shard. The routed `g.E().label()` query verifies edge labels
and can reach both endpoints of cross-partition edges. In `result.json`,
`placement_before` and `placement_after` record serving services, endpoints,
snapshot stamps, expected and actual key inventories, and graph query results.

After terminating the elected leader, the two surviving voters must elect a
leader at a higher term. The 30-second bound covers SIGKILL dispatch through
completion of all three checked queries. After a second voter is terminated,
the cross-partition query must return a routing unavailability error. The
healthy partition must still serve its team vertex directly.

The evidence directory contains the environment and image identity, catalog
and input files, per-call client results, container logs and a successful
run's expected and actual rows, terms and elapsed time. These probes run
against independent observed shard snapshots without concurrent writes.
The separate [bounded write drill](#five-write-identities-across-one-election)
checks fixed-V recovery for [#442](https://github.com/ashione/VelaGraph/issues/442).
Sustained write throughput remains unmeasured.
The physical-host drill is tracked in [#397](https://github.com/ashione/VelaGraph/issues/397).

### Two gateways while a shard elects a new leader

Run this separate single-host check with the matching host binaries:
`python3 scripts/raft-compose/fixed_two_gateways.py --member MANAGED_PROCESS --gateway GRAPH_SERVICE`.
Both gateways are live while the first retains the stopped leader's configured
route and the second uses an independently observed replacement. A new request
through the stale route fails explicitly, and both services reject the other
owner's continuation. After another write, the second gateway still returns
its own original fixed page. This does not demonstrate automatic discovery,
session transfer, load balancing, or physical-host failover.

### Reopen a fixed managed version after container failover

The separate fixed-read driver uses the same five-service Compose topology.
It starts one coordinator for the empty-baseline cohort, three TCP Raft voters
for partition 7, and one voter for partition 8. Each has its own fresh volume.
The containers run the ignored `compose_fixed::member` fixture from the
Linux `managed_process` test executable. Build it with
`cargo test --locked -p replicated-graph --test managed_process --no-run` on
Linux and use the executable reported by Cargo. On a Mac, the same Linux
binary is also available in the CoreHR lifecycle build handoff for the
tested revision. Build the host gateway with
`cargo build --locked -p replicated-graph --bin graph-service`.

Use an existing local runtime image with a compatible Linux ABI (for example
Ubuntu 24.04 for the Linux CI executable). The driver bind-mounts just that
executable read-only. On an ARM Mac with an amd64 executable/image, set
`DOCKER_DEFAULT_PLATFORM=linux/amd64`.

```sh
python3 scripts/raft-compose/fixed_read.py --member /path/to/linux/managed_process \
  --gateway /path/to/host/graph-service --image IMAGE
```

To stop the elected leader while a cross-shard V8 query and an edge write are
both active on the same HTTP gateway, run the following on Linux with the host
and container using compatible binaries from the same checkout:

```sh
python3 scripts/raft-compose/fixed_overlap.py --member "$MEMBER" --gateway "$GATEWAY" --image "$RUNTIME_IMAGE"
```

To check placement, two-hop labels and the prepared retry in **one** election,
run the opt-in variant on a fresh fixture.

```sh
python3 scripts/raft-compose/fixed_overlap.py --verify-fixture --member "$MEMBER" --gateway "$GATEWAY" --image "$RUNTIME_IMAGE"
```

On GitHub, select **CI → Run workflow → verify_fixture** on main. The same
mode runs for the same-repository PR from `v003/442-compose-verified-fixture`
to main. It adds probes to the existing held-reply election in Linux Test.
Other runs keep their usual fixture. To check the extracted
`fixed-compose-*` artifact, add `--require-fixture` to the strict
`verify_hosted_evidence.py --require-network-cut` command. This requires
the overlap directory's own before/after and wrong-owner reports, bound to
its observed leader routes, gateway sessions and container IDs. The separate
placement drill alone cannot satisfy it. Both drills run on one Docker host.
Routing to the new leader is explicit. Physical multi-host acceptance remains
in #397.

The driver first requires an empty certified V0. In `overlap.json`, each
`placement` phase maps the V8 vertices and source-owned edges to services
and container IDs, with expected and observed keys. Native runs record
process IDs instead. Both phases check the two distinct paths through
7:10 and 8:10 or 8:14, plus the distractor, in both directions. The
`labels_recovered_ms` interval starts at kill dispatch and ends after all
four post-election label queries complete, including session cleanup.
It includes waiting for the paired retry and has its own 30-second bound.
Placement probes run outside these timers. The final mixed-path rejection
uses a later version, after adding a shard-local path and a crossing path.
See [external prepared overlap](external-fixed.md#prepared-overlap) for the
same checks on an operator-provisioned fixture.

Use `--native` in place of `--image "$RUNTIME_IMAGE"` for five loopback Raft
processes. The host must provide curl with HTTP/2 support. Two test-only gRPC
proxies hold successful upstream replies: the coordinator's V8 terminal proof
and the target participant's Prepared status for the actual transaction. The
driver confirms the current leader still has quorum, sends SIGKILL, verifies
exit and releases both replies unchanged. After explicitly binding a gateway
to the replacement, the original-ID retry and the paired V8 read run concurrently.
The overlap.json file in the printed directory contains both elapsed times
from kill dispatch, endpoints, receipts, paths, and the minority error.
The native driver releases its temporary database directories on exit.
The Linux CI job starts a fresh five-container cluster for this case after the
fixed-read placement check. The same run artifact retains `overlap.json` and
the two proxies’ held and released witness records alongside the placement results.

Validate a freshly extracted Actions evidence archive without rebuilding or running
Docker:

```sh
python3 scripts/raft-compose/verify_hosted_evidence.py /path/to/extracted-artifact \
  --revision "$checkout" --tree "$tree" --actions-run "$run_id" "$attempt" \
  --member-sha256 "$member_digest" --gateway-sha256 "$gateway_digest"
```

For an independent runtime check, add `--image-id "$image_id"` to that command.
Capture `image_id=$(docker image inspect --format '{{.Id}}' "$RUNTIME_IMAGE")`
on the producer after pulling the pinned image and before starting the drills.
Keep this value separately from the archive. A registry digest and a local
Docker image ID can differ. Both default reports must match the supplied ID.
Success includes `verified_image_id`. Without the flag the validator checks
only that the two image IDs agree and have the expected format. Legacy
content-only inspection cannot be combined with this flag.

Supply the expected checkout, tree, Actions run/attempt and independent binary
digests from the build. CI hashes the Cargo-selected test executable and the
graph-service binary before running either Compose fixture. The validator runs
in the Linux Test job after the two Compose runs and the native relay drill.
A failure still reaches the diagnostic artifact upload.

The command above retains the two-run contract. Append `--require-network-cut`
to reproduce the CI gate. CI runs `fixed_network_cut.py --record-provenance`
with the same binaries. The extra check requires the same Git checkout, tree,
run and attempt, plus one native report and its raw held/released markers.
Old reports without this provenance cannot pass the extra check. The marker
records a Prepare request **before forwarding**, not a participant decision.
The runner checks the order of its observations, both leader changes, the
pending transaction, original and repeated visible V9 receipts and exact
V8–V10 reads. These consistency checks assume a trusted producer and artifact.
They do not authenticate an independently rewritten bundle or prove multi-host execution.

The verifier checks that the two runs used separate containers and the same
binaries, checks raw V8 inventories and HTTP results, and cross-checks the
held/released RPC witnesses and the original visible write receipt. The CI job
runs it before uploading. Keep the Actions run, attempt and SHA-256 with any
archived copy; the verifier checks content, not who produced it. Pre-revision
overlap records can only be inspected with `--revision FULL_SHA --allow-legacy-overlap`
and a separately verified Actions ZIP digest. This reports content-only validation.
Neither this check nor the underlying Compose runs are multi-machine evidence.

For a separately provisioned test fixture, supply its endpoints and lifecycle
controller using the [external fixture instructions](external-fixed.md).

The public HTTP gateway submits cross-shard edges and checks exact-version
forward and reverse paths between two vertices with the same local ID. A bounded background writer
keeps each request ID and payload across the outage. The driver samples successive
quorum barriers in one term before killing the leader. It waits for a write
started after the kill to receive HTTP 503 from the still-running gateway. If
the writer has a committed ordinal whose visibility is still pending, it retries
the same request through recovery and requires the same ordinal to become
visible. In that case a separate fresh write checks the old gateway's 503. After
a higher-term election it starts a fresh host gateway on the same address,
explicitly binding its member route to the new leader. It opens the old version,
waits for two later visible write receipts, opens the old version again, and
checks the complete ordered paths at the newer version. The 30-second bound
starts at kill dispatch. The evidence directory retains the expected and actual
pages, write receipts, serving identities, membership, timings, container IDs,
binary digests and logs. This qualifies a single-host Compose fixture with
explicit route rebinding.

After measuring recovery, the writer stops. A fresh exact-version query from
shard 8 must return two `links` paths: one within shard 8 and one ending on
shard 7. The fixture kills the remaining follower on shard 7 and repeats the
same request through the live gateway. It checks the HTTP error body, probes
the running minority replica's fixed-read gRPC handler using HTTP/2-enabled
`curl`, and checks new quorum barriers on the coordinator and shard 8 after
the rejection. The evidence records both complete baseline paths,
the plausible local-only path, the error response and the two killed voter IDs.
The preview1 deadline can surface as HTTP 503 `outcome_unknown`.

At the pre-fault version, the HTTP client also traverses from `7:1` through
`8:1` to `7:2`. The `knows` then `mentors` query must return two paths with
different second edges. Edge ID 10 exists on both shards. Two `ignores` edges
connect the same vertices and form one control path. Each label pair is queried
in both directions before the fault and again at the original version through
the replacement gateway after later writes. The `label_paths` evidence retains
the vertex and edge tuples, exact query text, expected paths and returned
pages. These additional reads run outside the election recovery timer.

The Linux Compose job also passes `--placement-probe "$member"`. On another
host architecture, pass the host build of the same `managed_process` target.
The probe gets the coordinator's terminal proof for the original version and
uses the mapped loopback endpoints to read each participant's versioned storage
snapshot. The driver compares all graph keys against the fixture tuples,
including source-owned edge records and both endpoints' labeled adjacency keys.
`result.json` retains `placement.before` and `placement.after` with endpoint,
container ID, replica identity, version, applied prefix, local sequence, and
expected and observed keys. Both inventories run outside the recovery timer.
The job retains both raw participant reports and a negative control that exchanges
the two edge-10 records while preserving the key count on each shard.
The eight seed receipts must advance from V1 through V8. The result records
the fault-to-visible-ack time for the writer's interrupted request ID separately
from the fault-to-fixed-read and fault-to-final-verification times.
The [external fixture runner](external-fixed.md) can opt in to independent
placement probes before and after failover at the same certified version.
With `--session-ownership`, the same fixture checks both gateway owners and
reads a retained cursor after a new query loses quorum. This mode does not
replace the default same-ID write-retry regression. The runner records fixture
routes and lifecycle evidence, not physical host placement.

### Exercise the structured Go client during fixed-version failover

Build the native `managed_process` test and `graph-service` using the commands
above. From the repository root, with their absolute paths in `MEMBER` and
`GATEWAY`, run:

```sh
probe_dir=$(mktemp -d)
(cd sdk/go && go build -mod=readonly -o "$probe_dir/go-fixed" ./internal/fixedfailover)
python3 scripts/raft-compose/go_fixed.py --member "$MEMBER" --gateway "$GATEWAY" --go-client "$probe_dir/go-fixed"
```

This starts five loopback Raft processes and runs the existing fixed-read
election and same-ID write recovery scenario. During the original route, after
explicit gateway rebinding, and after losing the required quorum, the probe
calls the public Go SDK's structured GraphService.Execute at exact V8. It
compares the qualified vertices, source-owned edges, row order and multiplicity
of outgoing and incoming paths for the fixture's matching and distractor labels.
The minority phase requires an identified RPC error and no query response.
The evidence directory contains one Go JSONL file per phase and the original
scenario receipts. Physical host placement and automatic routing are outside
this fixture.

Add `--mixed-links` to the native Go command to check the later, mixed-scope
commit. The first leader exits as usual. Before and after a second voter is
suspended, the Go SDK executes `At(V).V(8,1).Out("links").Path()` twice at
the exact commit that created edge 12. Healthy results contain local edge 11
then cross-shard edge 12. During loss of quorum a separate certified shard-8
inventory must still yield the local path from its vertex, owned edge, and
matching forward/reverse index keys. Both full Go calls must return no response
and a typed error matching the precise outbound nonce and binding. Resuming the
same voter and explicitly binding a new gateway to the elected leader must
restore both paths at the same version. See `go-mixed-*.jsonl` for Go RPC times,
`mixed-local-shard8.json` for the live storage proof, and `result.json` for the
separately timed HTTP check, original write retry and quorum samples. This is
one host with synthetic data.

### Native recovery of a lost quorum

Build the existing member test target and HTTP gateway from the same checkout:

```sh
cargo test --locked -j1 -p replicated-graph --test managed_process --no-run
cargo build --locked -j1 -p replicated-graph --bin graph-service
python3 scripts/raft-compose/quorum_return.py --member /path/to/managed_process-test-executable --gateway target/debug/graph-service --output /tmp/quorum-return-round1
```

Choose a fresh output directory per run. The drill stops both followers of
the required three-voter shard, checks fresh full queries fail without rows
and reads the other shard alone through its certified participant RPC. It
then starts just one stopped voter with the same database directories, node
ID and endpoints. It requires advancing applied logs on the two live voters,
unchanged membership, exact HTTP reads in both directions, the same visible
write receipt on retry and a subsequent new write. The JSON records whether
the original gateway served the recovery or a gateway was explicitly rebound.
Recovery time starts at the restart call and ends after checking the pinned
V8 paths. This native loopback drill has no multi-host or timing SLA.

### Keep nodes alive while cutting Raft links

On the same Linux host, use the already-built `managed_process` test binary and
the real public HTTP gateway:

```sh
python3 scripts/raft-compose/fixed_network_cut.py --member "$MEMBER" --gateway "$GATEWAY"
```

Each ordered pair of shard 7 voters gets its own loopback relay to the typed
Raft gRPC listener. The test-only transport changes socket delivery, not the
Raft roster, peer identities, or graph RPC. Initially all six links are enabled.
A typed witness holds the actual shard 7 Prepare request before forwarding
it. The driver then closes existing streams and refuses new connects while
all nodes, the original gateway, and the graph RPC handler remain alive.
Both new V8 reads fail without a successful page. The released write
returns an uncertain outcome, and a status request proves its originally
admitted identity is still pending. The unaffected data group and
coordinator each advance their quorum probe.

Only the links between the two other voters are restored first. After a
higher-term election and explicit route rebind, confirm the same pending
transaction. Paired V8 reads and a retry with the **same request ID and
payload** must complete within 30 seconds of that partial heal. V9 has exactly the expected extra edge. The driver next
rotates to a different two-voter connection, including the original leader
while leaving the first replacement isolated. After a second higher-term
election, the same receipt and V9 results must survive, exact labeled V8 is
unchanged, and a new write independently advances to V10. The evidence keeps
process IDs, affected links, active stream and rejection counts, exact reads
and receipts, terms, and both elapsed times. Elapsed time from the initial
cut includes the intentional fault hold; the acceptance timer starts at
partial heal. See `network-cut.json` in the printed evidence directory.

If an HTTP error stops fixture loading before the cut, the failed report
records `seed_failure` with the one-based write position, operation, external
ID, previously visible ordinals, HTTP status and an allowlisted gateway
error code (null if unrecognized or unreadable). The loader stops without
retrying. The failing write's commit status remains unknown. The report adds
`request` for edge 21 only once the witness holds its Prepare.

This is a separate **single-host loopback** drill, not another Compose run,
automatic routing, a multi-host network fault, or a production availability
guarantee. It requires Python 3.11+ and curl with HTTP/2 support.

### Isolate a replicated coordinator failure

```sh
python3 scripts/raft-compose/fixed_coordinator.py --member "$MEMBER" --gateway "$GATEWAY"
```

This native loopback drill starts three coordinator voters, three partition-7
voters and one partition-8 voter in separate processes with fresh durable
directories. A test-only proxy holds the successful coordinator Commit command
reply while the original HTTP Submit remains active. The driver kills only the
coordinator leader and verifies that the old route cannot certify a fresh read.
After explicit rebinding, a read-only status lookup must recover the original
V9 decision before any retry. The gateway must reopen the exact labeled V8
paths, and retrying the same external ID must finish the same V9 transaction
without duplicating the edge or changing V8. The driver removes the coordinator
majority while verifying both data leaders still advance; fresh V8 opens and
the status lookup must return errors, not rows or a receipt.

The printed `coordinator.json` records the independent voting rosters, terms,
commit witness, requests, complete results and elapsed times from kill dispatch.
This is not the five-container data-voter drill, automatic route failover,
or a physical-host test.

Add `--dual-leader` to test two successive failures before the original write
becomes visible. First replace only the coordinator and verify the old V8
paths while the original data leader is still live. Then kill that partition-7
leader. The second gateway's static data route is now dead even if shard 7 has
elected another voter: V8 opens fail in both directions, but read-only status
still reports the same committed V9 ordinal with visibility unconfirmed.
After independently confirming the higher term in shard 7 and rebinding that
route, the original V8 reads and original-ID retry must succeed exactly once.

After V9 was observed visible, stop the last surviving shard-7 follower.
The live coordinator must still report the durable ordinal, but it can no
longer certify current cohort visibility; fresh exact reads fail rather than
returning partial rows. This is not rollback, deletion or a proof of data loss.
The unaffected coordinator and shard 8 must each advance a quorum observation
sampled after the rejected requests. The options do not change service routing,
membership or readiness behavior.

### Five write identities across one election

The baseline writer checks interrupted progress. Use this separate bounded
schedule to check every transaction and its exact replay. With the same
member and gateway builds as above, run

```sh
python3 scripts/raft-compose/fixed_overlap.py --write-load \
  --member "$MEMBER" --gateway "$GATEWAY" --image "$IMAGE"
```

Replace `--image "$IMAGE"` with `--native` for five local Linux processes.
Each run uses fresh data. The printed directory contains `overlap.json` and
the held and released RPC witnesses. In `write_load.attempts`, start and end
are monotonic nanoseconds around HTTP Submit, including response decoding.

* Request 20 adds a cross-shard edge at V9. Request 21 spans the kill with
  the actual shard 7 Prepared and V8 Terminal replies held.
* After exit and before observing the replacement, request 22 through the
  old gateway must return only 503 outcome_unknown. This leaves the result
  unresolved. The fixture makes no claim about the instant voting completed.
* Explicitly rebind to the higher-term leader. The same 21 must return the
  prepared transaction at V10. Its visible reply and the paired V8 read
  must both arrive within 30 seconds of kill dispatch. Retry 22 and submit
  23 and 24 to reach V11 through V13. Each ID repeats its decimal byte
  16 times and matches the edge number.
* Replay all five. Check five distinct transaction IDs, stable ordinals,
  exact incoming and outgoing paths at every cut and latest still at V13.
  V8 retains the original matching and distractor paths. Three more fixture
  writes set up the V16 mixed query, which must fail without rows after
  quorum loss.

The five writes share endpoints and run in a bounded sequence. This checks
correctness with explicit routing on one host. It measures neither sustained
throughput nor automatic discovery or multi-host failover.

The Linux Test job reuses the existing build and pinned image only for
the same-repository PR from `v003/442-bounded-writes` to `main` or manual
`bounded_writes` on main. Verify the extracted `fixed-writes-RUN-ATTEMPT-SHA`
artifact with the checkout, run, attempt and independent Test log digests.

```bash
python3 scripts/raft-compose/fixed_writes.py "$DIR" --revision "$SHA" \
  --tree "$(git rev-parse "${SHA}^{tree}")" --actions-run "$RUN" "$ATTEMPT" \
  --member-sha256 "$FIXED_MEMBER_SHA" --gateway-sha256 "$FIXED_GATEWAY_SHA" \
  --image-id "$IMAGE_ID"
```

### Run both optional overlap checks in Actions

PR #507 ran both variants in the Linux Test job. Its trigger is scoped to
the upstream branch `v003/442-open-window-compose` targeting `main`.
Other PRs, forks and main pushes skip these steps. On main, select
**CI → Run workflow → overlap_variants** to opt in manually. The manual run uses a separate concurrency group.
The job reuses its Cargo-selected member, gateway and pinned image.
It runs `--read-traffic` and then `--retained-page` on separate five-container
fixtures, with separate temporary roots. No additional Rust build is required.

Download the separate `fixed-variants-RUN-ATTEMPT-SHA` artifact. From the same
checkout verify the extracted directory with the independent inputs printed
in the Test log (also check the run, attempt and checkout against Actions).

```bash
python3 scripts/raft-compose/verify_optional_overlap.py "$DIR" --revision "$SHA" \
  --tree "$(git rev-parse "${SHA}^{tree}")" --actions-run "$RUN" "$ATTEMPT" \
  --member-sha256 "$FIXED_MEMBER_SHA" --gateway-sha256 "$FIXED_GATEWAY_SHA" \
  --image-id "$IMAGE_ID"
```

The verifier requires a successful loaded read in each direction overlapping
the original-ID retry, rejects 429 and partial rows, and checks retained V8
pages against the original owner and distinct V9 pages. Both runs must meet
the 30-second read and write limits and reject a fresh minority query. Missing
or ambiguous evidence fails verification. A diagnostic upload alone is
insufficient. This tests a single prepared write with explicit gateway
rebinding per run. Continuous writes, automatic routing and physical host
isolation remain outside this check.

### Verify both extracted Actions artifacts together

Check both ZIP digests against Actions before extraction. Use separate clean
directories for `fixed-compose-RUN-ATTEMPT-SHA` and `fixed-variants-RUN-ATTEMPT-SHA`.
Use the checkout SHA from the job (the synthetic merge on a PR), its tree and
the run and attempt from Actions. Take the binary hashes and runtime image ID
from the Test log. A later squash commit can have the same tree and a different SHA.

```bash
python3 scripts/raft-compose/verify_optional_overlap.py "$VARIANTS" --with-default "$DEFAULT" \
  --revision "$SHA" --tree "$TREE" --actions-run "$RUN" "$ATTEMPT" \
  --member-sha256 "$FIXED_MEMBER_SHA" --gateway-sha256 "$FIXED_GATEWAY_SHA" \
  --image-id "$IMAGE_ID"
```

This offline check requires the default placement and overlap runs, the native
network cut and both optional runs. All five reports must match one build and
Actions attempt. The four Compose runs must use the same image and 20 distinct
container IDs. The native network cut contributes no containers. The check reads
raw reports and witnesses independently of `verified.json`. To exercise rejection
cases on temporary copies, substitute `paired_evidence_test.py` for the script
name above. Neither command starts Docker.

The placement drill compares labeled paths at V8 before and after failover.
The mixed `links` control uses its own later fixed version after adding its
fixture edges. It must fail as a whole when shard 7 loses quorum. The read-traffic
run also checks fresh two-hop V8 requests during its own quorum loss. Each
overlap drill retries one prepared write. These runs use explicit gateway
rebinding on one host. Sustained write throughput and the physical-host
acceptance in #397 remain unverified.

### Keep pinned pages during the overlapping election

Add `--retained-page` to the overlap command to keep two V8 cursors on a
separate gateway through the same election. This variant runs in Actions
when the optional checks above are enabled. It resumes outgoing and incoming page two
after the leader has exited, while the original public read and write RPC
replies are still held. The replacement uses the same write ID; the resulting
V9 edge sorts before an existing edge so its page two differs in both
directions. Compare all V9 pages, reject both directions of cross-gateway
cursor use with HTTP 410, and re-read the original V8 pages after commit and
after a fresh read fails without a required quorum. The additional fetches
exercise already captured rows on their original owner, not reads from a
minority shard or automatic transfer of sessions. Both gateways remain live
and the replacement is explicitly routed. Results and the exact page tuples
are in `overlap.json`.

Add `--read-traffic` to the overlap command for a bounded two-client load
check. One worker per direction continuously opens and closes fresh V8
`knows` then `mentors` two-hop paths; every success must match exact qualified
vertices, edge owners, order, and multiplicity. The two fault witnesses still
hold their own ordinary HTTP requests separately from these readers. The load
uses a still-running gateway bound to the killed voter until both directions
show explicit error-only responses. The test then rebinds to the elected voter
while the original-ID write is retried. The readers use separate gateway
processes from the foreground probes, but all hit the same consensus and
storage groups. This respects the per-gateway two-query execution limit.
HTTP 429 is not a qualifying failover or quorum-loss response. Both V8 directions and the original
write receipt must recover within 30 seconds from kill dispatch. After the
required group loses quorum, fresh V8 opens must fail without rows.
`overlap.json` stores the route, phase, exact page or error and monotonic
timestamps. Each worker's `start_ns` to `finish_ns` spans the full attempt.
Only `open_start_ns` to `open_finish_ns` (client call through decoded response)
counts for overlap with the write retry. Each direction must have a successful
open with positive overlap. The first validated response in each direction
sets `first_ms` relative to kill dispatch. Successful reads record cleanup
separately in `close_start_ns` and `close_finish_ns`. The full attempt still
has to meet the original recovery limit. Missing intervals cannot qualify
older recordings. These timings describe client calls on one host and do
not establish simultaneous server execution or a throughput guarantee.

Use `--native --late-replies` for a separate loopback-only check of delayed
reply ordering. The test waits for a higher-term data-shard leader and uses an
explicitly rebound gateway to verify exact V8 and V9 in both directions and
the original transaction's visible receipt while both old-route replies remain
held. It releases the old data leader's Prepared before the live coordinator's
Terminal proof, the reverse of the capture order. The original
gateway must finish Submit before Terminal is released. It then rechecks both
versions and the identical receipt. Only the fault fixture uses a 10-second
witness hold and a 12-second gateway deadline; the recovery route keeps its
normal deadline. An expired witness fails the trial. The exercise reorders
application RPC replies, not Raft replication messages. It adds no hosted,
automatic routing, or physical multi-host evidence.

### Prepared write at gateway exit

Run the following with the Linux managed_process test executable and graph-service
from the same checkout (the build above provides both):

```sh
python3 scripts/raft-compose/prepared_gateway_exit.py --member "$MEMBER" --gateway "$GATEWAY"
```

This case uses five Raft processes and two HTTP gateways on one host. A test
proxy holds shard 7's correlated Prepared reply while gateway B reads Pending
from the authority for the same transaction. The test kills gateway A, checks
that its client disconnected, then checks Pending again through B. The cut
establishes preparation on shard 7 only. The other participant's stage at that
instant is unknown.

Changing the command under the same external ID must return HTTP 409. Retrying
the original command, checking Status and repeating that command must return
the same visible V9 receipt. The old session at B still reads V8. The test
compares latest and exact V9 incoming and outgoing paths to expected fixture
rows. Public completeness remains `Unverified`. This exercises explicit recovery
on a single host. Throughput and physical-host failover require separate tests.
