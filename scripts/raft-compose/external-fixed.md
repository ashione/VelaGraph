# Fixed-version recovery against an external test fixture

Use a fresh, disposable managed fixture with the same membership as the
five-container test. Reserve all members and forwards exclusively for this run. The operator provisions the members, starts local port
forwards if needed, and tears them down after success or failure. The harness
writes graph data, stops two voters, and runs both gateway processes locally.

```sh
python3 scripts/raft-compose/external_fixed.py --manifest /path/to/nodes.json \
  --control /path/to/fixture-controller --gateway /path/to/graph-service
```

Give this fixture a unique run ID. The gateway accepts numeric loopback socket
addresses. For members on other hosts, map each endpoint to its own local
forward for the duration of the run. Raft peer traffic uses the addresses
configured when provisioning the members.

```json
{
  "run_id": "fixed-read-001",
  "nodes": {
    "meta":   {"managed": "127.0.0.1:17001"},
    "voter1": {"managed": "127.0.0.1:17101", "graph": "127.0.0.1:17102"},
    "voter2": {"managed": "127.0.0.1:17201", "graph": "127.0.0.1:17202"},
    "voter3": {"managed": "127.0.0.1:17301", "graph": "127.0.0.1:17302"},
    "other":  {"managed": "127.0.0.1:17401", "graph": "127.0.0.1:17402"}
  }
}
```

The controller is a local executable. Bind the run ID and node name to the
specific instance provisioned for this test. Each invocation has a four-second
timeout. Return a single JSON value on stdout. Exit nonzero on a controller,
transport or identity error. The scenario stops at that error.

| Invocation | Required result |
| --- | --- |
| `fixture-controller ready RUN NODE` | Return `{"run_id":RUN,"node":NODE,"endpoints":ENDPOINTS,"sample":SAMPLE}`. Return the gateway-facing endpoints from the controller's own fixture inventory, using canonical socket addresses. Read the member's atomic `serving.json` for SAMPLE. A live member awaiting its first successful quorum probe returns `null` as its sample. The harness checks successive samples and a higher-term replacement. |
| `fixture-controller kill RUN NODE` | Stop the specified voter in shard 7 and wait for confirmation of its exit. Return `{"run_id":RUN,"node":NODE,"stopped":true}` only after observing that instance stop. The second call targets a distinct voter to remove quorum. |

Before opening the writer, the harness checks the endpoint inventory for every member
and uses the public gateway to verify that the latest certified version is zero
and the initial query returns no rows. This prevents reusing previous write receipts.

The CLI prints a new evidence directory under `TMPDIR`. On success, `result.json`
includes the configured endpoints, harness revision, gateway digest, serving
identities, exact query pages, write observations, recovery times and
quorum-loss response. On failure it records the error and exits nonzero.
`lifecycle.jsonl` records each kill dispatch and its confirmed receipt, so an
operator can identify outstanding cleanup even when a controller fails after
dispatch. Gateway configuration and logs are retained for phases that started.

### Optional fixed-version placement evidence

Add `--placement-probe /path/to/managed_process` to the command above.
Use the host test executable built from the same VelaGraph revision as the
gateway and the fixture. The driver invokes the existing read-only
`compose_fixed::placement` test twice, before the first voter stops and after
the replacement gateway rereads the original version. It obtains a terminal
proof from the coordinator and checks both participants' exact graph keys
against the seed fixture, including source-owned edge records and both
endpoints' labeled adjacency keys. These probes are outside the recovery timer.

Each invocation starts with an empty, phase-specific directory. The retained
`request.json` binds the fixture run, phase, certified version, coordinator
and participant routes, and probe digest. The driver verifies the newly
created `participants.json` and records its SHA-256 and both verified
inventories under `placement.before` and `placement.after`. An unchanged
participant may legitimately return the same identity, version, applied
prefix and keys. A missing report, stale route, incorrect key or failed probe
fails the run; with no flag, the result records `placement_mode: not-requested`
and makes no placement claim.

Use a trusted fixture controller and probe from the known build. Local
receipts and digests bind the captured files; they do not verify the remote
operator, map a route to a physical host, or prove host independence.

### Check cursor ownership in the same election

Add `--session-ownership` together with `--placement-probe` to combine
placement and gateway isolation in one fixture. The old gateway stays up
on its stale route while a second gateway is explicitly bound to the newly
observed leader. Both original shards' placement inventories and labeled
path results are checked at V8, including the opposite-direction traversal
and a distractor label. The old gateway must refuse a fresh exact query,
and each gateway must reject the other's cursor without returning any rows.

After stopping the old gateway, the second gateway writes V9 and confirms
the new row without changing the V8 cursor results. After a second voter
stops, a fresh query that needs both shards must fail without returning
the plausible partial path. The still-live gateway must serve the same
V8 continuation from its already-open session. Reports describe page rows
and offsets, not raw cursor or session tokens.

This option replaces the default continuous-writer/retry scenario for this
invocation; run the default separately to check same-ID write recovery.
It does not assert that a gateway automatically discovers the new route,
or that a session could be moved to a different gateway or host.

This entry point records `physical_hosts_verified: false`. Physical placement,
host identities and independent host faults require separate evidence for #397.

## Local follow-up: rejoin before a second leader loss

This separate [#442 drill](https://github.com/ashione/VelaGraph/issues/442)
starts five disposable loopback processes. It does not require Docker and
does not run against operator-managed endpoints:

```sh
cargo build --locked -p replicated-graph --bin graph-service
cargo test --locked -p replicated-graph --test managed_process --no-run
python3 scripts/raft-compose/fixed_rejoin.py \
  --member /path/to/the/managed_process/test/executable \
  --gateway target/debug/graph-service
```

The test kills the first shard-7 leader, checks the exact V8 multi-label
paths, and commits an additional cross-shard edge at V9 before restarting the
old voter. The old process's Raft and state RocksDB directories must be reused.
Reopen skips initialization and activation. Before the second kill the
harness requires two progressing observations of the original voter's PID,
identity, higher term, unchanged voting roster and V9 locally applied prefix.
These are fixture-only observations, not authority to route a production read.

After killing the first replacement, the client independently finds a newer
leader, checks both directions at distinct exact versions, and replays the
original V9 request ID. The receipt and latest V9 must be unchanged. The dead
ingress route rejects the fresh read rather than returning partial data.
Finally, the same fixture loses quorum and fails the full query while the
coordinator and other participant continue to report quorum. The per-run
`rejoin-evidence.json` retains the actual identities, both timings, local
observations, exact rows and receipts. The test budget is 30 seconds per
recovery. It does not qualify deployed single-host Compose, physical network
loss, automatic client rerouting or multiple membership configurations.
