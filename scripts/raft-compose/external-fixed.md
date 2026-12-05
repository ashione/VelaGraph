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

This entry point records `physical_hosts_verified: false`. Physical placement,
host identities and independent host faults require separate evidence for #397.
