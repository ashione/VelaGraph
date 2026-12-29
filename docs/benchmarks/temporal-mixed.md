# Mixed temporal reads and ingestion over loopback

[Issue #368](https://github.com/ashione/VelaGraph/issues/368) combines the
[local temporal store](../TEMPORAL_STORE.md) with the
[public Go SDK](../../sdk/go/README.md). The standalone HTTP example uses
the same [bounded neighborhood](../TEMPORAL_WALKS.md) as the Rust caller.
Managed GraphService has a different version domain and no such valid-time
selector. No managed RPC, FFI execution, storage format or Raft path changes.

## Reproduce

From the repository root with Rust, Clang/libclang, Go 1.23+ and Python 3.9+
on Linux or macOS, use a release build. For macOS libclang setup see the
[macOS job](../../.github/workflows/ci.yml).

```sh
cargo build --release --locked -p replicated-graph --example temporal_http
(cd sdk/go && go build -o ../../target/temporal-mixed ./cmd/temporal-mixed)
python3 scripts/bench_temporal_mixed.py -- -seed 364 -roots 32 \
  -fanout 64 -selectivity 25 -filtered-pct 80 -historical-pct 20 \
  -concurrency 4 -read-rate 500 -update-rate 20 -warmup 1s -duration 5s
```

Each invocation starts two processes and a fresh temporary database, and
prints one JSON object. For a repeatable factorial sweep vary one flag at a
time across the complete grid. Keep failures and the exit status for each run.

```sh
mkdir -p target/mixed
for repeat in 1 2; do
  for fanout in 8 64; do
    for selectivity in 0 100; do
      for readers in 1 8; do
        file="target/mixed/f${fanout}-s${selectivity}-c${readers}-r${repeat}"
        python3 scripts/bench_temporal_mixed.py -- -seed 364 -roots 32 \
          -fanout "$fanout" -selectivity "$selectivity" -filtered-pct 80 \
          -historical-pct 20 -concurrency "$readers" -read-rate 500 \
          -update-rate 20 -warmup 1s -duration 3s > "$file.json"
        echo "$?" > "$file.status"
      done
    done
  done
done
```

Run `target/temporal-mixed -help` for flags. The runner's own deadline is
180 seconds including setup and drain. Set `--timeout SECONDS` before
`--` for longer experiments. The Go per-call timeout defaults to 2 seconds.
The driver rejects more than 250,000 initial edges, more than 500,000
scheduled arrivals across both phases, or an invalid shape or rate.

## Workload and independent checks

* Seeded stars have 1–4,096 roots, 1–512 distinct leaves per root and one
  directed edge per leaf. Ingestion uses expected-version batches of at most
  256 mutations. Rank orders edges. A seeded permutation places exactly the
  requested fraction of matching leaves per root, rounded to the nearest
  leaf. Both the requested percentage and realized count are recorded.
* A single serial writer cycles through roots, atomically replacing the first
  edge's endpoint and writing its new target's rank, predicate and update
  ordinal. Targets alternate between the original vertex and a reserved
  spare. The latest graph version advances by one per acknowledged batch.
  Initial assertions apply at T ≥ 0, replacements at T ≥ 10 (microseconds).
* One to 63 readers choose a uniform root, filtered or unfiltered one-hop
  projection, and T=9 or T=10. Each request resolves latest **once**.
  After decoding, the driver checks every response's version against the
  acknowledged and submitted bounds, then computes the expected generation
  for that root from the returned version minus the initial commit count.
  T=9 always sees generation zero. It checks all IDs, positions, depths,
  property types, values, order and cardinality, including empty results.
  No reference query is issued for a workload read.
* After each commit, one independent latest, unfiltered T=10 read checks the
  updated edge and properties before the next submission. Visibility spans
  just before Commit through decoding that successful probe. This is an
  upper bound including commit, probe and transport. Failed probes fail the
  update and are excluded from visibility latencies. Probes have their own
  count and do not inflate offered work or paired reads. A failed commit
  can have an unknown outcome. The writer stops issuing further mutations
  and counts remaining arrivals as unserved. It never retries automatically.

## Timing and failure accounting

Open-loop schedules use independent read and update rates. Each starts at
offset zero with subsequent offsets spaced by the inverse target rate.
Warm-up runs the same mix and retains its writes. It has a separate summary.
Each phase drains its own queues. The reader queue holds twice the configured
worker count, the writer queue two. A full queue records an unserved arrival.
`peak_read_workers` includes reference checking. Configured concurrency is a
ceiling. Seeded choices are reproducible, actual interleavings can vary.

* `offered_per_s` uses planned arrivals divided by the requested window.
  `achieved_per_s` uses verified successes divided by elapsed time including
  drain. Failures include unserved arrivals, errors, timeouts and mismatches.
  A nonzero count in either phase produces a nonzero exit after JSON output.
  `CallNS` includes all attempted SDK calls, including failures. For updates
  it times Commit alone. `ScheduleLagNS` reports submission minus planned
  arrival. Config durations and latency summaries are in nanoseconds.
* One Go Read invokes exactly one POST. `PairedGoNS` begins immediately
  before the SDK method and ends upon return after complete response decoding.
  It includes request encoding, queueing inside the client, HTTP and response
  validation. Context creation, workload scheduling and oracle checks are
  outside this interval. The Rust timer starts just before opening the
  snapshot and stops when neighborhood execution returns the full projected
  rows, excluding HTTP handling, worker queue, request parsing and reply
  serialization. The same response carries the request ID, V/T and `rust_ns`.
* `PairedGoNS`, `PairedRustNS` and `PairedDifferenceNS` include all verified
  reads. The driver subtracts Rust from Go **per request** before computing
  nearest-rank p50/p95/p99. The difference includes more than network time.
  The first 16 pairs in scheduled order are included for inspection.
  An empty distribution is JSON null. `resources` uses wait4 for user and
  system CPU seconds, average CPU cores and peak RSS bytes over each process
  lifetime, including ingestion and warm-up. Normal runner shutdown sends
  SIGTERM to the example server. Unknown machine details are null.

## Service and verification boundary

The example requires a new path, binds only 127.0.0.1 on a random port and
prints the endpoint. Only use this plaintext, unauthenticated interface in
a trusted local test environment. It accepts JSON POST at
`/v1/temporal/commit` and `/v1/temporal/read`. Mutation intervals are required.
Only the explicit typed fields in [the client](../../sdk/go/temporal.go) are
supported. Each server operation has the existing five-second cooperative
budget, a 2 MiB input and 8 MiB response cap, and admission for at most 64
concurrent blocking operations. There is no server-side cursor protocol.
The service measures one host and one database. The results cannot establish
managed throughput, replication lag, durable recovery or production capacity.

```sh
cargo test --locked -p replicated-graph --example temporal_http
(cd sdk/go && go test -race ./... && go vet ./...)
# Expected failure. All six scheduled operations should count as timeouts.
python3 scripts/bench_temporal_mixed.py -- -roots 2 -fanout 4 -warmup 0s \
  -duration 200ms -read-rate 25 -update-rate 5 -timeout 1ns
```
