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
Each reader and the serial writer reuse their own Go SDK HTTP transport
across both phases. Only one call is in flight per worker. Each update
still waits for its independent probe and verification. The client pools
download buffers up to 64 KiB and decodes into independently owned rows.
Each phase drains its own queues. Each stream has a nonblocking queue with
the larger of two slots per worker and ceil(rate × queue window) slots.
The default `-queue-window 250ms` permits short bursts but rejects work aged
at least that long since its planned due time at release or worker pickup.
The maximum window is 1 s. Zero restores the original two slots per worker
and disables age checks. Full and expired arrivals count as unserved.
The SDK timeout remains separate and starts in the worker.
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

## Separating load-generator delay from service time

Use the same release server binary for every comparison. For example, use
the workload below with the default queue and then with `-queue-window 0`.
Keep the seed, counts, concurrency, timeout and workload mix fixed.

```sh
for window in 0 250ms; do
  python3 scripts/bench_temporal_mixed.py -- -seed 364 -roots 32 \
    -fanout 64 -selectivity 50 -filtered-pct 80 -historical-pct 20 \
    -concurrency 8 -read-rate 3000 -update-rate 50 -warmup 1s \
    -duration 3s -queue-window "$window" > "target/queue-$window.json"
  echo "$?"
done
(cd sdk/go && go test ./native -run '^$' -bench '^BenchmarkValueDecode$' \
  -benchmem -benchtime=400ms -count=3)
```

For a positive control, repeat the command with `--pause-process client`
or `--pause-process server` **before** `--`. The runner suspends only its
own selected child once using SIGSTOP/SIGCONT. The default hold is 40 ms,
2 seconds from Go process start including ingestion. Check the recorded
`pause` against the actual phase times. Exclude these diagnostics from
capacity runs. Client stalls delay releases. A server stall can occupy all
readers and fill the same queue while releases stay on time. Neither a full
queue nor the Go/Rust difference alone identifies which process stalled.

* `ReleaseLagNS` covers every planned arrival up to the enqueue attempt.
  For attempted calls, `QueueWaitNS` includes waiting and worker setup,
  `ScheduleLagNS` spans due time to SDK start, and `ArrivalToResponseNS`
  spans due time to SDK return (Commit only for writes). A rejected arrival
  contributes to failure counts, never a zero-latency response.
* `Schedule` splits unserved arrivals into `QueueFull`, `ExpiredAtRelease`,
  `ExpiredInQueue` and `StoppedWriter`. `FullWhileBehind` counts the subset
  of full rejections released at least one target interval late.
  `PeakQueued` samples after sends and on full rejections. Concurrent
  dequeues can make this a lower bound. First and last quarter lags group
  attempted calls by **scheduled** time. `CompletedAfterWindow` counts
  successes whose response (including the update probe) crossed the phase
  end. `drain_ns` measures all elapsed time beyond the requested duration.
* For verified reads, `EncodeNS` covers request construction, `RoundTripNS`
  covers HTTP through body download (including Rust execution), `DecodeNS`
  covers decoding, response validation and row assembly, and `VerifyNS`
  times the independent check outside the call. `ReadTotals` sums paired
  wall times. Concurrent calls overlap. Compare sums on the same population
  for average cost shares, and never subtract independently ranked p99s.
  The residual round trip includes transport, dispatch and serialization.

## Diagnosing missed writes and read backlog

The server returns optional decimal nanosecond headers on success.
`X-Velagraph-Dispatch-Ns` measures the interval from scheduling the blocking
operation to entering its closure. `X-Velagraph-Commit-Ns` measures
`commit_with_control`, including writer lock acquisition, synchronous
storage and cache maintenance. Both exclude HTTP parsing and serialization.
A long commit interval alone does not identify the disk as the cause.
The read JSON and commit JSON are unchanged.

The serial writer uses the public SDK's `CommitWithTiming` and a separate
latest Read. No pipelining, retries or changes to the visibility deadline
are involved. Each phase adds two diagnostics after drain:

* `write_stages` groups verified updates. `updates.CallNS` is still the
  full Go Commit. `CommitRoundTripNS` includes `CommitDispatchNS` and
  `CommitRustNS`. `ProbeGoNS` spans the subsequent SDK Read, including
  its own `ProbeRoundTripNS`, `ProbeDispatchNS` and `ProbeRustNS`.
  `ArrivalToVisibleNS` adds schedule delay to the original visibility
  measurement. Unknown server durations are excluded from their histograms.
  `Slowest` retains the eight longest successful visibility samples.
  On each sample, visibility equals CommitGoNS + BetweenNS + ProbeGoNS.
  VerifyNS is outside visibility and still occupies the writer. The first
  eight contiguous groups of unstarted writes (`FirstMisses`) include the
  preceding attempt when present. Indexes are zero-based. Examine both
  the preceding attempt and other overlapping calls before inferring cause.
  These diagnostics do not change the full failure or timing counts.
* `read_seconds` groups reads by one-second intervals of **scheduled** time.
  Each interval reports maximum release and submission delay, schedule
  percentiles over attempted reads and mean phase timings on verified reads.
  Check DispatchSamples before using the mean dispatch time. Durations in
  concurrent calls overlap. At 10,000 reads/s and eight workers, the
  sustainable mean worker time budget is 800 microseconds including checks.
  A higher mean within a scheduled cohort can create backlog even when a
  producer releases work on time. Residual HTTP time includes both processes.

Run the deterministic stall checks with
`(cd sdk/go && go test ./cmd/temporal-mixed -run TestSerialWriterStalls -v)`.
They exercise the real bounded queue with a synthetic clock. They distinguish
a late producer from a busy serial writer. A slow commit and a slow probe can
produce identical queue counts. Only the paired intervals distinguish them.

### Reducing scan overhead

The same temporal neighborhood executor validates both endpoints, then
projects matching rows. It reuses validated endpoint presence in the
query-local memo. Each neighborhood consults the store revision cache
for every record lookup but attempts at most 16 new prefix fills. This
limits contention and churn during wide traversals. A miss past that
threshold still goes through the full snapshot, budget and validation
path. A one-revision prefix needs no interval index. See the
[record reuse contract](../TEMPORAL_STORE.md#query-local-record-reuse).

## Sustained load check

Run each rate at least twice with the same graph and worker count. Keep
failed samples. For example, using the 500,000 arrival limit per invocation:

```sh
for rate in 10000 11000 12000; do
  for round in 1 2; do
    python3 scripts/bench_temporal_mixed.py -- -seed 364 -roots 32 \
      -fanout 64 -selectivity 50 -filtered-pct 80 -historical-pct 20 \
      -concurrency 8 -read-rate "$rate" -update-rate 50 -warmup 3s \
      -duration 30s -queue-window 250ms > "target/load-$rate-$round.json"
    echo "$?"
  done
done
```

To check read backlog with longer windows under the same arrival limit,
repeat the command twice at 9,000 reads/s for 50 seconds and twice at
10,000 reads/s for 40 seconds. Keep the 3-second warm-up and all other
options unchanged. The read queues hold 2,250 and 2,500 arrivals
respectively. Both writer queues hold 13 arrivals. Compare the full
`read_seconds`, `write_stages` and `Schedule` fields, including any missed
or late requests. Treat a failing repeat as a failed rate for that build.

An example qualification rule requires zero failures, full checks in both
phases and at least 99% of offered rate including drain in every measurement.
Require last-quarter schedule lag p50 ≤ 5 ms and p99 ≤ 50 ms independently
for reads and writes to catch lingering backlog. Report the lower achieved
rate across repeats, the worst full-window arrival-to-response p99 and the
next failed rate. These thresholds are experiment choices. A short clean
run can still include long queue spikes. Check a longer window separately
and apply any workload-specific latency objective before sizing a system.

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
