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
The driver rejects more than 250,000 initial edges, a phase longer than
one hour, or an invalid shape or rate. Sample storage is windowed.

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
  update and are excluded from visibility latencies. `VisibilityProbes` counts
  SDK attempts, including an already expired call that sends no HTTP request.
  Probes do not inflate offered work or paired reads. A failed commit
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
The SDK timeout remains separate and starts in the worker. Reads and
visibility probes must return before their context deadline, even if the
timer callback is delayed. The driver compares the SDK return time with
that deadline before checking results. A late probe fails the update
and preserves the acknowledged commit version.
`peak_read_workers` includes reference checking. Configured concurrency is a
ceiling. Seeded choices are reproducible, actual interleavings can vary.

* `offered_per_s` uses planned arrivals divided by the requested window.
  `achieved_per_s` uses verified successes divided by elapsed time including
  drain. The 99% gate uses the sum of the independently rounded-up read
  and update counts. The checker compares the two rates by integer cross
  multiplication in nanoseconds, including partial scheduling intervals.
  Failures include unserved arrivals, errors, timeouts and mismatches.
  A nonzero count in either phase produces a nonzero exit after JSON output.
  `CallNS` includes all attempted SDK calls, including failures. For updates
  it times Commit alone. `ScheduleLagNS` reports submission minus planned
  arrival. Config durations and latency summaries are in nanoseconds.
* Each successful Go Read uses one POST. `PairedGoNS` begins immediately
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

Both offline checkers require the runner JSON. Keep the first
`min(16, Successful)` read pairs for each phase, including warm-up. With
zero successes the Go client omits `FirstPairs`. IDs follow schedule order
within each phase, allowing gaps for unsuccessful arrivals. Concurrent
reads can observe versions in a different order. When every attempted read
succeeds, `CallNS` and `PairedGoNS` must agree exactly. The retained pairs
constrain the per-second and phase nearest ranks. With at most 16 successes,
the samples determine all paired percentiles. The trace checker also compares
version and both timings for requests retained in both samples.

Keep both `resources.client` and `resources.server` from the same run.
Each needs a positive elapsed time and integer peak RSS in bytes, finite
nonnegative user and system CPU seconds, their sum and the sum divided by
elapsed seconds. Server lifetime must cover the client lifetime, which must
cover the measured phases including drain. The checkers exit with code 2
for incomplete or inconsistent evidence.
Rerun to obtain missing evidence. These consistency checks cannot establish
the provenance of a report or reconstruct discarded samples.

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
failed samples. For example, to compare shorter measurements:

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

To check read backlog with longer windows,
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

### Continuous one-hour run

From the repo root, build the two binaries as above. Use an unused path
for the timeline. The outer runner deadline includes setup, measurement,
drain and final statistics. This longer deadline leaves the 2-second SDK
timeout, 250 ms dispatch policy and synchronous commits unchanged.

```sh
python3 scripts/bench_temporal_mixed.py --timeout 4100 -- \
  -seed 364 -roots 32 -fanout 64 -selectivity 50 -filtered-pct 80 \
  -historical-pct 20 -concurrency 8 -read-rate 10000 -update-rate 50 \
  -warmup 3s -duration 3600s -queue-window 250ms -progress > target/hour.json
python3 scripts/check_temporal_soak.py --hour target/hour.json \
  --timeline target/hour-seconds.csv
```

Save the first command's exit code and check the JSON even on failure.
Use a host that stays awake. On macOS you can prefix the first command
with `caffeinate -i` to hold an idle sleep assertion for just this command.
A lid close, clock step or system suspend can still interrupt a run.
The parent polls both wall and monotonic clocks. `--hour` also requires a
full client lifetime and rejects a maximum absolute clock divergence
over 250 ms or missing clock evidence. This additional continuity check
leaves the throughput, failure and tail gates unchanged. Process scheduling
gaps affect both clocks and can still cause real failures.
The second command checks the fixed configuration, fixture, counts,
probe coverage, version chain, timings, queue sizes and per-second totals.
It returns 0 for one passing measurement, 1 for a failed or diagnostic
run and 2 for inconsistent data. Without `--hour`, it accepts other shapes
from the same instrumented client and server. Use the same commands with
9,000 reads/s and 50 seconds for the shorter comparison. Omit `--hour` in
that case. A single passed hour is evidence for the measured interval.
Repeat independently before claiming repeatability at that duration.

One driver, one fresh service and one database stay live throughout the run.
Exactly 36,000,000 reads and 180,000 updates are scheduled during measurement.
Each acknowledged commit triggers a separate verification read. These
probes and the 30,150 warm-up arrivals are excluded from measured throughput.
No rollovers, restarts, history pruning or per-window pauses occur.
The HTTP example opts into the
[interval index](../TEMPORAL_STORE.md#optional-interval-index-for-long-histories).
After thousands of replacements, the T=9 reads can skip whole consecutive
runs of inapplicable revisions. Without an index, the scan can exceed the
4,096-operation ceiling. The index keeps that ceiling, charges visited
entries and raw records, and leaves V, T and the verification model intact.
It starts cold on reopen.

### Bounded statistics and exact ranks

The open-loop schedule uses one absolute clock per phase. Each stream
reuses at most four one-second arrays of observations. The arrays store
results only. The independent bounded job channels still have 2,500 and
13 slots at 10,000/50 with a 250 ms queue window. Every attempted or
rejected job writes exactly one slot in its scheduled second. The last
completion of that second wakes a reducer, which consumes windows in
order. A late call can complete in a later second without changing its
cohort. The producer can use the next array immediately. If all four
are still busy it records a statistics stall, waits for a safe slot and
keeps the original clock and expiry rules. Even one such stall invalidates
the run. No missing or overwritten samples can count as successes.

Each reducer sorts its own columns per window. It appends signed-order,
delta-encoded columns with lengths, predecessor links and checksums to
one private scratch file. The runner gives each invocation a temporary
working directory. Direct CLI use requires a writable current directory.
Scratch disk grows with arrivals. At these rates budget several GiB for
unusual inputs, plus space for RocksDB and the report. The phase reports
`rank_scratch_bytes`. Files are removed on normal completion, including
reported errors. The runner also cleans its temporary directory on exit.
I/O or integrity failures invalidate the result.

After both streams drain, the reducer selects exact nearest ranks
`ceil(p*N/100)` across all observations, including the two scheduled
quarter populations. It reads one encoded column window at a time and
uses three 65,536-counter histograms for up to four 16-bit passes.
This preserves nanoseconds and signed paired differences. No rounding
or averaging of local percentiles is involved. The basic report retains up to 3,600
compact second summaries per stream per phase. Optional paired traces
have a separate bound described below.
JSON encoding and the Python runner also need memory for that bounded
report. These are storage bounds for the sample collector, not a hard
RSS guarantee for either process. `elapsed_s` includes request drain.
`statistics_s` measures the subsequent reduction and scratch cleanup.

Inspect the entire timeline as well as the last-quarter qualification.
For a whole hour, independent read and write gates use the last 900
scheduled seconds. The checker also compares their decisions against
exact counts over 5 ms and 50 ms. A passing quarter can include individual
one-second spikes. Under `read_seconds` and `update_seconds`, quantiles
group attempts by scheduled second. Failed attempts remain in call and
schedule latency. Unserved arrivals contribute to release latency and
failure counts. Update response latency stops at commit return. Visibility
includes the independent probe, with a separate arrival-to-visible metric.
The CLI prints optional `-progress` counts to stderr.

For diagnosis, compare per-second release, queue and response tails,
the slowest paired read samples, Rust dispatch and query means, and
historical versus current Rust cost. `Runtime` records Go process-wide
deltas between reducer samples, with `SampleNS` measured from phase start.
GC pause and sampled runnable-wait counts include only histogram buckets
whose lower bounds are at least 1 ms. Reported maximum buckets are lower
bounds, zero if no such bucket increased. These deltas can straddle
cohorts. They cannot assign causality to an individual request.

## Paired HTTP diagnostics

Append `-trace` to the Go flags in the hour command. This also works with
the short controls. The workload, queue capacities, age check, timeout,
reference comparison and qualification gates are unchanged. The trace
adds HTTP headers, callbacks and bounded per-worker storage. Report its
overhead with the same build and workload with tracing disabled.

Each successful read or visibility probe uses token `request_id * 2`.
The corresponding commit uses `request_id * 2 + 1`. A probe shares the
update's scheduled time and request ID. Each worker holds one outstanding
receipt. Only a subsequent valid reply on the same HTTP/1.1 connection
can report the preceding send. A complete write requires matching status,
token, Content-Length, body and successful flush. No additional call closes
the last receipt. Missing hooks, a lost connection, an unsupported response
or a terminal token can leave gaps. Inspect Calls, Succeeded, ServerMatched,
HTTPComplete, Receipts, Complete and WrongReceipt separately. Every sum
in Counts uses the same Complete population.

* DueNS is relative to phase start. ReleaseLagNS ends at producer release,
  QueueNS at worker pickup, StartLagNS at SDK entry. The difference includes
  worker setup. Probe StartLagNS also includes the commit. These are elapsed
  intervals and do not measure CPU time. Unissued IDs have no HTTP timing.
* GetConnNS, WriteNS, FirstByteNS and DownloadNS split RoundTripNS at
  GotConn, WroteRequest and GotFirstResponseByte. WroteRequest may precede
  a transport flush. DecodeNS includes validation. SDK wall time includes
  additional bookkeeping and excludes the synthetic result comparison.
* RustHandlerNS starts during request parts extraction and ends at response
  readiness. It includes dispatch to a blocking worker, parse, query or
  commit, serialization, asynchronous resumption and framework work.
  ToWriteNS ends at the first socket write attempt. SendNS ends when the
  socket accepts the final bytes. It includes pending and rescheduling.
  These stages overlap client HTTP time. Neither the write nor its flush
  observes peer receipt. Epoch anchors support approximate local alignment
  only. Do not add nested stages or assign the remainder to the network.
* Per worker and operation, retain one maximum successful SDK duration
  per scheduled second (at most 3,600). Export up to 64 shared seconds by
  unserved count then read response P99, both endpoints, each lane's
  worst SDK second, and per-lane maxima for send and scheduled response.
  Export the first 128 missed IDs per stream. Counts still cover the
  entire phase. These selected samples cannot estimate quantiles.
* The parent keeps the largest 5 ms polling interval per elapsed client
  second for up to 8,192 seconds. This signal can show concurrent delays.
  The built-in diagnostic pauses also block that poller. A long gap alone
  cannot identify the underlying system event.

Run the checker on the traced report. Exit codes follow the soak checker.
It also verifies trace coverage accounting, token identity, retained second
selection, time partitions and the missed-request sample against the stream
totals. It exports one row per unique retained call, including maxima.
Missing telemetry stays visible in the coverage counts.

```sh
python3 scripts/check_temporal_trace.py target/hour.json --hour \
  --samples target/paired.csv
```

### Local traced hour, 2026-12-30

On one Apple M2 Pro host (12 logical CPUs, Darwin arm64, Rust 1.95.0
release, Go 1.23.2), compare one continuous hour per revision with the
profile above. Revision `0aa18a8` used the previous client, `a3994de`
enabled `-trace` and the compact response decoder. Both missed arrivals.
Neither establishes zero-loss capacity.

| Metric | Previous | Traced |
|---|---:|---:|
| Missed reads / writes | 41 / 0 | 3,384 / 1 |
| Verified operations/s including drain | 10,049.988 | 10,049.059 |
| Read response p99 from schedule (ms) | 33.633 | 20.677 |
| Worst scheduled second read response p99 (ms) | 248.994 | 259.521 |
| Read SDK decode p99 (ms) | 0.157 | 0.018 |
| Average client / server CPU cores | 1.222 / 1.850 | 0.761 / 1.832 |

The traced run had 238 full-queue reads and 3,146 reads expiring in the
queue in seconds 2054 and 3365. They coincided with the two longest
parent polling gaps. A 277.087 ms Rust commit alone exceeded the 20 ms
write spacing plus 250 ms queue budget in second 1299. Its 0.304 ms probe
followed that overrun. The traced run matched 36,356,605 of 36,356,614
HTTP calls to socket completions with nine terminal gaps. The strongest
300-second phase changed from scheduled second 227 to 102 modulo 300.
Each had ten of twelve seconds above 50 ms read response p99.
None of the new losses fell within two seconds of the new phase.

Two 15-second runs per configuration in mirrored order (standard decoder
with tracing, compact with tracing, compact without tracing, then reverse)
had zero misses. Average client CPU cores across the pairs were 1.178,
0.769 and 0.711 respectively. To run the standard decoder comparison,
use a local Go build overlay omitting the compact branch of
`decodeTemporalReply`. These short runs expose overhead. Timing variation
and different measurement windows preclude attributing the hour-to-hour
change in losses to a single code change.

### Thread CPU and synchronous commit stages

Use the same one-hour command with `--profile-commits` before the separator
and `-trace` after it. The former enables database-local statistics,
the latter enables per-call instrumentation. Run both checkers. With
`--profile` the trace checker additionally requires complete CPU and WAL
coverage for successful calls, checks stage maxima against their token,
and reconciles per-worker and per-second read CPU. This strict check
requires the Rust thread clock on Linux or macOS. The existing soak
qualification still uses its original exact ranks and loss counts.

```sh
python3 scripts/bench_temporal_mixed.py --timeout 4100 --profile-commits -- \
  -seed 364 -roots 32 -fanout 64 -selectivity 50 -filtered-pct 80 -historical-pct 20 \
  -concurrency 8 -read-rate 10000 -update-rate 50 -warmup 3s -duration 3600s \
  -queue-window 250ms -progress -trace > target/profile-hour.json
python3 scripts/check_temporal_soak.py --hour target/profile-hour.json
python3 scripts/check_temporal_trace.py --hour --profile target/profile-hour.json
cargo test --release --locked -p velagraph --test temporal_commit_profile -- --ignored --nocapture
```

`CPU` totals cover successful, token-matched calls including the final
response without a send receipt. `WallOver5msCPUUnder1ms` identifies long
Rust operations with little thread CPU. Blocking on I/O or locks and
descheduling all contribute to that difference. Background CPU is excluded.
The parent poll gaps, Go runnable wait buckets, dispatch, async resumption
and socket send timings provide independent context. Keep their intervals
separate. Neither worker CPU nor an independent poller measures scheduler
preemption directly.

The writer's `CommitProfile` retains fixed histograms of the six
[commit intervals](../TEMPORAL_STORE.md#per-commit-timing-on-the-standalone-store)
plus WAL sync, index lock acquisition and the unassigned remainder.
The remainder includes histogram snapshots, clock reads, checks and
cleanup. Do not add the two nested durations to that total. The collector
uses 15 arrays of 4,096 uint32 counts (240 KiB), maximum samples, and
no extra work queue. P50UpperNS and P99UpperNS are nearest-rank bucket
upper endpoints. The first 128 ns are exact, then each power-of-two range
has 64 buckets, so overestimation is less than 1/64 of the observation.
Missing values are excluded and counts are explicit. Sums and maxima use
raw nanoseconds. RocksDB sync times have microsecond precision.
For a full-queue rejection, a preceding entry in scheduled order might
still be queued when the rejection occurs. Compare the actual release
time against the writer's measured occupied interval.

One continuous run at `35f9fd8` on the same M2 Pro as above used this
profile and the optimized immutable vertex path. The prior traced hour at
`a3994de` did not record internal commit stages. This comparison cannot
attribute changes in total losses to a single code change.

| Metric | Prior trace | CPU and sync trace |
|---|---:|---:|
| Unserved reads / writes | 3,384 / 1 | 8,100 / 55 |
| Successful operations/s | 10,049.059 | 10,047.734 |
| Rust read p99 (ms) | 0.3195 | 0.2250 |
| Scheduled read response p99 (ms) | 20.677 | 29.524 |
| Rust commit p99 (ms) | 0.519 | 0.730 |

Two serial writer intervals coincided with all 55 unserved writes.
RocksDB write calls took 338.733 and 943.546 ms with 0.242 and 0.216 ms
of calling-thread CPU, including 0.083 and 0.054 ms elapsed in the
respective sync loops. The other waits within the write call are unresolved.
Across all writes the longest sync was 201.654 ms on a different request.
All 904 reads taking over 5 ms in Rust used under 1 ms of worker CPU.
The run failed the zero-loss requirement.

For a short comparison, run the same client twice per mode with a 15-second
duration, first in the order below and then in reverse. Use a fresh database
each time. In the first mode only, build the server from `438fd52`.
Both revisions contain the same measurement protocol.

| Server and options | Mean Rust read CPU (µs) | Go / Rust process CPU cores |
|---|---:|---:|
| Earlier read path with both flags | 119.03 | 0.767 / 1.744 |
| Optimized path with both flags | 76.16 | 0.818 / 1.380 |
| Optimized path with trace alone | 76.88 | 0.830 / 1.406 |
| Optimized path without either flag | unavailable | 0.781 / 1.354 |

All eight controls completed without losses. To isolate storage tracing
from HTTP and workload scheduling, the ignored test above alternates timed
and ordinary synced commits in mirrored order within four fresh databases
and verifies the reopened data. Across four runs, the median of the paired
wall p50 differences was 1.67 µs with statistics off and 6.00 µs with
statistics on. This is typical overhead on this host, not a tail bound.

## RocksDB write phases and wakeup gaps

The optional `velagraph/rocksdb-profile` feature compiles a C++20 bridge against
the public headers shipped with the locked librocksdb-sys (RocksDB 11.8.1).
Use the matching bundled library. The bridge verifies the version, snapshots
the calling thread's PerfContext and IOStatsContext on both sides of the
single synchronous write, and restores the prior perf level on scope exit.
It never resets the counters. The store must also enable statistics and
the call must be traced. A missing observation never triggers a second
write. The default build needs no bridge.

```sh
cargo build --release --locked -p replicated-graph --example temporal_http --features velagraph/rocksdb-profile
(cd sdk/go && go build -o ../../target/temporal-mixed ./cmd/temporal-mixed)
python3 -B scripts/bench_temporal_mixed.py --timeout 4100 --profile-commits --watch-stalls -- \
  -seed 364 -roots 32 -fanout 64 -selectivity 50 -filtered-pct 80 -historical-pct 20 \
  -concurrency 8 -read-rate 10000 -update-rate 50 -warmup 3s -duration 3600s \
  -queue-window 250ms -progress -trace > target/rocks-hour.json
python3 -B scripts/check_temporal_soak.py --hour target/rocks-hour.json
python3 -B scripts/check_temporal_trace.py --hour --profile --rocks target/rocks-hour.json
cargo test --release --locked -p velagraph --features rocksdb-profile --test temporal_commit_profile -- --ignored --nocapture
```

The optional `X-Velagraph-Rocks-Ns` header starts with the same commit token.
The following 18 unsigned fields are in wire order. Two are byte counts.
The SDK omits the array if parsing or identity checks fail.

| Zero-based indices | Fields | Interpretation |
|---|---|---|
| 0–3 | WalGroup, WriteThreadWait, MemTable, WriteDelay | WAL group including sync, instrumented write-thread waits, MemTable work, foreground write stalls or throttling |
| 4–7 | ScheduleFlushCompaction, PrePost, DBMutex, DBCondition | Switching or scheduling, write bookkeeping and instrumented mutex or condition waits |
| 8–11 | FileWrite, FileSync, PrepareWrite, RangeSync | Timed file append/write path, sync, preparation and range sync |
| 12–14 | Allocate, FileOpen, FileRead | File allocation, opening and reading |
| 15–17 | BytesWritten, BytesRead, FileWriteCPU | Two byte counts, then CPU ns for timed file writes including sync where supported |

These intervals overlap. File counters cover all files on this thread,
including calls surrounding Append. They carry no filename. Background
compactions have separate threads. A zero delay counter means no measured
foreground delay in that scope. `WalNonSync` subtracts the DB-local single
WAL sync observation from that request's group time and includes assembly
and other work. Inverted or incomplete pairs are counted separately.
The file and group clocks can differ in precision and source. In particular,
the Darwin build can use calendar time inside RocksDB. The outer Rust
elapsed clock is monotonic. `CommitProfile.Rocks` records bounded histogram
upper endpoints, counts, sums and raw maxima, with their paired requests
in `RocksSlowest`. The original soak gates use exact ranks.

Tracing adds a 5 ms Go heartbeat. With `--watch-stalls`, Rust also records
the largest dedicated-thread and Tokio sleep gaps over approximately one
second per record, for at most 8,192 records. Windows may have different
origins. Match intervals by endpoint Unix time and measured gap. The parent
retains the largest interval between its own polls. A gap includes the
requested delay. Samples may be absent if a watcher also stalled. On macOS
the dedicated thread samples the registered local writer after 5 ms,
up to 201 observations per window. Other platforms return unknown state.
A running or runnable state does not prove CPU execution. An uninterruptible
state alone cannot identify a device. The recorder never enumerates threads.
For separate controls, add `--pause-process server --pause-at-ms 5600 --pause-ms 90`
before the separator and use a 7-second measurement. Repeat with `client`.
The parent sleeps during this diagnostic pause. Never count those controls
as a qualifying measurement.

### One continuous hour with write profiling

The release run at `8e58741` used the same M2 Pro and parameters as
`35f9fd8`. Single-direction expansion now appends ordered edge IDs,
falling back to the map on duplicates or disorder. Both-direction scans
keep the map. The writer reserves batch space, uses fixed revision keys
and pinned reads, and reuses the committed sequence under the writer lock.
One synced WAL batch, the expected version check, the probe, the 2,500/13
slots, the 250 ms expiry and all acceptance checks remain in place.

| Metric | Earlier hour | New hour |
|---|---:|---:|
| Unserved reads / writes | 8,100 / 55 | 0 / 0 |
| Successful operations per second including drain | 10,047.7344 | 10,049.9996 |
| Scheduled read response p99, ms | 29.5241 | 6.8781 |
| Go read / Rust read p99, ms | 0.7458 / 0.2250 | 0.6191 / 0.1883 |
| Rust commit / scheduled visibility p99, ms | 0.7300 / 4.3291 | 0.5793 / 2.5572 |
| Longest synchronous write, ms | 943.5456 | 91.2443 |
| Seconds / minutes with read response p99 over 50 ms | 147 / 13 | 63 / 0 |

All 36 million reads and 180,000 writes with readbacks passed. All
180,000 commits had paired counter deltas and one WAL sync observation.
The longest write had 86.913 ms of file write time and 4.269 ms of file
sync time. The next commit had 0.048 and 86.451 ms respectively. Both
writers used under 0.2 ms of CPU in the write and had only uninterruptible
state samples. No instrumented write-thread wait or write delay was recorded.
These observations support file-path waiting in this run. The older 338
and 943 ms calls lacked the counters to resolve their cause.

Using a window of two seconds on either side of Unix seconds congruent
to 60 modulo 300, 5,768 of the older missed reads occurred outside
these windows. Of those, 1,356 fell within two seconds of Unix seconds
congruent to 23 modulo 60. In the new hour the respective windows contained
slow seconds in 12/12 and 19/60 cycles. A slow second has scheduled read
response p99 over 50 ms. All 63 slow seconds had start-lag p99 over 50 ms.
The highest start lag was 239.772 ms. The final quarter's start-lag p99
was 9.791 ms against 4.722 ms in the first quarter. The run met the
original gates, with recurring tail spikes and little headroom at the peak.
Different scheduling and I/O conditions limit attribution across runs.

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
