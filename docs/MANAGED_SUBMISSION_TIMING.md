# Managed submission phase timing (Issue #127)

`Gateway::bind` and `bind_remote` keep diagnostics disabled. Explicitly choose
`bind_with_timing` or `bind_remote_with_timing` to receive a process-local
`managed_submission_timing::Reports` receiver alongside the gateway. Drain it
with `try_recv`/`try_iter` from the owning fixture. There is no environment switch,
wire field, disk record, automatic logging, or production metrics framework.

Each report correlates one Submit attempt by its existing external ID. Retries
produce separate reports with that same ID; the fixture must associate the
receiver with its process/run identity. No Plan, graph payload, command bytes,
credentials, error strings, or generated transaction payload are copied into it.
Reports are emitted on return or cancellation, before response encoding/delivery;
requests rejected before Submit dispatch do not produce reports. Status, Abort,
reads, and startup validation are not instrumented.

## Exact phase model

Elapsed values use a monotonic clock and include scheduling and RPC waits.
Each slot aggregates duration and invocation count; zero calls means not reached.
Spans close on errors and cancellation too, so a count does not certify success.

| Slot | Boundary | Nesting |
| --- | --- | --- |
| Queue | Await existing submission mutex | Submit |
| Canonical | Deadline check, canonical command, external ID check | Submit |
| Recovery | Recover and check original request/Plan | Submit |
| Snapshot | Capture and materialize certified cohort snapshot | Submit |
| Validation | Prepare mutation, including blocking-pool queue | Submit |
| Admission | Admit request and recover exact retained Plan | Submit |
| Execute | Graph execution through returned decision/visibility | Submit |
| Decision | Target check, Begin, preparation, Decide and recovery | Execute |
| Prepare | One participant prepare attempt, including Prepared ACK | Decision |
| HistorySync | History status/pages/synchronization for prepare or catch-up | Prepare or Cohort |
| Cohort | Terminal proof, full-cohort catch-up, final evidence | Execute |
| Consume | Retained decision application loop for one member (possibly empty) | Cohort |
| Visibility | `prefix_terminal` evidence for one member | Cohort |

`Report.elapsed` spans Submit dispatch to return/drop. Parent durations include
child durations. **Do not sum slots as wall time.** HistorySync combines its two
call sites; counts are aggregated across participants and history pages are not
retained. Gaps include small local checks, record construction and instrumentation
work. These gateway-side phase spans do not attribute CPU vs I/O, RPC transport vs
remote authoritative validation/reducer/persistence, or individual member cost.

`Returned` means the local handler returned a Write reply, including Aborted and
`visible: false`. `Error` may leave an unknown durable outcome. `Interrupted`
means the future was dropped; it is not an abort or proof that nothing committed.
Use the normal original-ID/Plan recovery and response semantics. Detached blocking
snapshot/preparation work already allowed by the existing path may continue after
cancellation; an interrupted report measures only the observed wait.

## Bounds and compatibility

There are 13 fixed slots per attempt and at most 64 completed reports queued per
gateway. Existing connection admission bounds active attempts. Counters and
elapsed aggregates saturate; no per-event, per-page or per-participant vector is
retained. A full/disconnected receiver loses reports via `try_send` without
waiting, retrying, or changing the operation result. Missing reports are unknown,
not zero time. Existing request/workflow/snapshot/connection budgets are unchanged.

Disabled spans perform no diagnostic clock reads, allocation or locking. Enabled
attempts allocate one fixed accumulator; span exit briefly updates its mutex and
attempt exit tries the bounded channel. No observer callback or I/O runs in a
span. This is nonzero overhead and can consume existing deadlines, just like
other diagnostic work; there is no zero-overhead or deadline-invariance claim.
The success equivalence test prints disabled/enabled functional elapsed samples
without asserting timing thresholds. They are not a performance benchmark or a
causal estimate of instrumentation overhead.

Tests cover enabled/disabled success, exact retry identity, old-version reads,
identity mismatch, validation rejection, stale preparation rejection preserving
the original durable request and Pending status, explicit Abort, and terminal
retry. Cancellation at the existing queue boundary and full/disconnected sinks
exercise diagnostic lifetime and loss without relaxing write assertions. Real managed
RPC servers also cover remote enabled/disabled success, exact original-ID retry,
identity rejection and old-version reads. A bounded forwarding proxy holds the
first target lookup after actual durable admission; canceling that handler records
Interrupted and closes the reached phases, while the original request/Plan remains
recoverable and its retry commits without a new snapshot or admission. Existing
wire golden vectors remain unchanged.

The public gRPC queue regression holds one admitted vertex creation at its first
coordinator target lookup. Each waiting client confirms its ID is absent on a
fresh connection before submitting. The gRPC deadline watchdog can close an
entire physical connection, so each attempt uses its own channel. A create on
another shard and a create for the same vertex each exhaust their client budget.
Both reports contain one Queue call and zero calls to all later phases. After
the first write commits at V=1, both waiting IDs are absent, and retrying the
admitted ID returns its original decision. An explicit retry of the independent
create commits at V=2. The conflicting create fails validation. This same-build
comparison checks admission and recovery behavior under the existing submit mutex.

## Fixed reads while a decided write holds Submit (#127, #223)

```sh
cargo test --locked -p replicated-graph --test managed_process \
  -- --exact submit_queue::read_progress::retained_and_fresh_reads_during_decision_wait --nocapture
```

One Rust gRPC GatewayClient and its clones issue the original Submit, Status,
fixed opens and traversals against one gateway. Three local RocksDB processes
own the coordinator and two single-voter shards. Two test relays defer actual
successful replies in this order.

1. Hold the coordinator Commit for a shard 7 patch at ordinal 3. Status must
   report the matching transaction as committed with visibility still false.
   Open and check V2 as a control with only this reply held.
2. Hold shard 7's V2 snapshot reply to a new fixed open. A separate warmed
   client submits a shard 8 patch with a 500 ms budget. It must return Unknown,
   with only Queue recorded and its ID still absent. This client isolates
   deadline-driven connection closure. Both partitions remain queryable
   through the previously captured V2 while the two replies are held.
3. Release the snapshot first. Verify the entire new V2 result and reject a
   fresh V3 open before releasing Commit. The original call then returns
   visible V3. Explicitly resubmit the absent ID for V4 and replay the original
   ID. Check the exact V3, latest V4 and both retained V2 views.

Compare V2 opens before either hold, under Commit alone and with both holds.
Client timing surrounds the calls inside their tasks. The retained interval
includes two traversals, local checks and logging. Queue uses the
server report. Decision includes the Commit hold, which itself encloses the
snapshot hold and the waiter's deadline. These injected intervals overlap.
They demonstrate which operations can progress under controlled blocking.
They cannot quantify ordinary latency, storage cost or a speedup.

## Correlating participant PrepareRetained with durable writes

An operator-owned test can start a durable node with
`Node::start_durable_with_write_timing` and its own 64-record receiver.
Ordinary nodes do not read the diagnostic clock. Only completed Raft log
append and active-member apply database writes can produce samples. A full
or disconnected channel drops reports and counts loss. No command contents,
graph data, client IDs or transaction IDs are recorded.

Each batch carries its first and last full Raft log ID, actual entry count,
group, node and startup incarnation. Times are monotonic relative to the
local sink origin. Compare within one receiver and node incarnation only.
Write duration covers the RocksDB synchronous call; size is serialized batch
bytes. Member apply entry to database write includes verifying the archive,
reducing commands, and staging metadata. Time between append completion and
member apply entry remains unattributed. Reports exclude delivery and work
after the state database returns, and do not measure a device fsync separately.

The Linux process regression
`matches_prepare_append_and_apply_to_public_receipt` verifies the original
public gRPC receipt against the exact PrepareRetained entry in the reopened
participant log. It accepts a timing pair only for two successful singleton
batches at that same log ID, from the independently observed leader instance,
with no dropped reports. A shared write batch must be reported as a whole;
it cannot supply a per-command duration. The fixture uses single voters.

### Inside the member apply batch

With the same opt-in sink, successful and failed state database calls carry
three additional monotonic marks. They split the existing `apply_prewrite_ns`
interval into four consecutive parts. They exclude the synchronous state
database write itself. The process test prints these durations per matched
singleton PrepareRetained entry.

| Duration | Work included |
| --- | --- |
| `archive_ns` | Apply entry, first-command inspection and member archive verification |
| `tail_setup_ns` | Checkpoint tail projection and checks, overlay and batch setup |
| `entries_ns` | Entire entry loop including reduction and result collection |
| `stage_ns` | Candidate validation, ledger and metadata staging, batch finalization and write setup |

Use the original total or its breakdown once. These are elapsed times including
scheduling and any local reads. The three marks above and two ledger walk
marks below cost five extra clock reads per completed batch. They do not
isolate CPU, queueing, fsync or publication.
A failure before the database call produces no write report. Appends and
older JSON samples have no `apply_marks` and cannot supply this breakdown.
The optional field extends the in-process Rust report, so literal constructors
must supply it. The protocol and stored records are unchanged.

```sh
cargo test --locked -p replicated-graph --test managed_process \
  managed_storage_timing::matches_prepare_append_and_apply_to_public_receipt \
  -- --ignored --exact --nocapture --test-threads=1
```

### Member ledger walk within archive verification

In the four singleton samples from [#552](https://github.com/ashione/VelaGraph/pull/552),
the archive interval accounted for 63.5–78.3% of pre-write elapsed time.
The same opt-in diagnostic now brackets the existing member ledger walk
with two more monotonic clock reads per batch. It does not start an extra
scan. Use the process command above and read each `prepare-storage` line.

| Part of `archive_ns` | Work included |
| --- | --- |
| `before_walk_ns` | Apply entry, command inspection, snapshot and checkpoint checks, decision iterator setup |
| `ledger_walk_ns` | Ledger scan, decoding, canonical checks and hashing, including projections, decision checks and tail collection inside the callback |
| `after_walk_ns` | Projection and decision completion, terminal tail validation and return to member apply |

The three parts sum to `archive_ns`. Do not add them to that parent or to
`apply_prewrite_ns`. They include scheduling and cannot isolate CPU, physical
I/O or individual callbacks. `apply.apply_marks.ledger_walk` also carries
the verified prior prefix's event and segment counts and encoded ledger
key/value bytes. These describe the input to one batch, regardless of its
entry count. In this serial fixture the event count must match the exact
PrepareRetained cut reopened from disk. Concurrent workloads can have later
local history.

Older JSON lacking the optional walk decodes with unknown timing. Rust
`ApplyMarks` literals need `ledger_walk: None` when no observation exists.
Loss, failed verification and missing evidence cannot supply a breakdown.
The 64-report limit is unchanged. Only successful, matched singleton calls
are used in this comparison. No report is emitted per event or per segment.

### Counting ledger bytes without a temporary vector

The ledger size pass uses the same bounded JSON counter as journal history.
Previously it encoded each command into a temporary vector just to obtain its
length. This removes that allocation at each ledger sizing site, including
tail checks and staging. The counter enforces the 2 MiB command limit while
counting. Row admission keeps its 32-event, 4 MiB and lifetime checks.

The raw walk still serializes the command again into the exact-size buffer
used for hashing. It independently rejects both short and long encodings.
Canonical row comparison, complete hash-chain verification and semantic replay
are unchanged. No bytes or verdicts are cached across reads. The walk timer
includes all of this scan's callbacks, so changes in that interval alone
cannot quantify allocation cost or predict throughput.

### Paired cost of the durable observer

Run this optional comparison from a clean checkout on one host. Set
`TMPDIR` to a writable directory on the filesystem being measured. Record
its filesystem type, build profile and the SHA-256 of the test executable
shown by Cargo. The same executable runs the parent and all three children.

```sh
cargo test --locked -p replicated-graph --test managed_process \
  managed_storage_timing::paired_durable_observer_overhead \
  -- --ignored --exact --nocapture --test-threads=1
```

A disables durable timing and B enables it on the coordinator and both
participants. Gateway phase reporting stays off. Exclude the two marked
warmups (A, B), then pair adjacent fresh cohorts in ABBA and BAAB order.
Each cohort uses three single-voter RocksDB processes, checks V0 and drains
startup reports before sending four sequential public gRPC calls. In each
`cohort` record compare the two positions in `submit_ns` separately, then
`retry_ns` and `reject_ns`. Compute B minus A within each pair. Keep the
signs and spread. Four pairs per run characterize local variability only.

Each interval runs from the client request through the decoded reply or
error. The first two writes must be visible at ordinals 1 and 2. Retrying
the first ID must reproduce its full receipt. Changing the vertex under
that ID must return Identity. Status must still match, latest must be V2,
and the retained V0, fixed V1 and fixed V2 must read correctly on both shards.
Point reads and full vertex label traversals run outside the timed calls.
The disk and singleton checks above apply to each cohort. Only use a
complete passing run. Process counters bracket the four calls together
and include concurrent work. Missing counters are unknown. Report counts
cover the interval between drains, including readback. This comparison
measures enabling the whole durable observer, including the apply marks.
It cannot isolate the cost of a single clock read or predict production
throughput.

## Lifecycle attribution

The existing release lifecycle runner explicitly sets
`BYTE_BOUND_PROCESS_ATTRIBUTION=1`. The test harness then selects the timing
binding. Other harness invocations and production bindings remain disabled unless
explicitly selected. Correctness gates still independently require the exact
release test, all 1,025 writes, immutable proofs/original Plans, every durable
pending/verified checkpoint, ACK-loss recovery and all snapshot restores.
No diagnostic output can turn an incomplete lifecycle into a pass.

The harness drains at most the 64-report queue capacity per observation and
retains only 13 cumulative phase slots plus Returned/Error/Interrupted totals.
It emits JSON lines prefixed `byte-bound lifecycle attribution:` to the already
retained `test.stderr`, at the existing write milestones and before/after recovery
boundaries. Reports retain the original source/ELF hashes, fixture-owner PID,
attempt-local sequence, elapsed time, verified ordinal and stage. Aggregate
reports do not retain per-request IDs, Plans, graph values or error strings.
Counters restart with each fixture attempt; never add snapshots of cumulative
counters together or sum nested phases as wall time. Dropped, disconnected or
unobserved reports remain **unknown**, not zero and not successful operations.
On error/cancellation, a final best-effort record is marked incomplete and omits
process samples rather than reading potentially stale PIDs. Hard process death
can prevent that record entirely.

At each explicit observation, the fixture reads only its owner and three owned
child PIDs, each through at most two 16 KiB Linux `/proc` files. `stat` supplies
process start ticks, user/system CPU ticks and current resident pages; `io`
supplies character and storage-byte counters. Parse, permission, platform and
missing-file failures are JSON null, independently for CPU/memory and I/O. The
runner records OS/architecture, logical CPU count, clock ticks/second and page
bytes in its existing `execution.json`. Compare deltas only within the same run,
PID and start-ticks identity. Restarts create new identities; pre/post samples
do not account for the unsampled shutdown/startup intervals. These are sampled
counters, not peaks, fsync counts, disk latency, per-operation causal attribution,
CPU-model identification or cgroup throttling measurements. The shared parent
also runs the test runtime; its counters include fixture and diagnostic work.
Ordinary tests can run concurrently, so their parent counters include other tests.

The existing unignored `byte_bound_independent_processes_small_lifecycle_recovery`
case executes the same complete small recovery contract with diagnostics disabled
then enabled, inside one original 240-second total budget. It does not add a
concurrent fixture or change default test parallelism. Both modes preserve
original-ID retries and rejected changed requests; the enabled mode checks all
17 actual Submit reports without timing thresholds. Its explicitly unrecorded source/ELF
labels are not a release acceptance identity. Parser and aggregation tests cover
missing/malformed/oversized input, command names containing parentheses, wrong
PIDs, duplicate I/O fields, completion types and repeated drains.

Instrumentation and resource sampling have nonzero cost and consume the existing
budgets. No causal overhead estimate or speedup is claimed. Remote authoritative
verification/reducer/persistence subphases, controlled overhead measurements and
an evidence-backed duplicate-work optimization remain follow-up work. #127 stays
open; this is attribution support, not a performance or HA milestone.

## Opt-in controlled lifecycle comparison

The v0.0.3 measurement prerequisite can proceed independently of v0.0.1 release
integration. `python3 scripts/managed_timing_compare.py --output /new/evidence/dir`
builds the locked optimized `managed_process` test, selects its exact Cargo
artifact and runs only the ignored `managed_diagnostics_controlled_comparison`.
Only the fast Python evidence-validator tests run in ordinary CI; the long
comparison remains opt-in and is not added to each PR.

The experiment reuses **all** small-lifecycle correctness checks above, including
original IDs, rejected changed requests, old views, lost ACK, reopen and three
roles' snapshot restore. Two unmeasured warmups exercise disabled/enabled modes.
Eight fresh sequential lifecycles then follow disabled/enabled/enabled/disabled,
followed by the reverse block. Every lifecycle keeps its existing 240-second
budget. A failure stops the comparison; no successful comparison record is
emitted. The runner has a 2,500-second outer bound and refuses an existing output
directory. It records complete source manifests and the test binary hash before
and after the run; changed identity, wrong/skipped test, incomplete samples or
failed assertions cannot produce a complete comparison.

`comparison.json` retains each raw lifecycle duration, mode medians and the two
balanced blocks' enabled-minus-disabled means/ratios. The measurement includes
startup, writes, verification, shutdown/reopen and restore. It is **not** a pure
instrumentation-cost estimate, a per-Submit latency, remote subphase attribution
or an optimization result. Sequential order balancing reduces but cannot remove
cache/scheduler/host contention effects; two blocks/four samples per mode provide
no statistically certified threshold. Negative differences remain raw evidence,
not a claim that diagnostics improve performance. Missing reports remain unknown.
No timing threshold makes correctness pass or fail, and this comparison does not
replace full CoreHR/1025 release acceptance. #127 remains open for remote
subphases and evidence-backed optimization; #223 still requires its own concurrency
design, independent tests and review.

## Comparing disjoint writes with same-vertex writes (#223)

Run the opt-in fixture on an idle host. Keep the commit, Rust toolchain, test
profile, executable hash and runner description with the four output lines.

```sh
cargo test --locked -p replicated-graph --lib public_submit_partition_contention_comparison -- --ignored --nocapture --test-threads=1
```

Each trial starts a fresh gateway, coordinator and two single-member participant
groups in one process. The generated public gRPC client and the managed backend
RPCs use loopback. Two seed creates establish identical starting state and warm
the client channel. The timed window then submits 16 pairs, with both requests
in each pair in flight together. Every request has its own external ID and
sets the same property to a distinct integer. Disjoint pairs target one vertex
per partition. Conflicting pairs target the same vertex, alternating partitions
between pairs. Each trial sends 16 patches to each partition. The order is
disjoint, conflicting, conflicting, disjoint.

Each line reports visible commits per second over the client-side window and
per-request server durations in microseconds (nearest-rank p50/p95/p99).
`queue_us` is the Submit mutex wait. `post_queue_us` is handler elapsed time
minus that wait. Snapshot, admission and execute are included in the latter.
The client window excludes setup and readback. With 32 observations per trial,
p99 is the maximum. A deadline, other error, missing report, noncontiguous
ordinal or incorrect fixed-version read fails the comparison. Both partitions
are checked after every committed patch at its exact version. The output
characterizes this two-in-flight fixture with timing enabled; production
throughput, remote CPU/I/O attribution and scheduling changes remain open.

## Paired public Submit and original-ID retry (#127)

Use a quiet Linux host and a fresh output directory outside the checkout.
This ignored test uses one test executable for the client, gateway and all
three child roles. Record the Git tree, Cargo profile, executable SHA-256,
CPU tick frequency, page size and filesystem behind `TMPDIR` with the output.

```sh
cargo test --locked -p replicated-graph --test managed_process \
  submit_overhead::paired_submit_overhead -- --exact --ignored --nocapture --test-threads=1
```

A disables gateway phase timing and B enables it. After an excluded A and B,
eight independent trials run sequentially in ABBA then BAAB order. Each starts
three fresh single-voter RocksDB groups (coordinator 9 and partitions 7 and 8,
LegacyCountV1) with loopback gRPC. Two seed creates warm the public client and
establish V2. Four serial marker patches alternate partitions. Each is followed
immediately by the identical Submit on the same client, under the same 15 s
per-call budget. No concurrent workload or background sampler is added.

Only a complete run emits `paired_submit: ` JSON. In each sample, group the
eight `calls` by `retry` and take the mean of the four `wall_ns` values per
group. Compare B minus A in adjacent pairs and report both block differences
alongside the raw spread. Each interval covers one client request through
decoded response. Enabled `handler_ns` is nested. Disabled samples have no
receiver and report null. Resource counters bracket all eight calls together
and follow the owned-process rules above. They include fixture work. The
owner runs both client and gateway.

Outside those intervals the test checks exact Status receipts, distinct
transactions, a rejected changed command, both partitions at V2 through V6
and the fresh latest version. It compares outcomes across trials after
checking run-local transaction IDs and session identities within each trial.
Enabled runs also require the measured reports in order and check that the
retry skips snapshot, validation and admission. Startup, readback, report
draining and the rejected command are excluded from the latency comparison.
Four pairs on a shared host cannot isolate scheduler and storage noise. Keep
negative deltas and avoid inferring throughput or a performance threshold.

## Completed concurrent retries and disjoint writes (#127, #223)

```sh
cargo test --locked -p replicated-graph --test managed_process \
  submit_queue::completed::completed_waiters -- --ignored --exact --nocapture --test-threads=1
```

Keep the test ELF digest with each run. The client and gateway share the
parent process. The coordinator and two single-voter RocksDB shards run as
three children of the same executable. Two public gRPC clients warm separate
channels with the seed writes. Gateway timing stays enabled.

Every round makes three Submit calls. X patches shard 7, Y patches shard 8
and the third operation repeats X with its original ID. Pair X with either
the identical command or Y and send the remaining call alone afterwards.
Alternate the pairing over four rounds and invert it at the same history
depths on a fresh cohort. Check the full replay receipt, Status, contiguous
visible ordinals, both partitions at each step and a held V2. A successful
run prints eight `submit_pair:` JSON records.

- `client_windows_ns` lists left, right and serial request intervals from
  one round-local clock. Check `overlap_ns` before attributing overlap.
  Client overlap alone does not prove server contention.
- `pair_first` and `pair_second` use actual admission versus Plan recovery
  for identical IDs, and committed ordinal for distinct IDs. Neither
  arrival order nor a particular winning client is assumed. Identical IDs
  cannot map an individual handler back to a particular client window.
- Compare `queue_ns` (mutex wait including scheduling) with
  `measured_in_lock_ns` (the six non-overlapping phases from Canonical
  through Execute). Execute includes its descendants. `post_queue_ns` is
  handler elapsed less Queue and also includes uninstrumented gaps.
  Skipped phases on replay have zero calls. The serial sample follows
  the pair at a different history depth and provides context only.

There is no artificial stall, throughput target or scheduling change.
These samples characterize successful calls on one host. They do not
estimate production speedup or separate remote CPU from I/O.
