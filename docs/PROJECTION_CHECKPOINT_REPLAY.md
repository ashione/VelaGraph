# Bootstrapping ordered projections from a checkpoint

One builder reads a frozen input, builds a projection database and uploads its
native RocksDB checkpoint once. Each serving replica restores a private writable
copy and catches up with the same retained source that defined the input cut.
The public Rust interfaces are `ordered_projection::replay` in `velagraph`
and the projection checkpoint reader and writer in `checkpoint-object-store`.

## Builder and source contract

1. Obtain a consistent frozen input and its inclusive source position for each
   projection. Bind a stable source incarnation, pair and view to each position.
   An offset sampled after an independent scan can skip updates. If the source
   cannot associate its full input with exact positions, it needs a snapshot
   fence or a snapshot-plus-log mechanism first.
2. Call `ReplayBuilder::create` in a new working directory with the entire
   partition roster. Append bounded batches from that frozen input. Call
   `finish_partition` only after successfully exhausting each input, including
   empty inputs. Source adapters own completeness checks.
3. Call `checkpoint(stage.join("db"))`. Keep that directory immutable. Upload
   the containing stage with `ProjectionCheckpointStore::upload`. The backend
   must implement verified atomic object creation. Publication returns an
   immutable receipt identifying the manifest and its SHA-256. Distribute that
   receipt using the deployment's existing release mechanism.
4. Retain every subsequent change until replicas can bootstrap. An event has
   an inclusive position, its exact predecessor and one complete row-change
   batch within the projection write limits. Sparse offsets are supported.
   A log reset or repartitioning requires a new incarnation and baseline.
   Each pair/view has its own ordered stream. An application requiring atomic
   changes across streams needs a separate coordination protocol.

For a single pair/view, `checkpoint_partition_snapshot` binds the configured
partition to one `FrozenPartitionSnapshot`. Its opening position is the last
complete source transaction included by the frozen scan. The adapter emits
bounded batches of full rows in strictly increasing row-ID order. On successful
exhaustion it supplies a `SnapshotSeal` with the same position and an independent
count of the projected rows at that cut. A mismatched seal, invalid batch,
source error or observed cancellation before checkpointing leaves no validated
baseline. Retry with a fresh working directory. A zero-row scan still needs
a matching seal. Replay the first complete transaction whose predecessor is
the returned cut using the existing replica API.

The adapter owns the connection or snapshot fence, source incarnation, stable
mapping and count. A row count cannot detect a substituted row or prove that an
implementation used one database snapshot. The InnoDB fixture reads the opening and closing binlog coordinates, ordered
rows and independent count from one MariaDB snapshot. Its test client seals a
native checkpoint, opens a private replica, and applies two decoded two-row
transactions separated by a binlog rotation. The fixture maps each account ID
to a row with its amount as the single entry ID. It packs the six-digit binlog
file number and 32-bit byte position into an ordered offset for that disposable
source incarnation. Reopened reads check the physical build, cursor, partition
version and values against SQL. A missing successor keeps the new read pending.
See the [command in the release plan](RELEASE_PLAN.md). Continuous CDC
and an atomic switch of the active graph generation remain open in #354.

## Restoring, admitting reads and continuing updates

Use `ProjectionCheckpointReader::download` with a read-only backend to restore
the configured receipt to a fresh directory. The transport checks
each chunk and file before publishing the complete directory at `ready/db`.
A failed download can be retried into another directory. Open the published
database with `ReplayReplica::open`. A restart with an intact writable copy
can open it directly and skip downloading.

The host implements `ReplaySource::watermarks` with a fresh authoritative
sample covering the full expected roster. `next_after` reads the first retained
event after a supplied durable position. It must surface retention gaps and
source errors, and use bounded I/O. Both calls run synchronously on the
caller's worker. Follow the adapter's retry/backoff policy while catching up.

Call `catch_up` with a positive per-partition batch limit and an execution
deadline. Startup polls only partitions below their sampled targets and stops
polling each partition at its target or batch limit. After interruption, the
next round resumes the rotation at the following partition. This scheduling
position is local to the open replica. Each round returns a read handle only when every
durable position covers the sampled watermark. An empty poll alone cannot
open the gate. Use the admitted handle for point reads, membership and paged
ordered scans. Continue calling `poll` on the same source for live changes.
Keep pagination cursors within the same checkpoint lineage. Discard them when
switching to an independently rebuilt baseline, which can reuse local version
numbers for different rows. Acknowledge upstream only after the local apply
succeeds. Projection rows,
their published version and the source cursor share one synchronous WriteBatch.

Admission describes one sampled barrier. The source can advance immediately
afterwards. For continuing freshness requirements the host must monitor lag,
recheck admission and withdraw traffic on prolonged lag or source failure.
An open replica remembers observed watermarks for each partition. A later
sample cannot lower the position required for admission. Reopening the database
requires a new authoritative sample. A permanent gap in
retained history requires a newer complete baseline.

### Reproducing a gap with a retained successor

```sh
cargo test --locked -p replicated-graph --features projection-restore --lib \
  managed_gateway::tests::projection::gap::retained_successor_cannot_skip_a_missing_middle_event \
  -- --exact --nocapture
```

The test restores two copies of one local checkpoint at 41. The candidate
applies 51, then sees the event at 94 while its declared predecessor 68 is
missing. The existing fixed gRPC binding can still serve 51. ObserveBatch
returns Pending without rows at 68 and 94. After the listener and database
close, a fresh open must still refuse admission at 94. Supplying the original
missing event allows replay to resume. The test checks the entire row ID
set and the values at time zero against independent expectations on both
copies before redelivering the original events to the candidate.

The synthetic log uses immutable partition positions as event identities.
Sparse offsets alone do not indicate loss. The predecessor link exposes the
gap. This test covers one projection partition and its native version.
It does not certify offset reuse with a different payload, a managed Submit
request ID, a published graph version or a global ingestion position.

## Checking visibility of a submitted source event

After full-roster admission, `ServingProjection::queryable_position(part, control)`
returns the inclusive applied source position and the queryable version of that
pair/view from one RocksDB snapshot. A source watermark ahead of replay never
advances the reported position. Sparse offsets and nonempty baseline builds can
give the source offset and the projection version different numeric values.

For a submitted event, pass its original `Position` to
`point_at_least(position, time, id, control)`. The call returns `Ok(None)` while
the applied cursor is below the requested offset. Once it is covered, the call
reads the row at the exact version sampled with that cursor. A missing or
deleted row gives `Ok(Some(PointRead { version, ids: None }))`. An unknown
partition or different source incarnation is an error. The caller may poll
again under its execution budget.

When a host can route later calls to a rebuilt database, pin
`ServingProjection::lineage()` when selecting the original build. Keep that
opaque identity with the submitted position and pass both to
`point_at_least_in_lineage` on each attempt. A different build returns an
error even when the source, partition, offset and projection version match.
Only a matching build can report a pending floor or return row data.

To check a batch spanning several pair/views in one replica, pass the pinned
lineage and one inclusive floor per affected partition to
`queryable_batch_at_least`. Supply the complete list for the batch. The call
samples one RocksDB snapshot and returns `Ok(None)` while any floor is
pending. On success, the report contains the lineage and each partition's
actual applied position and queryable version in caller order. Applied positions
can exceed the requested floors. Empty or duplicate requests, unknown source
partitions and a different build are errors even when another floor is pending.

This status covers independent replay streams on one physical build. A row on
one stream can already be visible while the batch check is pending. Atomic
cross-stream writes and graph-wide generation publication require coordination.

The identity comes from the persisted RocksDB database ID. Checkpoint copies
of one build share it across restore and reopen. Independent builds start in
fresh directories. Replicas of a build must follow the same immutable source
log. The token identifies one physical projection lineage. Graph-wide generation
publication, verifying the object-store receipt, and admission against fresh
watermarks are separate operations.

For a row and its publication status in one call, use
`observe_point_at_least_in_lineage(expected, minimum, time, id, control)` on
the admitted Rust handle. The response identifies the selected build and
reports the partition's inclusive applied offset and queryable version. Both
come from the same RocksDB snapshot used for the row lookup. While the
minimum is pending, the response contains the actual local position and
`row: None`. Once covered, `row: Some(PointRead { ids: None, .. })` identifies
a missing or deleted row. The reported offset can exceed the requested floor.
A different build is an error in either case.

A Rust host that already knows which build serves a graph generation can use
`ReplayReplica::admit_owned` on its shared replica. Admission samples the
host's replay source. Give the resulting handle and the expected
`ProjectionTarget` to `routing::projection::ProjectionBinding::new`. The
binding checks the build and partition before use. Its `observe_point` method
checks the caller's full target on every request and returns the graph and
generation with the native point observation. The host owns the association
and must stop dispatching new reads to a binding it has withdrawn. The
host supplies the publication record and a retained replay source.

With the replicated-graph `projection-restore` feature, a trusted publisher can
pin `ReplayBuilder::lineage()` with its graph, logical generation, partition,
baseline cut, member name and the receipt returned by `upload_set`. Pass these
as a `PublishedProjection` to `restore` with a read-only checkpoint reader, a
fresh destination and the host's retained replay source. Restoration verifies
the exact one-member roster, native baseline and physical build. Call `admit`
to obtain a binding, or `poll` to apply one event and then retry admission.
The configured cut is checked against the receipt; subsequent queryable
positions come from the replica. See the [managed gRPC contract](PUBLIC_GRPC_SERVICE.md#ordered-projection-point-reads)
for serving that binding. An embedding host must supply its publication record and
replay source. The standalone managed CLI does not configure them.

### Single-partition network acceptance (#362)

Run the receipt-backed loopback test with:

```sh
cargo test --locked -p replicated-graph --features projection-restore --lib managed_gateway::tests::projection::grpc_reads_the_bound_restored_copy_at_its_own_applied_position -- --exact
```

Two managed listeners expose distinct RocksDB replicas restored from the same
verified checkpoint. Both serve graph 7, generation 3. With a minimum offset
of 44, the lagging replica reports Pending at 41/version 1. The other reports
row 0 containing ID 200 at 44/version 2. Once the first copy replays the
retained event, its original client sees the same result. The test uses a
local object store and an isolated single-event source.

### Standard launcher for sealed baselines

The default `graph-service` binary supports an explicit two-checkpoint configuration. It validates the native baseline and selects the published build per point request. This path serves preinstalled files in read-only mode. Configuration, restart behavior and field definitions are in the [service CLI guide](PUBLIC_SERVICE_CLI.md#serving-sealed-projection-checkpoints).

```sh
cargo test --locked -p replicated-graph --test public_service_process publication_guard::published_release_guards_delayed_http_batch_and_original_receipt -- --exact --nocapture
```

### Independent managed process and cold restart

Run the parent client and its private loopback service child with:

```sh
cargo test --locked -p replicated-graph --features projection-restore --lib managed_gateway::tests::local_tests::http_directory::projection_process::receipt_gates_process_listener_and_cold_restart -- --exact --nocapture
```

The child reads a pinned publication and a separate, bounded single-transaction
fixture file. It verifies the checkpoint set and opens a private RocksDB copy.
The parent probes the configured TCP address while the child waits before
replay. The listener opens only after local replay and admission. A bad
receipt or foreign build exits before binding, including when a failed build
check has already left a downloaded `ready/` directory.

The parent reads both updated balances over gRPC, kills the serving process,
and starts a new process on the same address. Each boot restores to a fresh
directory from the same immutable receipt and replays the retained event.
Replies must match across boots, including the target, both rows, applied
offset and partition version. Directory `GetVertex` on that listener uses
its own D3 data for a hit and a miss. This fixture exercises a synthetic
retained transaction. The separate InnoDB probe verifies decoding live
MariaDB binlog input. The standalone CLI still needs a host publication and
source configuration before it can expose this projection service.

### Reconnect after receipt and before graph application

A single-partition regression restores the candidate checkpoint at 40, persists transaction 41,
and interrupts a synthetic source after it returns transaction 42.
The candidate replica reopens its RocksDB at 41. A replacement missing transaction 42
withholds admission, and a transaction from a different source identity is rejected.
The published generation continues serving its original row and reports Pending at floor 42.
A replacement with the retained transaction resumes at 41. After another reopen and duplicate
delivery, both updated rows are visible through managed gRPC at offset 42, partition version 3.

```sh
cargo test --locked -p replicated-graph --features projection-restore --lib managed_gateway::tests::projection::source_resume::reconnect_uses_applied_transaction_before_admitting_shadow -- --exact --nocapture
```

The source fixture maps one untagged source UUID and a contiguous transaction sequence to
a partition and offset. Both listeners are bound explicitly. Oracle MySQL auto-positioning,
GTID set comparison and atomic switching of a shared endpoint remain outside this test.

### Shared managed route during a generation switch

A caller can publish the active generation, complete source cut, mapping version and
certified graph version in one managed route vertex using `PatchVertexIf`. A reader
looks up the tuple and opens its exact graph version on the same managed gRPC endpoint.
The host supplies the trusted graph, source identity and physical build for verification.

The regression restores one source partition from its receipt, verifies both row
images at the exact cut and the same projection partition version, and compares them
with managed data on graph shards 7 and 8. It keeps the old route for pending progress,
an incorrect source identity, a mismatched graph image, and a fresh comparison that
observes a later cut. Publication uses the previously verified immutable graph version
and compares all fields of the expected active tuple. One session stays open across
publication. A second reader pauses between route resolution and exact-version open.
Both read the old cross-shard path after publication. A fresh reader gets the new path.
Later writes give both raw latest reads different values and remove the paths.

```sh
cargo test --locked -p replicated-graph --features projection-restore --lib managed_gateway::tests::cutover_tests::shared::shared_route_pins_complete_cross_shard_generations -- --exact --nocapture
```

This exercises the caller-managed route convention with synthetic inputs and one
source partition. Managed data for each mapping is prepared by the fixture. Automatic
routing of unqualified queries, publication across independent source partitions and
Oracle MySQL capture require separate integration.

### Joint publication for a fixed pair of source partitions

The local regression uses two synthetic retained histories with distinct source
incarnations, partition keys, and offsets. One native projection replica replays
both. After reopening its RocksDB, it has applied A=101 and B=8. The source
advertises B=9, and the candidate graph already contains both correct amounts.
The managed route continues to serve G3 until B's event is durable and both
source rows match the candidate's exact graph version on shards 7 and 8.

The host samples both positions on one native snapshot, then requires each
point observation to match its sampled identity, exact offset and partition
version. A same-value B transaction advances 9 to 10 between sampling and
verification. A fresh comparison rejects the old proof. Advancing only B on
the active route also rejects an already prepared conditional write. After
revalidation, the new and retained sessions read their respective cross-shard
paths through the same managed query client.

```sh
cargo test --locked -p replicated-graph --features projection-restore --lib managed_gateway::tests::cutover_tests::shared::vector::joint_frontier_requires_both_source_partitions -- --exact --nocapture
```

The source proof uses the Rust replay API. The caller encodes a fixed-order
vector and route metadata into one test-owned vertex property and uses the
existing gRPC conditional write. The public projection service binds one
partition per target. A production roster, vector publication API and Oracle
MySQL source capture remain open. This fixture
prepares the managed graph images and runs on one host.

### Recovering a caller's verified publication after process exit

The `recover_publication` example resumes one saved conditional write to a local
managed gateway. Before first dispatch, the publisher must durably save its verified
intent. The JSON fields are `endpoint` (loopback socket address), `binding` (the
complete managed `Binding`), `external_id` (the original 16 bytes), `vertex`
(partition and ID of the route vertex), and the exact `expected_release` and
`next_release` strings for the vertex's `release` property. Preserve these strings
byte-for-byte. The example relies on the host to certify the source frontier,
mapping and graph version, and to avoid reusing an old release tuple after it
has been superseded. Its local intent reader accepts files up to 64 KiB.

```sh
cargo run --locked -p replicated-graph --example recover_publication -- path/to/intent.json
```

The client first asks `Status` for the original ID and mutation under the saved
binding. On `Absent` it resends the same conditional write within the remaining
call budget. A delayed original submission can still arrive. The gateway handles
both using the same ID. A visible commit prints the original JSON write receipt
and exits successfully, even if another publication has since advanced the route.
Pending, aborted, not-yet-visible and failed calls produce no success receipt.
A failed precondition requires reconciliation with the active release. The host
can save a successful receipt in a separate synced file. Seeing the desired
route under another writer's ID is insufficient evidence of a commit.

The Unix regression terminates one publisher process after syncing its intent
and a second after the server returns a visible commit, before a local receipt
is saved. It uses the built example in a fresh process, inspects the original
transaction and checks both pinned and fresh cross-shard reads. It also checks
that recovery of an admitted pending publication leaves the decision untouched.
The gateway and its storage stay up during this test. An automated publisher
journal, host power loss, automated rollback and Oracle MySQL failover require separate
validation.

The opt-in projection regression exercises a caller-managed rollback through the
same gRPC gateway. A synthetic source commits a changed amount after the
forward switch. The retained build must replay the new offset, verify the actual
data at its updated graph version under its own mapping, and conditionally
replace the full current release. A rollback prepared before the active
release advances fails its compare-and-set. Readers pinned before the update
keep their original values. This fixture uses two independent local RocksDB
builds and explicitly maintains the images. Production replay scheduling,
retention and rollback orchestration remain open. This acceptance covers an
update already visible through the active release. The controlled-source comparison below exercises the interval before
the active release advances.

```sh
cargo test --locked -p replicated-graph --features projection-restore --lib rollback_preserves_post_switch_update -- --nocapture
```

### Source committed before route publication

A release-only conditional write checks graph state. When SQL has committed but
the active release still points to its previous source cut, that same condition
can succeed. The two-account regression exercises this control on a second
route vertex. Its guarded caller holds a source transaction, reads both
mapped rows and their commit position, verifies the proposed immutable graph
version and the active cut, and submits the conditional release over gRPC
only when they match. Existing graph sessions remain pinned throughout.
The InnoDB job runs this comparison with a disposable MariaDB server and
decodes the committed two-row binlog transaction. A local SQLite variant
uses a logical position advanced by the fixture in the same transaction.

The guard temporarily excludes writers to these two fixture rows. The check
assumes an intact source session and a single source incarnation. It is an
acceptance fixture, not a production rollback API. In particular there is no
atomic handoff between an independently writable SQL source and a raw graph
Submit. Production coordination that permits ongoing capture, source-session
loss during submission, rebuild scheduling and retention still need integration.

The companion queued-writer test starts an independent SQL connection during each
of three guarded gRPC attempts. InnoDB must report the matching waiter and
blocking guard connection before the attempt proceeds. The attempts exercise
a failed graph precondition, an expired queued Submit, and a visible rollback.
Each time the writer commits two transfers back to back after release without
waiting for graph publication. The reader verifies each source cut in order,
including both balances and the cross-shard path, and rechecks earlier sessions.
The timeout case also checks the original ID remains absent and the SQL writer
commits before the gateway mutex is released. The log includes SQL lock and
release timings, graph queue time, binlog receipts and graph receipts. These
measurements cover this fixed two-account workload and a live guard connection.

### Linux InnoDB capture and managed read

The snapshot and replay stages use one disposable MariaDB instance. The
rollback-window comparison starts a separate instance and records its own log.
After shutdown it retains the two raw binlogs, the sealed RocksDB checkpoint,
the source incarnation, the opening and closing SQL cuts, ordered SQL rows,
both GTID/XID receipts and a SHA-256 inventory in the run artifact.
The decoder stops at the selected transaction's XID, even when later events
exist in the retained file. The artifact also includes the offline import and
managed gRPC log when those steps succeed.

To repeat the import from the downloaded artifact, set `VELA_INNODB_IMPORT` to
a fresh directory containing its `archive/` subdirectory. Use the workflow's
MariaDB tools and PyMySQL on Linux, then run from this checkout:

```sh
python3 scripts/probe_innodb_managed.py "$VELA_INNODB_IMPORT/archive" "$VELA_INNODB_IMPORT/import.json"
export VELA_INNODB_IMPORT
case_name=managed_gateway::tests::local_tests::http_directory::projection_process::innodb::managed_source_archive
cargo test --locked -p replicated-graph --features projection-restore --lib "$case_name" -- --ignored --exact --nocapture
```

The importer verifies the inventory and decodes the same raw bytes twice. A
temporary archive containing only the predecessor must yield the first commit
and explicitly fail decoding the second. One host receives that verified
prefix. Its client reads the first two SQL values and observes a pending result
at the second commit floor. The first host samples the last decodable commit as
its startup watermark. A fresh host receives both complete transactions
from the same checkpoint. Its client checks both SQL values, physical identity,
partition version, filename and byte position. Both hosts use loopback.

### Managed storage process restart during archive replay (#366)

With the same disposable fixture archive and `mariadb-binlog`:

```sh
export VELA_BINLOG_ARCHIVE=/path/to/archive
case_name=managed_gateway::tests::cutover_tests::shared::archive_ack::storage_process_death_matches_uninterrupted_ingestion
cargo test --locked -p replicated-graph --features projection-restore --lib "$case_name" -- --ignored --exact --nocapture
```

An uninterrupted and a faulted run start from the same stopped fixture
state. In the faulted run the supervisor terminates the consumer after
the first shard's visible commit, then explicitly kills the separate
process hosting the managed listeners and durable coordinator/shard
stores. It repeats after both shard commits but before the source cursor
moves. Each new process reopens the same RocksDB directories, not a
newly seeded copy. The source cursor still identifies the first binlog
commit. Retries of an already-applied shard must return its original
transaction and ordinal, not add another write.

On the first cold reopen, a negative control supplies a separate cursor
containing the uninterrupted run's end position for the same dataset and
transaction. Only shard 7 has committed. The retained delivery check must
identify its original receipt and the absent shard 8 request, then stop.
Both cursor files, the partial graph and the old public release stay unchanged.
The supervisor resumes from the original predecessor cursor. This tests
an intentionally mismatched recovery input, not a cursor produced by the crash.

On the second cold reopen both shard commits are durable. The cursor
still points to the predecessor. A negative control changes only the
destination marker vertex for shard 8 (`--second-marker`), keeping the
archive, dataset and external IDs fixed. The first HTTP submission must
return the original shard 7 receipt. The second must return HTTP 409
`identity_mismatch`. The consumer stops without acknowledging the
transaction. The supervisor checks the cursor bytes, full recovered
contents and old release before retrying with the original mapping.
The gateway checks command identity. The supervisor decides when to
publish, and the gateway does not certify a source mapping.

The third storage process dies after the consumer has synced the new cursor
and its parent directory, before the caller publishes. The fourth process
opens the old release and checks the recovered data against the uninterrupted
run before any duplicate. The fixture's `--redeliver-applied` mode requires
the durable end position, decodes the retained transaction from its original
predecessor and checks both HTTP write statuses before either resubmission.
A missing successor or a different dataset with the same end position stops
the caller here. The valid duplicate must reproduce both full receipts
without moving the cursor or the graph version.

Only then does the caller conditionally publish and kill the storage process
again. A fifth process verifies the release. Both commit versions, rows,
paths, applied cuts and the final release match the uninterrupted run,
including an exact-version reread of old data. The test opens fresh exact-version
sessions after restart instead of transferring old cursors. This is
single-host process-loss coverage, not
power loss, multi-host failover, atomic cross-shard ingestion, or a
continuous CDC adapter.

## Storage and validation

By default, replay-managed databases use format byte 2, retaining the original
head and row encoding. The sealed catalog at
`graph/ordered-projection/replay-catalog-v1` is a JSON array of baseline
positions in pair/view key order. The cursor key is `C <pair:u64> <view:u8>`;
its value is the inclusive u64 offset, big-endian. An absent cursor inherits
the catalog position. Build a fresh checkpoint from pinned input when adopting
the format. Direct format-1 writers and replay-managed writers open only their
own formats. The existing Raft backup layout and offline restore guard retain
their original contract.

A transport receipt covers one physical database, including all its projection
partitions. Projection manifests use a dedicated namespace. Object retention,
receipt distribution, source adapters, live polling and traffic routing belong
to the host. The integration test runs a physical checkpoint through a local
filesystem object store and applies changes from a deterministic partitioned log.
It closes and reopens the replica in the same test process, redelivers an
already applied event, and checks the durable source position, version and row.
Run it with:

```sh
cargo test --locked -p replicated-graph --test projection_bootstrap -- --nocapture
```

### Pinning a projection definition

Two mappings can produce the same partition roster at the same source cut.
For example, a filter change may affect only rows that arrive after restore.
To detect such changes, compute `ProjectionDefinitionDigest::from_canonical`
independently from trusted configuration on the producer and consumer.

1. Encode a versioned definition for the entire set in 1 byte to 1 MiB.
   Include key selection, predicates, labels, mappings and ordering rules.
   Normalize defaults and unordered inputs. Preserve semantically significant
   order. Leave operational settings such as page size out of the mapping.
2. Pass that digest to `ReplayBuilder::create_with_definition` before ingest
   for every member. The native format marker is byte 3 followed by the
   32-byte SHA-256 digest. The row, cursor and catalog encodings stay unchanged.
3. Call `with_set_definition(digest)` on both the publishing store and the
   downloading reader. A bound set uses envelope format 2 with
   `definition_sha256` encoded as 32 JSON byte values after `generation`.
   Upload and resume check each native baseline. Download checks the envelope
   before fetching any member manifest or blob, then verifies the native
   markers before exposing `ready/`.
4. Reopen with `ReplayReplica::open_with_definition` and apply the normal
   replay and admission checks. `PublishedProjection::restore` carries the
   reader's pin through writable reopen. For sealed reads use
   `BaselineReader::open_with_definition` or
   `OwnedServingProjection::open_checkpoint_with_definition`.

A digest checks the mapping declared by the adapter. The adapter remains
responsible for canonicalization, actual row derivation and source continuity.
Offline `verify_restored_set` checks the pinned envelope and file bytes without
opening the database. Single-database byte transport has no set envelope.

Default builders, the single-partition snapshot helper and the periodic
rebuild CLI continue to produce unbound baselines. The [graph-service CLI](PUBLIC_SERVICE_CLI.md#serving-sealed-projection-checkpoints)
can serve only unbound native format 2. Bound and unbound APIs
reject each other's artifacts. To adopt binding or change a definition,
rebuild from pinned input in a fresh directory and publish a new generation.
Retain the previous receipt, configuration and serving copy for rollback.
Never rewrite an old envelope or strip its native marker.

## Publishing several physical databases together

Enable the optional `projection-sets` feature on `checkpoint-object-store`.
Freeze a `projection_set::Roster` mapping physical member names to source positions
before building. Store each completed native checkpoint at `input/<member>/db`.
Include partitions whose input was empty. Keep the inputs immutable throughout
the upload. `ProjectionCheckpointStore::upload_set(input, generation, &roster)`
checks the native catalog and absence of replayed updates for every member.
The receipt describes completeness at those individual cuts. A common timestamp
across independent sources requires a guarantee from the source adapter.

By default the writer publishes a format-1 envelope at `projection-sets/<generation>/set.json`
after verifying the member manifests. It binds the generation, roster and member
receipts using compact JSON, sorted member names and pair/view order within a
member. Each member ID is the hex SHA-256 of the UTF-8 string
`projection-set-v1/<generation>/<member>`. Existing single-database receipts
keep their original format. To adopt the new envelope, publish sealed members
under a fresh generation. Immutable blobs can be reused.

Within an upload, repeated chunks share the first successful create and
read-back verification. A bounded digest cache falls back to issuing requests
once full. File hashes and logical byte limits still cover every occurrence.
A retry revalidates objects. Unreferenced objects from an interrupted upload
can be reclaimed according to the host's retention policy.

A reader calls `ProjectionCheckpointReader::download_set(&receipt, &roster, destination)`
on a fresh destination with a receipt from its trusted publisher. The reader checks
the whole roster, member identities, hashes, native catalogs and cumulative file
and byte budgets. It renames the staging directory to `ready/` after all members
verify. Use a fresh directory for a retry. A native read-only check already running
at timeout may finish on a blocking thread. Wait for the call to succeed before
opening `ready/<member>/db`. Catch up and admit each replica against the retained
source as above. Hosts exposing the set as a unit must wait for every member.

#### Waiting for both restored databases before switching the managed route

The host example below uses the same two-stream route convention as the joint
publication test. A sealed set contains alpha (one mapped stream and one frozen
empty partition) and beta (the other mapped stream). Both restore under
`ready/`. The candidate graph at V7 is already directly queryable. Beta even
has the expected amount at offset 8, but its retained successor at 9 is missing.

After reopening both databases, the caller checks each build identity and
samples its full roster. Alpha is admitted at [101, 53]. Beta is pending,
so the caller withholds the route write. Fresh routed reads and a held G3
session still return the original cross-shard path at V3. The raw latest V11
has different amounts and neither path.

After replaying beta's same-value event and reopening both databases again,
the caller compares the admitted amounts to the pinned G4 graph. A single
conditional route update at V12 selects V7. The held session still reads V3.

```sh
cargo test --locked -p replicated-graph --features projection-restore --lib managed_gateway::tests::cutover_tests::shared::vector::checkpoint_set::route_waits_for_both_restored_databases -- --exact --show-output
```

This one-host regression uses a local file object store, private RocksDB
copies held quiescent during verification, and a loopback gRPC gateway.
Only the two mapped positions are encoded on the route. The empty partition
is checked locally. The host decides whether to submit the route change.
The service does not enforce joint admission or supply a cross-database
snapshot. Reopen here means closing and reopening the database handles.

#### Aggregate restore limits with preflight on Unix

With a space probe enabled, the reader checks the set's cumulative
`Limits::files` and `Limits::total_bytes` while reading member manifests.
If either budget is too small, `Error::Limit` leaves the destination
uncreated and fetches no data blocks. The caller can retry the same receipt
at that path if it is still free. Once staging has started, use a fresh path.

```sh
cargo test --locked -p checkpoint-object-store --features projection-sets --test projection_sets capacity::aggregate_inventory_preflight_leaves_the_target_free_for_exact_retry -- --exact --nocapture
```

The test supplies ample space and restores each member separately under
each reduced budget. It reduces the set allowance by one file or one byte,
then retries with the exact manifest totals. It verifies both restored
databases and checks the previous receipt separately, including the empty
partition. These budgets count logical file occurrences. The disk space
estimate also includes local manifests.

#### Process exit during suffix replay on Unix

Run the two-database regression from the repository root.

```sh
cargo test --locked -p checkpoint-object-store --features projection-sets --test projection_sets replay_exit::killed_replay_preserves_partial_rows_before_redelivery -- --exact --nocapture
```

Two restores share one receipt. The candidate replays one event per partition
per round. Once alpha is admitted at offsets 16 and 29 and beta has synced
40 but lacks 41 and 42, the parent kills the worker holding both databases.
Before delivering any events, it inspects beta's cursor, head and changed
rows offline and checks that the untouched restore has no such progress.
This inspection uses the existing RocksDB format only in the test. The
advertised target stays at 42 throughout. A fresh admission succeeds for
alpha alone. Beta remains unavailable at 40 and 41.

The test checks both copies against exact row IDs, ordered duplicate entries,
a stored empty row and a missing row. The uninterrupted copy uses three
events per partition per round. Final offsets and local versions must be
16/V4, 29/V3 and 42/V4, including after duplicate delivery.

After replay completes, the parent closes the candidate and starts a new
reader process on its original directories. The reader checks each durable
cursor before admission and repeats the row and version checks. It must
sample the final watermarks. Any request for a replay event fails the test.
The same watermarks deny admission to each untouched database before the
reference replay. The parent checks the reader's exit and matching process
ID after verification.

The fixture uses a local in-memory object store and real RocksDB directories on one host.
It covers process death. Power loss, remote storage and atomic admission
across databases remain outside this test.

#### Verify a completed offline restore after a lost result

If a completed download left `destination/ready` but its caller lost the success
result, call
`ProjectionCheckpointReader::verify_restored_set(&receipt, &roster, destination)`
with the same trusted receipt and independently supplied roster. It verifies the
published set and member manifests, then streams the local database files and
checks their exact sizes and SHA-256 digests. It returns only after the whole
set matches. A two-member set needs three manifest GETs and no data-chunk GETs;
it performs no object-store PUT, checkpoint rewrite, RocksDB open or disk-space
reserve check. The returned `RestoredSetVerification` counts members, native
database files and their logical bytes.

Keep exclusive, immutable ownership of the offline restore while verifying it.
The verifier refuses a partial destination, missing members, wrong generations
or positions, changed content, non-regular files and unlisted database files
except up to 32 extra RocksDB diagnostic info logs per member (`LOG`,
`LOG.old.<timestamp>`).
It is not a repair command, so an incomplete or invalid destination still needs
a fresh restore elsewhere. Run it before opening a writable replica. It does
not resync the directory, attest remote chunk retention, or authorize serving;
normal catch-up and read admission still apply.

### Cost of resuming a sealed set after publisher exit

The ordinary `upload_set` path requires atomic create. For each distinct chunk
it attempts a create, reads back the stored body and checks length and SHA-256. Its
verified-chunk cache lasts one upload attempt. The public object metadata in the
locked `object_store` 0.14.2 interface has no required content digest. The local
file backend derives its ETag from inode, modification time and length, and
supplies no object version. A member manifest authenticates the expected chunks
but cannot establish that those bytes still exist.

In the Linux `projection_sets` process fixture the publisher was killed after
both member manifests reached the local file backend and before the set manifest
PUT. A fresh process resumed the sealed set with the following payload costs.
Each GET in this successful publication was read completely and checked.

| Object kind | PUT calls | PUT bytes | GET calls | GET bytes |
| --- | ---: | ---: | ---: | ---: |
| Chunks | 6 | 13,085 | 6 | 13,085 |
| Two member manifests | 2 | 3,328 | 2 | 3,328 |
| Final set manifest | 1 | 714 | 1 | 714 |

The six chunk creates found existing objects. In a separate run, changing one
next-only chunk without changing its length failed verification before the set
was published. After removal of that damaged chunk, retry created exactly one
chunk and restored both generations. Each complete restore issued 11 GETs in
this fixture. The counts measure payloads at the ObjectStore boundary. Physical
disk writes, HTTP framing and remote bandwidth require independent measurement.

**Verified reuse for a sealed retry.** `resume_upload_set` accepts the same
immutable input, roster and generation. It reads each existing object body
and stream-compares it with the already hashed local chunk before skipping the
PUT. Only an initial `NotFound` enters the ordinary conditional create and
read-back path; a missing chunk costs one extra lookup. Wrong bytes, a short
body or another read error fail closed. A competing object created after
`NotFound` is still never overwritten. Metadata writes and their verification,
file and catalog checks, deadlines and the final receipt are unchanged.

In the same independent-process fixture, a healthy sealed retry sent zero
chunk PUTs (down from six and 13,085 bytes). The total upload payload fell from
17,127 to 4,042 bytes; the nine successful full GETs and their 17,127 payload
bytes were unchanged. A same-length corrupt object blocks the receipt, as does
different content appearing between missing-object detection and conditional
create. After the fixture removes the bad object, only that missing chunk is
uploaded. Fresh uploads keep the ordinary path. The periodic
`projection-rebuild` CLI selects verified reuse only when resuming an existing
sealed member, before the same durable catalog acknowledgement. These are local
file ObjectStore measurements, not remote throughput or a retention guarantee.

The Unix regression `publisher_exit::killed_after_first_member_resumes_only_missing_chunks`
stops the local publisher with SIGKILL after alpha's manifest is stored and
before a missing beta chunk reaches the file backend. A fresh client checks
that the chunk, beta receipt and set manifest are absent and restores the
previous set. It resumes from the sealed files, checks the original alpha
digest and both member references, and compares chunk PUT attempts
with the exact set of newly created chunks. It restores both sets and checks all three partitions. This covers
process exit on one host. Power loss and remote S3 failures are separate cases.

**Possible provider digest contract.** A backend could return a provider-verified
whole-object SHA-256, length and immutable version for the exact store, namespace
and chunk key. The version must remain readable under the published reference
through its retention window, including concurrent replacement or deletion.
Missing objects follow the existing create-and-verify path. An unavailable proof
falls back to full verification; a conflicting digest fails publication. Native
catalog, member generation, roster, final set receipt and restore checks still
apply. Benchmark the combined request count and bytes in both directions for
existing chunks, cold uploads and missing chunks before enabling a provider.
This interface is a proposal and has no provider implementation in this test.

To reproduce, run the `publisher_exit::` tests in the `projection_sets` target
with `--features projection-sets -- --nocapture --test-threads=1`. Each
`io_phase` scopes the following per-key PUT, GET and response records.

### Retrying with a different sealed member

Once both member manifests exist, matching source positions alone cannot
authorize a different sealed member on retry. The local regression below
interrupts the set PUT before dispatch. A second beta checkpoint with different
data at the same offset is valid under a fresh generation, but fails against
the original beta manifest. Both manifests remain unchanged and the previous
set restores. Putting back the original sealed member allows the retry to
publish and restore all three partitions. This check covers members already
written to the store. Callers must still preserve all sealed inputs.

```sh
cargo test --locked -p checkpoint-object-store --features projection-sets --test projection_sets \
  generation_retry::sealed_retry_rejects_a_different_member_at_the_same_cut -- --exact --nocapture
```

## Measuring recovery

The following macOS/Linux harness uses real local RocksDB databases, a synthetic
partitioned log and an in-memory object store. Build the test executable once
and run each trial in a fresh process:

```sh
binary=$(cargo test --locked -p checkpoint-object-store --features projection-sets \
  --test projection_sets --no-run --message-format=json | \
  jq -r 'select(.reason=="compiler-artifact" and .target.name=="projection_sets" and .executable!=null) | .executable')
python3 scripts/bench_projection_recovery.py --binary "$binary" --rows 512 --copies 1 2 --repeats 3
```

The three modes rebuild from rows, restore a sealed receipt into an empty directory,
or reopen an intact writable replica. The source advances during the first restore
GET. The harness verifies the same target positions, row order, duplicate children,
missing rows and paginated row IDs against the fixture. The reopen case already
holds part of the retained suffix. An independently admitted database serves reads
during recovery. The serving P99 includes only reads that start and finish between
launching recovery and the last replica's first verified read. An empty window
reports zero samples and a null P99. Full row and page checks start after the probe
stops. The harness reports their elapsed time separately as `validation_ms`.

Each JSONL trial reports per-replica time to first verified read, baseline time
(including download and verification on restore), open and replay times, payload
bytes and request counts, and the serving probe's sample count, P99 and errors.
CPU time, peak RSS and sampled disk use cover the entire child process, including
fixture setup and verification. The OS page cache is uncontrolled. Keep build
profile, host, dataset size and copy count fixed when comparing runs. Network
latency, object-store throttling and application RPC overhead require a separate
deployment benchmark.

### Local disk admission and publisher retention

A projection-set restore requires a fresh destination. After checking the
receipt ID, digest syntax and expected roster, `download_set` rejects a path
that already exists with `AlreadyExists` before reading any remote manifest
or running the capacity probe. This includes an in-progress restore and an
already readable copy; do not delete a destination still owned by another
restore or an active reader. If another caller creates the directory during
preflight, the atomic directory creation still rejects the loser before any
payload download or staging write.

On Unix, opt in with `reader.with_disk_reserve(bytes)` before calling
`download` or `download_set`. The reader samples the target parent's available
bytes after validating the pinned inventories. The payload includes each local
file occurrence and each generated checkpoint manifest. A set needs space for
all members together. Preflight verifies one member manifest at a time and
keeps verified manifest bytes for this restore only, up to the smaller of the
configured per-manifest byte limit and 1 MiB in total. The reader reuses those
bytes during download; members outside that buffer are fetched and verified
again by digest. All checkpoint file payloads are still fetched and verified.
Insufficient space returns an I/O error of kind `StorageFull` before creating
the destination or fetching any blob.
Use `with_space_probe` to supply a volume quota or an alternative filesystem
probe. Allow headroom for allocation rounding, metadata and other writers.
A late write failure can leave partial files in the fresh staging destination;
the caller can discard it after the attempt ends. Continue serving the previous
directory until the new replica passes replay and read admission.

With the `projection-sets` feature on Unix, `projection_spool::ProjectionSpool`
manages a dedicated publisher directory on a local filesystem. Initialize it
with `create` and a nonzero pending limit. If initialization stops before the
ownership marker is created, retry `create` on the empty directory. Once the
marker exists, use `open`. A publisher holds its exclusive lock, calls
`begin(id)` before building, and finishes and syncs the checkpoints in the
returned directory. On restart, `open`, `pending` and `pending_path` locate
unfinished work. Use the exact generation ID returned by `pending` when resuming
or publishing, including its case. Keep the roster and build inputs immutable
across upload retries.

Call `publish` with the store, generation ID, roster and an idempotent callback
that durably records the verified receipt in an external catalog. Failed uploads
and failed acknowledgments keep the input available. The limit rejects new builds
while allowing publication retries. Successful acknowledgment permits a synced
rename and removal; reopening the spool retries an interrupted retirement.
Directory cleanup uses synchronous filesystem operations on the publisher worker.
Keep serving replicas and other applications' files outside the spool. Choose
the generation limit and byte reserve independently for the target volume.

A rebuild worker can call
`spool.begin_with_disk_budget(id, estimated_peak_bytes, reserve_bytes)`
instead of `begin` before starting the new build. The estimate covers the
additional peak on the spool filesystem, including work files, checkpoint files
and compaction headroom. Existing generations already occupy disk space and
are accounted for in the sampled free bytes. The call takes the sample under
the spool lock and returns `Error::Io(StorageFull)` before creating a pending
directory if the estimate would consume the reserve. Retry the same ID after
capacity is available. Pending-count limits still apply. This check neither
preallocates blocks nor accounts for future writes by other processes.

### Periodically rebuild a local projection

On Unix, build the timer entry point with
`cargo build --locked -p checkpoint-object-store --features projection-sets --bin projection-rebuild`.
Each invocation evaluates one tick, then exits. An empty JSON configuration
leaves it disabled. To enable it, create a dedicated local directory for this
publisher and use a configuration such as:

```json
{
  "enabled": true,
  "root": "/var/lib/velagraph/accounts-publisher",
  "snapshot": "/var/lib/velagraph/input/accounts.json",
  "interval_seconds": 3600,
  "estimated_peak_bytes": 33554432,
  "reserve_bytes": 67108864
}
```

Configure the host timer to invoke `projection-rebuild /etc/velagraph/rebuild.json`
at the desired polling frequency. For example, a once-per-minute cron entry is
`* * * * * /usr/local/bin/projection-rebuild /etc/velagraph/rebuild.json`.
The first tick is due immediately. Later ticks compare UTC Unix seconds with
the last published generation's start tick. A trusted trigger can supply its
timestamp as the second argument for reproducible scheduling. A busy publisher
exits with an error; the next timer invocation retries. Timers are configured
by the operator.

The source supplies an atomically replaced, complete JSON snapshot of one
ordered projection partition, at most 16 MiB, with strictly increasing row IDs:

```json
{"cut":{"partition":{"source":[7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7],"pair":1,"view":"first"},"offset":41},"rows":[{"id":1,"entries":[{"id":101,"from":0,"to":2}]}]}
```

A repeat at the same cut requires the same snapshot bytes. A changed source
identity or a lower cut fails the build. The caller owns the atomic correspondence
between these source rows and the declared cut. The worker builds a RocksDB
checkpoint and verifies its set in the local filesystem object store. The spool
lock admits one process per root. A retry resumes the original generation ID.
Unsealed work may rebuild from the latest valid snapshot; sealed work reuses
the original bytes and cut even when the upstream snapshot has advanced.

After success, read `root/current.json` once. Pass its `receipt` and a roster
mapping `member` to its single `source.cut` to `ProjectionCheckpointReader::download_set`
using the local `root/objects` backend and prefix `rebuild`. Open the restored
replica from `ready/member/db`. Old immutable receipts and caller-owned replica
directories remain available across later rebuilds. The worker leaves these caller-owned directories in place. It operates on one trusted local filesystem and has been tested
across worker restarts. Live CDC, coordinated gateway cutover and host power-loss
durability require separate integration.

### Pin and reclaim local serving copies

On Unix, `projection-rebuild --read-current ROOT` opens one local point-read
session on the publisher's current release. The command prints its generation
and cut after it obtains the lease. Send one JSON request per line on stdin and
read one reply per line on stdout. For example:

```sh
printf '%s\n' '{"time":1,"row_id":1}' | projection-rebuild --read-current /var/lib/velagraph/accounts-publisher
```

Keep stdin open for repeated reads on that generation. A new process opened after
publication selects the new receipt. Replies include the pinned generation, source
offset, native partition version and ordered row IDs. The checkpoint downloads
into a dedicated, host-owned subdirectory `leased-read-cache-v1` on first use.
Other processes reuse it read-only. Leave access to this cache to the reader and
collector; use `download_set` into a separate directory for caller-owned replicas.

Set `"collect_serving_cache": true` in an enabled timer configuration to reclaim
older serving copies. Omitting this field preserves the original timer behavior.
Ticks collect eligible copies before build admission, including when a build is
not yet due, and again after publication. An open reader holds a shared advisory
lock on the generation directory. Collection requires the exclusive lock before
renaming it to the private retirement directory. Opening a session and retirement
use the same namespace lock. Closing the session or terminating its process
releases the lease. The next tick retries a skipped generation or finishes an
interrupted retirement. A cleanup error after publication leaves the successful
catalog acknowledgment in place and is reported on stderr. No PID inventory or
timeout determines reader liveness.

This local interface uses an immutable, single-partition RocksDB baseline
on a trusted filesystem supporting Unix file locks and atomic rename. Keep an
old receipt for rollback: its objects remain restorable after the serving copy
is collected. The managed gRPC projection endpoint requires a graph ID, logical
generation, physical lineage and an admitted replay replica. The rebuild receipt
alone does not supply that binding. Its sessions and other hosts do not participate
in these local leases.

A caller that has already selected a release can save that exact `current.json`
in its own file and pass it to the local read process:

    projection-rebuild --read-selected ROOT SAVED_RELEASE.json

The process checks the tick, source partition and offset, source digest, checkpoint
ID and manifest digest before opening a session. It rechecks the catalog with
the generation lease held. A superseded selection exits with
`selected release unavailable` before the session greeting. The caller can select
the current release again if its request permits that change. A session already
opened continues reading its pinned generation. This check binds a local
publication receipt; managed graph ID, logical generation and replica lineage
still require a separate authoritative association.

### Managed gRPC reads from a leased local publisher

On Linux, build `graph-service` with `--features projection-restore`. Configure the
timer with `"owner":{"graph":7,"generation":3}` for the build. At seal time the
publisher inspects the completed RocksDB checkpoint for its physical lineage and
partition version. The owner stays with that sealed input across retries. Use a
new logical generation for a subsequent bound publication on this root. The
operator supplies graph ownership in the trusted timer configuration.

The timer writes the binding, exact source cut, source digest and checkpoint receipt
to `current.json`. Run `projection-rebuild --read-current ROOT </dev/null` to
materialize and verify the serving copy. Set `projection_publisher` in the managed
startup configuration, for example:

    {"record":{"partition":7,"id":1},"root":"/var/lib/velagraph/accounts-publisher","graph":7}

Use the existing managed conditional write to publish the configured vertex's
`release` property as JSON text. Copy `graph` and `generation` from `build.owner`,
`lineage` and `partition_version` from `build`, and `applied` from `source.cut`.
Include `publication` with `checkpoint_id` and `manifest_sha256` from `receipt`
and `source_sha256` from `source.sha256`. During the interval between local and
managed publication a new point read returns unavailable. The RPC accepts only
the target identity; the checkpoint path and receipt come from the host.

Each request checks the managed record at the certified coordinator prefix and
the local publication. It takes a nonblocking shared lease on the generation,
rechecks the release, and opens the database relative to that directory handle.
The native open verifies lineage, source cut and version. The lease lasts through
the point read. A cold copy, changed root, contended lease or mismatched release
returns an error. Read requests never download data or wait for a collector.
This opt-in mode requires a trusted local Unix filesystem and Linux procfs.
The legacy sealed-checkpoint mode continues to use explicitly configured replicas.
