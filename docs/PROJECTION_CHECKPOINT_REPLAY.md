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

The identity comes from the persisted RocksDB database ID. Checkpoint copies
of one build share it across restore and reopen. Independent builds start in
fresh directories. Replicas of a build must follow the same immutable source
log. The token identifies one physical projection lineage. Graph-wide generation
publication, verifying the object-store receipt, and admission against fresh
watermarks are separate operations.

## Storage and validation

Replay-managed databases use projection format byte 2, retaining the original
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
filesystem object store, applies changes from a deterministic partitioned log,
compares query results, and reopens after process exit. Run it with:

```sh
cargo test --locked -p replicated-graph --test projection_bootstrap -- --nocapture
```
