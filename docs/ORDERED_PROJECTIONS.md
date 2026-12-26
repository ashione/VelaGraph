# Paired ordered projections

Use an ordered projection when a producer already has a derived adjacency list
and needs durable point reads at a particular publication and effective time.
One RocksDB directory holds multiple caller-selected numeric pairs. Each pair has
two views with independent row membership, publication history and version counter.
A row can exist without any incoming edge. The producer owns referential integrity,
the ordering of entries, and their half-open signed time intervals. Duplicate IDs
remain distinct occurrences.

Rust exposes `ordered_projection::ProjectionStore`. The Go binding exposes
`native.OpenOrderedProjections`, `Publish`, `Point`, `BatchPoints`, `ScanRowIDs`,
`ContainsRows` and `Close`. A successful publication checks the expected view
head and syncs one RocksDB WriteBatch
containing all row changes and the next head. A stale expected version conflicts.
Each read pins one RocksDB snapshot. Requesting a future version conflicts.
Version zero is empty. At a selected version, missing or removed rows return
null. Present rows return an array, possibly empty after interval filtering.

## Native ABI1

The additive operations use `vg_call` and its existing control, status,
buffer and release conventions. The dedicated projection handle accepts the
publish and read operations. Older libraries return `VG_UNSUPPORTED` for
these operation numbers. Each request accepts up to 2 MiB of JSON input.

| Operation | Request example | Result |
| --- | --- | --- |
| 8, open | `{"path":"example.db","reuse_peer":true}` | Handle in `value` |
| 9, publish | `{"pair":3,"view":"first","expected_version":0,"changes":[{"op":"set","id":8,"entries":[{"id":2,"from":0,"to":10}]}]}` | New version in `value` |
| 10, point | `{"pair":3,"view":"first","id":8,"valid_time":5,"version":1}` | JSON buffer with `{"version":1,"ids":[2]}` |
| 11, scan row IDs | `{"pair":3,"view":"first","limit":128}` | JSON buffer with `version`, ascending `ids`, and `next` (cursor or null) |
| 12, contains rows | `{"pair":3,"view":"first","ids":[8,4,8]}` | JSON buffer with `version` and input-aligned `present` booleans |
| 14, batch points | `{"valid_time":5,"points":[{"pair":3,"view":"first","version":1,"id":8}]}` | JSON buffer with `{"points":[{"version":1,"ids":[2]}]}` |

Open takes a zero input handle. Views are `first` and `second`. Omit the point
version to select the current head. To remove a row publish
`{"op":"remove","id":8}`. An empty change array advances the head. Bounds
are 256 distinct row changes, 4,096 entries per row and 16,384 input entries per
publication. The current writer lock serializes publications in the same view
lane across pairs. Opposite lanes may publish concurrently. An uncertain sync
outcome requires inspecting the durable head before retrying.

## Reading several ordered rows

Rust `ProjectionStore::points` and Go `ProjectionStore.BatchPoints` read 1–256
rows at one valid time on a single local RocksDB snapshot. A request may mix
pairs and views. Each distinct (pair, view) has its own publication counter.
Within that scope every request must resolve to the same version. A request
without a version selects the snapshot head, so it can accompany an explicit
version only if that version equals the head.

```go
v := uint64(1)
rows, err := store.BatchPoints(ctx, 5, []native.ProjectionPointRequest{
    {Pair: 3, View: native.FirstView, Version: &v, ID: 8},
    {Pair: 3, View: native.SecondView, ID: 8},
    {Pair: 3, View: native.FirstView, Version: &v, ID: 8},
})
if err != nil { return err }
// rows[0] and rows[2] hold independent copies in the published order.
fmt.Println(rows[0].Version, rows[0].IDs)
```

Results preserve request order and repeated rows. Each result has the same
shape as `Point`, including the distinction between a missing row (`null`,
Go `nil`) and a present row with no visible entries (`[]`). The batch allows
16,384 visible ID occurrences in total, counting duplicate IDs and rows.
Conflicting versions, limits, cancellation or any read error fail the entire
call. The binding never splits a batch. Separate calls pin separate snapshots.

See the [local Go benchmark](benchmarks/projection-points.md) for costs by
number of IDs and projections.

## Row membership

Both operations read one RocksDB snapshot per call. They report which rows
exist at a publication version. Empty rows and rows whose entries all fall
outside a given valid time are still present. Membership reads inspect the
row record envelope; reading adjacency additionally validates entries and any
referenced peer anchor.

For a scan, pass a candidate limit of 1–4096. Pass the returned `next` as
`cursor` on the next request with the same pair and view. The cursor carries
the selected version and last examined ID; an explicit version must agree.
A page containing only removed rows or rows created after that version can be
empty and still have a cursor. Stop at `next == null`. All uint64 IDs,
including zero and the maximum, are supported. Reads after concurrent publishes
still see membership at the selected version. Later writes can affect the
number of candidate pages examined.

Contains accepts 0–4096 IDs in any order, including duplicates. It uses one
iterator for the batch and returns one boolean per input position. Both
operations use the existing immutable row keys and require no migration.

See [the synthetic row-read benchmark](benchmarks/projection-row-reads.md)
for the fixtures, acceptance checks, and measured costs.

## Local format 1

Open a fresh dedicated directory and rebuild projections from the source to
migrate. The format marker is `graph/ordered-projection/format = 01`. Other
nonempty layouts are rejected. All numerical key and value components are
big-endian. Signed times use two's-complement encoding.

| Key | Value |
| --- | --- |
| `H <pair:u64> <view:u8>` | Local head, u64. Missing means zero. |
| `R <pair:u64> <view:u8> <row:u64> <~version:u64>` | Immutable row revision. |

View bytes are 0 and 1. A point read seeks the descending revision index to the
requested version. Tag 0 alone records absence. Tag 1 holds zero or more
24-byte triples of ID, start and end. Tag 2 holds a u64 anchor version, u16
prefix count, u16 suffix count and literal triples. Its anchor is a raw row at
the same pair and row ID in the opposite view. Reconstruct the target by
appending the copied prefix, literal entries and copied suffix. Counts must fit
the anchor without overlap. Historical reads require retaining referenced raw
revisions. This format retains all revisions; it has no reclamation protocol.

Peer reuse is an explicit write policy (default off in the wire API). For four
or more entries, the writer can inspect the latest peer revision and encode a
common prefix and suffix if the result is smaller. Readers can reopen either
policy and read either encoding. Inline records require one revision seek;
shared records also require an immutable anchor lookup. A scattered reorder
can therefore favor inline storage. Publication scope is local to one view.

Run `cargo run --locked --release --example ordered_projection` for a generated
inline/shared comparison. Each run uses a fresh directory, checks 4,096 point
responses and publishes 128 replacements after seeding. It prints local point
timings and the lengths of WAL and SST files after close. Results depend on
row overlap, cache state, compaction and hardware.

### Comparing independently built projections

For consumers that treat sibling order as immaterial, compare the complete row ID
roster and the multiset of visible child IDs **per row**, at the same logical
source cut and valid time. Count duplicate IDs and distinguish an absent row
from a present row with no visible entries. Point reads still return the order
published by each writer. The native checkpoint regression exercises this
comparison before and after a move, deletion, and repeated delivery.

## Bootstrapping a serving replica

A builder can distribute a full projection through a native RocksDB checkpoint.
The serving replica restores the checkpoint and tails the retained source log
from its recorded partition offsets. See [projection checkpoint replay](PROJECTION_CHECKPOINT_REPLAY.md)
for the source contract, startup gate and recovery procedure.
