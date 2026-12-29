# Temporal vertex property projection

The local temporal store can now fetch a rectangle of vertex IDs and property
keys in one RocksDB snapshot. It resolves each distinct vertex once and returns
one owned row per requested position. This is a typed companion to `get_vertex`.
Gremlin syntax, traversal limits, persistent formats, memory stores and remote
APIs are unchanged. Related work includes the [native ABI](NATIVE_FFI.md) and
[temporal revision cache](TEMPORAL_REVISION_CACHE.md).

## Read contract

Call `TemporalStoreView::project_vertex_properties(ids, keys, control, limits)`
on an existing Rust view. For Go, open a native temporal store and supply valid
time in microseconds. Omitting the commit version captures the head once. Pin
the returned version and reuse the same valid time across subsequent calls.

```go
func read(ctx context.Context, store *native.Store) (native.VertexPropertyBatch, error) {
    at := int64(10)
    return store.ProjectVertexProperties(ctx, []uint64{7, 8, 7},
        []string{"name", "color", "name"}, native.QueryOptions{ValidTimeMicros: &at})
}
```

The store accepts the full unsigned 64-bit vertex ID range and literal UTF-8
keys. It preserves duplicates on both axes and never inserts default values.

| Stored state | Rust | Go |
|---|---|---|
| Absent vertex at this version and time | `row.values == None` | `row.Values == nil` |
| Existing vertex without this key | `None` in the corresponding slot | nil cell |
| Explicit null | `Some(Value::Null)` | non-nil cell containing `native.Null()` |
| Other value | Owned scalar in the corresponding slot | Owned scalar, valid after store close |

The caller must already know the IDs and keys. Use the ordinary Gremlin path for
label filters, predicates and traversals. The projection never interprets keys
as query text and performs no range expansion. It cannot replace a query that
filters vertices or emits a variable number of values per input.

## Costs and failure behavior

- Each axis has 1–64 entries. Keys share a 16 KiB byte limit. `max_queries`
  charges ID positions and `max_rows` charges the full product, including holes.
- The existing temporal backend selects and validates a complete revision per
  distinct ID. The query shares the revision-work, logical-byte, live-memory
  and deadline limits. Only selected values remain in the result. Repeating
  text charges each copy. Duplicate IDs reuse projected cells by scanning at
  most 63 preceding rows. No new cross-request cache is introduced.
- ABI1 operation 13 uses one JSON request of at most 128 KiB. The
  [packed frame](NATIVE_FFI_PACKED.md#vertex-property-projection) includes
  at most 4,160 rows with vertex markers and at most 512 bytes of masks.
  The native output cap applies to the entire frame. Temporary packing
  descriptors and Go-owned output are separate from the kernel live budget.
- Cancellation, a future version, corruption or a limit failure aborts the
  whole call. The SDK validates the packed result before returning owned data.
  Use matching library, header and SDK builds. Check the `vertex_properties`
  capability before opting in. Older engines reject the operation. No migration
  or writes are needed to return to prepared queries.

## Reproducing the comparison

Use a release build with the [native dependencies](NATIVE_FFI.md#build-and-run).
The two benchmarks build the same synthetic dataset independently. Each commits
32 vertices with five integer properties and reads 1, 8 or 32 distinct IDs
at that version and valid time 10. Both paths check every returned cell.
The baseline prepares five `g.V(1).values('p0')`-style plans outside timing,
binds one ID per plan and groups up to 12 complete vertices per call under the
64-query limit. A single multi-ID traversal can lose the positions of absent
values. The baseline retains those positions.

```sh
cargo test --release --locked -p velagraph --test temporal_vertex_properties \
  compare_prepared_projection -- --ignored --exact --nocapture
cargo build --release --locked -p velagraph-ffi
export CGO_LDFLAGS="-L$(pwd)/target/release"
export DYLD_LIBRARY_PATH="$(pwd)/target/release"
export LD_LIBRARY_PATH="$(pwd)/target/release"
cd sdk/go
GOMAXPROCS=2 go test -tags velagraph_native -run '^$' \
  -bench '^BenchmarkNativeVertexProperties$' -benchmem -benchtime=500ms -count=5 ./native
```

Rust reuses the view and alternates the order across five rounds of 100 reads.
Go measures the public store calls including request encoding, view acquisition,
result decoding and cleanup. `calls/op` counts query submissions, excluding
buffer and lease management. Compare within each layer. These warm in-process
checks make no prediction for cold I/O, sparse workloads or network latency.

For endpoint projection after an indexed traversal, see
[filtered neighborhood pages](TEMPORAL_WALKS.md#filtered-neighborhood-pages).
