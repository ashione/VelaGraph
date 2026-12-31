# VelaGraph Go client SDK

Import `github.com/ashione/VelaGraph/sdk/go` as package `velagraph`. The SDK
requires Go 1.23 or later. It includes the generated public gRPC bindings in
`github.com/ashione/VelaGraph/sdk/go/gen/managedv1`. Applications can build
directly against the module without installing protoc or building Rust.

## Use from a separate module

To use a local VelaGraph checkout containing the SDK, run these commands in
your application's module, substituting the path to the checkout:

```sh
go mod edit -replace github.com/ashione/VelaGraph/sdk/go=/path/to/VelaGraph/sdk/go
go get github.com/ashione/VelaGraph/sdk/go@v0.0.0
```

Pass your gRPC connection and the gateway's configured cohort binding to
`NewClient`. The caller owns the connection and closes it when finished.
The function below counts two-hop walks at one exact certified version.

```go
package queries

import (
    "context"

    "github.com/ashione/VelaGraph/sdk/go"
    pb "github.com/ashione/VelaGraph/sdk/go/gen/managedv1"
    "google.golang.org/grpc"
)

func CountReports(ctx context.Context, conn *grpc.ClientConn, binding *pb.Binding, version uint64) (uint64, error) {
    client, err := velagraph.NewClient(conn, binding)
    if err != nil {
        return 0, err
    }
    result, err := client.At(version).V(7, 42).Out("reports").In("reports").Count().Execute(ctx)
    if err != nil {
        return 0, err
    }
    return result.Data.Rows[0].GetCount(), nil
}
```

Reuse the client and connection across queries. Construction and chaining
are local. Each `Execute` invokes one unary GraphService RPC. To disable
configured transport retries, create the channel with `grpc.WithDisableRetry()`.
The managed gateway preview uses plaintext on trusted loopback endpoints.

## Query contract

- Use `client.V(partition, ids...)` for the latest certified version,
  `client.At(v)` for an exact version (including zero), or `client.AtLeast(v)`
  for a minimum version. The response includes the version actually read.
- Supply 1–32 IDs in one start partition. ID order and duplicates are preserved.
  Append up to three `Out` or `In` hops with an optional edge label.
- Execute the chain to return vertices, or append a terminal `Path()` or
  `Count()`. Vertex and path results retain the first 100 rows. Count covers
  the complete admitted traversal, including multiplicity.
- The SDK sets a five-second timeout, shortened by the caller's deadline.
  Server and transport errors propagate through `Execute`. Successful results
  are checked against the call identity, version selector and completeness.
  For `Count()`, the SDK also requires exactly one count row, including when
  the count is zero.

See the [RPC contract](../../docs/PUBLIC_GRPC_SERVICE.md#graphserviceexecute)
for server limits and the [interoperability fixture](internal/interop/README.md)
for end-to-end coverage and benchmarks.

For a graph-qualified D3 point read, use `managedv1.NewDirectoryServiceClient(conn)`
against a gateway configured with a graph directory. Pass a nonzero graph ID,
a pointer to the vertex ID (including zero), and a timeout in milliseconds from
1 to 60000. A successful response with a nil `Vertex` means that the requested
vertex was absent at the returned shard sequence. See the [wire contract](../../docs/PUBLIC_GRPC_SERVICE.md#graph-qualified-d3-point-reads)
and [Go interoperability example](internal/interop/README.md#graph-qualified-point-reads).

## Published projection batches

Import `github.com/ashione/VelaGraph/sdk/go/gen/projectionv1` as `projection`.
Use a trusted listener and supply the exact target and inclusive source floor
from your ingestion or publication record for **one** partition.

```go
client := projection.NewProjectionServiceClient(conn)
req := &projection.ObserveBatchRequest{
    Target: target, MinimumOffset: &floor, Time: &lookupTime,
    RowIds: []uint64{0, 0, 99}, TimeoutMillis: 3000,
}
reply, graphVersion, err := velagraph.ObservePublishedBatch(ctx, client, req)
```

The helper issues one `ObserveBatch` call with no polling or fallback. Check
`err` first. A pending response has no rows. For a ready response the rows
follow request order, including duplicates. Missing and present-empty differ.
A non-nil `graphVersion` identifies the managed graph snapshot that selected
this release. Keep it with this reply. Neither the applied source offset nor
the local partition version determines the graph version.

A nil version leaves publication unknown even for ready rows, including
fixed bindings, local replay ahead of publication and absent or ambiguous
response metadata. The caller remains responsible for the batch mapping.
See the [single-response contract](../../docs/PUBLIC_GRPC_SERVICE.md#checking-a-published-batch-in-one-response).

## Development

Run `go test -race ./...` from this directory. After changing the public
protobuf schema, regenerate the checked-in bindings from the repository root
with `bash scripts/generate-go-managed.sh`.

## Optional in-process native engine

`native` is a separate cgo package for embedding local memory/temporal stores.
Enable `cgo` and `velagraph_native`, and link the matching ABI1 library. Default
pure-Go builds retain the existing gRPC SDK and get `ErrUnavailable` from native
operations. See [native build, ownership and limits](../../docs/NATIVE_FFI.md)
and [executable example](native/example/main.go).

For temporal stores, [`Store.ProjectVertexProperties`](../../docs/TEMPORAL_VERTEX_PROPERTIES.md)
returns owned rows for up to 64 IDs and 64 keys in one call. Set `ValidTimeMicros`
and supply `Version` to pin a particular commit. The result distinguishes a
missing vertex, an absent property and an explicit null.

`native.Store.Query` returns owned Go rows through the packed result path.
`QueryView` retains immutable native bytes for direct ID/scalar/path access and
text comparison; Close the view explicitly. `Text`, `Metadata` and `Materialize`
copy only when Go-owned output is requested. Input JSON and native kernel result
construction remain; this is zero-copy access across the result boundary.

For repeated point reads, [`native.PrepareIDBatch`](../../docs/NATIVE_FFI.md#reusing-queries-across-ids-in-go)
reuses Gremlin plans across IDs. Each call executes one bounded batch and keeps
a result slot per ID and query, including duplicate IDs and empty results.

### Native dependency distribution

The `native` package includes `velagraph.h`; normal module-cache and vendor builds
need no checkout of the Rust repository and no external header include path.
Use an SDK version/commit matching the separately built native library. Native
binaries are not distributed in this Go module.

From a downstream module that imports `github.com/ashione/VelaGraph/sdk/go/native`:

```sh
export CGO_ENABLED=1
export CGO_LDFLAGS="-L/path/to/native/lib"
export LD_LIBRARY_PATH="/path/to/native/lib"    # Linux
export DYLD_LIBRARY_PATH="/path/to/native/lib"  # macOS
go test -tags velagraph_native ./...
go mod vendor
go test -mod=vendor -tags velagraph_native ./...
```

Maintainers keep `native/velagraph.h` identical to the canonical repository
`include/velagraph.h`. Native CI verifies the copies and runs a separate consumer
through both an isolated module proxy and an offline vendor tree, supplying only
the native library directory.

## Standalone temporal HTTP example

`NewTemporalClient(endpoint)` targets the [local temporal example](../../docs/benchmarks/temporal-mixed.md)
on 127.0.0.1. Use the endpoint printed at startup, reuse the client across
calls and close idle connections at the end. Set a deadline on each context.
`Commit(ctx, native.WriteBatch)` requires the current local ExpectedVersion
and Valid on every mutation. There is no metadata, retry or outcome recovery.
The `native` package supplies pure Go wire types without requiring cgo.
The client rejects malformed UTF-8 in request strings before JSON encoding.
This keeps distinct property names from collapsing into a replacement
character. A literal U+FFFD is valid. The encoded body must fit in 2 MiB.
`Read` checks the deadline after decoding and validating the result, even
when the context timer callback is pending. A valid commit acknowledgement
retains its version if the deadline expires during decoding.
`CommitWithTiming` submits the same single write and returns its version,
`TemporalCallTiming` and error. On success, Dispatch and RustCommit are
server intervals within RoundTrip. Missing or invalid timing headers yield
negative durations while the acknowledged version remains valid. A read
also reports Dispatch. Its query duration is the existing RustNS field.

```go
client, err := velagraph.NewTemporalClient(endpoint)
if err != nil { return err }
defer client.CloseIdleConnections()
label := "link"
result, err := client.Read(ctx, velagraph.TemporalRead{
    RequestID: 1, ValidTime: 10, Starts: []uint64{1},
    Direction: "out", EdgeLabel: &label, MinHops: 1, MaxHops: 2,
    Keys: []string{"rank", "epoch"},
    Filter: &velagraph.TemporalFilter{Key: "keep", Value: native.Boolean(true)},
})
if err != nil { return err }
fmt.Println(result.Version, result.RustNS, result.Rows)
```

On success, `result.Timing` reports local request encoding, HTTP round trip
through body download and response decoding as Go durations. The round trip
includes `result.RustNS` (server execution in nanoseconds). Local timing is
excluded from JSON. See the [timing boundaries](../../docs/benchmarks/temporal-mixed.md#separating-load-generator-delay-from-service-time).

For [paired HTTP diagnostics](../../docs/benchmarks/temporal-mixed.md#paired-http-diagnostics),
pass `WithTemporalTrace(ctx, uniqueNonzeroToken)` to Read or CommitWithTiming.
Check the echoed ID in Timing.Trace. Match PreviousID with a previous call
before using its socket timings. A zero ID or negative duration indicates
missing telemetry on a traced request. Zero as the requested token disables
the feature. No additional request is issued. The compact read decoder
handles integer, Boolean, null and missing cells. Other wire shapes use
the full JSON decoder and both paths validate the result against the query.

On Linux and macOS, `Trace.RustCPUNS` measures the Rust execution thread.
A non-nil `Trace.Commit` contains paired WallNS and CPUNS arrays ordered
by encoding, writer lock, preparation, RocksDB write, interval index and
revision cache. IndexLockNS belongs to interval index time. Start the
example with `--profile-commits` after the database path for WALSyncNS
within the write stage. Missing CPU or sync times are -1 on traced calls.
The optional `Trace.Commit.Rocks` array carries 18 thread-local counters
from a server built with `velagraph/rocksdb-profile`. A nil array means
unavailable. See the [wire order and units](../../docs/benchmarks/temporal-mixed.md#rocksdb-write-phases-and-wakeup-gaps).
See [profiling and controls](../../docs/benchmarks/temporal-mixed.md#thread-cpu-and-synchronous-commit-stages).

A nil Version resolves the head once. Pass a pointer to a local version for
a historical read. Each call returns the full bounded result in
[walk order](../../docs/TEMPORAL_WALKS.md). Missing cells are nil. A stored
null has a non-nil pointer to native.Null(). The managed gRPC Client and
its certified version selectors retain their separate contract.
