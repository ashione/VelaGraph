# Ordered projection point reads in Go

Run from the repository root with the [native build prerequisites](../NATIVE_FFI.md#build-and-run).

```sh
cargo build --locked --release -p velagraph-ffi
export CGO_ENABLED=1 CGO_LDFLAGS="-L$(pwd)/target/release"
export DYLD_LIBRARY_PATH="$(pwd)/target/release" LD_LIBRARY_PATH="$(pwd)/target/release"
cd sdk/go
go test -tags velagraph_native ./native -run '^$' \
  -bench '^BenchmarkProjectionPoints$' -benchtime=250ms -count=3 -cpu=1
```

Each operation reads the full grid of IDs and projections at version 1,
valid time 5. Each projection is a distinct (pair, view). The fixture publishes
256 synthetic rows per projection in a fresh directory, with peer reuse off.
Three of four entries per row are visible, including a repeated ID. Each timed
iteration checks the version, order and all IDs against independent expectations.
The benchmark includes Go encoding, native reads and decoding. Setup and one
warm-up read per case are excluded.

The baseline makes one `Point` call per cell. The batch path calls
`BatchPoints` once per 256 cells or fewer. The 256 × 2 and 256 × 4 grids
therefore take two and four calls. Each call gets its own snapshot. The fixture
uses explicit versions throughout and has no concurrent writes.

## Local reference run

The table shows the median of three Go benchmark means in microseconds for
the **whole grid**, with each cell reporting `Point` / `BatchPoints`. The
reference run used Go 1.23.2 on an Apple M2 Pro (macOS arm64), one Go CPU and a release native build.

| IDs | One projection | Two projections | Four projections |
| ---: | ---: | ---: | ---: |
| 1 | 4.22 / 4.98 | 8.88 / 9.21 | 18.84 / 14.34 |
| 8 | 33.43 / 21.18 | 74.51 / 42.90 | 145.42 / 85.72 |
| 64 | 269.78 / 154.46 | 592.54 / 307.34 | 1106.92 / 623.65 |
| 256 | 1181.82 / 609.87 | 2538.42 / 1270.88 | 4634.56 / 2559.67 |

`Point` was cheaper for one ID with one or two projections in this run.
`BatchPoints` took less time on the larger grids. Results depend on row
width, locality, cache state and platform. These in-process measurements give
no estimate of service latency or network costs.
