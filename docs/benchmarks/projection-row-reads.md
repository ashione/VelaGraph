# Ordered projection row reads

Run the release benchmark three times from the repository root.

```sh
cargo build --locked --release -p velagraph --example projection_row_reads
for run in 1 2 3; do target/release/examples/projection_row_reads; done
```

Each fixture starts in a fresh RocksDB directory. It publishes 2,048 distinct
rows using seed batches of 16 and reopens the store before reading. The dense
fixtures have 4 or 512 entries per row. The sparse historical fixture starts
with 512 entries per row, removes 15 of every 16 rows, pins that version,
then updates eight hot IDs round-robin in 256 further publications.

* Full scan compares paged enumeration (128 candidates/page) to calling
  `Point` on every ID in the known synthetic universe. Report P50 of 15 full
  enumerations per method.
* Batch membership compares one `ContainsRows` call to 128 `Point` calls at
  the same version. Report P50 and P99 of 400 whole batches, using the same
  fixed-seed ID sequence sampled from twice the seeded keyspace. The Point
  baseline uses a valid time outside all entry intervals and checks row
  presence. Each method receives one warm-up trial per measurement.
* Trial order alternates. Both methods must equal the independently generated
  expected results on every trial. Measurements cover the local Rust API on
  one thread. Seed publication P50 measures exactly 128 batches of 16 initial
  row sets per fixture. Deletions and subsequent history updates are excluded
  from this timing. Seed latency and closed WAL+SST sizes are fixture costs
  shared by both read methods. Read-only changes add no index or publication
  writes.

## Local reference run

macOS arm64, rustc 1.95.0, release profile, peer reuse off. Values are medians
of the three per-run percentile estimates. Time units are microseconds; scan
values cover the whole enumeration and batch values cover all 128 IDs.

| Fixture | Scan P50 Point / page | Batch P50 Point / contains | Batch P99 Point / contains | Seed publish P50 | WAL+SST bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| narrow_dense | 5182.2 / 319.7 | 312.8 / 85.0 | 465.0 / 146.4 | 64.8 | 263,278 |
| wide_dense | 8477.9 / 862.1 | 439.2 / 82.4 | 1117.6 / 191.9 | 211.7 | 25,239,876 |
| wide_sparse_history | 5316.3 / 1727.9 | 318.3 / 83.2 | 705.1 / 200.0 | 206.1 | 28,462,386 |

The sparse fixture examines deleted candidates as well as live rows. Cache state, compaction and hardware affect absolute timing. Speed ratios are descriptive; correctness checks are the portable pass/fail criteria.
