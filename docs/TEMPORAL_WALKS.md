# Bounded walks on one local temporal view

[Path lookup #364](https://github.com/ashione/VelaGraph/issues/364) uses the
[durable local temporal store](TEMPORAL_STORE.md). A caller can select an
older committed V, or resolve the local head once. All starts, edges and
endpoints use that same snapshot and valid time T in UTC microseconds.
Intervals include their lower bound and exclude their upper bound.

```rust
use velagraph::{ExecutionControl, TraversalDirection, GREMLIN_DEADLINE};
use velagraph::temporal_store::{BoundedWalk, TemporalStore};

fn example(db: &TemporalStore, v: u64, t: i64) -> Result<(), Box<dyn std::error::Error>> {
    let view = db.view(Some(v), t)?;
    let control = ExecutionControl::new(Default::default(), GREMLIN_DEADLINE)?;
    let walk = BoundedWalk {
        starts: &[7, 2, 7],
        direction: TraversalDirection::Out,
        edge_label: Some("link"),
        min_hops: 0,
        max_hops: 2,
    };
    for path in view.directed_paths(walk, &control, Default::default())? {
        println!("{} {:?}", path.start_index, path.elements);
    }
    Ok(())
}
```

Choose `Out`, `In` or `Both` and an exact graph label (or `None` for all).
The same selection applies at each hop. Depth satisfies
`0 <= min_hops <= max_hops <= 3`. Depth zero emits the visible vertex alone.
A missing start or a walk with no eligible depth produces no rows. Each result
carries the original zero-based input position and alternating vertex, edge,
vertex IDs in traversal order. Input positions come first, then increasing
depth, then lexicographic edge ID sequence. Parallel edges, duplicate starts
and cyclic walks survive. Both directions together visit a self-loop once per
expansion. An edge and both endpoints must all be visible at V/T.

The implementation uses the Gremlin executor's vertex rows and indexed
expansion once per frontier. It shares one backend, memo, cooperative deadline
and memory budget across starts. Running a separate textual query per depth
would repeat prefix work and impose the default 100-result cap. The new
typed API preserves the full bounded result and leaves text semantics intact.
There are no storage changes, distributed guarantees or new language steps.

`QueryBatchLimits` can tighten the defaults. Allow 1–64 input positions
(`max_queries`), at most 10,000 visited vertices counting all walk prefixes
including each visible start, and at most `max_rows` returned paths (10,000
by default). The existing temporal ceilings of 4,096 backend rows and 64 MiB
of work, 64 MiB of accounted live memory and five seconds still apply.
Exceeded limits, cancellation or a storage error discard the entire result.
Run `cargo test --locked -p velagraph --test temporal_paths` for branching,
cycles, missing vertices, bounds, disjoint intervals, corrections and reopen.

## Filtered neighborhood pages

[Neighborhood paging #365](https://github.com/ashione/VelaGraph/issues/365)
projects each emitted walk's endpoint. Use depth 1..=1 for one hop, 2..=2
for exactly two, or 1..=3 for up to three. The filter only selects output
rows. Traversal can cross an intermediate vertex that fails it.

```rust
use velagraph::temporal_store::NeighborhoodQuery;
use velagraph::Value;
use std::time::Duration;

// Using the view, walk and control above.
let query = NeighborhoodQuery {
    walk: BoundedWalk { min_hops: 1, ..walk },
    keys: &["name", "rank"],
    filter: Some(("active", &Value::Boolean(true))),
};
let pages = view.neighborhood_pages(query, 32, Duration::from_secs(30),
                                    &control, Default::default())?;
let mut cursor = None;
loop {
    let page = pages.fetch(cursor.as_ref())?;
    for row in page.rows {
        println!("{} {} {:?}", row.start_index, row.id, row.values);
    }
    let Some(next) = page.next else { break };
    cursor = Some(next);
}
```

* `view.neighborhood(query, &control, limits)` gives the equivalent single
  read. Order and multiplicity follow the paths above, including identical
  projected neighbors reached through different edges. Keys retain order
  and duplicates. Empty keys select IDs, start positions and depths only.
  Missing keys give `None` and explicit nulls give `Some(Value::Null)`.
* The optional predicate compares one property by typed equality before
  projection and paging. It need not appear in the projection. A missing key
  fails even an explicit-null test. Non-finite reals are rejected. Allow up to
  64 projection keys totaling 16 KiB and separately 16 KiB of filter key
  and text. The row limit counts matching endpoints. All visited prefixes
  still consume work, and all selected cells consume memory.
* Open builds the bounded result once on the original view, copying selected
  cells directly from the active frontier. Errors during open return no pages.
  This trades first-page latency and retained memory for stable replay and
  no rescans, even after dropping the source view. Each page returns the
  original V/T and borrows up to 1–1,000 rows as configured. Empty results
  give one empty page without a continuation.
* Each open owns a unique in-process identity. A cursor from any other open
  returns `Mismatch`, even for an identical query. Replay and restart with
  `None` are allowed until the nonrenewable, monotonic lease expires (positive,
  at most 300 seconds after materialization). At or after expiry fetch returns
  `Expired`. Drop the handle to release rows. A cursor alone retains no data.
  There is no serialized cursor, process recovery or server-side registry.

Run `cargo test --locked -p velagraph --test temporal_neighborhood` and
`cargo test --locked -p velagraph --lib lease_is_exclusive` to check the
cross-page write, ordering, mismatch and exact expiry boundaries.
