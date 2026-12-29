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
