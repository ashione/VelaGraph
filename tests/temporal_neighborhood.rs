use std::time::Duration;
use velagraph::{
    temporal_reference::{Interval, Key},
    temporal_store::{
        BoundedWalk, NeighborRow, NeighborhoodPageError, NeighborhoodQuery, TemporalMutation,
        TemporalStore,
    },
    CancellationToken, Edge, Error, ExecutionControl, GremlinRow, QueryBatchLimits,
    TraversalDirection, Value, Vertex,
};

const VALID: Interval = Interval {
    from: 10,
    to: Some(20),
};
const TTL: Duration = Duration::from_secs(60);

fn vertex(id: u64, name: &str, flag: Option<Value>) -> TemporalMutation {
    let mut vertex = Vertex::new(id);
    vertex
        .properties
        .insert("name".into(), Value::Text(name.into()));
    if let Some(flag) = flag {
        vertex.properties.insert("flag".into(), flag);
    }
    TemporalMutation::Vertex {
        valid: VALID,
        vertex,
    }
}

fn edge(id: u64, from: u64, to: u64) -> TemporalMutation {
    TemporalMutation::Edge {
        valid: VALID,
        edge: Edge::new(id, from, to, "link"),
    }
}

fn control() -> ExecutionControl {
    ExecutionControl::new(Default::default(), TTL).unwrap()
}

fn one_hop() -> NeighborhoodQuery<'static> {
    NeighborhoodQuery {
        walk: BoundedWalk {
            starts: &[1],
            direction: TraversalDirection::Out,
            edge_label: Some("link"),
            min_hops: 1,
            max_hops: 1,
        },
        keys: &[],
        filter: None,
    }
}

#[test]
fn filtered_pages_match_original_gremlin_and_projection_across_concurrent_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open(dir.path()).unwrap();
    let version = store
        .commit(&[
            vertex(1, "root", None),
            vertex(2, "skip", Some(Value::Boolean(false))),
            vertex(3, "old", Some(Value::Null)),
            vertex(4, "four", Some(Value::Null)),
            vertex(5, "five", Some(Value::Null)),
            vertex(6, "missing", None),
            edge(8, 1, 2),
            edge(12, 1, 3),
            edge(11, 1, 3),
            edge(10, 1, 4),
            edge(13, 1, 6),
            edge(14, 2, 5),
            edge(15, 3, 4),
        ])
        .unwrap();
    let view = store.view(None, 10).unwrap();
    let query = NeighborhoodQuery {
        walk: BoundedWalk {
            starts: &[99, 1, 1],
            max_hops: 2,
            ..one_hop().walk
        },
        keys: &["name", "missing", "flag", "name"],
        filter: Some(("flag", &Value::Null)),
    };
    let limits = QueryBatchLimits::default();
    let once = view.neighborhood(query, &control(), limits).unwrap();
    // Independent traversal per depth and point projection at the same V/T.
    // Vertex 2 fails the filter but its child 5 must still be reached.
    let mut expected = Vec::new();
    for start_index in [1, 2] {
        for (depth, text) in [
            (1, "g.V(1).out('link').has('flag',null)"),
            (2, "g.V(1).out('link').out('link').has('flag',null)"),
        ] {
            let ids: Vec<_> = view
                .execute_gremlin(text)
                .unwrap()
                .rows
                .into_iter()
                .map(|row| {
                    let GremlinRow::Vertex(id) = row else {
                        panic!("expected a vertex")
                    };
                    id
                })
                .collect();
            assert_eq!(ids, if depth == 1 { [4, 3, 3] } else { [5, 4, 4] });
            let projected = view
                .project_vertex_properties(&ids, query.keys, &control(), limits)
                .unwrap();
            expected.extend(projected.into_iter().map(|r| NeighborRow {
                start_index,
                depth,
                id: r.id,
                values: r.values.unwrap(),
            }));
        }
    }
    assert_eq!(once, expected);
    let open = |v, t| {
        store
            .view(Some(v), t)
            .unwrap()
            .neighborhood_pages(query, 2, TTL, &control(), limits)
            .unwrap()
    };
    let pages = view
        .neighborhood_pages(query, 2, TTL, &control(), limits)
        .unwrap();
    let first = pages.fetch(None).unwrap();
    assert_eq!((first.version, first.valid_time), (version, 10));
    assert_eq!(first.rows, &once[..2]);
    let mut assembled = first.rows.to_vec();
    let cursor = first.next.unwrap();

    // Join the writer before continuing, so no scheduler or sleep can mask drift.
    let next = std::thread::scope(|s| {
        s.spawn(|| {
            store.commit(&[
                TemporalMutation::Absent {
                    key: Key::Edge(12),
                    valid: VALID,
                },
                TemporalMutation::Absent {
                    key: Key::Edge(14),
                    valid: VALID,
                },
                edge(9, 1, 5),
                vertex(3, "new", Some(Value::Null)),
                vertex(4, "four", Some(Value::Boolean(false))),
            ])
        })
        .join()
        .unwrap()
        .unwrap()
    });
    let fresh = store
        .view(None, 10)
        .unwrap()
        .neighborhood(query, &control(), limits)
        .unwrap();
    assert_eq!(fresh.iter().map(|r| r.id).collect::<Vec<_>>(), [5, 3, 5, 3]);
    assert_eq!(fresh[1].values[0], Some(Value::Text("new".into())));
    for other in [open(version, 10), open(version, 20), open(next, 10)] {
        assert_eq!(
            other.fetch(Some(&cursor)).unwrap_err(),
            NeighborhoodPageError::Mismatch
        );
    }
    assert!(open(version, 20).fetch(None).unwrap().rows.is_empty());
    let second = pages.fetch(Some(&cursor)).unwrap();
    assert_eq!(second.rows[0], assembled[1]); // parallel edges straddle the page boundary
    assert_eq!(
        second.rows[0].values,
        [
            Some(Value::Text("old".into())),
            None,
            Some(Value::Null),
            Some(Value::Text("old".into()))
        ]
    );
    let mut resume = Some(cursor);
    for chunk in once[2..].chunks(2) {
        let page = pages.fetch(Some(&resume.take().unwrap())).unwrap();
        assert_eq!((page.version, page.valid_time), (version, 10));
        assert_eq!(page.rows, chunk);
        assembled.extend_from_slice(page.rows);
        resume = page.next;
    }
    assert!(resume.is_none());
    assert_eq!(assembled, once);
    assert_eq!(view.neighborhood(query, &control(), limits).unwrap(), once);
    drop(view);
    drop(store);
    let reopened = TemporalStore::open(dir.path()).unwrap();
    assert_eq!(
        reopened
            .view(Some(version), 10)
            .unwrap()
            .neighborhood(query, &control(), limits)
            .unwrap(),
        once
    );
}

#[test]
fn one_hop_filters_before_paging_and_counts_all_matches_beyond_one_hundred() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open(dir.path()).unwrap();
    let mut batch = vec![
        vertex(1, "root", None),
        vertex(2, "hit", Some(Value::Integer(1))),
        vertex(3, "miss", Some(Value::Real(1.0))),
    ];
    batch.extend((0..202).map(|id| edge(id, 1, if id % 2 == 0 { 3 } else { 2 })));
    store.commit(&batch).unwrap();
    let view = store.view(None, 19).unwrap();
    let query = NeighborhoodQuery {
        filter: Some(("flag", &Value::Integer(1))),
        ..one_hop()
    };
    let limits = QueryBatchLimits {
        max_rows: 101,
        ..Default::default()
    };
    let pages = view
        .neighborhood_pages(query, 50, TTL, &control(), limits)
        .unwrap();
    let mut cursor = None;
    let mut ids = Vec::new();
    for size in [50, 50, 1] {
        let page = pages.fetch(cursor.as_ref()).unwrap();
        assert_eq!(page.rows.len(), size);
        assert!(page
            .rows
            .iter()
            .all(|r| r.depth == 1 && r.values.is_empty()));
        ids.extend(page.rows.iter().map(|r| GremlinRow::Vertex(r.id)));
        cursor = page.next;
    }
    assert!(cursor.is_none());
    assert_eq!(ids, vec![GremlinRow::Vertex(2); 101]);
    assert_eq!(
        ids,
        view.execute_gremlin("g.V(1).out('link').has('flag',1).limit(101)")
            .unwrap()
            .rows
    );

    for small in [
        QueryBatchLimits {
            max_rows: 100,
            ..limits
        },
        QueryBatchLimits {
            max_work_operations: 1,
            ..limits
        },
        QueryBatchLimits {
            max_live_bytes: 4096,
            ..limits
        },
        QueryBatchLimits {
            max_work_bytes: 1,
            ..limits
        },
    ] {
        assert!(view
            .neighborhood_pages(query, 1, TTL, &control(), small)
            .is_err());
    }
    let empty = NeighborhoodQuery {
        filter: Some(("flag", &Value::Null)),
        ..one_hop()
    };
    let pages = view
        .neighborhood_pages(empty, 1, TTL, &control(), limits)
        .unwrap();
    let page = pages.fetch(None).unwrap();
    assert!(page.rows.is_empty() && page.next.is_none());
    assert!(view
        .neighborhood_pages(
            empty,
            1,
            TTL,
            &control(),
            QueryBatchLimits {
                max_work_operations: 10,
                ..limits
            }
        )
        .is_err());
}

#[test]
fn invalid_shapes_leases_and_cancellation_fail_before_first_page() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open(dir.path()).unwrap();
    let view = store.view(None, 0).unwrap();
    let large = "a".repeat(16 * 1024 + 1);
    let keys = [large.as_str()];
    let open = |q, size, ttl, c: &ExecutionControl| {
        view.neighborhood_pages(q, size, ttl, c, Default::default())
    };
    for (size, ttl) in [
        (0, TTL),
        (1001, TTL),
        (1, Duration::ZERO),
        (1, Duration::from_secs(301)),
    ] {
        assert!(matches!(
            open(one_hop(), size, ttl, &control()),
            Err(Error::InvalidTraversal(_))
        ));
    }
    for query in [
        NeighborhoodQuery {
            keys: &["a"; 65],
            ..one_hop()
        },
        NeighborhoodQuery {
            keys: &keys,
            ..one_hop()
        },
        NeighborhoodQuery {
            filter: Some((&large, &Value::Null)),
            ..one_hop()
        },
    ] {
        assert!(matches!(
            open(query, 1, TTL, &control()),
            Err(Error::TraversalLimitExceeded(_))
        ));
    }
    let invalid = NeighborhoodQuery {
        filter: Some(("flag", &Value::Real(f64::NAN))),
        ..one_hop()
    };
    assert!(matches!(
        open(invalid, 1, TTL, &control()),
        Err(Error::InvalidGraphProperty(_))
    ));
    let token = CancellationToken::default();
    token.cancel();
    let cancelled = ExecutionControl::new(token, TTL).unwrap();
    assert!(matches!(
        open(one_hop(), 1, TTL, &cancelled),
        Err(Error::ExecutionCancelled)
    ));
}

#[test]
fn wide_neighborhood_preserves_snapshot_and_work_limit_across_cache_fills() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open(dir.path()).unwrap();
    let mut changes = vec![vertex(1, "root", None)];
    for id in 2..=65 {
        changes.push(vertex(id, "leaf", Some(Value::Boolean(id % 2 == 0))));
        changes.push(edge(id, 1, id));
    }
    store.commit(&changes).unwrap();
    let view = store.view(None, 10).unwrap();
    let query = NeighborhoodQuery {
        filter: Some(("flag", &Value::Boolean(true))),
        keys: &["name"],
        ..one_hop()
    };
    // Root revision plus one adjacency candidate, edge revision and target
    // revision per leaf, including every filtered-out leaf.
    let exact = QueryBatchLimits {
        max_work_operations: 1 + 64 * 3,
        ..Default::default()
    };
    let short = QueryBatchLimits {
        max_work_operations: exact.max_work_operations - 1,
        ..exact
    };
    for round in 0..3 {
        let rows = view.neighborhood(query, &control(), exact).unwrap();
        assert_eq!(
            rows.iter().map(|r| r.id).collect::<Vec<_>>(),
            (2..=65).step_by(2).collect::<Vec<_>>()
        );
        assert!(rows
            .iter()
            .all(|r| r.values == [Some(Value::Text("leaf".into()))]));
        assert!(view.neighborhood(query, &control(), short).is_err());
        if round == 0 {
            store
                .commit(&[vertex(64, "changed", Some(Value::Boolean(false)))])
                .unwrap();
        }
    }
    let latest = store.view(None, 10).unwrap();
    let rows = latest
        .neighborhood(query, &control(), Default::default())
        .unwrap();
    assert_eq!(rows.len(), 31);
    assert!(!rows.iter().any(|r| r.id == 64));
}
