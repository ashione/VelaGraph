use std::time::Duration;
use velagraph::{
    temporal_reference::{Interval, Key},
    temporal_store::{BoundedWalk, TemporalMutation, TemporalPath, TemporalStore},
    CancellationToken, Edge, Error, ExecutionControl, GremlinRow,
    PathElement::{Edge as E, Vertex as V},
    QueryBatchLimits, TraversalDirection, Vertex,
};

const ALWAYS: Interval = Interval { from: 0, to: None };

fn vertex(id: u64) -> TemporalMutation {
    TemporalMutation::Vertex {
        valid: ALWAYS,
        vertex: Vertex::new(id),
    }
}
fn edge(id: u64, from: u64, to: u64, valid: Interval) -> TemporalMutation {
    TemporalMutation::Edge {
        valid,
        edge: Edge::new(id, from, to, "link"),
    }
}
fn walk(starts: &[u64]) -> BoundedWalk<'_> {
    BoundedWalk {
        starts,
        direction: TraversalDirection::Out,
        edge_label: Some("link"),
        min_hops: 0,
        max_hops: 2,
    }
}
fn control() -> ExecutionControl {
    ExecutionControl::new(CancellationToken::default(), Duration::from_secs(10)).unwrap()
}

#[test]
fn ordered_walks_preserve_every_input_position_branch_parallel_edge_and_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open(dir.path()).unwrap();
    store
        .commit(&[
            vertex(1),
            vertex(2),
            vertex(3),
            vertex(4),
            edge(12, 1, 2, ALWAYS),
            edge(10, 1, 3, ALWAYS),
            edge(11, 1, 2, ALWAYS),
            edge(14, 2, 1, ALWAYS),
            edge(13, 3, 3, ALWAYS),
            TemporalMutation::Edge {
                valid: ALWAYS,
                edge: Edge::new(9, 1, 4, "other"),
            },
            edge(8, 1, 99, ALWAYS),
        ])
        .unwrap();
    let view = store.view(None, 0).unwrap();
    let read = |w| {
        view.directed_paths(w, &control(), QueryBatchLimits::default())
            .unwrap()
    };
    let expected = [
        vec![V(1)],
        vec![V(1), E(10), V(3)],
        vec![V(1), E(11), V(2)],
        vec![V(1), E(12), V(2)],
        vec![V(1), E(10), V(3), E(13), V(3)],
        vec![V(1), E(11), V(2), E(14), V(1)],
        vec![V(1), E(12), V(2), E(14), V(1)],
    ];
    let mut rows = Vec::new();
    for start_index in [1, 2] {
        rows.extend(expected.iter().cloned().map(|elements| TemporalPath {
            start_index,
            elements,
        }));
    }
    rows.push(TemporalPath {
        start_index: 3,
        elements: vec![V(4)],
    });
    assert_eq!(read(walk(&[99, 1, 1, 4])), rows);
    assert!(read(BoundedWalk {
        min_hops: 1,
        ..walk(&[4, 99])
    })
    .is_empty());
    let incoming = read(BoundedWalk {
        direction: TraversalDirection::In,
        min_hops: 1,
        max_hops: 1,
        ..walk(&[2])
    });
    assert_eq!(
        incoming
            .iter()
            .map(|p| GremlinRow::Path(p.elements.clone()))
            .collect::<Vec<_>>(),
        view.execute_gremlin("g.V(2).in('link').path()")
            .unwrap()
            .rows
    );
    let both = read(BoundedWalk {
        direction: TraversalDirection::Both,
        min_hops: 1,
        max_hops: 1,
        ..walk(&[3])
    });
    assert_eq!(both.len(), 2); // self-loop occurs once
    assert_eq!(
        read(BoundedWalk {
            edge_label: None,
            min_hops: 1,
            max_hops: 1,
            ..walk(&[1])
        })
        .len(),
        4
    );
    assert_eq!(
        read(BoundedWalk {
            max_hops: 0,
            ..walk(&[4, 99])
        })
        .len(),
        1
    );
    assert_eq!(
        read(BoundedWalk {
            min_hops: 3,
            max_hops: 3,
            ..walk(&[1])
        })
        .len(),
        7
    );
}

#[test]
fn disjoint_edges_never_compose_and_corrections_require_a_new_version() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open(dir.path()).unwrap();
    let first = store
        .commit(&[
            vertex(1),
            vertex(2),
            vertex(3),
            edge(
                1,
                1,
                2,
                Interval {
                    from: 1,
                    to: Some(5),
                },
            ),
            edge(
                2,
                2,
                3,
                Interval {
                    from: 5,
                    to: Some(10),
                },
            ),
        ])
        .unwrap();
    let pinned = store.view(None, 5).unwrap();
    let next = store
        .commit(&[edge(
            1,
            1,
            2,
            Interval {
                from: 5,
                to: Some(10),
            },
        )])
        .unwrap();
    let last = store
        .commit(&[TemporalMutation::Absent {
            key: Key::Vertex(2),
            valid: Interval {
                from: 6,
                to: Some(7),
            },
        }])
        .unwrap();
    let w = BoundedWalk {
        min_hops: 1,
        ..walk(&[1])
    };
    assert!(pinned
        .directed_paths(w, &control(), Default::default())
        .unwrap()
        .is_empty());
    drop(pinned);
    drop(store);
    let db = TemporalStore::open(dir.path()).unwrap();
    for (version, t, expected) in [
        (first, 0, 0),
        (first, 1, 1),
        (first, 4, 1),
        (first, 5, 0),
        (first, 9, 0),
        (next, 5, 2),
        (next, 10, 0),
        (last, 6, 0),
        (last, 7, 2),
    ] {
        let view = db.view(Some(version), t).unwrap();
        let paths = view
            .directed_paths(w, &control(), Default::default())
            .unwrap();
        assert_eq!(paths.len(), expected, "V={version} T={t}");
    }
}

#[test]
fn no_default_result_truncation_or_per_start_budget_reset() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open(dir.path()).unwrap();
    let mut batch = vec![vertex(1), vertex(2)];
    batch.extend((1..=101).map(|id| edge(id, 1, 2, ALWAYS)));
    store.commit(&batch).unwrap();
    let view = store.view(None, 0).unwrap();
    let w = BoundedWalk {
        min_hops: 1,
        max_hops: 1,
        ..walk(&[1, 1])
    };
    let read = |w, limits| view.directed_paths(w, &control(), limits);
    let limits = QueryBatchLimits::default();
    assert_eq!(
        read(
            w,
            QueryBatchLimits {
                max_rows: 202,
                ..limits
            }
        )
        .unwrap()
        .len(),
        202
    );
    for small in [
        QueryBatchLimits {
            max_rows: 201,
            ..limits
        },
        QueryBatchLimits {
            max_queries: 1,
            ..limits
        },
        QueryBatchLimits {
            max_work_operations: 204,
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
        assert!(read(w, small).is_err());
    }
    for bad in [
        BoundedWalk { starts: &[], ..w },
        BoundedWalk {
            starts: &[1; 65],
            ..w
        },
        BoundedWalk { min_hops: 2, ..w },
        BoundedWalk { max_hops: 4, ..w },
        BoundedWalk {
            edge_label: Some("!"),
            ..w
        },
    ] {
        assert!(read(bad, limits).is_err());
    }
    let token = CancellationToken::default();
    token.cancel();
    let cancelled = ExecutionControl::new(token, Duration::from_secs(1)).unwrap();
    assert!(matches!(
        view.directed_paths(w, &cancelled, limits),
        Err(Error::ExecutionCancelled)
    ));
    let expired = ExecutionControl::new(Default::default(), Duration::ZERO).unwrap();
    assert!(matches!(
        view.directed_paths(w, &expired, limits),
        Err(Error::ExecutionDeadlineExceeded)
    ));
}
