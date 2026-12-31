//! Indexed and ordinary lookups at the same V/T must agree on identities and values.
use std::time::Duration;
use velagraph::{
    temporal_reference::{Interval, Key},
    temporal_store::{
        BoundedWalk, NeighborhoodQuery, TemporalMutation, TemporalStore, TemporalStoreError,
    },
    Edge, ExecutionControl, QueryBatchLimits, TraversalDirection, Value, Vertex,
};

const INITIAL: Interval = Interval { from: 0, to: None };
const CHANGE: Interval = Interval {
    from: 10,
    to: Some(20),
};

fn vertex(id: u64, valid: Interval, epoch: i64) -> TemporalMutation {
    let mut vertex = Vertex::new(id);
    vertex
        .properties
        .insert("epoch".into(), Value::Integer(epoch));
    TemporalMutation::Vertex { valid, vertex }
}

fn link(to: u64, valid: Interval) -> TemporalMutation {
    TemporalMutation::Edge {
        valid,
        edge: Edge::new(1, 1, to, "link"),
    }
}

fn query() -> NeighborhoodQuery<'static> {
    NeighborhoodQuery {
        walk: BoundedWalk {
            starts: &[1],
            direction: TraversalDirection::Out,
            edge_label: Some("link"),
            min_hops: 1,
            max_hops: 1,
        },
        keys: &["epoch"],
        filter: None,
    }
}

fn control() -> ExecutionControl {
    ExecutionControl::new(Default::default(), Duration::from_secs(5)).unwrap()
}

#[test]
fn long_run_keeps_old_coordinates_with_bounded_actual_work() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open_with_interval_index(dir.path()).unwrap();
    store
        .commit(&[
            vertex(1, INITIAL, 0),
            vertex(2, INITIAL, 0),
            link(2, INITIAL),
        ])
        .unwrap();
    let fixed = store.view(None, 10).unwrap();
    for epoch in 1..=4097 {
        store
            .commit(&[vertex(2, CHANGE, epoch), link(2, CHANGE)])
            .unwrap();
    }
    assert_eq!(fixed.version(), 1);
    assert_eq!(
        fixed.get_vertex(2).unwrap().unwrap().properties["epoch"],
        Value::Integer(0)
    );
    for (version, time, epoch) in [
        (4098, 9, 0),
        (4098, 10, 4097),
        (4098, 19, 4097),
        (4098, 20, 0),
        (4097, 9, 0),
        (4097, 10, 4096),
        (1, 10, 0),
    ] {
        let view = store.view(Some(version), time).unwrap();
        assert_eq!(view.version(), version);
        assert_eq!(view.get_edge(1).unwrap().unwrap().to, 2);
        let value = Value::Integer(epoch);
        assert_eq!(
            view.get_vertex(2).unwrap().unwrap().properties["epoch"],
            value
        );
        // One adjacency candidate plus at most one index and one record per identity.
        let limits = QueryBatchLimits {
            max_work_operations: 7,
            ..Default::default()
        };
        let rows = view.neighborhood(query(), &control(), limits).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values, [Some(value)]);
        if version == 4098 {
            for small in [
                QueryBatchLimits {
                    max_work_operations: 6,
                    ..limits
                },
                QueryBatchLimits {
                    max_work_bytes: 1,
                    ..limits
                },
                QueryBatchLimits {
                    max_live_bytes: 1,
                    ..limits
                },
            ] {
                assert!(view.neighborhood(query(), &control(), small).is_err());
            }
        }
    }
    drop(fixed);
    drop(store);
    // The index is advisory. No purging, work-cap increase or unproven jump on reopen.
    for open in [TemporalStore::open_with_interval_index, TemporalStore::open] {
        let store = open(dir.path()).unwrap();
        let view = store.view(None, 9).unwrap();
        assert!(matches!(view.get_vertex(2), Err(TemporalStoreError::Limit)));
        assert!(view
            .neighborhood(query(), &control(), Default::default())
            .is_err());
        assert!(store
            .view(Some(1), 9)
            .unwrap()
            .get_edge(1)
            .unwrap()
            .is_some());
    }
}

#[test]
fn changing_intervals_multiple_rows_and_tombstones_match_plain_storage() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let fast = TemporalStore::open_with_interval_index(a.path()).unwrap();
    let plain = TemporalStore::open(b.path()).unwrap();
    let tail = Interval { from: 20, to: None };
    let overlap = Interval {
        from: 15,
        to: Some(25),
    };
    let mut oversized = Vertex::new(2);
    oversized
        .properties
        .insert("long".into(), Value::Text("x".repeat(3000)));
    let batches = [
        vec![
            vertex(1, INITIAL, 0),
            vertex(2, INITIAL, 0),
            vertex(3, INITIAL, 0),
            link(2, INITIAL),
        ],
        vec![link(3, CHANGE), vertex(3, CHANGE, 1)],
        vec![vertex(3, CHANGE, 2), link(2, CHANGE)],
        vec![
            link(3, CHANGE),
            link(2, tail),
            vertex(3, tail, 3),
            vertex(3, CHANGE, 4),
        ],
        vec![
            link(3, overlap),
            TemporalMutation::Absent {
                valid: overlap,
                key: Key::Vertex(3),
            },
        ],
        vec![TemporalMutation::Absent {
            valid: overlap,
            key: Key::Edge(1),
        }],
        vec![],
        vec![
            TemporalMutation::Vertex {
                valid: CHANGE,
                vertex: oversized,
            },
            link(2, CHANGE),
        ],
        vec![vertex(2, CHANGE, 6), link(3, CHANGE)],
    ];
    let mut last = 0;
    for batch in &batches {
        last = fast.commit(batch).unwrap();
        assert_eq!(plain.commit(batch).unwrap(), last);
    }
    assert!(matches!(
        fast.commit(&[link(2, overlap), link(3, CHANGE)]),
        Err(TemporalStoreError::AmbiguousBatch)
    ));
    assert_eq!(fast.view(None, 9).unwrap().version(), last);
    for v in 0..=last {
        for t in [-1, 0, 9, 10, 14, 15, 19, 20, 24, 25, i64::MAX] {
            let lhs = fast.view(Some(v), t).unwrap();
            let rhs = plain.view(Some(v), t).unwrap();
            assert_eq!(lhs.get_edge(1).unwrap(), rhs.get_edge(1).unwrap());
            for key in [1, 2, 3, 99] {
                assert_eq!(lhs.get_vertex(key).unwrap(), rhs.get_vertex(key).unwrap());
            }
            assert_eq!(
                lhs.neighborhood(query(), &control(), Default::default())
                    .unwrap(),
                rhs.neighborhood(query(), &control(), Default::default())
                    .unwrap(),
            );
        }
    }
}

#[test]
fn concurrent_views_pin_exact_generation_and_keep_requested_version() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open_with_interval_index(dir.path()).unwrap();
    store.commit(&[vertex(1, INITIAL, 1)]).unwrap();
    let fixed = store.view(None, 10).unwrap();
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            for i in 2..=256 {
                store.commit(&[vertex(1, CHANGE, i)]).unwrap();
            }
        });
        for _ in 0..500 {
            let current = store.view(None, 10).unwrap();
            let expected = current.version() as i64;
            assert_eq!(
                current.get_vertex(1).unwrap().unwrap().properties["epoch"],
                Value::Integer(expected)
            );
            assert_eq!(
                store
                    .view(None, 9)
                    .unwrap()
                    .get_vertex(1)
                    .unwrap()
                    .unwrap()
                    .properties["epoch"],
                Value::Integer(1)
            );
        }
        writer.join().unwrap();
    });
    assert_eq!(
        fixed.get_vertex(1).unwrap().unwrap().properties["epoch"],
        Value::Integer(1)
    );
}

#[test]
fn saturation_keeps_existing_heads_current_and_falls_back_for_new_keys() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open_with_interval_index(dir.path()).unwrap();
    for first in (1..=8192).step_by(256) {
        let batch: Vec<_> = (first..first + 256)
            .map(|id| vertex(id, INITIAL, 0))
            .collect();
        store.commit(&batch).unwrap();
    }
    store
        .commit(&[vertex(1, INITIAL, 1), vertex(8193, INITIAL, 2)])
        .unwrap();
    let view = store.view(None, 0).unwrap();
    assert_eq!(
        view.get_vertex(1).unwrap().unwrap().properties["epoch"],
        Value::Integer(1)
    );
    let one = QueryBatchLimits {
        max_work_operations: 1,
        ..Default::default()
    };
    // The indexed key charges one entry and one record. The unadmitted key
    // resolves on its first storage row, without an index hit.
    assert!(view
        .project_vertex_properties(&[1], &["epoch"], &control(), one)
        .is_err());
    let row = view
        .project_vertex_properties(&[8193], &["epoch"], &control(), one)
        .unwrap();
    assert_eq!(row[0].values, Some(vec![Some(Value::Integer(2))]));
}
