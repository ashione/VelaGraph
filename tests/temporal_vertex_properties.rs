use std::time::Duration;
use velagraph::{
    temporal_reference::{Interval, Key},
    temporal_store::{TemporalMutation, TemporalStore},
    CancellationToken, Error, ExecutionControl, QueryBatchLimits, Value, Vertex,
};

fn put(id: u64, n: i64, from: i64) -> TemporalMutation {
    let mut vertex = Vertex::new(id);
    vertex.properties.insert("n".into(), Value::Integer(n));
    vertex.properties.insert("nil".into(), Value::Null);
    vertex
        .properties
        .insert("text".into(), Value::Text("x".repeat(2048)));
    TemporalMutation::Vertex {
        valid: Interval { from, to: None },
        vertex,
    }
}

fn control() -> ExecutionControl {
    ExecutionControl::new(CancellationToken::default(), Duration::from_secs(10)).unwrap()
}

#[test]
fn projection_matches_point_reads_across_updates_deletion_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open(dir.path()).unwrap();
    let v1 = store.commit(&[put(0, 5, 0), put(u64::MAX, 8, 0)]).unwrap();
    let old = store.view(None, 10).unwrap();
    let v2 = store
        .commit(&[
            put(0, 6, 10),
            TemporalMutation::Absent {
                key: Key::Vertex(u64::MAX),
                valid: Interval {
                    from: 10,
                    to: Some(20),
                },
            },
        ])
        .unwrap();
    let keys = ["n", "missing", "nil", "n"];
    let ids = [u64::MAX, 0, 1, 0];
    let before = old
        .project_vertex_properties(&ids, &keys, &control(), QueryBatchLimits::default())
        .unwrap();
    assert_eq!(
        before[1].values,
        Some(vec![
            Some(Value::Integer(5)),
            None,
            Some(Value::Null),
            Some(Value::Integer(5))
        ])
    );
    assert_eq!(before[1], before[3]);
    assert_eq!(before[2].values, None);
    drop(old);
    drop(store);

    let reopened = TemporalStore::open(dir.path()).unwrap();
    for (version, time) in [(v1, 10), (v2, 9), (v2, 10), (v2, 19), (v2, 20)] {
        let view = reopened.view(Some(version), time).unwrap();
        let rows = view
            .project_vertex_properties(&ids, &keys, &control(), QueryBatchLimits::default())
            .unwrap();
        assert_eq!(rows.len(), ids.len());
        for (row, id) in rows.iter().zip(ids) {
            let vertex = view.get_vertex(id).unwrap();
            assert_eq!(row.id, id);
            assert_eq!(
                row.values,
                vertex.map(|v| keys.iter().map(|k| v.properties.get(*k).cloned()).collect())
            );
        }
        if version == v1 || time < 10 {
            assert_eq!(rows, before);
        } else {
            assert_eq!(rows[0].values.is_none(), time < 20);
            assert_eq!(rows[1].values.as_ref().unwrap()[0], Some(Value::Integer(6)));
        }
    }
}

#[test]
fn projection_rejects_shape_before_key_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open(dir.path()).unwrap();
    let view = store.view(None, 0).unwrap();
    let limits = QueryBatchLimits {
        max_rows: 1,
        ..Default::default()
    };
    let oversized = "x".repeat(16 * 1024 + 1);
    for (ids, message) in [
        (&[1, 2][..], "property projection shape"),
        (&[1][..], "property projection key bytes"),
    ] {
        assert!(matches!(
            view.project_vertex_properties(ids, &[&oversized], &control(), limits),
            Err(Error::TraversalLimitExceeded(reason)) if reason == message
        ));
    }
}

#[test]
fn projection_charges_distinct_reads_and_all_output_positions() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open(dir.path()).unwrap();
    store.commit(&[put(1, 10, 0), put(2, 20, 0)]).unwrap();
    let view = store.view(None, 0).unwrap();
    let read = |ids: &[u64], keys: &[&str], limits| {
        view.project_vertex_properties(ids, keys, &control(), limits)
    };
    let limits = QueryBatchLimits {
        max_work_operations: 1,
        ..Default::default()
    };
    let full = read(&[1; 64], &["n"; 64], limits).unwrap();
    assert_eq!(full.len(), 64);
    assert!(full
        .iter()
        .all(|r| r.values.as_ref().unwrap() == &vec![Some(Value::Integer(10)); 64]));
    assert!(read(&[1, 2], &["n"], limits).is_err());
    assert!(read(
        &[1],
        &["n"],
        QueryBatchLimits {
            max_work_bytes: 1,
            ..limits
        }
    )
    .is_err());
    for (ids, keys) in [
        (&[][..], &["n"][..]),
        (&[1], &[]),
        (&[1; 65], &["n"]),
        (&[1], &["n"; 65]),
    ] {
        assert!(matches!(
            read(ids, keys, limits),
            Err(Error::TraversalLimitExceeded(_))
        ));
    }
    let key = "x".repeat(16 * 1024);
    assert_eq!(
        read(&[1], &[&key], limits).unwrap()[0].values,
        Some(vec![None])
    );
    assert!(read(&[1], &[&key, "n"], limits).is_err());
    assert!(read(
        &[1, 1],
        &["n"],
        QueryBatchLimits {
            max_queries: 1,
            ..limits
        }
    )
    .is_err());
    assert!(read(
        &[9, 9],
        &["absent", "nil"],
        QueryBatchLimits {
            max_rows: 3,
            ..limits
        }
    )
    .is_err());

    // Account repeated text payloads even when the revision only costs one read.
    let tight = QueryBatchLimits {
        max_live_bytes: 32 * 1024,
        ..limits
    };
    assert!(read(&[1], &["text"], tight).is_ok());
    assert!(matches!(
        read(&[1; 32], &["text"], tight),
        Err(Error::TraversalLimitExceeded(_))
    ));
    assert!(matches!(
        read(&[1], &["text"; 32], tight),
        Err(Error::TraversalLimitExceeded(_))
    ));
    let token = CancellationToken::default();
    token.cancel();
    let cancelled = ExecutionControl::new(token, Duration::from_secs(1)).unwrap();
    assert!(matches!(
        view.project_vertex_properties(&[1], &["n"], &cancelled, limits),
        Err(Error::ExecutionCancelled)
    ));
    let expired = ExecutionControl::new(Default::default(), Duration::ZERO).unwrap();
    assert!(matches!(
        view.project_vertex_properties(&[1], &["n"], &expired, limits),
        Err(Error::ExecutionDeadlineExceeded)
    ));
}

#[test]
#[ignore = "manual temporal projection microbenchmark"]
fn compare_prepared_projection() {
    use std::time::Instant;
    use velagraph::{GremlinBindings, GremlinParameters, GremlinQuery, GremlinRow};

    let keys = ["p0", "p1", "p2", "p3", "p4"];
    let ids: Vec<u64> = (1..=32).collect();
    let expected = |id: u64, i: usize| Value::Integer(id as i64 * 10 + i as i64);
    let mutations: Vec<_> = ids
        .iter()
        .map(|&id| {
            let mut vertex = Vertex::new(id);
            for (i, key) in keys.iter().enumerate() {
                vertex.properties.insert((*key).into(), expected(id, i));
            }
            TemporalMutation::Vertex {
                valid: Interval { from: 0, to: None },
                vertex,
            }
        })
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open(dir.path()).unwrap();
    let version = store.commit(&mutations).unwrap();
    let view = store.view(Some(version), 10).unwrap();
    let plans = keys.map(|key| {
        GremlinQuery::parse(&format!("g.V(1).values('{key}')"))
            .unwrap()
            .prepare(GremlinParameters {
                start_ids: true,
                has_value_steps: vec![],
            })
            .unwrap()
    });
    for len in [1, 8, 32] {
        let ids = &ids[..len];
        let read = |project: bool| {
            let ctl = control();
            if project {
                let rows = view
                    .project_vertex_properties(ids, &keys, &ctl, Default::default())
                    .unwrap();
                assert_eq!(rows.len(), len);
                for (row, &id) in rows.iter().zip(ids) {
                    assert_eq!(row.id, id);
                    let values = row.values.as_ref().unwrap();
                    assert_eq!(values.len(), keys.len());
                    for (i, cell) in values.iter().enumerate() {
                        assert_eq!(*cell, Some(expected(id, i)));
                    }
                }
            } else {
                for page in ids.chunks(64 / keys.len()) {
                    let mut queries = Vec::with_capacity(page.len() * keys.len());
                    for id in page {
                        for plan in &plans {
                            queries.push(
                                plan.bind(GremlinBindings {
                                    start_ids: Some(std::slice::from_ref(id)),
                                    values: &[],
                                })
                                .unwrap(),
                            );
                        }
                    }
                    let results = view
                        .execute_query_batch(&queries, &ctl, Default::default())
                        .unwrap();
                    assert_eq!(results.len(), queries.len());
                    for (i, result) in results.iter().enumerate() {
                        assert_eq!(
                            result.rows,
                            [GremlinRow::Value(expected(
                                page[i / keys.len()],
                                i % keys.len()
                            ))]
                        );
                    }
                }
            }
        };
        read(false);
        read(true);
        for round in 0..5 {
            for project in [round % 2 == 0, round % 2 != 0] {
                let start = Instant::now();
                for _ in 0..100 {
                    read(project);
                }
                let ns = start.elapsed().as_nanos() / 100;
                println!("ids={len} project={project} ns/op={ns}");
            }
        }
    }
}
