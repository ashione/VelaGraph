use super::*;
use crate::{CancellationToken, ExecutionControl, QueryBatchLimits, Value};

fn vertex(name: &str, valid: Interval) -> TemporalMutation {
    let mut vertex = Vertex::new(7);
    vertex.labels.push("Node".into());
    vertex
        .properties
        .insert("name".into(), Value::Text(name.into()));
    TemporalMutation::Vertex { valid, vertex }
}

#[test]
fn indexed_vertex_borrows_only_the_matching_snapshot_and_interval() {
    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open_with_interval_index(dir.path()).unwrap();
    let all = Interval {
        from: -10,
        to: None,
    };
    let middle = Interval {
        from: 2,
        to: Some(9),
    };
    store.commit(&[vertex("old", all)]).unwrap();
    let pinned = store.view(None, 2).unwrap();
    store.commit(&[vertex("new", middle)]).unwrap();

    let read = |view: &TemporalStoreView<'_>, name: &str, borrowed: bool| {
        let budget = Budget::new(64 << 10);
        let backend = Backend::new(view, &budget);
        assert!(backend.vertex_present(7, &budget).unwrap());
        let work = (backend.rows.get(), backend.bytes.get());
        let v = backend.query_vertex(7, &budget).unwrap().unwrap();
        assert_eq!(matches!(&v.value, Cow::Borrowed(_)), borrowed);
        assert_eq!(v.properties["name"], Value::Text(name.into()));
        assert_eq!(
            &backend.get_vertex(7, &budget).unwrap().unwrap().value,
            v.value.as_ref()
        );
        assert_eq!((backend.rows.get(), backend.bytes.get()), work);
    };
    read(&pinned, "old", true);
    read(&store.view(Some(1), 2).unwrap(), "old", false);
    read(&store.view(None, 1).unwrap(), "old", false);
    read(&store.view(None, 2).unwrap(), "new", true);
    read(&store.view(None, 9).unwrap(), "old", false);

    // A small encoded record with a large decoded charge uses the codec.
    let long = "x".repeat(1100);
    store.commit(&[vertex(&long, all)]).unwrap();
    read(&store.view(None, 2).unwrap(), &long, false);
    store
        .commit(&[TemporalMutation::Absent {
            key: Key::Vertex(7),
            valid: all,
        }])
        .unwrap();
    let latest = store.view(None, 2).unwrap();
    let budget = Budget::new(64 << 10);
    let backend = Backend::new(&latest, &budget);
    assert!(!backend.vertex_present(7, &budget).unwrap());
    assert!(backend.query_vertex(7, &budget).unwrap().is_none());
    read(&pinned, "old", true);
}

#[test]
fn indexed_vertex_retains_full_decode_admission_and_cancellation() {
    // The original head contained a version, ordinal and shared wire slice.
    type WireHead = (u64, u32, Arc<[u8]>);
    type WireRun = (u64, Interval, Option<WireHead>);
    assert_eq!(
        interval_index::ENTRY_BYTES,
        size_of::<Key>() + size_of::<WireRun>()
    );

    let dir = tempfile::tempdir().unwrap();
    let store = TemporalStore::open_with_interval_index(dir.path()).unwrap();
    store
        .commit(&[vertex("A", Interval { from: 0, to: None })])
        .unwrap();
    let view = store.view(None, 0).unwrap();
    let key = Key::Vertex(7);
    let Some(interval_index::Access::Head(head)) = view.indexed(key) else {
        panic!("missing indexed head");
    };
    let encoded = head.payload(key, view.version()).unwrap().unwrap();
    let charge = codec::decode_vertex_accounted(encoded, &Budget::new(4096))
        .unwrap()
        .accounted_bytes();
    assert_eq!(head.vertex().unwrap().1, charge);
    let work = interval_index::ENTRY_BYTES + head.cost();
    let peak = work + charge;
    for (memory, operations, bytes) in [
        (peak - 1, 2, work),
        (peak, 1, work),
        (peak, 2, work - 1),
        (peak, 2, work),
    ] {
        let budget = Budget::new(memory);
        let limits = QueryBatchLimits {
            max_work_operations: operations,
            max_work_bytes: bytes,
            ..Default::default()
        };
        let control = ExecutionControl::new(Default::default(), crate::GREMLIN_DEADLINE).unwrap();
        let backend = Backend::controlled(&view, &budget, &control, limits);
        let result = backend.load_vertex(7, &budget);
        if memory == peak && operations == 2 && bytes == work {
            let v = result.unwrap().unwrap();
            assert!(matches!(v.value, Cow::Borrowed(_)));
            assert_eq!(budget.peak(), peak);
            assert_eq!(budget.used(), charge);
            assert_eq!((backend.rows.get(), backend.bytes.get()), (2, work));
        } else {
            assert!(result.is_err());
        }
        assert_eq!(budget.used(), 0);
    }
    let token = CancellationToken::default();
    let control = ExecutionControl::new(token.clone(), crate::GREMLIN_DEADLINE).unwrap();
    let budget = Budget::new(4096);
    let backend = Backend::controlled(&view, &budget, &control, Default::default());
    assert!(backend.vertex_present(7, &budget).unwrap());
    token.cancel();
    assert!(matches!(
        backend.query_vertex(7, &budget),
        Err(Error::ExecutionCancelled)
    ));
}
