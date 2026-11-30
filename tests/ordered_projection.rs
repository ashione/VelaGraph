use std::{sync::Barrier, time::Duration};
use velagraph::{
    ordered_projection::{
        Entry, ProjectionStore, RowChange,
        View::{First, Second},
    },
    CancellationToken, Error, ExecutionControl,
};
fn control() -> ExecutionControl {
    ExecutionControl::new(CancellationToken::default(), Duration::from_secs(10)).unwrap()
}
fn row(id: u64, ids: &[u64]) -> RowChange {
    RowChange::Set {
        id,
        entries: ids
            .iter()
            .map(|n| Entry {
                id: *n,
                from: -2,
                to: 10,
            })
            .collect(),
    }
}
#[test]
fn membership_time_order_isolation_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let c = control();
    let ids = [4, 3, 3, 2, 1];
    {
        let db = ProjectionStore::open(dir.path(), true).unwrap();
        for view in [First, Second] {
            db.publish(42, view, 0, &[row(1, &ids), row(123, &[])], &c)
                .unwrap();
        }
        db.publish(42, Second, 1, &[row(1, &[4, 3, 8, 2, 1])], &c)
            .unwrap();
        db.publish(42, First, 1, &[RowChange::Remove { id: 1 }], &c)
            .unwrap();
    }
    // Reopening with reuse disabled still resolves old immutable references.
    let db = ProjectionStore::open(dir.path(), false).unwrap();
    let point = |pair, view, v, t, id| db.point(pair, view, v, t, id, &c).unwrap().ids;
    assert_eq!(point(42, First, None, 0, 1), None);
    assert_eq!(point(42, First, Some(1), -2, 1), Some(ids.to_vec()));
    assert_eq!(point(42, Second, Some(1), 0, 1), Some(ids.to_vec()));
    assert_eq!(point(42, Second, None, 0, 1), Some(vec![4, 3, 8, 2, 1]));
    assert_eq!(point(42, Second, None, 10, 1), Some(vec![]));
    assert_eq!(point(42, First, None, 0, 123), Some(vec![]));
    assert_eq!(point(43, Second, None, 0, 1), None);
    assert!(matches!(
        db.point(42, First, Some(3), 0, 1, &c),
        Err(Error::TransactionConflict)
    ));
}
#[test]
fn concurrent_expected_heads_and_failed_batches() {
    let dir = tempfile::tempdir().unwrap();
    let db = ProjectionStore::open(dir.path(), true).unwrap();
    let start = Barrier::new(3);
    std::thread::scope(|scope| {
        let workers = [First, First, Second].map(|view| {
            scope.spawn({
                let db = &db;
                let start = &start;
                move || {
                    start.wait();
                    db.publish(1, view, 0, &[row(3, &[4, 3, 2, 1])], &control())
                }
            })
        });
        let [a, b, peer] = workers.map(|w| w.join().unwrap());
        assert!(matches!(
            (a, b),
            (Ok(1), Err(Error::TransactionConflict)) | (Err(Error::TransactionConflict), Ok(1))
        ));
        assert_eq!(peer.unwrap(), 1);
    });
    let c = control();
    assert!(db
        .publish(1, First, 1, &[row(2, &[]), row(2, &[])], &c)
        .is_err());
    assert!(db
        .publish(1, First, 1, &[row(1, &vec![0; 4097])], &c)
        .is_err());
    assert!(db
        .publish(
            1,
            First,
            1,
            &[RowChange::Set {
                id: 7,
                entries: vec![Entry {
                    id: 9,
                    from: 1,
                    to: 1
                }]
            }],
            &c
        )
        .is_err());
    let token = CancellationToken::default();
    token.cancel();
    let cancelled = ExecutionControl::new(token, Duration::from_secs(1)).unwrap();
    assert!(matches!(
        db.publish(1, First, 1, &[], &cancelled),
        Err(Error::ExecutionCancelled)
    ));
    assert_eq!(db.point(1, First, None, 0, 2, &c).unwrap().version, 1);
    drop(db);
    assert!(velagraph::temporal_store::TemporalStore::open(dir.path()).is_err());
    let unrelated = tempfile::tempdir().unwrap();
    drop(velagraph::temporal_store::TemporalStore::open(unrelated.path()).unwrap());
    assert!(ProjectionStore::open(unrelated.path(), true).is_err());
}
