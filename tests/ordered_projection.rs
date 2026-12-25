use std::{sync::Barrier, time::Duration};
use velagraph::{
    ordered_projection::{
        Entry, PointRequest, ProjectionStore, RowChange,
        View::{First, Second},
        MAX_POINT_IDS, MAX_POINT_READS, MAX_ROW_ENTRIES,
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

#[test]
fn open_preserves_unrelated_files_and_shard_directories() {
    for directory in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let sentinel = root.path().join("existing");
        if directory {
            std::fs::create_dir(&sentinel).unwrap();
            std::fs::write(sentinel.join("data"), b"shard").unwrap();
        } else {
            std::fs::write(&sentinel, b"unrelated").unwrap();
        }
        assert!(matches!(
            ProjectionStore::open(root.path(), true),
            Err(Error::CorruptData(_))
        ));
        let contents = std::fs::read_dir(root.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect::<Vec<_>>();
        assert_eq!(contents.as_slice(), std::slice::from_ref(&sentinel));
        if directory {
            assert_eq!(std::fs::read(sentinel.join("data")).unwrap(), b"shard");
        } else {
            assert_eq!(std::fs::read(sentinel).unwrap(), b"unrelated");
        }
    }
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("new");
    drop(ProjectionStore::open(&path, false).unwrap());
    ProjectionStore::open(&path, true).unwrap();
}

#[test]
fn open_does_not_adopt_an_unmarked_rocksdb() {
    let root = tempfile::tempdir().unwrap();
    drop(rocksdb::DB::open_default(root.path()).unwrap());
    assert!(matches!(
        ProjectionStore::open(root.path(), false),
        Err(Error::CorruptData(_))
    ));
    let db =
        rocksdb::DB::open_for_read_only(&rocksdb::Options::default(), root.path(), false).unwrap();
    assert!(db.iterator(rocksdb::IteratorMode::Start).next().is_none());
}

#[test]
fn bounded_pages_pin_membership_across_publication_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let c = control();
    let db = ProjectionStore::open(dir.path(), true).unwrap();
    db.publish(
        0,
        First,
        0,
        &[
            row(0, &[]),
            row(1, &[11]),
            row(3, &[3]),
            row(u64::MAX, &[4]),
        ],
        &c,
    )
    .unwrap();
    db.publish(0, First, 1, &[RowChange::Remove { id: 1 }], &c)
        .unwrap();
    let first = db.scan_row_ids(0, First, None, None, 1, &c).unwrap();
    assert_eq!(first.ids, [0]);
    let resume = first.next.unwrap();
    assert_eq!(first.version, 2);
    db.publish(
        0,
        First,
        2,
        &[row(1, &[]), row(2, &[2]), RowChange::Remove { id: 3 }],
        &c,
    )
    .unwrap();
    drop(db);
    let db = ProjectionStore::open(dir.path(), true).unwrap();
    assert!(db
        .scan_row_ids(1, First, None, Some(resume), 1, &c)
        .is_err());
    assert!(db
        .scan_row_ids(0, Second, None, Some(resume), 1, &c)
        .is_err());
    assert!(db
        .scan_row_ids(0, First, Some(3), Some(resume), 1, &c)
        .is_err());
    let mut next = Some(resume);
    for expected in [&[][..], &[][..], &[3][..], &[u64::MAX][..]] {
        let page = db.scan_row_ids(0, First, None, next, 1, &c).unwrap();
        assert_eq!(page.version, 2);
        assert_eq!(page.ids, expected);
        next = page.next;
    }
    assert!(next.is_none());
    let ids = [u64::MAX, 1, 0, 2, 1, 3];
    for version in 0..=3 {
        let mask = db.contains_rows(0, First, Some(version), &ids, &c).unwrap();
        assert_eq!(mask.version, version);
        let expected: Vec<_> = ids
            .iter()
            .map(|&id| {
                db.point(0, First, Some(version), 100, id, &c)
                    .unwrap()
                    .ids
                    .is_some()
            })
            .collect();
        assert_eq!(mask.present, expected);
    }
    assert!(db
        .contains_rows(0, First, None, &[], &c)
        .unwrap()
        .present
        .is_empty());
    assert!(db.contains_rows(0, First, Some(4), &[], &c).is_err());
    assert!(db
        .scan_row_ids(0, First, Some(0), None, 1, &c)
        .unwrap()
        .ids
        .is_empty());
    assert!(db.scan_row_ids(0, First, None, None, 0, &c).is_err());
    assert!(db.scan_row_ids(0, First, None, None, 4097, &c).is_err());
    assert!(db
        .contains_rows(0, First, None, &vec![0; 4097], &c)
        .is_err());
    let token = CancellationToken::default();
    let cancelled = ExecutionControl::new(token.clone(), Duration::from_secs(10)).unwrap();
    token.cancel();
    assert!(db
        .scan_row_ids(0, First, None, None, 1, &cancelled)
        .is_err());
    assert!(db.contains_rows(0, First, None, &[0], &cancelled).is_err());
}

#[test]
fn points_match_single_reads_across_versions_views_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let c = control();
    let db = ProjectionStore::open(dir.path(), true).unwrap();
    for view in [First, Second] {
        db.publish(0, view, 0, &[row(0, &[5, 3, 3, 1]), row(1, &[])], &c)
            .unwrap();
    }
    db.publish(0, First, 1, &[RowChange::Remove { id: 0 }], &c)
        .unwrap();
    db.publish(u64::MAX, First, 0, &[row(0, &[u64::MAX])], &c)
        .unwrap();
    let request = |pair, view, version, id| PointRequest {
        pair,
        view,
        version,
        id,
    };
    let batch = [
        request(0, Second, None, 0),
        request(0, First, None, 0),
        request(0, First, Some(2), 1),
        request(u64::MAX, First, None, 0),
        request(0, Second, Some(1), 0),
        request(0, Second, None, 2),
        request(1, First, Some(0), 0),
    ];
    let verify = |db: &ProjectionStore| {
        for time in [-3, -2, 0, 10] {
            let actual = db.points(time, &batch, &c).unwrap();
            let expected: Vec<_> = batch
                .iter()
                .map(|p| db.point(p.pair, p.view, p.version, time, p.id, &c).unwrap())
                .collect();
            assert_eq!(actual, expected);
        }
        let history = request(0, First, Some(1), 0);
        let old = db.points(-2, &[history, batch[0], history], &c).unwrap();
        assert_eq!(old[0].ids, Some(vec![5, 3, 3, 1]));
        assert_eq!(old[0], old[2]);
        for requests in [
            [batch[1], history],
            [history, batch[1]],
            [history, batch[2]],
            [history, request(0, First, Some(3), 0)],
            [history, request(1, First, Some(1), 0)],
        ] {
            assert!(matches!(
                db.points(0, &requests, &c),
                Err(Error::TransactionConflict)
            ));
        }
    };
    verify(&db);
    drop(db);
    verify(&ProjectionStore::open(dir.path(), false).unwrap());
}

#[test]
fn points_bound_input_and_visible_occurrences_and_observe_control() {
    let dir = tempfile::tempdir().unwrap();
    let c = control();
    let db = ProjectionStore::open(dir.path(), false).unwrap();
    let point = PointRequest {
        pair: 0,
        view: First,
        version: None,
        id: 0,
    };
    db.publish(
        0,
        First,
        0,
        &[row(0, &[7; MAX_ROW_ENTRIES]), row(1, &[8])],
        &c,
    )
    .unwrap();

    assert!(matches!(
        db.points(0, &[], &c),
        Err(Error::InvalidTraversal(_))
    ));
    assert!(matches!(
        db.points(0, &[point; MAX_POINT_READS + 1], &c),
        Err(Error::TransactionTooLarge(_))
    ));
    let empty = db
        .points(10, &[PointRequest { id: 1, ..point }; MAX_POINT_READS], &c)
        .unwrap();
    assert_eq!(empty.len(), MAX_POINT_READS);
    assert!(empty.iter().all(|r| r.ids.as_deref() == Some(&[][..])));

    let mut requests = vec![point; MAX_POINT_IDS / MAX_ROW_ENTRIES];
    let full = db.points(0, &requests, &c).unwrap();
    assert_eq!(
        full.iter()
            .map(|r| r.ids.as_ref().unwrap().len())
            .sum::<usize>(),
        MAX_POINT_IDS
    );
    requests.push(PointRequest { id: 1, ..point });
    assert!(matches!(
        db.points(0, &requests, &c),
        Err(Error::TransactionTooLarge(_))
    ));
    assert!(db.points(10, &requests, &c).is_ok());

    let token = CancellationToken::default();
    let cancelled = ExecutionControl::new(token.clone(), Duration::from_secs(10)).unwrap();
    token.cancel();
    assert!(matches!(
        db.points(0, &[point], &cancelled),
        Err(Error::ExecutionCancelled)
    ));
    let expired = ExecutionControl::new(CancellationToken::default(), Duration::ZERO).unwrap();
    assert!(matches!(
        db.points(0, &[point], &expired),
        Err(Error::ExecutionDeadlineExceeded)
    ));
}
