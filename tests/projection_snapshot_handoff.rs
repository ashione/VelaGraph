use std::{collections::VecDeque, fs, time::Duration};
use velagraph::{
    ordered_projection::{replay::*, Entry, RowChange, View},
    CancellationToken, Error, ExecutionControl, Result,
};

const PART: Partition = Partition {
    source: [7; 16],
    pair: 2,
    view: View::First,
};
fn at(offset: u64) -> Position {
    Position {
        partition: PART,
        offset,
    }
}
fn set(id: u64, value: u64) -> RowChange {
    RowChange::Set {
        id,
        entries: vec![Entry {
            id: value,
            from: 0,
            to: 2,
        }],
    }
}

struct Frozen {
    batches: VecDeque<Result<Vec<RowChange>>>,
    seal: SnapshotSeal,
    cancel_on_finish: Option<CancellationToken>,
}
impl Frozen {
    fn new(batches: Vec<Vec<RowChange>>, rows: u64) -> Self {
        Self {
            batches: batches.into_iter().map(Ok).collect(),
            seal: SnapshotSeal { cut: at(41), rows },
            cancel_on_finish: None,
        }
    }
}
impl FrozenPartitionSnapshot for Frozen {
    fn cut(&self) -> Position {
        at(41)
    }
    fn next_batch(&mut self, _: &ExecutionControl) -> Result<Option<Vec<RowChange>>> {
        self.batches.pop_front().transpose()
    }
    fn finish(self, _: &ExecutionControl) -> Result<SnapshotSeal> {
        if let Some(token) = self.cancel_on_finish {
            token.cancel();
        }
        Ok(self.seal)
    }
}

struct Mark(Position);
impl ReplaySource for Mark {
    fn watermarks(&mut self) -> Result<Vec<Position>> {
        Ok(vec![self.0])
    }
    fn next_after(&mut self, _: Position) -> Result<Option<Event>> {
        unreachable!("admission only")
    }
}
fn control() -> ExecutionControl {
    ExecutionControl::new(Default::default(), Duration::from_secs(60)).unwrap()
}
fn assert_view(replica: &ReplayReplica, cut: u64, version: u64, expected: [Option<u64>; 3]) {
    let control = control();
    let serving = replica
        .admit(&mut Mark(at(cut)), &control)
        .unwrap()
        .unwrap();
    assert_eq!(
        serving.queryable_position(PART, &control).unwrap(),
        QueryablePosition {
            applied: at(cut),
            version
        }
    );
    for (id, expected) in [1, 2, 3].into_iter().zip(expected) {
        let row = serving.point(PART, 1, id, &control).unwrap();
        assert_eq!((row.version, row.ids), (version, expected.map(|n| vec![n])));
    }
}

#[test]
fn replay_from_frozen_cut_skips_included_transaction_and_applies_successor_once() {
    let dir = tempfile::tempdir().unwrap();
    let destination = dir.path().join("baseline");
    let control = control();
    let snapshot = Frozen::new(vec![vec![set(1, 110)], vec![set(2, 90)]], 2);
    let cut = checkpoint_partition_snapshot(
        &dir.path().join("builder"),
        &destination,
        PART,
        snapshot,
        false,
        &control,
    )
    .unwrap();
    assert_eq!(cut, at(41));
    verify_baseline(&destination, &[cut]).unwrap();
    let restored = dir.path().join("replica");
    fs::create_dir(&restored).unwrap();
    for file in fs::read_dir(&destination).unwrap() {
        let file = file.unwrap();
        fs::copy(file.path(), restored.join(file.file_name())).unwrap();
    }
    let replica = ReplayReplica::open(&restored, false).unwrap();
    let before = [Some(110), Some(90), None];
    assert_view(&replica, 41, 2, before);
    replica
        .apply(
            &Event {
                previous: 35,
                position: at(41),
                changes: vec![set(1, 110), set(2, 90)],
            },
            &control,
        )
        .unwrap();
    assert_view(&replica, 41, 2, before);

    let mut transfer = Event {
        previous: 42,
        position: at(44),
        changes: vec![set(1, 85), RowChange::Remove { id: 2 }, set(3, 115)],
    };
    assert!(matches!(
        replica.apply(&transfer, &control),
        Err(Error::TransactionConflict)
    ));
    transfer.previous = 41;
    let mut invalid = transfer.clone();
    invalid.changes.push(set(3, 999));
    assert!(replica.apply(&invalid, &control).is_err());
    assert_view(&replica, 41, 2, before);
    replica.apply(&transfer, &control).unwrap();
    let after = [Some(85), None, Some(115)];
    assert_view(&replica, 44, 3, after);
    drop(replica);
    let reopened = ReplayReplica::open(&restored, false).unwrap();
    reopened.apply(&transfer, &control).unwrap();
    assert_view(&reopened, 44, 3, after);
    verify_baseline(&destination, &[cut]).unwrap();
}

#[test]
fn incomplete_or_incompatible_snapshots_never_seal_a_baseline() {
    let wrong_cut = Frozen {
        seal: SnapshotSeal {
            cut: at(44),
            rows: 1,
        },
        ..Frozen::new(vec![vec![set(1, 1)]], 1)
    };
    let wrong_source = Partition {
        source: [8; 16],
        ..PART
    };
    for (part, snapshot) in [
        (PART, wrong_cut),
        (wrong_source, Frozen::new(vec![], 0)),
        (PART, Frozen::new(vec![vec![set(1, 1)]], 2)),
        (PART, Frozen::new(vec![vec![set(2, 1)], vec![set(2, 2)]], 2)),
        (PART, Frozen::new(vec![vec![set(2, 1), set(1, 1)]], 2)),
        (PART, Frozen::new(vec![vec![]], 0)),
        (
            PART,
            Frozen::new(vec![vec![RowChange::Remove { id: 2 }]], 1),
        ),
        (
            PART,
            Frozen::new(vec![(0..257).map(|id| set(id, 1)).collect()], 257),
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("baseline");
        assert!(checkpoint_partition_snapshot(
            &dir.path().join("work"),
            &destination,
            part,
            snapshot,
            false,
            &control()
        )
        .is_err());
        assert!(!destination.exists());
    }
}

#[test]
fn source_error_after_a_valid_batch_cannot_be_treated_as_end_of_scan() {
    let dir = tempfile::tempdir().unwrap();
    let destination = dir.path().join("baseline");
    // The count already matches. Swallowing the I/O error as EOF would incorrectly seal.
    let mut input = Frozen::new(vec![vec![set(1, 10)]], 1);
    input
        .batches
        .push_back(Err(Error::CorruptData("interrupted frozen scan".into())));
    let result = checkpoint_partition_snapshot(
        &dir.path().join("work"),
        &destination,
        PART,
        input,
        false,
        &control(),
    );
    assert!(
        matches!(result, Err(Error::CorruptData(reason)) if reason == "interrupted frozen scan")
    );
    assert!(!destination.exists());
}

#[test]
fn empty_snapshot_can_seal_but_cancellation_at_the_seal_cannot_publish() {
    let dir = tempfile::tempdir().unwrap();
    let destination = dir.path().join("baseline");
    let token = CancellationToken::default();
    let cancel_control = ExecutionControl::new(token.clone(), Duration::from_secs(60)).unwrap();
    let cancelled = Frozen {
        cancel_on_finish: Some(token),
        ..Frozen::new(vec![], 0)
    };
    assert!(checkpoint_partition_snapshot(
        &dir.path().join("cancel"),
        &destination,
        PART,
        cancelled,
        false,
        &cancel_control
    )
    .is_err());
    assert!(!destination.exists());
    let cut = checkpoint_partition_snapshot(
        &dir.path().join("fresh"),
        &destination,
        PART,
        Frozen::new(vec![], 0),
        false,
        &control(),
    )
    .unwrap();
    verify_baseline(&destination, &[cut]).unwrap();
}
