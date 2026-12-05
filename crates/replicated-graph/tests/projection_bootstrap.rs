//! Cross-crate recovery fixture using the kernel and a local object store.
use checkpoint_object_store::{
    CheckpointStore, CreateCapability, Limits, ProjectionCheckpointStore,
};
use futures::TryStreamExt;
use object_store::{local::LocalFileSystem, memory::InMemory, ObjectStore, ObjectStoreExt};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use velagraph::{
    ordered_projection::{replay::*, Entry, ProjectionStore, RowChange, View},
    CancellationToken, ExecutionControl,
};

const A: Partition = Partition {
    source: [19; 16],
    pair: 7,
    view: View::First,
};
const B: Partition = Partition {
    source: [23; 16],
    pair: 7,
    view: View::Second,
};
fn pos(partition: Partition, offset: u64) -> Position {
    Position { partition, offset }
}
fn control() -> ExecutionControl {
    ExecutionControl::new(Default::default(), Duration::from_secs(60)).unwrap()
}
fn row(id: u64, children: &[u64]) -> RowChange {
    RowChange::Set {
        id,
        entries: children
            .iter()
            .map(|&id| Entry {
                id,
                from: 0,
                to: 10,
            })
            .collect(),
    }
}

struct Log {
    cuts: Vec<Position>,
    entries: Vec<Event>,
}
impl Log {
    fn new() -> Self {
        Self {
            cuts: vec![pos(A, 1200), pos(B, 4)],
            entries: Vec::new(),
        }
    }
    fn append(&mut self, part: Partition, offset: u64, id: u64, children: Option<Vec<u64>>) {
        let previous = self
            .watermarks()
            .unwrap()
            .into_iter()
            .find(|p| p.partition == part)
            .unwrap()
            .offset;
        self.entries.push(Event {
            position: pos(part, offset),
            previous,
            changes: vec![match children {
                Some(children) => row(id, &children),
                None => RowChange::Remove { id },
            }],
        });
    }
}
impl ReplaySource for Log {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        let mut marks = self.cuts.clone();
        for mark in &mut marks {
            if let Some(event) = self
                .entries
                .iter()
                .rev()
                .find(|e| e.position.partition == mark.partition)
            {
                *mark = event.position;
            }
        }
        Ok(marks)
    }
    fn next_after(&mut self, after: Position) -> velagraph::Result<Option<Event>> {
        Ok(self
            .entries
            .iter()
            .find(|e| e.position.partition == after.partition && e.position.offset > after.offset)
            .cloned())
    }
}

#[tokio::test]
async fn checkpoint_catch_up_live_reads_and_restart() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path();
    let bucket = path.join("bucket");
    let stage = path.join("native");
    std::fs::create_dir(&bucket).unwrap();
    std::fs::create_dir(&stage).unwrap();
    let control = control();
    let mut log = Log::new();
    let mut builder = ReplayBuilder::create(&path.join("build"), &log.cuts, true).unwrap();
    log.append(A, 1202, 17, Some(vec![9, 4, 9])); // after the pinned input cut, during the build
    for start in (0..1024).step_by(128) {
        let batch: Vec<_> = (start..start + 128).map(|n| row(n, &[n + 1])).collect();
        builder.append(A, &batch, &control).unwrap();
    }
    builder.finish_partition(A).unwrap();
    assert!(builder.checkpoint(&stage.join("db")).is_err());
    builder.finish_partition(B).unwrap(); // empty at the baseline
    builder.checkpoint(&stage.join("db")).unwrap();
    drop(builder);

    let backend = Arc::new(LocalFileSystem::new_with_prefix(&bucket).unwrap());
    let remote = ProjectionCheckpointStore::new(
        backend.clone(),
        "test".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )
    .unwrap();
    log.append(B, 7, 20, Some(vec![99])); // after sealing, before receipt
    let receipt = remote.upload(&stage, "build-1").await.unwrap();
    assert_eq!(
        remote
            .upload(&stage, "build-1")
            .await
            .unwrap()
            .manifest_sha256,
        receipt.manifest_sha256
    );
    let verification = remote.verify(&receipt).await.unwrap();
    let raft = CheckpointStore::new(
        backend,
        "test".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )
    .unwrap();
    assert!(raft.verify(&receipt).await.is_err());
    log.append(A, 1209, 51, None); // after publication, before restore
    let destination = path.join("replica");
    remote.download(&receipt, &destination).await.unwrap();
    assert!(remote.download(&receipt, &destination).await.is_err());
    let db = destination.join("ready/db");
    assert!(ProjectionStore::open(&db, false).is_err());
    let replica = ReplayReplica::open(&db, true).unwrap();
    assert_eq!(replica.position(A).unwrap().offset, 1200);
    assert!(replica.admit(&mut log, &control).unwrap().is_none());
    let one = NonZeroUsize::new(1).unwrap();
    assert!(replica.catch_up(&mut log, one, &control).unwrap().is_none());
    assert_eq!(replica.position(B).unwrap().offset, 7);
    log.append(B, 8, 21, Some(vec![])); // while the replica is catching up
    {
        let ready = replica.catch_up(&mut log, one, &control).unwrap().unwrap();
        for id in 0..1024 {
            let expected = match id {
                17 => Some(vec![9, 4, 9]),
                51 => None,
                n => Some(vec![n + 1]),
            };
            assert_eq!(ready.point(A, 5, id, &control).unwrap().ids, expected);
        }
        assert_eq!(ready.point(B, 3, 20, &control).unwrap().ids, Some(vec![99]));
        assert_eq!(ready.point(B, 3, 21, &control).unwrap().ids, Some(vec![]));
        assert_eq!(ready.point(A, 10, 17, &control).unwrap().ids, Some(vec![]));
        assert_eq!(
            ready.scan_row_ids(B, None, 8, &control).unwrap().ids,
            vec![20, 21]
        );
        let first_page = ready.scan_row_ids(A, None, 2, &control).unwrap();
        log.append(A, 1220, 10, Some(vec![44]));
        let minimum = pos(A, 1220);
        assert_eq!(
            ready.queryable_position(A, &control).unwrap(),
            QueryablePosition {
                applied: pos(A, 1209),
                version: 10,
            }
        );
        assert!(ready
            .point_at_least(minimum, 5, 10, &control)
            .unwrap()
            .is_none());
        let other_source = Partition {
            source: [99; 16],
            ..A
        };
        assert!(ready
            .point_at_least(pos(other_source, 1), 5, 10, &control)
            .is_err());
        assert!(replica.poll(A, &mut log, &control).unwrap());
        let hit = ready
            .point_at_least(minimum, 5, 10, &control)
            .unwrap()
            .unwrap();
        assert_eq!((hit.version, hit.ids), (11, Some(vec![44])));
        let deleted = ready
            .point_at_least(pos(A, 1209), 5, 51, &control)
            .unwrap()
            .unwrap();
        assert_eq!((deleted.version, deleted.ids), (11, None));
        assert_eq!(
            ready
                .scan_row_ids(A, first_page.next, 2, &control)
                .unwrap()
                .version,
            first_page.version
        );
    }
    let admitted = replica.admit(&mut log, &control).unwrap().unwrap();
    let lineage = admitted.lineage().clone();
    let before = admitted.point(A, 5, 10, &control).unwrap();
    drop(replica); // local commit succeeded, external acknowledgement can be lost
    let reopened = ReplayReplica::open(&db, false).unwrap();
    let duplicate = log.next_after(pos(A, 1209)).unwrap().unwrap();
    reopened.apply(&duplicate, &control).unwrap();
    assert_eq!(
        reopened
            .admit(&mut log, &control)
            .unwrap()
            .unwrap()
            .point(A, 5, 10, &control)
            .unwrap(),
        before
    );
    let resumed = reopened.admit(&mut log, &control).unwrap().unwrap();
    assert_eq!(
        resumed.queryable_position(A, &control).unwrap(),
        QueryablePosition {
            applied: pos(A, 1220),
            version: 11,
        }
    );
    assert_eq!(
        resumed
            .point_at_least_in_lineage(&lineage, pos(A, 1220), 5, 10, &control)
            .unwrap(),
        Some(before)
    );
    // A second replica starts from the original receipt after live writes.
    // It must see the original cut and converge using a different replay batch size.
    let second = path.join("second-replica");
    remote.download(&receipt, &second).await.unwrap();
    let independent = ReplayReplica::open(&second.join("ready/db"), false).unwrap();
    assert_eq!(independent.position(A).unwrap(), pos(A, 1200));
    assert!(independent.admit(&mut log, &control).unwrap().is_none());
    let second_reads = independent
        .catch_up(&mut log, NonZeroUsize::new(8).unwrap(), &control)
        .unwrap()
        .unwrap();
    assert_eq!(second_reads.lineage(), &lineage);
    let first_reads = reopened.admit(&mut log, &control).unwrap().unwrap();
    for id in 0..1024 {
        assert_eq!(
            first_reads.point(A, 5, id, &control).unwrap(),
            second_reads.point(A, 5, id, &control).unwrap()
        );
    }
    for id in [20, 21] {
        assert_eq!(
            first_reads.point(B, 5, id, &control).unwrap(),
            second_reads.point(B, 5, id, &control).unwrap()
        );
    }
    println!("1024 baseline rows checked; 2 partitions; 5 committed events; durable offsets 1220/8; physical checkpoint {} bytes in {} files",verification.bytes,verification.files);
}

#[tokio::test]
async fn rejected_events_watermarks_and_incomplete_transfers_fail_closed() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut log = Log::new();
    let mut builder = ReplayBuilder::create(&root.join("work"), &log.cuts, false).unwrap();
    for part in [A, B] {
        builder.finish_partition(part).unwrap();
    }
    builder.checkpoint(&root.join("db")).unwrap();
    let raw = Arc::new(InMemory::new());
    let remote = ProjectionCheckpointStore::new(
        raw.clone(),
        "test".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )
    .unwrap();
    let receipt = remote.upload(root, "v1").await.unwrap();
    let local = root.join("ok");
    remote.download(&receipt, &local).await.unwrap();
    let db = local.join("ready/db");
    let replica = ReplayReplica::open(&db, false).unwrap();
    let ctl = control();
    log.append(A, 1208, 1, Some(vec![2]));
    // The source reports lag, but a temporarily empty poll cannot admit reads.
    let mut stalled = Log {
        cuts: log.watermarks().unwrap(),
        entries: Vec::new(),
    };
    assert!(replica
        .catch_up(&mut stalled, NonZeroUsize::MIN, &ctl)
        .unwrap()
        .is_none());
    // A retained log must also report a missing predecessor, even when the next
    // available event's destination position would satisfy the sampled watermark.
    stalled.entries.push(Event {
        position: pos(A, 1210),
        previous: 1208,
        changes: Vec::new(),
    });
    assert!(replica
        .catch_up(&mut stalled, NonZeroUsize::MIN, &ctl)
        .is_err());
    let event = log.next_after(pos(A, 1200)).unwrap().unwrap();
    let token = CancellationToken::default();
    token.cancel();
    assert!(replica
        .apply(
            &event,
            &ExecutionControl::new(token, Duration::from_secs(1)).unwrap()
        )
        .is_err());
    let mut bad = Event {
        position: pos(A, 1208),
        previous: 1201,
        changes: vec![],
    };
    assert!(replica.apply(&bad, &ctl).is_err());
    bad.previous = 1200;
    bad.changes = vec![row(9, &[]), row(9, &[])];
    assert!(replica.apply(&bad, &ctl).is_err());
    bad.position.partition.source = [0; 16];
    assert!(replica.apply(&bad, &ctl).is_err());
    assert_eq!(replica.position(A).unwrap().offset, 1200);
    replica.apply(&event, &ctl).unwrap();
    let mut invalid = Log::new();
    assert!(replica.admit(&mut invalid, &ctl).is_err()); // regressed source
    invalid.cuts.remove(0);
    assert!(replica.admit(&mut invalid, &ctl).is_err());
    invalid.cuts.push(pos(
        Partition {
            source: [0; 16],
            ..A
        },
        1208,
    ));
    assert!(replica.admit(&mut invalid, &ctl).is_err());
    // The earlier gapped response advertised 1210. Seeing 1208 again cannot
    // admit the replica. Return the retained suffix and reach 1210 first.
    assert!(replica.admit(&mut log, &ctl).is_err());
    log.entries.push(stalled.entries[0].clone());
    let ready = replica
        .catch_up(&mut log, NonZeroUsize::MIN, &ctl)
        .unwrap()
        .unwrap();
    assert_eq!(replica.position(A).unwrap().offset, 1210);
    assert_eq!(
        ready.contains_rows(A, &[1, 9], &ctl).unwrap().present,
        vec![true, false]
    );
    let blob = raw
        .list(Some(&"test/blobs".into()))
        .try_next()
        .await
        .unwrap()
        .unwrap();
    raw.delete(&blob.location).await.unwrap();
    let dest = root.join("interrupted");
    assert!(remote.download(&receipt, &dest).await.is_err());
    assert!(!dest.join("ready").exists());
    assert!(ReplayReplica::open(&dest.join("ready/db"), false).is_err());
    remote.upload(root, "v1").await.unwrap();
    remote
        .download(&receipt, &root.join("retry"))
        .await
        .unwrap();
}

#[test]
fn abrupt_process_exit_after_apply_recovers_data_and_cursor() {
    const CHILD_DB: &str = "VELAGRAPH_TEST_PROJECTION_CRASH_DB";
    let ctl = control();
    let mut log = Log::new();
    let event = Event {
        previous: 1200,
        position: pos(A, 1207),
        changes: vec![row(90, &[8, 6]), RowChange::Remove { id: 91 }],
    };
    if let Some(db) = std::env::var_os(CHILD_DB) {
        let replica = ReplayReplica::open(std::path::Path::new(&db), false).unwrap();
        replica.apply(&event, &ctl).unwrap();
        // Leave the process without dropping RocksDB or acknowledging the offset upstream.
        std::process::exit(73);
    }

    let root = tempfile::tempdir().unwrap();
    let db = root.path().join("db");
    let mut builder =
        ReplayBuilder::create(&root.path().join("builder"), &log.cuts, false).unwrap();
    builder
        .append(A, &[row(90, &[1]), row(91, &[2])], &ctl)
        .unwrap();
    for part in [A, B] {
        builder.finish_partition(part).unwrap();
    }
    builder.checkpoint(&db).unwrap();
    let reference_db = root.path().join("uninterrupted");
    builder.checkpoint(&reference_db).unwrap();
    drop(builder);
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "abrupt_process_exit_after_apply_recovers_data_and_cursor",
        ])
        .env(CHILD_DB, &db)
        .status()
        .unwrap();
    assert_eq!(result.code(), Some(73));
    let restored = ReplayReplica::open(&db, false).unwrap();
    let reference = ReplayReplica::open(&reference_db, false).unwrap();
    let assert_view = |replica: &ReplayReplica,
                       source: &mut Log,
                       offset,
                       version,
                       first: &[u64],
                       second: Option<&[u64]>| {
        let ready = replica
            .admit(source, &ctl)
            .unwrap()
            .expect("fully applied source");
        assert_eq!(
            ready.queryable_position(A, &ctl).unwrap(),
            QueryablePosition {
                applied: pos(A, offset),
                version
            }
        );
        for (id, expected) in [(90, Some(first)), (91, second)] {
            let hit = ready.point(A, 2, id, &ctl).unwrap();
            assert_eq!(
                (hit.version, hit.ids.as_deref()),
                (version, expected),
                "row {id}"
            );
        }
    };
    assert_view(&reference, &mut log, 1200, 1, &[1], Some(&[2]));
    reference.apply(&event, &ctl).unwrap();
    log.entries.push(event.clone());

    // Read before redelivery: retrying first could repair a lost commit.
    for replica in [&restored, &reference] {
        assert_view(replica, &mut log, 1207, 2, &[8, 6], None);
    }
    // A matching numeric offset from another source is not an acknowledged duplicate.
    let mut foreign = event.clone();
    foreign.position.partition.source = [99; 16];
    assert!(matches!(
        restored.apply(&foreign, &ctl),
        Err(velagraph::Error::InvalidTraversal(_))
    ));
    restored.apply(&event, &ctl).unwrap();
    assert_view(&restored, &mut log, 1207, 2, &[8, 6], None);

    // Advance to a distinguishable state, then deliver the old event again.
    // Reapplying it would remove the restored row and overwrite its neighbour.
    let next = Event {
        previous: 1207,
        position: pos(A, 1213),
        changes: vec![row(90, &[3, 3]), row(91, &[5])],
    };
    log.entries.push(next);
    for replica in [&restored, &reference] {
        assert!(replica.poll(A, &mut log, &ctl).unwrap());
    }
    restored.apply(&event, &ctl).unwrap();
    for replica in [&restored, &reference] {
        assert_view(replica, &mut log, 1213, 3, &[3, 3], Some(&[5]));
    }
}
