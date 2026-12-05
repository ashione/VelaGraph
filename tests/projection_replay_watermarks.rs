use std::{
    num::NonZeroUsize,
    sync::mpsc::{sync_channel, Receiver, SyncSender},
    time::Duration,
};
use velagraph::{
    ordered_projection::{replay::*, Entry, RowChange, View},
    ExecutionControl, Result,
};

const FIRST: Partition = Partition {
    source: [1; 16],
    pair: 1,
    view: View::First,
};
const SECOND: Partition = Partition {
    view: View::Second,
    ..FIRST
};

fn marks(offset: u64) -> Vec<Position> {
    [FIRST, SECOND]
        .map(|partition| Position { partition, offset })
        .to_vec()
}

fn replica() -> (tempfile::TempDir, ReplayReplica, ExecutionControl) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db");
    let mut builder = ReplayBuilder::create(&dir.path().join("work"), &marks(10), false).unwrap();
    builder.finish_partition(FIRST).unwrap();
    builder.finish_partition(SECOND).unwrap();
    builder.checkpoint(&db).unwrap();
    let replica = ReplayReplica::open(&db, false).unwrap();
    let control = ExecutionControl::new(Default::default(), Duration::from_secs(60)).unwrap();
    (dir, replica, control)
}

struct Samples<I>(I);

impl<I: Iterator<Item = Vec<Position>>> ReplaySource for Samples<I> {
    fn watermarks(&mut self) -> Result<Vec<Position>> {
        Ok(self.0.next().unwrap())
    }
    fn next_after(&mut self, _: Position) -> Result<Option<Event>> {
        Ok(None)
    }
}

#[test]
fn lagging_replica_remembers_the_target_even_after_an_empty_poll() {
    let (_dir, replica, control) = replica();
    let mut samples = Samples([marks(20), marks(10), marks(10)].into_iter());
    assert!(replica
        .catch_up(&mut samples, NonZeroUsize::MIN, &control)
        .is_err());
    assert!(replica.admit(&mut samples, &control).is_err());
}

#[test]
fn invalid_roster_does_not_record_a_partial_sample() {
    let (_dir, replica, control) = replica();
    let mut invalid = marks(30);
    invalid[1].partition.source = [2; 16];
    let mut samples = Samples([invalid, marks(10)].into_iter());
    assert!(replica.admit(&mut samples, &control).is_err());
    assert!(replica.admit(&mut samples, &control).unwrap().is_some());
}

struct DelayedSample {
    started: SyncSender<()>,
    resume: Receiver<()>,
}

impl ReplaySource for DelayedSample {
    fn watermarks(&mut self) -> Result<Vec<Position>> {
        let sample = marks(10);
        self.started.send(()).unwrap();
        self.resume.recv_timeout(Duration::from_secs(10)).unwrap();
        Ok(sample)
    }
    fn next_after(&mut self, _: Position) -> Result<Option<Event>> {
        unreachable!("admission does not read events")
    }
}

#[test]
fn overlapping_older_sample_cannot_admit_or_erase_newer_targets() {
    let (_dir, replica, control) = replica();
    let (started, wait) = sync_channel(0);
    let (resume, release) = sync_channel(0);
    let mut earlier = DelayedSample {
        started,
        resume: release,
    };
    std::thread::scope(|s| {
        let late = s.spawn(|| replica.admit(&mut earlier, &control).unwrap().is_some());
        wait.recv_timeout(Duration::from_secs(10)).unwrap();
        let mut newer = Samples([marks(20)].into_iter());
        assert!(replica.admit(&mut newer, &control).unwrap().is_none());
        resume.send(()).unwrap();
        assert!(!late.join().unwrap());
    });
    let mut stale = Samples([marks(10)].into_iter());
    assert!(replica.admit(&mut stale, &control).is_err());
    for position in marks(20) {
        replica
            .apply(
                &Event {
                    position,
                    previous: 10,
                    changes: Vec::new(),
                },
                &control,
            )
            .unwrap();
    }
    let mut current = Samples([marks(20)].into_iter());
    assert!(replica.admit(&mut current, &control).unwrap().is_some());
}

#[test]
fn serving_position_and_row_follow_atomic_replay_during_writes() {
    let (_dir, replica, control) = replica();
    let ready = replica
        .admit(&mut Samples([marks(10)].into_iter()), &control)
        .unwrap()
        .unwrap();
    let position = |version| Position {
        partition: FIRST,
        offset: 10 + 5 * version,
    };
    // The writer can reach its bounded reply wait even if the reader has timed out.
    let (midpoint, paused) = sync_channel(1);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for version in 1..=64 {
                replica
                    .apply(
                        &Event {
                            position: position(version),
                            previous: position(version - 1).offset,
                            changes: vec![RowChange::Set {
                                id: 7,
                                entries: vec![Entry {
                                    id: version,
                                    from: 0,
                                    to: 10,
                                }],
                            }],
                        },
                        &control,
                    )
                    .unwrap();
                if version == 32 {
                    let (resume, wait) = sync_channel(0);
                    midpoint.send(resume).unwrap();
                    wait.recv_timeout(Duration::from_secs(10)).unwrap();
                }
            }
        });
        let resume = paused.recv_timeout(Duration::from_secs(10)).unwrap();
        let middle =
            ready.observe_point_at_least_in_lineage(ready.lineage(), position(1), 3, 7, &control);
        resume.send(()).unwrap();
        let middle = middle.unwrap();
        assert_eq!(
            middle.position,
            QueryablePosition {
                applied: position(32),
                version: 32
            }
        );
        let row = middle.row.unwrap();
        assert_eq!((row.version, row.ids), (32, Some(vec![32])));
        for _ in 0..256 {
            let status = ready.queryable_position(FIRST, &control).unwrap();
            assert_eq!(status.applied, position(status.version));
            let row = ready
                .point_at_least(status.applied, 3, 7, &control)
                .unwrap()
                .unwrap();
            assert!(row.version >= status.version);
            assert_eq!(row.ids, (row.version > 0).then(|| vec![row.version]));
            let observed = ready
                .observe_point_at_least_in_lineage(ready.lineage(), status.applied, 3, 7, &control)
                .unwrap();
            let row = observed.row.unwrap();
            assert_eq!(observed.position.applied, position(row.version));
            assert_eq!(observed.position.version, row.version);
            assert_eq!(row.ids, (row.version > 0).then(|| vec![row.version]));
        }
    });
    assert_eq!(
        ready.queryable_position(FIRST, &control).unwrap(),
        QueryablePosition {
            applied: position(64),
            version: 64
        }
    );
}

#[test]
fn caller_observes_only_the_selected_replicas_published_offset_and_row() {
    let root = tempfile::tempdir().unwrap();
    let ctl = ExecutionControl::new(Default::default(), Duration::from_secs(60)).unwrap();
    let cut = Position {
        partition: FIRST,
        offset: 41,
    };
    let next = Position { offset: 44, ..cut };
    let row = |value| RowChange::Set {
        id: 7,
        entries: vec![Entry {
            id: value,
            from: 0,
            to: 10,
        }],
    };
    let mut builder = ReplayBuilder::create(&root.path().join("build"), &[cut], false).unwrap();
    builder.append(FIRST, &[row(100)], &ctl).unwrap();
    builder.finish_partition(FIRST).unwrap();
    let active_dir = root.path().join("active");
    let ahead_dir = root.path().join("ahead");
    builder.checkpoint(&active_dir).unwrap();
    builder.checkpoint(&ahead_dir).unwrap();
    fn admit<'a>(
        replica: &'a ReplayReplica,
        position: Position,
        ctl: &ExecutionControl,
    ) -> ServingProjection<'a> {
        let mut source = Samples([vec![position]].into_iter());
        replica.admit(&mut source, ctl).unwrap().unwrap()
    }
    let active = ReplayReplica::open(&active_dir, false).unwrap();
    let serving = admit(&active, cut, &ctl);
    let lineage = serving.lineage().clone();
    let observe = |handle: &ServingProjection<'_>, floor, id| {
        handle
            .observe_point_at_least_in_lineage(&lineage, floor, 3, id, &ctl)
            .unwrap()
    };
    let event = Event {
        previous: cut.offset,
        position: next,
        changes: vec![row(200)],
    };
    let ahead = ReplayReplica::open(&ahead_dir, false).unwrap();
    ahead.apply(&event, &ctl).unwrap();
    let published = observe(&admit(&ahead, next, &ctl), next, 7);
    assert_eq!(published.lineage, lineage);
    assert_eq!(
        published.position,
        QueryablePosition {
            applied: next,
            version: 2
        }
    );
    let actual = published.row.as_ref().unwrap();
    assert_eq!(
        (actual.version, actual.ids.as_deref()),
        (2, Some([200].as_slice()))
    );

    let mut source_at_next = Samples([vec![next]].into_iter());
    assert!(active.admit(&mut source_at_next, &ctl).unwrap().is_none());
    let pending = observe(&serving, next, 7);
    assert_eq!(pending.lineage, lineage);
    assert_eq!(
        pending.position,
        QueryablePosition {
            applied: cut,
            version: 1
        }
    );
    assert!(pending.row.is_none());
    let previous = observe(&serving, cut, 7).row.unwrap();
    assert_eq!(
        (previous.version, previous.ids.as_deref()),
        (1, Some([100].as_slice()))
    );

    active.apply(&event, &ctl).unwrap();
    assert_eq!(observe(&serving, next, 7), published);
    assert_eq!(observe(&serving, cut, 7), published);
    let missing = observe(&serving, next, 99);
    assert_eq!(missing.position, published.position);
    let missing_row = missing.row.unwrap();
    assert_eq!((missing_row.version, missing_row.ids), (2, None));

    drop(active);
    let reopened = ReplayReplica::open(&active_dir, false).unwrap();
    let after_reopen = admit(&reopened, next, &ctl);
    assert_eq!(observe(&after_reopen, next, 7), published);
    reopened.apply(&event, &ctl).unwrap();
    assert_eq!(observe(&after_reopen, next, 7), published);
}

#[test]
fn position_floor_is_scoped_to_the_original_build_across_cutover() {
    let dir = tempfile::tempdir().unwrap();
    let control = ExecutionControl::new(Default::default(), Duration::from_secs(60)).unwrap();
    let floor = marks(10)[0];
    let build = |name: &str, value| {
        let mut builder = ReplayBuilder::create(&dir.path().join(name), &[floor], false).unwrap();
        builder
            .append(
                FIRST,
                &[RowChange::Set {
                    id: 7,
                    entries: vec![Entry {
                        id: value,
                        from: 0,
                        to: 10,
                    }],
                }],
                &control,
            )
            .unwrap();
        builder.finish_partition(FIRST).unwrap();
        builder
    };
    let old_copy = dir.path().join("old-copy");
    build("old-build", 100).checkpoint(&old_copy).unwrap();
    let new_copy = dir.path().join("new-copy");
    build("new-build", 200).checkpoint(&new_copy).unwrap();

    let original = ReplayReplica::open(&old_copy, false).unwrap();
    let first = original
        .admit(&mut Samples([vec![floor]].into_iter()), &control)
        .unwrap()
        .unwrap();
    let pinned = first.lineage();
    let old_status = first.queryable_position(FIRST, &control).unwrap();

    let rebuilt = ReplayReplica::open(&new_copy, false).unwrap();
    let next = rebuilt
        .admit(&mut Samples([vec![floor]].into_iter()), &control)
        .unwrap()
        .unwrap();
    assert_eq!(
        next.queryable_position(FIRST, &control).unwrap(),
        old_status
    );
    let read = |handle: &ServingProjection<'_>, lineage: &ProjectionLineage, minimum| {
        handle.point_at_least_in_lineage(lineage, minimum, 3, 7, &control)
    };
    assert!(matches!(
        read(&next, pinned, floor),
        Err(velagraph::Error::InvalidTraversal(_))
    ));
    assert_eq!(
        read(&next, next.lineage(), floor).unwrap().unwrap().ids,
        Some(vec![200])
    );
    let future = Position {
        offset: 11,
        ..floor
    };
    assert!(matches!(
        read(&next, pinned, future),
        Err(velagraph::Error::InvalidTraversal(_))
    ));
    assert!(read(&next, next.lineage(), future).unwrap().is_none());
    for minimum in [floor, future] {
        assert!(matches!(
            next.observe_point_at_least_in_lineage(pinned, minimum, 3, 7, &control),
            Err(velagraph::Error::InvalidTraversal(_))
        ));
    }
    assert_eq!(
        read(&first, pinned, floor).unwrap().unwrap().ids,
        Some(vec![100])
    );
}

#[test]
fn batch_status_waits_for_both_views_and_survives_reopen() {
    let (dir, first_replica, control) = replica();
    let event = |partition, previous, offset, value| Event {
        position: Position { partition, offset },
        previous,
        changes: vec![RowChange::Set {
            id: 7,
            entries: vec![Entry {
                id: value,
                from: 0,
                to: 10,
            }],
        }],
    };
    let prior = event(FIRST, 10, 21, 99);
    let first = event(FIRST, 21, 37, 101);
    let second = event(SECOND, 10, 19, 202);
    // Caller order deliberately differs from the catalog. The first floor is
    // already surpassed once FIRST applies its sparse-offset event.
    let floors = [
        second.position,
        Position {
            partition: FIRST,
            offset: 30,
        },
    ];
    let lineage = {
        let ready = first_replica
            .admit(&mut Samples([marks(10)].into_iter()), &control)
            .unwrap()
            .unwrap();
        let lineage = ready.lineage().clone();
        first_replica.apply(&prior, &control).unwrap();
        first_replica.apply(&first, &control).unwrap();
        assert_eq!(
            ready.point(FIRST, 3, 7, &control).unwrap().ids,
            Some(vec![101])
        );
        assert!(ready.point(SECOND, 3, 7, &control).unwrap().ids.is_none());
        assert!(ready
            .queryable_batch_at_least(&lineage, &floors, &control)
            .unwrap()
            .is_none());
        lineage
    };
    drop(first_replica);
    let reopened = ReplayReplica::open(&dir.path().join("db"), false).unwrap();
    let targets = || Samples([vec![first.position, second.position]].into_iter());
    assert!(reopened.admit(&mut targets(), &control).unwrap().is_none());
    reopened.apply(&first, &control).unwrap(); // duplicate delivery on restart
    reopened.apply(&second, &control).unwrap();
    let ready = reopened.admit(&mut targets(), &control).unwrap().unwrap();
    let report = ready
        .queryable_batch_at_least(&lineage, &floors, &control)
        .unwrap()
        .unwrap();
    assert_eq!(report.lineage, lineage);
    assert_eq!(
        report.positions,
        [
            QueryablePosition {
                applied: second.position,
                version: 1
            },
            QueryablePosition {
                applied: first.position,
                version: 2
            },
        ]
    );
    for (status, id) in report.positions.iter().zip([202, 101]) {
        let row = ready
            .point_at_least_in_lineage(&report.lineage, status.applied, 3, 7, &control)
            .unwrap()
            .unwrap();
        assert_eq!((row.version, row.ids), (status.version, Some(vec![id])));
    }

    let (_other_dir, replacement, _) = replica();
    let other = replacement
        .admit(&mut Samples([marks(10)].into_iter()), &control)
        .unwrap()
        .unwrap();
    assert!(other
        .queryable_batch_at_least(&lineage, &floors, &control)
        .is_err());
}

#[test]
fn pending_batch_component_cannot_mask_invalid_input() {
    let (_dir, replica, control) = replica();
    let ready = replica
        .admit(&mut Samples([marks(10)].into_iter()), &control)
        .unwrap()
        .unwrap();
    let pending = Position {
        partition: FIRST,
        offset: 20,
    };
    let wrong_source = Position {
        partition: Partition {
            source: [3; 16],
            ..SECOND
        },
        offset: 10,
    };
    for invalid in [&[][..], &[pending, pending], &[pending, wrong_source]] {
        assert!(ready
            .queryable_batch_at_least(ready.lineage(), invalid, &control)
            .is_err());
    }
}

#[test]
fn batch_report_only_contains_view_versions_that_coexisted() {
    let (_dir, replica, control) = replica();
    let floors = marks(10);
    let ready = replica
        .admit(&mut Samples([floors.clone()].into_iter()), &control)
        .unwrap()
        .unwrap();
    // The writer always applies FIRST and then SECOND at each offset. At any
    // real snapshot FIRST can lead SECOND by exactly one step or tie it.
    let (published, wait_for_first) = sync_channel(1);
    let (resume, wait_for_reader) = sync_channel(1);
    std::thread::scope(|scope| {
        let replica = &replica;
        let control = &control;
        scope.spawn(move || {
            for offset in 11..=74 {
                for position in marks(offset) {
                    replica
                        .apply(
                            &Event {
                                position,
                                previous: offset - 1,
                                changes: vec![],
                            },
                            control,
                        )
                        .unwrap();
                    if offset == 11 && position.partition == FIRST {
                        published.send(()).unwrap();
                        wait_for_reader
                            .recv_timeout(Duration::from_secs(10))
                            .unwrap();
                    }
                }
            }
        });
        wait_for_first
            .recv_timeout(Duration::from_secs(10))
            .unwrap();
        let intermediate = ready
            .queryable_batch_at_least(ready.lineage(), &floors, control)
            .unwrap()
            .unwrap();
        resume.send(()).unwrap();
        assert_eq!(intermediate.positions[0].version, 1);
        assert_eq!(intermediate.positions[1].version, 0);
        for _ in 0..256 {
            let report = ready
                .queryable_batch_at_least(ready.lineage(), &floors, control)
                .unwrap()
                .unwrap();
            let first = report.positions[0];
            let second = report.positions[1];
            assert_eq!(first.applied.offset, 10 + first.version);
            assert_eq!(second.applied.offset, 10 + second.version);
            assert!((second.version..=second.version + 1).contains(&first.version));
        }
    });
}
