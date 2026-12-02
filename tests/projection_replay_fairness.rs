use std::{num::NonZeroUsize, time::Duration};
use velagraph::{
    ordered_projection::{replay::*, View},
    CancellationToken, Error, ExecutionControl, Result,
};

struct TestLog {
    targets: Vec<Position>,
    polls: Vec<u64>,
    // Cancel from inside the nth source call to model a round running out of budget.
    interrupt: Option<(usize, CancellationToken)>,
}

impl ReplaySource for TestLog {
    fn watermarks(&mut self) -> Result<Vec<Position>> {
        Ok(self.targets.clone())
    }

    fn next_after(&mut self, after: Position) -> Result<Option<Event>> {
        let pair = after.partition.pair;
        self.polls.push(pair);
        if let Some((call, token)) = &self.interrupt {
            if *call == self.polls.len() {
                token.cancel();
            }
        }
        Ok(
            (after.offset < self.targets[pair as usize].offset).then(|| Event {
                position: Position {
                    offset: after.offset + 1,
                    ..after
                },
                previous: after.offset,
                changes: vec![],
            }),
        )
    }
}

fn open_replica(targets: [u64; 3]) -> (tempfile::TempDir, ReplayReplica, TestLog) {
    let dir = tempfile::tempdir().unwrap();
    let cuts: Vec<_> = (0..3)
        .map(|pair| Position {
            partition: Partition {
                source: [1; 16],
                pair,
                view: View::First,
            },
            offset: 0,
        })
        .collect();
    let db = dir.path().join("db");
    let mut build = ReplayBuilder::create(&dir.path().join("work"), &cuts, false).unwrap();
    for cut in &cuts {
        build.finish_partition(cut.partition).unwrap();
    }
    build.checkpoint(&db).unwrap();
    let replica = ReplayReplica::open(&db, false).unwrap();
    let targets = cuts
        .into_iter()
        .zip(targets)
        .map(|(cut, offset)| Position { offset, ..cut })
        .collect();
    (
        dir,
        replica,
        TestLog {
            targets,
            polls: vec![],
            interrupt: None,
        },
    )
}

fn budget(token: CancellationToken) -> ExecutionControl {
    ExecutionControl::new(token, Duration::from_secs(60)).unwrap()
}

#[test]
fn startup_skips_current_partitions_and_stops_at_each_sampled_target() {
    let (_dir, replica, mut log) = open_replica([0, 0, 1]);
    let token = CancellationToken::default();
    log.interrupt = Some((2, token.clone()));
    assert!(replica
        .catch_up(&mut log, NonZeroUsize::new(8).unwrap(), &budget(token))
        .unwrap()
        .is_some());
    assert_eq!(log.polls, [2]);
}

#[test]
fn interrupted_round_yields_to_the_next_lagging_partition() {
    let (_dir, replica, mut log) = open_replica([3, 3, 1]);
    let limit = NonZeroUsize::new(3).unwrap();
    for pair in [0, 1] {
        let token = CancellationToken::default();
        log.polls.clear();
        log.interrupt = Some((2, token.clone()));
        assert!(matches!(
            replica.catch_up(&mut log, limit, &budget(token)),
            Err(Error::ExecutionCancelled)
        ));
        assert_eq!(log.polls, [pair, pair]);
        assert_eq!(
            replica
                .position(log.targets[pair as usize].partition)
                .unwrap()
                .offset,
            1
        );
    }
    log.polls.clear();
    log.interrupt = None;
    assert!(replica
        .catch_up(&mut log, limit, &budget(Default::default()))
        .unwrap()
        .is_some());
    assert_eq!(log.polls, [2, 0, 0, 1, 1]);
    for target in &log.targets {
        assert_eq!(replica.position(target.partition).unwrap(), *target);
    }
}
