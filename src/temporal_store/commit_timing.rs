//! Optional timings of one synchronous conditional commit.
use super::{Options, Result, TemporalMutation, TemporalStore, TemporalStoreError};
use rocksdb::statistics::Histogram;
use std::time::Instant;

/// Current calling thread's CPU clock in nanoseconds, when available.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn thread_cpu_ns() -> Option<u64> {
    use rustix::time::{clock_gettime_dynamic, ClockId, DynamicClockId};
    // clock_gettime can panic on failure, even while holding the writer
    // mutex after a durable write. A denied CPU clock is just a missing sample.
    let sample = clock_gettime_dynamic(DynamicClockId::Known(ClockId::ThreadCPUTime));
    #[cfg(test)]
    let sample = tests::CPU_SAMPLES
        .with(|samples| samples.borrow_mut().pop_front())
        .unwrap_or(sample);
    let t = sample.ok()?;
    let secs = u64::try_from(t.tv_sec).ok()?;
    let ns = u64::try_from(t.tv_nsec)
        .ok()
        .filter(|n| *n < 1_000_000_000)?;
    secs.checked_mul(1_000_000_000)?.checked_add(ns)
}

/// Thread CPU accounting is unavailable on this platform.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn thread_cpu_ns() -> Option<u64> {
    None
}

/// Phase order for both arrays: encode, writer lock, head and batch preparation,
/// RocksDB write_opt, interval index publication, revision cache maintenance.
#[derive(Debug, Clone, Copy, Default)]
pub struct CommitTiming {
    pub wall_ns: [u64; 6],
    /// Calling thread only. RocksDB background threads are excluded.
    /// None if any phase lacks a complete, monotonic pair of samples.
    pub cpu_ns: Option<[u64; 6]>,
    /// Nested in write_opt, at RocksDB's microsecond precision. None if the
    /// statistics snapshots cannot isolate exactly one WAL sync.
    pub wal_sync_ns: Option<u64>,
    /// Both publication lock acquisitions, nested in the interval index phase.
    pub index_lock_ns: u64,
    /// Optional thread-local PerfContext and IOStats deltas in wire order.
    /// Slots 15 and 16 are byte counts. Other entries are overlapping ns.
    pub rocks: Option<[u64; 18]>,
}

impl TemporalStore {
    /// Commit with the same control checks and durability as commit_with_control.
    /// WAL attribution requires open_profiled_with_interval_index.
    pub fn commit_profiled_with_control(
        &self,
        expected: u64,
        mutations: &[TemporalMutation],
        control: &crate::ExecutionControl,
    ) -> Result<(u64, CommitTiming)> {
        let mut profile = Recorder::default();
        let version = self.commit_inner(
            Some(expected),
            mutations,
            &|| control.check().map_err(TemporalStoreError::Graph),
            &mut profile,
        )?;
        Ok((version, profile.timing))
    }
}

pub(super) enum Stage {
    Encode,
    WriterLock,
    Prepare,
    Write,
    Index,
    Cache,
}

// Static dispatch leaves the normal path free of clocks and histogram reads.
pub(super) trait Profile {
    type Stamp;
    fn start() -> Self::Stamp;
    fn end(&mut self, stage: Stage, start: Self::Stamp);
    fn lock<T>(&mut self, take: impl FnOnce() -> T) -> T {
        take()
    }
    fn write<T>(&mut self, op: impl FnOnce() -> T) -> T {
        op()
    }
    fn before_sync(&mut self, _store: &TemporalStore) {}
    fn after_sync(&mut self, _store: &TemporalStore) {}
}

impl Profile for () {
    type Stamp = ();
    fn start() {}
    fn end(&mut self, _: Stage, _: ()) {}
}

#[derive(Default)]
struct Recorder {
    timing: CommitTiming,
    before: Option<(u64, u64)>,
}

fn sample(options: &Options) -> (u64, u64) {
    let data = options.get_histogram_data(Histogram::WalFileSyncMicros);
    (data.count(), data.sum())
}

fn single_sync_ns(before: (u64, u64), after: (u64, u64)) -> Option<u64> {
    if after.0.checked_sub(before.0)? != 1 {
        return None;
    }
    after.1.checked_sub(before.1)?.checked_mul(1000)
}

impl Profile for Recorder {
    type Stamp = (Instant, Option<u64>);

    fn start() -> Self::Stamp {
        let cpu = thread_cpu_ns();
        (Instant::now(), cpu)
    }
    fn end(&mut self, stage: Stage, (wall, cpu): Self::Stamp) {
        let i = stage as usize;
        self.timing.wall_ns[i] = wall.elapsed().as_nanos() as u64;
        let delta = cpu.and_then(|t| thread_cpu_ns()?.checked_sub(t));
        if i == 0 {
            self.timing.cpu_ns = Some([0; 6]);
        }
        match (&mut self.timing.cpu_ns, delta) {
            (Some(times), Some(ns)) => times[i] = ns,
            _ => self.timing.cpu_ns = None,
        }
    }
    fn lock<T>(&mut self, take: impl FnOnce() -> T) -> T {
        let start = Instant::now();
        let result = take();
        self.timing.index_lock_ns += start.elapsed().as_nanos() as u64;
        result
    }
    #[cfg(feature = "rocksdb-profile")]
    fn write<T>(&mut self, op: impl FnOnce() -> T) -> T {
        if self.before.is_none() {
            return op();
        }
        let (result, counters) = super::rocks_profile::measure(op);
        self.timing.rocks = counters;
        result
    }
    fn before_sync(&mut self, store: &TemporalStore) {
        self.before = store.statistics.as_deref().map(sample);
    }
    fn after_sync(&mut self, store: &TemporalStore) {
        if let (Some(before), Some(options)) = (self.before, store.statistics.as_deref()) {
            self.timing.wal_sync_ns = single_sync_ns(before, sample(options));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{temporal_reference::Interval, CancellationToken, Error, ExecutionControl, Vertex};
    use std::time::Duration;

    fn control() -> ExecutionControl {
        ExecutionControl::new(Default::default(), Duration::from_secs(30)).unwrap()
    }

    #[test]
    fn one_histogram_observation_is_required_and_zero_is_measurable() {
        assert_eq!(single_sync_ns((0, 0), (1, 0)), Some(0));
        assert_eq!(single_sync_ns((10, 100), (11, 108)), Some(8_000));
        for end in [(10, 102), (9, 99), (12, 112), (11, 99), (11, u64::MAX)] {
            assert_eq!(single_sync_ns((10, 100), end), None);
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    thread_local! {
        pub(super) static CPU_SAMPLES: std::cell::RefCell<std::collections::VecDeque<
            rustix::io::Result<rustix::time::Timespec>
        >> = const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn inject_cpu_samples(commits: usize) {
        CPU_SAMPLES.with(|samples| {
            let mut samples = samples.borrow_mut();
            assert!(samples.is_empty());
            // Six stages per commit, each with a start and an end.
            samples.extend((0..12 * commits).map(|i| {
                Ok(rustix::time::Timespec {
                    tv_sec: 0,
                    tv_nsec: i.try_into().unwrap(),
                })
            }));
        });
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn missing_cpu_after_sync_preserves_ack_publication_and_next_write() {
        let dir = tempfile::tempdir().unwrap();
        let store = TemporalStore::open_profiled_with_interval_index(dir.path()).unwrap();
        let changes = [TemporalMutation::Vertex {
            valid: Interval { from: 7, to: None },
            vertex: Vertex::new(42),
        }];
        // One failed clock read immediately after write_opt, with known-good
        // samples on either side and throughout the following commit.
        inject_cpu_samples(2);
        CPU_SAMPLES.with(|samples| {
            samples.borrow_mut()[2 * Stage::Write as usize + 1] = Err(rustix::io::Errno::PERM);
        });
        let (v, first) = store
            .commit_profiled_with_control(0, &changes, &control())
            .unwrap();
        assert_eq!(v, 1);
        assert_eq!(first.cpu_ns, None);
        assert!(first.wal_sync_ns.is_some());
        let pinned = store.view(None, 7).unwrap();
        assert!(matches!(
            pinned.indexed(crate::temporal_reference::Key::Vertex(42)),
            Some(crate::temporal_store::interval_index::Access::Head(_))
        ));
        assert_eq!(pinned.get_vertex(42).unwrap(), Some(Vertex::new(42)));
        let (v, second) = store
            .commit_profiled_with_control(1, &[], &control())
            .unwrap();
        assert_eq!(v, 2);
        assert_eq!(second.cpu_ns, Some([1; 6]));
        assert_eq!(pinned.version(), 1);
        drop(pinned);
        drop(store);
        let reopened = TemporalStore::open(dir.path()).unwrap();
        let view = reopened.view(None, 7).unwrap();
        assert_eq!(view.version(), 2);
        assert_eq!(view.get_vertex(42).unwrap(), Some(Vertex::new(42)));
    }

    #[test]
    fn private_wal_sample_and_stage_times_are_bound_to_the_acknowledged_commit() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let store = TemporalStore::open_profiled_with_interval_index(a.path()).unwrap();
        let other = TemporalStore::open_profiled_with_interval_index(b.path()).unwrap();
        // The FFI stores TemporalStore inline. Optional statistics must cost
        // only a pointer even when the database has profiling enabled.
        assert_eq!(
            std::mem::size_of_val(&store.statistics),
            size_of::<&Options>()
        );
        let stats = store.statistics.as_deref().unwrap();
        let before = sample(stats);
        other.commit(&[]).unwrap();
        assert_eq!(sample(stats), before);

        let changes = [TemporalMutation::Vertex {
            valid: Interval { from: 7, to: None },
            vertex: Vertex::new(42),
        }];
        let control = control();
        // A later live clock read cannot establish whether all samples in
        // this particular commit succeeded.
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        inject_cpu_samples(1);
        let start = Instant::now();
        let (version, t) = store
            .commit_profiled_with_control(0, &changes, &control)
            .unwrap();
        let outer = start.elapsed().as_nanos();
        assert_eq!(version, 1);
        assert!(u128::from(t.wall_ns.iter().sum::<u64>()) <= outer);
        assert!(t.index_lock_ns <= t.wall_ns[Stage::Index as usize]);
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        assert_eq!(t.cpu_ns, Some([1; 6]));
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        assert_eq!(t.cpu_ns, None);
        let after = sample(stats);
        assert_eq!(t.wal_sync_ns, single_sync_ns(before, after));
        assert_eq!(after.0, before.0 + 1);
        #[cfg(feature = "rocksdb-profile")]
        assert!(t.rocks.unwrap()[15] > 0);
        #[cfg(not(feature = "rocksdb-profile"))]
        assert!(t.rocks.is_none());

        assert!(matches!(
            store.commit_profiled_with_control(0, &changes, &control),
            Err(TemporalStoreError::Graph(Error::TransactionConflict))
        ));
        let token = CancellationToken::default();
        let cancelled = ExecutionControl::new(token.clone(), Duration::from_secs(30)).unwrap();
        token.cancel();
        assert!(matches!(
            store.commit_profiled_with_control(1, &changes, &cancelled),
            Err(TemporalStoreError::Graph(Error::ExecutionCancelled))
        ));
        assert_eq!(sample(stats), after);
        assert!(store
            .view(None, 6)
            .unwrap()
            .get_vertex(42)
            .unwrap()
            .is_none());
        drop(store);

        let reopened = TemporalStore::open(a.path()).unwrap();
        assert!(reopened.statistics.is_none());
        let view = reopened.view(None, 7).unwrap();
        assert_eq!(view.version(), 1);
        assert_eq!(view.get_vertex(42).unwrap(), Some(Vertex::new(42)));
        let (_, t) = reopened
            .commit_profiled_with_control(1, &[], &control)
            .unwrap();
        assert_eq!(t.wal_sync_ns, None);
        assert!(t.rocks.is_none());
        assert_eq!(t.index_lock_ns, 0);
    }
}
