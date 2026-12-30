//! Thread-local RocksDB counters restricted to one synchronous write_opt.
//! These are overlapping phases and IO totals. They exclude background work.
//! The last timer can stay at zero on builds without thread CPU support.
use std::{cell::Cell, marker::PhantomData, rc::Rc};

type Counters = [u64; 18];
const ENABLE_TIME: u8 = 6; // RocksDB 11.8.1 PerfLevel::kEnableTime

unsafe extern "C" {
    fn vg_rocks_profile_level(level: u8) -> u8;
    fn vg_rocks_profile_snapshot(out: *mut u64, len: usize) -> u8;
}

fn level(request: u8) -> u8 {
    // SAFETY: the shim validates the integer level and uses only this thread.
    unsafe { vg_rocks_profile_level(request) }
}

fn snapshot() -> Option<Counters> {
    let mut values = [0; 18];
    // SAFETY: the shim checks the length, writes at most that many u64s, and
    // retains no pointer after returning. No other code accesses this buffer.
    let ok = unsafe { vg_rocks_profile_snapshot(values.as_mut_ptr(), values.len()) };
    (ok == 1).then_some(values)
}

#[derive(Clone, Copy, PartialEq)]
enum State {
    Idle,
    Measuring,
    Overlap,
}
thread_local! {
    static STATE: Cell<State> = const { Cell::new(State::Idle) };
}

struct Scope {
    previous: u8,
    _same_thread: PhantomData<Rc<()>>,
}
impl Drop for Scope {
    fn drop(&mut self) {
        if self.previous != 0 {
            level(self.previous);
        }
        STATE.set(State::Idle);
    }
}

fn difference(before: Counters, mut after: Counters) -> Option<Counters> {
    for (new, old) in after.iter_mut().zip(before) {
        *new = new.checked_sub(old)?;
    }
    Some(after)
}

/// Never retry a write to recover missing telemetry. An overlapping nested
/// measurement would contaminate the outer delta, so omit both samples.
pub(super) fn measure<T>(op: impl FnOnce() -> T) -> (T, Option<[u64; 18]>) {
    if STATE.get() != State::Idle {
        STATE.set(State::Overlap);
        return (op(), None);
    }
    STATE.set(State::Measuring);
    let scope = Scope {
        previous: level(ENABLE_TIME),
        _same_thread: PhantomData,
    };
    let before = (scope.previous != 0).then(snapshot).flatten();
    let result = op();
    let counters = before
        .filter(|_| STATE.get() == State::Measuring)
        .and_then(|start| difference(start, snapshot()?));
    drop(scope);
    (result, counters)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocksdb::{Options, WriteBatch, WriteOptions, DB};

    #[test]
    fn deltas_are_per_write_without_resetting_thread_totals() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = Options::default();
        options.create_if_missing(true);
        let db = DB::open(&options, dir.path()).unwrap();
        let mut write = WriteOptions::default();
        write.set_sync(true);
        let old = level(ENABLE_TIME);
        assert_ne!(old, 0);
        let initial = snapshot().unwrap();
        let mut sum = [0; 18];
        for key in [b"a", b"b"] {
            let mut batch = WriteBatch::default();
            batch.put(key, b"payload");
            let (result, sample) = measure(|| db.write_opt(batch, &write));
            result.unwrap();
            let counters = sample.unwrap();
            assert!(counters[15] > 0);
            for (total, n) in sum.iter_mut().zip(counters) {
                *total += n;
            }
            assert_eq!(level(0), ENABLE_TIME);
        }
        let total = difference(initial, snapshot().unwrap()).unwrap();
        level(old);
        assert_eq!(sum, total);
    }

    #[test]
    fn restores_previous_level_on_error_panic_and_nested_calls() {
        let old = level(1); // kDisable
        assert_ne!(old, 0);
        let (result, _) = measure(|| {
            assert_eq!(level(0), ENABLE_TIME);
            Err::<(), _>("write failed")
        });
        assert_eq!(result, Err("write failed"));
        assert_eq!(level(0), 1);
        let ((n, inner), outer) = measure(|| measure(|| 42));
        assert_eq!((n, inner, outer), (42, None, None));
        assert_eq!(level(0), 1);
        let panic = std::panic::catch_unwind(|| measure(|| panic!("operation panic")));
        assert!(panic.is_err());
        assert_eq!(level(0), 1);
        assert!(measure(|| ()).1.is_some());
        level(old);
    }

    #[test]
    fn rejects_a_counter_decrease_and_changed_level() {
        let before = [3; 18];
        let mut after = [4; 18];
        after[17] = 2;
        assert!(difference(before, after).is_none());
        let previous = level(0);
        let (_, sample) = measure(|| level(1));
        assert!(sample.is_none());
        assert_eq!(level(0), previous);
    }
}
