//! Validated records retained only for one immutable view execution.
use crate::query_memory::{Accounted, Budget, Reclaim, Reservation, MAP_ENTRY};
use crate::{Edge, Vertex};
use std::cell::RefCell;
use std::collections::BTreeMap;

// Separate vertex/edge ceilings: at most 1 MiB and 1,024 entries in total.
const MAX_MEMO_BYTES: usize = 512 * 1024;
const MAX_MEMO_ENTRIES: usize = 512;

#[derive(Debug)]
struct Entry<T> {
    value: Option<Accounted<T>>,
    _slot: Reservation,
}
impl<T> Entry<T> {
    fn bytes(&self) -> usize {
        MAP_ENTRY + self.value.as_ref().map_or(0, Accounted::accounted_bytes)
    }
}
#[derive(Debug)]
pub(super) struct Memo<T> {
    entries: BTreeMap<u64, Entry<T>>,
    bytes: usize,
}
impl<T> Default for Memo<T> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            bytes: 0,
        }
    }
}
impl<T: Clone> Memo<T> {
    fn take(&mut self, id: u64) -> Option<Option<Accounted<T>>> {
        let entry = self.entries.remove(&id)?;
        self.bytes -= entry.bytes();
        Some(entry.value)
    }

    // On a hit, taking the old slot and inserting a clone would free and
    // reserve MAP_ENTRY again. Clone in place when that would fit. Otherwise
    // move the original charge to the caller without invoking reclamation.
    pub(super) fn get(&mut self, id: u64, budget: &Budget) -> Option<Option<Accounted<T>>> {
        let entry = self.entries.get(&id)?;
        if entry.bytes() - MAP_ENTRY <= budget.available() {
            return entry
                .value
                .as_ref()
                .map(|v| v.try_clone(budget))
                .transpose()
                .ok();
        }
        self.take(id)
    }

    // Endpoint validation needs only presence. Preserve the same eviction
    // decision as get() followed by dropping the temporary payload.
    pub(super) fn presence(&mut self, id: u64, budget: &Budget) -> Option<bool> {
        let entry = self.entries.get(&id)?;
        let present = entry.value.is_some();
        if entry.bytes() - MAP_ENTRY > budget.available() {
            self.take(id);
        }
        Some(present)
    }

    fn admits(&self, value: &Option<Accounted<T>>, budget: &Budget) -> bool {
        let payload = value.as_ref().map_or(0, Accounted::accounted_bytes);
        self.entries.len() < MAX_MEMO_ENTRIES
            && MAP_ENTRY.checked_add(payload).is_some_and(|bytes| {
                bytes <= MAX_MEMO_BYTES.saturating_sub(self.bytes) && bytes <= budget.available()
            })
    }

    // Both callers check admission before moving or cloning. Neither
    // reservation may invoke the reclaimer while this map is borrowed.
    fn insert(&mut self, id: u64, value: Option<Accounted<T>>, budget: &Budget) {
        if let Ok(slot) = budget.reserve(MAP_ENTRY) {
            let entry = Entry { value, _slot: slot };
            self.bytes += entry.bytes();
            self.entries.insert(id, entry);
        }
    }

    pub(super) fn retain(&mut self, id: u64, value: &Option<Accounted<T>>, budget: &Budget) {
        if self.admits(value, budget) {
            if let Ok(copy) = value.as_ref().map(|v| v.try_clone(budget)).transpose() {
                self.insert(id, copy, budget);
            }
        }
    }

    pub(super) fn retain_owned(&mut self, id: u64, value: Option<Accounted<T>>, budget: &Budget) {
        // Require room for the original copy even when ownership can move.
        if self.admits(&value, budget) {
            self.insert(id, value, budget);
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }
}
// Only the immutable view owns indexed values. A query-local marker keeps
// their full reservation and resolves against that same view on each hit.
#[derive(Debug, Clone)]
pub(super) enum MemoVertex {
    Indexed,
    Owned(Vertex),
}
#[derive(Debug, Default)]
pub(super) struct RecordMemo {
    pub(super) vertices: RefCell<Memo<MemoVertex>>,
    pub(super) edges: RefCell<Memo<Edge>>,
}
impl Reclaim for RecordMemo {
    fn reclaim(&self) {
        self.vertices.borrow_mut().clear();
        self.edges.borrow_mut().clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presence_and_get_keep_the_same_live_charges_and_eviction_boundary() {
        for free in [31, 32] {
            for presence in [true, false] {
                let budget = Budget::new(MAP_ENTRY + 64);
                let mut memo = Memo::default();
                let item = Accounted::new(Vertex::new(7), budget.reserve(32).unwrap());
                memo.retain_owned(7, Some(item), &budget);
                assert_eq!(budget.used(), MAP_ENTRY + 32);
                let held = budget.reserve(32 - free).unwrap();
                if presence {
                    assert_eq!(memo.presence(7, &budget), Some(true));
                } else {
                    let item = memo.get(7, &budget).unwrap().unwrap();
                    assert_eq!(item.id, 7);
                }
                drop(held);
                assert_eq!(memo.bytes, if free == 32 { MAP_ENTRY + 32 } else { 0 });
                assert_eq!(budget.used(), memo.bytes);
                memo.clear();
                assert_eq!(budget.used(), 0);
            }
        }
    }

    #[test]
    fn owned_admission_requires_copy_headroom_and_caches_absence() {
        let budget = Budget::new(MAP_ENTRY + 63);
        let mut memo = Memo::default();
        let item = Accounted::new(Vertex::new(7), budget.reserve(32).unwrap());
        memo.retain_owned(7, Some(item), &budget);
        assert_eq!(memo.presence(7, &budget), None);
        memo.retain_owned(7, None, &budget);
        assert_eq!(memo.presence(7, &budget), Some(false));
        assert!(memo.get(7, &budget).unwrap().is_none());
        assert_eq!(budget.used(), MAP_ENTRY);
    }
}
