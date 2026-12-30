//! Opt-in, volatile index over the final single-interval run of each identity.
//! No data is inferred from before open, from a sequence gap, or across a batch
//! with multiple assertions for the same key.
use super::*;
use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, OnceLock};

const MAX_KEYS: usize = 8192;
const MAX_HEAD_BYTES: usize = 2048;
const SHARDS: usize = 128;
pub(super) const ENTRY_BYTES: usize = size_of::<Key>() + size_of::<Run>();

#[derive(Clone)]
pub(super) struct Head {
    version: u64,
    ordinal: u32,
    // The cost and thin Arc replace the original two-word Arc<[u8]>.
    // Keep the logical metadata charge independent of the cached value.
    cost: usize,
    data: Arc<HeadData>,
}
struct HeadData {
    bytes: Box<[u8]>,
    vertex: Option<Box<(Vertex, usize)>>,
}
impl Head {
    // Decode the same canonical bytes once at publication. Skip caching if
    // the decoded charge plus the wire payload exceeds the small head cap.
    // A failed optimization never changes commit or read error handling.
    fn small_vertex(key: Key, bytes: &[u8]) -> Option<Box<(Vertex, usize)>> {
        let Key::Vertex(id) = key else { return None };
        let payload = decode_assertion(bytes).ok()?.1?;
        let budget = crate::query_memory::Budget::new(MAX_HEAD_BYTES.checked_sub(bytes.len())?);
        let vertex = codec::decode_vertex_accounted(payload, &budget).ok()?;
        if vertex.id != id {
            return None;
        }
        validate_vertex(&vertex).ok()?;
        let charge = vertex.accounted_bytes();
        Some(Box::new((vertex.value, charge)))
    }
    pub fn vertex(&self) -> Option<(&Vertex, usize)> {
        self.data.vertex.as_deref().map(|(v, n)| (v, *n))
    }
    pub fn cost(&self) -> usize {
        self.cost
    }
    pub fn payload(&self, key: Key, version: u64) -> Result<Option<&[u8]>> {
        let bytes = revision_key_bytes(key, self.version, self.ordinal);
        decode_revision(&bytes, &self.data.bytes, version).map(|(_, payload)| payload)
    }
}

#[derive(Clone)]
struct Run {
    start: u64,
    valid: Interval,
    head: Option<Head>,
}

pub(super) enum Access<'a> {
    Head(&'a Head),
    Before(u64),
}

#[derive(Clone)]
pub(super) struct Table {
    shards: [Arc<BTreeMap<Key, Run>>; SHARDS],
    hash: RandomState,
    len: usize,
}
impl Default for Table {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| Arc::default()),
            hash: RandomState::new(),
            len: 0,
        }
    }
}
impl Table {
    fn shard(&self, key: Key) -> usize {
        self.hash.hash_one(match key {
            Key::Vertex(id) => (0_u8, id),
            Key::Edge(id) => (1_u8, id),
        }) as usize
            % SHARDS
    }

    pub fn lookup(&self, key: Key, version: u64, time: i64) -> Option<Access<'_>> {
        let run = self.shards[self.shard(key)].get(&key)?;
        if version < run.start {
            return None;
        }
        // Every revision of this key in [start, version] has the same
        // interval. Seeking strictly before start excludes exactly that run.
        if !run.valid.contains(time) {
            return Some(Access::Before(run.start - 1));
        }
        run.head
            .as_ref()
            .filter(|h| h.version <= version)
            .map(Access::Head)
    }

    fn apply(&mut self, version: u64, mutations: &[TemporalMutation], encoded: &[Vec<u8>]) {
        let mut entries = [0usize; MAX_BATCH];
        for (i, pos) in entries[..mutations.len()].iter_mut().enumerate() {
            *pos = i;
        }
        let entries = &mut entries[..mutations.len()];
        entries.sort_unstable_by_key(|&i| mutations[i].key());
        for group in entries.chunk_by(|&i, &j| mutations[i].key() == mutations[j].key()) {
            let i = group[0];
            let key = mutations[i].key();
            let slot = self.shard(key);
            // Check admission before detaching a shared shard. Rejected keys
            // and discarded runs that were never indexed change nothing.
            let shard = &mut self.shards[slot];
            if group.len() != 1 {
                if shard.contains_key(&key) {
                    Arc::make_mut(shard).remove(&key);
                    self.len -= 1;
                }
                continue;
            }
            let valid = mutations[i].interval();
            let start = match shard.get(&key) {
                Some(old) if old.valid == valid => old.start,
                Some(_) => version,
                None if self.len == MAX_KEYS => continue,
                None => {
                    self.len += 1;
                    version
                }
            };
            let head = (encoded[i].len() <= MAX_HEAD_BYTES).then(|| Head {
                version,
                ordinal: i as u32,
                cost: REVISION_KEY_LEN + encoded[i].len(),
                data: Arc::new(HeadData {
                    bytes: encoded[i].as_slice().into(),
                    vertex: Head::small_vertex(key, &encoded[i]),
                }),
            });
            Arc::make_mut(shard).insert(key, Run { start, valid, head });
        }
    }
}

type Generation = (u64, Arc<Table>);
struct Published {
    current: Generation,
    // Only one successor, not a chain. A reader that sees the just-written
    // sequence can retrieve this exact generation even if more writes finish.
    successor: Arc<OnceLock<Generation>>,
}
pub(super) struct Index(RwLock<Published>);
impl Index {
    pub fn new(sequence: u64) -> Self {
        Self(RwLock::new(Published {
            current: (sequence, Arc::default()),
            successor: Arc::default(),
        }))
    }

    pub fn snapshot<'a>(
        &self,
        db: &'a DB,
        writer: &Mutex<()>,
    ) -> (Snapshot<'a>, Option<Arc<Table>>) {
        let Ok(state) = self.0.read() else {
            return (db.snapshot(), None);
        };
        let snapshot = db.snapshot();
        let sequence = snapshot.sequence_number();
        if sequence == state.current.0 {
            return (snapshot, Some(state.current.1.clone()));
        }
        // The DB write became visible before publication. Do not repin or
        // hold the publication lock while waiting for the serial writer.
        let successor = state.successor.clone();
        drop(state);
        let _writer = writer.lock().ok();
        let table = successor
            .get()
            .filter(|(s, _)| *s == sequence)
            .map(|(_, t)| t.clone());
        (snapshot, table)
    }

    // Called under the existing writer mutex only after a successful sync.
    // Copy touched shards outside the publication lock, never across WAL I/O.
    pub fn committed(
        &self,
        base: u64,
        seq: u64,
        version: u64,
        mutations: &[TemporalMutation],
        encoded: &[Vec<u8>],
        profile: &mut impl Profile,
    ) {
        let mut table = {
            let Ok(state) = profile.lock(|| self.0.read()) else {
                return;
            };
            if state.current.0 == base {
                (*state.current.1).clone()
            } else {
                Table::default()
            }
        };
        table.apply(version, mutations, encoded);
        let current = (seq, Arc::new(table));
        let old = {
            let Ok(mut state) = profile.lock(|| self.0.write()) else {
                return;
            };
            let _ = state.successor.set(current.clone());
            std::mem::replace(
                &mut *state,
                Published {
                    current,
                    successor: Arc::default(),
                },
            )
        };
        drop(old);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assertion(id: u64, from: i64) -> TemporalMutation {
        TemporalMutation::Absent {
            key: Key::Vertex(id),
            valid: Interval {
                from,
                to: Some(from + 1),
            },
        }
    }

    fn apply(table: &mut Table, version: u64, changes: &[TemporalMutation]) {
        table.apply(version, changes, &encode_batch(changes).unwrap());
    }

    #[test]
    fn rejected_keys_share_shards_while_existing_runs_still_update_at_capacity() {
        let mut table = Table::default();
        let initial: Vec<_> = (0..MAX_KEYS as u64).map(|id| assertion(id, 0)).collect();
        let mut version = 0;
        for batch in initial.chunks(MAX_BATCH) {
            version += 1;
            apply(&mut table, version, batch);
        }
        assert_eq!(table.len, MAX_KEYS);
        let pinned = table.clone();
        let rejected = MAX_KEYS as u64;
        apply(&mut table, version + 1, &[assertion(rejected, 0)]);
        let slot = table.shard(Key::Vertex(rejected));
        assert!(Arc::ptr_eq(&pinned.shards[slot], &table.shards[slot]));
        assert!(table
            .lookup(Key::Vertex(rejected), version + 1, 0)
            .is_none());

        apply(&mut table, version + 2, &[assertion(0, 1)]);
        let key = Key::Vertex(0);
        let slot = table.shard(key);
        assert!(!Arc::ptr_eq(&pinned.shards[slot], &table.shards[slot]));
        assert_eq!(table.len, MAX_KEYS);
        assert!(matches!(
            pinned.lookup(key, version, 0),
            Some(Access::Head(_))
        ));
        assert!(matches!(
            table.lookup(key, version + 2, 1),
            Some(Access::Head(_))
        ));
    }

    #[test]
    fn multiple_intervals_detach_only_an_existing_run() {
        let mut table = Table::default();
        apply(&mut table, 1, &[assertion(7, 0)]);
        let pinned = table.clone();
        let key = Key::Vertex(7);
        let slot = table.shard(key);
        let changes = [assertion(7, 0), assertion(7, 1)];
        apply(&mut table, 2, &changes);
        assert!(!Arc::ptr_eq(&pinned.shards[slot], &table.shards[slot]));
        assert!(matches!(pinned.lookup(key, 1, 0), Some(Access::Head(_))));
        assert!(table.lookup(key, 2, 0).is_none());
        assert_eq!(table.len, 0);

        let removed = table.clone();
        apply(&mut table, 3, &changes);
        assert!(Arc::ptr_eq(&removed.shards[slot], &table.shards[slot]));
        assert_eq!(table.len, 0);
    }
}
