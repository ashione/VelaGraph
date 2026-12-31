//! Experimental single-partition durable temporal assertions (#196).
//! This is storage plumbing, not a query language or certified distributed V.
use std::path::Path;
use std::sync::{Mutex, RwLock};

mod commit_timing;
#[cfg(feature = "rocksdb-profile")]
mod rocks_profile;
pub use commit_timing::{thread_cpu_ns, CommitTiming};
use commit_timing::{Profile, Stage};
mod interval_index;
pub mod materialized;
mod plan_cache;
mod query_memo;
mod revision_cache;

use rocksdb::{DBRawIterator, IteratorMode, Options, Snapshot, WriteBatch, WriteOptions, DB};

use crate::graph::{codec, validate_edge, validate_vertex};
use crate::temporal_reference::{Interval, Key};
use crate::{Edge, Vertex};

const FORMAT_KEY: &[u8] = b"graph/temporal/v2/format";
const HEAD_KEY: &[u8] = b"graph/temporal/v2/head";
const RECORD_PREFIX: &[u8] = b"graph/temporal/v2/revision/";
const IDENTITY_PREFIX_LEN: usize =
    RECORD_PREFIX.len() + std::mem::size_of::<u8>() + std::mem::size_of::<u64>();
const REVISION_VERSION_END: usize = IDENTITY_PREFIX_LEN + std::mem::size_of::<u64>();
const REVISION_KEY_LEN: usize = REVISION_VERSION_END + std::mem::size_of::<u32>();
const ADJACENCY_PREFIX: &[u8] = b"graph/temporal/v2/adjacency/";
const ADJACENCY_KEY_LEN: usize = ADJACENCY_PREFIX.len() + 1 + 2 * std::mem::size_of::<u64>();
const MAX_BATCH: usize = 256;
const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;
const MAX_READ_REVISIONS: usize = 4096;
const MAX_READ_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum TemporalStoreError {
    #[error("storage error: {0}")]
    Storage(#[from] rocksdb::Error),
    #[error("storage node: {0}")]
    Node(#[from] crate::StorageNodeError),
    #[error("graph record error: {0}")]
    Graph(#[from] crate::Error),
    #[error("invalid valid-time interval")]
    InvalidInterval,
    #[error("overlapping changes for one identity in a batch")]
    AmbiguousBatch,
    #[error("temporal capacity limit")]
    Limit,
    #[error("requested local system version is unavailable")]
    UnavailableVersion,
    #[error("database is not a temporal v2 store")]
    IncompatibleStore,
    #[error("corrupt temporal record or metadata")]
    Corrupt,
}
pub type Result<T> = std::result::Result<T, TemporalStoreError>;

/// An assertion replaces the selected logical record only over `valid`.
/// Absence does not purge old revisions or alter v1 permanent tombstones.
#[derive(Clone, Debug)]
pub enum TemporalMutation {
    Vertex { valid: Interval, vertex: Vertex },
    Edge { valid: Interval, edge: Edge },
    Absent { valid: Interval, key: Key },
}
impl TemporalMutation {
    fn key(&self) -> Key {
        match self {
            Self::Vertex { vertex, .. } => Key::Vertex(vertex.id),
            Self::Edge { edge, .. } => Key::Edge(edge.id),
            Self::Absent { key, .. } => *key,
        }
    }
    fn interval(&self) -> Interval {
        match self {
            Self::Vertex { valid, .. } | Self::Edge { valid, .. } | Self::Absent { valid, .. } => {
                *valid
            }
        }
    }
    fn encode(&self) -> Result<Vec<u8>> {
        let payload = match self {
            Self::Vertex { vertex, .. } => {
                validate_vertex(vertex)?;
                Some(codec::encode_vertex(vertex)?)
            }
            Self::Edge { edge, .. } => {
                validate_edge(edge)?;
                Some(codec::encode_edge(edge)?)
            }
            Self::Absent { .. } => None,
        };
        encode_assertion(self.interval(), payload.as_deref())
    }
}

/// Owns a dedicated RocksDB database. No v1/v2 namespace migration or reuse.
/// Local versions are consecutive synced batches, not Raft/cohort versions.
pub struct TemporalStore {
    db: DB,
    write: Mutex<()>,
    snapshot_head: RwLock<Option<(u64, u64)>>,
    plan_cache: Mutex<plan_cache::PlanCache>,
    revision_cache: revision_cache::RevisionCache,
    interval_index: Option<interval_index::Index>,
    // Private to this DB. No other store contributes to its WAL histogram.
    statistics: Option<Box<Options>>,
}
impl TemporalStore {
    /// Open the same database with a volatile, bounded index of recent
    /// intervals. Only subsequent successful commits populate it. A reopen
    /// starts cold and can still hit the ordinary scan limits on old history.
    pub fn open_with_interval_index(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(path, true, false)
    }

    /// Open an interval-indexed store with per-database RocksDB statistics.
    /// Statistics have a cost even on operations without a timing report.
    pub fn open_profiled_with_interval_index(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(path, true, true)
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(path, false, false)
    }

    fn open_inner(path: impl AsRef<Path>, indexed: bool, profile: bool) -> Result<Self> {
        let mut options = Options::default();
        options.create_if_missing(true);
        if profile {
            options.enable_statistics();
        }
        let db = DB::open(&options, path)?;
        match db.get(FORMAT_KEY)? {
            Some(value) if value == [2] => {
                decode_version(db.get(HEAD_KEY)?.as_deref())?;
            }
            Some(_) => return Err(TemporalStoreError::IncompatibleStore),
            None => {
                if let Some(first) = db.iterator(IteratorMode::Start).next() {
                    first?;
                    return Err(TemporalStoreError::IncompatibleStore);
                }
                let mut batch = WriteBatch::default();
                batch.put(FORMAT_KEY, [2]);
                batch.put(HEAD_KEY, 0u64.to_be_bytes());
                let mut write = WriteOptions::default();
                write.set_sync(true);
                db.write_opt(batch, &write)?;
            }
        }
        let interval_index =
            indexed.then(|| interval_index::Index::new(db.latest_sequence_number()));
        Ok(Self {
            db,
            write: Mutex::new(()),
            snapshot_head: RwLock::new(None),
            plan_cache: Mutex::new(plan_cache::PlanCache::default()),
            revision_cache: revision_cache::RevisionCache::default(),
            interval_index,
            statistics: profile.then(|| Box::new(options)),
        })
    }

    /// Commit one atomic, WAL-synced batch and return its local system version.
    /// An empty batch advances the local prefix without changing any assertion.
    /// An uncertain RocksDB error has no idempotent retry guarantee in this slice.
    pub fn commit(&self, mutations: &[TemporalMutation]) -> Result<u64> {
        self.commit_checked(None, mutations, &|| Ok(()))
    }
    /// Conditional, controlled WAL-synced batch. Expected version is checked
    /// under the writer mutex. Cancellation cannot interrupt write_opt or
    /// replace its acknowledged/uncertain result after the final check.
    pub fn commit_with_control(
        &self,
        expected: u64,
        mutations: &[TemporalMutation],
        control: &crate::ExecutionControl,
    ) -> Result<u64> {
        self.commit_checked(Some(expected), mutations, &|| {
            control.check().map_err(TemporalStoreError::Graph)
        })
    }
    fn commit_checked(
        &self,
        expected: Option<u64>,
        mutations: &[TemporalMutation],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<u64> {
        self.commit_inner(expected, mutations, check, &mut ())
    }

    fn commit_inner<P: Profile>(
        &self,
        expected: Option<u64>,
        mutations: &[TemporalMutation],
        check: &dyn Fn() -> Result<()>,
        profile: &mut P,
    ) -> Result<u64> {
        let mark = P::start();
        check()?;
        let encoded = encode_batch_checked(mutations, check)?;
        profile.end(Stage::Encode, mark);

        let mark = P::start();
        let _guard = self.write.lock().map_err(|_| TemporalStoreError::Corrupt)?;
        profile.end(Stage::WriterLock, mark);

        let mark = P::start();
        check()?;
        let head = decode_version(self.db.get_pinned(HEAD_KEY)?.as_deref())?;
        if expected.is_some_and(|v| v != head) {
            return Err(TemporalStoreError::Graph(crate::Error::TransactionConflict));
        }
        let version = head.checked_add(1).ok_or(TemporalStoreError::Limit)?;
        // The encoded payload is already bounded by MAX_BATCH_BYTES. Allow
        // for the batch header, tags and length prefixes. Adjacency puts
        // are conditional and can still grow this hint without a second read.
        let reserve = 12
            + HEAD_KEY.len()
            + 8
            + 3
            + encoded
                .iter()
                .map(|v| REVISION_KEY_LEN + v.len() + 7)
                .sum::<usize>();
        let mut batch = WriteBatch::with_capacity_bytes(reserve);
        for (i, (mutation, value)) in mutations.iter().zip(&encoded).enumerate() {
            check()?;
            batch.put(revision_key_bytes(mutation.key(), version, i as u32), value);
            if let TemporalMutation::Edge { edge, .. } = mutation {
                for (incoming, vertex) in [(false, edge.from), (true, edge.to)] {
                    let key = adjacency_key(vertex, incoming, edge.id);
                    // Earliest system version is immutable. Candidates survive all
                    // corrections/deletions; canonical resolution decides visibility.
                    if self.db.get_pinned(&key)?.is_none() {
                        batch.put(key, version.to_be_bytes());
                    }
                }
            }
        }
        batch.put(HEAD_KEY, version.to_be_bytes());
        let mut write = WriteOptions::default();
        write.set_sync(true);
        let base_sequence = self.db.latest_sequence_number();
        profile.end(Stage::Prepare, mark);

        // Both histogram samples belong to this database and are protected
        // by the same writer mutex. Preserve the final pre-write check.
        profile.before_sync(self);
        check()?;
        let mark = P::start();
        profile.write(|| self.db.write_opt(batch, &write))?;
        profile.end(Stage::Write, mark);
        profile.after_sync(self);

        let mark = P::start();
        // The writer guard remains held through both publications.
        let committed_sequence = self.db.latest_sequence_number();
        if let Some(index) = &self.interval_index {
            index.committed(
                base_sequence,
                committed_sequence,
                version,
                mutations,
                &encoded,
                profile,
            );
        }
        profile.end(Stage::Index, mark);

        let mark = P::start();
        self.revision_cache
            .committed(head, version, base_sequence, committed_sequence, mutations);
        profile.end(Stage::Cache, mark);
        Ok(version)
    }

    /// Pin RocksDB and both temporal coordinates once. None selects this local
    /// store's latest synced prefix, not a distributed latest/linearizable read.
    pub fn view(&self, version: Option<u64>, valid_time: i64) -> Result<TemporalStoreView<'_>> {
        let (snapshot, interval_index) = match &self.interval_index {
            Some(index) => index.snapshot(&self.db, &self.write),
            None => (self.db.snapshot(), None),
        };
        let head = self.head_at(&snapshot)?;
        let version = version.unwrap_or(head);
        if version > head {
            return Err(TemporalStoreError::UnavailableVersion);
        }
        Ok(TemporalStoreView {
            snapshot,
            snapshot_head: head,
            version,
            valid_time,
            plan_cache: &self.plan_cache,
            revision_cache: &self.revision_cache,
            interval_index,
        })
    }

    fn head_at(&self, snapshot: &Snapshot<'_>) -> Result<u64> {
        // Multiple snapshots can share a RocksDB sequence. Reuse the head
        // only when it was decoded at that exact sequence.
        let sequence = snapshot.sequence_number();
        if let Ok(cached) = self.snapshot_head.try_read() {
            if let Some((_, head)) = cached.filter(|(stored, _)| *stored == sequence) {
                return Ok(head);
            }
        }
        #[cfg(feature = "query-profiling")]
        crate::query_profile::read_event(crate::query_profile::ReadEvent::Head);
        let head = decode_version(snapshot.get(HEAD_KEY)?.as_deref())?;
        if let Ok(mut cached) = self.snapshot_head.try_write() {
            if cached.is_none_or(|(stored, _)| stored < sequence) {
                *cached = Some((sequence, head));
            }
        }
        Ok(head)
    }
}

fn encode_batch(mutations: &[TemporalMutation]) -> Result<Vec<Vec<u8>>> {
    encode_batch_checked(mutations, &|| Ok(()))
}
fn encode_batch_checked(
    mutations: &[TemporalMutation],
    check: &dyn Fn() -> Result<()>,
) -> Result<Vec<Vec<u8>>> {
    if mutations.len() > MAX_BATCH {
        return Err(TemporalStoreError::Limit);
    }
    let mut encoded = Vec::with_capacity(mutations.len());
    let mut bytes = 0usize;
    for (i, mutation) in mutations.iter().enumerate() {
        check()?;
        let interval = mutation.interval();
        if interval.to.is_some_and(|to| to <= interval.from) {
            return Err(TemporalStoreError::InvalidInterval);
        }
        for prior in &mutations[..i] {
            let p = prior.interval();
            if prior.key() == mutation.key()
                && p.to.is_none_or(|to| interval.from < to)
                && interval.to.is_none_or(|to| p.from < to)
            {
                return Err(TemporalStoreError::AmbiguousBatch);
            }
        }
        let value = mutation.encode()?;
        bytes = bytes
            .checked_add(
                value.len()
                    + RECORD_PREFIX.len()
                    + 21
                    + if matches!(mutation, TemporalMutation::Edge { .. }) {
                        2 * (ADJACENCY_KEY_LEN + std::mem::size_of::<u64>())
                    } else {
                        0
                    },
            )
            .ok_or(TemporalStoreError::Limit)?;
        if bytes > MAX_BATCH_BYTES {
            return Err(TemporalStoreError::Limit);
        }
        encoded.push(value);
    }
    Ok(encoded)
}

/// Borrowed snapshot; historical lookup reads an identity's revision index,
/// not a full graph copy. All returned endpoints share this exact V/T.
pub struct TemporalStoreView<'a> {
    snapshot: Snapshot<'a>,
    snapshot_head: u64,
    version: u64,
    valid_time: i64,
    plan_cache: &'a Mutex<plan_cache::PlanCache>,
    revision_cache: &'a revision_cache::RevisionCache,
    interval_index: Option<std::sync::Arc<interval_index::Table>>,
}
impl TemporalStoreView<'_> {
    pub fn version(&self) -> u64 {
        self.version
    }
    pub fn valid_time(&self) -> i64 {
        self.valid_time
    }
    fn indexed(&self, key: Key) -> Option<interval_index::Access<'_>> {
        self.interval_index
            .as_ref()?
            .lookup(key, self.version, self.valid_time)
    }
    fn read_assertion<'a, T>(
        &'a self,
        cursor: &mut Option<DBRawIterator<'a>>,
        key: Key,
        decode: fn(&[u8]) -> crate::Result<T>,
    ) -> Result<Option<T>> {
        let (bound, mut rows, mut bytes) = match self.indexed(key) {
            Some(interval_index::Access::Head(head)) => {
                // The fixed index entry and one bounded row fit both limits.
                return head
                    .payload(key, self.version)?
                    .map(decode)
                    .transpose()
                    .map_err(Into::into);
            }
            Some(interval_index::Access::Before(v)) => (v, 1, interval_index::ENTRY_BYTES),
            None => (self.version, 0, 0),
        };
        // Cache prefixes at their actual seek bound, never at a newer V.
        if let Some(block) = self
            .revision_cache
            .get(key, bound, self.snapshot.sequence_number())
        {
            if let Some(hit) = block.lookup(self.valid_time) {
                if rows + hit.rows > MAX_READ_REVISIONS || bytes + hit.bytes > MAX_READ_BYTES {
                    return Err(TemporalStoreError::Limit);
                }
                return hit.payload.map(decode).transpose().map_err(Into::into);
            }
        }
        let mut builder = self.revision_cache.builder();
        let cursor = cursor.get_or_insert_with(|| self.snapshot.raw_iterator());
        let start = revision_key_bytes(key, bound, 0);
        let prefix = &start[..IDENTITY_PREFIX_LEN];
        cursor.seek(start);
        while let Some((row_key, value)) = cursor.item() {
            if !row_key.starts_with(prefix) {
                break;
            }
            if rows >= MAX_READ_REVISIONS {
                return Err(TemporalStoreError::Limit);
            }
            rows += 1;
            let (valid, payload) = decode_revision(row_key, value, bound)?;
            bytes = bytes
                .checked_add(row_key.len() + value.len())
                .ok_or(TemporalStoreError::Limit)?;
            if bytes > MAX_READ_BYTES {
                return Err(TemporalStoreError::Limit);
            }
            revision_cache::capture(&mut builder, valid, value);
            if valid.from <= self.valid_time && valid.to.is_none_or(|to| self.valid_time < to) {
                let result = payload.map(decode).transpose()?;
                if let Some(builder) = builder {
                    self.revision_cache.insert(
                        key,
                        bound,
                        self.snapshot.sequence_number(),
                        builder,
                        false,
                    );
                }
                return Ok(result);
            }
            cursor.next();
        }
        cursor.status()?;
        if let Some(builder) = builder {
            self.revision_cache
                .insert(key, bound, self.snapshot.sequence_number(), builder, true);
        }
        Ok(None)
    }
    pub fn get_vertex(&self, id: u64) -> Result<Option<Vertex>> {
        self.read_vertex(&mut None, id)
    }
    fn read_vertex<'a>(
        &'a self,
        cursor: &mut Option<DBRawIterator<'a>>,
        id: u64,
    ) -> Result<Option<Vertex>> {
        let Some(vertex) = self.read_assertion(cursor, Key::Vertex(id), codec::decode_vertex)?
        else {
            return Ok(None);
        };
        if vertex.id != id {
            return Err(TemporalStoreError::Corrupt);
        }
        validate_vertex(&vertex)?;
        Ok(Some(vertex))
    }
    /// Assertions may be recorded before endpoints. Visibility requires both
    /// endpoints at V/T; this never weakens v1 create-edge validation.
    pub fn get_edge(&self, id: u64) -> Result<Option<Edge>> {
        let mut cursor = None;
        let Some(edge) = self.read_assertion(&mut cursor, Key::Edge(id), codec::decode_edge)?
        else {
            return Ok(None);
        };
        if edge.id != id {
            return Err(TemporalStoreError::Corrupt);
        }
        validate_edge(&edge)?;
        if self.read_vertex(&mut cursor, edge.from)?.is_none()
            || (edge.from != edge.to && self.read_vertex(&mut cursor, edge.to)?.is_none())
        {
            return Ok(None);
        }
        Ok(Some(edge))
    }
}
fn decode_revision<'a>(
    key: &[u8],
    value: &'a [u8],
    max_version: u64,
) -> Result<(Interval, Option<&'a [u8]>)> {
    if key.len() != REVISION_KEY_LEN || value.len() > MAX_BATCH_BYTES {
        return Err(TemporalStoreError::Corrupt);
    }
    let version = !u64::from_be_bytes(
        key[IDENTITY_PREFIX_LEN..REVISION_VERSION_END]
            .try_into()
            .map_err(|_| TemporalStoreError::Corrupt)?,
    );
    let ordinal = u32::from_be_bytes(
        key[REVISION_VERSION_END..]
            .try_into()
            .map_err(|_| TemporalStoreError::Corrupt)?,
    );
    if version == 0 || version > max_version || ordinal as usize >= MAX_BATCH {
        return Err(TemporalStoreError::Corrupt);
    }
    decode_assertion(value)
}
fn decode_version(value: Option<&[u8]>) -> Result<u64> {
    Ok(u64::from_be_bytes(
        value
            .ok_or(TemporalStoreError::Corrupt)?
            .try_into()
            .map_err(|_| TemporalStoreError::Corrupt)?,
    ))
}
fn adjacency_prefix(vertex: u64, incoming: bool) -> [u8; ADJACENCY_KEY_LEN - 8] {
    let mut bytes = [0; ADJACENCY_KEY_LEN - 8];
    bytes[..ADJACENCY_PREFIX.len()].copy_from_slice(ADJACENCY_PREFIX);
    bytes[ADJACENCY_PREFIX.len()] = u8::from(incoming);
    bytes[ADJACENCY_PREFIX.len() + 1..].copy_from_slice(&vertex.to_be_bytes());
    bytes
}
fn adjacency_key(vertex: u64, incoming: bool, edge: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(ADJACENCY_KEY_LEN);
    bytes.extend_from_slice(&adjacency_prefix(vertex, incoming));
    bytes.extend_from_slice(&edge.to_be_bytes());
    bytes
}
fn identity_prefix(key: Key) -> Vec<u8> {
    revision_key_bytes(key, 0, 0)[..IDENTITY_PREFIX_LEN].to_vec()
}
fn revision_key(key: Key, version: u64, ordinal: u32) -> Vec<u8> {
    revision_key_bytes(key, version, ordinal).to_vec()
}
// The layout is fixed. Point reads can borrow this key and its identity prefix
// without allocating two independently grown Vec buffers for every lookup.
fn revision_key_bytes(key: Key, version: u64, ordinal: u32) -> [u8; REVISION_KEY_LEN] {
    let mut bytes = [0; REVISION_KEY_LEN];
    bytes[..RECORD_PREFIX.len()].copy_from_slice(RECORD_PREFIX);
    let (kind, id) = match key {
        Key::Vertex(id) => (1, id),
        Key::Edge(id) => (2, id),
    };
    bytes[RECORD_PREFIX.len()] = kind;
    bytes[RECORD_PREFIX.len() + std::mem::size_of::<u8>()..IDENTITY_PREFIX_LEN]
        .copy_from_slice(&id.to_be_bytes());
    bytes[IDENTITY_PREFIX_LEN..REVISION_VERSION_END].copy_from_slice(&(!version).to_be_bytes());
    bytes[REVISION_VERSION_END..].copy_from_slice(&ordinal.to_be_bytes());
    bytes
}
fn encode_assertion(valid: Interval, payload: Option<&[u8]>) -> Result<Vec<u8>> {
    if valid.to.is_some_and(|to| to <= valid.from) {
        return Err(TemporalStoreError::InvalidInterval);
    }
    let mut bytes = Vec::with_capacity(19 + payload.map_or(0, <[u8]>::len));
    bytes.push(1);
    bytes.push(u8::from(valid.to.is_some()));
    bytes.extend_from_slice(&valid.from.to_be_bytes());
    bytes.extend_from_slice(&valid.to.unwrap_or(0).to_be_bytes());
    bytes.push(u8::from(payload.is_some()));
    if let Some(payload) = payload {
        bytes.extend_from_slice(payload)
    }
    Ok(bytes)
}
fn decode_assertion(bytes: &[u8]) -> Result<(Interval, Option<&[u8]>)> {
    if bytes.len() < 19 || bytes[0] != 1 || bytes[1] > 1 || bytes[18] > 1 {
        return Err(TemporalStoreError::Corrupt);
    }
    let from = i64::from_be_bytes(
        bytes[2..10]
            .try_into()
            .map_err(|_| TemporalStoreError::Corrupt)?,
    );
    let end = i64::from_be_bytes(
        bytes[10..18]
            .try_into()
            .map_err(|_| TemporalStoreError::Corrupt)?,
    );
    if bytes[1] == 0 && end != 0 {
        return Err(TemporalStoreError::Corrupt);
    }
    let to = if bytes[1] == 1 { Some(end) } else { None };
    if to.is_some_and(|to| to <= from)
        || (bytes[18] == 0 && bytes.len() != 19)
        || (bytes[18] == 1 && bytes.len() == 19)
    {
        return Err(TemporalStoreError::Corrupt);
    }
    Ok((
        Interval { from, to },
        if bytes[18] == 1 {
            Some(&bytes[19..])
        } else {
            None
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Value;
    fn interval(from: i64, to: Option<i64>) -> Interval {
        Interval { from, to }
    }
    fn vertex(id: u64, from: i64, to: Option<i64>, value: i64) -> TemporalMutation {
        let mut vertex = Vertex::new(id);
        vertex.labels.push("Node".into());
        vertex
            .properties
            .insert("value".into(), Value::Integer(value));
        TemporalMutation::Vertex {
            valid: interval(from, to),
            vertex,
        }
    }
    fn number(view: &TemporalStoreView<'_>, id: u64) -> Option<i64> {
        view.get_vertex(id)
            .unwrap()
            .map(|v| match v.properties["value"] {
                Value::Integer(n) => n,
                _ => panic!("wrong type"),
            })
    }
    #[test]
    fn fixed_revision_keys_keep_vertex_edge_and_boundary_bytes() {
        let cases = [
            (Key::Vertex(0), 0, 0, 1u8, [0u8; 8], [255u8; 8], [0u8; 4]),
            (
                Key::Edge(u64::MAX),
                u64::MAX,
                u32::MAX,
                2u8,
                [255u8; 8],
                [0u8; 8],
                [255u8; 4],
            ),
        ];
        for (identity, version, ordinal, kind, id, v, o) in cases {
            let mut expected = b"graph/temporal/v2/revision/".to_vec();
            expected.push(kind);
            expected.extend(id);
            expected.extend(v);
            expected.extend(o);
            assert_eq!(
                revision_key_bytes(identity, version, ordinal).as_slice(),
                expected
            );
            assert_eq!(revision_key(identity, version, ordinal), expected);
        }
    }
    #[test]
    fn golden_keys_and_envelopes() {
        let key = revision_key(Key::Vertex(7), 2, 3);
        let mut expected = b"graph/temporal/v2/revision/".to_vec();
        expected.extend([
            1, 0, 0, 0, 0, 0, 0, 0, 7, 255, 255, 255, 255, 255, 255, 255, 253, 0, 0, 0, 3,
        ]);
        assert_eq!(key, expected);
        let bytes = encode_assertion(interval(-2, Some(4)), None).unwrap();
        assert_eq!(
            bytes,
            vec![1, 1, 255, 255, 255, 255, 255, 255, 255, 254, 0, 0, 0, 0, 0, 0, 0, 4, 0]
        );
        assert_eq!(
            decode_assertion(&bytes).unwrap(),
            (interval(-2, Some(4)), None)
        );
        let vertex = Vertex::new(1);
        let payload = codec::encode_vertex(&vertex).unwrap();
        let bytes = encode_assertion(interval(0, None), Some(&payload)).unwrap();
        assert_eq!(
            &bytes[..19],
            &[1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]
        );
        assert_eq!(
            decode_assertion(&bytes).unwrap().1,
            Some(payload.as_slice())
        );
        for invalid in [vec![], vec![1; 18], vec![2; 19], vec![1; 20]] {
            assert!(decode_assertion(&invalid).is_err());
        }
    }
    #[test]
    fn reopen_corrections_future_absence_and_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = TemporalStore::open(dir.path()).unwrap();
            assert_eq!(store.view(None, 0).unwrap().version(), 0);
            assert_eq!(
                store
                    .commit(&[
                        vertex(1, i64::MIN, None, 1),
                        vertex(2, 0, None, 2),
                        TemporalMutation::Edge {
                            valid: interval(0, None),
                            edge: Edge::new(1, 1, 2, "LINK")
                        }
                    ])
                    .unwrap(),
                1
            );
            let pinned = store.view(None, 7).unwrap();
            assert_eq!(
                store
                    .commit(&[vertex(1, 5, Some(10), 3), vertex(1, 20, None, 4)])
                    .unwrap(),
                2
            );
            assert_eq!(number(&pinned, 1), Some(1));
            assert_eq!(pinned.version(), 1);
            assert_eq!(number(&store.view(Some(2), 7).unwrap(), 1), Some(3));
            assert_eq!(number(&store.view(Some(2), 10).unwrap(), 1), Some(1));
            assert_eq!(number(&store.view(Some(2), 20).unwrap(), 1), Some(4));
            store
                .commit(&[TemporalMutation::Absent {
                    valid: interval(6, Some(9)),
                    key: Key::Vertex(2),
                }])
                .unwrap();
            assert!(store.view(None, 7).unwrap().get_edge(1).unwrap().is_none());
            assert!(pinned.get_edge(1).unwrap().is_some());
            assert!(store.view(None, 9).unwrap().get_edge(1).unwrap().is_some());
            assert_eq!(store.commit(&[]).unwrap(), 4);
        }
        let store = TemporalStore::open(dir.path()).unwrap();
        assert_eq!(store.view(None, 0).unwrap().version(), 4);
        for v in 1..=4 {
            assert_eq!(
                number(&store.view(Some(v), 7).unwrap(), 1),
                Some(if v == 1 { 1 } else { 3 })
            );
        }
        assert_eq!(number(&store.view(Some(2), i64::MIN).unwrap(), 1), Some(1));
        assert_eq!(number(&store.view(Some(2), i64::MAX).unwrap(), 1), Some(4));
        assert!(matches!(
            store.view(Some(5), 0),
            Err(TemporalStoreError::UnavailableVersion)
        ));
    }
    #[test]
    fn failed_write_does_not_advance_version_or_write_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let store = TemporalStore::open(dir.path()).unwrap();
        store.commit(&[vertex(1, 0, None, 1)]).unwrap();
        assert!(matches!(
            store.commit(&[vertex(2, 0, None, 2), vertex(1, 5, Some(5), 3)]),
            Err(TemporalStoreError::InvalidInterval)
        ));
        assert!(matches!(
            store.commit(&[vertex(1, 0, Some(5), 2), vertex(1, 4, None, 3)]),
            Err(TemporalStoreError::AmbiguousBatch)
        ));
        assert_eq!(store.view(None, 0).unwrap().version(), 1);
        assert!(store
            .view(None, 0)
            .unwrap()
            .get_vertex(2)
            .unwrap()
            .is_none());
        assert_eq!(
            store
                .commit(&[vertex(1, 0, Some(5), 2), vertex(1, 5, None, 3)])
                .unwrap(),
            2
        );
        assert_eq!(number(&store.view(None, 5).unwrap(), 1), Some(3));
        assert!(matches!(
            store.commit(&vec![vertex(1, 0, None, 4); MAX_BATCH + 1]),
            Err(TemporalStoreError::Limit)
        ));
    }
    #[test]
    fn existing_graph_or_unknown_format_is_not_initialized() {
        let dir = tempfile::tempdir().unwrap();
        {
            let graph = crate::GraphEngine::open(dir.path()).unwrap();
            graph.create_vertex(&Vertex::new(1)).unwrap();
        }
        assert!(matches!(
            TemporalStore::open(dir.path()),
            Err(TemporalStoreError::IncompatibleStore)
        ));
        {
            let graph = crate::GraphEngine::open(dir.path()).unwrap();
            assert!(graph.get_vertex(1).unwrap().is_some());
        }
        let other = tempfile::tempdir().unwrap();
        {
            let store = TemporalStore::open(other.path()).unwrap();
            store.db.put(FORMAT_KEY, [99]).unwrap();
        }
        assert!(matches!(
            TemporalStore::open(other.path()),
            Err(TemporalStoreError::IncompatibleStore)
        ));
    }
    #[test]
    fn dense_oracle_survives_reopen_and_empty_commits() {
        let dir = tempfile::tempdir().unwrap();
        let mut rows = Vec::new();
        let mut cells = [None; 16];
        {
            let store = TemporalStore::open(dir.path()).unwrap();
            for v in 1..=40i64 {
                let begin = (v * 7 % 15) as usize;
                let end = begin + 1 + (v * 11 % (16 - begin) as i64) as usize;
                let batch = if v % 7 == 0 {
                    vec![]
                } else if v % 5 == 0 {
                    cells[begin..end].fill(None);
                    vec![TemporalMutation::Absent {
                        valid: interval(begin as i64, Some(end as i64)),
                        key: Key::Vertex(1),
                    }]
                } else {
                    cells[begin..end].fill(Some(v));
                    vec![vertex(1, begin as i64, Some(end as i64), v)]
                };
                assert_eq!(store.commit(&batch).unwrap(), v as u64);
                rows.push(cells);
            }
        }
        let store = TemporalStore::open(dir.path()).unwrap();
        for (i, row) in rows.iter().enumerate() {
            for (t, expected) in row.iter().enumerate() {
                assert_eq!(
                    number(&store.view(Some(i as u64 + 1), t as i64).unwrap(), 1),
                    *expected,
                    "V={} T={t}",
                    i + 1
                );
            }
        }
    }
    #[test]
    fn concurrent_commits_and_edge_revisions_keep_local_prefixes() {
        let dir = tempfile::tempdir().unwrap();
        let store = TemporalStore::open(dir.path()).unwrap();
        let mut versions = std::thread::scope(|scope| {
            let handles = (0..4)
                .map(|worker| {
                    let store = &store;
                    scope.spawn(move || {
                        (0..8)
                            .map(|n| store.commit(&[vertex(worker, 0, None, n)]).unwrap())
                            .collect::<Vec<_>>()
                    })
                })
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .flat_map(|h| h.join().unwrap())
                .collect::<Vec<_>>()
        });
        versions.sort_unstable();
        assert_eq!(versions, (1..=32).collect::<Vec<_>>());
        let v1 = store
            .commit(&[TemporalMutation::Edge {
                valid: interval(0, None),
                edge: Edge::new(9, 0, 1, "LINK"),
            }])
            .unwrap();
        let old = store.view(Some(v1), 7).unwrap();
        let v2 = store
            .commit(&[TemporalMutation::Edge {
                valid: interval(5, Some(10)),
                edge: Edge::new(9, 0, 2, "LINK"),
            }])
            .unwrap();
        let v3 = store
            .commit(&[TemporalMutation::Absent {
                valid: interval(6, Some(8)),
                key: Key::Edge(9),
            }])
            .unwrap();
        assert_eq!(old.get_edge(9).unwrap().unwrap().to, 1);
        assert_eq!(
            store
                .view(Some(v2), 7)
                .unwrap()
                .get_edge(9)
                .unwrap()
                .unwrap()
                .to,
            2
        );
        assert!(store
            .view(Some(v3), 7)
            .unwrap()
            .get_edge(9)
            .unwrap()
            .is_none());
        assert_eq!(
            store
                .view(Some(v3), 8)
                .unwrap()
                .get_edge(9)
                .unwrap()
                .unwrap()
                .to,
            2
        );
        drop(old);
        drop(store);
        let store = TemporalStore::open(dir.path()).unwrap();
        assert_eq!(
            store
                .view(Some(v1), 7)
                .unwrap()
                .get_edge(9)
                .unwrap()
                .unwrap()
                .to,
            1
        );
        assert_eq!(
            store
                .view(Some(v2), 7)
                .unwrap()
                .get_edge(9)
                .unwrap()
                .unwrap()
                .to,
            2
        );
    }
    #[test]
    fn cached_head_is_scoped_to_the_pinned_physical_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let store = TemporalStore::open(dir.path()).unwrap();
        let first = store.db.snapshot();
        assert_eq!(store.head_at(&first).unwrap(), 0);
        store.commit(&[vertex(1, 0, None, 1)]).unwrap();
        assert_eq!(store.view(None, 2).unwrap().version(), 1);
        assert_eq!(store.head_at(&first).unwrap(), 0);
        assert!(matches!(
            store.view(Some(2), 2),
            Err(TemporalStoreError::UnavailableVersion)
        ));
        store.db.delete(HEAD_KEY).unwrap();
        assert!(matches!(
            store.view(None, 2),
            Err(TemporalStoreError::Corrupt)
        ));
        assert_eq!(store.head_at(&first).unwrap(), 0);
    }

    #[test]
    fn missing_metadata_and_wrong_payload_kind_are_errors() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = TemporalStore::open(dir.path()).unwrap();
            store.commit(&[vertex(1, 0, None, 1)]).unwrap();
            let payload = codec::encode_edge(&Edge::new(1, 1, 1, "LINK")).unwrap();
            store
                .db
                .put(
                    revision_key(Key::Vertex(1), 1, 0),
                    encode_assertion(interval(0, None), Some(&payload)).unwrap(),
                )
                .unwrap();
            assert!(matches!(
                store.view(None, 0).unwrap().get_vertex(1),
                Err(TemporalStoreError::Graph(crate::Error::CorruptData(_)))
            ));
            store.db.delete(HEAD_KEY).unwrap();
        }
        assert!(matches!(
            TemporalStore::open(dir.path()),
            Err(TemporalStoreError::Corrupt)
        ));
    }
    #[test]
    fn direct_edge_reseeks_endpoints_and_checks_self_loop_visibility() {
        let dir = tempfile::tempdir().unwrap();
        let store = TemporalStore::open(dir.path()).unwrap();
        let valid = interval(0, None);
        store
            .commit(&[
                vertex(1, 0, None, 1),
                vertex(2, 0, None, 2),
                TemporalMutation::Edge {
                    valid,
                    edge: Edge::new(1, 2, 1, "link"),
                },
                TemporalMutation::Edge {
                    valid,
                    edge: Edge::new(2, 1, 1, "loop"),
                },
            ])
            .unwrap();
        let pinned = store.view(None, 7).unwrap();
        store
            .commit(&[TemporalMutation::Absent {
                valid: interval(5, Some(10)),
                key: Key::Vertex(1),
            }])
            .unwrap();
        for id in [1, 2] {
            assert_eq!(pinned.get_edge(id).unwrap().unwrap().id, id);
            assert!(store.view(None, 7).unwrap().get_edge(id).unwrap().is_none());
            assert_eq!(
                store
                    .view(None, 10)
                    .unwrap()
                    .get_edge(id)
                    .unwrap()
                    .unwrap()
                    .id,
                id
            );
        }
        // Both a destination and a self-loop endpoint must propagate bad records.
        store
            .db
            .put(revision_key(Key::Vertex(1), 1, 0), b"damaged")
            .unwrap();
        for id in [1, 2] {
            assert!(matches!(
                store.view(None, 10).unwrap().get_edge(id),
                Err(TemporalStoreError::Corrupt)
            ));
        }
    }
    #[test]
    fn corruption_and_history_work_limits_fail_not_missing() {
        let dir = tempfile::tempdir().unwrap();
        let store = TemporalStore::open(dir.path()).unwrap();
        store.commit(&[vertex(1, 0, None, 1)]).unwrap();
        let wrong = codec::encode_vertex(&Vertex::new(2)).unwrap();
        store
            .db
            .put(
                revision_key(Key::Vertex(1), 1, 0),
                encode_assertion(interval(0, None), Some(&wrong)).unwrap(),
            )
            .unwrap();
        assert!(matches!(
            store.view(None, 0).unwrap().get_vertex(1),
            Err(TemporalStoreError::Corrupt)
        ));
        let mut batch = WriteBatch::default();
        for v in 1..=MAX_READ_REVISIONS + 1 {
            batch.put(
                revision_key(Key::Vertex(3), v as u64, 0),
                encode_assertion(interval(0, Some(1)), None).unwrap(),
            );
        }
        batch.put(HEAD_KEY, ((MAX_READ_REVISIONS + 1) as u64).to_be_bytes());
        store.db.write(batch).unwrap();
        assert!(store
            .view(Some(MAX_READ_REVISIONS as u64), 2)
            .unwrap()
            .get_vertex(3)
            .unwrap()
            .is_none());
        assert!(matches!(
            store.view(None, 2).unwrap().get_vertex(3),
            Err(TemporalStoreError::Limit)
        ));
    }
}

mod query;
pub use crate::gremlin::BoundedWalk;
pub use query::{
    NeighborRow, NeighborhoodCursor, NeighborhoodPage, NeighborhoodPageError, NeighborhoodPages,
    NeighborhoodQuery, TemporalPath, VertexPropertyRow,
};

/// Temporal records inside the existing D1/managed state-machine database.
pub mod managed;

#[cfg(test)]
mod control_tests {
    use super::*;
    use std::cell::Cell;
    fn mutation(id: u64) -> TemporalMutation {
        TemporalMutation::Vertex {
            valid: Interval { from: 0, to: None },
            vertex: Vertex::new(id),
        }
    }
    #[test]
    fn every_pre_write_cancel_preserves_reopened_data() {
        let d = tempfile::tempdir().unwrap();
        let store = TemporalStore::open(d.path()).unwrap();
        let changes = [
            mutation(1),
            mutation(2),
            TemporalMutation::Edge {
                valid: Interval { from: 0, to: None },
                edge: Edge::new(7, 1, 2, "link"),
            },
        ];
        let count = Cell::new(0);
        store
            .commit_checked(Some(0), &changes, &|| {
                count.set(count.get() + 1);
                Ok(())
            })
            .unwrap();
        drop(store);
        for stop in 1..=count.get() + 1 {
            let d = tempfile::tempdir().unwrap();
            let store = TemporalStore::open(d.path()).unwrap();
            let calls = Cell::new(0);
            let result = store.commit_checked(Some(0), &changes, &|| {
                calls.set(calls.get() + 1);
                if calls.get() == stop {
                    Err(TemporalStoreError::Graph(crate::Error::ExecutionCancelled))
                } else {
                    Ok(())
                }
            });
            let published = stop > count.get();
            if published {
                assert_eq!(result.unwrap(), 1);
            } else {
                assert!(matches!(
                    result,
                    Err(TemporalStoreError::Graph(crate::Error::ExecutionCancelled))
                ));
            }
            drop(store);
            let store = TemporalStore::open(d.path()).unwrap();
            let view = store.view(None, 0).unwrap();
            assert_eq!(view.version(), u64::from(published));
            let q = crate::GremlinQuery::parse("g.V(1).out('link')").unwrap();
            assert_eq!(
                view.execute_query(&q).unwrap().rows.len(),
                usize::from(published)
            );
            store.commit(&[mutation(2)]).unwrap();
        }
    }
    #[test]
    fn concurrent_conditional_writers_have_one_winner() {
        let d = tempfile::tempdir().unwrap();
        let store = TemporalStore::open(d.path()).unwrap();
        let barrier = std::sync::Barrier::new(2);
        let outcomes = std::thread::scope(|scope| {
            let run = |id| {
                barrier.wait();
                store.commit_checked(Some(0), &[mutation(id)], &|| Ok(()))
            };
            let a = scope.spawn(move || run(1));
            let b = scope.spawn(move || run(2));
            [a.join().unwrap(), b.join().unwrap()]
        });
        assert_eq!(outcomes.iter().filter(|r| matches!(r, Ok(1))).count(), 1);
        assert_eq!(
            outcomes
                .iter()
                .filter(|r| matches!(
                    r,
                    Err(TemporalStoreError::Graph(crate::Error::TransactionConflict))
                ))
                .count(),
            1
        );
        let winner = if outcomes[0].is_ok() { 1 } else { 2 };
        drop(store);
        let store = TemporalStore::open(d.path()).unwrap();
        let view = store.view(None, 0).unwrap();
        assert_eq!(view.version(), 1);
        assert_eq!(
            view.execute_query(&crate::GremlinQuery::parse("g.V(1,2)").unwrap())
                .unwrap()
                .rows,
            vec![crate::GremlinRow::Vertex(winner)]
        );
    }
}

#[cfg(test)]
mod writer_wait_control_tests {
    use super::*;
    #[test]
    fn cancellation_after_temporal_writer_wait_does_not_advance_head() {
        let dir = tempfile::tempdir().unwrap();
        let store = TemporalStore::open(dir.path()).unwrap();
        let held = store.write.lock().unwrap();
        let token = crate::CancellationToken::default();
        let control =
            crate::ExecutionControl::new(token.clone(), std::time::Duration::from_secs(30))
                .unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let store = &store;
            let control = &control;
            let join = scope.spawn(move || {
                let calls = std::cell::Cell::new(0);
                store.commit_checked(Some(0), &[], &|| {
                    calls.set(calls.get() + 1);
                    if calls.get() == 1 {
                        tx.send(()).unwrap();
                        Ok(())
                    } else {
                        control.check().map_err(TemporalStoreError::Graph)
                    }
                })
            });
            rx.recv().unwrap();
            token.cancel();
            drop(held);
            assert!(matches!(
                join.join().unwrap(),
                Err(TemporalStoreError::Graph(crate::Error::ExecutionCancelled))
            ));
        });
        assert_eq!(store.view(None, 0).unwrap().version(), 0);
        assert_eq!(store.commit(&[]).unwrap(), 1);
    }
}
