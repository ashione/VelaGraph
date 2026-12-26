//! Build an immutable source cut, then resume the same partitioned log for catch-up and live reads.
mod snapshot;
pub use snapshot::{checkpoint_partition_snapshot, FrozenPartitionSnapshot, SnapshotSeal};

use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const FORMAT_VERSION: u8 = 2;
const BOUND_FORMAT_VERSION: u8 = 3;
const CATALOG: &[u8] = b"graph/ordered-projection/replay-catalog-v1";
const MAX_PARTITIONS: usize = 16_384;

/// SHA-256 of the caller's canonical, versioned mapping for a complete projection set.
/// Compute independently from trusted configuration at build and restore. This
/// describes how to derive rows, not the source incarnation, cut or database ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionDefinitionDigest([u8; 32]);

impl ProjectionDefinitionDigest {
    /// Hash 1 byte through 1 MiB. The adapter owns canonicalization, including
    /// which fields are ordered, null semantics and the mapping version.
    pub fn from_canonical(bytes: &[u8]) -> Result<Self> {
        use sha2::{Digest, Sha256};
        if bytes.is_empty() || bytes.len() > (1 << 20) {
            return Err(invalid("invalid projection definition size"));
        }
        Ok(Self(Sha256::digest(bytes).into()))
    }

    /// The persisted digest, without the database format tag.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    fn marker(self) -> [u8; 33] {
        let mut marker = [BOUND_FORMAT_VERSION; 33];
        marker[1..].copy_from_slice(&self.0);
        marker
    }
}

/// A source incarnation and partition bound to one projection. Change the source ID after a log reset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Partition {
    pub source: [u8; 16],
    pub pair: u64,
    pub view: View,
}

impl Partition {
    fn key(self) -> [u8; 10] {
        let mut k = head_key(self.pair, self.view);
        k[0] = b'C';
        k
    }
}

/// Inclusive source offset. The source adapter must supply the cut of the actual baseline read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Position {
    pub partition: Partition,
    pub offset: u64,
}

/// Opaque identity of the physical projection build, shared by its native checkpoint copies.
/// Independent builds have different identities even when their source positions match.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionLineage(Vec<u8>);

impl ProjectionLineage {
    /// Opaque build identity for equality checks across a transport boundary.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    fn from_db(db: &DB) -> Result<Self> {
        let identity = db.get_db_identity()?;
        if identity.is_empty() {
            return Err(corrupt());
        }
        Ok(Self(identity))
    }
}

/// Source position and queryable partition version observed on one serving snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct QueryablePosition {
    pub applied: Position,
    pub version: u64,
}

/// Applied positions and their individual queryable versions on one snapshot of one build.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct QueryableBatch {
    pub lineage: ProjectionLineage,
    pub positions: Vec<QueryablePosition>,
}

/// One immutable log event. Explicit predecessor offsets permit sparse source sequences.
#[derive(Clone, Debug)]
pub struct Event {
    pub position: Position,
    pub previous: u64,
    pub changes: Vec<RowChange>,
}

/// Reads from one retained, immutable partitioned log. Report retention loss as an error.
/// A watermark sample lists all configured partitions; next_after returns their next event or None.
pub trait ReplaySource {
    fn watermarks(&mut self) -> Result<Vec<Position>>;
    fn next_after(&mut self, position: Position) -> Result<Option<Event>>;
}

type Catalog = BTreeMap<[u8; 10], Position>;

fn invalid(message: &str) -> Error {
    Error::InvalidTraversal(message.into())
}
fn catalog(cuts: &[Position]) -> Result<Catalog> {
    if cuts.is_empty() || cuts.len() > MAX_PARTITIONS {
        return Err(invalid("invalid replay partition count"));
    }
    let mut map = BTreeMap::new();
    for cut in cuts {
        if map.insert(cut.partition.key(), *cut).is_some() {
            return Err(invalid("duplicate replay partition"));
        }
    }
    Ok(map)
}
fn bound(map: &Catalog, partition: Partition) -> Result<Position> {
    map.get(&partition.key())
        .copied()
        .filter(|cut| cut.partition == partition)
        .ok_or_else(|| invalid("unknown replay partition or source incarnation"))
}

/// Inspect an immutable builder checkpoint without opening a writable replica.
pub fn verify_baseline(path: &Path, expected: &[Position]) -> Result<()> {
    open_verified_baseline(path, expected, &[FORMAT_VERSION]).map(drop)
}

/// Verify the native definition and exact frozen roster before publishing a bound set.
pub fn verify_baseline_with_definition(
    path: &Path,
    expected: &[Position],
    definition: ProjectionDefinitionDigest,
) -> Result<()> {
    open_verified_baseline(path, expected, &definition.marker()).map(drop)
}

fn open_verified_baseline(
    path: &Path,
    expected: &[Position],
    marker: &[u8],
) -> Result<(DB, Catalog)> {
    let expected = catalog(expected)?;
    // The RocksDB binding creates missing directories even for a read-only open.
    if !path.join("CURRENT").is_file() {
        return Err(corrupt());
    }
    let db = DB::open_for_read_only(&Options::default(), path, false)?;
    if db.get(FORMAT)?.as_deref() != Some(marker) {
        return Err(corrupt());
    }
    let cuts = read_catalog(&db)?;
    if cuts != expected {
        return Err(invalid(
            "checkpoint partition roster or baseline position differs",
        ));
    }
    for key in cuts.keys() {
        if db.get(key)?.is_some() {
            return Err(invalid("checkpoint already contains replayed events"));
        }
    }
    Ok((db, cuts))
}

/// Read a single immutable baseline after validating its native format and cut.
/// The caller verifies its receipt and keeps the directory alive for the handle.
pub struct BaselineReader {
    db: DB,
    cut: Position,
}
impl BaselineReader {
    pub fn open(path: &Path, cut: Position) -> Result<Self> {
        let (db, _) = open_verified_baseline(path, &[cut], &[FORMAT_VERSION])?;
        Ok(Self { db, cut })
    }

    /// Open a single sealed partition only if its mapping and source cut match.
    pub fn open_with_definition(
        path: &Path,
        cut: Position,
        definition: ProjectionDefinitionDigest,
    ) -> Result<Self> {
        let (db, _) = open_verified_baseline(path, &[cut], &definition.marker())?;
        Ok(Self { db, cut })
    }
    pub fn build_position(&self) -> Result<(ProjectionLineage, QueryablePosition)> {
        let p = self.cut.partition;
        Ok((
            ProjectionLineage::from_db(&self.db)?,
            QueryablePosition {
                applied: self.cut,
                version: head(&self.db.snapshot(), p.pair, p.view)?,
            },
        ))
    }
    pub fn point(&self, time: i64, id: u64, control: &ExecutionControl) -> Result<PointRead> {
        control.check()?;
        let p = self.cut.partition;
        let snap = self.db.snapshot();
        point_at_version(
            &snap,
            p.pair,
            p.view,
            head(&snap, p.pair, p.view)?,
            time,
            id,
            control,
        )
    }
}

fn read_catalog(db: &DB) -> Result<Catalog> {
    let raw = db.get(CATALOG)?.ok_or_else(corrupt)?;
    if raw.len() > MAX_PARTITIONS * 256 {
        return Err(corrupt());
    }
    catalog(&serde_json::from_slice::<Vec<Position>>(&raw)?)
}

/// Isolated builder. Only explicitly completed input partitions may be checkpointed.
pub struct ReplayBuilder {
    store: ProjectionStore,
    cuts: Catalog,
    completed: HashSet<[u8; 10]>,
}

impl ReplayBuilder {
    /// Create a new working directory, binding the full input roster before ingesting rows.
    pub fn create(path: &Path, cuts: &[Position], reuse_peer: bool) -> Result<Self> {
        Self::create_inner(path, cuts, reuse_peer, &[FORMAT_VERSION])
    }

    /// Pin a mapping before ingest. Use the same definition for all databases
    /// in one set. A legacy builder or reader cannot open this format.
    pub fn create_with_definition(
        path: &Path,
        cuts: &[Position],
        reuse_peer: bool,
        definition: ProjectionDefinitionDigest,
    ) -> Result<Self> {
        Self::create_inner(path, cuts, reuse_peer, &definition.marker())
    }

    fn create_inner(
        path: &Path,
        cuts: &[Position],
        reuse_peer: bool,
        marker: &[u8],
    ) -> Result<Self> {
        let cuts = catalog(cuts)?;
        std::fs::create_dir(path).map_err(|e| crate::StorageNodeError::Storage(e.to_string()))?;
        Ok(Self {
            store: ProjectionStore::open_format(path, reuse_peer, marker, true)?,
            cuts,
            completed: HashSet::new(),
        })
    }

    /// Pin the physical build for the host's publication record before distributing copies.
    pub fn lineage(&self) -> Result<ProjectionLineage> {
        ProjectionLineage::from_db(&self.store.db)
    }

    /// Publish one bounded full-build batch from the frozen input.
    pub fn append(
        &mut self,
        part: Partition,
        changes: &[RowChange],
        control: &ExecutionControl,
    ) -> Result<()> {
        bound(&self.cuts, part)?;
        if self.completed.contains(&part.key()) {
            return Err(invalid("partition already complete"));
        }
        let current = head(&self.store.db.snapshot(), part.pair, part.view)?;
        self.store
            .publish(part.pair, part.view, current, changes, control)?;
        Ok(())
    }

    /// Mark this partition's frozen input exhausted and validated, including legitimately empty graphs.
    pub fn finish_partition(&mut self, part: Partition) -> Result<()> {
        bound(&self.cuts, part)?;
        self.completed.insert(part.key());
        Ok(())
    }

    /// Seal the baseline and create one native, caller-owned immutable RocksDB directory for upload.
    pub fn checkpoint(&self, destination: &Path) -> Result<()> {
        if self.completed.len() != self.cuts.len() {
            return Err(invalid("incomplete replay baseline"));
        }
        let cuts: Vec<_> = self.cuts.values().collect();
        let mut sync = WriteOptions::default();
        sync.set_sync(true);
        self.store
            .db
            .put_opt(CATALOG, serde_json::to_vec(&cuts)?, &sync)?;
        rocksdb::checkpoint::Checkpoint::new(&self.store.db)?.create_checkpoint(destination)?;
        Ok(())
    }
}

/// Restored writable replica. Opening or replaying does not grant a read handle.
pub struct ReplayReplica {
    store: ProjectionStore,
    lineage: ProjectionLineage,
    cuts: Catalog,
    // Indexed in the immutable catalog's key order, bounded by MAX_PARTITIONS.
    observed: Mutex<Arc<[u64]>>,
    next_partition: AtomicUsize,
}

impl ReplayReplica {
    /// Open an existing, completely restored database (or reopen the private writable copy).
    pub fn open(path: &Path, reuse_peer: bool) -> Result<Self> {
        Self::open_inner(path, reuse_peer, &[FORMAT_VERSION])
    }

    /// Check the mapping before writable recovery and again on the open handle.
    /// Admission still requires the usual source watermark checks.
    pub fn open_with_definition(
        path: &Path,
        reuse_peer: bool,
        definition: ProjectionDefinitionDigest,
    ) -> Result<Self> {
        Self::open_inner(path, reuse_peer, &definition.marker())
    }

    fn open_inner(path: &Path, reuse_peer: bool, marker: &[u8]) -> Result<Self> {
        let store = ProjectionStore::open_format(path, reuse_peer, marker, false)?;
        let cuts = read_catalog(&store.db)?;
        Self::from_store(store, cuts)
    }

    fn from_store(store: ProjectionStore, cuts: Catalog) -> Result<Self> {
        let observed = Mutex::new(cuts.values().map(|cut| cut.offset).collect());
        let lineage = ProjectionLineage::from_db(&store.db)?;
        Ok(Self {
            store,
            cuts,
            lineage,
            observed,
            next_partition: AtomicUsize::new(0),
        })
    }

    /// Check a pinned physical build before resuming its cursor or applying a delivery.
    pub fn require_lineage(&self, expected: &ProjectionLineage) -> Result<()> {
        if expected != &self.lineage {
            return Err(invalid("projection checkpoint lineage differs"));
        }
        Ok(())
    }

    /// Read the last durable, inclusive acknowledgement for this source partition.
    pub fn position(&self, part: Partition) -> Result<Position> {
        let cut = bound(&self.cuts, part)?;
        let snap = self.store.db.snapshot();
        self.position_in(&snap, cut)
    }
    fn position_in(&self, snap: &Snapshot<'_>, cut: Position) -> Result<Position> {
        let offset = match snap.get(cut.partition.key())? {
            None => cut.offset,
            Some(v) => u64::from_be_bytes(v.as_slice().try_into().map_err(|_| corrupt())?),
        };
        if offset < cut.offset {
            return Err(corrupt());
        }
        Ok(Position { offset, ..cut })
    }

    /// Commit rows and cursor in one synchronous batch. Duplicate deliveries from the same
    /// immutable log are no-ops. A failed CAS can be retried from the durable position.
    pub fn apply(&self, event: &Event, control: &ExecutionControl) -> Result<()> {
        control.check()?;
        let p = event.position;
        let cut = bound(&self.cuts, p.partition)?;
        let snap = self.store.db.snapshot();
        let current = self.position_in(&snap, cut)?;
        if event.previous >= p.offset {
            return Err(invalid("non-advancing replay event"));
        }
        if p.offset <= current.offset {
            return Ok(());
        }
        if event.previous != current.offset {
            return Err(Error::TransactionConflict);
        }
        let part = p.partition;
        let version = head(&snap, part.pair, part.view)?;
        self.store.publish_with_cursor(
            part.pair,
            part.view,
            version,
            &event.changes,
            Some((part.key(), p.offset)),
            control,
        )?;
        Ok(())
    }

    /// Pull at most one event on the same stream used during startup and normal serving.
    pub fn poll(
        &self,
        part: Partition,
        source: &mut impl ReplaySource,
        control: &ExecutionControl,
    ) -> Result<bool> {
        control.check()?;
        let current = self.position(part)?;
        self.poll_after(current, source, control)
    }

    fn poll_after(
        &self,
        current: Position,
        source: &mut impl ReplaySource,
        control: &ExecutionControl,
    ) -> Result<bool> {
        control.check()?;
        let next = source.next_after(current)?;
        control.check()?;
        let Some(event) = next else {
            return Ok(false);
        };
        if event.position.partition != current.partition || event.previous != current.offset {
            return Err(invalid("source returned a discontinuous replay event"));
        }
        self.apply(&event, control)?;
        Ok(true)
    }

    /// Run one fair, bounded startup round. Repeat until this returns a read handle.
    /// Continue polling the same durable cursors once the host admits traffic.
    pub fn catch_up(
        &self,
        source: &mut impl ReplaySource,
        per_partition: std::num::NonZeroUsize,
        control: &ExecutionControl,
    ) -> Result<Option<ServingProjection<'_>>> {
        control.check()?;
        if let Some(ready) = self.admit(source, control)? {
            return Ok(Some(ready));
        }
        let targets = self.observed.lock().map_err(|_| corrupt())?.clone();
        let count = targets.len();
        let start = self.next_partition.load(Ordering::Relaxed);
        let partitions = self.cuts.values().zip(targets.iter()).enumerate();
        for (index, (cut, &target)) in partitions.cycle().skip(start).take(count) {
            control.check()?;
            // Advance before source I/O so interruption yields to the next partition.
            // An overlapping call may have already advanced this scheduling hint.
            let _ = self.next_partition.compare_exchange(
                index,
                (index + 1) % count,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
            for _ in 0..per_partition.get() {
                control.check()?;
                let current = self.position(cut.partition)?;
                if current.offset >= target || !self.poll_after(current, source, control)? {
                    break;
                }
            }
        }
        control.check()?;
        self.admit(source, control)
    }

    /// Keep the admitted replica alive when handing reads to a service worker.
    /// Hosts must withdraw the handle on demotion, as for borrowed read admission.
    pub fn admit_owned(
        self: &Arc<Self>,
        source: &mut impl ReplaySource,
        control: &ExecutionControl,
    ) -> Result<Option<OwnedServingProjection>> {
        Ok(self
            .admit(source, control)?
            .map(|_| OwnedServingProjection {
                replica: Arc::clone(self),
            }))
    }

    /// Gate reads on a fresh sample of every partition. Errors, missing partitions and a
    /// different source incarnation fail closed. A later sample cannot retract a watermark
    /// already observed on this open replica, including when the replica is still behind it.
    pub fn admit(
        &self,
        source: &mut impl ReplaySource,
        control: &ExecutionControl,
    ) -> Result<Option<ServingProjection<'_>>> {
        control.check()?;
        let before_sample = self.store.db.snapshot();
        let observed_before = self.observed.lock().map_err(|_| corrupt())?.clone();
        let watermarks = source.watermarks()?;
        control.check()?;
        let targets = catalog(&watermarks)?;
        if targets.len() != self.cuts.len() {
            return Err(invalid("incomplete replay watermark roster"));
        }
        let snap = self.store.db.snapshot();
        let mut ready = true;
        for (target, &prior) in targets.values().zip(observed_before.iter()) {
            control.check()?;
            let cut = bound(&self.cuts, target.partition)?;
            if target.offset < self.position_in(&before_sample, cut)?.offset {
                return Err(invalid("source watermark precedes durable cursor"));
            }
            if target.offset < prior {
                return Err(invalid("source watermark regressed"));
            }
            ready &= self.position_in(&snap, cut)?.offset >= target.offset;
        }
        drop(observed_before);
        control.check()?;
        // Merge only a completely validated sample. A higher target reported by an
        // overlapping call may have been sampled later; withhold admission without
        // treating a legitimate out-of-order completion as a source regression.
        let mut observed = self.observed.lock().map_err(|_| corrupt())?;
        for (i, target) in targets.values().enumerate() {
            if target.offset > observed[i] {
                Arc::make_mut(&mut observed)[i] = target.offset;
            } else if target.offset < observed[i] {
                ready = false;
            }
        }
        Ok(ready.then_some(ServingProjection { replica: self }))
    }
}

/// One point lookup and its publication evidence on a single admitted replica.
#[derive(Debug, PartialEq, Eq)]
pub struct PointObservation {
    pub lineage: ProjectionLineage,
    pub position: QueryablePosition,
    /// None while the requested offset is pending. A covered missing row has PointRead::ids == None.
    pub row: Option<PointRead>,
}

/// An owned read admission for one open replica at the sampled barrier.
pub struct OwnedServingProjection {
    replica: Arc<ReplayReplica>,
}

impl OwnedServingProjection {
    /// Serve a sealed, single-partition checkpoint supplied by a trusted host.
    /// This handle only reads the verified native baseline. It never polls a source.
    pub fn open_checkpoint(
        path: &Path,
        lineage: &ProjectionLineage,
        expected: QueryablePosition,
    ) -> Result<Self> {
        Self::open_sealed(path, lineage, expected, &[FORMAT_VERSION])
    }

    /// Open a sealed baseline with independently pinned mapping, build and position.
    pub fn open_checkpoint_with_definition(
        path: &Path,
        lineage: &ProjectionLineage,
        expected: QueryablePosition,
        definition: ProjectionDefinitionDigest,
    ) -> Result<Self> {
        Self::open_sealed(path, lineage, expected, &definition.marker())
    }

    fn open_sealed(
        path: &Path,
        lineage: &ProjectionLineage,
        expected: QueryablePosition,
        marker: &[u8],
    ) -> Result<Self> {
        let (db, cuts) = open_verified_baseline(path, &[expected.applied], marker)?;
        let version = head(
            &db.snapshot(),
            expected.applied.partition.pair,
            expected.applied.partition.view,
        )?;
        if version != expected.version {
            return Err(invalid("checkpoint native partition version differs"));
        }
        let store = ProjectionStore {
            db,
            reuse_peer: false,
            writes: Default::default(),
        };
        let replica = ReplayReplica::from_store(store, cuts)?;
        replica.require_lineage(lineage)?;
        Ok(Self {
            replica: Arc::new(replica),
        })
    }

    pub fn serving(&self) -> ServingProjection<'_> {
        ServingProjection {
            replica: &self.replica,
        }
    }
}

/// Read admission at the sampled barrier. Continue polling after admission; hosts should
/// recheck admission for a fresh serving decision and drop prior handles when demoting.
pub struct ServingProjection<'a> {
    replica: &'a ReplayReplica,
}
/// Bounds for a single partition observation, including repeated rows and their output.
pub const MAX_OBSERVED_ROWS: usize = 32;
pub const MAX_OBSERVED_IDS: usize = 16_384;

#[derive(Debug, thiserror::Error)]
pub enum BatchObservationError {
    #[error("projection batch exceeds the row or visible ID budget")]
    Capacity,
    #[error(transparent)]
    Read(#[from] Error),
}

/// Position and ordered results sampled from one physical partition.
#[derive(Debug, PartialEq, Eq)]
pub struct BatchPointObservation {
    pub position: QueryablePosition,
    /// None means the floor is pending. Each ready row retains its own absence marker.
    pub rows: Option<Vec<PointRead>>,
}

impl ServingProjection<'_> {
    /// Pin this identity when selecting a dataset, before submitting or retrying reads.
    pub fn lineage(&self) -> &ProjectionLineage {
        &self.replica.lineage
    }

    /// Check the caller's pinned build before testing its inclusive source position.
    pub fn point_at_least_in_lineage(
        &self,
        expected: &ProjectionLineage,
        minimum: Position,
        time: i64,
        id: u64,
        control: &ExecutionControl,
    ) -> Result<Option<PointRead>> {
        self.replica.require_lineage(expected)?;
        self.point_at_least(minimum, time, id, control)
    }

    /// Check all supplied inclusive floors on the same admitted physical build.
    /// Return None until every floor is covered. Successful positions follow caller order.
    pub fn queryable_batch_at_least(
        &self,
        expected: &ProjectionLineage,
        minimums: &[Position],
        control: &ExecutionControl,
    ) -> Result<Option<QueryableBatch>> {
        self.replica.require_lineage(expected)?;
        control.check()?;
        if minimums.is_empty() || minimums.len() > self.replica.cuts.len() {
            return Err(invalid("invalid batch partition count"));
        }
        let snapshot = self.replica.store.db.snapshot();
        let mut seen = HashSet::with_capacity(minimums.len());
        let mut positions = Vec::with_capacity(minimums.len());
        let mut covered = true;
        for minimum in minimums {
            control.check()?;
            if !seen.insert(minimum.partition.key()) {
                return Err(invalid("duplicate batch partition"));
            }
            let status = self.position_in(&snapshot, minimum.partition)?;
            covered &= status.applied.offset >= minimum.offset;
            positions.push(status);
        }
        control.check()?;
        Ok(covered.then(|| QueryableBatch {
            lineage: expected.clone(),
            positions,
        }))
    }

    /// Sample both the applied source position and the queryable head of this partition.
    pub fn queryable_position(
        &self,
        part: Partition,
        control: &ExecutionControl,
    ) -> Result<QueryablePosition> {
        self.position_snapshot(part, control)
            .map(|(_, status)| status)
    }

    fn position_snapshot(
        &self,
        part: Partition,
        control: &ExecutionControl,
    ) -> Result<(Snapshot<'_>, QueryablePosition)> {
        control.check()?;
        let snapshot = self.replica.store.db.snapshot();
        let status = self.position_in(&snapshot, part)?;
        control.check()?;
        Ok((snapshot, status))
    }

    fn position_in(&self, snapshot: &Snapshot<'_>, part: Partition) -> Result<QueryablePosition> {
        let cut = bound(&self.replica.cuts, part)?;
        let applied = self.replica.position_in(snapshot, cut)?;
        let version = head(snapshot, part.pair, part.view)?;
        Ok(QueryablePosition { applied, version })
    }

    /// Return None if this admitted partition has not yet applied the source position.
    /// A successful read uses the exact partition version sampled with the cursor.
    pub fn point_at_least(
        &self,
        minimum: Position,
        time: i64,
        id: u64,
        control: &ExecutionControl,
    ) -> Result<Option<PointRead>> {
        self.point_with_position(minimum, time, id, control)
            .map(|(_, row)| row)
    }

    /// Read the actual cursor and partition head even when the requested floor is pending.
    /// A covered floor includes the point at that very snapshot; a foreign build is an error.
    pub fn observe_point_at_least_in_lineage(
        &self,
        expected: &ProjectionLineage,
        minimum: Position,
        time: i64,
        id: u64,
        control: &ExecutionControl,
    ) -> Result<PointObservation> {
        self.replica.require_lineage(expected)?;
        let (position, row) = self.point_with_position(minimum, time, id, control)?;
        Ok(PointObservation {
            lineage: self.lineage().clone(),
            position,
            row,
        })
    }

    /// Read every requested row and its cursor from one admitted physical partition snapshot.
    pub fn observe_batch_at_least_in_lineage(
        &self,
        expected: &ProjectionLineage,
        minimum: Position,
        time: i64,
        ids: &[u64],
        control: &ExecutionControl,
    ) -> std::result::Result<BatchPointObservation, BatchObservationError> {
        self.replica.require_lineage(expected)?;
        if ids.is_empty() || ids.len() > MAX_OBSERVED_ROWS {
            return Err(BatchObservationError::Capacity);
        }
        let part = minimum.partition;
        let (snapshot, position) = self.position_snapshot(part, control)?;
        if position.applied.offset < minimum.offset {
            return Ok(BatchPointObservation {
                position,
                rows: None,
            });
        }
        let mut rows = Vec::with_capacity(ids.len());
        let mut remaining = MAX_OBSERVED_IDS;
        for &id in ids {
            let row = point_at_version(
                &snapshot,
                part.pair,
                part.view,
                position.version,
                time,
                id,
                control,
            )?;
            remaining = remaining
                .checked_sub(row.ids.as_ref().map_or(0, Vec::len))
                .ok_or(BatchObservationError::Capacity)?;
            rows.push(row);
        }
        Ok(BatchPointObservation {
            position,
            rows: Some(rows),
        })
    }

    fn point_with_position(
        &self,
        minimum: Position,
        time: i64,
        id: u64,
        control: &ExecutionControl,
    ) -> Result<(QueryablePosition, Option<PointRead>)> {
        let part = minimum.partition;
        let (snapshot, status) = self.position_snapshot(part, control)?;
        if status.applied.offset < minimum.offset {
            return Ok((status, None));
        }
        let row = point_at_version(
            &snapshot,
            part.pair,
            part.view,
            status.version,
            time,
            id,
            control,
        )?;
        Ok((status, Some(row)))
    }

    /// Read the latest atomically published state for an admitted partition.
    pub fn point(
        &self,
        part: Partition,
        time: i64,
        id: u64,
        control: &ExecutionControl,
    ) -> Result<PointRead> {
        bound(&self.replica.cuts, part)?;
        self.replica
            .store
            .point(part.pair, part.view, None, time, id, control)
    }
    /// Read current membership in caller order.
    pub fn contains_rows(
        &self,
        part: Partition,
        ids: &[u64],
        control: &ExecutionControl,
    ) -> Result<RowMembership> {
        bound(&self.replica.cuts, part)?;
        self.replica
            .store
            .contains_rows(part.pair, part.view, None, ids, control)
    }
    /// Start or continue an ordered, version-pinned scan.
    pub fn scan_row_ids(
        &self,
        part: Partition,
        cursor: Option<RowCursor>,
        limit: usize,
        control: &ExecutionControl,
    ) -> Result<RowPage> {
        bound(&self.replica.cuts, part)?;
        self.replica
            .store
            .scan_row_ids(part.pair, part.view, None, cursor, limit, control)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn definition_marker_is_versioned_and_bounded() {
        assert!(ProjectionDefinitionDigest::from_canonical(&[]).is_err());
        assert!(ProjectionDefinitionDigest::from_canonical(&vec![1; (1 << 20) + 1]).is_err());
        let digest = ProjectionDefinitionDigest::from_canonical(b"mapping-v1").unwrap();
        assert_eq!(
            digest.marker(),
            [
                3, 29, 113, 145, 182, 2, 232, 19, 30, 66, 54, 71, 51, 25, 77, 3, 13, 86, 180, 45,
                113, 98, 247, 36, 79, 44, 77, 136, 70, 51, 232, 6, 101
            ]
        );
        assert_eq!(&digest.marker()[1..], digest.as_bytes());
    }

    #[test]
    fn replay_format_cursor_and_catalog_vectors() {
        let partition = Partition {
            source: [0; 16],
            pair: 0x0102030405060708,
            view: View::Second,
        };
        assert_eq!(partition.key(), [b'C', 1, 2, 3, 4, 5, 6, 7, 8, 1]);
        assert_eq!(FORMAT_VERSION, 2);
        let position = Position {
            partition,
            offset: 259,
        };
        assert_eq!(position.offset.to_be_bytes(), [0, 0, 0, 0, 0, 0, 1, 3]);
        assert_eq!(
            serde_json::to_string(&[position]).unwrap(),
            r#"[{"partition":{"source":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"pair":72623859790382856,"view":"second"},"offset":259}]"#
        );
    }
}
