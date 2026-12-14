//! Explicit operator read on a retained certified cohort cut. No new node reads.
use super::GraphSnapshot;
use d2_raft::cohort_reads;
use std::collections::{BTreeMap, BTreeSet};
use velagraph::{
    experimental_graph::{
        audit::{adjacency_record, record_range, AdjacencyRecord},
        Direction, ExperimentalError, VertexRef,
    },
    ScanLimit, StorageNodeError,
};

#[derive(Debug, Clone, Copy)]
pub struct AuditLimits {
    /// Aggregate graph/v2 records across the cohort, at most 100,000.
    pub rows: usize,
    /// Aggregate encoded key and value bytes, at most 64 MiB.
    pub bytes: usize,
    /// At most 128 rows per page. The capture and audit have separate limits.
    pub page_rows: usize,
}
impl Default for AuditLimits {
    fn default() -> Self {
        Self {
            rows: 100_000,
            bytes: 64 << 20,
            page_rows: 128,
        }
    }
}
#[derive(Debug, PartialEq, Eq)]
pub struct AuditedShard {
    pub shard: u64,
    pub epoch: u64,
    pub sequence: u64,
}
#[derive(Debug, PartialEq, Eq)]
pub struct AdjacencyAudit {
    pub version: u64,
    pub shards: Vec<AuditedShard>,
    pub vertices: usize,
    pub live_edges: usize,
    pub tombstones: usize,
    pub outgoing: usize,
    pub incoming: usize,
    pub pages: usize,
    pub bytes: usize,
}
#[derive(Debug, thiserror::Error)]
pub enum AuditError {
    #[error("invalid adjacency audit limits")]
    InvalidLimits,
    #[error("adjacency audit exhausted its row or byte budget")]
    Budget,
    #[error("fixed snapshot: {0:?}")]
    Snapshot(#[from] cohort_reads::Error),
    #[error("incomplete or mismatched shard coverage: {0}")]
    Shard(u64),
    #[error("invalid graph/v2 record on shard {shard}: {cause}")]
    Record {
        shard: u64,
        #[source]
        cause: ExperimentalError,
    },
    #[error("scan failed: {0}")]
    Scan(StorageNodeError),
    #[error("missing live endpoint: {0:?}")]
    MissingEndpoint(VertexRef),
    #[error("missing expected adjacency index on partition {0}")]
    MissingIndex(u32),
    #[error("unmatched adjacency index on partition {0}")]
    UnexpectedIndex(u32),
}
impl GraphSnapshot {
    /// Verify all physical graph/v2 records on this complete cut, with no partial success.
    pub fn audit_adjacency(&self, limits: AuditLimits) -> Result<AdjacencyAudit, AuditError> {
        let ceiling = AuditLimits::default();
        if !(1..=ceiling.rows).contains(&limits.rows)
            || !(1..=ceiling.bytes).contains(&limits.bytes)
            || !(1..=ceiling.page_rows).contains(&limits.page_rows)
        {
            return Err(AuditError::InvalidLimits);
        }
        let version = self.session.version()?;
        let cohort = self.session.cohort()?;
        let mut report = AdjacencyAudit {
            version,
            shards: Vec::new(),
            vertices: 0,
            live_edges: 0,
            tombstones: 0,
            outgoing: 0,
            incoming: 0,
            pages: 0,
            bytes: 0,
        };
        let mut vertices = BTreeSet::new();
        let mut endpoints = BTreeSet::new();
        let mut expected = BTreeMap::new();
        let mut actual = BTreeMap::new();
        let mut rows = 0;
        for member in &cohort.members {
            let shard = member.shard;
            let certified = self.session.shard(shard)?;
            let view = self.views.get(&shard).ok_or(AuditError::Shard(shard))?;
            if view.shard != shard
                || view.epoch != member.epoch
                || view.sequence != certified.local_sequence
                || certified.version != version
            {
                return Err(AuditError::Shard(shard));
            }
            let owner = u32::try_from(shard).map_err(|_| AuditError::Shard(shard))?;
            report.shards.push(AuditedShard {
                shard,
                epoch: view.epoch,
                sequence: view.sequence,
            });
            let range = record_range();
            let mut cursor = None;
            loop {
                self.session.version()?;
                // At an exact boundary an empty remaining shard still qualifies.
                let scan = ScanLimit {
                    max_rows: limits.page_rows.min((limits.rows - rows).max(1)),
                    max_bytes: (limits.bytes - report.bytes).clamp(1, (1 << 20) + 256),
                };
                let page = view
                    .scan_page(range.clone(), scan, cursor.as_ref())
                    .map_err(|e| match e {
                        StorageNodeError::ResourceExhausted(_) => AuditError::Budget,
                        other => AuditError::Scan(other),
                    })?;
                report.pages += 1;
                for row in page.rows {
                    self.session.version()?;
                    rows += 1;
                    report.bytes += row.key.len() + row.value.len();
                    if rows > limits.rows || report.bytes > limits.bytes {
                        return Err(AuditError::Budget);
                    }
                    match adjacency_record(owner, &row.key, &row.value)
                        .map_err(|cause| AuditError::Record { shard, cause })?
                    {
                        AdjacencyRecord::Vertex(v) => {
                            vertices.insert(v);
                        }
                        AdjacencyRecord::Live {
                            from,
                            to,
                            outgoing,
                            incoming,
                        } => {
                            endpoints.extend([from, to]);
                            expected.insert(outgoing, from.partition);
                            expected.insert(incoming, to.partition);
                            report.live_edges += 1;
                        }
                        AdjacencyRecord::Tombstone { target_partition } => {
                            if !self.views.contains_key(&u64::from(target_partition)) {
                                return Err(AuditError::Shard(target_partition.into()));
                            }
                            report.tombstones += 1;
                        }
                        AdjacencyRecord::Index(direction) => {
                            actual.insert(row.key, owner);
                            match direction {
                                Direction::Out => report.outgoing += 1,
                                Direction::In => report.incoming += 1,
                            }
                        }
                    }
                }
                cursor = page.next_cursor;
                if cursor.is_none() {
                    break;
                }
                if rows == limits.rows || report.bytes == limits.bytes {
                    return Err(AuditError::Budget);
                }
            }
        }
        for endpoint in endpoints {
            self.session.version()?;
            if !vertices.contains(&endpoint) {
                return Err(AuditError::MissingEndpoint(endpoint));
            }
        }
        for (key, owner) in expected {
            self.session.version()?;
            if actual.remove(&key) != Some(owner) {
                return Err(AuditError::MissingIndex(owner));
            }
        }
        if let Some((_, owner)) = actual.first_key_value() {
            return Err(AuditError::UnexpectedIndex(*owner));
        }
        report.vertices = vertices.len();
        self.session.version()?;
        Ok(report)
    }
}
