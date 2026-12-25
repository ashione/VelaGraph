//! Durable pairs of independently published, ordered adjacency projections.
//! See `docs/ORDERED_PROJECTIONS.md` for the local format and retention contract.
mod codec;
pub mod replay;
mod row_reads;
pub use row_reads::{RowCursor, RowMembership, RowPage, MAX_ROW_READS};

use crate::{Error, ExecutionControl, Result};
use rocksdb::{Options, Snapshot, WriteBatch, WriteOptions, DB};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, path::Path, sync::Mutex};

const FORMAT: &[u8] = b"graph/ordered-projection/format";
const MAX_CHANGES: usize = 256;
const MAX_BATCH_ENTRIES: usize = 16_384;
pub const MAX_ROW_ENTRIES: usize = 4096;

/// The two independent version sequences within a pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum View {
    First,
    Second,
}
impl View {
    fn index(self) -> u8 {
        match self {
            Self::First => 0,
            Self::Second => 1,
        }
    }
    fn peer(self) -> Self {
        match self {
            Self::First => Self::Second,
            Self::Second => Self::First,
        }
    }
}

/// One occurrence in the supplied order, visible on the half-open time interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub id: u64,
    pub from: i64,
    pub to: i64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum RowChange {
    Set { id: u64, entries: Vec<Entry> },
    Remove { id: u64 },
}

/// A missing row has `ids == None`. A present row can have zero visible entries.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct PointRead {
    pub version: u64,
    pub ids: Option<Vec<u64>>,
}

/// Owns one dedicated RocksDB directory. Writes in opposite views can overlap.
pub struct ProjectionStore {
    db: DB,
    reuse_peer: bool,
    writes: [Mutex<()>; 2],
}

fn head_key(pair: u64, view: View) -> [u8; 10] {
    let mut k = [0; 10];
    k[0] = b'H';
    k[1..9].copy_from_slice(&pair.to_be_bytes());
    k[9] = view.index();
    k
}
fn row_key(pair: u64, view: View, id: u64, version: u64) -> [u8; 26] {
    let mut k = [0; 26];
    k[..10].copy_from_slice(&head_key(pair, view));
    k[0] = b'R';
    k[10..18].copy_from_slice(&id.to_be_bytes());
    k[18..].copy_from_slice(&(!version).to_be_bytes());
    k
}

fn corrupt() -> Error {
    Error::CorruptData("invalid ordered projection record".into())
}

fn head(snapshot: &Snapshot<'_>, pair: u64, view: View) -> Result<u64> {
    snapshot.get(head_key(pair, view))?.map_or(Ok(0), |bytes| {
        Ok(u64::from_be_bytes(
            bytes.as_slice().try_into().map_err(|_| corrupt())?,
        ))
    })
}

fn latest_row(
    snapshot: &Snapshot<'_>,
    pair: u64,
    view: View,
    id: u64,
    version: u64,
) -> Result<Option<(u64, Vec<u8>)>> {
    let wanted = row_key(pair, view, id, version);
    let mut cursor = snapshot.raw_iterator();
    cursor.seek(wanted);
    if let Some((key, payload)) = cursor.item() {
        if key.starts_with(&wanted[..18]) {
            let generation = !u64::from_be_bytes(key[18..].try_into().map_err(|_| corrupt())?);
            if generation == 0 || generation > version || payload.len() > codec::MAX_PAYLOAD {
                return Err(corrupt());
            }
            return Ok(Some((generation, payload.to_vec())));
        }
    }
    cursor.status()?;
    Ok(None)
}

impl ProjectionStore {
    /// Enable peer reuse for new rows when the saved bytes justify an extra point read.
    pub fn open(path: impl AsRef<Path>, reuse_peer: bool) -> Result<Self> {
        Self::open_format(path.as_ref(), reuse_peer, &[1], true)
    }

    fn open_format(
        path: &Path,
        reuse_peer: bool,
        format: &[u8],
        allow_create: bool,
    ) -> Result<Self> {
        let inspect_error = |err: std::io::Error| {
            crate::StorageNodeError::Storage(format!("inspect projection directory: {err}"))
        };
        let fresh = match std::fs::read_dir(path) {
            Ok(mut entries) => entries.next().transpose().map_err(inspect_error)?.is_none(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => true,
            Err(err) => return Err(inspect_error(err).into()),
        };
        if fresh && !allow_create {
            return Err(corrupt());
        }
        let mut options = Options::default();
        options.create_if_missing(fresh);
        options.set_error_if_exists(fresh);
        if !fresh {
            // Check ownership before a writable open can recover or create any DB files.
            if !path.join("CURRENT").is_file() {
                return Err(corrupt());
            }
            let existing = DB::open_for_read_only(&options, path, false)?;
            if existing.get(FORMAT)?.as_deref() != Some(format) {
                return Err(corrupt());
            }
        }
        let db = DB::open(&options, path)?;
        if fresh {
            let mut sync = WriteOptions::default();
            sync.set_sync(true);
            db.put_opt(FORMAT, format, &sync)?;
        } else if db.get(FORMAT)?.as_deref() != Some(format) {
            return Err(corrupt());
        }
        Ok(Self {
            db,
            reuse_peer,
            writes: Default::default(),
        })
    }

    /// Atomically publish a delta at expected + 1. An empty delta advances the view.
    pub fn publish(
        &self,
        pair: u64,
        view: View,
        expected: u64,
        changes: &[RowChange],
        control: &ExecutionControl,
    ) -> Result<u64> {
        self.publish_with_cursor(pair, view, expected, changes, None, control)
    }

    fn publish_with_cursor(
        &self,
        pair: u64,
        view: View,
        expected: u64,
        changes: &[RowChange],
        cursor: Option<([u8; 10], u64)>,
        control: &ExecutionControl,
    ) -> Result<u64> {
        control.check()?;
        if changes.len() > MAX_CHANGES {
            return Err(Error::TransactionTooLarge(
                "ordered projection row count".into(),
            ));
        }
        let mut seen = HashSet::new();
        let mut total = 0;
        for change in changes {
            let id = match change {
                RowChange::Set { id, entries } => {
                    if entries.len() > MAX_ROW_ENTRIES || entries.len() > MAX_BATCH_ENTRIES - total
                    {
                        return Err(Error::TransactionTooLarge(
                            "ordered projection entry count".into(),
                        ));
                    }
                    total += entries.len();
                    if entries.iter().any(|e| e.from >= e.to) {
                        return Err(Error::InvalidTraversal("empty projection interval".into()));
                    }
                    id
                }
                RowChange::Remove { id } => id,
            };
            if !seen.insert(*id) {
                return Err(Error::InvalidTraversal(
                    "multiple changes to one projection row".into(),
                ));
            }
        }
        let _writer = self.writes[usize::from(view.index())]
            .lock()
            .map_err(|_| corrupt())?;
        control.check()?;
        let snap = self.db.snapshot();
        if head(&snap, pair, view)? != expected {
            return Err(Error::TransactionConflict);
        }
        let next = expected
            .checked_add(1)
            .ok_or_else(|| Error::TransactionTooLarge("projection version exhausted".into()))?;
        let mut batch = WriteBatch::default();
        for change in changes {
            control.check()?;
            let (id, value) = match change {
                RowChange::Remove { id } => (*id, vec![codec::ABSENT]),
                RowChange::Set { id, entries } => {
                    let peer = if self.reuse_peer && entries.len() >= codec::MIN_SHARED_ENTRIES {
                        latest_row(&snap, pair, view.peer(), *id, u64::MAX)?
                    } else {
                        None
                    };
                    (*id, codec::encode(entries, peer)?)
                }
            };
            batch.put(row_key(pair, view, id, next), value);
        }
        batch.put(head_key(pair, view), next.to_be_bytes());
        if let Some((key, offset)) = cursor {
            batch.put(key, offset.to_be_bytes());
        }
        let mut sync = WriteOptions::default();
        sync.set_sync(true);
        control.check()?;
        self.db.write_opt(batch, &sync)?;
        Ok(next)
    }

    /// Resolve point membership at the selected version, then filter occurrences by time.
    pub fn point(
        &self,
        pair: u64,
        view: View,
        version: Option<u64>,
        time: i64,
        id: u64,
        control: &ExecutionControl,
    ) -> Result<PointRead> {
        control.check()?;
        let snap = self.db.snapshot();
        let latest = head(&snap, pair, view)?;
        let version = version.unwrap_or(latest);
        if version > latest {
            return Err(Error::TransactionConflict);
        }
        point_at_version(&snap, pair, view, version, time, id, control)
    }
}

fn point_at_version(
    snap: &Snapshot<'_>,
    pair: u64,
    view: View,
    version: u64,
    time: i64,
    id: u64,
    control: &ExecutionControl,
) -> Result<PointRead> {
    let ids = match latest_row(snap, pair, view, id, version)? {
        None => None,
        Some((_, data)) if data == [codec::ABSENT] => None,
        Some((_, data)) => {
            let entries = codec::decode(&data, |revision| {
                snap.get_pinned(row_key(pair, view.peer(), id, revision))?
                    .ok_or_else(corrupt)
            })?;
            Some(
                entries
                    .into_iter()
                    .filter(|e| e.from <= time && time < e.to)
                    .map(|e| e.id)
                    .collect(),
            )
        }
    };
    control.check()?;
    Ok(PointRead { version, ids })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_one_keys_and_membership_tags() {
        assert_eq!(head_key(1, View::Second), [b'H', 0, 0, 0, 0, 0, 0, 0, 1, 1]);
        assert_eq!(
            row_key(1, View::Second, 2, 3),
            [
                b'R', 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0, 2, 255, 255, 255, 255, 255,
                255, 255, 252
            ]
        );
        assert_eq!(codec::ABSENT, 0);
        assert_eq!(codec::encode(&[], None).unwrap(), [1]);
    }
}
