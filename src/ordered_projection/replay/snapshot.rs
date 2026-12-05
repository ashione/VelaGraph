use super::{invalid, Partition, Position, ReplayBuilder};
use crate::ordered_projection::{RowChange, MAX_CHANGES};
use crate::{Error, ExecutionControl, Result};
use std::path::Path;

/// End-of-scan metadata obtained from the same frozen input as the opening cut.
/// The total counts distinct projected rows, including rows with empty adjacency.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotSeal {
    pub cut: Position,
    pub rows: u64,
}

/// A single frozen partition, ordered by strictly increasing projection row ID.
/// The adapter must bind all reads to the same source snapshot and supply an
/// independently known total at that cut. Transport truncation must be an error.
/// Source operations must bound their own I/O and allocations.
pub trait FrozenPartitionSnapshot {
    fn cut(&self) -> Position;
    /// Return a nonempty batch of full rows, or None when the input is exhausted.
    fn next_batch(&mut self, control: &ExecutionControl) -> Result<Option<Vec<RowChange>>>;
    fn finish(self, control: &ExecutionControl) -> Result<SnapshotSeal>;
}

/// Build a single-partition native checkpoint in a fresh destination. Both paths
/// must be new. A failed attempt may leave a private working directory behind.
/// The returned inclusive cut can be used to verify the baseline before replay.
pub fn checkpoint_partition_snapshot(
    work: &Path,
    destination: &Path,
    expected: Partition,
    mut source: impl FrozenPartitionSnapshot,
    reuse_peer: bool,
    control: &ExecutionControl,
) -> Result<Position> {
    control.check()?;
    let cut = source.cut();
    if cut.partition != expected {
        return Err(invalid("snapshot belongs to a different source partition"));
    }
    let mut builder = ReplayBuilder::create(work, &[cut], reuse_peer)?;
    let mut rows = 0u64;
    let mut previous = None;
    loop {
        control.check()?;
        let Some(batch) = source.next_batch(control)? else {
            break;
        };
        control.check()?;
        if batch.is_empty() {
            return Err(invalid("empty frozen snapshot batch"));
        }
        if batch.len() > MAX_CHANGES {
            return Err(Error::TransactionTooLarge(
                "ordered projection row count".into(),
            ));
        }
        for change in &batch {
            let RowChange::Set { id, .. } = change else {
                return Err(invalid("expected full rows in frozen snapshot"));
            };
            if previous.is_some_and(|last| *id <= last) {
                return Err(invalid("frozen snapshot row IDs must strictly increase"));
            }
            previous = Some(*id);
        }
        builder.append(expected, &batch, control)?;
        rows = rows
            .checked_add(batch.len() as u64)
            .ok_or_else(|| invalid("snapshot row count overflow"))?;
    }
    control.check()?;
    let seal = source.finish(control)?;
    if seal != (SnapshotSeal { cut, rows }) {
        return Err(invalid("snapshot closing position or row count differs"));
    }
    control.check()?;
    builder.finish_partition(expected)?;
    builder.checkpoint(destination)?;
    Ok(cut)
}
