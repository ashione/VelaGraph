//! Bounded point projection on a single immutable temporal read view.
use super::{Backend, TemporalStoreView};
use crate::query_memory::{Budget, Reservation};
use crate::{Error, ExecutionControl, QueryBatchLimits, Result, Value};
use std::mem::size_of;

/// One row per requested vertex ID, including duplicates and absent vertices.
#[derive(Debug, PartialEq)]
pub struct VertexPropertyRow {
    /// The original input ID.
    pub id: u64,
    /// None for an absent vertex. Otherwise one slot per requested key, in order.
    /// A missing property is None. An explicit null is Some(Value::Null).
    pub values: Option<Vec<Option<Value>>>,
}

impl TemporalStoreView<'_> {
    /// Read up to 64 IDs and 64 property keys (16 KiB combined) at this view's V/T.
    /// Both lists must be nonempty. The query limit counts ID positions and the
    /// row limit counts all requested cells, including missing ones.
    ///
    /// Each distinct vertex is resolved once. Duplicate positions retain their
    /// own output slots. Any failure rejects the entire projection.
    pub fn project_vertex_properties(
        &self,
        ids: &[u64],
        keys: &[&str],
        control: &ExecutionControl,
        limits: QueryBatchLimits,
    ) -> Result<Vec<VertexPropertyRow>> {
        control.check()?;
        limits.validate(ids.len())?;
        // Reject the projection shape before inspecting individual key sizes.
        if keys.is_empty() || ids.len().saturating_mul(keys.len()) > limits.max_rows {
            return Err(Error::TraversalLimitExceeded(
                "property projection shape".into(),
            ));
        }
        validate_keys(keys)?;
        let budget = Budget::new(limits.max_live_bytes);
        let backend = Backend::controlled(self, &budget, control, limits);
        let mut retained = budget.reserve(ids.len() * size_of::<VertexPropertyRow>())?;
        let mut rows: Vec<VertexPropertyRow> = Vec::with_capacity(ids.len());
        for &id in ids {
            backend.check()?;
            // At most 64 rows. Reuse only the projected cells, not a clone of
            // the full vertex (which may have many unrelated properties).
            let values = if let Some(previous) = rows.iter().find(|r| r.id == id) {
                previous
                    .values
                    .as_ref()
                    .map(|cells| {
                        copy_cells(cells.iter().map(Option::as_ref), &mut retained, control)
                    })
                    .transpose()?
            } else {
                backend
                    .load_vertex(id, &budget)?
                    .map(|vertex| {
                        copy_cells(
                            keys.iter().map(|key| vertex.properties.get(*key)),
                            &mut retained,
                            control,
                        )
                    })
                    .transpose()?
            };
            rows.push(VertexPropertyRow { id, values });
        }
        backend.check()?;
        Ok(rows)
    }
}

pub(super) fn validate_keys(keys: &[&str]) -> Result<()> {
    if keys.len() > 64 {
        return Err(Error::TraversalLimitExceeded(
            "property projection shape".into(),
        ));
    }
    let mut remaining = 16 * 1024usize;
    for key in keys {
        remaining = remaining
            .checked_sub(key.len())
            .ok_or_else(|| Error::TraversalLimitExceeded("property projection key bytes".into()))?;
    }
    Ok(())
}

pub(super) fn copy_cells<'a>(
    cells: impl ExactSizeIterator<Item = Option<&'a Value>>,
    retained: &mut Reservation,
    control: &ExecutionControl,
) -> Result<Vec<Option<Value>>> {
    retained.grow(cells.len() * size_of::<Option<Value>>())?;
    let mut values = Vec::with_capacity(cells.len());
    for value in cells {
        control.check()?;
        if let Some(Value::Text(text)) = value {
            retained.grow(text.len())?;
        }
        values.push(value.cloned());
    }
    Ok(values)
}
