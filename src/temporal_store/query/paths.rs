use super::{AccountedVec, Backend, BoundedWalk, Budget, Error, TemporalStoreView};
use crate::{ExecutionControl, PathElement, QueryBatchLimits, Result};

/// One walk at the caller's fixed local version and valid time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemporalPath {
    /// Zero-based input position, even when an earlier start was missing.
    pub start_index: usize,
    /// Start vertex, then an edge and vertex per hop, in traversal order.
    pub elements: Vec<PathElement>,
}

impl TemporalStoreView<'_> {
    /// Return every eligible path, ordered by start position, depth, then
    /// lexicographic edge ID sequence. Missing starts contribute no rows.
    /// Parallel edges and revisits survive. Limits apply across all starts.
    pub fn directed_paths(
        &self,
        walk: BoundedWalk<'_>,
        control: &ExecutionControl,
        limits: QueryBatchLimits,
    ) -> Result<Vec<TemporalPath>> {
        control.check()?;
        limits.validate(walk.starts.len())?;
        let budget = Budget::new(limits.max_live_bytes);
        let backend = Backend::controlled(self, &budget, control, limits);
        let mut rows = AccountedVec::new(&budget);
        let mut payload = budget.reserve(0)?;
        walk.visit(
            &backend,
            &|| backend.check(),
            &budget,
            |start_index, _, path| {
                if rows.len() == limits.max_rows {
                    return Err(Error::TraversalLimitExceeded("path row limit".into()));
                }
                payload.grow(std::mem::size_of_val(path))?;
                rows.push(TemporalPath {
                    start_index,
                    elements: path.to_vec(),
                })
            },
        )?;
        Ok(rows.into_parts().0)
    }
}
