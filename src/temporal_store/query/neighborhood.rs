//! Filter and project at the traversal frontier, then borrow pages of a bounded result.
use super::properties::{copy_cells, validate_keys};
use super::{AccountedVec, Backend, BoundedWalk, Budget, Error, TemporalStoreView};
use crate::{ExecutionControl, QueryBatchLimits, Result, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Select endpoint properties without pruning intermediate walks.
#[derive(Debug, Clone, Copy)]
pub struct NeighborhoodQuery<'a> {
    /// Depths, labels, direction and input positions to visit.
    pub walk: BoundedWalk<'a>,
    /// Zero to 64 ordered keys. Empty selects only identity and depth.
    pub keys: &'a [&'a str],
    /// Strict endpoint equality, including explicit null. Missing never matches.
    pub filter: Option<(&'a str, &'a Value)>,
}

/// One endpoint per matching walk, in directed_paths order.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct NeighborRow {
    /// Position in the start list.
    pub start_index: usize,
    /// Number of edges in the walk.
    pub depth: u8,
    /// Visible endpoint ID.
    pub id: u64,
    /// Missing properties are None and stored nulls are Some(Value::Null).
    pub values: Vec<Option<Value>>,
}

impl TemporalStoreView<'_> {
    /// Resolve all matching endpoints on this snapshot, keeping multiplicity.
    /// The row budget counts matched walks. All prefixes consume traversal work.
    pub fn neighborhood(
        &self,
        query: NeighborhoodQuery<'_>,
        control: &ExecutionControl,
        limits: QueryBatchLimits,
    ) -> Result<Vec<NeighborRow>> {
        control.check()?;
        limits.validate(query.walk.starts.len())?;
        validate_keys(query.keys)?;
        if let Some((key, value)) = query.filter {
            if matches!(value, Value::Real(v) if !v.is_finite()) {
                return Err(Error::InvalidGraphProperty("non-finite filter".into()));
            }
            let text_bytes = match value {
                Value::Text(s) => s.len(),
                _ => 0,
            };
            if key.len().saturating_add(text_bytes) > crate::MAX_GREMLIN_QUERY_BYTES {
                return Err(Error::TraversalLimitExceeded("filter bytes".into()));
            }
        }
        let budget = Budget::new(limits.max_live_bytes);
        let backend = Backend::controlled(self, &budget, control, limits);
        // A wide neighborhood can replace the shared 512-slot prefix cache
        // many times over. Bound fill attempts per scan, consulting existing
        // blocks for every identity. All other misses still go through the
        // same snapshot cursor, validation and work accounting.
        backend.cache_fills_left.set(16);
        let mut rows = AccountedVec::new(&budget);
        let mut retained = budget.reserve(0)?;
        query.walk.visit(
            &backend,
            &|| backend.check(),
            &budget,
            |start_index, vertex, path| {
                if query
                    .filter
                    .is_some_and(|(key, value)| vertex.properties.get(key) != Some(value))
                {
                    return Ok(());
                }
                if rows.len() == limits.max_rows {
                    return Err(Error::TraversalLimitExceeded(
                        "neighborhood row limit".into(),
                    ));
                }
                let values = copy_cells(
                    query.keys.iter().map(|key| vertex.properties.get(*key)),
                    &mut retained,
                    control,
                )?;
                rows.push(NeighborRow {
                    start_index,
                    depth: (path.len() / 2) as u8,
                    id: vertex.id,
                    values,
                })
            },
        )?;
        Ok(rows.into_parts().0)
    }

    /// Materialize once. A nonrenewable lease of up to five minutes starts when
    /// materialization completes. Pages borrow the result, never the database.
    pub fn neighborhood_pages(
        &self,
        query: NeighborhoodQuery<'_>,
        page_size: usize,
        ttl: Duration,
        control: &ExecutionControl,
        limits: QueryBatchLimits,
    ) -> Result<NeighborhoodPages> {
        if !(1..=crate::MAX_GREMLIN_LIMIT).contains(&page_size)
            || ttl.is_zero()
            || ttl > Duration::from_secs(300)
        {
            return Err(Error::InvalidTraversal("invalid page size or lease".into()));
        }
        let rows = self.neighborhood(query, control, limits)?;
        Ok(NeighborhoodPages {
            version: self.version(),
            valid_time: self.valid_time(),
            owner: Arc::new(()),
            rows,
            page_size,
            expires: Instant::now() + ttl,
        })
    }
}

/// Local, immutable, bounded result. Drop to release the retained rows.
#[derive(Debug)]
pub struct NeighborhoodPages {
    version: u64,
    valid_time: i64,
    owner: Arc<()>,
    rows: Vec<NeighborRow>,
    page_size: usize,
    expires: Instant,
}

/// Opaque, replayable continuation bound to exactly one materialization.
#[derive(Debug, Clone)]
pub struct NeighborhoodCursor {
    owner: Arc<()>,
    offset: usize,
}

/// Borrowed page with the source view's coordinates.
#[derive(Debug)]
pub struct NeighborhoodPage<'a> {
    /// Local system version.
    pub version: u64,
    /// Valid time in UTC microseconds.
    pub valid_time: i64,
    /// Contiguous slice of the filtered, ordered result.
    pub rows: &'a [NeighborRow],
    /// None exactly at the end, including an empty result.
    pub next: Option<NeighborhoodCursor>,
}

/// Failed continuation never opens a new view.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum NeighborhoodPageError {
    /// The nonrenewable result lease ended.
    #[error("neighborhood lease expired")]
    Expired,
    /// The cursor came from another open, even if its V/T or query match.
    #[error("neighborhood cursor mismatch")]
    Mismatch,
}

impl NeighborhoodPages {
    /// Pass None for the first page. Replaying a cursor before expiry is safe.
    pub fn fetch(
        &self,
        cursor: Option<&NeighborhoodCursor>,
    ) -> std::result::Result<NeighborhoodPage<'_>, NeighborhoodPageError> {
        self.fetch_at(cursor, Instant::now())
    }

    fn fetch_at(
        &self,
        cursor: Option<&NeighborhoodCursor>,
        now: Instant,
    ) -> std::result::Result<NeighborhoodPage<'_>, NeighborhoodPageError> {
        if now >= self.expires {
            return Err(NeighborhoodPageError::Expired);
        }
        let offset = match cursor {
            None => 0,
            Some(c) if Arc::ptr_eq(&self.owner, &c.owner) => c.offset,
            Some(_) => return Err(NeighborhoodPageError::Mismatch),
        };
        let end = (offset + self.page_size).min(self.rows.len());
        Ok(NeighborhoodPage {
            version: self.version,
            valid_time: self.valid_time,
            rows: &self.rows[offset..end],
            next: (end < self.rows.len()).then(|| NeighborhoodCursor {
                owner: Arc::clone(&self.owner),
                offset: end,
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lease_is_exclusive_and_replaying_does_not_extend_it() {
        let expires = Instant::now() + Duration::from_secs(1);
        let pages = NeighborhoodPages {
            version: 1,
            valid_time: -5,
            owner: Arc::new(()),
            rows: vec![
                NeighborRow {
                    start_index: 0,
                    depth: 1,
                    id: 3,
                    values: vec![]
                };
                2
            ],
            page_size: 1,
            expires,
        };
        let before = expires - Duration::from_nanos(1);
        let next = pages.fetch_at(None, before).unwrap().next.unwrap();
        assert!(pages.fetch_at(Some(&next), before).unwrap().next.is_none());
        assert_eq!(
            pages.fetch_at(Some(&next), expires).unwrap_err(),
            NeighborhoodPageError::Expired
        );
        assert_eq!(
            pages.fetch_at(None, expires).unwrap_err(),
            NeighborhoodPageError::Expired
        );
    }
}
