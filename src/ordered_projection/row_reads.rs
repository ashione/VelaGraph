use super::*;
use rocksdb::{DBRawIterator, PrefixRange, ReadOptions};

/// Maximum candidate rows per page or input IDs per membership call.
pub const MAX_ROW_READS: usize = 4096;

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RowCursor {
    pair: u64,
    view: View,
    version: u64,
    after: u64,
}

#[derive(Debug, Serialize)]
pub struct RowPage {
    pub version: u64,
    pub ids: Vec<u64>,
    pub next: Option<RowCursor>,
}

#[derive(Debug, Serialize)]
pub struct RowMembership {
    pub version: u64,
    pub present: Vec<bool>,
}

fn selected_version(
    snap: &Snapshot<'_>,
    pair: u64,
    view: View,
    version: Option<u64>,
) -> Result<u64> {
    let latest = head(snap, pair, view)?;
    let v = version.unwrap_or(latest);
    if v > latest {
        return Err(Error::TransactionConflict);
    }
    Ok(v)
}

fn candidate(cursor: &DBRawIterator<'_>) -> Result<Option<(u64, u64)>> {
    let Some(k) = cursor.key() else {
        cursor.status()?;
        return Ok(None);
    };
    if k.len() != 26 {
        return Err(corrupt());
    }
    let id = u64::from_be_bytes(k[10..18].try_into().unwrap());
    let revision = !u64::from_be_bytes(k[18..].try_into().unwrap());
    if revision == 0 {
        return Err(corrupt());
    }
    Ok(Some((id, revision)))
}

fn row_range(pair: u64, view: View) -> ReadOptions {
    let first = row_key(pair, view, 0, u64::MAX);
    let mut opts = ReadOptions::default();
    opts.set_iterate_range(PrefixRange(first[..10].to_vec()));
    opts
}

fn present_at(cursor: &DBRawIterator<'_>, id: u64) -> Result<bool> {
    if !matches!(candidate(cursor)?, Some((found, _)) if found == id) {
        return Ok(false);
    }
    codec::membership(cursor.value().ok_or_else(corrupt)?)
}

impl ProjectionStore {
    /// Report row membership in input order (including duplicates) on one snapshot.
    pub fn contains_rows(
        &self,
        pair: u64,
        view: View,
        version: Option<u64>,
        ids: &[u64],
        control: &ExecutionControl,
    ) -> Result<RowMembership> {
        control.check()?;
        if ids.len() > MAX_ROW_READS {
            return Err(Error::TransactionTooLarge(
                "projection membership count".into(),
            ));
        }
        let snap = self.db.snapshot();
        let version = selected_version(&snap, pair, view, version)?;
        let mut cursor = snap.raw_iterator_opt(row_range(pair, view));
        let mut present = Vec::with_capacity(ids.len());
        for &id in ids {
            control.check()?;
            cursor.seek(row_key(pair, view, id, version));
            present.push(present_at(&cursor, id)?);
        }
        control.check()?;
        Ok(RowMembership { version, present })
    }

    /// Read up to limit distinct candidates. Continue even an empty page if next is set.
    pub fn scan_row_ids(
        &self,
        pair: u64,
        view: View,
        version: Option<u64>,
        resume: Option<RowCursor>,
        limit: usize,
        control: &ExecutionControl,
    ) -> Result<RowPage> {
        control.check()?;
        if !(1..=MAX_ROW_READS).contains(&limit) {
            return Err(Error::InvalidTraversal(
                "invalid projection page limit".into(),
            ));
        }
        if let Some(c) = resume {
            if c.pair != pair || c.view != view || version.is_some_and(|v| v != c.version) {
                return Err(Error::InvalidTraversal(
                    "projection cursor scope mismatch".into(),
                ));
            }
        }
        let snap = self.db.snapshot();
        let version = selected_version(&snap, pair, view, resume.map(|c| c.version).or(version))?;
        control.check()?;
        let mut page = RowPage {
            version,
            ids: Vec::new(),
            next: None,
        };
        let first = match resume {
            None => 0,
            Some(c) => match c.after.checked_add(1) {
                Some(id) => id,
                None => return Ok(page),
            },
        };
        if version == 0 {
            return Ok(page);
        }
        let mut it = snap.raw_iterator_opt(row_range(pair, view));
        it.seek(row_key(pair, view, first, u64::MAX));
        for _ in 0..limit {
            control.check()?;
            let Some((id, newest)) = candidate(&it)? else {
                break;
            };
            if newest > version {
                it.seek(row_key(pair, view, id, version));
            }
            if matches!(candidate(&it)?, Some((found, _)) if found == id) {
                if codec::membership(it.value().ok_or_else(corrupt)?)? {
                    page.ids.push(id);
                }
                it.next();
                if matches!(candidate(&it)?, Some((found, _)) if found == id) {
                    let Some(next_id) = id.checked_add(1) else {
                        page.next = None;
                        break;
                    };
                    it.seek(row_key(pair, view, next_id, u64::MAX));
                }
            }
            if candidate(&it)?.is_none() {
                page.next = None;
                break;
            }
            page.next = Some(RowCursor {
                pair,
                view,
                version,
                after: id,
            });
        }
        control.check()?;
        Ok(page)
    }
}
