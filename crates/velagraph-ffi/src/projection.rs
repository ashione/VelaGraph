use crate::{
    output::Output,
    registry::{self, Resource, Slot},
    status::{self, Failure, Result},
};
use serde::{
    de::{SeqAccess, Visitor},
    Deserialize, Deserializer,
};
use serde_json::value::RawValue;
use std::fmt;
use velagraph::{
    ordered_projection::{ProjectionStore, RowChange, RowCursor, View, MAX_ROW_READS},
    ExecutionControl,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Open {
    path: String,
    #[serde(default)]
    reuse_peer: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Publish {
    pair: u64,
    view: View,
    expected_version: u64,
    changes: Vec<RowChange>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Point {
    pair: u64,
    view: View,
    version: Option<u64>,
    valid_time: i64,
    id: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scan {
    pair: u64,
    view: View,
    version: Option<u64>,
    cursor: Option<RowCursor>,
    limit: usize,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Contains<'a> {
    pair: u64,
    view: View,
    version: Option<u64>,
    #[serde(borrow)]
    ids: &'a RawValue,
}

// Borrow the JSON field before materializing IDs. Keep a typed limit outcome
// across serde's decoding boundary so direct C callers receive VG_LIMIT.
fn decode_ids(raw: &RawValue) -> Result<Vec<u64>> {
    struct Ids<'a>(&'a mut bool);
    impl<'de> Visitor<'de> for Ids<'_> {
        type Value = Vec<u64>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an array of unsigned row IDs")
        }
        fn visit_seq<A: SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut ids = Vec::new();
            while let Some(id) = seq.next_element::<u64>()? {
                if ids.len() == MAX_ROW_READS {
                    *self.0 = true;
                    return Err(serde::de::Error::custom("projection membership count"));
                }
                ids.push(id);
            }
            Ok(ids)
        }
    }
    let mut over_limit = false;
    let result =
        serde_json::Deserializer::from_str(raw.get()).deserialize_seq(Ids(&mut over_limit));
    if over_limit {
        return Err(status::limit("projection membership count"));
    }
    Ok(result?)
}

pub fn open(
    handle: u64,
    data: &[u8],
    control: &ExecutionControl,
    may_write: &std::cell::Cell<bool>,
) -> Result<(u64, u64)> {
    if handle != 0 {
        return Err(status::invalid("open requires zero handle"));
    }
    let req: Open = serde_json::from_slice(data)?;
    if req.path.is_empty() {
        return Err(status::invalid("empty projection store path"));
    }
    let slot = Slot::reserve()?;
    control.check()?;
    may_write.set(true);
    let store = ProjectionStore::open(req.path, req.reuse_peer)?;
    Ok((slot.publish(Resource::Projection(store))?, 0))
}

pub fn call(
    op: u32,
    handle: u64,
    data: &[u8],
    control: &ExecutionControl,
    max_output: u64,
) -> Result<(u64, u64)> {
    let resource = registry::get(handle)?;
    let Resource::Projection(store) = resource.as_ref() else {
        return Err(Failure::Simple(
            status::HANDLE,
            "expected projection store handle",
        ));
    };
    if op == 9 {
        let req: Publish = serde_json::from_slice(data)?;
        return Ok((
            store.publish(
                req.pair,
                req.view,
                req.expected_version,
                &req.changes,
                control,
            )?,
            0,
        ));
    }
    let output = Output::reserve(super::output_limit(max_output)?)?;
    let buffer = match op {
        10 => {
            let req: Point = serde_json::from_slice(data)?;
            let point = store.point(
                req.pair,
                req.view,
                req.version,
                req.valid_time,
                req.id,
                control,
            )?;
            output.encode(&point, control)?
        }
        11 => {
            let q: Scan = serde_json::from_slice(data)?;
            output.encode(
                &store.scan_row_ids(q.pair, q.view, q.version, q.cursor, q.limit, control)?,
                control,
            )?
        }
        12 => {
            let q: Contains = serde_json::from_slice(data)?;
            output.encode(
                &store.contains_rows(q.pair, q.view, q.version, &decode_ids(q.ids)?, control)?,
                control,
            )?
        }
        _ => return Err(status::unsupported("unknown projection operation")),
    };
    Ok((0, buffer))
}
