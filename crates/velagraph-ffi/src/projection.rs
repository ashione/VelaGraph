use crate::{
    output::Output,
    registry::{self, Resource, Slot},
    status::{self, Failure, Result},
};
use serde::Deserialize;
use velagraph::{
    ordered_projection::{ProjectionStore, RowChange, View},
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
        Ok((
            store.publish(
                req.pair,
                req.view,
                req.expected_version,
                &req.changes,
                control,
            )?,
            0,
        ))
    } else {
        let req: Point = serde_json::from_slice(data)?;
        let output = Output::reserve(super::output_limit(max_output)?)?;
        let point = store.point(
            req.pair,
            req.view,
            req.version,
            req.valid_time,
            req.id,
            control,
        )?;
        Ok((0, output.encode(&point, control)?))
    }
}
