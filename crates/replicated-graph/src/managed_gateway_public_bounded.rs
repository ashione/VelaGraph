//! Schema-aware allocation-free prescan. Rejects unknown fields, duplicate
//! singular/oneof members and pathological collection overhead before prost.
//! Version 1 is deliberately strict; evolution requires explicit support.
use super::pb;
use prost::{bytes::Buf, Message};
use std::marker::PhantomData;
use tonic::{
    codec::{Codec, DecodeBuf, Decoder},
    Status,
};
use velagraph::ordered_projection::replay::{MAX_OBSERVED_IDS, MAX_OBSERVED_ROWS};

pub struct BoundedCodec<T, U>(PhantomData<(T, U)>);
impl<T, U> Default for BoundedCodec<T, U> {
    fn default() -> Self {
        Self(PhantomData)
    }
}
pub trait BoundedMessage {
    fn schema() -> Schema;
    fn request() -> bool;
}
pub struct BoundedDecoder<U>(PhantomData<U>);
impl<T, U> Codec for BoundedCodec<T, U>
where
    T: Message + Send + 'static,
    U: Message + Default + Send + BoundedMessage + 'static,
{
    type Encode = T;
    type Decode = U;
    type Encoder = tonic_prost::ProstEncoder<T>;
    type Decoder = BoundedDecoder<U>;
    fn encoder(&mut self) -> Self::Encoder {
        Default::default()
    }
    fn decoder(&mut self) -> Self::Decoder {
        BoundedDecoder(PhantomData)
    }
}
impl<U: Message + Default + BoundedMessage> Decoder for BoundedDecoder<U> {
    type Item = U;
    type Error = Status;
    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<U>, Status> {
        decode_checked(buf).map(Some)
    }
}
#[cfg(test)]
thread_local! {static DECODES:std::cell::Cell<usize>=const{std::cell::Cell::new(0)};}
fn decode_checked<U: Message + Default + BoundedMessage, B: Buf>(buf: &mut B) -> Result<U, Status> {
    let request = U::request();
    if buf.chunk().len() != buf.remaining() {
        return Err(bad());
    }
    if buf.remaining() > if request { 64 * 1024 } else { 1024 * 1024 } {
        return Err(limit());
    }
    validate_bytes::<U>(buf.chunk())?;
    #[cfg(test)]
    DECODES.with(|n| n.set(n.get() + 1));
    U::decode(buf).map_err(|_| bad())
}
pub(in crate::managed_gateway) fn validate_bytes<U: BoundedMessage>(
    bytes: &[u8],
) -> Result<(), Status> {
    let request = U::request();
    if bytes.len() > if request { 64 * 1024 } else { 1024 * 1024 } {
        return Err(limit());
    }
    let mut budget = Budget {
        batch_ids: MAX_OBSERVED_IDS,
        fields: if request { 32768 } else { 262144 },
        messages: if request { 16384 } else { 131072 },
    };
    scan(U::schema(), bytes, 0, &mut budget)
}
fn bad() -> Status {
    Status::invalid_argument("invalid public protobuf message")
}
fn limit() -> Status {
    Status::resource_exhausted("public protobuf structural budget exceeded")
}
#[derive(Clone, Copy)]
pub enum Schema {
    Empty,
    ErrorDetail,
    RpcStatus,
    RpcAny,
    Context,
    GraphExecuteRequest,
    GraphExecuteResponse,
    GraphTraversal,
    GraphStep,
    GraphHop,
    ProjectionRequest,
    ProjectionResponse,
    BatchRequest,
    BatchResponse,
    BatchRows,
    BatchRow,
    BatchValue,
    ProjectionTarget,
    ProjectionRow,
    DirectoryVertexRequest,
    DirectoryVertexResponse,
    ReadinessRequest,
    ReadinessResponse,
    CallIdentity,
    Binding,
    BindingMember,
    Scalar,
    Property,
    Entity,
    Vertex,
    Edge,
    Patch,
    Condition,
    PropertyCondition,
    CreateVertex,
    CreateEdge,
    PatchEntity,
    ConditionalPatch,
    ConditionalPatchBatch,
    ConditionalMixedBatch,
    ReplaceEdge,
    Mutation,
    WriteRequest,
    TerminalDecision,
    WriteResponse,
    Query,
    ReadSelector,
    Session,
    Cursor,
    OpenRequest,
    FetchRequest,
    CloseRequest,
    QualifiedElement,
    Path,
    SelectedProperty,
    PropertyMap,
    ValueRow,
    Row,
    Page,
    OpenResponse,
    FetchResponse,
    CloseResponse,
    FixedOpenRequest,
    FixedQueryRequest,
    FixedPageRequest,
    FixedCloseRequest,
    FixedOpenResponse,
    FixedQueryResponse,
    FixedPageResponse,
    FixedCloseResponse,
    QueryData,
    JobHandle,
    JobPolicy,
    JobStatus,
    JobCursor,
    JobPage,
    JobStartRequest,
    JobStartResponse,
    JobGetRequest,
    JobCancelRequest,
    JobStatusResponse,
    JobRenewRequest,
    JobRenewResponse,
    JobFetchRequest,
    JobFetchResponse,
}
#[derive(Clone, Copy)]
enum Kind {
    Var(u64),
    Ids,
    Fixed64,
    Bytes,
    Message(Schema),
}
#[derive(Clone, Copy)]
struct Field {
    kind: Kind,
    repeated: bool,
    oneof: bool,
}
fn field(s: Schema, t: u32) -> Option<Field> {
    use Kind as K;
    use Schema as S;
    if matches!(s, S::JobPage) {
        return if t == 3 {
            Some(Field {
                kind: K::Message(S::JobCursor),
                repeated: false,
                oneof: false,
            })
        } else {
            field(S::Page, t)
        };
    }
    let (kind, repeated, oneof) = match (s, t) {
        (S::RpcStatus, 1) => (K::Var(16), false, false),
        (S::RpcStatus, 2) | (S::RpcAny, 1) => (K::Bytes, false, false),
        (S::RpcStatus, 3) => (K::Message(S::RpcAny), false, false),
        (S::RpcAny, 2) => (K::Message(S::ErrorDetail), false, false),
        (S::ErrorDetail, 1) => (K::Var(17), false, false),
        (S::ErrorDetail, 2) => (K::Message(S::CallIdentity), false, false),
        (S::GraphExecuteRequest, 1) => (K::Message(S::Context), false, false),
        (S::GraphExecuteRequest, 2) => (K::Message(S::ReadSelector), false, false),
        (S::GraphExecuteRequest, 3) => (K::Message(S::GraphTraversal), false, false),
        (S::GraphExecuteResponse, 1) => (K::Var(u64::MAX), false, false),
        (S::GraphExecuteResponse, 2) => (K::Message(S::QueryData), false, false),
        (S::GraphExecuteResponse, 31) => (K::Message(S::CallIdentity), false, false),
        (S::GraphTraversal, 1 | 2) => (K::Var(u32::MAX.into()), false, false),
        (S::GraphTraversal, 3) => (K::Ids, true, false),
        (S::GraphTraversal, 4) => (K::Message(S::GraphStep), true, false),
        (S::GraphStep, 1 | 2) => (K::Message(S::GraphHop), false, true),
        (S::GraphStep, 3 | 4) => (K::Message(S::Empty), false, true),
        (S::GraphHop, 1) => (K::Bytes, false, false),
        (S::ProjectionRequest | S::ProjectionResponse | S::BatchRequest | S::BatchResponse, 1) => {
            (K::Message(S::ProjectionTarget), false, false)
        }
        (S::BatchRequest, 4) => (K::Ids, true, false),
        (S::BatchResponse, 4) | (S::BatchRow, 1) => (K::Message(S::Empty), false, true),
        (S::BatchResponse, 5) => (K::Message(S::BatchRows), false, true),
        (S::BatchRows, 1) => (K::Message(S::BatchRow), true, false),
        (S::BatchRow, 2) => (K::Message(S::BatchValue), false, true),
        (S::BatchValue, 1) => (K::Ids, true, false),
        (S::BatchRequest, 2 | 3 | 5)
        | (S::BatchResponse, 2 | 3)
        | (S::ProjectionRequest, 2..=5)
        | (S::ProjectionResponse, 2 | 3)
        | (S::ProjectionTarget, 1 | 2 | 5) => (K::Var(u64::MAX), false, false),
        (S::ProjectionTarget, 3 | 4) => (K::Bytes, false, false),
        (S::ProjectionTarget, 6) => (K::Var(2), false, false),
        (S::ProjectionResponse, 4 | 5) => (K::Message(S::Empty), false, true),
        (S::ProjectionResponse, 6) => (K::Message(S::ProjectionRow), false, true),
        (S::ProjectionRow, 1) => (K::Ids, true, false),
        (S::DirectoryVertexRequest, 1..=4) | (S::DirectoryVertexResponse, 1..=3 | 5) => {
            (K::Var(u64::MAX), false, false)
        }
        (S::DirectoryVertexRequest, 5) => (K::Var(1), false, false),
        (S::DirectoryVertexResponse, 4) => (K::Message(S::Vertex), false, false),
        (S::ReadinessRequest, 1) => (K::Message(S::Context), false, false),
        (S::ReadinessResponse, 1) => (K::Var(u64::MAX), false, false),
        (S::ReadinessResponse, 2) => (K::Message(S::CallIdentity), false, false),
        (S::Context, 3) => (K::Message(S::CallIdentity), false, false),
        (S::CallIdentity, 1) => (K::Bytes, false, false),
        (S::CallIdentity, 2) => (K::Message(S::Binding), false, false),
        (S::Binding, 1 | 3 | 4) | (S::BindingMember, 1 | 2) => (K::Var(u64::MAX), false, false),
        (S::Binding, 2) | (S::BindingMember, 3) => (K::Bytes, false, false),
        (S::Binding, 5) => (K::Message(S::BindingMember), true, false),
        (S::Binding, 6) => (K::Var(2), false, false),
        (S::Binding, 7) => (K::Var(1), false, false),
        (S::OpenRequest, 6) | (S::OpenResponse, 5) => (K::Var(2), false, false),
        (
            S::WriteResponse
            | S::OpenResponse
            | S::FetchResponse
            | S::CloseResponse
            | S::FixedOpenResponse
            | S::FixedQueryResponse
            | S::FixedPageResponse
            | S::FixedCloseResponse
            | S::JobStartResponse
            | S::JobStatusResponse
            | S::JobRenewResponse
            | S::JobFetchResponse,
            31,
        ) => (K::Message(S::CallIdentity), false, false),
        (S::JobHandle, 1 | 2)
        | (S::JobCursor, 1)
        | (S::JobStartRequest, 2)
        | (S::JobStartResponse, 1) => (K::Bytes, false, false),
        (S::JobPolicy, 1..=3)
        | (S::JobStatus, 2)
        | (S::JobStartRequest, 3)
        | (S::JobRenewRequest, 3)
        | (S::JobRenewResponse, 2 | 3)
        | (S::JobFetchResponse, 5) => (K::Var(u64::MAX), false, false),
        (S::JobStatus, 1) => (K::Var(7), false, false),
        (S::JobStatus, 3) => (K::Var(super::super::pages::MAX_ROWS as u64), false, false),
        (S::JobStatus, 4) => (K::Var(16), false, false),
        (S::JobStartRequest, 1)
        | (S::JobGetRequest, 1)
        | (S::JobCancelRequest, 1)
        | (S::JobRenewRequest, 1)
        | (S::JobFetchRequest, 1) => (K::Message(S::Context), false, false),
        (S::JobStartResponse, 2)
        | (S::JobGetRequest, 2)
        | (S::JobCancelRequest, 2)
        | (S::JobRenewRequest, 2)
        | (S::JobFetchRequest, 2)
        | (S::JobStatusResponse, 1)
        | (S::JobRenewResponse, 1)
        | (S::JobFetchResponse, 1) => (K::Message(S::JobHandle), false, false),
        (S::JobStartRequest, 4) | (S::JobFetchRequest, 3) | (S::JobFetchResponse, 2) => {
            (K::Message(S::Query), false, false)
        }
        (S::JobStartRequest, 5) | (S::JobFetchRequest, 5) | (S::JobFetchResponse, 4) => {
            (K::Var(u32::MAX.into()), false, false)
        }
        (S::JobStartRequest, 6) => (K::Message(S::JobPolicy), false, false),
        (S::JobStatusResponse, 2) => (K::Message(S::JobStatus), false, false),
        (S::JobFetchRequest, 4) | (S::JobFetchResponse, 3) => {
            (K::Message(S::JobCursor), false, false)
        }
        (S::JobFetchResponse, 6) => (K::Message(S::JobPage), false, false),
        (S::Context, 1) => (K::Var(u32::MAX.into()), false, false),
        (S::Context, 2) => (K::Var(u64::MAX), false, false),
        (S::Scalar, 1) => (K::Message(S::Empty), false, true),
        (S::Scalar, 2) => (K::Var(u64::MAX), false, true),
        (S::Scalar, 3) => (K::Fixed64, false, true),
        (S::Scalar, 4) => (K::Bytes, false, true),
        (S::Scalar, 5) => (K::Var(1), false, true),
        (S::Property, 1) | (S::PropertyCondition, 1) => (K::Bytes, false, false),
        (S::Property, 2) => (K::Message(S::Scalar), false, false),
        (S::PropertyCondition, 2) => (K::Message(S::Condition), false, false),
        (S::Entity, 1) => (K::Var(u32::MAX.into()), false, false),
        (S::Entity, 2) => (K::Var(u64::MAX), false, false),
        (S::Vertex, 1) | (S::Edge, 1) => (K::Var(u64::MAX), false, false),
        (S::Vertex, 2) => (K::Bytes, true, false),
        (S::Vertex, 3) => (K::Message(S::Property), true, false),
        (S::Edge, 2 | 3) => (K::Message(S::Entity), false, false),
        (S::Edge, 4) => (K::Bytes, false, false),
        (S::Edge, 5) => (K::Message(S::Property), true, false),
        (S::Patch, 1) => (K::Message(S::Property), true, false),
        (S::Patch, 2) => (K::Bytes, true, false),
        (S::Condition, 1) => (K::Message(S::Empty), false, true),
        (S::Condition, 2) => (K::Message(S::Scalar), false, true),
        (S::CreateVertex, 1) => (K::Var(u32::MAX.into()), false, false),
        (S::CreateVertex, 2) => (K::Message(S::Vertex), false, false),
        (S::CreateEdge, 1) => (K::Message(S::Edge), false, false),
        (S::PatchEntity, 1) | (S::ConditionalPatch, 1) | (S::ReplaceEdge, 1) => {
            (K::Message(S::Entity), false, false)
        }
        (S::PatchEntity, 2) | (S::ConditionalPatch, 2) => (K::Message(S::Patch), false, false),
        (S::ConditionalPatch, 3) => (K::Message(S::PropertyCondition), true, false),
        (S::ConditionalPatchBatch, 1) | (S::ConditionalMixedBatch, 1 | 2) => {
            (K::Message(S::ConditionalPatch), true, false)
        }
        (S::ReplaceEdge, 2) => (K::Message(S::Edge), false, false),
        (S::Mutation, 1) => (K::Message(S::CreateVertex), false, true),
        (S::Mutation, 2) => (K::Message(S::CreateEdge), false, true),
        (S::Mutation, 3 | 4) => (K::Message(S::PatchEntity), false, true),
        (S::Mutation, 5 | 6) => (K::Message(S::ConditionalPatch), false, true),
        (S::Mutation, 7) => (K::Message(S::Entity), false, true),
        (S::Mutation, 8) => (K::Message(S::ReplaceEdge), false, true),
        (S::Mutation, 11) => (K::Message(S::ConditionalMixedBatch), false, true),
        (S::Mutation, 9 | 10) => (K::Message(S::ConditionalPatchBatch), false, true),
        (S::WriteRequest, 1)
        | (S::OpenRequest, 1)
        | (S::FetchRequest, 1)
        | (S::CloseRequest, 1) => (K::Message(S::Context), false, false),
        (S::WriteRequest, 2) => (K::Bytes, false, false),
        (S::WriteRequest, 3) => (K::Message(S::Mutation), false, false),
        (S::TerminalDecision, 1) => (K::Var(u64::MAX), false, false),
        (S::TerminalDecision, 2) => (K::Var(1), false, false),
        (S::WriteResponse, 1 | 2) => (K::Bytes, false, false),
        (S::WriteResponse, 3 | 4) => (K::Message(S::Empty), false, true),
        (S::WriteResponse, 5 | 6) => (K::Message(S::TerminalDecision), false, true),
        (S::Query, 1) => (K::Var(u32::MAX.into()), false, false),
        (S::Query, 2) => (K::Bytes, false, false),
        (S::ReadSelector, 1) => (K::Message(S::Empty), false, true),
        (S::ReadSelector, 2 | 3) => (K::Var(u64::MAX), false, true),
        (S::Session, 1 | 2) | (S::Cursor, 1) => (K::Bytes, false, false),
        (S::Session, 3) => (K::Var(u64::MAX), false, false),
        (S::OpenRequest, 2) => (K::Message(S::ReadSelector), false, false),
        (S::OpenRequest, 3) => (K::Var(u64::MAX), false, false),
        (S::OpenRequest, 4) | (S::FetchRequest, 3) => (K::Message(S::Query), false, false),
        (S::OpenRequest, 5) | (S::FetchRequest, 5) => (K::Var(u32::MAX.into()), false, false),
        (S::FetchRequest, 2) | (S::CloseRequest, 2) => (K::Message(S::Session), false, false),
        (S::FetchRequest, 4) => (K::Message(S::Cursor), false, false),
        (S::QualifiedElement, 1 | 2) => (K::Message(S::Entity), false, true),
        (S::Path, 1) => (K::Message(S::QualifiedElement), true, false),
        (S::SelectedProperty, 1) => (K::Bytes, false, false),
        (S::SelectedProperty, 2) => (K::Message(S::Scalar), true, false),
        (S::PropertyMap, 1) | (S::ValueRow, 1) => (K::Message(S::QualifiedElement), false, false),
        (S::PropertyMap, 2) => (K::Message(S::SelectedProperty), true, false),
        (S::ValueRow, 2) => (K::Message(S::Scalar), false, false),
        (S::Row, 1) => (K::Message(S::QualifiedElement), false, true),
        (S::Row, 2) => (K::Message(S::Path), false, true),
        (S::Row, 3) => (K::Var(u64::MAX), false, true),
        (S::Row, 4) => (K::Message(S::PropertyMap), false, true),
        (S::Row, 5) => (K::Message(S::ValueRow), false, true),
        (S::Page, 1) => (K::Message(S::Row), true, false),
        (S::Page, 2) => (K::Var(2), false, false),
        (S::Page, 3) => (K::Message(S::Cursor), false, false),
        (S::Page, 4 | 5) => (K::Var(u32::MAX.into()), false, false),
        (S::OpenResponse, 1) | (S::FetchResponse, 1) | (S::CloseResponse, 1) => {
            (K::Message(S::Session), false, false)
        }
        (S::OpenResponse, 2) | (S::FetchResponse, 2) => (K::Message(S::Query), false, false),
        (S::OpenResponse, 3) | (S::FetchResponse, 4) => (K::Var(u32::MAX.into()), false, false),
        (S::OpenResponse, 4) | (S::FetchResponse, 5) => (K::Message(S::Page), false, false),
        (S::FetchResponse, 3) => (K::Message(S::Cursor), false, false),
        (S::FixedOpenRequest, 1)
        | (S::FixedQueryRequest, 1)
        | (S::FixedPageRequest, 1)
        | (S::FixedCloseRequest, 1) => (K::Message(S::Context), false, false),
        (S::FixedOpenRequest, 2 | 3) => (K::Var(u64::MAX), false, false),
        (S::FixedQueryRequest, 2)
        | (S::FixedPageRequest, 2)
        | (S::FixedCloseRequest, 2)
        | (S::FixedOpenResponse, 1)
        | (S::FixedQueryResponse, 1)
        | (S::FixedPageResponse, 1)
        | (S::FixedCloseResponse, 1) => (K::Message(S::Session), false, false),
        (S::FixedQueryRequest, 3)
        | (S::FixedPageRequest, 3)
        | (S::FixedQueryResponse, 2)
        | (S::FixedPageResponse, 2) => (K::Message(S::Query), false, false),
        (S::FixedPageRequest, 4) | (S::FixedPageResponse, 3) => {
            (K::Message(S::Cursor), false, false)
        }
        (S::FixedPageRequest, 5) | (S::FixedPageResponse, 4) => {
            (K::Var(u32::MAX.into()), false, false)
        }
        (S::FixedPageResponse, 5) => (K::Message(S::Page), false, false),
        (S::FixedQueryResponse, 3) => (K::Message(S::QueryData), false, false),
        (S::QueryData, 1) => (K::Message(S::Row), true, false),
        (S::QueryData, 2) => (K::Var(2), false, false),
        _ => return None,
    };
    Some(Field {
        kind,
        repeated,
        oneof,
    })
}
struct Budget {
    fields: usize,
    messages: usize,
    batch_ids: usize,
}
fn var(bytes: &[u8], at: &mut usize) -> Result<u64, Status> {
    let mut value = 0u64;
    for i in 0..10 {
        let b = *bytes.get(*at).ok_or_else(bad)?;
        *at += 1;
        if i == 9 && b > 1 {
            return Err(bad());
        }
        value |= u64::from(b & 127) << (i * 7);
        if b < 128 {
            return Ok(value);
        }
    }
    Err(bad())
}
fn delimited_end(bytes: &[u8], at: &mut usize) -> Result<usize, Status> {
    let len = usize::try_from(var(bytes, at)?).map_err(|_| bad())?;
    at.checked_add(len)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(bad)
}
fn scan_id(bytes: &[u8], at: &mut usize, remaining: &mut usize) -> Result<(), Status> {
    *remaining = remaining.checked_sub(1).ok_or_else(limit)?;
    var(bytes, at).map(|_| ())
}
fn scan(schema: Schema, bytes: &[u8], depth: usize, budget: &mut Budget) -> Result<(), Status> {
    if depth > 16 {
        return Err(limit());
    }
    budget.messages = budget.messages.checked_sub(1).ok_or_else(limit)?;
    let mut at = 0;
    let mut seen = 0u64;
    let mut oneof = false;
    let mut job_phase = 0;
    let mut members = 0usize;
    let mut batch_rows = 0usize;
    let mut remaining_ids = if matches!(schema, Schema::ProjectionRow | Schema::BatchValue) {
        velagraph::ordered_projection::MAX_ROW_ENTRIES
    } else if matches!(schema, Schema::BatchRequest) {
        MAX_OBSERVED_ROWS
    } else {
        32
    };
    let mut steps = 0usize;
    while at < bytes.len() {
        budget.fields = budget.fields.checked_sub(1).ok_or_else(limit)?;
        let key = var(bytes, &mut at)?;
        let tag = u32::try_from(key >> 3).map_err(|_| bad())?;
        let wire = key & 7;
        let field = field(schema, tag).ok_or_else(bad)?;
        if matches!(schema, Schema::BatchRows) {
            batch_rows += 1;
            if batch_rows > MAX_OBSERVED_ROWS {
                return Err(limit());
            }
        }
        if matches!(schema, Schema::Binding) && tag == 5 {
            members += 1;
            if members > d2_raft::transaction_decisions::MAX_PARTICIPANTS {
                return Err(limit());
            }
        }
        if matches!(
            schema,
            Schema::ConditionalPatchBatch | Schema::ConditionalMixedBatch
        ) {
            batch_rows += 1;
            if batch_rows > crate::managed_graph::MAX_PROPERTY_PATCH_ROWS {
                return Err(limit());
            }
        }
        if matches!(schema, Schema::GraphTraversal) && tag == 4 {
            steps += 1;
            if steps > 4 {
                return Err(limit());
            }
        }
        let bit = 1u64.checked_shl(tag).ok_or_else(bad)?;
        if !field.repeated && seen & bit != 0 {
            return Err(bad());
        }
        seen |= bit;
        if field.oneof {
            if oneof {
                return Err(bad());
            }
            oneof = true;
        }
        match field.kind {
            Kind::Ids => {
                // All occurrences share one element budget, including mixed encodings.
                let before = remaining_ids;
                match wire {
                    0 => scan_id(bytes, &mut at, &mut remaining_ids)?,
                    2 => {
                        let end = delimited_end(bytes, &mut at)?;
                        while at < end {
                            scan_id(&bytes[..end], &mut at, &mut remaining_ids)?;
                        }
                    }
                    _ => return Err(bad()),
                }
                if matches!(schema, Schema::BatchValue) {
                    budget.batch_ids = budget
                        .batch_ids
                        .checked_sub(before - remaining_ids)
                        .ok_or_else(limit)?;
                }
            }
            Kind::Var(max) => {
                if wire != 0 {
                    return Err(bad());
                }
                let value = var(bytes, &mut at)?;
                if value > max
                    || (matches!(schema, Schema::JobStatus) && matches!(tag, 1 | 4) && value == 0)
                {
                    return Err(bad());
                }
                if matches!(schema, Schema::JobStatus) && tag == 1 {
                    job_phase = value;
                }
            }
            Kind::Fixed64 => {
                if wire != 1 {
                    return Err(bad());
                }
                at = at
                    .checked_add(8)
                    .filter(|n| *n <= bytes.len())
                    .ok_or_else(bad)?;
            }
            Kind::Bytes | Kind::Message(_) => {
                if wire != 2 {
                    return Err(bad());
                }
                let end = delimited_end(bytes, &mut at)?;
                let len = end - at;
                if matches!(schema, Schema::GraphHop) && len > 64 {
                    return Err(limit());
                }
                let exact_width = match (schema, tag) {
                    (Schema::ProjectionTarget, 4)
                    | (Schema::CallIdentity, 1)
                    | (Schema::Binding, 2)
                    | (Schema::BindingMember, 3)
                    | (Schema::JobHandle, 1)
                    | (Schema::JobStartRequest, 2)
                    | (Schema::JobStartResponse, 1) => Some(16),
                    (Schema::JobHandle, 2) | (Schema::JobCursor, 1) => Some(32),
                    _ => None,
                };
                if exact_width.is_some_and(|width| len != width) {
                    return Err(bad());
                }
                if matches!(schema, Schema::RpcAny)
                    && tag == 1
                    && &bytes[at..end] != super::ERROR_TYPE_URL.as_bytes()
                {
                    return Err(bad());
                }
                if matches!(schema, Schema::RpcStatus) && tag == 2 && len > 128 {
                    return Err(limit());
                }
                if let Kind::Message(child) = field.kind {
                    scan(child, &bytes[at..end], depth + 1, budget)?;
                }
                at = end;
            }
        }
    }
    let required = match schema {
        Schema::ProjectionTarget => 0b111_1110,
        Schema::BatchRequest | Schema::ProjectionRequest => 0b11_1110,
        Schema::ProjectionResponse | Schema::BatchResponse | Schema::BatchRows => 1 << 1,

        Schema::RpcStatus => (1 << 1) | (1 << 2) | (1 << 3),
        Schema::RpcAny => (1 << 1) | (1 << 2),
        Schema::ErrorDetail => 1 << 1,
        Schema::CallIdentity
        | Schema::JobHandle
        | Schema::JobStartResponse
        | Schema::JobGetRequest
        | Schema::JobCancelRequest
        | Schema::JobStatusResponse
        | Schema::JobRenewRequest => (1 << 1) | (1 << 2),
        Schema::JobCursor | Schema::JobRenewResponse => 1 << 1,
        Schema::JobStatus => 1 << 1,
        Schema::JobStartRequest => (1 << 1) | (1 << 2) | (1 << 4) | (1 << 6),
        Schema::JobFetchRequest => (1 << 1) | (1 << 2) | (1 << 3),
        Schema::JobFetchResponse => (1 << 1) | (1 << 2) | (1 << 6),
        _ => 0,
    };
    if seen & required != required {
        return Err(bad());
    }
    if matches!(schema, Schema::JobStatus) {
        let version_and_total = (1 << 2) | (1 << 3);
        let failure = 1 << 4;
        let valid = match job_phase {
            1..=3 => seen & (version_and_total | failure) == 0,
            4 => seen & version_and_total == version_and_total && seen & failure == 0,
            5..=7 => seen & version_and_total == 0,
            _ => false,
        };
        if !valid {
            return Err(bad());
        }
    }
    if matches!(
        schema,
        Schema::Scalar
            | Schema::Condition
            | Schema::Mutation
            | Schema::ReadSelector
            | Schema::QualifiedElement
            | Schema::Row
            | Schema::WriteResponse
            | Schema::ProjectionResponse
            | Schema::BatchResponse
            | Schema::BatchRow
    ) && !oneof
    {
        return Err(bad());
    }
    Ok(())
}
macro_rules! message {
    ($t:ident,$req:expr) => {
        impl BoundedMessage for pb::$t {
            fn schema() -> Schema {
                Schema::$t
            }
            fn request() -> bool {
                $req
            }
        }
    };
}
impl BoundedMessage for super::RpcStatus {
    fn schema() -> Schema {
        Schema::RpcStatus
    }
    fn request() -> bool {
        false
    }
}
message!(ErrorDetail, false);
message!(WriteRequest, true);
message!(OpenRequest, true);
message!(FetchRequest, true);
message!(CloseRequest, true);
message!(WriteResponse, false);
message!(OpenResponse, false);
message!(FetchResponse, false);
message!(CloseResponse, false);
message!(FixedOpenRequest, true);
message!(FixedQueryRequest, true);
message!(FixedPageRequest, true);
message!(FixedCloseRequest, true);
message!(FixedOpenResponse, false);
message!(FixedQueryResponse, false);
message!(FixedPageResponse, false);
message!(FixedCloseResponse, false);
message!(GraphExecuteRequest, true);
message!(GraphExecuteResponse, false);
impl BoundedMessage for crate::managed_gateway::projection_proto::ObserveBatchRequest {
    fn schema() -> Schema {
        Schema::BatchRequest
    }
    fn request() -> bool {
        true
    }
}
impl BoundedMessage for crate::managed_gateway::projection_proto::ObserveBatchResponse {
    fn schema() -> Schema {
        Schema::BatchResponse
    }
    fn request() -> bool {
        false
    }
}
impl BoundedMessage for crate::managed_gateway::projection_proto::ObserveRequest {
    fn schema() -> Schema {
        Schema::ProjectionRequest
    }
    fn request() -> bool {
        true
    }
}
impl BoundedMessage for crate::managed_gateway::projection_proto::ObserveResponse {
    fn schema() -> Schema {
        Schema::ProjectionResponse
    }
    fn request() -> bool {
        false
    }
}
message!(DirectoryVertexRequest, true);
message!(DirectoryVertexResponse, false);
message!(ReadinessRequest, true);
message!(ReadinessResponse, false);
message!(JobStartRequest, true);
message!(JobGetRequest, true);
message!(JobCancelRequest, true);
message!(JobRenewRequest, true);
message!(JobFetchRequest, true);
message!(JobStartResponse, false);
message!(JobStatusResponse, false);
message!(JobRenewResponse, false);
message!(JobFetchResponse, false);

#[cfg(test)]
mod tests {
    use super::*;
    fn graph_request(traversal: &[u8]) -> Vec<u8> {
        let mut bytes = vec![0x1a];
        prost::encoding::encode_varint(traversal.len() as u64, &mut bytes);
        bytes.extend_from_slice(traversal);
        bytes
    }
    #[test]
    fn graph_prescan_preserves_mixed_vertex_ids_and_accepts_exact_limit() {
        // Empty packed segment, packed [300, 0], unpacked 7, packed [300].
        let mixed = [0x1a, 0, 0x1a, 3, 0xac, 2, 0, 0x18, 7, 0x1a, 2, 0xac, 2];
        let mut full = vec![0x1a, 31];
        full.extend(0u8..31);
        full.extend([0x18, 31]);
        for (wire, ids) in [
            (mixed.as_slice(), vec![300, 0, 7, 300]),
            (&full, (0..32).collect()),
        ] {
            let bytes = graph_request(wire);
            let decoded =
                decode_checked::<pb::GraphExecuteRequest, _>(&mut bytes.as_slice()).unwrap();
            assert_eq!(decoded.traversal.unwrap().vertex_ids, ids);
        }
    }
    #[test]
    fn graph_prescan_bounds_collections_and_closed_instruction_schema() {
        let packed_33 = [vec![0x1a, 33], vec![0; 33]].concat();
        let mixed_33 = [vec![0x1a, 32], vec![0; 32], vec![0x18, 0]].concat();
        for (traversal, expected) in [
            (packed_33, tonic::Code::ResourceExhausted),
            (mixed_33, tonic::Code::ResourceExhausted),
            (vec![0x1a, 3, 1], tonic::Code::InvalidArgument),
            (vec![0x1a, 1, 0x80, 0x18, 1], tonic::Code::InvalidArgument),
            ([0x18, 0].repeat(33), tonic::Code::ResourceExhausted),
            ([0x22, 0].repeat(5), tonic::Code::ResourceExhausted),
            (vec![0x22, 2, 0x2a, 0], tonic::Code::InvalidArgument),
            (
                vec![0x22, 4, 0x0a, 0, 0x12, 0],
                tonic::Code::InvalidArgument,
            ),
        ] {
            let bytes = graph_request(&traversal);
            let before = DECODES.with(|n| n.get());
            let error =
                decode_checked::<pb::GraphExecuteRequest, _>(&mut bytes.as_slice()).unwrap_err();
            assert_eq!(error.code(), expected);
            assert_eq!(DECODES.with(|n| n.get()), before);
        }
    }
    #[test]
    fn projection_row_limit_is_shared_across_packed_and_unpacked_ids() {
        use velagraph::ordered_projection::MAX_ROW_ENTRIES;
        let mut row = vec![0x0a];
        prost::encoding::encode_varint((MAX_ROW_ENTRIES - 1) as u64, &mut row);
        row.resize(row.len() + MAX_ROW_ENTRIES - 1, 0);
        row.extend([0x08, 1]);
        let check = |bytes: &[u8]| {
            scan(
                Schema::ProjectionRow,
                bytes,
                0,
                &mut Budget {
                    batch_ids: MAX_OBSERVED_IDS,
                    fields: 8,
                    messages: 1,
                },
            )
        };
        check(&row).unwrap();
        row.extend([0x08, 2]);
        assert_eq!(
            check(&row).unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );
    }

    #[test]
    fn directory_request_rejects_ambiguous_ids_before_decode() {
        for mut bytes in [
            &[0x08, 1, 0x08, 2][..],
            &[0x10, 0, 0x10, 1],
            &[0x20, 1, 0x20, 2],
            &[0x22, 1, 1],
            &[0x28, 2],
            &[0x28, 0, 0x28, 1],
            &[0x30, 1],
        ] {
            let before = DECODES.with(|n| n.get());
            let error = decode_checked::<pb::DirectoryVertexRequest, _>(&mut bytes).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(DECODES.with(|n| n.get()), before);
        }
    }
    #[test]
    fn readiness_prescan_rejects_unknown_and_duplicate_fields() {
        let request = pb::ReadinessRequest {
            context: Some(pb::Context {
                version: 1,
                timeout_millis: 100,
                identity: None,
            }),
        }
        .encode_to_vec();
        assert!(validate_bytes::<pb::ReadinessRequest>(&request).is_ok());
        let mut duplicate = request.clone();
        duplicate.extend_from_slice(&request);
        assert!(validate_bytes::<pb::ReadinessRequest>(&duplicate).is_err());
        let mut unknown = request;
        unknown.extend_from_slice(&[0x10, 1]);
        assert!(validate_bytes::<pb::ReadinessRequest>(&unknown).is_err());
        // Version zero is a valid certified version and uses protobuf omission.
        let response = pb::ReadinessResponse {
            version: 0,
            identity: None,
        };
        assert!(validate_bytes::<pb::ReadinessResponse>(&response.encode_to_vec()).is_ok());
        assert!(validate_bytes::<pb::ReadinessResponse>(&[0x08, 1, 0x08, 2]).is_err());
    }
    fn job_handle() -> pb::JobHandle {
        pb::JobHandle {
            incarnation: vec![1; 16],
            token: vec![2; 32],
        }
    }
    fn job_start() -> pb::JobStartRequest {
        pb::JobStartRequest {
            context: Some(pb::Context {
                identity: None,
                version: 1,
                timeout_millis: 50,
            }),
            operation_id: vec![3; 16],
            version: Some(0),
            query: Some(pb::Query {
                partition: 7,
                text: "g.V(1)".into(),
            }),
            page_size: 1,
            policy: Some(pb::JobPolicy {
                idle_millis: 1000,
                execution_millis: 1000,
                lifetime_millis: 2000,
            }),
        }
    }
    fn checked<T: BoundedMessage + Message + Default + std::fmt::Debug + PartialEq>(message: T) {
        let bytes = message.encode_to_vec();
        assert_eq!(
            decode_checked::<T, _>(&mut bytes.as_slice()).unwrap(),
            message
        );
        // Unknown fields and duplicate required messages must fail before prost.
        let mut unknown = bytes;
        unknown.extend_from_slice(&[120, 1]);
        let before = DECODES.with(|n| n.get());
        assert!(decode_checked::<T, _>(&mut unknown.as_slice()).is_err());
        assert_eq!(DECODES.with(|n| n.get()), before);
    }
    fn rejected<T: BoundedMessage + Message + Default>(message: T) {
        let bytes = message.encode_to_vec();
        let before = DECODES.with(|n| n.get());
        assert!(decode_checked::<T, _>(&mut bytes.as_slice()).is_err());
        assert_eq!(DECODES.with(|n| n.get()), before);
    }
    #[test]
    fn job_messages_roundtrip_and_reject_unknown_before_prost() {
        for version in [None, Some(0), Some(u64::MAX)] {
            let mut start = job_start();
            start.version = version;
            checked(start);
        }
        checked(pb::JobStartResponse {
            identity: None,
            operation_id: vec![3; 16],
            job: Some(job_handle()),
        });
        checked(pb::JobGetRequest {
            context: job_start().context,
            job: Some(job_handle()),
        });
        checked(pb::JobCancelRequest {
            context: job_start().context,
            job: Some(job_handle()),
        });
        checked(pb::JobRenewRequest {
            context: job_start().context,
            job: Some(job_handle()),
            expected_generation: u64::MAX,
        });
        checked(pb::JobRenewResponse {
            identity: None,
            job: Some(job_handle()),
            generation: u64::MAX,
            remaining_millis: 1,
        });
        for cursor in [None, Some(pb::Cursor { token: vec![4; 32] })] {
            checked(pb::JobFetchRequest {
                context: job_start().context,
                job: Some(job_handle()),
                query: job_start().query,
                cursor: cursor.clone(),
                page_size: 1,
            });
            checked(pb::JobFetchResponse {
                identity: None,
                job: Some(job_handle()),
                query: job_start().query,
                cursor,
                page_size: 1,
                version: 0,
                page: Some(pb::Page {
                    rows: vec![],
                    completeness: 1,
                    next: None,
                    offset: 0,
                    total: 0,
                }),
            });
        }
        for phase in 1..=7 {
            let ready = phase == 4;
            checked(pb::JobStatusResponse {
                identity: None,
                job: Some(job_handle()),
                status: Some(pb::JobStatus {
                    phase,
                    version: ready.then_some(0),
                    total: ready.then_some(0),
                    failure: None,
                }),
            });
        }
        for failure in 1..=16 {
            checked(pb::JobStatusResponse {
                identity: None,
                job: Some(job_handle()),
                status: Some(pb::JobStatus {
                    phase: 7,
                    version: None,
                    total: None,
                    failure: Some(failure),
                }),
            });
        }
    }
    #[test]
    fn job_required_fields_tokens_and_duplicates_fail_before_prost() {
        let mut start = job_start();
        start.policy = None;
        rejected(start);
        let mut start = job_start();
        start.query = None;
        rejected(start);
        let mut start = job_start();
        start.context = None;
        rejected(start);
        for len in [0, 15, 17] {
            let mut start = job_start();
            start.operation_id = vec![3; len];
            rejected(start);
        }
        for len in [0, 31, 33] {
            let mut handle = job_handle();
            handle.token = vec![2; len];
            rejected(pb::JobGetRequest {
                context: job_start().context,
                job: Some(handle),
            });
        }
        for len in [0, 15, 17] {
            let mut handle = job_handle();
            handle.incarnation = vec![1; len];
            rejected(pb::JobGetRequest {
                context: job_start().context,
                job: Some(handle),
            });
        }
        rejected(pb::JobGetRequest {
            context: job_start().context,
            job: None,
        });
        rejected(pb::JobStatusResponse {
            identity: None,
            job: Some(job_handle()),
            status: None,
        });
        rejected(pb::JobFetchRequest {
            context: job_start().context,
            job: Some(job_handle()),
            query: job_start().query,
            cursor: Some(pb::Cursor { token: vec![] }),
            page_size: 1,
        });
        rejected(pb::JobFetchResponse {
            identity: None,
            job: Some(job_handle()),
            query: job_start().query,
            cursor: None,
            page_size: 1,
            version: 0,
            page: Some(pb::Page {
                rows: vec![],
                completeness: 1,
                next: Some(pb::Cursor { token: vec![] }),
                offset: 0,
                total: 0,
            }),
        });
        let mut bytes = job_start().encode_to_vec();
        bytes.extend_from_slice(&[24, 0]); // repeated optional exact V=0
        let before = DECODES.with(|n| n.get());
        assert!(decode_checked::<pb::JobStartRequest, _>(&mut bytes.as_slice()).is_err());
        assert_eq!(DECODES.with(|n| n.get()), before);
    }
    #[test]
    fn job_status_invalid_combinations_fail_before_prost() {
        for status in [
            pb::JobStatus {
                phase: 0,
                version: None,
                total: None,
                failure: None,
            },
            pb::JobStatus {
                phase: 8,
                version: None,
                total: None,
                failure: None,
            },
            pb::JobStatus {
                phase: 4,
                version: None,
                total: Some(0),
                failure: None,
            },
            pb::JobStatus {
                phase: 4,
                version: Some(0),
                total: None,
                failure: None,
            },
            pb::JobStatus {
                phase: 4,
                version: Some(0),
                total: Some(0),
                failure: Some(1),
            },
            pb::JobStatus {
                phase: 4,
                version: Some(0),
                total: Some(10001),
                failure: None,
            },
            pb::JobStatus {
                phase: 2,
                version: Some(0),
                total: None,
                failure: None,
            },
            pb::JobStatus {
                phase: 3,
                version: None,
                total: None,
                failure: Some(1),
            },
            pb::JobStatus {
                phase: 7,
                version: Some(0),
                total: None,
                failure: Some(1),
            },
            pb::JobStatus {
                phase: 7,
                version: None,
                total: None,
                failure: Some(0),
            },
            pb::JobStatus {
                phase: 7,
                version: None,
                total: None,
                failure: Some(17),
            },
        ] {
            rejected(pb::JobStatusResponse {
                identity: None,
                job: Some(job_handle()),
                status: Some(status),
            });
        }
    }
    #[test]
    fn fixed_requests_are_prescanned_and_preserve_optional_zero() {
        for bytes in [vec![10, 0, 10, 0], vec![120, 1], vec![16, 0, 16, 1]] {
            let before = DECODES.with(|n| n.get());
            assert!(decode_checked::<pb::FixedOpenRequest, _>(&mut bytes.as_slice()).is_err());
            assert_eq!(DECODES.with(|n| n.get()), before);
        }
        for version in [None, Some(0), Some(u64::MAX)] {
            let r = pb::FixedOpenRequest {
                context: Some(pb::Context {
                    identity: None,
                    version: 1,
                    timeout_millis: 50,
                }),
                version,
                ttl_millis: 500,
            };
            let bytes = r.encode_to_vec();
            assert_eq!(
                decode_checked::<pb::FixedOpenRequest, _>(&mut bytes.as_slice()).unwrap(),
                r
            );
        }
        let bytes = [18, 4, 10, 0, 10, 0]; // duplicate incarnation inside fixed session
        let before = DECODES.with(|n| n.get());
        assert!(decode_checked::<pb::FixedQueryRequest, _>(&mut bytes.as_slice()).is_err());
        assert_eq!(DECODES.with(|n| n.get()), before);
    }
    #[test]
    fn duplicate_unknown_and_oneof_fail_before_prost() {
        for bytes in [vec![10, 0, 10, 0], vec![120, 1], vec![18, 4, 10, 0, 16, 0]] {
            let before = DECODES.with(|n| n.get());
            assert!(decode_checked::<pb::OpenRequest, _>(&mut bytes.as_slice()).is_err());
            assert_eq!(DECODES.with(|n| n.get()), before);
        }
    }
    #[test]
    fn valid_exact_zero_roundtrip() {
        let r = pb::OpenRequest {
            profile: None,
            context: Some(pb::Context {
                identity: None,
                version: 1,
                timeout_millis: 50,
            }),
            read: Some(pb::ReadSelector {
                kind: Some(pb::read_selector::Kind::Exact(0)),
            }),
            ttl_millis: 500,
            query: Some(pb::Query {
                partition: 7,
                text: "g.V(1)".into(),
            }),
            page_size: 1,
        };
        let b = r.encode_to_vec();
        assert_eq!(
            decode_checked::<pb::OpenRequest, _>(&mut b.as_slice()).unwrap(),
            r
        );
    }
    #[test]
    fn byte_limit_before_prost() {
        let bytes = vec![0; 65537];
        let before = DECODES.with(|n| n.get());
        assert_eq!(
            decode_checked::<pb::WriteRequest, _>(&mut bytes.as_slice())
                .unwrap_err()
                .code(),
            tonic::Code::ResourceExhausted
        );
        assert_eq!(DECODES.with(|n| n.get()), before);
    }
    #[test]
    fn fifth_conditional_row_is_rejected_before_prost() {
        use pb::mutation::Kind;
        let rows = vec![pb::ConditionalPatch::default(); 5];
        for kind in [
            Kind::PatchVerticesIf(pb::ConditionalVertexBatch { rows: rows.clone() }),
            Kind::PatchMixedIf(pb::ConditionalMixedBatch {
                vertices: rows[..2].to_vec(),
                edges: rows[2..].to_vec(),
            }),
            Kind::PatchEdgesIf(pb::ConditionalEdgeBatch { rows }),
        ] {
            let request = pb::WriteRequest {
                mutation: Some(pb::Mutation { kind: Some(kind) }),
                ..Default::default()
            };
            let bytes = request.encode_to_vec();
            let before = DECODES.with(|n| n.get());
            assert_eq!(
                decode_checked::<pb::WriteRequest, _>(&mut bytes.as_slice())
                    .unwrap_err()
                    .code(),
                tonic::Code::ResourceExhausted
            );
            assert_eq!(DECODES.with(|n| n.get()), before);
        }
    }

    #[test]
    fn structural_budget_before_allocation() {
        // A legal repeated empty label has nonzero Vec/String overhead. Reject
        // the field-count attack without allocating one Rust String per label.
        let body = [18u8, 0].repeat(32768);
        let mut budget = Budget {
            batch_ids: MAX_OBSERVED_IDS,
            fields: 100,
            messages: 100,
        };
        assert_eq!(
            scan(Schema::Vertex, &body, 0, &mut budget)
                .unwrap_err()
                .code(),
            tonic::Code::ResourceExhausted
        );
    }
    #[test]
    fn identified_context_prescan_rejects_duplicate_nonce_and_member_overflow() {
        fn check(schema: Schema, bytes: &[u8]) -> Result<(), Status> {
            scan(
                schema,
                bytes,
                0,
                &mut Budget {
                    batch_ids: MAX_OBSERVED_IDS,
                    fields: 32768,
                    messages: 16384,
                },
            )
        }
        let mut identity = vec![0x0a, 16];
        identity.extend([1; 16]);
        identity.extend([0x12, 0]);
        assert!(check(Schema::CallIdentity, &identity).is_ok());
        let mut duplicate = identity.clone();
        duplicate.extend([0x0a, 16]);
        duplicate.extend([2; 16]);
        assert!(check(Schema::CallIdentity, &duplicate).is_err());
        assert!(check(Schema::CallIdentity, &[0x0a, 1, 1, 0x12, 0]).is_err());
        let member = [0x2a, 0];
        let mut binding = member.repeat(d2_raft::transaction_decisions::MAX_PARTICIPANTS);
        assert!(check(Schema::Binding, &binding).is_ok());
        binding.extend(member);
        assert_eq!(
            check(Schema::Binding, &binding).unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );
        let mut response = vec![0x0a, 0, 0xfa, 1, identity.len() as u8];
        response.extend(&identity);
        assert!(check(Schema::FixedOpenResponse, &response).is_ok());
        response.extend([0xfa, 1, identity.len() as u8]);
        response.extend(identity);
        assert!(check(Schema::FixedOpenResponse, &response).is_err());
    }
}
