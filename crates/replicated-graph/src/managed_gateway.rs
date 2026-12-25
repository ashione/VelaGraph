//! Experimental typed gRPC over trusted, pinned local or remote Raft nodes.
//! Standard Gremlin text reads and typed managed writes do not enable the older
//! remote Global Gremlin API, authenticated access, multi-host Raft placement,
//! discovery, or a durable read lease.
use crate::managed_graph::{self, GraphCohort, GraphSnapshot, Outcome, Plan};
pub use crate::managed_graph::{PropertyCondition, PropertyConditions};
use crate::managed_submission_timing::{self as timing, Attempt, Completion, Phase};
use crate::remote::query::{QueryCompleteness, QueryFailure, QueryRow};
use d2_raft::{
    cohort_reads,
    managed_rpc::{Client, NodeRef},
    participant_writes::Authority,
    transaction_decisions::Cohort,
    versioned_reads::{ReadLimit, Target},
    NodeHandle,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use velagraph::{
    experimental_graph::{CrossEdge, EdgePropertyPatch, EdgeRef, VertexPropertyPatch, VertexRef},
    Value, Vertex,
};
#[path = "managed_gateway_http.rs"]
mod http;
#[path = "managed_gateway_http_codec.rs"]
mod http_codec;
#[path = "managed_gateway_invocation.rs"]
mod invocation;
pub use http::HttpService;
#[path = "managed_gateway_grpc.rs"]
mod grpc;
#[path = "managed_gateway_grpc_codec.rs"]
mod grpc_codec;
#[path = "managed_gateway_projection_proto.rs"]
pub mod projection_proto;
/// Typed versioned public managed gRPC messages and generated clients.
#[path = "managed_gateway_public_proto.rs"]
pub mod public_proto;

/// Optional host-owned read bindings for a loopback managed gRPC listener.
#[derive(Default)]
pub struct GrpcReadServices {
    pub directory: Option<Arc<crate::routing::directory::GraphDirectory>>,
    pub projection: Option<Arc<crate::routing::projection::ProjectionBinding>>,
}
pub use grpc::projection::published_batch_graph_version;
pub use grpc::GrpcService;
/// Decode and validate the standard rich gRPC error envelope for this public API.
/// Transport errors without application details are not evidence of an aborted write.
pub fn decode_grpc_error_detail(status: &tonic::Status) -> Result<public_proto::ErrorDetail> {
    grpc_codec::decode_error_detail(status)
}

#[path = "managed_gateway_grpc_client.rs"]
mod grpc_client;
pub use grpc_client::GatewayClient;
#[path = "managed_gateway_progress.rs"]
mod progress;
pub use progress::VertexBatchObservation;
#[path = "managed_gateway_jobs.rs"]
mod jobs;
#[path = "managed_gateway_local.rs"]
mod local;
pub use jobs::{JobGrant, JobHandle, JobPhase, JobPolicy, JobStatus};
#[path = "managed_query_lifecycle.rs"]
mod lifecycle;
#[path = "managed_gateway_pages.rs"]
mod pages;
#[path = "managed_gateway_query.rs"]
mod query;
#[path = "managed_gateway_read_selection.rs"]
mod read_selection;
pub use crate::remote::distributed::fixed::LocalReadProfile;
pub use local::{LocalGraphRoute, LocalSession};
pub use pages::{PageCursor, QueryPage, MAX_PAGE_SIZE};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
#[cfg(test)]
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{watch, OwnedSemaphorePermit, Semaphore},
    task::{JoinHandle, JoinSet},
};

// Adapter-local admission fence. The first drain fixes an absolute bound;
// repeated calls cannot reopen admission or extend the grace period.
#[derive(Default)]
struct Drain {
    end: Mutex<Option<Instant>>,
}
impl Drain {
    fn begin(&self, grace: Duration) -> Result<()> {
        check_deadline(grace)?;
        let mut end = self.end.lock().unwrap();
        let proposed = Instant::now() + grace;
        *end = Some(end.unwrap_or(proposed));
        Ok(())
    }
    fn end(&self) -> Option<Instant> {
        *self.end.lock().unwrap()
    }
    fn admitting(&self) -> bool {
        self.end().is_none()
    }
}

pub const MAX_REQUEST_BYTES: usize = 64 * 1024;
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub const MAX_CONNECTIONS: usize = 8;
pub const MAX_SESSIONS: usize = 4;
/// Maximum configurable fixed-version shard lanes per query. This is bounded by
/// admission and staged-fragment budgets, independently of cohort membership.
pub const MAX_LOCAL_QUERY_PARALLELISM: usize = 8;
/// Every materialization reserves both retained payload copies, including write
/// preparation snapshots and expired sessions still held by an active worker.
pub const SNAPSHOT_CHARGE: usize = 4 * 1024 * 1024;
/// Logical reservation for one immutable result, its bounded cursor registry,
/// query identity, and transient page/encoding copies. This is not an RSS bound.
pub const RESULT_CHARGE: usize = 4 * 1024 * 1024;
pub const SESSION_CHARGE: usize = SNAPSHOT_CHARGE + RESULT_CHARGE;
pub const MAX_RETAINED_BYTES: usize = MAX_SESSIONS * SESSION_CHARGE;
pub const MAX_TTL: Duration = Duration::from_secs(60);
pub const MAX_DEADLINE: Duration = Duration::from_secs(60);
const VERSION: u32 = 1;
static CLIENT_ADMISSION: Semaphore = Semaphore::const_new(MAX_CONNECTIONS);

/// Stable fail-closed transport and application errors. Unknown never means Abort.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(deny_unknown_fields)]
pub enum Error {
    #[error("invalid managed gateway protocol")]
    Protocol,
    #[error("query job is not ready or has a pending lease round")]
    JobBusy,
    #[error("Gremlin query rejected: {0}")]
    Query(QueryFailure),
    #[error("binding, version, or request identity mismatch")]
    Identity,
    #[error("managed gateway resource limit exceeded")]
    Capacity,
    #[error("request rejected; an admitted request may remain pending, inspect or explicitly abort the same identity")]
    Rejected,
    #[error("property precondition did not match; this attempt did not admit a candidate, not a durable Abort")]
    PreconditionFailed,
    #[error("outcome unknown; retry or inspect the same external identity and command")]
    Unknown,
    #[error("session closed, expired, or from another gateway incarnation")]
    SessionUnavailable,
    #[error("unknown graph")]
    UnknownGraph,
}
pub type Result<T> = std::result::Result<T, Error>;
impl From<managed_graph::Error> for Error {
    fn from(e: managed_graph::Error) -> Self {
        match e {
            managed_graph::Error::Identity => Self::Identity,
            managed_graph::Error::Uncertain => Self::Unknown,
            managed_graph::Error::Capacity => Self::Capacity,
            managed_graph::Error::InvalidConditions => Self::Protocol,
            managed_graph::Error::PreconditionFailed => Self::PreconditionFailed,
            managed_graph::Error::Snapshot(cohort_reads::Error::Unavailable) => Self::Unknown,
            managed_graph::Error::Snapshot(cohort_reads::Error::Expired) => {
                Self::SessionUnavailable
            }
            managed_graph::Error::Snapshot(cohort_reads::Error::Capacity) => Self::Capacity,
            _ => Self::Rejected,
        }
    }
}
/// Exact expected fixed-cohort contract. Partition numbers equal shard numbers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub authority: Authority,
    pub cohort: Cohort,
    pub mapping: Mapping,
}
/// The sole supported persistent partition-routing contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Mapping {
    PartitionEqualsShardV1,
}
/// Partition-qualified point identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entity {
    pub partition: u32,
    pub id: u64,
}
impl Entity {
    fn vertex(self) -> VertexRef {
        VertexRef {
            partition: self.partition,
            id: self.id,
        }
    }
    fn edge(self) -> EdgeRef {
        EdgeRef {
            partition: self.partition,
            id: self.id,
        }
    }
}
/// Strict wire representation of a graph vertex.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VertexData {
    pub id: u64,
    pub labels: Vec<String>,
    pub properties: BTreeMap<String, Value>,
}
impl From<Vertex> for VertexData {
    fn from(v: Vertex) -> Self {
        Self {
            id: v.id,
            labels: v.labels,
            properties: v.properties,
        }
    }
}
/// Strict wire representation of a directed canonical edge.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeData {
    pub id: u64,
    pub from: Entity,
    pub to: Entity,
    pub label: String,
    pub properties: BTreeMap<String, Value>,
}
impl EdgeData {
    fn graph(&self) -> CrossEdge {
        CrossEdge {
            id: self.id,
            from: self.from.vertex(),
            to: self.to.vertex(),
            label: self.label.clone(),
            properties: self.properties.clone(),
        }
    }
}
impl From<CrossEdge> for EdgeData {
    fn from(e: CrossEdge) -> Self {
        Self {
            id: e.id,
            from: Entity {
                partition: e.from.partition,
                id: e.from.id,
            },
            to: Entity {
                partition: e.to.partition,
                id: e.to.id,
            },
            label: e.label,
            properties: e.properties,
        }
    }
}
/// Property-only change; Null stores a value, while remove deletes the key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Patch {
    pub set: BTreeMap<String, Value>,
    pub remove: BTreeSet<String>,
}
/// One guarded row in a same-partition property batch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConditionalVertexPatch {
    pub vertex: Entity,
    pub conditions: PropertyConditions,
    pub patch: Patch,
}

/// One guarded row in a same-partition property batch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConditionalEdgePatch {
    pub edge: Entity,
    pub conditions: PropertyConditions,
    pub patch: Patch,
}

/// No raw Plan, keys, routing list, or participant list is accepted remotely.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Mutation {
    CreateVertex {
        partition: u32,
        vertex: VertexData,
    },
    CreateEdge {
        edge: EdgeData,
    },
    PatchVertex {
        vertex: Entity,
        patch: Patch,
    },
    PatchEdge {
        edge: Entity,
        patch: Patch,
    },
    PatchVertexIf {
        vertex: Entity,
        conditions: PropertyConditions,
        patch: Patch,
    },
    PatchEdgeIf {
        edge: Entity,
        conditions: PropertyConditions,
        patch: Patch,
    },
    PatchVerticesIf {
        rows: Vec<ConditionalVertexPatch>,
    },
    PatchEdgesIf {
        rows: Vec<ConditionalEdgePatch>,
    },
    /// One guarded update of existing vertices and edges on one partition.
    PatchMixedIf {
        vertices: Vec<ConditionalVertexPatch>,
        edges: Vec<ConditionalEdgePatch>,
    },
    DeleteEdge {
        edge: Entity,
    },
    /// Delete the old relationship and create a distinct new identity at one V.
    ReplaceEdge {
        edge: Entity,
        replacement: EdgeData,
    },
}
impl Mutation {
    fn prepare(&self, snapshot: &GraphSnapshot) -> managed_graph::Result<Plan> {
        match self {
            Self::CreateVertex { partition, vertex } => snapshot.prepare_vertex(
                *partition,
                &Vertex {
                    id: vertex.id,
                    labels: vertex.labels.clone(),
                    properties: vertex.properties.clone(),
                },
            ),
            Self::CreateEdge { edge } => snapshot.prepare_edge(&edge.graph()),
            Self::PatchVertex { vertex, patch } => snapshot.prepare_vertex_properties(
                vertex.vertex(),
                &VertexPropertyPatch {
                    set: patch.set.clone(),
                    remove: patch.remove.clone(),
                },
            ),
            Self::PatchEdge { edge, patch } => snapshot.prepare_edge_properties(
                edge.edge(),
                &EdgePropertyPatch {
                    set: patch.set.clone(),
                    remove: patch.remove.clone(),
                },
            ),
            Self::PatchVerticesIf { rows } => prepare_patches(snapshot, rows, &[]),
            Self::PatchEdgesIf { rows } => prepare_patches(snapshot, &[], rows),
            Self::PatchMixedIf { vertices, edges } => prepare_patches(snapshot, vertices, edges),
            Self::DeleteEdge { edge } => snapshot.prepare_edge_delete(edge.edge()),
            Self::ReplaceEdge { edge, replacement } => {
                snapshot.prepare_edge_replace(edge.edge(), &replacement.graph())
            }
            Self::PatchVertexIf {
                vertex,
                conditions,
                patch,
            } => snapshot.prepare_vertex_properties_if(
                vertex.vertex(),
                conditions,
                &VertexPropertyPatch {
                    set: patch.set.clone(),
                    remove: patch.remove.clone(),
                },
            ),
            Self::PatchEdgeIf {
                edge,
                conditions,
                patch,
            } => snapshot.prepare_edge_properties_if(
                edge.edge(),
                conditions,
                &EdgePropertyPatch {
                    set: patch.set.clone(),
                    remove: patch.remove.clone(),
                },
            ),
        }
    }
    fn validate(&self) -> Result<()> {
        let values = match self {
            Self::CreateVertex { vertex, .. } => Some(&vertex.properties),
            Self::CreateEdge { edge } => Some(&edge.properties),
            Self::ReplaceEdge { replacement, .. } => Some(&replacement.properties),
            Self::PatchVertex { patch, .. }
            | Self::PatchEdge { patch, .. }
            | Self::PatchVertexIf { patch, .. }
            | Self::PatchEdgeIf { patch, .. } => Some(&patch.set),
            Self::PatchVerticesIf { rows } => {
                return validate_patch_rows(
                    rows.iter().map(|r| (&r.vertex, &r.conditions, &r.patch)),
                );
            }
            Self::PatchEdgesIf { rows } => {
                return validate_patch_rows(
                    rows.iter().map(|r| (&r.edge, &r.conditions, &r.patch)),
                );
            }
            Self::PatchMixedIf { vertices, edges } => {
                if vertices.len().saturating_add(edges.len())
                    > managed_graph::MAX_PROPERTY_PATCH_ROWS
                {
                    return Err(Error::Capacity);
                }
                // IDs are unique within each kind. Both groups must be nonempty.
                validate_patch_rows(
                    vertices
                        .iter()
                        .map(|r| (&r.vertex, &r.conditions, &r.patch)),
                )?;
                validate_patch_rows(edges.iter().map(|r| (&r.edge, &r.conditions, &r.patch)))?;
                if vertices[0].vertex.partition != edges[0].edge.partition {
                    return Err(Error::Protocol);
                }
                return Ok(());
            }
            Self::DeleteEdge { .. } => None,
        };
        if let Some(values) = values {
            validate_values(values)?;
        }
        if let Self::PatchVertexIf { conditions, .. } | Self::PatchEdgeIf { conditions, .. } = self
        {
            managed_graph::validate_property_conditions(conditions)?;
        }
        Ok(())
    }
}
fn prepare_patches(
    snapshot: &GraphSnapshot,
    vertices: &[ConditionalVertexPatch],
    edges: &[ConditionalEdgePatch],
) -> managed_graph::Result<Plan> {
    snapshot.prepare_property_patches_if(
        vertices.iter().map(|row| {
            (
                row.vertex.vertex(),
                &row.conditions,
                VertexPropertyPatch {
                    set: row.patch.set.clone(),
                    remove: row.patch.remove.clone(),
                },
            )
        }),
        edges.iter().map(|row| {
            (
                row.edge.edge(),
                &row.conditions,
                EdgePropertyPatch {
                    set: row.patch.set.clone(),
                    remove: row.patch.remove.clone(),
                },
            )
        }),
    )
}
fn validate_patch_rows<'a>(
    rows: impl ExactSizeIterator<Item = (&'a Entity, &'a PropertyConditions, &'a Patch)>,
) -> Result<()> {
    if rows.len() == 0 || rows.len() > managed_graph::MAX_PROPERTY_PATCH_ROWS {
        return Err(Error::Capacity);
    }
    let mut partition = None;
    let mut ids = BTreeSet::new();
    for (entity, conditions, patch) in rows {
        if partition
            .replace(entity.partition)
            .is_some_and(|p| p != entity.partition)
            || !ids.insert(entity.id)
        {
            return Err(Error::Protocol);
        }
        validate_values(&patch.set)?;
        managed_graph::validate_property_conditions(conditions)?;
    }
    Ok(())
}
fn validate_values(values: &BTreeMap<String, Value>) -> Result<()> {
    if values
        .values()
        .any(|v| matches!(v, Value::Real(f) if !f.is_finite()))
    {
        return Err(Error::Protocol);
    }
    Ok(())
}
/// JSON serialization of these fixed structs/enums/maps is the versioned
/// canonical encoding. Tagged Value preserves Integer(1) versus Real(1.0).
fn canonical(binding: &Binding, mutation: &Mutation) -> Result<Vec<u8>> {
    mutation.validate()?;
    encode(
        &("managed-graph-command-v1", binding, mutation),
        MAX_REQUEST_BYTES,
    )
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Write {
    pub external_id: [u8; 16],
    pub mutation: Mutation,
}

/// Application-owned progress on a dedicated, pre-existing vertex. The caller
/// owns the mapping, exclusive updates to the marker and source continuity.
/// These properties are ordinary graph data, not a system ingestion cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VertexBatchProgress {
    pub marker: Entity,
    pub dataset: String,
    pub generation: i64,
    pub expected_offset: i64,
    pub next_offset: i64,
}

impl VertexBatchProgress {
    /// Build one ordered conditional batch with the marker first and one to
    /// three distinct data vertices on its partition. Submit once and retain
    /// the exact Write for status or replay. Offsets need not be consecutive.
    pub fn into_write(
        self,
        external_id: [u8; 16],
        rows: Vec<ConditionalVertexPatch>,
    ) -> Result<Write> {
        self.build(external_id, rows, None)
    }

    /// Build one conditional property batch with the marker first, optional
    /// data vertices and at least one edge. The marker leaves three data
    /// slots in total. IDs must be distinct within each kind. The gateway
    /// also checks that each edge's target is on the marker's partition.
    /// Retain the exact write, including both row orders, for status or replay.
    pub fn into_mixed_write(
        self,
        external_id: [u8; 16],
        vertices: Vec<ConditionalVertexPatch>,
        edges: Vec<ConditionalEdgePatch>,
    ) -> Result<Write> {
        self.build(external_id, vertices, Some(edges))
    }

    fn validate_progress(&self) -> Result<()> {
        if self.dataset.is_empty()
            || self.generation < 0
            || self.expected_offset < 0
            || self.next_offset <= self.expected_offset
        {
            return Err(Error::Protocol);
        }
        Ok(())
    }

    fn build(
        self,
        external_id: [u8; 16],
        mut vertices: Vec<ConditionalVertexPatch>,
        edges: Option<Vec<ConditionalEdgePatch>>,
    ) -> Result<Write> {
        if external_id == [0; 16] {
            return Err(Error::Identity);
        }
        let count = vertices
            .len()
            .saturating_add(edges.as_ref().map_or(0, Vec::len));
        if count == 0
            || count >= managed_graph::MAX_PROPERTY_PATCH_ROWS
            || edges.as_ref().is_some_and(Vec::is_empty)
        {
            return Err(Error::Capacity);
        }
        self.validate_progress()?;
        let marker = ConditionalVertexPatch {
            vertex: self.marker,
            conditions: BTreeMap::from([
                (
                    "dataset".into(),
                    PropertyCondition::Value(Value::Text(self.dataset)),
                ),
                (
                    "generation".into(),
                    PropertyCondition::Value(Value::Integer(self.generation)),
                ),
                (
                    "source_offset".into(),
                    PropertyCondition::Value(Value::Integer(self.expected_offset)),
                ),
            ]),
            patch: Patch {
                set: BTreeMap::from([("source_offset".into(), Value::Integer(self.next_offset))]),
                remove: BTreeSet::new(),
            },
        };
        vertices.insert(0, marker);
        let mutation = match edges {
            None => Mutation::PatchVerticesIf { rows: vertices },
            Some(edges) => Mutation::PatchMixedIf { vertices, edges },
        };
        mutation.validate()?;
        Ok(Write {
            external_id,
            mutation,
        })
    }
}

/// Tokens are random and tied to this server lifetime; they are not credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Session {
    pub incarnation: [u8; 16],
    pub token: [u8; 32],
    pub version: u64,
}
/// Standard Gremlin text; partition locates explicit V/E starts. Traverse scans
/// use the complete fixed cohort, while still requiring a member partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub partition: u32,
    pub text: String,
}
/// The entire remote surface; no arbitrary plans or participant commands.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Operation {
    Submit(Write),
    Status(Write),
    Abort(Write),
    OpenSession {
        version: Option<u64>,
        ttl_millis: u64,
    },
    Read {
        session: Session,
        query: Query,
    },
    /// Bounded traversal over exactly the retained session snapshot.
    Traverse {
        session: Session,
        query: Query,
    },
    /// Replayable pages of one fully materialized bounded traversal.
    TraversePage {
        session: Session,
        query: Query,
        cursor: Option<PageCursor>,
        page_size: u16,
    },
    Close {
        session: Session,
    },
    /// Execute one bounded data-local query completely before returning Ready.
    OpenLocalQuery {
        version: Option<u64>,
        ttl_millis: u64,
        query: Query,
        page_size: u16,
    },
    /// Wait for this binding's complete safe prefix >= minimum_version, then
    /// execute at that one immutable V. Does not repair or retry writes.
    OpenLocalQueryAfter {
        minimum_version: u64,
        ttl_millis: u64,
        query: Query,
        page_size: u16,
    },
    /// Execute a complete local query under an explicitly selected capture policy.
    OpenLocalQueryWithProfile {
        profile: LocalReadProfile,
        version: Option<u64>,
        ttl_millis: u64,
        query: Query,
        page_size: u16,
    },
    /// Replay a page of a known immutable result, without accessing graph nodes.
    FetchLocalQuery {
        session: LocalSession,
        query: Query,
        cursor: Option<PageCursor>,
        page_size: u16,
    },
    CloseLocalQuery {
        session: LocalSession,
    },
    /// Process-local, operation-ID replayable admission. Accepted contains no rows.
    StartLocalQueryJob {
        operation_id: [u8; 16],
        version: Option<u64>,
        query: Query,
        page_size: u16,
        policy: JobPolicy,
    },
    GetLocalQueryJob {
        job: JobHandle,
    },
    RenewLocalQueryJob {
        job: JobHandle,
        expected_generation: u64,
    },
    FetchLocalQueryJob {
        job: JobHandle,
        query: Query,
        cursor: Option<PageCursor>,
        page_size: u16,
    },
    CancelLocalQueryJob {
        job: JobHandle,
    },
}
/// Durable decision and whole-cohort visibility are distinct observations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum WriteStatus {
    /// No admission existed at this leader-barrier observation. A delayed Submit
    /// may still admit later. Keep the same external ID and mutation.
    Absent,
    Pending,
    Committed {
        ordinal: u64,
        visible: bool,
    },
    Aborted {
        ordinal: u64,
        visible: bool,
    },
}
impl From<Outcome> for WriteStatus {
    fn from(o: Outcome) -> Self {
        match o {
            Outcome::Committed { ordinal, visible } => Self::Committed { ordinal, visible },
            Outcome::Aborted { ordinal, visible } => Self::Aborted { ordinal, visible },
        }
    }
}
/// Ordered Gremlin rows at the session version. Adjacency completeness remains
/// Unverified against arbitrary trusted low-level writes, separately from V.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryData {
    #[serde(deserialize_with = "query::strict_rows")]
    pub rows: Vec<QueryRow>,
    pub completeness: QueryCompleteness,
}
/// Typed response whose identity is validated by the client.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Reply {
    Write {
        external_id: [u8; 16],
        transaction_id: Option<[u8; 16]>,
        status: WriteStatus,
    },
    OpenSession(Session),
    Read {
        session: Session,
        query: Query,
        data: QueryData,
    },
    Traverse {
        session: Session,
        query: Query,
        data: QueryData,
    },
    TraversePage {
        session: Session,
        query: Query,
        cursor: Option<PageCursor>,
        page_size: u16,
        page: QueryPage,
    },
    Close(Session),
    OpenLocalQuery {
        session: LocalSession,
        query: Query,
        page_size: u16,
        page: QueryPage,
    },
    OpenLocalQueryWithProfile {
        profile: LocalReadProfile,
        session: LocalSession,
        query: Query,
        page_size: u16,
        page: QueryPage,
    },
    FetchLocalQuery {
        session: LocalSession,
        query: Query,
        cursor: Option<PageCursor>,
        page_size: u16,
        page: QueryPage,
    },
    CloseLocalQuery(LocalSession),
    StartLocalQueryJob {
        operation_id: [u8; 16],
        job: JobHandle,
    },
    GetLocalQueryJob {
        job: JobHandle,
        status: JobStatus,
    },
    RenewLocalQueryJob {
        job: JobHandle,
        grant: JobGrant,
    },
    FetchLocalQueryJob {
        job: JobHandle,
        query: Query,
        cursor: Option<PageCursor>,
        page_size: u16,
        version: u64,
        page: QueryPage,
    },
    CancelLocalQueryJob {
        job: JobHandle,
        status: JobStatus,
    },
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    version: u32,
    request_id: [u8; 16],
    binding: Binding,
    operation: Operation,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Response {
    version: u32,
    request_id: [u8; 16],
    binding: Binding,
    result: Result<Reply>,
}

/// Handles stay owned for the service's lifetime. They must already be activated
/// with the exact persisted empty-baseline binding; no remote activation exists.
pub struct Config {
    pub coordinator: Arc<NodeHandle>,
    pub binding: Binding,
    pub members: Vec<Arc<NodeHandle>>,
}
/// Fixed internal RPC endpoints for nodes in separate trusted processes.
/// This changes placement only, not the external gateway wire or command identity.
pub struct RemoteConfig {
    pub coordinator: Client,
    pub binding: Binding,
    pub members: Vec<Client>,
}
enum OwnedNode {
    Local(Arc<NodeHandle>),
    Remote(Client),
}
impl OwnedNode {
    fn reference(&self) -> NodeRef<'_> {
        match self {
            Self::Local(node) => NodeRef::Local(node),
            Self::Remote(client) => NodeRef::Remote(client),
        }
    }
}
struct OwnedConfig {
    alternate_read: Option<read_selection::Alternate>,
    coordinator: OwnedNode,
    binding: Binding,
    members: Vec<OwnedNode>,
    local_routes: Option<Vec<LocalGraphRoute>>,
    local_grpc: Option<BTreeMap<u64, crate::remote::distributed::grpc::FixedClient>>,
    local_query_parallelism: usize,
    member_parallelism: usize,
}
impl From<Config> for OwnedConfig {
    fn from(config: Config) -> Self {
        Self {
            alternate_read: None,
            local_routes: None,
            local_grpc: None,
            local_query_parallelism: 3,
            member_parallelism: managed_graph::DEFAULT_MEMBER_PARALLELISM,
            coordinator: OwnedNode::Local(config.coordinator),
            binding: config.binding,
            members: config.members.into_iter().map(OwnedNode::Local).collect(),
        }
    }
}
impl From<RemoteConfig> for OwnedConfig {
    fn from(config: RemoteConfig) -> Self {
        Self {
            alternate_read: None,
            local_routes: None,
            local_grpc: None,
            local_query_parallelism: 3,
            member_parallelism: managed_graph::DEFAULT_MEMBER_PARALLELISM,
            coordinator: OwnedNode::Remote(config.coordinator.with_bounded_admission()),
            binding: config.binding,
            members: config
                .members
                .into_iter()
                .map(|client| OwnedNode::Remote(client.with_bounded_admission()))
                .collect(),
        }
    }
}
impl OwnedConfig {
    fn local_transport(
        &self,
        route: &LocalGraphRoute,
    ) -> Result<crate::remote::distributed::fixed::Client> {
        self.fixed_transport(
            route.endpoint,
            route.identity,
            route.managed_identity.target.shard,
        )
    }
    fn fixed_transport(
        &self,
        endpoint: SocketAddr,
        identity: crate::remote::RemoteIdentity,
        shard: u64,
    ) -> Result<crate::remote::distributed::fixed::Client> {
        use crate::remote::distributed::fixed;
        match &self.local_grpc {
            None => fixed::Client::connect_lazy(endpoint, identity, crate::remote::MAX_DEADLINE)
                .map_err(local::remote_error),
            Some(clients) => clients.get(&shard).cloned().ok_or(Error::Identity),
        }
    }
    fn endpoints(&self) -> Vec<(NodeRef<'_>, Target)> {
        self.members
            .iter()
            .zip(&self.binding.cohort.members)
            .map(|(node, m)| {
                (
                    node.reference(),
                    Target {
                        shard: m.shard,
                        epoch: m.epoch,
                        mode: m.mode,
                    },
                )
            })
            .collect()
    }
    fn graph(&self) -> GraphCohort<'_> {
        GraphCohort::from_endpoints(
            self.coordinator.reference(),
            self.binding.authority.clone(),
            self.binding.cohort.coordinator_epoch,
            self.endpoints(),
        )
        .with_member_parallelism(self.member_parallelism)
        .expect("validated deployment width")
    }
    fn validate(&self) -> Result<()> {
        self.binding
            .cohort
            .validate()
            .map_err(|_| Error::Identity)?;
        if self.binding.authority.mode == [0; 16]
            || self.binding.authority.shard != self.binding.cohort.coordinator_shard
            || self.members.len() != self.binding.cohort.members.len()
            || self
                .binding
                .cohort
                .members
                .iter()
                .any(|m| m.shard > u64::from(u32::MAX))
        {
            return Err(Error::Identity);
        }
        Ok(())
    }
}
struct Retained {
    descriptor: Session,
    snapshot: GraphSnapshot,
    expires: Instant,
    _memory: OwnedSemaphorePermit,
    result: Mutex<Option<pages::Materialized>>,
    closed: std::sync::atomic::AtomicBool,
}
enum SnapshotUse {
    FixedSession(Option<u64>),
    WritePreparation,
}

struct State {
    config: OwnedConfig,
    incarnation: [u8; 16],
    sessions: Mutex<BTreeMap<[u8; 32], Arc<Retained>>>,
    local_sessions: Mutex<BTreeMap<[u8; 32], Arc<local::Retained>>>,
    jobs: Mutex<BTreeMap<[u8; 16], Arc<jobs::Job>>>,
    job_tasks: Mutex<JoinSet<()>>,
    job_rpc_budget: Duration,
    jobs_stopping: std::sync::atomic::AtomicBool,
    memory: Arc<Semaphore>,
    connections: Arc<Semaphore>,
    submit: tokio::sync::Mutex<()>,
    readiness: Arc<Semaphore>,
    timing: Option<timing::Sender>,
}
impl State {
    fn expire(&self) {
        self.expire_jobs();
        self.local_sessions
            .lock()
            .unwrap()
            .retain(|_, s| Instant::now() < s.expires);
        self.sessions
            .lock()
            .unwrap()
            .retain(|_, s| Instant::now() < s.expires);
    }
    fn get(&self, session: &Session) -> Result<Arc<Retained>> {
        self.expire();
        if session.incarnation != self.incarnation {
            return Err(Error::SessionUnavailable);
        }
        let sessions = self.sessions.lock().unwrap();
        let found = sessions
            .get(&session.token)
            .ok_or(Error::SessionUnavailable)?;
        if found.descriptor != *session {
            return Err(Error::Identity);
        }
        Ok(found.clone())
    }
    async fn capture(
        &self,
        purpose: SnapshotUse,
        ttl: Duration,
        end: Instant,
        work: Arc<OwnedSemaphorePermit>,
    ) -> Result<Arc<Retained>> {
        self.expire();
        let memory = self
            .memory
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Capacity)?;
        let expires = Instant::now() + ttl;
        let captured = match purpose {
            SnapshotUse::FixedSession(version) => {
                self.config.capture_at(version, expires, end).await
            }
            SnapshotUse::WritePreparation => self.config.acquire_read(None, None, expires).await,
        }
        .map_err(managed_graph::Error::from)?;
        if captured.cohort().map_err(managed_graph::Error::from)? != &self.config.binding.cohort {
            return Err(Error::Identity);
        }
        let descriptor = Session {
            incarnation: self.incarnation,
            token: random()?,
            version: captured.version().map_err(managed_graph::Error::from)?,
        };
        tokio::task::spawn_blocking(move || {
            let _work = work;
            let snapshot = GraphSnapshot::from_session(captured)?;
            if Instant::now() >= expires {
                return Err(Error::SessionUnavailable);
            }
            Ok(Arc::new(Retained {
                descriptor,
                snapshot,
                expires,
                _memory: memory,
                result: Mutex::new(None),
                closed: std::sync::atomic::AtomicBool::new(false),
            }))
        })
        .await
        .map_err(|_| Error::Unknown)?
    }
    async fn execute(
        self: &Arc<Self>,
        operation: Operation,
        work: Arc<OwnedSemaphorePermit>,
        end: Instant,
    ) -> Result<Reply> {
        before_deadline(end)?;
        match operation {
            Operation::Submit(write) => {
                let mut attempt = Attempt::new(self.timing.as_ref(), write.external_id);
                let trace = &attempt.recorder;
                let result = async {
                    // Only admitted connections wait for this lock; no detached write
                    // queues. Status, Abort and reads never acquire this mutex.
                    let queue = trace.span(Phase::Queue);
                    let _serial = self.submit.lock().await;
                    drop(queue);
                    let canonical_span = trace.span(Phase::Canonical);
                    before_deadline(end)?;
                    let bytes = canonical(&self.config.binding, &write.mutation)?;
                    if write.external_id == [0; 16] {
                        return Err(Error::Identity);
                    }
                    drop(canonical_span);
                    let graph = self.config.graph().with_timing(trace.clone());
                    let recovery = trace.span(Phase::Recovery);
                    let recovered = graph.recover_request(write.external_id, &bytes).await?;
                    drop(recovery);
                    let plan = match recovered {
                        Some(plan) => plan,
                        None => {
                            before_deadline(end)?;
                            let snapshot_span = trace.span(Phase::Snapshot);
                            let snapshot = self
                                .capture(SnapshotUse::WritePreparation, MAX_TTL, end, work.clone())
                                .await?;
                            before_deadline(end)?;
                            drop(snapshot_span);
                            let validation = trace.span(Phase::Validation);
                            let mutation = write.mutation;
                            let candidate = tokio::task::spawn_blocking(move || {
                                let _work = work;
                                mutation.prepare(&snapshot.snapshot)
                            })
                            .await
                            .map_err(|_| Error::Unknown)??;
                            before_deadline(end)?;
                            drop(validation);
                            let _admission = trace.span(Phase::Admission);
                            graph
                                .admit_request(write.external_id, bytes, &candidate)
                                .await?
                        }
                    };
                    before_deadline(end)?;
                    let status = graph.execute(&plan).await?.into();
                    Ok(Reply::Write {
                        external_id: write.external_id,
                        transaction_id: Some(plan.id()),
                        status,
                    })
                }
                .await;
                attempt.completion = if result.is_ok() {
                    Completion::Returned
                } else {
                    Completion::Error
                };
                result
            }

            operation @ (Operation::Status(_) | Operation::Abort(_)) => {
                let abort = matches!(operation, Operation::Abort(_));
                let write = match operation {
                    Operation::Status(w) | Operation::Abort(w) => w,
                    _ => unreachable!(),
                };
                if write.external_id == [0; 16] {
                    return Err(Error::Identity);
                }
                let graph = self.config.graph();
                let bytes = canonical(&self.config.binding, &write.mutation)?;
                let Some(plan) = graph.recover_request(write.external_id, &bytes).await? else {
                    return Ok(Reply::Write {
                        external_id: write.external_id,
                        transaction_id: None,
                        status: WriteStatus::Absent,
                    });
                };
                before_deadline(end)?;
                let status = if abort {
                    graph.abort(&plan).await?.into()
                } else {
                    graph
                        .status(&plan)
                        .await?
                        .map_or(WriteStatus::Pending, Into::into)
                };
                Ok(Reply::Write {
                    external_id: write.external_id,
                    transaction_id: Some(plan.id()),
                    status,
                })
            }
            Operation::OpenSession {
                version,
                ttl_millis,
            } => {
                let ttl = Duration::from_millis(ttl_millis);
                if ttl.is_zero() || ttl > MAX_TTL {
                    return Err(Error::Protocol);
                }
                let session = self
                    .capture(SnapshotUse::FixedSession(version), ttl, end, work)
                    .await?;
                before_deadline(end)?;
                let descriptor = session.descriptor.clone();
                let mut sessions = self.sessions.lock().unwrap();
                if sessions.contains_key(&descriptor.token) {
                    return Err(Error::Unknown);
                }
                sessions.insert(descriptor.token, session);
                Ok(Reply::OpenSession(descriptor))
            }
            Operation::Read { session, query } => {
                let retained = self.get(&session)?;
                if !self
                    .config
                    .binding
                    .cohort
                    .members
                    .iter()
                    .any(|m| m.shard == u64::from(query.partition))
                {
                    return Err(Error::Identity);
                }
                tokio::task::spawn_blocking(move || {
                    let _work = work;
                    before_deadline(end)?;
                    let data = query::execute(&retained.snapshot, &query, end)?;
                    retained.snapshot.version()?;
                    before_deadline(end)?;
                    Ok(Reply::Read {
                        session,
                        query,
                        data,
                    })
                })
                .await
                .map_err(|_| Error::Unknown)?
            }
            operation @ (Operation::Traverse { .. } | Operation::TraversePage { .. }) => {
                let (session, query, cursor, page_size) = match operation {
                    Operation::Traverse { session, query } => (session, query, None, None),
                    Operation::TraversePage {
                        session,
                        query,
                        cursor,
                        page_size,
                    } => (session, query, cursor, Some(page_size)),
                    _ => unreachable!(),
                };
                let retained = self.get(&session)?;
                let binding = self.config.binding.clone();
                tokio::task::spawn_blocking(move || {
                    let _work = work;
                    pages::execute(
                        &retained,
                        session,
                        query,
                        (cursor, page_size),
                        &binding,
                        end,
                    )
                })
                .await
                .map_err(|_| Error::Unknown)?
            }
            Operation::OpenLocalQuery {
                version,
                ttl_millis,
                query,
                page_size,
            } => {
                self.open_local(None, version, None, ttl_millis, query, page_size, work, end)
                    .await
            }
            Operation::OpenLocalQueryAfter {
                minimum_version,
                ttl_millis,
                query,
                page_size,
            } => {
                self.open_local(
                    None,
                    None,
                    Some(minimum_version),
                    ttl_millis,
                    query,
                    page_size,
                    work,
                    end,
                )
                .await
            }
            Operation::OpenLocalQueryWithProfile {
                profile,
                version,
                ttl_millis,
                query,
                page_size,
            } => {
                self.open_local(
                    Some(profile),
                    version,
                    None,
                    ttl_millis,
                    query,
                    page_size,
                    work,
                    end,
                )
                .await
            }
            Operation::FetchLocalQuery {
                session,
                query,
                cursor,
                page_size,
            } => self.fetch_local(session, query, cursor, page_size, end),
            Operation::CloseLocalQuery { session } => {
                self.get_local(&session)?
                    .closed
                    .store(true, std::sync::atomic::Ordering::Release);
                self.local_sessions.lock().unwrap().remove(&session.token);
                Ok(Reply::CloseLocalQuery(session))
            }
            Operation::StartLocalQueryJob {
                operation_id,
                version,
                query,
                page_size,
                policy,
            } => self.start_job(operation_id, version, query, page_size, policy),
            Operation::GetLocalQueryJob { job } => self.job_status(job, false),
            Operation::CancelLocalQueryJob { job } => self.job_status(job, true),
            Operation::RenewLocalQueryJob {
                job,
                expected_generation,
            } => tokio::time::timeout_at(
                tokio::time::Instant::from_std(end),
                self.renew_job(job, expected_generation, end),
            )
            .await
            .map_err(|_| Error::Unknown)?,
            Operation::FetchLocalQueryJob {
                job,
                query,
                cursor,
                page_size,
            } => self.fetch_job(job, query, cursor, page_size),
            Operation::Close { session } => {
                self.get(&session)?
                    .closed
                    .store(true, std::sync::atomic::Ordering::Release);
                self.sessions.lock().unwrap().remove(&session.token);
                Ok(Reply::Close(session))
            }
        }
    }
}
/// Separate bounded listener. Dropping/shutdown loses sessions, never aborts a
/// durable request. A lost/late response always leaves the write outcome unknown.
pub struct Gateway {
    adapter: GrpcService,
    service: Service,
}
/// Managed state and cleanup lifecycle, independent of any legacy TCP listener.
/// Public HTTP/gRPC adapters share this state and stop signal.
pub struct Service {
    state: Arc<State>,
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}
impl Gateway {
    pub async fn bind(config: Config, bind: SocketAddr, deadline: Duration) -> Result<Self> {
        Self::bind_config(config.into(), bind, deadline, None).await
    }
    /// Serve the unchanged graph protocol over fixed trusted internal endpoints.
    pub async fn bind_remote(
        config: RemoteConfig,
        bind: SocketAddr,
        deadline: Duration,
    ) -> Result<Self> {
        Self::bind_config(config.into(), bind, deadline, None).await
    }
    /// Opt in to query-bound data-local reads on explicitly pinned graph ports.
    /// Each graph identity must match the corresponding managed Client and Binding.
    pub async fn bind_remote_local_queries(
        config: RemoteConfig,
        routes: Vec<LocalGraphRoute>,
        bind: SocketAddr,
        deadline: Duration,
    ) -> Result<Self> {
        Self::bind_remote_local_queries_with_parallelism(config, routes, bind, deadline, 3).await
    }
    /// Configure one through eight fixed-version shard lanes per query.
    /// The legacy constructor retains three lanes. One selects serial execution.
    /// This does not enlarge cumulative budgets, shared admission, or deadlines.
    /// Invalid widths fail before binding or contacting nodes.
    pub async fn bind_remote_local_queries_with_parallelism(
        config: RemoteConfig,
        routes: Vec<LocalGraphRoute>,
        bind: SocketAddr,
        deadline: Duration,
        parallelism: usize,
    ) -> Result<Self> {
        Self::bind_remote_local_queries_with_concurrency(
            config,
            routes,
            bind,
            deadline,
            parallelism,
            managed_graph::DEFAULT_MEMBER_PARALLELISM,
        )
        .await
    }
    /// Independent deployment limits for query execution and member catch-up.
    pub async fn bind_remote_local_queries_with_concurrency(
        config: RemoteConfig,
        routes: Vec<LocalGraphRoute>,
        bind: SocketAddr,
        deadline: Duration,
        parallelism: usize,
        member_parallelism: usize,
    ) -> Result<Self> {
        if !(1..=MAX_LOCAL_QUERY_PARALLELISM).contains(&parallelism)
            || !(1..=managed_graph::MAX_MEMBER_PARALLELISM).contains(&member_parallelism)
        {
            return Err(Error::Protocol);
        }
        local::validate_routes(&config, &routes)?;
        let mut config: OwnedConfig = config.into();
        config.local_routes = Some(routes);
        config.local_query_parallelism = parallelism;
        config.member_parallelism = member_parallelism;
        Self::bind_config(config, bind, deadline, None).await
    }
    /// Use typed gRPC only for fixed/renewable data-local query sessions.
    /// Managed control endpoints remain the separately supplied Clients.
    /// Route graph endpoints must name gRPC ports; no protocol fallback occurs.
    pub async fn bind_remote_local_queries_grpc(
        config: RemoteConfig,
        routes: Vec<LocalGraphRoute>,
        bind: SocketAddr,
        deadline: Duration,
        parallelism: usize,
        member_parallelism: usize,
    ) -> Result<Self> {
        let config =
            grpc_local_config(config, routes, deadline, parallelism, member_parallelism).await?;
        Self::bind_config(config, bind, deadline, None).await
    }

    /// Opt in to bounded local phase reports; draining/dropping them never gates writes.
    pub async fn bind_with_timing(
        config: Config,
        bind: SocketAddr,
        deadline: Duration,
    ) -> Result<(Self, timing::Reports)> {
        let (sender, reports) = timing::channel();
        let gateway = Self::bind_config(config.into(), bind, deadline, Some(sender)).await?;
        Ok((gateway, reports))
    }
    /// Same diagnostics with fixed remote participant/coordinator endpoints.
    pub async fn bind_remote_with_timing(
        config: RemoteConfig,
        bind: SocketAddr,
        deadline: Duration,
    ) -> Result<(Self, timing::Reports)> {
        let (sender, reports) = timing::channel();
        let gateway = Self::bind_config(config.into(), bind, deadline, Some(sender)).await?;
        Ok((gateway, reports))
    }
    /// Configure remote catch-up width without enabling diagnostic reports.
    pub async fn bind_remote_with_member_parallelism(
        config: RemoteConfig,
        bind: SocketAddr,
        deadline: Duration,
        member_parallelism: usize,
    ) -> Result<Self> {
        if !(1..=managed_graph::MAX_MEMBER_PARALLELISM).contains(&member_parallelism) {
            return Err(Error::Protocol);
        }
        let mut config: OwnedConfig = config.into();
        config.member_parallelism = member_parallelism;
        Self::bind_config(config, bind, deadline, None).await
    }
    /// Configure bounded full-cohort catch-up independently of query execution.
    /// Width is deployment-owned, 1..=4; no wire setting or deadline extension.
    pub async fn bind_remote_with_member_parallelism_and_timing(
        config: RemoteConfig,
        bind: SocketAddr,
        deadline: Duration,
        member_parallelism: usize,
    ) -> Result<(Self, timing::Reports)> {
        if !(1..=managed_graph::MAX_MEMBER_PARALLELISM).contains(&member_parallelism) {
            return Err(Error::Protocol);
        }
        let mut config: OwnedConfig = config.into();
        config.member_parallelism = member_parallelism;
        let (sender, reports) = timing::channel();
        let gateway = Self::bind_config(config, bind, deadline, Some(sender)).await?;
        Ok((gateway, reports))
    }
    async fn bind_config(
        config: OwnedConfig,
        bind: SocketAddr,
        deadline: Duration,
        timing: Option<timing::Sender>,
    ) -> Result<Self> {
        // Preserve the public adapter's loopback-only boundary. Reject before
        // baseline probes rather than widening exposure for old TCP callers.
        if !bind.ip().is_loopback() {
            return Err(Error::Protocol);
        }
        let service = Service::start(config, deadline, timing).await?;
        let adapter = service.bind_grpc(bind, deadline).await?;
        Ok(Self { service, adapter })
    }
    pub fn local_addr(&self) -> SocketAddr {
        self.adapter.local_addr()
    }
    pub async fn shutdown(self) {
        self.service.shutdown().await;
        self.adapter.shutdown().await;
    }
}
impl std::ops::Deref for Gateway {
    type Target = Service;
    fn deref(&self) -> &Service {
        &self.service
    }
}
impl Service {
    /// Initialize typed gRPC internal routes without opening a legacy TCP listener.
    /// This validates the managed baseline, not graph-service protocol readiness.
    pub async fn remote_local_queries_grpc(
        config: RemoteConfig,
        routes: Vec<LocalGraphRoute>,
        deadline: Duration,
        parallelism: usize,
        member_parallelism: usize,
    ) -> Result<Self> {
        let config =
            grpc_local_config(config, routes, deadline, parallelism, member_parallelism).await?;
        Self::start(config, deadline, None).await
    }
    /// Add a quorum-confirmed voter filter to the materialized FixedSession read path.
    pub async fn remote_local_queries_grpc_with_fixed_membership(
        config: RemoteConfig,
        routes: Vec<LocalGraphRoute>,
        deadline: Duration,
        source: Client,
        alternate: Client,
    ) -> Result<Self> {
        Self::remote_local_queries_grpc_with_proof_sources(
            config, routes, deadline, source, None, alternate,
        )
        .await
    }

    /// Optionally pin a distinct fallback proof source for explicitly versioned sessions.
    pub async fn remote_local_queries_grpc_with_proof_sources(
        config: RemoteConfig,
        routes: Vec<LocalGraphRoute>,
        deadline: Duration,
        source: Client,
        fallback: Option<Client>,
        alternate: Client,
    ) -> Result<Self> {
        let mut config = grpc_local_config(config, routes, deadline, 3, 1).await?;
        config.install_read_alternate(alternate, Some((source, fallback)))?;
        Self::start(config, deadline, None).await
    }
    async fn start(
        config: OwnedConfig,
        deadline: Duration,
        timing: Option<timing::Sender>,
    ) -> Result<Self> {
        check_deadline(deadline)?;
        config.validate()?;
        let state = Arc::new(State {
            config,
            timing,
            incarnation: random()?,
            sessions: Mutex::new(BTreeMap::new()),
            local_sessions: Mutex::new(BTreeMap::new()),
            jobs: Mutex::new(BTreeMap::new()),
            job_tasks: Mutex::new(JoinSet::new()),
            job_rpc_budget: deadline.min(Duration::from_secs(5)),
            jobs_stopping: std::sync::atomic::AtomicBool::new(false),
            memory: Arc::new(Semaphore::new(MAX_SESSIONS)),
            connections: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
            submit: tokio::sync::Mutex::new(()),
            readiness: Arc::new(Semaphore::new(1)),
        });
        // Validate live identities and persistent zero baseline before accepting.
        if state
            .config
            .alternate_read
            .as_ref()
            .is_some_and(|alt| alt.has_membership())
        {
            let now = Instant::now();
            let captured = state
                .config
                .capture_at(Some(0), now + MAX_TTL, now + deadline)
                .await
                .map_err(managed_graph::Error::from)?;
            GraphSnapshot::from_session(captured)?;
        } else {
            tokio::time::timeout(
                deadline,
                state.config.graph().snapshot(
                    Some(0),
                    ReadLimit {
                        rows: 10000,
                        bytes: SNAPSHOT_CHARGE / 2,
                        operations: 100000,
                    },
                    MAX_TTL,
                ),
            )
            .await
            .map_err(|_| Error::Unknown)??;
        }
        let (stop, mut stopped) = watch::channel(false);
        let worker = state.clone();
        let task = tokio::spawn(async move {
            let mut cleanup = tokio::time::interval(Duration::from_millis(50));
            loop {
                tokio::select! {
                    _ = stopped.changed() => break,
                    _ = cleanup.tick() => worker.expire(),
                }
            }
            worker.cancel_jobs();
            let mut jobs = std::mem::take(&mut *worker.job_tasks.lock().unwrap());
            while jobs.join_next().await.is_some() {}
            worker.jobs.lock().unwrap().clear();
            worker.sessions.lock().unwrap().clear();
            worker.local_sessions.lock().unwrap().clear();
        });
        Ok(Self {
            state,
            stop,
            task: Some(task),
        })
    }
    /// Bind the bounded development-only public HTTP adapter to this already
    /// validated live managed gateway. Offline restored nodes cannot create this
    /// gateway; no restore marker or readiness override is provided here.
    pub async fn bind_http(&self, bind: SocketAddr, deadline: Duration) -> Result<HttpService> {
        http::bind(
            self.state.clone(),
            self.stop.subscribe(),
            bind,
            deadline,
            false,
            None,
        )
        .await
    }
    /// Add graph-qualified D3 point reads to this loopback HTTP listener.
    /// The supplied static directory is independent of the managed cohort.
    pub async fn bind_http_with_graph_directory(
        &self,
        bind: SocketAddr,
        deadline: Duration,
        directory: Arc<crate::routing::directory::GraphDirectory>,
    ) -> Result<HttpService> {
        http::bind(
            self.state.clone(),
            self.stop.subscribe(),
            bind,
            deadline,
            false,
            Some(directory),
        )
        .await
    }
    /// Explicit plaintext HTTP opt-in for a trusted network or authenticated proxy.
    /// This provides neither authentication nor TLS. Never expose directly to an
    /// untrusted network. Admission, identity and recovery checks are unchanged.
    pub async fn bind_http_trusted_network(
        &self,
        bind: SocketAddr,
        deadline: Duration,
    ) -> Result<HttpService> {
        http::bind(
            self.state.clone(),
            self.stop.subscribe(),
            bind,
            deadline,
            true,
            None,
        )
        .await
    }
    /// Bind the typed public gRPC adapter to the same live managed state.
    /// Only loopback listeners are accepted; no restore or authentication bypass.
    pub async fn bind_grpc(&self, bind: SocketAddr, deadline: Duration) -> Result<GrpcService> {
        self.bind_grpc_with_reads(bind, deadline, GrpcReadServices::default())
            .await
    }
    /// Bind a loopback gRPC adapter with graph-qualified D3 point reads.
    pub async fn bind_grpc_with_graph_directory(
        &self,
        bind: SocketAddr,
        deadline: Duration,
        directory: Arc<crate::routing::directory::GraphDirectory>,
    ) -> Result<GrpcService> {
        self.bind_grpc_with_reads(
            bind,
            deadline,
            GrpcReadServices {
                directory: Some(directory),
                ..Default::default()
            },
        )
        .await
    }

    /// Serve explicit directory and/or admitted projection reads on this managed listener.
    /// Withdraw this listener when its fixed binding is demoted.
    pub async fn bind_grpc_with_reads(
        &self,
        bind: SocketAddr,
        deadline: Duration,
        reads: GrpcReadServices,
    ) -> Result<GrpcService> {
        grpc::bind(
            self.state.clone(),
            self.stop.subscribe(),
            bind,
            deadline,
            reads,
            None,
        )
        .await
    }
    /// Serve ObservePoint against the committed `release` property at a trusted
    /// vertex. Both host-admitted builds must belong to the same graph and source
    /// partition. Point requests still name their exact intended identity. An
    /// unresolved release or unverified cut makes new point reads unavailable.
    /// After replay passes a cut, this binding must have witnessed the exact
    /// offset/version pair to continue serving it. A fresh binding starts cold.
    /// Each request certifies the release at the sampled coordinator head.
    pub async fn bind_grpc_with_published_projections(
        &self,
        bind: SocketAddr,
        deadline: Duration,
        record: Entity,
        candidates: [Arc<crate::routing::projection::ProjectionBinding>; 2],
    ) -> Result<GrpcService> {
        let a = candidates[0].target();
        let b = candidates[1].target();
        if a.graph != b.graph || a.partition != b.partition || a == b {
            return Err(Error::Identity);
        }
        grpc::bind(
            self.state.clone(),
            self.stop.subscribe(),
            bind,
            deadline,
            GrpcReadServices::default(),
            Some((record, grpc::projection::Candidates::Admitted(candidates))),
        )
        .await
    }
    /// Bind the existing point RPC to a host-selected publisher and committed graph record.
    /// The collector shares the per-call lease with the actual native reader.
    #[cfg(all(target_os = "linux", feature = "projection-restore"))]
    pub async fn bind_grpc_with_projection_publisher(
        &self,
        bind: SocketAddr,
        deadline: Duration,
        record: Entity,
        root: checkpoint_object_store::projection_publication::Publisher,
    ) -> Result<GrpcService> {
        grpc::bind(
            self.state.clone(),
            self.stop.subscribe(),
            bind,
            deadline,
            GrpcReadServices::default(),
            Some((
                record,
                grpc::projection::Candidates::Publisher {
                    root: Arc::new(root),
                    #[cfg(test)]
                    after_pin: Default::default(),
                },
            )),
        )
        .await
    }
    /// Conservative logical reservation for snapshots, bounded result/cursor
    /// storage, scratch copies and active captures; not an allocator/RSS bound.
    pub fn retained_payload_charge(&self) -> usize {
        (MAX_SESSIONS - self.state.memory.available_permits()) * SESSION_CHARGE
    }
    pub async fn shutdown(mut self) {
        let _ = self.stop.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}
impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}
/// One-shot request without automatic retry. Use [`GatewayClient`] to reuse a
/// bounded channel across requests. Recover the exact original external ID and
/// mutation after Unknown. The typed server confirms binding and request identity.
pub async fn request(
    address: SocketAddr,
    binding: Binding,
    operation: Operation,
    deadline: Duration,
) -> Result<Reply> {
    GatewayClient::new(address, binding)
        .request(operation, deadline)
        .await
}
fn validate_reply(request: &Request, response: Response) -> Result<Reply> {
    if response.version != VERSION
        || response.request_id != request.request_id
        || response.binding != request.binding
    {
        return Err(Error::Identity);
    }
    let reply = response.result?;
    let valid = match (&request.operation, &reply) {
        (
            Operation::Submit(w) | Operation::Status(w) | Operation::Abort(w),
            Reply::Write {
                external_id,
                transaction_id,
                status,
            },
        ) => {
            *external_id == w.external_id
                && match status {
                    WriteStatus::Absent => {
                        transaction_id.is_none()
                            && !matches!(request.operation, Operation::Submit(_))
                    }
                    WriteStatus::Pending => {
                        transaction_id.is_some_and(|id| id != [0; 16])
                            && matches!(request.operation, Operation::Status(_))
                    }
                    WriteStatus::Committed { ordinal, .. }
                    | WriteStatus::Aborted { ordinal, .. } => {
                        *ordinal > 0 && transaction_id.is_some_and(|id| id != [0; 16])
                    }
                }
        }
        (Operation::OpenSession { version, .. }, Reply::OpenSession(s)) => {
            s.incarnation != [0; 16] && s.token != [0; 32] && version.is_none_or(|v| v == s.version)
        }
        (
            Operation::Read { session, query },
            Reply::Read {
                session: s,
                query: q,
                data,
            },
        ) => session == s && query == q && query::valid_output(query, data, &request.binding),
        (
            Operation::Traverse { session, query },
            Reply::Traverse {
                session: s,
                query: q,
                data,
            },
        ) => {
            session == s
                && query == q
                && query::valid_traversal_output(query, data, &request.binding)
                && data.rows.len() <= pages::MAX_ROWS
                && encode(data, pages::MAX_RESULT_BYTES).is_ok()
        }
        (
            Operation::TraversePage {
                session,
                query,
                cursor,
                page_size,
            },
            Reply::TraversePage {
                session: s,
                query: q,
                cursor: c,
                page_size: size,
                page,
            },
        ) => {
            session == s
                && query == q
                && cursor == c
                && page_size == size
                && pages::valid_page(query, cursor.as_ref(), *page_size, page, &request.binding)
        }
        (Operation::Close { session }, Reply::Close(s)) => session == s,
        (
            Operation::OpenLocalQuery {
                version,
                query,
                page_size,
                ..
            },
            Reply::OpenLocalQuery {
                session,
                query: q,
                page_size: size,
                page,
            },
        ) => {
            session.incarnation != [0; 16]
                && session.token != [0; 32]
                && version.is_none_or(|v| v == session.version)
                && query == q
                && page_size == size
                && local::valid_page(query, None, *page_size, page, &request.binding)
        }
        (
            Operation::OpenLocalQueryAfter {
                minimum_version,
                query,
                page_size,
                ..
            },
            Reply::OpenLocalQuery {
                session,
                query: q,
                page_size: size,
                page,
            },
        ) => {
            session.incarnation != [0; 16]
                && session.token != [0; 32]
                && session.version >= *minimum_version
                && query == q
                && page_size == size
                && local::valid_page(query, None, *page_size, page, &request.binding)
        }
        (
            Operation::OpenLocalQueryWithProfile {
                profile,
                version,
                query,
                page_size,
                ..
            },
            Reply::OpenLocalQueryWithProfile {
                profile: returned_profile,
                session,
                query: q,
                page_size: size,
                page,
            },
        ) => {
            profile == returned_profile
                && session.incarnation != [0; 16]
                && session.token != [0; 32]
                && version.is_none_or(|v| v == session.version)
                && query == q
                && page_size == size
                && local::valid_page(query, None, *page_size, page, &request.binding)
        }
        (
            Operation::FetchLocalQuery {
                session,
                query,
                cursor,
                page_size,
            },
            Reply::FetchLocalQuery {
                session: s,
                query: q,
                cursor: c,
                page_size: size,
                page,
            },
        ) => {
            session == s
                && query == q
                && cursor == c
                && page_size == size
                && local::valid_page(query, cursor.as_ref(), *page_size, page, &request.binding)
        }
        (Operation::CloseLocalQuery { session }, Reply::CloseLocalQuery(s)) => session == s,
        (
            Operation::StartLocalQueryJob { operation_id, .. },
            Reply::StartLocalQueryJob {
                operation_id: id,
                job,
            },
        ) => operation_id == id && job.incarnation != [0; 16] && job.token != [0; 32],
        (Operation::GetLocalQueryJob { job }, Reply::GetLocalQueryJob { job: j, status }) => {
            job == j && jobs::valid_status(status)
        }
        (Operation::CancelLocalQueryJob { job }, Reply::CancelLocalQueryJob { job: j, status }) => {
            job == j
                && jobs::valid_status(status)
                && matches!(
                    status.phase,
                    JobPhase::Cancelled | JobPhase::Expired | JobPhase::Failed
                )
        }
        (
            Operation::RenewLocalQueryJob {
                job,
                expected_generation,
            },
            Reply::RenewLocalQueryJob { job: j, grant },
        ) => {
            job == j
                && expected_generation.checked_add(1) == Some(grant.generation)
                && (1..=60_000).contains(&grant.remaining_millis)
        }
        (
            Operation::FetchLocalQueryJob {
                job,
                query,
                cursor,
                page_size,
            },
            Reply::FetchLocalQueryJob {
                job: j,
                query: q,
                cursor: c,
                page_size: size,
                page,
                ..
            },
        ) => {
            job == j
                && query == q
                && cursor == c
                && page_size == size
                && local::valid_page(query, cursor.as_ref(), *page_size, page, &request.binding)
        }
        _ => false,
    };
    if valid {
        Ok(reply)
    } else {
        Err(Error::Identity)
    }
}
fn before_deadline(end: Instant) -> Result<()> {
    if Instant::now() >= end {
        Err(Error::Unknown)
    } else {
        Ok(())
    }
}
fn check_deadline(deadline: Duration) -> Result<()> {
    if deadline.is_zero() || deadline > MAX_DEADLINE {
        Err(Error::Protocol)
    } else {
        Ok(())
    }
}
fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|_| Error::Unknown)?;
    if bytes == [0; N] {
        return Err(Error::Unknown);
    }
    Ok(bytes)
}
/// Refuse growth before allocation, including JSON escaping and byte expansion.
fn encode<T: Serialize>(value: &T, limit: usize) -> Result<Vec<u8>> {
    struct Bounded {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl io::Write for Bounded {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
                return Err(io::Error::other("frame limit"));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut writer = Bounded {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut writer, value).map_err(|_| Error::Capacity)?;
    Ok(writer.bytes)
}
#[cfg(test)]
async fn read_frame<T: DeserializeOwned>(socket: &mut TcpStream, limit: usize) -> Result<T> {
    let len = socket.read_u32().await.map_err(|_| Error::Unknown)? as usize;
    if len == 0 || len > limit {
        return Err(Error::Capacity);
    }
    let mut body = vec![0; len];
    socket
        .read_exact(&mut body)
        .await
        .map_err(|_| Error::Unknown)?;
    serde_json::from_slice(&body).map_err(|_| Error::Protocol)
}
#[cfg(test)]
async fn write_bytes(socket: &mut TcpStream, bytes: &[u8]) -> Result<()> {
    socket
        .write_u32(u32::try_from(bytes.len()).map_err(|_| Error::Capacity)?)
        .await
        .map_err(|_| Error::Unknown)?;
    socket.write_all(bytes).await.map_err(|_| Error::Unknown)
}
async fn grpc_local_config(
    config: RemoteConfig,
    routes: Vec<LocalGraphRoute>,
    deadline: Duration,
    parallelism: usize,
    member_parallelism: usize,
) -> Result<OwnedConfig> {
    check_deadline(deadline)?;
    if !(1..=MAX_LOCAL_QUERY_PARALLELISM).contains(&parallelism)
        || !(1..=managed_graph::MAX_MEMBER_PARALLELISM).contains(&member_parallelism)
    {
        return Err(Error::Protocol);
    }
    local::validate_routes(&config, &routes)?;
    let end = Instant::now() + deadline;
    let mut clients = BTreeMap::new();
    for route in &routes {
        let client = crate::remote::distributed::grpc::FixedClient::connect(
            route.endpoint,
            route.identity,
            end.saturating_duration_since(Instant::now()),
        )
        .await
        .map_err(local::remote_error)?;
        clients.insert(route.managed_identity.target.shard, client);
    }
    let mut config: OwnedConfig = config.into();
    config.local_routes = Some(routes);
    config.local_grpc = Some(clients);
    config.local_query_parallelism = parallelism;
    config.member_parallelism = member_parallelism;
    Ok(config)
}

#[cfg(test)]
#[path = "managed_gateway_tests.rs"]
mod tests;

#[cfg(test)]
mod drain_tests {
    use super::*;
    #[test]
    fn drain_fences_once_and_never_extends() {
        let drain = Drain::default();
        assert!(drain.admitting());
        assert!(drain.begin(Duration::ZERO).is_err());
        assert!(drain.admitting());
        drain.begin(Duration::from_secs(1)).unwrap();
        let first = drain.end().unwrap();
        assert!(!drain.admitting());
        drain.begin(Duration::from_secs(60)).unwrap();
        assert_eq!(drain.end(), Some(first));
        drain.begin(Duration::from_millis(1)).unwrap();
        assert_eq!(drain.end(), Some(first));
    }
}
