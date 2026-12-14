//! VelaGraph property-graph storage and Gremlin query kernel.
//!
//! Provides typed vertices and edges, deterministic graph records, bounded
//! traversals, snapshot reads, and single-partition write transactions.

#[cfg(feature = "async-read")]
mod async_read;
#[cfg(feature = "async-read")]
pub use async_read::AsyncGraphReader;

mod error;
mod execution;
pub use execution::{CancellationToken, ExecutionControl, QueryBatchLimits};
mod global_scan;
mod graph;
mod graph_records;
mod gremlin;
mod query_memory;
mod storage_node;
mod traversal;
mod value;

pub use error::{Error, Result};
pub use global_scan::{GlobalScanOutput, GlobalScanPlan, QualifiedGremlinRow};
pub use graph::{Edge, GraphEngine, GraphReadView, GraphTransaction, StorageGraphEngine, Vertex};
pub use graph_records::{
    read_vertex_record, GraphRecordReadView, GraphRecordStore, PreparedGraphMutation,
    GRAPH_QUERY_PAGE_BYTES, MAX_ADJACENCY_EDGES, MAX_GRAPH_BATCH_OPERATIONS,
};
pub use gremlin::{
    GremlinBindings, GremlinParameters, GremlinQuery, GremlinResult, GremlinRow, GremlinStart,
    GremlinStep, ObservedGremlinQuery, ObservedGremlinStep, PathElement, PreparedGremlinQuery,
    DEFAULT_GREMLIN_LIMIT, GREMLIN_DEADLINE, MAX_GREMLIN_ACCOUNTED_BYTES, MAX_GREMLIN_EDGE_STEPS,
    MAX_GREMLIN_LIMIT, MAX_GREMLIN_QUERY_BYTES, MAX_GREMLIN_ROWS, MAX_GREMLIN_STRUCTURAL_MARKS,
    MAX_OBSERVED_GREMLIN_REPEAT_TIMES,
};
pub use storage_node::{
    Epoch, Export, KeyRange, KeyValue, LocalStorageNode, ReadView, RequestId, ScanCursor,
    ScanLimit, ScanPage, Sequence, ShardId, StorageAdmin, StorageNode, StorageNodeError,
    StorageTransaction, TransactionError, TransactionOptions, WriteOp, WriteRequest, WriteResult,
    WriteStatus, INTERFACE_VERSION, MAX_VIEW_BYTES, MAX_VIEW_ROWS,
};
pub use traversal::{
    TraversalDirection, TraversalOptions, TraversalPath, TraversalResult, MAX_TRAVERSAL_HOPS,
};
pub use value::Value;

/// Isolated, explicitly non-atomic append-only cross-partition experiment.
pub mod experimental_graph;

/// Experimental bounded semantic reference; not a durable temporal API.
pub mod temporal_reference;

/// Experimental durable local temporal assertions; no distributed certification.
pub mod temporal_store;

/// Optional local phase counters; no storage or query semantic changes.
#[cfg(feature = "query-profiling")]
pub mod query_profile;

/// Experimental bounded incremental memory graph types. Existing disk-backed
/// engines and temporal APIs retain their separate contracts.
pub use graph::incremental::{
    IncrementalCheckpointReceipt, IncrementalCheckpointRelease, IncrementalCommitStats,
    IncrementalGraph, IncrementalLimits, IncrementalMemoryError, IncrementalMode,
    IncrementalMutation, IncrementalQueryLimits, IncrementalReadView, IncrementalToken,
    IncrementalTransaction,
};

/// Experimental durable ordered projections with independent publication histories.
pub mod ordered_projection;
