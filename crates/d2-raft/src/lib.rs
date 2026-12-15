//! D2 Raft prototype.
//!
//! This crate proves the openraft integration before D1 wiring lands. It has
//! two transports: an in-process network for deterministic tests, and a TCP
//! socket transport with typed gRPC Raft, one node per OS process. The node and durable
//! cluster tests persist Raft log and state-machine data in RocksDB.
//!
#![allow(clippy::result_large_err)] // openraft trait signatures fix the error type; boxing would break the trait contract.

//! The Raft log store is adapted from openraft's MIT/Apache-2.0 `memstore`
//! example (https://github.com/databendlabs/openraft); see NOTICE.

mod blocking;
pub mod capacity_policy;
pub mod cohort_reads;
pub mod control_grpc;
mod coordinator_state;
mod d1;
mod decision_segments;
mod durable_log_store;
mod durable_worker;
pub mod durable_write_timing;
mod log_store;
pub mod managed_rpc;
mod network;
mod node;
pub mod participant_driver;
pub mod participant_writes;
pub mod raft_grpc;
pub mod request_index;
pub mod request_plans;
pub mod retained_prepare;
mod state_machine;
pub mod target_evidence;
pub mod tcp;
pub mod terminal_prefix;
pub mod transaction_decisions;
mod types;
pub mod versioned_reads;

pub use d1::{
    D1Capacity, D1Command, D1Error, D1ManagedMode, D1ManagedStatus, D1Result, D1WriteRequest,
    D1WriteStatus, EXTENDED_DEDUP_BYTES, MAX_BATCH_BYTES, MAX_BATCH_OPERATIONS, MAX_DEDUP_BYTES,
    MAX_DEDUP_REQUESTS,
};
pub use durable_log_store::DurableLogStore;
pub use log_store::LogStore;
pub use network::{DropPolicy, GroupId, NetworkFactory, Registry};
pub use node::{Cluster, Node, NodeHandle};
pub use state_machine::{
    D1ReadLimit, D1ReadSnapshot, StateMachine, StateMachineData, StateMachinePause,
};
pub use tcp::{
    add_learner, change_membership, initialize_cluster, send_control, ControlRequest,
    ControlResponse, NodeStatus, TcpNode, TcpNodeConfig,
};
pub use types::{ApplyResult, LogCommand, NodeId, TypeConfig, WriteOp};

pub use state_machine::physical_checkpoint::{
    cohort_inputs, restore_physical_checkpoint, verify_physical_checkpoint,
};
