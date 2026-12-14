//! Decode the physical graph/v2 namespace for an explicit offline-style audit.
use super::*;

/// All graph/v2 keys, including records under a misplaced owner and orphan index keys.
pub fn record_range() -> KeyRange {
    KeyRange {
        start: b"graph/v2/".to_vec(),
        end: Some(b"graph/v20".to_vec()),
    }
}

/// For live edges, the two expected index keys come from the normal writer codec.
/// An observed index key is valid only if the full bytes match one of these keys.
pub enum AdjacencyRecord {
    Vertex(VertexRef),
    Live {
        from: VertexRef,
        to: VertexRef,
        outgoing: Vec<u8>,
        incoming: Vec<u8>,
    },
    Tombstone {
        target_partition: u32,
    },
    Index(Direction),
}

pub fn adjacency_record(owner: u32, key: &[u8], value: &[u8]) -> Result<AdjacencyRecord> {
    let key = key
        .strip_prefix(b"graph/v2/p/")
        .and_then(|k| k.strip_prefix(&owner.to_be_bytes()[..]))
        .and_then(|k| k.strip_prefix(b"/"))
        .ok_or(ExperimentalError::Corrupt("graph/v2 key owner"))?;
    if key.starts_with(b"in/") || key.starts_with(b"out/") {
        if !value.is_empty() {
            return Err(ExperimentalError::Corrupt("nonempty index value"));
        }
        // Even a malformed suffix must be retained for the full-key set comparison.
        return Ok(AdjacencyRecord::Index(if key.starts_with(b"in/") {
            Direction::In
        } else {
            Direction::Out
        }));
    }
    let id = |bytes: &[u8]| {
        bytes
            .try_into()
            .map(u64::from_be_bytes)
            .map_err(|_| ExperimentalError::Corrupt("record key ID width"))
    };
    if let Some(suffix) = key.strip_prefix(b"vertex/") {
        let id = id(suffix)?;
        let (partition, payload) = unwrap_record(value, 1)?;
        let vertex = codec::decode_vertex(payload)?;
        validate_vertex(&vertex)?;
        if partition != owner || vertex.id != id || codec::encode_vertex(&vertex)? != payload {
            return Err(ExperimentalError::Corrupt(
                "vertex record identity or encoding",
            ));
        }
        return Ok(AdjacencyRecord::Vertex(VertexRef {
            partition: owner,
            id,
        }));
    }
    let suffix = key
        .strip_prefix(b"edge/")
        .ok_or(ExperimentalError::Corrupt("unknown graph/v2 key"))?;
    let record = decode_edge_record(value, owner, id(suffix)?)?;
    let local = record.edge().local();
    validate_edge(&local)?;
    match record {
        EdgeRecord::Live(edge) => {
            if wrap_record(2, edge.to.partition, &codec::encode_edge(&local)?) != value {
                return Err(ExperimentalError::Corrupt("noncanonical live edge"));
            }
            Ok(AdjacencyRecord::Live {
                from: edge.from,
                to: edge.to,
                outgoing: index_key(&edge, Direction::Out),
                incoming: index_key(&edge, Direction::In),
            })
        }
        EdgeRecord::Deleted(t) => {
            if t.operation_id == [0; 16] {
                return Err(ExperimentalError::Corrupt("zero tombstone identity"));
            }
            Ok(AdjacencyRecord::Tombstone {
                target_partition: t.edge.to.partition,
            })
        }
    }
}
