//! Explicit graph selection for static D3 reads. Each graph owns its Raft groups.
use super::{Result, RouteError, RouteResolver, RoutedReadView};
use crate::catalog::MAX_PARTITIONS;
use std::{collections::BTreeMap, num::NonZeroU64, time::Duration};

/// Stable application-supplied identity, independent of a Raft group or data version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct GraphId(pub NonZeroU64);

/// Immutable v1 partitioning contract for a graph populated with this layout.
#[derive(Debug, Clone, Copy)]
pub struct VertexPartitionsV1(u32);

impl VertexPartitionsV1 {
    pub fn new(count: u32) -> Result<Self> {
        if count == 0 || count as usize > MAX_PARTITIONS {
            return Err(RouteError::InvalidArgument("vertex partition count"));
        }
        Ok(Self(count))
    }

    /// The physical replica count, group IDs and catalog registration order have no effect.
    pub fn partition(self, vertex: u64) -> u32 {
        1 + (vertex % u64::from(self.0)) as u32
    }
}

/// A fixed directory supplied by a trusted host, outside the on-disk CAT1 format.
pub struct GraphDirectory {
    graphs: BTreeMap<GraphId, (VertexPartitionsV1, RouteResolver)>,
}

impl GraphDirectory {
    /// Hard limit on the number of independently configured graphs per directory.
    pub const MAX_GRAPHS: usize = 32;

    /// Consume the complete configuration before exposing any entries to readers.
    pub fn new(graphs: Vec<(GraphId, VertexPartitionsV1, RouteResolver)>) -> Result<Self> {
        if graphs.is_empty() || graphs.len() > Self::MAX_GRAPHS {
            return Err(RouteError::InvalidArgument("graph directory size"));
        }
        let mut routes = BTreeMap::new();
        let mut owners = BTreeMap::new();
        for (graph, layout, resolver) in graphs {
            if routes.contains_key(&graph) {
                return Err(RouteError::InvalidArgument("duplicate graph ID"));
            }
            let groups = std::iter::once(resolver.metadata.group)
                .chain(resolver.replicas.keys().map(|&(group, _)| group));
            for group in groups {
                if owners
                    .insert(group, graph)
                    .is_some_and(|owner| owner != graph)
                {
                    return Err(RouteError::InvalidArgument("Raft group shared by graphs"));
                }
            }
            routes.insert(graph, (layout, resolver));
        }
        Ok(Self { graphs: routes })
    }

    /// Return the selected shard's sequence and point result from the same pinned view.
    pub fn get_vertex(
        &self,
        graph: GraphId,
        vertex: u64,
        timeout: Duration,
    ) -> Result<(u64, Option<velagraph::Vertex>)> {
        let view = self.read_view_for_vertex(graph, vertex, timeout)?;
        Ok((view.sequence(), view.get_vertex(vertex)?))
    }

    /// Open the pinned D3 partition view that owns this vertex. Run via `run_blocking`.
    /// Lookup of an unknown graph or a missing partition fails without a default route.
    pub fn read_view_for_vertex(
        &self,
        graph: GraphId,
        vertex: u64,
        timeout: Duration,
    ) -> Result<RoutedReadView> {
        let (layout, resolver) = self
            .graphs
            .get(&graph)
            .ok_or(RouteError::UnknownGraph(graph))?;
        resolver.read_view(layout.partition(vertex), timeout)
    }
}
