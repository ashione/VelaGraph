//! Point observations for one host-selected graph generation and admitted projection.
//! A trusted host supplies the association and withdraws the binding on demotion.

#[cfg(feature = "projection-restore")]
pub mod startup;

use super::{
    directory::{GraphGeneration, GraphId},
    Result, RouteError,
};
use velagraph::{
    ordered_projection::replay::{
        OwnedServingProjection, Partition, PointObservation, Position, ProjectionLineage,
    },
    ExecutionControl,
};

/// Identity pinned by the caller when it selects the graph and physical projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionTarget {
    pub graph: GraphId,
    pub generation: GraphGeneration,
    pub lineage: ProjectionLineage,
    pub partition: Partition,
}

pub struct ProjectionBinding {
    target: ProjectionTarget,
    replica: OwnedServingProjection,
}

#[derive(Debug, PartialEq, Eq)]
pub struct GraphPointObservation {
    pub graph: GraphId,
    pub generation: GraphGeneration,
    pub point: PointObservation,
}

impl ProjectionBinding {
    pub(crate) fn target(&self) -> &ProjectionTarget {
        &self.target
    }

    /// Verify the restored build and partition before installing a host's binding.
    pub fn new(
        target: ProjectionTarget,
        replica: OwnedServingProjection,
        control: &ExecutionControl,
    ) -> Result<Self> {
        let serving = replica.serving();
        if serving.lineage() != &target.lineage {
            return Err(RouteError::PlacementMismatch);
        }
        serving.queryable_position(target.partition, control)?;
        Ok(Self { target, replica })
    }

    /// Return the cursor, version and optional point on one snapshot of this replica.
    pub fn observe_point(
        &self,
        expected: &ProjectionTarget,
        minimum_offset: u64,
        time: i64,
        id: u64,
        control: &ExecutionControl,
    ) -> Result<GraphPointObservation> {
        if expected != &self.target {
            return Err(RouteError::PlacementMismatch);
        }
        let point = self.replica.serving().observe_point_at_least_in_lineage(
            &self.target.lineage,
            Position {
                partition: self.target.partition,
                offset: minimum_offset,
            },
            time,
            id,
            control,
        )?;
        Ok(GraphPointObservation {
            graph: self.target.graph,
            generation: self.target.generation,
            point,
        })
    }
}
