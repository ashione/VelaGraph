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
        BatchObservationError, BatchPointObservation, OwnedServingProjection, Partition,
        PointObservation, Position, ProjectionLineage, QueryablePosition,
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

#[cfg(all(test, feature = "projection-restore"))]
type NativeReadHook = Box<dyn FnOnce(QueryablePosition) + Send>;

enum Replica {
    Admitted(OwnedServingProjection),
    #[cfg(all(target_os = "linux", feature = "projection-restore"))]
    Leased(checkpoint_object_store::projection_publication::Pinned),
}
impl Replica {
    fn serving(&self) -> velagraph::ordered_projection::replay::ServingProjection<'_> {
        match self {
            Self::Admitted(p) => p.serving(),
            #[cfg(all(target_os = "linux", feature = "projection-restore"))]
            Self::Leased(p) => p.serving(),
        }
    }
}
pub struct ProjectionBinding {
    target: ProjectionTarget,
    replica: Replica,
    verified_cut: std::sync::Mutex<Option<QueryablePosition>>,
    #[cfg(all(test, feature = "projection-restore"))]
    pub(crate) after_native_read: std::sync::Mutex<Option<NativeReadHook>>,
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
        Self::admit(target, Replica::Admitted(replica), control)
    }

    #[cfg(all(target_os = "linux", feature = "projection-restore"))]
    pub(crate) fn leased(
        target: ProjectionTarget,
        replica: checkpoint_object_store::projection_publication::Pinned,
        control: &ExecutionControl,
    ) -> Result<Self> {
        Self::admit(target, Replica::Leased(replica), control)
    }

    fn admit(
        target: ProjectionTarget,
        replica: Replica,
        control: &ExecutionControl,
    ) -> Result<Self> {
        let serving = replica.serving();
        if serving.lineage() != &target.lineage {
            return Err(RouteError::PlacementMismatch);
        }
        serving.queryable_position(target.partition, control)?;
        Ok(Self {
            target,
            replica,
            verified_cut: Default::default(),
            #[cfg(all(test, feature = "projection-restore"))]
            after_native_read: Default::default(),
        })
    }

    /// Native replay retains the current cursor, not a history of offset/version
    /// pairs. Remember at most one exactly witnessed release cut for this binding.
    /// A later head alone cannot certify an unseen historical release.
    pub(crate) fn observe_published_point(
        &self,
        cut: QueryablePosition,
        caller_floor: u64,
        time: i64,
        id: u64,
        control: &ExecutionControl,
    ) -> Result<Option<GraphPointObservation>> {
        if cut.applied.partition != self.target.partition {
            return Err(RouteError::PlacementMismatch);
        }
        let observed = self.observe_point(
            &self.target,
            caller_floor.max(cut.applied.offset),
            time,
            id,
            control,
        )?;
        Ok(self
            .certifies_cut(cut, observed.point.position)
            .then_some(observed))
    }

    // Only a read of this very binding may witness a release offset/version pair.
    fn certifies_cut(&self, cut: QueryablePosition, current: QueryablePosition) -> bool {
        if cut.applied.partition != self.target.partition
            || current.applied.partition != self.target.partition
        {
            return false;
        }
        #[cfg(all(test, feature = "projection-restore"))]
        {
            let pause = self.after_native_read.lock().unwrap().take();
            if let Some(pause) = pause {
                pause(current);
            }
        }
        let Ok(mut witness) = self.verified_cut.lock() else {
            return false;
        };
        if current == cut {
            if witness.is_none_or(|prior| prior.applied.offset <= cut.applied.offset) {
                *witness = Some(cut);
            }
            return true;
        }
        current.applied.offset > cut.applied.offset
            && current.version > cut.version
            && *witness == Some(cut)
    }

    /// Read the rows and their cursor together before accepting an optional release cut.
    pub(crate) fn observe_batch(
        &self,
        cut: Option<QueryablePosition>,
        minimum_offset: u64,
        time: i64,
        ids: &[u64],
        control: &ExecutionControl,
    ) -> std::result::Result<Option<BatchPointObservation>, BatchObservationError> {
        if cut.is_some_and(|c| c.applied.partition != self.target.partition) {
            return Ok(None);
        }
        let observed = self.replica.serving().observe_batch_at_least_in_lineage(
            &self.target.lineage,
            Position {
                partition: self.target.partition,
                offset: cut.map_or(minimum_offset, |c| minimum_offset.max(c.applied.offset)),
            },
            time,
            ids,
            control,
        )?;
        Ok(cut
            .is_none_or(|c| self.certifies_cut(c, observed.position))
            .then_some(observed))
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
