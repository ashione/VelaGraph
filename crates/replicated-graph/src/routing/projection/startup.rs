//! Explicit startup for one graph generation backed by one checkpoint-set member.
use super::{ProjectionBinding, ProjectionTarget};
use checkpoint_object_store::{projection_set::Roster, ProjectionCheckpointReader, Receipt};
use std::{path::Path, sync::Arc};
use velagraph::{
    ordered_projection::replay::{Position, ReplayReplica, ReplaySource},
    ExecutionControl,
};

/// The trusted host selects this tuple at publication. A pinned receipt verifies the
/// checkpoint bytes and roster. The logical graph/generation association belongs to the host.
#[derive(Clone, Debug)]
pub struct PublishedProjection {
    pub target: ProjectionTarget,
    pub receipt: Receipt,
    pub member: String,
    pub baseline_offset: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum RestoreError {
    #[error(transparent)]
    Checkpoint(#[from] checkpoint_object_store::Error),
    #[error(transparent)]
    Native(#[from] velagraph::Error),
    #[error("native projection open task failed")]
    OpenTask(#[from] tokio::task::JoinError),
}

/// Holds the same source for admission and subsequent replay. Restoration alone
/// does not grant a read handle.
pub struct RestoredProjection<S> {
    target: ProjectionTarget,
    replica: Arc<ReplayReplica>,
    source: S,
}

impl PublishedProjection {
    /// Restore the exact single-member roster into a fresh, caller-owned destination.
    /// Use a fresh destination after failure; only the returned object can admit reads.
    pub async fn restore<S: ReplaySource>(
        &self,
        reader: &ProjectionCheckpointReader,
        destination: &Path,
        source: S,
    ) -> Result<RestoredProjection<S>, RestoreError> {
        let cut = Position {
            partition: self.target.partition,
            offset: self.baseline_offset,
        };
        let roster = Roster::from([(self.member.clone(), vec![cut])]);
        reader
            .download_set(&self.receipt, &roster, destination)
            .await?;
        let db = destination.join("ready").join(&self.member).join("db");
        let expected = self.target.lineage.clone();
        let definition = reader.expected_set_definition();
        let replica = tokio::task::spawn_blocking(move || -> velagraph::Result<_> {
            let replica = match definition {
                Some(digest) => ReplayReplica::open_with_definition(&db, false, digest)?,
                None => ReplayReplica::open(&db, false)?,
            };
            replica.require_lineage(&expected)?;
            Ok(Arc::new(replica))
        })
        .await??;
        Ok(RestoredProjection {
            target: self.target.clone(),
            replica,
            source,
        })
    }
}

impl<S: ReplaySource> RestoredProjection<S> {
    /// A fresh sample may withhold admission until the local durable cursor catches up.
    pub fn admit(
        &mut self,
        control: &ExecutionControl,
    ) -> crate::routing::Result<Option<ProjectionBinding>> {
        self.replica
            .admit_owned(&mut self.source, control)?
            .map(|ready| ProjectionBinding::new(self.target.clone(), ready, control))
            .transpose()
    }

    /// Apply at most one subsequent event using this replica's actual durable cursor.
    pub fn poll(&mut self, control: &ExecutionControl) -> velagraph::Result<bool> {
        self.replica
            .poll(self.target.partition, &mut self.source, control)
    }
}
