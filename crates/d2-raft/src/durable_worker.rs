//! The log store observes completion of the actual OpenRaft state-machine
//! operations. Keep worker ownership separate from public state/read handles.
use std::io::Cursor;
use std::sync::Arc;

use openraft::storage::RaftStateMachine;
use openraft::{
    BasicNode, Entry, LogId, Snapshot, SnapshotMeta, StorageError, StorageIOError, StoredMembership,
};
use tokio::sync::watch;

use crate::{ApplyResult, NodeId, StateMachine, TypeConfig};

type Error = StorageError<NodeId>;

#[derive(Clone)]
pub(crate) enum Phase {
    Starting,
    Live,
    Terminal(Arc<Error>),
}

pub(crate) struct DurableWorker {
    pub(crate) state: Arc<StateMachine>,
    pub(crate) progress: watch::Sender<Phase>,
}

pub(crate) fn stopped(reason: &'static str) -> Error {
    StorageIOError::write_state_machine(&std::io::Error::other(reason)).into()
}

pub(crate) fn terminate(progress: &watch::Sender<Phase>, error: Error) -> Error {
    progress.send_if_modified(|phase| {
        if matches!(phase, Phase::Terminal(_)) {
            return false;
        }
        *phase = Phase::Terminal(Arc::new(error));
        true
    });
    match &*progress.borrow() {
        Phase::Terminal(first) => first.as_ref().clone(),
        _ => unreachable!("terminal state is absorbing"),
    }
}

impl Drop for DurableWorker {
    fn drop(&mut self) {
        terminate(
            &self.progress,
            stopped("durable state-machine worker exited"),
        );
    }
}

// A cancelled callback cannot promise a future publication. A synchronous
// write already in progress completes on its original stack before Drop runs.
struct Operation<'a>(Option<&'a watch::Sender<Phase>>);
impl Operation<'_> {
    fn complete<T>(mut self, result: Result<T, Error>) -> Result<T, Error> {
        let progress = self.0.take().unwrap();
        match result {
            Ok(value) => {
                progress.send_if_modified(|phase| !matches!(phase, Phase::Terminal(_)));
                Ok(value)
            }
            Err(error) => Err(terminate(progress, error)),
        }
    }
}
impl Drop for Operation<'_> {
    fn drop(&mut self) {
        if let Some(progress) = self.0 {
            terminate(
                progress,
                stopped("durable state-machine operation cancelled"),
            );
        }
    }
}

impl RaftStateMachine<TypeConfig> for DurableWorker {
    type SnapshotBuilder = Arc<StateMachine>;
    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, BasicNode>), Error> {
        self.state.applied_state().await
    }
    async fn apply<I>(&mut self, entries: I) -> Result<Vec<ApplyResult>, Error>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let operation = Operation(Some(&self.progress));
        operation.complete(self.state.apply(entries).await)
    }
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.state.clone()
    }
    async fn begin_receiving_snapshot(&mut self) -> Result<Box<Cursor<Vec<u8>>>, Error> {
        self.state.begin_receiving_snapshot().await
    }
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, BasicNode>,
        image: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), Error> {
        let operation = Operation(Some(&self.progress));
        operation.complete(self.state.install_snapshot(meta, image).await)
    }
    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot<TypeConfig>>, Error> {
        self.state.get_current_snapshot().await
    }
}
