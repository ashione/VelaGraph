use super::*;
use crate::{Cluster, DurableLogStore};
use openraft::storage::{RaftLogStorage, RaftLogStorageExt};
use openraft::{CommittedLeaderId, RaftLogReader};

fn id(term: u64, index: u64) -> LogId<NodeId> {
    LogId::new(CommittedLeaderId::new(term, 1), index)
}
fn put(log_id: LogId<NodeId>, value: &str) -> Entry<TypeConfig> {
    Entry {
        log_id,
        payload: EntryPayload::Normal(LogCommand::put("value", value)),
    }
}

#[tokio::test]
async fn failed_install_wakes_queued_purge_and_preserves_committed_replay() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut logs, mut worker) = DurableLogStore::open_for_node(dir.path()).await?;
    let a = id(2, 7);
    let c = id(3, 8);
    let suffix = id(4, 9);
    let s = id(5, 9);
    worker.apply([put(a, "published")]).await?;
    logs.purge(a).await?;
    logs.worker_started();
    logs.blocking_append([put(c, "committed"), put(suffix, "conflicting")])
        .await?;
    logs.save_committed(Some(c)).await?;

    let meta = SnapshotMeta {
        last_log_id: Some(s),
        snapshot_id: "incoming".into(),
        ..Default::default()
    };
    let mut purger = logs.clone();
    let mut pending = Box::pin(purger.purge(s));
    tokio::select! {
        biased;
        result = &mut pending => panic!("early purge: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    worker
        .state
        .storage
        .as_ref()
        .unwrap()
        .fail_next_write
        .store(true, Ordering::Relaxed);
    let failure = worker
        .install_snapshot(&meta, Box::new(Cursor::new(b"[]".to_vec())))
        .await
        .unwrap_err();
    assert!(failure.to_string().contains("injected sync failure"));
    assert_eq!(pending.await.unwrap_err(), failure);
    assert_eq!(logs.purge(a).await.unwrap_err(), failure);
    drop((purger, logs, worker));

    let mut raw = DurableLogStore::open(dir.path().join("raft.db"))?;
    assert_eq!(raw.read_committed().await?, Some(c));
    assert_eq!(raw.get_log_state().await?.last_purged_log_id, Some(a));
    let ids: Vec<_> = raw
        .try_get_log_entries(..)
        .await?
        .iter()
        .map(|entry| entry.log_id)
        .collect();
    assert_eq!(ids, [c, suffix]);
    drop(raw);
    let cluster = Cluster::new();
    let node = cluster.start_durable(1, dir.path()).await?;
    assert_eq!(node.state_machine.applied().await, Some(c));
    assert_eq!(
        node.state_machine.get("value").await.as_deref(),
        Some("committed")
    );
    cluster.shutdown(&node).await;
    Ok(())
}

#[tokio::test]
async fn covered_purge_checks_disk_before_deleting_retained_rows() -> anyhow::Result<()> {
    let a = id(2, 7);
    for (key, value) in [
        (APPLIED_KEY, b"null".as_slice()),
        (D1_KEY, b"{}"),
        (event_ledger::PREFIX, b"orphan"),
    ] {
        let dir = tempfile::tempdir()?;
        let (mut logs, mut worker) = DurableLogStore::open_for_node(dir.path()).await?;
        logs.worker_started();
        logs.blocking_append([put(a, "committed")]).await?;
        logs.save_committed(Some(a)).await?;
        worker.apply([put(a, "committed")]).await?;
        worker.state.storage.as_ref().unwrap().db.put(key, value)?;
        assert!(logs.purge(a).await.is_err());
        assert_eq!(logs.get_log_state().await?.last_purged_log_id, None);
        assert_eq!(logs.read_committed().await?, Some(a));
        assert_eq!(logs.try_get_log_entries(..).await?[0].log_id, a);
    }
    Ok(())
}

#[tokio::test]
async fn worker_exit_and_cancel_wake_purge_with_public_state_handle_alive() -> anyhow::Result<()> {
    for cancel in [false, true] {
        let dir = tempfile::tempdir()?;
        let (mut logs, mut worker) = DurableLogStore::open_for_node(dir.path()).await?;
        logs.worker_started();
        let state = worker.state.clone();
        let a = id(2, 7);
        let mut pending = Box::pin(logs.purge(a));
        tokio::select! {
            biased;
            result = &mut pending => panic!("early purge: {result:?}"),
            _ = std::future::ready(()) => {}
        }
        if cancel {
            let pause = state.pause_state().await;
            let mut apply = Box::pin(worker.apply([put(a, "late")]));
            tokio::select! {
                biased;
                result = &mut apply => panic!("apply passed pause: {result:?}"),
                _ = std::future::ready(()) => {}
            }
            drop(apply);
            drop(pause);
        }
        drop(worker);
        let error = pending.await.unwrap_err().to_string();
        assert!(
            error.contains(if cancel {
                "operation cancelled"
            } else {
                "worker exited"
            }),
            "{error}"
        );
        assert_eq!(logs.get_log_state().await?.last_purged_log_id, None);
        assert_eq!(state.applied().await, None);
    }
    Ok(())
}

#[tokio::test]
async fn publication_wakes_waiter_but_interior_purge_requires_matching_retained_id(
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut logs, mut worker) = DurableLogStore::open_for_node(dir.path()).await?;
    logs.worker_started();
    let a = id(2, 7);
    let c = id(3, 8);
    let s = id(5, 9);
    logs.blocking_append([put(a, "first"), put(c, "second")])
        .await?;
    let mut purger = logs.clone();
    let mut pending = Box::pin(purger.purge(a));
    tokio::select! {
        biased;
        result = &mut pending => panic!("early purge: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    worker.apply([put(a, "first")]).await?;
    pending.await?;
    worker
        .install_snapshot(
            &SnapshotMeta {
                last_log_id: Some(s),
                snapshot_id: "ahead".into(),
                ..Default::default()
            },
            Box::new(Cursor::new(b"[]".to_vec())),
        )
        .await?;
    assert!(logs
        .purge(id(4, 8))
        .await
        .unwrap_err()
        .to_string()
        .contains("endpoint identity mismatch"));
    assert_eq!(logs.get_log_state().await?.last_purged_log_id, Some(a));
    assert_eq!(logs.try_get_log_entries(..).await?[0].log_id, c);
    Ok(())
}

#[tokio::test]
async fn expired_purge_stays_terminal_after_later_publication() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut logs, mut worker) = DurableLogStore::open_for_node(dir.path()).await?;
    logs.worker_started();
    let a = id(2, 7);
    logs.blocking_append([put(a, "committed")]).await?;
    // Nothing publishes the requested cut during the production wait budget.
    let expired = logs.purge(a).await.unwrap_err();
    assert!(expired.to_string().contains("deadline expired"));
    worker.apply([put(a, "committed")]).await?;
    assert_eq!(logs.purge(a).await.unwrap_err(), expired);
    assert_eq!(logs.get_log_state().await?.last_purged_log_id, None);
    assert_eq!(logs.try_get_log_entries(..).await?[0].log_id, a);
    Ok(())
}

#[tokio::test]
async fn later_index_with_regressed_leader_cannot_publish_a_snapshot() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut logs, mut worker) = DurableLogStore::open_for_node(dir.path()).await?;
    logs.worker_started();
    let applied = id(4, 7);
    worker.apply([put(applied, "published")]).await?;
    let regression = SnapshotMeta {
        last_log_id: Some(id(3, 8)),
        snapshot_id: "older-term".into(),
        ..Default::default()
    };
    let error = worker
        .install_snapshot(&regression, Box::new(Cursor::new(b"[]".to_vec())))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("regress applied state"));
    assert_eq!(logs.purge(applied).await.unwrap_err(), error);
    drop((worker, logs));
    let reopened = StateMachine::open(dir.path().join("state.db"))?;
    assert_eq!(reopened.applied().await, Some(applied));
    assert_eq!(reopened.get("value").await.as_deref(), Some("published"));
    Ok(())
}
