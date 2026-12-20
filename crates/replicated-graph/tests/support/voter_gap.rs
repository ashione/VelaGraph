//! Hold the same replica offline on opposite sides of a normal v1 promotion.
use super::*;
use d2_raft::{D1Command, LogCommand};
use std::collections::BTreeMap;

pub(super) fn stop(mut node: ObservedProcess) -> anyhow::Result<()> {
    ensure!(
        node.process.0.try_wait()?.is_none(),
        "node exited before stop"
    );
    node.process.0.kill()?;
    let exit = node.process.0.wait()?;
    ensure!(!exit.success());
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&exit),
        Some(9)
    );
    eprintln!(
        "node={} pid={} exited={exit}",
        node.node,
        node.process.0.id()
    );
    node.success = true;
    Ok(())
}

pub(super) fn rows(actual: &BTreeMap<Vec<u8>, Vec<u8>>, expected: &[u64]) -> anyhow::Result<()> {
    assert_eq!(actual.len(), expected.len());
    for &id in expected {
        assert_eq!(
            velagraph::read_vertex_record(4, id, |key| Ok(actual.get(key).cloned()))?,
            Some(Vertex::new(id))
        );
    }
    Ok(())
}

pub(super) async fn check_page(
    reader: &SnapshotClient,
    view: &remote::SnapshotDescriptor,
    expected: &[u64],
) -> anyhow::Result<()> {
    assert_eq!(
        (view.shard, view.epoch, view.sequence),
        (SHARD, 3, expected.len() as u64)
    );
    let page = reader.page(view.clone(), None, BUDGET).await?;
    assert!(page.next.is_none());
    assert_eq!(page.entries.len(), expected.len());
    rows(&page.entries.into_iter().collect(), expected)?;
    eprintln!("snapshot V{} vertices={expected:?}", view.sequence);
    Ok(())
}

// Only inspect closed databases. Control status has last_log and applied,
// not a live commit watermark.
async fn check_disk(
    dir: &std::path::Path,
    membership: u64,
    voters: &[u64],
    tip: u64,
    expected: &[u64],
) -> anyhow::Result<()> {
    let mut log = DurableLogStore::open(dir.join("raft.db"))?;
    let committed = log.read_committed().await?.context("commit marker")?.index;
    let last = log
        .get_log_state()
        .await?
        .last_log_id
        .context("log tip")?
        .index;
    let mut disk = Arc::new(StateMachine::open(dir.join("state.db"))?);
    let (position, roster) = disk.applied_state().await?;
    let applied = position.context("applied")?.index;
    assert_eq!((last, committed, applied), (tip, tip, tip));
    assert_eq!(
        roster.log_id().as_ref().map(|id| id.index),
        Some(membership)
    );
    assert_eq!(
        roster.membership().get_joint_config(),
        &[voters.iter().copied().collect::<BTreeSet<_>>()]
    );
    assert!(roster.membership().get_node(&2).is_some());
    assert_eq!(
        disk.d1_metadata().await,
        Some((SHARD, 3, expected.len() as u64))
    );
    rows(&disk.scan_raw().await, expected)?;
    eprintln!("disk membership={membership} voters={voters:?} last={last} committed={committed} applied={applied} vertices={expected:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_peer_offline_before_and_after_promotion() -> anyhow::Result<()> {
    timeout(Duration::from_secs(90), scenario_with_gap()).await?
}

async fn scenario_with_gap() -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    let (addresses, _guards) = voter_ports()?;
    #[cfg(not(target_os = "linux"))]
    let addresses = reserve_addresses(8).await?;
    let primary = tempfile::tempdir()?;
    let replica = tempfile::tempdir()?;
    let control = addresses[1];
    let peer = addresses[5];
    let start_peer = || ObservedProcess::spawn(2, &addresses[4..8], replica.path(), None);
    let one = ObservedProcess::spawn(
        1,
        &addresses[..4],
        primary.path(),
        Some(&format!("1={}", addresses[0])),
    )?;
    Cluster::ready_leader(&addresses, &[0]).await?;
    let identity = RemoteIdentity {
        group: GROUP,
        node: 1,
    };
    let reader = SnapshotClient::connect(addresses[3], identity, BUDGET).await?;
    let mut local = Client::connect(addresses[3], identity, BUDGET).await?;
    let node = RemoteStorageNode::new_identified(addresses[3], GROUP, 1, SHARD, BUDGET)?;
    let graph = run_blocking(move || -> velagraph::Result<_> {
        let graph = GraphEngine::from_storage_node(node, SHARD, 4);
        graph.create_vertex(&Vertex::new(11))?;
        Ok(graph)
    })
    .await??;
    let held = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &held, &[11]).await?;

    let two = start_peer()?;
    wait_applied(peer, 2, 0).await?;
    let add = change_once(
        control,
        ControlRequest::AddLearner {
            id: 2,
            addr: addresses[4].to_string(),
            blocking: true,
        },
    )
    .await?;
    wait_applied(peer, 2, add).await?;
    stop(two)?;
    let (graph, request) = run_blocking(move || -> velagraph::Result<_> {
        graph.create_vertex(&Vertex::new(12))?;
        let request = graph.records().prepare_create_vertex(&Vertex::new(13))?;
        Ok((graph, request))
    })
    .await??;
    assert_eq!(request.expected_sequence(), 2);
    let v2 = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &v2, &[11, 12]).await?;
    check_page(&reader, &held, &[11]).await?;
    let progress = control_status(control).await?;
    assert_eq!((progress.last_log, progress.applied), (add + 1, add + 1));
    eprintln!(
        "voters=[1] learner offline, leader applied={}",
        progress.applied
    );
    check_disk(replica.path(), add, &[1], add, &[11]).await?;

    let two = start_peer()?;
    wait_applied(peer, 2, progress.applied).await?;
    let caught = control_status(peer).await?;
    assert_eq!(
        caught.raft.context("peer observation")?.role,
        openraft::ServerState::Learner
    );
    assert_eq!(caught.applied, progress.applied);
    eprintln!("learner caught up applied={}", caught.applied);
    let stable = change_once(
        control,
        ControlRequest::ChangeMembership {
            ids: BTreeSet::from([1, 2]),
        },
    )
    .await?;
    wait_applied(peer, 2, stable).await?;
    stop(two)?;
    let id = request.request_id();
    let (graph, request, error) = run_blocking(move || {
        let error = graph.records().commit_prepared(&request).unwrap_err();
        (graph, request, error)
    })
    .await?;
    eprintln!("absent voter request={id:?} result={error:?}");
    assert!(
        matches!(error, velagraph::Error::StorageNode(velagraph::StorageNodeError::Timeout {request_id: Some(actual)}) if actual == id)
    );
    let denied = reader.open(SHARD, BUDGET).await.unwrap_err();
    assert!(matches!(
        denied,
        RemoteError::Unavailable | RemoteError::Timeout { request_id: None }
    ));
    let blocked = control_status(control).await?;
    assert_eq!((blocked.last_log, blocked.applied), (stable + 1, stable));
    assert_eq!(local.metadata(SHARD).await?, (SHARD, 3, 2));
    eprintln!(
        "absent voter fresh={denied:?} last={} applied={} local=V2",
        blocked.last_log, blocked.applied
    );
    check_page(&reader, &v2, &[11, 12]).await?;
    reader.close(v2, BUDGET).await?;
    check_disk(replica.path(), stable, &[1, 2], stable, &[11, 12]).await?;

    // Observe the original entry before sending anything that could repair it.
    let two = start_peer()?;
    wait_applied(peer, 2, blocked.last_log).await?;
    let v3 = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &v3, &[11, 12, 13]).await?;
    reader.close(v3, BUDGET).await?;
    run_blocking(move || graph.records().commit_prepared(&request)).await??;
    let after = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &after, &[11, 12, 13]).await?;
    check_page(&reader, &held, &[11]).await?;
    let tip = control_status(control).await?.applied;
    assert_eq!(tip, blocked.last_log + 1);
    wait_applied(peer, 2, tip).await?;
    stop(two)?;
    stop(one)?;
    let mut leader_entries = None;
    for dir in [primary.path(), replica.path()] {
        check_disk(dir, stable, &[1, 2], tip, &[11, 12, 13]).await?;
        let mut log = DurableLogStore::open(dir.join("raft.db"))?;
        let entries = log.try_get_log_entries(blocked.last_log..=tip).await?;
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].payload, entries[1].payload);
        if let Some(first) = &leader_entries {
            assert_eq!(first, &entries);
        }
        for entry in &entries {
            let openraft::EntryPayload::Normal(LogCommand::D1V1(D1Command::Write(write))) =
                &entry.payload
            else {
                anyhow::bail!("expected original and retry writes")
            };
            assert_eq!((write.request_id, write.expected_sequence), (id, Some(2)));
            eprintln!(
                "log={} request={id:?} expected_sequence=2",
                entry.log_id.index
            );
        }
        leader_entries = Some(entries);
    }
    Ok(())
}
