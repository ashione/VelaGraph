//! Re-admit a removed voter whose disk predates both removal and a prepared write.
use super::*;
use d2_raft::{D1Command, LogCommand};
use voter_gap::{check_page, rows, stop};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn returning_voter_recovers_an_absent_write_identity() -> anyhow::Result<()> {
    timeout(Duration::from_secs(90), scenario()).await?
}

async fn scenario() -> anyhow::Result<()> {
    let mut cluster = Cluster::start().await?;
    let old = cluster.leader;
    let peer = (old + 1) % 3;
    let id = cluster.identity(peer).node;
    let ctl = cluster.addresses[4 * old + 1];
    let endpoints = &cluster.addresses[4 * peer..4 * peer + 4];
    let rpc = endpoints[1];
    let raft_addr = endpoints[0].to_string();
    let dir = cluster._dirs[peer].path();
    let engine = |addr, node| -> anyhow::Result<_> {
        Ok(GraphEngine::from_storage_node(
            RemoteStorageNode::new_identified(addr, GROUP, node, SHARD, BUDGET)?,
            SHARD,
            4,
        ))
    };
    let graph = engine(cluster.grpc(old), cluster.identity(old).node)?;
    let graph = run_blocking(move || -> velagraph::Result<_> {
        graph.create_vertex(&Vertex::new(11))?;
        Ok(graph)
    })
    .await??;
    let reader = SnapshotClient::connect(cluster.grpc(old), cluster.identity(old), BUDGET).await?;
    let held = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &held, &[11]).await?;
    let first = control_status(ctl).await?;
    let v1 = first.applied;
    let term = first.raft.context("original leader")?.term;
    let old_id = cluster.identity(old).node;
    wait_applied(rpc, id, v1).await?;
    let initial =
        wait_for_peer_role(rpc, id, old_id, v1, term, openraft::ServerState::Follower).await?;
    stop(cluster._processes.remove(peer))?;

    let remaining: BTreeSet<_> = (1..=3).filter(|n| *n != id).collect();
    let removed = change_once(
        ctl,
        ControlRequest::ChangeMembership {
            ids: remaining.clone(),
        },
    )
    .await?;
    let request = run_blocking(move || -> velagraph::Result<_> {
        let req = graph.records().prepare_create_vertex(&Vertex::new(12))?;
        graph.records().commit_prepared(&req)?;
        Ok(req)
    })
    .await??;
    assert_eq!(request.expected_sequence(), 1);
    let key = request.request_id();
    let written = control_status(ctl).await?.applied;
    assert!(v1 < removed && removed < written);
    let current = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &current, &[11, 12]).await?;
    reader.close(current, BUDGET).await?;
    {
        let mut disk = Arc::new(StateMachine::open(dir.join("state.db"))?);
        let (pos, roster) = disk.applied_state().await?;
        assert_eq!(pos.context("offline application")?.index, v1);
        assert_eq!(
            roster.membership().get_joint_config(),
            &[BTreeSet::from([1, 2, 3])]
        );
        assert_eq!(disk.d1_metadata().await, Some((SHARD, 3, 1)));
        rows(&disk.scan_raw().await, &[11])?;
    }
    eprintln!("offline node={id} applied={v1} V1=[11] remove={removed} voters={remaining:?} write={written} request={key:?}");

    // Enrol before restart. A stale disk alone is not an admission decision.
    let added = change_once(
        ctl,
        ControlRequest::AddLearner {
            id,
            addr: raft_addr.clone(),
            blocking: false,
        },
    )
    .await?;
    assert!(written < added);
    let child = ObservedProcess::spawn(peer + 1, endpoints, dir, None)?;
    cluster._processes.insert(peer, child);
    wait_applied(rpc, id, added).await?;
    let caught =
        wait_for_peer_role(rpc, id, old_id, added, term, openraft::ServerState::Learner).await?;
    assert_ne!(
        initial.incarnation.context("old instance")?,
        caught.incarnation.context("new instance")?
    );
    let mut local = connect_activated(cluster.grpc(peer), cluster.identity(peer)).await?;
    let metadata = local.metadata(SHARD).await?;
    assert_eq!(metadata, (SHARD, 3, 2));
    let returning =
        SnapshotClient::connect(cluster.grpc(peer), cluster.identity(peer), BUDGET).await?;
    let denied = returning.open(SHARD, BUDGET).await.unwrap_err();
    assert!(
        matches!(denied, RemoteError::NotLeader { .. }),
        "{denied:?}"
    );
    eprintln!("node={id} restarted learner applied through {added}, local={metadata:?}, fresh open={denied:?}");

    // Force the returning disk to answer the retry without either survivor.
    let sole = BTreeSet::from([id]);
    let stable = change_once(ctl, ControlRequest::ChangeMembership { ids: sole.clone() }).await?;
    assert_eq!(
        Cluster::ready_leader(&cluster.addresses, &[peer]).await?,
        peer
    );
    let elected = control_status(rpc).await?;
    assert!(elected.applied >= stable);
    let leader = elected.raft.context("returned leader")?;
    assert_eq!(leader.role, openraft::ServerState::Leader);
    assert!(leader.term > initial.term);
    eprintln!(
        "node={id} term={}->{} stable={stable} voters={sole:?}",
        initial.term, leader.term
    );
    let recovered = returning.open(SHARD, BUDGET).await?;
    check_page(&returning, &recovered, &[11, 12]).await?;
    let next = engine(cluster.grpc(peer), id)?;
    let next = run_blocking(move || -> velagraph::Result<_> {
        next.records().commit_prepared(&request)?;
        Ok(next)
    })
    .await??;
    let retry = control_status(rpc).await?.applied;
    let replayed = returning.open(SHARD, BUDGET).await?;
    check_page(&returning, &replayed, &[11, 12]).await?;
    run_blocking(move || next.create_vertex(&Vertex::new(13))).await??;
    let latest = returning.open(SHARD, BUDGET).await?;
    check_page(&returning, &latest, &[11, 12, 13]).await?;
    check_page(&reader, &held, &[11]).await?;
    reader.close(held, BUDGET).await?;
    for view in [recovered, replayed, latest] {
        returning.close(view, BUDGET).await?;
    }
    let tip = control_status(rpc).await?.applied;
    cluster.stop()?;
    let dir = cluster._dirs[peer].path();

    let mut log = DurableLogStore::open(dir.join("raft.db"))?;
    assert_eq!(log.read_committed().await?.context("committed")?.index, tip);
    let mut disk = Arc::new(StateMachine::open(dir.join("state.db"))?);
    let (pos, roster) = disk.applied_state().await?;
    assert_eq!(pos.context("applied")?.index, tip);
    assert_eq!(roster.log_id().as_ref().map(|id| id.index), Some(stable));
    assert_eq!(
        roster.membership().get_joint_config(),
        std::slice::from_ref(&sole)
    );
    assert_eq!(disk.d1_metadata().await, Some((SHARD, 3, 3)));
    rows(&disk.scan_raw().await, &[11, 12, 13])?;
    let entries = log.try_get_log_entries(removed..=retry).await?;
    let entry = |index| {
        entries
            .iter()
            .find(|e| e.log_id.index == index)
            .map(|e| &e.payload)
            .context("missing entry")
    };
    for index in [removed, added] {
        let openraft::EntryPayload::Membership(m) = entry(index)? else {
            anyhow::bail!("missing membership")
        };
        assert_eq!(m.get_joint_config(), std::slice::from_ref(&remaining));
        if index == added {
            assert_eq!(m.get_node(&id).context("re-added peer")?.addr, raft_addr);
        } else {
            assert!(m.get_node(&id).is_none());
        }
    }
    let openraft::EntryPayload::Membership(joint) = entry(stable - 1)? else {
        anyhow::bail!("missing joint admission")
    };
    assert_eq!(joint.get_joint_config(), &[remaining, sole]);
    assert!(elected.applied < retry && retry < tip);
    eprintln!(
        "joint={} rosters={:?}",
        stable - 1,
        joint.get_joint_config()
    );
    assert_eq!(entry(written)?, entry(retry)?);
    let openraft::EntryPayload::Normal(LogCommand::D1V1(D1Command::Write(write))) = entry(written)?
    else {
        anyhow::bail!("missing write")
    };
    assert_eq!((write.request_id, write.expected_sequence), (key, Some(1)));
    eprintln!("disk request={key:?} identical entries={written}/{retry} committed=applied={tip} V3=[11,12,13]");
    Ok(())
}
