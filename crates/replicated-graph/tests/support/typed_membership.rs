//! Exercise the existing graph-node control listener on real loopback processes.
use super::*;
use d2_raft::{control_grpc::wire, DurableLogStore, StateMachine};
use openraft::storage::{RaftLogStorage, RaftStateMachine};
use openraft::RaftLogReader;
use replicated_graph::{run_blocking, RemoteStorageNode};
use std::collections::BTreeSet;
use velagraph::{GraphEngine, Vertex};

#[path = "voter_gap.rs"]
mod voter_gap;
#[path = "voter_return.rs"]
mod voter_return;

async fn change_once(address: SocketAddr, request: ControlRequest) -> anyhow::Result<u64> {
    match send_control(&address.to_string(), request).await? {
        ControlResponse::Index(index) => Ok(index),
        other => anyhow::bail!("membership command returned {other:?}"),
    }
}

async fn wait_applied(address: SocketAddr, id: u64, index: u64) -> anyhow::Result<()> {
    timeout(BUDGET, async {
        loop {
            if let Ok(state) = control_status(address).await {
                ensure!(state.id == id);
                if state.applied >= index {
                    return anyhow::Ok(());
                }
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}

async fn rejects_other_version(control: SocketAddr, desired: &BTreeSet<u64>) -> anyhow::Result<()> {
    let before = control_status(control).await?;
    assert_eq!(before.applied, before.last_log);
    let mut client =
        wire::control_service_client::ControlServiceClient::connect(format!("http://{control}"))
            .await?;
    // Same well-formed, different voter set that v1 will subsequently commit.
    let error = client
        .call(wire::ControlRequest {
            version: 2,
            timeout_millis: 3000,
            command: Some(wire::control_request::Command::ChangeMembership(
                wire::ChangeMembership {
                    ids: desired.iter().copied().collect(),
                },
            )),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    let after = control_status(control).await?;
    assert_eq!(
        (before.applied, before.last_log, before.leader),
        (after.applied, after.last_log, after.leader)
    );
    eprintln!(
        "unsupported v2 node={} code={:?} before={before:?} after={after:?}",
        before.id,
        error.code()
    );
    Ok(())
}

async fn successor_term(witness: SocketAddr, elected: u64, previous: u64) -> anyhow::Result<u64> {
    timeout(BUDGET, async {
        loop {
            let sample = control_status(witness).await?;
            if let Some(raft) = sample
                .raft
                .filter(|r| r.term > previous && sample.leader == Some(elected))
            {
                eprintln!("successor term witness: {sample:?}");
                return anyhow::Ok(raft.term);
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}

async fn raw_status(address: SocketAddr) -> anyhow::Result<wire::NodeStatus> {
    let mut client =
        wire::control_service_client::ControlServiceClient::connect(format!("http://{address}"))
            .await?;
    let response = client
        .call(wire::ControlRequest {
            version: 1,
            timeout_millis: 3000,
            command: Some(wire::control_request::Command::Status(wire::Empty {})),
        })
        .await?
        .into_inner();
    let Some(wire::control_response::Result::Status(status)) = response.result else {
        anyhow::bail!("unexpected control response {response:?}");
    };
    eprintln!("typed v1 {status:?}");
    Ok(status)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacing_leader_via_typed_control_preserves_fixed_graph_and_retry() -> anyhow::Result<()>
{
    timeout(Duration::from_secs(90), replacement(None)).await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a separately built pre-423 graph-node"]
async fn pre423_graph_node_promoted_to_required_voter() -> anyhow::Result<()> {
    let binary =
        std::env::var_os("VELA_PRE423_GRAPH_NODE").context("set VELA_PRE423_GRAPH_NODE")?;
    timeout(Duration::from_secs(90), replacement(Some(binary.as_ref()))).await?
}

async fn replacement(legacy: Option<&std::path::Path>) -> anyhow::Result<()> {
    let mut cluster = Cluster::start().await?;
    let old = cluster.leader;
    let control = cluster.addresses[4 * old + 1];
    let engine = |addr, id| -> anyhow::Result<_> {
        Ok(GraphEngine::from_storage_node(
            RemoteStorageNode::new_identified(addr, GROUP, id, SHARD, BUDGET)?,
            SHARD,
            4,
        ))
    };
    let initial = control_status(control)
        .await?
        .raft
        .context("initial Raft observation")?;
    let writer = engine(cluster.grpc(old), cluster.identity(old).node)?;
    let request = run_blocking(move || -> velagraph::Result<_> {
        let request = writer.records().prepare_create_vertex(&Vertex::new(11))?;
        writer.records().commit_prepared(&request)?;
        let fixed = writer.read_view()?;
        assert_eq!(fixed.sequence(), 1);
        assert_eq!(fixed.get_vertex(11)?, Some(Vertex::new(11)));
        Ok(request)
    })
    .await??;
    let retired = SnapshotClient::connect(cluster.grpc(old), cluster.identity(old), BUDGET).await?;
    let held = retired.open(SHARD, BUDGET).await?;
    assert_eq!(held.sequence, 1);
    let original = retired.page(held.clone(), None, BUDGET).await?;
    assert!(original.next.is_none());
    assert_eq!(original.entries.len(), 1);
    let from_snapshot = velagraph::read_vertex_record(4, 11, |key| {
        Ok(original
            .entries
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone()))
    })?;
    assert_eq!(from_snapshot, Some(Vertex::new(11)));
    let extra = reserve_addresses(4).await?;
    let root = tempfile::tempdir()?;
    let learner = ObservedProcess::spawn_binary(
        legacy.unwrap_or_else(|| env!("CARGO_BIN_EXE_graph-node").as_ref()),
        4,
        &extra,
        root.path(),
        None,
    )?;
    wait_applied(extra[1], 4, 0)
        .await
        .context("learner control readiness")?;
    let add = change_once(
        control,
        ControlRequest::AddLearner {
            id: 4,
            addr: extra[0].to_string(),
            blocking: true,
        },
    )
    .await?;
    wait_applied(extra[1], 4, add).await?;
    let old_voters = BTreeSet::from([1, 2, 3]);
    let mut new_voters = old_voters.clone();
    assert!(new_voters.remove(&cluster.identity(old).node));
    new_voters.insert(4);
    if legacy.is_some() {
        // Both final voters are required for every subsequent commit.
        let current = *new_voters
            .iter()
            .find(|&&id| id != 4)
            .context("current voter")?;
        new_voters = BTreeSet::from([current, 4]);
        let new_status = raw_status(control).await?;
        let observation = new_status.raft.context("current wire observation")?;
        ensure!(
            new_status.id == cluster.identity(old).node
                && observation.term == Some(initial.term)
                && observation.role == wire::RaftRole::Leader as i32
                && observation
                    .incarnation
                    .as_ref()
                    .is_some_and(|id| id.len() == 16)
        );
        let old_status = raw_status(extra[1]).await?;
        ensure!(old_status.id == 4 && old_status.raft.is_none());
        rejects_other_version(extra[1], &new_voters).await?;
    }
    rejects_other_version(control, &new_voters).await?;
    let changed = change_once(
        control,
        ControlRequest::ChangeMembership {
            ids: new_voters.clone(),
        },
    )
    .await?;
    assert!(changed > add);
    cluster.addresses.extend(extra);
    cluster._processes.push(learner);
    cluster._dirs.push(root);
    let survivors: Vec<_> = new_voters.iter().map(|id| *id as usize - 1).collect();
    let elected = Cluster::ready_leader(&cluster.addresses, &survivors).await?;
    // If the elected voter predates RaftObservation, read the new term from
    // its current-version voting peer, requiring agreement on the elected ID.
    let witness = if legacy.is_some() && elected == 3 {
        *survivors
            .iter()
            .find(|&&i| i != 3)
            .context("current witness")?
    } else {
        elected
    };
    let successor = successor_term(
        cluster.addresses[4 * witness + 1],
        cluster.identity(elected).node,
        initial.term,
    )
    .await?;
    assert!(successor > initial.term);
    let next = engine(cluster.grpc(elected), cluster.identity(elected).node)?;
    let retry_id = request.request_id();
    run_blocking(move || -> velagraph::Result<()> {
        next.records().commit_prepared(&request)?;
        assert_eq!(next.read_view()?.sequence(), 1);
        next.create_vertex(&Vertex::new(12))?;
        let fresh = next.read_view()?;
        assert_eq!(fresh.sequence(), 2);
        assert_eq!(fresh.get_vertex(11)?, Some(Vertex::new(11)));
        assert_eq!(fresh.get_vertex(12)?, Some(Vertex::new(12)));
        eprintln!(
            "graph retry={:?} V1=[11]; after new write V2=[11,12]",
            request.request_id()
        );
        Ok(())
    })
    .await??;

    let alive = control_status(control).await?;
    assert_eq!(alive.id, cluster.identity(old).node);
    assert_eq!(
        alive
            .raft
            .and_then(|r| r.incarnation)
            .context("removed incarnation")?,
        initial.incarnation.context("original incarnation")?
    );
    assert!(cluster._processes[old].process.0.try_wait()?.is_none());
    let retained = retired.page(held.clone(), None, BUDGET).await?;
    assert!(retained.next.is_none());
    assert_eq!(retained.entries, original.entries);
    retired.close(held, BUDGET).await?;
    let denied = retired.open(SHARD, BUDGET).await.unwrap_err();
    assert!(
        matches!(denied, RemoteError::NotLeader { .. }),
        "{denied:?}"
    );
    wait_applied(
        cluster.addresses[4 * elected + 1],
        cluster.identity(elected).node,
        changed,
    )
    .await?;
    // Inspect the committed log and applied membership on the new leader's disk.
    // The two successful admin responses carry indexes, not the voter lists.
    if legacy.is_some() {
        let latest = control_status(cluster.addresses[4 * elected + 1])
            .await?
            .applied;
        wait_applied(cluster.addresses[13], 4, latest).await?;
        let sampled = raw_status(cluster.addresses[13]).await?;
        ensure!(sampled.id == 4 && sampled.raft.is_none() && sampled.applied >= latest);
        let process = &mut cluster._processes[3];
        let old_pid = process.process.0.id();
        process.process.0.kill()?;
        let exit = process.process.0.wait()?;
        process.success = true;
        let dir = cluster._dirs[3].path();
        check_voter_disk(dir, changed, &new_voters).await?;
        // Reuse this member's original TempDir, addresses and node ID; no bootstrap.
        let upgraded = ObservedProcess::spawn(4, &cluster.addresses[12..16], dir, None)?;
        eprintln!(
            "node 4 same directory and endpoints, old pid={old_pid} exit={exit}, current pid={}",
            upgraded.process.0.id()
        );
        cluster._processes[3] = upgraded;
        wait_applied(cluster.addresses[13], 4, latest).await?;
        let upgraded = raw_status(cluster.addresses[13]).await?;
        ensure!(
            upgraded.id == 4
                && upgraded
                    .raft
                    .and_then(|obs| obs.incarnation)
                    .is_some_and(|id| id.len() == 16)
        );
        let serving = Cluster::ready_leader(&cluster.addresses, &survivors).await?;
        let reader = engine(cluster.grpc(serving), cluster.identity(serving).node)?;
        run_blocking(move || -> velagraph::Result<()> {
            let view = reader.read_view()?;
            assert_eq!(view.sequence(), 2);
            for id in [11, 12] {
                assert_eq!(view.get_vertex(id)?, Some(Vertex::new(id)));
            }
            Ok(())
        })
        .await??;
        eprintln!(
            "post-upgrade graph read via node {} V2=[11,12]",
            serving + 1
        );
    }
    cluster.stop()?;
    let dir = cluster._dirs[elected].path();
    let mut logs = DurableLogStore::open(dir.join("raft.db"))?;
    let mut state = Arc::new(StateMachine::open(dir.join("state.db"))?);
    let (applied, membership) = state.applied_state().await?;
    let applied = applied.context("missing applied index")?.index;
    assert!(applied >= changed);
    let committed = logs
        .read_committed()
        .await?
        .context("missing commit index")?
        .index;
    assert!(committed >= changed);
    let entries = logs.try_get_log_entries(add..=changed).await?;
    let configs: Vec<_> = entries
        .iter()
        .filter_map(|entry| match &entry.payload {
            openraft::EntryPayload::Membership(m) => Some((entry.log_id.index, m)),
            _ => None,
        })
        .collect();
    let [(learner_index, initial_members), (joint_index, joint), (final_index, stable)] =
        configs.as_slice()
    else {
        anyhow::bail!("unexpected membership history: {configs:?}")
    };
    assert_eq!((*learner_index, *final_index), (add, changed));
    assert!(add < *joint_index && *joint_index < changed);
    assert!(initial_members.get_node(&4).is_some());
    assert_eq!(
        initial_members.get_joint_config(),
        std::slice::from_ref(&old_voters)
    );
    assert_eq!(
        joint.get_joint_config(),
        &[old_voters.clone(), new_voters.clone()]
    );
    assert_eq!(stable.get_joint_config(), std::slice::from_ref(&new_voters));
    assert_eq!(membership.membership(), *stable);
    assert_eq!(
        membership.log_id().as_ref().map(|id| id.index),
        Some(changed)
    );
    eprintln!(
        "leader {} -> {} term {} -> {} learner={add} joint={joint_index} final={changed} \
         applied={applied} committed={committed} voters={old_voters:?} -> {new_voters:?} \
         retired={denied:?} retry={retry_id:?} graph=V1/V2",
        old + 1,
        elected + 1,
        initial.term,
        successor
    );
    Ok(())
}

async fn check_voter_disk(
    dir: &std::path::Path,
    changed: u64,
    voters: &BTreeSet<u64>,
) -> anyhow::Result<u64> {
    let mut disk = Arc::new(StateMachine::open(dir.join("state.db"))?);
    let (pos, roster) = disk.applied_state().await?;
    assert_eq!(
        roster.membership().get_joint_config(),
        std::slice::from_ref(voters)
    );
    assert_eq!(roster.log_id().as_ref().map(|id| id.index), Some(changed));
    assert_eq!(disk.d1_metadata().await, Some((SHARD, 3, 2)));
    let rows = disk.scan_raw().await;
    assert_eq!(rows.len(), 2);
    for id in [11, 12] {
        assert_eq!(
            velagraph::read_vertex_record(4, id, |key| Ok(rows.get(key).cloned()))?,
            Some(Vertex::new(id))
        );
    }
    eprintln!("voter disk applied={pos:?} voters={voters:?} V2=[11,12]");
    Ok(pos.context("missing voter application index")?.index)
}

#[cfg(unix)]
#[path = "joint_interruption.rs"]
mod joint_interruption;

// Keep the leader and its original session throughout a pure expansion.
// Two voters make the promoted learner necessary for the next graph commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adding_required_voter_keeps_leader_and_pinned_graph() -> anyhow::Result<()> {
    timeout(Duration::from_secs(90), expansion()).await?
}

// Control samples the applied position and the Raft metrics separately.
async fn wait_for_peer_role(
    peer: SocketAddr,
    id: u64,
    leader: u64,
    index: u64,
    term: u64,
    role: openraft::ServerState,
) -> anyhow::Result<d2_raft::tcp::RaftObservation> {
    timeout(BUDGET, async {
        loop {
            let status = control_status(peer).await?;
            ensure!(status.id == id && status.applied <= index, "{status:?}");
            let observed = status.raft.context("peer observation")?;
            if status.applied == index
                && observed.role == role
                && status.leader == Some(leader)
                && observed.term == term
            {
                eprintln!("caught up: {status:?}");
                return anyhow::Ok(observed);
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("waiting for peer role and applied index")?
}

async fn connect_activated(
    address: SocketAddr,
    identity: RemoteIdentity,
) -> anyhow::Result<Client> {
    Ok(timeout(BUDGET, async {
        loop {
            match Client::connect(address, identity, BUDGET).await {
                Ok(client) => return Ok(client),
                Err(RemoteError::Unavailable) => sleep(Duration::from_millis(20)).await,
                Err(error) => return Err(error),
            }
        }
    })
    .await??)
}

async fn expansion() -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    let (addresses, _guards) = voter_ports()?;
    #[cfg(not(target_os = "linux"))]
    let addresses = reserve_addresses(8).await?;
    let primary = tempfile::tempdir()?;
    let replica = tempfile::tempdir()?;
    let bootstrap = format!("1={}", addresses[0]);
    let mut one = ObservedProcess::spawn(1, &addresses[..4], primary.path(), Some(&bootstrap))?;
    Cluster::ready_leader(&addresses, &[0]).await?;
    let control = addresses[1];
    let initial = control_status(control)
        .await?
        .raft
        .context("initial leader")?;
    assert_eq!(initial.role, openraft::ServerState::Leader);
    let node = RemoteStorageNode::new_identified(addresses[3], GROUP, 1, SHARD, BUDGET)?;
    let (graph, request) = run_blocking(move || -> velagraph::Result<_> {
        let graph = GraphEngine::from_storage_node(node, SHARD, 4);
        let request = graph.records().prepare_create_vertex(&Vertex::new(11))?;
        graph.records().commit_prepared(&request)?;
        Ok((graph, request))
    })
    .await??;
    let reader = SnapshotClient::connect(
        addresses[3],
        RemoteIdentity {
            group: GROUP,
            node: 1,
        },
        BUDGET,
    )
    .await?;
    let held = reader.open(SHARD, BUDGET).await?;
    assert_eq!(held.sequence, 1);
    let before = reader.page(held.clone(), None, BUDGET).await?;
    assert!(before.next.is_none());
    assert_eq!(before.entries.len(), 1);
    assert_eq!(
        velagraph::read_vertex_record(4, 11, |key| Ok(before
            .entries
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())))?,
        Some(Vertex::new(11))
    );

    let mut two = ObservedProcess::spawn(2, &addresses[4..8], replica.path(), None)?;
    let peer = addresses[5];
    wait_applied(peer, 2, 0).await?;
    let empty = control_status(peer).await?;
    assert_eq!((empty.id, empty.applied, empty.last_log), (2, 0, 0));
    let add = change_once(
        control,
        ControlRequest::AddLearner {
            id: 2,
            addr: addresses[4].to_string(),
            blocking: true,
        },
    )
    .await?;
    wait_for_peer_role(
        peer,
        2,
        1,
        add,
        initial.term,
        openraft::ServerState::Learner,
    )
    .await?;
    // The graph listener starts after local shard activation.
    let identity = RemoteIdentity {
        group: GROUP,
        node: 2,
    };
    let mut local = connect_activated(addresses[7], identity).await?;
    assert_eq!(local.metadata(SHARD).await?, (SHARD, 3, 1));
    let voters = BTreeSet::from([1, 2]);
    let stable = change_once(
        control,
        ControlRequest::ChangeMembership {
            ids: voters.clone(),
        },
    )
    .await?;
    wait_for_peer_role(
        peer,
        2,
        1,
        stable,
        initial.term,
        openraft::ServerState::Follower,
    )
    .await?;
    let retry = request.request_id();
    run_blocking(move || -> velagraph::Result<()> {
        graph.records().commit_prepared(&request)?;
        assert_eq!(graph.read_view()?.sequence(), 1);
        graph.create_vertex(&Vertex::new(12))?;
        let view = graph.read_view()?;
        assert_eq!(view.sequence(), 2);
        for id in [11, 12] {
            assert_eq!(view.get_vertex(id)?, Some(Vertex::new(id)));
        }
        Ok(())
    })
    .await??;
    let current = control_status(control).await?;
    let leader = current.raft.context("final leader")?;
    assert_eq!(leader.role, openraft::ServerState::Leader);
    assert_eq!(
        (current.id, current.leader, leader.term),
        (1, Some(1), initial.term)
    );
    assert_eq!(
        leader.incarnation.context("leader incarnation")?,
        initial.incarnation.context("initial incarnation")?
    );
    assert!(current.applied > stable);
    wait_applied(peer, 2, current.applied).await?;
    assert_eq!(local.metadata(SHARD).await?, (SHARD, 3, 2));
    // Local metadata is not authority to open a fresh graph snapshot.
    let follower = SnapshotClient::connect(addresses[7], identity, BUDGET).await?;
    let denied = follower.open(SHARD, BUDGET).await.unwrap_err();
    assert!(
        matches!(denied, RemoteError::NotLeader { .. }),
        "{denied:?}"
    );
    let retained = reader.page(held.clone(), None, BUDGET).await?;
    assert!(retained.next.is_none());
    assert_eq!(retained.entries, before.entries);
    reader.close(held, BUDGET).await?;

    for child in [&mut one, &mut two] {
        child.process.0.kill()?;
        child.process.0.wait()?;
        child.success = true;
    }
    let applied = check_voter_disk(replica.path(), stable, &voters).await?;
    assert!(applied >= current.applied);
    let mut log = DurableLogStore::open(replica.path().join("raft.db"))?;
    let committed = log
        .read_committed()
        .await?
        .context("commit on voter 2")?
        .index;
    assert!(committed >= applied);
    let entries = log.try_get_log_entries(add..=stable).await?;
    let configurations: Vec<_> = entries
        .iter()
        .filter_map(|entry| match &entry.payload {
            openraft::EntryPayload::Membership(m) => Some((entry.log_id.index, m)),
            _ => None,
        })
        .collect();
    let [(start, old), (joint, both), (end, new)] = configurations.as_slice() else {
        anyhow::bail!("unexpected expansion log: {configurations:?}");
    };
    assert_eq!((*start, *end), (add, stable));
    assert!(add < *joint && *joint < stable);
    assert!(old.get_node(&2).is_some());
    assert_eq!(old.get_joint_config(), &[BTreeSet::from([1])]);
    assert_eq!(
        both.get_joint_config(),
        &[BTreeSet::from([1]), voters.clone()]
    );
    assert_eq!(new.get_joint_config(), std::slice::from_ref(&voters));
    eprintln!(
        "leader=1 term={} node2=empty:0,learner:{add}/V1,joint:{joint},voter:{stable} \
         committed={committed} applied={applied} retry={retry:?} held=V1[11] \
         fresh=V2[11,12] follower={denied:?}",
        leader.term
    );
    Ok(())
}
