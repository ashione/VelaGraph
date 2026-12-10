//! Exercise the existing graph-node control listener on real loopback processes.
use super::*;
use d2_raft::{control_grpc::wire, DurableLogStore, StateMachine};
use openraft::storage::{RaftLogStorage, RaftStateMachine};
use openraft::RaftLogReader;
use replicated_graph::{run_blocking, RemoteStorageNode};
use std::collections::BTreeSet;
use velagraph::{GraphEngine, Vertex};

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
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacing_leader_via_typed_control_preserves_fixed_graph_and_retry() -> anyhow::Result<()>
{
    timeout(Duration::from_secs(90), replacement()).await?
}

async fn replacement() -> anyhow::Result<()> {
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
    let learner = ObservedProcess::spawn(4, &extra, root.path(), None)?;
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
    let successor = control_status(cluster.addresses[4 * elected + 1])
        .await?
        .raft
        .context("successor Raft observation")?;
    assert!(successor.term > initial.term);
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
        successor.term
    );
    Ok(())
}
