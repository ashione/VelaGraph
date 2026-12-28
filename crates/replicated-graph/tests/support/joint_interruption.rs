//! Interrupt the unmodified v1 membership handler between its two durable decisions.
use super::*;
use d2_raft::raft_grpc::wire as raft;
use raft::raft_service_client::RaftServiceClient;
use raft::raft_service_server::{RaftService, RaftServiceServer};
use std::os::unix::process::ExitStatusExt;
use std::sync::OnceLock;
use std::time::Instant;
use tonic::{Request, Response, Status};

struct Cut {
    leader: u64,
    term: u64,
    desired: BTreeSet<u64>,
    release: Option<watch::Receiver<bool>>,
}

struct HeartbeatProbe {
    target: u64,
    previous: raft::LogId,
    first_success: OnceLock<(Instant, raft::Vote, raft::LogId)>,
}

#[derive(Clone)]
struct Relay {
    heartbeat: Arc<OnceLock<HeartbeatProbe>>,
    upstream: RaftServiceClient<tonic::transport::Channel>,
    cut: Arc<OnceLock<Cut>>,
    held: watch::Sender<Option<(raft::LogId, raft::LogId)>>,
}

#[tonic::async_trait]
impl RaftService for Relay {
    async fn vote(
        &self,
        r: Request<raft::VoteRequest>,
    ) -> Result<Response<raft::VoteResponse>, Status> {
        self.upstream.clone().vote(r).await
    }
    async fn install_snapshot(
        &self,
        r: Request<raft::SnapshotRequest>,
    ) -> Result<Response<raft::SnapshotResponse>, Status> {
        self.upstream.clone().install_snapshot(r).await
    }
    async fn append(
        &self,
        r: Request<raft::AppendRequest>,
    ) -> Result<Response<raft::AppendResponse>, Status> {
        let a = r.get_ref();
        if let Some(cut) = self.cut.get() {
            if a.vote
                .is_some_and(|v| (v.node, v.term) == (cut.leader, cut.term))
            {
                for e in &a.entries {
                    if let Some(raft::entry::Payload::Membership(m)) = &e.payload {
                        if matches!(m.configurations.as_slice(), [g] if g.ids.iter().copied().collect::<BTreeSet<_>>() == cut.desired)
                        {
                            if let (Some(id), Some(committed)) = (e.log_id, a.committed) {
                                self.held.send_replace(Some((id, committed)));
                            }
                            if let Some(mut gate) = cut.release.clone() {
                                gate.wait_for(|open| *open).await.map_err(|_| {
                                    Status::unavailable("promotion fixture dropped")
                                })?;
                                break;
                            }
                            // Fence every attempt, including retries to other destinations.
                            return Err(Status::unavailable(
                                "isolated fixture holds outgoing stable configuration",
                            ));
                        }
                    }
                }
            }
        }
        let probe = self.heartbeat.get().filter(|p| {
            a.entries.is_empty() && a.target == p.target && a.previous == Some(p.previous)
        });
        let (vote, committed) = (a.vote, a.committed);
        let response = self.upstream.clone().append(r).await?;
        if let (
            Some(p),
            Some(vote),
            Some(committed),
            Some(raft::append_response::Result::Success(_)),
        ) = (probe, vote, committed, response.get_ref().result)
        {
            p.first_success
                .get_or_init(|| (Instant::now(), vote, committed));
        }
        Ok(response)
    }
}

async fn durable_config(
    dir: &std::path::Path,
    joint: raft::LogId,
    old: &BTreeSet<u64>,
    desired: &BTreeSet<u64>,
    final_at: raft::LogId,
    at_cut: bool,
) -> anyhow::Result<(u64, u64)> {
    let mut logs = DurableLogStore::open(dir.join("raft.db"))?;
    let mut state = Arc::new(StateMachine::open(dir.join("state.db"))?);
    let committed = logs
        .read_committed()
        .await?
        .context("durable commit index")?
        .index;
    let (last, applied_members) = state.applied_state().await?;
    let applied = last.context("durable applied index")?.index;
    let entries = logs
        .try_get_log_entries(joint.index..=final_at.index)
        .await?;
    let configs: Vec<_> = entries
        .iter()
        .filter_map(|e| {
            if let openraft::EntryPayload::Membership(m) = &e.payload {
                Some((raft::LogId::from(e.log_id), m.get_joint_config().clone()))
            } else {
                None
            }
        })
        .collect();
    let joint_sets = vec![old.clone(), desired.clone()];
    let stable = vec![desired.clone()];
    assert_eq!(
        configs,
        [(joint, joint_sets.clone()), (final_at, stable.clone())]
    );
    let expected = if at_cut {
        assert_eq!((applied, committed), (joint.index, joint.index));
        (joint, joint_sets)
    } else {
        ensure!(applied >= final_at.index && committed >= final_at.index);
        (final_at, stable)
    };
    assert_eq!(
        raft::LogId::from(applied_members.log_id().unwrap()),
        expected.0
    );
    assert_eq!(applied_members.membership().get_joint_config(), &expected.1);
    Ok((committed, applied))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typed_joint_survives_outgoing_leader_exit() -> anyhow::Result<()> {
    timeout(Duration::from_secs(90), scenario(None)).await?
}

const LEGACY: usize = 2; // zero-based index of voter 3

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a separately built pre-423 graph-node"]
async fn pre423_voter_survives_joint_leader_exit() -> anyhow::Result<()> {
    let binary =
        std::env::var_os("VELA_PRE423_GRAPH_NODE").context("set VELA_PRE423_GRAPH_NODE")?;
    timeout(Duration::from_secs(90), scenario(Some(binary.as_ref()))).await?
}

#[path = "joint_overlap.rs"]
mod joint_overlap;

#[path = "joint_quorum.rs"]
mod joint_quorum;

struct Routes {
    heartbeats: Vec<Arc<OnceLock<HeartbeatProbe>>>,
    cut: Arc<OnceLock<Cut>>,
    seen: watch::Receiver<Option<(raft::LogId, raft::LogId)>>,
    peers: Vec<SocketAddr>,
    _servers: JoinSet<Result<(), tonic::transport::Error>>,
}

impl Routes {
    fn bootstrap(&self, count: usize) -> String {
        self.peers[..count]
            .iter()
            .enumerate()
            .map(|(i, addr)| format!("{}={addr}", i + 1))
            .collect::<Vec<_>>()
            .join(",")
    }
}

async fn routes(nodes: &[[SocketAddr; 4]]) -> anyhow::Result<Routes> {
    let cut = Arc::new(OnceLock::new());
    let (held, seen) = watch::channel(None);
    let mut heartbeats = Vec::new();
    let mut relays = JoinSet::new();
    let mut peers = Vec::new();
    for endpoints in nodes {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        peers.push(listener.local_addr()?);
        let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{}", endpoints[0]))?;
        let heartbeat = Arc::new(OnceLock::new());
        heartbeats.push(heartbeat.clone());
        let relay = Relay {
            heartbeat,
            upstream: RaftServiceClient::new(endpoint.connect_lazy()),
            cut: cut.clone(),
            held: held.clone(),
        };
        relays.spawn(
            tonic::transport::Server::builder()
                .add_service(RaftServiceServer::new(relay))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
    }

    Ok(Routes {
        heartbeats,
        cut,
        seen,
        peers,
        _servers: relays,
    })
}

async fn scenario(legacy: Option<&std::path::Path>) -> anyhow::Result<()> {
    let addresses = reserve_addresses(12).await?;
    let (nodes, remainder) = addresses.as_chunks::<4>();
    ensure!(nodes.len() == 3 && remainder.is_empty());
    let routes = routes(nodes).await?;
    let bootstrap = routes.bootstrap(nodes.len());
    let Routes {
        cut,
        mut seen,
        _servers,
        ..
    } = routes;
    let mut dirs = Vec::new();
    let mut processes = Vec::new();
    for (i, endpoints) in nodes.iter().enumerate() {
        let dir = tempfile::tempdir()?;
        let executable = legacy
            .filter(|_| i == LEGACY)
            .unwrap_or_else(|| env!("CARGO_BIN_EXE_graph-node").as_ref());
        processes.push(ObservedProcess::spawn_binary(
            executable,
            i + 1,
            endpoints,
            dir.path(),
            (i == 0).then_some(bootstrap.as_str()),
        )?);
        dirs.push(dir);
    }
    let old = Cluster::ready_leader(&addresses, &[0, 1, 2]).await?;
    let old_id = old as u64 + 1;
    let ctl = addresses[4 * old + 1];
    let term = control_status(ctl).await?.raft.context("old term")?.term;
    let engine = |i: usize| -> anyhow::Result<_> {
        Ok(GraphEngine::from_storage_node(
            RemoteStorageNode::new_identified(
                addresses[4 * i + 3],
                GROUP,
                i as u64 + 1,
                SHARD,
                BUDGET,
            )?,
            SHARD,
            4,
        ))
    };
    let first = engine(old)?;
    let request = run_blocking(move || -> velagraph::Result<_> {
        let w = first.records().prepare_create_vertex(&Vertex::new(11))?;
        first.records().commit_prepared(&w)?;
        let read = first.read_view()?;
        assert_eq!(read.sequence(), 1);
        assert_eq!(read.get_vertex(11)?, Some(Vertex::new(11)));
        assert_eq!(read.get_vertex(12)?, None);
        Ok(w)
    })
    .await??;

    // Confirm the original client and endpoint work before exercising the same
    // channel after the surviving voters have installed the stable configuration.
    let retired = SnapshotClient::connect(
        addresses[4 * old + 3],
        RemoteIdentity {
            group: GROUP,
            node: old_id,
        },
        BUDGET,
    )
    .await?;
    let held = retired.open(SHARD, BUDGET).await?;
    assert_eq!(held.sequence, 1);
    retired.close(held, BUDGET).await?;
    let old_voters = BTreeSet::from([1, 2, 3]);
    let desired: BTreeSet<_> = old_voters
        .iter()
        .copied()
        .filter(|id| *id != old_id)
        .collect();
    let survivors: Vec<_> = desired.iter().map(|id| *id as usize - 1).collect();
    if legacy.is_some() {
        // Both survivors must vote to form either majority after the exit.
        ensure!(survivors.contains(&LEGACY) && survivors.len() == 2);
        wait_applied(
            addresses[4 * LEGACY + 1],
            LEGACY as u64 + 1,
            control_status(ctl).await?.applied,
        )
        .await?;
    }
    cut.set(Cut {
        leader: old_id,
        term,
        desired: desired.clone(),
        release: None,
    })
    .ok()
    .context("double arm")?;
    let change = ControlRequest::ChangeMembership {
        ids: desired.clone(),
    };
    let call = tokio::spawn(change_once(ctl, change.clone()));
    let (blocked, joint) = seen.wait_for(|value| value.is_some()).await?.unwrap();
    assert_eq!(
        (blocked.node, blocked.term, joint.node, joint.term),
        (old_id, term, old_id, term)
    );
    assert_eq!(blocked.index, joint.index + 1);
    if legacy.is_some() {
        // A queued stable append cannot certify follower application. Inspect
        // the legacy log tip now and verify the actual entries on disk later.
        let peer = raw_status(addresses[4 * LEGACY + 1]).await?;
        ensure!(peer.id == LEGACY as u64 + 1 && peer.raft.is_none());
        ensure!(
            peer.leader == Some(old_id)
                && peer.last_log == joint.index
                && peer.applied <= joint.index
        );
    }
    let before = control_status(ctl).await?;
    assert_eq!(
        (before.applied, before.last_log, before.leader),
        (joint.index, blocked.index, Some(old_id))
    );
    assert_eq!(before.raft.context("old still leader")?.term, term);
    ensure!(!call.is_finished(), "admin caller ended before exit");
    eprintln!("cut: old={old_voters:?} target={desired:?} joint={joint:?} blocked_append={blocked:?} leader_status={before:?} admin_pending=true");
    processes[old].process.0.kill()?;
    assert_eq!(processes[old].process.0.wait()?.signal(), Some(9));
    processes[old].success = true;
    let error = call
        .await?
        .expect_err("outgoing admin returned stable success");
    eprintln!("outgoing admin after SIGKILL: {error:#}");
    let (c, a) = durable_config(
        dirs[old].path(),
        joint,
        &old_voters,
        &desired,
        blocked,
        true,
    )
    .await?;
    // Probe the retired graph listener directly before any write on the successor.
    let closed = TcpStream::connect(addresses[4 * old + 3])
        .await
        .unwrap_err();
    assert_eq!(closed.kind(), std::io::ErrorKind::ConnectionRefused);
    let winner = Cluster::ready_leader(&addresses, &survivors).await?;
    let winner_ctl = addresses[4 * winner + 1];
    let elected = control_status(winner_ctl).await?;
    ensure!(elected.id == winner as u64 + 1 && elected.leader == Some(elected.id));
    let new_term = if legacy.is_some() && winner == LEGACY {
        // The older leader cannot report a term. Require the other voter
        // to name that exact leader in a higher term before continuing.
        ensure!(elected.raft.is_none() && elected.id == LEGACY as u64 + 1);
        let peer = *survivors
            .iter()
            .find(|&&i| i != LEGACY)
            .context("current voter")?;
        successor_term(addresses[4 * peer + 1], elected.id, term).await?
    } else {
        elected.raft.context("new term")?.term
    };
    ensure!(new_term > term && elected.applied >= joint.index);
    eprintln!("successor before explicit v1 change: {elected:?}");
    let stable = change_once(winner_ctl, change).await?;
    ensure!(stable > blocked.index && stable > elected.last_log);
    for &i in &survivors {
        wait_applied(addresses[4 * i + 1], i as u64 + 1, stable).await?;
    }
    let denied = retired.open(SHARD, BUDGET).await.unwrap_err();
    assert!(
        matches!(denied, RemoteError::Unavailable),
        "retired endpoint: {denied:?}"
    );
    eprintln!("post-stable={stable} retired SnapshotClient.open: {denied:?}");
    let next = engine(winner)?;
    let id = request.request_id();
    run_blocking(move || -> velagraph::Result<()> {
        let fixed = next.read_view()?;
        assert_eq!(fixed.sequence(), 1);
        next.records().commit_prepared(&request)?;
        assert_eq!(next.read_view()?.sequence(), 1);
        next.create_vertex(&Vertex::new(12))?;
        assert_eq!(fixed.get_vertex(11)?, Some(Vertex::new(11)));
        assert_eq!(fixed.get_vertex(12)?, None);
        let fresh = next.read_view()?;
        assert_eq!(fresh.sequence(), 2);
        assert_eq!(fresh.get_vertex(11)?, Some(Vertex::new(11)));
        assert_eq!(fresh.get_vertex(12)?, Some(Vertex::new(12)));
        Ok(())
    })
    .await??;
    let tip = control_status(winner_ctl).await?.applied;
    for &i in &survivors {
        wait_applied(addresses[4 * i + 1], i as u64 + 1, tip).await?;
    }
    if legacy.is_some() {
        let peer = raw_status(addresses[4 * LEGACY + 1]).await?;
        ensure!(peer.id == LEGACY as u64 + 1 && peer.raft.is_none());
        ensure!(peer.leader == Some(winner as u64 + 1) && peer.applied >= tip);
    }
    for &i in &survivors {
        processes[i].process.0.kill()?;
        processes[i].process.0.wait()?;
        processes[i].success = true;
    }
    for i in survivors {
        let (sc, sa) = durable_config(
            dirs[i].path(),
            joint,
            &old_voters,
            &desired,
            raft::LogId {
                term: new_term,
                node: winner as u64 + 1,
                index: stable,
            },
            false,
        )
        .await?;
        if legacy.is_some() && i == LEGACY {
            ensure!(sc >= tip && sa >= tip);
            check_voter_disk(dirs[i].path(), stable, &desired).await?;
        }
        eprintln!(
            "survivor={} stable={stable} committed={sc} applied={sa} voters={desired:?}",
            i + 1
        );
    }
    eprintln!("SIGKILL leader={old_id} term={term} joint={a} committed={c} blocked_stable={} successor={} term={new_term} retired_graph=ConnectionRefused explicit_v1_index={stable} retry={id:?} fixed=V1[11] latest=V2[11,12]",blocked.index,winner+1);
    Ok(())
}
