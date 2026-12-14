//! Three Raft voters for shard 7, a second shard and a coordinator in separate processes.
use super::*;
use d2_raft::managed_rpc::{Error, ParticipantObservation, ReadEligibility};
use openraft::ServerState;

fn member_identity(id: usize) -> Identity {
    let mut result = identity(7);
    result.node = id as u64;
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by the three-voter parent"]
async fn member() -> anyhow::Result<()> {
    let root = PathBuf::from(std::env::var("OBS_HOME")?);
    let id: usize = std::env::var("OBS_NODE")?.parse()?;
    let ports: [SocketAddr; 6] = serde_json::from_slice(&fs::read(root.join("ports"))?)?;
    let directory = root.join(id.to_string());
    let listener = tokio::net::TcpListener::bind(ports[2 * (id - 1)]).await?;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let (handle, _raft) = Cluster::new()
        .in_group(7)
        .start_durable_grpc_for_test(id as u64, &directory, listener, stopped, BTreeMap::new())
        .await?;
    let node = Arc::new(handle);
    node.raft.runtime_config().elect(id == 1);
    if id == 1 && !node.raft.is_initialized().await? {
        let peers = (1..=3usize)
            .map(|i| {
                (
                    i as u64,
                    openraft::BasicNode {
                        addr: ports[2 * (i - 1)].to_string(),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        node.raft.initialize(peers).await?;
        tokio::time::timeout(BUDGET, async {
            while node.raft.ensure_linearizable().await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        activate_fresh_member(
            &node,
            7,
            &ProcessConfig {
                cohort: cohort(),
                members: vec![],
            },
        )
        .await?;
    }
    let mut managed = None;
    loop {
        if root.join("handoff").exists() {
            // Change only which test voter starts elections. Real votes and the
            // normal listener startup barrier still have to succeed.
            node.raft.runtime_config().elect(id == 2);
            if id == 1 {
                node.raft.runtime_config().heartbeat(false);
            }
        }
        if managed.is_none() && node.raft.metrics().borrow().state == ServerState::Leader {
            managed = Some(
                d2_raft::managed_rpc::grpc::Server::bind(
                    node.clone(),
                    member_identity(id),
                    ports[2 * id - 1],
                    BUDGET,
                )
                .await?,
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

struct Voter(Child);
impl Voter {
    fn start(root: &Path, id: usize) -> anyhow::Result<Self> {
        Ok(Self(
            Command::new(std::env::current_exe()?)
                .args([
                    "participant_observation::member",
                    "--exact",
                    "--ignored",
                    "--nocapture",
                ])
                .env("OBS_HOME", root)
                .env("OBS_NODE", id.to_string())
                .spawn()?,
        ))
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(self.0.try_wait()?.is_none(), "voter had already exited");
        self.0.kill()?;
        anyhow::ensure!(!self.0.wait()?.success());
        Ok(())
    }
}
impl Drop for Voter {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn observe(
    client: &Client,
    role: ServerState,
    prefix: u64,
) -> anyhow::Result<ParticipantObservation> {
    tokio::time::timeout(BUDGET, async {
        loop {
            match client.observe_participant().await {
                Ok(s)
                    if s.role() == role
                        && s.applied_prefix() == Some(prefix)
                        && (role != ServerState::Leader || s.quorum_generation().is_some()) =>
                {
                    return Ok(s)
                }
                Ok(_) | Err(Error::Unavailable) => {}
                Err(e) => return Err(anyhow!(e)),
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?
}

fn record(label: &str, client: &Client, s: &ParticipantObservation) {
    let v = s.applied_prefix().unwrap();
    println!(
        "{label} role={:?} term={} incarnation={:02x?} applied={:?} barrier={:?} at_prefix={:?} next={:?}",
        s.role(),
        s.term(),
        s.incarnation(),
        s.applied_prefix(),
        s.quorum_generation(),
        client.participant_eligibility(s, v, None),
        client.participant_eligibility(s, v + 1, None)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_voter_liveness_is_separate_from_read_eligibility() -> anyhow::Result<()> {
    let _scenario = PROCESS_SCENARIO.lock().await;
    let root = tempfile::tempdir()?;
    let sockets = (0..6)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0"))
        .collect::<Result<Vec<_>, _>>()?;
    let ports = sockets
        .iter()
        .map(|s| s.local_addr())
        .collect::<Result<Vec<_>, _>>()?;
    atomic_json(&root.path().join("ports"), &ports)?;
    for id in 1..=3 {
        fs::create_dir(root.path().join(id.to_string()))?;
    }
    drop(sockets);
    let mut nodes = (1..=3)
        .map(|id| Voter::start(root.path(), id))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let client = |id: usize| {
        Client::new_grpc(
            ports[2 * id - 1],
            member_identity(id),
            Duration::from_secs(2),
        )
    };
    let leader = client(1)?;
    let follower = client(2)?;
    let l = observe(&leader, ServerState::Leader, 0).await?;
    record("confirmed-leader", &leader, &l);
    let generation = l.quorum_generation().unwrap();
    assert_eq!(generation.term, l.term());
    assert_eq!(generation.incarnation, l.incarnation());
    assert_eq!(
        leader.participant_eligibility(&l, 0, Some(generation)),
        ReadEligibility::Candidate
    );
    assert_eq!(
        leader.participant_eligibility(&l, 1, None),
        ReadEligibility::Ineligible
    );
    assert_eq!(
        follower.participant_eligibility(&l, 0, None),
        ReadEligibility::Ineligible
    );
    let legacy = leader.observe_read_visibility().await?;
    assert_eq!(legacy.applied_prefix(), Some(0));
    assert_eq!(legacy.generation(), Some(generation));
    let wrong = Client::new_grpc(ports[1], member_identity(2), Duration::from_secs(2))?;
    assert!(matches!(
        wrong.observe_participant().await,
        Err(Error::Identity)
    ));
    let disk = root.path().join("1/state.db/IDENTITY");
    let before = fs::read(&disk)?;
    nodes[0].stop()?;
    nodes[0] = Voter::start(root.path(), 1)?;
    let reopened = observe(&leader, ServerState::Leader, 0).await?;
    record("original-disk-restart", &leader, &reopened);
    assert_eq!(fs::read(disk)?, before);
    assert_ne!(reopened.incarnation(), l.incarnation());
    assert_eq!(
        leader.participant_eligibility(&reopened, 0, Some(generation)),
        ReadEligibility::Ineligible
    );
    // Use the existing public gRPC gateway with both routes pinned up front.
    let coordinator = Process::start(9).await?;
    let other = Process::start(8).await?;
    let c = coordinator.client()?;
    let b = other.client()?;
    let g = Gateway::bind_remote_with_read_alternate(
        RemoteConfig {
            coordinator: c.clone(),
            binding: binding(),
            members: vec![leader.clone(), b.clone()],
        },
        follower.clone(),
        "127.0.0.1:0".parse()?,
        BUDGET,
    )
    .await?;
    for (id, shard) in [(1, 7), (2, 8)] {
        assert_eq!(
            committed(call(&g, Operation::Submit(create(id, shard))).await?).1,
            u64::from(id)
        );
    }
    let old = open(&g, Some(2)).await?;
    assert_eq!(old.version, 2);
    let voters = leader.certified_read_voters().await?;
    assert_eq!(voters.1, BTreeSet::from([1, 2, 3]));

    // V3 really exists. Apply it on shard 8 only. The next leader of 7
    // must prove quorum while still short of this committed graph version.
    let DecidedEdge {
        write,
        plan,
        decided,
        ordinal,
        ..
    } = decide_edge_at_three(&c, &leader, &b).await?;
    NodeRef::Remote(&b)
        .advance(&authority(), &target(8), ordinal, &decided)
        .await?;
    assert_eq!(
        call(&g, Operation::Status(write)).await?,
        Reply::Write {
            external_id: [3; 16],
            transaction_id: Some(plan.id()),
            status: WriteStatus::Committed {
                ordinal,
                visible: false
            },
        }
    );
    let applied = NodeRef::Remote(&b)
        .read(&target(8), ordinal, limit(), &decided)
        .await?;
    assert_eq!(applied.version, ordinal);
    assert!(!applied.entries.is_empty());
    let before = observe(&leader, ServerState::Leader, 2).await?;
    record("original-leader-before-handoff", &leader, &before);
    let prior = before.quorum_generation().unwrap();
    assert_eq!(prior.incarnation, reopened.incarnation());
    assert_eq!(
        leader.participant_eligibility(&before, 2, Some(prior)),
        ReadEligibility::Candidate
    );
    assert_eq!(
        leader.participant_eligibility(&before, 2, Some(generation)),
        ReadEligibility::Ineligible
    );
    fs::write(root.path().join("handoff"), b"2")?;
    let lag = observe(&follower, ServerState::Leader, 2).await?;
    record("successor-before-advance", &follower, &lag);
    let current = lag.quorum_generation().unwrap();
    assert!(current.term > prior.term);
    assert_eq!(
        follower.participant_eligibility(&lag, 2, Some(current)),
        ReadEligibility::Candidate
    );
    assert_eq!(
        follower.participant_eligibility(&lag, ordinal, Some(current)),
        ReadEligibility::Ineligible
    );
    assert_eq!(follower.certified_read_voters().await?, voters);
    let open_three = || Operation::OpenSession {
        version: Some(ordinal),
        ttl_millis: 60_000,
    };
    assert_eq!(call(&g, open_three()).await, Err(gateway::Error::Rejected));

    NodeRef::Remote(&follower)
        .advance(&authority(), &target(7), ordinal, &decided)
        .await?;
    let ready = observe(&follower, ServerState::Leader, ordinal).await?;
    record("successor-after-advance", &follower, &ready);
    assert_eq!(ready.quorum_generation(), Some(current));
    assert_eq!(
        follower.participant_eligibility(&ready, ordinal, Some(prior)),
        ReadEligibility::Ineligible
    );
    assert_eq!(
        follower.participant_eligibility(&ready, ordinal, Some(current)),
        ReadEligibility::Candidate
    );
    let f = observe(&leader, ServerState::Follower, ordinal).await?;
    record("live-follower", &leader, &f);
    assert_eq!(f.incarnation(), reopened.incarnation());
    assert_eq!(f.term(), current.term);
    assert!(f.quorum_generation().is_none());
    assert_eq!(
        leader.participant_eligibility(&f, ordinal, None),
        ReadEligibility::Ineligible
    );
    let fresh = open(&g, Some(ordinal)).await?;
    assert_eq!(fresh.version, ordinal);
    for (part, query) in [(7, "g.V(1).outE('knows')"), (8, "g.V(1).inE('knows')")] {
        assert_eq!(read(&g, &fresh, part, query).await?, vec![edge_row()]);
        assert!(read(&g, &old, part, query).await?.is_empty());
    }
    println!("fixed V2 no edge; V3 before advance Rejected, after advance out/in edge (7,10); voters={voters:?}");
    nodes[0].stop()?;
    nodes[2].stop()?;
    let minority = follower.observe_participant().await?;
    record("isolated-live-member", &follower, &minority);
    assert_eq!(minority.incarnation(), current.incarnation);
    assert_eq!(minority.applied_prefix(), Some(ordinal));
    assert!(minority.is_fresh() && minority.quorum_generation().is_none());
    assert_ne!(
        follower.participant_eligibility(&minority, ordinal, None),
        ReadEligibility::Candidate
    );
    anyhow::ensure!(nodes[1].0.try_wait()?.is_none());
    assert_eq!(call(&g, open_three()).await, Err(gateway::Error::Unknown));
    let healthy = NodeRef::Remote(&b)
        .read(&target(8), ordinal, limit(), &decided)
        .await?;
    assert_eq!(healthy.version, ordinal);
    assert_eq!(healthy.entries, applied.entries);
    assert_eq!(
        read(&g, &fresh, 8, "g.V(1).inE('knows')").await?,
        vec![edge_row()]
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while ready.is_fresh() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    assert_eq!(
        follower.participant_eligibility(&ready, ordinal, None),
        ReadEligibility::Unknown
    );
    println!(
        "expired V3 proof: Unknown; fresh V3 open: Unknown; shard 8 nonempty; held V3 unchanged"
    );
    g.shutdown().await;
    Ok(())
}
