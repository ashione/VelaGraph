//! Retire node 1 while it is down, leaving a genuine but stale roster on its disk.
use super::*;
use replicated_graph::remote::{metadata_identified, RemoteIdentity};
use tokio::net::TcpListener;

const CHILD: &str = "VELAGRAPH_RETIRED_VOTER";
const LOCAL: &str = "127.0.0.1:0";

#[derive(Serialize, Deserialize)]
struct Boot {
    root: PathBuf,
    peers: [SocketAddr; 2],
    reopen: Option<SocketAddr>,
}

#[derive(Serialize, Deserialize)]
struct Ready {
    pid: u32,
    raft: SocketAddr,
    graph: SocketAddr,
    managed: Option<SocketAddr>,
    voters: BTreeSet<u64>,
    local: Option<LocalV1>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct LocalV1 {
    sequence: u64,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
}

async fn local_v1(node: &NodeHandle) -> anyhow::Result<LocalV1> {
    let view = node
        .state_machine
        .participant_read_at(
            7,
            1,
            target(7).mode,
            1,
            d2_raft::versioned_reads::ReadLimit {
                rows: 1000,
                bytes: 1_000_000,
                operations: 10_000,
            },
        )
        .await
        .map_err(|e| anyhow!("{e:?}"))?;
    assert_eq!(
        (view.shard, view.epoch, view.version, view.applied_prefix),
        (7, 1, 1, 1)
    );
    assert_eq!(view.authority, authority());
    assert_eq!(view.cohort, Some(cohort()));
    assert!(!view.entries.is_empty());
    Ok(LocalV1 {
        sequence: view.local_sequence,
        entries: view.entries.into_iter().collect(),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "private durable voter subprocess"]
async fn member() -> anyhow::Result<()> {
    let boot: Boot = serde_json::from_str(&std::env::var(CHILD)?)?;
    let bind: SocketAddr = LOCAL.parse()?;
    let listener = TcpListener::bind(boot.reopen.unwrap_or(bind)).await?;
    let raft = listener.local_addr()?;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let cluster = Cluster::new().in_group(7);
    let (node, _peer) = cluster
        .start_durable_grpc_for_test(1, boot.root.join("one"), listener, stopped, BTreeMap::new())
        .await?;
    let node = Arc::new(node);
    let (managed, local) = if boot.reopen.is_some() {
        // No reinitialization, re-admission or campaigning from the stale disk.
        node.raft.runtime_config().elect(false);
        assert!(node.raft.is_initialized().await?);
        let local = local_v1(&node).await?;
        assert!(matches!(
            Server::bind(node.clone(), identity(7), bind, BUDGET).await,
            Err(d2_raft::managed_rpc::Error::Unavailable)
        ));
        (None, Some(local))
    } else {
        d2_raft::initialize_cluster(
            &node.raft,
            BTreeMap::from([
                (1, raft.to_string()),
                (2, boot.peers[0].to_string()),
                (3, boot.peers[1].to_string()),
            ]),
        )
        .await?;
        node.raft
            .wait(Some(BUDGET))
            .metrics(|m| m.current_leader == Some(1), "initial leader")
            .await?;
        activate_fixture_shard(&node, 7).await?;
        (
            Some(Server::bind(node.clone(), identity(7), bind, BUDGET).await?),
            None,
        )
    };
    let graph = GraphService::start_managed(&node, bind, 7, 7, BUDGET).await?;
    let ready = Ready {
        pid: std::process::id(),
        raft,
        graph: graph.local_addr(),
        managed: managed.as_ref().map(Server::local_addr),
        voters: node
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .collect(),
        local,
    };
    fs::write(boot.root.join("ready.tmp"), serde_json::to_vec(&ready)?)?;
    fs::rename(boot.root.join("ready.tmp"), boot.root.join("ready.json"))?;
    std::future::pending().await
}

struct Voter(Child);
impl Drop for Voter {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
async fn start(boot: &Boot) -> anyhow::Result<(Voter, Ready)> {
    let mut voter = Voter(
        Command::new(std::env::current_exe()?)
            .args([
                "--ignored",
                "--exact",
                "fixed_membership::retired_restart::member",
                "--nocapture",
            ])
            .env(CHILD, serde_json::to_string(boot)?)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .spawn()?,
    );
    let path = boot.root.join("ready.json");
    let ready = tokio::time::timeout(BUDGET, async {
        loop {
            anyhow::ensure!(
                voter.0.try_wait()?.is_none(),
                "voter exited before readiness"
            );
            if path.try_exists()? {
                let info: Ready = serde_json::from_slice(&fs::read(&path)?)?;
                fs::remove_file(&path)?;
                assert_eq!(info.pid, voter.0.id());
                return Ok::<_, anyhow::Error>(info);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok((voter, ready))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_retired_voter_is_skipped_at_v1() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(90), exercise()).await?
}

async fn exercise() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let (coord, b) = tokio::try_join!(NodeProcess::start(9, true), NodeProcess::start(8, true))?;
    let cluster = Cluster::new().in_group(7);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let second = TcpListener::bind(LOCAL).await?;
    let third = TcpListener::bind(LOCAL).await?;
    let mut boot = Boot {
        root: root.to_owned(),
        peers: [second.local_addr()?, third.local_addr()?],
        reopen: None,
    };
    let (two, peer2) = cluster
        .start_durable_grpc_for_test(
            2,
            root.join("two"),
            second,
            stopped.clone(),
            BTreeMap::new(),
        )
        .await?;
    let two = Arc::new(two);
    let (three, peer3) = cluster
        .start_durable_grpc_for_test(3, root.join("three"), third, stopped, BTreeMap::new())
        .await?;
    for node in [&*two, &three] {
        node.raft.runtime_config().elect(false);
    }
    let (mut first, original) = start(&boot).await?;
    assert_eq!(original.voters, BTreeSet::from([1, 2, 3]));
    let disk = root.join("one/state.db/IDENTITY");
    let disk_id = fs::read(&disk)?;
    let primary = Proxy::start(original.managed.context("initial managed endpoint")?).await?;
    let mut config = json!({
        "binding":binding(),
        "coordinator":{"endpoint":coord.ready.control,"identity":identity(9)},
        "members":[{"endpoint":primary.address,"identity":identity(7),"graph_endpoint":original.graph},
                   {"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]
    });
    let path = root.join("service.json");
    fs::write(&path, serde_json::to_vec(&config)?)?;
    let mut writer = ServiceProcess::start(&path, root.join("writer.stdout")).await?;
    let (code, receipt) = post(
        writer.address,
        "/preview1/writes:submit",
        vertex(1, 7, "11"),
    )
    .await?;
    assert_eq!(code, 200, "{receipt}");
    assert_eq!(
        receipt["result"]["status"],
        json!({"type":"committed","ordinal":"1","visible":true})
    );
    let mut client = Fixed::new(grpc_channel(writer.grpc).await?);
    let before = primary.count();
    let session = client
        .open(open(Some(1)))
        .await?
        .into_inner()
        .session
        .context("initial V1")?;
    exact_read(&mut client, &session).await?;
    assert!(primary.count() > before);
    drop(client);
    writer.graceful_stop().await?;
    // Ensure neither survivor is behind V1 before the forced exit. State
    // application advances the metrics watch, so no election sleep is needed.
    for peer in [&*two, &three] {
        let mut changes = peer.raft.metrics();
        tokio::time::timeout(BUDGET, async {
            while !peer
                .state_machine
                .participant_visibility_info(7, 1, target(7).mode)
                .await
                .is_ok_and(|v| v.applied_prefix == 1)
            {
                changes.changed().await?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    }
    first.0.kill()?;
    assert!(!first.0.wait()?.success());

    // Let the surviving voter campaign on the normal election timer.
    two.raft.runtime_config().elect(true);
    two.raft
        .wait(Some(BUDGET))
        .metrics(|m| m.current_leader == Some(2), "successor")
        .await?;
    let voters = BTreeSet::from([2, 3]);
    let index = d2_raft::change_membership(&two.raft, voters.clone()).await?;
    three
        .raft
        .wait(Some(BUDGET))
        .metrics(
            |m| m.last_applied.is_some_and(|id| id.index >= index),
            "stable roster applied",
        )
        .await?;
    let bind: SocketAddr = LOCAL.parse()?;
    let id2 = Identity {
        node: 2,
        ..identity(7)
    };
    let current = Server::bind(two.clone(), id2.clone(), bind, BUDGET).await?;
    let authority = Server::bind(two.clone(), id2.clone(), bind, BUDGET).await?;
    let proof =
        d2_raft::managed_rpc::Client::new_grpc(authority.local_addr(), id2.clone(), BUDGET)?;

    boot.reopen = Some(original.raft);
    let (_restarted, cold) = start(&boot).await?;
    assert_ne!(original.pid, cold.pid);
    assert_eq!(original.raft, cold.raft);
    assert_eq!(fs::read(disk)?, disk_id);
    assert_eq!(cold.voters, original.voters);
    assert!(cold.managed.is_none());
    let local = cold.local.context("cold V1")?;
    assert_eq!(local, local_v1(&two).await?);
    let old_id = RemoteIdentity { group: 7, node: 1 };
    let metadata = metadata_identified(cold.graph, old_id, 7, BUDGET).await?;
    assert_eq!(metadata, (7, 1, local.sequence));
    assert_eq!(proof.certified_read_voters().await?, (index, voters));

    // Keep the original, counted managed ingress. Even a failed attempt to
    // forward to the closed backend increments its count.
    let source = Proxy::start(authority.local_addr()).await?;
    let data = Proxy::start(current.local_addr()).await?;
    config["members"][0]["graph_endpoint"] = json!(cold.graph);
    config["fixed_read_membership"] = json!({
        "source":{"endpoint":source.address,"identity":id2},
        "alternate":{"endpoint":data.address,"identity":id2}
    });
    fs::write(&path, serde_json::to_vec(&config)?)?;
    let retired = primary.count();
    let gateway = ServiceProcess::start(&path, root.join("guarded.stdout")).await?;
    let mut reader = Fixed::new(grpc_channel(gateway.grpc).await?);
    let attempts = data.count();
    let (entered, release) = source.hold_next();
    let mut request = reader.clone();
    let pending = tokio::spawn(async move { request.open(open(Some(1))).await });
    tokio::time::timeout(BUDGET, entered).await??;
    assert!(!pending.is_finished());
    assert_eq!((primary.count(), data.count()), (retired, attempts));
    release
        .send(())
        .map_err(|_| anyhow!("lost proof response"))?;
    let fresh = pending
        .await??
        .into_inner()
        .session
        .context("restored V1")?;
    exact_read(&mut reader, &fresh).await?;
    let reads = data.count() - attempts;
    assert!(reads > 0);

    authority.shutdown().await;
    let total = data.count();
    unavailable(reader.open(open(Some(1))).await.unwrap_err());
    assert_eq!((primary.count(), data.count()), (retired, total));
    exact_read(&mut reader, &fresh).await?;
    assert_eq!(
        metadata_identified(cold.graph, old_id, 7, BUDGET).await?,
        metadata
    );
    eprintln!(
        "node=1 pid={}->{} same_disk=true stale={:?} metadata={metadata:?} \
         matching_v1_entries={} certified_index={index} voters=[2,3] retired_calls=0 \
         current_calls={reads} V1=[7:11] no_proof=OutcomeUnknown pinned=unchanged",
        original.pid,
        cold.pid,
        cold.voters,
        local.entries.len()
    );
    drop(gateway);
    current.shutdown().await;
    stop.send(true)?;
    peer2.await?;
    peer3.await?;
    for node in [&*two, &three] {
        cluster.shutdown(node).await;
    }
    Ok(())
}
