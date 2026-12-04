//! Fresh-volume member for the single-host Compose fixed-version drill.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the isolated Compose fixture"]
async fn member() -> anyhow::Result<()> {
    let directory = PathBuf::from(std::env::var("FIXED_DIRECTORY")?);
    let shard: u64 = std::env::var("FIXED_SHARD")?.parse()?;
    let id: u64 = std::env::var("FIXED_NODE")?.parse()?;
    let peers: BTreeMap<u64, String> = serde_json::from_str(&std::env::var("FIXED_PEERS")?)?;
    anyhow::ensure!(peers.contains_key(&id) && matches!(shard, 7..=9));
    let data = directory.join("data");
    fs::create_dir(&data).context("requires a fresh data directory")?;
    let listener = tokio::net::TcpListener::bind(std::env::var("FIXED_RAFT")?).await?;
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    let (handle, _raft_server) = Cluster::new()
        .in_group(shard)
        .start_durable_grpc_for_test(id, &data, listener, stopped)
        .await?;
    let node = Arc::new(handle);
    if id == 1 {
        node.raft
            .initialize(
                peers
                    .into_iter()
                    .map(|(id, addr)| (id, openraft::BasicNode { addr }))
                    .collect::<BTreeMap<_, _>>(),
            )
            .await?;
    }
    // Followers keep replicating while the driver exercises the current leader.
    loop {
        if node.raft.ensure_linearizable().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if node.state_machine.d1_metadata().await.is_none() {
        activate_fresh_member(
            &node,
            shard,
            &ProcessConfig {
                cohort: cohort(),
                members: vec![],
            },
        )
        .await?;
    }
    let mut identity = identity(shard);
    identity.node = id;
    let _managed = d2_raft::managed_rpc::grpc::Server::bind(
        node.clone(),
        identity.clone(),
        std::env::var("FIXED_MANAGED")?.parse()?,
        BUDGET,
    )
    .await?;
    let state = replicated_graph::remote::GraphState::from_managed(&node, shard, shard, BUDGET)?;
    let _graph = replicated_graph::remote::grpc::GrpcSnapshotService::start(
        &state,
        std::env::var("FIXED_GRAPH")?.parse()?,
    )
    .await?;
    let ready = directory.join("serving.json");
    // A probe must see the sequence advance within one term. A retired leader's
    // last record alone cannot authorize the fault injection or the replacement route.
    let mut sequence = 0_u64;
    loop {
        if node.raft.ensure_linearizable().await.is_ok() {
            let metrics = node.raft.metrics().borrow().clone();
            if metrics.current_leader == Some(id) {
                sequence += 1;
                atomic_json(
                    &ready,
                    &serde_json::json!({
                        "identity": identity, "term": metrics.current_term, "leader": id,
                        "voters": metrics.membership_config.membership().voter_ids().collect::<Vec<_>>(),
                        "binding": binding(), "sequence": sequence,
                    }),
                )?;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
