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

/// Read each participant's storage keys at the exact certified cut used by the gateway.
#[tokio::test]
#[ignore = "requires the running local managed fixture"]
async fn placement() -> anyhow::Result<()> {
    #[derive(Deserialize)]
    struct Route {
        identity: Identity,
        endpoint: SocketAddr,
    }

    #[derive(Deserialize)]
    struct Routes {
        coordinator: Route,
        members: Vec<Route>,
    }

    fn client(route: &Route) -> anyhow::Result<Client> {
        anyhow::ensure!(
            route.endpoint.ip().is_loopback(),
            "expected a loopback fixture endpoint"
        );
        Ok(Client::new_grpc(
            route.endpoint,
            route.identity.clone(),
            BUDGET,
        )?)
    }

    let routes: Routes = serde_json::from_str(&std::env::var("FIXED_PLACEMENT_ROUTES")?)?;
    let version = std::env::var("FIXED_PLACEMENT_VERSION")?.parse()?;
    let coordinator = client(&routes.coordinator)?;
    let proof = NodeRef::Remote(&coordinator)
        .terminal(&authority(), 1, version)
        .await?;
    let mut participants = Vec::new();
    for route in routes.members {
        let member = client(&route)?;
        let snap = NodeRef::Remote(&member)
            .read_terminal(&route.identity.target, limit(), &proof)
            .await?;
        let keys: Vec<_> = snap
            .entries
            .keys()
            .filter(|k| k.starts_with(b"graph/v2/p/"))
            .collect();
        participants.push(serde_json::json!({
            "identity": route.identity, "endpoint": route.endpoint, "shard": snap.shard,
            "epoch": snap.epoch, "version": snap.version, "applied_prefix": snap.applied_prefix,
            "local_sequence": snap.local_sequence, "keys": keys,
        }));
    }
    atomic_json(
        Path::new(&std::env::var("FIXED_PLACEMENT_OUTPUT")?),
        &participants,
    )
}

/// Client of the independent graph-service in the fixed proof-source drill.
#[tokio::test]
#[ignore = "started by fixed_proof_source.py with an isolated loopback gateway"]
async fn proof_source_read() -> anyhow::Result<()> {
    use replicated_graph::managed_gateway::GatewayClient;
    let addr: SocketAddr = std::env::var("PROOF_GATEWAY")?.parse()?;
    anyhow::ensure!(addr.ip().is_loopback());
    let client = GatewayClient::new(addr, binding());
    let path = PathBuf::from(std::env::var("PROOF_SESSION")?);
    let mode = std::env::var("PROOF_READ")?;
    let start = std::time::Instant::now();
    let session: Session = if mode == "held" {
        serde_json::from_slice(&fs::read(&path)?)?
    } else {
        let result = client
            .request(
                Operation::OpenSession {
                    version: Some(5),
                    ttl_millis: 60_000,
                },
                BUDGET,
            )
            .await;
        if mode == "refused" {
            assert!(matches!(result, Err(gateway::Error::Unknown)), "{result:?}");
            println!("fixed V5 Open: Unknown (no session or rows)");
            return Ok(());
        }
        let Reply::OpenSession(session) = result? else {
            anyhow::bail!("expected fixed session")
        };
        anyhow::ensure!(mode == "open" && session.version == 5);
        fs::write(&path, serde_json::to_vec(&session)?)?;
        session
    };
    assert_eq!(session.version, 5);
    for (part, text) in [
        (7, "g.V(1).out('knows').path()"),
        (8, "g.V(1).in('knows').path()"),
    ] {
        let query = Query {
            partition: part,
            text: text.to_owned(),
        };
        let Reply::Traverse {
            session: returned,
            query: echo,
            data,
        } = client
            .request(
                Operation::Traverse {
                    session: session.clone(),
                    query: query.clone(),
                },
                BUDGET,
            )
            .await?
        else {
            anyhow::bail!("expected traversal")
        };
        let expected: Vec<_> = [10, 12]
            .map(|id| {
                let mut path = vec![
                    QualifiedElement::Vertex {
                        partition: 7,
                        id: 1,
                    },
                    QualifiedElement::Edge { partition: 7, id },
                    QualifiedElement::Vertex {
                        partition: 8,
                        id: 1,
                    },
                ];
                if part == 8 {
                    path.reverse();
                }
                QueryRow::Path(path)
            })
            .into();
        assert_eq!((&returned, echo), (&session, query));
        assert_eq!(data.rows, expected);
        println!("V5 {text} {:?}", data.rows);
    }
    println!(
        "verified {mode}, complete_ms={}",
        start.elapsed().as_millis()
    );
    Ok(())
}
