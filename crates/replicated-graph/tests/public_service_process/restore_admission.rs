//! Gateway stays up while shard 8 installs its snapshot and replays its durable log.
use super::*;
use d2_raft::StateMachine;
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};

type Fixed = pb::fixed_session_service_client::FixedSessionServiceClient<tonic::transport::Channel>;
const QUERY: &str = "g.V(1).out().path()";
const VERSION: u64 = 5;

fn http_query() -> Value {
    json!({"read":{"type":"exact","version":VERSION.to_string()},"ttl_millis":60000,
        "query":{"partition":7,"text":QUERY},"page_size":8})
}
fn grpc_open() -> pb::FixedOpenRequest {
    pb::FixedOpenRequest {
        context: context(),
        version: Some(VERSION),
        ttl_millis: 60000,
    }
}
async fn write(address: SocketAddr, ordinal: u64, mutation: Value) -> anyhow::Result<()> {
    let (code, body) = post(address, "/preview1/writes:submit", mutation).await?;
    assert_eq!(code, 200, "{body}");
    assert_eq!(
        body["result"]["status"],
        json!({"type":"committed","ordinal":ordinal.to_string(),"visible":true})
    );
    Ok(())
}
fn assert_http_paths(body: &Value, local_target: u64) {
    let result = &body["result"];
    assert_eq!(result["session"]["version"], VERSION.to_string());
    let paths = [(10u64, 7u32, local_target), (11, 8, 3)];
    let http_paths = paths.map(|(edge, partition, id)| {
        json!({"type":"path","elements":[
            {"type":"vertex","partition":7,"id":"1"},
            {"type":"edge","partition":7,"id":edge.to_string()},
            {"type":"vertex","partition":partition,"id":id.to_string()}
        ]})
    });
    assert_eq!(result["page"]["rows"], json!(http_paths));
    assert!(result["page"]["next"].is_null());
}
async fn read_complete(
    address: SocketAddr,
    fixed: &mut Fixed,
    local_target: u64,
) -> anyhow::Result<pb::FixedSession> {
    let (code, body) = post(address, "/preview1/queries:open", http_query()).await?;
    assert_eq!(code, 200, "{body}");
    assert_http_paths(&body, local_target);
    let paths = [(10u64, 7u32, local_target), (11, 8, 3)];
    let session = fixed
        .open(grpc_open())
        .await?
        .into_inner()
        .session
        .context("V5 session")?;
    assert_eq!(session.version, VERSION);
    let response = fixed
        .traverse(fixed_request(&session, QUERY))
        .await?
        .into_inner();
    assert_eq!(response.session.as_ref(), Some(&session));
    assert_eq!(
        response.data.context("fixed result")?.rows,
        paths.map(|(edge, partition, id)| path_row(edge, partition, id))
    );
    Ok(session)
}
fn path_row(edge: u64, partition: u32, id: u64) -> pb::Row {
    use pb::qualified_element::Kind::{Edge, Vertex};
    let element = |kind| pb::QualifiedElement { kind: Some(kind) };
    pb::Row {
        kind: Some(pb::row::Kind::Path(pb::Path {
            elements: vec![
                element(Vertex(pb::Entity {
                    partition: 7,
                    id: 1,
                })),
                element(Edge(pb::Entity {
                    partition: 7,
                    id: edge,
                })),
                element(Vertex(pb::Entity { partition, id })),
            ],
        })),
    }
}
// OpenRaft joins the core and tick task, but its state-machine worker can
// still own the DB. Take the last strong reference and close it here before
// moving the directory. A leaked owner must fail the test, not trigger a retry.
async fn stop_participant(cluster: &Cluster, node: Arc<NodeHandle>) -> anyhow::Result<()> {
    let mut state = node.state_machine.clone();
    cluster.shutdown(&node).await;
    drop(node);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match Arc::try_unwrap(state) {
            Ok(owned) => {
                drop(owned);
                return Ok(());
            }
            Err(shared) => {
                anyhow::ensure!(
                    tokio::time::Instant::now() < deadline,
                    "shard 8 state machine still has {} owners before restore",
                    Arc::strong_count(&shared)
                );
                state = shared;
                tokio::task::yield_now().await;
            }
        }
    }
}

async fn prefix(state: &StateMachine) -> anyhow::Result<u64> {
    Ok(state
        .participant_visibility_info(8, 1, target(8).mode)
        .await
        .map_err(|e| anyhow!("{e:?}"))?
        .applied_prefix)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fixed_target_requires_restored_participant() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(90), scenario()).await?
}
async fn scenario() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (coord, a) = tokio::try_join!(NodeProcess::start(9, true), NodeProcess::start(7, true))?;
    let db = dir.path().join("participant");
    let cluster = Cluster::new().in_group(8);
    let node = Arc::new(cluster.start_durable(1, &db).await?);
    node.raft
        .initialize(BTreeMap::from([(1, openraft::BasicNode::default())]))
        .await?;
    node.raft
        .wait(Some(BUDGET))
        .metrics(|m| m.current_leader == Some(1), "initial leader")
        .await?;
    activate_fixture_shard(&node, 8).await?;
    let ephemeral = "127.0.0.1:0".parse()?;
    let control = Server::bind(node.clone(), identity(8), ephemeral, BUDGET).await?;
    let graph = GraphService::start_managed(&node, ephemeral, 8, 8, BUDGET).await?;
    let (control_addr, graph_addr) = (control.local_addr(), graph.local_addr());
    let path = dir.path().join("service.json");
    fs::write(
        &path,
        serde_json::to_vec(&json!({
            "binding":binding(),"coordinator":{"endpoint":coord.ready.control,"identity":identity(9)},
            "members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},
                       {"endpoint":control_addr,"identity":identity(8),"graph_endpoint":graph_addr}]
        }))?,
    )?;
    let mut gateway = ServiceProcess::start(&path, dir.path().join("service.stdout")).await?;
    let mut fixed = Fixed::new(grpc_channel(gateway.grpc).await?);
    for (id, partition) in [(1, 7), (2, 7), (3, 8)] {
        write(
            gateway.address,
            id.into(),
            vertex(id, partition, &id.to_string()),
        )
        .await?;
    }
    assert_eq!(prefix(&node.state_machine).await?, 3);
    let snapshot = node.state_machine.clone().build_snapshot().await?;
    for (ordinal, edge, partition, id) in [(4, 10, 7, 2), (5, 11, 8, 3)] {
        let mutation = json!({
            "external_id":format!("{ordinal:02x}").repeat(16),
            "mutation":{"type":"create_edge","edge":{
                "id":edge.to_string(),"from":{"partition":7,"id":"1"},
                "to":{"partition":partition,"id":id.to_string()},"label":"link","properties":{}
            }}
        });
        write(gateway.address, ordinal, mutation).await?;
    }
    read_complete(gateway.address, &mut fixed, 2).await?;
    assert_eq!(prefix(&node.state_machine).await?, VERSION);
    let target_log = node
        .state_machine
        .applied()
        .await
        .context("applied V5 log")?;
    anyhow::ensure!(
        snapshot
            .meta
            .last_log_id
            .is_some_and(|cut| cut < target_log),
        "snapshot must precede the target log"
    );
    graph.shutdown().await;
    control.shutdown().await;
    stop_participant(&cluster, node).await?;
    // Keep the Raft log and move aside the newer state so installation must supply V3.
    fs::rename(db.join("state.db"), db.join("state.before-snapshot.db"))?;
    {
        let state = Arc::new(StateMachine::open(db.join("state.db"))?);
        assert!(state.applied().await.is_none());
        let mut target = state.clone();
        let pause = state.pause_state().await;
        {
            let mut restore =
                std::pin::pin!(target.install_snapshot(&snapshot.meta, snapshot.snapshot));
            assert!(futures::poll!(&mut restore).is_pending());
            let (code, body) =
                post(gateway.address, "/preview1/queries:open", http_query()).await?;
            assert_eq!(code, 503, "{body}");
            assert_eq!(body["error"]["code"], "outcome_unknown", "{body}");
            assert!(body.get("result").is_none(), "{body}");
            let status = fixed.open(grpc_open()).await.unwrap_err();
            assert_eq!(status.code(), tonic::Code::Unavailable, "{status}");
            assert_reason(&status, pb::error_detail::Reason::OutcomeUnknown);
            eprintln!(
                "gateway={} blocked snapshot={:?} target=V5 HTTP={code} gRPC={:?}",
                gateway.child.id(),
                snapshot.meta.last_log_id,
                status.code()
            );
            drop(pause);
            tokio::time::timeout(BUDGET, restore).await??;
        }
        assert_eq!(state.applied().await, snapshot.meta.last_log_id);
        assert_eq!(prefix(&state).await?, 3);
    }
    let restored = Arc::new(cluster.start_durable(1, &db).await?);
    restored
        .raft
        .wait(Some(BUDGET))
        .metrics(
            |m| m.current_leader == Some(1) && m.last_applied >= Some(target_log),
            "restored leader applied target log",
        )
        .await?;
    restored.raft.ensure_linearizable().await?;
    assert_eq!(prefix(&restored.state_machine).await?, VERSION);
    let control = Server::bind(restored.clone(), identity(8), control_addr, BUDGET).await?;
    let graph = GraphService::start_managed(&restored, graph_addr, 8, 8, BUDGET).await?;
    read_complete(gateway.address, &mut fixed, 2).await?;
    eprintln!("gateway={} restored_prefix=3 replayed_prefix={VERSION} target_log={target_log} HTTP/gRPC paths=[7:1/7:10/7:2,7:1/7:11/8:3]", gateway.child.id());
    gateway.graceful_stop().await?;
    graph.shutdown().await;
    control.shutdown().await;
    cluster.shutdown(&restored).await;
    Ok(())
}

#[path = "reachable_restore.rs"]
mod reachable;

#[path = "observation_expiry.rs"]
mod expiry;

#[cfg(target_os = "linux")]
#[path = "participant_restart.rs"]
mod restart;
