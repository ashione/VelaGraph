//! A restarted participant can serve its own V3 while consumption is behind.
use super::*;
use crate::fixed_membership::Proxy;
use d2_raft::managed_rpc::{Client, NodeRef};
use d2_raft::versioned_reads::ReadLimit;

pub(super) fn edge(id: u8, edge: u64, partition: u32, to: u64) -> Value {
    json!({"external_id":format!("{id:02x}").repeat(16), "mutation":{"type":"create_edge",
        "edge":{"id":edge.to_string(),"from":{"partition":7,"id":"1"},
        "to":{"partition":partition,"id":to.to_string()},"label":"link","properties":{}}}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reachable_v3_rejects_fixed_v5_until_replay() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(90), scenario_lag()).await?
}

async fn scenario_lag() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (coord, a) = tokio::try_join!(NodeProcess::start(9, true), NodeProcess::start(7, true))?;
    let cluster = Cluster::new().in_group(8);
    let db = dir.path().join("b");
    let node = Arc::new(cluster.start_durable(1, &db).await?);
    node.raft
        .initialize(BTreeMap::from([(1, openraft::BasicNode::default())]))
        .await?;
    node.raft
        .wait(Some(BUDGET))
        .current_leader(1, "initial leader")
        .await?;
    activate_fixture_shard(&node, 8).await?;
    let ephemeral = "127.0.0.1:0".parse()?;
    let ctrl = Server::bind(node.clone(), identity(8), ephemeral, BUDGET).await?;
    let addr = ctrl.local_addr();
    let graph = GraphService::start_managed(&node, ephemeral, 8, 8, BUDGET).await?;
    let graph_addr = graph.local_addr();
    let gate = Proxy::start(addr).await?;
    let path = dir.path().join("gateway.json");
    fs::write(
        &path,
        serde_json::to_vec(&json!({"binding":binding(),
        "coordinator":{"endpoint":coord.ready.control,"identity":identity(9)},
        "members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},
                   {"endpoint":gate.address,"identity":identity(8),"graph_endpoint":graph_addr}]}))?,
    )?;
    let mut gateway = ServiceProcess::start(&path, dir.path().join("gateway.stdout")).await?;
    let mut fixed = Fixed::new(grpc_channel(gateway.grpc).await?);
    write(gateway.address, 1, vertex(1, 7, "1")).await?;
    write(gateway.address, 2, vertex(2, 8, "3")).await?;
    write(gateway.address, 3, edge(3, 11, 8, 3)).await?;
    let b = Client::new_grpc(addr, identity(8), BUDGET)?;
    let before = b.observe_read_visibility().await?;
    assert_eq!(before.applied_prefix(), Some(3));
    let original = before.generation().context("original leader")?;
    let snapshot = node.state_machine.clone().build_snapshot().await?;
    let cut = snapshot.meta.last_log_id.context("snapshot cut")?;
    graph.shutdown().await;
    ctrl.shutdown().await;
    stop_participant(&cluster, node).await?;
    // Install at the actual stopped log head. The vote and Raft log stay in place.
    fs::rename(db.join("state.db"), db.join("state.before-install"))?;
    {
        let mut state = Arc::new(StateMachine::open(db.join("state.db"))?);
        state
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await?;
        assert_eq!(state.applied().await, Some(cut));
        assert_eq!(prefix(&state).await?, 3);
    }
    let restored = Arc::new(cluster.start_durable(1, &db).await?);
    restored
        .raft
        .wait(Some(BUDGET))
        .current_leader(1, "restored leader")
        .await?;
    restored.raft.ensure_linearizable().await?;
    let ctrl = Server::bind(restored.clone(), identity(8), addr, BUDGET).await?;
    let graph = GraphService::start_managed(&restored, graph_addr, 8, 8, BUDGET).await?;
    let sample = b.observe_read_visibility().await?;
    let generation = sample.generation().context("restored leader")?;
    assert_ne!(original.incarnation, generation.incarnation);
    assert_eq!(sample.applied_prefix(), Some(3));

    let (last, healthy_keys) = commit_while_behind(&gateway, &gate, &a, &coord).await?;

    let mut older = http_query();
    older["read"]["version"] = json!("3");
    let (code, body) = post(gateway.address, "/preview1/queries:open", older).await?;
    assert_eq!(code, 200, "{body}");
    assert_eq!(body["result"]["session"]["version"], "3");
    assert_eq!(
        body["result"]["page"]["rows"],
        json!([{"type":"path","elements":[
        {"type":"vertex","partition":7,"id":"1"},{"type":"edge","partition":7,"id":"11"},
        {"type":"vertex","partition":8,"id":"3"}]}])
    );
    let v3 = fixed
        .open(pb::FixedOpenRequest {
            version: Some(3),
            ..grpc_open()
        })
        .await?
        .into_inner()
        .session
        .context("V3 session")?;
    assert_eq!(v3.version, 3);
    let old_rows = fixed
        .traverse(fixed_request(&v3, QUERY))
        .await?
        .into_inner();
    assert_eq!(old_rows.session.as_ref(), Some(&v3));
    assert_eq!(
        old_rows.data.as_ref().context("V3 rows")?.rows,
        [path_row(11, 8, 3)]
    );
    let (code, body) = post(gateway.address, "/preview1/queries:open", http_query()).await?;
    assert_eq!(code, 503, "{body}");
    assert_eq!(
        body["error"]["code"], "rejected_outcome_uncertain",
        "{body}"
    );
    assert!(body.get("result").is_none());
    let status = fixed.open(grpc_open()).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status}");
    assert_reason(&status, pb::error_detail::Reason::RejectedOutcomeUncertain);
    let lag = b.observe_read_visibility().await?;
    assert_eq!(
        (lag.generation(), lag.applied_prefix()),
        (Some(generation), Some(3))
    );
    gate.pause_advances(false);
    write(gateway.address, 5, last).await?;
    let caught = b.observe_read_visibility().await?;
    assert_eq!(
        (caught.generation(), caught.applied_prefix()),
        (Some(generation), Some(5))
    );
    let current = read_complete(gateway.address, &mut fixed, 1).await?;
    check_added_vertex(&mut fixed, &current).await?;
    assert_eq!(
        fixed
            .traverse(fixed_request(&v3, QUERY))
            .await?
            .into_inner(),
        old_rows
    );
    eprintln!("snapshot={cut} gateway={} restored_group=8 node=1 term={} certified_shard7_keys={} prefixes=5/3 fixed5=HTTP503/gRPCUnavailable withheld={} after_same_id=5/5 V5_paths=[7:1/7:10/7:1,7:1/7:11/8:3] retained_V3_paths=1",gateway.child.id(),generation.term,healthy_keys,gate.withheld());
    gateway.graceful_stop().await?;
    graph.shutdown().await;
    ctrl.shutdown().await;
    cluster.shutdown(&restored).await;
    Ok(())
}

pub(super) async fn commit_while_behind(
    gateway: &ServiceProcess,
    gate: &Proxy,
    a: &NodeProcess,
    coord: &NodeProcess,
) -> anyhow::Result<(Value, usize)> {
    // Only the consumer RPC is interrupted. V4 mutates shard 8, V5 mutates
    // shard 7, so neither plan relies on a stale sequence in its write shard.
    gate.pause_advances(true);
    let last = edge(5, 10, 7, 1);
    for (v, cmd) in [(4, vertex(4, 8, "99")), (5, last.clone())] {
        let (code, body) = post(gateway.address, "/preview1/writes:submit", cmd).await?;
        assert_eq!(code, 200, "{body}");
        assert_eq!(
            body["result"]["status"],
            json!({"type":"committed","ordinal":v.to_string(),"visible":false}),
            "{body}"
        );
    }
    assert!(gate.withheld() >= 2);
    let a = Client::new_grpc(a.ready.control, identity(7), BUDGET)?;
    let c = Client::new_grpc(coord.ready.control, identity(9), BUDGET)?;
    let proof = NodeRef::Remote(&c).terminal(&authority(), 1, 5).await?;
    let rows = NodeRef::Remote(&a)
        .read_terminal(
            &target(7),
            ReadLimit {
                rows: 1000,
                bytes: 1000000,
                operations: 10000,
            },
            &proof,
        )
        .await?;
    // This local-only path could look like a plausible query result on its own.
    for (kind, id) in [(b"/vertex/".as_slice(), 1u64), (b"/edge/", 10)] {
        let key = [
            b"graph/v2/p/",
            7u32.to_be_bytes().as_slice(),
            kind,
            &id.to_be_bytes(),
        ]
        .concat();
        assert!(
            rows.entries.contains_key(&key),
            "missing certified V5 key {key:?}"
        );
    }
    assert_eq!(a.observe_read_visibility().await?.applied_prefix(), Some(5));
    Ok((last, rows.entries.len()))
}

pub(super) async fn check_added_vertex(
    fixed: &mut Fixed,
    current: &pb::FixedSession,
) -> anyhow::Result<()> {
    // Reuse the verified V5 session to check the actual V4 change on shard 8.
    let mut added = fixed_request(current, "g.V(99).path()");
    added.query.as_mut().context("fixed query")?.partition = 8;
    let extra = fixed.traverse(added).await?.into_inner();
    assert_eq!(extra.session.as_ref(), Some(current));
    assert_eq!(
        extra.data.context("restored vertex")?.rows,
        [pb::Row {
            kind: Some(pb::row::Kind::Path(pb::Path {
                elements: vec![pb::QualifiedElement {
                    kind: Some(pb::qualified_element::Kind::Vertex(pb::Entity {
                        partition: 8,
                        id: 99
                    })),
                }]
            })),
        }]
    );
    Ok(())
}
