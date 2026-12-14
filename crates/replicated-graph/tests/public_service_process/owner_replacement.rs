use super::*;
use replicated_graph::managed_gateway::{
    EdgeData, Entity, Error, GatewayClient, Mutation, Operation, PageCursor, Query, QueryPage,
    Reply, Session, Write, WriteStatus,
};
use replicated_graph::remote::query::{QualifiedElement, QueryCompleteness, QueryRow};

pub(super) async fn open(client: &GatewayClient, version: Option<u64>) -> anyhow::Result<Session> {
    let op = Operation::OpenSession {
        version,
        ttl_millis: 60_000,
    };
    match client.request(op, BUDGET).await? {
        Reply::OpenSession(session) => Ok(session),
        other => anyhow::bail!("unexpected open reply: {other:?}"),
    }
}

fn traverse(session: &Session) -> Operation {
    Operation::Traverse {
        session: session.clone(),
        query: Query {
            partition: 7,
            text: "g.V(1).out().path()".into(),
        },
    }
}

pub(super) async fn paths(
    client: &GatewayClient,
    session: &Session,
    v: u64,
    edges: &[u64],
) -> anyhow::Result<()> {
    assert_eq!(session.version, v);
    let reply = client.request(traverse(session), BUDGET).await?;
    let Reply::Traverse {
        session: returned,
        query,
        data,
    } = reply
    else {
        anyhow::bail!("unexpected traversal reply: {reply:?}")
    };
    assert_eq!(&returned, session);
    assert_eq!(query.partition, 7);
    assert_eq!(query.text, "g.V(1).out().path()");
    assert_eq!(data.completeness, QueryCompleteness::Unverified);
    let expected = edges.iter().copied().map(expected_path).collect::<Vec<_>>();
    assert_eq!(data.rows, expected);
    Ok(())
}

fn expected_path(id: u64) -> QueryRow {
    QueryRow::Path(vec![
        QualifiedElement::Vertex {
            partition: 7,
            id: 1,
        },
        QualifiedElement::Edge { partition: 7, id },
        QualifiedElement::Vertex {
            partition: 8,
            id: 2,
        },
    ])
}

fn write_config(
    config: &Path,
    coordinator: &NodeProcess,
    a: &NodeProcess,
    b: &NodeProcess,
) -> anyhow::Result<()> {
    fs::write(
        config,
        serde_json::to_vec(&json!({
            "binding": binding(), "coordinator": {"endpoint": coordinator.ready.control, "identity": identity(9)},
            "members": [
                {"endpoint": a.ready.control, "identity": identity(7), "graph_endpoint": a.ready.graph},
                {"endpoint": b.ready.control, "identity": identity(8), "graph_endpoint": b.ready.graph}
            ]
        }))?,
    )?;
    Ok(())
}

fn edge(request: u8, id: &str) -> Value {
    json!({
        "external_id": format!("{request:02x}").repeat(16),
        "mutation": {"type": "create_edge", "edge": {"id": id,
            "from": {"partition": 7, "id": "1"}, "to": {"partition": 8, "id": "2"},
            "label": "link", "properties": {}}}
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn warm_fixed_client_rejects_old_owner_after_same_address_replacement() -> anyhow::Result<()>
{
    let (coordinator, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("service.json");
    write_config(&config, &coordinator, &a, &b)?;
    let mut owner = ServiceProcess::start(&config, dir.path().join("owner.stdout")).await?;
    let mut peer = ServiceProcess::start(&config, dir.path().join("peer.stdout")).await?;
    let (http, grpc) = (owner.address, owner.grpc);
    let cached = GatewayClient::new(grpc, binding());
    let surviving = GatewayClient::new(peer.grpc, binding());
    for write in [vertex(1, 7, "1"), vertex(2, 8, "2"), edge(3, "10")] {
        let (status, body) = post(http, "/preview1/writes:submit", write).await?;
        assert_eq!(status, 200, "{body}");
    }
    let old = open(&cached, Some(3)).await?;
    paths(&cached, &old, 3, &[10]).await?;
    let (status, body) = post(peer.address, "/preview1/writes:submit", edge(4, "11")).await?;
    assert_eq!(status, 200, "{body}");
    paths(&cached, &old, 3, &[10]).await?;

    let peer_v4 = open(&surviving, Some(4)).await?;
    paths(&surviving, &peer_v4, 4, &[10, 11]).await?;
    let attempted = Write {
        external_id: [5; 16],
        mutation: Mutation::CreateEdge {
            edge: EdgeData {
                id: 12,
                from: Entity {
                    partition: 7,
                    id: 1,
                },
                to: Entity {
                    partition: 8,
                    id: 2,
                },
                label: "link".into(),
                properties: BTreeMap::new(),
            },
        },
    };
    let absent = Reply::Write {
        external_id: attempted.external_id,
        transaction_id: None,
        status: WriteStatus::Absent,
    };
    let caller_budget = Duration::from_secs(1);

    // HTTP 100 Continue pins an admitted request while actual SIGTERM closes
    // both listeners. B must make an independent admission during this window.
    let mut held = admitted_partial_probe(http).await?;
    tokio::try_join!(owner.graceful_stop(), async {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        wait_ingress_closed(http, grpc).await?;
        let started = std::time::Instant::now();
        assert_eq!(
            cached
                .request(Operation::Submit(attempted.clone()), caller_budget)
                .await,
            Err(Error::Unknown)
        );
        let elapsed = started.elapsed();
        assert_eq!(
            surviving
                .request(Operation::Status(attempted.clone()), BUDGET)
                .await?,
            absent
        );
        // An Absent status is a point-in-time observation. Check again after A exits.
        let (status, committed) =
            post(peer.address, "/preview1/writes:submit", edge(6, "13")).await?;
        assert_eq!(status, 200, "{committed}");
        assert_eq!(
            committed["result"]["status"],
            json!({"type":"committed","ordinal":"5","visible":true})
        );
        paths(&surviving, &peer_v4, 4, &[10, 11]).await?;
        eprintln!("drain: warm Submit id=05*16 budget={caller_budget:?} elapsed={elapsed:?} result=Unknown; B status=Absent; B committed edge 13 at V5");
        // The old HTTP/2 connection can already be closed here. Only the
        // reachable peer and replacement must return a typed ownership error.
        let during_drain = cached.request(traverse(&old), BUDGET).await.unwrap_err();
        eprintln!("warm owner channel after listener shutdown: {during_drain:?}");
        assert_eq!(
            surviving.request(traverse(&old), BUDGET).await,
            Err(Error::SessionUnavailable)
        );
        let new = open(&surviving, None).await?;
        assert_ne!(old.incarnation, new.incarnation);
        assert_eq!(new.incarnation, peer_v4.incarnation);
        paths(&surviving, &new, 5, &[10, 11, 13]).await?;
        // Getting A's complete response after B's read proves the old owner
        // actually remained live for the whole overlap.
        held.write_all(b"{}").await?;
        let mut response = Vec::new();
        tokio::time::timeout(BUDGET, held.read_to_end(&mut response)).await??;
        assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
        let body = response
            .windows(4)
            .position(|s| s == b"\r\n\r\n")
            .context("readiness response headers")?
            + 4;
        let data: Value = serde_json::from_slice(&response[body..])?;
        assert_eq!(data["state"], "fixed_session_read_captured");
        assert_eq!(data["version"], 5);
        Ok(())
    })?;
    assert_eq!(
        cached.request(traverse(&old), BUDGET).await,
        Err(Error::Unknown)
    );

    assert_eq!(
        surviving
            .request(Operation::Status(attempted.clone()), BUDGET)
            .await?,
        absent
    );
    paths(&surviving, &peer_v4, 4, &[10, 11]).await?;
    // Only this explicit submit to B can now admit the original command.
    let committed = surviving
        .request(Operation::Submit(attempted.clone()), BUDGET)
        .await?;
    assert!(
        matches!(&committed, Reply::Write { external_id, transaction_id: Some(_),
        status: WriteStatus::Committed { ordinal: 6, visible: true } } if *external_id == attempted.external_id),
        "{committed:?}"
    );
    assert_eq!(
        surviving
            .request(Operation::Status(attempted), BUDGET)
            .await?,
        committed
    );
    eprintln!(
        "after A exit: B status=Absent before explicit Submit; recovered receipt={committed:?}"
    );
    // Keep the original GatewayClient and its cached tonic channel. Rebinding
    // the sockets preserves the endpoint and binding, but changes the owner.
    let mut replacement = ServiceProcess::start_on(
        &config,
        dir.path().join("replacement.stdout"),
        5000,
        http,
        grpc,
    )
    .await?;
    assert_eq!((replacement.address, replacement.grpc), (http, grpc));
    let new = open(&cached, None).await?;
    assert_ne!(old.incarnation, new.incarnation);
    paths(&cached, &new, 6, &[10, 11, 12, 13]).await?;
    assert_eq!(
        cached.request(traverse(&old), BUDGET).await,
        Err(Error::SessionUnavailable)
    );
    let historical = open(&cached, Some(3)).await?;
    assert_eq!(historical.incarnation, new.incarnation);
    paths(&cached, &historical, 3, &[10]).await?;
    eprintln!(
        "rebound {grpc}; old V3 handle rejected, explicit V6 edges [10, 11, 12, 13], explicit V3 edge [10]"
    );
    replacement.graceful_stop().await?;
    peer.graceful_stop().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saturated_owner_replacement_fences_cursor_on_same_client() -> anyhow::Result<()> {
    use replicated_graph::managed_gateway::MAX_CONNECTIONS;
    use std::os::unix::process::ExitStatusExt;

    let (coordinator, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("service.json");
    write_config(&config, &coordinator, &a, &b)?;
    let mut owner = ServiceProcess::start(&config, dir.path().join("owner.stdout")).await?;
    let (http, grpc) = (owner.address, owner.grpc);
    let client = GatewayClient::new(grpc, binding());
    for (i, write) in [
        vertex(1, 7, "1"),
        vertex(2, 8, "2"),
        edge(3, "10"),
        edge(4, "11"),
    ]
    .into_iter()
    .enumerate()
    {
        let (code, receipt) = post(http, "/preview1/writes:submit", write).await?;
        assert_eq!(code, 200, "{receipt}");
        assert_eq!(
            receipt["result"]["status"],
            json!({"type":"committed","ordinal":(i+1).to_string(),"visible":true})
        );
    }
    let old = open(&client, Some(4)).await?;
    let page_op = |cursor: Option<PageCursor>| Operation::TraversePage {
        session: old.clone(),
        query: Query {
            partition: 7,
            text: "g.V(1).out().path()".into(),
        },
        cursor,
        page_size: 1,
    };
    let page = |reply: Reply| -> anyhow::Result<QueryPage> {
        let Reply::TraversePage { session, page, .. } = reply else {
            anyhow::bail!("expected fixed page: {reply:?}")
        };
        assert_eq!(session, old);
        assert_eq!(page.total, 2);
        Ok(page)
    };
    let first = page(client.request(page_op(None), BUDGET).await?)?;
    assert_eq!(first.offset, 0);
    assert_eq!(first.data.rows, [expected_path(10)]);
    let next = page_op(Some(first.next.context("missing owner cursor")?));
    let (code, receipt) = post(http, "/preview1/writes:submit", edge(5, "9")).await?;
    assert_eq!(code, 200, "{receipt}");
    assert_eq!(
        receipt["result"]["status"],
        json!({"type":"committed","ordinal":"5","visible":true})
    );

    // HTTP and gRPC share the gateway's work permits. Each 100 Continue
    // acknowledges an admitted handler waiting for its remaining body.
    let mut held = Vec::new();
    for _ in 1..MAX_CONNECTIONS {
        held.push(admitted_partial_probe(http).await?);
    }
    let last = page(client.request(next.clone(), BUDGET).await?)?;
    assert_eq!(last.offset, 1);
    assert_eq!(last.data.rows, [expected_path(11)]);
    assert!(last.next.is_none());
    held.push(admitted_partial_probe(http).await?);
    assert_eq!(
        client.request(next.clone(), BUDGET).await,
        Err(Error::Capacity)
    );
    owner.child.kill()?;
    assert_eq!(owner.child.wait()?.signal(), Some(9));
    drop(held);
    let mut replacement = ServiceProcess::start_on(
        &config,
        dir.path().join("replacement.stdout"),
        5000,
        http,
        grpc,
    )
    .await?;
    let historical = open(&client, Some(4)).await?;
    assert_ne!(historical.incarnation, old.incarnation);
    assert_eq!(
        client.request(next, BUDGET).await,
        Err(Error::SessionUnavailable)
    );
    paths(&client, &historical, 4, &[10, 11]).await?;
    let latest = open(&client, None).await?;
    paths(&client, &latest, 5, &[9, 10, 11]).await?;
    eprintln!("server permits: {}/{MAX_CONNECTIONS} old V4 continuation=[11]; {MAX_CONNECTIONS}/{MAX_CONNECTIONS} Capacity; SIGKILL, same endpoint and client, old cursor SessionUnavailable; recovered V4=[10,11] V5=[9,10,11]", MAX_CONNECTIONS-1);
    replacement.graceful_stop().await?;
    Ok(())
}
