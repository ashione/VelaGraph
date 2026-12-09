use super::*;
use replicated_graph::managed_gateway::{Error, GatewayClient, Operation, Query, Reply, Session};
use replicated_graph::remote::query::{QualifiedElement, QueryCompleteness, QueryRow};

async fn open(client: &GatewayClient, version: Option<u64>) -> anyhow::Result<Session> {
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

async fn paths(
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
    let expected = edges
        .iter()
        .map(|&id| {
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
        })
        .collect::<Vec<_>>();
    assert_eq!(data.rows, expected);
    Ok(())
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
    fs::write(
        &config,
        serde_json::to_vec(&json!({
            "binding": binding(), "coordinator": {"endpoint": coordinator.ready.control, "identity": identity(9)},
            "members": [
                {"endpoint": a.ready.control, "identity": identity(7), "graph_endpoint": a.ready.graph},
                {"endpoint": b.ready.control, "identity": identity(8), "graph_endpoint": b.ready.graph}
            ]
        }))?,
    )?;
    let mut owner = ServiceProcess::start(&config, dir.path().join("owner.stdout")).await?;
    let mut peer = ServiceProcess::start(&config, dir.path().join("peer.stdout")).await?;
    let (http, grpc) = (owner.address, owner.grpc);
    let cached = GatewayClient::new(grpc, binding());
    let surviving = GatewayClient::new(peer.grpc, binding());
    let edge = |request: u8, id: &str| {
        json!({
            "external_id": format!("{request:02x}").repeat(16),
            "mutation": {"type": "create_edge", "edge": {"id": id,
                "from": {"partition": 7, "id": "1"}, "to": {"partition": 8, "id": "2"},
                "label": "link", "properties": {}}}
        })
    };
    for write in [vertex(1, 7, "1"), vertex(2, 8, "2"), edge(3, "10")] {
        let (status, body) = post(http, "/preview1/writes:submit", write).await?;
        assert_eq!(status, 200, "{body}");
    }
    let old = open(&cached, Some(3)).await?;
    paths(&cached, &old, 3, &[10]).await?;
    let (status, body) = post(peer.address, "/preview1/writes:submit", edge(4, "11")).await?;
    assert_eq!(status, 200, "{body}");
    paths(&cached, &old, 3, &[10]).await?;

    // HTTP 100 Continue pins an admitted request while actual SIGTERM closes
    // both listeners. B must make an independent admission during this window.
    let mut held = admitted_partial_probe(http).await?;
    tokio::try_join!(owner.graceful_stop(), async {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        wait_ingress_closed(http, grpc).await?;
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
        paths(&surviving, &new, 4, &[10, 11]).await?;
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
        assert_eq!(data["version"], 4);
        Ok(())
    })?;
    assert_eq!(
        cached.request(traverse(&old), BUDGET).await,
        Err(Error::Unknown)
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
    paths(&cached, &new, 4, &[10, 11]).await?;
    assert_eq!(
        cached.request(traverse(&old), BUDGET).await,
        Err(Error::SessionUnavailable)
    );
    let historical = open(&cached, Some(3)).await?;
    assert_eq!(historical.incarnation, new.incarnation);
    paths(&cached, &historical, 3, &[10]).await?;
    eprintln!(
        "rebound {grpc}; old V3 handle rejected, explicit V4 edges [10, 11], explicit V3 edge [10]"
    );
    replacement.graceful_stop().await?;
    peer.graceful_stop().await?;
    Ok(())
}
