//! Exercise the per-process Submit mutex through HTTP, with a separate gateway
//! on the same coordinator and shards. The barrier holds a real lookup reply.
use super::*;
use crate::owner_replacement::{open as open_session, paths};
use replicated_graph::managed_gateway::GatewayClient;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::Instant;

const SUBMIT: &str = "/preview1/writes:submit";
const QUEUED_MS: u64 = 3_000;

fn edge(id: u8, edge: u64) -> Value {
    json!({"external_id":format!("{id:02x}").repeat(16),"mutation":{"type":"create_edge",
        "edge":{"id":edge.to_string(),"from":{"partition":7,"id":"1"},"to":{"partition":8,"id":"2"},
        "label":"link","properties":{}}}})
}

fn committed(reply: (u16, Value), id: u8, ordinal: u64) -> Value {
    let (status, body) = reply;
    assert_eq!(status, 200, "{body}");
    let receipt = &body["result"];
    assert_eq!(receipt["external_id"], format!("{id:02x}").repeat(16));
    assert!(receipt["transaction_id"].is_string());
    assert_eq!(
        receipt["status"],
        json!({"type":"committed","ordinal":ordinal.to_string(),"visible":true})
    );
    body
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_submit_keeps_peer_readable_and_writable() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(60), scenario()).await?
}

async fn scenario() -> anyhow::Result<()> {
    let (coord, left, right) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let proxy = Proxy::start(coord.ready.control).await?;
    let dir = tempfile::tempdir()?;
    let gateway = |name: &str, endpoint: SocketAddr| -> anyhow::Result<_> {
        let config = dir.path().join(format!("{name}.json"));
        fs::write(
            &config,
            serde_json::to_vec(&json!({
                "binding":binding(), "coordinator":{"endpoint":endpoint,"identity":identity(9)},
                "members":[{"endpoint":left.ready.control,"identity":identity(7),"graph_endpoint":left.ready.graph},
                           {"endpoint":right.ready.control,"identity":identity(8),"graph_endpoint":right.ready.graph}]
            }))?,
        )?;
        Ok((config, dir.path().join(format!("{name}.stdout"))))
    };
    let (config_a, output_a) = gateway("a", proxy.address)?;
    let (config_b, output_b) = gateway("b", coord.ready.control)?;
    let (a, b) = tokio::try_join!(
        ServiceProcess::start(&config_a, output_a),
        ServiceProcess::start(&config_b, output_b)
    )?;
    for (id, write) in [
        (1, vertex(1, 7, "1")),
        (2, vertex(2, 8, "2")),
        (3, edge(3, 10)),
    ] {
        committed(post(b.address, SUBMIT, write).await?, id, id.into());
    }
    let reads = GatewayClient::new(b.grpc, binding());
    let old = open_session(&reads, Some(3)).await?;
    let (entered, release) = proxy.hold_next();
    let address = a.address;
    let holder = tokio::spawn(async move { post(address, SUBMIT, edge(5, 12)).await });
    tokio::time::timeout(BUDGET, entered).await??;
    let lookups = || proxy.forward.request_lookups.lock().unwrap().clone();
    assert_eq!(
        lookups(),
        [vec![5; 16]],
        "A holds Submit after its real request lookup"
    );
    let queued = edge(6, 13);
    let bytes = serde_json::to_vec(&queued)?;
    let start = Instant::now();
    // 100 Continue acknowledges HTTP admission. The coordinator proxy observes
    // dispatch separately. Send the complete command at the original deadline.
    let mut socket = admitted_post(address, SUBMIT, bytes.len(), QUEUED_MS).await?;
    socket.write_all(&bytes).await?;
    let expired = tokio::spawn(async move {
        let mut response = Vec::new();
        socket.read_to_end(&mut response).await?;
        Ok::<_, std::io::Error>((start.elapsed(), response))
    });

    paths(&reads, &old, 3, &[10]).await?;
    committed(post(b.address, SUBMIT, edge(4, 11)).await?, 4, 4);
    let fresh = open_session(&reads, None).await?;
    paths(&reads, &fresh, 4, &[10, 11]).await?;
    paths(&reads, &old, 3, &[10]).await?;
    let peer_done = start.elapsed();
    let (elapsed, response) = tokio::time::timeout(BUDGET, expired).await???;
    assert!(
        elapsed >= Duration::from_millis(QUEUED_MS),
        "early completion after {elapsed:?}"
    );
    let outcome = if response.is_empty() {
        "EOF at delivery deadline"
    } else {
        assert!(response.starts_with(b"HTTP/1.1 503 "), "{response:?}");
        let body = response
            .windows(4)
            .position(|v| v == b"\r\n\r\n")
            .context("response headers")?
            + 4;
        let error: Value = serde_json::from_slice(&response[body..])?;
        assert_eq!(error["error"]["code"], "outcome_unknown");
        "503 outcome_unknown"
    };
    assert!(
        !holder.is_finished(),
        "A completed before we released its lookup"
    );
    assert_eq!(
        lookups(),
        [vec![5; 16]],
        "expired request reached coordinator"
    );
    release.send(()).map_err(|_| anyhow!("lost held reply"))?;
    committed(holder.await??, 5, 5);
    let (status, absent) = post(b.address, "/preview1/writes:status", queued.clone()).await?;
    assert_eq!(status, 200, "{absent}");
    assert_eq!(absent["result"]["status"], json!({"type":"absent"}));
    assert!(
        !lookups().contains(&vec![6; 16]),
        "late lookup after slot release"
    );
    assert_eq!(absent["result"]["external_id"], queued["external_id"]);
    assert!(absent["result"]["transaction_id"].is_null());
    let before_retry = open_session(&reads, None).await?;
    paths(&reads, &before_retry, 5, &[10, 11, 12]).await?;
    let recovered = committed(post(address, SUBMIT, queued.clone()).await?, 6, 6);
    assert_eq!(
        post(address, SUBMIT, queued).await?,
        (200, recovered.clone())
    );
    let latest = open_session(&reads, None).await?;
    paths(&reads, &latest, 6, &[10, 11, 12, 13]).await?;
    eprintln!(
        "A={} B={} queued_id={} budget_ms={QUEUED_MS} elapsed={elapsed:?} outcome={outcome}\n\
         peer V3=[10] V4=[10,11] completed at {peer_done:?} before A was released\n\
         before retry V5=[10,11,12]; after retry V6=[10,11,12,13] receipt={recovered}",
        a.child.id(),
        b.child.id(),
        "06".repeat(16)
    );
    Ok(())
}
