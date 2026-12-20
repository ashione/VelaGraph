//! Four in-flight public Fetch calls share one connection to B.
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

// Forward the HTTP/2 handshake. Starting at the first HEADERS, hold the
// original bytes until all four distinct unary requests have ended. No
// response can complete on this connection before all four calls are in flight.
async fn relay(
    listener: TcpListener,
    gateway: SocketAddr,
    report: tokio::sync::oneshot::Sender<Vec<u32>>,
) -> anyhow::Result<()> {
    let (mut client, _) = listener.accept().await?;
    drop(listener);
    let mut server = TcpStream::connect(gateway).await?;
    let (mut requests, mut replies) = client.split();
    let (mut upstream, mut downstream) = server.split();
    let forward = async {
        let mut preface = [0; 24];
        requests.read_exact(&mut preface).await?;
        assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
        downstream.write_all(&preface).await?;
        let mut held = Vec::new();
        let mut streams = BTreeMap::new();
        for _ in 0..64 {
            let mut h = [0; 9];
            requests.read_exact(&mut h).await?;
            let size = u32::from_be_bytes([0, h[0], h[1], h[2]]) as usize;
            anyhow::ensure!(
                held.len() + 9 + size <= 64 * 1024,
                "request gate byte limit"
            );
            let id = u32::from_be_bytes(h[5..9].try_into()?);
            let (kind, end_stream) = (h[3], h[4] & 1 != 0);
            held.extend_from_slice(&h);
            let payload = held.len();
            held.resize(payload + size, 0);
            requests.read_exact(&mut held[payload..]).await?;
            match kind {
                1 => {
                    // HEADERS
                    anyhow::ensure!(
                        id % 2 == 1 && !end_stream && streams.insert(id, false).is_none()
                    );
                }
                0 if end_stream => {
                    // DATA
                    let ended = streams.get_mut(&id).context("missing request headers")?;
                    assert!(!*ended);
                    *ended = true;
                }
                3 | 7 => anyhow::bail!("unexpected reset or shutdown at gate"),
                _ => {}
            }
            if streams.is_empty() {
                downstream.write_all(&held).await?;
                held.clear();
            } else if streams.len() == 4 && streams.values().all(|done| *done) {
                report
                    .send(streams.keys().copied().collect())
                    .map_err(|_| anyhow!("gate receiver gone"))?;
                downstream.write_all(&held).await?;
                tokio::io::copy(&mut requests, &mut downstream).await?;
                anyhow::bail!("client disconnected before assertions")
            }
        }
        anyhow::bail!("request gate frame limit")
    };
    tokio::select! {
        result = forward => result,
        result = tokio::io::copy(&mut upstream, &mut replies) => {
            anyhow::bail!("gateway disconnected before assertions: {result:?}")
        }
    }
}

async fn fetch(
    mut client: QueryServiceClient<Channel>,
    lease: &Lease,
    cursor: &pb::Cursor,
    nonce: u8,
) -> Result<pb::FetchResponse, tonic::Status> {
    let mut request = lease.fetch();
    request.cursor = Some(cursor.clone());
    let identity = Some(call_identity(nonce));
    request.context = Some(pb::Context {
        version: 2,
        timeout_millis: 15_000,
        identity: identity.clone(),
    });
    match client.fetch(request).await {
        Ok(response) => {
            let reply = response.into_inner();
            assert_eq!(reply.identity, identity);
            assert_eq!(reply.session.as_ref(), Some(&lease.session));
            assert_eq!(reply.query, Some(query()));
            assert_eq!(reply.cursor.as_ref(), Some(cursor));
            assert_eq!(reply.page_size, 1);
            Ok(reply)
        }
        Err(error) => {
            let detail =
                replicated_graph::managed_gateway::decode_grpc_error_detail(&error).unwrap();
            assert_eq!(detail.identity, identity);
            Err(error)
        }
    }
}

fn page(edge: u64, offset: u32, total: u32, next: Option<pb::Cursor>) -> pb::Page {
    pb::Page {
        rows: vec![row(edge)],
        completeness: pb::Completeness::Unverified as i32,
        next,
        offset,
        total,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_channel_preserves_each_fetch_identity_and_owner() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut a, mut b, _nodes) = seeded_pair(dir.path(), None).await?;
    let foreign = http_lease(a.address).await?;
    let mut direct = QueryServiceClient::new(grpc_channel(b.grpc).await?);
    let old = grpc_lease(&mut direct).await?;
    assert_ne!(foreign.session.incarnation, old.session.incarnation);
    assert_ne!(foreign.next, old.next);
    let (status, write) = post(b.address, "/preview1/writes:submit", edge(5, 9)).await?;
    assert_eq!(status, 200);
    assert_eq!(
        write["result"]["status"],
        json!({"type":"committed","ordinal":"5","visible":true})
    );
    let opened = direct.open(grpc_open(5, 1)).await?.into_inner();
    assert_eq!(opened.query, Some(query()));
    assert_eq!(opened.page_size, 1);
    let first = opened.page.context("V5 first page")?;
    let fresh = Lease {
        session: opened.session.context("V5 owner")?,
        next: first.next.clone().context("V5 next")?,
    };
    assert_eq!(fresh.session.version, 5);
    assert_ne!(fresh.session.token, old.session.token);
    assert_eq!(fresh.session.incarnation, old.session.incarnation);
    assert_eq!(first, page(9, 0, 3, Some(fresh.next.clone())));
    drop(direct);

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = listener.local_addr()?;
    let (report, mut gate) = tokio::sync::oneshot::channel::<Vec<u32>>();
    let exercise = async {
        let rpc = QueryServiceClient::new(grpc_channel(endpoint).await?);
        let (v4, wrong_owner, wrong_cursor, v5) = tokio::join!(
            fetch(rpc.clone(), &old, &old.next, 1),
            fetch(rpc.clone(), &foreign, &foreign.next, 2),
            fetch(rpc.clone(), &old, &foreign.next, 3),
            fetch(rpc.clone(), &fresh, &fresh.next, 4),
        );
        let observed = gate
            .try_recv()
            .context("missing single-connection evidence")?;
        assert_eq!(observed.len(), 4);
        eprintln!("one connection to B, held complete HTTP/2 requests {observed:?}");
        rpc_error(
            &wrong_owner.unwrap_err(),
            Code::FailedPrecondition,
            Reason::SessionUnavailable,
        );
        rpc_error(
            &wrong_cursor.unwrap_err(),
            Code::FailedPrecondition,
            Reason::IdentityMismatch,
        );
        assert_eq!(v4?.page, Some(page(11, 1, 2, None)));
        let second = v5?.page.context("V5 second page")?;
        let last = second.next.clone().context("V5 continuation")?;
        assert_eq!(second, page(10, 1, 3, Some(last.clone())));
        assert_eq!(
            fetch(rpc.clone(), &fresh, &last, 5).await?.page,
            Some(page(11, 2, 3, None))
        );
        assert_eq!(
            fetch(rpc, &old, &old.next, 6).await?.page,
            Some(page(11, 1, 2, None))
        );
        eprintln!("B Fetch nonce 1 V4 [11], 2 foreign SESSION_UNAVAILABLE, 3 swapped IDENTITY_MISMATCH, 4 V5 [10], 5 tail [11], 6 V4 replay [11]");
        Ok::<_, anyhow::Error>(())
    };
    tokio::time::timeout(BUDGET, async {
        tokio::select! {
            result = relay(listener, b.grpc, report) => result,
            result = exercise => result,
        }
    })
    .await??;
    retained(a.address, &foreign).await?;
    eprintln!("A HTTP original V4 [11] retained");
    a.graceful_stop().await?;
    b.graceful_stop().await?;
    Ok(())
}
