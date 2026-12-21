//! Real HTTP/gRPC result leases share an owner-local budget.
use super::*;
use pb::error_detail::Reason;
use pb::query_service_client::QueryServiceClient;
use pb::readiness_service_client::ReadinessServiceClient;
use tonic::{transport::Channel, Code};

const QUERY: &str = "g.V(1).out('link').path()";
const OPEN: &str = "/preview1/queries:open";
const FETCH: &str = "/preview1/queries:fetch";
const CLOSE: &str = "/preview1/queries:close";
const READY: &str = "/preview1/readiness";
const LEASE_MS: u64 = 60_000;

fn query() -> pb::Query {
    pb::Query {
        partition: 7,
        text: QUERY.into(),
    }
}
fn query_json() -> Value {
    json!({"partition":7,"text":QUERY})
}
fn http_open(version: u64, page_size: u32) -> Value {
    json!({"read":{"type":"exact","version":version.to_string()},"ttl_millis":LEASE_MS,
           "query":query_json(),"page_size":page_size})
}
fn grpc_open(version: u64, page_size: u32) -> pb::OpenRequest {
    pb::OpenRequest {
        context: context(),
        read: Some(pb::ReadSelector {
            kind: Some(pb::read_selector::Kind::Exact(version)),
        }),
        ttl_millis: LEASE_MS,
        query: Some(query()),
        page_size,
        profile: None,
    }
}
fn path(id: u64) -> Value {
    json!({"type":"path","elements":[{"type":"vertex","partition":7,"id":"1"},
        {"type":"edge","partition":7,"id":id.to_string()},
        {"type":"vertex","partition":8,"id":"1"}]})
}
fn row(id: u64) -> pb::Row {
    use pb::qualified_element::Kind;
    pb::Row {
        kind: Some(pb::row::Kind::Path(pb::Path {
            elements: vec![
                pb::QualifiedElement {
                    kind: Some(Kind::Vertex(pb::Entity {
                        partition: 7,
                        id: 1,
                    })),
                },
                pb::QualifiedElement {
                    kind: Some(Kind::Edge(pb::Entity { partition: 7, id })),
                },
                pb::QualifiedElement {
                    kind: Some(Kind::Vertex(pb::Entity {
                        partition: 8,
                        id: 1,
                    })),
                },
            ],
        })),
    }
}
fn edge(id: u8, edge: u64) -> Value {
    json!({"external_id":format!("{id:02x}").repeat(16),"mutation":{"type":"create_edge",
        "edge":{"id":edge.to_string(),"from":{"partition":7,"id":"1"},
        "to":{"partition":8,"id":"1"},"label":"link","properties":{}}}})
}
fn bad(response: (u16, Value), status: u16, code: &str) {
    assert_eq!(
        response,
        (
            status,
            json!({"api":"velagraph.http.preview1","error":{"code":code}})
        )
    );
}
fn rpc_error(status: &tonic::Status, code: Code, reason: Reason) {
    assert_eq!(status.code(), code);
    assert_reason(status, reason);
}

struct Lease {
    session: pb::Session,
    next: pb::Cursor,
}
impl Lease {
    fn fetch(&self) -> pb::FetchRequest {
        pb::FetchRequest {
            context: context(),
            session: Some(self.session.clone()),
            query: Some(query()),
            cursor: Some(self.next.clone()),
            page_size: 1,
        }
    }
    fn fetch_json(&self) -> Value {
        let next = self
            .next
            .token
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        json!({"session":session_json(&self.session),"query":query_json(),"cursor":next,"page_size":1})
    }
}
async fn http_lease(address: SocketAddr) -> anyhow::Result<Lease> {
    http_lease_with_ttl(address, LEASE_MS).await
}
async fn http_lease_with_ttl(address: SocketAddr, ttl: u64) -> anyhow::Result<Lease> {
    let mut request = http_open(4, 1);
    request["ttl_millis"] = json!(ttl);
    let (status, body) = post(address, OPEN, request).await?;
    assert_eq!(status, 200, "{body}");
    let opened = &body["result"];
    assert_eq!(opened["query"], query_json());
    assert_eq!(opened["page_size"], 1);
    let page = &opened["page"];
    assert_eq!(page["rows"], json!([path(10)]));
    assert_eq!(page["offset"], 0);
    assert_eq!(page["total"], 2);
    assert_eq!(page["completeness"], "unverified");
    let session = session_proto(&opened["session"]);
    assert_eq!(session.version, 4);
    Ok(Lease {
        session,
        next: pb::Cursor {
            token: decode_hex(&page["next"]),
        },
    })
}
async fn grpc_lease(client: &mut QueryServiceClient<Channel>) -> anyhow::Result<Lease> {
    let opened = client.open(grpc_open(4, 1)).await?.into_inner();
    assert_eq!(opened.query, Some(query()));
    assert_eq!(opened.page_size, 1);
    let page = opened.page.context("first page")?;
    assert_eq!(page.rows, vec![row(10)]);
    assert_eq!((page.offset, page.total), (0, 2));
    assert_eq!(page.completeness, pb::Completeness::Unverified as i32);
    let session = opened.session.context("session")?;
    assert_eq!(session.version, 4);
    Ok(Lease {
        session,
        next: page.next.context("cursor")?,
    })
}
async fn blocked(
    address: SocketAddr,
    client: &mut QueryServiceClient<Channel>,
) -> anyhow::Result<()> {
    bad(
        post(address, OPEN, http_open(4, 1)).await?,
        429,
        "resource_exhausted",
    );
    rpc_error(
        &client.open(grpc_open(4, 1)).await.unwrap_err(),
        Code::ResourceExhausted,
        Reason::ResourceExhausted,
    );
    Ok(())
}
async fn retained(address: SocketAddr, lease: &Lease) -> anyhow::Result<()> {
    let (status, body) = post(address, FETCH, lease.fetch_json()).await?;
    assert_eq!(status, 200, "{body}");
    check_retained(&body, lease);
    Ok(())
}
fn check_retained(body: &Value, lease: &Lease) {
    assert_eq!(body["result"]["cursor"], lease.fetch_json()["cursor"]);
    assert_eq!(body["result"]["page_size"], 1);
    assert_eq!(body["result"]["session"], session_json(&lease.session));
    assert_eq!(body["result"]["query"], query_json());
    assert_eq!(
        body["result"]["page"],
        json!({
            "rows":[path(11)],"offset":1,"total":2,"next":null,"completeness":"unverified"
        })
    );
}
async fn current(client: &mut QueryServiceClient<Channel>) -> anyhow::Result<pb::Session> {
    let opened = client.open(grpc_open(5, 3)).await?.into_inner();
    assert_eq!(opened.query, Some(query()));
    assert_eq!(opened.page_size, 3);
    let session = opened.session.context("V5 session")?;
    assert_eq!(session.version, 5);
    let page = opened.page.context("V5 page")?;
    assert_eq!(page.rows, vec![row(9), row(10), row(11)]);
    assert_eq!((page.offset, page.total, page.next), (0, 3, None));
    assert_eq!(page.completeness, pb::Completeness::Unverified as i32);
    Ok(session)
}

#[path = "read_capture.rs"]
mod read_capture;

async fn configured_nodes(dir: &Path) -> anyhow::Result<(std::path::PathBuf, [NodeProcess; 3])> {
    let (coordinator, left, right) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true),
    )?;
    let config = dir.join("service.json");
    fs::write(
        &config,
        serde_json::to_vec(&json!({
            "binding":binding(), "coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},
            "members":[{"endpoint":left.ready.control,"identity":identity(7),"graph_endpoint":left.ready.graph},
                       {"endpoint":right.ready.control,"identity":identity(8),"graph_endpoint":right.ready.graph}]
        }))?,
    )?;
    Ok((config, [coordinator, left, right]))
}

async fn seed(address: SocketAddr) -> anyhow::Result<()> {
    for (index, command) in [
        vertex(1, 7, "1"),
        vertex(2, 8, "1"),
        edge(3, 10),
        edge(4, 11),
    ]
    .into_iter()
    .enumerate()
    {
        let (status, body) = post(address, "/preview1/writes:submit", command).await?;
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            body["result"]["status"],
            json!({"type":"committed","ordinal":(index+1).to_string(),"visible":true})
        );
    }
    Ok(())
}

async fn seeded_pair(
    dir: &Path,
    owner_bind: Option<[SocketAddr; 2]>,
) -> anyhow::Result<(ServiceProcess, ServiceProcess, [NodeProcess; 3])> {
    let (config, nodes) = configured_nodes(dir).await?;
    let output = dir.join("owner.stdout");
    let owner = match owner_bind {
        Some([http, grpc]) => ServiceProcess::start_on(&config, output, 5000, http, grpc).await?,
        None => ServiceProcess::start(&config, output).await?,
    };
    let peer = ServiceProcess::start(&config, dir.join("peer.stdout")).await?;
    assert_ne!(owner.child.id(), peer.child.id());
    seed(owner.address).await?;
    Ok((owner, peer, nodes))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_capacity_stays_owner_local_across_http_grpc_and_drain() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut owner, mut peer, _nodes) = seeded_pair(dir.path(), None).await?;
    let owner_channel = grpc_channel(owner.grpc).await?;
    let mut owner_rpc = QueryServiceClient::new(owner_channel.clone());
    let mut owner_ready = ReadinessServiceClient::new(owner_channel);
    let mut peer_rpc = QueryServiceClient::new(grpc_channel(peer.grpc).await?);
    let http_a = http_lease(owner.address).await?;
    let grpc_a = grpc_lease(&mut owner_rpc).await?;
    let http_b = http_lease(owner.address).await?;
    let grpc_b = grpc_lease(&mut owner_rpc).await?;
    let held = [&http_a, &grpc_a, &http_b, &grpc_b];
    let mut tokens = std::collections::BTreeSet::new();
    for lease in held {
        assert_eq!(lease.session.incarnation, http_a.session.incarnation);
        assert!(tokens.insert(lease.session.token.clone()));
    }
    let liveness = http_request(owner.address, "GET", "/preview1/service", Body::empty()).await?;
    assert_eq!(
        liveness,
        (
            200,
            json!({"state":"live_managed_gateway","restore_supported":false,
        "production_ready":false,"http_preview":true})
        )
    );
    blocked(owner.address, &mut owner_rpc).await?;
    bad(
        post(owner.address, READY, json!({})).await?,
        429,
        "resource_exhausted",
    );
    let readiness = || pb::ReadinessRequest { context: context() };
    rpc_error(
        &owner_ready.check(readiness()).await.unwrap_err(),
        Code::ResourceExhausted,
        Reason::ResourceExhausted,
    );
    bad(
        post(peer.address, FETCH, http_a.fetch_json()).await?,
        410,
        "session_unavailable",
    );
    rpc_error(
        &peer_rpc.fetch(grpc_a.fetch()).await.unwrap_err(),
        Code::FailedPrecondition,
        Reason::SessionUnavailable,
    );
    let (status, body) = post(peer.address, "/preview1/writes:submit", edge(5, 9)).await?;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["result"]["status"],
        json!({"type":"committed","ordinal":"5","visible":true})
    );
    let peer_v5 = current(&mut peer_rpc).await?;
    assert_ne!(peer_v5.incarnation, http_a.session.incarnation);
    for lease in held {
        retained(owner.address, lease).await?;
    }

    // Close a gRPC-opened lease via HTTP, then open exactly one new result.
    let (status, body) = post(
        owner.address,
        CLOSE,
        json!({"session":session_json(&grpc_a.session)}),
    )
    .await?;
    assert_eq!(status, 200, "{body}");
    rpc_error(
        &owner_rpc.fetch(grpc_a.fetch()).await.unwrap_err(),
        Code::FailedPrecondition,
        Reason::SessionUnavailable,
    );
    assert_eq!(
        owner_ready.check(readiness()).await?.into_inner().version,
        5
    );
    let (status, body) = post(owner.address, OPEN, http_open(5, 3)).await?;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["result"]["page"],
        json!({
            "rows":[path(9),path(10),path(11)],"offset":0,"total":3,"next":null,"completeness":"unverified"
        })
    );
    let new_http = session_proto(&body["result"]["session"]);
    assert_eq!(new_http.version, 5);
    assert_eq!(new_http.incarnation, http_a.session.incarnation);
    assert!(tokens.insert(new_http.token));
    blocked(owner.address, &mut owner_rpc).await?;

    // And the inverse direction, again with only one slot freed.
    assert_eq!(
        owner_rpc
            .close(pb::CloseRequest {
                context: context(),
                session: Some(http_b.session.clone())
            })
            .await?
            .into_inner()
            .session,
        Some(http_b.session.clone())
    );
    bad(
        post(owner.address, FETCH, http_b.fetch_json()).await?,
        410,
        "session_unavailable",
    );
    let new_grpc = current(&mut owner_rpc).await?;
    assert_eq!(new_grpc.incarnation, http_a.session.incarnation);
    assert!(tokens.insert(new_grpc.token));
    blocked(owner.address, &mut owner_rpc).await?;
    for lease in [&http_a, &grpc_b] {
        retained(owner.address, lease).await?;
    }

    // Roll this full owner out. The peer still serves its original V5 lease;
    // it must never substitute that lease for any of the retired owner's tokens.
    owner.graceful_stop().await?;
    let peer_fetch = pb::FetchRequest {
        context: context(),
        session: Some(peer_v5.clone()),
        query: Some(query()),
        cursor: None,
        page_size: 3,
    };
    let still_live = peer_rpc.fetch(peer_fetch).await?.into_inner();
    assert_eq!(still_live.session, Some(peer_v5));
    assert_eq!(
        still_live.page.context("peer page after drain")?.rows,
        vec![row(9), row(10), row(11)]
    );
    bad(
        post(peer.address, FETCH, http_a.fetch_json()).await?,
        410,
        "session_unavailable",
    );
    peer.graceful_stop().await?;
    eprintln!("owner_capacity owner_liveness=200 owner_http_open=429 owner_grpc_open=RESOURCE_EXHAUSTED owner_http_capture=429 owner_grpc_capture=RESOURCE_EXHAUSTED original_v4_slots=4 owner_v4_cursor=[11] peer_v5=[9,10,11] foreign_http=410 foreign_grpc=SESSION_UNAVAILABLE cross_protocol_reclaims=[1,1] peer_v5_after_owner_drain=[9,10,11]");
    Ok(())
}

// A connection can predate SIGTERM without having an admitted HTTP request.
// Use the already connected socket directly. No client reconnect or retry.
#[cfg(unix)]
async fn late_open(socket: tokio::net::TcpStream) -> anyhow::Result<()> {
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket)).await?;
    let request = axum::http::Request::post(OPEN)
        .header("host", "localhost")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&http_open(4, 1))?))?;
    let check = async {
        let response = sender.send_request(request).await?;
        let status = response.status().as_u16();
        let bytes = to_bytes(Body::new(response.into_body()), 4096).await?;
        bad(
            (status, serde_json::from_slice(&bytes)?),
            503,
            "rejected_outcome_uncertain",
        );
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(check, async { Ok(connection.await?) })?;
    Ok(())
}

async fn reject_foreign(
    service: &ServiceProcess,
    rpc: &mut QueryServiceClient<Channel>,
    lease: &Lease,
) -> anyhow::Result<()> {
    bad(
        post(service.address, FETCH, lease.fetch_json()).await?,
        410,
        "session_unavailable",
    );
    rpc_error(
        &rpc.fetch(lease.fetch()).await.unwrap_err(),
        Code::FailedPrecondition,
        Reason::SessionUnavailable,
    );
    Ok(())
}

// Like the voter fixture, reserve the numbers on shared loopback without
// listening. Only A and its replacement bind the actual service addresses.
// Keep both guards across the interval when neither process is listening.
#[cfg(target_os = "linux")]
fn replacement_port() -> anyhow::Result<(SocketAddr, tokio::net::TcpSocket)> {
    let guard = tokio::net::TcpSocket::new_v4()?;
    guard.set_reuseaddr(false)?;
    guard.bind(([127, 0, 0, 1], 0).into())?;
    Ok((([127, 0, 0, 3], guard.local_addr()?.port()).into(), guard))
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rolling_drain_rejects_new_work_and_fences_same_address_pages() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    #[cfg(target_os = "linux")]
    let (bind, guards) = {
        let (http, h) = replacement_port()?;
        let (grpc, g) = replacement_port()?;
        (Some([http, grpc]), [h, g])
    };
    #[cfg(not(target_os = "linux"))]
    let bind = None;
    let (mut owner, mut peer, _nodes) = seeded_pair(dir.path(), bind).await?;
    let (http, grpc) = (owner.address, owner.grpc);
    let old_pid = owner.child.id();
    let mut peer_rpc = QueryServiceClient::new(grpc_channel(peer.grpc).await?);
    let old = http_lease(http).await?;
    let surviving = grpc_lease(&mut peer_rpc).await?;
    assert_ne!(old.session.incarnation, surviving.session.incarnation);
    retained(http, &old).await?;
    retained(peer.address, &surviving).await?;

    // Bound the server's lease start between sending Open and receiving its
    // response. Both V4 cursors must work before either fetch is held.
    const SHORT_MS: u64 = 2_000;
    let ttl = Duration::from_millis(SHORT_MS);
    let started = tokio::time::Instant::now();
    let earliest = started + ttl;
    let short = http_lease_with_ttl(http, SHORT_MS).await?;
    let opened = tokio::time::Instant::now();
    let latest = opened + ttl;
    assert_eq!(short.session.incarnation, old.session.incarnation);
    assert_ne!(short.session.token, old.session.token);
    retained(http, &short).await?;

    // Two independent 100 Continue barriers before SIGTERM.
    let (expire, short_held) = tokio::sync::oneshot::channel();
    let short_admitted = Arc::new(tokio::sync::Notify::new());
    let short_ticket = short.fetch_json();
    let expiring = held_owner_fetch(http, &short_ticket, short_admitted.clone(), short_held, 410);
    let idle = tokio::net::TcpStream::connect(http).await?;
    let (release, held) = tokio::sync::oneshot::channel();
    let admitted = Arc::new(tokio::sync::Notify::new());
    let ticket = old.fetch_json();
    let pending = held_owner_fetch(http, &ticket, admitted.clone(), held, 200);
    let drain = async {
        tokio::join!(admitted.notified(), short_admitted.notified());
        tokio::try_join!(owner.graceful_stop(), async {
            wait_ingress_closed(http, grpc).await?;
            let closed = tokio::time::Instant::now();
            anyhow::ensure!(closed < earliest, "short lease not proven live at drain");
            late_open(idle).await?;
            eprintln!("A pid={old_pid} admitted_fetch=100 listeners_closed=http,grpc idle_open=503 rejected_outcome_uncertain");
            reject_foreign(&peer, &mut peer_rpc, &old).await?;
            // Inserting before both original rows changes the second page at V5.
            let (status, receipt) =
                post(peer.address, "/preview1/writes:submit", edge(5, 9)).await?;
            assert_eq!(status, 200, "{receipt}");
            assert_eq!(
                receipt["result"]["status"],
                json!({"type":"committed","ordinal":"5","visible":true})
            );
            let fresh = current(&mut peer_rpc).await?;
            assert_eq!(fresh.incarnation, surviving.session.incarnation);
            retained(peer.address, &surviving).await?;
            eprintln!(
                "B pid={} V4=[10,11] V5=[9,10,11] A_cursor=410/SESSION_UNAVAILABLE",
                peer.child.id()
            );
            // Both bodies arrive after the short TTL but within the same drain.
            tokio::time::sleep_until(latest).await;
            let released = tokio::time::Instant::now();
            assert!(released >= latest);
            eprintln!("V4 both_admitted=100 ttl_ms={SHORT_MS} open_start_to_listener_close_ms={} open_reply_to_body_release_ms={}",
                (closed - started).as_millis(), (released - opened).as_millis());
            expire.send(()).map_err(|()| anyhow!("lost short fetch"))?;
            release
                .send(())
                .map_err(|()| anyhow!("A lost its admitted fetch"))?;
            Ok(())
        })?;
        Ok::<_, anyhow::Error>(())
    };
    let (completed, expired, ()) =
        tokio::time::timeout(BUDGET, async { tokio::try_join!(pending, expiring, drain) })
            .await??;
    assert_eq!(
        expired,
        json!({"api":"velagraph.http.preview1","error":{"code":"session_unavailable"}})
    );
    check_retained(&completed, &old);
    assert!(owner
        .child
        .try_wait()?
        .context("A still running")?
        .success());

    // Exercise both kinds of contender in the actual restart gap.
    #[cfg(target_os = "linux")]
    for (endpoint, guard) in [http, grpc].into_iter().zip(&guards) {
        let shared = guard.local_addr()?;
        assert_eq!(shared, ([127, 0, 0, 1], endpoint.port()).into());
        assert_eq!(endpoint, ([127, 0, 0, 3], shared.port()).into());
        assert_eq!(
            tokio::net::TcpListener::bind(shared)
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::AddrInUse
        );
        let client = tokio::net::TcpSocket::new_v4()?;
        assert_eq!(
            client.bind(shared).unwrap_err().kind(),
            std::io::ErrorKind::AddrInUse
        );
        eprintln!("A exited, guarded={shared} listener/client=AddrInUse restart={endpoint}");
    }
    let mut replacement = ServiceProcess::start_on(
        &dir.path().join("service.json"),
        dir.path().join("replacement.stdout"),
        5000,
        http,
        grpc,
    )
    .await?;
    assert_eq!((replacement.address, replacement.grpc), (http, grpc));
    let mut rpc = QueryServiceClient::new(grpc_channel(grpc).await?);
    let reopened = http_lease(http).await?;
    assert_ne!(reopened.session.incarnation, old.session.incarnation);
    retained(http, &reopened).await?;
    reject_foreign(&replacement, &mut rpc, &old).await?;
    reject_foreign(&replacement, &mut rpc, &short).await?;
    reject_foreign(&peer, &mut peer_rpc, &short).await?;
    reject_foreign(&peer, &mut peer_rpc, &old).await?;
    retained(peer.address, &surviving).await?;
    assert_eq!(
        current(&mut rpc).await?.incarnation,
        reopened.session.incarnation
    );
    // Actually fetch page two at V5 on the replacement. Neither old cursor
    // may be interpreted as this page, even though the addresses match.
    let fresh = rpc.open(grpc_open(5, 1)).await?.into_inner();
    assert_eq!(fresh.query, Some(query()));
    assert_eq!(fresh.page_size, 1);
    let session = fresh.session.context("replacement V5 session")?;
    assert_eq!(session.incarnation, reopened.session.incarnation);
    assert_eq!(session.version, 5);
    let mut page = fresh.page.context("replacement first page")?;
    for (offset, id) in [(0, 9), (1, 10), (2, 11)] {
        if offset > 0 {
            let lease = Lease {
                session: session.clone(),
                next: page.next.context("V5 cursor")?,
            };
            let reply = rpc.fetch(lease.fetch()).await?.into_inner();
            assert_eq!(reply.session.as_ref(), Some(&session));
            assert_eq!(reply.cursor, Some(lease.next));
            assert_eq!(reply.query, Some(query()));
            assert_eq!(reply.page_size, 1);
            page = reply.page.context("replacement next page")?;
        }
        assert_eq!((page.offset, page.total), (offset, 3));
        assert_eq!(page.completeness, pb::Completeness::Unverified as i32);
        assert_eq!(page.rows, [row(id)]);
    }
    assert_eq!(page.next, None);
    eprintln!("A admitted V4 fetches before expiry: short={SHORT_MS}ms HTTP=410/session_unavailable long={LEASE_MS}ms HTTP=200 page2=[11] replacement V5 pages=[9],[10],[11]");
    eprintln!("A exited cleanly after V4 page=[11] replacement pid={} same_http_grpc=true old_on_B_and_replacement=410/SESSION_UNAVAILABLE B_V4_page=[11]",replacement.child.id());
    replacement.graceful_stop().await?;
    peer.graceful_stop().await?;
    Ok(())
}

#[path = "multiplex.rs"]
mod multiplex;
