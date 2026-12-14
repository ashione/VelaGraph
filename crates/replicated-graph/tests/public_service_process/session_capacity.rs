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
    let (status, body) = post(address, OPEN, http_open(4, 1)).await?;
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
    assert_eq!(body["result"]["session"], session_json(&lease.session));
    assert_eq!(body["result"]["query"], query_json());
    assert_eq!(
        body["result"]["page"],
        json!({
            "rows":[path(11)],"offset":1,"total":2,"next":null,"completeness":"unverified"
        })
    );
    Ok(())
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_capacity_stays_owner_local_across_http_grpc_and_drain() -> anyhow::Result<()> {
    let (coordinator, left, right) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true),
    )?;
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("service.json");
    fs::write(
        &config,
        serde_json::to_vec(&json!({
            "binding":binding(), "coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},
            "members":[{"endpoint":left.ready.control,"identity":identity(7),"graph_endpoint":left.ready.graph},
                       {"endpoint":right.ready.control,"identity":identity(8),"graph_endpoint":right.ready.graph}]
        }))?,
    )?;
    let mut owner = ServiceProcess::start(&config, dir.path().join("owner.stdout")).await?;
    let mut peer = ServiceProcess::start(&config, dir.path().join("peer.stdout")).await?;
    assert_ne!(owner.child.id(), peer.child.id());
    for (index, command) in [
        vertex(1, 7, "1"),
        vertex(2, 8, "1"),
        edge(3, 10),
        edge(4, 11),
    ]
    .into_iter()
    .enumerate()
    {
        let (status, body) = post(owner.address, "/preview1/writes:submit", command).await?;
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            body["result"]["status"],
            json!({"type":"committed","ordinal":(index+1).to_string(),"visible":true})
        );
    }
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
