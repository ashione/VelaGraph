//! Query sessions are scoped to an endpoint's gateway incarnation. Each image
//! below has its own coordinator and two graph shards, even at the same V5.
use super::*;

const SUBMIT: &str = "/preview1/writes:submit";
const STATUS: &str = "/preview1/writes:status";

struct Image {
    _nodes: [NodeProcess; 3],
    config: PathBuf,
    service: ServiceProcess,
    root_receipt: Value,
    last_edge: Value,
    edge_receipt: Value,
}

impl Image {
    async fn seed(
        root: &Path,
        name: &str,
        root_slot: usize,
        edges: [u64; 2],
    ) -> anyhow::Result<Self> {
        let (coord, a, b) = tokio::try_join!(
            NodeProcess::start(9, true),
            NodeProcess::start(7, true),
            NodeProcess::start(8, true)
        )?;
        let config = root.join(format!("{name}.json"));
        fs::write(
            &config,
            serde_json::to_vec(&json!({
                "binding":binding(), "coordinator":{"endpoint":coord.ready.control,"identity":identity(9)},
                "members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},
                           {"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]
            }))?,
        )?;
        let service = ServiceProcess::start(&config, root.join(format!("{name}.stdout"))).await?;
        let mut writes = vec![vertex(1, 7, "1"), vertex(2, 8, "2"), vertex(3, 8, "3")];
        // Same root command and ID, distinct coordinator-local ordinals.
        writes.swap(0, root_slot);
        for (i, edge) in edges.iter().enumerate() {
            writes.push(json!({"external_id":format!("{:02x}",4+i).repeat(16),
                "mutation":{"type":"create_edge","edge":{"id":edge.to_string(),
                "from":{"partition":7,"id":"1"},"to":{"partition":8,"id":(2+i).to_string()},
                "label":"link","properties":{}}}}));
        }
        let mut receipts = Vec::new();
        for (i, write) in writes.iter().enumerate() {
            let (code, reply) = post(service.address, SUBMIT, write.clone()).await?;
            assert_eq!(code, 200, "{reply}");
            assert_eq!(reply["result"]["external_id"], write["external_id"]);
            assert_eq!(decode_hex(&reply["result"]["transaction_id"]).len(), 16);
            receipts.push(reply["result"].clone());
            assert_eq!(
                reply["result"]["status"],
                json!({"type":"committed","ordinal":(i+1).to_string(),"visible":true})
            );
        }
        Ok(Self {
            _nodes: [coord, a, b],
            config,
            service,
            root_receipt: receipts[root_slot].clone(),
            last_edge: writes.pop().unwrap(),
            edge_receipt: receipts.pop().unwrap(),
        })
    }
}

async fn check_receipts(addr: SocketAddr, name: &str, image: &Image) -> anyhow::Result<()> {
    let root = vertex(1, 7, "1");
    for (command, original) in [
        (&root, &image.root_receipt),
        (&image.last_edge, &image.edge_receipt),
    ] {
        for route in [STATUS, SUBMIT] {
            let (code, reply) = post(addr, route, command.clone()).await?;
            assert_eq!(code, 200, "{reply}");
            assert_eq!(&reply["result"], original, "{name} {route}");
            eprintln!("{name} {route} {original}");
        }
    }
    Ok(())
}

fn query() -> Value {
    json!({"partition":7,"text":"g.V(1).out('link').path()"})
}
fn open_request() -> Value {
    json!({"read":{"type":"exact","version":"5"},"ttl_millis":60000,"query":query(),"page_size":1})
}

fn check_page(result: &Value, offset: u64, edge: u64) {
    assert_eq!(result["session"]["version"], "5");
    assert_eq!(result["query"], query());
    assert_eq!(result["page_size"], 1);
    let page = &result["page"];
    assert_eq!(
        (page["offset"].as_u64(), page["total"].as_u64()),
        (Some(offset), Some(2))
    );
    assert_eq!(
        page["rows"],
        json!([{"type":"path","elements":[
        {"type":"vertex","partition":7,"id":"1"},{"type":"edge","partition":7,"id":edge.to_string()},
        {"type":"vertex","partition":8,"id":(2+offset).to_string()}]}])
    );
    assert!(if offset == 0 {
        page["next"].is_string()
    } else {
        page["next"].is_null()
    });
}

async fn first(addr: SocketAddr, edge: u64) -> anyhow::Result<Value> {
    let (code, reply) = post(addr, "/preview1/queries:open", open_request()).await?;
    assert_eq!(code, 200, "{reply}");
    let result = &reply["result"];
    check_page(result, 0, edge);
    Ok(
        json!({"session":result["session"],"query":query(),"cursor":result["page"]["next"],"page_size":1}),
    )
}

async fn second(addr: SocketAddr, ticket: &Value, edge: u64) -> anyhow::Result<()> {
    let (code, reply) = post(addr, "/preview1/queries:fetch", ticket.clone()).await?;
    assert_eq!(code, 200, "{reply}");
    let result = &reply["result"];
    assert_eq!(result["session"], ticket["session"]);
    assert_eq!(result["cursor"], ticket["cursor"]);
    check_page(result, 1, edge);
    Ok(())
}

async fn rejected(
    addr: SocketAddr,
    route: &str,
    body: Value,
    expected: u16,
    reason: &str,
) -> anyhow::Result<()> {
    let (code, reply) = post(addr, route, body).await?;
    assert_eq!(code, expected, "{reply}");
    assert_eq!(reply["error"]["code"], reason);
    eprintln!("{route} {code} {reason}");
    assert!(reply.get("result").is_none(), "{reply}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rebind_one_graph_preserves_only_its_peers_pages() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let mut a = Image::seed(root.path(), "a1", 0, [101, 102]).await?;
    let b = Image::seed(root.path(), "b", 1, [201, 202]).await?;
    let mut candidate = Image::seed(root.path(), "a2", 2, [301, 302]).await?;
    candidate.service.graceful_stop().await?;

    let addr = a.service.address;
    let b_addr = b.service.address;
    let old = first(addr, 101).await?;
    let surviving = first(b_addr, 201).await?;
    second(addr, &old, 102).await?;
    // An authentic cursor at the same version and offset cannot be paired with
    // another session. Send both complete and mixed tickets through the real codec.
    let fetch = "/preview1/queries:fetch";
    rejected(b_addr, fetch, old.clone(), 410, "session_unavailable").await?;
    let mut mixed = surviving.clone();
    mixed["cursor"] = old["cursor"].clone();
    rejected(b_addr, fetch, mixed, 409, "identity_mismatch").await?;

    a.service.graceful_stop().await?;
    let replacement = ServiceProcess::start_with_http(
        &candidate.config,
        root.path().join("rebound.stdout"),
        5000,
        addr,
    )
    .await?;
    assert_eq!(replacement.address, addr);
    let new = first(addr, 301).await?;
    assert_ne!(old["session"]["incarnation"], new["session"]["incarnation"]);
    rejected(addr, fetch, old.clone(), 410, "session_unavailable").await?;
    let mut mixed = new.clone();
    mixed["cursor"] = old["cursor"].clone();
    rejected(addr, fetch, mixed, 409, "identity_mismatch").await?;
    // Status follows the configured coordinator, even at a reused address.
    // A matching ID with different bytes must fail on both lookup and replay.
    for route in [STATUS, SUBMIT] {
        for (target, foreign) in [(addr, &a), (addr, &b), (b_addr, &a), (b_addr, &candidate)] {
            rejected(
                target,
                route,
                foreign.last_edge.clone(),
                409,
                "identity_mismatch",
            )
            .await?;
        }
        let mut qualified = b.last_edge.clone();
        qualified["graph_id"] = json!("1");
        rejected(b_addr, route, qualified, 400, "invalid_argument").await?;
    }
    check_receipts(addr, "A2", &candidate).await?;
    check_receipts(b_addr, "B", &b).await?;
    // Explicitly reconnect to A1's original storage for receipt recovery.
    // The new gateway there still does not own the retired session.
    let recovery = ServiceProcess::start(&a.config, root.path().join("recover.stdout")).await?;
    rejected(
        recovery.address,
        fetch,
        old.clone(),
        410,
        "session_unavailable",
    )
    .await?;
    check_receipts(recovery.address, "A1", &a).await?;
    for (target, edge) in [(addr, 301), (b_addr, 201), (recovery.address, 101)] {
        let mut latest = open_request();
        latest["read"] = json!({"type":"latest"});
        let (code, reply) = post(target, "/preview1/queries:open", latest).await?;
        assert_eq!(code, 200, "{reply}");
        check_page(&reply["result"], 0, edge);
    }
    second(addr, &new, 302).await?;
    second(b_addr, &surviving, 202).await?;
    let fresh_b = first(b_addr, 201).await?;
    assert_eq!(
        surviving["session"]["incarnation"],
        fresh_b["session"]["incarnation"]
    );
    second(b_addr, &fresh_b, 202).await?;

    let mut qualified = open_request();
    qualified["graph_id"] = json!("1");
    rejected(
        addr,
        "/preview1/queries:open",
        qualified,
        400,
        "invalid_argument",
    )
    .await?;
    eprintln!("V5 page_size=1 root=7:1 targets=8:2,8:3 A={addr} B={b_addr} old_A=101,102 new_A=301,302 B_old_and_new=201,202 old_A_fetch=410 mixed_cursor=409 graph_qualified_page_open=400");
    Ok(())
}
