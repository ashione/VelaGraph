//! Vertex and edge batches share one external ID namespace on a managed binding.
use super::*;

const SUBMIT: &str = "/preview1/writes:submit";
const STATUS: &str = "/preview1/writes:status";

fn command(kind: &str, target: &str, external: &str) -> Value {
    let rows: Vec<_> = (1..=2)
        .map(|id| {
            json!({
                (target): {"partition":7, "id":id.to_string()},
                "conditions":{"source_offset":{"type":"value","value":integer(17)}},
                "patch":{"set":{"amount":integer(100+id),"source_offset":integer(41)},"remove":[]}
            })
        })
        .collect();
    json!({"external_id":external.repeat(16),"mutation":{"type":kind,"rows":rows}})
}

async fn commit(addr: SocketAddr, request: &Value, version: u64) -> anyhow::Result<Value> {
    let (code, reply) = post(addr, SUBMIT, request.clone()).await?;
    assert_eq!(code, 200, "{reply}");
    let result = &reply["result"];
    assert_eq!(result["external_id"], request["external_id"]);
    assert_eq!(decode_hex(&result["transaction_id"]).len(), 16);
    assert_eq!(
        result["status"],
        json!({"type":"committed","ordinal":version.to_string(),"visible":true})
    );
    eprintln!("V{version} {result}");
    Ok(reply)
}

async fn absent(addr: SocketAddr, request: &Value) -> anyhow::Result<()> {
    let (code, reply) = post(addr, STATUS, request.clone()).await?;
    assert_eq!(code, 200, "{reply}");
    assert_eq!(reply["result"]["external_id"], request["external_id"]);
    assert_eq!(reply["result"]["status"], json!({"type":"absent"}));
    assert_eq!(reply["result"].get("transaction_id"), Some(&Value::Null));
    eprintln!("unadmitted {reply}");
    Ok(())
}

async fn graph(
    client: &mut FixedClient,
    session: &pb::FixedSession,
    version: u64,
) -> anyhow::Result<()> {
    use pb::qualified_element::Kind::{Edge, Vertex};
    let entity = |id| pb::Entity { partition: 7, id };
    let qualified = |kind| pb::QualifiedElement { kind: Some(kind) };
    assert_eq!(session.version, version);
    // Independent expected values for each admitted command, in qualified ID order.
    let old = ([10, 20], [17, 17]);
    let new = ([101, 102], [41, 41]);
    let (vertices, edges) = match version {
        4 => (old, old),
        5 => (new, old),
        6 => (new, new),
        _ => unreachable!(),
    };
    for (from, dir, to) in [(1, "out", 2), (2, "in", 1)] {
        let text = format!("g.V({from}).{dir}('link').path()");
        let reply = client
            .traverse(fixed_request(session, &text))
            .await
            .with_context(|| text.clone())?
            .into_inner();
        assert_eq!(reply.session.as_ref(), Some(session));
        let paths = [1, 2].map(|id| pb::Row {
            kind: Some(pb::row::Kind::Path(pb::Path {
                elements: vec![
                    qualified(Vertex(entity(from))),
                    qualified(Edge(entity(id))),
                    qualified(Vertex(entity(to))),
                ],
            })),
        });
        assert_eq!(reply.data.unwrap().rows, paths, "{text} V{version}");
    }
    for (prefix, is_edge, (amount, offset)) in
        [("g.V(1,2)", false, vertices), ("g.E(1,2)", true, edges)]
    {
        for (key, values) in [("amount", amount), ("source_offset", offset)] {
            let text = format!("{prefix}.values('{key}')");
            let reply = client
                .traverse(fixed_request(session, &text))
                .await
                .with_context(|| text.clone())?
                .into_inner();
            assert_eq!(reply.session.as_ref(), Some(session));
            let expected: Vec<_> = (1..=2)
                .zip(values)
                .map(|(id, v)| pb::Row {
                    kind: Some(pb::row::Kind::Value(pb::ValueRow {
                        source: Some(qualified(if is_edge {
                            Edge(entity(id))
                        } else {
                            Vertex(entity(id))
                        })),
                        value: Some(pb::Scalar {
                            kind: Some(pb::scalar::Kind::Integer(v)),
                        }),
                    })),
                })
                .collect();
            assert_eq!(reply.data.unwrap().rows, expected, "{text} V{version}");
        }
    }
    eprintln!("verified V{version} vertices={vertices:?} edges={edges:?} link out/in=[1,2]");
    Ok(())
}

async fn unchanged(client: &mut FixedClient, pinned: &pb::FixedSession) -> anyhow::Result<()> {
    let latest = open(client, None).await?;
    graph(client, &latest, pinned.version).await?;
    graph(client, pinned, pinned.version).await?;
    client
        .close(pb::FixedCloseRequest {
            context: context(),
            session: Some(latest),
        })
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_identity_distinguishes_same_numbered_vertices_and_edges() -> anyhow::Result<()> {
    let (coordinator, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let directory = tempfile::tempdir()?;
    let config = directory.path().join("service.json");
    fs::write(
        &config,
        serde_json::to_vec(&json!({
            "binding":binding(),"coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},
            "members":[
                {"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},
                {"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}
            ]
        }))?,
    )?;
    let mut owner = ServiceProcess::start(&config, directory.path().join("service.stdout")).await?;
    let addr = owner.address;
    for id in 1..=2u8 {
        let mut seed = vertex(id, 7, &id.to_string());
        seed["mutation"]["vertex"]["properties"] =
            json!({"amount":integer(10*u64::from(id)),"source_offset":integer(17)});
        commit(addr, &seed, u64::from(id)).await?;
    }
    for id in 1..=2u64 {
        let seed = json!({"external_id":format!("{:02x}",id+2).repeat(16),"mutation":{"type":"create_edge","edge":{
            "id":id.to_string(),"from":{"partition":7,"id":"1"},"to":{"partition":7,"id":"2"},
            "label":"link","properties":{"amount":integer(10*id),"source_offset":integer(17)}
        }}});
        commit(addr, &seed, id + 2).await?;
    }
    let mut fixed = FixedClient::new(grpc_channel(owner.grpc).await?);
    let v4 = open(&mut fixed, None).await?;
    graph(&mut fixed, &v4, 4).await?;
    let vertices = command("patch_vertices_if", "vertex", "05");
    let mut edges = command("patch_edges_if", "edge", "05");
    // Mixed rows have no public command. Verify rejection before admission.
    let mut mixed = vertices.clone();
    mixed["mutation"]["rows"][1] = edges["mutation"]["rows"][1].clone();
    let (code, error) = post(addr, SUBMIT, mixed).await?;
    assert_eq!(
        (code, &error["error"]["code"]),
        (400, &json!("invalid_argument"))
    );
    eprintln!("mixed {code} {error}");
    absent(addr, &vertices).await?;
    unchanged(&mut fixed, &v4).await?;

    let original = commit(addr, &vertices, 5).await?;
    let v5 = open(&mut fixed, None).await?;
    graph(&mut fixed, &v5, 5).await?;
    // Both edge conditions still hold. Only the kind of entity changed.
    for route in [STATUS, SUBMIT] {
        let (code, error) = post(addr, route, edges.clone()).await?;
        assert_eq!(
            (code, &error["error"]["code"]),
            (409, &json!("identity_mismatch"))
        );
        eprintln!("changed kind {route} {code} {error}");
    }
    assert_eq!(
        post(addr, STATUS, vertices.clone()).await?,
        (200, original.clone())
    );
    unchanged(&mut fixed, &v5).await?;

    edges["external_id"] = json!("06".repeat(16));
    let mut stale = edges.clone();
    stale["mutation"]["rows"][1]["conditions"]["source_offset"]["value"] = integer(16);
    let (code, error) = post(addr, SUBMIT, stale.clone()).await?;
    assert_eq!(
        (code, &error["error"]["code"]),
        (409, &json!("precondition_failed"))
    );
    eprintln!("stale last edge {code} {error}");
    absent(addr, &stale).await?;
    unchanged(&mut fixed, &v5).await?;

    let applied = commit(addr, &edges, 6).await?;
    assert_ne!(
        original["result"]["transaction_id"],
        applied["result"]["transaction_id"]
    );
    let v6 = open(&mut fixed, None).await?;
    graph(&mut fixed, &v6, 6).await?;
    for (request, receipt) in [(vertices, original), (edges, applied)] {
        for route in [STATUS, SUBMIT] {
            assert_eq!(
                post(addr, route, request.clone()).await?,
                (200, receipt.clone())
            );
        }
    }
    unchanged(&mut fixed, &v6).await?;
    graph(&mut fixed, &v5, 5).await?;
    graph(&mut fixed, &v4, 4).await?;
    owner.graceful_stop().await?;
    Ok(())
}
