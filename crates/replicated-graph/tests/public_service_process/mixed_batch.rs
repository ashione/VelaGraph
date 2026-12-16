//! One conditional transaction, with the same local numbers for both kinds.
use super::*;
use replicated_graph::managed_gateway::{
    ConditionalEdgePatch, ConditionalVertexPatch, Entity, GatewayClient, Mutation, Operation,
    Patch, PropertyCondition, Reply, Write, WriteStatus,
};

const SUBMIT: &str = "/preview1/writes:submit";
const STATUS: &str = "/preview1/writes:status";
type Fixed = pb::fixed_session_service_client::FixedSessionServiceClient<tonic::transport::Channel>;

fn int(n: i64) -> Value {
    json!({"type":"integer","value":n.to_string()})
}

fn http_command() -> Value {
    let rows = |kind: &str, base: i64| {
        (1..=2).map(|id| json!({
        (kind): {"partition":7,"id":id.to_string()},
        "conditions":{"source_offset":{"type":"value","value":int(17)}},
        "patch":{"set":{"amount":int(base+id),"source_offset":int(41)},"remove":["legacy"]}
    })).collect::<Vec<_>>()
    };
    json!({"external_id":"05".repeat(16),"mutation":{
        "type":"patch_mixed_if","vertices":rows("vertex",100),"edges":rows("edge",200)
    }})
}

fn grpc_command() -> Write {
    use velagraph::Value::Integer;
    let conditions = || {
        BTreeMap::from([(
            "source_offset".into(),
            PropertyCondition::Value(Integer(17)),
        )])
    };
    let patch = |amount| Patch {
        set: BTreeMap::from([
            ("amount".into(), Integer(amount)),
            ("source_offset".into(), Integer(41)),
        ]),
        remove: ["legacy".to_string()].into(),
    };
    Write {
        external_id: [5; 16],
        mutation: Mutation::PatchMixedIf {
            vertices: (1..=2)
                .map(|id| ConditionalVertexPatch {
                    vertex: Entity { partition: 7, id },
                    conditions: conditions(),
                    patch: patch(100 + id as i64),
                })
                .collect(),
            edges: (1..=2)
                .map(|id| ConditionalEdgePatch {
                    edge: Entity { partition: 7, id },
                    conditions: conditions(),
                    patch: patch(200 + id as i64),
                })
                .collect(),
        },
    }
}

async fn check(client: &mut Fixed, session: &pb::FixedSession, version: u64) -> anyhow::Result<()> {
    use pb::qualified_element::Kind::{Edge, Vertex};
    assert_eq!(session.version, version);
    let element = |kind| pb::QualifiedElement { kind: Some(kind) };
    let entity = |id| pb::Entity { partition: 7, id };
    let (vertices, edges, offset, legacy) = match version {
        4 => ([11, 12], [21, 22], [17, 17], vec![1, 1]),
        5 => ([101, 102], [201, 202], [41, 41], vec![]),
        _ => unreachable!(),
    };
    for (kind, amount) in [("V", vertices), ("E", edges)] {
        for (key, values) in [
            ("amount", amount.to_vec()),
            ("source_offset", offset.to_vec()),
            ("legacy", legacy.clone()),
        ] {
            let text = format!("g.{kind}(1,2).values('{key}')");
            let r = client
                .traverse(fixed_request(session, &text))
                .await?
                .into_inner();
            assert_eq!(r.session.as_ref(), Some(session));
            let expected: Vec<_> = (1..=2)
                .zip(values)
                .map(|(id, value)| pb::Row {
                    kind: Some(pb::row::Kind::Value(pb::ValueRow {
                        source: Some(element(if kind == "V" {
                            Vertex(entity(id))
                        } else {
                            Edge(entity(id))
                        })),
                        value: Some(pb::Scalar {
                            kind: Some(pb::scalar::Kind::Integer(value)),
                        }),
                    })),
                })
                .collect();
            assert_eq!(r.data.unwrap().rows, expected, "{text} V{version}");
        }
    }
    for (from, dir, to) in [(1, "out", 2), (2, "in", 1)] {
        let text = format!("g.V({from}).{dir}('link').path()");
        let r = client
            .traverse(fixed_request(session, &text))
            .await?
            .into_inner();
        assert_eq!(r.session.as_ref(), Some(session));
        let expected = [1, 2].map(|id| pb::Row {
            kind: Some(pb::row::Kind::Path(pb::Path {
                elements: vec![
                    element(Vertex(entity(from))),
                    element(Edge(entity(id))),
                    element(Vertex(entity(to))),
                ],
            })),
        });
        assert_eq!(r.data.unwrap().rows, expected, "{text} V{version}");
    }
    eprintln!("V{version} vertices={vertices:?} edges={edges:?} offset={offset:?} legacy={legacy:?} out/in=[1,2]");
    Ok(())
}

async fn latest(client: &mut Fixed, version: u64) -> anyhow::Result<pb::FixedSession> {
    let session = client
        .open(pb::FixedOpenRequest {
            context: context(),
            version: None,
            ttl_millis: 60_000,
        })
        .await?
        .into_inner()
        .session
        .context("fixed session")?;
    check(client, &session, version).await?;
    Ok(session)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_snapshot_and_receipt_for_vertex_and_edge_properties() -> anyhow::Result<()> {
    let (c, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("service.json");
    fs::write(
        &config,
        serde_json::to_vec(&json!({
            "binding":binding(),"coordinator":{"endpoint":c.ready.control,"identity":identity(9)},
            "members":[
                {"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},
                {"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}
            ]
        }))?,
    )?;
    let mut service = ServiceProcess::start(&config, dir.path().join("service.stdout")).await?;
    let addr = service.address;
    let props = |amount| json!({"amount":int(amount),"source_offset":int(17),"legacy":int(1)});
    for id in 1..=2u8 {
        let mut seed = vertex(id, 7, &id.to_string());
        seed["mutation"]["vertex"]["properties"] = props(10 + i64::from(id));
        let (code, r) = post(addr, SUBMIT, seed).await?;
        assert_eq!(code, 200, "{r}");
    }
    for id in 1..=2 {
        let seed = json!({"external_id":format!("{:02x}",id+2).repeat(16),"mutation":{"type":"create_edge","edge":{
            "id":id.to_string(),"from":{"partition":7,"id":"1"},"to":{"partition":7,"id":"2"},
            "label":"link","properties":props(20+id)
        }}});
        let (code, r) = post(addr, SUBMIT, seed).await?;
        assert_eq!(code, 200, "{r}");
    }
    let mut fixed = Fixed::new(grpc_channel(service.grpc).await?);
    let old = latest(&mut fixed, 4).await?;
    let original = http_command();
    for key in ["vertices", "edges"] {
        let mut stale = original.clone();
        stale["mutation"][key][1]["conditions"]["source_offset"]["value"] = int(16);
        let (code, error) = post(addr, SUBMIT, stale.clone()).await?;
        assert_eq!(
            (code, &error["error"]["code"]),
            (409, &json!("precondition_failed"))
        );
        let (status, absent) = post(addr, STATUS, stale).await?;
        assert_eq!(status, 200);
        assert_eq!(absent["result"]["status"], json!({"type":"absent"}));
        assert_eq!(absent["result"].get("transaction_id"), Some(&Value::Null));
        assert_eq!(absent["result"]["external_id"], original["external_id"]);
        eprintln!("last {key} {code} {error} status={absent}");
    }
    latest(&mut fixed, 4).await?;
    check(&mut fixed, &old, 4).await?;

    let (code, lost) = submit_without_ack(addr, &original).await?;
    assert_eq!(code, 200, "{lost}");
    assert_eq!(lost["result"]["external_id"], original["external_id"]);
    assert_eq!(
        lost["result"]["status"],
        json!({"type":"committed","ordinal":"5","visible":true})
    );
    // Check before recovery can do any work.
    let current = latest(&mut fixed, 5).await?;
    let grpc = GatewayClient::new(service.grpc, binding());
    let command = grpc_command();
    let receipt = Reply::Write {
        external_id: [5; 16],
        transaction_id: Some(
            decode_hex(&lost["result"]["transaction_id"])
                .try_into()
                .unwrap(),
        ),
        status: WriteStatus::Committed {
            ordinal: 5,
            visible: true,
        },
    };
    for op in [
        Operation::Status(command.clone()),
        Operation::Submit(command),
    ] {
        let reply = grpc.request(op, BUDGET).await?;
        assert_eq!(reply, receipt);
        eprintln!("discarded HTTP={lost} recovered gRPC={reply:?}");
    }
    for key in ["vertices", "edges"] {
        let mut reordered = original.clone();
        reordered["mutation"][key]
            .as_array_mut()
            .unwrap()
            .swap(0, 1);
        let mut modified = original.clone();
        modified["mutation"][key][1]["patch"]["set"]["amount"] = int(999);
        for changed in [reordered, modified] {
            for route in [STATUS, SUBMIT] {
                let (code, r) = post(addr, route, changed.clone()).await?;
                assert_eq!(
                    (code, &r["error"]["code"]),
                    (409, &json!("identity_mismatch"))
                );
            }
        }
    }
    eprintln!("both list orders and individual payload edits rejected by status and submit");
    let (code, recovered) = post(addr, STATUS, original).await?;
    assert_eq!(code, 200);
    assert_eq!(recovered, lost);
    latest(&mut fixed, 5).await?;
    check(&mut fixed, &current, 5).await?;
    check(&mut fixed, &old, 4).await?;
    service.graceful_stop().await?;
    Ok(())
}
