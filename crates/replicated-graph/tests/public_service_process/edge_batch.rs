use super::*;
use replicated_graph::managed_gateway::{
    ConditionalEdgePatch, Entity, GatewayClient, Mutation, Operation, Patch, PropertyCondition,
    Reply, Write, WriteStatus,
};

type FixedClient =
    pb::fixed_session_service_client::FixedSessionServiceClient<tonic::transport::Channel>;

fn integer(v: u64) -> Value {
    json!({"type":"integer","value":v.to_string()})
}

fn batch() -> Value {
    let rows: Vec<_> = (10..=13)
        .map(|id| {
            let marker = if id == 13 {
                json!({"type":"value","value":{"type":"null"}})
            } else {
                json!({"type":"missing"})
            };
            json!({
                "edge":{"partition":7,"id":id.to_string()},
                "conditions":{"marker":marker,"amount":{"type":"value","value":integer(id)}},
                "patch":{"set":{"amount":integer(id+100)},"remove":[]}
            })
        })
        .collect();
    json!({"external_id":"20".repeat(16),"mutation":{"type":"patch_edges_if","rows":rows}})
}

fn grpc_batch() -> Write {
    use velagraph::Value::{Integer, Null};
    let rows = (10..=13)
        .map(|id| ConditionalEdgePatch {
            edge: Entity { partition: 7, id },
            conditions: BTreeMap::from([
                (
                    "marker".into(),
                    if id == 13 {
                        PropertyCondition::Value(Null)
                    } else {
                        PropertyCondition::Missing
                    },
                ),
                (
                    "amount".into(),
                    PropertyCondition::Value(Integer(id as i64)),
                ),
            ]),
            patch: Patch {
                set: BTreeMap::from([("amount".into(), Integer(100 + id as i64))]),
                remove: Default::default(),
            },
        })
        .collect();
    Write {
        external_id: [0x20; 16],
        mutation: Mutation::PatchEdgesIf { rows },
    }
}

async fn open(client: &mut FixedClient, version: Option<u64>) -> anyhow::Result<pb::FixedSession> {
    Ok(client
        .open(pb::FixedOpenRequest {
            context: context(),
            version,
            ttl_millis: 60_000,
        })
        .await?
        .into_inner()
        .session
        .unwrap())
}

async fn verify(
    client: &mut FixedClient,
    session: &pb::FixedSession,
    version: u64,
    amounts: [i64; 5],
) -> anyhow::Result<()> {
    assert_eq!(session.version, version);
    let entity = |id| pb::Entity { partition: 7, id };
    let edge = |id| pb::QualifiedElement {
        kind: Some(pb::qualified_element::Kind::Edge(entity(id))),
    };
    let vertex = |id| pb::QualifiedElement {
        kind: Some(pb::qualified_element::Kind::Vertex(entity(id))),
    };
    for (from, dir, to) in [(1, "out", 2), (2, "in", 1)] {
        let text = format!("g.V({from}).{dir}('link').path()");
        let r = client
            .traverse(fixed_request(session, &text))
            .await?
            .into_inner();
        assert_eq!(r.session.as_ref(), Some(session));
        let expected: Vec<_> = (10..=13)
            .map(|id| pb::Row {
                kind: Some(pb::row::Kind::Path(pb::Path {
                    elements: vec![vertex(from), edge(id), vertex(to)],
                })),
            })
            .collect();
        assert_eq!(r.data.unwrap().rows, expected, "{text} V{version}");
    }
    let r = client
        .read(fixed_request(session, "g.V(1).outE().values('amount')"))
        .await?
        .into_inner();
    assert_eq!(r.session.as_ref(), Some(session));
    let expected: Vec<_> = (10..=14)
        .zip(amounts)
        .map(|(id, v)| pb::Row {
            kind: Some(pb::row::Kind::Value(pb::ValueRow {
                source: Some(edge(id)),
                value: Some(pb::Scalar {
                    kind: Some(pb::scalar::Kind::Integer(v)),
                }),
            })),
        })
        .collect();
    let rows = r.data.unwrap().rows;
    assert_eq!(rows, expected);
    eprintln!("fixed V{version} link out/in 7:1 -> [10,11,12,13] -> 7:2, values={rows:?}");
    Ok(())
}

async fn reject_invalid(address: SocketAddr) -> anyhow::Result<()> {
    let first = batch()["mutation"]["rows"][0].clone();
    let mut other = first.clone();
    other["edge"] = json!({"partition":8,"id":"11"});
    for (rows, expected) in [
        (json!([]), 429),
        (json!(vec![first.clone(); 5]), 429),
        (json!([first, first]), 400),
        (json!([first, other]), 400),
        (
            json!([first,{"type":"delete_edge","edge":{"partition":7,"id":"11"}}]),
            400,
        ),
    ] {
        let mut request = batch();
        request["mutation"]["rows"] = rows;
        let (code, error) = post(address, "/preview1/writes:submit", request).await?;
        assert_eq!(code, expected, "{error}");
    }
    let mut cross = batch();
    // Same source partition, but the last edge's reverse guard lives on 8.
    cross["mutation"]["rows"][3]["edge"]["id"] = json!("14");
    cross["mutation"]["rows"][3]["conditions"] =
        json!({"amount":{"type":"value","value":integer(14)}});
    let mut missing = batch();
    missing["mutation"]["rows"][3]["conditions"]["marker"] = json!({"type":"missing"});
    let mut null = batch();
    null["mutation"]["rows"][0]["conditions"]["marker"] =
        json!({"type":"value","value":{"type":"null"}});
    for (request, reason) in [
        (cross, "identity_mismatch"),
        (missing, "precondition_failed"),
        (null, "precondition_failed"),
    ] {
        let (code, error) = post(address, "/preview1/writes:submit", request.clone()).await?;
        assert_eq!(
            (code, &error["error"]["code"]),
            (409, &json!(reason)),
            "{error}"
        );
        let (code, status) = post(address, "/preview1/writes:status", request).await?;
        assert_eq!(code, 200, "{status}");
        assert_eq!(status["result"]["status"], json!({"type":"absent"}));
        eprintln!("rejected {error} status={status}");
    }
    Ok(())
}

async fn seeded(directory: &Path) -> anyhow::Result<([NodeProcess; 3], ServiceProcess)> {
    let (coordinator, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let config_path = directory.join("service.json");
    let config = json!({"binding":binding(),"coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},"members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},{"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]});
    fs::write(&config_path, serde_json::to_vec(&config)?)?;
    let owner = ServiceProcess::start(&config_path, directory.join("service.stdout")).await?;
    let addr = owner.address;
    for (id, partition) in [(1, 7), (2, 7), (3, 8)] {
        let (code, r) = post(
            addr,
            "/preview1/writes:submit",
            vertex(id, partition, &id.to_string()),
        )
        .await?;
        assert_eq!(code, 200, "{r}");
    }
    for id in 10u64..=14 {
        let (partition, to, label) = if id == 14 {
            (8, "3", "other")
        } else {
            (7, "2", "link")
        };
        let mut properties = json!({"amount":integer(id)});
        if id == 13 {
            properties["marker"] = json!({"type":"null"});
        }
        let request = json!({"external_id":format!("{id:02x}").repeat(16),"mutation":{"type":"create_edge","edge":{
            "id":id.to_string(),"from":{"partition":7,"id":"1"},"to":{"partition":partition,"id":to},"label":label,"properties":properties
        }}});
        let (code, r) = post(addr, "/preview1/writes:submit", request).await?;
        assert_eq!(code, 200, "{r}");
    }
    Ok(([coordinator, a, b], owner))
}

fn committed_tx(reply: &Value, id: u8, ordinal: u64) -> [u8; 16] {
    let result = &reply["result"];
    assert_eq!(result["type"], "write");
    assert_eq!(result["external_id"], format!("{id:02x}").repeat(16));
    assert_eq!(
        result["status"],
        json!({"type":"committed","ordinal":ordinal.to_string(),"visible":true})
    );
    decode_hex(&result["transaction_id"]).try_into().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn committed_batch_is_not_reapplied_when_conditions_match_again() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let (_nodes, mut owner) = seeded(directory.path()).await?;
    let mut fixed = FixedClient::new(grpc_channel(owner.grpc).await?);
    let before = [10, 11, 12, 13, 14];
    let after = [110, 111, 112, 113, 14];
    let v8 = open(&mut fixed, None).await?;
    verify(&mut fixed, &v8, 8, before).await?;

    let original = batch();
    let (code, lost) = submit_without_ack(owner.address, &original).await?;
    assert_eq!(code, 200, "{lost}");
    let first_tx = committed_tx(&lost, 0x20, 9);
    let v9 = open(&mut fixed, None).await?;
    verify(&mut fixed, &v9, 9, after).await?;

    // An independent update makes the *entire* lost command valid again.
    let mut undo = batch();
    undo["external_id"] = json!("21".repeat(16));
    for (id, row) in (10..=13).zip(undo["mutation"]["rows"].as_array_mut().unwrap()) {
        row["conditions"]["amount"]["value"] = integer(id + 100);
        row["patch"]["set"]["amount"] = integer(id);
    }
    let (code, restored) = post(owner.address, "/preview1/writes:submit", undo).await?;
    assert_eq!(code, 200, "{restored}");
    let undo_tx = committed_tx(&restored, 0x21, 10);
    assert_ne!(undo_tx, first_tx);
    let v10 = open(&mut fixed, None).await?;
    verify(&mut fixed, &v10, 10, before).await?;

    // No Status warm-up. The second gateway has never seen either command.
    let mut other = ServiceProcess::start(
        &directory.path().join("service.json"),
        directory.path().join("other.stdout"),
    )
    .await?;
    let grpc = GatewayClient::new(other.grpc, binding());
    let command = grpc_batch();
    let expected = Reply::Write {
        external_id: command.external_id,
        transaction_id: Some(first_tx),
        status: WriteStatus::Committed {
            ordinal: 9,
            visible: true,
        },
    };
    let retry = grpc
        .request(Operation::Submit(command.clone()), BUDGET)
        .await?;
    assert_eq!(retry, expected);
    let mut current = FixedClient::new(grpc_channel(other.grpc).await?);
    let unchanged = open(&mut current, None).await?;
    verify(&mut current, &unchanged, 10, before).await?;

    // Dropping a satisfied condition changes identity even though the effect is identical.
    let mut changed = original.clone();
    changed["mutation"]["rows"][3]["conditions"]
        .as_object_mut()
        .unwrap()
        .remove("marker")
        .unwrap();
    for route in ["/preview1/writes:status", "/preview1/writes:submit"] {
        let (code, err) = post(other.address, route, changed.clone()).await?;
        eprintln!("condition-only conflict {route} {code} {err}");
        assert_eq!(
            (code, &err["error"]["code"]),
            (409, &json!("identity_mismatch")),
            "{err}"
        );
    }
    assert_eq!(
        grpc.request(Operation::Status(command), BUDGET).await?,
        expected
    );
    let unchanged = open(&mut current, None).await?;
    verify(&mut current, &unchanged, 10, before).await?;

    // Only a fresh ID can run this same mutation against the restored values.
    let mut fresh = original;
    fresh["external_id"] = json!("22".repeat(16));
    let (code, new) = post(other.address, "/preview1/writes:submit", fresh).await?;
    assert_eq!(code, 200, "{new}");
    let fresh_tx = committed_tx(&new, 0x22, 11);
    assert_ne!(fresh_tx, first_tx);
    assert_ne!(fresh_tx, undo_tx);
    eprintln!("withheld={lost} restored={restored} replay={retry:?} fresh={new}");
    let latest = open(&mut current, None).await?;
    verify(&mut current, &latest, 11, after).await?;
    verify(&mut fixed, &v8, 8, before).await?;
    verify(&mut fixed, &v9, 9, after).await?;
    verify(&mut fixed, &v10, 10, before).await?;
    other.graceful_stop().await?;
    owner.graceful_stop().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conditional_edge_batch_is_atomic_across_http_and_grpc() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let (_nodes, mut owner) = seeded(directory.path()).await?;
    let addr = owner.address;
    let mut fixed = FixedClient::new(grpc_channel(owner.grpc).await?);
    let old = open(&mut fixed, None).await?;
    let before = [10, 11, 12, 13, 14];
    verify(&mut fixed, &old, 8, before).await?;
    reject_invalid(addr).await?;
    let unchanged = open(&mut fixed, None).await?;
    verify(&mut fixed, &unchanged, 8, before).await?;

    let first = batch();
    let (code, lost) = submit_without_ack(addr, &first).await?;
    assert_eq!(code, 200, "{lost}");
    assert_eq!(
        lost["result"]["status"],
        json!({"type":"committed","ordinal":"9","visible":true})
    );
    assert_eq!(lost["result"]["external_id"], first["external_id"]);
    let grpc = GatewayClient::new(owner.grpc, binding());
    let command = grpc_batch();
    let expected = Reply::Write {
        external_id: command.external_id,
        transaction_id: Some(
            decode_hex(&lost["result"]["transaction_id"])
                .try_into()
                .unwrap(),
        ),
        status: WriteStatus::Committed {
            ordinal: 9,
            visible: true,
        },
    };
    let status = grpc
        .request(Operation::Status(command.clone()), BUDGET)
        .await?;
    let retry = grpc.request(Operation::Submit(command), BUDGET).await?;
    assert_eq!(status, expected);
    assert_eq!(retry, expected);
    eprintln!("discarded HTTP={lost} grpc status={status:?} retry={retry:?}");
    let mut changed = first.clone();
    changed["mutation"]["rows"][3]["patch"]["set"]["amount"] = integer(999);
    let mut reordered = first;
    reordered["mutation"]["rows"]
        .as_array_mut()
        .unwrap()
        .swap(0, 1);
    for conflict in [changed, reordered] {
        for route in ["/preview1/writes:status", "/preview1/writes:submit"] {
            let (code, error) = post(addr, route, conflict.clone()).await?;
            assert_eq!(
                (code, &error["error"]["code"]),
                (409, &json!("identity_mismatch"))
            );
        }
    }
    let latest = open(&mut fixed, None).await?;
    verify(&mut fixed, &latest, 9, [110, 111, 112, 113, 14]).await?;
    verify(&mut fixed, &old, 8, before).await?;
    // Exercise first admission over gRPC at the lower bound too, then
    // replay the older HTTP batch after its conditions have gone stale.
    let single = Write {
        external_id: [0x21; 16],
        mutation: Mutation::PatchEdgesIf {
            rows: vec![ConditionalEdgePatch {
                edge: Entity {
                    partition: 7,
                    id: 10,
                },
                conditions: BTreeMap::from([(
                    "amount".into(),
                    PropertyCondition::Value(velagraph::Value::Integer(110)),
                )]),
                patch: Patch {
                    set: BTreeMap::from([("amount".into(), velagraph::Value::Integer(210))]),
                    remove: Default::default(),
                },
            }],
        },
    };
    let next = grpc.request(Operation::Submit(single), BUDGET).await?;
    assert!(matches!(
        &next,
        Reply::Write {
            transaction_id: Some(_),
            status: WriteStatus::Committed {
                ordinal: 10,
                visible: true
            },
            ..
        }
    ));
    let (code, replayed) = post(addr, "/preview1/writes:submit", batch()).await?;
    assert_eq!(code, 200, "{replayed}");
    assert_eq!(replayed["result"], lost["result"]);
    eprintln!("one-row gRPC={next:?} earlier HTTP retry={replayed}");
    let current = open(&mut fixed, None).await?;
    verify(&mut fixed, &current, 10, [210, 111, 112, 113, 14]).await?;
    verify(&mut fixed, &latest, 9, [110, 111, 112, 113, 14]).await?;
    owner.graceful_stop().await?;
    Ok(())
}

#[path = "batch_identity.rs"]
mod identity_scope;
