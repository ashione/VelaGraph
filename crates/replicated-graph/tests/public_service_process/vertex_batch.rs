use super::*;
use replicated_graph::managed_gateway::{
    ConditionalVertexPatch, Entity, GatewayClient, Mutation, Operation, Patch, PropertyCondition,
    Reply, Write, WriteStatus,
};

fn integer(v: i64) -> Value {
    json!({"type":"integer", "value":v.to_string()})
}

fn batch(external: u8, previous: i64, next: i64) -> Value {
    let rows: Vec<_> = (1..=4).map(|id| json!({
        "vertex":{"partition":7,"id":id.to_string()},
        "conditions":{"source_offset":{"type":"value","value":integer(previous)}},
        "patch":{"set":{"amount":integer(next + id),"source_offset":integer(next)},"remove":[]}
    })).collect();
    json!({"external_id":format!("{external:02x}").repeat(16),"mutation":{"type":"patch_vertices_if","rows":rows}})
}

fn grpc_batch() -> Write {
    use velagraph::Value::Integer;
    let rows = (1..=4)
        .map(|id| ConditionalVertexPatch {
            vertex: Entity { partition: 7, id },
            conditions: BTreeMap::from([(
                "source_offset".into(),
                PropertyCondition::Value(Integer(0)),
            )]),
            patch: Patch {
                set: BTreeMap::from([
                    ("amount".into(), Integer(17 + id as i64)),
                    ("source_offset".into(), Integer(17)),
                ]),
                remove: Default::default(),
            },
        })
        .collect();
    Write {
        external_id: [5; 16],
        mutation: Mutation::PatchVerticesIf { rows },
    }
}

type FixedClient =
    pb::fixed_session_service_client::FixedSessionServiceClient<tonic::transport::Channel>;

async fn assert_links(client: &mut FixedClient, session: &pb::FixedSession) -> anyhow::Result<()> {
    // Independent graph oracle: 1 -81-> 2 -82-> 3. Vertex 4 is the
    // independent property update placed before the unsupported delete.
    for (from, edge, to) in [(1, 81, 2), (2, 82, 3)] {
        let result = client
            .traverse(fixed_request(session, &format!("g.V({from}).out().path()")))
            .await?
            .into_inner();
        assert_eq!(result.session.as_ref(), Some(session));
        let vertex = |id| pb::QualifiedElement {
            kind: Some(pb::qualified_element::Kind::Vertex(pb::Entity {
                partition: 7,
                id,
            })),
        };
        let expected = pb::Row {
            kind: Some(pb::row::Kind::Path(pb::Path {
                elements: vec![
                    vertex(from),
                    pb::QualifiedElement {
                        kind: Some(pb::qualified_element::Kind::Edge(pb::Entity {
                            partition: 7,
                            id: edge,
                        })),
                    },
                    vertex(to),
                ],
            })),
        };
        assert_eq!(result.data.unwrap().rows, vec![expected]);
    }
    Ok(())
}

async fn assert_rows(
    client: &mut FixedClient,
    requested: Option<u64>,
    version: u64,
    offset: i64,
) -> anyhow::Result<()> {
    let session = client
        .open(pb::FixedOpenRequest {
            context: context(),
            version: requested,
            ttl_millis: 60_000,
        })
        .await?
        .into_inner()
        .session
        .unwrap();
    assert_eq!(session.version, version);
    assert_links(client, &session).await?;
    let response = client
        .traverse(fixed_request(
            &session,
            "g.V(1,2,3,4).valueMap('amount','source_offset')",
        ))
        .await?
        .into_inner();
    assert_eq!(response.session.as_ref(), Some(&session));
    let expected: Vec<_> = (1..=4)
        .map(|id| {
            let properties = [("amount", offset + id as i64), ("source_offset", offset)]
                .into_iter()
                .map(|(key, v)| pb::SelectedProperty {
                    key: key.into(),
                    values: vec![pb::Scalar {
                        kind: Some(pb::scalar::Kind::Integer(v)),
                    }],
                })
                .collect();
            pb::Row {
                kind: Some(pb::row::Kind::PropertyMap(pb::PropertyMap {
                    source: Some(pb::QualifiedElement {
                        kind: Some(pb::qualified_element::Kind::Vertex(pb::Entity {
                            partition: 7,
                            id,
                        })),
                    }),
                    properties,
                })),
            }
        })
        .collect();
    assert_eq!(response.data.unwrap().rows, expected);
    client
        .close(pb::FixedCloseRequest {
            context: context(),
            session: Some(session),
        })
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conditional_batch_recovers_one_receipt_for_all_rows() -> anyhow::Result<()> {
    let (coordinator, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let directory = tempfile::tempdir()?;
    let config_path = directory.path().join("service.json");
    let config = json!({"binding":binding(),"coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},"members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},{"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]});
    fs::write(&config_path, serde_json::to_vec(&config)?)?;
    let mut owner =
        ServiceProcess::start(&config_path, directory.path().join("before.stdout")).await?;
    for id in 1..=4 {
        let mut seed = vertex(id, 7, &id.to_string());
        seed["mutation"]["vertex"]["properties"] =
            json!({"amount":integer(id.into()),"source_offset":integer(0)});
        let (code, reply) = post(owner.address, "/preview1/writes:submit", seed).await?;
        assert_eq!(code, 200, "{reply}");
    }

    for (id, from, to) in [(81u8, 1u64, 2u64), (82, 2, 3)] {
        let edge = json!({"external_id":format!("{id:02x}").repeat(16),"mutation":{"type":"create_edge","edge":{
            "id":id.to_string(),"from":{"partition":7,"id":from.to_string()},"to":{"partition":7,"id":to.to_string()},"label":"link","properties":{}
        }}});
        let (code, reply) = post(owner.address, "/preview1/writes:submit", edge).await?;
        assert_eq!(code, 200, "{reply}");
    }
    let mut fixed = FixedClient::new(grpc_channel(owner.grpc).await?);
    let pinned = fixed
        .open(pb::FixedOpenRequest {
            context: context(),
            version: None,
            ttl_millis: 60_000,
        })
        .await?
        .into_inner()
        .session
        .unwrap();
    assert_eq!(pinned.version, 6);
    let mut mixed = batch(5, 0, 17);
    let independent = mixed["mutation"]["rows"][3].clone();
    mixed["mutation"]["rows"] =
        json!([independent, {"type":"delete_vertex","vertex":{"partition":7,"id":"2"}}]);
    let (code, error) = post(owner.address, "/preview1/writes:submit", mixed).await?;
    assert_eq!(code, 400, "{error}");
    assert_links(&mut fixed, &pinned).await?;
    assert_rows(&mut fixed, None, 6, 0).await?;
    fixed
        .close(pb::FixedCloseRequest {
            context: context(),
            session: Some(pinned),
        })
        .await?;

    let sample = batch(9, 0, 99)["mutation"]["rows"][0].clone();
    let mut other_partition = sample.clone();
    other_partition["vertex"] = json!({"partition":8,"id":"2"});
    for (rows, expected_code) in [
        (json!([]), 429),
        (json!(vec![sample.clone(); 5]), 429),
        (json!([sample, sample]), 400),
        (json!([sample, other_partition]), 400),
        (
            json!([sample, {"type":"delete_edge", "edge":{"partition":7,"id":"1"}}]),
            400,
        ),
        (
            json!([sample, {"type":"delete_vertex","vertex":{"partition":7,"id":"1"}}]),
            400,
        ),
    ] {
        let mut request = batch(9, 0, 99);
        request["mutation"]["rows"] = rows;
        let (code, error) = post(owner.address, "/preview1/writes:submit", request).await?;
        assert_eq!(code, expected_code, "{error}");
    }

    let mut stale = batch(9, 0, 99);
    stale["mutation"]["rows"][3]["conditions"]["source_offset"]["value"] = integer(1);
    let (code, error) = post(owner.address, "/preview1/writes:submit", stale.clone()).await?;
    assert_eq!(
        (code, &error["error"]["code"]),
        (409, &json!("precondition_failed"))
    );
    let (code, missing) = post(owner.address, "/preview1/writes:status", stale).await?;
    assert_eq!(code, 200, "{missing}");
    assert_eq!(missing["result"]["status"], json!({"type":"absent"}));
    assert_rows(&mut fixed, None, 6, 0).await?;

    let first = batch(5, 0, 17);
    let (code, lost) = submit_without_ack(owner.address, &first).await?;
    assert_eq!(code, 200, "{lost}");
    let tx_id: [u8; 16] = decode_hex(&lost["result"]["transaction_id"])
        .try_into()
        .unwrap();
    owner.graceful_stop().await?;
    let mut replacement =
        ServiceProcess::start(&config_path, directory.path().join("replacement.stdout")).await?;
    let grpc = GatewayClient::new(replacement.grpc, binding());
    let command = grpc_batch();
    let receipt = Reply::Write {
        external_id: [5; 16],
        transaction_id: Some(tx_id),
        status: WriteStatus::Committed {
            ordinal: 7,
            visible: true,
        },
    };
    assert_eq!(
        grpc.request(Operation::Status(command.clone()), BUDGET)
            .await?,
        receipt
    );
    // The declared predecessor is ahead of the persisted offset 17.
    let gap = batch(90, 18, 41);
    let (code, refusal) = post(replacement.address, "/preview1/writes:submit", gap.clone()).await?;
    assert_eq!(
        (code, &refusal["error"]["code"]),
        (409, &json!("precondition_failed"))
    );
    let (code, status) = post(replacement.address, "/preview1/writes:status", gap).await?;
    assert_eq!(code, 200, "{status}");
    assert_eq!(status["result"]["status"], json!({"type":"absent"}));
    let mut latest = FixedClient::new(grpc_channel(replacement.grpc).await?);
    assert_rows(&mut latest, None, 7, 17).await?;
    let (code, next) = post(
        replacement.address,
        "/preview1/writes:submit",
        batch(6, 17, 41),
    )
    .await?;
    assert_eq!(code, 200, "{next}");
    assert_eq!(
        next["result"]["status"],
        json!({"type":"committed","ordinal":"8","visible":true})
    );
    assert_eq!(
        grpc.request(Operation::Submit(command), BUDGET).await?,
        receipt
    );
    let mut conflicting = first.clone();
    conflicting["mutation"]["rows"][3]["patch"]["set"]["amount"] = integer(300);
    let mut reordered = first;
    reordered["mutation"]["rows"]
        .as_array_mut()
        .unwrap()
        .swap(0, 1);
    for changed in [conflicting, reordered] {
        for route in ["/preview1/writes:status", "/preview1/writes:submit"] {
            let (code, error) = post(replacement.address, route, changed.clone()).await?;
            assert_eq!(
                (code, &error["error"]["code"]),
                (409, &json!("identity_mismatch"))
            );
        }
    }
    let mut fixed = pb::fixed_session_service_client::FixedSessionServiceClient::new(
        grpc_channel(replacement.grpc).await?,
    );
    for (requested, v, offset) in [(Some(6), 6, 0), (Some(7), 7, 17), (None, 8, 41)] {
        assert_rows(&mut fixed, requested, v, offset).await?;
    }
    replacement.graceful_stop().await?;
    Ok(())
}
