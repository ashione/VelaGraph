//! Real HTTP writes with withheld replies, resolved through a different gateway.
use super::*;
use replicated_graph::{
    managed_gateway::{
        EdgeData, Entity, GatewayClient, Mutation, Operation, Query, QueryData, Reply, Session,
        Write, WriteStatus,
    },
    remote::query::{
        QualifiedElement::{Edge, Vertex},
        QueryCompleteness, QueryRow,
    },
};
use velagraph::Value::Integer;

async fn latest(g: &GatewayClient, version: u64) -> anyhow::Result<Session> {
    let op = Operation::OpenSession {
        version: None,
        ttl_millis: 60_000,
    };
    let Reply::OpenSession(session) = g.request(op, BUDGET).await? else {
        anyhow::bail!("missing session")
    };
    assert_eq!(session.version, version);
    verify(g, &session).await?;
    Ok(session)
}

async fn verify(g: &GatewayClient, session: &Session) -> anyhow::Result<()> {
    // Independent expected (source partition, local edge ID, weight).
    let edges: &[(u32, u64, i64)] = match session.version {
        4 => &[(7, 10, 17), (7, 11, 31)],
        5 => &[(7, 11, 31), (8, 10, 42)],
        6 => &[(7, 11, 31)],
        _ => anyhow::bail!("unexpected version"),
    };
    let data = |rows| QueryData {
        rows,
        completeness: QueryCompleteness::Unverified,
    };
    for (partition, other) in [(7, 8), (8, 7)] {
        let at = |partition| Vertex { partition, id: 1 };
        for (direction, source) in [("out", partition), ("in", other)] {
            let query = Query {
                partition,
                text: format!("g.V(1).{direction}('link').path()"),
            };
            let rows = edges
                .iter()
                .filter(|e| e.0 == source)
                .map(|&(_, id, _)| {
                    QueryRow::Path(vec![
                        at(partition),
                        Edge {
                            partition: source,
                            id,
                        },
                        at(other),
                    ])
                })
                .collect();
            let op = Operation::Traverse {
                session: session.clone(),
                query: query.clone(),
            };
            assert_eq!(
                g.request(op, BUDGET).await?,
                Reply::Traverse {
                    session: session.clone(),
                    query,
                    data: data(rows)
                }
            );
        }
        // A cleared index alone cannot establish that the edge is gone.
        let query = Query {
            partition,
            text: "g.E(10)".into(),
        };
        let rows = edges
            .iter()
            .filter(|e| (e.0, e.1) == (partition, 10))
            .map(|_| QueryRow::Element(Edge { partition, id: 10 }))
            .collect();
        let op = Operation::Read {
            session: session.clone(),
            query: query.clone(),
        };
        assert_eq!(
            g.request(op, BUDGET).await?,
            Reply::Read {
                session: session.clone(),
                query,
                data: data(rows)
            }
        );
        let query = Query {
            partition,
            text: "g.V(1).outE().values('weight')".into(),
        };
        let rows = edges
            .iter()
            .filter(|e| e.0 == partition)
            .map(|&(_, id, weight)| QueryRow::Value {
                source: Some(Edge { partition, id }),
                value: Integer(weight),
            })
            .collect();
        let op = Operation::Read {
            session: session.clone(),
            query: query.clone(),
        };
        assert_eq!(
            g.request(op, BUDGET).await?,
            Reply::Read {
                session: session.clone(),
                query,
                data: data(rows)
            }
        );
    }
    eprintln!(
        "verified V{} edge 10, labeled paths and weights {edges:?}",
        session.version
    );
    Ok(())
}

async fn lose_ack(
    address: SocketAddr,
    request: &Value,
    id: u8,
    ordinal: u64,
) -> anyhow::Result<Reply> {
    let (code, ack) = submit_without_ack(address, request).await?;
    assert_eq!(code, 200, "{ack}");
    let result = &ack["result"];
    assert_eq!(result["external_id"], format!("{id:02x}").repeat(16));
    assert_eq!(
        result["status"],
        json!({"type":"committed","ordinal":ordinal.to_string(),"visible":true})
    );
    eprintln!("withheld {ack}");
    Ok(Reply::Write {
        external_id: [id; 16],
        transaction_id: Some(decode_hex(&result["transaction_id"]).try_into().unwrap()),
        status: WriteStatus::Committed {
            ordinal,
            visible: true,
        },
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_replace_and_delete_replies_preserve_history() -> anyhow::Result<()> {
    let (coordinator, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let directory = tempfile::tempdir()?;
    let config_path = directory.path().join("service.json");
    let config = json!({
        "binding":binding(),
        "coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},
        "members":[
            {"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},
            {"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}
        ]
    });
    fs::write(&config_path, serde_json::to_vec(&config)?)?;
    let mut owner = ServiceProcess::start(&config_path, directory.path().join("a.stdout")).await?;
    let mut peer = ServiceProcess::start(&config_path, directory.path().join("b.stdout")).await?;
    assert_ne!(owner.child.id(), peer.child.id());
    eprintln!(
        "HTTP owner pid={} peer pid={}",
        owner.child.id(),
        peer.child.id()
    );
    let g = GatewayClient::new(peer.grpc, binding());
    let edge = |id: &str, from: u32, to: u32, weight: &str| {
        json!({
            "id":id, "from":{"partition":from,"id":"1"}, "to":{"partition":to,"id":"1"},
            "label":"link", "properties":{"weight":{"type":"integer","value":weight}}
        })
    };
    let create = |key: &str, id, weight| {
        json!({"external_id":key.repeat(16),
        "mutation":{"type":"create_edge","edge":edge(id,7,8,weight)}})
    };
    let submit = "/preview1/writes:submit";
    for seed in [
        vertex(1, 7, "1"),
        vertex(2, 8, "1"),
        create("03", "10", "17"),
        create("04", "11", "31"),
    ] {
        let (code, result) = post(owner.address, submit, seed).await?;
        assert_eq!(code, 200, "{result}");
    }
    let old = latest(&g, 4).await?;
    let replacement = json!({"external_id":"05".repeat(16),
        "mutation":{"type":"replace_edge","edge":{"partition":7,"id":"10"},"replacement":edge("10",8,7,"42")}});
    let replace = Write {
        external_id: [5; 16],
        mutation: Mutation::ReplaceEdge {
            edge: Entity {
                partition: 7,
                id: 10,
            },
            replacement: EdgeData {
                id: 10,
                from: Entity {
                    partition: 8,
                    id: 1,
                },
                to: Entity {
                    partition: 7,
                    id: 1,
                },
                label: "link".into(),
                properties: BTreeMap::from([("weight".into(), Integer(42))]),
            },
        },
    };
    let fifth = lose_ack(owner.address, &replacement, 5, 5).await?;
    // Open the actual visible result before Status or any replay can help it.
    let middle = latest(&g, 5).await?;
    assert_eq!(
        g.request(Operation::Status(replace.clone()), BUDGET)
            .await?,
        fifth
    );
    let deletion = json!({"external_id":"06".repeat(16),
        "mutation":{"type":"delete_edge","edge":{"partition":8,"id":"10"}}});
    let delete = Write {
        external_id: [6; 16],
        mutation: Mutation::DeleteEdge {
            edge: Entity {
                partition: 8,
                id: 10,
            },
        },
    };
    let sixth = lose_ack(owner.address, &deletion, 6, 6).await?;
    owner.graceful_stop().await?;
    let deleted = latest(&g, 6).await?;
    assert_eq!(
        g.request(Operation::Status(delete.clone()), BUDGET).await?,
        sixth
    );

    let mut changed = replacement;
    changed["mutation"]["replacement"]["properties"]["weight"]["value"] = json!("43");
    let mut retargeted = deletion;
    retargeted["mutation"]["edge"] = json!({"partition":7,"id":"11"});
    for (case, wrong) in [("weight", changed), ("delete target", retargeted)] {
        for path in ["/preview1/writes:status", submit] {
            let (code, result) = post(peer.address, path, wrong.clone()).await?;
            assert_eq!(code, 409, "{result}");
            assert_eq!(
                result,
                json!({"api":"velagraph.http.preview1","error":{"code":"identity_mismatch"}})
            );
            eprintln!("{case} {path} {code} {result}");
        }
    }
    // Neither the old nor the replacement edge is live. Replay the replacement
    // first and check latest before the delete can hide a resurrection.
    for (write, receipt) in [(replace, fifth), (delete, sixth)] {
        for (kind, op) in [
            ("status", Operation::Status(write.clone())),
            ("submit", Operation::Submit(write)),
        ] {
            let actual = g.request(op, BUDGET).await?;
            assert_eq!(actual, receipt);
            eprintln!("peer {kind} recovered {actual:?}");
        }
        let current = latest(&g, 6).await?;
        g.request(Operation::Close { session: current }, BUDGET)
            .await?;
    }
    for session in [old, middle, deleted] {
        verify(&g, &session).await?;
        g.request(Operation::Close { session }, BUDGET).await?;
    }
    peer.graceful_stop().await?;
    Ok(())
}
