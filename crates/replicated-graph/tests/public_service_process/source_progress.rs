use super::*;
use replicated_graph::managed_gateway::{
    ConditionalVertexPatch, Entity, Error, GatewayClient, Operation, Patch, PropertyCondition,
    Query, QueryData, Reply, Session, VertexBatchProgress, Write, WriteStatus,
};
use replicated_graph::remote::query::{QualifiedElement, QueryCompleteness, QueryRow};
use velagraph::Value::{Integer, Text};

#[path = "mixed_progress.rs"]
mod mixed;

fn progress(expected_offset: i64, next_offset: i64) -> VertexBatchProgress {
    VertexBatchProgress {
        marker: Entity {
            partition: 7,
            id: 1,
        },
        dataset: "orders".into(),
        generation: 3,
        expected_offset,
        next_offset,
    }
}

fn amount(id: u64, before: i64, after: i64) -> ConditionalVertexPatch {
    ConditionalVertexPatch {
        vertex: Entity { partition: 7, id },
        conditions: BTreeMap::from([("amount".into(), PropertyCondition::Value(Integer(before)))]),
        patch: Patch {
            set: BTreeMap::from([("amount".into(), Integer(after))]),
            remove: Default::default(),
        },
    }
}

#[test]
fn marker_uses_one_slot_and_cannot_alias_a_data_row() {
    let make = |rows| progress(0, 17).into_write([5; 16], rows);
    let rows: Vec<_> = (2..=5).map(|id| amount(id, 10, 11)).collect();
    assert_eq!(make(vec![]), Err(Error::Capacity));
    assert!(make(rows[..3].to_vec()).is_ok());
    assert_eq!(make(rows), Err(Error::Capacity));
    let row = amount(2, 20, 21);
    let mut foreign = row.clone();
    foreign.vertex.partition = 8;
    for invalid in [
        vec![foreign],
        vec![amount(1, 0, 17)],
        vec![row.clone(), row.clone()],
    ] {
        assert_eq!(make(invalid), Err(Error::Protocol));
    }
    assert_eq!(
        progress(0, 17).into_write([0; 16], vec![row.clone()]),
        Err(Error::Identity)
    );
    for bad in [
        progress(-1, 17),
        progress(17, 17),
        progress(17, 0),
        VertexBatchProgress {
            dataset: String::new(),
            ..progress(0, 17)
        },
        VertexBatchProgress {
            generation: -1,
            ..progress(0, 17)
        },
    ] {
        assert_eq!(
            bad.into_write([5; 16], vec![row.clone()]),
            Err(Error::Protocol)
        );
    }
}

async fn open(g: &GatewayClient, version: Option<u64>) -> anyhow::Result<Session> {
    let Reply::OpenSession(session) = g
        .request(
            Operation::OpenSession {
                version,
                ttl_millis: 60_000,
            },
            BUDGET,
        )
        .await?
    else {
        anyhow::bail!("expected fixed session")
    };
    Ok(session)
}

async fn check_rows(
    g: &GatewayClient,
    session: &Session,
    text: &str,
    rows: Vec<QueryRow>,
) -> anyhow::Result<()> {
    let query = Query {
        partition: 7,
        text: text.into(),
    };
    assert_eq!(
        g.request(
            Operation::Traverse {
                session: session.clone(),
                query: query.clone()
            },
            BUDGET
        )
        .await?,
        Reply::Traverse {
            session: session.clone(),
            query,
            data: QueryData {
                rows,
                completeness: QueryCompleteness::Unverified
            }
        }
    );
    Ok(())
}

async fn verify(
    g: &GatewayClient,
    session: Session,
    v: u64,
    offset: i64,
    amounts: [i64; 3],
) -> anyhow::Result<()> {
    verify_generation(g, session, v, 3, offset, amounts).await
}

async fn verify_generation(
    g: &GatewayClient,
    session: Session,
    v: u64,
    generation: i64,
    offset: i64,
    amounts: [i64; 3],
) -> anyhow::Result<()> {
    assert_eq!(session.version, v);
    let row = |id, properties| QueryRow::PropertyMap {
        source: QualifiedElement::Vertex { partition: 7, id },
        properties,
    };
    let marker = row(
        1,
        BTreeMap::from([
            ("dataset".into(), vec![Text("orders".into())]),
            ("generation".into(), vec![Integer(generation)]),
            ("source_offset".into(), vec![Integer(offset)]),
        ]),
    );
    let data = (2..=4)
        .zip(amounts)
        .map(|(id, value)| {
            row(
                id,
                BTreeMap::from([("amount".into(), vec![Integer(value)])]),
            )
        })
        .collect();
    for (text, rows) in [
        (
            "g.V(1).valueMap('dataset','generation','source_offset')",
            vec![marker],
        ),
        ("g.V(2,3,4).valueMap('amount')", data),
    ] {
        check_rows(g, &session, text, rows).await?;
    }
    assert_eq!(
        g.request(
            Operation::Close {
                session: session.clone()
            },
            BUDGET
        )
        .await?,
        Reply::Close(session)
    );
    eprintln!("verified V{v} orders generation={generation} offset={offset} amounts={amounts:?}");
    Ok(())
}

async fn reject(g: &GatewayClient, w: Write) -> anyhow::Result<()> {
    let external_id = w.external_id;
    assert_eq!(
        g.request(Operation::Submit(w.clone()), BUDGET).await,
        Err(Error::PreconditionFailed)
    );
    assert_eq!(
        g.request(Operation::Status(w), BUDGET).await?,
        Reply::Write {
            external_id,
            transaction_id: None,
            status: WriteStatus::Absent
        }
    );
    eprintln!("request={} PreconditionFailed + Absent", external_id[0]);
    Ok(())
}

async fn submit(g: &GatewayClient, w: Write, ordinal: u64) -> anyhow::Result<Reply> {
    let id = w.external_id;
    let receipt = g.request(Operation::Submit(w), BUDGET).await?;
    assert!(
        matches!(receipt, Reply::Write {
            external_id, transaction_id: Some(_),
            status: WriteStatus::Committed { ordinal: n, visible: true },
        } if external_id == id && n == ordinal),
        "unexpected receipt {receipt:?}"
    );
    eprintln!("request={} committed visible ordinal={ordinal}", id[0]);
    Ok(receipt)
}

async fn start_service(
    dir: &Path,
    [c, a, b]: &[NodeProcess; 3],
    log: &str,
) -> anyhow::Result<ServiceProcess> {
    let path = dir.join("service.json");
    let config = json!({
        "binding": binding(),
        "coordinator": {"endpoint": c.ready.control, "identity": identity(9)},
        "members": [
            {"endpoint": a.ready.control, "identity": identity(7), "graph_endpoint": a.ready.graph},
            {"endpoint": b.ready.control, "identity": identity(8), "graph_endpoint": b.ready.graph}
        ]
    });
    fs::write(&path, config.to_string())?;
    ServiceProcess::start(&path, dir.join(log)).await
}

async fn seeded(dir: &Path) -> anyhow::Result<(ServiceProcess, [NodeProcess; 3])> {
    let (c, a, b) = tokio::join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    );
    let nodes = [c?, a?, b?];
    let owner = start_service(dir, &nodes, "before.stdout").await?;
    let integer = |v: i64| json!({"type":"integer","value":v.to_string()});
    for id in 1..=4 {
        let mut seed = vertex(id, 7, &id.to_string());
        seed["mutation"]["vertex"]["properties"] = if id == 1 {
            json!({"dataset":{"type":"text","value":"orders"},"generation":integer(3),"source_offset":integer(0)})
        } else {
            json!({"amount":integer(i64::from(id)*10)})
        };
        let (code, reply) = post(owner.address, "/preview1/writes:submit", seed).await?;
        assert_eq!(code, 200, "{reply}");
    }
    Ok((owner, nodes))
}

async fn restart(
    dir: &Path,
    mut owner: ServiceProcess,
    nodes: &mut [NodeProcess; 3],
) -> anyhow::Result<ServiceProcess> {
    kill_and_wait(&mut owner.child)?;
    for node in nodes.iter_mut() {
        kill_and_wait(&mut node.child)?;
    }
    for (node, shard) in nodes.iter_mut().zip([9, 7, 8]) {
        reopen(node, shard).await?;
    }
    start_service(dir, nodes, "after.stdout").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disjoint_rows_share_one_durable_predecessor() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (owner, mut nodes) = seeded(dir.path()).await?;
    let g = GatewayClient::new(owner.grpc, binding());
    let first =
        |id, old| progress(0, 17).into_write([id; 16], vec![amount(2, 20, 21), amount(3, old, 31)]);
    reject(&g, first(10, 99)?).await?;
    verify(&g, open(&g, None).await?, 4, 0, [20, 30, 40]).await?;
    let original = first(5, 30)?;
    let receipt = submit(&g, original.clone(), 5).await?;
    drop(g);
    let mut restarted = restart(dir.path(), owner, &mut nodes).await?;
    let g = GatewayClient::new(restarted.grpc, binding());
    // Before even a status call, neither marker nor payload needs resubmission.
    verify(&g, open(&g, None).await?, 5, 17, [21, 31, 40]).await?;
    let held = open(&g, Some(5)).await?;
    assert_eq!(
        g.request(Operation::Status(original.clone()), BUDGET)
            .await?,
        receipt
    );
    // Row 4 is untouched and matches every time. Only the shared marker can reject.
    let last = |id, p: VertexBatchProgress| p.into_write([id; 16], vec![amount(4, 40, 41)]);
    for (id, bad) in [
        (11, progress(0, 41)),
        (12, progress(18, 41)),
        (
            13,
            VertexBatchProgress {
                dataset: "other".into(),
                ..progress(17, 41)
            },
        ),
        (
            14,
            VertexBatchProgress {
                generation: 4,
                ..progress(17, 41)
            },
        ),
    ] {
        reject(&g, last(id, bad)?).await?;
    }
    verify(&g, open(&g, None).await?, 5, 17, [21, 31, 40]).await?;
    submit(&g, last(6, progress(17, 41))?, 6).await?;
    assert_eq!(
        g.request(Operation::Submit(original), BUDGET).await?,
        receipt
    );
    assert_eq!(
        g.request(Operation::Submit(first(5, 99)?), BUDGET).await,
        Err(Error::Identity)
    );
    // Even with identical data and predecessor, the proposed offset is part
    // of the command identity for both lookup and resubmission.
    let changed =
        progress(0, 18).into_write([5; 16], vec![amount(2, 20, 21), amount(3, 30, 31)])?;
    for op in [
        Operation::Status(changed.clone()),
        Operation::Submit(changed),
    ] {
        assert_eq!(g.request(op, BUDGET).await, Err(Error::Identity));
    }
    eprintln!("original receipt matched, altered condition and offset rejected");
    verify(&g, held, 5, 17, [21, 31, 40]).await?;
    verify(&g, open(&g, Some(4)).await?, 4, 0, [20, 30, 40]).await?;
    verify(&g, open(&g, None).await?, 6, 41, [21, 31, 41]).await?;
    restarted.graceful_stop().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn marker_floor_belongs_to_the_fixed_view_and_generation() -> anyhow::Result<()> {
    use replicated_graph::managed_gateway::{Mutation, VertexBatchObservation};

    let dir = tempfile::tempdir()?;
    let (owner, mut nodes) = seeded(dir.path()).await?;
    let g = GatewayClient::new(owner.grpc, binding());
    let original = progress(0, 90);
    let write = original
        .clone()
        .into_write([5; 16], vec![amount(2, 20, 21)])?;
    let before = open(&g, None).await?;
    let receipt = submit(&g, write.clone(), 5).await?;
    let expected = |generation, source_offset, graph_version, reached| VertexBatchObservation {
        marker: Entity {
            partition: 7,
            id: 1,
        },
        dataset: "orders".into(),
        generation,
        source_offset,
        graph_version,
        reached,
        completeness: QueryCompleteness::Unverified,
    };
    // A later visible decision cannot upgrade a retained session.
    assert_eq!(
        original.observe_at(&g, &before, BUDGET).await?,
        expected(3, 0, 4, false)
    );
    verify(&g, before.clone(), 4, 0, [20, 30, 40]).await?;
    assert_eq!(
        original.observe_at(&g, &before, BUDGET).await,
        Err(Error::SessionUnavailable)
    );
    drop(g);

    let mut restarted = restart(dir.path(), owner, &mut nodes).await?;
    let g = GatewayClient::new(restarted.grpc, binding());
    let old = open(&g, None).await?;
    assert_eq!(
        original.observe_at(&g, &old, BUDGET).await?,
        expected(3, 90, 5, true)
    );
    assert_eq!(
        g.request(Operation::Status(write.clone()), BUDGET).await?,
        receipt
    );
    eprintln!("cold open before replay: V5 generation=3 offset=90 reached=true");

    // The application changes its marker and row together using the ordinary
    // conditional batch. This is not a system-level generation switch.
    let marker = ConditionalVertexPatch {
        vertex: original.marker,
        conditions: BTreeMap::from([
            (
                "dataset".into(),
                PropertyCondition::Value(Text("orders".into())),
            ),
            ("generation".into(), PropertyCondition::Value(Integer(3))),
            (
                "source_offset".into(),
                PropertyCondition::Value(Integer(90)),
            ),
        ]),
        patch: Patch {
            set: BTreeMap::from([
                ("generation".into(), Integer(4)),
                ("source_offset".into(), Integer(2)),
            ]),
            remove: Default::default(),
        },
    };
    submit(
        &g,
        Write {
            external_id: [6; 16],
            mutation: Mutation::PatchVerticesIf {
                rows: vec![marker, amount(2, 21, 22)],
            },
        },
        6,
    )
    .await?;
    let low = open(&g, None).await?;
    let next = VertexBatchProgress {
        generation: 4,
        ..progress(2, 41)
    };
    assert_eq!(
        next.observe_at(&g, &old, BUDGET).await,
        Err(Error::Identity)
    );
    assert_eq!(
        original.observe_at(&g, &low, BUDGET).await,
        Err(Error::Identity)
    );
    let wrong = VertexBatchProgress {
        dataset: "other".into(),
        ..next.clone()
    };
    assert_eq!(
        wrong.observe_at(&g, &low, BUDGET).await,
        Err(Error::Identity)
    );
    let missing = VertexBatchProgress {
        marker: Entity {
            partition: 7,
            id: 99,
        },
        ..next.clone()
    };
    assert_eq!(
        missing.observe_at(&g, &low, BUDGET).await,
        Err(Error::Protocol)
    );
    let too_large = VertexBatchProgress {
        marker: Entity {
            partition: 7,
            id: u64::MAX,
        },
        ..next.clone()
    };
    assert_eq!(
        too_large.observe_at(&g, &low, BUDGET).await,
        Err(Error::Protocol)
    );
    assert_eq!(g.request(Operation::Submit(write), BUDGET).await?, receipt);
    assert_eq!(
        next.observe_at(&g, &low, BUDGET).await?,
        expected(4, 2, 6, false)
    );

    submit(
        &g,
        next.clone().into_write([7; 16], vec![amount(2, 22, 23)])?,
        7,
    )
    .await?;
    let high = open(&g, None).await?;
    assert_eq!(
        original.observe_at(&g, &old, BUDGET).await?,
        expected(3, 90, 5, true)
    );
    verify(&g, old, 5, 90, [21, 30, 40]).await?;
    for (session, observation, amount) in [
        (low, expected(4, 2, 6, false), 22),
        (high, expected(4, 41, 7, true), 23),
    ] {
        assert_eq!(next.observe_at(&g, &session, BUDGET).await?, observation);
        eprintln!("{observation:?}");
        verify_generation(
            &g,
            session,
            observation.graph_version,
            4,
            observation.source_offset,
            [amount, 30, 40],
        )
        .await?;
    }
    restarted.graceful_stop().await?;
    Ok(())
}
