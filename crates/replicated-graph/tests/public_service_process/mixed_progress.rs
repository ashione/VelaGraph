//! A stream shared by disjoint vertex and edge updates, with one application marker.
use super::*;
use replicated_graph::managed_gateway::{ConditionalEdgePatch, Mutation};

fn edge_amount(id: u64, before: i64, after: i64) -> ConditionalEdgePatch {
    let row = amount(id, before, after);
    ConditionalEdgePatch {
        edge: row.vertex,
        conditions: row.conditions,
        patch: row.patch,
    }
}

#[test]
fn mixed_marker_counts_toward_the_combined_limit() {
    let build = |vertices, edges| progress(0, 17).into_mixed_write([1; 16], vertices, edges);
    let data = amount(4, 40, 41);
    let edge = edge_amount(1, 10, 11);
    let edges = vec![edge.clone(), edge_amount(2, 20, 21), edge_amount(3, 30, 31)];
    assert!(build(vec![], edges.clone()).is_ok());
    assert_eq!(build(vec![data.clone()], edges), Err(Error::Capacity));
    assert_eq!(build(vec![data.clone()], vec![]), Err(Error::Capacity));
    assert_eq!(
        build(vec![amount(1, 1, 2)], vec![edge.clone()]),
        Err(Error::Protocol)
    );
    assert_eq!(
        build(vec![], vec![edge.clone(), edge.clone()]),
        Err(Error::Protocol)
    );
    let mut other = edge.clone();
    other.edge.partition = 8;
    assert_eq!(build(vec![data], vec![other]), Err(Error::Protocol));
    assert_eq!(
        progress(0, 17).into_mixed_write([0; 16], vec![], vec![edge.clone()]),
        Err(Error::Identity)
    );
    assert_eq!(
        progress(17, 17).into_mixed_write([1; 16], vec![], vec![edge]),
        Err(Error::Protocol)
    );
}

fn batch(id: u8, marker: VertexBatchProgress, last: i64) -> Result<Write, Error> {
    marker.into_mixed_write(
        [id; 16],
        vec![amount(4, 40, 41)],
        vec![edge_amount(1, 10, 11), edge_amount(2, last, 21)],
    )
}

async fn check(g: &GatewayClient, session: Session, version: u64) -> anyhow::Result<()> {
    use QualifiedElement::{Edge, Vertex};
    let (offset, amounts, edges) = match version {
        7 => (17, [21, 30, 40], [10, 20]),
        8 => (41, [21, 30, 41], [11, 21]),
        9 => (50, [21, 31, 41], [12, 21]),
        10 => (57, [21, 31, 41], [12, 22]),
        _ => unreachable!(),
    };
    let rows = (1..=2)
        .zip(edges)
        .map(|(id, value)| QueryRow::Value {
            source: Some(Edge { partition: 7, id }),
            value: Integer(value),
        })
        .collect();
    check_rows(g, &session, "g.E(1,2).values('amount')", rows).await?;
    for (from, dir, to) in [(3, "out", 4), (4, "in", 3)] {
        let query = format!("g.V({from}).{dir}('link').path()");
        let paths = (1..=2)
            .map(|id| {
                QueryRow::Path(vec![
                    Vertex {
                        partition: 7,
                        id: from,
                    },
                    Edge { partition: 7, id },
                    Vertex {
                        partition: 7,
                        id: to,
                    },
                ])
            })
            .collect();
        check_rows(g, &session, &query, paths).await?;
    }
    eprintln!("V{version} edge amounts={edges:?} out/in=[1,2]");
    verify(g, session, version, offset, amounts).await
}

// Independent HTTP representation of batch(8, progress(17, 41), 20).
fn http_batch() -> Value {
    let int = |n: i64| json!({"type":"integer","value":n.to_string()});
    let condition = |value: Value| json!({"type":"value","value":value});
    let row = |kind: &str, id: &str, old: i64| {
        json!({
            (kind):{"partition":7,"id":id},
            "conditions":{"amount":condition(int(old))},
            "patch":{"set":{"amount":int(old+1)},"remove":[]}
        })
    };
    json!({"external_id":"08".repeat(16),"mutation":{
        "type":"patch_mixed_if",
        "vertices":[{
            "vertex":{"partition":7,"id":"1"},
            "conditions":{
                "dataset":condition(json!({"type":"text","value":"orders"})),
                "generation":condition(int(3)), "source_offset":condition(int(17))
            },
            "patch":{"set":{"source_offset":int(41)},"remove":[]}
        },row("vertex","4",40)],
        "edges":[row("edge","1",10),row("edge","2",20)]
    }})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_progress_recovers_one_decision_after_ack_loss() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (owner, mut nodes) = seeded(dir.path()).await?;
    for id in 1..=2 {
        let edge = json!({"external_id":format!("{:02x}",id+4).repeat(16),
        "mutation":{"type":"create_edge","edge":{
            "id":id.to_string(),"from":{"partition":7,"id":"3"},"to":{"partition":7,"id":"4"},
            "label":"link","properties":{"amount":{"type":"integer","value":(10*id).to_string()}}
        }}});
        let (code, reply) = post(owner.address, "/preview1/writes:submit", edge).await?;
        assert_eq!(code, 200, "{reply}");
    }
    let g = GatewayClient::new(owner.grpc, binding());
    let first = progress(0, 17).into_write([7; 16], vec![amount(2, 20, 21)])?;
    submit(&g, first, 7).await?;
    let held = open(&g, Some(7)).await?;
    // None of the business rows overlap the first event. Only the marker is stale.
    let current = progress(17, 41);
    for rejected in [
        batch(10, progress(0, 41), 20)?,
        batch(
            11,
            VertexBatchProgress {
                generation: 4,
                ..current.clone()
            },
            20,
        )?,
        batch(
            12,
            VertexBatchProgress {
                dataset: "other".into(),
                ..current.clone()
            },
            20,
        )?,
        batch(13, current.clone(), 99)?, // correct marker, only the last edge fails
    ] {
        reject(&g, rejected).await?;
        check(&g, open(&g, None).await?, 7).await?;
    }
    let original = batch(8, current, 20)?;
    let (code, lost) = submit_without_ack(owner.address, &http_batch()).await?;
    assert_eq!(code, 200, "{lost}");
    assert_eq!(lost["result"]["external_id"], "08".repeat(16));
    assert_eq!(
        lost["result"]["status"],
        json!({"type":"committed","ordinal":"8","visible":true})
    );
    check(&g, held, 7).await?;
    check(&g, open(&g, None).await?, 8).await?;
    drop(g);

    let mut restarted = restart(dir.path(), owner, &mut nodes).await?;
    let g = GatewayClient::new(restarted.grpc, binding());
    // Cold read before Status or replay can do any work.
    check(&g, open(&g, None).await?, 8).await?;
    let receipt = Reply::Write {
        external_id: [8; 16],
        transaction_id: Some(
            decode_hex(&lost["result"]["transaction_id"])
                .try_into()
                .unwrap(),
        ),
        status: WriteStatus::Committed {
            ordinal: 8,
            visible: true,
        },
    };
    assert_eq!(
        g.request(Operation::Status(original.clone()), BUDGET)
            .await?,
        receipt
    );
    assert_eq!(submit(&g, original.clone(), 8).await?, receipt);
    let mut swapped = original.clone();
    let Mutation::PatchMixedIf { edges, .. } = &mut swapped.mutation else {
        unreachable!()
    };
    edges.reverse();
    for changed in [swapped, batch(8, progress(17, 42), 20)?] {
        for op in [
            Operation::Status(changed.clone()),
            Operation::Submit(changed),
        ] {
            assert_eq!(g.request(op, BUDGET).await, Err(Error::Identity));
        }
    }
    eprintln!(
        "lost HTTP receipt matched after restart: {receipt:?}; changed offset/order rejected"
    );
    check(&g, open(&g, None).await?, 8).await?;

    // First submissions through the Rust builder, with and without a data vertex.
    let next = progress(41, 50).into_mixed_write(
        [9; 16],
        vec![amount(3, 30, 31)],
        vec![edge_amount(1, 11, 12)],
    )?;
    submit(&g, next, 9).await?;
    check(&g, open(&g, None).await?, 9).await?;
    let edge_only =
        progress(50, 57).into_mixed_write([14; 16], vec![], vec![edge_amount(2, 21, 22)])?;
    submit(&g, edge_only, 10).await?;
    assert_eq!(submit(&g, original, 8).await?, receipt);
    for version in [7, 8, 9] {
        check(&g, open(&g, Some(version)).await?, version).await?;
    }
    check(&g, open(&g, None).await?, 10).await?;
    restarted.graceful_stop().await?;
    Ok(())
}
