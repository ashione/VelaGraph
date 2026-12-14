use super::*;
use d2_raft::{transaction_decisions::Participant, D1WriteRequest, WriteOp};
use replicated_graph::managed_graph::{AuditError, AuditLimits, Outcome, Plan};

async fn publish(g: &GraphCohort<'_>, plan: Plan, ordinal: u64) -> anyhow::Result<()> {
    assert_eq!(
        g.execute(&plan).await?,
        Outcome::Committed {
            ordinal,
            visible: true
        }
    );
    Ok(())
}

// Inject opaque KV changes only into this synthetic participant. Normal graph
// writes above/below use the real graph planner. Every audit uses the same API.
async fn change_fixture(
    nodes: [NodeRef<'_>; 3],
    before: u64,
    ops: Vec<WriteOp>,
) -> anyhow::Result<()> {
    let [c, s, d] = nodes;
    let proof = c.terminal(&authority(), 1, before).await?;
    let state = d.read_terminal(&target(8), limit(), &proof).await?;
    let id = [100 + before as u8; 16];
    let part = Participant {
        shard: 8,
        epoch: 1,
        mode: target(8).mode,
        intent: [id[0]; 32],
    };
    c.command(
        &authority(),
        1,
        DecisionCommand::Begin {
            id,
            participants: vec![part.clone()],
        },
    )
    .await?;
    let journal = c.journal(&authority(), 1).await?;
    d.prepare(
        &authority(),
        &part,
        D1WriteRequest {
            shard: 8,
            epoch: 1,
            request_id: id,
            expected_sequence: Some(state.local_sequence),
            operations: ops,
        },
        &journal,
    )
    .await?;
    c.command(
        &authority(),
        1,
        DecisionCommand::Prepared {
            id,
            participant: part,
        },
    )
    .await?;
    c.command(
        &authority(),
        1,
        DecisionCommand::Decide {
            id,
            decision: Decision::Commit,
        },
    )
    .await?;
    let journal = c.journal(&authority(), 1).await?;
    let tx = journal.transaction(id).context("missing decision")?;
    assert_eq!(
        (tx.ordinal, tx.decision),
        (before + 1, Some(Decision::Commit))
    );
    for (node, shard) in [(s, 7), (d, 8)] {
        node.advance(&authority(), &target(shard), tx.ordinal, &journal)
            .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fixed_cut_checks_all_physical_adjacency() -> anyhow::Result<()> {
    let _guard = PROCESS_SCENARIO.lock().await;
    let coordinator = Process::start(9).await?;
    let source = Process::start(7).await?;
    let mut dest = Process::start(8).await?;
    let (cc, sc, dc) = (coordinator.client()?, source.client()?, dest.client()?);
    let (c, s, d) = (
        NodeRef::Remote(&cc),
        NodeRef::Remote(&sc),
        NodeRef::Remote(&dc),
    );
    let graph =
        GraphCohort::from_endpoints(c, authority(), 1, vec![(s, target(7)), (d, target(8))]);
    let limits = AuditLimits {
        page_rows: 1,
        ..AuditLimits::default()
    };
    let empty = graph
        .snapshot(Some(0), limit(), BUDGET)
        .await?
        .audit_adjacency(limits)?;
    assert_eq!(
        (
            empty.version,
            empty.shards.len(),
            empty.vertices,
            empty.live_edges
        ),
        (0, 2, 0, 0)
    );

    let a = VertexRef {
        partition: 7,
        id: 1,
    };
    let b = VertexRef {
        partition: 8,
        id: 1,
    };
    let other = VertexRef {
        partition: 7,
        id: 2,
    };
    for (i, v) in [a, b, other].into_iter().enumerate() {
        let cut = graph.snapshot(Some(i as u64), limit(), BUDGET).await?;
        publish(
            &graph,
            cut.prepare_vertex(v.partition, &velagraph::Vertex::new(v.id))?,
            i as u64 + 1,
        )
        .await?;
    }
    let make_edge = |id, from, to, label: &str| CrossEdge {
        id,
        from,
        to,
        label: label.into(),
        properties: BTreeMap::new(),
    };
    let loop_edge = make_edge(12, b, b, "loop");
    for (i, edge) in [
        make_edge(10, a, b, "forward"),
        make_edge(10, b, a, "reverse"),
        make_edge(11, a, other, "local"),
        loop_edge.clone(),
    ]
    .into_iter()
    .enumerate()
    {
        let cut = graph.snapshot(Some(3 + i as u64), limit(), BUDGET).await?;
        publish(&graph, cut.prepare_edge(&edge)?, 4 + i as u64).await?;
    }
    let old = graph.snapshot(Some(7), limit(), BUDGET).await?;
    let report = old.audit_adjacency(limits)?;
    assert_eq!(
        (
            report.version,
            report.vertices,
            report.live_edges,
            report.tombstones,
            report.outgoing,
            report.incoming,
            report.pages
        ),
        (7, 3, 4, 0, 4, 4, 15)
    );
    assert_eq!(
        report
            .shards
            .iter()
            .map(|r| (r.shard, r.epoch))
            .collect::<Vec<_>>(),
        [(7, 1), (8, 1)]
    );
    assert_eq!(
        old.audit_adjacency(AuditLimits {
            rows: 15,
            bytes: report.bytes,
            ..limits
        })?,
        report
    );
    for low in [
        AuditLimits { rows: 14, ..limits },
        AuditLimits {
            bytes: report.bytes - 1,
            ..limits
        },
    ] {
        assert!(matches!(old.audit_adjacency(low), Err(AuditError::Budget)));
    }
    let proof = c.terminal(&authority(), 1, 7).await?;
    let raw = d.read_terminal(&target(8), limit(), &proof).await?;
    let key = |needle: &[u8]| -> anyhow::Result<Vec<u8>> {
        let keys: Vec<_> = raw
            .entries
            .keys()
            .filter(|k| k.windows(needle.len()).any(|p| p == needle))
            .collect();
        anyhow::ensure!(keys.len() == 1, "fixture expected one matching raw key");
        Ok(keys[0].clone())
    };
    let reverse = key(b"/forward/")?;
    let loop_out = raw
        .entries
        .keys()
        .find(|k| k.windows(5).any(|p| p == b"/out/") && k.windows(6).any(|p| p == b"/loop/"))
        .context("self-loop index")?
        .clone();
    publish(&graph, old.prepare_edge_delete(loop_edge.identity())?, 8).await?;
    let current = graph.snapshot(Some(8), limit(), BUDGET).await?;
    let now = current.audit_adjacency(limits)?;
    assert_eq!(
        (
            now.version,
            now.vertices,
            now.live_edges,
            now.tombstones,
            now.incoming,
            now.outgoing,
            now.pages
        ),
        (8, 3, 3, 1, 3, 3, 13)
    );
    assert_eq!(old.audit_adjacency(limits)?, report);
    println!("healthy old={report:?} after_self_loop_delete={now:?}");

    let nodes = [c, s, d];
    change_fixture(nodes, 8, vec![WriteOp::delete(&reverse)]).await?;
    let damaged = graph.snapshot(Some(9), limit(), BUDGET).await?;
    assert!(matches!(
        damaged.audit_adjacency(limits),
        Err(AuditError::MissingIndex(8))
    ));
    assert_eq!(current.audit_adjacency(limits)?, now);
    let mut orphan = reverse.clone();
    let start = orphan
        .windows(4)
        .position(|p| p == b"/in/")
        .context("reverse index")?
        + 4;
    orphan[start..start + 8].copy_from_slice(&999_u64.to_be_bytes());
    change_fixture(
        nodes,
        9,
        vec![WriteOp::put(&reverse, []), WriteOp::put(&orphan, [])],
    )
    .await?;
    let snap = graph.snapshot(Some(10), limit(), BUDGET).await?;
    assert!(matches!(
        snap.audit_adjacency(limits),
        Err(AuditError::UnexpectedIndex(8))
    ));
    change_fixture(
        nodes,
        10,
        vec![WriteOp::delete(&orphan), WriteOp::put(&loop_out, [])],
    )
    .await?;
    let snap = graph.snapshot(Some(11), limit(), BUDGET).await?;
    assert!(matches!(
        snap.audit_adjacency(limits),
        Err(AuditError::UnexpectedIndex(8))
    ));
    change_fixture(
        nodes,
        11,
        vec![WriteOp::delete(&loop_out), WriteOp::put(&reverse, [1])],
    )
    .await?;
    let snap = graph.snapshot(Some(12), limit(), BUDGET).await?;
    assert!(matches!(
        snap.audit_adjacency(limits),
        Err(AuditError::Record { shard: 8, .. })
    ));
    let vertex = key(b"/vertex/")?;
    change_fixture(
        nodes,
        12,
        vec![WriteOp::put(&reverse, []), WriteOp::delete(vertex)],
    )
    .await?;
    let snap = graph.snapshot(Some(13), limit(), BUDGET).await?;
    assert!(matches!(snap.audit_adjacency(limits),Err(AuditError::MissingEndpoint(v)) if v==b));
    // Restore the endpoint, then replace the correct index with a wrong-label
    // key. Even though both index counts match, the actual sets differ.
    let vertex = key(b"/vertex/")?;
    let mut wrong_label = reverse.clone();
    let at = wrong_label
        .windows(9)
        .position(|p| p == b"/forward/")
        .context("edge label")?;
    wrong_label[at + 1] = b'z';
    change_fixture(
        nodes,
        13,
        vec![
            WriteOp::put(&vertex, &raw.entries[&vertex]),
            WriteOp::delete(&reverse),
            WriteOp::put(&wrong_label, []),
        ],
    )
    .await?;
    let snap = graph.snapshot(Some(14), limit(), BUDGET).await?;
    assert!(matches!(
        snap.audit_adjacency(limits),
        Err(AuditError::MissingIndex(8))
    ));
    // An otherwise byte-perfect index in the wrong physical shard fails its owner check.
    let source_raw = s.read_terminal(&target(7), limit(), &proof).await?;
    let misplaced = source_raw
        .entries
        .keys()
        .find(|k| k.windows(9).any(|p| p == b"/forward/"))
        .context("source index")?;
    change_fixture(
        nodes,
        14,
        vec![
            WriteOp::delete(wrong_label),
            WriteOp::put(&reverse, []),
            WriteOp::put(misplaced, []),
        ],
    )
    .await?;
    let snap = graph.snapshot(Some(15), limit(), BUDGET).await?;
    assert!(matches!(
        snap.audit_adjacency(limits),
        Err(AuditError::Record { shard: 8, .. })
    ));
    let expiring = graph
        .snapshot(Some(8), limit(), Duration::from_secs(1))
        .await?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(matches!(
        expiring.audit_adjacency(limits),
        Err(AuditError::Snapshot(d2_raft::cohort_reads::Error::Expired))
    ));
    dest.stop()?;
    assert!(graph.snapshot(Some(8), limit(), BUDGET).await.is_err());
    println!("rejected: missing reverse, orphan under absent vertex, tombstone residue, malformed value, missing endpoint, wrong label, wrong physical owner, expired cut, unavailable member; V7/V8 remained pinned");
    Ok(())
}
