use std::time::Duration;
use velagraph::{
    CancellationToken, Edge, Error, ExecutionControl, GremlinRow, IncrementalGraph,
    IncrementalLimits, IncrementalMemoryError, IncrementalMode, IncrementalMutation, Vertex,
};

fn model(identity: &str, edge_target: u64, position: &[u8]) -> IncrementalGraph {
    IncrementalGraph::from_records(
        identity,
        IncrementalMode::Cow,
        IncrementalLimits::default(),
        (1..=4).map(Vertex::new).collect(),
        vec![Edge::new(10, 1, edge_target, "LINK")],
        position.to_vec(),
    )
    .unwrap()
}

fn path(view: &velagraph::IncrementalReadView<'_>) -> Vec<GremlinRow> {
    view.execute_gremlin("g.V(1).out('LINK')").unwrap().rows
}

#[test]
fn exact_artifact_and_live_cut_must_both_match_before_activation() {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("generation-4-at-position-42");
    let other = dir.path().join("different-valid-artifact");
    let reconciled = dir.path().join("generation-4-at-position-43");
    let control =
        ExecutionControl::new(CancellationToken::default(), Duration::from_secs(30)).unwrap();
    let live = model("dataset/generation-3", 2, b"position42");
    let old = live.read().unwrap();
    let expected = old.token();
    let receipt = model("dataset/generation-4", 2, b"position42")
        .checkpoint_with_receipt(&first, &control)
        .unwrap();
    let wrong = model("dataset/generation-4", 4, b"position42")
        .checkpoint_with_receipt(&other, &control)
        .unwrap();
    assert_eq!(
        (receipt.token.clone(), receipt.encoded_bytes),
        (wrong.token, wrong.encoded_bytes)
    );
    let restore = |path, receipt| {
        IncrementalGraph::restore_verified(
            path,
            receipt,
            IncrementalMode::Cow,
            IncrementalLimits::default(),
            &control,
        )
    };
    let wrong = restore(&other, &receipt);
    assert!(matches!(wrong, Err(Error::IncrementalMemory(e))
        if matches!(*e, IncrementalMemoryError::CheckpointReceiptMismatch)));
    assert_eq!(live.token().unwrap(), expected);
    assert_eq!(path(&old), vec![GremlinRow::Vertex(2)]);

    let staged = restore(&first, &receipt).unwrap();
    // A real live write advances the source while the verified private stage
    // is waiting. Matching the old artifact is not authority to replace it.
    live.apply(
        &expected,
        &[IncrementalMutation::PutEdge(Edge::new(10, 1, 3, "LINK"))],
        b"position43",
    )
    .unwrap();
    let current = live.read().unwrap();
    assert_eq!(current.token().sequence, 1);
    assert!(matches!(
        live.activate_snapshot(&expected, staged),
        Err(Error::TransactionConflict)
    ));
    assert_eq!(live.token().unwrap(), current.token());
    assert_eq!(path(&current), vec![GremlinRow::Vertex(3)]);

    // Simulate the source supplying the complete reconciled next-generation
    // data at the newer cut; never just refresh a token for an older build.
    let newer = model("dataset/generation-4", 3, b"position43")
        .checkpoint_with_receipt(&reconciled, &control)
        .unwrap();
    let activate = live
        .activate_snapshot(&current.token(), restore(&reconciled, &newer).unwrap())
        .unwrap();
    assert_eq!(activate.identity, newer.token.identity);
    assert_eq!(activate.sequence, 2);
    let fresh = live.read().unwrap();
    assert_eq!(fresh.token(), activate);
    assert_eq!(fresh.metadata(), b"position43");
    assert_eq!(path(&fresh), vec![GremlinRow::Vertex(3)]);
    assert_eq!(
        fresh.execute_gremlin("g.V(3).in('LINK')").unwrap().rows,
        vec![GremlinRow::Vertex(1)]
    );
    assert_eq!(old.metadata(), b"position42");
    assert_eq!(path(&old), vec![GremlinRow::Vertex(2)]);
    assert_eq!(current.token().identity, "dataset/generation-3");
    eprintln!("verified_activation: wrong-artifact=same-token/same-size refused; verified-old-cut stale-CAS refused; active generation-4/V2 position43; old held generation-3/V0 position42 unchanged");
}
