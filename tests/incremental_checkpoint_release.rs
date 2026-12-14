use std::time::Duration;
use velagraph::{
    CancellationToken, Edge, Error, ExecutionControl, GremlinRow, IncrementalGraph,
    IncrementalLimits, IncrementalMode, IncrementalMutation, Vertex,
};

fn model(identity: &str, target: u64, cut: &[u8]) -> IncrementalGraph {
    IncrementalGraph::from_records(
        identity,
        IncrementalMode::Cow,
        IncrementalLimits::default(),
        (1..=4).map(Vertex::new).collect(),
        vec![Edge::new(1, 1, target, "LINK")],
        cut.to_vec(),
    )
    .unwrap()
}

#[test]
fn published_release_does_not_bypass_live_source_cut_admission() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let control =
        ExecutionControl::new(CancellationToken::default(), Duration::from_secs(10)).unwrap();
    let active = model("dataset/g3", 2, b"cut42");
    let pinned = active.read().unwrap();
    let old_token = pinned.token();
    let sealed = model("dataset/g4", 2, b"cut42")
        .publish_checkpoint_release(root, None, &control)
        .unwrap();
    active
        .apply(
            &old_token,
            &[IncrementalMutation::PutEdge(Edge::new(1, 1, 3, "LINK"))],
            b"cut43",
        )
        .unwrap();
    let restore = |release| {
        IncrementalGraph::restore_checkpoint_release(
            root,
            release,
            IncrementalMode::Cow,
            IncrementalLimits::default(),
            &control,
        )
        .unwrap()
    };
    assert!(matches!(
        active.activate_snapshot(&old_token, restore(&sealed)),
        Err(Error::TransactionConflict)
    ));
    assert_eq!(active.read().unwrap().metadata(), b"cut43");
    assert_eq!(
        IncrementalGraph::current_checkpoint_release(root).unwrap(),
        Some(sealed.clone())
    );
    let next = model("dataset/g4", 3, b"cut43")
        .publish_checkpoint_release(root, Some(&sealed), &control)
        .unwrap();
    let before = active.token().unwrap();
    let activated = active.activate_snapshot(&before, restore(&next)).unwrap();
    assert_eq!(
        (next.serial, activated.identity.as_str(), activated.sequence),
        (2, "dataset/g4", 2)
    );
    assert_eq!(
        active
            .read()
            .unwrap()
            .execute_gremlin("g.V(1).out('LINK')")
            .unwrap()
            .rows,
        vec![GremlinRow::Vertex(3)]
    );
    assert_eq!(
        pinned.execute_gremlin("g.V(1).out('LINK')").unwrap().rows,
        vec![GremlinRow::Vertex(2)]
    );
    assert_eq!(restore(&sealed).read().unwrap().metadata(), b"cut42");
}
