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

#[test]
fn verified_release_cannot_resurrect_a_delete_with_unchanged_metadata() {
    use std::sync::mpsc::sync_channel;
    use velagraph::{IncrementalReadView, Value};

    const MARKER: &[u8] = b"source=42";
    const WAIT: Duration = Duration::from_secs(30);

    fn check(
        view: &IncrementalReadView<'_>,
        identity: &str,
        version: u64,
        vertices: &[Vertex],
        edges: &[Edge],
    ) {
        let token = view.token();
        assert_eq!(
            (token.identity.as_str(), token.sequence),
            (identity, version)
        );
        assert_eq!(view.metadata(), MARKER);
        let rows = view.vertices().collect::<Vec<_>>();
        let records = view.edges().collect::<Vec<_>>();
        assert_eq!(rows, vertices.iter().collect::<Vec<_>>());
        assert_eq!(records, edges.iter().collect::<Vec<_>>());
        for v in vertices {
            for incoming in [false, true] {
                let expected = edges
                    .iter()
                    .filter(|e| (if incoming { e.to } else { e.from }) == v.id);
                assert_eq!(
                    view.adjacent(v.id, incoming).unwrap().collect::<Vec<_>>(),
                    expected.collect::<Vec<_>>()
                );
            }
        }
        eprintln!(
            "{identity} V{version} {} vertices={rows:?} edges={records:?} both indexes checked",
            std::str::from_utf8(view.metadata()).unwrap()
        );
    }

    let initial = [Vertex::new(1), Vertex::new(2), Vertex::new(3)];
    let links = [
        Edge::new(10, 1, 2, "IN"),
        Edge::new(11, 2, 3, "OUT"),
        Edge::new(12, 2, 2, "LOOP"),
        Edge::new(13, 1, 3, "KEEP"),
    ];
    let build = |identity, vertices, edges| {
        IncrementalGraph::from_records(
            identity,
            IncrementalMode::Cow,
            IncrementalLimits::default(),
            vertices,
            edges,
            MARKER.to_vec(),
        )
        .unwrap()
    };
    let live = build("g3", initial.to_vec(), links.to_vec());
    let old = live.read().unwrap();
    let expected = old.token();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let control = || ExecutionControl::new(CancellationToken::default(), WAIT).unwrap();
    let restore = |release| {
        IncrementalGraph::restore_checkpoint_release(
            root,
            release,
            IncrementalMode::Cow,
            IncrementalLimits::default(),
            &control(),
        )
        .unwrap()
    };

    // The full build has a private vertex and two additional edges. One
    // touches the soon-to-be deleted vertex and exists only in the build.
    let mut full = initial.to_vec();
    full.push(Vertex::new(4));
    let mut expanded = links.to_vec();
    expanded.extend([Edge::new(14, 4, 2, "EXTRA"), Edge::new(15, 3, 4, "NEW")]);
    let first = build("g4", full.clone(), expanded.clone())
        .publish_checkpoint_release(root, None, &control())
        .unwrap();

    let mut changed = Vertex::new(3);
    changed.properties.insert("rank".into(), Value::Integer(7));
    let batch = [
        IncrementalMutation::DeleteVertex(2),
        IncrementalMutation::PutVertex(changed.clone()),
    ];
    let after = [Vertex::new(1), changed.clone()];
    let middle = std::thread::scope(|scope| {
        let (ready, verified) = sync_channel(1);
        let (resume, committed) = sync_channel(1);
        let active = &live;
        let release = &first;
        let importer = scope.spawn(move || {
            let stage = restore(release);
            check(&stage.read().unwrap(), "g4", 0, &full, &expanded);
            ready.send(()).unwrap();
            committed.recv_timeout(WAIT).unwrap();
            active.activate_snapshot(&expected, stage)
        });
        verified.recv_timeout(WAIT).unwrap();
        check(&live.read().unwrap(), "g3", 0, &initial, &links);
        let stats = live.apply(&old.token(), &batch, MARKER).unwrap();
        assert_eq!(stats.sequence, 1);
        let pinned = live.read().unwrap();
        check(&pinned, "g3", 1, &after, &links[3..]);
        resume.send(()).unwrap();
        assert!(matches!(
            importer.join().unwrap(),
            Err(Error::TransactionConflict)
        ));
        pinned
    });
    check(&live.read().unwrap(), "g3", 1, &after, &links[3..]);
    assert_eq!(
        IncrementalGraph::current_checkpoint_release(root)
            .unwrap()
            .as_ref(),
        Some(&first)
    );
    eprintln!(
        "verified release 1 -> committed live delete -> stale activation TransactionConflict"
    );

    // Reconcile by replaying the actual batch on the original private image.
    // This must remove edge 14 as well as the three incident live edges.
    let rebuilt = restore(&first);
    rebuilt
        .apply(&rebuilt.token().unwrap(), &batch, MARKER)
        .unwrap();
    let next = rebuilt
        .publish_checkpoint_release(root, Some(&first), &control())
        .unwrap();
    assert_eq!((next.serial, next.receipt.token.sequence), (2, 1));
    assert_eq!(
        IncrementalGraph::current_checkpoint_release(root)
            .unwrap()
            .as_ref(),
        Some(&next)
    );
    check(&live.read().unwrap(), "g3", 1, &after, &links[3..]);
    let installed = live
        .activate_snapshot(&middle.token(), restore(&next))
        .unwrap();
    let fresh = live.read().unwrap();
    assert_eq!(fresh.token(), installed);
    check(
        &fresh,
        "g4",
        2,
        &[Vertex::new(1), changed, Vertex::new(4)],
        &[Edge::new(13, 1, 3, "KEEP"), Edge::new(15, 3, 4, "NEW")],
    );
    check(&middle, "g3", 1, &after, &links[3..]);
    check(&old, "g3", 0, &initial, &links);
}
