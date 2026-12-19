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

#[test]
fn returning_to_the_same_snapshot_does_not_revive_stale_writers() {
    use velagraph::{IncrementalReadView, Value};

    // Two complete local images at the same opaque source marker. Each
    // return to an image restores its original bytes, including sequence 0.
    let build = |name: &str, to| {
        let mut root = Vertex::new(1);
        root.properties
            .insert("image".into(), Value::Text(name.into()));
        let mut edge = Edge::new(10, 1, to, "LINK");
        edge.properties
            .insert("rank".into(), Value::Integer(to as i64));
        IncrementalGraph::from_records(
            name,
            IncrementalMode::Cow,
            IncrementalLimits::default(),
            vec![root, Vertex::new(2), Vertex::new(3)],
            vec![edge],
            b"cut42".to_vec(),
        )
        .unwrap()
    };
    fn check(view: &IncrementalReadView<'_>, name: &str, version: u64, target: u64) {
        let token = view.token();
        assert_eq!((token.identity.as_str(), token.sequence), (name, version));
        assert_eq!(view.metadata(), b"cut42");
        let mut root = Vertex::new(1);
        root.properties
            .insert("image".into(), Value::Text(name.into()));
        assert!(view
            .vertices()
            .eq([&root, &Vertex::new(2), &Vertex::new(3)]));
        let mut link = Edge::new(10, 1, target, "LINK");
        link.properties
            .insert("rank".into(), Value::Integer(target as i64));
        assert!(view.edges().eq([&link]));
        for id in 1..=3 {
            assert!(view
                .adjacent(id, false)
                .unwrap()
                .eq((id == 1).then_some(&link)));
            assert!(view
                .adjacent(id, true)
                .unwrap()
                .eq((id == target).then_some(&link)));
        }
        assert_eq!(
            view.execute_gremlin("g.V(1).out('LINK')").unwrap().rows,
            [GremlinRow::Vertex(target)]
        );
        eprintln!(
            "checked {name} V{version} cut42 LINK 10: 1->{target}, properties and both indexes"
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let control =
        ExecutionControl::new(CancellationToken::default(), Duration::from_secs(30)).unwrap();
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
    let a1 = build("A", 2)
        .publish_checkpoint_release(root, None, &control)
        .unwrap();
    let live = restore(&a1);
    let original = live.read().unwrap();
    let b2 = build("B", 3)
        .publish_checkpoint_release(root, Some(&a1), &control)
        .unwrap();
    let a3 = restore(&a1)
        .publish_checkpoint_release(root, Some(&b2), &control)
        .unwrap();
    assert_eq!((a1.serial, b2.serial, a3.serial), (1, 2, 3));
    assert_eq!(a3.receipt, a1.receipt);
    // The checkpoint receipt repeats but the old predecessor is stale.
    assert!(matches!(
        restore(&b2).publish_checkpoint_release(root, Some(&a1), &control),
        Err(Error::TransactionConflict)
    ));
    assert_eq!(
        IncrementalGraph::current_checkpoint_release(root).unwrap(),
        Some(a3.clone())
    );

    // Restore both stages before opening the transaction. Only the live
    // switches need to fit within its preparation deadline.
    let stage_b = restore(&b2);
    let stage_a = restore(&a3);
    check(&original, "A", 0, 2);
    let mut pending = live.begin().unwrap();
    assert_eq!(pending.token(), original.token());
    assert_eq!(pending.get_edge(10).unwrap().to, 2);
    pending.delete_edge(10).unwrap();
    assert!(pending.get_edge(10).is_none());
    pending.set_metadata(b"stale").unwrap();

    live.activate_snapshot(&original.token(), stage_b).unwrap();
    let middle = live.read().unwrap();
    check(&middle, "B", 1, 3);

    live.activate_snapshot(&middle.token(), stage_a).unwrap();
    let returned = live.read().unwrap();
    check(&returned, "A", 2, 2);

    // All original data and the source marker match again. Only the
    // live sequence distinguishes the two visits to A.
    assert!(matches!(pending.commit(), Err(Error::TransactionConflict)));
    assert!(matches!(
        live.activate_snapshot(&original.token(), restore(&b2)),
        Err(Error::TransactionConflict)
    ));
    check(&live.read().unwrap(), "A", 2, 2);

    eprintln!("A release 3 = release 1 bytes, stale publication, activation and transaction all conflicted");

    // A new explicit selection of B is valid. Only its own retry is idempotent.
    let publish_b = |parent| restore(&b2).publish_checkpoint_release(root, Some(parent), &control);
    let b4 = publish_b(&a3).unwrap();
    assert_eq!(b4.serial, 4);
    assert_eq!(b4.receipt, b2.receipt);
    assert_eq!(
        IncrementalGraph::current_checkpoint_release(root)
            .unwrap()
            .as_ref(),
        Some(&b4)
    );
    assert_eq!(publish_b(&a3).unwrap(), b4);
    assert!(matches!(publish_b(&a1), Err(Error::TransactionConflict)));
    assert_eq!(
        IncrementalGraph::current_checkpoint_release(root).unwrap(),
        Some(b4.clone())
    );
    check(&live.read().unwrap(), "A", 2, 2);
    live.activate_snapshot(&returned.token(), restore(&b4))
        .unwrap();
    eprintln!("B release 4 = release 2 bytes, only release 3 is a valid retry predecessor");
    check(&live.read().unwrap(), "B", 3, 3);
    check(&original, "A", 0, 2);
    check(&middle, "B", 1, 3);
    check(&returned, "A", 2, 2);
}
