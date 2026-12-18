//! A private rebuild must resolve both endpoints from its own records.
use super::{Operation, Probe, PROBE, PROBE_TIMEOUT};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::sync_channel,
    Arc,
};
use velagraph::{
    CancellationToken, Edge, Error, ExecutionControl, IncrementalGraph, IncrementalLimits,
    IncrementalMemoryError, IncrementalMode, IncrementalReadView, Value, Vertex,
};

fn check(
    view: &IncrementalReadView<'_>,
    identity: &str,
    version: u64,
    cut: &[u8],
    vertices: &[Vertex],
    edges: &[Edge],
) {
    let token = view.token();
    assert_eq!(
        (token.identity.as_str(), token.sequence),
        (identity, version)
    );
    assert_eq!(view.metadata(), cut);
    assert!(
        view.vertices().eq(vertices),
        "{identity} V{version} vertices"
    );
    assert!(view.edges().eq(edges), "{identity} V{version} edges");
    for v in vertices {
        for incoming in [false, true] {
            let expected = edges
                .iter()
                .filter(|e| (if incoming { e.to } else { e.from }) == v.id);
            assert!(
                view.adjacent(v.id, incoming).unwrap().eq(expected),
                "{identity} V{version} vertex {} incoming={incoming}",
                v.id
            );
        }
    }
}

#[test]
fn live_endpoint_cannot_complete_an_incomplete_import() {
    const PAYLOAD: usize = 256 * 1024;
    let control =
        || ExecutionControl::new(CancellationToken::default(), PROBE_TIMEOUT * 4).unwrap();
    let initial = [Vertex::new(1), Vertex::new(2)];
    let links = [Edge::new(10, 1, 2, "link")];
    let live = IncrementalGraph::from_records(
        "g3",
        IncrementalMode::Cow,
        IncrementalLimits::default(),
        initial.to_vec(),
        links.to_vec(),
        b"cut42".to_vec(),
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let prior = live
        .publish_checkpoint_release(root, None, &control())
        .unwrap();
    let old = live.read().unwrap();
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

    let mut added = Vertex::new(4);
    added.properties.insert("rank".into(), Value::Integer(43));
    let during = [Vertex::new(1), Vertex::new(2), added.clone()];
    let incoming = [Vertex::new(1), Vertex::new(2), Vertex::new(3)];
    let mut last = Edge::new(12, 3, 4, "link");
    last.properties
        .insert("payload".into(), Value::Text("x".repeat(PAYLOAD)));
    let replacement = [links[0].clone(), Edge::new(11, 2, 3, "link"), last];
    let mut edges = replacement.to_vec();
    // Prepare the only large string before arming the thread-local allocator
    // probe. Compaction shrinks it while loading the last edge, before the
    // endpoint check. Neither input collection borrows from the live graph.
    let Some(Value::Text(text)) = edges[2].properties.get_mut("payload") else {
        unreachable!()
    };
    text.reserve_exact(PAYLOAD);
    let vertices = incoming.to_vec();
    let (ready_tx, ready_rx) = sync_channel(1);
    let (done_tx, done_rx) = sync_channel(1);
    let progressed = Arc::new(AtomicBool::new(false));
    let middle = std::thread::scope(|scope| {
        let completed = progressed.clone();
        let importer = scope.spawn(move || {
            PROBE.with(|slot| {
                *slot.borrow_mut() = Some(Probe {
                    operation: Operation::Allocate,
                    minimum: PAYLOAD,
                    ready: ready_tx,
                    reader_done: done_rx,
                    reader_completed: completed,
                    next: None,
                })
            });
            let result = IncrementalGraph::from_records(
                "g4",
                IncrementalMode::Cow,
                IncrementalLimits::default(),
                vertices,
                edges,
                b"cut42".to_vec(),
            );
            PROBE.with(|slot| *slot.borrow_mut() = None);
            result
        });
        ready_rx.recv_timeout(PROBE_TIMEOUT * 2).unwrap();
        check(&live.read().unwrap(), "g3", 0, b"cut42", &initial, &links);
        let mut write = live.begin().unwrap();
        write.put_vertex(added.clone()).unwrap();
        write.set_metadata(b"cut43").unwrap();
        assert_eq!(write.commit().unwrap().sequence, 1);
        let pinned = live.read().unwrap();
        check(&pinned, "g3", 1, b"cut43", &during, &links);
        done_tx.send(()).unwrap();
        assert!(
            matches!(importer.join().unwrap(), Err(Error::IncrementalMemory(reason))
            if matches!(*reason, IncrementalMemoryError::InvalidState(ref s) if s == "restore missing endpoint"))
        );
        assert!(progressed.load(Ordering::Acquire));
        pinned
    });
    check(&live.read().unwrap(), "g3", 1, b"cut43", &during, &links);
    assert_eq!(
        IncrementalGraph::current_checkpoint_release(root)
            .unwrap()
            .as_ref(),
        Some(&prior)
    );
    check(
        &restore(&prior).read().unwrap(),
        "g3",
        0,
        b"cut42",
        &initial,
        &links,
    );
    eprintln!("g3 V0 -> V1 committed vertex 4 during build; g4 missing endpoint rejected; release 1 unchanged");

    // The host explicitly includes the committed vertex in a corrected input.
    let mut complete = incoming.to_vec();
    complete.push(added);
    let retry = IncrementalGraph::from_records(
        "g4",
        IncrementalMode::Cow,
        IncrementalLimits::default(),
        complete.clone(),
        replacement.to_vec(),
        b"cut43".to_vec(),
    )
    .unwrap();
    let next = retry
        .publish_checkpoint_release(root, Some(&prior), &control())
        .unwrap();
    assert_eq!(next.serial, 2);
    assert_eq!(
        IncrementalGraph::current_checkpoint_release(root)
            .unwrap()
            .as_ref(),
        Some(&next)
    );
    let stage = restore(&next);
    check(
        &stage.read().unwrap(),
        "g4",
        0,
        b"cut43",
        &complete,
        &replacement,
    );
    check(&live.read().unwrap(), "g3", 1, b"cut43", &during, &links);
    let installed = live.activate_snapshot(&middle.token(), stage).unwrap();
    assert_eq!(live.token().unwrap(), installed);
    check(
        &live.read().unwrap(),
        "g4",
        2,
        b"cut43",
        &complete,
        &replacement,
    );
    check(&old, "g3", 0, b"cut42", &initial, &links);
    check(&middle, "g3", 1, b"cut43", &during, &links);
    eprintln!("release 2 g4 V0 verified; activated g4 V2 vertices 1..4 edges 10..12; g3 V0/V1 retained; both indexes checked");
}
