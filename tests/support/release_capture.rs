//! A release in progress must describe its own capture across a live switch.
use super::{Operation, Probe, LARGE_PAYLOAD, PROBE, PROBE_TIMEOUT};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::sync_channel,
    Arc,
};
use velagraph::{
    CancellationToken, Edge, Error, ExecutionControl, IncrementalGraph, IncrementalLimits,
    IncrementalMode, IncrementalMutation, IncrementalReadView, Value, Vertex,
};

fn control() -> ExecutionControl {
    ExecutionControl::new(CancellationToken::default(), PROBE_TIMEOUT * 10).unwrap()
}

fn check(view: &IncrementalReadView<'_>, sequence: u64) {
    let (identity, cut, target, rank) = match sequence {
        0 => ("g3", b"cut42", 2, 10),
        1 => ("g4", b"cut43", 3, 20),
        2 => ("g4", b"cut44", 4, 30),
        _ => unreachable!(),
    };
    let token = view.token();
    assert_eq!(
        (token.identity.as_str(), token.sequence),
        (identity, sequence)
    );
    assert_eq!(view.metadata(), cut);
    let mut vertices: Vec<_> = (1..=4).map(Vertex::new).collect();
    vertices[0]
        .properties
        .insert("rank".into(), Value::Integer(rank));
    if sequence == 0 {
        vertices[0]
            .properties
            .insert("payload".into(), Value::Text("x".repeat(LARGE_PAYLOAD)));
    }
    // Avoid dumping the large synthetic payload on a failure.
    assert!(view.vertices().eq(vertices.iter()));
    let edge = Edge::new(10, 1, target, "LINK");
    assert!(view.edges().eq([&edge]));
    for vertex in vertices {
        for (incoming, endpoint) in [(false, 1), (true, target)] {
            assert!(view
                .adjacent(vertex.id, incoming)
                .unwrap()
                .eq((vertex.id == endpoint).then_some(&edge)));
        }
    }
}

#[test]
fn checkpoint_capture_spans_activation_and_a_new_write() {
    for publish_new_first in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let build = |identity, rank, target, cut: &[u8]| {
            let mut first = Vertex::new(1);
            first.properties.insert("rank".into(), Value::Integer(rank));
            if identity == "g3" {
                first
                    .properties
                    .insert("payload".into(), Value::Text("x".repeat(LARGE_PAYLOAD)));
            }
            IncrementalGraph::from_records(
                identity,
                IncrementalMode::Cow,
                IncrementalLimits::default(),
                vec![first, Vertex::new(2), Vertex::new(3), Vertex::new(4)],
                vec![Edge::new(10, 1, target, "LINK")],
                cut.to_vec(),
            )
            .unwrap()
        };
        let live = build("g3", 10, 2, b"cut42");
        let staged = build("g4", 20, 3, b"cut43");
        let old = live.read().unwrap();
        let restore = |release: &velagraph::IncrementalCheckpointRelease| {
            IncrementalGraph::restore_checkpoint_release(
                root,
                release,
                IncrementalMode::Cow,
                IncrementalLimits::default(),
                &control(),
            )
            .unwrap()
        };

        let (ready, captured) = sync_channel(1);
        let (resume, done) = sync_channel(1);
        let acknowledged = Arc::new(AtomicBool::new(false));
        let (slow, fast, middle) = std::thread::scope(|scope| {
            let graph = &live;
            let completed = acknowledged.clone();
            let exporter = scope.spawn(move || {
                // Only the old payload needs a buffer this large. The checkpoint
                // encoder has already acquired its read view at this point.
                PROBE.with(|p| {
                    *p.borrow_mut() = Some(Probe {
                        operation: Operation::Allocate,
                        minimum: LARGE_PAYLOAD,
                        ready,
                        reader_done: done,
                        reader_completed: completed,
                        next: None,
                    })
                });
                let result = graph.publish_checkpoint_release(root, None, &control());
                PROBE.with(|p| *p.borrow_mut() = None);
                result
            });
            captured.recv_timeout(PROBE_TIMEOUT * 2).unwrap();
            let token = live.activate_snapshot(&old.token(), staged).unwrap();
            let middle = live.read().unwrap();
            check(&middle, 1);
            let mut updated = Vertex::new(1);
            updated.properties.insert("rank".into(), Value::Integer(30));
            live.apply(
                &token,
                &[
                    IncrementalMutation::PutVertex(updated),
                    IncrementalMutation::PutEdge(Edge::new(10, 1, 4, "LINK")),
                ],
                b"cut44",
            )
            .unwrap();
            check(&live.read().unwrap(), 2);
            assert_eq!(
                IncrementalGraph::current_checkpoint_release(root).unwrap(),
                None
            );
            let fast = publish_new_first.then(|| {
                let published = live
                    .publish_checkpoint_release(root, None, &control())
                    .unwrap();
                assert_eq!(
                    IncrementalGraph::current_checkpoint_release(root)
                        .unwrap()
                        .as_ref(),
                    Some(&published)
                );
                published
            });
            resume.send(()).unwrap();
            (exporter.join().unwrap(), fast, middle)
        });
        assert!(acknowledged.load(Ordering::Acquire));

        let current = || {
            IncrementalGraph::current_checkpoint_release(root)
                .unwrap()
                .unwrap()
        };
        let latest = if let Some(winner) = fast {
            assert!(matches!(slow, Err(Error::TransactionConflict)));
            eprintln!("late export rejected with TransactionConflict");
            assert_eq!(winner.serial, 1);
            winner
        } else {
            let earlier = slow.unwrap();
            assert_eq!(current(), earlier);
            assert_eq!(earlier.serial, 1);
            assert_eq!(earlier.receipt.token, old.token());
            let next = live
                .publish_checkpoint_release(root, Some(&earlier), &control())
                .unwrap();
            assert_eq!(next.serial, 2);
            check(&restore(&earlier).read().unwrap(), 0);
            eprintln!(
                "prior receipt reopened after replacement: {:?}",
                earlier.receipt.token
            );
            next
        };
        assert_eq!(current(), latest);
        assert_eq!(latest.receipt.token, live.token().unwrap());
        check(&restore(&latest).read().unwrap(), 2);
        check(&old, 0);
        check(&middle, 1);
        check(&live.read().unwrap(), 2);
        eprintln!(
            "new_first={publish_new_first} CURRENT={} restored={:?} pinned={:?},{:?} all rows and both indexes verified",
            latest.serial, latest.receipt.token, old.token(), middle.token()
        );
    }
}
