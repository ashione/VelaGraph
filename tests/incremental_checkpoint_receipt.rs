use sha2::{Digest, Sha256};
use std::{fs, path::Path, time::Duration};
use velagraph::{
    CancellationToken, Edge, Error, ExecutionControl, GremlinRow, IncrementalCheckpointReceipt,
    IncrementalGraph, IncrementalLimits, IncrementalMemoryError, IncrementalMode,
    IncrementalMutation, Value, Vertex,
};

fn control() -> ExecutionControl {
    ExecutionControl::new(CancellationToken::default(), Duration::from_secs(30)).unwrap()
}

fn restore(
    path: &Path,
    receipt: &IncrementalCheckpointReceipt,
) -> velagraph::Result<IncrementalGraph> {
    IncrementalGraph::restore_verified(
        path,
        receipt,
        IncrementalMode::Cow,
        IncrementalLimits::default(),
        &control(),
    )
}

fn mismatch(result: velagraph::Result<IncrementalGraph>) {
    assert!(matches!(result, Err(Error::IncrementalMemory(error))
        if matches!(*error, IncrementalMemoryError::CheckpointReceiptMismatch)));
}

fn model(target: u64) -> IncrementalGraph {
    IncrementalGraph::from_records(
        "dataset-A/generation-4",
        IncrementalMode::Cow,
        IncrementalLimits::default(),
        (1..=3).map(Vertex::new).collect(),
        vec![Edge::new(10, 1, target, "LINK")],
        b"opaque-position-42".to_vec(),
    )
    .unwrap()
}

#[test]
fn receipt_covers_unchanged_golden_bytes() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("golden");
    let mut v = Vertex::new(1);
    v.labels = vec!["A".into()];
    v.properties.insert("score".into(), Value::Integer(7));
    let graph = IncrementalGraph::from_records(
        "format-demo",
        IncrementalMode::Cow,
        IncrementalLimits::default(),
        vec![v],
        vec![],
        vec![1, 2],
    )
    .unwrap();
    let receipt = graph.checkpoint_with_receipt(&p, &control()).unwrap();
    let bytes = fs::read(&p).unwrap();
    assert_eq!(
        bytes,
        include_bytes!("fixtures/incremental_checkpoint_v1.bin")
    );
    assert_eq!(receipt.encoded_bytes, bytes.len() as u64);
    assert_eq!(receipt.sha256, <[u8; 32]>::from(Sha256::digest(&bytes)));
    let encoded = serde_json::to_vec(&receipt).unwrap();
    let decoded: IncrementalCheckpointReceipt = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded, receipt);
    let reopened = restore(&p, &decoded).unwrap();
    let view = reopened.read().unwrap();
    assert_eq!(view.token(), graph.token().unwrap());
    assert_eq!(view.metadata(), &[1, 2]);
    assert_eq!(
        view.execute_gremlin("g.V(1).values('score')").unwrap().rows,
        vec![GremlinRow::Value(Value::Integer(7))]
    );
}

#[test]
fn valid_same_size_same_token_checkpoint_is_not_interchangeable() {
    let d = tempfile::tempdir().unwrap();
    let selected = d.path().join("selected");
    let other = d.path().join("other");
    let live = model(2);
    let pinned = live.read().unwrap();
    let receipt = live.checkpoint_with_receipt(&selected, &control()).unwrap();
    let wrong = model(3)
        .checkpoint_with_receipt(&other, &control())
        .unwrap();
    assert_eq!(receipt.token, wrong.token);
    assert_eq!(receipt.encoded_bytes, wrong.encoded_bytes);
    assert_ne!(receipt.sha256, wrong.sha256);
    mismatch(restore(&other, &receipt));
    assert_eq!(
        pinned.execute_gremlin("g.V(1).out('LINK')").unwrap().rows,
        vec![GremlinRow::Vertex(2)]
    );
    assert_eq!(
        restore(&selected, &receipt)
            .unwrap()
            .read()
            .unwrap()
            .execute_gremlin("g.V(2).in('LINK')")
            .unwrap()
            .rows,
        vec![GremlinRow::Vertex(1)]
    );
    assert_eq!(
        restore(&other, &wrong)
            .unwrap()
            .read()
            .unwrap()
            .execute_gremlin("g.V(1).out('LINK')")
            .unwrap()
            .rows,
        vec![GremlinRow::Vertex(3)]
    );
}

#[test]
fn bounded_restore_rejects_wrong_receipt_fields_truncation_and_cancellation() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("complete");
    let graph = model(2);
    let receipt = graph.checkpoint_with_receipt(&p, &control()).unwrap();
    for wrong in [
        IncrementalCheckpointReceipt {
            encoded_bytes: receipt.encoded_bytes + 1,
            ..receipt.clone()
        },
        IncrementalCheckpointReceipt {
            token: velagraph::IncrementalToken {
                identity: "dataset-A/generation-5".into(),
                ..receipt.token.clone()
            },
            ..receipt.clone()
        },
        IncrementalCheckpointReceipt {
            token: velagraph::IncrementalToken {
                sequence: receipt.token.sequence + 1,
                ..receipt.token.clone()
            },
            ..receipt.clone()
        },
    ] {
        mismatch(restore(&p, &wrong));
    }
    let bytes = fs::read(&p).unwrap();
    let partial = d.path().join("interrupted");
    fs::write(&partial, &bytes[..bytes.len() - 1]).unwrap();
    assert!(restore(&partial, &receipt).is_err());

    let token = CancellationToken::default();
    let cancelled = ExecutionControl::new(token.clone(), Duration::from_secs(30)).unwrap();
    token.cancel();
    assert!(matches!(
        IncrementalGraph::restore_verified(
            &p,
            &receipt,
            IncrementalMode::Cow,
            IncrementalLimits::default(),
            &cancelled
        ),
        Err(Error::ExecutionCancelled)
    ));
    assert!(matches!(
        graph.checkpoint_with_receipt(&p, &cancelled),
        Err(Error::ExecutionCancelled)
    ));
    assert_eq!(fs::read(&p).unwrap(), bytes);
    assert!(IncrementalGraph::restore_verified(
        &p,
        &receipt,
        IncrementalMode::Cow,
        IncrementalLimits {
            max_records: 1,
            ..IncrementalLimits::default()
        },
        &control()
    )
    .is_err());
}

#[test]
fn replacement_fences_old_receipt_but_not_pinned_reader() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("current");
    let graph = model(2);
    let pinned = graph.read().unwrap();
    let old = graph.checkpoint_with_receipt(&p, &control()).unwrap();
    graph
        .apply(
            &old.token,
            &[IncrementalMutation::PutEdge(Edge::new(10, 1, 3, "LINK"))],
            b"opaque-position-43",
        )
        .unwrap();
    let new = graph.checkpoint_with_receipt(&p, &control()).unwrap();
    assert_eq!(new.token.sequence, old.token.sequence + 1);
    assert_ne!(old.sha256, new.sha256);
    mismatch(restore(&p, &old));
    let stage = restore(&p, &new).unwrap();
    let view = stage.read().unwrap();
    assert_eq!(view.token(), new.token);
    assert_eq!(view.metadata(), b"opaque-position-43");
    assert_eq!(
        view.execute_gremlin("g.V(1).out('LINK')").unwrap().rows,
        vec![GremlinRow::Vertex(3)]
    );
    assert_eq!(pinned.token(), old.token);
    assert_eq!(pinned.metadata(), b"opaque-position-42");
    assert_eq!(
        pinned.execute_gremlin("g.V(1).out('LINK')").unwrap().rows,
        vec![GremlinRow::Vertex(2)]
    );
}

#[test]
fn multi_chunk_receipt_matches_bytes_without_changing_legacy_restore() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("larger");
    let vertices = (1..=192)
        .map(|id| {
            let mut vertex = Vertex::new(id);
            vertex
                .properties
                .insert("payload".into(), Value::Text("x".repeat(768)));
            vertex
        })
        .collect();
    let graph = IncrementalGraph::from_records(
        "larger",
        IncrementalMode::Cow,
        IncrementalLimits::default(),
        vertices,
        vec![],
        vec![],
    )
    .unwrap();
    let receipt = graph.checkpoint_with_receipt(&p, &control()).unwrap();
    let bytes = fs::read(&p).unwrap();
    assert!(bytes.len() > 2 * 64 * 1024);
    assert_eq!(receipt.sha256, <[u8; 32]>::from(Sha256::digest(bytes)));
    assert_eq!(
        restore(&p, &receipt)
            .unwrap()
            .read()
            .unwrap()
            .vertices()
            .count(),
        192
    );
    let legacy = IncrementalGraph::restore(
        &p,
        "larger",
        IncrementalMode::Locked,
        IncrementalLimits::default(),
    )
    .unwrap();
    assert_eq!(legacy.token().unwrap(), receipt.token);
}
