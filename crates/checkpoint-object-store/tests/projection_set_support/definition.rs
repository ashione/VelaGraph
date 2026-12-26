use super::*;
use std::sync::atomic::Ordering;

// A synthetic adapter owns these semantics. Field order and scan page size
// do not affect the rows. The row key, filters and label mapping do.
fn definition(
    key: &str,
    labels: &[&str],
    filter: Option<&str>,
    _page_size: usize,
) -> ProjectionDefinitionDigest {
    let fields: std::collections::BTreeSet<_> = labels.iter().copied().collect();
    let bytes = serde_json::to_vec(&("example-v1", key, fields, filter.unwrap_or(""))).unwrap();
    ProjectionDefinitionDigest::from_canonical(&bytes).unwrap()
}

fn build_bound(root: &Path, digest: ProjectionDefinitionDigest) {
    for (name, cuts) in roster() {
        let member = root.join(name);
        fs::create_dir_all(&member).unwrap();
        let mut b =
            ReplayBuilder::create_with_definition(&member.join("work"), &cuts, true, digest)
                .unwrap();
        for pos in cuts {
            if pos.partition.pair != 2 {
                b.append(pos.partition, &[row(0, 0)], &control()).unwrap();
            }
            b.finish_partition(pos.partition).unwrap();
        }
        b.checkpoint(&member.join("db")).unwrap();
    }
}

#[tokio::test]
async fn definition_pinned_from_build_to_restore_and_replay() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let original = definition("id", &["a", "b"], None, 32);
    let same = definition("id", &["b", "a"], Some(""), 128);
    assert_eq!(original, same);
    let input = root.join("sealed");
    build_bound(&input, original);
    let meter = Arc::new(Meter::default());
    let store = writer(meter.clone()).with_set_definition(original);
    let plan = roster();
    let receipt = store.upload_set(&input, "bound", &plan).await.unwrap();
    let retry = store
        .resume_upload_set(&input, "bound", &plan)
        .await
        .unwrap();
    assert_eq!(receipt.manifest_sha256, retry.manifest_sha256);

    // Even at the same cut with the exact same row IDs and bytes, a reader
    // with a missing or wrong definition must stop after the set envelope.
    let read = reader(meter.clone(), Limits::default());
    let dst = root.join("restored");
    let before = meter.blob_gets.load(Ordering::Relaxed);
    let keys = meter.get_keys.get_or_init(Default::default);
    let changed = definition("id", &["a", "b"], Some("enabled"), 32);
    let wrong_key = definition("alternate_id", &["a", "b"], None, 32);
    let wrong_labels = definition("id", &["a", "c"], None, 32);
    for wrong_reader in [
        read.clone().with_set_definition(changed),
        read.clone().with_set_definition(wrong_key),
        read.clone().with_set_definition(wrong_labels),
        read.clone(),
    ] {
        assert!(matches!(
            wrong_reader.download_set(&receipt, &plan, &dst).await,
            Err(Error::Invalid(_))
        ));
        let requested = std::mem::take(&mut *keys.lock().unwrap());
        assert_eq!(requested, [object("bound")]);
    }
    assert!(!dst.exists());
    assert_eq!(meter.blob_gets.load(Ordering::Relaxed), before);
    let pinned = read.clone().with_set_definition(same);
    pinned.download_set(&receipt, &plan, &dst).await.unwrap();
    assert_eq!(
        pinned
            .verify_restored_set(&receipt, &plan, &dst)
            .await
            .unwrap()
            .members,
        2
    );
    assert!(read
        .with_set_definition(changed)
        .verify_restored_set(&receipt, &plan, &dst)
        .await
        .is_err());

    let db = dst.join("ready/beta/db");
    let baseline = cut(3);
    assert!(BaselineReader::open(&db, baseline).is_err());
    assert!(BaselineReader::open_with_definition(&db, baseline, changed).is_err());
    let (lineage, position) = BaselineReader::open_with_definition(&db, baseline, original)
        .unwrap()
        .build_position()
        .unwrap();
    assert!(OwnedServingProjection::open_checkpoint(&db, &lineage, position).is_err());
    assert!(OwnedServingProjection::open_checkpoint_with_definition(
        &db, &lineage, position, changed
    )
    .is_err());
    let sealed =
        OwnedServingProjection::open_checkpoint_with_definition(&db, &lineage, position, same)
            .unwrap();
    assert_eq!(
        sealed
            .serving()
            .point(baseline.partition, 1, 0, &control())
            .unwrap()
            .ids,
        Some(children(0, 0))
    );
    drop(sealed);

    assert!(ReplayReplica::open(&db, false).is_err());
    assert!(ReplayReplica::open_with_definition(&db, false, changed).is_err());
    let mut log = Log {
        cuts: vec![baseline],
        suffix: 1,
        gap: false,
    };
    let replica = ReplayReplica::open_with_definition(&db, false, same).unwrap();
    assert!(replica.admit(&mut log, &control()).unwrap().is_none());
    replica
        .apply(&log.next_after(baseline).unwrap().unwrap(), &control())
        .unwrap();
    drop(replica);
    assert!(ReplayReplica::open_with_definition(&db, false, changed).is_err());
    let replica = ReplayReplica::open_with_definition(&db, true, original).unwrap();
    let view = replica.admit(&mut log, &control()).unwrap().unwrap();
    assert_eq!(
        view.point(baseline.partition, 1, 0, &control())
            .unwrap()
            .ids,
        Some(children(0, 1))
    );
}

#[tokio::test]
async fn neither_retry_nor_a_new_envelope_can_relabel_a_baseline() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let meter = Arc::new(Meter::default());
    let digest = definition("key", &["a"], None, 1);
    let other = definition("key", &["b"], None, 1);
    let input = root.join("sealed");
    let legacy = root.join("old");
    let mixed = root.join("different");
    build_bound(&input, digest);
    build_bound(&mixed, other);
    build(&legacy, 1);
    let plan = roster();
    let unbound = writer(meter.clone());
    let bound = writer(meter.clone()).with_set_definition(digest);
    let old = unbound.upload_set(&legacy, "old", &plan).await.unwrap();
    assert!(unbound
        .upload_set(&input, "downgrade", &plan)
        .await
        .is_err());
    assert!(bound.upload_set(&legacy, "upgrade", &plan).await.is_err());
    assert!(bound
        .resume_upload_set(&mixed, "retry", &plan)
        .await
        .is_err());
    let initial = bound.upload_set(&input, "current", &plan).await.unwrap();
    // Even with a matching new native marker, a retry cannot repurpose a generation.
    assert!(writer(meter.clone())
        .with_set_definition(other)
        .resume_upload_set(&mixed, "current", &plan)
        .await
        .is_err());
    let read = reader(meter.clone(), Limits::default());
    read.clone()
        .with_set_definition(digest)
        .download_set(&initial, &plan, &root.join("original"))
        .await
        .unwrap();
    let dst = root.join("rollback");
    assert!(read
        .clone()
        .with_set_definition(digest)
        .download_set(&old, &plan, &dst)
        .await
        .is_err());
    // Replace only the last member with a separately valid build at identical cuts.
    fs::rename(input.join("beta"), root.join("parked")).unwrap();
    fs::rename(mixed.join("beta"), input.join("beta")).unwrap();
    assert!(bound.upload_set(&input, "mixed", &plan).await.is_err());
    for id in ["downgrade", "upgrade", "retry", "mixed"] {
        assert!(matches!(
            meter.head(&object(id)).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
    read.download_set(&old, &plan, &dst).await.unwrap();
    read_checked(&dst.join("ready"), 1, 0, 1);
}

#[tokio::test]
async fn relabeled_envelope_cannot_override_native_definition_on_download() {
    let tmp = tempfile::tempdir().unwrap();
    let meter = Arc::new(Meter::default());
    let digest = definition("id", &["a"], None, 1);
    let changed = definition("id", &["b"], None, 1);
    let input = tmp.path().join("input");
    build_bound(&input, digest);
    let plan = roster();
    let mut receipt = writer(meter.clone())
        .with_set_definition(digest)
        .upload_set(&input, "bound", &plan)
        .await
        .unwrap();
    let key = object("bound");
    let raw = meter.get(&key).await.unwrap().bytes().await.unwrap();
    // Model a publisher issuing a canonical, independently pinned envelope
    // for a new definition while accidentally reusing old member receipts.
    let text = std::str::from_utf8(&raw).unwrap();
    let edited = text
        .replace(
            &serde_json::to_string(&digest).unwrap(),
            &serde_json::to_string(&changed).unwrap(),
        )
        .into_bytes();
    receipt.manifest_sha256 = sha(&edited);
    meter.put(&key, edited.into()).await.unwrap();
    let before = meter.blob_gets.load(Ordering::Relaxed);
    let dst = tmp.path().join("candidate");
    let err = reader(meter.clone(), Limits::default())
        .with_set_definition(changed)
        .download_set(&receipt, &plan, &dst)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Invalid(ref msg) if msg.contains("native baseline verification")));
    assert!(meter.blob_gets.load(Ordering::Relaxed) > before);
    assert!(!dst.join("ready").exists());
}
