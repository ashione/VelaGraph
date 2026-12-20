use super::*;
use bytes::Bytes;
use object_store::local::LocalFileSystem;

async fn body(store: &dyn ObjectStore, key: &Key) -> Bytes {
    store.get(key).await.unwrap().bytes().await.unwrap()
}

// Same beta partition, row IDs and source cut. Only row 4 has different children.
fn build_alternate_beta(member: &Path) {
    fs::create_dir(member).unwrap();
    let work = member.join("work");
    let part = cut(3).partition;
    let mut builder = ReplayBuilder::create(&work, &[cut(3)], true).unwrap();
    let data = (0..9)
        .map(|id| row(id, if id == 4 { 100 } else { 0 }))
        .collect::<Vec<_>>();
    builder.append(part, &data, &control()).unwrap();
    builder.finish_partition(part).unwrap();
    builder.checkpoint(&member.join("db")).unwrap();
    drop(builder);
    fs::remove_dir_all(work).unwrap();
}

#[tokio::test]
async fn sealed_retry_rejects_a_different_member_at_the_same_cut() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let bucket = dir.join("objects");
    fs::create_dir(&bucket).unwrap();
    let backend = Arc::new(ObservedStore::new(
        LocalFileSystem::new_with_prefix(&bucket).unwrap(),
    ));
    let read = reader(backend.clone(), Limits::default());
    let plan = roster();
    let previous = dir.join("previous");
    build(&previous, 2);
    let old = writer(backend.clone())
        .upload_set(&previous, "old", &plan)
        .await
        .unwrap();
    let input = dir.join("input");
    build(&input, 5);
    for name in plan.keys() {
        fs::remove_dir_all(input.join(name).join("work")).unwrap();
    }

    // Stop after both member creates, immediately before the set PUT.
    let set = object("pending");
    *backend.fail_before.lock().unwrap() = Some(set.clone());
    let interrupted = writer(backend.clone())
        .upload_set(&input, "pending", &plan)
        .await
        .unwrap_err();
    assert!(
        matches!(interrupted, Error::OutcomeUnknown(ref message) if message.contains("interrupted"))
    );
    *backend.fail_before.lock().unwrap() = None;
    let alpha = member_manifest_key("pending", "alpha");
    let beta = member_manifest_key("pending", "beta");
    let store = backend.as_ref();
    let first = body(store, &alpha).await;
    let second = body(store, &beta).await;
    assert!(matches!(
        store.head(&set).await,
        Err(object_store::Error::NotFound { .. })
    ));

    // Prove that this replacement is independently publishable and readable.
    let parked = dir.join("original-beta");
    let member = input.join("beta");
    fs::rename(&member, &parked).unwrap();
    build_alternate_beta(&member);
    let alternate = writer(backend.clone())
        .upload_set(&input, "alternate", &plan)
        .await
        .unwrap();
    let dst = dir.join("alternate");
    read.download_set(&alternate, &plan, &dst).await.unwrap();
    {
        let part = cut(3).partition;
        let db = ReplayReplica::open(&dst.join("ready/beta/db"), true).unwrap();
        assert_eq!(db.position(part).unwrap(), cut(3));
        let mut log = Log {
            cuts: vec![cut(3)],
            suffix: 0,
            gap: false,
        };
        let handle = db.admit(&mut log, &control()).unwrap().unwrap();
        let ids = handle.point(part, 1, 4, &control()).unwrap().ids;
        assert_eq!(ids, Some(vec![111, 106, 111]));
        eprintln!(
            "alternate beta[4]={ids:?} position={:?}",
            db.position(part).unwrap()
        );
    }

    let proposed = body(store, &member_manifest_key("alternate", "beta")).await;
    assert_ne!(proposed, second);
    let mut retry = ObservedStore::new(LocalFileSystem::new_with_prefix(bucket).unwrap());
    retry.acknowledgment = Some(ambiguous::Observer::record_only(beta.clone()));
    let retry = Arc::new(retry);
    let conflict = writer(retry.clone())
        .resume_upload_set(&input, "pending", &plan)
        .await
        .unwrap_err();
    // Both versions' blobs exist. Check the exact conditional creates, including
    // the proposed beta bytes, before attributing any error to that conflict.
    retry
        .acknowledgment
        .as_ref()
        .unwrap()
        .assert_existing_puts(&[(&alpha, &first), (&beta, &proposed)]);
    // create_verified bounds the existing object's read by the submitted size.
    if second.len() > proposed.len() {
        assert!(matches!(conflict, Error::Limit), "{conflict:?}");
    } else {
        assert!(
            matches!(&conflict, Error::Integrity(key) if key == beta.as_ref()),
            "{conflict:?}"
        );
    }
    assert_eq!(body(store, &alpha).await, first);
    assert_eq!(body(store, &beta).await, second);
    assert!(matches!(
        store.head(&set).await,
        Err(object_store::Error::NotFound { .. })
    ));
    let dst = dir.join("previous-copy");
    read.download_set(&old, &plan, &dst).await.unwrap();
    ambiguous::checked_restore(&dst.join("ready"), 2, 0, 1);
    eprintln!(
        "beta bytes existing={} proposed={} conflict={conflict:?} pending=absent old=readable",
        second.len(),
        proposed.len()
    );

    fs::rename(&member, dir.join("alternate-beta")).unwrap();
    fs::rename(parked, &member).unwrap();
    let resumed = writer(backend.clone())
        .resume_upload_set(&input, "pending", &plan)
        .await
        .unwrap();
    let bytes = body(store, &set).await;
    assert_eq!(resumed.manifest_sha256, sha(&bytes));
    let manifest: Value = serde_json::from_slice(&bytes).unwrap();
    for (name, original) in [("alpha", first), ("beta", second)] {
        assert_eq!(manifest["members"][name]["manifest_sha256"], sha(&original));
    }
    let dst = dir.join("resumed");
    read.download_set(&resumed, &plan, &dst).await.unwrap();
    ambiguous::checked_restore(&dst.join("ready"), 5, 0, 1);
    eprintln!("resumed={resumed:?} original_members=verified");
}
