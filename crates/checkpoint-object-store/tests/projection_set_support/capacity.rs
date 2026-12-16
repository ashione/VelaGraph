use super::*;

#[cfg(unix)]
#[tokio::test]
async fn aggregate_inventory_preflight_leaves_the_target_free_for_exact_retry() {
    use publisher_exit::{check_ready, plan, seal};
    use std::sync::atomic::Ordering;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let backend = Arc::new(Meter::default());
    let store = writer(backend.clone());
    let old = root.join("old");
    let next = root.join("next");
    fs::create_dir(&old).unwrap();
    fs::create_dir(&next).unwrap();
    seal(&old, 0);
    seal(&next, 10);
    let previous = store.upload_set(&old, "old", &plan(0)).await.unwrap();
    let roster = plan(10);
    let receipt = store.upload_set(&next, "next", &roster).await.unwrap();

    // Count every listed file occurrence, independently of blob deduplication
    // and of the space probe's additional allowance for local manifests.
    let get = async |key: Key| backend.get(&key).await.unwrap().bytes().await.unwrap();
    let set: Value = serde_json::from_slice(&get(object("next")).await).unwrap();
    let mut members = Vec::new();
    let (mut files, mut bytes) = (0, 0);
    for name in roster.keys() {
        let member: Receipt = serde_json::from_value(set["members"][name].clone()).unwrap();
        let key = Key::from(format!(
            "fixture/projections/{}/checkpoint.json",
            member.checkpoint_id
        ));
        let manifest: Value = serde_json::from_slice(&get(key).await).unwrap();
        for file in manifest["files"].as_array().unwrap() {
            files += 1;
            bytes += file["size"].as_u64().unwrap();
        }
        members.push((name, member));
    }
    let exact = Limits {
        files,
        total_bytes: bytes,
        ..Limits::default()
    };
    let preflight = |limits| reader(backend.clone(), limits).with_space_probe(0, |_| Ok(u64::MAX));
    for (case, limits) in [
        (
            "files",
            Limits {
                files: files - 1,
                ..exact.clone()
            },
        ),
        (
            "bytes",
            Limits {
                total_bytes: bytes - 1,
                ..exact.clone()
            },
        ),
    ] {
        let limited = preflight(limits);
        for (name, member) in &members {
            let single = root.join(format!("{case}-{name}"));
            limited.download(member, &single).await.unwrap();
            verify_baseline(&single.join("ready/db"), &roster[*name]).unwrap();
        }

        let dst = root.join(case);
        let gets = backend.counts()[1];
        let blobs = backend.blob_gets.load(Ordering::Relaxed);
        assert!(matches!(
            limited.download_set(&receipt, &roster, &dst).await,
            Err(Error::Limit)
        ));
        let manifests = backend.counts()[1] - gets;
        let blob_gets = backend.blob_gets.load(Ordering::Relaxed) - blobs;
        assert_eq!(manifests, 1 + members.len() as u64);
        assert_eq!(blob_gets, 0);
        assert!(!dst.try_exists().unwrap());

        let prior = root.join(format!("{case}-previous"));
        reader(backend.clone(), Limits::default())
            .download_set(&previous, &plan(0), &prior)
            .await
            .unwrap();
        check_ready(&prior, 0);

        let retry = preflight(exact.clone());
        retry.download_set(&receipt, &roster, &dst).await.unwrap();
        let audit = retry
            .verify_restored_set(&receipt, &roster, &dst)
            .await
            .unwrap();
        assert_eq!((audit.members, audit.files, audit.bytes), (2, files, bytes));
        check_ready(&dst, 10);
        println!(
            "{case} shortfall=1 members_ok=2 set=Limit manifest_gets={manifests} \
             blob_gets={blob_gets} destination=absent retry_files={files} retry_bytes={bytes} \
             old=[13,26,39] new=[23,36,49]"
        );
    }
}

#[tokio::test]
async fn capacity_preflight_charges_all_members_before_any_blob_get() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("input");
    build(&input, 13);
    let backend = Arc::new(Meter::default());
    let store = writer(backend.clone());
    let plan = roster();
    let receipt = store.upload_set(&input, "base", &plan).await.unwrap();
    let set: Value = serde_json::from_slice(
        &backend
            .get(&object("base"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
    )
    .unwrap();
    let read = reader(backend.clone(), Limits::default());
    let mut sizes = vec![];
    for member in set["members"].as_object().unwrap().values() {
        let member: Receipt = serde_json::from_value(member.clone()).unwrap();
        let key = Key::from(format!(
            "fixture/projections/{}/checkpoint.json",
            member.checkpoint_id
        ));
        let inventory: Value =
            serde_json::from_slice(&backend.get(&key).await.unwrap().bytes().await.unwrap())
                .unwrap();
        let payload = inventory["physical_manifest"].as_str().unwrap().len() as u64
            + inventory["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| f["size"].as_u64().unwrap())
                .sum::<u64>();
        read.clone()
            .with_space_probe(128, move |_| Ok(payload + 128))
            .download(&member, &tmp.path().join(&member.checkpoint_id))
            .await
            .unwrap();
        sizes.push(payload);
    }
    let available = *sizes.iter().max().unwrap() + 128;
    let total: u64 = sizes.iter().sum();
    let destination = tmp.path().join("next");
    let before = backend.blob_gets.load(std::sync::atomic::Ordering::Relaxed);
    let parent = tmp.path().to_owned();
    let err = read
        .clone()
        .with_space_probe(128, move |dir| {
            assert_eq!(dir, parent);
            Ok(available)
        })
        .download_set(&receipt, &plan, &destination)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Io(e) if e.kind() == std::io::ErrorKind::StorageFull));
    assert_eq!(
        backend.blob_gets.load(std::sync::atomic::Ordering::Relaxed),
        before
    );
    assert!(!destination.exists());
    read.clone()
        .with_space_probe(128, move |_| Ok(total + 128))
        .download_set(&receipt, &plan, &destination)
        .await
        .unwrap();
    // A check is a sample. Refuse a late filesystem error after payload
    // transfer has started, preserving the independently serving generation.
    let next = tmp.path().join("late-failure");
    *backend.obstruct_during_blob.lock().unwrap() =
        Some(next.join(".pending/alpha/.checkpoint-pending"));
    let failed = read
        .with_space_probe(0, |_| Ok(u64::MAX))
        .download_set(&receipt, &plan, &next)
        .await;
    assert!(matches!(failed, Err(Error::Io(_))));
    assert!(!next.join("ready").exists());
    read_checked(&destination.join("ready"), 13, 0, 2);
}

// Allocated file bytes in these tiny synthetic directories. Count RocksDB
// hard links once; exclude directory metadata and unrelated volume users.
#[cfg(unix)]
fn allocated_files(paths: &[&Path]) -> u64 {
    use std::{collections::HashSet, os::unix::fs::MetadataExt};
    let mut pending = paths.iter().map(|p| p.to_path_buf()).collect::<Vec<_>>();
    let mut seen = HashSet::new();
    let mut bytes = 0;
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let meta = entry.metadata().unwrap();
            if meta.is_dir() {
                pending.push(entry.path());
            } else if seen.insert((meta.dev(), meta.ino())) {
                bytes += meta.blocks() * 512;
            }
        }
    }
    bytes
}

#[cfg(unix)]
#[test]
fn spool_initialization_can_retry_an_empty_directory() {
    use checkpoint_object_store::projection_spool::ProjectionSpool;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("spool");
    let limit = NonZeroUsize::MIN;
    // State after mkdir succeeded and before the ownership marker was created.
    fs::create_dir(&root).unwrap();
    let mut spool = ProjectionSpool::create(&root, limit).unwrap();
    spool.begin("first").unwrap();
    assert!(ProjectionSpool::create(&root, limit).is_err());
    assert!(ProjectionSpool::open(&root, limit).is_err());
    drop(spool);
    let reopened = ProjectionSpool::open(&root, limit).unwrap();
    assert_eq!(reopened.pending().unwrap(), ["first"]);

    let foreign = tmp.path().join("foreign");
    fs::create_dir(&foreign).unwrap();
    fs::write(foreign.join(".retiring"), b"keep").unwrap();
    assert!(ProjectionSpool::create(&foreign, limit).is_err());
    assert!(ProjectionSpool::open(&foreign, limit).is_err());
    assert_eq!(fs::read(foreign.join(".retiring")).unwrap(), b"keep");
    assert_eq!(fs::read_dir(foreign).unwrap().count(), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn spool_requires_the_exact_generation_before_upload() {
    use checkpoint_object_store::projection_spool::ProjectionSpool;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("spool");
    let mut spool = ProjectionSpool::create(&root, NonZeroUsize::MIN).unwrap();
    let sealed = spool.begin("Foo").unwrap();
    build_members(&sealed, 2);
    let backend = Arc::new(Meter::default());
    let store = writer(backend.clone());
    let plan = roster();
    assert!(spool.pending_path("foo").is_err());
    assert!(spool
        .publish(&store, "foo", &plan, async |_| panic!("wrong generation"))
        .await
        .is_err());
    assert!(matches!(
        backend.head(&object("foo")).await,
        Err(object_store::Error::NotFound { .. })
    ));
    assert_eq!(spool.pending().unwrap(), ["Foo"]);
    assert_eq!(spool.pending_path("Foo").unwrap(), sealed);
    let receipt = spool
        .publish(&store, "Foo", &plan, async |_| Ok(()))
        .await
        .unwrap();
    assert_eq!(receipt.checkpoint_id, "Foo");
    assert!(spool.pending().unwrap().is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn bounded_spool_preserves_retries_and_drains_across_reopen() {
    use checkpoint_object_store::projection_spool::ProjectionSpool;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("spool");
    let limit = NonZeroUsize::new(2).unwrap();
    let mut spool = ProjectionSpool::create(&path, limit).unwrap();
    assert!(ProjectionSpool::open(&path, limit).is_err());
    let backend = Arc::new(Meter::default());
    let store = writer(backend.clone());
    let plan = roster();
    let first = spool.begin("first").unwrap();
    build_members(&first, 7);
    *backend.fail_before.lock().unwrap() = Some(object("first"));
    assert!(spool
        .publish(&store, "first", &plan, async |_| panic!(
            "unexpected acknowledgment"
        ))
        .await
        .is_err());
    let second = spool.begin("second").unwrap();
    build_members(&second, 2);
    assert!(matches!(spool.begin("overflow"), Err(Error::Limit)));
    drop(spool);
    let mut spool = ProjectionSpool::open(&path, limit).unwrap();
    assert_eq!(spool.pending().unwrap(), ["first", "second"]);
    *backend.fail_before.lock().unwrap() = None;
    assert!(spool
        .publish(&store, "first", &plan, async |_| Err(Error::Invalid(
            "catalog unavailable".into()
        )))
        .await
        .is_err());
    assert!(first.is_dir());
    let receipt = spool
        .publish(&store, "first", &plan, async |_| Ok(()))
        .await
        .unwrap();
    assert!(!first.exists());
    let dst = tmp.path().join("serving");
    reader(backend.clone(), Limits::default())
        .with_disk_reserve(0)
        .download_set(&receipt, &plan, &dst)
        .await
        .unwrap();

    // Model process death after durable catalog acknowledgment and retirement
    // rename, but before removal of the directory contents.
    store.upload_set(&second, "second", &plan).await.unwrap();
    fs::rename(second, path.join(".retiring")).unwrap();
    drop(spool);
    let mut spool = ProjectionSpool::open(&path, limit).unwrap();
    assert!(!path.join(".retiring").exists());
    let mut serving = dst;
    let mut scale = 7;
    for i in 0..12 {
        let id = format!("round-{i}");
        let volume = rustix::fs::statvfs(tmp.path()).unwrap();
        let free_before = volume.f_bavail * volume.f_frsize;
        let dir = spool.begin(&id).unwrap();
        build_members(&dir, 2);
        assert_eq!(spool.pending().unwrap(), [id.as_str()]);
        let next = tmp.path().join(&id);
        spool
            .publish(&store, &id, &plan, async |receipt| {
                reader(backend.clone(), Limits::default())
                    .with_disk_reserve(0)
                    .download_set(receipt, &plan, &next)
                    .await?;
                Ok(())
            })
            .await
            .unwrap();
        read_checked(&serving.join("ready"), scale, 0, 2);
        read_checked(&next.join("ready"), 2, 0, 2);
        let overlap = allocated_files(&[&serving, &next]);
        assert!(!dir.exists());
        assert!(spool.pending().unwrap().is_empty());
        // The host owns the two reader directories and retires the previous
        // one after its last read; spool cleanup cannot reach either one.
        fs::remove_dir_all(serving).unwrap();
        serving = next;
        scale = 2;
        let remaining = allocated_files(&[&serving]);
        assert!(remaining < overlap);
        println!("{id} free_before={free_before} overlap_bytes={overlap} retained_bytes={remaining} pending=0");
    }
    read_checked(&serving.join("ready"), 2, 0, 2);
}

#[cfg(unix)]
#[tokio::test]
async fn rebuild_budget_refusal_preserves_admitted_reads_and_retry() {
    use checkpoint_object_store::projection_spool::ProjectionSpool;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("spool");
    let mut spool = ProjectionSpool::create(&root, NonZeroUsize::MIN).unwrap();
    let objects = tempfile::tempdir().unwrap();
    let backend =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(objects.path()).unwrap());
    let store = ProjectionCheckpointStore::new(
        backend.clone(),
        "fixture".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )
    .unwrap();
    let reader =
        ProjectionCheckpointReader::new(backend, "fixture".into(), Limits::default()).unwrap();
    let plan = roster();
    let first = spool.begin("old").unwrap();
    build_members(&first, 7);
    let receipt = spool
        .publish(&store, "old", &plan, async |_| Ok(()))
        .await
        .unwrap();
    let old = tmp.path().join("old-serving");
    reader.download_set(&receipt, &plan, &old).await.unwrap();
    let (_, replicas) = recover(&old.join("ready"), 0, 2);
    let (alpha, cuts) = &replicas[0];
    let control = control();
    let mut log = Log {
        cuts: cuts.clone(),
        suffix: 0,
        gap: false,
    };
    let pinned = alpha.admit(&mut log, &control).unwrap().unwrap();
    let retained_row = || pinned.point(cut(1).partition, 1, 5, &control).unwrap().ids;
    assert_eq!(retained_row(), Some(children(5, 0)));

    // No large files are allocated. Exercise peak alone, then reserve plus peak.
    for (peak, reserve) in [(u64::MAX, 0), (1, u64::MAX)] {
        let err = spool
            .begin_with_disk_budget("next", peak, reserve)
            .unwrap_err();
        assert!(matches!(err, Error::Io(e) if e.kind()==std::io::ErrorKind::StorageFull));
        assert_eq!(retained_row(), Some(children(5, 0)));
        assert!(!root.join("pending-next").exists());
    }
    drop(spool);
    let mut spool = ProjectionSpool::open(&root, NonZeroUsize::MIN).unwrap();
    assert!(spool.pending().unwrap().is_empty());
    let next = spool
        .begin_with_disk_budget("next", 1 << 20, 1 << 20)
        .unwrap();
    build_members(&next, 2);
    let receipt = spool
        .publish(&store, "next", &plan, async |_| Ok(()))
        .await
        .unwrap();
    let new = tmp.path().join("next-serving");
    reader.download_set(&receipt, &plan, &new).await.unwrap();
    // The replacement has rows 0..2; the already admitted old handle still has row 5.
    read_checked(&new.join("ready"), 2, 0, 2);
    let (_, fresh) = recover(&new.join("ready"), 0, 2);
    let (alpha, cuts) = &fresh[0];
    let mut log = Log {
        cuts: cuts.clone(),
        suffix: 0,
        gap: false,
    };
    let admitted = alpha.admit(&mut log, &control).unwrap().unwrap();
    assert_eq!(
        admitted
            .point(cut(1).partition, 1, 5, &control)
            .unwrap()
            .ids,
        None
    );
    assert_eq!(retained_row(), Some(children(5, 0)));
    println!("StorageFull twice; reopen pending=0; same ID published; old row 5 {:?}; replacement row 5 absent",retained_row());
}
