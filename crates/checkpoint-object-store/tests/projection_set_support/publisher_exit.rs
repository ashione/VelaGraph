//! Abrupt publisher exit immediately before the immutable set object is created.
use super::*;
use object_store::{local::LocalFileSystem, PutPayload};
use std::{
    collections::BTreeSet,
    os::unix::process::ExitStatusExt,
    path::PathBuf,
    process::{Child, Command},
    sync::atomic::{AtomicU64, Ordering},
};

const ROOT: &str = "VELAGRAPH_SET_EXIT_ROOT";
const PHASE: &str = "VELAGRAPH_SET_EXIT_PHASE";
static BLOB_PUTS: AtomicU64 = AtomicU64::new(0);
static BLOB_BYTES: AtomicU64 = AtomicU64::new(0);

pub(super) fn plan(delta: u64) -> Roster {
    let mut plan = roster();
    for position in plan.values_mut().flatten() {
        position.offset += delta;
    }
    plan
}

pub(super) fn seal(dir: &Path, delta: u64) {
    let source = dir.join("builder");
    fs::create_dir(&source).unwrap();
    for (name, cuts) in plan(delta) {
        let mut builder = ReplayBuilder::create(&source.join(&name), &cuts, true).unwrap();
        for pos in &cuts {
            if pos.partition.pair != 2 {
                builder
                    .append(pos.partition, &[row(0, delta), row(2, delta)], &control())
                    .unwrap();
            }
            builder.finish_partition(pos.partition).unwrap();
        }
        let member = dir.join(name);
        fs::create_dir(&member).unwrap();
        builder.checkpoint(&member.join("db")).unwrap();
    }
    fs::remove_dir_all(source).unwrap();
}

async fn restore(reader: &ProjectionCheckpointReader, root: &Path, receipt: &Receipt, delta: u64) {
    let plan = plan(delta);
    reader.download_set(receipt, &plan, root).await.unwrap();
    check_ready(root, delta);
}

pub(super) fn check_ready(root: &Path, delta: u64) {
    for (name, cuts) in plan(delta) {
        let replica = ReplayReplica::open(&root.join("ready").join(name).join("db"), true).unwrap();
        let mut log = Log {
            cuts: cuts.clone(),
            suffix: 0,
            gap: false,
        };
        let handle = replica.admit(&mut log, &control()).unwrap().unwrap();
        for pos in cuts {
            assert_eq!(replica.position(pos.partition).unwrap(), pos);
            let ids = handle
                .scan_row_ids(pos.partition, None, 8, &control())
                .unwrap();
            assert!(ids.next.is_none());
            let expected: &[u64] = if pos.partition.pair == 2 {
                &[]
            } else {
                &[0, 2]
            };
            assert_eq!(ids.ids, expected);
            for &id in expected {
                assert_eq!(
                    handle.point(pos.partition, 3, id, &control()).unwrap().ids,
                    Some(vec![])
                );
                assert_eq!(
                    handle.point(pos.partition, 1, id, &control()).unwrap().ids,
                    Some(children(id, delta))
                );
            }
            assert_eq!(
                handle.point(pos.partition, 1, 1, &control()).unwrap().ids,
                None
            );
        }
    }
}

fn observe(key: &Key, payload: &PutPayload) {
    if key.as_ref().contains("/blobs/") {
        BLOB_PUTS.fetch_add(1, Ordering::Relaxed);
        BLOB_BYTES.fetch_add(payload.content_length() as u64, Ordering::Relaxed);
    }
    if *key == object("next") && std::env::var(PHASE).unwrap() == "interrupt" {
        let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
        let bytes: bytes::Bytes = payload.clone().into();
        // The sidecar records the actual proposed manifest. The underlying
        // file backend never receives this final PUT before the parent kills us.
        fs::write(root.join("proposed.tmp"), bytes).unwrap();
        fs::rename(root.join("proposed.tmp"), root.join("proposed.json")).unwrap();
        std::thread::sleep(Duration::from_secs(45));
        panic!("supervising process did not terminate publisher");
    }
}

#[tokio::test]
#[ignore = "independent publisher/recovery process entrypoint"]
async fn worker() {
    let Some(root) = std::env::var_os(ROOT).map(PathBuf::from) else {
        return;
    };
    let backend = Arc::new(store::ObservedStore::observing(
        LocalFileSystem::new_with_prefix(root.join("objects")).unwrap(),
        observe,
    ));
    let store = ProjectionCheckpointStore::new(
        backend.clone(),
        "fixture".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )
    .unwrap();
    let reader =
        ProjectionCheckpointReader::new(backend.clone(), "fixture".into(), Limits::default())
            .unwrap();
    let sealed = root.join("next");
    if std::env::var(PHASE).unwrap() == "interrupt" {
        store.upload_set(&sealed, "next", &plan(10)).await.unwrap();
        panic!("publisher passed the final PUT barrier");
    }
    let old: Receipt =
        serde_json::from_slice(&fs::read(root.join("old-receipt")).unwrap()).unwrap();
    let proposed = fs::read(root.join("proposed.json")).unwrap();
    let draft: Value = serde_json::from_slice(&proposed).unwrap();
    let next = Receipt {
        checkpoint_id: "next".into(),
        manifest_sha256: sha(&proposed),
    };
    for name in ["alpha", "beta"] {
        let id = sha(format!("projection-set-v1/next/{name}").as_bytes());
        let key = Key::from(format!("fixture/projections/{id}/checkpoint.json"));
        let member = backend.get(&key).await.unwrap().bytes().await.unwrap();
        assert_eq!(draft["members"][name]["checkpoint_id"], id);
        assert_eq!(draft["members"][name]["manifest_sha256"], sha(&member));
    }
    let absent = root.join("unpublished");
    assert!(matches!(
        reader.download_set(&next, &plan(10), &absent).await,
        Err(Error::Store(object_store::Error::NotFound { .. }))
    ));
    assert!(!absent.exists());
    eprintln!("io_phase old-before");
    backend.trace_io.store(true, Ordering::Relaxed);
    restore(&reader, &root.join("old-before"), &old, 0).await;
    backend.trace_io.store(false, Ordering::Relaxed);
    assert!(!sealed.join("builder").exists());
    let damaged = std::env::var(PHASE).unwrap() == "repair";
    if damaged {
        // The supervisor chose a blob absent from the old set. The damaged
        // object still has the correct key and length and both manifests exist.
        let digest = fs::read_to_string(root.join("damaged-digest")).unwrap();
        let expected_key = format!("fixture/blobs/{digest}");
        let blob = root.join("objects").join(&expected_key);
        assert_ne!(sha(&fs::read(&blob).unwrap()), digest);
        eprintln!("io_phase corrupt-publication");
        backend.trace_io.store(true, Ordering::Relaxed);
        let error = store
            .upload_set(&sealed, "next", &plan(10))
            .await
            .unwrap_err();
        backend.trace_io.store(false, Ordering::Relaxed);
        assert!(matches!(error, Error::Integrity(key) if key == expected_key));
        assert!(matches!(
            backend.head(&object("next")).await,
            Err(object_store::Error::NotFound { .. })
        ));
        fs::remove_file(blob).unwrap();
        eprintln!(
            "rejected same-length corrupt blob {digest}; retry from sealed input with blob missing"
        );
    }
    eprintln!("io_phase resume-publication");
    let before = backend.counts();
    let blob_puts = BLOB_PUTS.load(Ordering::Relaxed);
    let blob_bytes = BLOB_BYTES.load(Ordering::Relaxed);
    backend.trace_io.store(true, Ordering::Relaxed);
    let resumed = store.upload_set(&sealed, "next", &plan(10)).await.unwrap();
    backend.trace_io.store(false, Ordering::Relaxed);
    let after = backend.counts();
    let [puts, gets, upload, download] = std::array::from_fn(|i| after[i] - before[i]);
    assert_eq!(resumed.checkpoint_id, next.checkpoint_id);
    assert_eq!(resumed.manifest_sha256, next.manifest_sha256);
    let attempts = BLOB_PUTS.load(Ordering::Relaxed) - blob_puts;
    let bytes = BLOB_BYTES.load(Ordering::Relaxed) - blob_bytes;
    // Retransmission is measured, not required. Avoid making redundant PUTs a contract.
    let created = backend.created_blobs.load(Ordering::Relaxed);
    assert_eq!(created, u64::from(damaged));
    if damaged {
        let digest = fs::read_to_string(root.join("damaged-digest")).unwrap();
        assert_eq!(
            sha(&fs::read(root.join("objects/fixture/blobs").join(&digest)).unwrap()),
            digest
        );
    }
    eprintln!(
        "retry totals: PUT={puts} upload_bytes={upload} GET={gets} download_bytes={download}"
    );
    for (receipt, delta, other) in [(&resumed, 10, &old), (&old, 0, &resumed)] {
        eprintln!("io_phase restore-{}", receipt.checkpoint_id);
        backend.trace_io.store(true, Ordering::Relaxed);
        restore(
            &reader,
            &root.join(format!("after-{delta}")),
            receipt,
            delta,
        )
        .await;
        eprintln!("io_phase crossed-{}", receipt.checkpoint_id);
        let crossed = Receipt {
            manifest_sha256: other.manifest_sha256.clone(),
            ..receipt.clone()
        };
        let dst = root.join(format!("crossed-{delta}"));
        assert!(matches!(
            reader.download_set(&crossed, &plan(delta), &dst).await,
            Err(Error::Integrity(_))
        ));
        assert!(!dst.exists());
        backend.trace_io.store(false, Ordering::Relaxed);
    }
    eprintln!(
        "recovery pid={} old={} next={} retry blob PUTs={attempts} payload_bytes={bytes} newly_created_blobs={created}",
        std::process::id(), old.manifest_sha256, resumed.manifest_sha256
    );
}

fn spawn_worker(root: &Path, phase: &str) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "publisher_exit::worker",
            "--ignored",
            "--nocapture",
        ])
        .env(ROOT, root)
        .env(PHASE, phase)
        .spawn()
        .unwrap()
}

#[tokio::test]
async fn killed_before_set_create_recovers_old_and_resumes_sealed_members() {
    publisher_exit(false).await;
}

#[tokio::test]
async fn retry_detects_same_length_corruption_and_repairs_missing_blob() {
    publisher_exit(true).await;
}

fn blob_names(root: &Path) -> BTreeSet<String> {
    fs::read_dir(root.join("objects/fixture/blobs"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

async fn publisher_exit(damage: bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for name in ["objects", "old", "next"] {
        fs::create_dir(root.join(name)).unwrap();
    }
    seal(&root.join("old"), 0);
    seal(&root.join("next"), 10);
    let backend = Arc::new(LocalFileSystem::new_with_prefix(root.join("objects")).unwrap());
    let store = ProjectionCheckpointStore::new(
        backend,
        "fixture".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )
    .unwrap();
    let old = store
        .upload_set(&root.join("old"), "old", &plan(0))
        .await
        .unwrap();
    fs::write(root.join("old-receipt"), serde_json::to_vec(&old).unwrap()).unwrap();
    fs::remove_dir_all(root.join("old")).unwrap();
    let old_blobs = blob_names(root);
    let mut child = spawn_worker(root, "interrupt");
    let start = Instant::now();
    while !root.join("proposed.json").exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "publisher exited before barrier"
        );
        if start.elapsed() > Duration::from_secs(30) {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("publisher failed to reach final PUT");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    let exit = child.wait().unwrap();
    assert_eq!(exit.signal(), Some(9));
    eprintln!("publisher pid={} signal=9 before set PUT", child.id());
    let phase = if damage {
        let populated = blob_names(root);
        let digest = populated
            .difference(&old_blobs)
            .next()
            .expect("next-only blob");
        let path = root.join("objects/fixture/blobs").join(digest);
        let mut bytes = fs::read(&path).unwrap();
        assert_eq!(sha(&bytes), *digest);
        bytes[0] ^= 1;
        fs::write(path, bytes).unwrap();
        fs::write(root.join("damaged-digest"), digest).unwrap();
        "repair"
    } else {
        "recover"
    };
    assert!(spawn_worker(root, phase).wait().unwrap().success());
}
