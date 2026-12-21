//! Abrupt publisher exit during member upload or before immutable set creation.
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

fn member_id(name: &str) -> String {
    sha(format!("projection-set-v1/next/{name}").as_bytes())
}

fn member_key(name: &str) -> Key {
    let id = member_id(name);
    Key::from(format!("fixture/projections/{id}/checkpoint.json"))
}

fn observe(key: &Key, payload: &PutPayload) {
    if key.as_ref().contains("/blobs/") {
        BLOB_PUTS.fetch_add(1, Ordering::Relaxed);
        BLOB_BYTES.fetch_add(payload.content_length() as u64, Ordering::Relaxed);
    }
    if std::env::var(PHASE).unwrap() == "verify-first-race" && key.as_ref().contains("/blobs/") {
        let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
        let digest = fs::read_to_string(root.join("damaged-digest")).unwrap();
        if key.as_ref() == format!("fixture/blobs/{digest}") && !root.join("raced").exists() {
            use std::io::Write;
            let mut wrong: Vec<_> = bytes::Bytes::from(payload.clone()).into();
            wrong[0] ^= 1;
            // Test-only competing object writer, after the real backend returned
            // NotFound and immediately before the resume's conditional PUT.
            let mut file = fs::File::create_new(root.join("objects").join(key.as_ref())).unwrap();
            file.write_all(&wrong).unwrap();
            fs::write(root.join("raced"), wrong).unwrap();
        }
    }
    if std::env::var(PHASE).unwrap() == "interrupt-beta" && key.as_ref().contains("/blobs/") {
        let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
        let objects = root.join("objects");
        if objects.join(member_key("alpha").as_ref()).is_file()
            && !objects.join(key.as_ref()).try_exists().unwrap()
        {
            let bytes: bytes::Bytes = payload.clone().into();
            let digest = sha(&bytes);
            assert_eq!(key.as_ref(), format!("fixture/blobs/{digest}"));
            fs::write(root.join("blocked.tmp"), digest).unwrap();
            fs::rename(root.join("blocked.tmp"), root.join("blocked")).unwrap();
            std::thread::sleep(Duration::from_secs(45));
            panic!("supervisor missed the beta chunk barrier");
        }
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
    if matches!(
        std::env::var(PHASE).unwrap().as_str(),
        "interrupt" | "interrupt-beta"
    ) {
        store.upload_set(&sealed, "next", &plan(10)).await.unwrap();
        panic!("publisher passed the PUT barrier");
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
        let key = member_key(name);
        let member = backend.get(&key).await.unwrap().bytes().await.unwrap();
        assert_eq!(draft["members"][name]["checkpoint_id"], member_id(name));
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
    let phase = std::env::var(PHASE).unwrap();
    let damaged = phase.ends_with("repair");
    let race = phase.ends_with("race");
    let missing_after_failure = damaged || race;
    let verify_first = phase.starts_with("verify-first");
    let publish = async || {
        if verify_first {
            store.resume_upload_set(&sealed, "next", &plan(10)).await
        } else {
            store.upload_set(&sealed, "next", &plan(10)).await
        }
    };
    if damaged {
        // The supervisor chose a blob absent from the old set. The damaged
        // object still has the correct key and length and both manifests exist.
        let digest = fs::read_to_string(root.join("damaged-digest")).unwrap();
        let expected_key = format!("fixture/blobs/{digest}");
        let blob = root.join("objects").join(&expected_key);
        assert_ne!(sha(&fs::read(&blob).unwrap()), digest);
        eprintln!("io_phase corrupt-publication");
        backend.trace_io.store(true, Ordering::Relaxed);
        let attempts = BLOB_PUTS.load(Ordering::Relaxed);
        let error = publish().await.unwrap_err();
        if verify_first {
            assert_eq!(BLOB_PUTS.load(Ordering::Relaxed), attempts);
            assert_ne!(sha(&fs::read(&blob).unwrap()), digest);
        }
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
    if race {
        let digest = fs::read_to_string(root.join("damaged-digest")).unwrap();
        let expected_key = format!("fixture/blobs/{digest}");
        let blob = root.join("objects").join(&expected_key);
        assert!(!blob.exists());
        let attempted = BLOB_PUTS.load(Ordering::Relaxed);
        eprintln!("io_phase race-after-not-found");
        backend.trace_io.store(true, Ordering::Relaxed);
        let result = publish().await;
        backend.trace_io.store(false, Ordering::Relaxed);
        assert!(matches!(result, Err(Error::Integrity(key)) if key == expected_key));
        assert_eq!(BLOB_PUTS.load(Ordering::Relaxed) - attempted, 1);
        let competing = fs::read(root.join("raced")).unwrap();
        assert_eq!(fs::read(&blob).unwrap(), competing);
        assert_ne!(sha(&competing), digest);
        assert!(matches!(
            backend.head(&object("next")).await,
            Err(object_store::Error::NotFound { .. })
        ));
        fs::remove_file(blob).unwrap();
        eprintln!("competing object was not overwritten after NotFound");
    }
    eprintln!("io_phase resume-publication");
    let before = backend.counts();
    let blob_puts = BLOB_PUTS.load(Ordering::Relaxed);
    let blob_bytes = BLOB_BYTES.load(Ordering::Relaxed);
    backend.trace_io.store(true, Ordering::Relaxed);
    let resumed = publish().await.unwrap();
    backend.trace_io.store(false, Ordering::Relaxed);
    let after = backend.counts();
    let [puts, gets, upload, download] = std::array::from_fn(|i| after[i] - before[i]);
    assert_eq!(resumed.checkpoint_id, next.checkpoint_id);
    assert_eq!(resumed.manifest_sha256, next.manifest_sha256);
    let attempts = BLOB_PUTS.load(Ordering::Relaxed) - blob_puts;
    let bytes = BLOB_BYTES.load(Ordering::Relaxed) - blob_bytes;
    // Retransmission is measured, not required. Avoid making redundant PUTs a contract.
    let created = backend.created_blobs.load(Ordering::Relaxed);
    assert_eq!(created, u64::from(missing_after_failure));
    if verify_first {
        assert_eq!(attempts, u64::from(missing_after_failure));
        if !missing_after_failure {
            assert_eq!(bytes, 0);
        }
    }
    if missing_after_failure {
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
        "recovery mode={phase} pid={} old={} next={} retry blob PUTs={attempts} payload_bytes={bytes} newly_created_blobs={created}",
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
async fn killed_after_first_member_resumes_only_missing_chunks() {
    publisher_exit("partial").await;
}

#[tokio::test]
async fn killed_before_set_create_recovers_old_and_resumes_sealed_members() {
    publisher_exit("recover").await;
}

#[tokio::test]
async fn retry_detects_same_length_corruption_and_repairs_missing_blob() {
    publisher_exit("repair").await;
}

#[tokio::test]
async fn verify_first_does_not_retransmit_intact_blobs_after_publisher_exit() {
    publisher_exit("verify-first").await;
}

#[tokio::test]
async fn verify_first_rejects_corrupt_blob_and_uploads_only_the_missing_blob() {
    publisher_exit("verify-first-repair").await;
}

#[tokio::test]
async fn verify_first_never_overwrites_a_blob_created_after_not_found() {
    publisher_exit("verify-first-race").await;
}

fn blob_names(root: &Path) -> BTreeSet<String> {
    fs::read_dir(root.join("objects/fixture/blobs"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

async fn publisher_exit(phase: &str) {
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
    let (interrupt, marker) = if phase == "partial" {
        ("interrupt-beta", "blocked")
    } else {
        ("interrupt", "proposed.json")
    };
    let mut child = spawn_worker(root, interrupt);
    let start = Instant::now();
    while !root.join(marker).exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "publisher exited before barrier"
        );
        if start.elapsed() > Duration::from_secs(30) {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("publisher failed to reach {marker}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    let exit = child.wait().unwrap();
    assert_eq!(exit.signal(), Some(9));
    eprintln!("publisher pid={} signal=9 barrier={marker}", child.id());
    if phase == "partial" {
        resume_partial(root, &old).await;
        return;
    }
    if phase.ends_with("repair") || phase.ends_with("race") {
        let populated = blob_names(root);
        let digest = populated
            .difference(&old_blobs)
            .next()
            .expect("next-only blob");
        let path = root.join("objects/fixture/blobs").join(digest);
        let mut bytes = fs::read(&path).unwrap();
        assert_eq!(sha(&bytes), *digest);
        if phase.ends_with("race") {
            fs::remove_file(path).unwrap();
        } else {
            bytes[0] ^= 1;
            fs::write(path, bytes).unwrap();
        }
        fs::write(root.join("damaged-digest"), digest).unwrap();
    }
    assert!(spawn_worker(root, phase).wait().unwrap().success());
}

fn chunks(bytes: &[u8]) -> BTreeSet<String> {
    let manifest: Value = serde_json::from_slice(bytes).unwrap();
    manifest["files"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|file| file["chunks"].as_array().unwrap())
        .map(|chunk| chunk["sha256"].as_str().unwrap().to_owned())
        .collect()
}

async fn resume_partial(root: &Path, old: &Receipt) {
    static ATTEMPTS: AtomicU64 = AtomicU64::new(0);
    let backend = Arc::new(store::ObservedStore::observing(
        LocalFileSystem::new_with_prefix(root.join("objects")).unwrap(),
        |key, _| {
            if key.as_ref().starts_with("fixture/blobs/") {
                ATTEMPTS.fetch_add(1, Ordering::Relaxed);
            }
        },
    ));
    let alpha = member_key("alpha");
    let first = backend.get(&alpha).await.unwrap().bytes().await.unwrap();
    let blocked = fs::read_to_string(root.join("blocked")).unwrap();
    for key in [
        member_key("beta"),
        object("next"),
        Key::from(format!("fixture/blobs/{blocked}")),
    ] {
        assert!(matches!(
            backend.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
    let read = reader(backend.clone(), Limits::default());
    restore(&read, &root.join("old-before"), old, 0).await;
    let sealed = root.join("next");
    assert!(!sealed.join("builder").try_exists().unwrap());
    let before = blob_names(root);
    let alpha_chunks = chunks(&first);
    assert!(!alpha_chunks.is_empty() && alpha_chunks.is_subset(&before));
    for digest in &alpha_chunks {
        assert_eq!(
            sha(&fs::read(root.join("objects/fixture/blobs").join(digest)).unwrap()),
            *digest
        );
    }
    let store = writer(backend.clone());
    let start = ATTEMPTS.load(Ordering::Relaxed);
    let receipt = store
        .resume_upload_set(&sealed, "next", &plan(10))
        .await
        .unwrap();
    let puts = ATTEMPTS.load(Ordering::Relaxed) - start;
    let after = blob_names(root);
    assert!(before.is_subset(&after));
    let added = after.difference(&before).count() as u64;
    assert!(after.contains(&blocked));
    assert_eq!(backend.created_blobs.load(Ordering::Relaxed), added);
    assert_eq!(puts, added);
    let beta = backend
        .get(&member_key("beta"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let beta_chunks = chunks(&beta);
    assert!(beta_chunks.contains(&blocked));
    assert_eq!(after, &before | &beta_chunks);
    assert_eq!(
        backend.get(&alpha).await.unwrap().bytes().await.unwrap(),
        first
    );
    let manifest = backend
        .get(&object("next"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(sha(&manifest), receipt.manifest_sha256);
    let set: Value = serde_json::from_slice(&manifest).unwrap();
    assert_eq!(set["members"]["alpha"]["checkpoint_id"], member_id("alpha"));
    assert_eq!(set["members"]["alpha"]["manifest_sha256"], sha(&first));
    assert_eq!(set["members"]["beta"]["checkpoint_id"], member_id("beta"));
    assert_eq!(set["members"]["beta"]["manifest_sha256"], sha(&beta));
    restore(&read, &root.join("new-after"), &receipt, 10).await;
    restore(&read, &root.join("old-after"), old, 0).await;
    eprintln!("alpha={} beta_blocked={blocked} next={} chunk_puts={puts} new_chunks={added} old=[13,26,39] new=[23,36,49]", sha(&first), receipt.manifest_sha256);
}
