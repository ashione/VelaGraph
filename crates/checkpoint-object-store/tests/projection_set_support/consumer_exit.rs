//! Consumer death with a verified alpha and an outstanding beta blob GET.
use super::*;
use object_store::local::LocalFileSystem;
use publisher_exit::{check_ready, plan, seal};
use std::{
    os::unix::process::ExitStatusExt,
    path::PathBuf,
    process::{Child, Command},
    sync::atomic::Ordering,
};

const ROOT: &str = "VELAGRAPH_RESTORE_EXIT_ROOT";
const PHASE: &str = "VELAGRAPH_RESTORE_EXIT_PHASE";
const BOUND: Duration = Duration::from_secs(30);

fn files(root: &Path) -> LocalFileSystem {
    LocalFileSystem::new_with_prefix(root.join("objects")).unwrap()
}

fn assert_incomplete(dst: &Path) {
    let staged = dst.join(".pending");
    verify_baseline(&staged.join("alpha/db"), &plan(10)["alpha"]).unwrap();
    assert!(staged.join("alpha/checkpoint.json").is_file());
    assert!(staged.join("beta/db").is_dir());
    assert!(!staged.join("beta/checkpoint.json").try_exists().unwrap());
    assert!(!dst.join("ready").try_exists().unwrap());
}

#[tokio::test]
#[ignore = "independent restore consumer entrypoint"]
async fn worker() {
    let Some(root) = std::env::var_os(ROOT).map(PathBuf::from) else {
        return;
    };
    let receipt: Receipt =
        serde_json::from_slice(&fs::read(root.join("receipt")).unwrap()).unwrap();
    let backend = Arc::new(store::ObservedStore::observing(files(&root), |_, _| {}));
    let reader =
        ProjectionCheckpointReader::new(backend.clone(), "fixture".into(), Limits::default())
            .unwrap();
    let dst = root.join("interrupted");
    let cuts = plan(10);
    match std::env::var(PHASE).unwrap().as_str() {
        "interrupt" => {
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            *backend.stall_blob_after.lock().unwrap() = Some((dst.join(".pending/beta/db"), tx));
            let download = reader.download_set(&receipt, &cuts, &dst);
            tokio::pin!(download);
            tokio::select! {
                result = &mut download => panic!("restore returned before beta GET: {result:?}"),
                signal = rx.recv() => assert_eq!(signal, Some(())),
            }
            // The file backend returned beta's GET but its body is still withheld.
            // Publishing this marker never changes any part of the restore tree.
            let marker = json!({"pid":std::process::id(),"receipt":receipt.manifest_sha256});
            fs::write(
                root.join("marker.tmp"),
                serde_json::to_vec(&marker).unwrap(),
            )
            .unwrap();
            fs::rename(root.join("marker.tmp"), root.join("marker")).unwrap();
            let outcome = tokio::time::timeout(BOUND, download).await;
            panic!("supervisor did not kill blocked consumer: {outcome:?}");
        }
        "retry" => {
            let err = reader
                .download_set(&receipt, &cuts, &dst)
                .await
                .unwrap_err();
            assert!(matches!(err, Error::Io(e) if e.kind() == std::io::ErrorKind::AlreadyExists));
            assert_incomplete(&dst);
            let fresh = root.join("retry");
            reader.download_set(&receipt, &cuts, &fresh).await.unwrap();
            check_ready(&fresh, 10);
            assert_incomplete(&dst);
            eprintln!(
                "retry pid={} receipt={} existing=AlreadyExists fresh=ready positions=[23,36,49]",
                std::process::id(),
                receipt.manifest_sha256
            );
        }
        "withhold-complete" => {
            let dst = root.join("completed-no-ack");
            reader.download_set(&receipt, &cuts, &dst).await.unwrap();
            let counts = backend.counts();
            let marker = json!({"pid": std::process::id(), "receipt": receipt.manifest_sha256,
                                "get_calls": counts[1], "get_bytes": counts[3],
                                "blob_gets": backend.blob_gets.load(Ordering::Relaxed)});
            fs::write(
                root.join("marker.tmp"),
                serde_json::to_vec(&marker).unwrap(),
            )
            .unwrap();
            fs::rename(root.join("marker.tmp"), root.join("marker")).unwrap();
            // The restore is durable according to the call, but the caller
            // has not received any acknowledgement from this child.
            tokio::time::sleep(BOUND).await;
            panic!("supervisor did not kill consumer before acknowledgement");
        }
        "verify-ready" => {
            let dst = root.join("completed-no-ack");
            let report = reader
                .verify_restored_set(&receipt, &cuts, &dst)
                .await
                .unwrap();
            let counts = backend.counts();
            assert_eq!(report.members, 2);
            assert!(report.files >= 2 && report.bytes > 0);
            assert_eq!([counts[0], counts[1], counts[2]], [0, 3, 0]);
            assert!(counts[3] > 0);
            assert_eq!(backend.blob_gets.load(Ordering::Relaxed), 0);
            eprintln!(
                "verified pid={} members={} files={} local_bytes={} get_calls={} get_bytes={} blob_gets=0 positions=[23,36,49]",
                std::process::id(), report.members, report.files, report.bytes, counts[1], counts[3]
            );
            check_ready(&dst, 10);
        }
        phase => panic!("unknown restore phase {phase}"),
    }
}

fn spawn(root: &Path, phase: &str) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "consumer_exit::worker",
            "--ignored",
            "--nocapture",
        ])
        .env(ROOT, root)
        .env(PHASE, phase)
        .spawn()
        .unwrap()
}

#[tokio::test]
async fn killed_consumer_keeps_partial_set_private_and_retries_pinned_receipt() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    for dir in ["objects", "old", "new"] {
        fs::create_dir(root.join(dir)).unwrap();
    }
    let backend = Arc::new(files(root));
    let store = ProjectionCheckpointStore::new(
        backend.clone(),
        "fixture".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )
    .unwrap();
    let reader =
        ProjectionCheckpointReader::new(backend, "fixture".into(), Limits::default()).unwrap();
    seal(&root.join("old"), 0);
    seal(&root.join("new"), 10);
    let old = store
        .upload_set(&root.join("old"), "old", &plan(0))
        .await
        .unwrap();
    let new = store
        .upload_set(&root.join("new"), "new", &plan(10))
        .await
        .unwrap();
    let active = root.join("active");
    reader.download_set(&old, &plan(0), &active).await.unwrap();
    fs::write(root.join("receipt"), serde_json::to_vec(&new).unwrap()).unwrap();

    let mut child = spawn(root, "interrupt");
    let start = Instant::now();
    while !root.join("marker").try_exists().unwrap() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "consumer exited before beta GET"
        );
        if start.elapsed() >= BOUND {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("consumer never reached beta GET");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let marker: Value = serde_json::from_slice(&fs::read(root.join("marker")).unwrap()).unwrap();
    assert_eq!(
        marker,
        json!({"pid":child.id(), "receipt":new.manifest_sha256})
    );
    let dst = root.join("interrupted");
    assert_incomplete(&dst);
    check_ready(&active, 0);
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    assert_incomplete(&dst);
    check_ready(&active, 0);
    eprintln!("consumer pid={} signal=9 beta GET held, staged alpha verified before/after kill; ready absent, old positions=[13,26,39]", child.id());
    assert!(spawn(root, "retry").wait().unwrap().success());
    check_ready(&active, 0);
    check_ready(&root.join("retry"), 10);
}

#[tokio::test]
async fn completed_restore_is_verifiable_after_consumer_exits_without_ack() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::create_dir(root.join("objects")).unwrap();
    let published = root.join("published");
    fs::create_dir(&published).unwrap();
    seal(&published, 10);
    let receipt = ProjectionCheckpointStore::new(
        Arc::new(files(root)),
        "fixture".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )
    .unwrap()
    .upload_set(&published, "ready", &plan(10))
    .await
    .unwrap();
    fs::write(root.join("receipt"), serde_json::to_vec(&receipt).unwrap()).unwrap();

    let mut child = spawn(root, "withhold-complete");
    let start = Instant::now();
    while !root.join("marker").try_exists().unwrap() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "consumer exited before ready"
        );
        if start.elapsed() >= BOUND {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("consumer never produced the restore witness");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let marker: Value = serde_json::from_slice(&fs::read(root.join("marker")).unwrap()).unwrap();
    assert_eq!(marker["pid"], child.id());
    assert_eq!(marker["receipt"], receipt.manifest_sha256);
    assert!(marker["get_calls"].as_u64().unwrap() > 3);
    assert!(marker["blob_gets"].as_u64().unwrap() > 0);
    assert!(root
        .join("completed-no-ack/ready/beta/db/CURRENT")
        .is_file());
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    eprintln!("completed consumer signal=9 before caller acknowledgement: {marker}");
    assert!(spawn(root, "verify-ready").wait().unwrap().success());
}
