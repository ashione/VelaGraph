#![cfg(feature = "projection-sets")]
#[path = "projection_set_support/ambiguous.rs"]
mod ambiguous;
#[cfg(unix)]
#[path = "projection_set_support/consumer_exit.rs"]
mod consumer_exit;
#[path = "projection_set_support/definition.rs"]
mod definition;
#[path = "projection_set_support/generation_retry.rs"]
mod generation_retry;
#[path = "projection_set_support/manifest_cache.rs"]
mod manifest_cache;
#[path = "projection_set_support/partial_reopen.rs"]
mod partial_reopen;
#[cfg(unix)]
#[path = "projection_set_support/publisher_exit.rs"]
mod publisher_exit;
#[cfg(unix)]
#[path = "projection_set_support/replay_exit.rs"]
mod replay_exit;
#[path = "projection_set_support/restored_audit.rs"]
mod restored_audit;
#[path = "projection_set_support/store.rs"]
mod store;
use checkpoint_object_store::{
    projection_set::Roster, CreateCapability, Error, Limits, ProjectionCheckpointReader,
    ProjectionCheckpointStore, Receipt,
};
use object_store::{path::Path as Key, ObjectStoreExt};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    num::NonZeroUsize,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
#[path = "common/loopback_s3.rs"]
mod loopback_s3;
use object_store::ObjectStore;
use store::{Meter, ObservedStore};
use velagraph::{
    ordered_projection::{replay::*, Entry, RowChange, View},
    ExecutionControl,
};

fn control() -> ExecutionControl {
    ExecutionControl::new(Default::default(), Duration::from_secs(60)).unwrap()
}
fn cut(pair: u64) -> Position {
    Position {
        partition: Partition {
            pair,
            source: [pair as u8; 16],
            view: View::First,
        },
        offset: pair * 13,
    }
}
fn roster() -> Roster {
    Roster::from([
        ("alpha".into(), vec![cut(1), cut(2)]),
        ("beta".into(), vec![cut(3)]),
    ])
}
// Descending and duplicate occurrences deliberately differ from sorted node IDs.
fn children(id: u64, offset: u64) -> Vec<u64> {
    vec![id + offset + 7, id + offset + 2, id + offset + 7]
}
fn row(id: u64, offset: u64) -> RowChange {
    RowChange::Set {
        id,
        entries: children(id, offset)
            .into_iter()
            .map(|id| Entry { id, from: 0, to: 2 })
            .collect(),
    }
}
fn rows(pair: u64, scale: u64) -> u64 {
    match pair {
        1 => scale,
        2 => 0,
        _ => 9,
    }
}
fn build(dir: &Path, scale: u64) {
    fs::create_dir(dir).unwrap();
    build_members(dir, scale);
}
fn build_members(dir: &Path, scale: u64) {
    for (name, cuts) in roster() {
        let member = dir.join(name);
        fs::create_dir(&member).unwrap();
        let bpath = member.join("work");
        let mut b = ReplayBuilder::create(&bpath, &cuts, true).unwrap();
        for &pos in &cuts {
            let n = rows(pos.partition.pair, scale);
            for start in (0..n).step_by(128) {
                let data = (start..n.min(start + 128))
                    .map(|id| row(id, 0))
                    .collect::<Vec<_>>();
                b.append(pos.partition, &data, &control()).unwrap();
            }
            b.finish_partition(pos.partition).unwrap();
        }
        b.checkpoint(&member.join("db")).unwrap();
    }
}
struct Log {
    cuts: Vec<Position>,
    suffix: u64,
    gap: bool,
}
impl ReplaySource for Log {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        Ok(self
            .cuts
            .iter()
            .map(|p| Position {
                offset: p.offset + self.suffix,
                ..*p
            })
            .collect())
    }
    fn next_after(&mut self, after: Position) -> velagraph::Result<Option<Event>> {
        let cut = self
            .cuts
            .iter()
            .find(|p| p.partition == after.partition)
            .unwrap();
        if after.offset >= cut.offset + self.suffix {
            return Ok(None);
        }
        Ok(Some(Event {
            position: Position {
                offset: after.offset + 1,
                ..after
            },
            previous: after.offset + u64::from(self.gap),
            changes: vec![row(0, after.offset - cut.offset + 1)],
        }))
    }
}
struct ReadTimes {
    open: Duration,
    replay: Duration,
    first_read: Instant,
}
type Replicas = Vec<(ReplayReplica, Vec<Position>)>;

fn recover(dir: &Path, suffix: u64, batch: usize) -> (ReadTimes, Replicas) {
    let start = Instant::now();
    let replicas: Vec<_> = roster()
        .into_iter()
        .map(|(name, cuts)| {
            let replica = ReplayReplica::open(&dir.join(name).join("db"), true).unwrap();
            (replica, cuts)
        })
        .collect();
    let open = start.elapsed();
    let control = control();
    let mut admitted = Vec::new();
    for (replica, cuts) in &replicas {
        let mut log = Log {
            cuts: cuts.clone(),
            suffix,
            gap: false,
        };
        loop {
            if let Some(h) = replica
                .catch_up(&mut log, NonZeroUsize::new(batch).unwrap(), &control)
                .unwrap()
            {
                admitted.push(h);
                break;
            }
        }
    }
    let replay = start.elapsed() - open;
    assert_eq!(
        admitted[0]
            .point(cut(1).partition, 1, 0, &control)
            .unwrap()
            .ids,
        Some(children(0, suffix))
    );
    let first_read = Instant::now();
    drop(admitted);
    (
        ReadTimes {
            open,
            replay,
            first_read,
        },
        replicas,
    )
}

fn check_rows(replicas: &Replicas, scale: u64, suffix: u64) {
    let control = control();
    for (replica, cuts) in replicas {
        let mut log = Log {
            cuts: cuts.clone(),
            suffix,
            gap: false,
        };
        let handle = replica.admit(&mut log, &control).unwrap().unwrap();
        for pos in cuts {
            let part = pos.partition;
            assert_eq!(
                replica.position(part).unwrap(),
                Position {
                    offset: pos.offset + suffix,
                    ..*pos
                }
            );
            let n = rows(part.pair, scale).max(u64::from(suffix > 0));
            let mut cursor = None;
            let mut ids = vec![];
            loop {
                let page = handle.scan_row_ids(part, cursor, 7, &control).unwrap();
                ids.extend(page.ids);
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }
            assert_eq!(ids, (0..n).collect::<Vec<_>>());
            for id in ids {
                assert_eq!(
                    handle.point(part, 1, id, &control).unwrap().ids,
                    Some(children(id, if id == 0 { suffix } else { 0 }))
                );
            }
            assert_eq!(handle.point(part, 1, n + 1, &control).unwrap().ids, None);
        }
    }
}

fn read_checked(dir: &Path, scale: u64, suffix: u64, batch: usize) {
    let (_, replicas) = recover(dir, suffix, batch);
    check_rows(&replicas, scale, suffix);
}

fn writer(s: Arc<dyn ObjectStore>) -> ProjectionCheckpointStore {
    ProjectionCheckpointStore::new(
        s,
        "fixture".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )
    .unwrap()
}
fn reader(s: Arc<dyn ObjectStore>, limits: Limits) -> ProjectionCheckpointReader {
    ProjectionCheckpointReader::new(s, "fixture".into(), limits).unwrap()
}
fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn member_manifest_key(generation: &str, name: &str) -> Key {
    let id = sha(format!("projection-set-v1/{generation}/{name}").as_bytes());
    Key::from(format!("fixture/projections/{id}/checkpoint.json"))
}
fn object(gen: &str) -> Key {
    Key::from(format!("fixture/projection-sets/{gen}/set.json"))
}
#[test]
fn baseline_verification_leaves_missing_paths_untouched() {
    let tmp = tempfile::tempdir().unwrap();
    let missing = tmp.path().join("absent");
    assert!(verify_baseline(&missing.join("db"), &[cut(1)]).is_err());
    assert!(!missing.exists());
    assert!(verify_baseline(tmp.path(), &[cut(1)]).is_err());
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn upload_rejects_over_budget_member_before_native_open() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("alpha/db");
    fs::create_dir_all(&db).unwrap();
    // Native open would report corruption. Both limits must take precedence.
    fs::write(db.join("CURRENT"), b"invalid").unwrap();
    fs::write(db.join("00001.sst"), b"x").unwrap();
    let plan = Roster::from([("alpha".into(), vec![cut(1)])]);
    for limits in [
        Limits {
            files: 1,
            ..Limits::default()
        },
        Limits {
            total_bytes: 1,
            ..Limits::default()
        },
    ] {
        let meter = Arc::new(Meter::default());
        let store = ProjectionCheckpointStore::new(
            meter.clone(),
            "fixture".into(),
            limits,
            CreateCapability::AtomicCreateVerified,
        )
        .unwrap();
        assert!(matches!(
            store.upload_set(tmp.path(), "oversize", &plan).await,
            Err(Error::Limit)
        ));
        assert_eq!(meter.counts(), [0; 4]);
    }
}

#[tokio::test]
async fn resume_does_not_treat_a_blob_read_denial_as_absent() {
    use std::sync::atomic::Ordering;

    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("input");
    build(&input, 23);
    let backend = Arc::new(Meter::default());
    let store = writer(backend.clone());
    let plan = roster();
    backend.deny_blob_get.store(true, Ordering::Relaxed);
    assert!(matches!(
        store.resume_upload_set(&input, "retry", &plan).await,
        Err(Error::Store(object_store::Error::PermissionDenied { .. }))
    ));
    assert_eq!(backend.counts()[0], 0, "denial must not cause a write");
    assert_eq!(backend.blob_gets.load(Ordering::Relaxed), 1);
    assert!(matches!(
        backend.head(&object("retry")).await,
        Err(object_store::Error::NotFound { .. })
    ));
}

#[tokio::test]
async fn sealed_set_retry_restores_order_and_positions() {
    check_sealed_retry(Arc::new(Meter::default())).await;
}

#[tokio::test]
#[ignore = "requires disposable SeaweedFS endpoint and bucket"]
async fn sealed_set_retry_on_loopback_s3() {
    let (_, backend) = loopback_s3::disposable();
    // Isolate immutable generation names across runs against the same test bucket.
    let prefix = tempfile::Builder::new()
        .prefix("s3-projection-")
        .tempdir()
        .unwrap();
    let namespace = prefix.path().file_name().unwrap().to_str().unwrap();
    let scoped = object_store::prefix::PrefixStore::new(backend, namespace);
    check_sealed_retry(Arc::new(ObservedStore::new(scoped))).await;
}

async fn check_sealed_retry<S: ObjectStore>(backend: Arc<ObservedStore<S>>) {
    use futures::TryStreamExt;
    use std::sync::atomic::Ordering;

    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let sealed = dir.join("input");
    build(&sealed, 23);
    let store = writer(backend.clone());
    let read = reader(backend.clone(), Limits::default());
    let plan = roster();
    let previous = dir.join("previous");
    build(&previous, 11);
    let old = store.upload_set(&previous, "old", &plan).await.unwrap();
    fs::remove_dir_all(previous).unwrap();
    // All subsequent attempts have only the sealed checkpoints available.
    for name in plan.keys() {
        fs::remove_dir_all(sealed.join(name).join("work")).unwrap();
    }
    for generation in ["partial", "new"] {
        let before_set = generation == "new";
        let failure = if before_set {
            object(generation)
        } else {
            member_manifest_key(generation, "beta")
        };
        *backend.fail_before.lock().unwrap() = Some(failure);
        assert!(store.upload_set(&sealed, generation, &plan).await.is_err());
        backend
            .head(&member_manifest_key(generation, "alpha"))
            .await
            .unwrap();
        let beta = backend.head(&member_manifest_key(generation, "beta")).await;
        if before_set {
            beta.unwrap();
        } else {
            assert!(matches!(beta, Err(object_store::Error::NotFound { .. })));
        }
        assert!(matches!(
            backend.head(&object(generation)).await,
            Err(object_store::Error::NotFound { .. })
        ));

        let dst = dir.join(format!("old-after-{generation}"));
        read.download_set(&old, &plan, &dst).await.unwrap();
        read_checked(&dst.join("ready"), 11, 0, 1);
        *backend.fail_before.lock().unwrap() = None;
        let blobs = backend.created_blobs.load(Ordering::Relaxed);
        let prefix = Key::from("fixture/blobs");
        let listed = backend
            .list(Some(&prefix))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(blobs > 0);
        assert_eq!(listed.len() as u64, blobs);
        let resumed = store.upload_set(&sealed, generation, &plan).await.unwrap();
        assert_eq!(backend.created_blobs.load(Ordering::Relaxed), blobs);
        let after = backend
            .list(Some(&prefix))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(after.len(), listed.len());
        eprintln!("generation={generation} alpha_receipt=true beta_receipt={before_set} set_before_retry=false old_restored=true durable_blobs={blobs} retry_new_blobs=0");
        let dst = dir.join(format!("resumed-{generation}"));
        read.download_set(&resumed, &plan, &dst).await.unwrap();
        read_checked(&dst.join("ready"), 23, 0, 1);
    }
    let receipt = store.upload_set(&sealed, "new", &plan).await.unwrap();
    let mut reordered = plan.clone();
    reordered.get_mut("alpha").unwrap().reverse();
    let retry = store.upload_set(&sealed, "new", &reordered).await.unwrap();
    assert_eq!(retry.manifest_sha256, receipt.manifest_sha256);
    for (label, batch) in [("first", 1), ("second", 5)] {
        let dst = dir.join(label);
        read.download_set(&receipt, &plan, &dst).await.unwrap();
        assert!(read.download_set(&receipt, &plan, &dst).await.is_err());
        let ready = dst.join("ready");
        read_checked(&ready, 23, 0, batch);
        let replica = ReplayReplica::open(&ready.join("alpha/db"), true).unwrap();
        let mut gap = Log {
            cuts: plan["alpha"].clone(),
            suffix: 3,
            gap: true,
        };
        assert!(replica.admit(&mut gap, &control()).unwrap().is_none());
        assert!(replica
            .catch_up(&mut gap, NonZeroUsize::MIN, &control())
            .is_err());
        drop(replica);
        read_checked(&ready, 23, 3, batch);
        assert!(store
            .upload_set(&ready, "replayed-input", &plan)
            .await
            .is_err());
        read_checked(&ready, 23, 3, batch);
        eprintln!("reopened batch={batch} offsets=[16,29,42] rows and order verified");
    }
}
#[tokio::test]
async fn cancelling_during_second_database_keeps_the_set_unpublished() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let backend = Arc::new(Meter::default());
    let store = writer(backend.clone());
    let read = reader(backend.clone(), Limits::default());
    let plan = roster();

    let original = dir.join("old-input");
    build(&original, 5);
    let old = store.upload_set(&original, "old", &plan).await.unwrap();
    let active = dir.join("active");
    read.download_set(&old, &plan, &active).await.unwrap();
    let active = active.join("ready");
    let (_, serving) = recover(&active, 1, 1);
    check_rows(&serving, 5, 1);

    let next = dir.join("new-input");
    build(&next, 17);
    let receipt = store.upload_set(&next, "next", &plan).await.unwrap();
    let candidate = dir.join("candidate");
    let pending = candidate.join(".pending");
    let public = candidate.join("ready");
    let (reached, mut waiting) = tokio::sync::mpsc::channel(1);
    *backend.stall_blob_after.lock().unwrap() = Some((pending.join("beta/db"), reached));
    {
        let download = read.download_set(&receipt, &plan, &candidate);
        tokio::pin!(download);
        tokio::select! {
            outcome = &mut download => panic!("restore returned before the second member stalled: {outcome:?}"),
            signal = tokio::time::timeout(Duration::from_secs(15), waiting.recv()) => {
                assert_eq!(signal.expect("second database never requested a blob"), Some(()));
            }
        }
        // The first native checkpoint is independently valid. Only the set's
        // ready directory is a published collection a caller can select.
        verify_baseline(&pending.join("alpha/db"), &plan["alpha"]).unwrap();
        assert!(!pending.join("beta/checkpoint.json").try_exists().unwrap());
        assert!(!public.try_exists().unwrap());
        check_rows(&serving, 5, 1);
    } // Drop the caller's download future while the object store is holding the GET.
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(15), waiting.recv())
            .await
            .expect("cancelled download retained the blob GET"),
        None
    );
    assert!(!public.try_exists().unwrap());
    let retry = dir.join("retry");
    read.download_set(&receipt, &plan, &retry).await.unwrap();
    read_checked(&retry.join("ready"), 17, 0, 1);
    check_rows(&serving, 5, 1);
    assert!(!public.try_exists().unwrap());
}

#[tokio::test]
async fn incomplete_swapped_or_corrupt_members_never_become_ready() {
    let tmp = tempfile::tempdir().unwrap();
    let d = tmp.path();
    let root = d.join("src");
    build(&root, 17);
    let backend = Arc::new(Meter::default());
    let store = writer(backend.clone());
    let plan = roster();
    for bad in [
        vec![cut(1)],
        vec![cut(1), cut(1)],
        vec![
            cut(1),
            Position {
                offset: 999,
                ..cut(2)
            },
        ],
        vec![cut(1), cut(3)],
    ] {
        let mut wrong = plan.clone();
        wrong.insert("alpha".into(), bad);
        assert!(store.upload_set(&root, "bad", &wrong).await.is_err());
    }
    let r = store.upload_set(&root, "base", &plan).await.unwrap();
    let raw = backend
        .get(&object("base"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let original: Value = serde_json::from_slice(&raw).unwrap();
    let read = reader(backend.clone(), Limits::default());
    let mut missing = plan.clone();
    missing.remove("beta");
    assert!(read
        .download_set(&r, &missing, &d.join("missing"))
        .await
        .is_err());
    // A valid beta receipt from another set has the right partition and cut.
    // Re-pin the envelope so only the member identity can explain rejection.
    let other = store.upload_set(&root, "other", &plan).await.unwrap();
    let other_raw = backend
        .get(&object("other"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(sha(&other_raw), other.manifest_sha256);
    let other_set: Value = serde_json::from_slice(&other_raw).unwrap();
    for mutation in ["swap", "mixed", "foreign-beta", "corrupt", "missing"] {
        let mut m = original.clone();
        match mutation {
            "swap" => m["members"]["alpha"] = m["members"]["beta"].clone(),
            "mixed" => m["generation"] = json!("other"),
            "foreign-beta" => m["members"]["beta"] = other_set["members"]["beta"].clone(),
            "corrupt" => m["members"]["beta"]["manifest_sha256"] = json!("0".repeat(64)),
            _ => {
                m["members"].as_object_mut().unwrap().remove("beta");
            }
        }
        // Preserve the producer's format-v1 field order when forging a pinned manifest.
        let encoded = format!(
            "{{\"format\":{},\"generation\":{},\"roster\":{},\"members\":{}}}",
            m["format"],
            m["generation"],
            serde_json::to_string(&plan).unwrap(),
            m["members"]
        );
        backend
            .put(&object("base"), encoded.clone().into())
            .await
            .unwrap();
        let forged = Receipt {
            checkpoint_id: "base".into(),
            manifest_sha256: sha(encoded.as_bytes()),
        };
        let dst = d.join(mutation);
        let err = read.download_set(&forged, &plan, &dst).await.unwrap_err();
        if mutation == "foreign-beta" {
            assert!(
                matches!(err, Error::Invalid(reason) if reason == "unexpected member identity")
            );
        }
        assert!(!dst.join("ready").exists());
    }
    backend.put(&object("base"), raw.into()).await.unwrap();
    let mut max_files = 0;
    let mut max_bytes = 0;
    for name in plan.keys() {
        let entries = fs::read_dir(root.join(name).join("db")).unwrap();
        let sizes: Vec<_> = entries
            .map(|e| e.unwrap().metadata().unwrap().len())
            .collect();
        max_files = max_files.max(sizes.len());
        max_bytes = max_bytes.max(sizes.iter().sum::<u64>());
    }
    for (name, limits) in [
        (
            "file-limit",
            Limits {
                files: max_files,
                ..Limits::default()
            },
        ),
        (
            "byte-limit",
            Limits {
                total_bytes: max_bytes,
                ..Limits::default()
            },
        ),
    ] {
        let dst = d.join(name);
        let limited = reader(backend.clone(), limits);
        assert!(matches!(
            limited.download_set(&r, &plan, &dst).await,
            Err(Error::Limit)
        ));
        assert!(!dst.join("ready").exists());
    }

    let beta_manifest = Key::from(format!(
        "fixture/projections/{}/checkpoint.json",
        original["members"]["beta"]["checkpoint_id"]
            .as_str()
            .unwrap()
    ));
    let member_bytes = backend
        .get(&beta_manifest)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let member: Value = serde_json::from_slice(&member_bytes).unwrap();
    let sst = member["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|file| file["name"].as_str().unwrap().ends_with(".sst"))
        .unwrap();
    let chunk = sst["chunks"][0]["sha256"].as_str().unwrap();
    backend
        .put(
            &Key::from(format!("fixture/blobs/{chunk}")),
            "damaged".into(),
        )
        .await
        .unwrap();
    let dst = d.join("corrupt-sst");
    assert!(matches!(
        read.download_set(&r, &plan, &dst).await,
        Err(Error::Integrity(_))
    ));
    assert!(!dst.join("ready").exists());
}

#[tokio::test]
async fn repeated_chunks_cost_one_put_and_get_per_attempt() {
    let temp = tempfile::tempdir().unwrap();
    let db = temp.path().join("db");
    fs::create_dir(&db).unwrap();
    fs::write(db.join("CURRENT"), b"base").unwrap();
    fs::write(db.join("00001.sst"), b"basebase").unwrap();
    let s = Arc::new(Meter::default());
    let w = ProjectionCheckpointStore::new(
        s.clone(),
        "fixture".into(),
        Limits {
            chunk_bytes: 4,
            ..Limits::default()
        },
        CreateCapability::AtomicCreateVerified,
    )
    .unwrap();
    let first = w.upload(temp.path(), "repeated").await.unwrap();
    assert_eq!(s.counts()[..2], [2, 2]);
    let second = w.upload(temp.path(), "repeated").await.unwrap();
    assert_eq!(s.counts()[..2], [4, 4]);
    assert_eq!(first.manifest_sha256, second.manifest_sha256);
    s.put(
        &Key::from(format!("fixture/blobs/{}", sha(b"base"))),
        "xxxx".into(),
    )
    .await
    .unwrap();
    assert!(matches!(
        w.upload(temp.path(), "repeated").await,
        Err(Error::Integrity(_))
    ));
}

// Only completed reads wholly inside the recovery interval contribute to these metrics.
fn serving_window(
    samples: Vec<(Instant, Instant, bool)>,
    start: Instant,
    end: Instant,
) -> (usize, Option<f64>, usize) {
    let mut latencies = Vec::new();
    let mut errors = 0;
    for (begin, finish, ok) in samples {
        if begin >= start && finish <= end {
            latencies.push(finish.duration_since(begin));
            errors += usize::from(!ok);
        }
    }
    latencies.sort_unstable();
    let rank = (latencies.len() * 99).div_ceil(100);
    let p99_us = rank
        .checked_sub(1)
        .map(|i| latencies[i].as_secs_f64() * 1_000_000.);
    (latencies.len(), p99_us, errors)
}

#[test]
fn serving_probe_covers_only_completed_recovery_reads() {
    let origin = Instant::now();
    let time = |n| origin + Duration::from_micros(n);
    let samples = vec![
        (time(0), time(11), false), // starts during warmup
        (time(10), time(12), true),
        (time(17), time(20), false),
        (time(19), time(30), false), // ends after the last replica is ready
        (time(30), time(42), false),
    ];
    assert_eq!(
        serving_window(samples.clone(), time(10), time(20)),
        (2, Some(3.), 1)
    );
    assert_eq!(serving_window(samples, time(21), time(29)), (0, None, 0));
}

// One invocation = one recovery mode and one resource envelope. See scripts/bench_projection_recovery.py.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "explicit benchmark"]
async fn measure_projection_recovery() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let mode = std::env::var("PROJECTION_BENCH_MODE").unwrap();
    let scale: u64 = std::env::var("PROJECTION_BENCH_ROWS")
        .unwrap()
        .parse()
        .unwrap();
    let copies: usize = std::env::var("PROJECTION_BENCH_COPIES")
        .unwrap()
        .parse()
        .unwrap();
    assert!((8..=262144).contains(&scale) && (1..=8).contains(&copies));
    let tmp = tempfile::tempdir().unwrap();
    let d = tmp.path();
    let source = d.join("source");
    let before_build = Instant::now();
    build(&source, scale);
    let build_ms = before_build.elapsed().as_secs_f64() * 1000.;
    let backend = Arc::new(Meter::default());
    let plan = roster();
    let limits = Limits::default();
    let remote = writer(backend.clone());
    let start_upload = Instant::now();
    let receipt = remote.upload_set(&source, "bench", &plan).await.unwrap();
    let publish_ms = start_upload.elapsed().as_secs_f64() * 1000.;
    let upload = backend.counts();
    let mut destinations = Vec::new();
    for n in 0..copies {
        let path = d.join(format!("copy-{n}"));
        if mode == "reopen" {
            reader(backend.clone(), limits.clone())
                .download_set(&receipt, &plan, &path)
                .await
                .unwrap();
            read_checked(&path.join("ready"), scale, 1, 2);
        }
        destinations.push(path);
    }
    let ready = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let serving = source.join("alpha/work");
    let signal = ready.clone();
    let done = stop.clone();
    let probe = std::thread::spawn(move || {
        let replica = ReplayReplica::open(&serving, true).unwrap();
        let mut log = Log {
            cuts: roster()["alpha"].clone(),
            suffix: 0,
            gap: false,
        };
        let ctl = ExecutionControl::new(Default::default(), Duration::from_secs(3600)).unwrap();
        let h = replica.admit(&mut log, &ctl).unwrap().unwrap();
        let mut samples = Vec::new();
        while !done.load(Ordering::Acquire) {
            let start = Instant::now();
            let ok = h
                .point(cut(1).partition, 1, 7, &ctl)
                .is_ok_and(|v| v.ids == Some(children(7, 0)));
            samples.push((start, Instant::now(), ok));
            signal.store(true, Ordering::Release);
            std::thread::sleep(Duration::from_millis(2));
        }
        samples
    });
    while !ready.load(Ordering::Acquire) {
        tokio::task::yield_now().await;
    }
    let head = Arc::new(std::sync::atomic::AtomicU64::new(1));
    if mode == "restore" {
        *backend.advance_on_get.lock().unwrap() = Some(head.clone());
    } else {
        head.store(3, Ordering::Release);
    }
    let before = backend.counts();
    let mut workers = tokio::task::JoinSet::new();
    let recovery_start = Instant::now();
    for path in destinations {
        let mode = mode.clone();
        let backend = backend.clone();
        let r = receipt.clone();
        let plan = plan.clone();
        let source_head = head.clone();
        workers.spawn(async move {
            let start = Instant::now();
            let base = match mode.as_str() {
                "build" => {
                    let input = path.clone();
                    tokio::task::spawn_blocking(move || build(&input, scale))
                        .await
                        .unwrap();
                    path
                }
                "restore" => {
                    reader(backend, Limits::default())
                        .download_set(&r, &plan, &path)
                        .await
                        .unwrap();
                    path.join("ready")
                }
                "reopen" => path.join("ready"),
                _ => panic!("unexpected mode"),
            };
            let baseline = start.elapsed();
            let (times, replicas) = tokio::task::spawn_blocking(move || {
                recover(&base, source_head.load(Ordering::Acquire), 2)
            })
            .await
            .unwrap();
            let ms = |d: Duration| d.as_secs_f64() * 1000.;
            let metrics = json!({
                "baseline_ms": ms(baseline),
                "open_ms": ms(times.open),
                "replay_ms": ms(times.replay),
                "first_verified_read_ms": ms(times.first_read.duration_since(start))
            });
            (metrics, times.first_read, replicas)
        });
    }
    let mut results = Vec::new();
    while let Some(r) = workers.join_next().await {
        results.push(r.unwrap());
    }
    stop.store(true, Ordering::Release);
    let recovery_end = results
        .iter()
        .map(|(_, first_read, _)| *first_read)
        .max()
        .unwrap();
    let (samples, p99_us, errors) =
        serving_window(probe.join().unwrap(), recovery_start, recovery_end);
    let validation_start = Instant::now();
    let mut metrics = Vec::new();
    for (timings, _, replicas) in results {
        check_rows(&replicas, scale, 3);
        metrics.push(timings);
    }
    let validation_ms = validation_start.elapsed().as_secs_f64() * 1000.;
    assert_eq!(errors, 0);
    assert_eq!(head.load(Ordering::Acquire), 3);
    let after = backend.counts();
    println!(
        "RECOVERY_RESULT {}",
        json!({
            "mode": mode,
            "rows": scale + 9,
            "copies": copies,
            "builder_ms": build_ms,
            "publish_ms": publish_ms,
            "upload_puts": upload[0],
            "upload_readbacks": upload[1],
            "upload_payload_bytes": upload[2],
            "upload_readback_bytes": upload[3],
            "recovery_gets": after[1] - before[1],
            "download_bytes": after[3] - before[3],
            "baseline_source_rows": if mode == "build" { (scale + 9) * copies as u64 } else { 0 },
            "sealed_offsets": [13, 26, 39],
            "suffix_events_per_replica": if mode == "reopen" { 6 } else { 9 },
            "target_offsets": [16, 29, 42],
            "lag_at_admission": 0,
            "validation_ms": validation_ms,
            "recovery_window_ms": recovery_end.duration_since(recovery_start).as_secs_f64() * 1000.,
            "serving_samples": samples,
            "serving_p99_us": p99_us,
            "serving_errors": errors,
            "replicas": metrics
        })
    );
}

#[path = "projection_set_support/capacity.rs"]
mod capacity;

#[path = "projection_set_support/destination.rs"]
mod destination;
