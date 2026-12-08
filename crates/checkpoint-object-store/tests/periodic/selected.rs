use super::*;

struct Fixture {
    dir: tempfile::TempDir,
    root: std::path::PathBuf,
    cfg: std::path::PathBuf,
    input: std::path::PathBuf,
}

impl Fixture {
    fn new(collect: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("publisher");
        fs::create_dir(&root).unwrap();
        let cfg = dir.path().join("config.json");
        let input = dir.path().join("snapshot.json");
        file(
            &cfg,
            json!({"enabled":true,"interval_seconds":10,"root":root,"snapshot":input,
            "estimated_peak_bytes":1048576,"reserve_bytes":1048576,"collect_serving_cache":collect}),
        );
        Self {
            dir,
            root,
            cfg,
            input,
        }
    }
    fn publish(&self, tick: u64, offset: u64, value: u64) -> std::path::PathBuf {
        let cut = Position {
            partition: Partition {
                source: [7; 16],
                pair: 1,
                view: View::First,
            },
            offset,
        };
        file(&self.input, snapshot(cut, value));
        assert!(ok(invoke(&self.cfg, tick)).contains(&format!("published tick-{tick}")));
        let saved = self.dir.path().join(format!("release-{tick}.json"));
        fs::copy(self.root.join("current.json"), &saved).unwrap();
        saved
    }
    fn select(&self, saved: &Path) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_projection-rebuild"));
        cmd.arg("--read-selected").arg(&self.root).arg(saved);
        cmd
    }
}

fn unavailable(out: Output) {
    assert!(!out.status.success());
    assert!(
        out.stdout.is_empty(),
        "issued a session before rejecting the selection"
    );
    let error = String::from_utf8(out.stderr).unwrap();
    assert!(error.contains("selected release unavailable"), "{error}");
    eprintln!(
        "selected reader exit={} stderr={}",
        out.status,
        error.trim()
    );
}

#[test]
fn selected_before_eviction_cannot_resurrect_old_copy() {
    let f = Fixture::new(true);
    let old = f.publish(100, 41, 101);
    let old_dir = f.root.join("leased-read-cache-v1/tick-100");
    let mut pinned = Client::start(&mut f.select(&old), 100, 41);
    // The caller sends its frozen selection to the read process only after GC.
    // A rendezvous in each direction orders selection, retirement and admission.
    std::thread::scope(|scope| {
        let (selected, captured) = std::sync::mpsc::sync_channel(0);
        let (resume, gate) = std::sync::mpsc::sync_channel(0);
        let f = &f;
        let delayed = scope.spawn(move || {
            let frozen = f.dir.path().join("selected-by-delayed-reader.json");
            fs::copy(f.root.join("current.json"), &frozen).unwrap();
            selected.send(()).unwrap();
            gate.recv_timeout(Duration::from_secs(30)).unwrap();
            f.select(&frozen).output().unwrap()
        });
        captured.recv_timeout(Duration::from_secs(30)).unwrap();
        let new = f.publish(110, 44, 202);
        pinned.point(100, 41, 101);
        let mut fresh = Client::start(&mut f.select(&new), 110, 44);
        fresh.point(110, 44, 202);
        pinned.disconnect();
        assert!(ok(invoke(&f.cfg, 111)).contains("collected tick-100"));
        assert!(!old_dir.exists());
        resume.send(()).unwrap();
        unavailable(delayed.join().unwrap());
        assert!(!old_dir.exists());
        // Keep the tick, cut and checkpoint ID. An altered manifest or source
        // digest must not borrow the verified current generation's lease.
        for (section, field) in [("receipt", "manifest_sha256"), ("source", "sha256")] {
            let mut altered: Value = serde_json::from_slice(&fs::read(&new).unwrap()).unwrap();
            altered[section][field] = json!("0".repeat(64));
            let wrong = f.dir.path().join("wrong.json");
            file(&wrong, altered);
            unavailable(f.select(&wrong).output().unwrap());
        }
        fresh.point(110, 44, 202);
        fresh.disconnect();
    });
}

// Observe a real file open after the first release comparison. Holding the
// generation lock prevents the process from acquiring its lease before publish.
#[cfg(target_os = "linux")]
#[test]
fn publication_between_selection_and_lease_is_rechecked() {
    use rustix::fs::inotify::{self, CreateFlags, Reader, WatchFlags};
    use std::{fs::File, mem::MaybeUninit, process::Stdio, time::Instant};
    let f = Fixture::new(false);
    let old = f.publish(100, 41, 101);
    Client::start(&mut f.select(&old), 100, 41).disconnect();
    let dir = f.root.join("leased-read-cache-v1/tick-100");
    let guard = File::open(&dir).unwrap();
    guard.lock().unwrap();
    let events = inotify::init(CreateFlags::CLOEXEC | CreateFlags::NONBLOCK).unwrap();
    inotify::add_watch(&events, dir.join("digest"), WatchFlags::OPEN).unwrap();
    let mut buf = [MaybeUninit::uninit(); 256];
    let mut reader = Reader::new(&events, &mut buf);
    let pending = f
        .select(&old)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        match reader.next() {
            Ok(_) => break,
            Err(rustix::io::Errno::AGAIN) if Instant::now() < end => std::thread::yield_now(),
            result => panic!("did not observe validated selection before lease: {result:?}"),
        }
    }
    eprintln!("old digest opened; generation lock still exclusive");
    let new = f.publish(110, 44, 202);
    drop(guard);
    unavailable(pending.wait_with_output().unwrap());
    let mut fresh = Client::start(&mut f.select(&new), 110, 44);
    fresh.point(110, 44, 202);
    fresh.disconnect();
}

#[test]
fn sealed_retry_cannot_relabel_graph_or_generation() {
    let f = Fixture::new(true);
    let mut config: Value = serde_json::from_slice(&fs::read(&f.cfg).unwrap()).unwrap();
    config["owner"] = json!({"graph":7,"generation":3});
    file(&f.cfg, config.clone());
    let old = f.publish(100, 41, 101);
    let record: Value = serde_json::from_slice(&fs::read(&old).unwrap()).unwrap();
    let cut: Position = serde_json::from_value(record["source"]["cut"].clone()).unwrap();
    config["owner"]["generation"] = json!(4);
    file(&f.cfg, config.clone());
    file(&f.input, snapshot(Position { offset: 44, ..cut }, 202));
    fs::create_dir(f.root.join("current.tmp")).unwrap();
    assert!(!invoke(&f.cfg, 110).status.success());
    fs::remove_dir(f.root.join("current.tmp")).unwrap();
    let saved: Value = serde_json::from_slice(
        &fs::read(f.root.join("spool/pending-tick-110/member/build.json")).unwrap(),
    )
    .unwrap();
    for owner in [
        json!({"graph":8,"generation":4}),
        json!({"graph":7,"generation":5}),
    ] {
        let mut wrong = config.clone();
        wrong["owner"] = owner;
        file(&f.cfg, wrong);
        assert!(!invoke(&f.cfg, 111).status.success());
        assert_eq!(
            fs::read(f.root.join("current.json")).unwrap(),
            fs::read(&old).unwrap()
        );
    }
    file(&f.cfg, config);
    assert!(ok(invoke(&f.cfg, 112)).contains("published tick-110"));
    let final_record: Value =
        serde_json::from_slice(&fs::read(f.root.join("current.json")).unwrap()).unwrap();
    assert_eq!(final_record["build"], saved);
    assert_eq!(final_record["source"]["cut"]["offset"], 44);
}

#[test]
fn selected_reader_rejects_another_build_at_the_same_cut() {
    let original = Fixture::new(false);
    let other = Fixture::new(false);
    for fixture in [&original, &other] {
        let mut cfg: Value = serde_json::from_slice(&fs::read(&fixture.cfg).unwrap()).unwrap();
        cfg["owner"] = json!({"graph":7,"generation":3});
        file(&fixture.cfg, cfg);
    }
    let saved = original.publish(100, 41, 101);
    let impostor = other.publish(100, 41, 999);
    Client::start(&mut original.select(&saved), 100, 41).disconnect();
    Client::start(&mut other.select(&impostor), 100, 41).disconnect();
    let member_db = "leased-read-cache-v1/tick-100/ready/member/db";
    let expected = original.root.join(member_db);
    let parked = original.dir.path().join("original-db");
    fs::rename(&expected, &parked).unwrap();
    fs::rename(other.root.join(member_db), &expected).unwrap();
    let out = original.select(&saved).output().unwrap();
    assert!(!out.status.success());
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("disagrees with the published build"));
    fs::rename(&expected, other.root.join(member_db)).unwrap();
    fs::rename(&parked, &expected).unwrap();
    let mut reader = Client::start(&mut original.select(&saved), 100, 41);
    reader.point(100, 41, 101);
    reader.disconnect();
}
