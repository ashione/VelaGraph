#![cfg(all(feature = "projection-sets", unix))]
use checkpoint_object_store::{
    projection_set::Roster, Limits, ProjectionCheckpointReader, Receipt,
};
use object_store::local::LocalFileSystem;
use serde_json::{json, Value};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
    sync::Arc,
    time::Duration,
};
use velagraph::{
    ordered_projection::{
        replay::{Event, Partition, Position, ReplayReplica, ReplaySource},
        View,
    },
    ExecutionControl,
};

struct Baseline(Position);
impl ReplaySource for Baseline {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        Ok(vec![self.0])
    }
    fn next_after(&mut self, after: Position) -> velagraph::Result<Option<Event>> {
        assert_eq!(after, self.0);
        Ok(None)
    }
}
fn invoke(cfg: &Path, at: u64) -> Output {
    let out = Command::new(env!("CARGO_BIN_EXE_projection-rebuild"))
        .arg(cfg)
        .arg(at.to_string())
        .output()
        .unwrap();
    eprintln!(
        "tick={at} exit={} stdout={:?} stderr={:?}",
        out.status,
        String::from_utf8_lossy(&out.stdout).trim(),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    out
}
fn ok(out: Output) -> String {
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}
fn file(path: &Path, value: Value) {
    fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap()
}
fn snapshot(cut: Position, value: u64) -> Value {
    json!({"cut":cut,"rows":[{"id":1,"entries":[{"id":value,"from":0,"to":2}]}]})
}
async fn open(root: &Path, dest: &Path, expected: Position) -> ReplayReplica {
    let release: Value =
        serde_json::from_slice(&fs::read(root.join("current.json")).unwrap()).unwrap();
    let cut: Position = serde_json::from_value(release["source"]["cut"].clone()).unwrap();
    assert_eq!(cut, expected);
    let receipt: Receipt = serde_json::from_value(release["receipt"].clone()).unwrap();
    assert_eq!(
        receipt.checkpoint_id,
        format!("tick-{}", release["tick"].as_u64().unwrap())
    );
    eprintln!("opened receipt {:?}, source offset {}", receipt, cut.offset);
    let store = Arc::new(LocalFileSystem::new_with_prefix(root.join("objects")).unwrap());
    let reader =
        ProjectionCheckpointReader::new(store, "rebuild".into(), Limits::default()).unwrap();
    reader
        .download_set(
            &receipt,
            &Roster::from([("member".into(), vec![cut])]),
            dest,
        )
        .await
        .unwrap();
    ReplayReplica::open(&dest.join("ready/member/db"), true).unwrap()
}
#[tokio::test]
async fn ticks_publish_once_and_recover_with_old_reader_alive() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("worker");
    let cfg = tmp.path().join("config.json");
    let input = tmp.path().join("snapshot.json");
    file(&cfg, json!({}));
    assert_eq!(ok(invoke(&cfg, 100)), "disabled");
    assert!(!root.exists());
    fs::create_dir(&root).unwrap();
    let mut config = json!({"enabled":true,"interval_seconds":10,"root":root,"snapshot":input,
        "estimated_peak_bytes":1<<20,"reserve_bytes":1<<20});
    file(&cfg, config.clone());
    let a = Position {
        partition: Partition {
            source: [7; 16],
            pair: 1,
            view: View::First,
        },
        offset: 41,
    };
    let b = Position { offset: 44, ..a };
    file(&input, snapshot(a, 101));
    assert_eq!(ok(invoke(&cfg, 100)), "published tick-100");
    let old = open(&root, &tmp.path().join("old"), a).await;
    let control = ExecutionControl::new(Default::default(), Duration::from_secs(30)).unwrap();
    let pinned = old.admit(&mut Baseline(a), &control).unwrap().unwrap();
    let old_row = || pinned.point(a.partition, 1, 1, &control).unwrap().ids;
    assert_eq!(old_row(), Some(vec![101]));
    let current = root.join("current.json");
    let original = fs::read(&current).unwrap();
    assert_eq!(ok(invoke(&cfg, 109)), "not due");
    config["reserve_bytes"] = json!(u64::MAX);
    file(&cfg, config.clone());
    let rejected = invoke(&cfg, 110);
    assert!(
        !rejected.status.success()
            && String::from_utf8_lossy(&rejected.stderr).contains("StorageFull"),
        "{rejected:?}"
    );
    assert!(!root.join("spool/pending-tick-110").exists());
    assert_eq!(fs::read(&current).unwrap(), original);
    config["reserve_bytes"] = json!(1 << 20);
    file(&cfg, config);
    // Hold the first real worker in its input read, after the pending slot is durable.
    // A separate contender has a regular snapshot, so a broken lock cannot hang it.
    use std::os::unix::fs::OpenOptionsExt;
    let fifo = tmp.path().join("blocked-input");
    assert!(Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap()
        .success());
    let blocked_cfg = tmp.path().join("blocked.json");
    let mut blocked: Value = serde_json::from_slice(&fs::read(&cfg).unwrap()).unwrap();
    blocked["snapshot"] = json!(fifo);
    file(&blocked_cfg, blocked);
    let mut worker = Command::new(env!("CARGO_BIN_EXE_projection-rebuild"))
        .arg(&blocked_cfg)
        .arg("110")
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let writer = loop {
        match fs::OpenOptions::new()
            .write(true)
            .custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32)
            .open(&fifo)
        {
            Ok(file) => break file,
            Err(e) if e.raw_os_error() == Some(rustix::io::Errno::NXIO.raw_os_error()) => {
                assert!(
                    std::time::Instant::now() < deadline && worker.try_wait().unwrap().is_none()
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(e) => panic!("{e}"),
        }
    };
    assert!(root.join("spool/pending-tick-110").is_dir());
    let contender = invoke(&cfg, 111);
    assert!(!contender.status.success(), "{contender:?}");
    assert_eq!(fs::read(&current).unwrap(), original);
    assert!(!root.join("spool/pending-tick-111").exists());
    worker.kill().unwrap();
    assert!(!worker.wait().unwrap().success());
    drop(writer);
    let mut bad = snapshot(b, 203);
    bad["rows"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":1,"entries":[]}));
    file(&input, bad);
    let malformed = invoke(&cfg, 110);
    assert!(
        !malformed.status.success()
            && String::from_utf8_lossy(&malformed.stderr).contains("strictly increasing"),
        "{malformed:?}"
    );
    assert_eq!(fs::read(&current).unwrap(), original);
    assert!(root.join("spool/pending-tick-110").is_dir());
    file(&input, snapshot(b, 202));
    // Force an actual catalog I/O error after verification, leaving the sealed member available.
    fs::create_dir(root.join("current.tmp")).unwrap();
    let failed = invoke(&cfg, 111);
    assert!(!failed.status.success());
    assert!(root.join("spool/pending-tick-110/member/db").is_dir());
    assert_eq!(fs::read(&current).unwrap(), original);
    assert_eq!(old_row(), Some(vec![101]));
    fs::remove_dir(root.join("current.tmp")).unwrap();
    // Restart must finish the original sealed image even if the upstream snapshot changes.
    file(&input, snapshot(Position { offset: 45, ..b }, 303));
    assert_eq!(ok(invoke(&cfg, 112)), "published tick-110");
    assert_eq!(ok(invoke(&cfg, 112)), "not due");
    let fresh = open(&root, &tmp.path().join("new"), b).await;
    let admitted = fresh.admit(&mut Baseline(b), &control).unwrap().unwrap();
    assert_eq!(
        admitted.point(b.partition, 1, 1, &control).unwrap().ids,
        Some(vec![202])
    );
    assert_eq!(old_row(), Some(vec![101]));
    let current_bytes = fs::read(&current).unwrap();
    file(&input, snapshot(a, 101));
    assert!(!invoke(&cfg, 120).status.success());
    assert_eq!(fs::read(&current).unwrap(), current_bytes);
    println!("ticks 100/109/110/111/112/120: disabled and not due, budget refusal, competing worker rejected, blocked worker killed, failed input and catalog retry; pinned offset 41 row=[101], recovered release tick-110 offset 44 row=[202], stale source refused");
}

struct Client {
    process: std::process::Child,
    input: std::process::ChildStdin,
    output: std::io::BufReader<std::process::ChildStdout>,
}
impl Client {
    fn connect(root: &Path, tick: u64, offset: u64) -> Self {
        Self::start(
            Command::new(env!("CARGO_BIN_EXE_projection-rebuild"))
                .arg("--read-current")
                .arg(root),
            tick,
            offset,
        )
    }
    fn start(cmd: &mut Command, tick: u64, offset: u64) -> Self {
        use std::process::Stdio;
        let mut process = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let input = process.stdin.take().unwrap();
        let output = std::io::BufReader::new(process.stdout.take().unwrap());
        let mut client = Self {
            process,
            input,
            output,
        };
        let hello = client.reply();
        assert_eq!(hello["generation"], format!("tick-{tick}"));
        assert_eq!(hello["cut"]["offset"], offset);
        client
    }
    fn reply(&mut self) -> Value {
        use std::io::BufRead;
        let mut line = String::new();
        assert!(
            self.output.read_line(&mut line).unwrap() > 0,
            "reader closed before reply"
        );
        serde_json::from_str(&line).unwrap()
    }
    fn point(&mut self, tick: u64, offset: u64, value: u64) {
        use std::io::Write;
        writeln!(self.input, "{}", json!({"time":1,"row_id":1})).unwrap();
        self.input.flush().unwrap();
        let row = self.reply();
        assert_eq!(row["generation"], format!("tick-{tick}"));
        assert_eq!(row["offset"], offset);
        assert_eq!(row["version"], 1);
        assert_eq!(row["ids"], json!([value]));
        eprintln!("client pid={} {row}", self.process.id());
    }
    fn disconnect(mut self) {
        drop(self.input);
        assert!(self.process.wait().unwrap().success());
    }
}
#[tokio::test]
async fn old_serving_copy_waits_for_both_processes() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("publisher");
    fs::create_dir(&root).unwrap();
    let cfg = temp.path().join("config.json");
    let input = temp.path().join("snapshot.json");
    let config = json!({"enabled":true,"interval_seconds":10,"root":root,"snapshot":input,
        "estimated_peak_bytes":1048576,"reserve_bytes":1048576,"collect_serving_cache":true});
    file(&cfg, config.clone());
    let a = Position {
        partition: Partition {
            source: [7; 16],
            pair: 1,
            view: View::First,
        },
        offset: 41,
    };
    file(&input, snapshot(a, 101));
    ok(invoke(&cfg, 100));
    // A previously issued immutable receipt remains usable after serving-copy GC.
    let saved: Value =
        serde_json::from_slice(&fs::read(root.join("current.json")).unwrap()).unwrap();
    let receipt: Receipt = serde_json::from_value(saved["receipt"].clone()).unwrap();
    let cache = root.join("leased-read-cache-v1");
    // Refuse a preexisting foreign directory; resume an interrupted empty initialization.
    fs::create_dir(&cache).unwrap();
    fs::write(cache.join("sentinel"), b"owned by caller").unwrap();
    let failure = invoke(&cfg, 101);
    assert!(!failure.status.success());
    assert_eq!(
        fs::read(cache.join("sentinel")).unwrap(),
        b"owned by caller"
    );
    fs::remove_file(cache.join("sentinel")).unwrap();
    let mut one = Client::connect(&root, 100, 41);
    let mut two = Client::connect(&root, 100, 41);
    assert_ne!(one.process.id(), two.process.id());
    let old = cache.join("tick-100/ready/member/db");
    let current = cache.join("tick-110/ready/member/db");
    let old_db = old.join("CURRENT");
    let file_before = fs::read(&old_db).unwrap();
    file(&input, snapshot(Position { offset: 44, ..a }, 202));
    assert!(ok(invoke(&cfg, 110)).contains("retained tick-100"));
    let mut fresh = Client::connect(&root, 110, 44);
    one.point(100, 41, 101);
    two.point(100, 41, 101);
    fresh.point(110, 44, 202);
    one.disconnect();
    // Each tick is a different collector process. A new process must still honor reader two.
    assert!(ok(invoke(&cfg, 111)).contains("retained tick-100"));
    assert_eq!(fs::read(&old_db).unwrap(), file_before);
    two.point(100, 41, 101);
    use std::os::unix::process::ExitStatusExt;
    two.process.kill().unwrap();
    let status = two.process.wait().unwrap();
    assert_eq!(status.signal(), Some(9));
    eprintln!("last old reader terminated: {status}");
    let mut opt_out = config.clone();
    opt_out
        .as_object_mut()
        .unwrap()
        .remove("collect_serving_cache");
    file(&cfg, opt_out);
    assert_eq!(ok(invoke(&cfg, 112)), "not due");
    assert!(old_db.is_file());
    file(&cfg, config);
    assert!(ok(invoke(&cfg, 112)).contains("collected tick-100"));
    assert!(!cache.join("tick-100").exists());
    assert!(current.join("CURRENT").is_file());
    fresh.point(110, 44, 202);
    assert_eq!(ok(invoke(&cfg, 113)), "not due");
    let restore = temp.path().join("old-receipt-restore");
    let objects = Arc::new(LocalFileSystem::new_with_prefix(root.join("objects")).unwrap());
    ProjectionCheckpointReader::new(objects, "rebuild".into(), Limits::default())
        .unwrap()
        .download_set(
            &receipt,
            &Roster::from([("member".into(), vec![a])]),
            &restore,
        )
        .await
        .unwrap();
    let restored = velagraph::ordered_projection::replay::BaselineReader::open(
        &restore.join("ready/member/db"),
        a,
    )
    .unwrap();
    let result = restored
        .point(
            1,
            1,
            &ExecutionControl::new(Default::default(), Duration::from_secs(5)).unwrap(),
        )
        .unwrap();
    assert_eq!(result.ids, Some(vec![101]));
    eprintln!("after last reader exited: old serving directory absent; old immutable receipt restored row {:?}",result.ids);
    fresh.disconnect();
}

#[path = "periodic/selected.rs"]
mod selected;
