//! Crash after restore, while only one database can admit reads.
use super::*;
use partial_reopen::Suffix;
use std::{os::unix::process::ExitStatusExt, path::PathBuf, process::Command};

const ROOT: &str = "VELAGRAPH_PROJECTION_REPLAY_EXIT";
const BOUND: Duration = Duration::from_secs(30);

// The same three events per partition as partial_reopen. Beta's first
// event alone creates row 1 and a stored empty row 3. Record every pull
// so a restart that refetches event 40 cannot repair the evidence.
struct Feed {
    source: Suffix,
    pulls: Vec<u64>,
}

impl Feed {
    fn new(cuts: &[Position], through: u64) -> Self {
        Self {
            source: Suffix::new(cuts, through),
            pulls: vec![],
        }
    }
}

impl ReplaySource for Feed {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        self.source.watermarks()
    }

    fn next_after(&mut self, after: Position) -> velagraph::Result<Option<Event>> {
        self.pulls.push(after.offset);
        let mut next = self.source.next_after(after)?;
        if after == cut(3) {
            if let Some(event) = &mut next {
                event.changes.push(RowChange::Set {
                    id: 3,
                    entries: vec![],
                });
            }
        }
        Ok(next)
    }
}

fn open(dir: &Path, name: &str) -> ReplayReplica {
    ReplayReplica::open(&dir.join("ready").join(name).join("db"), true).unwrap()
}

#[test]
#[ignore = "subprocess holding both writable RocksDB handles"]
fn worker() {
    let Some(dir) = std::env::var_os(ROOT).map(PathBuf::from) else {
        return;
    };
    let plan = roster();
    let alpha = open(&dir, "alpha");
    let beta = open(&dir, "beta");
    let ctl = control();
    let batch = NonZeroUsize::new(1).unwrap();
    let mut complete = Feed::new(&plan["alpha"], 42);
    for round in 1..=3 {
        assert_eq!(
            alpha
                .catch_up(&mut complete, batch, &ctl)
                .unwrap()
                .is_some(),
            round == 3
        );
    }
    let mut missing = Feed::new(&plan["beta"], 40);
    assert!(beta.catch_up(&mut missing, batch, &ctl).unwrap().is_none());
    assert!(beta.catch_up(&mut missing, batch, &ctl).unwrap().is_none());
    assert_eq!(missing.pulls, [39, 40]);
    assert_eq!(missing.watermarks().unwrap()[0].offset, 42);
    assert!(beta.admit(&mut missing, &ctl).unwrap().is_none());
    let pos = beta.position(cut(3).partition).unwrap();
    assert_eq!(pos.offset, 40);
    verify(&alpha, &plan["alpha"]);
    // Signal only after synchronous apply and failed full-target admission.
    let marker = json!({"pid":std::process::id(),"beta":pos,"pulls":missing.pulls});
    fs::write(dir.join("signal.tmp"), serde_json::to_vec(&marker).unwrap()).unwrap();
    fs::rename(dir.join("signal.tmp"), dir.join("signal")).unwrap();
    let start = Instant::now();
    while start.elapsed() < BOUND {
        std::thread::park_timeout(BOUND.saturating_sub(start.elapsed()));
    }
    panic!("parent did not terminate the replay worker");
}

fn interrupt(dir: &Path) {
    let mut worker = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "replay_exit::worker", "--nocapture"])
        .env(ROOT, dir)
        .spawn()
        .unwrap();
    let start = Instant::now();
    let signal = dir.join("signal");
    while !signal.exists() {
        assert!(
            worker.try_wait().unwrap().is_none(),
            "replay worker exited early"
        );
        if start.elapsed() >= BOUND {
            worker.kill().unwrap();
            worker.wait().unwrap();
            panic!("no confirmed partial apply");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    worker.kill().unwrap();
    let status = worker.wait().unwrap();
    assert_eq!(status.signal(), Some(9));
    let marker: Value = serde_json::from_slice(&fs::read(signal).unwrap()).unwrap();
    let expected = Position {
        offset: 40,
        ..cut(3)
    };
    assert_eq!(
        marker,
        json!({"pid":worker.id(),"beta":expected,"pulls":[39,40]})
    );
    eprintln!("SIGKILL {marker}");
}

// Offline only. No serving handle exists yet. Check the V2 bytes directly
// using the ordered-projection key layout (First view, three literal entries
// too short for peer reuse). Never lower the source watermark to inspect rows.
fn inspect_beta(dir: &Path, partial: bool) {
    let db = rocksdb::DB::open_for_read_only(
        &rocksdb::Options::default(),
        dir.join("ready/beta/db"),
        false,
    )
    .unwrap();
    let key = |tag| [vec![tag], 3u64.to_be_bytes().to_vec(), vec![0]].concat();
    let get = |id: u64| {
        let mut k = key(b'R');
        k.extend(id.to_be_bytes());
        k.extend((!2u64).to_be_bytes());
        db.get(k).unwrap()
    };
    let version = if partial { 2u64 } else { 1 };
    assert_eq!(db.get(key(b'H')).unwrap().unwrap(), version.to_be_bytes());
    let cursor = db.get(key(b'C')).unwrap();
    assert_eq!(cursor, partial.then(|| 40u64.to_be_bytes().to_vec()));
    eprintln!("offline beta V{version} cursor={cursor:?}");
    for id in [0, 1, 3] {
        let mut raw = vec![1u8];
        if id != 3 {
            for child in children(id, 1) {
                raw.extend(child.to_be_bytes());
                raw.extend(0i64.to_be_bytes());
                raw.extend(2i64.to_be_bytes());
            }
        }
        let value = get(id);
        assert_eq!(value, partial.then_some(raw));
        eprintln!(
            "before replay beta head={version} id={id} V2 digest={:?}",
            value.as_deref().map(sha)
        );
    }
}

// Keep the final targets available but make any repair by replay impossible.
struct WatermarksOnly<'a> {
    cuts: &'a [Position],
    sampled: bool,
}

impl ReplaySource for WatermarksOnly<'_> {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        self.sampled = true;
        Ok(self
            .cuts
            .iter()
            .map(|&cut| Position {
                offset: cut.offset + 3,
                ..cut
            })
            .collect())
    }

    fn next_after(&mut self, _: Position) -> velagraph::Result<Option<Event>> {
        panic!("admission after completed replay must not fetch an event")
    }
}

fn admit_without_replay<'r>(
    replica: &'r ReplayReplica,
    cuts: &[Position],
) -> Option<ServingProjection<'r>> {
    let mut source = WatermarksOnly {
        cuts,
        sampled: false,
    };
    let handle = replica.admit(&mut source, &control()).unwrap();
    assert!(source.sampled, "admission skipped the current watermarks");
    handle
}

fn verify(replica: &ReplayReplica, cuts: &[Position]) {
    let ctl = control();
    let h = admit_without_replay(replica, cuts).unwrap();
    for &pos in cuts {
        let part = pos.partition;
        let (version, ids): (u64, &[u64]) = match part.pair {
            1 => (4, &[0, 2]),
            2 => (3, &[0]),
            3 => (4, &[0, 1, 2, 3]),
            _ => unreachable!(),
        };
        let q = h.queryable_position(part, &ctl).unwrap();
        assert_eq!(
            q,
            QueryablePosition {
                applied: Position {
                    offset: pos.offset + 3,
                    ..pos
                },
                version
            }
        );
        let page = h.scan_row_ids(part, None, 8, &ctl).unwrap();
        assert_eq!(page.ids, ids);
        assert!(page.next.is_none());
        for &id in ids {
            let row = h.point(part, 1, id, &ctl).unwrap();
            let expected = match id {
                0 => vec![10, 5, 10],
                1 | 2 => vec![9, 4, 9],
                3 => vec![],
                _ => unreachable!(),
            };
            assert_eq!(row.version, q.version);
            assert_eq!(row.ids, Some(expected));
            eprintln!(
                "pair={} offset={} id={id} {row:?}",
                part.pair, q.applied.offset
            );
        }
        let missing = h.point(part, 1, 4, &ctl).unwrap();
        assert_eq!((missing.version, missing.ids), (q.version, None));
        eprintln!("pair={} id=4 missing at V{}", part.pair, q.version);
    }
}

#[test]
#[ignore = "fresh process opening the completed replica without replay"]
fn completed_reader() {
    use std::io::Write;
    let Some(dir) = std::env::var_os(ROOT).map(PathBuf::from) else {
        return;
    };
    for (name, cuts) in roster() {
        let replica = open(&dir, &name);
        for &cut in &cuts {
            let actual = replica.position(cut.partition).unwrap();
            assert_eq!(
                actual,
                Position {
                    offset: cut.offset + 3,
                    ..cut
                }
            );
            eprintln!(
                "cold {name} pair={} durable={}",
                cut.partition.pair, actual.offset
            );
        }
        verify(&replica, &cuts);
    }
    // A zero-match libtest invocation cannot produce this acknowledgement.
    let mut marker = fs::File::create_new(dir.join("verified.pid")).unwrap();
    write!(marker, "{}", std::process::id()).unwrap();
}

fn reopen_completed(dir: &Path) {
    let marker = dir.join("verified.pid");
    assert!(!marker.try_exists().unwrap());
    let mut reader = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "replay_exit::completed_reader",
            "--nocapture",
        ])
        .env(ROOT, dir)
        .spawn()
        .unwrap();
    let start = Instant::now();
    loop {
        if let Some(status) = reader.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        if start.elapsed() >= BOUND {
            reader.kill().unwrap();
            reader.wait().unwrap();
            panic!("completed replica did not reopen");
        }
        std::thread::park_timeout(Duration::from_millis(10));
    }
    assert_eq!(fs::read_to_string(marker).unwrap(), reader.id().to_string());
    eprintln!(
        "fresh reader pid={} verified both databases with watermarks only",
        reader.id()
    );
}

#[tokio::test]
async fn killed_replay_preserves_partial_rows_before_redelivery() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let input = root.join("sealed");
    fs::create_dir(&input).unwrap();
    publisher_exit::seal(&input, 0);
    let plan = roster();
    let backend = Arc::new(Meter::default());
    let receipt = writer(backend.clone())
        .upload_set(&input, "baseline", &plan)
        .await
        .unwrap();
    let reader = reader(backend, Limits::default());
    let candidate = root.join("candidate");
    let reference = root.join("reference");
    for dst in [&candidate, &reference] {
        reader.download_set(&receipt, &plan, dst).await.unwrap();
    }
    eprintln!("receipt={} cuts=[13,26,39]", receipt.manifest_sha256);
    interrupt(&candidate);

    // The unplayed control must lack both the cursor advance and the
    // V2 records. Neither copy has been supplied any event by the parent.
    inspect_beta(&reference, false);
    inspect_beta(&candidate, true);
    let ctl = control();
    let single = NonZeroUsize::new(1).unwrap();
    let alpha = open(&candidate, "alpha");
    let beta = open(&candidate, "beta");
    let part = cut(3).partition;
    for (name, cuts) in &plan {
        let untouched = open(&reference, name);
        for &cut in cuts {
            assert_eq!(untouched.position(cut.partition).unwrap(), cut);
        }
        assert!(admit_without_replay(&untouched, cuts).is_none());
        eprintln!("{name} untouched denied with watermarks only");
    }
    assert_eq!(
        beta.position(part).unwrap(),
        Position {
            partition: part,
            offset: 40
        }
    );
    verify(&alpha, &plan["alpha"]);
    let mut missing = Feed::new(&plan["beta"], 40);
    assert!(beta.admit(&mut missing, &ctl).unwrap().is_none());
    assert!(beta.catch_up(&mut missing, single, &ctl).unwrap().is_none());
    assert_eq!(missing.pulls, [40]);
    assert_eq!(beta.position(part).unwrap().offset, 40);
    eprintln!("cold alpha=[16,29] admitted; beta=40 target=42 denied");

    let mut resumed = Feed::new(&plan["beta"], 42);
    assert!(beta.catch_up(&mut resumed, single, &ctl).unwrap().is_none());
    assert_eq!(beta.position(part).unwrap().offset, 41);
    assert!(beta.catch_up(&mut resumed, single, &ctl).unwrap().is_some());
    assert_eq!(resumed.pulls, [40, 41]);
    eprintln!("resumed batch=1 pulls={:?}", resumed.pulls);
    for (name, actual) in [("alpha", &alpha), ("beta", &beta)] {
        let cuts = &plan[name];
        let oracle = open(&reference, name);
        let mut full = Feed::new(cuts, 42);
        assert!(oracle
            .catch_up(&mut full, NonZeroUsize::new(3).unwrap(), &ctl)
            .unwrap()
            .is_some());
        eprintln!("{name} uninterrupted batch=3 pulls={:?}", full.pulls);
        verify(&oracle, cuts);
        eprintln!("{name} candidate batch=1");
        verify(actual, cuts);
        // Explicitly redeliver even the first event, which would regress row 0.
        for &cut in cuts {
            let first = full.next_after(cut).unwrap().unwrap();
            actual.apply(&first, &ctl).unwrap();
        }
        eprintln!("{name} after duplicate first events");
        verify(actual, cuts);
    }
    drop((alpha, beta));
    reopen_completed(&candidate);
}
