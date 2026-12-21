//! Archive replay across consumer and storage process failures before publication.
use super::*;
use serde_json::Value as Json;
use std::{
    fs,
    io::{Read as _, Write as _},
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Child, Command, Stdio},
};

const MARKER: u64 = 90;

async fn stores(path: &Path, reopen: bool) -> anyhow::Result<Fixture> {
    let cluster = Cluster::new();
    let mut nodes = Vec::new();
    for shard in [9, 7, 8] {
        let node = cluster
            .in_group(shard)
            .start_durable(1, path.join(shard.to_string()))
            .await?;
        let node = if reopen {
            node.raft
                .wait(Some(TIMEOUT))
                .metrics(|m| m.current_leader == Some(1), "reopened")
                .await?;
            node
        } else {
            initialize(node, shard).await
        };
        nodes.push(Arc::new(node));
    }
    Ok(Fixture { cluster, nodes })
}

fn pos(coord: &Json) -> i64 {
    let file = coord[0]
        .as_str()
        .unwrap()
        .strip_prefix("probe-bin.")
        .unwrap();
    (file.parse::<i64>().unwrap() << 32) | coord[1].as_i64().unwrap()
}

async fn evidence(
    read: &Reader,
    session: &Session,
    image: Publication,
    amounts: [i64; 2],
    cuts: [i64; 2],
) {
    read.check_view(
        Publication {
            graph_version: session.version,
            ..image
        },
        session,
        amounts,
    )
    .await;
    assert!(has_cuts(read, session, cuts).await);
}

async fn has_cuts(read: &Reader, s: &Session, cuts: [i64; 2]) -> bool {
    for (partition, cut) in [7, 8].into_iter().zip(cuts) {
        let rows = read
            .rows(s, partition, &format!("g.V({MARKER}).values('source_cut')"))
            .await;
        if rows
            != [value(
                QualifiedElement::Vertex {
                    partition,
                    id: MARKER,
                },
                Value::Integer(cut),
            )]
        {
            return false;
        }
    }
    true
}

async fn released(read: &Reader, expected: Publication, amounts: [i64; 2]) {
    let (active, session) = read.enter().await;
    assert_eq!(active, expected);
    read.check_view(active, &session, amounts).await;
    read.close(session).await;
}

fn copy_checkpoint(from: &Path, to: &Path) -> std::io::Result<()> {
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let dest = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            fs::create_dir(&dest)?;
            copy_checkpoint(&entry.path(), &dest)?;
        } else {
            fs::copy(entry.path(), dest)?;
        }
    }
    Ok(())
}

fn consumer(archive: &Path, cursor: &Path, address: SocketAddr, image: Publication) -> Command {
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .unwrap()
        .join("scripts/probe_innodb_shard_ack.py");
    let mut cmd = Command::new("python3");
    cmd.arg(script)
        .arg(archive)
        .arg(cursor)
        .arg(address.to_string())
        .arg(image.rows()[0].to_string())
        .arg(MARKER.to_string())
        .arg("--basedir")
        .arg(std::env::var_os("VELA_MARIADB_BASEDIR").unwrap_or_else(|| "/usr".into()));
    cmd
}
async fn run(mut cmd: Command) -> anyhow::Result<std::process::Output> {
    Ok(tokio::task::spawn_blocking(move || cmd.output()).await??)
}

async fn contents(read: &Reader, s: &Session) -> Vec<Vec<QueryRow>> {
    let mut result = Vec::new();
    for partition in [7, 8] {
        const QUERIES: &[&str] = &[
            "g.V().valueMap('amount','source_cut','dataset','generation','mapping','graph_version')",
            "g.E()", "g.V().out('transfer').path()", "g.V().in('transfer').path()",
        ];
        for q in QUERIES {
            result.push(read.rows(s, partition, q).await);
        }
    }
    result
}

#[derive(Debug, PartialEq)]
struct Outcome {
    original_ids_and_status: Vec<(Json, Json)>,
    published: Publication,
    latest: u64,
    latest_contents: Vec<Vec<QueryRow>>,
    data_contents: Vec<Vec<QueryRow>>,
    first_commit_contents: Vec<Vec<QueryRow>>,
    old_contents: Vec<Vec<QueryRow>>,
    consumer_cut: Json,
}

struct Seed<'a> {
    sql: &'a Json,
    archive: &'a Path,
    active: Publication,
    image: Publication,
    old: [i64; 2],
    baseline: u64,
}
impl Seed<'_> {
    fn invalid_archive(&self, wrong_dataset: bool) -> anyhow::Result<tempfile::TempDir> {
        let Self { sql, archive, .. } = *self;
        let input = tempfile::tempdir()?;
        let mut manifest = sql.clone();
        if wrong_dataset {
            // The log bytes and cut are identical; only the input dataset claim differs.
            manifest["graph"]["projection"]["source"][0] = (self.sql["graph"]["projection"]
                ["source"][0]
                .as_u64()
                .unwrap()
                ^ 1)
            .into();
            fs::copy(
                archive.join(sql["rotated_commit"][0].as_str().unwrap()),
                input
                    .path()
                    .join(sql["rotated_commit"][0].as_str().unwrap()),
            )?;
        }
        let predecessor = sql["writer_commit"][0].as_str().unwrap();
        fs::copy(archive.join(predecessor), input.path().join(predecessor))?;
        fs::write(
            input.path().join("sql-and-receipts.json"),
            serde_json::to_vec(&manifest)?,
        )?;
        Ok(input)
    }

    async fn rejections(
        &self,
        read: &Reader,
        addr: SocketAddr,
        cursor: &Path,
        cases: &[bool],
    ) -> anyhow::Result<()> {
        let Self {
            sql,
            active,
            image,
            old,
            baseline,
            ..
        } = *self;
        let before = active.source_cut;
        let snapshot = read.open(None).await;
        assert_eq!(snapshot.version, baseline);
        let untouched = contents(read, &snapshot).await;
        read.close(snapshot).await;
        for &wrong_dataset in cases {
            let input = self.invalid_archive(wrong_dataset)?;
            let cmd = consumer(input.path(), cursor, addr, image);
            let out = run(cmd).await?;
            let expected = if wrong_dataset {
                "HTTP 409 precondition_failed; original ID absent".to_owned()
            } else {
                format!(
                    "missing rotated suffix: {}",
                    sql["rotated_commit"][0].as_str().unwrap()
                )
            };
            assert_eq!(out.status.code(), Some(1));
            assert_eq!(String::from_utf8_lossy(&out.stderr).trim(), expected);
            assert!(out.stdout.is_empty());
            let s = read.open(None).await;
            assert_eq!(s.version, baseline);
            assert_eq!(contents(read, &s).await, untouched);
            evidence(read, &s, image, old, [before; 2]).await;
            read.close(s).await;
            assert_eq!(
                serde_json::from_slice::<Json>(&fs::read(cursor)?)?,
                sql["writer_commit"]
            );
            released(read, active, old).await;
            eprintln!(
                "{expected}; latest V{baseline}, cursor {}, public V{}",
                sql["writer_commit"], active.graph_version
            );
        }
        Ok(())
    }
}

const STORAGE_WORKER: &str =
    "managed_gateway::tests::cutover_tests::shared::archive_ack::archive_storage_worker";

#[derive(serde::Serialize, serde::Deserialize)]
struct StorageEndpoints {
    http: SocketAddr,
    grpc: SocketAddr,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "private durable storage process for the archive recovery test"]
async fn archive_storage_worker() -> anyhow::Result<()> {
    let store = std::path::PathBuf::from(std::env::var("VELA366_STORAGE_DIRECTORY")?);
    let signal = std::path::PathBuf::from(std::env::var("VELA366_STORAGE_READY")?);
    let fixture = stores(&store, true).await?;
    let gateway = fixture.gateway().await;
    let bind = "127.0.0.1:0".parse()?;
    let http = gateway.bind_http(bind, TIMEOUT).await?;
    let grpc = gateway.bind_grpc(bind, TIMEOUT).await?;
    let endpoints = StorageEndpoints {
        http: http.local_addr(),
        grpc: grpc.local_addr(),
    };
    let mut ready = tempfile::NamedTempFile::new_in(signal.parent().unwrap())?;
    ready.write_all(&serde_json::to_vec(&endpoints)?)?;
    ready.persist_noclobber(signal)?;
    // The parent forces process death at a verified boundary. EOF also lets
    // a worker exit if the supervisor disappears before the intended kill.
    let _ = std::io::stdin().read(&mut [0u8; 1])?;
    anyhow::bail!("storage supervisor disconnected before simulated failure");
}

struct ArchiveStorage(Child);
impl ArchiveStorage {
    async fn start(
        store: &Path,
        signals: &Path,
        phase: usize,
    ) -> anyhow::Result<(Self, StorageEndpoints)> {
        let signal = signals.join(format!("ready-{phase}.json"));
        let log_path = signals.join(format!("worker-{phase}.log"));
        let log = fs::File::create(&log_path)?;
        let mut host = Self(
            Command::new(std::env::current_exe()?)
                .args(["--exact", STORAGE_WORKER, "--ignored", "--nocapture"])
                .env("VELA366_STORAGE_DIRECTORY", store)
                .env("VELA366_STORAGE_READY", &signal)
                .stdin(Stdio::piped())
                .stdout(log.try_clone()?)
                .stderr(log)
                .spawn()?,
        );
        let endpoints = tokio::time::timeout(TIMEOUT + TIMEOUT, async {
            loop {
                if let Some(status) = host.0.try_wait()? {
                    anyhow::bail!(
                        "storage process exited {status}: {}",
                        fs::read_to_string(&log_path)?
                    );
                }
                if signal.is_file() {
                    break Ok::<_, anyhow::Error>(serde_json::from_slice(&fs::read(&signal)?)?);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        Ok((host, endpoints))
    }

    fn crash(mut self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.0.try_wait()?.is_none(),
            "storage process stopped before SIGKILL"
        );
        self.0.kill()?;
        anyhow::ensure!(
            self.0.wait()?.signal() == Some(9),
            "storage process did not exit by SIGKILL"
        );
        Ok(())
    }
}

impl Drop for ArchiveStorage {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn recover_after_storage_crashes(
    seed: &Seed<'_>,
    reference: &Outcome,
    branch: &Path,
    cursor: &Path,
    new: [i64; 2],
    after: i64,
) -> anyhow::Result<Outcome> {
    let Seed {
        sql,
        archive,
        active,
        image: seed_image,
        old,
        baseline,
    } = *seed;
    let before = active.source_cut;
    let signals = tempfile::tempdir()?;
    let mut receipts = Vec::<Json>::new();
    let mut image = seed_image;
    let mut expected_previous = (baseline, old, [before; 2]);
    let mut old_contents = None;
    let mut first_commit_contents = None;
    for (phase, stop) in [Some(1u8), Some(2), None].into_iter().enumerate() {
        let (host, endpoints) = ArchiveStorage::start(branch, signals.path(), phase).await?;
        let read = Reader(GatewayClient::new(endpoints.grpc, bound()));
        let (previous, amounts, cuts) = expected_previous;
        let visible = read.open(None).await;
        assert_eq!(visible.version, previous);
        evidence(&read, &visible, image, amounts, cuts).await;
        if previous == baseline + 1 {
            let first = contents(&read, &visible).await;
            assert_eq!(first, reference.first_commit_contents);
            first_commit_contents = Some(first);
        }
        if phase == 2 {
            assert_eq!(contents(&read, &visible).await, reference.data_contents);
        }
        read.close(visible).await;
        let (current, old_session) = read.enter().await;
        assert_eq!(current, active);
        read.check_view(active, &old_session, old).await;
        let state = contents(&read, &old_session).await;
        if let Some(expected) = &old_contents {
            assert_eq!(&state, expected);
        } else {
            old_contents = Some(state);
        }
        let cursor_before: Json = serde_json::from_slice(&fs::read(cursor)?)?;
        assert_eq!(cursor_before, sql["writer_commit"]);
        if phase == 1 {
            // Pair the uninterrupted arm's real end position with the cold graph
            // that has only the first receipt. Leave its actual restart cursor alone.
            let ahead = signals.path().join("ahead.json");
            let end = serde_json::to_vec(&reference.consumer_cut)?;
            assert_eq!(pos(&reference.consumer_cut), after);
            fs::write(&ahead, &end)?;
            let original = fs::read(cursor)?;
            let mut audit = consumer(archive, &ahead, endpoints.http, image);
            audit.arg("--redeliver-applied");
            let out = run(audit).await?;
            assert_eq!(out.status.code(), Some(1));
            assert!(out.stdout.is_empty());
            let refusal: Json = serde_json::from_slice(&out.stderr)?;
            assert_eq!(receipts.len(), 1);
            assert_eq!(
                refusal,
                serde_json::json!({
                    "confirmed": receipts,
                    "absent": {
                        "type": "write",
                        "external_id": reference.original_ids_and_status[1].0,
                        "transaction_id": null,
                        "status": {"type": "absent"}
                    }
                })
            );
            assert_eq!(fs::read(&ahead)?, end);
            assert_eq!(fs::read(cursor)?, original);
            let latest = read.open(None).await;
            assert_eq!(latest.version, baseline + 1);
            assert_eq!(
                contents(&read, &latest).await,
                reference.first_commit_contents
            );
            evidence(&read, &latest, image, [new[0], old[1]], [after, before]).await;
            assert!(!has_cuts(&read, &latest, [after; 2]).await);
            read.close(latest).await;
            released(&read, active, old).await;
            eprintln!(
                "ahead cursor {} refused: {refusal}; graph V{previous}, cuts={cuts:?}, rows={amounts:?}, restart cursor={cursor_before}, active V{}",
                reference.consumer_cut, active.graph_version
            );
        }
        if phase == 0 {
            seed.rejections(&read, endpoints.http, cursor, &[false, true])
                .await?;
        }
        if phase == 2 {
            // Both writes survived but the cursor still requires redelivery. Keep
            // both IDs and the binlog intact, changing only shard 8's marker.
            assert_eq!(receipts.len(), 2);
            let original = fs::read(cursor)?;
            let mut drift = consumer(archive, cursor, endpoints.http, image);
            drift.arg("--second-marker").arg((MARKER + 1).to_string());
            let out = run(drift).await?;
            assert_eq!(out.status.code(), Some(1));
            assert_eq!(serde_json::from_slice::<Json>(&out.stdout)?, receipts[0]);
            let conflict: Json = serde_json::from_slice(&out.stderr)?;
            assert_eq!(
                conflict,
                serde_json::json!({
                    "external_id": receipts[1]["external_id"],
                    "marker": {"partition": 8, "id": (MARKER + 1).to_string()},
                    "http": 409,
                    "response": {"api": "velagraph.http.preview1", "error": {"code": "identity_mismatch"}}
                })
            );
            assert_eq!(fs::read(cursor)?, original);
            let latest = read.open(None).await;
            assert_eq!(latest.version, baseline + 2);
            assert_eq!(contents(&read, &latest).await, reference.data_contents);
            evidence(&read, &latest, image, new, [after; 2]).await;
            read.close(latest).await;
            released(&read, active, old).await;
            assert_eq!(contents(&read, &old_session).await, reference.old_contents);
            eprintln!(
                "cold retry V{previous}, shard 7 receipt {}, shard 8 conflict {conflict}, cursor={cursor_before}, active V{}",
                receipts[0], active.graph_version
            );
        }
        let mut cmd = consumer(archive, cursor, endpoints.http, image);
        if let Some(n) = stop {
            cmd.arg("--kill-after").arg(n.to_string());
        }
        let out = run(cmd).await?;
        anyhow::ensure!(
            if stop.is_some() {
                out.status.signal() == Some(9)
            } else {
                out.status.success()
            },
            "consumer {}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        );
        let got = String::from_utf8(out.stdout)?
            .lines()
            .map(serde_json::from_str::<Json>)
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let n = usize::from(stop.unwrap_or(2));
        assert_eq!(got.len(), n);
        for (i, receipt) in got.iter().enumerate() {
            assert_eq!(
                receipt["status"]["ordinal"],
                (baseline + i as u64 + 1).to_string()
            );
            if let Some(original) = receipts.get(i) {
                assert_eq!(
                    receipt, original,
                    "storage restart changed an original write receipt"
                );
            } else {
                receipts.push(receipt.clone());
            }
        }
        let file_cut: Json = serde_json::from_slice(&fs::read(cursor)?)?;
        assert_eq!(
            file_cut,
            sql[if stop.is_some() {
                "writer_commit"
            } else {
                "rotated_commit"
            }]
        );
        let latest = read.open(None).await;
        assert_eq!(latest.version, baseline + n as u64);
        let (amounts, cuts) = if n == 1 {
            ([new[0], old[1]], [after, before])
        } else {
            (new, [after; 2])
        };
        image.graph_version = latest.version;
        image.source_cut = after;
        evidence(&read, &latest, image, amounts, cuts).await;
        read.close(latest).await;
        read.check_view(active, &old_session, old).await;
        assert_eq!(read.selected().await, active);
        read.close(old_session).await;
        expected_previous = (image.graph_version, amounts, cuts);
        eprintln!(
            "storage phase={phase}, original receipts={got:?}; active V{}",
            active.graph_version
        );
        read.0.close();
        host.crash()?;
        eprintln!(
            "storage SIGKILL phase={phase}, graph V{}, cuts={cuts:?}, rows={amounts:?}, cursor={file_cut}; next process must reopen original files",
            image.graph_version
        );
    }
    let (host, endpoints) = ArchiveStorage::start(branch, signals.path(), 3).await?;
    let read = Reader(GatewayClient::new(endpoints.grpc, bound()));
    // The cursor rename and directory sync completed, but no route write was sent.
    // Check the reopened stores before replay can repair anything.
    let durable_cursor = fs::read(cursor)?;
    let cut: Json = serde_json::from_slice(&durable_cursor)?;
    assert_eq!(cut, sql["rotated_commit"]);
    assert_eq!(pos(&cut), after);
    let latest = read.open(None).await;
    assert_eq!(latest.version, baseline + 2);
    evidence(&read, &latest, image, new, [after; 2]).await;
    let recovered = contents(&read, &latest).await;
    assert_eq!(recovered, reference.data_contents);
    assert_eq!(cut, reference.consumer_cut);
    read.close(latest).await;
    released(&read, active, old).await;
    eprintln!(
        "cold pre-publication V{}, rows={new:?}, cursor={cut}, route V{}",
        image.graph_version, active.graph_version
    );

    for wrong_dataset in [false, true] {
        let input = seed.invalid_archive(wrong_dataset)?;
        let mut cmd = consumer(input.path(), cursor, endpoints.http, image);
        cmd.arg("--redeliver-applied");
        let out = run(cmd).await?;
        let expected = if wrong_dataset {
            "retained delivery has no original receipt".to_owned()
        } else {
            format!(
                "missing rotated suffix: {}",
                sql["rotated_commit"][0].as_str().unwrap()
            )
        };
        assert_eq!(out.status.code(), Some(1));
        assert_eq!(String::from_utf8_lossy(&out.stderr).trim(), expected);
        assert!(out.stdout.is_empty());
        assert_eq!(fs::read(cursor)?, durable_cursor);
        released(&read, active, old).await;
        let current = read.open(None).await;
        assert_eq!(current.version, image.graph_version);
        assert_eq!(contents(&read, &current).await, recovered);
        read.close(current).await;
        eprintln!(
            "post-cursor refusal: {expected}; route V{}",
            active.graph_version
        );
    }

    let mut cmd = consumer(archive, cursor, endpoints.http, image);
    cmd.arg("--redeliver-applied");
    let out = run(cmd).await?;
    anyhow::ensure!(
        out.status.success(),
        "retained duplicate: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let duplicates = String::from_utf8(out.stdout)?
        .lines()
        .map(serde_json::from_str::<Json>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(duplicates, receipts);
    assert_eq!(fs::read(cursor)?, durable_cursor);
    let current = read.open(None).await;
    assert_eq!(current.version, image.graph_version);
    assert_eq!(contents(&read, &current).await, recovered);
    read.close(current).await;
    released(&read, active, old).await;
    eprintln!("verified both statuses before duplicate, unchanged receipts={duplicates:?}");
    assert_eq!(
        read.write(10, replace_route(active, image)).await,
        image.graph_version + 1
    );
    released(&read, image, new).await;
    eprintln!(
        "storage replay published data V{} with route V{}",
        image.graph_version,
        image.graph_version + 1
    );
    read.0.close();
    host.crash()?;

    let (host, endpoints) = ArchiveStorage::start(branch, signals.path(), 4).await?;
    let read = Reader(GatewayClient::new(endpoints.grpc, bound()));
    released(&read, image, new).await;
    let data = read.open(Some(image.graph_version)).await;
    evidence(&read, &data, image, new, [after; 2]).await;
    let data_contents = contents(&read, &data).await;
    read.close(data).await;
    let route = read.open(None).await;
    assert_eq!(route.version, image.graph_version + 1);
    let old_session = read.open(Some(active.graph_version)).await;
    let old_contents = old_contents.unwrap();
    read.check_view(active, &old_session, old).await;
    assert_eq!(contents(&read, &old_session).await, old_contents);
    read.close(old_session).await;
    let outcome = Outcome {
        original_ids_and_status: receipts
            .into_iter()
            .map(|r| (r["external_id"].clone(), r["status"].clone()))
            .collect(),
        published: image,
        latest: route.version,
        latest_contents: contents(&read, &route).await,
        data_contents,
        first_commit_contents: first_commit_contents.unwrap(),
        old_contents,
        consumer_cut: serde_json::from_slice(&fs::read(cursor)?)?,
    };
    read.close(route).await;
    eprintln!(
        "cold storage process verified data V{}, route V{}, old V{}, cursor {}",
        image.graph_version, outcome.latest, active.graph_version, outcome.consumer_cut
    );
    read.0.close();
    host.crash()?;
    Ok(outcome)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the disposable MariaDB binlog archive and mariadb-binlog"]
async fn archived_recovery_matches_uninterrupted_ingestion() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    compare_archived_recovery(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the disposable MariaDB binlog archive and mariadb-binlog"]
async fn storage_process_death_matches_uninterrupted_ingestion() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    compare_archived_recovery(true).await
}

async fn compare_archived_recovery(crash_storage: bool) -> anyhow::Result<()> {
    let archive = std::path::PathBuf::from(std::env::var("VELA_BINLOG_ARCHIVE")?);
    let sql: Json = serde_json::from_slice(&fs::read(archive.join("sql-and-receipts.json"))?)?;
    let balances = |rows: &Json| {
        assert_eq!(
            (rows[0][0].as_i64(), rows[1][0].as_i64()),
            (Some(1), Some(2))
        );
        [rows[0][1].as_i64().unwrap(), rows[1][1].as_i64().unwrap()]
    };
    let (old, new) = (balances(&sql["fresh"]), balances(&sql["rotated_rows"]));
    assert!(old.iter().zip(new).all(|(a, b)| *a != b));
    let (before, after) = (pos(&sql["writer_commit"]), pos(&sql["rotated_commit"]));
    assert!(after > before);
    let root = tempfile::tempdir()?;
    let cursor = root.path().join("cursor.json");
    fs::write(&cursor, serde_json::to_vec(&sql["writer_commit"])?)?;
    fs::File::open(&cursor)?.sync_all()?;
    fs::File::open(root.path())?.sync_all()?;
    let fixture = stores(root.path(), false).await?;
    let g = fixture.gateway().await;
    let bind = "127.0.0.1:0".parse()?;

    let grpc = g.bind_grpc(bind, TIMEOUT).await?;
    let read = Reader(GatewayClient::new(grpc.local_addr(), bound()));
    let mut active = read.build(1, 3, old).await;
    active.source_cut = before;
    read.write(4, create_record(ROUTE, active.fields())).await;

    let seed_image = read.build(5, 4, old).await;
    let source: [u8; 16] = serde_json::from_value(sql["graph"]["projection"]["source"].clone())?;
    use velagraph::ordered_projection::{
        replay::{verify_baseline, Partition},
        View,
    };
    verify_baseline(
        &archive.join("stage/accounts/db"),
        &[Position {
            partition: Partition {
                source,
                pair: 1,
                view: View::First,
            },
            offset: pos(&sql["snapshot_cut"]) as u64,
        }],
    )?;
    let dataset: String = source.iter().map(|b| format!("{b:02x}")).collect();
    let mut baseline = 0;
    for (id, partition) in [(8, 7), (9, 8)] {
        let mut marker = vertex(MARKER);
        marker
            .properties
            .insert("source_cut".into(), Value::Integer(before));
        marker
            .properties
            .insert("dataset".into(), Value::Text(dataset.clone()));
        baseline = read
            .write(
                id,
                Mutation::CreateVertex {
                    partition,
                    vertex: marker,
                },
            )
            .await;
    }
    let seed = Seed {
        sql: &sql,
        archive: &archive,
        active,
        image: seed_image,
        old,
        baseline,
    };
    let http = g.bind_http(bind, TIMEOUT).await?;
    seed.rejections(&read, http.local_addr(), &cursor, &[false])
        .await?;
    http.shutdown().await;
    read.0.close();
    grpc.shutdown().await;
    g.shutdown().await;
    fixture.stop().await;
    // Both arms start with byte-for-byte copies of the same stopped stores and cursor.
    let mut reference = None;
    for interrupted in [false, true] {
        let branch = tempfile::tempdir()?;
        copy_checkpoint(root.path(), branch.path())?;
        let cursor = branch.path().join("cursor.json");
        if interrupted && crash_storage {
            let expected = reference.as_ref().unwrap();
            let outcome =
                recover_after_storage_crashes(&seed, expected, branch.path(), &cursor, new, after)
                    .await?;
            assert_eq!(expected, &outcome);
            eprintln!("storage-process recovery and uninterrupted ingestion match exact rows, positions, IDs, ordinals and publication");
            continue;
        }
        let fixture = stores(branch.path(), true).await?;
        let g = fixture.gateway().await;
        let http = g.bind_http(bind, TIMEOUT).await?;
        let grpc = g.bind_grpc(bind, TIMEOUT).await?;
        let read = Reader(GatewayClient::new(grpc.local_addr(), bound()));
        let (initial, held) = read.enter().await;
        assert_eq!(initial, active);
        let mut image = seed_image;
        if interrupted {
            seed.rejections(&read, http.local_addr(), &cursor, &[false, true])
                .await?;
        }
        let mut receipts = Vec::<Json>::new();
        let stops: &[Option<u8>] = if interrupted {
            &[Some(1), Some(2), None]
        } else {
            &[None]
        };
        for &stop in stops {
            let mut cmd = consumer(&archive, &cursor, http.local_addr(), image);
            if let Some(n) = stop {
                cmd.arg("--kill-after").arg(n.to_string());
            }
            let out = run(cmd).await?;
            anyhow::ensure!(
                if stop.is_some() {
                    out.status.signal() == Some(9)
                } else {
                    out.status.success()
                },
                "consumer {}: {}",
                out.status,
                String::from_utf8_lossy(&out.stderr)
            );
            let got = String::from_utf8(out.stdout)?
                .lines()
                .map(serde_json::from_str::<Json>)
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let n = usize::from(stop.unwrap_or(2));
            assert_eq!(got.len(), n);
            for (i, r) in got.iter().enumerate() {
                assert_eq!(
                    r["status"]["ordinal"],
                    (baseline + i as u64 + 1).to_string()
                );
                if i < receipts.len() {
                    assert_eq!(r, &receipts[i]);
                } else {
                    receipts.push(r.clone());
                }
            }
            let file_cut: Json = serde_json::from_slice(&fs::read(&cursor)?)?;
            assert_eq!(
                file_cut,
                sql[if stop.is_some() {
                    "writer_commit"
                } else {
                    "rotated_commit"
                }]
            );
            let latest = read.open(None).await;
            assert_eq!(latest.version, baseline + n as u64);
            let (amounts, cuts) = if n == 1 {
                ([new[0], old[1]], [after, before])
            } else {
                (new, [after; 2])
            };
            evidence(&read, &latest, image, amounts, cuts).await;
            eprintln!("consumer stop={stop:?}, status={}, receipts={got:?}, latest V{}, shard cuts={cuts:?}, rows={amounts:?}, cursor={file_cut}",out.status,latest.version);
            image.graph_version = latest.version;
            image.source_cut = after;
            // The caller publishes through the normal conditional write only after both
            // the graph snapshot and the consumer's durable checkpoint match the target.
            let ready = has_cuts(&read, &latest, [after; 2]).await
                && read.matches_view(image, &latest, new).await
                && pos(&file_cut) == after;
            read.close(latest).await;
            released(&read, active, old).await;
            read.check_view(active, &held, old).await;
            let published = if ready {
                Some(read.write(10, replace_route(active, image)).await)
            } else {
                None
            };
            assert_eq!(published, stop.is_none().then_some(image.graph_version + 1));
        }
        released(&read, image, new).await;
        read.check_view(active, &held, old).await;
        let old_contents = contents(&read, &held).await;
        read.close(held).await;
        read.0.close();
        http.shutdown().await;
        grpc.shutdown().await;
        g.shutdown().await;
        fixture.stop().await;
        let f = stores(branch.path(), true).await?;
        let g = f.gateway().await;
        let grpc = g.bind_grpc(bind, TIMEOUT).await?;
        let read = Reader(GatewayClient::new(grpc.local_addr(), bound()));
        released(&read, image, new).await;
        let s = read.open(Some(image.graph_version)).await;
        evidence(&read, &s, image, new, [after; 2]).await;
        let data_contents = contents(&read, &s).await;
        read.close(s).await;
        let first = read.open(Some(baseline + 1)).await;
        let first_commit_contents = contents(&read, &first).await;
        read.close(first).await;
        let route_snapshot = read.open(None).await;
        assert_eq!(route_snapshot.version, image.graph_version + 1);
        // An independent admission allocates its own transaction ID. Each retry in
        // the interrupted arm was compared to its original *entire* receipt above.
        let outcome = Outcome {
            original_ids_and_status: receipts
                .iter()
                .map(|r| (r["external_id"].clone(), r["status"].clone()))
                .collect(),
            published: image,
            latest: route_snapshot.version,
            latest_contents: contents(&read, &route_snapshot).await,
            data_contents,
            first_commit_contents,
            old_contents,
            consumer_cut: serde_json::from_slice(&fs::read(&cursor)?)?,
        };
        read.close(route_snapshot).await;
        let old_session = read.open(Some(active.graph_version)).await;
        read.check_view(active, &old_session, old).await;
        assert_eq!(contents(&read, &old_session).await, outcome.old_contents);
        read.close(old_session).await;
        eprintln!(
            "published and reopened: V{} {new:?}, old V{} {old:?}",
            image.graph_version, active.graph_version
        );
        read.0.close();
        grpc.shutdown().await;
        g.shutdown().await;
        f.stop().await;
        if let Some(expected) = &reference {
            assert_eq!(&outcome, expected);
            eprintln!("uninterrupted and recovered original request IDs/ordinals, roster, contents, paths, cuts, cursor and publication match");
        } else {
            reference = Some(outcome);
        }
    }
    Ok(())
}
