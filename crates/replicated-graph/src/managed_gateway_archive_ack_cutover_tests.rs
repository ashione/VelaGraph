//! A killed archive consumer, two per-shard HTTP batches and one gRPC publication.
use super::*;
use serde_json::Value as Json;
use std::{fs, os::unix::process::ExitStatusExt, path::Path, process::Command};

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
    async fn rejections(
        &self,
        read: &Reader,
        addr: SocketAddr,
        cursor: &Path,
        cases: &[bool],
    ) -> anyhow::Result<()> {
        let Self {
            sql,
            archive,
            active,
            image,
            old,
            baseline,
        } = *self;
        let before = active.source_cut;
        let snapshot = read.open(None).await;
        assert_eq!(snapshot.version, baseline);
        let untouched = contents(read, &snapshot).await;
        read.close(snapshot).await;
        for &wrong_dataset in cases {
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the disposable MariaDB binlog archive and mariadb-binlog"]
async fn archived_recovery_matches_uninterrupted_ingestion() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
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
