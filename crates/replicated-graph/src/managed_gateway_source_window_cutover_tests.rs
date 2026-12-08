//! Controlled SQL source and real managed gRPC. All DBs and accounts are disposable.
use super::*;
use std::io::{BufRead, BufReader, Write as _};
use std::process::{Child, Command, Stdio};

struct Source {
    child: Child,
    replies: BufReader<std::process::ChildStdout>,
}

impl Source {
    fn start(engine: &str) -> anyhow::Result<Self> {
        let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(2)
            .unwrap()
            .join("scripts/probe_rollback_window.py");
        let mut child = Command::new("python3")
            .arg(script)
            .arg(engine)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let replies = BufReader::new(child.stdout.take().unwrap());
        Ok(Self { child, replies })
    }

    fn ask<T: serde::de::DeserializeOwned>(&mut self, command: &str) -> anyhow::Result<T> {
        writeln!(self.child.stdin.as_mut().unwrap(), "{command}")?;
        let mut line = String::new();
        anyhow::ensure!(
            self.replies.read_line(&mut line)? > 0,
            "source exited during {command}"
        );
        Ok(serde_json::from_str(&line)?)
    }

    fn ack(&mut self, command: &str) -> anyhow::Result<()> {
        anyhow::ensure!(self.ask::<bool>(command)?);
        Ok(())
    }

    fn guard(&mut self) -> anyhow::Result<(i64, [i64; 2])> {
        self.ask("guard")
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        // EOF releases SQL locks and lets the disposable MariaDB context stop its server.
        self.child.stdin.take();
        let _ = self.child.wait();
    }
}

struct Guard<'a> {
    source: &'a mut Source,
    cut: i64,
    rows: [i64; 2],
    held: bool,
}

impl<'a> Guard<'a> {
    fn lock(source: &'a mut Source) -> anyhow::Result<Self> {
        let (cut, rows) = source.guard()?;
        Ok(Self {
            source,
            cut,
            rows,
            held: true,
        })
    }

    fn release(&mut self) -> anyhow::Result<()> {
        self.held = false;
        self.source.ack("unlock")
    }
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        if self.held {
            // A failed/cancelled graph operation must release the live source
            // transaction before another RPC, collection or fixture teardown.
            let _ = self.release();
        }
    }
}

// The input source is fixed for this run and has exactly two rows. Keep its lock
// from independent sampling through the guarded conditional write's response.
async fn rollback(
    source: &mut Source,
    client: &Reader,
    expected: Publication,
    target: Publication,
    id: u8,
) -> anyhow::Result<Option<u64>> {
    let mut guard = Guard::lock(source)?;
    let result = if expected.source_cut == guard.cut && target.source_cut == guard.cut {
        let session = client.open(Some(target.graph_version)).await;
        let matches = client
            .matches_view(target, &session, guard.rows.map(|n| n + 1000))
            .await;
        client.close(session).await;
        if matches {
            guard.source.ack("challenge")?;
            let receipt = client.write(id, replace_route(expected, target)).await;
            guard.source.ack("challenge")?;
            Some(receipt)
        } else {
            None
        }
    } else {
        None
    };
    guard.release()?;
    Ok(result)
}

async fn refresh_image(
    client: &Reader,
    mut image: Publication,
    cut: i64,
    amounts: [i64; 2],
    first: u8,
) -> Publication {
    for (i, ((partition, id), amount)) in [(7, image.rows()[0]), (8, image.rows()[1])]
        .into_iter()
        .zip(amounts)
        .enumerate()
    {
        image.graph_version = client
            .write(
                first + i as u8,
                Mutation::PatchVertex {
                    vertex: entity(partition, id),
                    patch: Patch {
                        set: BTreeMap::from([("amount".into(), Value::Integer(amount))]),
                        remove: Default::default(),
                    },
                },
            )
            .await;
    }
    image.source_cut = cut;
    image
}

async fn run_window(engine: &str) -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let mut source = Source::start(engine)?;
    let (start, initial) = source.guard()?;
    source.ack("unlock")?;
    assert_eq!(initial, [110, 90]);
    let f = Fixture::new().await;
    let gateway = f.gateway().await;
    let listener = gateway.bind_grpc("127.0.0.1:0".parse()?, TIMEOUT).await?;
    let client = Reader(GatewayClient::new(listener.local_addr(), bound()));
    let old = Publication {
        source_cut: start,
        ..client.build(1, 3, [1110, 1090]).await
    };
    let active = Publication {
        source_cut: start,
        ..client.build(4, 4, initial).await
    };
    client.write(7, create_record(ROUTE, old.fields())).await;
    client.write(8, replace_route(old, active)).await;
    let (seen, pinned) = client.enter().await;
    assert_eq!(seen, active);
    client.check_view(active, &pinned, initial).await;

    // The control vertex mirrors the exact public release. Only its entity ID differs.
    const CONTROL: u64 = 900;
    client
        .write(9, create_record(CONTROL, active.fields()))
        .await;
    let mut stale = replace_route(active, old);
    let Mutation::PatchVertexIf { vertex, .. } = &mut stale else {
        unreachable!()
    };
    *vertex = entity(7, CONTROL);
    source.ack("commit")?;
    let (end, changed) = source.guard()?;
    source.ack("unlock")?;
    assert!(end > start);
    assert_eq!(changed, [85, 115]);
    assert_eq!(client.selected().await, active);
    // A successful receipt demonstrates that the release-only gateway CAS cannot see SQL.
    let unchecked = client.write(10, stale).await;
    assert_eq!(rollback(&mut source, &client, active, old, 11).await?, None);
    let unused = Write {
        external_id: [11; 16],
        mutation: replace_route(active, old),
    };
    assert!(matches!(
        client.call(Operation::Status(unused)).await,
        Reply::Write {
            status: WriteStatus::Absent,
            transaction_id: None,
            ..
        }
    ));
    assert_eq!(client.selected().await, active);

    let live = refresh_image(&client, active, end, changed, 12).await;
    let retained = refresh_image(&client, old, end, [1085, 1115], 16).await;
    let ready = client.open(Some(retained.graph_version)).await;
    client.check_view(retained, &ready, [1085, 1115]).await;
    client.close(ready).await;
    // Both physical images now cover the SQL transaction. Only the active release lags.
    assert_eq!(
        rollback(&mut source, &client, active, retained, 19).await?,
        None
    );
    assert!(matches!(
        client
            .call(Operation::Status(Write {
                external_id: [19; 16],
                mutation: replace_route(active, retained),
            }))
            .await,
        Reply::Write {
            status: WriteStatus::Absent,
            transaction_id: None,
            ..
        }
    ));
    let (during, session) = client.enter().await;
    assert_eq!(during, active);
    client.check_view(active, &session, initial).await;
    client.close(session).await;
    client.write(14, replace_route(active, live)).await;
    let (seen, live_session) = client.enter().await;
    assert_eq!(seen, live);
    client.check_view(live, &live_session, changed).await;
    let false_target = Publication {
        source_cut: end,
        ..old
    };
    assert_eq!(
        rollback(&mut source, &client, live, false_target, 15).await?,
        None
    );
    let stale_cut = Publication {
        source_cut: start,
        ..retained
    };
    assert_eq!(
        rollback(&mut source, &client, live, stale_cut, 20).await?,
        None
    );
    let receipt = rollback(&mut source, &client, live, retained, 18)
        .await?
        .unwrap();
    let (fresh, s) = client.enter().await;
    assert_eq!(fresh, retained);
    client.check_view(fresh, &s, [1085, 1115]).await;
    client.check_view(live, &live_session, [85, 115]).await;
    client.check_view(active, &pinned, [110, 90]).await;
    eprintln!("{engine} committed cut {start}->{end} before route publication; release-only control V{unchecked}; guarded stale ID absent; G4 V{} [85,115], G3 V{} [1085,1115], receipt V{receipt}",live.graph_version,retained.graph_version);
    for session in [s, live_session, pinned] {
        client.close(session).await;
    }
    client.0.close();
    listener.shutdown().await;
    gateway.shutdown().await;
    f.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_commit_before_route_publication() -> anyhow::Result<()> {
    run_window("sqlite").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the isolated disposable InnoDB workflow image"]
async fn innodb_commit_before_route_publication() -> anyhow::Result<()> {
    run_window("mariadb").await
}

#[path = "managed_gateway_queued_writer_cutover_tests.rs"]
mod writers;
