//! A queued SQL transaction must survive each outcome of a guarded gRPC publication.
use super::*;

#[derive(serde::Deserialize, Debug)]
struct Transfer {
    cut: i64,
    rows: [i64; 2],
    wait_us: u64,
    release_to_commit_us: u64,
    receipt: Option<serde_json::Value>,
}

async fn attempt(
    source: &mut Source,
    client: &Reader,
    active: Publication,
    target: Publication,
    write: Write,
    budget: Duration,
) -> anyhow::Result<Reply> {
    let mut guard = Guard::lock(source)?;
    anyhow::ensure!(guard.cut == active.source_cut && guard.cut == target.source_cut);
    let s = client.open(Some(target.graph_version)).await;
    let matches = client
        .matches_view(target, &s, guard.rows.map(|n| n + 1000))
        .await;
    client.close(s).await;
    anyhow::ensure!(matches);
    guard.source.ack("queue")?;
    let id = write.external_id;
    let result = client.0.request(Operation::Submit(write), budget).await;
    let returned = Instant::now();
    guard.release()?;
    let unlock_elapsed = returned.elapsed();
    anyhow::ensure!(
        unlock_elapsed < Duration::from_secs(4),
        "source unlock acknowledgement took {unlock_elapsed:?}"
    );
    eprintln!(
        "submit_id={} response_to_sql_unlock_ack_us={} outcome={result:?}",
        id[0],
        unlock_elapsed.as_micros()
    );
    Ok(result?)
}

async fn run(engine: &str) -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let mut source = Source::start(engine)?;
    let (initial_cut, initial_rows) = source.guard()?;
    source.ack("unlock")?;
    assert_eq!(initial_rows, [110, 90]);
    let f = Fixture::new().await;
    let (gateway, reports) = timing_gateway(&f, true).await;
    let reports = reports.unwrap();
    let listener = gateway.bind_grpc("127.0.0.1:0".parse()?, TIMEOUT).await?;
    let client = Reader(GatewayClient::new(listener.local_addr(), bound()));
    let mut retained = Publication {
        source_cut: initial_cut,
        ..client.build(1, 3, [1110, 1090]).await
    };
    let mut active = Publication {
        source_cut: initial_cut,
        ..client.build(4, 4, initial_rows).await
    };
    client.write(7, create_record(ROUTE, active.fields())).await;
    let mut pins = Vec::new();
    let mut rolled_back = false;
    for step in 0u8..3 {
        let id = 20 + 10 * step;
        let (selected, pin) = client.enter().await;
        assert_eq!(selected, active);
        let before = [110 - 2 * i64::from(step), 90 + 2 * i64::from(step)];
        client.check_view(active, &pin, before).await;
        if step == 0 {
            pins.push((active, pin, before));
        } else {
            client.close(pin).await;
        }

        // First force a real CAS failure. Then hold the existing Submit mutex
        // across a client deadline. The third attempt publishes the eligible image.
        let expected = if step == 0 {
            Publication {
                graph_version: active.graph_version + 1,
                ..active
            }
        } else {
            active
        };
        let write = Write {
            external_id: [id; 16],
            mutation: replace_route(expected, retained),
        };
        let serial = if step == 1 {
            Some(gateway.state.submit.lock().await)
        } else {
            None
        };
        let budget = if step == 1 {
            Duration::from_millis(400)
        } else {
            TIMEOUT
        };
        let result = attempt(
            &mut source,
            &client,
            active,
            retained,
            write.clone(),
            budget,
        )
        .await;
        // The SQL writer must commit while the gateway and source child still
        // run, and before the timed-out gateway queue is even released.
        let transfers: [Transfer; 2] = source.ask("collect")?;
        drop(serial);
        let status = client.call(Operation::Status(write.clone())).await;
        let observed = client.selected().await;
        if step < 2 {
            let error = result.unwrap_err();
            let expected_error = if step == 0 {
                Error::PreconditionFailed
            } else {
                Error::Unknown
            };
            assert_eq!(error.downcast_ref::<Error>(), Some(&expected_error));
            assert!(
                matches!(status,Reply::Write{external_id,status:WriteStatus::Absent,transaction_id:None} if external_id==write.external_id)
            );
            assert_eq!(observed, active);
        } else {
            let receipt = result?;
            committed(&receipt);
            assert_eq!(status, receipt);
            assert_eq!(observed, retained);
            let (p, s) = client.enter().await;
            assert_eq!(p, retained);
            let mapped = before.map(|n| n + 1000);
            client.check_view(retained, &s, mapped).await;
            pins.push((retained, s, mapped));
            active = retained;
            rolled_back = true;
        }

        let deadline = Instant::now() + Duration::from_secs(2);
        let report = loop {
            if let Some(r) = reports
                .try_iter()
                .find(|r| r.external_id == write.external_id)
            {
                break r;
            }
            anyhow::ensure!(Instant::now() < deadline, "gateway timing report missing");
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        let queue = report.phases[timing::Phase::Queue as usize];
        assert_eq!(queue.calls, 1);
        if step == 1 {
            assert_eq!(report.phases[timing::Phase::Admission as usize].calls, 0);
            assert!(queue.elapsed >= Duration::from_millis(100));
        }
        let mut last_rows = before;
        for (i, tx) in transfers.iter().enumerate() {
            let n = i as i64 + 1;
            let next_id = 100 + step * 10 + (i as u8) * 3;
            assert!(tx.cut > active.source_cut);
            assert_eq!(tx.rows, [before[0] - n, before[1] + n]);
            assert_eq!(tx.receipt.is_some(), engine == "mariadb");
            assert!(tx.release_to_commit_us < 4_000_000);
            let current = active;
            let values = if rolled_back {
                tx.rows.map(|n| n + 1000)
            } else {
                tx.rows
            };
            active = refresh_image(&client, current, tx.cut, values, next_id).await;
            let update = Write {
                external_id: [next_id + 2; 16],
                mutation: replace_route(current, active),
            };
            let published = client.call(Operation::Submit(update.clone())).await;
            committed(&published);
            assert_eq!(client.call(Operation::Status(update)).await, published);
            let (fresh, s) = client.enter().await;
            assert_eq!(fresh, active);
            client.check_view(fresh, &s, values).await;
            client.close(s).await;
            for (image, s, values) in &pins {
                client.check_view(*image, s, *values).await;
            }
            eprintln!("{engine} phase={step} cut={}->{} source={:?} writer_wait_us={} release_to_commit_us={} gateway_queue_us={} rollback_status={} publication_receipt={} source_receipt={}",current.source_cut,tx.cut,tx.rows,tx.wait_us,tx.release_to_commit_us,queue.elapsed.as_micros(),serde_json::to_string(&status)?,serde_json::to_string(&published)?,serde_json::to_string(&tx.receipt)?);
            last_rows = tx.rows;
        }
        if step < 2 {
            retained = refresh_image(
                &client,
                retained,
                active.source_cut,
                last_rows.map(|n| n + 1000),
                id + 4,
            )
            .await;
        }
    }
    assert!(rolled_back);
    for (_, s, _) in pins {
        client.close(s).await;
    }
    client.0.close();
    listener.shutdown().await;
    gateway.shutdown().await;
    f.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_writers_resume_after_guarded_submit() -> anyhow::Result<()> {
    run("sqlite").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the disposable InnoDB workflow image"]
async fn innodb_writers_resume_after_guarded_submit() -> anyhow::Result<()> {
    run("mariadb").await
}
