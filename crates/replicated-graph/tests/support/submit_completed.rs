//! Observe completed waiters. No injected delays or timing thresholds.
use super::*;
use replicated_graph::managed_submission_timing::Report;
use serde_json::json;
use std::time::Instant;

async fn submit(
    client: &GatewayClient,
    write: &Write,
    origin: Instant,
) -> anyhow::Result<(Reply, [u128; 2])> {
    let op = Operation::Submit(write.clone());
    let start = origin.elapsed().as_nanos();
    let reply = client.request(op, BUDGET).await?;
    Ok((reply, [start, origin.elapsed().as_nanos()]))
}

fn sample(report: &Report, replay: bool) -> serde_json::Value {
    assert_eq!(report.completion, Completion::Returned);
    let slot = |phase: Phase| report.phases[phase as usize];
    for phase in [
        Phase::Queue,
        Phase::Canonical,
        Phase::Recovery,
        Phase::Execute,
    ] {
        assert_eq!(slot(phase).calls, 1);
    }
    for phase in [Phase::Snapshot, Phase::Validation, Phase::Admission] {
        assert_eq!(slot(phase).calls, u64::from(!replay));
    }
    let ns = |phase| slot(phase).elapsed.as_nanos();
    let post = report.elapsed - slot(Phase::Queue).elapsed;
    // Direct children only. Execute already includes Decision and Cohort.
    let measured: Duration = [
        Phase::Canonical,
        Phase::Recovery,
        Phase::Snapshot,
        Phase::Validation,
        Phase::Admission,
        Phase::Execute,
    ]
    .map(|p| slot(p).elapsed)
    .into_iter()
    .sum();
    assert!(measured <= post);
    json!({
        "id": report.external_id[0], "replay": replay,
        "admission_calls": slot(Phase::Admission).calls, "handler_ns": report.elapsed.as_nanos(), "queue_ns": ns(Phase::Queue),
        "post_queue_ns": post.as_nanos(), "measured_in_lock_ns": measured.as_nanos(),
        "canonical_ns": ns(Phase::Canonical), "recovery_ns": ns(Phase::Recovery),
        "snapshot_ns": ns(Phase::Snapshot), "validation_ns": ns(Phase::Validation),
        "admission_ns": ns(Phase::Admission), "execute_ns": ns(Phase::Execute),
    })
}

async fn trial(reverse: bool) -> anyhow::Result<Vec<serde_json::Value>> {
    let coordinator = submit_overhead::member(9).await?;
    let a = submit_overhead::member(7).await?;
    let b = submit_overhead::member(8).await?;
    let config = RemoteConfig {
        coordinator: coordinator.client()?,
        binding: binding(),
        members: vec![a.client()?, b.client()?],
    };
    let (g, reports) =
        Gateway::bind_remote_with_timing(config, "127.0.0.1:0".parse()?, BUDGET).await?;
    let client = || GatewayClient::new(g.local_addr(), binding());
    let (left, right) = (client(), client());
    let mut transactions = BTreeSet::new();
    for (client, id, partition, name) in [(&left, 1, 7, "A"), (&right, 2, 8, "B")] {
        let seed = person_write(id, partition, 1, "person", name);
        let (tx, v) = committed(submit(client, &seed, Instant::now()).await?.0);
        assert_eq!(v, u64::from(id));
        assert!(transactions.insert(tx));
        assert_eq!(reports.try_recv()?.external_id, seed.external_id);
    }
    let held = open(&g, Some(2)).await?;
    let mut before = ["A".to_string(), "B".to_string()];
    let mut samples = Vec::new();
    for id in [3u8, 5, 7, 9] {
        let duplicate = (id % 4 == 3) ^ reverse;
        let after = [format!("A{id}"), format!("B{}", id + 1)];
        let x = patch(id, 7, &after[0]);
        let y = patch(id + 1, 8, &after[1]);
        // Same three calls in both arms. Change which one races the shard 7 write.
        let (peer, single) = if duplicate { (&x, &y) } else { (&y, &x) };
        let origin = Instant::now();
        let ((rx, lx), (rp, lp)) =
            tokio::try_join!(submit(&left, &x, origin), submit(&right, peer, origin))?;
        let pair: [Report; 2] = [reports.try_recv()?, reports.try_recv()?];
        let (rs, ls) = submit(&right, single, origin).await?;
        let solo = reports.try_recv()?;
        assert_eq!(solo.external_id, single.external_id);
        assert!(reports.try_recv().is_err());
        let (ry, retry) = if duplicate { (&rs, &rp) } else { (&rp, &rs) };
        assert_eq!(retry, &rx);
        let (tx, vx) = committed(rx.clone());
        let (ty, vy) = committed(ry.clone());
        assert!(transactions.insert(tx) && transactions.insert(ty));
        let v = u64::from(id);
        assert_eq!([vx.min(vy), vx.max(vy)], [v, v + 1]);
        if duplicate {
            assert_eq!(vx, v);
        }
        for (write, reply) in [(&x, &rx), (&y, ry)] {
            assert!(
                matches!(reply, Reply::Write { external_id, .. } if *external_id == write.external_id)
            );
            assert_eq!(&call(&g, Operation::Status(write.clone())).await?, reply);
        }
        // A new ID reaches Admission. A duplicate recovers its original Plan.
        // Classify by admission and ordinal, never channel, poll or report order.
        let (early, late) = if vx == v { (&x, &y) } else { (&y, &x) };
        let [one, two] = &pair;
        let one_first = if duplicate {
            one.phases[Phase::Admission as usize].calls == 1
        } else {
            one.external_id == early.external_id
        };
        let (lead, follow) = if one_first { (one, two) } else { (two, one) };
        assert_eq!(lead.external_id, early.external_id);
        assert_eq!(
            follow.external_id,
            if duplicate {
                x.external_id
            } else {
                late.external_id
            }
        );
        samples.push(json!({
            "reverse": reverse, "duplicate": duplicate, "ordinal_7": vx, "ordinal_8": vy,
            "client_windows_ns": [lx,lp,ls], "overlap_ns": lx[1].min(lp[1]).saturating_sub(lx[0].max(lp[0])),
            "pair_first": sample(lead,false), "pair_second": sample(follow,duplicate),
            "serial": sample(&solo,!duplicate),
        }));
        let mid = open(&g, Some(v)).await?;
        let names: [&str; 2] = if vx == v {
            [&after[0], &before[1]]
        } else {
            [&before[0], &after[1]]
        };
        rows(&g, &mid, v, names).await?;
        let end = open(&g, None).await?;
        rows(&g, &end, v + 1, [&after[0], &after[1]]).await?;
        for session in [mid, end] {
            call(&g, Operation::Close { session }).await?;
        }
        before = after;
    }
    rows(&g, &held, 2, ["A", "B"]).await?;
    call(&g, Operation::Close { session: held }).await?;
    g.shutdown().await;
    Ok(samples)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in successful Submit queue and in-lock phase comparison"]
async fn completed_waiters() -> anyhow::Result<()> {
    let _scenario = PROCESS_SCENARIO.lock().await;
    let mut samples = trial(false).await?;
    samples.extend(trial(true).await?);
    for sample in samples {
        eprintln!("submit_pair: {sample}");
    }
    Ok(())
}
