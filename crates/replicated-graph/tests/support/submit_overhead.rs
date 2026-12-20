//! Opt-in public Submit comparison. See docs/MANAGED_SUBMISSION_TIMING.md.
use super::*;
use replicated_graph::managed_submission_timing::{Completion, Phase};
use serde_json::json;
use std::time::Instant;

pub(super) async fn member(shard: u64) -> anyhow::Result<Process> {
    let dir = FixtureDirectory::temporary()?;
    fs::write(dir.path().join("managed-grpc.request"), [])?;
    Process::configured(
        shard,
        dir,
        ProcessConfig {
            cohort: cohort(),
            members: vec![],
        },
    )
    .await
}

fn patch(id: u8) -> Write {
    Write {
        external_id: [id; 16],
        mutation: Mutation::PatchVertex {
            vertex: Entity {
                partition: if id % 2 == 1 { 7 } else { 8 },
                id: 1,
            },
            patch: Patch {
                set: BTreeMap::from([("marker".into(), Value::Integer(id.into()))]),
                remove: BTreeSet::new(),
            },
        },
    }
}

// Normalize only run-local identifiers. Check the full receipts (including
// random transaction IDs) within each cohort before comparing across cohorts.
#[derive(Debug, PartialEq)]
struct Outcome {
    writes: Vec<([u8; 16], WriteStatus)>,
    reads: Vec<(u64, u32, Vec<QueryRow>)>,
}

async fn trial(enabled: bool) -> anyhow::Result<(Outcome, serde_json::Value)> {
    let coordinator = member(9).await?;
    let a = member(7).await?;
    let b = member(8).await?;
    let config = RemoteConfig {
        binding: binding(),
        coordinator: coordinator.client()?,
        members: vec![a.client()?, b.client()?],
    };
    let address = "127.0.0.1:0".parse()?;
    let (g, reports) = if enabled {
        let (g, rx) = Gateway::bind_remote_with_timing(config, address, BUDGET).await?;
        (g, Some(rx))
    } else {
        (Gateway::bind_remote(config, address, BUDGET).await?, None)
    };
    let client = gateway::GatewayClient::new(g.local_addr(), binding());
    let mut ids = BTreeSet::new();
    for (id, partition) in [(1, 7), (2, 8)] {
        let (tx, v) = committed(
            client
                .request(Operation::Submit(create(id, partition)), BUDGET)
                .await?,
        );
        assert_eq!(v, u64::from(id));
        assert!(ids.insert(tx));
    }
    if let Some(rx) = &reports {
        assert_eq!(rx.try_iter().count(), 2);
    }
    let old = open(&g, Some(2)).await?;
    let sample = || {
        let mut counters = BTreeMap::new();
        for (role, pid) in [
            ("owner", std::process::id()),
            ("coordinator", coordinator.child.id()),
            ("shard7", a.child.id()),
            ("shard8", b.child.id()),
        ] {
            counters.insert(
                role,
                json!({"pid": pid, "proc": lifecycle_attribution::process_sample(pid)}),
            );
        }
        counters
    };
    let mut calls = Vec::with_capacity(8);
    let before = sample();
    for id in 3..=6 {
        for retry in [false, true] {
            let operation = Operation::Submit(patch(id));
            let start = Instant::now();
            let reply = client.request(operation, BUDGET).await?;
            calls.push((id, retry, start.elapsed().as_nanos(), reply));
        }
    }
    let after = sample();
    let mut outcome = Outcome {
        writes: vec![],
        reads: vec![],
    };
    let mut times = Vec::new();
    for (id, retry, wall_ns, reply) in calls {
        let (tx, v) = committed(reply.clone());
        assert_eq!(v, u64::from(id));
        if !retry {
            assert!(ids.insert(tx));
        }
        assert_eq!(
            client.request(Operation::Status(patch(id)), BUDGET).await?,
            reply
        );
        let Reply::Write {
            external_id,
            status,
            ..
        } = reply
        else {
            unreachable!()
        };
        assert_eq!(external_id, [id; 16]);
        outcome.writes.push((external_id, status));
        let handler_ns = if let Some(rx) = &reports {
            let report = rx.try_recv()?;
            assert_eq!(report.external_id, external_id);
            assert_eq!(report.completion, Completion::Returned);
            for phase in [
                Phase::Queue,
                Phase::Canonical,
                Phase::Recovery,
                Phase::Execute,
            ] {
                assert_eq!(report.phases[phase as usize].calls, 1);
            }
            for phase in [Phase::Snapshot, Phase::Validation, Phase::Admission] {
                assert_eq!(report.phases[phase as usize].calls, u64::from(!retry));
            }
            Some(report.elapsed.as_nanos())
        } else {
            None
        };
        times.push(
            json!({"ordinal": v, "retry": retry, "wall_ns": wall_ns, "handler_ns": handler_ns}),
        );
    }
    if let Some(rx) = &reports {
        assert_eq!(rx.try_iter().count(), 0);
    }
    let mut changed = patch(5);
    changed.external_id = [3; 16];
    assert_eq!(
        client.request(Operation::Submit(changed), BUDGET).await,
        Err(gateway::Error::Identity)
    );
    if let Some(rx) = &reports {
        let report = rx.try_recv()?;
        assert_eq!(report.external_id, [3; 16]);
        assert_eq!(report.completion, Completion::Error);
        assert_eq!(rx.try_iter().count(), 0);
    }
    // Inspect both partitions at every committed prefix, including the
    // pre-existing session and a fresh latest acquisition after the conflict.
    for (version, expected) in [
        (2, [None, None]),
        (3, [Some(3), None]),
        (4, [Some(3), Some(4)]),
        (5, [Some(5), Some(4)]),
        (6, [Some(5), Some(6)]),
    ] {
        let session = match version {
            2 => old.clone(),
            6 => open(&g, None).await?,
            v => open(&g, Some(v)).await?,
        };
        assert_eq!(session.version, version);
        for (partition, marker) in [7, 8].into_iter().zip(expected) {
            assert_eq!(
                read(&g, &session, partition, "g.V(1)").await?,
                vec![vertex(partition)]
            );
            let rows = read(&g, &session, partition, "g.V(1).values('marker')").await?;
            let want: Vec<_> = marker
                .map(|n| QueryRow::Value {
                    source: Some(QualifiedElement::Vertex { partition, id: 1 }),
                    value: Value::Integer(n),
                })
                .into_iter()
                .collect();
            assert_eq!(rows, want);
            outcome.reads.push((version, partition, rows));
        }
        call(&g, Operation::Close { session }).await?;
    }
    client.close();
    g.shutdown().await;
    Ok((
        outcome,
        json!({"enabled": enabled, "calls": times, "before": before, "after": after}),
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "paired public Submit timing comparison; run alone"]
async fn paired_submit_overhead() -> anyhow::Result<()> {
    let _scenario = PROCESS_SCENARIO.lock().await;
    let (reference, _) = trial(false).await?;
    assert_eq!(trial(true).await?.0, reference);
    let mut samples = Vec::new();
    for enabled in [false, true, true, false, true, false, false, true] {
        let (observed, sample) = trial(enabled).await?;
        assert_eq!(observed, reference);
        samples.push(sample);
    }
    eprintln!(
        "paired_submit: {}",
        json!({"format": 1, "warmups": 2, "samples": samples})
    );
    Ok(())
}
