//! Real public gRPC submits into three separate durable managed processes.
use super::*;
use d2_raft::durable_write_timing::{Kind, Report};
use replicated_graph::managed_gateway::GatewayClient;
use std::time::Instant;

async fn child(
    shard: u64,
    enabled: bool,
    binding: &Binding,
    members: Vec<(u64, SocketAddr)>,
) -> anyhow::Result<Process> {
    let directory = FixtureDirectory::temporary()?;
    fs::write(directory.path().join("managed-grpc.request"), b"explicit")?;
    if enabled {
        fs::write(directory.path().join("durable-timing.enabled"), b"explicit")?;
    }
    Process::configured(
        shard,
        directory,
        ProcessConfig {
            cohort: binding.cohort.clone(),
            members,
        },
    )
    .await
}

async fn drain(process: &Process) -> anyhow::Result<(Vec<Report>, u64)> {
    let dir = process.directory.path();
    let report = dir.join("durable-timing.json");
    assert!(!report.exists());
    fs::write(dir.join("durable-timing.request"), b"one cut")?;
    let cut = tokio::time::timeout(BUDGET, async {
        loop {
            match fs::read(&report) {
                Ok(bytes) => return Ok::<_, anyhow::Error>(serde_json::from_slice(&bytes)?),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                Err(error) => return Err(error.into()),
            }
        }
    })
    .await??;
    fs::remove_file(report)?;
    Ok(cut)
}

async fn session(rpc: &GatewayClient, version: u64) -> anyhow::Result<Session> {
    let Reply::OpenSession(out) = rpc
        .request(
            Operation::OpenSession {
                version: Some(version),
                ttl_millis: 60_000,
            },
            BUDGET,
        )
        .await?
    else {
        anyhow::bail!("expected a V{version} session")
    };
    assert_eq!(out.version, version);
    Ok(out)
}

async fn expect_cut(rpc: &GatewayClient, session: &Session, version: u64) -> anyhow::Result<()> {
    for partition in [7, 8] {
        let Reply::Read {
            session: actual,
            data,
            ..
        } = rpc
            .request(
                Operation::Read {
                    session: session.clone(),
                    query: Query {
                        partition,
                        text: "g.V(1)".into(),
                    },
                },
                BUDGET,
            )
            .await?
        else {
            anyhow::bail!("expected a fixed query result")
        };
        let expected = if version == 0 {
            vec![]
        } else {
            vec![vertex(partition)]
        };
        assert_eq!(&actual, session);
        assert_eq!(data.rows, expected);
        assert_eq!(data.completeness, QueryCompleteness::Unverified);
    }
    Ok(())
}

/// Resolve the public receipt against the actual stored command after its owner exits.
/// Keep transaction IDs and command contents out of the diagnostic output.
async fn receipt_log_id(node: &mut Process, tx: [u8; 16]) -> anyhow::Result<openraft::LogId<u64>> {
    use openraft::{storage::RaftLogStorage, RaftLogReader};
    node.stop()?;
    let data = node.directory.path().join("data");
    let mut store = d2_raft::DurableLogStore::open(data.join("raft.db"))?;
    let state = StateMachine::open(data.join("state.db"))?;
    let tip = store
        .get_log_state()
        .await?
        .last_log_id
        .context("empty Raft log")?;
    anyhow::ensure!(tip.index < 256, "fixture scan budget");
    let mut matches = Vec::new();
    for entry in store.try_get_log_entries(0..=tip.index).await? {
        if let openraft::EntryPayload::Normal(LogCommand::D1V1(D1Command::PrepareRetained(p))) =
            entry.payload
        {
            assert_eq!(p.request.request_id, tx);
            assert_eq!(p.participant.shard, node.shard);
            matches.push(entry.log_id);
        }
    }
    let [id] = matches.as_slice() else {
        anyhow::bail!("expected exactly one retained prepare on disk");
    };
    let applied = state.applied().await.context("unapplied")?;
    let committed = store.read_committed().await?.context("uncommitted")?;
    assert!(applied.index >= id.index && committed.index >= id.index);
    eprintln!(
        "disk-check {}",
        serde_json::json!({"pid":node.child.id(),"group":node.shard,"prepare":id,"applied":applied,"committed":committed})
    );
    Ok(*id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in durable single-voter process measurement"]
async fn matches_prepare_append_and_apply_to_public_receipt() -> anyhow::Result<()> {
    let _fixture = PROCESS_SCENARIO.lock().await;
    for (round, enabled) in [false, true].into_iter().enumerate() {
        let binding = byte_binding();
        let mut a = child(7, enabled, &binding, vec![]).await?;
        let mut b = child(8, enabled, &binding, vec![]).await?;
        let coord = child(9, enabled, &binding, vec![(7, a.address), (8, b.address)]).await?;
        let coordinator = coord.client()?;
        assert_eq!(
            NodeRef::Remote(&coordinator)
                .confirm_capacity(&authority(), 1)
                .await?
                .len(),
            2
        );
        let roles = [&coord, &a, &b];
        assert_eq!(
            roles
                .iter()
                .map(|node| node.child.id())
                .collect::<BTreeSet<_>>()
                .len(),
            3
        );
        let g = Gateway::bind_remote(
            RemoteConfig {
                coordinator,
                binding: binding.clone(),
                members: vec![a.client()?, b.client()?],
            },
            "127.0.0.1:0".parse()?,
            BUDGET,
        )
        .await?;
        let service = g.bind_grpc("127.0.0.1:0".parse()?, BUDGET).await?;
        let rpc = GatewayClient::new(service.local_addr(), binding);
        let old = session(&rpc, 0).await?;
        expect_cut(&rpc, &old, 0).await?;
        for node in roles {
            let (boot, dropped) = drain(node).await?;
            assert_eq!(dropped, 0);
            assert_eq!(boot.is_empty(), !enabled);
        }
        let mut submit_ns = Vec::new();
        let mut receipts = Vec::new();
        let original = create(11, 7);
        for (write, expected) in [(original.clone(), 1), (create(12, 8), 2)] {
            let start = Instant::now();
            let (tx, ordinal) = committed(rpc.request(Operation::Submit(write), BUDGET).await?);
            submit_ns.push(start.elapsed().as_nanos() as u64);
            assert_eq!(ordinal, expected);
            receipts.push(tx);
        }
        assert_ne!(receipts[0], receipts[1]);
        for op in [
            Operation::Status(original.clone()),
            Operation::Submit(original),
        ] {
            assert_eq!(committed(rpc.request(op, BUDGET).await?), (receipts[0], 1));
        }
        expect_cut(&rpc, &old, 0).await?;
        let new = session(&rpc, 2).await?;
        expect_cut(&rpc, &new, 2).await?;
        rpc.request(Operation::Close { session: old }, BUDGET)
            .await?;
        rpc.request(Operation::Close { session: new }, BUDGET)
            .await?;
        for (node, tx) in [(&mut a, receipts[0]), (&mut b, receipts[1])] {
            let obs = node.client()?.observe_read_visibility().await?;
            let leader = obs.generation().context("missing live leader identity")?;
            assert_eq!(obs.applied_prefix(), Some(2));
            let (reports, dropped) = drain(node).await?;
            assert_eq!(dropped, 0);
            let id = receipt_log_id(node, tx).await?;
            assert_eq!(id.leader_id.term, leader.term);
            if enabled {
                let single = |kind| -> anyhow::Result<Report> {
                    let candidates: Vec<_> = reports
                        .iter()
                        .filter(|r| {
                            r.kind == kind
                                && r.batch.first.index <= id.index
                                && id.index <= r.batch.last.index
                        })
                        .collect();
                    let [r] = candidates.as_slice() else {
                        anyhow::bail!("missing or duplicate covering batch");
                    };
                    anyhow::ensure!(
                        r.batch.is_single(id),
                        "shared or mismatched log span cannot be attributed to one command"
                    );
                    let instance = r.instance.context("unbound observer")?;
                    assert_eq!(
                        (instance.group, instance.node, instance.incarnation),
                        (node.shard, 1, leader.incarnation)
                    );
                    assert!(r.ok && r.batch_bytes > 0);
                    Ok(**r)
                };
                let append = single(Kind::LogAppend)?;
                let apply = single(Kind::StateApply)?;
                let apply_begin = apply.apply_begin_ns.context("missing member apply entry")?;
                assert!(append.apply_begin_ns.is_none() && append.apply_marks.is_none());
                let marks = apply
                    .apply_marks
                    .context("missing member apply boundaries")?;
                assert!([
                    apply_begin,
                    marks.archive_verified_ns,
                    marks.entries_begin_ns,
                    marks.entries_end_ns,
                    apply.write_start_ns,
                ]
                .is_sorted());
                let append_end = append.write_start_ns + append.elapsed_ns;
                assert!(append_end <= apply_begin && apply_begin <= apply.write_start_ns);
                eprintln!(
                    "prepare-storage {}",
                    serde_json::json!({"group":node.shard,"ordinal":if node.shard==7 {1} else {2},
                    "pid":node.child.id(),"disk_log_id":id,"live_leader":leader,"dropped":dropped,"append":append,"apply":apply,
                    "intervening_unknown_ns":apply_begin-append_end,
                    "apply_prewrite_ns":apply.write_start_ns-apply_begin,
                    "archive_ns":marks.archive_verified_ns-apply_begin,
                    "tail_setup_ns":marks.entries_begin_ns-marks.archive_verified_ns,
                    "entries_ns":marks.entries_end_ns-marks.entries_begin_ns,
                    "stage_ns":apply.write_start_ns-marks.entries_end_ns})
                );
            } else {
                assert!(reports.is_empty());
            }
        }
        eprintln!(
            "cohort {}",
            serde_json::json!({"round":round+1,"enabled":enabled,"submit_ns":submit_ns,"receipt_ordinals":[1,2],"status_and_retry_ordinal":1,"checked_views":[0,2]})
        );
        service.shutdown().await;
    }
    Ok(())
}
