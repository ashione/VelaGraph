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

async fn session(rpc: &GatewayClient, version: Option<u64>) -> anyhow::Result<Session> {
    let Reply::OpenSession(out) = rpc
        .request(
            Operation::OpenSession {
                version,
                ttl_millis: 60_000,
            },
            BUDGET,
        )
        .await?
    else {
        anyhow::bail!("expected a session for {version:?}")
    };
    if let Some(v) = version {
        assert_eq!(out.version, v);
    }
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
        let present = version >= if partition == 7 { 1 } else { 2 };
        let expected = if present {
            vec![vertex(partition)]
        } else {
            vec![]
        };
        assert_eq!(&actual, session);
        assert_eq!(data.rows, expected);
        assert_eq!(data.completeness, QueryCompleteness::Unverified);
    }
    // An unqualified V() enumerates both partitions, including any stray replay vertex.
    let query = Query {
        partition: 7,
        text: "g.V().label()".into(),
    };
    let Reply::Traverse {
        session: returned,
        query: echo,
        data,
    } = rpc
        .request(
            Operation::Traverse {
                session: session.clone(),
                query: query.clone(),
            },
            BUDGET,
        )
        .await?
    else {
        anyhow::bail!("expected a fixed traversal")
    };
    assert_eq!(&returned, session);
    assert_eq!(echo, query);
    assert_eq!(data.completeness, QueryCompleteness::Unverified);
    let labels = match version {
        0 => vec![],
        1 => vec![value(7, 1, "person")],
        2 => vec![value(7, 1, "person"), value(8, 1, "person")],
        _ => anyhow::bail!("unexpected fixture version"),
    };
    assert_eq!(data.rows, labels);
    Ok(())
}

/// Resolve the public receipt against the actual stored command after its owner exits.
/// Keep transaction IDs and command contents out of the diagnostic output.
async fn receipt_log_id(
    node: &mut Process,
    tx: [u8; 16],
) -> anyhow::Result<(openraft::LogId<u64>, u64)> {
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
            matches.push((entry.log_id, p.cut.event_count));
        }
    }
    let [(id, cut_events)] = matches.as_slice() else {
        anyhow::bail!("expected exactly one retained prepare on disk");
    };
    let applied = state.applied().await.context("unapplied")?;
    let committed = store.read_committed().await?.context("uncommitted")?;
    assert!(applied.index >= id.index && committed.index >= id.index);
    eprintln!(
        "disk-check {}",
        serde_json::json!({"pid":node.child.id(),"group":node.shard,"prepare":id,"cut_events":cut_events,"applied":applied,"committed":committed})
    );
    Ok((*id, *cut_events))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in durable single-voter process measurement"]
async fn matches_prepare_append_and_apply_to_public_receipt() -> anyhow::Result<()> {
    compare(&[false, true], 0).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in paired durable observer overhead"]
async fn paired_durable_observer_overhead() -> anyhow::Result<()> {
    // Two excluded warmups followed by four adjacent pairs in ABBA then BAAB order.
    const OFF: bool = false;
    const ON: bool = true;
    compare(&[OFF, ON, OFF, ON, ON, OFF, ON, OFF, OFF, ON], 2).await
}

async fn timed(rpc: &GatewayClient, write: Write) -> (u64, gateway::Result<Reply>) {
    let op = Operation::Submit(write);
    let start = Instant::now();
    let result = rpc.request(op, BUDGET).await;
    (start.elapsed().as_nanos() as u64, result)
}

async fn compare(modes: &[bool], warmups: usize) -> anyhow::Result<()> {
    let _fixture = PROCESS_SCENARIO.lock().await;
    for (round, &enabled) in modes.iter().enumerate() {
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
        let old = session(&rpc, Some(0)).await?;
        expect_cut(&rpc, &old, 0).await?;
        for node in roles {
            let (boot, dropped) = drain(node).await?;
            assert_eq!(dropped, 0);
            assert_eq!(boot.is_empty(), !enabled);
        }
        let counters = || {
            roles.map(|node| {
                let pid = node.child.id();
                let sample = lifecycle_attribution::process_sample(pid);
                serde_json::json!({"group":node.shard,"pid":pid,"proc":sample})
            })
        };
        let original = create(11, 7);
        let mut changed = original.clone();
        let Mutation::CreateVertex { vertex, .. } = &mut changed.mutation else {
            unreachable!()
        };
        vertex.id = 2;
        let before = counters();
        let (a_ns, first) = timed(&rpc, original.clone()).await;
        let (b_ns, second) = timed(&rpc, create(12, 8)).await;
        let (retry_ns, retry) = timed(&rpc, original.clone()).await;
        let (reject_ns, reject) = timed(&rpc, changed).await;
        let after = counters();
        let first = first?;
        let (tx_a, one) = committed(first.clone());
        let (tx_b, two) = committed(second?);
        assert_eq!((one, two), (1, 2));
        assert_ne!(tx_a, tx_b);
        assert_eq!(retry?, first);
        assert_eq!(reject, Err(gateway::Error::Identity));
        assert_eq!(
            rpc.request(Operation::Status(original), BUDGET).await?,
            first
        );
        let latest = session(&rpc, None).await?;
        assert_eq!(latest.version, 2);
        expect_cut(&rpc, &latest, 2).await?;
        rpc.request(Operation::Close { session: latest }, BUDGET)
            .await?;
        expect_cut(&rpc, &old, 0).await?;
        let middle = session(&rpc, Some(1)).await?;
        expect_cut(&rpc, &middle, 1).await?;
        rpc.request(Operation::Close { session: middle }, BUDGET)
            .await?;
        let new = session(&rpc, Some(2)).await?;
        expect_cut(&rpc, &new, 2).await?;
        rpc.request(Operation::Close { session: old }, BUDGET)
            .await?;
        rpc.request(Operation::Close { session: new }, BUDGET)
            .await?;
        let (coord_reports, dropped) = drain(&coord).await?;
        assert_eq!(dropped, 0);
        assert_eq!(coord_reports.is_empty(), !enabled);
        let mut report_counts = BTreeMap::from([(coord.shard, coord_reports.len())]);
        for (node, tx) in [(&mut a, tx_a), (&mut b, tx_b)] {
            let obs = node.client()?.observe_read_visibility().await?;
            let leader = obs.generation().context("missing live leader identity")?;
            assert_eq!(obs.applied_prefix(), Some(2));
            let (reports, dropped) = drain(node).await?;
            assert_eq!(dropped, 0);
            report_counts.insert(node.shard, reports.len());
            let (id, cut_events) = receipt_log_id(node, tx).await?;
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
                let walk = marks.ledger_walk.context("missing member ledger walk")?;
                // No concurrent writer in this fixture. The retained cut is the whole prefix.
                assert_eq!(walk.events, cut_events);
                assert!(
                    walk.segments > 0 && walk.segments <= walk.events && walk.encoded_bytes > 0
                );
                assert!([
                    apply_begin,
                    walk.begin_ns,
                    walk.end_ns,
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
                    "before_walk_ns":walk.begin_ns-apply_begin,
                    "ledger_walk_ns":walk.end_ns-walk.begin_ns,
                    "after_walk_ns":marks.archive_verified_ns-walk.end_ns,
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
            serde_json::json!({"round":round+1,"warmup":round<warmups,"enabled":enabled,
                "submit_ns":[a_ns,b_ns],"retry_ns":retry_ns,"reject_ns":reject_ns,
                "before":before,"after":after,"reports":report_counts,"dropped":0,
                "receipt_ordinals":[one,two],"status_and_retry_ordinal":one,
                "changed_command":"Identity","checked_views":[0,1,2],"latest":two})
        );
        service.shutdown().await;
    }
    Ok(())
}
