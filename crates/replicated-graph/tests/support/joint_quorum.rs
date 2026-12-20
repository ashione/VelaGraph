//! After election under a joint configuration, keep only a majority of the new side.
use super::super::voter_gap::{check_page, stop};
use super::*;
use d2_raft::{D1Command, LogCommand};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_majority_alone_cannot_commit_joint_writes() -> anyhow::Result<()> {
    timeout(Duration::from_secs(90), scenario_with_one_side()).await?
}

async fn scenario_with_one_side() -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    let (addresses, _guards) = {
        let (mut ports, first) = voter_ports()?;
        let (more, second) = voter_ports()?;
        ports.extend_from_slice(&more[..4]);
        (ports, (first, second))
    };
    #[cfg(not(target_os = "linux"))]
    let addresses = reserve_addresses(16).await?;
    let (nodes, _) = addresses.as_chunks::<4>();
    let mut routes = routes(nodes).await?;
    let dirs = (0..4)
        .map(|_| tempfile::tempdir())
        .collect::<std::io::Result<Vec<_>>>()?;
    let start =
        |i: usize, bootstrap| ObservedProcess::spawn(i + 1, &nodes[i], dirs[i].path(), bootstrap);
    let mut live = (0..4)
        .map(|i| start(i, (i == 0).then_some(routes.bootstrap.as_str())).map(Some))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let old = Cluster::ready_leader(&addresses, &[0, 1, 2, 3]).await?;
    let id = |i: usize| i as u64 + 1;
    let graph = |i: usize| -> anyhow::Result<_> {
        Ok(GraphEngine::from_storage_node(
            RemoteStorageNode::new_identified(nodes[i][3], GROUP, id(i), SHARD, BUDGET)?,
            SHARD,
            4,
        ))
    };
    let first = graph(old)?;
    run_blocking(move || first.create_vertex(&Vertex::new(11))).await??;
    let ctl = nodes[old][1];
    let before = control_status(ctl).await?;
    let term = before.raft.context("initial term")?.term;
    for (i, endpoints) in nodes.iter().enumerate() {
        wait_applied(endpoints[1], id(i), before.applied).await?;
    }
    let survivors: Vec<_> = (0..4).filter(|&i| i != old).collect();
    let original = BTreeSet::from([1, 2, 3, 4]);
    let desired: BTreeSet<_> = survivors.iter().copied().map(id).collect();
    routes
        .cut
        .set(Cut {
            leader: id(old),
            term,
            desired: desired.clone(),
        })
        .ok()
        .context("double arm")?;
    let change = ControlRequest::ChangeMembership {
        ids: desired.clone(),
    };
    let call = tokio::spawn(change_once(ctl, change.clone()));
    let (blocked, joint) = routes.seen.wait_for(Option::is_some).await?.unwrap();
    assert_eq!(
        (joint.node, joint.term, blocked.index),
        (id(old), term, joint.index + 1)
    );
    ensure!(!call.is_finished());
    stop(live[old].take().unwrap())?;
    let error = call.await?.expect_err("stable returned success");
    durable_config(dirs[old].path(), joint, &original, &desired, blocked, true).await?;
    eprintln!("old={original:?} target={desired:?} outgoing={old_id} joint={joint:?} committed=applied={} isolated={blocked:?} change={error:#}",joint.index,old_id=id(old));

    // Withhold the explicit second ChangeMembership. The outgoing stable
    // proposal was never replicated. The new leader is still governed by both sets.
    let leader = Cluster::ready_leader(&addresses, &survivors).await?;
    let control = nodes[leader][1];
    let identity = RemoteIdentity {
        group: GROUP,
        node: id(leader),
    };
    let reader = SnapshotClient::connect(nodes[leader][3], identity, BUDGET).await?;
    let held = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &held, &[11]).await?;
    let writer = graph(leader)?;
    let (writer, write) = run_blocking(move || -> velagraph::Result<_> {
        let write = writer.records().prepare_create_vertex(&Vertex::new(12))?;
        Ok((writer, write))
    })
    .await??;
    assert_eq!(write.expected_sequence(), 1);
    let request = write.request_id();
    let elected = control_status(control).await?;
    let new_term = elected.raft.context("successor term")?.term;
    ensure!(
        new_term > term && elected.applied > joint.index && elected.last_log == elected.applied
    );
    let floor = elected.applied;
    for &i in &survivors {
        wait_applied(nodes[i][1], id(i), floor).await?;
    }
    let mut peers = survivors.iter().copied().filter(|&i| i != leader);
    let missing = peers.next().unwrap();
    let witness = peers.next().unwrap();
    stop(live[missing].take().unwrap())?;
    let pending = floor + 1;
    let proposed = raft::LogId {
        node: id(leader),
        term: new_term,
        index: pending,
    };
    // Record the first successful follow-up heartbeat on this exact log ID.
    // Compare inside the blocking caller, independent of async task wakeups.
    let probe = routes.heartbeat.get_or_init(|| HeartbeatProbe {
        target: id(witness),
        previous: proposed,
        first_success: OnceLock::new(),
    });
    let (writer, write, failure, returned) = run_blocking(move || {
        let failure = writer.records().commit_prepared(&write).unwrap_err();
        (writer, write, failure, Instant::now())
    })
    .await?;
    let &(observed, vote, committed) = probe
        .first_success
        .get()
        .context("no heartbeat acknowledged the pending log")?;
    ensure!(
        observed < returned,
        "heartbeat must precede the write result"
    );
    assert_eq!(
        (vote.node, vote.term, vote.committed),
        (id(leader), new_term, true)
    );
    assert_eq!(
        committed,
        raft::LogId {
            index: floor,
            ..proposed
        }
    );
    eprintln!("heartbeat success target={} previous={proposed:?} committed={committed:?} before_write_return_us={}",id(witness),returned.duration_since(observed).as_micros());
    assert!(
        matches!(failure, velagraph::Error::StorageNode(velagraph::StorageNodeError::Timeout{request_id:Some(r)}) if r==request),
        "{failure:?}"
    );
    let denied = reader.open(SHARD, BUDGET).await.unwrap_err();
    assert!(
        matches!(
            denied,
            RemoteError::Unavailable | RemoteError::Timeout { request_id: None }
        ),
        "{denied:?}"
    );
    check_page(&reader, &held, &[11]).await?;
    for i in [leader, witness] {
        let status = control_status(nodes[i][1]).await?;
        assert_eq!(
            (status.id, status.leader, status.last_log, status.applied),
            (id(i), Some(id(leader)), pending, floor)
        );
        assert_eq!(status.raft.context("term")?.term, new_term);
    }
    eprintln!("live=[{},{}] old=2/4 desired=2/3 term={new_term} last={pending} applied={floor} fresh={denied:?} write={failure:?}",id(leader),id(witness));

    // Only after the live checks, stop the second copy to examine its commit marker.
    stop(live[witness].take().unwrap())?;
    let entry = {
        let mut logs = DurableLogStore::open(dirs[witness].path().join("raft.db"))?;
        let mut state = Arc::new(StateMachine::open(dirs[witness].path().join("state.db"))?);
        let (applied, membership) = state.applied_state().await?;
        assert_eq!(logs.read_committed().await?.unwrap().index, floor);
        assert_eq!(applied.unwrap().index, floor);
        assert_eq!(raft::LogId::from(membership.log_id().unwrap()), joint);
        assert_eq!(
            membership.membership().get_joint_config(),
            &[original.clone(), desired.clone()]
        );
        assert_eq!(state.d1_metadata().await, Some((SHARD, 3, 1)));
        let entry = logs
            .try_get_log_entries(pending..=pending)
            .await?
            .pop()
            .context("replicated write")?;
        assert_eq!(raft::LogId::from(entry.log_id), proposed);
        let openraft::EntryPayload::Normal(LogCommand::D1V1(D1Command::Write(w))) = &entry.payload
        else {
            anyhow::bail!("expected D1 write")
        };
        assert_eq!((w.request_id, w.expected_sequence), (request, Some(1)));
        eprintln!("witness={} disk committed=applied={floor} membership={joint:?} request={request:?} log={pending} graph=V1",id(witness));
        entry
    };
    for i in [missing, witness] {
        live[i] = Some(start(i, None)?);
    }
    for &i in &survivors {
        wait_applied(nodes[i][1], id(i), pending).await?;
    }
    let visible = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &visible, &[11, 12]).await?;
    eprintln!("before retry request={request:?} V2=[11,12]");
    reader.close(visible, BUDGET).await?;
    run_blocking(move || writer.records().commit_prepared(&write)).await??;
    let stable = change_once(control, change).await?;
    assert_eq!(stable, pending + 2);
    let fresh = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &fresh, &[11, 12]).await?;
    check_page(&reader, &held, &[11]).await?;
    reader.close(fresh, BUDGET).await?;
    reader.close(held, BUDGET).await?;
    for &i in &survivors {
        wait_applied(nodes[i][1], id(i), stable).await?;
    }
    for i in survivors {
        stop(live[i].take().unwrap())?;
        let final_at = raft::LogId {
            node: id(leader),
            term: new_term,
            index: stable,
        };
        durable_config(dirs[i].path(), joint, &original, &desired, final_at, false).await?;
        assert_eq!(
            check_voter_disk(dirs[i].path(), stable, &desired).await?,
            stable
        );
        let mut logs = DurableLogStore::open(dirs[i].path().join("raft.db"))?;
        let writes = logs.try_get_log_entries(pending..stable).await?;
        assert_eq!(writes.len(), 2);
        assert_eq!(writes[0], entry);
        assert_eq!(writes[1].payload, entry.payload);
        eprintln!(
            "voter={} original={pending} retry={} stable={stable} V2=[11,12]",
            id(i),
            pending + 1
        );
    }
    Ok(())
}
