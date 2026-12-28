//! Overlap a retained read and a normal graph write with an in-flight v1 promotion.
use super::super::voter_gap::{check_page, stop};
use super::*;
use d2_raft::{D1Command, LogCommand};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_page_while_promotion_and_write_are_pending() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), overlap()).await?
}

async fn overlap() -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    let (addresses, _guards) = voter_ports()?;
    #[cfg(not(target_os = "linux"))]
    let addresses = reserve_addresses(8).await?;
    let (nodes, _) = addresses[..8].as_chunks::<4>();
    let mut links = routes(nodes).await?;
    let primary = tempfile::tempdir()?;
    let replica = tempfile::tempdir()?;
    let one = ObservedProcess::spawn(1, &nodes[0], primary.path(), Some(&links.bootstrap(1)))?;
    Cluster::ready_leader(&addresses, &[0]).await?;
    let ctl = nodes[0][1];
    let peer = nodes[1][1];
    let identity = RemoteIdentity {
        group: GROUP,
        node: 1,
    };
    let reader = SnapshotClient::connect(nodes[0][3], identity, BUDGET).await?;
    let node = RemoteStorageNode::new_identified(nodes[0][3], GROUP, 1, SHARD, BUDGET)?;
    let (graph, write) = run_blocking(move || -> velagraph::Result<_> {
        let graph = GraphEngine::from_storage_node(node, SHARD, 4);
        graph.create_vertex(&Vertex::new(11))?;
        let write = graph.records().prepare_create_vertex(&Vertex::new(12))?;
        Ok((graph, write))
    })
    .await??;
    assert_eq!(write.expected_sequence(), 1);
    let request = write.request_id();
    let held = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &held, &[11]).await?;

    let two = ObservedProcess::spawn(2, &nodes[1], replica.path(), None)?;
    wait_applied(peer, 2, 0).await?;
    let add = change_once(
        ctl,
        ControlRequest::AddLearner {
            id: 2,
            addr: links.peers[1].to_string(),
            blocking: true,
        },
    )
    .await?;
    let term = control_status(ctl)
        .await?
        .raft
        .context("initial leader")?
        .term;
    wait_for_peer_role(peer, 2, 1, add, term, openraft::ServerState::Learner).await?;
    let voters = BTreeSet::from([1, 2]);
    let (release, gate) = watch::channel(false);
    links
        .cut
        .set(Cut {
            leader: 1,
            term,
            desired: voters.clone(),
            release: Some(gate),
        })
        .ok()
        .context("double arm")?;
    let promote = ControlRequest::ChangeMembership {
        ids: voters.clone(),
    };
    let change = tokio::spawn(async move {
        let result = change_once(ctl, promote).await;
        (Instant::now(), result)
    });
    let (stable, joint) = timeout(BUDGET, links.seen.wait_for(Option::is_some))
        .await
        .context("waiting for stable Append")??
        .unwrap();
    assert_eq!((joint.node, joint.term, joint.index), (1, term, add + 1));
    assert_eq!(
        (stable.node, stable.term, stable.index),
        (1, term, joint.index + 1)
    );

    // No stable Append can reach voter 2 until release. Require the real
    // mutation in the leader log, not just a scheduled writer task.
    let pending = stable.index + 1;
    let writer = tokio::spawn(run_blocking(move || {
        let result = graph.records().commit_prepared(&write);
        (Instant::now(), result, graph, write)
    }));
    timeout(BUDGET, async {
        loop {
            let s = control_status(ctl).await?;
            ensure!(
                s.leader == Some(1) && s.last_log <= pending && s.applied <= joint.index,
                "{s:?}"
            );
            if (s.last_log, s.applied) == (pending, joint.index) {
                return anyhow::Ok(());
            }
            ensure!(
                !writer.is_finished() && !change.is_finished(),
                "early completion: {s:?}"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .context("waiting for graph write behind stable proposal")??;
    check_page(&reader, &held, &[11]).await?;
    let before = control_status(ctl).await?;
    assert_eq!(
        (before.last_log, before.applied, before.leader),
        (pending, joint.index, Some(1))
    );
    assert_eq!(before.raft.context("leader during promotion")?.term, term);
    let follower = control_status(peer).await?;
    assert_eq!((follower.id, follower.last_log), (2, joint.index));
    ensure!(follower.applied <= joint.index);
    ensure!(
        !change.is_finished() && !writer.is_finished(),
        "unexpected completion before release"
    );
    let released = Instant::now();
    release.send(true)?;
    let (returned, result) = change.await?;
    let installed = result?;
    ensure!(returned >= released, "membership returned before release");
    assert_eq!(installed, stable.index);
    let (finished, result, graph, write) = writer.await??;
    result?;
    ensure!(finished >= released, "write returned before release");
    eprintln!("term={term} learner={add} joint={} stable={installed} pending={pending} held=V1[11] leader_tip={} applied={} peer_tip={} change_after_release_us={} write_after_release_us={}",
              joint.index, before.last_log, before.applied, follower.last_log,
              returned.duration_since(released).as_micros(), finished.duration_since(released).as_micros());

    let current = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &current, &[11, 12]).await?;
    let first = control_status(ctl).await?;
    assert_eq!((first.last_log, first.applied), (pending, pending));
    run_blocking(move || graph.records().commit_prepared(&write)).await??;
    let replayed = reader.open(SHARD, BUDGET).await?;
    check_page(&reader, &replayed, &[11, 12]).await?;
    check_page(&reader, &held, &[11]).await?;
    for view in [held, current, replayed] {
        reader.close(view, BUDGET).await?;
    }
    let tip = pending + 1;
    wait_for_peer_role(peer, 2, 1, tip, term, openraft::ServerState::Follower).await?;
    stop(two)?;
    stop(one)?;
    for (id, dir) in [(1, primary.path()), (2, replica.path())] {
        let (committed, applied) =
            durable_config(dir, joint, &BTreeSet::from([1]), &voters, stable, false).await?;
        assert_eq!((committed, applied), (tip, tip));
        assert_eq!(check_voter_disk(dir, installed, &voters).await?, tip);
        let mut logs = DurableLogStore::open(dir.join("raft.db"))?;
        let entries = logs.try_get_log_entries(pending..=tip).await?;
        assert_eq!(entries.len(), 2);
        for (entry, index) in entries.iter().zip([pending, tip]) {
            assert_eq!(
                raft::LogId::from(entry.log_id),
                raft::LogId {
                    node: 1,
                    term,
                    index
                }
            );
        }
        assert_eq!(entries[0].payload, entries[1].payload);
        let openraft::EntryPayload::Normal(LogCommand::D1V1(D1Command::Write(w))) =
            &entries[0].payload
        else {
            anyhow::bail!("missing graph write")
        };
        assert_eq!((w.request_id, w.expected_sequence), (request, Some(1)));
        eprintln!("disk voter={id} request={request:?} identical entries={pending}/{tip} committed=applied={tip} graph=V2[11,12]");
    }
    Ok(())
}
