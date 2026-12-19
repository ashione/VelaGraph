//! Contrast a decision, its fixed graph release and one native projection cut.
use super::*;
use crate::fixed_membership::Proxy;
use d2_raft::managed_rpc::Client;
use projection::{observe_batch_response::Outcome, observed_row::Value as Cell};
use replicated_graph::managed_gateway::published_batch_graph_version;

const GRAPH_VERSION: &str = "velagraph-published-graph-version";

fn batch(release: &Value, floor: u64) -> anyhow::Result<projection::ObserveBatchRequest> {
    Ok(projection::ObserveBatchRequest {
        target: point_request(release)?.target,
        minimum_offset: Some(floor),
        row_ids: vec![0, 99, 0],
        time: Some(0),
        timeout_millis: 3000,
    })
}

async fn check_batch(
    client: &mut Point,
    release: &Value,
    floor: u64,
    offset: u64,
    value: u64,
    selected_version: u64,
) -> anyhow::Result<()> {
    let request = batch(release, floor)?;
    let mut reply = client.observe_batch(request.clone()).await?;
    let graph = published_batch_graph_version(&request, &reply);
    assert_eq!(graph, (floor <= offset).then_some(selected_version));
    if graph.is_some() {
        let mut other = request.clone();
        other.target.as_mut().unwrap().generation += 1;
        assert_eq!(published_batch_graph_version(&other, &reply), None);
        other = request.clone();
        other.minimum_offset = Some(offset + 1);
        assert_eq!(published_batch_graph_version(&other, &reply), None);
        // Client-only controls on the actual response, after checking its wire metadata.
        let saved = reply.metadata_mut().remove(GRAPH_VERSION).unwrap();
        assert_eq!(published_batch_graph_version(&request, &reply), None);
        reply.metadata_mut().insert(GRAPH_VERSION, "03".parse()?);
        assert_eq!(published_batch_graph_version(&request, &reply), None);
        reply.metadata_mut().insert(GRAPH_VERSION, saved.clone());
        reply.metadata_mut().append(GRAPH_VERSION, saved);
        assert_eq!(published_batch_graph_version(&request, &reply), None);
    } else {
        assert!(!reply.metadata().contains_key(GRAPH_VERSION));
    }
    let response = reply.into_inner();
    assert_eq!(response.target, request.target);
    assert_eq!(
        (response.applied_offset, response.partition_version),
        (offset, 2)
    );
    let expected = if floor > offset {
        Outcome::Pending(projection::Empty {})
    } else {
        let hit = Cell::Present(projection::ProjectionRow { ids: vec![value] });
        Outcome::Ready(projection::ObservedRows {
            rows: [hit.clone(), Cell::Missing(projection::Empty {}), hit]
                .map(|value| projection::ObservedRow { value: Some(value) })
                .into(),
        })
    };
    assert_eq!(response.outcome, Some(expected));
    eprintln!(
        "generation={} floor={floor} observed={offset}/V2 graph={graph:?} rows={:?}",
        release["generation"], response.outcome
    );
    Ok(())
}

fn exact(version: u64) -> pb::FixedOpenRequest {
    pb::FixedOpenRequest {
        context: context(),
        version: Some(version),
        ttl_millis: 60_000,
    }
}

// The Go interop job supplies a real SDK client. Ordinary Rust tests need no Go toolchain.
fn check_go_batch(dir: &Path, grpc: SocketAddr, g4: &Value, version: u64) -> anyhow::Result<()> {
    let Some(binary) = std::env::var_os("VELAGRAPH_GO_INTEROP_BIN") else {
        return Ok(());
    };
    let target = point_request(g4)?.target.context("published target")?;
    let path = dir.join("projection-target.pb");
    fs::write(&path, prost::Message::encode_to_vec(&target))?;
    let status = Command::new(binary)
        .arg("-endpoint")
        .arg(grpc.to_string())
        .arg("-projection-target")
        .arg(path)
        .arg("-projection-version")
        .arg(version.to_string())
        .status()?;
    anyhow::ensure!(status.success(), "Go projection client failed: {status}");
    Ok(())
}

async fn after_switch(
    channel: tonic::transport::Channel,
    g3: &Value,
    g4: &Value,
) -> anyhow::Result<()> {
    let mut fixed = Fixed::new(channel.clone());
    let mut point = Point::new(channel);
    let session = fixed
        .open(exact(3))
        .await?
        .into_inner()
        .session
        .context("V3")?;
    assert_eq!(session.version, 3);
    assert_eq!(
        property(&mut fixed, &session, 1, "release").await?,
        g4.to_string()
    );
    let retired = point.observe_batch(batch(g3, 90)?).await.unwrap_err();
    assert!(!retired.metadata().contains_key(GRAPH_VERSION));
    assert_eq!(retired.code(), tonic::Code::FailedPrecondition);
    assert_reason(&retired, pb::error_detail::Reason::IdentityMismatch);
    check_batch(&mut point, g4, 90, 41, 200, session.version).await?;
    check_batch(&mut point, g4, 41, 41, 200, session.version).await?;
    assert_eq!(open(&mut fixed).await?.version, 3);
    Ok(())
}

async fn reject_unpublished(
    fixed: &mut Fixed,
    point: &mut Point,
    g3: &Value,
    g4: &Value,
) -> anyhow::Result<()> {
    let unavailable = fixed.open(exact(3)).await.unwrap_err();
    assert_eq!(unavailable.code(), tonic::Code::Unavailable);
    assert_reason(
        &unavailable,
        pb::error_detail::Reason::RejectedOutcomeUncertain,
    );
    for (target, floor) in [(g3, 0), (g4, 0), (g4, 41)] {
        let error = point
            .observe_batch(batch(target, floor)?)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert_reason(&error, pb::error_detail::Reason::QueryUnavailable);
        assert!(!error.metadata().contains_key(GRAPH_VERSION));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn release_status_cannot_lend_a_retired_source_floor() -> anyhow::Result<()> {
    exercise_release(Restart::AfterVisibility).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gateway_restart_while_release_is_committed_but_not_visible() -> anyhow::Result<()> {
    exercise_release(Restart::GatewayDuringLag).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_cohort_preserves_the_unpublished_release() -> anyhow::Result<()> {
    exercise_release(Restart::CohortDuringLag).await
}

enum Restart {
    AfterVisibility,
    GatewayDuringLag,
    CohortDuringLag,
}

fn kill_and_wait(child: &mut Child) -> anyhow::Result<()> {
    child.kill()?;
    let exit = child.wait()?;
    assert!(!exit.success());
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&exit),
        Some(9)
    );
    Ok(())
}

// The caller has reaped every old process before reopening any database.
async fn reopen(node: &mut NodeProcess, shard: u64) -> anyhow::Result<()> {
    let dir = node._directory.path();
    let disks = ["raft.db", "state.db"].map(|db| dir.join("data").join(db).join("IDENTITY"));
    let original = [fs::read(&disks[0])?, fs::read(&disks[1])?];
    let pid = node.ready.pid;
    fs::rename(dir.join("ready.json"), dir.join("prior-ready.json"))?;
    fs::write(dir.join("cold-shard.json"), serde_json::to_vec(&shard)?)?;
    (node.child, node.ready) = NodeProcess::spawn(dir, shard, true, false).await?;
    assert_ne!(node.ready.pid, pid);
    for (path, expected) in disks.iter().zip(original) {
        assert!(!expected.is_empty());
        assert_eq!(fs::read(path)?, expected);
    }
    eprintln!(
        "shard={shard} pid={pid}->{} raft_and_state_identity_preserved=true",
        node.ready.pid
    );
    Ok(())
}

async fn check_other_build(
    dir: &Path,
    config: &Path,
    g3: &Value,
    g4: &Value,
    write: &Value,
    ack: &Value,
) -> anyhow::Result<()> {
    // Cold gateway with two valid checkpoints but no build selected by the visible
    // release. Even G4's graph, generation, partition, offset and version match.
    let other = tempfile::tempdir_in(dir)?;
    let shadow = admitted_release(other.path(), 4, 41, 999)?;
    assert_ne!(shadow["lineage"], g4["lineage"]);
    let mut expected_shadow = g4.clone();
    expected_shadow["lineage"] = shadow["lineage"].clone();
    assert_eq!(shadow, expected_shadow);
    let mut alternate: Value = serde_json::from_slice(&fs::read(config)?)?;
    let candidate = &mut alternate["projection_checkpoints"]["candidates"][1];
    *candidate = shadow.clone();
    candidate["path"] = json!(other.path().join("checkpoint"));
    let path = dir.join("alternate.json");
    fs::write(&path, serde_json::to_vec(&alternate)?)?;
    let mut mismatch = ServiceProcess::start(&path, dir.join("alternate.stdout")).await?;
    let channel = grpc_channel(mismatch.grpc).await?;
    let mut fixed = Fixed::new(channel.clone());
    let mut point = Point::new(channel);
    for endpoint in [STATUS, SUBMIT] {
        assert_eq!(
            post(mismatch.address, endpoint, write.clone()).await?,
            (200, ack.clone())
        );
        let latest = open(&mut fixed).await?;
        assert_eq!(latest.version, 3);
        assert_eq!(
            property(&mut fixed, &latest, 1, "release").await?,
            g4.to_string()
        );

        // The published target fails local admission. Both admitted targets
        // pass that check but neither matches the fixed release record.
        let missing = point.observe_batch(batch(g4, 41)?).await.unwrap_err();
        assert_eq!(missing.code(), tonic::Code::FailedPrecondition);
        assert_reason(&missing, pb::error_detail::Reason::IdentityMismatch);
        assert!(!missing.metadata().contains_key(GRAPH_VERSION));
        for (target, floor) in [(&shadow, 41), (g3, 90)] {
            let error = point
                .observe_batch(batch(target, floor)?)
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::Unavailable);
            assert_reason(&error, pb::error_detail::Reason::QueryUnavailable);
            assert!(!error.metadata().contains_key(GRAPH_VERSION));
        }
        eprintln!(
            "{endpoint} receipt={ack} fixed=V3 release=G4@41 published=IDENTITY_MISMATCH \
             shadow/retired=QUERY_UNAVAILABLE no_graph_header=true"
        );
    }
    drop((fixed, point));
    mismatch.graceful_stop().await
}

async fn exercise_release(restart: Restart) -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let dir = root.path();
    let old = tempfile::tempdir_in(dir)?;
    let new = tempfile::tempdir_in(dir)?;
    // Same graph, source, row IDs and native version. The new build starts lower.
    let g3 = admitted_release(old.path(), 3, 90, 100)?;
    let g4 = admitted_release(new.path(), 4, 41, 200)?;
    assert_eq!(g3["applied"]["partition"], g4["applied"]["partition"]);
    assert_ne!(g3["lineage"], g4["lineage"]);
    // Finish all spawns even on one startup error so every child has an owner.
    let (c, a, b) = tokio::join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    );
    let (mut c, mut a, mut b) = (c?, a?, b?);
    let mut gate = Proxy::start(b.ready.control).await?;
    let mut left = Client::new_grpc(a.ready.control, identity(7), BUDGET)?;
    let mut right = Client::new_grpc(b.ready.control, identity(8), BUDGET)?;
    let config = dir.join("service.json");
    let mut candidates = [g3.clone(), g4.clone()];
    candidates[0]["path"] = json!(old.path().join("checkpoint"));
    candidates[1]["path"] = json!(new.path().join("checkpoint"));
    let configure = |c: &NodeProcess,
                     a: &NodeProcess,
                     b: &NodeProcess,
                     gate: &Proxy|
     -> anyhow::Result<()> {
        fs::write(
            &config,
            serde_json::to_vec(&json!({
                "binding": binding(), "coordinator":{"endpoint":c.ready.control,"identity":identity(9)},
                "members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},
                           {"endpoint":gate.address,"identity":identity(8),"graph_endpoint":b.ready.graph}],
                "projection_checkpoints":{"record":{"partition":7,"id":1},"candidates":candidates}
            }))?,
        )?;
        Ok(())
    };
    configure(&c, &a, &b, &gate)?;
    let mut service = ServiceProcess::start(&config, dir.join("gateway.stdout")).await?;
    let addr = service.address;
    let channel = grpc_channel(service.grpc).await?;
    let mut fixed = Fixed::new(channel.clone());
    let mut point = Point::new(channel.clone());
    let mut seed = vertex(1, 7, "1");
    seed["mutation"]["vertex"]["properties"] = json!({"release":release_value(&g3)});
    for (ordinal, write) in [(1, seed), (2, vertex(2, 8, "2"))] {
        let (code, ack) = post(addr, SUBMIT, write).await?;
        assert_eq!(code, 200, "{ack}");
        assert_eq!(
            ack["result"]["status"],
            json!({"type":"committed","ordinal":ordinal.to_string(),"visible":true})
        );
    }
    let pinned = fixed
        .open(exact(2))
        .await?
        .into_inner()
        .session
        .context("V2")?;
    assert_eq!(pinned.version, 2);
    assert_eq!(
        property(&mut fixed, &pinned, 1, "release").await?,
        g3.to_string()
    );
    check_batch(&mut point, &g3, 90, 90, 100, pinned.version).await?;

    // Only shard 8's AdvanceRetained is blocked. Both sealed builds stay available.
    gate.pause_advances(true);
    let write = release_patch(3, &g3, &g4);
    let (code, ack) = post(addr, SUBMIT, write.clone()).await?;
    assert_eq!(code, 200, "{ack}");
    assert!(gate.withheld() > 0);
    assert_eq!(ack["result"]["external_id"], write["external_id"]);
    assert!(ack["result"]["transaction_id"]
        .as_str()
        .is_some_and(|id| !id.is_empty()));
    assert_eq!(
        ack["result"]["status"],
        json!({"type":"committed","ordinal":"3","visible":false})
    );
    assert_eq!(post(addr, STATUS, write.clone()).await?, (200, ack.clone()));
    assert_eq!(
        left.observe_read_visibility().await?.applied_prefix(),
        Some(3)
    );
    assert_eq!(
        right.observe_read_visibility().await?.applied_prefix(),
        Some(2)
    );
    reject_unpublished(&mut fixed, &mut point, &g3, &g4).await?;
    assert_eq!(
        property(&mut fixed, &pinned, 1, "release").await?,
        g3.to_string()
    );
    eprintln!(
        "withheld={} prefixes=3/2 fixed3=unavailable both_batches=unavailable status={ack}",
        gate.withheld()
    );

    drop(point);
    // Read the original decision on a fresh gateway before any resubmission.
    let restart_during_lag = !matches!(restart, Restart::AfterVisibility);
    let (channel, mut fixed, pinned) = if restart_during_lag {
        let old_pid = service.child.id();
        kill_and_wait(&mut service.child)?;
        drop((channel, fixed));
        if matches!(restart, Restart::CohortDuringLag) {
            drop((left, right, gate));
            for node in [&mut c, &mut a, &mut b] {
                kill_and_wait(&mut node.child)?;
            }
            for (node, shard) in [(&mut c, 9), (&mut a, 7), (&mut b, 8)] {
                reopen(node, shard).await?;
            }
            left = Client::new_grpc(a.ready.control, identity(7), BUDGET)?;
            right = Client::new_grpc(b.ready.control, identity(8), BUDGET)?;
            gate = Proxy::start(b.ready.control).await?;
            gate.pause_advances(true);
            configure(&c, &a, &b, &gate)?;
        }
        service = ServiceProcess::start(&config, dir.join("lagging.stdout")).await?;
        assert_ne!(old_pid, service.child.id());
        assert_eq!(
            post(service.address, STATUS, write.clone()).await?,
            (200, ack.clone())
        );
        let channel = grpc_channel(service.grpc).await?;
        let mut fixed = Fixed::new(channel.clone());
        let mut point = Point::new(channel.clone());
        reject_unpublished(&mut fixed, &mut point, &g3, &g4).await?;
        let session = fixed
            .open(exact(2))
            .await?
            .into_inner()
            .session
            .context("cold V2")?;
        assert_eq!(session.version, 2);
        assert_ne!(session.incarnation, pinned.incarnation);
        assert_eq!(
            property(&mut fixed, &session, 1, "release").await?,
            g3.to_string()
        );
        assert_eq!(
            left.observe_read_visibility().await?.applied_prefix(),
            Some(3)
        );
        assert_eq!(
            right.observe_read_visibility().await?.applied_prefix(),
            Some(2)
        );
        eprintln!(
            "before retry gateway={old_pid}->{} new_session=true prefixes=3/2 \
             fixed2_release_record=G3@90 fixed3=unavailable both_batches=unavailable status={ack}",
            service.child.id()
        );

        // Even the original Submit cannot make the release visible while the gate holds.
        let withheld = gate.withheld();
        assert_eq!(
            post(service.address, SUBMIT, write.clone()).await?,
            (200, ack.clone())
        );
        assert!(gate.withheld() > withheld);
        reject_unpublished(&mut fixed, &mut point, &g3, &g4).await?;
        eprintln!(
            "blocked retry withheld={withheld}->{} still_not_visible=true",
            gate.withheld()
        );
        (channel, fixed, session)
    } else {
        (channel, fixed, pinned)
    };

    gate.pause_advances(false);
    let addr = service.address;
    let mut expected = ack;
    expected["result"]["status"]["visible"] = json!(true);
    let (code, ack) = post(addr, SUBMIT, write.clone()).await?;
    assert_eq!((code, &ack), (200, &expected));
    assert_eq!(post(addr, STATUS, write.clone()).await?, (200, ack.clone()));
    assert_eq!(
        right.observe_read_visibility().await?.applied_prefix(),
        Some(3)
    );
    if matches!(restart, Restart::CohortDuringLag) {
        // An exact duplicate must not create another graph version.
        assert_eq!(post(addr, SUBMIT, write.clone()).await?, (200, ack.clone()));
        assert_eq!(
            left.observe_read_visibility().await?.applied_prefix(),
            Some(3)
        );
        assert_eq!(
            right.observe_read_visibility().await?.applied_prefix(),
            Some(3)
        );
        eprintln!("duplicate_after_visibility=true prefixes=3/3 same_receipt=true");
    }
    after_switch(channel, &g3, &g4).await?;
    check_go_batch(dir, service.grpc, &g4, 3)?;
    assert_eq!(
        property(&mut fixed, &pinned, 1, "release").await?,
        g3.to_string()
    );
    eprintln!(
        "gateway={} pinned_graph=2 latest_graph=3 visible={ack}",
        service.child.id()
    );
    drop(fixed);
    service.graceful_stop().await?;
    if restart_during_lag {
        return Ok(());
    }

    check_other_build(dir, &config, &g3, &g4, &write, &ack).await?;

    // Cold gateway, same sealed files and live cohort. No old session is reused.
    let mut cold = ServiceProcess::start(&config, dir.join("cold.stdout")).await?;
    assert_eq!(
        post(cold.address, STATUS, write.clone()).await?,
        (200, ack.clone())
    );
    // Restoring the original binding alone suffices, before any further write.
    let mut restored = Point::new(grpc_channel(cold.grpc).await?);
    check_batch(&mut restored, &g4, 41, 41, 200, 3).await?;
    drop(restored);
    assert_eq!(post(cold.address, SUBMIT, write).await?, (200, ack));
    after_switch(grpc_channel(cold.grpc).await?, &g3, &g4).await?;
    eprintln!(
        "cold_gateway={} same_receipt=true latest_graph=3 retired=identity_mismatch",
        cold.child.id()
    );
    // The release was written at ordinal 3. An unrelated write changes the
    // graph version selecting it without advancing the checkpoint or its rows.
    let (code, later) = post(cold.address, SUBMIT, vertex(4, 8, "3")).await?;
    assert_eq!(code, 200);
    assert_eq!(
        later["result"]["status"],
        json!({"type":"committed","ordinal":"4","visible":true})
    );
    let channel = grpc_channel(cold.grpc).await?;
    let mut point = Point::new(channel.clone());
    check_batch(&mut point, &g4, 41, 41, 200, 4).await?;
    let mut fixed = Fixed::new(channel);
    let v4 = fixed
        .open(exact(4))
        .await?
        .into_inner()
        .session
        .context("V4")?;
    assert_eq!(v4.version, 4);
    assert_eq!(
        property(&mut fixed, &v4, 1, "release").await?,
        g4.to_string()
    );
    check_go_batch(dir, cold.grpc, &g4, v4.version)?;
    cold.graceful_stop().await?;
    Ok(())
}
