//! A restarted shard can be current for the pinned session but behind a new open.
use super::*;
use crate::fixed_membership::Proxy;
use d2_raft::managed_rpc::{Client, ReadEligibility};
use tokio::runtime::{Builder, Runtime};

#[test]
fn fresh_advice_is_scoped_to_the_original_process() -> anyhow::Result<()> {
    // Only enter this clock for synchronous classification of the old sample.
    // All network calls, the subprocesses and the test deadline use real time.
    let clock = Builder::new_current_thread().enable_time().build()?;
    Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?
        .block_on(async { tokio::time::timeout(Duration::from_secs(90), scenario(&clock)).await? })
}

fn reserve() -> anyhow::Result<(SocketAddr, tokio::net::TcpSocket)> {
    let guard = tokio::net::TcpSocket::new_v4()?;
    guard.set_reuseaddr(false)?;
    guard.bind(([127, 0, 0, 1], 0).into())?;
    Ok((([127, 0, 0, 4], guard.local_addr()?.port()).into(), guard))
}

async fn scenario(clock: &Runtime) -> anyhow::Result<()> {
    use ReadEligibility::{Candidate, Ineligible};
    let (control, _control_guard) = reserve()?;
    let (graph, _graph_guard) = reserve()?;
    let directory = tempfile::tempdir()?;
    fs::write(
        directory.path().join("bindings.json"),
        serde_json::to_vec(&[control, graph])?,
    )?;
    let (child, ready) = NodeProcess::spawn(directory.path(), 8, true, false).await?;
    let mut right = NodeProcess {
        child,
        ready,
        _directory: directory,
    };
    let root = right._directory.path();
    let (coord, left) = tokio::try_join!(NodeProcess::start(9, true), NodeProcess::start(7, true))?;
    let gate = Proxy::start(control).await?;
    let path = root.join("gateway.json");
    fs::write(
        &path,
        serde_json::to_vec(&json!({
            "binding":binding(),"coordinator":{"endpoint":coord.ready.control,"identity":identity(9)},
            "members":[{"endpoint":left.ready.control,"identity":identity(7),"graph_endpoint":left.ready.graph},
                       {"endpoint":gate.address,"identity":identity(8),"graph_endpoint":graph}]
        }))?,
    )?;
    let mut gateway = ServiceProcess::start(&path, root.join("gateway.stdout")).await?;
    let addr = gateway.address;
    let mut fixed = Fixed::new(grpc_channel(gateway.grpc).await?);
    write(addr, 1, vertex(1, 7, "1")).await?;
    write(addr, 2, vertex(2, 8, "3")).await?;
    write(addr, 3, reachable::edge(3, 11, 8, 3)).await?;
    let held = fixed
        .open(pb::FixedOpenRequest {
            version: Some(3),
            ..grpc_open()
        })
        .await?
        .into_inner()
        .session
        .context("V3")?;
    assert_eq!(held.version, 3);
    let check_held = |reply: pb::FixedQueryResponse| -> anyhow::Result<()> {
        assert_eq!(reply.session.as_ref(), Some(&held));
        assert_eq!(reply.data.context("V3 rows")?.rows, [path_row(11, 8, 3)]);
        Ok(())
    };
    check_held(
        fixed
            .traverse(fixed_request(&held, QUERY))
            .await?
            .into_inner(),
    )?;
    let pid = right.ready.pid;
    assert_eq!(
        (right.ready.control, right.ready.graph),
        (control, Some(graph))
    );
    let disk = root.join("data/state.db/IDENTITY");
    let original_disk = fs::read(&disk)?;
    let client = Client::new_grpc(control, identity(8), BUDGET)?;
    let old = client.observe_participant().await?;
    let prior = old.quorum_generation().context("V3 leader")?;
    assert_eq!(old.applied_prefix(), Some(3));
    {
        let _clock = clock.enter();
        tokio::time::pause();
        assert_eq!(
            client.participant_eligibility(&old, 3, Some(prior)),
            Candidate
        );
    }

    let (last, healthy_keys) =
        reachable::commit_while_behind(&gateway, &gate, &left, &coord).await?;
    right.child.kill()?;
    assert!(!right.child.wait()?.success());
    fs::rename(root.join("ready.json"), root.join("previous.json"))?;
    (right.child, right.ready) = NodeProcess::spawn(root, 8, true, false).await?;
    assert_ne!(pid, right.ready.pid);
    assert_eq!(
        (right.ready.control, right.ready.graph),
        (control, Some(graph))
    );
    assert_eq!(fs::read(disk)?, original_disk);
    let reopened = Client::new_grpc(control, identity(8), BUDGET)?;
    let lag = reopened.observe_participant().await?;
    let current = lag.quorum_generation().context("reopened leader")?;
    assert_ne!(prior.incarnation, current.incarnation);
    assert_eq!(lag.applied_prefix(), Some(3));
    {
        let _clock = clock.enter();
        assert!(old.is_fresh());
        // Without a known replacement generation this is still advice only.
        assert_eq!(reopened.participant_eligibility(&old, 3, None), Candidate);
        // V3 passes the prefix check for both. Only the generation differs.
        assert_eq!(
            reopened.participant_eligibility(&old, 3, Some(prior)),
            Candidate
        );
        assert_eq!(
            reopened.participant_eligibility(&old, 3, Some(current)),
            Ineligible
        );
    }
    assert_eq!(
        reopened.participant_eligibility(&lag, 3, Some(current)),
        Candidate
    );
    assert_eq!(
        reopened.participant_eligibility(&lag, 5, Some(current)),
        Ineligible
    );
    eprintln!("shard=8 voter=1 pid={pid}->{} same_disk=true same_endpoints=true term={}->{} incarnation_changed=true operator_clock=frozen old_V3=Candidate->Ineligible new_V3=Candidate new_V5=Ineligible",right.ready.pid,prior.term,current.term);
    // The observer above talks directly to the replacement. The unchanged
    // gateway has yet to receive its first post-restart Visibility reply.
    // V3 is already present, so lag cannot explain a refusal at this cut.
    let exact = pb::FixedOpenRequest {
        version: Some(held.version),
        ..grpc_open()
    };
    let mut snapshot = gate.next_snapshot(false);
    let (arrived, release) = gate.hold_reply(Some((current, held.version)));
    let (attempt, seen) = tokio::join!(fixed.open(exact.clone()), async {
        let result = arrived.await;
        drop(release);
        result
    });
    seen?;
    let error = attempt.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_reason(&error, pb::error_detail::Reason::OutcomeUnknown);
    assert_eq!(
        snapshot.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    );
    check_held(
        fixed
            .traverse(fixed_request(&held, QUERY))
            .await?
            .into_inner(),
    )?;

    // Deliver a fresh reply for the identical request before any replay.
    let (arrived, release) = gate.hold_reply(Some((current, held.version)));
    let (attempt, seen) = tokio::join!(fixed.open(exact), async {
        arrived.await?;
        release
            .send(())
            .map_err(|()| anyhow!("lost replacement's V3 reply"))
    });
    seen?;
    let fresh = attempt?.into_inner().session.context("replacement V3")?;
    assert_eq!(fresh.version, held.version);
    assert_eq!(fresh.incarnation, held.incarnation);
    assert_ne!(fresh.token, held.token);
    assert_eq!(snapshot.try_recv()?, (8, held.version));
    let reply = fixed
        .traverse(fixed_request(&fresh, QUERY))
        .await?
        .into_inner();
    assert_eq!(reply.session.as_ref(), Some(&fresh));
    let rows = reply.data.context("fresh V3 rows")?.rows;
    assert_eq!(rows, [path_row(11, 8, 3)]);
    fixed
        .close(pb::FixedCloseRequest {
            context: context(),
            session: Some(fresh),
        })
        .await?;
    eprintln!("V3 lost Visibility(8)={:?}/OutcomeUnknown held=unchanged fresh Visibility(8) capture=8@3 rows={rows:?}", error.code());

    // Observe and release the real gateway admission reply from the new
    // leader. A stale transport error must not satisfy the rejection.
    let (arrived, release) = gate.hold_reply(Some((current, 3)));
    let (response, seen) =
        tokio::join!(post(addr, "/preview1/queries:open", http_query()), async {
            arrived.await?;
            release
                .send(())
                .map_err(|()| anyhow!("gateway lost the V3 reply"))
        });
    seen?;
    let (code, body) = response?;
    assert_eq!(
        (code, body),
        (
            503,
            json!({"api":"velagraph.http.preview1","error":{"code":"rejected_outcome_uncertain"}})
        )
    );
    let error = fixed.open(grpc_open()).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_reason(&error, pb::error_detail::Reason::RejectedOutcomeUncertain);
    check_held(
        fixed
            .traverse(fixed_request(&held, QUERY))
            .await?
            .into_inner(),
    )?;

    gate.pause_advances(false);
    write(addr, 5, last).await?;
    let caught = reopened.observe_participant().await?;
    assert_eq!(caught.quorum_generation(), Some(current));
    assert_eq!(caught.applied_prefix(), Some(VERSION));
    assert_eq!(
        reopened.participant_eligibility(&caught, VERSION, Some(current)),
        Candidate
    );
    let mut capture = gate.next_snapshot(false);
    let new = read_complete(addr, &mut fixed, 1).await?;
    assert_eq!(capture.try_recv()?, (8, VERSION));
    reachable::check_added_vertex(&mut fixed, &new).await?;
    assert_eq!(new.incarnation, held.incarnation);
    assert_ne!(new.token, held.token);
    check_held(
        fixed
            .traverse(fixed_request(&held, QUERY))
            .await?
            .into_inner(),
    )?;
    eprintln!("V5 shard7_keys={healthy_keys} shard8_visibility=3 HTTP=503 gRPC=Unavailable no rows, withheld={} after original ID replay V5=Candidate capture=8@5 vertex=8:99 HTTP/gRPC=[7:10->7:1,7:11->8:3] held V3=[7:11->8:3]",gate.withheld());
    gateway.graceful_stop().await?;
    Ok(())
}
