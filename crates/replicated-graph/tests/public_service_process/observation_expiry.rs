//! Operator advice has a separate lifetime from request-time certified reads.
use super::*;
use crate::fixed_membership::Proxy;
use d2_raft::managed_rpc::{Client, ReadEligibility};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_or_expired_advice_never_replaces_required_capture() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(60), scenario()).await?
}

struct Fixture {
    fixed: Fixed,
    gateway: ServiceProcess,
    left: Proxy,
    right: Proxy,
    nodes: [NodeProcess; 3],
    _dir: tempfile::TempDir,
}

async fn start_at_four() -> anyhow::Result<Fixture> {
    let dir = tempfile::tempdir()?;
    let (coord, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let left = Proxy::start(a.ready.control).await?;
    let right = Proxy::start(b.ready.control).await?;
    let path = dir.path().join("gateway.json");
    fs::write(
        &path,
        serde_json::to_vec(&json!({
            "binding":binding(),"coordinator":{"endpoint":coord.ready.control,"identity":identity(9)},
            "members":[{"endpoint":left.address,"identity":identity(7),"graph_endpoint":a.ready.graph},
                       {"endpoint":right.address,"identity":identity(8),"graph_endpoint":b.ready.graph}]
        }))?,
    )?;
    let gateway = ServiceProcess::start(&path, dir.path().join("gateway.stdout")).await?;
    let addr = gateway.address;
    let fixed = Fixed::new(grpc_channel(gateway.grpc).await?);
    for (id, partition) in [(1, 7), (2, 7), (3, 8)] {
        write(addr, id.into(), vertex(id, partition, &id.to_string())).await?;
    }
    write(addr, 4, reachable::edge(4, 10, 7, 2)).await?;
    Ok(Fixture {
        fixed,
        gateway,
        left,
        right,
        nodes: [coord, a, b],
        _dir: dir,
    })
}

async fn close_query(addr: SocketAddr, body: &Value) -> anyhow::Result<()> {
    let (code, closed) = post(
        addr,
        "/preview1/queries:close",
        json!({"session":body["result"]["session"]}),
    )
    .await?;
    assert_eq!(code, 200, "{closed}");
    Ok(())
}

async fn scenario() -> anyhow::Result<()> {
    use ReadEligibility::{Candidate, Ineligible, Unknown};
    let Fixture {
        mut fixed,
        mut gateway,
        left,
        right,
        nodes: _nodes,
        _dir,
    } = start_at_four().await?;
    let addr = gateway.address;
    write(addr, 5, reachable::edge(5, 11, 8, 3)).await?;
    // Shard 7 alone has a tempting nonempty path. Pin the complete pair first.
    let held = read_complete(addr, &mut fixed, 2).await?;
    let observer = Client::new_grpc(right.address, identity(8), BUDGET)?;
    let old = observer.observe_participant().await?;
    let generation = old.quorum_generation().context("initial barrier")?;
    assert_eq!(old.applied_prefix(), Some(VERSION));
    let classify = |sample| observer.participant_eligibility(sample, VERSION, Some(generation));
    assert_eq!(classify(&old), Candidate);
    assert_eq!(
        observer.participant_eligibility(&old, VERSION + 1, Some(generation)),
        Ineligible
    );
    // The gateway is idle. Hold the next real Visibility response beyond
    // the client's one-second poll deadline. The older sample must expire
    // too, even though this participant never lost its leadership.
    let (arrived, release) = right.hold_reply(Some((generation, VERSION)));
    let (poll, entered) = tokio::join!(observer.observe_read_visibility(), arrived);
    entered?;
    let _ = release.send(());
    assert!(matches!(
        poll,
        Err(d2_raft::managed_rpc::Error::Unavailable)
    ));
    assert_eq!(
        observer.read_eligibility(poll.as_ref().ok(), VERSION, Some(generation)),
        Unknown
    );
    assert!(!old.is_fresh());
    assert_eq!(old.quorum_generation(), Some(generation));
    assert_eq!(classify(&old), Unknown);

    // HTTP query sessions use data-local graph routes. Withhold their
    // mandatory admission RPC, not the materialized session's Read RPC.
    let (arrived, release) = right.hold_reply(Some((generation, VERSION)));
    let (response, entered) =
        tokio::join!(post(addr, "/preview1/queries:open", http_query()), async {
            let result = arrived.await;
            drop(release);
            result
        });
    entered?;
    let response = response?;
    assert_eq!(
        response,
        (
            503,
            json!({"api":"velagraph.http.preview1","error":{"code":"outcome_unknown"}})
        )
    );
    eprintln!("V5 poll=Unavailable missing=Unknown expired=Unknown withheld=Visibility(8) HTTP=503 no rows");

    let mut first = left.next_snapshot(false);
    let mut second = right.next_snapshot(true);
    // A data-local HTTP query still succeeds. Neither managed Read
    // gate has fired. Only the gRPC fixed open uses these two captures.
    let (code, body) = post(addr, "/preview1/queries:open", http_query()).await?;
    assert_eq!(code, 200);
    assert_http_paths(&body, 2);
    for gate in [&mut first, &mut second] {
        assert_eq!(
            gate.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        );
    }
    // Release this control session before the final pair of opens.
    close_query(addr, &body).await?;

    let fresh = observer.observe_participant().await?;
    assert_eq!(fresh.quorum_generation(), Some(generation));
    assert_eq!(fresh.applied_prefix(), Some(VERSION));
    assert_eq!(classify(&fresh), Candidate);
    let failure = fixed.open(grpc_open()).await.unwrap_err();
    assert_eq!(failure.code(), tonic::Code::Unavailable);
    assert_reason(&failure, pb::error_detail::Reason::OutcomeUnknown);
    assert_eq!(first.try_recv()?, (7, VERSION));
    assert_eq!(second.try_recv()?, (8, VERSION));
    eprintln!("V5 data-local HTTP=200 paths=[10,11] managed captures=0");
    eprintln!("V5 refreshed=Candidate captures=[7,8] withheld=8 gRPC=Unavailable/OutcomeUnknown");

    // No changes to data, routing, processes or the existing client channel.
    let mut first = left.next_snapshot(false);
    let mut second = right.next_snapshot(false);
    let recovered = read_complete(addr, &mut fixed, 2)
        .await
        .context("fresh V5 after release")?;
    assert_ne!(recovered.token, held.token);
    assert_eq!(recovered.incarnation, held.incarnation);
    assert_eq!(first.try_recv()?, (7, VERSION));
    assert_eq!(second.try_recv()?, (8, VERSION));
    assert_eq!(classify(&old), Unknown);
    let reply = fixed
        .traverse(fixed_request(&held, QUERY))
        .await?
        .into_inner();
    assert_eq!(reply.session.as_ref(), Some(&held));
    assert_eq!(
        reply.data.context("held rows")?.rows,
        [path_row(10, 7, 2), path_row(11, 8, 3)]
    );
    eprintln!("V5 HTTP/gRPC and held session exact paths=[7:1/7:10/7:2,7:1/7:11/8:3] term={} same incarnation", generation.term);
    gateway.graceful_stop().await?;
    Ok(())
}

// Keep the real one-second poll budget. A slow machine must not turn a
// timed-out poll into evidence about the two different applied prefixes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a live cross-shard commit within one participant poll"]
async fn a_later_barrier_cannot_upgrade_the_local_sample() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(60), split_poll()).await?
}

async fn split_poll() -> anyhow::Result<()> {
    use ReadEligibility::{Candidate, Ineligible};
    let mut fixture = start_at_four().await?;
    let addr = fixture.gateway.address;
    let fixed = &mut fixture.fixed;
    let held = fixed
        .open(pb::FixedOpenRequest {
            version: Some(4),
            ..grpc_open()
        })
        .await?
        .into_inner()
        .session
        .context("pinned V4")?;
    assert_eq!(held.version, 4);

    // Only this observer uses this proxy. Gateway writes and reads cannot
    // consume either gate. Neither RPC response is synthesized or edited.
    let gate = Proxy::start(fixture.nodes[2].ready.control).await?;
    let observer = Client::new_grpc(gate.address, identity(8), BUDGET)?;
    let before = observer.observe_participant().await?;
    let generation = before.quorum_generation().context("V4 quorum")?;
    assert_eq!(before.applied_prefix(), Some(4));
    let (local, release_local) = gate.hold_reply(None);
    let advance = async {
        local.await.context("held local sample")?;
        write(addr, 5, reachable::edge(5, 11, 8, 3)).await?;
        let (barrier, release_barrier) = gate.hold_reply(Some((generation, VERSION)));
        release_local
            .send(())
            .map_err(|_| anyhow!("local reply cancelled"))?;
        barrier.await.context("verified V5 Visibility reply")?;
        release_barrier
            .send(())
            .map_err(|_| anyhow!("barrier reply cancelled"))
    };
    let poll = async { observer.observe_participant().await.context("split poll") };
    let (mixed, ()) = tokio::try_join!(poll, advance)?;
    assert_eq!(mixed.applied_prefix(), Some(4));
    assert_eq!(mixed.quorum_generation(), Some(generation));
    let classify = |sample, v| observer.participant_eligibility(sample, v, Some(generation));
    assert_eq!(classify(&mixed, 4), Candidate);
    assert_eq!(classify(&mixed, VERSION), Ineligible);
    eprintln!(
        "shard 8 term={} local=4 barrier=5 V4=Candidate V5=Ineligible",
        generation.term
    );

    // The observer does not gate the gateway's independent V5 admission.
    let (code, body) = post(addr, "/preview1/queries:open", http_query()).await?;
    assert_eq!(code, 200, "{body}");
    assert_http_paths(&body, 2);
    eprintln!("before refresh HTTP V5 paths=[10,11]");
    close_query(addr, &body).await?;

    let fresh = observer.observe_participant().await?;
    assert_eq!(fresh.applied_prefix(), Some(VERSION));
    assert_eq!(fresh.quorum_generation(), Some(generation));
    assert_eq!(classify(&fresh, VERSION), Candidate);

    // Advice never supplies a missing capture, even after a full refresh.
    let captured = fixture.right.next_snapshot(true);
    let unavailable = fixed.open(grpc_open()).await.unwrap_err();
    assert_eq!(unavailable.code(), tonic::Code::Unavailable);
    assert_reason(&unavailable, pb::error_detail::Reason::OutcomeUnknown);
    assert_eq!(captured.await?, (8, VERSION));
    let current = read_complete(addr, fixed, 2).await?;
    assert_eq!(current.incarnation, held.incarnation);
    assert_ne!(current.token, held.token);
    let prior = fixed
        .traverse(fixed_request(&held, QUERY))
        .await?
        .into_inner();
    assert_eq!(prior.session.as_ref(), Some(&held));
    assert_eq!(
        prior.data.context("pinned V4 rows")?.rows,
        [path_row(10, 7, 2)]
    );
    eprintln!("refresh=5 Candidate withheld=8 gRPC=Unavailable/OutcomeUnknown restored HTTP+gRPC V5=[10,11] held V4=[10]");
    fixture.gateway.graceful_stop().await?;
    Ok(())
}
