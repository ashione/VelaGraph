//! Operator advice has a separate lifetime from request-time certified reads.
use super::*;
use crate::fixed_membership::Proxy;
use d2_raft::managed_rpc::{Client, ReadEligibility};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_or_expired_advice_never_replaces_required_capture() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(60), scenario()).await?
}

async fn scenario() -> anyhow::Result<()> {
    use ReadEligibility::{Candidate, Ineligible, Unknown};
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
    let mut gateway = ServiceProcess::start(&path, dir.path().join("gateway.stdout")).await?;
    let addr = gateway.address;
    let mut fixed = Fixed::new(grpc_channel(gateway.grpc).await?);
    for (id, partition) in [(1, 7), (2, 7), (3, 8)] {
        write(addr, id.into(), vertex(id, partition, &id.to_string())).await?;
    }
    for (ordinal, edge, partition, id) in [(4, 10, 7, 2), (5, 11, 8, 3)] {
        write(
            addr,
            ordinal,
            super::reachable::edge(ordinal.try_into()?, edge, partition, id),
        )
        .await?;
    }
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
    let (code, closed) = post(
        addr,
        "/preview1/queries:close",
        json!({"session":body["result"]["session"]}),
    )
    .await?;
    assert_eq!(code, 200, "{closed}");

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
