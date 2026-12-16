//! A lost admission reply affects new captures, independently of cursor ownership.
use super::*;
use crate::fixed_membership::Proxy;
use d2_raft::managed_rpc::{Client, LeaderGeneration};

// The proxy validates the real shard-8 Visibility before signalling. Return a
// transport error to A only after the caller has reached that boundary.
async fn lose_reply<T>(
    gate: &Proxy,
    leader: LeaderGeneration,
    call: impl std::future::Future<Output = T>,
) -> anyhow::Result<T> {
    let (seen, resume) = gate.hold_reply(Some((leader, 5)));
    let (reply, entered) = tokio::join!(call, async {
        seen.await?;
        assert!(!resume.is_closed());
        drop(resume);
        Ok::<_, anyhow::Error>(())
    });
    entered?;
    Ok(reply)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_loss_is_local_to_new_captures() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(60), scenario()).await?
}

async fn scenario() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (config, nodes) = configured_nodes(dir.path()).await?;
    let mut b = ServiceProcess::start(&config, dir.path().join("b.stdout")).await?;
    let gate = Proxy::start(nodes[2].ready.control).await?;
    let mut routes: Value = serde_json::from_slice(&fs::read(config)?)?;
    routes["members"][1]["endpoint"] = json!(gate.address);
    let route_a = dir.path().join("a.json");
    fs::write(&route_a, serde_json::to_vec(&routes)?)?;
    let mut a = ServiceProcess::start(&route_a, dir.path().join("a.stdout")).await?;
    assert_ne!(a.child.id(), b.child.id());
    seed(a.address).await?;

    let channel = grpc_channel(a.grpc).await?;
    let mut ready = ReadinessServiceClient::new(channel.clone());
    let mut owner = QueryServiceClient::new(channel);
    let mut peer = QueryServiceClient::new(grpc_channel(b.grpc).await?);
    let check = || pb::ReadinessRequest { context: context() };
    assert_eq!(ready.check(check()).await?.into_inner().version, 4);
    let old = grpc_lease(&mut owner).await?;
    let (code, body) = post(b.address, "/preview1/writes:submit", edge(5, 9)).await?;
    assert_eq!(code, 200, "{body}");
    assert_eq!(
        body["result"]["status"],
        json!({"type":"committed","ordinal":"5","visible":true})
    );
    let right = Client::new_grpc(nodes[2].ready.control, identity(8), BUDGET)?;
    let sample = right.observe_read_visibility().await?;
    assert_eq!(sample.applied_prefix(), Some(5));
    let leader = sample.generation().context("shard 8 leader")?;

    // A's one probe slot is occupied by the gRPC call. The HTTP probe
    // must fail fast and the cheap liveness endpoint must still respond.
    let (seen, resume) = gate.hold_reply(Some((leader, 5)));
    let (first, during) = tokio::join!(ready.check(check()), async {
        seen.await?;
        let (second, (status, live), (code, other), ()) = tokio::try_join!(
            post(a.address, READY, json!({})),
            http_request(a.address, "GET", "/preview1/service", Body::empty()),
            post(b.address, READY, json!({})),
            retained(a.address, &old),
        )?;
        bad(second, 429, "resource_exhausted");
        assert_eq!(code, 200, "{other}");
        assert_eq!(other["state"], "fixed_session_read_captured");
        assert_eq!(other["version"], 5);
        assert_eq!(status, 200);
        assert_eq!(live["state"], "live_managed_gateway");
        assert!(!resume.is_closed());
        drop(resume);
        Ok::<_, anyhow::Error>(())
    });
    during?;
    rpc_error(
        &first.unwrap_err(),
        Code::Unavailable,
        Reason::OutcomeUnknown,
    );
    bad(
        lose_reply(&gate, leader, post(a.address, READY, json!({}))).await??,
        503,
        "outcome_unknown",
    );
    eprintln!("shard 8 V5: A held Check, HTTP readiness=429 live=200 retained V4=[11] B readiness=5; lost replies Check=Unavailable/OutcomeUnknown HTTP readiness=503/outcome_unknown");

    // Arm the next lost reply before the existing page and B's fresh
    // query. Neither operation may consume A's next admission proof.
    let (mut seen, resume) = gate.hold_reply(Some((leader, 5)));
    retained(a.address, &old).await?;
    let b5 = current(&mut peer).await?;
    reject_foreign(&b, &mut peer, &old).await?;
    assert_eq!(
        seen.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    );
    let (response, entered) = tokio::join!(post(a.address, OPEN, http_open(5, 3)), async {
        seen.await?;
        assert!(!resume.is_closed());
        drop(resume);
        Ok::<_, anyhow::Error>(())
    });
    entered?;
    bad(response?, 503, "outcome_unknown");
    let failure = lose_reply(&gate, leader, owner.open(grpc_open(5, 3))).await?;
    rpc_error(
        &failure.unwrap_err(),
        Code::Unavailable,
        Reason::OutcomeUnknown,
    );
    eprintln!("A V4 retained=[11] B V5=[9,10,11] foreign=410/SessionUnavailable A fresh V5=503/Unavailable no page");

    // Release an actual reply from the same leadership and prefix. No
    // restart, write, owner transfer or route change follows the failure.
    let (seen, resume) = gate.hold_reply(Some((leader, 5)));
    let (response, released) = tokio::join!(ready.check(check()), async {
        seen.await?;
        resume
            .send(())
            .map_err(|_| anyhow::anyhow!("lost recovery receiver"))
    });
    released?;
    assert_eq!(response?.into_inner().version, 5);
    let (code, captured) = post(a.address, READY, json!({})).await?;
    assert_eq!(code, 200, "{captured}");
    assert_eq!(captured["version"], 5);
    let a5 = current(&mut owner).await?;
    assert_eq!(a5.incarnation, old.session.incarnation);
    assert_ne!(a5.incarnation, b5.incarnation);
    retained(a.address, &old).await?;
    reject_foreign(&b, &mut peer, &old).await?;
    eprintln!("A restored readiness HTTP/gRPC=5 fresh V5=[9,10,11] original V4=[11] B foreign=410/SessionUnavailable");
    a.graceful_stop().await?;
    b.graceful_stop().await?;
    Ok(())
}
