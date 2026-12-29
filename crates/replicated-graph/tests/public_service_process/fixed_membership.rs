//! Independent gateway, loopback managed gRPC, three actual Raft voters in the
//! driver's shard-7 group. The group's peer transport is local to this process.
use super::*;
use d2_raft::managed_rpc::grpc::wire::{
    self, managed_service_client::ManagedServiceClient, managed_service_server::ManagedService,
    managed_service_server::ManagedServiceServer,
};
use std::collections::BTreeSet;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};
use tokio::sync::oneshot;

type SnapshotGate = (oneshot::Sender<(u64, u64)>, bool);
type Gate = (
    oneshot::Sender<()>,
    oneshot::Receiver<()>,
    Option<(d2_raft::managed_rpc::LeaderGeneration, u64)>,
);
type Fixed = pb::fixed_session_service_client::FixedSessionServiceClient<tonic::transport::Channel>;

#[derive(Clone)]
struct Forward {
    upstream: ManagedServiceClient<tonic::transport::Channel>,
    calls: Arc<AtomicUsize>,
    probes: Arc<AtomicUsize>,
    visibility: Arc<AtomicUsize>,
    request_lookups: Arc<Mutex<Vec<Vec<u8>>>>,
    next_reply: Arc<Mutex<Option<Gate>>>,
    next_snapshot: Arc<Mutex<Option<SnapshotGate>>>,
    pause_advances: Arc<AtomicBool>,
    withheld: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl ManagedService for Forward {
    async fn call(
        &self,
        request: tonic::Request<wire::Request>,
    ) -> Result<tonic::Response<wire::Reply>, tonic::Status> {
        if self.pause_advances.load(Ordering::SeqCst)
            && matches!(
                request
                    .get_ref()
                    .operation
                    .as_ref()
                    .and_then(|op| op.kind.as_ref()),
                Some(wire::operation::Kind::AdvanceRetained(_))
            )
        {
            self.withheld.fetch_add(1, Ordering::SeqCst);
            return Err(tonic::Status::unavailable(
                "test fixture paused retained consumption",
            ));
        }
        match request
            .get_ref()
            .operation
            .as_ref()
            .and_then(|op| op.kind.as_ref())
        {
            Some(wire::operation::Kind::LookupRequest(lookup)) => {
                self.request_lookups.lock().unwrap().push(lookup.id.clone());
            }
            Some(wire::operation::Kind::ObserveReplica(_)) => {
                self.probes.fetch_add(1, Ordering::SeqCst);
            }
            Some(wire::operation::Kind::Visibility(_)) => {
                self.visibility.fetch_add(1, Ordering::SeqCst);
            }
            _ => {}
        }
        self.calls.fetch_add(1, Ordering::SeqCst);
        let gate = self.next_reply.lock().unwrap().take();
        // Forward the original request and retain the real upstream response.
        let reply = self.upstream.clone().call(request).await?;
        if let Some((ready, resume, expected)) = gate {
            if let Some((generation, prefix)) = expected {
                let Some(wire::reply::Result::Value(wire::Value {
                    kind: Some(wire::value::Kind::Visibility(info)),
                })) = &reply.get_ref().result
                else {
                    return Err(tonic::Status::internal("expected Visibility"));
                };
                if info.applied_prefix != prefix
                    || info.leader_term != Some(generation.term)
                    || info.leader_incarnation.as_deref() != Some(generation.incarnation.as_slice())
                {
                    return Err(tonic::Status::internal(
                        "unexpected Visibility generation or prefix",
                    ));
                }
            }
            ready
                .send(())
                .map_err(|_| tonic::Status::cancelled("observer gone"))?;
            resume
                .await
                .map_err(|_| tonic::Status::cancelled("gate closed"))?;
        }
        if let Some(wire::reply::Result::Value(wire::Value {
            kind: Some(wire::value::Kind::Snapshot(capture)),
        })) = &reply.get_ref().result
        {
            if let Some((seen, discard)) = self.next_snapshot.lock().unwrap().take() {
                let snapshot = capture.snapshot.as_ref().expect("captured rows");
                let proof = capture.proof.as_ref().expect("terminal proof");
                assert_eq!(proof.through, snapshot.version);
                assert!(!snapshot.entries.is_empty());
                seen.send((snapshot.shard, snapshot.version))
                    .expect("capture observer");
                if discard {
                    return Err(tonic::Status::unavailable("fixture withheld snapshot"));
                }
            }
        }
        Ok(reply)
    }
}

pub(super) struct Proxy {
    pub(super) address: SocketAddr,
    forward: Forward,
    server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}
impl Proxy {
    pub(super) async fn start(upstream: SocketAddr) -> anyhow::Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let forward = Forward {
            upstream: ManagedServiceClient::new(grpc_channel(upstream).await?),
            calls: Arc::default(),
            probes: Arc::default(),
            visibility: Arc::default(),
            request_lookups: Arc::default(),
            next_reply: Arc::default(),
            next_snapshot: Arc::default(),
            pause_advances: Arc::default(),
            withheld: Arc::default(),
        };
        let service = ManagedServiceServer::new(forward.clone());
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        Ok(Self {
            address,
            forward,
            server,
        })
    }
    pub(super) fn pause_advances(&self, pause: bool) {
        self.forward.pause_advances.store(pause, Ordering::SeqCst);
    }
    pub(super) fn withheld(&self) -> usize {
        self.forward.withheld.load(Ordering::SeqCst)
    }
    pub(super) fn next_snapshot(&self, discard: bool) -> oneshot::Receiver<(u64, u64)> {
        let (tx, rx) = oneshot::channel();
        let previous = self
            .forward
            .next_snapshot
            .lock()
            .unwrap()
            .replace((tx, discard));
        assert!(previous.is_none());
        rx
    }
    fn hold_next(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.hold_reply(None)
    }
    pub(super) fn hold_reply(
        &self,
        expected: Option<(d2_raft::managed_rpc::LeaderGeneration, u64)>,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (ready, entered) = oneshot::channel();
        let (resume, gate) = oneshot::channel();
        *self.forward.next_reply.lock().unwrap() = Some((ready, gate, expected));
        (entered, resume)
    }
    // Read only at a quiescent boundary on a dedicated observer channel.
    pub(super) fn observation_counts(&self) -> (usize, usize, usize) {
        (
            self.forward.probes.load(Ordering::SeqCst),
            self.forward.visibility.load(Ordering::SeqCst),
            self.count(),
        )
    }
    fn count(&self) -> usize {
        self.forward.calls.load(Ordering::SeqCst)
    }
}
impl Drop for Proxy {
    fn drop(&mut self) {
        self.server.abort()
    }
}

fn open(version: Option<u64>) -> pb::FixedOpenRequest {
    pb::FixedOpenRequest {
        context: context(),
        version,
        ttl_millis: 60_000,
    }
}
async fn exact_read(client: &mut Fixed, session: &pb::FixedSession) -> anyhow::Result<()> {
    assert_eq!(session.version, 1);
    let response = client
        .read(fixed_request(session, "g.V(11)"))
        .await?
        .into_inner();
    assert_eq!(response.session.as_ref(), Some(session));
    assert_eq!(
        response.data.context("fixed data")?.rows,
        [pb::Row {
            kind: Some(pb::row::Kind::Element(pb::QualifiedElement {
                kind: Some(pb::qualified_element::Kind::Vertex(pb::Entity {
                    partition: 7,
                    id: 11
                }))
            }))
        }]
    );
    Ok(())
}
fn unavailable(status: tonic::Status) {
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status}");
    assert_reason(&status, pb::error_detail::Reason::OutcomeUnknown);
}

#[path = "retired_restart.rs"]
mod retired_restart;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_gateway_refreshes_fixed_read_voters() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(90), scenario(false)).await?
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fallback_does_not_override_membership_or_unverifiable_responses() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(90), scenario(true)).await?
}
async fn scenario(with_fallback: bool) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (coord, b) = tokio::try_join!(NodeProcess::start(9, true), NodeProcess::start(8, true))?;
    let group = Cluster::new().in_group(7);
    let one = Arc::new(group.start(1).await?);
    one.raft
        .initialize(BTreeMap::from([(1, openraft::BasicNode::default())]))
        .await?;
    one.raft
        .wait(Some(BUDGET))
        .metrics(|m| m.current_leader == Some(1), "initial leader")
        .await?;
    activate_fixture_shard(&one, 7).await?;
    let bind: SocketAddr = "127.0.0.1:0".parse()?;
    let old = Server::bind(one.clone(), identity(7), bind, BUDGET).await?;
    let old_data = Proxy::start(old.local_addr()).await?;
    let graph = GraphService::start_managed(&one, bind, 7, 7, BUDGET).await?;
    let mut config = json!({
        "binding":binding(),
        "coordinator":{"endpoint":coord.ready.control,"identity":identity(9)},
        "members":[{"endpoint":old_data.address,"identity":identity(7),"graph_endpoint":graph.local_addr()},
                   {"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]
    });
    let path = dir.path().join("service.json");
    fs::write(&path, serde_json::to_vec(&config)?)?;
    let mut legacy = ServiceProcess::start(&path, dir.path().join("legacy.stdout")).await?;
    let (code, body) = post(
        legacy.address,
        "/preview1/writes:submit",
        vertex(1, 7, "11"),
    )
    .await?;
    assert_eq!(code, 200, "{body}");
    let mut reader = Fixed::new(grpc_channel(legacy.grpc).await?);
    let before = reader
        .open(open(Some(1)))
        .await?
        .into_inner()
        .session
        .context("legacy V1")?;
    exact_read(&mut reader, &before).await?;
    drop(reader);
    legacy.graceful_stop().await?;
    let limit = d2_raft::versioned_reads::ReadLimit {
        rows: 1000,
        bytes: 1_000_000,
        operations: 10_000,
    };
    let old_rows = one
        .state_machine
        .participant_read_at(7, 1, target(7).mode, 1, limit.clone())
        .await
        .map_err(|e| anyhow!("{e:?}"))?
        .entries;
    assert!(!old_rows.is_empty());

    let two = Arc::new(group.start(2).await?);
    let three = group.start(3).await?;
    three.raft.runtime_config().elect(false);
    for id in [2, 3] {
        one.raft
            .add_learner(id, openraft::BasicNode::default(), true)
            .await?;
    }
    one.raft
        .change_membership(BTreeSet::from([1, 2, 3]), false)
        .await?;
    for peer in [2, 3] {
        group.policy.deny(1, peer).await;
        group.policy.deny(peer, 1).await;
    }
    two.raft
        .wait(Some(BUDGET))
        .metrics(|m| m.current_leader == Some(2), "elect node 2")
        .await?;
    group.policy.clear().await;
    let id2 = Identity {
        node: 2,
        ..identity(7)
    };
    let alt = Server::bind(two.clone(), id2.clone(), bind, BUDGET).await?;
    let authority = Server::bind(two.clone(), id2.clone(), bind, BUDGET).await?;
    let source = Proxy::start(authority.local_addr()).await?;
    config["fixed_read_membership"] = json!({
        "source":{"endpoint":source.address,"identity":id2},
        "alternate":{"endpoint":alt.local_addr(),"identity":id2}
    });
    let fallback = Proxy::start(old.local_addr()).await?;
    if with_fallback {
        config["fixed_read_membership"]["fallback_source"] =
            json!({"endpoint":fallback.address,"identity":identity(7)});
    }
    fs::write(&path, serde_json::to_vec(&config)?)?;
    let gateway = ServiceProcess::start(&path, dir.path().join("guarded.stdout")).await?;
    let mut reader = Fixed::new(grpc_channel(gateway.grpc).await?);
    let before_open = old_data.count();
    let kept = reader
        .open(open(Some(1)))
        .await?
        .into_inner()
        .session
        .context("before removal")?;
    exact_read(&mut reader, &kept).await?;
    assert!(
        old_data.count() > before_open,
        "the original voter was actually tried"
    );

    // The caller still has 15 seconds, but the fixed session expires while
    // its genuine quorum response is withheld. No timing sleeps are needed.
    let (entered, resume) = source.hold_next();
    let mut expiring = reader.clone();
    let mut short = open(Some(1));
    short.ttl_millis = 1_500;
    let expires = tokio::spawn(async move { expiring.open(short).await });
    tokio::time::timeout(BUDGET, entered).await??;
    let failure = tokio::time::timeout(Duration::from_secs(8), expires)
        .await??
        .unwrap_err();
    assert_eq!(failure.code(), tonic::Code::FailedPrecondition);
    assert_reason(&failure, pb::error_detail::Reason::SessionUnavailable);
    let _ = resume.send(());

    let (held, release) = source.hold_next();
    let mut delayed_client = reader.clone();
    let delayed = tokio::spawn(async move { delayed_client.open(open(Some(1))).await });
    tokio::time::timeout(BUDGET, held).await??;
    let removal = two
        .raft
        .change_membership(BTreeSet::from([2, 3]), false)
        .await?;
    let attempts = old_data.count();
    let fresh = reader
        .open(open(Some(1)))
        .await?
        .into_inner()
        .session
        .context("after removal")?;
    exact_read(&mut reader, &fresh).await?;
    release
        .send(())
        .map_err(|_| anyhow!("lost held control response"))?;
    unavailable(delayed.await?.unwrap_err());
    let latest = reader
        .open(open(None))
        .await?
        .into_inner()
        .session
        .context("latest after removal")?;
    exact_read(&mut reader, &latest).await?;
    assert_eq!(
        old_data.count(),
        attempts,
        "removed data endpoint received a managed RPC"
    );
    // The removed replica remains reachable and still owns the same local V1
    // bytes. A linearizable managed read on a non-leader is a separate contract.
    let _connected = grpc_channel(old.local_addr()).await?;
    assert_eq!(
        one.state_machine
            .participant_read_at(7, 1, target(7).mode, 1, limit)
            .await
            .map_err(|e| anyhow!("{e:?}"))?
            .entries,
        old_rows
    );

    // Keep a separately configured writer on the current leader. The same
    // read-membership outage must not affect ordinary write admission.
    let graph2 = GraphService::start_managed(&two, bind, 7, 7, BUDGET).await?;
    let writer_data = Proxy::start(alt.local_addr()).await?;
    let mut write_config = config.clone();
    write_config["members"][0] = json!({
        "endpoint":writer_data.address,"identity":id2,"graph_endpoint":graph2.local_addr()
    });
    write_config["fixed_read_membership"]["alternate"] =
        json!({"endpoint":old_data.address,"identity":identity(7)});
    let write_path = dir.path().join("writer.json");
    fs::write(&write_path, serde_json::to_vec(&write_config)?)?;
    let writer = ServiceProcess::start(&write_path, dir.path().join("writer.stdout")).await?;
    // The original config must also start after removal with a fresh authority
    // reply, even though its first configured managed endpoint was revoked.
    let restarted = ServiceProcess::start(&path, dir.path().join("restart.stdout")).await?;
    let mut restarted_reader = Fixed::new(grpc_channel(restarted.grpc).await?);
    let session = restarted_reader
        .open(open(Some(1)))
        .await?
        .into_inner()
        .session
        .context("fresh gateway V1")?;
    exact_read(&mut restarted_reader, &session).await?;
    assert_eq!(old_data.count(), attempts);
    drop(restarted);
    if with_fallback {
        // A healthy fallback could certify the current roster. Neither a live,
        // removed former leader nor a mismatched primary identity authorizes it.
        let good_backup = Proxy::start(authority.local_addr()).await?;
        for (label, upstream) in [
            ("former-leader", old.local_addr()),
            ("wrong-identity", authority.local_addr()),
        ] {
            let first = Proxy::start(upstream).await?;
            let mut rejected = config.clone();
            rejected["fixed_read_membership"]["source"] =
                json!({"endpoint":first.address,"identity":identity(7)});
            rejected["fixed_read_membership"]["fallback_source"] =
                json!({"endpoint":good_backup.address,"identity":id2});
            let file = dir.path().join(format!("{label}.json"));
            fs::write(&file, serde_json::to_vec(&rejected)?)?;
            let output = dir.path().join(format!("{label}.out"));
            assert!(ServiceProcess::start(&file, output.clone()).await.is_err());
            assert!(fs::read(output)?.is_empty());
            assert!(
                first.count() > 0,
                "{label} must reach the actual pinned primary"
            );
            assert_eq!(
                good_backup.count(),
                0,
                "{label} must not route around a rejection"
            );
            eprintln!(
                "case={label} primary_calls={} fallback_calls=0",
                first.count()
            );
        }
    }
    if with_fallback {
        // Open A has already proved {2,3} when it reaches voter 2 for data.
        // Hold that response while open B observes the promotion of voter 1.
        let mut second = Fixed::new(grpc_channel(writer.grpc).await?);
        let mut first = second.clone();
        let (entered, reply) = writer_data.hold_next();
        let pending = tokio::spawn(async move { first.open(open(Some(1))).await });
        tokio::time::timeout(BUDGET, entered).await??;
        two.raft
            .add_learner(1, openraft::BasicNode::default(), true)
            .await?;
        let promoted = two
            .raft
            .change_membership(BTreeSet::from([1, 2, 3]), false)
            .await?;
        let proofs = source.count();
        let current = second
            .open(open(Some(1)))
            .await?
            .into_inner()
            .session
            .context("open after promotion")?;
        assert!(source.count() > proofs);
        exact_read(&mut second, &current).await?;
        assert_eq!(old_data.count(), attempts);
        // Cancel only A's held data RPC. B's proof cannot expand A's choices.
        drop(reply);
        unavailable(tokio::time::timeout(BUDGET, pending).await??.unwrap_err());
        eprintln!(
            "promotion_index={} voter1_calls_before={} voter1_calls_after={}",
            promoted.log_id.index,
            attempts,
            old_data.count()
        );
        assert_eq!(old_data.count(), attempts, "open used another open's proof");
        exact_read(&mut second, &current).await?;
        two.raft
            .change_membership(BTreeSet::from([2, 3]), false)
            .await?;
    }
    authority.shutdown().await;
    for version in [Some(1), None] {
        unavailable(reader.open(open(version)).await.unwrap_err());
    }
    exact_read(&mut reader, &kept).await?;
    assert_eq!(old_data.count(), attempts);
    let (code, receipt) = post(
        writer.address,
        "/preview1/writes:submit",
        vertex(2, 7, "12"),
    )
    .await?;
    assert_eq!(code, 200, "{receipt}");
    assert_eq!(
        receipt["result"]["status"],
        json!({"type":"committed","ordinal":"2","visible":true})
    );
    let output = dir.path().join("no-source.stdout");
    let failed = ServiceProcess::start(&path, output.clone())
        .await
        .err()
        .context("unexpected ready gateway")?;
    assert!(
        format!("{failed:#}").contains("service exited before announce"),
        "{failed:#}"
    );
    assert!(
        fs::read(output)?.is_empty(),
        "gateway announced readiness without a trusted source"
    );
    eprintln!(
        "gateway_pid={} removed_voter=1 membership_index={} old_endpoint_calls={before_open}/{attempts}/{} local_v1_entries={} fixed_version={} latest_version={} write_receipt={}",
        gateway.child.id(), removal.log_id.index, old_data.count(), old_rows.len(),
        fresh.version, latest.version, receipt["result"]["status"]
    );
    assert_eq!(
        fallback.count(),
        0,
        "fallback used after admission, stale proof or RPC failure"
    );
    drop(writer);
    drop(gateway);
    drop(source);
    drop(old_data);
    alt.shutdown().await;
    old.shutdown().await;
    graph2.shutdown().await;
    graph.shutdown().await;
    for node in [&*one, &*two, &three] {
        group.shutdown(node).await;
    }
    Ok(())
}

#[cfg(unix)]
#[path = "peer_admission.rs"]
mod peer_admission;
