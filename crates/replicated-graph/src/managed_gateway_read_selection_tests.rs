//! Two gateways share the same fixed V, approved endpoints and actual leader loss.
use super::*;
use d2_raft::managed_rpc::{grpc::Server, Identity, Role};
use std::sync::atomic::Ordering;

async fn listener(node: &Arc<NodeHandle>, shard: u64) -> (Server, Identity) {
    let identity = Identity {
        group: node.group_id(),
        node: node.id,
        target: target(shard),
        role: if shard == 9 {
            Role::Coordinator
        } else {
            Role::Participant
        },
        authority: authority(),
        cohort: binding(),
    };
    let server = Server::bind(
        node.clone(),
        identity.clone(),
        "127.0.0.1:0".parse().unwrap(),
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    (server, identity)
}

fn client(endpoint: &(Server, Identity)) -> Client {
    Client::new_grpc(
        endpoint.0.local_addr(),
        endpoint.1.clone(),
        Duration::from_secs(2),
    )
    .unwrap()
}

async fn first_complete(g: &Gateway, start: Instant) -> (u64, u64, u64, u64) {
    let counts = &g.state.config.alternate_read.as_ref().unwrap().counts;
    let before_probes = counts.probes.load(Ordering::Relaxed);
    let before_failures = counts.failed_attempts.load(Ordering::Relaxed);
    let mut failed_opens = 0;
    let (elapsed, session) = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match call(
                g,
                Operation::OpenSession {
                    version: Some(2),
                    ttl_millis: 5000,
                },
            )
            .await
            {
                Ok(Reply::OpenSession(s)) => break (start.elapsed(), s),
                Err(Error::Unknown) => failed_opens += 1,
                other => panic!("unexpected open result {other:?}"),
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("no complete V2 read within ten seconds");
    assert_eq!(session.version, 2);
    assert_eq!(read(g, &session, query(7, "g.V(11)")).await, vec![v(7, 11)]);
    assert_eq!(read(g, &session, query(8, "g.V(22)")).await, vec![v(8, 22)]);
    close(g, session).await;
    (
        elapsed.as_micros() as u64,
        failed_opens,
        counts.failed_attempts.load(Ordering::Relaxed) - before_failures,
        counts.probes.load(Ordering::Relaxed) - before_probes,
    )
}

// Hold the other required shard past the old half-deadline with a healthy primary.
async fn slow_required_shard(g: &Gateway, other: &NodeHandle, alternate: &Client) {
    let paused = other.state_machine.pause_state().await;
    let before = alternate.dispatched_calls();
    let open = request(
        g.local_addr(),
        bound(),
        Operation::OpenSession {
            version: Some(2),
            ttl_millis: 5000,
        },
        Duration::from_millis(1500),
    );
    let release = async {
        tokio::time::sleep(Duration::from_millis(1000)).await;
        drop(paused);
    };
    let (reply, ()) = tokio::join!(open, release);
    let Reply::OpenSession(session) = reply.unwrap() else {
        panic!("expected a complete session");
    };
    assert_eq!(alternate.dispatched_calls(), before);
    assert_eq!(session.version, 2);
    assert_eq!(read(g, &session, query(7, "g.V(11)")).await, vec![v(7, 11)]);
    assert_eq!(read(g, &session, query(8, "g.V(22)")).await, vec![v(8, 22)]);
    close(g, session).await;
}

// After failover only the alternate can pass visibility on shard 7. Shard 8
// stays paused until the shorter session TTL expires during that second capture.
async fn ttl_during_retry(g: &Gateway, other: &NodeHandle, alternate: &Client) {
    let paused = other.state_machine.pause_state().await;
    let before = alternate.dispatched_calls();
    let retained = g.retained_payload_charge();
    let result = call(
        g,
        Operation::OpenSession {
            version: Some(2),
            ttl_millis: 500,
        },
    )
    .await;
    drop(paused);
    assert!(alternate.dispatched_calls() > before);
    assert_eq!(result, Err(Error::SessionUnavailable));
    assert_eq!(g.retained_payload_charge(), retained);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_version_read_selection_after_leader_loss() {
    let _gate = TEST_GATE.lock().await;
    let f = Fixture::new().await;
    let setup = f.gateway().await;
    committed(
        &call(&setup, Operation::Submit(create(1, 7, 11)))
            .await
            .unwrap(),
    );
    committed(
        &call(&setup, Operation::Submit(create(2, 8, 22)))
            .await
            .unwrap(),
    );
    setup.shutdown().await;

    let group = f.cluster.in_group(7);
    let one = &f.nodes[1];
    let two = Arc::new(group.start(2).await.unwrap());
    let three = Arc::new(group.start(3).await.unwrap());
    // Node 3 votes and replicates throughout, but never campaigns. Both managed
    // listeners bind while their respective node leads (normal startup contract).
    three.raft.runtime_config().elect(false);
    for id in [2, 3] {
        one.raft
            .add_learner(id, openraft::BasicNode::default(), true)
            .await
            .unwrap();
    }
    one.raft
        .change_membership(BTreeSet::from([1, 2, 3]), false)
        .await
        .unwrap();
    let alt = listener(one, 7).await;
    let coord = listener(&f.nodes[0], 9).await;
    let other = listener(&f.nodes[2], 8).await;
    for peer in [2, 3] {
        group.policy.deny(1, peer).await;
        group.policy.deny(peer, 1).await;
    }
    two.raft
        .wait(Some(Duration::from_secs(10)))
        .metrics(|m| m.current_leader == Some(2), "elect primary")
        .await
        .unwrap();
    let primary = listener(&two, 7).await;
    let elected_log = two.raft.metrics().borrow().last_applied.unwrap();
    group.policy.clear().await;
    one.raft
        .wait(Some(Duration::from_secs(10)))
        .metrics(
            |m| m.current_leader == Some(2) && m.last_applied >= Some(elected_log),
            "alternate caught up in elected term",
        )
        .await
        .unwrap();
    let config = || RemoteConfig {
        coordinator: client(&coord),
        binding: bound(),
        members: vec![client(&primary), client(&other)],
    };
    let bind = "127.0.0.1:0".parse().unwrap();
    let deadline = Duration::from_secs(5);
    assert!(matches!(
        Gateway::bind_remote_with_read_alternate(config(), client(&primary), bind, deadline).await,
        Err(Error::Identity)
    ));
    let alternate = client(&alt);
    let plain =
        Gateway::bind_remote_with_read_alternate(config(), alternate.clone(), bind, deadline)
            .await
            .unwrap();
    let hinted = Gateway::bind_remote_with_read_alternate(config(), client(&alt), bind, deadline)
        .await
        .unwrap();
    hinted
        .state
        .config
        .alternate_read
        .as_ref()
        .unwrap()
        .counts
        .probe_before_open
        .store(true, Ordering::Relaxed);
    let steady = Instant::now();
    let (a, b) = tokio::join!(
        first_complete(&plain, steady),
        first_complete(&hinted, steady)
    );
    eprintln!("read_selection phase=steady fields=us,failed_opens,failed_captures,extra_probe_rpcs ordered={a:?} hinted={b:?}");
    assert_eq!(a.3, 0);
    assert_eq!(b.3, 1);
    for g in [&plain, &hinted] {
        assert!(matches!(
            call(
                g,
                Operation::OpenSession {
                    version: Some(3),
                    ttl_millis: 5000
                }
            )
            .await,
            Err(Error::Rejected)
        ));
    }
    slow_required_shard(&plain, &f.nodes[2], &alternate).await;
    let pinned = open(&hinted, Some(2)).await;
    let loss = Instant::now();
    group.shutdown(&two).await;
    let diagnostic = one.raft.metrics();
    let diagnostic = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(4)).await;
        eprintln!("slow leader election: {:?}", *diagnostic.borrow());
    });
    let (a, b) = tokio::join!(first_complete(&plain, loss), first_complete(&hinted, loss));
    eprintln!("read_selection phase=leader_loss fields=us,failed_opens,failed_captures,extra_probe_rpcs ordered={a:?} hinted={b:?}");
    diagnostic.abort();
    assert!(a.2 >= 1);
    assert_eq!(a.3, 0);
    assert!(b.3 >= 1);
    ttl_during_retry(&plain, &f.nodes[2], &alternate).await;
    group.shutdown(&three).await;
    for g in [&plain, &hinted] {
        assert!(matches!(
            call(
                g,
                Operation::OpenSession {
                    version: Some(2),
                    ttl_millis: 3000
                }
            )
            .await,
            Err(Error::Unknown)
        ));
    }
    assert_eq!(
        read(&hinted, &pinned, query(7, "g.V(11)")).await,
        vec![v(7, 11)]
    );
    close(&hinted, pinned).await;
    plain.shutdown().await;
    hinted.shutdown().await;
    for (server, _) in [primary, alt, other, coord] {
        server.shutdown().await;
    }
    f.stop().await;
}
