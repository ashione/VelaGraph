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

#[path = "managed_gateway_read_selection_process_tests.rs"]
mod process;

async fn first_complete(
    g: &Gateway,
    rpc: &GatewayClient,
    alternate_client: &Client,
    phase: &str,
    start: Instant,
) -> (u64, u64) {
    measure(g, rpc, alternate_client, phase, start)
        .await
        .expect("no complete V2 read within ten seconds")
}

async fn measure(
    g: &Gateway,
    rpc: &GatewayClient,
    alternate_client: &Client,
    phase: &str,
    start: Instant,
) -> Option<(u64, u64)> {
    let config = &g.state.config;
    let alt = config.alternate_read.as_ref().unwrap();
    let counts = &alt.counts;
    let probes = || counts.probes.load(Ordering::Relaxed);
    let failures = || counts.failed_attempts.load(Ordering::Relaxed);
    let before_probes = probes();
    let before_failures = failures();
    // Each gateway owns its transports. Only this arm uses them in this interval.
    let dispatches = || {
        let calls = |node: &OwnedNode| match node {
            OwnedNode::Remote(client) => client.dispatched_calls(),
            OwnedNode::Local(_) => panic!("expected remote member"),
        };
        [
            calls(&config.coordinator),
            calls(&config.members[0]),
            alternate_client.dispatched_calls(),
            calls(&config.members[1]),
        ]
    };
    let before = dispatches();
    // If the outer deadline interrupts an open, report it separately. Only
    // attribute transport counts through the last completed request.
    let counters = || (probes(), failures(), dispatches());
    let mut pending = None;
    let mut opens = 0;
    let mut failed_opens = 0;
    let mut reads = 0;
    let deadline = Duration::from_secs(15);
    let outcome = tokio::time::timeout_at((start + Duration::from_secs(10)).into(), async {
        let session = loop {
            opens += 1;
            pending = Some(counters());
            let reply = rpc
                .request(
                    Operation::OpenSession {
                        version: Some(2),
                        ttl_millis: 5000,
                    },
                    deadline,
                )
                .await;
            pending = None;
            match reply {
                Ok(Reply::OpenSession(s)) => break s,
                Err(Error::Unknown) => failed_opens += 1,
                other => panic!("unexpected open result {other:?}"),
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let opened = start.elapsed();
        assert_eq!(session.version, 2);
        for (partition, id, text) in [(7, 11, "g.V(11)"), (8, 22, "g.V(22)")] {
            let operation = Operation::Read {
                session: session.clone(),
                query: query(partition, text),
            };
            let Reply::Read { data, .. } = rpc.request(operation, deadline).await.unwrap() else {
                panic!("missing V2 read reply");
            };
            reads += 1;
            assert_eq!(data.completeness, QueryCompleteness::Unverified);
            assert_eq!(data.rows, vec![v(partition, id)]);
        }
        (opened, start.elapsed(), session)
    })
    .await;
    let in_flight = usize::from(pending.is_some());
    let (probe_count, failure_count, after) = pending.unwrap_or_else(counters);
    let extra = probe_count - before_probes;
    let failed = failure_count - before_failures;
    let [coord, primary, alternate, other] = std::array::from_fn(|i| after[i] - before[i]);
    let alternate = alternate.checked_sub(extra).unwrap();
    let hint = counts.probe_before_open.load(Ordering::Relaxed);
    let node = alternate_client.identity().node;
    assert_eq!(extra > 0, hint, "check the actual probe dispatches");
    let Ok((opened, complete, session)) = outcome else {
        eprintln!(
            "read_selection phase={phase} hint={hint} node={node} unrecovered=true in_flight={in_flight} \
            opens={opens} failed_opens={failed_opens} reads={reads} failed_captures={failed} \
            probes={extra} coord={coord} primary={primary} alternate={alternate} other={other}"
        );
        assert_eq!(
            opens,
            failed_opens + in_flight,
            "unexpected successful open"
        );
        assert_eq!(reads, 0, "a partial read cannot count as a refused open");
        assert!(failed_opens > 0);
        return None;
    };
    assert!(complete < Duration::from_secs(10));
    assert_eq!(opens, failed_opens + 1);
    assert!(coord > 0 && other > 0 && primary + alternate > 0);
    eprintln!(
        "read_selection phase={phase} hint={hint} open_us={} complete_us={} \
         opens={} failed_opens={failed_opens} reads={reads} failed_captures={failed} \
         probes={extra} coord={coord} primary={primary} alternate={alternate} other={other} V2=[7:11,8:22] node={node}",
        opened.as_micros(), complete.as_micros(), failed_opens + 1
    );
    rpc.request(Operation::Close { session }, deadline)
        .await
        .unwrap();
    Some((failed, extra))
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
    // Alternate listener assignment and initial poll order across paired runs.
    let hint_first = std::env::var("VELAGRAPH_TEST_HINT_FIRST").as_deref() == Ok("1");
    let alternates = [client(&alt), client(&alt)];
    let make = |i: usize| {
        Gateway::bind_remote_with_read_alternate(config(), alternates[i].clone(), bind, deadline)
    };
    let gateways = [make(0).await.unwrap(), make(1).await.unwrap()];
    let ordered = usize::from(hint_first);
    let (plain, hinted) = (&gateways[ordered], &gateways[1 - ordered]);
    let alternate = &alternates[ordered];
    hinted
        .state
        .config
        .alternate_read
        .as_ref()
        .unwrap()
        .counts
        .probe_before_open
        .store(true, Ordering::Relaxed);
    let clients = gateways
        .each_ref()
        .map(|g| GatewayClient::new(g.local_addr(), bound()));
    let compare = |phase, start| {
        let (gateways, clients, alternates) = (&gateways, &clients, &alternates);
        async move {
            let (first, second) = tokio::join!(biased;
                first_complete(&gateways[0], &clients[0], &alternates[0], phase, start),
                first_complete(&gateways[1], &clients[1], &alternates[1], phase, start)
            );
            if hint_first {
                (second, first)
            } else {
                (first, second)
            }
        }
    };
    let roster = client(&primary).certified_read_voters().await.unwrap();
    assert_eq!(roster.1, BTreeSet::from([1, 2, 3]));
    eprintln!("read_selection hint_first={hint_first} roster={roster:?}");
    let ((_, plain_probes), (_, hinted_probes)) = compare("steady", Instant::now()).await;
    assert_eq!(plain_probes, 0);
    assert_eq!(hinted_probes, 1);
    for g in [plain, hinted] {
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
    slow_required_shard(plain, &f.nodes[2], alternate).await;
    let pinned = open(hinted, Some(2)).await;
    let loss = Instant::now();
    group.shutdown(&two).await;
    let diagnostic = one.raft.metrics();
    let diagnostic = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(4)).await;
        eprintln!("slow leader election: {:?}", *diagnostic.borrow());
    });
    let ((failed, plain_probes), (_, hinted_probes)) = compare("leader_loss", loss).await;
    diagnostic.abort();
    assert!(failed >= 1);
    assert_eq!(plain_probes, 0);
    assert!(hinted_probes >= 1);
    assert_eq!(client(&alt).certified_read_voters().await.unwrap(), roster);
    ttl_during_retry(plain, &f.nodes[2], alternate).await;
    // A complete, nonempty V2 snapshot is still available on shard 8 alone.
    let healthy = client(&other);
    let journal = journal(&f).await;
    let snapshot =
        || NodeRef::Remote(&healthy).read(&healthy.identity().target, 2, limit(), &journal);
    let expected = snapshot().await.unwrap();
    assert!(!expected.entries.is_empty());
    group.shutdown(&three).await;
    for g in [plain, hinted] {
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
        read(hinted, &pinned, query(7, "g.V(11)")).await,
        vec![v(7, 11)]
    );
    close(hinted, pinned).await;
    assert_eq!(snapshot().await.unwrap(), expected);
    eprintln!(
        "read_selection lost_quorum=7 both_unknown=true shard8_v2_entries={}",
        expected.entries.len()
    );
    for g in gateways {
        g.shutdown().await;
    }
    for (server, _) in [primary, alt, other, coord] {
        server.shutdown().await;
    }
    f.stop().await;
}
