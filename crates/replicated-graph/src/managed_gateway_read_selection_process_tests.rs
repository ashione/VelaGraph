//! Paired public gRPC reads over five independent RocksDB members.
use super::*;
use std::{
    io::{BufRead, BufReader, Write as _},
    process::{Command, Stdio},
};

type Endpoints = Vec<(u64, u64, SocketAddr)>;

fn remote(endpoints: &Endpoints, shard: u64, node: u64) -> Client {
    let (_, _, address) = endpoints
        .iter()
        .find(|(s, n, _)| (*s, *n) == (shard, node))
        .unwrap();
    assert!(address.ip().is_loopback());
    Client::new_grpc(
        *address,
        Identity {
            group: shard,
            node,
            target: target(shard),
            role: if shard == 9 {
                Role::Coordinator
            } else {
                Role::Participant
            },
            authority: authority(),
            cohort: binding(),
        },
        Duration::from_secs(2),
    )
    .unwrap()
}

struct Arm {
    gateway: Gateway,
    rpc: GatewayClient,
    alternate: Client,
}

impl Arm {
    async fn new(endpoints: &Endpoints, old: u64, node: u64, probe: bool) -> Self {
        let config = RemoteConfig {
            coordinator: remote(endpoints, 9, 1),
            binding: bound(),
            members: vec![remote(endpoints, 7, old), remote(endpoints, 8, 1)],
        };
        let alternate = remote(endpoints, 7, node);
        let gateway = Gateway::bind_remote_with_read_alternate(
            config,
            alternate.clone(),
            "127.0.0.1:0".parse().unwrap(),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        gateway
            .state
            .config
            .alternate_read
            .as_ref()
            .unwrap()
            .counts
            .probe_before_open
            .store(probe, Ordering::Relaxed);
        let rpc = GatewayClient::new(gateway.local_addr(), bound());
        Self {
            gateway,
            rpc,
            alternate,
        }
    }

    async fn sample(&self, phase: &str, start: Instant) -> bool {
        measure(&self.gateway, &self.rpc, &self.alternate, phase, start)
            .await
            .is_some()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the managed_process test executable and Python 3"]
async fn paired_durable_leader_loss() {
    let _gate = TEST_GATE.lock().await;
    let mut fixture = Command::new("python3")
        .args([
            "-B",
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../scripts/raft-compose/hint_members.py"
            ),
        ])
        .arg(std::env::var_os("VELAGRAPH_TEST_MEMBER").unwrap())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut control = fixture.stdin.take().unwrap();
    let mut events = BufReader::new(fixture.stdout.take().unwrap()).lines();
    let mut event = || events.next().expect("fixture exited").unwrap();
    let (old, term, endpoints): (u64, u64, Endpoints) = serde_json::from_str(&event()).unwrap();
    let roster = remote(&endpoints, 7, old)
        .certified_read_voters()
        .await
        .unwrap();
    assert_eq!(roster.1, BTreeSet::from([1, 2, 3]));
    let hint_first = std::env::var("VELAGRAPH_TEST_HINT_FIRST").as_deref() == Ok("1");
    // Preconfigure both possible successors. No gateway learns the winner.
    let mut arms = Vec::new();
    for &node in roster.1.iter().filter(|&&node| node != old) {
        for probe in [hint_first, !hint_first] {
            arms.push(Arm::new(&endpoints, old, node, probe).await);
        }
    }
    let setup = &arms[0].gateway;
    for (ordinal, partition, id) in [(1, 7, 11), (2, 8, 22)] {
        let reply = call(setup, Operation::Submit(create(ordinal, partition, id)))
            .await
            .unwrap();
        assert_eq!(committed(&reply).1, u64::from(ordinal));
    }
    let pinned = open(setup, Some(2)).await;
    for arm in &arms {
        assert!(arm.sample("durable_steady", Instant::now()).await);
    }
    let coordinator = remote(&endpoints, 9, 1);
    let journal = NodeRef::Remote(&coordinator)
        .journal(&authority(), 1)
        .await
        .unwrap();
    let other = remote(&endpoints, 8, 1);
    let snapshot = || NodeRef::Remote(&other).read(&other.identity().target, 2, limit(), &journal);
    let expected = snapshot().await.unwrap();
    assert!(!expected.entries.is_empty());

    assert_eq!(
        remote(&endpoints, 7, old)
            .certified_read_voters()
            .await
            .unwrap(),
        roster
    );
    let start = Instant::now();
    writeln!(control, "loss").unwrap();
    assert_eq!(event(), "stopped");
    eprintln!(
        "durable hint_first={hint_first} old={old} term={term} stop_ack_us={} roster={roster:?}",
        start.elapsed().as_micros()
    );
    let sample = |i: usize| arms[i].sample("durable_loss", start);
    let (a, b, c, d) = tokio::join!(biased; sample(0), sample(1), sample(2), sample(3));
    let (winner, new_term): (u64, u64) = serde_json::from_str(&event()).unwrap();
    assert!(new_term > term && winner != old);
    assert_eq!(
        remote(&endpoints, 7, winner)
            .certified_read_voters()
            .await
            .unwrap(),
        roster
    );
    eprintln!(
        "durable winner={winner} term={new_term} recovered={:?}",
        [a, b, c, d]
    );
    for (arm, recovered) in arms.iter().zip([a, b, c, d]) {
        assert_eq!(recovered, arm.alternate.identity().node == winner);
    }

    writeln!(control, "minority").unwrap();
    assert_eq!(event(), "minority");
    assert!(matches!(
        remote(&endpoints, 7, winner).certified_read_voters().await,
        Err(d2_raft::managed_rpc::Error::Unavailable)
    ));
    for arm in &arms {
        // A client Unknown alone could also be a gateway transport failure.
        let counts = &arm
            .gateway
            .state
            .config
            .alternate_read
            .as_ref()
            .unwrap()
            .counts;
        let failures = counts.failed_attempts.load(Ordering::Relaxed);
        let probes = counts.probes.load(Ordering::Relaxed);
        let calls = arm.alternate.dispatched_calls();
        assert!(matches!(
            arm.rpc
                .request(
                    Operation::OpenSession {
                        version: Some(2),
                        ttl_millis: 5000
                    },
                    Duration::from_secs(15)
                )
                .await,
            Err(Error::Unknown)
        ));
        // Only the recovered arms have no possible open still in flight.
        if arm.alternate.identity().node != winner {
            continue;
        }
        let failed = counts.failed_attempts.load(Ordering::Relaxed) - failures;
        let extra = counts.probes.load(Ordering::Relaxed) - probes;
        let attempts = (arm.alternate.dispatched_calls() - calls)
            .checked_sub(extra)
            .unwrap();
        assert!(failed > 0);
        assert!(attempts > 0);
        eprintln!(
            "minority node={} failed_captures={failed} probes={extra} alternate={attempts}",
            arm.alternate.identity().node
        );
    }
    let after = NodeRef::Remote(&coordinator)
        .journal(&authority(), 1)
        .await
        .unwrap();
    assert!(journal.same_terminal_prefix(&after, 2));
    assert_eq!(snapshot().await.unwrap(), expected);
    for (shard, id, text) in [(7, 11, "g.V(11)"), (8, 22, "g.V(22)")] {
        assert_eq!(
            read(setup, &pinned, query(shard, text)).await,
            vec![v(shard, id)]
        );
    }
    close(setup, pinned).await;
    eprintln!(
        "durable minority unknown=4 retained=V2[7:11,8:22] shard8_entries={}",
        expected.entries.len()
    );
    for arm in arms {
        arm.gateway.shutdown().await;
    }
    writeln!(control, "done").unwrap();
    assert!(fixture.wait().unwrap().success());
}
