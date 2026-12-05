use super::*;
use d2_raft::managed_rpc::{self, Identity, Role, Server};

#[path = "managed_submit_comparison_tests.rs"]
mod comparison;

fn identity(shard: u64) -> Identity {
    Identity {
        group: shard,
        node: 1,
        target: target(shard),
        role: if shard == 9 {
            Role::Coordinator
        } else {
            Role::Participant
        },
        authority: authority(),
        cohort: binding(),
    }
}

async fn remote_config(f: &Fixture) -> (Vec<Server>, RemoteConfig) {
    let mut servers = Vec::new();
    let mut clients = Vec::new();
    for (node, shard) in f.nodes.iter().zip([9, 7, 8]) {
        let server = Server::bind(
            node.clone(),
            identity(shard),
            "127.0.0.1:0".parse().unwrap(),
            Duration::from_secs(15),
        )
        .await
        .unwrap();
        clients.push(
            Client::new(
                server.local_addr(),
                identity(shard),
                Duration::from_secs(15),
            )
            .unwrap(),
        );
        servers.push(server);
    }
    let coordinator = clients.remove(0);
    (
        servers,
        RemoteConfig {
            coordinator,
            binding: bound(),
            members: clients,
        },
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_submission_timing_preserves_success_and_original_id_retry() {
    let _test = TEST_GATE.lock().await;
    let mut observed = Vec::new();
    for enabled in [false, true] {
        let f = Fixture::new().await;
        let (servers, config) = remote_config(&f).await;
        let (g, reports) = if enabled {
            let (g, reports) = Gateway::bind_remote_with_timing(
                config,
                "127.0.0.1:0".parse().unwrap(),
                Duration::from_secs(15),
            )
            .await
            .unwrap();
            (g, Some(reports))
        } else {
            let g = Gateway::bind_remote(
                config,
                "127.0.0.1:0".parse().unwrap(),
                Duration::from_secs(15),
            )
            .await
            .unwrap();
            assert!(g.state.timing.is_none());
            (g, None)
        };
        let old = open(&g, Some(0)).await;
        let write = create(61, 7, 1);
        let first = call(&g, Operation::Submit(write.clone())).await.unwrap();
        let (id, ordinal) = committed(&first);
        let record = journal(&f)
            .await
            .request(write.external_id)
            .unwrap()
            .clone();
        assert_eq!(record.transaction_id, id);
        assert_eq!(
            call(&g, Operation::Submit(write.clone())).await.unwrap(),
            first
        );
        assert_eq!(
            journal(&f).await.request(write.external_id).unwrap(),
            &record
        );
        assert_eq!(
            call(&g, Operation::Submit(create(61, 7, 2))).await,
            Err(Error::Identity)
        );
        let current = open(&g, Some(ordinal)).await;
        observed.push((
            ordinal,
            read(&g, &old, query(7, "g.V(1)")).await,
            read(&g, &current, query(7, "g.V(1)")).await,
            journal(&f).await.resolved_prefix(),
        ));
        if let Some(reports) = reports {
            let reports: Vec<_> = reports.try_iter().collect();
            assert_eq!(reports.len(), 3);
            assert_eq!(reports[0].completion, Completion::Returned);
            assert_eq!(reports[0].phases[Phase::Admission as usize].calls, 1);
            assert_eq!(reports[0].phases[Phase::Prepare as usize].calls, 1);
            assert_eq!(reports[0].phases[Phase::Visibility as usize].calls, 2);
            assert_eq!(reports[1].external_id, write.external_id);
            assert_eq!(reports[1].completion, Completion::Returned);
            assert_eq!(reports[1].phases[Phase::Recovery as usize].calls, 1);
            for phase in [
                Phase::Snapshot,
                Phase::Validation,
                Phase::Admission,
                Phase::Prepare,
            ] {
                assert_eq!(reports[1].phases[phase as usize].calls, 0);
            }
            assert_eq!(reports[2].completion, Completion::Error);
        }
        g.shutdown().await;
        for server in servers {
            server.shutdown().await;
        }
        f.stop().await;
    }
    assert_eq!(observed[0], observed[1]);
    assert_eq!(observed[0], (1, vec![], vec![v(7, 1)], 1));
}

use crate::managed_grpc_test_peer as rpc_peer;

// Hold the first LookupTarget after admission. Sending releases the read to
// the real coordinator; dropping the release discards the held read.
async fn hold_first_target(
    config: &mut RemoteConfig,
) -> (
    rpc_peer::Peer,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let upstream = config.coordinator.address();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    config.coordinator = Client::new(
        listener.local_addr().unwrap(),
        identity(9),
        Duration::from_secs(15),
    )
    .unwrap();
    let (at_target, reached) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    let gate = Arc::new(std::sync::Mutex::new(Some((at_target, resume))));
    let peer = rpc_peer::spawn(listener, move |wire| {
        let held = if matches!(
            wire.operation.as_ref().and_then(|v| v.kind.as_ref()),
            Some(managed_rpc::grpc::wire::operation::Kind::LookupTarget(_))
        ) {
            gate.lock().unwrap().take()
        } else {
            None
        };
        async move {
            if let Some((reached, release)) = held {
                reached.send(()).unwrap();
                release
                    .await
                    .map_err(|_| tonic::Status::cancelled("held read discarded"))?;
            }
            rpc_peer::forward(upstream, wire).await
        }
    });
    (peer, reached, release)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submission_timing_cancellation_after_durable_admit_preserves_original_plan() {
    let _test = TEST_GATE.lock().await;
    let cluster = Cluster::new();
    let dirs = [
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    ];
    let mut nodes = Vec::new();
    for (shard, dir) in [9, 7, 8].into_iter().zip(&dirs) {
        nodes.push(Arc::new(
            initialize(
                cluster
                    .in_group(shard)
                    .start_durable(1, dir.path())
                    .await
                    .unwrap(),
                shard,
            )
            .await,
        ));
    }
    let f = Fixture { cluster, nodes };
    let (servers, mut config) = remote_config(&f).await;
    let (proxy, reached_rx, release) = hold_first_target(&mut config).await;
    let (g, reports) = Gateway::bind_remote_with_timing(
        config,
        "127.0.0.1:0".parse().unwrap(),
        Duration::from_secs(15),
    )
    .await
    .unwrap();
    let write = create(62, 7, 1);
    let state = g.state.clone();
    let submitted = write.clone();
    let handler = tokio::spawn(async move {
        let work = Arc::new(state.connections.clone().try_acquire_owned().unwrap());
        state
            .execute(
                Operation::Submit(submitted),
                work,
                Instant::now() + Duration::from_secs(15),
            )
            .await
    });
    // Event synchronization, not a sleep or a shortened production deadline.
    tokio::time::timeout(Duration::from_secs(15), reached_rx)
        .await
        .unwrap()
        .unwrap();
    let record = journal(&f)
        .await
        .request(write.external_id)
        .unwrap()
        .clone();
    let local = OwnedConfig::from(f.config());
    let original = local
        .graph()
        .recover_request(write.external_id, &record.request)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original.id(), record.transaction_id);
    handler.abort();
    assert!(handler.await.unwrap_err().is_cancelled());
    let report = reports.try_recv().unwrap();
    assert_eq!(report.external_id, write.external_id);
    assert_eq!(report.completion, Completion::Interrupted);
    for phase in [
        Phase::Queue,
        Phase::Canonical,
        Phase::Recovery,
        Phase::Snapshot,
        Phase::Validation,
        Phase::Admission,
        Phase::Execute,
        Phase::Decision,
    ] {
        assert_eq!(report.phases[phase as usize].calls, 1, "{phase:?}");
    }
    for phase in [
        Phase::Prepare,
        Phase::HistorySync,
        Phase::Cohort,
        Phase::Consume,
        Phase::Visibility,
    ] {
        assert_eq!(report.phases[phase as usize].calls, 0, "{phase:?}");
    }
    assert_eq!(
        journal(&f).await.request(write.external_id).unwrap(),
        &record
    );
    assert_eq!(
        local
            .graph()
            .recover_request(write.external_id, &record.request)
            .await
            .unwrap()
            .unwrap(),
        original
    );
    // HTTP/2 may have already canceled and dropped the held handler. Either
    // way the held read is never forwarded; recovery checks below are unchanged.
    drop(release);
    assert!(
        matches!(call(&g, Operation::Status(write.clone())).await.unwrap(),
        Reply::Write { transaction_id: Some(id), status: WriteStatus::Pending, .. } if id == original.id())
    );
    let reply = call(&g, Operation::Submit(write.clone())).await.unwrap();
    assert_eq!(committed(&reply), (original.id(), 1));
    assert_eq!(
        journal(&f).await.request(write.external_id).unwrap(),
        &record
    );
    let retry = reports.try_recv().unwrap();
    assert_eq!(retry.completion, Completion::Returned);
    assert_eq!(retry.phases[Phase::Admission as usize].calls, 0);
    assert_eq!(retry.phases[Phase::Snapshot as usize].calls, 0);
    assert_eq!(retry.phases[Phase::Visibility as usize].calls, 2);
    g.shutdown().await;
    proxy.finish().await;
    for server in servers {
        server.shutdown().await;
    }
    drop(local);
    f.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_submit_queue_expiry_preserves_admitted_write_and_skips_waiters() {
    let _test = TEST_GATE.lock().await;
    let f = Fixture::new().await;
    let (servers, mut config) = remote_config(&f).await;
    let (proxy, reached, release) = hold_first_target(&mut config).await;
    let budget = Duration::from_secs(15);
    let (g, reports) =
        Gateway::bind_remote_with_timing(config, "127.0.0.1:0".parse().unwrap(), budget)
            .await
            .unwrap();
    let accepted = create(63, 7, 1);
    let independent = create(64, 8, 2);
    let conflicting = create(65, 7, 1);
    let invalid = Write {
        external_id: [66; 16],
        mutation: Mutation::PatchVertexIf {
            vertex: entity(7, 1),
            conditions: PropertyConditions::new(),
            patch: patch(Value::Integer(66)),
        },
    };
    // Status also validates its command. Probe the same unused ID with a valid payload.
    let invalid_id_probe = create(66, 7, 1);
    let first = tokio::spawn({
        let client = GatewayClient::new(g.local_addr(), bound());
        let op = Operation::Submit(accepted.clone());
        async move { client.request(op, budget).await }
    });
    tokio::time::timeout(budget, reached)
        .await
        .unwrap()
        .unwrap();
    let pending = call(&g, Operation::Status(accepted.clone())).await.unwrap();
    let Reply::Write {
        transaction_id: Some(original),
        status: WriteStatus::Pending,
        ..
    } = pending
    else {
        panic!("expected admitted pending write, got {pending:?}");
    };

    for (case, waiter, probe) in [
        ("independent", &independent, &independent),
        ("conflicting", &conflicting, &conflicting),
        ("malformed conditions", &invalid, &invalid_id_probe),
    ] {
        // An expired stream may close its physical connection. Warm a fresh
        // channel per waiter so both timed submits start on a live connection.
        let client = GatewayClient::new(g.local_addr(), bound());
        assert!(matches!(
            client
                .request(Operation::Status(probe.clone()), budget)
                .await
                .unwrap(),
            Reply::Write {
                transaction_id: None,
                status: WriteStatus::Absent,
                ..
            }
        ));
        let timeout = Duration::from_millis(500);
        let start = Instant::now();
        let result = client
            .request(Operation::Submit(waiter.clone()), timeout)
            .await;
        let elapsed = start.elapsed();
        assert_eq!(result, Err(Error::Unknown));
        // A premature disconnect can also return Unknown with only Queue reached.
        // Allow slack for propagating the remaining budget in whole milliseconds.
        assert!(
            elapsed >= timeout - Duration::from_millis(50),
            "{case} ended early after {elapsed:?}"
        );
        // The client can time out before the server drops the handler. Hold
        // the winner until the server reports exactly where this attempt ended.
        let report = tokio::task::block_in_place(|| reports.recv_timeout(budget)).unwrap();
        assert_eq!(report.external_id, waiter.external_id);
        assert_eq!(report.completion, Completion::Interrupted);
        assert_eq!(report.phases[Phase::Queue as usize].calls, 1);
        assert_eq!(report.phases.iter().map(|p| p.calls).sum::<u64>(), 1);
        eprintln!(
            "{case}: queue={:?}, submit={:?}",
            report.phases[Phase::Queue as usize].elapsed,
            report.elapsed
        );
    }
    release.send(()).unwrap();
    let committed_reply = first.await.unwrap().unwrap();
    assert_eq!(committed(&committed_reply), (original, 1));
    assert_eq!(
        call(&g, Operation::Submit(accepted)).await.unwrap(),
        committed_reply
    );
    assert_eq!(
        call(&g, Operation::Submit(invalid)).await,
        Err(Error::Protocol)
    );
    for waiter in [&independent, &conflicting, &invalid_id_probe] {
        assert!(matches!(
            call(&g, Operation::Status(waiter.clone())).await.unwrap(),
            Reply::Write {
                transaction_id: None,
                status: WriteStatus::Absent,
                ..
            }
        ));
    }
    let at_one = open(&g, Some(1)).await;
    assert_eq!(read(&g, &at_one, query(7, "g.V(1)")).await, vec![v(7, 1)]);
    assert!(read(&g, &at_one, query(8, "g.V(2)")).await.is_empty());
    assert_eq!(
        call(&g, Operation::Submit(conflicting)).await,
        Err(Error::Rejected)
    );
    assert_eq!(
        committed(&call(&g, Operation::Submit(independent)).await.unwrap()).1,
        2
    );
    let at_two = open(&g, Some(2)).await;
    assert_eq!(read(&g, &at_two, query(8, "g.V(2)")).await, vec![v(8, 2)]);
    assert_eq!(journal(&f).await.resolved_prefix(), 2);

    g.shutdown().await;
    proxy.finish().await;
    for server in servers {
        server.shutdown().await;
    }
    f.stop().await;
}
