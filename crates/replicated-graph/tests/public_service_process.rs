//! Actual process boundary: three managed node processes, one public service
//! process and this HTTP client. Not multi-host or global recovery evidence.
include!("support/public_service_fixture.rs");

#[cfg(unix)]
#[path = "public_service_process/owner_replacement.rs"]
mod owner_replacement;

#[path = "public_service_process/fixed_membership.rs"]
mod fixed_membership;

#[path = "public_service_process/source_progress.rs"]
mod source_progress;

#[path = "public_service_process/graph_page_isolation.rs"]
mod graph_page_isolation;

#[path = "public_service_process/mixed_batch.rs"]
mod mixed_batch;

#[path = "public_service_process/replacement_ack.rs"]
mod replacement_ack;

#[path = "public_service_process/vertex_batch.rs"]
mod vertex_batch;

#[path = "public_service_process/edge_batch.rs"]
mod edge_batch;

#[path = "public_service_process/publication_guard.rs"]
mod publication_guard;

#[path = "public_service_process/session_capacity.rs"]
mod session_capacity;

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

async fn verify_fixed_session_after_delete(
    client: &mut pb::fixed_session_service_client::FixedSessionServiceClient<
        tonic::transport::Channel,
    >,
    session: &pb::FixedSession,
) -> anyhow::Result<()> {
    use pb::error_detail::Reason;
    let element = |partition, id, edge| pb::QualifiedElement {
        kind: Some(if edge {
            pb::qualified_element::Kind::Edge(pb::Entity { partition, id })
        } else {
            pb::qualified_element::Kind::Vertex(pb::Entity { partition, id })
        }),
    };
    let expected = pb::Row {
        kind: Some(pb::row::Kind::Path(pb::Path {
            elements: vec![
                element(7, 1, false),
                element(7, 10, true),
                element(8, 2, false),
            ],
        })),
    };
    let old = client
        .traverse(fixed_request(session, "g.V(1).out().path()"))
        .await?
        .into_inner();
    assert_eq!(old.session.as_ref(), Some(session));
    assert_eq!(old.query.unwrap().text, "g.V(1).out().path()");
    let data = old.data.unwrap();
    assert_eq!(data.rows, vec![expected.clone()]);
    assert_eq!(data.completeness, pb::Completeness::Unverified as i32);
    let read = client
        .read(fixed_request(session, "g.V(1).outE()"))
        .await?
        .into_inner();
    assert_eq!(read.session.as_ref(), Some(session));
    assert_eq!(
        read.data.unwrap().rows,
        vec![pb::Row {
            kind: Some(pb::row::Kind::Element(element(7, 10, true))),
        }]
    );
    let unsupported = client
        .traverse(fixed_request(session, "g.V(1).inV()"))
        .await
        .unwrap_err();
    assert_reason(&unsupported, Reason::QueryUnsupported);
    let mut changed = session.clone();
    changed.version += 1;
    let wrong_version = client
        .traverse(fixed_request(&changed, "g.V(1)"))
        .await
        .unwrap_err();
    assert_reason(&wrong_version, Reason::IdentityMismatch);
    changed = session.clone();
    changed.incarnation[0] ^= 1;
    let wrong_owner = client
        .read(fixed_request(&changed, "g.V(1)"))
        .await
        .unwrap_err();
    assert_reason(&wrong_owner, Reason::SessionUnavailable);
    // Duplicate starts preserve bags; replay preserves the complete envelope.
    let first_request = pb::FixedPageRequest {
        context: context(),
        session: Some(session.clone()),
        query: Some(pb::Query {
            partition: 7,
            text: "g.V(1,1).out().path()".into(),
        }),
        cursor: None,
        page_size: 1,
    };
    let first = client.page(first_request.clone()).await?.into_inner();
    let page = first.page.as_ref().unwrap();
    assert_eq!((page.offset, page.total), (0, 2));
    assert_eq!(page.rows, vec![expected.clone()]);
    assert_eq!(
        client.page(first_request.clone()).await?.into_inner(),
        first
    );
    let mut next_request = first_request.clone();
    next_request.cursor = page.next.clone();
    assert!(next_request.cursor.is_some());
    let last = client.page(next_request.clone()).await?.into_inner();
    let page = last.page.as_ref().unwrap();
    assert_eq!((page.offset, page.total), (1, 2));
    assert_eq!(page.rows, vec![expected]);
    assert_eq!(page.next, None);
    assert_eq!(client.page(next_request.clone()).await?.into_inner(), last);
    next_request.cursor.as_mut().unwrap().token[0] ^= 1;
    let bad_cursor = client.page(next_request).await.unwrap_err();
    assert_reason(&bad_cursor, Reason::IdentityMismatch);
    let mut changed_query = first_request;
    changed_query.query.as_mut().unwrap().text = "g.V(1)".into();
    let bad_query = client.page(changed_query).await.unwrap_err();
    assert_reason(&bad_query, Reason::IdentityMismatch);
    let fresh = client
        .open(pb::FixedOpenRequest {
            context: context(),
            version: Some(4),
            ttl_millis: 60_000,
        })
        .await?
        .into_inner()
        .session
        .unwrap();
    assert_eq!(fresh.version, 4);
    let current = client
        .traverse(fixed_request(&fresh, "g.V(1).out().path()"))
        .await?
        .into_inner();
    assert!(current.data.unwrap().rows.is_empty());
    let closed = client
        .close(pb::FixedCloseRequest {
            context: context(),
            session: Some(fresh.clone()),
        })
        .await?
        .into_inner();
    assert_eq!(closed.session, Some(fresh.clone()));
    let closed_read = client
        .read(fixed_request(&fresh, "g.V(1)"))
        .await
        .unwrap_err();
    assert_reason(&closed_read, Reason::SessionUnavailable);
    let zero = client
        .open(pb::FixedOpenRequest {
            context: context(),
            version: Some(0),
            ttl_millis: 60_000,
        })
        .await?
        .into_inner()
        .session
        .unwrap();
    assert_eq!(zero.version, 0);
    assert!(client
        .traverse(fixed_request(&zero, "g.V()"))
        .await?
        .into_inner()
        .data
        .unwrap()
        .rows
        .is_empty());
    client
        .close(pb::FixedCloseRequest {
            context: context(),
            session: Some(zero),
        })
        .await?;
    // An unavailable exact future V must fail, never substitute current V.
    let unavailable = client
        .open(pb::FixedOpenRequest {
            context: context(),
            version: Some(100),
            ttl_millis: 60_000,
        })
        .await
        .unwrap_err();
    assert_reason(&unavailable, Reason::RejectedOutcomeUncertain);
    Ok(())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_process_public_http_grpc_consistency_and_restart() -> anyhow::Result<()> {
    public_scenario().await
}
async fn public_scenario() -> anyhow::Result<()> {
    let (coordinator, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let directory = tempfile::tempdir()?;
    let config = json!({"binding":binding(),"coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},"members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},{"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]});
    let config_path = directory.path().join("service.json");
    fs::write(&config_path, serde_json::to_vec(&config)?)?;
    let mut service =
        ServiceProcess::start(&config_path, directory.path().join("service1.stdout")).await?;
    let pids = [
        std::process::id(),
        service.child.id(),
        coordinator.child.id(),
        a.child.id(),
        b.child.id(),
    ];
    anyhow::ensure!(
        pids.into_iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            == 5,
        "client/service/nodes must be independent processes"
    );
    for write in [vertex(1, 7, "1"), vertex(2, 8, "2")] {
        let (status, body) = post(service.address, "/preview1/writes:submit", write).await?;
        assert_eq!(status, 200, "{body}");
    }
    let edge = json!({"external_id":"03030303030303030303030303030303","mutation":{"type":"create_edge","edge":{"id":"10","from":{"partition":7,"id":"1"},"to":{"partition":8,"id":"2"},"label":"reports_to","properties":{}}}});
    let (status, written) = post(service.address, "/preview1/writes:submit", edge.clone()).await?;
    assert_eq!(status, 200, "{written}");
    let (status, replayed) = post(service.address, "/preview1/writes:submit", edge.clone()).await?;
    assert_eq!(status, 200, "{replayed}");
    assert_eq!(replayed, written);
    let channel = grpc_channel(service.grpc).await?;
    let mut grpc_writes = pb::write_service_client::WriteServiceClient::new(channel.clone());
    let mut grpc_queries = pb::query_service_client::QueryServiceClient::new(channel.clone());
    let mut fixed_queries =
        pb::fixed_session_service_client::FixedSessionServiceClient::new(channel);
    // HTTP then gRPC replay use exactly one canonical managed command/decision.
    let grpc_replay = grpc_writes.submit(edge_proto()).await?.into_inner();
    assert_eq!(grpc_replay.external_id, vec![3; 16]);
    assert_eq!(
        grpc_replay.transaction_id,
        Some(decode_hex(&written["result"]["transaction_id"]))
    );
    assert_eq!(
        grpc_replay.status,
        Some(pb::write_response::Status::Committed(
            pb::TerminalDecision {
                ordinal: 3,
                visible: true
            }
        ))
    );
    // graph/v2 has no bounded vertex cascade. Reject it before accepting the
    // identity, and verify the existing cross-partition path remains readable.
    let delete_id = "04".repeat(16);
    let unsupported = json!({"external_id":delete_id,"mutation":{"type":"delete_vertex","vertex":{"partition":7,"id":"1"}}});
    let (status, error) = post(service.address, "/preview1/writes:submit", unsupported).await?;
    assert_eq!(status, 400, "{error}");
    let query = json!({"partition":7,"text":"g.V(1).out().path()"});
    let(status,opened)=post(service.address,"/preview1/queries:open",json!({"read":{"type":"minimum","version":"3"},"ttl_millis":60000,"query":query,"page_size":1})).await?;
    assert_eq!(status, 200, "{opened}");
    let session = opened["result"]["session"].clone();
    assert_eq!(session["version"], "3");
    assert_eq!(
        opened["result"]["page"]["rows"],
        json!([{"type":"path","elements":[{"type":"vertex","partition":7,"id":"1"},{"type":"edge","partition":7,"id":"10"},{"type":"vertex","partition":8,"id":"2"}]}])
    );
    // FixedSession is a separate contract: capture once, then run multiple
    // bounded queries at that V. It is not the data-local query token above.
    let fixed_session = fixed_queries
        .open(pb::FixedOpenRequest {
            context: context(),
            version: None,
            ttl_millis: 60_000,
        })
        .await?
        .into_inner()
        .session
        .unwrap();
    assert_eq!(fixed_session.version, 3);
    let delete = json!({"external_id":delete_id,"mutation":{"type":"delete_edge","edge":{"partition":7,"id":"10"}}});
    let (status, deleted) = submit_without_ack(service.address, &delete).await?;
    assert_eq!(status, 200, "{deleted}");
    assert_eq!(
        deleted["result"]["status"],
        json!({"type":"committed","ordinal":"4","visible":true})
    );
    let (status, recovered) = post(service.address, "/preview1/writes:submit", delete).await?;
    assert_eq!(status, 200, "{recovered}");
    assert_eq!(recovered, deleted);
    verify_fixed_session_after_delete(&mut fixed_queries, &fixed_session).await?;
    let fetch = json!({"session":session,"query":query,"cursor":null,"page_size":1});
    let (status, old) = post(service.address, "/preview1/queries:fetch", fetch.clone()).await?;
    assert_eq!(status, 200, "{old}");
    assert_eq!(old["result"]["page"], opened["result"]["page"]);
    let old_grpc = grpc_queries
        .fetch(pb::FetchRequest {
            context: context(),
            session: Some(session_proto(&session)),
            query: Some(grpc_query()),
            cursor: None,
            page_size: 1,
        })
        .await?
        .into_inner();
    assert_eq!(old_grpc.session, Some(session_proto(&session)));
    let old_page = old_grpc.page.unwrap();
    assert_eq!(old_page.total, 1);
    assert!(
        matches!(old_page.rows[0].kind.as_ref(),Some(pb::row::Kind::Path(path)) if path.elements.len()==3)
    );
    // gRPC-opened session is the same owner-bound state seen by HTTP fetch/close.
    let grpc_open = grpc_queries
        .open(pb::OpenRequest {
            profile: None,
            context: context(),
            read: Some(pb::ReadSelector {
                kind: Some(pb::read_selector::Kind::Minimum(4)),
            }),
            ttl_millis: 60_000,
            query: Some(grpc_query()),
            page_size: 1,
        })
        .await?
        .into_inner();
    let grpc_session = grpc_open.session.unwrap();
    assert_eq!(grpc_open.page.unwrap().total, 0);
    let cross_fetch =
        json!({"session":session_json(&grpc_session),"query":query,"cursor":null,"page_size":1});
    let (status, cross) = post(service.address, "/preview1/queries:fetch", cross_fetch).await?;
    assert_eq!(status, 200, "{cross}");
    assert_eq!(cross["result"]["page"]["total"], 0);
    assert_eq!(
        post(
            service.address,
            "/preview1/queries:close",
            json!({"session":session_json(&grpc_session)})
        )
        .await?
        .0,
        200
    );
    let closed = grpc_queries
        .fetch(pb::FetchRequest {
            context: context(),
            session: Some(grpc_session),
            query: Some(grpc_query()),
            cursor: None,
            page_size: 1,
        })
        .await
        .unwrap_err();
    assert_eq!(
        replicated_graph::managed_gateway::decode_grpc_error_detail(&closed)?.reason,
        pb::error_detail::Reason::SessionUnavailable as i32
    );
    let fresh = json!({"read":{"type":"minimum","version":"4"},"ttl_millis":60000,"query":query,"page_size":1});
    let (status, new) = post(service.address, "/preview1/queries:open", fresh.clone()).await?;
    assert_eq!(status, 200, "{new}");
    assert_eq!(new["result"]["page"]["total"], 0);
    // Conversely, gRPC close invalidates a session opened by HTTP.
    grpc_queries
        .close(pb::CloseRequest {
            context: context(),
            session: Some(session_proto(&new["result"]["session"])),
        })
        .await?;
    let (status, closed) = post(
        service.address,
        "/preview1/queries:fetch",
        json!({"session":new["result"]["session"],"query":query,"cursor":null,"page_size":1}),
    )
    .await?;
    assert_eq!(status, 410, "{closed}");
    drop(grpc_writes);
    drop(grpc_queries);
    drop(fixed_queries);
    service.graceful_stop().await?;
    let mut service =
        ServiceProcess::start(&config_path, directory.path().join("service2.stdout")).await?;
    let (status, stale) = post(service.address, "/preview1/queries:fetch", fetch).await?;
    assert_eq!(status, 410, "{stale}");
    let channel = grpc_channel(service.grpc).await?;
    let mut grpc_queries = pb::query_service_client::QueryServiceClient::new(channel.clone());
    let stale_rpc = grpc_queries
        .fetch(pb::FetchRequest {
            context: context(),
            session: Some(session_proto(&session)),
            query: Some(grpc_query()),
            cursor: None,
            page_size: 1,
        })
        .await
        .unwrap_err();
    assert_eq!(
        replicated_graph::managed_gateway::decode_grpc_error_detail(&stale_rpc)?.reason,
        pb::error_detail::Reason::SessionUnavailable as i32
    );
    let mut fixed_queries =
        pb::fixed_session_service_client::FixedSessionServiceClient::new(channel.clone());
    let stale_fixed = fixed_queries
        .traverse(fixed_request(&fixed_session, "g.V(1).out().path()"))
        .await
        .unwrap_err();
    assert_reason(&stale_fixed, pb::error_detail::Reason::SessionUnavailable);
    drop(fixed_queries);
    let mut grpc_writes = pb::write_service_client::WriteServiceClient::new(channel);
    assert_eq!(
        grpc_writes.status(edge_proto()).await?.into_inner(),
        grpc_replay
    );

    let (status, after_restart) = post(service.address, "/preview1/queries:open", fresh).await?;
    assert_eq!(status, 200, "{after_restart}");
    assert_eq!(after_restart["result"]["page"]["total"], 0);
    let (status, decision) = post(service.address, "/preview1/writes:status", edge).await?;
    assert_eq!(status, 200, "{decision}");
    assert_eq!(decision, written);
    drop(grpc_writes);
    drop(grpc_queries);
    service.graceful_stop().await?;
    // Deliberately wrong topology is rejected before publishing any listener.
    let mut invalid = config;
    invalid["binding"]["cohort"]["coordinator_epoch"] = json!(2);
    let bad_path = directory.path().join("bad.json");
    fs::write(&bad_path, serde_json::to_vec(&invalid)?)?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_graph-service"));
    let failure = command
        .args([
            "--allow-insecure-development",
            "--config",
            bad_path.to_str().unwrap(),
            "--http",
            "127.0.0.1:0",
            "--timeout-ms",
            "1000",
        ])
        .output()?;
    assert!(!failure.status.success());
    assert!(failure.stdout.is_empty());
    // The HTTP listener must not be announced if the optional second bind fails.
    let occupied = std::net::TcpListener::bind("127.0.0.1:0")?;
    let grpc_address = occupied.local_addr()?.to_string();
    let mut command = Command::new(env!("CARGO_BIN_EXE_graph-service"));
    let failure = command
        .args([
            "--allow-insecure-development",
            "--config",
            config_path.to_str().unwrap(),
            "--http",
            "127.0.0.1:0",
            "--grpc",
            &grpc_address,
            "--timeout-ms",
            "1000",
        ])
        .output()?;
    assert!(!failure.status.success());
    assert!(failure.stdout.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_never_falls_back_to_legacy_internal_endpoints() -> anyhow::Result<()> {
    let (grpc_coordinator, grpc_a, grpc_b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    // Both shipped constructors now speak typed RPC. Use isolated old-wire
    // peers instead: neither peer can forward a request or mutate a real node.
    // Each route needs its own address: duplicate endpoints are correctly
    // rejected by topology validation before any network operation.
    let (old_control_addr, control_attempts, control_peer) = legacy_rejection_peer().await?;
    let (old_control_a, control_a_attempts, control_a_peer) = legacy_rejection_peer().await?;
    let (old_control_b, control_b_attempts, control_b_peer) = legacy_rejection_peer().await?;
    let (old_graph_a, graph_a_attempts, graph_a_peer) = legacy_rejection_peer().await?;
    let (old_graph_b, graph_b_attempts, graph_b_peer) = legacy_rejection_peer().await?;
    let control_count = || {
        [&control_attempts, &control_a_attempts, &control_b_attempts]
            .into_iter()
            .map(|count| count.load(std::sync::atomic::Ordering::Relaxed))
            .sum::<usize>()
    };
    let graph_count = || {
        [&graph_a_attempts, &graph_b_attempts]
            .into_iter()
            .map(|count| count.load(std::sync::atomic::Ordering::Relaxed))
            .sum::<usize>()
    };
    let directory = tempfile::tempdir()?;
    // Independently reject legacy control, legacy graph, and both. A failure
    // on one path must not conceal fallback on the other.
    for (legacy_control, legacy_graph) in [(true, true), (true, false), (false, true)] {
        let control_before = control_count();
        let graph_before = graph_count();
        let config = json!({"binding":binding(),"coordinator":{"endpoint":if legacy_control { old_control_addr } else { grpc_coordinator.ready.control },"identity":identity(9)},"members":[{"endpoint":if legacy_control { old_control_a } else { grpc_a.ready.control },"identity":identity(7),"graph_endpoint":if legacy_graph { Some(old_graph_a) } else { grpc_a.ready.graph }},{"endpoint":if legacy_control { old_control_b } else { grpc_b.ready.control },"identity":identity(8),"graph_endpoint":if legacy_graph { Some(old_graph_b) } else { grpc_b.ready.graph }}]});
        let path = directory.path().join("legacy.json");
        fs::write(&path, serde_json::to_vec(&config)?)?;
        if !legacy_control {
            // Connecting a Channel only proves a transport connection, not a
            // typed graph service. The first graph operation must fail rather
            // than retrying the legacy protocol. No fake read/write probe is
            // added to startup merely to test readiness.
            let service =
                ServiceProcess::start(&path, directory.path().join("mixed.stdout")).await?;
            let (status, body) = post(service.address, "/preview1/queries:open",
                json!({"read":{"type":"latest"},"ttl_millis":1000,"query":{"partition":7,"text":"g.V(1)"},"page_size":1})).await?;
            assert_eq!(
                status, 503,
                "wrong graph transport must be unavailable: {body}"
            );
            drop(service);
            assert!(
                graph_count() > graph_before,
                "graph-only failure must actually reach the old-wire graph peer"
            );
            assert_eq!(
                control_count(),
                control_before,
                "healthy control routes must not reach the old-wire control peer"
            );
            continue;
        }
        let mut command = Command::new(env!("CARGO_BIN_EXE_graph-service"));
        command.args([
            "--allow-insecure-development",
            "--config",
            path.to_str().context("path")?,
            "--http",
            "127.0.0.1:0",
            "--grpc",
            "127.0.0.1:0",
            "--timeout-ms",
            "1000",
        ]);
        let output = directory.path().join("rejected.stdout");
        let mut child = command
            .stdout(Stdio::from(fs::File::create(&output)?))
            .stderr(Stdio::inherit())
            .spawn()?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                other => {
                    let _ = child.kill();
                    let _ = child.wait();
                    anyhow::bail!("legacy service did not exit within budget: {other:?}");
                }
            }
        };
        assert!(!status.success());
        assert!(
            fs::read(&output)?.is_empty(),
            "legacy endpoints must never announce serving"
        );
        assert!(
            control_count() > control_before,
            "control failure must actually reach the old-wire control peer"
        );
    }
    for peer in [
        control_peer,
        control_a_peer,
        control_b_peer,
        graph_a_peer,
        graph_b_peer,
    ] {
        assert!(
            !peer.is_finished(),
            "legacy protocol fixture must observe no fallback"
        );
        peer.abort();
        let _ = peer.await;
    }
    Ok(())
}

// Any retired JSON request starts with a length prefix, not the HTTP/2
// preface. Keep observing every connection so a later fallback is not hidden
// by the first failed typed request. The only response is a legacy empty frame.
async fn legacy_rejection_peer() -> anyhow::Result<(
    SocketAddr,
    Arc<std::sync::atomic::AtomicUsize>,
    tokio::task::JoinHandle<()>,
)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = attempts.clone();
    let peer = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut first = [0; 4];
            if socket.read_exact(&mut first).await.is_err() {
                continue;
            }
            assert_eq!(
                &first, b"PRI ",
                "must not retry using the retired JSON framing"
            );
            observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let _ = socket.write_all(&[0, 0, 0, 2, b'{', b'}']).await;
        }
    });
    Ok((address, attempts, peer))
}

// #221: ingress selection must never be mistaken for portable session state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_gateways_preserve_owner_pages_and_original_write_status() -> anyhow::Result<()> {
    let (coordinator, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let directory = tempfile::tempdir()?;
    let config = json!({"binding":binding(),"coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},"members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},{"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]});
    let config_path = directory.path().join("service.json");
    fs::write(&config_path, serde_json::to_vec(&config)?)?;
    let mut owner =
        ServiceProcess::start(&config_path, directory.path().join("owner.stdout")).await?;
    let mut other =
        ServiceProcess::start(&config_path, directory.path().join("other.stdout")).await?;
    assert_ne!(owner.child.id(), other.child.id());
    let original = vertex(1, 7, "1");
    let (status, committed) =
        post(owner.address, "/preview1/writes:submit", original.clone()).await?;
    assert_eq!(status, 200, "{committed}");
    // This is status recovery, not a new ID or an automatic mutation retry.
    let (status, recovered) =
        post(other.address, "/preview1/writes:status", original.clone()).await?;
    assert_eq!(status, 200, "{recovered}");
    assert_eq!(recovered, committed);

    // Two known outgoing edges create a real continuation and whole-row oracle.
    for (id, vertex_id) in [(2, "2"), (3, "3")] {
        let (status, reply) = post(
            owner.address,
            "/preview1/writes:submit",
            vertex(id, 7, vertex_id),
        )
        .await?;
        assert_eq!(status, 200, "{reply}");
    }
    let edge = |external: u8, id: &str, to: &str| json!({"external_id":format!("{external:02x}").repeat(16),"mutation":{"type":"create_edge","edge":{"id":id,"from":{"partition":7,"id":"1"},"to":{"partition":7,"id":to},"label":"link","properties":{}}}});
    for write in [edge(4, "10", "2"), edge(5, "11", "3")] {
        let (status, reply) = post(owner.address, "/preview1/writes:submit", write).await?;
        assert_eq!(status, 200, "{reply}");
    }
    let query = json!({"partition":7,"text":"g.V(1).out().path()"});
    let open = json!({"read":{"type":"minimum","version":"5"},"ttl_millis":60000,"query":query,"page_size":1});
    let (status, opened) = post(owner.address, "/preview1/queries:open", open.clone()).await?;
    assert_eq!(status, 200, "{opened}");
    let session = opened["result"]["session"].clone();
    let page = opened["result"]["page"].clone();
    assert_eq!(session["version"], "5");
    assert_eq!(page["total"], 2);
    assert!(!page["next"].is_null(), "must exercise a real continuation");
    let fetch = json!({"session":session,"query":query,"cursor":page["next"],"page_size":1});
    let (status, wrong_owner) =
        post(other.address, "/preview1/queries:fetch", fetch.clone()).await?;
    assert_eq!(status, 410, "{wrong_owner}");
    assert_eq!(wrong_owner["error"]["code"], "session_unavailable");

    let other_channel = grpc_channel(other.grpc).await?;
    let mut other_queries = pb::query_service_client::QueryServiceClient::new(other_channel);
    let wrong_rpc = other_queries
        .fetch(pb::FetchRequest {
            context: context(),
            session: Some(session_proto(&session)),
            query: Some(pb::Query {
                partition: 7,
                text: "g.V(1).out().path()".into(),
            }),
            cursor: Some(pb::Cursor {
                token: decode_hex(&page["next"]),
            }),
            page_size: 1,
        })
        .await
        .unwrap_err();
    assert_reason(&wrong_rpc, pb::error_detail::Reason::SessionUnavailable);

    // Writes through another ingress do not advance the owner's pinned result.
    // Insert before both existing edges so the second row itself changes at V6.
    let (status, added) = post(other.address, "/preview1/writes:submit", edge(6, "9", "2")).await?;
    assert_eq!(status, 200, "{added}");
    let (status, continued) = post(owner.address, "/preview1/queries:fetch", fetch.clone()).await?;
    assert_eq!(status, 200, "{continued}");
    assert_eq!(continued["result"]["session"], session);
    let expected_path = |edge_id: &str, to: &str| json!({"type":"path","elements":[{"type":"vertex","partition":7,"id":"1"},{"type":"edge","partition":7,"id":edge_id},{"type":"vertex","partition":7,"id":to}]});
    assert_eq!(page["rows"], json!([expected_path("10", "2")]));
    assert_eq!(
        continued["result"]["page"]["rows"],
        json!([expected_path("11", "3")])
    );
    assert_eq!(continued["result"]["page"]["total"], 2);
    assert!(continued["result"]["page"]["next"].is_null());
    assert_eq!(
        post(owner.address, "/preview1/queries:fetch", fetch.clone())
            .await?
            .1,
        continued
    );

    // Hold the old page inside A's HTTP handler while both of its listeners
    // close. B is an explicitly selected ingress for a separate, fresh read.
    #[cfg(unix)]
    {
        let (release, held) = tokio::sync::oneshot::channel();
        let admitted = Arc::new(tokio::sync::Notify::new());
        let (http, grpc) = (owner.address, owner.grpc);
        let pending = held_owner_fetch(http, &fetch, admitted.clone(), held, 200);
        let drain = async {
            admitted.notified().await;
            tokio::try_join!(owner.graceful_stop(), async {
                wait_ingress_closed(http, grpc).await?;
                let (status, foreign) =
                    post(other.address, "/preview1/queries:fetch", fetch.clone()).await?;
                assert_eq!(status, 410, "{foreign}");
                assert_eq!(foreign["error"]["code"], "session_unavailable");

                let mut all_rows = open.clone();
                all_rows["page_size"] = json!(3);
                let (status, fresh) =
                    post(other.address, "/preview1/queries:open", all_rows).await?;
                assert_eq!(status, 200, "{fresh}");
                let result = &fresh["result"];
                assert_ne!(result["session"]["incarnation"], session["incarnation"]);
                assert_eq!(result["session"]["version"], "6");
                assert_eq!(result["page"]["total"], 3);
                assert!(result["page"]["next"].is_null());
                assert_eq!(
                    result["page"]["rows"],
                    json!([
                        expected_path("9", "2"),
                        expected_path("10", "2"),
                        expected_path("11", "3")
                    ])
                );

                release
                    .send(())
                    .map_err(|()| anyhow!("admitted owner fetch was dropped"))?;
                Ok(())
            })?;
            Ok(())
        };
        let (completed, ()) =
            tokio::time::timeout(BUDGET, async { tokio::try_join!(pending, drain) }).await??;
        assert_eq!(
            completed, continued,
            "drained fetch must retain the V5 page"
        );
    }
    #[cfg(not(unix))]
    owner.graceful_stop().await?;
    let (status, unavailable) =
        post(other.address, "/preview1/queries:fetch", fetch.clone()).await?;
    assert_eq!(status, 410, "{unavailable}");
    assert_eq!(unavailable["error"]["code"], "session_unavailable");
    let (status, recovered) = post(other.address, "/preview1/writes:status", original).await?;
    assert_eq!(status, 200, "{recovered}");
    assert_eq!(recovered, committed);
    // Healthy ingress can open a new explicit session, never relabel the old one.
    let (status, fresh) = post(other.address, "/preview1/queries:open", open).await?;
    assert_eq!(status, 200, "{fresh}");
    assert_ne!(
        fresh["result"]["session"]["incarnation"],
        session["incarnation"]
    );
    assert_eq!(fresh["result"]["session"]["version"], "6");
    assert_eq!(fresh["result"]["page"]["total"], 3);

    let mut restarted =
        ServiceProcess::start(&config_path, directory.path().join("restarted.stdout")).await?;
    let (status, stale) = post(restarted.address, "/preview1/queries:fetch", fetch).await?;
    assert_eq!(status, 410, "{stale}");
    assert_eq!(stale["error"]["code"], "session_unavailable");
    restarted.graceful_stop().await?;
    other.graceful_stop().await?;
    Ok(())
}

async fn submit_without_ack(
    owner_address: SocketAddr,
    original: &Value,
) -> anyhow::Result<(u16, Value)> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // One-shot fault ingress: consume exactly this bounded HTTP request, forward
    // it once, then discard the entire real response. No timing race or sleep
    // decides whether the write committed before the client loses its ACK.
    let body = serde_json::to_vec(original)?;
    let mut request = format!("POST /preview1/writes:submit HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).into_bytes();
    request.extend_from_slice(&body);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let expected_request = request.clone();
    let forwarded = original.clone();
    let fault = tokio::spawn(async move {
        tokio::time::timeout(BUDGET, async move {
            let (mut client, _) = listener.accept().await?;
            let mut received = vec![0; expected_request.len()];
            client.read_exact(&mut received).await?;
            anyhow::ensure!(
                received == expected_request,
                "fault ingress request changed"
            );
            let actual_ack = post(owner_address, "/preview1/writes:submit", forwarded).await?;
            // The frontend receives neither status line nor body. The returned
            // ACK is test instrumentation, never supplied to the recovering client.
            client.shutdown().await?;
            Ok::<_, anyhow::Error>(actual_ack)
        })
        .await?
    });
    tokio::time::timeout(BUDGET, async {
        let mut client = tokio::net::TcpStream::connect(address).await?;
        client.write_all(&request).await?;
        let mut received = Vec::new();
        client.take(1).read_to_end(&mut received).await?;
        anyhow::ensure!(
            received.is_empty(),
            "lost-ACK client unexpectedly received response bytes"
        );
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    fault.await?
}

/// Lose the public acknowledgement only after the real gateway completed Submit.
/// Recovery uses the persisted request at another ingress, not a mutation retry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_write_ack_recovers_original_decision_through_other_gateway() -> anyhow::Result<()> {
    let (coordinator, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let directory = tempfile::tempdir()?;
    let config = json!({"binding":binding(),"coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},"members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},{"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]});
    let config_path = directory.path().join("service.json");
    fs::write(&config_path, serde_json::to_vec(&config)?)?;
    let mut owner =
        ServiceProcess::start(&config_path, directory.path().join("owner.stdout")).await?;
    let mut other =
        ServiceProcess::start(&config_path, directory.path().join("other.stdout")).await?;
    assert_ne!(owner.child.id(), other.child.id());
    let original = vertex(1, 7, "1");

    let (status, discarded_ack) = submit_without_ack(owner.address, &original).await?;
    assert_eq!(status, 200, "{discarded_ack}");
    assert_eq!(
        discarded_ack["result"]["status"],
        json!({"type":"committed","ordinal":"1","visible":true})
    );
    owner.graceful_stop().await?;

    // First recovery action is Status with the original ID AND exact command.
    let (status, recovered) =
        post(other.address, "/preview1/writes:status", original.clone()).await?;
    assert_eq!(status, 200, "{recovered}");
    assert_eq!(recovered, discarded_ack);
    assert_eq!(recovered["result"]["external_id"], original["external_id"]);

    // Only after establishing the outcome do we deliberately exercise explicit
    // same-command replay. It must retain the decision, not advance logical V.
    let (status, replay) = post(other.address, "/preview1/writes:submit", original).await?;
    assert_eq!(status, 200, "{replay}");
    assert_eq!(replay, recovered);
    let changed = vertex(1, 7, "2");
    for route in ["/preview1/writes:status", "/preview1/writes:submit"] {
        let (status, rejected) = post(other.address, route, changed.clone()).await?;
        assert_eq!(status, 409, "{rejected}");
        assert_eq!(rejected["error"]["code"], "identity_mismatch");
    }
    let (status, opened) = post(other.address, "/preview1/queries:open", json!({"read":{"type":"minimum","version":"1"},"ttl_millis":60000,"query":{"partition":7,"text":"g.V(1,2).path()"},"page_size":10})).await?;
    assert_eq!(status, 200, "{opened}");
    assert_eq!(opened["result"]["session"]["version"], "1");
    assert_eq!(opened["result"]["page"]["total"], 1);
    assert_eq!(opened["result"]["page"]["offset"], 0);
    assert_eq!(opened["result"]["page"]["completeness"], "unverified");
    assert_eq!(
        opened["result"]["page"]["rows"],
        json!([{"type":"path","elements":[{"type":"vertex","partition":7,"id":"1"}]}])
    );
    assert!(opened["result"]["page"]["next"].is_null());
    other.graceful_stop().await?;
    Ok(())
}

/// Model one source stream mapped exclusively to one managed vertex. Its
/// source offset is an ordinary guarded property, independent of the graph ordinal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conditional_source_delta_retry_after_ack_loss_and_gateway_restart() -> anyhow::Result<()> {
    let (coordinator, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let directory = tempfile::tempdir()?;
    let config = json!({"binding":binding(),"coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},"members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},{"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]});
    let config_path = directory.path().join("service.json");
    fs::write(&config_path, serde_json::to_vec(&config)?)?;
    let mut owner =
        ServiceProcess::start(&config_path, directory.path().join("before.stdout")).await?;
    let mut seed = vertex(1, 7, "1");
    seed["mutation"]["vertex"]["properties"] =
        json!({"label_value":{"type":"text","value":"seed"}});
    let (status, body) = post(owner.address, "/preview1/writes:submit", seed).await?;
    assert_eq!(status, 200, "{body}");

    let integer = |offset: u64| json!({"type":"integer","value":offset.to_string()});
    let delta = |id: u8, previous: Option<u64>, next: u64, value: &str| {
        let predecessor = match previous {
            Some(offset) => json!({"type":"value","value":integer(offset)}),
            None => json!({"type":"missing"}),
        };
        json!({"external_id":format!("{id:02x}").repeat(16),"mutation":{
            "type":"patch_vertex_if","vertex":{"partition":7,"id":"1"},
            "conditions":{"source_offset":predecessor},
            "patch":{"set":{"source_offset":integer(next),"label_value":{"type":"text","value":value}},"remove":[]}
        }})
    };
    let first = delta(2, None, 17, "first");
    let (status, discarded) = submit_without_ack(owner.address, &first).await?;
    assert_eq!(status, 200, "{discarded}");
    assert_eq!(
        discarded["result"]["status"],
        json!({"type":"committed","ordinal":"2","visible":true})
    );
    owner.graceful_stop().await?;
    let mut replacement =
        ServiceProcess::start(&config_path, directory.path().join("after.stdout")).await?;
    let address = replacement.address;

    // The recovering client has only its original ID and mutation. A later
    // source event commits before the old request is explicitly resubmitted.
    let (status, receipt) = post(address, "/preview1/writes:status", first.clone()).await?;
    assert_eq!(status, 200, "{receipt}");
    assert_eq!(receipt["result"]["external_id"], first["external_id"]);
    let transaction = receipt["result"]["transaction_id"]
        .as_str()
        .expect("a committed mutation has a transaction ID");
    assert_eq!(transaction.len(), 32);
    assert!(transaction
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
    assert_eq!(receipt, discarded);
    let (status, advanced) = post(
        address,
        "/preview1/writes:submit",
        delta(3, Some(17), 41, "second"),
    )
    .await?;
    assert_eq!(status, 200, "{advanced}");
    assert_eq!(
        advanced["result"]["status"],
        json!({"type":"committed","ordinal":"3","visible":true})
    );
    let (status, duplicate) = post(address, "/preview1/writes:submit", first).await?;
    assert_eq!(status, 200, "{duplicate}");
    assert_eq!(duplicate, receipt);

    let conflicting = delta(2, None, 17, "conflicting");
    for route in ["/preview1/writes:status", "/preview1/writes:submit"] {
        let (status, error) = post(address, route, conflicting.clone()).await?;
        assert_eq!(
            (status, &error["error"]["code"]),
            (409, &json!("identity_mismatch"))
        );
    }
    for rejected in [
        delta(4, None, 50, "missing"),
        delta(5, Some(17), 60, "stale"),
    ] {
        let (status, error) = post(address, "/preview1/writes:submit", rejected.clone()).await?;
        assert_eq!(
            (status, &error["error"]["code"]),
            (409, &json!("precondition_failed"))
        );
        let (status, lookup) = post(address, "/preview1/writes:status", rejected).await?;
        assert_eq!(status, 200, "{lookup}");
        assert_eq!(lookup["result"]["status"], json!({"type":"absent"}));
    }

    // The public fixed-session Traverse entry point supports selected valueMap.
    // Read payload and source cursor together at every committed graph version.
    let mut fixed = pb::fixed_session_service_client::FixedSessionServiceClient::new(
        grpc_channel(replacement.grpc).await?,
    );
    for (version, expected_v, offset, value) in [
        (Some(1), 1, None, "seed"),
        (Some(2), 2, Some(17), "first"),
        (None, 3, Some(41), "second"),
    ] {
        let session = fixed
            .open(pb::FixedOpenRequest {
                context: context(),
                version,
                ttl_millis: 60_000,
            })
            .await?
            .into_inner()
            .session
            .unwrap();
        assert_eq!(session.version, expected_v);
        let response = fixed
            .traverse(fixed_request(
                &session,
                "g.V(1).valueMap('label_value','source_offset')",
            ))
            .await?
            .into_inner();
        assert_eq!(response.session.as_ref(), Some(&session));
        let property = |key: &str, kind| pb::SelectedProperty {
            key: key.into(),
            values: vec![pb::Scalar { kind: Some(kind) }],
        };
        let mut properties = vec![property(
            "label_value",
            pb::scalar::Kind::Text(value.into()),
        )];
        if let Some(offset) = offset {
            properties.push(property("source_offset", pb::scalar::Kind::Integer(offset)));
        }
        let expected = pb::PropertyMap {
            source: Some(pb::QualifiedElement {
                kind: Some(pb::qualified_element::Kind::Vertex(pb::Entity {
                    partition: 7,
                    id: 1,
                })),
            }),
            properties,
        };
        assert_eq!(
            response.data.unwrap().rows,
            vec![pb::Row {
                kind: Some(pb::row::Kind::PropertyMap(expected))
            }]
        );
        fixed
            .close(pb::FixedCloseRequest {
                context: context(),
                session: Some(session),
            })
            .await?;
    }
    replacement.graceful_stop().await?;
    Ok(())
}

/// Both gateways share the write authority. One routes shard 8 reads to a
/// live node of the configured identity that has only applied version zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_uncertified_graph_cannot_serve_a_newer_version() -> anyhow::Result<()> {
    // Let each startup finish so a sibling error cannot cancel child cleanup.
    let (coordinator, a, b, stale_b) = tokio::join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true),
        NodeProcess::start(8, true),
    );
    let (coordinator, a, b, stale_b) = (coordinator?, a?, b?, stale_b?);
    let directory = tempfile::tempdir()?;
    let start = |name: &str, graph_endpoint| {
        let config_path = directory.path().join(format!("{name}.json"));
        let stdout = directory.path().join(format!("{name}.stdout"));
        let config = json!({
            "binding": binding(),
            "coordinator": {"endpoint": coordinator.ready.control, "identity": identity(9)},
            "members": [
                {"endpoint": a.ready.control, "identity": identity(7), "graph_endpoint": a.ready.graph},
                {"endpoint": b.ready.control, "identity": identity(8), "graph_endpoint": graph_endpoint}
            ]
        });
        async move {
            fs::write(&config_path, serde_json::to_vec(&config)?)?;
            ServiceProcess::start(&config_path, stdout).await
        }
    };
    let (good, stale) = tokio::join!(
        start("good", b.ready.graph),
        start("stale", stale_b.ready.graph),
    );
    let (mut good, mut stale) = (good?, stale?);
    let (status, body) = post(stale.address, "/preview1/readiness", json!({})).await?;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["version"], 0);

    let (status, body) = post(good.address, "/preview1/writes:submit", vertex(1, 8, "42")).await?;
    assert_eq!(status, 200, "{body}");
    let (status, body) = post(good.address, "/preview1/readiness", json!({})).await?;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["version"], 1);
    let open = |version| {
        json!({
            "read": {"type":"exact", "version":version},
            "ttl_millis":60000, "query":{"partition":8, "text":"g.V(42).path()"}, "page_size":1
        })
    };
    let query = "/preview1/queries:open";
    let (status, body) = post(good.address, query, open("1")).await?;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["result"]["session"]["version"], "1");
    assert_eq!(
        body["result"]["page"]["rows"],
        json!([
            {"type":"path","elements":[{"type":"vertex","partition":8,"id":"42"}]}
        ])
    );

    // post bounds the entire exchange; an elapsed deadline or a transport
    // failure is a test failure, not a successful application rejection.
    for (path, request) in [("/preview1/readiness", json!({})), (query, open("1"))] {
        let (status, body) = post(stale.address, path, request).await?;
        assert_eq!(status, 503, "{path}: {body}");
        assert_eq!(
            body["error"]["code"], "rejected_outcome_uncertain",
            "{path}: {body}"
        );
        assert!(body.get("result").is_none(), "{body}");
    }

    let (status, body) = post(stale.address, query, open("0")).await?;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["result"]["session"]["version"], "0");
    assert_eq!(body["result"]["page"]["rows"], json!([]));
    good.graceful_stop().await?;
    stale.graceful_stop().await?;
    Ok(())
}

fn call_identity(nonce: u8) -> pb::CallIdentity {
    pb::CallIdentity {
        request_id: vec![nonce; 16],
        binding: Some(pb::Binding {
            authority_shard: 9,
            authority_mode: vec![9; 16],
            coordinator_shard: 9,
            coordinator_epoch: 1,
            members: [7, 8]
                .map(|shard| pb::BindingMember {
                    shard,
                    epoch: 1,
                    mode: vec![shard as u8; 16],
                })
                .to_vec(),
            capacity_profile: pb::CapacityProfile::LegacyCountV1 as i32,
            mapping: pb::Mapping::PartitionEqualsShardV1 as i32,
        }),
    }
}

/// The control listener being alive is insufficient: acquisition also needs
/// every separately configured graph-query listener and its retained proof.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fixed_readiness_observes_graph_listener_failure() -> anyhow::Result<()> {
    let (coordinator, a, mut b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let directory = tempfile::tempdir()?;
    let config = json!({"binding":binding(),"coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},"members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},{"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]});
    let config_path = directory.path().join("readiness.json");
    fs::write(&config_path, serde_json::to_vec(&config)?)?;
    let mut service =
        ServiceProcess::start(&config_path, directory.path().join("readiness.stdout")).await?;
    let mut rpc = pb::readiness_service_client::ReadinessServiceClient::new(
        grpc_channel(service.grpc).await?,
    );
    let check = || pb::ReadinessRequest { context: context() };
    for version in 0..=1 {
        let (status, body) = post(service.address, "/preview1/readiness", json!({})).await?;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["state"], "fixed_session_read_captured");
        assert_eq!(body["version"], version);
        assert_eq!(body["profile"], "parity2_mib_v1");
        assert_eq!(body["restore_supported"], false);
        assert_eq!(body["production_ready"], false);
        let observed = rpc.check(check()).await?.into_inner();
        assert_eq!(observed.version, version);
        assert!(observed.identity.is_none());
        if version == 0 {
            let (status, body) = post(
                service.address,
                "/preview1/writes:submit",
                vertex(1, 7, "1"),
            )
            .await?;
            assert_eq!(status, 200, "{body}");
        }
    }
    let (status, _) = post(
        service.address,
        "/preview1/readiness",
        json!({"query":"g.V()"}),
    )
    .await?;
    assert_eq!(status, 400, "readiness must not accept a query");
    for invalid in [json!([]), json!(null), json!(true), json!("{}")] {
        let (status, body) = post(service.address, "/preview1/readiness", invalid.clone()).await?;
        assert_eq!(status, 400, "non-object readiness body {invalid}: {body}");
    }

    let expected_identity = call_identity(42);
    let identified = pb::ReadinessRequest {
        context: Some(pb::Context {
            version: 2,
            timeout_millis: 15_000,
            identity: Some(expected_identity.clone()),
        }),
    };
    let response = rpc.check(identified.clone()).await?.into_inner();
    assert_eq!(response.version, 1);
    assert_eq!(response.identity, Some(expected_identity));
    let mut mismatched = identified;
    mismatched
        .context
        .as_mut()
        .unwrap()
        .identity
        .as_mut()
        .unwrap()
        .binding
        .as_mut()
        .unwrap()
        .coordinator_epoch += 1;
    let error = rpc.check(mismatched).await.unwrap_err();
    assert_reason(&error, pb::error_detail::Reason::IdentityMismatch);

    fs::write(b._directory.path().join("stop-graph"), b"stop")?;
    tokio::time::timeout(BUDGET, async {
        loop {
            anyhow::ensure!(
                b.child.try_wait()?.is_none(),
                "node exited instead of just stopping graph listeners"
            );
            if b._directory.path().join("graph-stopped").exists() {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    // The previously committed write remains discoverable through control.
    let (status, body) = post(
        service.address,
        "/preview1/writes:status",
        vertex(1, 7, "1"),
    )
    .await?;
    assert_eq!(status, 200, "control path must remain usable: {body}");
    let (status, body) = post(service.address, "/preview1/readiness", json!({})).await?;
    assert_ne!(
        status, 200,
        "dead graph listener was reported ready: {body}"
    );
    assert!(body.get("error").is_some(), "{body}");
    let failed = rpc.check(check()).await.unwrap_err();
    assert_ne!(failed.code(), tonic::Code::Ok);
    service.graceful_stop().await?;
    Ok(())
}

/// Send real fetch headers, holding the body until the other gateway has
/// served its fresh view. Hyper decodes the owner's streamed page response.
#[cfg(unix)]
async fn held_owner_fetch(
    address: SocketAddr,
    fetch: &Value,
    admitted: Arc<tokio::sync::Notify>,
    release: tokio::sync::oneshot::Receiver<()>,
    expected_status: u16,
) -> anyhow::Result<Value> {
    let payload = serde_json::to_vec(fetch)?;
    let len = payload.len();
    let body = Body::from_stream(futures::stream::once(async move {
        release.await.map(|()| payload)
    }));
    let mut request = axum::http::Request::post("/preview1/queries:fetch")
        .header("host", "localhost")
        .header("content-type", "application/json")
        .header("content-length", len)
        .header("expect", "100-continue")
        .header("connection", "close")
        .body(body)?;
    hyper::ext::on_informational(&mut request, move |response| {
        if response.status() == axum::http::StatusCode::CONTINUE {
            admitted.notify_one();
        }
    });
    let socket = tokio::net::TcpStream::connect(address).await?;
    let (mut client, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket)).await?;
    let read = async {
        let response = client.send_request(request).await?;
        assert_eq!(response.status(), expected_status);
        let bytes = to_bytes(Body::new(response.into_body()), 1024 * 1024).await?;
        Ok::<Value, anyhow::Error>(serde_json::from_slice(&bytes)?)
    };
    let (page, ()) = tokio::try_join!(read, async { Ok(connection.await?) })?;
    Ok(page)
}

/// A real HTTP/1 100-continue exchange is a barrier: the service has entered
/// the request handler and polled its body before the termination signal.
#[cfg(unix)]
async fn admitted_partial_probe(address: SocketAddr) -> anyhow::Result<tokio::net::TcpStream> {
    admitted_partial_probe_with_timeout(address, 15000).await
}
#[cfg(unix)]
async fn admitted_partial_probe_with_timeout(
    address: SocketAddr,
    timeout_ms: u64,
) -> anyhow::Result<tokio::net::TcpStream> {
    admitted_post(address, "/preview1/readiness", 2, timeout_ms).await
}

#[cfg(unix)]
async fn admitted_post(
    address: SocketAddr,
    path: &str,
    content_len: usize,
    timeout_ms: u64,
) -> anyhow::Result<tokio::net::TcpStream> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut socket = tokio::net::TcpStream::connect(address).await?;
    socket.write_all(format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {content_len}\r\nExpect: 100-continue\r\nConnection: close\r\nx-velagraph-timeout-ms: {timeout_ms}\r\n\r\n").as_bytes()).await?;
    let mut interim = Vec::new();
    tokio::time::timeout(BUDGET, async {
        while !interim.ends_with(b"\r\n\r\n") {
            anyhow::ensure!(interim.len() < 4096, "unexpected interim response");
            interim.push(socket.read_u8().await?);
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert_eq!(interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    Ok(socket)
}

#[cfg(unix)]
async fn wait_ingress_closed(http: SocketAddr, grpc: SocketAddr) -> anyhow::Result<()> {
    tokio::time::timeout(BUDGET, async {
        loop {
            let http_closed = tokio::net::TcpStream::connect(http).await.is_err();
            let grpc_closed = tokio::net::TcpStream::connect(grpc).await.is_err();
            if http_closed && grpc_closed {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}

/// SIGTERM stops both ingress listeners while an admitted request finishes;
/// a body that never arrives cannot hold process removal past the drain budget.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn process_drain_finishes_admitted_request_and_bounds_stalled_body() -> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (coordinator, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let directory = tempfile::tempdir()?;
    let config = json!({"binding":binding(),"coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},"members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},{"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]});
    let config_path = directory.path().join("drain.json");
    fs::write(&config_path, serde_json::to_vec(&config)?)?;
    let mut other =
        ServiceProcess::start(&config_path, directory.path().join("drain-other.stdout")).await?;
    let mut owner = ServiceProcess::start_with_drain(
        &config_path,
        directory.path().join("drain-owner.stdout"),
        5000,
    )
    .await?;
    let mut admitted = admitted_partial_probe(owner.address).await?;
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(owner.child.id() as i32).context("owner pid")?,
        rustix::process::Signal::TERM,
    )?;
    // Do not release the admitted request until both listeners have actually
    // stopped accepting. This is not a sleep-based guess about signal delivery.
    wait_ingress_closed(owner.address, owner.grpc).await?;
    assert!(
        owner.child.try_wait()?.is_none(),
        "admitted request was aborted at drain start"
    );
    admitted.write_all(b"{}").await?;
    let mut response = Vec::new();
    tokio::time::timeout(BUDGET, admitted.read_to_end(&mut response)).await??;
    let split = response
        .windows(4)
        .position(|s| s == b"\r\n\r\n")
        .context("response headers")?
        + 4;
    assert!(
        response.starts_with(b"HTTP/1.1 200 OK\r\n"),
        "{}",
        String::from_utf8_lossy(&response)
    );
    let body: Value = serde_json::from_slice(&response[split..])?;
    assert_eq!(
        body,
        json!({"state":"fixed_session_read_captured","version":0,"profile":"parity2_mib_v1","restore_supported":false,"production_ready":false})
    );
    // Wait for the already signalled owner; do not send TERM a second time.
    tokio::time::timeout(BUDGET, async {
        loop {
            if let Some(status) = owner.child.try_wait()? {
                anyhow::ensure!(status.success(), "drained owner failed: {status}");
                return Ok::<_, anyhow::Error>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    let (status, live) = post(other.address, "/preview1/readiness", json!({})).await?;
    assert_eq!(status, 200, "other ingress must survive removal: {live}");

    let mut stalled = ServiceProcess::start_with_drain(
        &config_path,
        directory.path().join("drain-stalled.stdout"),
        100,
    )
    .await?;
    let _unfinished = admitted_partial_probe(stalled.address).await?;
    let started = std::time::Instant::now();
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(stalled.child.id() as i32).context("stalled pid")?,
        rustix::process::Signal::TERM,
    )?;
    // A generous process/scheduler margin, still well below the 15s request
    // timeout. The configured 100ms budget is not asserted as a real-time SLA.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(status) = stalled.child.try_wait()? {
                anyhow::ensure!(status.success(), "stalled drain failed: {status}");
                return Ok::<_, anyhow::Error>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .context("stalled request outlived bounded process drain")??;
    assert!(started.elapsed() < Duration::from_secs(5));

    // The grace period cannot extend a shorter original caller deadline.
    let mut short = ServiceProcess::start_with_drain(
        &config_path,
        directory.path().join("drain-short.stdout"),
        5000,
    )
    .await?;
    let _short_body = admitted_partial_probe_with_timeout(short.address, 1000).await?;
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(short.child.id() as i32).context("short pid")?,
        rustix::process::Signal::TERM,
    )?;
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if let Some(status) = short.child.try_wait()? {
                anyhow::ensure!(status.success(), "short-deadline drain failed: {status}");
                return Ok::<_, anyhow::Error>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .context("drain extended original caller deadline")??;
    other.graceful_stop().await?;
    Ok(())
}

/// Public HTTP/gRPC cross-process admission with a three-voter coordinator.
/// Raft peers share the node child process; DropPolicy is a test partition,
/// NOT evidence of independent-host or independent-voter-process availability.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_interfaces_fail_closed_without_coordinator_quorum_and_recover() -> anyhow::Result<()>
{
    let (mut coordinator, a, b) = tokio::try_join!(
        NodeProcess::start_with_quorum(9, true, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let directory = tempfile::tempdir()?;
    let config = json!({"binding":binding(),"coordinator":{"endpoint":coordinator.ready.control,"identity":identity(9)},"members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},{"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}]});
    let config_path = directory.path().join("quorum.json");
    fs::write(&config_path, serde_json::to_vec(&config)?)?;
    let mut service =
        ServiceProcess::start(&config_path, directory.path().join("service.stdout")).await?;
    let original = vertex(71, 7, "1");
    let (status, baseline) =
        post(service.address, "/preview1/writes:submit", original.clone()).await?;
    assert_eq!(status, 200, "{baseline}");
    let query = json!({"read":{"type":"minimum","version":"1"},"ttl_millis":60000,"query":{"partition":7,"text":"g.V(1,2,3).path()"},"page_size":10});
    let (status, before) = post(service.address, "/preview1/queries:open", query.clone()).await?;
    assert_eq!(status, 200, "{before}");
    assert_eq!(before["result"]["page"]["total"], 1);

    fs::write(
        coordinator._directory.path().join("isolate-quorum"),
        b"isolate",
    )?;
    tokio::time::timeout(BUDGET, async {
        while !coordinator
            ._directory
            .path()
            .join("quorum-isolated")
            .exists()
        {
            anyhow::ensure!(
                coordinator.child.try_wait()?.is_none(),
                "coordinator process exited"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    // No client/server budget is raised. The same ordinary public requests must
    // not turn an absent majority into a successful latest read or write ACK.
    let (status, unavailable) =
        post(service.address, "/preview1/queries:open", query.clone()).await?;
    eprintln!("quorum query HTTP status={status} body={unavailable}");
    assert_eq!(status, 503, "{unavailable}");
    assert_eq!(unavailable["error"]["code"], "outcome_unknown");
    assert!(unavailable.get("error").is_some(), "{unavailable}");
    let mut reads = pb::readiness_service_client::ReadinessServiceClient::new(
        grpc_channel(service.grpc).await?,
    );
    let unavailable_rpc = reads
        .check(pb::ReadinessRequest { context: context() })
        .await
        .unwrap_err();
    assert_reason(&unavailable_rpc, pb::error_detail::Reason::OutcomeUnknown);
    let channel = grpc_channel(service.grpc).await?;
    let mut grpc_queries = pb::query_service_client::QueryServiceClient::new(channel.clone());
    let grpc_open = pb::OpenRequest {
        context: context(),
        profile: None,
        read: Some(pb::ReadSelector {
            kind: Some(pb::read_selector::Kind::Minimum(1)),
        }),
        ttl_millis: 60_000,
        query: Some(pb::Query {
            partition: 7,
            text: "g.V(1,2,3).path()".into(),
        }),
        page_size: 10,
    };
    let query_error = grpc_queries.open(grpc_open.clone()).await.unwrap_err();
    assert_reason(&query_error, pb::error_detail::Reason::OutcomeUnknown);
    let mut grpc_writes = pb::write_service_client::WriteServiceClient::new(channel);
    let write_rpc = pb::WriteRequest {
        context: context(),
        external_id: vec![73; 16],
        mutation: Some(pb::Mutation {
            kind: Some(pb::mutation::Kind::CreateVertex(pb::CreateVertex {
                partition: 7,
                vertex: Some(pb::Vertex {
                    id: 3,
                    labels: vec!["person".into()],
                    properties: Vec::new(),
                }),
            })),
        }),
    };
    let rpc_failed = grpc_writes.submit(write_rpc).await;
    assert_reason(
        &rpc_failed.unwrap_err(),
        pb::error_detail::Reason::OutcomeUnknown,
    );
    let uncertain = vertex(72, 7, "2");
    let (write_status, write_response) = post(
        service.address,
        "/preview1/writes:submit",
        uncertain.clone(),
    )
    .await?;
    eprintln!("quorum write HTTP status={write_status} body={write_response}");
    assert_eq!(write_status, 503, "{write_response}");
    assert_eq!(write_response["error"]["code"], "outcome_unknown");
    anyhow::ensure!(
        coordinator.child.try_wait()?.is_none(),
        "partition test killed coordinator process"
    );

    fs::write(coordinator._directory.path().join("heal-quorum"), b"heal")?;
    tokio::time::timeout(BUDGET, async {
        while !coordinator._directory.path().join("quorum-healed").exists() {
            anyhow::ensure!(
                coordinator.child.try_wait()?.is_none(),
                "coordinator process exited during recovery"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    let (status, retained) = post(service.address, "/preview1/writes:status", original).await?;
    assert_eq!(status, 200, "{retained}");
    assert_eq!(retained, baseline, "previous committed decision changed");
    // Determine the uncertain original-ID outcome before a deliberate exact-ID
    // replay. Never infer an abort or silently issue a replacement transaction.
    let (status, outcome) = post(
        service.address,
        "/preview1/writes:status",
        uncertain.clone(),
    )
    .await?;
    assert_eq!(status, 200, "{outcome}");
    assert!(
        matches!(
            outcome["result"]["status"]["type"].as_str(),
            Some("absent" | "pending" | "committed")
        ),
        "unexpected original-ID outcome: {outcome}"
    );
    assert_eq!(outcome["result"]["external_id"], uncertain["external_id"]);
    let (status, recovered) = post(
        service.address,
        "/preview1/writes:submit",
        uncertain.clone(),
    )
    .await?;
    assert_eq!(status, 200, "{recovered}");
    assert_eq!(
        recovered["result"]["status"],
        json!({"type":"committed","ordinal":"2","visible":true})
    );
    let (status, replayed) = post(service.address, "/preview1/writes:submit", uncertain).await?;
    assert_eq!(status, 200, "{replayed}");
    assert_eq!(replayed, recovered);
    let rpc_uncertain = vertex(73, 7, "3");
    let (status, outcome) = post(
        service.address,
        "/preview1/writes:status",
        rpc_uncertain.clone(),
    )
    .await?;
    assert_eq!(status, 200, "{outcome}");
    assert!(
        matches!(
            outcome["result"]["status"]["type"].as_str(),
            Some("absent" | "pending" | "committed")
        ),
        "unexpected original-ID outcome: {outcome}"
    );
    let (status, rpc_recovered) = post(
        service.address,
        "/preview1/writes:submit",
        rpc_uncertain.clone(),
    )
    .await?;
    assert_eq!(status, 200, "{rpc_recovered}");
    assert_eq!(
        rpc_recovered["result"]["status"],
        json!({"type":"committed","ordinal":"3","visible":true})
    );
    let (status, rpc_replayed) =
        post(service.address, "/preview1/writes:submit", rpc_uncertain).await?;
    assert_eq!(status, 200, "{rpc_replayed}");
    assert_eq!(
        rpc_replayed, rpc_recovered,
        "gRPC original ID must retain its one decision"
    );
    let (status, complete) = post(service.address, "/preview1/queries:open", query).await?;
    assert_eq!(status, 200, "{complete}");
    assert_eq!(complete["result"]["session"]["version"], "3");
    assert_eq!(complete["result"]["page"]["total"], 3);
    assert_eq!(
        complete["result"]["page"]["rows"],
        json!([
            {"type":"path","elements":[{"type":"vertex","partition":7,"id":"1"}]},
            {"type":"path","elements":[{"type":"vertex","partition":7,"id":"2"}]},
            {"type":"path","elements":[{"type":"vertex","partition":7,"id":"3"}]}
        ])
    );
    assert!(complete["result"]["page"]["next"].is_null());
    let (status, old_page) = post(service.address, "/preview1/queries:fetch", json!({
        "session": before["result"]["session"], "query": {"partition":7,"text":"g.V(1,2,3).path()"}, "cursor":null,"page_size":10
    })).await?;
    assert_eq!(status, 200, "{old_page}");
    assert_eq!(old_page["result"]["session"], before["result"]["session"]);
    assert_eq!(
        old_page["result"]["page"], before["result"]["page"],
        "admitted old-V result changed after quorum loss/recovery"
    );
    let grpc_recovered = grpc_queries.open(grpc_open).await?.into_inner();
    assert_eq!(grpc_recovered.session.unwrap().version, 3);
    let grpc_page = grpc_recovered.page.unwrap();
    assert_eq!(grpc_page.total, 3);
    assert_eq!(
        grpc_page.rows,
        (1..=3)
            .map(|id| pb::Row {
                kind: Some(pb::row::Kind::Path(pb::Path {
                    elements: vec![pb::QualifiedElement {
                        kind: Some(pb::qualified_element::Kind::Vertex(pb::Entity {
                            partition: 7,
                            id
                        }))
                    }]
                }))
            })
            .collect::<Vec<_>>()
    );
    assert!(grpc_page.next.is_none());
    reads
        .check(pb::ReadinessRequest { context: context() })
        .await?;
    service.graceful_stop().await?;
    Ok(())
}

#[path = "public_service_process/restore_admission.rs"]
mod restore_admission;
