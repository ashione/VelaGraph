//! Real socket Raft RPC regressions. The process test also uses this transport.
use d2_raft::{
    raft_grpc::{wire, GrpcNetworkFactory},
    LogCommand, TcpNode, TcpNodeConfig,
};
use openraft::{
    network::{RPCOption, RaftNetwork, RaftNetworkFactory},
    raft::InstallSnapshotRequest,
    storage::RaftSnapshotBuilder,
    BasicNode, Vote,
};
use std::{
    collections::BTreeMap,
    ops::Range,
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};
async fn node(id: u64, path: &std::path::Path) -> anyhow::Result<TcpNode> {
    TcpNode::start(TcpNodeConfig {
        id,
        raft_addr: "127.0.0.1:0".into(),
        control_addr: "127.0.0.1:0".into(),
        data_dir: path.into(),
    })
    .await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_chunks_preserve_offset_mismatch_and_install() -> anyhow::Result<()> {
    timeout(Duration::from_secs(20), async {
        let a = tempfile::tempdir()?;
        let b = tempfile::tempdir()?;
        let source = node(1, a.path()).await?;
        let target = node(2, b.path()).await?;
        source
            .bootstrap(BTreeMap::from([(1, source.raft_addr.clone())]))
            .await?;
        while source.raft.ensure_linearizable().await.is_err() {
            sleep(Duration::from_millis(10)).await;
        }
        source
            .raft
            .client_write(LogCommand::put(b"key", vec![0, 255, 42]))
            .await?;
        let image = source.state_machine.clone().build_snapshot().await?;
        let data = image.snapshot.get_ref();
        let split = data.len() / 2;
        let mut client = GrpcNetworkFactory
            .new_client(2, &BasicNode::new(&target.raft_addr))
            .await;
        let request = InstallSnapshotRequest {
            vote: Vote::new_committed(9, 1),
            meta: image.meta.clone(),
            offset: 0,
            data: data[..split].to_vec(),
            done: false,
        };
        client
            .install_snapshot(request, RPCOption::new(Duration::from_secs(3)))
            .await?;
        let mut wrong_meta = image.meta.clone();
        wrong_meta.snapshot_id.push_str("-wrong-stream");
        let wrong = InstallSnapshotRequest {
            vote: Vote::new_committed(9, 1),
            meta: wrong_meta,
            offset: split as u64,
            data: data[split..].to_vec(),
            done: true,
        };
        let error = client
            .install_snapshot(wrong, RPCOption::new(Duration::from_secs(3)))
            .await
            .unwrap_err();
        assert!(
            matches!(error, openraft::error::RPCError::RemoteError(_)),
            "{error:?}"
        );
        let installed = image.meta.last_log_id;
        let request = InstallSnapshotRequest {
            vote: Vote::new_committed(9, 1),
            meta: image.meta,
            offset: split as u64,
            data: data[split..].to_vec(),
            done: true,
        };
        let start = std::time::Instant::now();
        client
            .install_snapshot(request, RPCOption::new(Duration::from_millis(200)))
            .await?;
        eprintln!("tiny snapshot final RPC ACK in {:?}", start.elapsed());
        assert_eq!(
            target.state_machine.get_raw(b"key").await,
            Some(vec![0, 255, 42])
        );
        source.shutdown().await;
        target.shutdown().await;
        let reopened = node(2, b.path()).await?;
        assert_eq!(reopened.state_machine.applied().await, installed);
        assert_eq!(
            reopened.state_machine.get_raw(b"key").await,
            Some(vec![0, 255, 42])
        );
        reopened.shutdown().await;
        anyhow::Ok(())
    })
    .await?
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn version_and_target_are_checked_before_raft() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let node = node(2, dir.path()).await?;
    let mut client =
        wire::raft_service_client::RaftServiceClient::connect(format!("http://{}", node.raft_addr))
            .await?;
    let request = wire::VoteRequest {
        version: 1,
        target: 2,
        vote: Some(wire::Vote {
            term: 1,
            node: 1,
            committed: false,
        }),
        last_log: None,
    };
    let mut wrong = request;
    wrong.version = 2;
    assert_eq!(
        client.vote(wrong).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    let mut wrong = request;
    wrong.target = 3;
    assert_eq!(
        client.vote(wrong).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert!(client.vote(request).await?.into_inner().granted);
    node.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_indivisible_legacy_batch_is_received_and_applied() -> anyhow::Result<()> {
    timeout(Duration::from_secs(10), async {
        use openraft::{
            raft::AppendEntriesRequest, CommittedLeaderId, Entry, EntryPayload, LogId, Membership,
        };
        let dir = tempfile::tempdir()?;
        let target = node(2, dir.path()).await?;
        let command = LogCommand::TxnBatch(vec![d2_raft::WriteOp::delete(b"k"); 131_072]);
        assert!(serde_json::to_vec(&command)?.len() < 64 * 1024 * 1024);
        let mut client = GrpcNetworkFactory
            .new_client(2, &BasicNode::new(&target.raft_addr))
            .await;
        let first = LogId::new(CommittedLeaderId::new(9, 1), 0);
        let last = LogId::new(CommittedLeaderId::new(9, 1), 1);
        let entries = vec![
            Entry {
                log_id: first,
                payload: EntryPayload::Membership(Membership::new(
                    vec![std::collections::BTreeSet::from([1, 2])],
                    BTreeMap::from([
                        (1, BasicNode::new("127.0.0.1:1")),
                        (2, BasicNode::new(&target.raft_addr)),
                    ]),
                )),
            },
            Entry {
                log_id: last,
                payload: EntryPayload::Normal(command),
            },
        ];
        // Verify transport capacity independently of the cluster's 100ms heartbeat RPC
        // deadline: do not relax that production setting to make this boundary pass.
        let result = client
            .append_entries(
                AppendEntriesRequest {
                    vote: Vote::new_committed(9, 1),
                    prev_log_id: None,
                    entries,
                    leader_commit: Some(last),
                },
                RPCOption::new(Duration::from_secs(3)),
            )
            .await?;
        assert!(result.is_success());
        while target
            .state_machine
            .applied()
            .await
            .is_none_or(|id| id.index < last.index)
        {
            sleep(Duration::from_millis(10)).await;
        }
        target.shutdown().await;
        anyhow::Ok(())
    })
    .await?
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_http2_window_cannot_hold_raft_admission() -> anyhow::Result<()> {
    use anyhow::Context;
    use prost::Message;
    let started = std::time::Instant::now();
    use tonic::codegen::http;
    let dir = tempfile::tempdir()?;
    let node = node(2, dir.path()).await?;
    let socket = tokio::net::TcpStream::connect(&node.raft_addr).await?;
    let (mut sender, connection) = h2::client::Builder::new()
        .initial_window_size(0)
        .handshake::<_, prost::bytes::Bytes>(socket)
        .await
        .with_context(|| {
            format!(
                "phase=handshake elapsed_us={}",
                started.elapsed().as_micros()
            )
        })?;
    let driver = tokio::spawn(connection);
    let message = wire::VoteRequest {
        version: 1,
        target: 2,
        vote: Some(wire::Vote {
            term: 1,
            node: 1,
            committed: false,
        }),
        last_log: None,
    }
    .encode_to_vec();
    let mut frame = vec![0];
    frame.extend_from_slice(&(message.len() as u32).to_be_bytes());
    frame.extend_from_slice(&message);
    let mut responses = Vec::new();
    for index in 0..4 {
        let request = http::Request::builder()
            .method("POST")
            .uri(format!(
                "http://{}/velagraph.internal.raft.v1.RaftService/Vote",
                node.raft_addr
            ))
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .header("grpc-timeout", "200m")
            .body(())?;
        let (response, mut body) = sender.send_request(request, false).with_context(|| {
            format!(
                "phase=send_request index={index} elapsed_us={}",
                started.elapsed().as_micros()
            )
        })?;
        body.send_data(frame.clone().into(), true)
            .with_context(|| {
                format!(
                    "phase=send_data index={index} elapsed_us={}",
                    started.elapsed().as_micros()
                )
            })?;
        responses.push(response);
    }
    let mut held = Vec::new();
    for (index, r) in responses.into_iter().enumerate() {
        let r = timeout(Duration::from_secs(1), r)
            .await
            .with_context(|| {
                format!(
                    "phase=response_timeout index={index} elapsed_us={}",
                    started.elapsed().as_micros()
                )
            })?
            .with_context(|| {
                format!(
                    "phase=response_h2 index={index} elapsed_us={}",
                    started.elapsed().as_micros()
                )
            })?;
        assert!(r.headers().get("grpc-status").is_none());
        assert!(!r.body().is_end_stream());
        held.push(r);
    }
    let _ = timeout(Duration::from_secs(2), driver).await??;
    let mut client =
        wire::raft_service_client::RaftServiceClient::connect(format!("http://{}", node.raft_addr))
            .await?;
    assert!(
        client
            .vote(wire::VoteRequest {
                version: 1,
                target: 2,
                vote: Some(wire::Vote {
                    term: 2,
                    node: 1,
                    committed: false
                }),
                last_log: None
            })
            .await?
            .into_inner()
            .granted
    );
    drop(held);
    node.shutdown().await;
    Ok(())
}

/// Run optimized to measure the production codec with OpenRaft's unmodified
/// final-install RPC option. All earlier chunks use that same option.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit release-profile snapshot latency probe"]
async fn eight_mib_snapshot_final_ack_and_reopen() -> anyhow::Result<()> {
    timeout(
        Duration::from_secs(20),
        install_eight_mib(2, 0, &tokio::sync::Barrier::new(1)),
    )
    .await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit release-profile concurrent snapshot latency probe"]
async fn concurrent_eight_mib_snapshot_acks_and_purges() -> anyhow::Result<()> {
    let ready = tokio::sync::Barrier::new(2);
    timeout(Duration::from_secs(30), async {
        let (a, b) = tokio::try_join!(
            install_eight_mib(2, 0, &ready),
            install_eight_mib(3, 1, &ready)
        )?;
        let overlap = a
            .end
            .min(b.end)
            .saturating_duration_since(a.start.max(b.start));
        anyhow::ensure!(!overlap.is_zero(), "final RPCs did not overlap");
        eprintln!("final_rpc_overlap_us={}", overlap.as_micros());
        anyhow::Ok(())
    })
    .await?
}

async fn install_eight_mib(
    target_id: u64,
    byte: u8,
    ready: &tokio::sync::Barrier,
) -> anyhow::Result<Range<Instant>> {
    use openraft::storage::{RaftLogStorage, RaftStateMachine};
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
    let a = tempfile::tempdir()?;
    let b = tempfile::tempdir()?;
    let mut source = std::sync::Arc::new(d2_raft::StateMachine::open(a.path())?);
    // Two encoded bytes per single-digit value including the separator.
    let value = vec![byte; 4 * 1024 * 1024];
    let installed = LogId::new(CommittedLeaderId::new(3, 1), 9);
    source
        .apply([Entry {
            log_id: installed,
            payload: EntryPayload::Normal(LogCommand::put("large", &value)),
        }])
        .await?;
    let image = source.build_snapshot().await?;
    let bytes = image.snapshot.into_inner();
    assert!((8 * 1024 * 1024..8 * 1024 * 1024 + 128).contains(&bytes.len()));
    let target = node(target_id, b.path()).await?;
    let mut client = GrpcNetworkFactory
        .new_client(target_id, &BasicNode::new(&target.raft_addr))
        .await;
    let ttl = openraft::Config::default().install_snapshot_timeout();
    assert_eq!(ttl, Duration::from_millis(200));
    let request = |offset: usize, data: &[u8], done| InstallSnapshotRequest {
        vote: Vote::new_committed(9, 1),
        meta: image.meta.clone(),
        offset: offset as u64,
        data: data.to_vec(),
        done,
    };
    let mut chunks = bytes.chunks(512 * 1024);
    let last = chunks.next_back().unwrap();
    let mut offset = 0;
    for chunk in chunks {
        client
            .install_snapshot(request(offset, chunk, false), RPCOption::new(ttl))
            .await?;
        offset += chunk.len();
    }
    let final_request = request(offset, last, true);
    let mut metrics = target.raft.metrics();
    ready.wait().await;
    let start = Instant::now();
    let ack = async {
        let ack = client
            .install_snapshot(final_request, RPCOption::new(ttl))
            .await?;
        assert_eq!(ack.vote, Vote::new_committed(9, 1));
        anyhow::Ok(Instant::now())
    };
    let observe_purge = async {
        metrics.wait_for(|m| m.purged == Some(installed)).await?;
        anyhow::Ok(start.elapsed())
    };
    let (acked, purged) = tokio::try_join!(ack, observe_purge)?;
    assert!(acked - start <= ttl, "final ACK exceeded {ttl:?}");
    eprintln!(
        "target={target_id} snapshot_bytes={} final_ack_us={} purge_observed_us={}",
        bytes.len(),
        (acked - start).as_micros(),
        purged.as_micros()
    );
    // Keep shutdown and cold-open IO outside both targets' measurement windows.
    ready.wait().await;
    assert_eq!(target.state_machine.applied().await, Some(installed));
    target.shutdown().await;
    let mut raw = d2_raft::DurableLogStore::open(b.path().join("raft.db"))?;
    assert_eq!(
        raw.get_log_state().await?.last_purged_log_id,
        Some(installed)
    );
    drop(raw);
    let reopened = node(target_id, b.path()).await?;
    assert_eq!(reopened.state_machine.applied().await, Some(installed));
    assert_eq!(
        reopened.state_machine.get_raw(b"large").await.as_deref(),
        Some(value.as_slice())
    );
    reopened.shutdown().await;
    Ok(start..acked)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timed_out_final_chunk_retains_logs_until_publication_and_allows_retry(
) -> anyhow::Result<()> {
    use openraft::{CommittedLeaderId, LogId, SnapshotMeta};
    let dir = tempfile::tempdir()?;
    let target = node(2, dir.path()).await?;
    let mut client = GrpcNetworkFactory
        .new_client(2, &BasicNode::new(&target.raft_addr))
        .await;
    let meta = SnapshotMeta {
        last_log_id: Some(LogId::new(CommittedLeaderId::new(3, 1), 9)),
        snapshot_id: "retry".into(),
        ..Default::default()
    };
    let vote = Vote::new_committed(9, 1);
    let request = |offset, data: &[u8], done| InstallSnapshotRequest {
        vote,
        meta: meta.clone(),
        offset,
        data: data.to_vec(),
        done,
    };
    let ttl = openraft::Config::default().install_snapshot_timeout();
    client
        .install_snapshot(request(0, b"[", false), RPCOption::new(ttl))
        .await?;
    let pause = target.state_machine.pause_state().await;
    let error = client
        .install_snapshot(request(1, b"]", true), RPCOption::new(ttl))
        .await
        .unwrap_err();
    assert!(
        matches!(error, openraft::error::RPCError::Unreachable(_)),
        "{error:?}"
    );
    // Independent RocksDB handle reads the persisted WAL while publication is held.
    let read_purge = || -> anyhow::Result<Option<LogId<u64>>> {
        let db = rocksdb::DB::open_for_read_only(
            &rocksdb::Options::default(),
            dir.path().join("raft.db"),
            false,
        )?;
        Ok(db
            .get(b"raft/last_purged")?
            .map(|v| serde_json::from_slice(&v))
            .transpose()?)
    };
    assert_eq!(read_purge()?, None);
    drop(pause);
    let ack = client
        .install_snapshot(request(0, b"[]", true), RPCOption::new(ttl))
        .await?;
    assert_eq!(ack.vote, vote);
    assert_eq!(target.state_machine.applied().await, meta.last_log_id);
    assert_eq!(read_purge()?, meta.last_log_id);
    target.shutdown().await;
    Ok(())
}
