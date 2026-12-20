//! Two managed loopback listeners serving distinct native copies of the same publication.
use super::*;
use crate::routing::{
    directory::{GraphGeneration, GraphId},
    projection::{startup::PublishedProjection, ProjectionTarget},
};
use checkpoint_object_store::{
    projection_set::Roster, CreateCapability, Limits, ProjectionCheckpointReader,
    ProjectionCheckpointStore,
};
use object_store::local::LocalFileSystem;
use projection_proto::{
    observe_response::Outcome, projection_service_client::ProjectionServiceClient, Empty,
    ObserveRequest, ProjectionRow,
};
use velagraph::{
    ordered_projection::{
        replay::{Event, Partition, Position, ReplayBuilder, ReplaySource},
        Entry, RowChange, View,
    },
    ExecutionControl,
};

#[derive(Clone)]
pub(super) struct SingleEventLog {
    pub(super) cut: Position,
    pub(super) event: Arc<Mutex<Option<Event>>>,
}
impl ReplaySource for SingleEventLog {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        Ok(vec![self
            .event
            .lock()
            .unwrap()
            .as_ref()
            .map_or(self.cut, |e| e.position)])
    }
    fn next_after(&mut self, after: Position) -> velagraph::Result<Option<Event>> {
        Ok(self
            .event
            .lock()
            .unwrap()
            .as_ref()
            .filter(|e| after.partition == e.position.partition && after.offset == e.previous)
            .cloned())
    }
}

fn row(value: u64) -> RowChange {
    RowChange::Set {
        id: 0,
        entries: vec![Entry {
            id: value,
            from: 0,
            to: 10,
        }],
    }
}

pub(super) async fn test_publication(
    path: &std::path::Path,
) -> anyhow::Result<(PublishedProjection, ProjectionCheckpointReader)> {
    test_publication_at(path, 41, 100).await
}

async fn test_publication_at(
    path: &std::path::Path,
    offset: u64,
    value: u64,
) -> anyhow::Result<(PublishedProjection, ProjectionCheckpointReader)> {
    let ctl = ExecutionControl::new(Default::default(), Duration::from_secs(30))?;
    let part = Partition {
        source: [19; 16],
        pair: 0,
        view: View::First,
    };
    let cut = Position {
        partition: part,
        offset,
    };
    let mut builder = ReplayBuilder::create(&path.join("build"), &[cut], false)?;
    builder.append(part, &[row(value)], &ctl)?;
    builder.finish_partition(part)?;
    let target = ProjectionTarget {
        graph: GraphId(7.try_into()?),
        generation: GraphGeneration(3.try_into()?),
        lineage: builder.lineage()?,
        partition: part,
    };
    let stage = path.join("stage");
    std::fs::create_dir_all(stage.join("accounts"))?;
    builder.checkpoint(&stage.join("accounts/db"))?;
    drop(builder);
    std::fs::create_dir(path.join("bucket"))?;
    let backend = Arc::new(LocalFileSystem::new_with_prefix(path.join("bucket"))?);
    let writer = ProjectionCheckpointStore::new(
        backend.clone(),
        "test".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )?;
    let receipt = writer
        .upload_set(
            &stage,
            "release",
            &Roster::from([("accounts".into(), vec![cut])]),
        )
        .await?;
    let publication = PublishedProjection {
        receipt,
        target: target.clone(),
        member: "accounts".into(),
        baseline_offset: cut.offset,
    };
    let reader = ProjectionCheckpointReader::new(backend, "test".into(), Limits::default())?;
    Ok((publication, reader))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_reads_the_bound_restored_copy_at_its_own_applied_position() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let temp = tempfile::tempdir()?;
    let path = temp.path();
    let (publication, reader) = test_publication(path).await?;
    let target = &publication.target;
    let cut = Position {
        partition: target.partition,
        offset: publication.baseline_offset,
    };
    let ctl = ExecutionControl::new(Default::default(), Duration::from_secs(30))?;
    let log = SingleEventLog {
        cut,
        event: Arc::new(Mutex::new(None)),
    };
    let mut slow = publication
        .restore(&reader, &path.join("slow"), log.clone())
        .await?;
    let slow_binding = slow.admit(&ctl)?.unwrap();
    *log.event.lock().unwrap() = Some(Event {
        previous: 41,
        position: Position { offset: 44, ..cut },
        changes: vec![row(200)],
    });
    let mut fast = publication
        .restore(&reader, &path.join("fast"), log)
        .await?;
    assert!(fast.admit(&ctl)?.is_none());
    assert!(fast.poll(&ctl)?);
    let fast_binding = fast.admit(&ctl)?.unwrap();

    let fixture = Fixture::new().await;
    let gateway = fixture.gateway().await;
    let bind = "127.0.0.1:0".parse()?;
    let budget = Duration::from_secs(5);
    let reads = |binding| GrpcReadServices {
        projection: Some(Arc::new(binding)),
        ..Default::default()
    };
    let slow_service = gateway
        .bind_grpc_with_reads(bind, budget, reads(slow_binding))
        .await?;
    let fast_service = gateway
        .bind_grpc_with_reads(bind, budget, reads(fast_binding))
        .await?;
    let default_service = gateway.bind_grpc(bind, budget).await?;
    let connect = |service: &GrpcService| {
        ProjectionServiceClient::connect(format!("http://{}", service.local_addr()))
    };
    let mut slow_client = connect(&slow_service).await?;
    let mut fast_client = connect(&fast_service).await?;
    let req = ObserveRequest {
        target: Some(target.into()),
        minimum_offset: Some(44),
        time: Some(0),
        row_id: Some(0),
        timeout_millis: 3000,
    };
    let default_status = connect(&default_service)
        .await?
        .observe_point(req.clone())
        .await
        .unwrap_err();
    assert_eq!(default_status.code(), tonic::Code::Unimplemented);
    for wrong in [
        projection_proto::Target {
            generation: 4,
            ..req.target.clone().unwrap()
        },
        projection_proto::Target {
            graph_id: 8,
            ..req.target.clone().unwrap()
        },
        projection_proto::Target {
            lineage: ReplayBuilder::create(&path.join("other"), &[cut], false)?
                .lineage()?
                .as_bytes()
                .into(),
            ..req.target.clone().unwrap()
        },
    ] {
        let status = slow_client
            .observe_point(ObserveRequest {
                target: Some(wrong),
                ..req.clone()
            })
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            decode_grpc_error_detail(&status)?.reason,
            public_proto::error_detail::Reason::IdentityMismatch as i32
        );
    }
    let pending = slow_client.observe_point(req.clone()).await?.into_inner();
    assert_eq!(pending.target, req.target);
    assert_eq!(
        (
            pending.applied_offset,
            pending.partition_version,
            pending.outcome
        ),
        (41, 1, Some(Outcome::Pending(Empty {})))
    );
    let hit = fast_client.observe_point(req.clone()).await?.into_inner();
    assert_eq!(hit.target, req.target);
    assert_eq!(
        (
            hit.applied_offset,
            hit.partition_version,
            hit.outcome.as_ref()
        ),
        (
            44,
            2,
            Some(&Outcome::Present(ProjectionRow { ids: vec![200] }))
        )
    );
    assert!(slow.poll(&ctl)?);
    assert_eq!(
        slow_client.observe_point(req.clone()).await?.into_inner(),
        hit
    );
    let empty = slow_client
        .observe_point(ObserveRequest {
            time: Some(10),
            ..req.clone()
        })
        .await?
        .into_inner();
    assert_eq!(
        empty.outcome,
        Some(Outcome::Present(ProjectionRow { ids: vec![] }))
    );
    let missing = slow_client
        .observe_point(ObserveRequest {
            row_id: Some(1),
            ..req.clone()
        })
        .await?
        .into_inner();
    assert_eq!(missing.outcome, Some(Outcome::Missing(Empty {})));
    assert_eq!(
        slow_client
            .observe_point(ObserveRequest {
                row_id: None,
                ..req
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    drop((slow_client, fast_client));
    default_service.shutdown().await;
    fast_service.shutdown().await;
    slow_service.shutdown().await;
    gateway.shutdown().await;
    fixture.stop().await;
    Ok(())
}

#[test]
fn queued_projection_read_expires_and_reuses_connection() -> anyhow::Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()?
        .block_on(check_queued_read())
}

async fn check_queued_read() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let temp = tempfile::tempdir()?;
    let (publication, reader) = test_publication(temp.path()).await?;
    let cut = Position {
        partition: publication.target.partition,
        offset: publication.baseline_offset,
    };
    let source = SingleEventLog {
        cut,
        event: Arc::new(Mutex::new(None)),
    };
    let mut restored = publication
        .restore(&reader, &temp.path().join("replica"), source)
        .await?;
    let listener_budget = Duration::from_secs(5);
    let ctl = ExecutionControl::new(Default::default(), listener_budget)?;
    let reads = GrpcReadServices {
        projection: Some(Arc::new(restored.admit(&ctl)?.unwrap())),
        ..Default::default()
    };
    let fixture = Fixture::new().await;
    let gateway = fixture.gateway().await;
    let service = gateway
        .bind_grpc_with_reads("127.0.0.1:0".parse()?, listener_budget, reads)
        .await?;
    let (address, connections, _proxy) = counted_gateway_proxy(service.local_addr()).await;
    let mut client = ProjectionServiceClient::connect(format!("http://{address}")).await?;
    let request = ObserveRequest {
        target: Some((&publication.target).into()),
        minimum_offset: Some(cut.offset),
        time: Some(0),
        row_id: Some(0),
        timeout_millis: 3000,
    };

    // Occupy the sole blocking worker before submitting the read. Dropping the
    // release sender also unblocks the worker if the assertion unwinds.
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, hold) = tokio::sync::oneshot::channel::<()>();
    let worker = tokio::task::spawn_blocking(move || {
        let _ = entered.send(());
        let _ = hold.blocking_recv();
    });
    tokio::time::timeout(listener_budget, running).await??;
    let queued = ObserveRequest {
        timeout_millis: 100,
        ..request.clone()
    };
    let started = std::time::Instant::now();
    let status = tokio::time::timeout(listener_budget, client.observe_point(queued))
        .await?
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(
        decode_grpc_error_detail(&status)?.reason,
        public_proto::error_detail::Reason::QueryDeadline as i32
    );
    assert!(started.elapsed() >= Duration::from_millis(100));
    let queued_batch = projection_proto::ObserveBatchRequest {
        target: request.target.clone(),
        minimum_offset: request.minimum_offset,
        time: request.time,
        row_ids: vec![0, 1],
        timeout_millis: 100,
    };
    let status = tokio::time::timeout(listener_budget, client.observe_batch(queued_batch))
        .await?
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(
        decode_grpc_error_detail(&status)?.reason,
        public_proto::error_detail::Reason::QueryDeadline as i32
    );
    release.send(()).unwrap();
    worker.await?;

    let point = tokio::time::timeout(listener_budget, client.observe_point(request.clone()))
        .await??
        .into_inner();
    assert_eq!(point.target, request.target);
    assert_eq!((point.applied_offset, point.partition_version), (41, 1));
    assert_eq!(
        point.outcome,
        Some(Outcome::Present(ProjectionRow { ids: vec![100] }))
    );
    assert_eq!(connections.load(std::sync::atomic::Ordering::SeqCst), 1);
    drop(client);
    service.shutdown().await;
    gateway.shutdown().await;
    fixture.stop().await;
    Ok(())
}

#[path = "managed_gateway_projection_resume_tests.rs"]
mod source_resume;

#[path = "managed_gateway_projection_gap_tests.rs"]
mod gap;

#[path = "managed_gateway_projection_release_tests.rs"]
mod release;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_observe_batch_pins_cursor_version_and_ordered_rows() -> anyhow::Result<()> {
    use projection_proto::{observe_batch_response, observed_row, ObserveBatchRequest};
    let _gate = TEST_GATE.lock().await;
    let temp = tempfile::tempdir()?;
    let (publication, reader) = test_publication(temp.path()).await?;
    let cut = Position {
        partition: publication.target.partition,
        offset: 41,
    };
    let ctl = ExecutionControl::new(Default::default(), Duration::from_secs(30))?;
    let log = SingleEventLog {
        cut,
        event: Arc::new(Mutex::new(None)),
    };
    let mut restored = publication
        .restore(&reader, &temp.path().join("restored"), log.clone())
        .await?;
    let fixture = Fixture::new().await;
    let gateway = fixture.gateway().await;
    let service = gateway
        .bind_grpc_with_reads(
            "127.0.0.1:0".parse()?,
            Duration::from_secs(5),
            GrpcReadServices {
                projection: Some(Arc::new(restored.admit(&ctl)?.unwrap())),
                ..Default::default()
            },
        )
        .await?;
    let mut client =
        ProjectionServiceClient::connect(format!("http://{}", service.local_addr())).await?;
    let req = ObserveBatchRequest {
        target: Some((&publication.target).into()),
        minimum_offset: Some(41),
        time: Some(0),
        row_ids: vec![1, 0, 99, 0],
        timeout_millis: 3000,
    };
    let pending = client
        .observe_batch(ObserveBatchRequest {
            minimum_offset: Some(42),
            ..req.clone()
        })
        .await?
        .into_inner();
    assert_eq!(
        (
            pending.applied_offset,
            pending.partition_version,
            pending.outcome
        ),
        (
            41,
            1,
            Some(observe_batch_response::Outcome::Pending(Empty {}))
        )
    );
    let target = req.target.clone().unwrap();
    for wrong in [
        projection_proto::Target {
            generation: 4,
            ..target.clone()
        },
        projection_proto::Target {
            lineage: b"other-build".to_vec(),
            ..target.clone()
        },
        projection_proto::Target {
            source: vec![20; 16],
            ..target.clone()
        },
    ] {
        let status = client
            .observe_batch(ObserveBatchRequest {
                target: Some(wrong),
                ..req.clone()
            })
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            decode_grpc_error_detail(&status)?.reason,
            public_proto::error_detail::Reason::IdentityMismatch as i32
        );
    }
    for (count, code) in [
        (0, tonic::Code::InvalidArgument),
        (33, tonic::Code::ResourceExhausted),
    ] {
        let status = client
            .observe_batch(ObserveBatchRequest {
                row_ids: vec![99; count],
                ..req.clone()
            })
            .await
            .unwrap_err();
        assert_eq!(status.code(), code);
    }
    let present = |ids| Some(observed_row::Value::Present(ProjectionRow { ids }));
    let missing = Some(observed_row::Value::Missing(Empty {}));
    let check = |reply: projection_proto::ObserveBatchResponse| {
        let v = reply.partition_version;
        assert_eq!(reply.target, req.target);
        assert_eq!(reply.applied_offset, 40 + v);
        let Some(observe_batch_response::Outcome::Ready(rows)) = reply.outcome else {
            panic!("covered floor pending")
        };
        let actual = rows
            .rows
            .into_iter()
            .map(|row| row.value)
            .collect::<Vec<_>>();
        let first = if v == 1 {
            missing.clone()
        } else {
            present(vec![v * 100 + 1])
        };
        assert_eq!(
            actual,
            vec![
                first,
                present(vec![v * 100]),
                missing.clone(),
                present(vec![v * 100])
            ]
        );
        eprintln!(
            "offset={} version={v} rows={actual:?}",
            reply.applied_offset
        );
        v
    };
    let fixed = client.observe_batch(req.clone()).await?;
    assert!(!fixed
        .metadata()
        .contains_key("velagraph-published-graph-version"));
    assert_eq!(check(fixed.into_inner()), 1);
    for next in 2..=13 {
        let gate = Arc::new(tokio::sync::Barrier::new(2));
        let peer = gate.clone();
        let source = log.clone();
        let writer = tokio::spawn(async move {
            peer.wait().await;
            tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
                let set = |id, entries| RowChange::Set { id, entries };
                let entry = |id| Entry {
                    id,
                    from: 0,
                    to: 10,
                };
                let mut changes = vec![row(next * 100), set(1, vec![entry(next * 100 + 1)])];
                if next == 13 {
                    changes.push(set(3, (0..1024).map(entry).collect()));
                }
                *source.event.lock().unwrap() = Some(Event {
                    previous: 39 + next,
                    position: Position {
                        offset: 40 + next,
                        ..cut
                    },
                    changes,
                });
                let control = ExecutionControl::new(Default::default(), Duration::from_secs(5))?;
                assert!(restored.poll(&control)?);
                Ok(restored)
            })
            .await?
        });
        gate.wait().await;
        let observed = check(client.observe_batch(req.clone()).await?.into_inner());
        assert!(observed == next || observed == next - 1);
        restored = writer.await??;
    }
    assert_eq!(
        check(client.observe_batch(req.clone()).await?.into_inner()),
        13
    );
    let empty = client
        .observe_batch(ObserveBatchRequest {
            time: Some(10),
            row_ids: vec![0, 99],
            ..req.clone()
        })
        .await?
        .into_inner();
    let Some(observe_batch_response::Outcome::Ready(rows)) = empty.outcome else {
        panic!("missing covered rows")
    };
    assert_eq!(
        rows.rows.into_iter().map(|r| r.value).collect::<Vec<_>>(),
        [present(vec![]), missing.clone()]
    );
    let boundary = client
        .observe_batch(ObserveBatchRequest {
            row_ids: [vec![3; 16], vec![99; 16]].concat(),
            ..req.clone()
        })
        .await?
        .into_inner();
    let Some(observe_batch_response::Outcome::Ready(rows)) = boundary.outcome else {
        panic!("boundary pending")
    };
    assert_eq!(rows.rows.len(), 32);
    for row in &rows.rows[..16] {
        assert_eq!(row.value, present((0..1024).collect()));
    }
    for row in &rows.rows[16..] {
        assert_eq!(row.value, missing);
    }
    let excess = client
        .observe_batch(ObserveBatchRequest {
            row_ids: vec![3; 17],
            ..req.clone()
        })
        .await
        .unwrap_err();
    assert_eq!(excess.code(), tonic::Code::ResourceExhausted);
    let single = client
        .observe_point(ObserveRequest {
            target: req.target,
            minimum_offset: Some(53),
            time: Some(0),
            row_id: Some(0),
            timeout_millis: 3000,
        })
        .await?
        .into_inner();
    assert_eq!(
        (
            single.applied_offset,
            single.partition_version,
            single.outcome
        ),
        (
            53,
            13,
            Some(Outcome::Present(ProjectionRow { ids: vec![1300] }))
        )
    );
    drop(client);
    service.shutdown().await;
    gateway.shutdown().await;
    fixture.stop().await;
    Ok(())
}
