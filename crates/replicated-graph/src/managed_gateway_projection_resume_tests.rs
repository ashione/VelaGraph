//! One untagged SID, with a contiguous synthetic history ending in transaction 42.
//! The source connections are fixtures. Restore, durable replay, admission and RPC are real.
use super::*;
use crate::routing::projection::ProjectionBinding;
use velagraph::{ordered_projection::replay::ReplayReplica, CancellationToken};

struct RetainedHistory {
    head: Position,
    next: Option<Event>,
    requested: Vec<Position>,
    received: Option<Position>,
    interrupt: Option<CancellationToken>,
}

impl RetainedHistory {
    fn connect(head: Position, next: Option<Event>) -> Self {
        Self {
            head,
            next,
            requested: vec![],
            received: None,
            interrupt: None,
        }
    }
}

impl ReplaySource for RetainedHistory {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        Ok(vec![self.head])
    }

    fn next_after(&mut self, after: Position) -> velagraph::Result<Option<Event>> {
        self.requested.push(after);
        if after == self.head {
            return Ok(None);
        }
        let next = self
            .next
            .as_ref()
            .filter(|event| event.previous == after.offset)
            .ok_or_else(|| {
                velagraph::Error::InvalidTraversal("required fixture transaction purged".into())
            })?;
        self.received = Some(next.position);
        if let Some(stop) = self.interrupt.take() {
            stop.cancel();
        }
        Ok(Some(next.clone()))
    }
}

async fn observe(
    client: &mut ProjectionServiceClient<tonic::transport::Channel>,
    target: &ProjectionTarget,
    floor: u64,
    id: u64,
) -> std::result::Result<projection_proto::ObserveResponse, tonic::Status> {
    let request = ObserveRequest {
        target: Some(target.into()),
        minimum_offset: Some(floor),
        time: Some(0),
        row_id: Some(id),
        timeout_millis: 3000,
    };
    let point = client.observe_point(request.clone()).await?.into_inner();
    assert_eq!(point.target, request.target);
    Ok(point)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnect_uses_applied_transaction_before_admitting_shadow() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let active_dir = tempfile::tempdir_in(root)?;
    let shadow_dir = tempfile::tempdir_in(root)?;
    let (active, reader) = test_publication(active_dir.path()).await?;
    let (mut shadow, shadow_reader) = test_publication_at(shadow_dir.path(), 40, 90).await?;
    shadow.target.generation = GraphGeneration(4.try_into()?);
    assert_ne!(active.target.lineage, shadow.target.lineage);
    let cut = Position {
        partition: active.target.partition,
        offset: active.baseline_offset,
    };
    assert_eq!(cut.partition, shadow.target.partition);
    let baseline = Position {
        offset: shadow.baseline_offset,
        ..cut
    };
    assert!(baseline.offset < cut.offset);
    let end = Position { offset: 42, ..cut };
    let budget = Duration::from_secs(5);
    let control = ExecutionControl::new(Default::default(), Duration::from_secs(30))?;
    let mut published = active
        .restore(
            &reader,
            &root.join("old-copy"),
            RetainedHistory::connect(cut, None),
        )
        .await?;
    let fixture = Fixture::new().await;
    let gateway = fixture.gateway().await;
    let reads = |binding| GrpcReadServices {
        projection: Some(Arc::new(binding)),
        ..Default::default()
    };
    let old_service = gateway
        .bind_grpc_with_reads(
            "127.0.0.1:0".parse()?,
            budget,
            reads(published.admit(&control)?.unwrap()),
        )
        .await?;
    let mut old =
        ProjectionServiceClient::connect(format!("http://{}", old_service.local_addr())).await?;

    let checkpoint = root.join("new-copy");
    shadow_reader
        .download_set(
            &shadow.receipt,
            &Roster::from([(shadow.member.clone(), vec![baseline])]),
            &checkpoint,
        )
        .await?;
    let db = checkpoint.join("ready").join(&shadow.member).join("db");
    let event = Event {
        previous: cut.offset,
        position: end,
        changes: vec![
            row(85),
            RowChange::Set {
                id: 1,
                entries: vec![Entry {
                    id: 15,
                    from: 0,
                    to: 10,
                }],
            },
        ],
    };
    {
        let replica = ReplayReplica::open(&db, false)?;
        replica.require_lineage(&shadow.target.lineage)?;
        // Distinguish a restart at the checkpoint (40), at durable progress (41),
        // and at the received-only cursor (42).
        let mut initial = RetainedHistory::connect(
            cut,
            Some(Event {
                previous: baseline.offset,
                position: cut,
                changes: vec![row(100)],
            }),
        );
        assert!(replica.poll(cut.partition, &mut initial, &control)?);
        assert_eq!(initial.requested, [baseline]);
        assert_eq!(replica.position(cut.partition)?, cut);
        let stop = CancellationToken::default();
        let mut first = RetainedHistory::connect(end, Some(event.clone()));
        first.interrupt = Some(stop.clone());
        let interrupted = ExecutionControl::new(stop, budget)?;
        assert!(matches!(
            replica.poll(cut.partition, &mut first, &interrupted),
            Err(velagraph::Error::ExecutionCancelled)
        ));
        eprintln!(
            "source interrupted: received={:?} durable={:?}",
            first.received,
            replica.position(cut.partition)?
        );
        assert_eq!(first.received, Some(end));
        assert_eq!(first.requested, [cut]);
        assert_eq!(replica.position(cut.partition)?, cut);
    }
    // A new DB handle and source connection know nothing about the discarded receive cursor.
    let replica = Arc::new(ReplayReplica::open(&db, false)?);
    replica.require_lineage(&shadow.target.lineage)?;
    let mut purged = RetainedHistory::connect(end, None);
    assert!(
        matches!(replica.poll(cut.partition, &mut purged, &control), Err(velagraph::Error::InvalidTraversal(s)) if s == "required fixture transaction purged")
    );
    assert_eq!(purged.requested, [cut]);
    assert!(replica.admit_owned(&mut purged, &control)?.is_none());

    // A different SID with the same sequence and payload is rejected by the native replica.
    let foreign = Position {
        partition: Partition {
            source: [20; 16],
            ..end.partition
        },
        ..end
    };
    let mut wrong = RetainedHistory::connect(
        foreign,
        Some(Event {
            position: foreign,
            ..event.clone()
        }),
    );
    assert!(matches!(
        replica.poll(cut.partition, &mut wrong, &control),
        Err(velagraph::Error::InvalidTraversal(_))
    ));
    assert!(replica.admit_owned(&mut wrong, &control).is_err());
    assert_eq!(replica.position(cut.partition)?, cut);

    let before = observe(&mut old, &active.target, cut.offset, 0).await?;
    assert_eq!((before.applied_offset, before.partition_version), (41, 1));
    assert_eq!(
        before.outcome,
        Some(Outcome::Present(ProjectionRow { ids: vec![100] }))
    );
    let pending = observe(&mut old, &active.target, end.offset, 0).await?;
    assert!(matches!(pending.outcome, Some(Outcome::Pending(_))));
    assert_eq!((pending.applied_offset, pending.partition_version), (41, 1));
    assert_eq!(
        observe(&mut old, &shadow.target, end.offset, 0)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );

    let mut mirror = RetainedHistory::connect(end, Some(event.clone()));
    assert!(replica.poll(cut.partition, &mut mirror, &control)?);
    assert!(!replica.poll(cut.partition, &mut mirror, &control)?);
    assert_eq!(mirror.requested, [cut, end]);
    eprintln!(
        "replacement source requested offsets {:?}",
        mirror
            .requested
            .iter()
            .map(|p| p.offset)
            .collect::<Vec<_>>()
    );
    drop(replica);
    let replica = Arc::new(ReplayReplica::open(&db, false)?);
    assert_eq!(replica.position(cut.partition)?, end);
    let mut reconnected = RetainedHistory::connect(end, None);
    assert!(!replica.poll(cut.partition, &mut reconnected, &control)?);
    assert_eq!(reconnected.requested, [end]);
    // Independent duplicate delivery after durable application must preserve the version.
    replica.apply(&event, &control)?;
    let bound = ProjectionBinding::new(
        shadow.target.clone(),
        replica.admit_owned(&mut reconnected, &control)?.unwrap(),
        &control,
    )?;
    let new_service = gateway
        .bind_grpc_with_reads("127.0.0.1:0".parse()?, budget, reads(bound))
        .await?;
    let mut new =
        ProjectionServiceClient::connect(format!("http://{}", new_service.local_addr())).await?;
    for (id, amount) in [(0, 85), (1, 15)] {
        let p = observe(&mut new, &shadow.target, end.offset, id).await?;
        eprintln!(
            "shadow gRPC row={id} observed={:?} applied={} version={}",
            p.outcome, p.applied_offset, p.partition_version
        );
        assert_eq!((p.applied_offset, p.partition_version), (42, 3));
        assert_eq!(
            p.outcome,
            Some(Outcome::Present(ProjectionRow { ids: vec![amount] }))
        );
    }
    assert_eq!(
        observe(&mut old, &active.target, cut.offset, 0).await?,
        before
    );
    assert!(matches!(
        observe(&mut old, &active.target, cut.offset, 1)
            .await?
            .outcome,
        Some(Outcome::Missing(_))
    ));
    let still_pending = observe(&mut old, &active.target, end.offset, 0).await?;
    assert_eq!(still_pending, pending);
    eprintln!(
        "old listener after shadow admission: applied={} partition_version={} outcome={:?}",
        still_pending.applied_offset, still_pending.partition_version, still_pending.outcome
    );
    new_service.shutdown().await;
    old_service.shutdown().await;
    gateway.shutdown().await;
    fixture.stop().await;
    Ok(())
}
