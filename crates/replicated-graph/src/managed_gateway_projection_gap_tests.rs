//! A later retained transaction exists even when its predecessor is unavailable.
use super::*;
use crate::routing::projection::ProjectionBinding;
use projection_proto::{
    observe_batch_response::Outcome as Batch, observed_row::Value as Cell, ObserveBatchRequest,
    ObserveBatchResponse, ObservedRow, ObservedRows,
};
use velagraph::ordered_projection::replay::ReplayReplica;

struct History<'a> {
    head: Position,
    events: &'a [Event],
}

impl ReplaySource for History<'_> {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        Ok(vec![self.head])
    }

    fn next_after(&mut self, after: Position) -> velagraph::Result<Option<Event>> {
        assert_eq!(after.partition, self.head.partition);
        // Keep the original predecessor. Never reconstruct it from the request.
        Ok(self
            .events
            .iter()
            .find(|e| e.position.offset > after.offset)
            .cloned())
    }
}

async fn listen(
    gateway: &Gateway,
    binding: ProjectionBinding,
) -> anyhow::Result<(
    GrpcService,
    ProjectionServiceClient<tonic::transport::Channel>,
)> {
    let service = gateway
        .bind_grpc_with_reads(
            "127.0.0.1:0".parse()?,
            Duration::from_secs(5),
            GrpcReadServices {
                projection: Some(Arc::new(binding)),
                ..Default::default()
            },
        )
        .await?;
    let client =
        ProjectionServiceClient::connect(format!("http://{}", service.local_addr())).await?;
    Ok((service, client))
}

async fn batch(
    client: &mut ProjectionServiceClient<tonic::transport::Channel>,
    target: &ProjectionTarget,
    floor: u64,
) -> anyhow::Result<ObserveBatchResponse> {
    let request = ObserveBatchRequest {
        target: Some(target.into()),
        minimum_offset: Some(floor),
        time: Some(0),
        row_ids: vec![1, 3, 2, 0, 1],
        timeout_millis: 3000,
    };
    let response = client.observe_batch(request.clone()).await?;
    // Fixed binding. Only a committed route can supply a graph version.
    assert!(!response
        .metadata()
        .contains_key("velagraph-published-graph-version"));
    let reply = response.into_inner();
    assert_eq!(reply.target, request.target);
    eprintln!(
        "floor={floor} applied={} native_version={} outcome={:?}",
        reply.applied_offset, reply.partition_version, reply.outcome
    );
    Ok(reply)
}

fn present(ids: &[u64]) -> ObservedRow {
    ObservedRow {
        value: Some(Cell::Present(ProjectionRow { ids: ids.to_vec() })),
    }
}

const MISSING: ObservedRow = ObservedRow {
    value: Some(Cell::Missing(Empty {})),
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_successor_cannot_skip_a_missing_middle_event() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let tmp = tempfile::tempdir()?;
    let (publication, reader) = test_publication(tmp.path()).await?;
    let target = &publication.target;
    let part = target.partition;
    let pos = |offset| Position {
        partition: part,
        offset,
    };
    let cut = pos(publication.baseline_offset);
    assert_eq!(cut.offset, 41);
    let roster = Roster::from([(publication.member.clone(), vec![cut])]);
    let path = |name: &str| tmp.path().join(name);
    for name in ["candidate", "reference"] {
        reader
            .download_set(&publication.receipt, &roster, &path(name))
            .await?;
    }
    let open = |name: &str| -> anyhow::Result<_> {
        let db = path(name)
            .join("ready")
            .join(&publication.member)
            .join("db");
        let replica = Arc::new(ReplayReplica::open(&db, false)?);
        replica.require_lineage(&target.lineage)?;
        Ok(replica)
    };
    let set = |id, ids: &[u64]| RowChange::Set {
        id,
        entries: ids
            .iter()
            .map(|&id| Entry {
                id,
                from: 0,
                to: 10,
            })
            .collect(),
    };
    let first = Event {
        previous: 41,
        position: pos(51),
        changes: vec![row(200), set(3, &[30])],
    };
    let middle = Event {
        previous: 51,
        position: pos(68),
        changes: vec![set(1, &[9, 4, 9]), set(2, &[])],
    };
    let last = Event {
        previous: 68,
        position: pos(94),
        changes: vec![row(300), RowChange::Remove { id: 3 }],
    };
    let full = [first.clone(), middle.clone(), last.clone()];
    let incomplete = [first.clone(), last.clone()];
    let history = |events| History {
        head: last.position,
        events,
    };
    let ctl = ExecutionControl::new(Default::default(), Duration::from_secs(60))?;
    let fixture = Fixture::new().await;
    let gateway = fixture.gateway().await;
    let bind = |replica: &Arc<ReplayReplica>, source: &mut History<'_>| -> anyhow::Result<_> {
        let handle = replica.admit_owned(source, &ctl)?.expect("complete replay");
        Ok(ProjectionBinding::new(target.clone(), handle, &ctl)?)
    };
    {
        let replica = open("candidate")?;
        let mut source = History {
            head: cut,
            events: &[],
        };
        let (service, mut client) = listen(&gateway, bind(&replica, &mut source)?).await?;
        source = history(&incomplete);
        assert!(replica.poll(part, &mut source, &ctl)?);
        let before = batch(&mut client, target, 51).await?;
        assert_eq!((before.applied_offset, before.partition_version), (51, 2));
        assert_eq!(
            before.outcome,
            Some(Batch::Ready(ObservedRows {
                rows: vec![MISSING, present(&[30]), MISSING, present(&[200]), MISSING]
            }))
        );
        let err = replica.poll(part, &mut source, &ctl).unwrap_err();
        eprintln!("poll after 51 with retained 68->94: {err}");
        assert!(matches!(err, velagraph::Error::InvalidTraversal(msg)
            if msg == "source returned a discontinuous replay event"));
        assert_eq!(replica.position(part)?, first.position);
        assert!(replica.admit_owned(&mut source, &ctl)?.is_none());
        // Even an already admitted listener may only report the durable prefix.
        assert_eq!(batch(&mut client, target, 51).await?, before);
        for floor in [68, 94] {
            let pending = batch(&mut client, target, floor).await?;
            assert_eq!(
                (
                    pending.applied_offset,
                    pending.partition_version,
                    pending.outcome
                ),
                (51, 2, Some(Batch::Pending(Empty {})))
            );
        }
        drop(client);
        service.shutdown().await;
    }

    let recovered = open("candidate")?;
    assert_eq!(recovered.position(part)?, first.position);
    let mut broken = history(&incomplete);
    assert!(recovered.admit_owned(&mut broken, &ctl)?.is_none());
    assert!(matches!(
        recovered.apply(&last, &ctl),
        Err(velagraph::Error::TransactionConflict)
    ));
    assert_eq!(recovered.position(part)?, first.position);
    eprintln!("reopened at 51, direct 68->94 delivery rejected, admission withheld");
    let mut repaired = history(&full);
    assert!(recovered.poll(part, &mut repaired, &ctl)?);
    assert_eq!(recovered.position(part)?, middle.position);
    assert!(recovered.admit_owned(&mut repaired, &ctl)?.is_none());
    recovered.apply(&middle, &ctl)?;
    assert!(recovered.poll(part, &mut repaired, &ctl)?);
    assert_eq!(recovered.position(part)?, last.position);
    let reference = open("reference")?;
    let mut uninterrupted = history(&full);
    for event in &full {
        assert!(reference.poll(part, &mut uninterrupted, &ctl)?);
        assert_eq!(reference.position(part)?, event.position);
    }
    let expected = vec![
        present(&[9, 4, 9]),
        MISSING,
        present(&[]),
        present(&[300]),
        present(&[9, 4, 9]),
    ];
    for (name, replica, source, duplicates) in [
        ("reference", reference, &mut uninterrupted, &[][..]),
        ("candidate", recovered, &mut repaired, &full[..]),
    ] {
        let binding = bind(&replica, source)?;
        let ready = replica.admit(source, &ctl)?.unwrap();
        let page = ready.scan_row_ids(part, None, 8, &ctl)?;
        assert_eq!(page.ids, [0, 1, 2]);
        assert!(page.next.is_none());
        eprintln!("{name} row IDs {:?}", page.ids);
        let (service, mut client) = listen(&gateway, binding).await?;
        let reply = batch(&mut client, target, 94).await?;
        assert_eq!((reply.applied_offset, reply.partition_version), (94, 4));
        assert_eq!(
            reply.outcome,
            Some(Batch::Ready(ObservedRows {
                rows: expected.clone()
            }))
        );
        // Compare before redelivery so a retry cannot repair a lost tail.
        for event in duplicates {
            replica.apply(event, &ctl)?;
            assert_eq!(batch(&mut client, target, 94).await?, reply);
        }
        let after = ready.scan_row_ids(part, None, 8, &ctl)?;
        assert_eq!(after.ids, page.ids);
        assert!(after.next.is_none());
        drop(client);
        service.shutdown().await;
    }
    gateway.shutdown().await;
    fixture.stop().await;
    Ok(())
}
