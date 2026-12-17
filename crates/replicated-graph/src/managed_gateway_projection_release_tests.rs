//! Only a managed HTTP commit and native replay can change what the point client sees.
use super::super::local_tests::http_post;
use super::*;
use public_proto as wire;
use serde_json::json;
use tonic::transport::Channel;

type Fixed = wire::fixed_session_service_client::FixedSessionServiceClient<Channel>;

async fn open_latest(client: &mut Fixed) -> anyhow::Result<wire::FixedSession> {
    Ok(client
        .open(wire::FixedOpenRequest {
            context: public_context(),
            version: None,
            ttl_millis: 60_000,
        })
        .await?
        .into_inner()
        .session
        .unwrap())
}

async fn release_in(client: &mut Fixed, session: &wire::FixedSession) -> anyhow::Result<String> {
    let page = client
        .traverse(wire::FixedQueryRequest {
            context: public_context(),
            session: Some(session.clone()),
            query: Some(wire::Query {
                partition: 7,
                text: "g.V(1).values('release')".into(),
            }),
        })
        .await?
        .into_inner();
    assert_eq!(page.session.as_ref(), Some(session));
    let rows = page.data.unwrap().rows;
    let [wire::Row {
        kind: Some(wire::row::Kind::Value(v)),
    }] = rows.as_slice()
    else {
        anyhow::bail!("unexpected rows {rows:?}")
    };
    let Some(wire::scalar::Kind::Text(text)) = &v.value.as_ref().unwrap().kind else {
        anyhow::bail!("unexpected value")
    };
    Ok(text.clone())
}

fn batch(t: &ProjectionTarget, floor: u64, ids: &[u64]) -> projection_proto::ObserveBatchRequest {
    projection_proto::ObserveBatchRequest {
        target: Some(t.into()),
        minimum_offset: Some(floor),
        time: Some(0),
        row_ids: ids.to_vec(),
        timeout_millis: 15000,
    }
}

fn ready_rows(
    reply: projection_proto::ObserveBatchResponse,
    target: &ProjectionTarget,
    offset: u64,
    version: u64,
) -> Vec<Option<Vec<u64>>> {
    assert_eq!(reply.target, Some(target.into()));
    assert_eq!(
        (reply.applied_offset, reply.partition_version),
        (offset, version)
    );
    let Some(projection_proto::observe_batch_response::Outcome::Ready(rows)) = reply.outcome else {
        panic!("expected a complete batch");
    };
    rows.rows
        .into_iter()
        .map(|r| match r.value.unwrap() {
            projection_proto::observed_row::Value::Missing(_) => None,
            projection_proto::observed_row::Value::Present(row) => Some(row.ids),
        })
        .collect()
}

fn record(target: &ProjectionTarget, offset: u64, version: u64) -> serde_json::Value {
    json!({"graph": target.graph.0.get(), "generation": target.generation.0.get(),
           "lineage": target.lineage, "applied": Position { partition: target.partition, offset },
           "partition_version": version})
}

async fn publish(
    address: SocketAddr,
    id: u8,
    old: Option<&serde_json::Value>,
    next: &serde_json::Value,
) {
    let text = |v: &serde_json::Value| json!({"type":"text","value":v.to_string()});
    let mutation = match old {
        None => {
            json!({"type":"create_vertex","partition":7,"vertex":{"id":"1","labels":["route"],"properties":{"release":text(next)}}})
        }
        Some(old) => json!({"type":"patch_vertex_if","vertex":{"partition":7,"id":"1"},
            "conditions":{"release":{"type":"value","value":text(old)}},"patch":{"set":{"release":text(next)},"remove":[]}}),
    };
    let (code, result) = http_post(
        address,
        "/preview1/writes:submit",
        json!({"external_id":format!("{id:02x}").repeat(16),"mutation":mutation}),
    )
    .await;
    assert_eq!(code, 200, "{result}");
    assert_eq!(
        result["result"]["status"],
        json!({"type":"committed","visible":true,"ordinal":id.to_string()})
    );
}

// Commit the publication and advance its own shard. The nonparticipant still
// has the previous prefix until the test explicitly advances it.
async fn partial_publication(
    f: &Fixture,
    old: &serde_json::Value,
    next: &serde_json::Value,
) -> anyhow::Result<u64> {
    let write = Write {
        external_id: [6; 16],
        mutation: Mutation::PatchVertexIf {
            vertex: Entity {
                partition: 7,
                id: 1,
            },
            conditions: BTreeMap::from([(
                "release".into(),
                PropertyCondition::Value(Value::Text(old.to_string())),
            )]),
            patch: Patch {
                set: BTreeMap::from([("release".into(), Value::Text(next.to_string()))]),
                remove: Default::default(),
            },
        },
    };
    let config = OwnedConfig::from(f.config());
    let graph = config.graph();
    let snapshot = graph.snapshot(None, limit(), MAX_TTL).await?;
    let plan = graph
        .admit_request(
            write.external_id,
            canonical(&bound(), &write.mutation)?,
            &write.mutation.prepare(&snapshot)?,
        )
        .await?;
    let durable = d2_raft::request_plans::Plan::decode(
        &journal(f).await.request(write.external_id).unwrap().payload,
    )
    .unwrap();
    let [part] = durable.parts.as_slice() else {
        anyhow::bail!("expected one partition");
    };
    participant_driver::prepare(
        &f.nodes[0],
        &f.nodes[1],
        authority(),
        1,
        part.descriptor.clone(),
        part.request.clone(),
    )
    .await
    .unwrap();
    super::super::submit(
        &f.nodes[0],
        D1Command::Coordinator {
            shard: 9,
            epoch: 1,
            mode_id: [9; 16],
            command: Command::Decide {
                id: plan.id(),
                decision: Decision::Commit,
            },
        },
    )
    .await
    .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    let ordinal = journal(f).await.resolved_prefix();
    versioned_reads::advance(&f.nodes[0], &f.nodes[1], authority(), 1, target(7), ordinal)
        .await
        .unwrap();
    Ok(ordinal)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn point_follows_committed_release_and_local_replay_on_one_connection() -> anyhow::Result<()>
{
    let _gate = TEST_GATE.lock().await;
    let old_dir = tempfile::tempdir()?;
    let new_dir = tempfile::tempdir()?;
    let (g3, old_reader) = test_publication_at(old_dir.path(), 41, 100).await?;
    let (mut g4, new_reader) = test_publication_at(new_dir.path(), 41, 125).await?;
    g4.target.generation = GraphGeneration(4.try_into()?);
    assert_ne!(g3.target.lineage, g4.target.lineage);
    let cut = Position {
        partition: g3.target.partition,
        offset: 41,
    };
    let source = || SingleEventLog {
        cut,
        event: Arc::new(Mutex::new(None)),
    };
    let log = source();
    let mut old = g3
        .restore(&old_reader, &old_dir.path().join("old"), source())
        .await?;
    let mut new = g4
        .restore(&new_reader, &new_dir.path().join("new"), log.clone())
        .await?;
    let ctl = ExecutionControl::new(Default::default(), Duration::from_secs(30))?;
    let admitted = [
        Arc::new(old.admit(&ctl)?.unwrap()),
        Arc::new(new.admit(&ctl)?.unwrap()),
    ];
    let old_binding = admitted[0].clone();
    let new_binding = admitted[1].clone();
    let fixture = Fixture::new().await;
    let gateway = fixture.gateway().await;
    let bind = "127.0.0.1:0".parse()?;
    let budget = Duration::from_secs(5);
    let service = gateway
        .bind_grpc_with_published_projections(
            bind,
            budget,
            Entity {
                partition: 7,
                id: 1,
            },
            admitted,
        )
        .await?;
    let http = gateway.bind_http(bind, budget).await?;
    let (addr, connections, _proxy) = counted_gateway_proxy(service.local_addr()).await;
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))?
        .connect()
        .await?;
    let mut fixed = Fixed::new(channel.clone());
    let mut point = ProjectionServiceClient::new(channel);
    let req = |target: &ProjectionTarget, floor| ObserveRequest {
        target: Some(target.into()),
        minimum_offset: Some(floor),
        time: Some(0),
        row_id: Some(0),
        timeout_millis: 3000,
    };
    let denied =
        |status: tonic::Status, code, reason: wire::error_detail::Reason| -> anyhow::Result<()> {
            assert_eq!(status.code(), code);
            assert_eq!(decode_grpc_error_detail(&status)?.reason, reason as i32);
            Ok(())
        };
    use tonic::Code::{FailedPrecondition, Unavailable};
    use wire::error_detail::Reason::{IdentityMismatch, QueryUnavailable};
    denied(
        point.observe_point(req(&g3.target, 41)).await.unwrap_err(),
        Unavailable,
        QueryUnavailable,
    )?;
    let first = record(&g3.target, 41, 1);
    publish(http.local_addr(), 1, None, &first).await;
    let initial = point
        .observe_batch(batch(&g3.target, 41, &[0, 99, 0]))
        .await?
        .into_inner();
    assert_eq!(
        ready_rows(initial, &g3.target, 41, 1),
        [Some(vec![100]), None, Some(vec![100])]
    );
    let pinned = open_latest(&mut fixed).await?;
    let row = point.observe_point(req(&g3.target, 41)).await?.into_inner();
    assert_eq!(row.target, req(&g3.target, 41).target);
    assert_eq!(
        (row.applied_offset, row.partition_version, row.outcome),
        (
            41,
            1,
            Some(Outcome::Present(ProjectionRow { ids: vec![100] }))
        )
    );
    denied(
        point.observe_point(req(&g4.target, 41)).await.unwrap_err(),
        FailedPrecondition,
        IdentityMismatch,
    )?;
    let next = record(&g4.target, 44, 2);
    let mut unknown = next.clone();
    unknown["lineage"] = first["lineage"].clone();
    publish(http.local_addr(), 2, Some(&first), &unknown).await;
    for target in [&g3.target, &g4.target] {
        denied(
            point.observe_point(req(target, 41)).await.unwrap_err(),
            Unavailable,
            QueryUnavailable,
        )?;
    }
    publish(http.local_addr(), 3, Some(&unknown), &next).await;
    // Even a client's lower floor must not expose the shadow's local row [125].
    denied(
        point.observe_point(req(&g4.target, 41)).await.unwrap_err(),
        Unavailable,
        QueryUnavailable,
    )?;
    denied(
        point.observe_point(req(&g3.target, 41)).await.unwrap_err(),
        FailedPrecondition,
        IdentityMismatch,
    )?;
    denied(
        point
            .observe_batch(batch(&g4.target, 41, &[0, 99]))
            .await
            .unwrap_err(),
        Unavailable,
        QueryUnavailable,
    )?;
    denied(
        point
            .observe_batch(batch(&g3.target, 41, &[0, 99]))
            .await
            .unwrap_err(),
        FailedPrecondition,
        IdentityMismatch,
    )?;
    *log.event.lock().unwrap() = Some(Event {
        previous: 41,
        position: Position { offset: 44, ..cut },
        changes: vec![super::row(200)],
    });
    assert!(new.poll(&ctl)?);
    let row = point.observe_point(req(&g4.target, 41)).await?.into_inner();
    assert_eq!(row.target, req(&g4.target, 41).target);
    assert_eq!(
        (row.applied_offset, row.partition_version, row.outcome),
        (
            44,
            2,
            Some(Outcome::Present(ProjectionRow { ids: vec![200] }))
        )
    );
    let pending_batch = point
        .observe_batch(batch(&g4.target, 45, &[0, 0]))
        .await?
        .into_inner();
    assert_eq!(pending_batch.target, Some((&g4.target).into()));
    assert_eq!(
        (
            pending_batch.applied_offset,
            pending_batch.partition_version,
            pending_batch.outcome
        ),
        (
            44,
            2,
            Some(projection_proto::observe_batch_response::Outcome::Pending(
                Empty {}
            ))
        )
    );
    let pending = point.observe_point(req(&g4.target, 45)).await?.into_inner();
    assert_eq!(
        (
            pending.applied_offset,
            pending.partition_version,
            pending.outcome
        ),
        (44, 2, Some(Outcome::Pending(Empty {})))
    );
    let current = open_latest(&mut fixed).await?;
    assert_eq!((pinned.version, current.version), (1, 3));
    assert_eq!(release_in(&mut fixed, &pinned).await?, first.to_string());
    assert_eq!(release_in(&mut fixed, &current).await?, next.to_string());
    let bad_version = record(&g4.target, 44, 3);
    publish(http.local_addr(), 4, Some(&next), &bad_version).await;
    denied(
        point.observe_point(req(&g4.target, 41)).await.unwrap_err(),
        Unavailable,
        QueryUnavailable,
    )?;
    // Both numeric heads can subsequently exceed a fabricated (44,V3) pair.
    for (previous, offset, value) in [(44, 45, 205), (45, 46, 210)] {
        *log.event.lock().unwrap() = Some(Event {
            previous,
            position: Position { offset, ..cut },
            changes: vec![super::row(value)],
        });
        assert!(new.poll(&ctl)?);
        denied(
            point.observe_point(req(&g4.target, 41)).await.unwrap_err(),
            Unavailable,
            QueryUnavailable,
        )?;
    }
    denied(
        point
            .observe_batch(batch(&g4.target, 41, &[0, 99, 0]))
            .await
            .unwrap_err(),
        Unavailable,
        QueryUnavailable,
    )?;
    publish(http.local_addr(), 5, Some(&bad_version), &next).await;
    let ahead = point.observe_point(req(&g4.target, 41)).await?.into_inner();
    assert_eq!(
        (ahead.applied_offset, ahead.partition_version, ahead.outcome),
        (
            46,
            4,
            Some(Outcome::Present(ProjectionRow { ids: vec![210] }))
        )
    );
    let following = point
        .observe_batch(batch(&g4.target, 41, &[99, 0, 0]))
        .await?;
    // A witnessed offset 44/V2 admits later replay, but never publishes 46/V4.
    assert!(!following
        .metadata()
        .contains_key("velagraph-published-graph-version"));
    assert_eq!(
        ready_rows(following.into_inner(), &g4.target, 46, 4),
        [None, Some(vec![210]), Some(vec![210])]
    );
    let head = partial_publication(&fixture, &next, &first).await?;
    assert_eq!(head, 6);
    let common = open_latest(&mut fixed).await?;
    assert_eq!(common.version, 5);
    assert_eq!(release_in(&mut fixed, &common).await?, next.to_string());
    for target in [&g4.target, &g3.target] {
        denied(
            point.observe_point(req(target, 41)).await.unwrap_err(),
            Unavailable,
            QueryUnavailable,
        )?;
    }
    denied(
        point
            .observe_batch(batch(&g4.target, 41, &[0, 99]))
            .await
            .unwrap_err(),
        Unavailable,
        QueryUnavailable,
    )?;
    versioned_reads::advance(
        &fixture.nodes[0],
        &fixture.nodes[2],
        authority(),
        1,
        target(8),
        head,
    )
    .await
    .unwrap();
    let returned = point.observe_point(req(&g3.target, 41)).await?.into_inner();
    assert_eq!(returned.target, req(&g3.target, 41).target);
    assert_eq!(
        returned.outcome,
        Some(Outcome::Present(ProjectionRow { ids: vec![100] }))
    );
    denied(
        point.observe_point(req(&g4.target, 41)).await.unwrap_err(),
        FailedPrecondition,
        IdentityMismatch,
    )?;
    assert_eq!(release_in(&mut fixed, &pinned).await?, first.to_string());
    // Done with the two intermediate fixed views. Keep the original reader
    // alive and leave the normal snapshot slots available to the overlapping calls.
    for session in [current, common] {
        fixed
            .close(wire::FixedCloseRequest {
                context: public_context(),
                session: Some(session),
            })
            .await?;
    }
    // The old RPC has read its native row but has not yet certified the release
    // or constructed its wire response. Hold only this binding and this call.
    let (entered, sampled) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    *old_binding.after_native_read.lock().unwrap() = Some(Box::new(move |position| {
        entered
            .send(position)
            .expect("test still awaits the native read");
        resume
            .recv_timeout(budget)
            .expect("test released the old RPC");
    }));
    let mut old_client = point.clone();
    let old_request = req(&g3.target, 41);
    let old_rpc = tokio::spawn(async move { old_client.observe_point(old_request).await });
    let sampled = tokio::time::timeout(budget, sampled).await??;
    assert_eq!(sampled.applied, cut);
    assert_eq!(sampled.version, 1);

    let latest = record(&g4.target, 46, 4);
    publish(http.local_addr(), 7, Some(&first), &latest).await;
    let fresh = point.observe_point(req(&g4.target, 46)).await?.into_inner();
    assert_eq!(fresh.target, Some((&g4.target).into()));
    assert_eq!(
        (fresh.applied_offset, fresh.partition_version, fresh.outcome),
        (
            46,
            4,
            Some(Outcome::Present(ProjectionRow { ids: vec![210] }))
        )
    );
    denied(
        point.observe_point(req(&g3.target, 41)).await.unwrap_err(),
        FailedPrecondition,
        IdentityMismatch,
    )?;
    assert!(!old_rpc.is_finished());
    release.send(())?;
    let old_result = old_rpc.await??.into_inner();
    assert_eq!(old_result.target, Some((&g3.target).into()));
    assert_eq!(
        (
            old_result.applied_offset,
            old_result.partition_version,
            old_result.outcome
        ),
        (
            41,
            1,
            Some(Outcome::Present(ProjectionRow { ids: vec![100] }))
        )
    );
    assert_eq!(release_in(&mut fixed, &pinned).await?, first.to_string());
    eprintln!("inflight: native G3@41/V1 sampled; HTTP release ordinal=7; fresh G4@46/V4=[210]; fresh G3=IdentityMismatch; resumed G3@41/V1=[100]");
    // A later publication must not retroactively certify an in-flight batch,
    // even when its entire native response matches the newly published cut.
    let at_seven = open_latest(&mut fixed).await?;
    assert_eq!(at_seven.version, 7);
    let request = batch(&g4.target, 58, &[0, 99, 0]);
    let pending = point.observe_batch(request.clone()).await?;
    assert!(!pending
        .metadata()
        .contains_key("velagraph-published-graph-version"));
    assert_eq!(published_batch_graph_version(&request, &pending), None);
    let pending = pending.into_inner();
    assert_eq!(pending.target, request.target);
    assert_eq!((pending.applied_offset, pending.partition_version), (46, 4));
    assert_eq!(
        pending.outcome,
        Some(projection_proto::observe_batch_response::Outcome::Pending(
            Empty {}
        ))
    );

    *log.event.lock().unwrap() = Some(Event {
        previous: 46,
        position: Position { offset: 58, ..cut },
        changes: vec![super::row(211)],
    });
    assert!(new.poll(&ctl)?);
    let (entered, sampled) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    *new_binding.after_native_read.lock().unwrap() = Some(Box::new(move |position| {
        entered
            .send(position)
            .expect("waiting for the batch sample");
        resume
            .recv_timeout(budget)
            .expect("release after publication");
    }));
    let mut client = point.clone();
    let held = request.clone();
    let rpc = tokio::spawn(async move { client.observe_batch(held).await });
    let sample = tokio::time::timeout(budget, sampled).await??;
    assert_eq!(sample.applied, Position { offset: 58, ..cut });
    assert_eq!(sample.version, 5);

    let caught_up = record(&g4.target, 58, 5);
    publish(http.local_addr(), 8, Some(&latest), &caught_up).await;
    let at_eight = open_latest(&mut fixed).await?;
    assert_eq!(at_eight.version, 8);
    assert_eq!(
        release_in(&mut fixed, &at_eight).await?,
        caught_up.to_string()
    );
    assert!(!rpc.is_finished());
    release.send(())?;
    let earlier = rpc.await??;
    assert!(!earlier
        .metadata()
        .contains_key("velagraph-published-graph-version"));
    assert_eq!(published_batch_graph_version(&request, &earlier), None);
    let fresh = point.observe_batch(request.clone()).await?;
    assert_eq!(published_batch_graph_version(&request, &fresh), Some(8));
    assert_eq!(earlier.get_ref(), fresh.get_ref());
    eprintln!(
        "G4 floor=58 sampled={sample:?} held={:?} fresh={:?} body={:?}",
        published_batch_graph_version(&request, &earlier),
        published_batch_graph_version(&request, &fresh),
        fresh.get_ref()
    );
    assert_eq!(
        ready_rows(fresh.into_inner(), &g4.target, 58, 5),
        [Some(vec![211]), None, Some(vec![211])]
    );
    publish(http.local_addr(), 8, Some(&latest), &caught_up).await;
    let retried = open_latest(&mut fixed).await?;
    assert_eq!(retried.version, 8);
    assert_eq!(
        release_in(&mut fixed, &retried).await?,
        caught_up.to_string()
    );
    eprintln!(
        "fixed graph before={} published={} after retry={}",
        at_seven.version, at_eight.version, retried.version
    );
    assert_eq!(release_in(&mut fixed, &at_seven).await?, latest.to_string());
    assert_eq!(connections.load(std::sync::atomic::Ordering::SeqCst), 1);
    eprintln!("connections=1 old=G3:41/V1/[100] wrong_lineage=unavailable G4@41/required44=unavailable G4@44/V2=[200] caller_floor45=pending invalid_cut44/V3_at46/V4=unavailable valid_cut44/V2_at46/V4=[210] coordinator6/common5=unavailable caught_up6=G3/[100] pinned_graph_versions=1,3");
    drop((fixed, point));
    http.shutdown().await;
    service.shutdown().await;
    gateway.shutdown().await;
    fixture.stop().await;
    Ok(())
}

#[cfg(target_os = "linux")]
#[path = "managed_gateway_projection_lease_tests.rs"]
mod lease;
