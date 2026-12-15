//! Caller-managed, single-partition release record used by publication and write admission.
use super::*;
use futures::{stream, StreamExt};
use projection::projection_service_client::ProjectionServiceClient;
use replicated_graph::managed_gateway::projection_proto as projection;
use tokio::sync::oneshot;
use velagraph::{
    ordered_projection::{
        replay::{Event, Partition, Position, ReplayBuilder, ReplayReplica, ReplaySource},
        Entry, RowChange, View,
    },
    ExecutionControl,
};

#[path = "publication_visibility.rs"]
mod visibility;

const SUBMIT: &str = "/preview1/writes:submit";
const STATUS: &str = "/preview1/writes:status";
type Fixed = pb::fixed_session_service_client::FixedSessionServiceClient<tonic::transport::Channel>;

struct CheckpointCut(Position);
impl ReplaySource for CheckpointCut {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        Ok(vec![self.0])
    }
    fn next_after(&mut self, _: Position) -> velagraph::Result<Option<Event>> {
        Ok(None)
    }
}

fn admitted_release(
    root: &Path,
    generation: u64,
    offset: u64,
    value: u64,
) -> anyhow::Result<Value> {
    let partition = Partition {
        source: [21; 16],
        pair: 0,
        view: View::First,
    };
    let cut = Position { partition, offset };
    let ctl = ExecutionControl::new(Default::default(), BUDGET)?;
    let mut build = ReplayBuilder::create(&root.join("build"), &[cut], false)?;
    // Two native versions at the new baseline distinguish an unproved older pair.
    build.append(partition, &[], &ctl)?;
    build.append(
        partition,
        &[RowChange::Set {
            id: 0,
            entries: vec![Entry {
                id: value,
                from: 0,
                to: 10,
            }],
        }],
        &ctl,
    )?;
    build.finish_partition(partition)?;
    let lineage = build.lineage()?;
    let checkpoint = root.join("checkpoint");
    build.checkpoint(&checkpoint)?;
    let replica = ReplayReplica::open(&checkpoint, false)?;
    let serving = replica
        .admit(&mut CheckpointCut(cut), &ctl)?
        .context("replica not ready")?;
    let point = serving.observe_point_at_least_in_lineage(&lineage, cut, 0, 0, &ctl)?;
    assert_eq!(point.position.applied, cut);
    assert_eq!(point.row.unwrap().ids, Some(vec![value]));
    Ok(
        json!({"graph":7,"generation":generation,"lineage":point.lineage,
              "applied":point.position.applied,"partition_version":point.position.version}),
    )
}

fn text_value(s: &str) -> Value {
    json!({"type":"text","value":s})
}
fn release_value(record: &Value) -> Value {
    text_value(&record.to_string())
}
fn matches(v: Value) -> Value {
    json!({"type":"value","value":v})
}
fn guarded(id: u8, release: &Value, previous: &str, next: &str) -> Value {
    // The release row participates in the same conditional batch as the payload.
    // Store the request id there so successful writes have an independently observable effect.
    let request_id = format!("{id:02x}").repeat(16);
    json!({"external_id": request_id, "mutation":{"type":"patch_vertices_if","rows":[
        {"vertex":{"partition":7,"id":"1"},"conditions":{"release":matches(release_value(release))},
         "patch":{"set":{"last_request":text_value(&request_id)},"remove":[]}},
        {"vertex":{"partition":7,"id":"2"},"conditions":{"payload":matches(text_value(previous))},
         "patch":{"set":{"payload":text_value(next)},"remove":[]}}
    ]}})
}

async fn open(fixed: &mut Fixed) -> anyhow::Result<pb::FixedSession> {
    Ok(fixed
        .open(pb::FixedOpenRequest {
            context: context(),
            version: None,
            ttl_millis: 60_000,
        })
        .await?
        .into_inner()
        .session
        .unwrap())
}
async fn property(
    fixed: &mut Fixed,
    s: &pb::FixedSession,
    id: u64,
    key: &str,
) -> anyhow::Result<String> {
    let result = fixed
        .traverse(fixed_request(s, &format!("g.V({id}).values('{key}')")))
        .await?
        .into_inner();
    assert_eq!(result.session.as_ref(), Some(s));
    let rows = result.data.unwrap().rows;
    let [pb::Row {
        kind: Some(pb::row::Kind::Value(row)),
    }] = rows.as_slice()
    else {
        anyhow::bail!("unexpected rows: {rows:?}");
    };
    assert_eq!(
        row.source.as_ref().unwrap().kind,
        Some(pb::qualified_element::Kind::Vertex(pb::Entity {
            partition: 7,
            id
        }))
    );
    let Some(pb::scalar::Kind::Text(value)) = &row.value.as_ref().unwrap().kind else {
        anyhow::bail!("unexpected scalar: {row:?}");
    };
    Ok(value.clone())
}

fn point_request(release: &Value) -> anyhow::Result<projection::ObserveRequest> {
    let pos: Position = serde_json::from_value(release["applied"].clone())?;
    Ok(projection::ObserveRequest {
        target: Some(projection::Target {
            graph_id: release["graph"].as_u64().unwrap(),
            generation: release["generation"].as_u64().unwrap(),
            lineage: serde_json::from_value(release["lineage"].clone())?,
            source: pos.partition.source.into(),
            pair: Some(pos.partition.pair),
            view: projection::View::First as i32,
        }),
        minimum_offset: Some(0),
        row_id: Some(0),
        time: Some(0),
        timeout_millis: 3000,
    })
}
type Point = ProjectionServiceClient<tonic::transport::Channel>;
async fn assert_point(client: &mut Point, release: &Value, value: u64) -> anyhow::Result<()> {
    let request = point_request(release)?;
    let r = client.observe_point(request.clone()).await?.into_inner();
    assert_eq!(r.target, request.target);
    assert_eq!(
        r.applied_offset,
        release["applied"]["offset"].as_u64().unwrap()
    );
    assert_eq!(
        r.partition_version,
        release["partition_version"].as_u64().unwrap()
    );
    assert_eq!(
        r.outcome,
        Some(projection::observe_response::Outcome::Present(
            projection::ProjectionRow { ids: vec![value] }
        ))
    );
    Ok(())
}

fn release_patch(id: u8, old: &Value, next: &Value) -> Value {
    json!({"external_id":format!("{id:02x}").repeat(16),"mutation":{"type":"patch_vertex_if","vertex":{"partition":7,"id":"1"},
        "conditions":{"release":matches(release_value(old))},"patch":{"set":{"release":release_value(next)},"remove":[]}}})
}

async fn replace_release(
    addr: SocketAddr,
    id: u8,
    old: &Value,
    next: &Value,
) -> anyhow::Result<()> {
    let patch = release_patch(id, old, next);
    let (code, r) = post(addr, SUBMIT, patch).await?;
    assert_eq!(code, 200, "{r}");
    assert_eq!(r["result"]["status"]["type"], "committed");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn published_release_guards_delayed_http_batch_and_original_receipt() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let old_build = tempfile::tempdir_in(root.path())?;
    let next_build = tempfile::tempdir_in(root.path())?;
    let g3 = admitted_release(old_build.path(), 3, 41, 100)?;
    let g4 = admitted_release(next_build.path(), 4, 44, 200)?;
    assert_ne!(g3["lineage"], g4["lineage"]);
    let (c, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let config = root.path().join("service.json");
    let mut candidates = [g3.clone(), g4.clone()];
    candidates[0]["path"] = json!(old_build.path().join("checkpoint"));
    candidates[1]["path"] = json!(next_build.path().join("checkpoint"));
    let settings = json!({"binding":binding(),"coordinator":{"endpoint":c.ready.control,"identity":identity(9)},"members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},{"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}],
        "projection_checkpoints":{"record":{"partition":7,"id":1},"candidates":candidates}});
    let mut wrong = settings.clone();
    wrong["projection_checkpoints"]["candidates"][1]["path"] = candidates[0]["path"].clone();
    // Use the right baseline with the wrong physical ID: only the lineage check can reject it.
    wrong["projection_checkpoints"]["candidates"][1]["applied"] = g3["applied"].clone();
    let mut wrong_version = settings.clone();
    wrong_version["projection_checkpoints"]["candidates"][1]["partition_version"] = json!(1);
    for (case, settings) in [("wrong-build", wrong), ("wrong-version", wrong_version)] {
        fs::write(&config, serde_json::to_vec(&settings)?)?;
        let output = root.path().join(format!("{case}.stdout"));
        let error = ServiceProcess::start(&config, output.clone())
            .await
            .err()
            .context("invalid checkpoint unexpectedly served")?;
        assert!(
            error.to_string().contains("service exited before announce"),
            "{error:#}"
        );
        assert!(fs::read(output)?.is_empty());
    }
    fs::write(&config, serde_json::to_vec(&settings)?)?;
    let mut service = ServiceProcess::start(&config, root.path().join("gateway.stdout")).await?;
    let announcement: Value =
        serde_json::from_slice(&fs::read(root.path().join("gateway.stdout"))?)?;
    assert_eq!(announcement["projection_mode"], "sealed_checkpoints");
    let addr = service.address;
    let channel = grpc_channel(service.grpc).await?;
    let mut fixed = Fixed::new(channel.clone());
    let mut point = Point::new(channel);
    let missing = point.observe_point(point_request(&g3)?).await.unwrap_err();
    assert_reason(&missing, pb::error_detail::Reason::QueryUnavailable);
    for (id, properties) in [
        (1, json!({"release":release_value(&g3)})),
        (2, json!({"payload":text_value("seed")})),
    ] {
        let mut seed = vertex(id, 7, &id.to_string());
        seed["mutation"]["vertex"]["properties"] = properties;
        let (code, r) = post(addr, SUBMIT, seed).await?;
        assert_eq!(code, 200, "{r}");
    }
    let first = guarded(3, &g3, "seed", "old");
    let (code, raw_ack) = submit_without_ack(addr, &first).await?;
    assert_eq!(code, 200, "{raw_ack}");
    let (code, receipt) = post(addr, STATUS, first.clone()).await?;
    assert_eq!((code, &receipt), (200, &raw_ack));
    assert_eq!(
        receipt["result"]["status"],
        json!({"type":"committed","ordinal":"3","visible":true})
    );
    let old = open(&mut fixed).await?;
    assert_eq!(old.version, 3);
    assert_point(&mut point, &g3, 100).await?;
    let selected: Value = serde_json::from_str(&property(&mut fixed, &old, 1, "release").await?)?;
    assert_eq!(selected, g3);
    let stale = guarded(4, &selected, "old", "stale");
    let mut prefix = serde_json::to_vec(&stale)?;
    let last = prefix.pop().unwrap();
    let (waiting_tx, waiting) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let body = stream::once(async move { Ok::<_, std::io::Error>(prefix) }).chain(stream::once(
        async move {
            let _ = waiting_tx.send(());
            released.await.map_err(std::io::Error::other)?;
            Ok(vec![last])
        },
    ));
    let delayed = tokio::spawn(post_body(addr, SUBMIT, Body::from_stream(body)));
    tokio::time::timeout(BUDGET, waiting).await??;
    let publish = json!({"external_id":"05".repeat(16),"mutation":{"type":"patch_vertex_if","vertex":{"partition":7,"id":"1"},
        "conditions":{"release":matches(release_value(&selected))},"patch":{"set":{"release":release_value(&g4)},"remove":[]}}});
    let (code, r) = post(addr, SUBMIT, publish).await?;
    assert_eq!(code, 200, "{r}");
    assert_eq!(r["result"]["status"]["ordinal"], "4");
    // This Submit is still in flight. The fixed session and the new point ride
    // one channel to the same graph-service while the old body is incomplete.
    assert_eq!(
        property(&mut fixed, &old, 1, "release").await?,
        g3.to_string()
    );
    assert_point(&mut point, &g4, 200).await?;
    let retired = point.observe_point(point_request(&g3)?).await.unwrap_err();
    assert_reason(&retired, pb::error_detail::Reason::IdentityMismatch);
    release
        .send(())
        .map_err(|_| anyhow!("request ended before cutover"))?;
    let (code, error) = delayed.await??;
    assert_eq!(
        (code, &error["error"]["code"]),
        (409, &json!("precondition_failed"))
    );
    let (code, missing) = post(addr, STATUS, stale).await?;
    assert_eq!(code, 200, "{missing}");
    assert_eq!(missing["result"]["transaction_id"], Value::Null);
    assert_eq!(missing["result"]["status"], json!({"type":"absent"}));
    let after = open(&mut fixed).await?;
    assert_eq!(after.version, 4);
    assert_eq!(
        property(&mut fixed, &after, 1, "release").await?,
        g4.to_string()
    );
    assert_eq!(
        property(&mut fixed, &after, 1, "last_request").await?,
        "03".repeat(16)
    );
    assert_eq!(property(&mut fixed, &after, 2, "payload").await?, "old");

    // Reject an otherwise current request for which only one identity component differs.
    for (i, key) in [
        "graph",
        "generation",
        "lineage",
        "applied",
        "partition_version",
    ]
    .into_iter()
    .enumerate()
    {
        let mut wrong = g4.clone();
        wrong[key] = match key {
            "graph" | "partition_version" => json!(99),
            _ => g3[key].clone(),
        };
        let write = guarded(20 + i as u8, &wrong, "old", "bad");
        let (code, error) = post(addr, SUBMIT, write.clone()).await?;
        assert_eq!(
            (code, &error["error"]["code"]),
            (409, &json!("precondition_failed")),
            "{key}"
        );
        let (code, missing) = post(addr, STATUS, write).await?;
        assert_eq!(code, 200, "{missing}");
        assert_eq!(missing["result"]["status"]["type"], "absent");
    }
    for path in [STATUS, SUBMIT] {
        assert_eq!(
            post(addr, path, first.clone()).await?,
            (200, receipt.clone())
        );
        let retagged = guarded(3, &g4, "seed", "old");
        let (code, error) = post(addr, path, retagged).await?;
        assert_eq!(
            (code, &error["error"]["code"]),
            (409, &json!("identity_mismatch"))
        );
    }
    let next = guarded(6, &g4, "old", "new");
    let (code, ack) = post(addr, SUBMIT, next.clone()).await?;
    assert_eq!(code, 200, "{ack}");
    assert_eq!(ack["result"]["status"]["ordinal"], "5");
    assert_eq!(post(addr, SUBMIT, next).await?, (200, ack.clone()));
    let current = open(&mut fixed).await?;
    assert_eq!(current.version, 5);
    for (s, release, payload) in [(&old, &g3, "old"), (&current, &g4, "new")] {
        assert_eq!(
            property(&mut fixed, s, 1, "release").await?,
            release.to_string()
        );
        assert_eq!(property(&mut fixed, s, 2, "payload").await?, payload);
    }
    assert_eq!(
        property(&mut fixed, &current, 1, "last_request").await?,
        "06".repeat(16)
    );
    eprintln!("G3 {g3} lost ACK recovered={receipt}; G4 {g4} cutover=4 delayed HTTP=409/status absent; new={ack}; fixed versions 3/5 old/new");
    let mut future = g4.clone();
    future["applied"]["offset"] = json!(45);
    replace_release(addr, 31, &g4, &future).await?;
    let err = point.observe_point(point_request(&g4)?).await.unwrap_err();
    assert_reason(&err, pb::error_detail::Reason::QueryUnavailable);
    let mut unknown = g4.clone();
    unknown["lineage"] = g3["lineage"].clone();
    replace_release(addr, 32, &future, &unknown).await?;
    for release in [&g3, &g4] {
        let err = point
            .observe_point(point_request(release)?)
            .await
            .unwrap_err();
        assert_reason(&err, pb::error_detail::Reason::QueryUnavailable);
    }
    let mut historical = g4.clone();
    historical["applied"]["offset"] = json!(43);
    historical["partition_version"] = json!(1);
    replace_release(addr, 33, &unknown, &historical).await?;
    service.graceful_stop().await?;
    let mut restarted =
        ServiceProcess::start(&config, root.path().join("restarted.stdout")).await?;
    let mut cold = Point::new(grpc_channel(restarted.grpc).await?);
    let err = cold.observe_point(point_request(&g4)?).await.unwrap_err();
    assert_reason(&err, pb::error_detail::Reason::QueryUnavailable);
    replace_release(restarted.address, 34, &historical, &g4).await?;
    assert_point(&mut cold, &g4, 200).await?;
    eprintln!("graph-service: G3=[100], G4=[200] during held Submit; missing/incorrect release and floor45 rejected; fresh PID rejected 43/V1 at native 44/V2, republished 44/V2 served [200]");
    restarted.graceful_stop().await?;
    Ok(())
}

#[cfg(all(target_os = "linux", feature = "projection-restore"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires VELAGRAPH_PROJECTION_REBUILD pointing at the real publisher binary"]
async fn graph_service_serves_a_warm_bound_publisher_after_restart() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("publisher");
    fs::create_dir(&root)?;
    let timer = std::env::var_os("VELAGRAPH_PROJECTION_REBUILD")
        .context("build projection-rebuild first")?;
    let cut = Position {
        partition: Partition {
            source: [21; 16],
            pair: 0,
            view: View::First,
        },
        offset: 41,
    };
    let input = temp.path().join("input");
    fs::write(
        &input,
        serde_json::to_vec(
            &json!({"cut":cut,"rows":[{"id":0,"entries":[{"id":101,"from":0,"to":10}]}]}),
        )?,
    )?;
    let cfg = temp.path().join("timer.json");
    fs::write(
        &cfg,
        serde_json::to_vec(
            &json!({"enabled":true,"root":root,"snapshot":input,"owner":{"graph":7,"generation":3},"collect_serving_cache":true,"interval_seconds":10,"estimated_peak_bytes":1048576,"reserve_bytes":0}),
        )?,
    )?;
    let result = std::process::Command::new(&timer)
        .arg(&cfg)
        .arg("100")
        .output()?;
    anyhow::ensure!(result.status.success(), "{result:?}");
    let r: Value = serde_json::from_slice(&fs::read(root.join("current.json"))?)?;
    let published = json!({"graph":r["build"]["owner"]["graph"],"generation":r["build"]["owner"]["generation"],
        "lineage":r["build"]["lineage"],"partition_version":r["build"]["partition_version"],"applied":r["source"]["cut"],
        "publication":{"checkpoint_id":r["receipt"]["checkpoint_id"],"manifest_sha256":r["receipt"]["manifest_sha256"],"source_sha256":r["source"]["sha256"]}});
    let (c, a, b) = tokio::try_join!(
        NodeProcess::start(9, true),
        NodeProcess::start(7, true),
        NodeProcess::start(8, true)
    )?;
    let config = temp.path().join("gateway.json");
    let settings = json!({"binding":binding(),"coordinator":{"endpoint":c.ready.control,"identity":identity(9)},"members":[{"endpoint":a.ready.control,"identity":identity(7),"graph_endpoint":a.ready.graph},{"endpoint":b.ready.control,"identity":identity(8),"graph_endpoint":b.ready.graph}],
        "projection_publisher":{"record":{"partition":7,"id":1},"root":root,"graph":7}});
    fs::write(&config, serde_json::to_vec(&settings)?)?;
    for start in 0..2 {
        let path = temp.path().join(format!("gateway-{start}.stdout"));
        let mut server = ServiceProcess::start(&config, path.clone()).await?;
        let announced: Value = serde_json::from_slice(&fs::read(path)?)?;
        assert_eq!(announced["projection_mode"], "leased_publisher");
        let mut point = Point::new(grpc_channel(server.grpc).await?);
        if start == 0 {
            let mut seed = vertex(1, 7, "1");
            seed["mutation"]["vertex"]["properties"] = json!({"release":release_value(&published)});
            let (code, body) = post(server.address, SUBMIT, seed).await?;
            assert_eq!(code, 200, "{body}");
            assert_reason(
                &point
                    .observe_point(point_request(&published)?)
                    .await
                    .unwrap_err(),
                pb::error_detail::Reason::QueryUnavailable,
            );
            let warm = std::process::Command::new(&timer)
                .arg("--read-current")
                .arg(&root)
                .output()?;
            anyhow::ensure!(warm.status.success(), "{warm:?}");
        }
        assert_point(&mut point, &published, 101).await?;
        eprintln!("graph-service pid={} start={start}: leased_publisher graph=7 generation=3 offset=41 version=1 row=[101]",announced["pid"]);
        server.graceful_stop().await?;
    }
    Ok(())
}
