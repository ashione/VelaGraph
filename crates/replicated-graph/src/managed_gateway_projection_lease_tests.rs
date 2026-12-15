//! The publisher and collector are independent processes; one managed gRPC connection
//! spans the update. A test-only rendezvous pauses a read after its native lease.
use super::*;
use anyhow::Context;
use checkpoint_object_store::projection_publication::{Publisher, Release};
use std::{fs, path::PathBuf, process::Command};

struct Worker {
    root: PathBuf,
    binary: PathBuf,
}
impl Worker {
    fn tick(&self, when: u64) -> anyhow::Result<String> {
        let out = Command::new(&self.binary)
            .arg(self.root.join("cfg"))
            .arg(when.to_string())
            .output()?;
        anyhow::ensure!(out.status.success(), "{out:?}");
        let log = String::from_utf8(out.stdout)?;
        eprintln!("worker tick={when}: {}", log.trim());
        Ok(log)
    }
    fn publish(
        &self,
        when: u64,
        generation: u64,
        offset: u64,
        value: u64,
    ) -> anyhow::Result<(ProjectionTarget, serde_json::Value)> {
        fs::create_dir_all(&self.root)?;
        let cut = Position {
            partition: Partition {
                source: [19; 16],
                pair: 0,
                view: View::First,
            },
            offset,
        };
        let input = self.root.join("input");
        fs::write(
            &input,
            serde_json::to_vec(
                &json!({"cut":cut,"rows":[{"id":0,"entries":[{"id":value,"from":0,"to":10}]},
                    {"id":1,"entries":[{"id":value+1,"from":0,"to":10}]},
                    {"id":2,"entries":[{"id":value+2,"from":10,"to":20}]}]}),
            )?,
        )?;
        fs::write(
            self.root.join("cfg"),
            serde_json::to_vec(
                &json!({"enabled":true,"root":self.root,"snapshot":input,"owner":{"graph":7,"generation":generation},"collect_serving_cache":true,"interval_seconds":10,"estimated_peak_bytes":1048576,"reserve_bytes":0}),
            )?,
        )?;
        self.tick(when)?;
        let r = Release::current(&self.root)?;
        let b = r.build.unwrap();
        let t = ProjectionTarget {
            graph: GraphId(b.owner.graph),
            generation: GraphGeneration(b.owner.generation),
            lineage: b.lineage,
            partition: r.source.cut.partition,
        };
        let mut record = record(&t, r.source.cut.offset, b.partition_version);
        record["publication"] = json!({"checkpoint_id":r.receipt.checkpoint_id, "manifest_sha256":r.receipt.manifest_sha256, "source_sha256":r.source.sha256});
        Ok((t, record))
    }
    fn warm(&self) -> anyhow::Result<()> {
        let out = Command::new(&self.binary)
            .arg("--read-current")
            .arg(&self.root)
            .output()?;
        anyhow::ensure!(out.status.success(), "{out:?}");
        Ok(())
    }
    fn db(&self, tick: u64) -> PathBuf {
        self.root
            .join(format!("leased-read-cache-v1/tick-{tick}/ready/member/db"))
    }
}
fn request(t: &ProjectionTarget, floor: u64) -> ObserveRequest {
    ObserveRequest {
        target: Some(t.into()),
        minimum_offset: Some(floor),
        time: Some(0),
        row_id: Some(0),
        timeout_millis: 15000,
    }
}
fn check(r: projection_proto::ObserveResponse, t: &ProjectionTarget, offset: u64, id: u64) {
    assert_eq!(r.target, Some(t.into()));
    assert_eq!(
        (r.applied_offset, r.partition_version, r.outcome),
        (
            offset,
            1,
            Some(Outcome::Present(ProjectionRow { ids: vec![id] }))
        )
    );
    eprintln!(
        "gRPC graph={} generation={} offset={offset} version=1 value={id}",
        t.graph.0, t.generation.0
    );
}
fn reason(s: tonic::Status, expected: wire::error_detail::Reason) -> anyhow::Result<()> {
    assert_eq!(decode_grpc_error_detail(&s)?.reason, expected as i32);
    eprintln!("gRPC rejected {:?}: {:?}", s.code(), expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires VELAGRAPH_PROJECTION_REBUILD pointing at the real publisher binary"]
async fn leased_publication_survives_cutover_and_collection() -> anyhow::Result<()> {
    exercise_leased_cutover(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires VELAGRAPH_PROJECTION_REBUILD pointing at the real publisher binary"]
async fn leased_batch_survives_cutover_and_collection() -> anyhow::Result<()> {
    exercise_leased_cutover(true).await
}

async fn exercise_leased_cutover(batch_mode: bool) -> anyhow::Result<()> {
    use wire::error_detail::Reason::{IdentityMismatch, QueryUnavailable};
    let _gate = TEST_GATE.lock().await;
    let temp = tempfile::tempdir()?;
    let binary = PathBuf::from(
        std::env::var_os("VELAGRAPH_PROJECTION_REBUILD")
            .context("build projection-rebuild first")?,
    );
    let worker = Worker {
        root: temp.path().join("serving"),
        binary: binary.clone(),
    };
    let impostor = Worker {
        root: temp.path().join("other/serving"),
        binary,
    };
    let (old, r1) = worker.publish(100, 3, 41, 101)?;
    let (other, _) = impostor.publish(100, 3, 41, 999)?;
    assert_ne!(old.lineage, other.lineage);
    let host = Arc::new(Publisher::open(&worker.root, old.graph.0)?);
    let fixture = Fixture::new().await;
    let gateway = fixture.gateway().await;
    let after_pin = Arc::new(Mutex::new(None));
    let server = grpc::bind(
        gateway.state.clone(),
        gateway.stop.subscribe(),
        "127.0.0.1:0".parse()?,
        Duration::from_secs(20),
        Default::default(),
        Some((
            Entity {
                partition: 7,
                id: 1,
            },
            grpc::projection::Candidates::Publisher {
                root: host,
                after_pin: after_pin.clone(),
            },
        )),
    )
    .await?;
    let http = gateway
        .bind_http("127.0.0.1:0".parse()?, Duration::from_secs(5))
        .await?;
    let (addr, connections, _proxy) = counted_gateway_proxy(server.local_addr()).await;
    let conn = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))?
        .connect()
        .await?;
    let mut client = ProjectionServiceClient::new(conn);
    publish(http.local_addr(), 1, None, &r1).await;
    reason(
        client.observe_point(request(&old, 41)).await.unwrap_err(),
        QueryUnavailable,
    )?;
    worker.warm()?;
    impostor.warm()?;
    check(
        client.observe_point(request(&old, 41)).await?.into_inner(),
        &old,
        41,
        101,
    );
    let mut unrelated = r1.clone();
    unrelated["publication"]["manifest_sha256"] = json!("0".repeat(64));
    publish(http.local_addr(), 2, Some(&r1), &unrelated).await;
    reason(
        client.observe_point(request(&old, 41)).await.unwrap_err(),
        QueryUnavailable,
    )?;
    publish(http.local_addr(), 3, Some(&unrelated), &r1).await;
    // The new root resolves to the same catalog and the very same cache files.
    // A textual path and even a matching native lineage cannot authorize it.
    let displaced = temp.path().join("displaced");
    fs::rename(&worker.root, &displaced)?;
    fs::create_dir(&worker.root)?;
    for name in ["current.json", "leased-read-cache-v1"] {
        std::os::unix::fs::symlink(displaced.join(name), worker.root.join(name))?;
    }
    reason(
        client.observe_point(request(&old, 41)).await.unwrap_err(),
        QueryUnavailable,
    )?;
    fs::rename(&worker.root, temp.path().join("replaced"))?;
    fs::rename(displaced, &worker.root)?;
    let mut wrong = old.clone();
    wrong.graph = GraphId(8.try_into()?);
    reason(
        client.observe_point(request(&wrong, 41)).await.unwrap_err(),
        IdentityMismatch,
    )?;
    reason(
        client.observe_point(request(&other, 41)).await.unwrap_err(),
        IdentityMismatch,
    )?;
    // The receipt marker, directory name, graph, generation, source cut and version
    // still match. Only the opened DB's actual native identity distinguishes this copy.
    let original = worker.root.join("original-db");
    fs::rename(worker.db(100), &original)?;
    fs::rename(impostor.db(100), worker.db(100))?;
    reason(
        client.observe_point(request(&old, 41)).await.unwrap_err(),
        QueryUnavailable,
    )?;
    if batch_mode {
        reason(
            client
                .observe_batch(batch(&old, 41, &[0, 1]))
                .await
                .unwrap_err(),
            QueryUnavailable,
        )?;
    }
    fs::rename(worker.db(100), impostor.db(100))?;
    fs::rename(&original, worker.db(100))?;
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (resume, barrier) = std::sync::mpsc::channel();
    *after_pin.lock().unwrap() = Some(Box::new(move || {
        entered.send(()).unwrap();
        barrier.recv_timeout(Duration::from_secs(15)).unwrap();
    }));
    let mut prior = client.clone();
    let old_target = old.clone();
    let pending = tokio::spawn(async move {
        if batch_mode {
            let req = batch(&old_target, 41, &[0, 1, 99, 2, 0]);
            let r = prior.observe_batch(req.clone()).await?;
            assert_eq!(published_batch_graph_version(&req, &r), Some(3));
            let rows = ready_rows(r.into_inner(), &old_target, 41, 1);
            assert_eq!(
                rows,
                [
                    Some(vec![101]),
                    Some(vec![102]),
                    None,
                    Some(vec![]),
                    Some(vec![101])
                ]
            );
            eprintln!("old pinned batch graph V3 G3 offset=41/V1 rows={rows:?}");
        } else {
            check(
                prior
                    .observe_point(request(&old_target, 41))
                    .await?
                    .into_inner(),
                &old_target,
                41,
                101,
            );
        }
        Ok::<(), tonic::Status>(())
    });
    tokio::time::timeout(Duration::from_secs(8), wait).await??;
    let (new, r2) = worker.publish(110, 4, 44, 202)?;
    assert!(worker.db(100).join("CURRENT").is_file());
    reason(
        client.observe_point(request(&old, 41)).await.unwrap_err(),
        QueryUnavailable,
    )?;
    publish(http.local_addr(), 4, Some(&r1), &r2).await;
    worker.warm()?;
    check(
        client.observe_point(request(&new, 44)).await?.into_inner(),
        &new,
        44,
        202,
    );
    if batch_mode {
        let req = batch(&new, 44, &[0, 2, 99, 1, 0]);
        let r = client.observe_batch(req.clone()).await?;
        assert_eq!(published_batch_graph_version(&req, &r), Some(4));
        let rows = ready_rows(r.into_inner(), &new, 44, 1);
        assert_eq!(
            rows,
            [
                Some(vec![202]),
                Some(vec![]),
                None,
                Some(vec![203]),
                Some(vec![202])
            ]
        );
        eprintln!("new batch graph V4 G4 offset=44/V1 rows={rows:?}, old RPC still pinned");
        assert!(!pending.is_finished());
        reason(
            client
                .observe_batch(batch(&old, 41, &[0, 1]))
                .await
                .unwrap_err(),
            IdentityMismatch,
        )?;
        let mut wrong_source = new.clone();
        wrong_source.partition.source = [0; 16];
        reason(
            client
                .observe_batch(batch(&wrong_source, 44, &[1, 0]))
                .await
                .unwrap_err(),
            IdentityMismatch,
        )?;
    }
    assert!(worker.tick(111)?.contains("retained tick-100"));
    resume.send(())?;
    pending.await??;
    assert!(worker.tick(112)?.contains("collected tick-100"));
    assert!(!worker.db(100).exists());
    reason(
        client.observe_point(request(&old, 41)).await.unwrap_err(),
        IdentityMismatch,
    )?;
    check(
        client.observe_point(request(&new, 44)).await?.into_inner(),
        &new,
        44,
        202,
    );
    assert_eq!(connections.load(std::sync::atomic::Ordering::SeqCst), 1);
    server.shutdown().await;
    http.shutdown().await;
    gateway.shutdown().await;
    fixture.stop().await;
    Ok(())
}
