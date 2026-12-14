//! Cold-start acceptance with a private loopback host, a pinned receipt and one retained event.
use super::*;
use crate::routing::{
    directory::GraphGeneration,
    projection::{
        startup::{PublishedProjection, RestoreError},
        ProjectionTarget,
    },
};
use checkpoint_object_store::{
    projection_set::Roster, CreateCapability, Limits, ProjectionCheckpointReader,
    ProjectionCheckpointStore, Receipt,
};
use object_store::local::LocalFileSystem;
use projection_proto::{
    observe_response::Outcome, projection_service_client::ProjectionServiceClient, ObserveRequest,
    ProjectionRow,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    fs,
    io::{Read, Write},
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
};
use velagraph::{
    ordered_projection::{
        replay::{Event, Partition, Position, ProjectionLineage, ReplayBuilder, ReplaySource},
        Entry, RowChange, View,
    },
    ExecutionControl,
};

const HOST: &str =
    "managed_gateway::tests::local_tests::http_directory::projection_process::fixture_host";
const ROOT: &str = "VELA362_PROCESS_ROOT";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Publication {
    graph: std::num::NonZeroU64,
    generation: std::num::NonZeroU64,
    lineage: ProjectionLineage,
    cut: Position,
    receipt: Receipt,
}
impl Publication {
    fn target(&self) -> ProjectionTarget {
        ProjectionTarget {
            graph: GraphId(self.graph),
            generation: GraphGeneration(self.generation),
            lineage: self.lineage.clone(),
            partition: self.cut.partition,
        }
    }
}

// Fixed fixture shape. The source head comes from the complete retained transaction.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Transfer {
    cut: Position,
    commit: Position,
    balances: [u64; 2],
}
fn balance(index: usize, value: u64) -> RowChange {
    RowChange::Set {
        id: 1 + index as u64,
        entries: vec![Entry {
            id: value,
            from: 0,
            to: 2,
        }],
    }
}
// Ordered, retained prefix. An omitted successor cannot supply a watermark or an event.
struct Transfers(Vec<Transfer>);
impl ReplaySource for Transfers {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        Ok(self.0.last().map(|t| t.commit).into_iter().collect())
    }
    fn next_after(&mut self, after: Position) -> velagraph::Result<Option<Event>> {
        if self.0.last().is_some_and(|t| after == t.commit) {
            return Ok(None);
        }
        let transfer =
            self.0.iter().find(|t| t.cut == after).ok_or_else(|| {
                velagraph::Error::InvalidTraversal("missing fixture transfer".into())
            })?;
        if transfer.cut.partition != transfer.commit.partition
            || transfer.cut.offset >= transfer.commit.offset
        {
            return Err(velagraph::Error::InvalidTraversal(
                "discontinuous fixture transfer".into(),
            ));
        }
        Ok(Some(Event {
            position: transfer.commit,
            previous: after.offset,
            changes: transfer
                .balances
                .iter()
                .enumerate()
                .map(|(i, &v)| balance(i, v))
                .collect(),
        }))
    }
}

fn load<T: DeserializeOwned>(path: &Path) -> anyhow::Result<T> {
    let mut data = Vec::new();
    fs::File::open(path)?.take(4097).read_to_end(&mut data)?;
    anyhow::ensure!(data.len() <= 4096, "fixture input exceeds 4 KiB");
    Ok(serde_json::from_slice(&data)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "private child of the receipt-backed process test"]
async fn fixture_host() -> anyhow::Result<()> {
    let Some(root) = std::env::var_os(ROOT) else {
        return Ok(()); // Standalone runs of all ignored tests have no parent fixture.
    };
    let root = PathBuf::from(root);
    let run = PathBuf::from(std::env::var("VELA362_PROCESS_RUN")?);
    let addr: SocketAddr = std::env::var("VELA362_PROCESS_ADDR")?.parse()?;
    anyhow::ensure!(addr.ip().is_loopback());
    let cfg: Publication = load(&run.join("publication.json"))?;
    let transfers: Vec<Transfer> = load(&root.join("retained-transfer.json"))?;
    let count = transfers.len();
    anyhow::ensure!((1..=2).contains(&count));
    let reader = ProjectionCheckpointReader::new(
        Arc::new(LocalFileSystem::new_with_prefix(root.join("bucket"))?),
        "fixture".into(),
        Limits::default(),
    )?;
    let publication = PublishedProjection {
        target: cfg.target(),
        member: "accounts".into(),
        baseline_offset: cfg.cut.offset,
        receipt: cfg.receipt,
    };
    let ctl = ExecutionControl::new(Default::default(), Duration::from_secs(30))?;
    let mut restored = match publication
        .restore(&reader, &run.join("restore"), Transfers(transfers))
        .await
    {
        Ok(replica) => replica,
        Err(e) => {
            let kind = match &e {
                RestoreError::Checkpoint(checkpoint_object_store::Error::Integrity(_)) => {
                    "receipt-integrity"
                }
                RestoreError::Native(velagraph::Error::InvalidTraversal(_)) => "native-identity",
                _ => "unexpected",
            };
            fs::write(run.join("rejected"), kind)?;
            return Err(e.into());
        }
    };
    anyhow::ensure!(
        restored.admit(&ctl)?.is_none(),
        "unreplayed event incorrectly admitted"
    );
    fs::write(run.join("before-replay"), [])?;
    // Explicit parent barrier; EOF terminates the child if the parent disappears.
    let mut command = [0];
    std::io::stdin().read_exact(&mut command)?;
    anyhow::ensure!(command == [b'R']);
    for _ in 0..count {
        anyhow::ensure!(restored.poll(&ctl)?);
    }
    anyhow::ensure!(!restored.poll(&ctl)?);
    let projection = restored
        .admit(&ctl)?
        .ok_or_else(|| anyhow::anyhow!("source floor pending"))?;

    let fixture = Fixture::new().await;
    let gateway = fixture.gateway().await;
    let mut vertex = Vertex::new(1);
    vertex.labels.push("directory_only".into());
    let (meta, data, route) =
        populate_partition(&fixture.cluster, cfg.graph.get(), 1, 207, vec![vertex]).await?;
    let directory = GraphDirectory::new(vec![(
        GraphId(cfg.graph),
        VertexPartitionsV1::new(1)?,
        route,
    )])?;
    let listener = gateway
        .bind_grpc_with_reads(
            addr,
            BUDGET,
            GrpcReadServices {
                directory: Some(Arc::new(directory)),
                projection: Some(Arc::new(projection)),
            },
        )
        .await?;
    fs::write(run.join("listening"), [])?;
    std::io::stdin().read_exact(&mut command)?;
    anyhow::ensure!(command == [b'Q']);
    listener.shutdown().await;
    gateway.shutdown().await;
    for node in [meta, data] {
        fixture
            .cluster
            .in_group(node.group_id())
            .shutdown(&node)
            .await;
    }
    fixture.stop().await;
    Ok(())
}

struct Host(Child);
impl Host {
    fn start(root: &Path, run: &Path, addr: SocketAddr, cfg: &Publication) -> anyhow::Result<Self> {
        fs::create_dir(run)?;
        fs::write(run.join("publication.json"), serde_json::to_vec(cfg)?)?;
        let log = fs::File::create(run.join("host.log"))?;
        Ok(Self(
            Command::new(std::env::current_exe()?)
                .args(["--exact", HOST, "--ignored", "--nocapture"])
                .env(ROOT, root)
                .env("VELA362_PROCESS_RUN", run)
                .env("VELA362_PROCESS_ADDR", addr.to_string())
                .stdin(Stdio::piped())
                .stdout(log.try_clone()?)
                .stderr(log)
                .spawn()?,
        ))
    }
    async fn wait(
        &mut self,
        run: &Path,
        marker: Option<&str>,
    ) -> anyhow::Result<Option<ExitStatus>> {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Some(status) = self.0.try_wait()? {
                    anyhow::ensure!(
                        marker.is_none(),
                        "host exited {status}: {}",
                        fs::read_to_string(run.join("host.log"))?
                    );
                    return Ok(Some(status));
                }
                if marker.is_some_and(|name| run.join(name).is_file()) {
                    return Ok(None);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?
    }
    fn command(&mut self, byte: u8) -> anyhow::Result<()> {
        self.0.stdin.as_mut().unwrap().write_all(&[byte])?;
        Ok(())
    }
}
impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn unbound(addr: SocketAddr) -> anyhow::Result<()> {
    match tokio::time::timeout(BUDGET, tokio::net::TcpStream::connect(addr)).await? {
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => Ok(()),
        other => anyhow::bail!("expected closed listener at {addr}, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receipt_gates_process_listener_and_cold_restart() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let root = root.path();
    let cut = Position {
        partition: Partition {
            source: [19; 16],
            pair: 1,
            view: View::First,
        },
        offset: 41,
    };
    let ctl = ExecutionControl::new(Default::default(), BUDGET)?;
    let mut builder = ReplayBuilder::create(&root.join("builder"), &[cut], false)?;
    builder.append(cut.partition, &[balance(0, 110), balance(1, 90)], &ctl)?;
    builder.finish_partition(cut.partition)?;
    fs::create_dir_all(root.join("stage/accounts"))?;
    builder.checkpoint(&root.join("stage/accounts/db"))?;
    let lineage = builder.lineage()?;
    drop(builder);
    fs::create_dir(root.join("bucket"))?;
    let writer = ProjectionCheckpointStore::new(
        Arc::new(LocalFileSystem::new_with_prefix(root.join("bucket"))?),
        "fixture".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )?;
    let receipt = writer
        .upload_set(
            &root.join("stage"),
            "release",
            &Roster::from([("accounts".into(), vec![cut])]),
        )
        .await?;
    let transfer = Transfer {
        cut,
        commit: Position { offset: 44, ..cut },
        balances: [85, 115],
    };
    fs::write(
        root.join("retained-transfer.json"),
        serde_json::to_vec(&[transfer])?,
    )?;
    let mut cfg = Publication {
        graph: 7.try_into()?,
        generation: 3.try_into()?,
        lineage,
        cut,
        receipt,
    };
    let addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let digest = cfg.receipt.manifest_sha256.clone();
    let good_lineage = cfg.lineage.clone();
    for kind in ["receipt-integrity", "native-identity"] {
        if kind == "receipt-integrity" {
            cfg.receipt.manifest_sha256 = "0".repeat(64);
        } else {
            cfg.lineage = ReplayBuilder::create(&root.join("other"), &[cut], false)?.lineage()?;
        }
        let run = root.join(kind);
        let mut host = Host::start(root, &run, addr, &cfg)?;
        assert!(!host.wait(&run, None).await?.unwrap().success());
        assert_eq!(fs::read_to_string(run.join("rejected"))?, kind);
        assert!(!run.join("listening").exists());
        if kind == "native-identity" {
            assert!(run.join("restore/ready/accounts/db/CURRENT").is_file());
        }
        unbound(addr).await?;
        cfg.receipt.manifest_sha256.clone_from(&digest);
        cfg.lineage.clone_from(&good_lineage);
    }

    let mut first = None;
    for boot in ["first", "restart"] {
        let run = root.join(boot);
        let mut host = Host::start(root, &run, addr, &cfg)?;
        host.wait(&run, Some("before-replay")).await?;
        unbound(addr).await?;
        host.command(b'R')?;
        host.wait(&run, Some("listening")).await?;
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))?
            .timeout(BUDGET)
            .connect()
            .await?;
        let mut directory = DirectoryServiceClient::new(channel.clone());
        let mut projection = ProjectionServiceClient::new(channel);
        let mut rows = Vec::new();
        for (id, amount) in [(1, 85), (2, 115)] {
            let request = ObserveRequest {
                target: Some((&cfg.target()).into()),
                minimum_offset: Some(44),
                time: Some(0),
                row_id: Some(id),
                timeout_millis: 3000,
            };
            let point = projection
                .observe_point(request.clone())
                .await?
                .into_inner();
            assert_eq!(point.target, request.target);
            assert_eq!((point.applied_offset, point.partition_version), (44, 2));
            assert_eq!(
                point.outcome,
                Some(Outcome::Present(ProjectionRow { ids: vec![amount] }))
            );
            rows.push(point);
            let vertex = directory
                .get_vertex(DirectoryVertexRequest {
                    graph_id: 7,
                    vertex_id: Some(id),
                    timeout_millis: 3000,
                    expected_graph_generation: None,
                    include_graph_generation: false,
                })
                .await?
                .into_inner()
                .vertex;
            if id == 1 {
                assert_eq!(vertex.unwrap().labels, ["directory_only"]);
            } else {
                assert!(vertex.is_none());
            }
        }
        eprintln!(
            "{boot} client_pid={} host_pid={} address={addr} offset=44 version=2 rows=[85,115]",
            std::process::id(),
            host.0.id()
        );
        if let Some((pid, previous)) = &first {
            assert_ne!(*pid, host.0.id());
            assert_eq!(&rows, previous);
            host.command(b'Q')?;
            assert!(host.wait(&run, None).await?.unwrap().success());
        } else {
            first = Some((host.0.id(), rows));
            host.0.kill()?;
            assert!(!host.wait(&run, None).await?.unwrap().success());
        }
        unbound(addr).await?;
    }
    Ok(())
}

#[path = "managed_gateway_projection_innodb_tests.rs"]
mod innodb;
