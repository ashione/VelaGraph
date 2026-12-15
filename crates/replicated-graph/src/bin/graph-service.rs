//! Fixed-topology managed HTTP/gRPC preview, defaulting to loopback. This attaches
//! to already activated live managed nodes; it never bootstraps or restores them.
use anyhow::{bail, Context};
use d2_raft::managed_rpc::{Client, Identity};
use replicated_graph::{
    managed_gateway::{Binding, Entity, LocalGraphRoute, RemoteConfig, Service},
    remote::RemoteIdentity,
    routing::{
        directory::{GraphGeneration, GraphId},
        projection::{ProjectionBinding, ProjectionTarget},
    },
};
use serde::Deserialize;
use std::{
    io::{Read, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use velagraph::{
    ordered_projection::replay::{
        OwnedServingProjection, Position, ProjectionLineage, QueryablePosition,
    },
    ExecutionControl,
};

const MAX_CONFIG_BYTES: usize = 64 * 1024;
#[derive(Debug, PartialEq)]
struct Options {
    config: String,
    http: SocketAddr,
    grpc: Option<SocketAddr>,
    timeout_ms: u64,
    drain_timeout_ms: u64,
    allow_insecure_network: bool,
}
fn options(mut args: impl Iterator<Item = String>) -> anyhow::Result<Options> {
    let (mut config, mut http, mut grpc, mut timeout_ms) = (None, None, None, None);
    let mut drain_timeout_ms = None;
    let mut trusted = false;
    let mut allow_insecure_network = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--allow-insecure-development" if !trusted => trusted = true,
            "--allow-insecure-network" if !allow_insecure_network => allow_insecure_network = true,
            "--config" if config.is_none() => {
                config = Some(args.next().context("--config needs a file")?)
            }
            "--http" if http.is_none() => {
                http = Some(
                    args.next()
                        .context("--http needs an address")?
                        .parse::<SocketAddr>()?,
                )
            }
            "--grpc" if grpc.is_none() => {
                grpc = Some(
                    args.next()
                        .context("--grpc needs an address")?
                        .parse::<SocketAddr>()?,
                );
            }
            "--drain-timeout-ms" if drain_timeout_ms.is_none() => {
                drain_timeout_ms = Some(
                    args.next()
                        .context("--drain-timeout-ms needs a value")?
                        .parse::<u64>()?,
                );
            }
            "--timeout-ms" if timeout_ms.is_none() => {
                timeout_ms = Some(
                    args.next()
                        .context("--timeout-ms needs a value")?
                        .parse::<u64>()?,
                )
            }
            _ => bail!("unknown or repeated argument: {arg}"),
        }
    }
    anyhow::ensure!(
        trusted,
        "loopback plaintext service requires --allow-insecure-development"
    );
    let http = http.context("--http is required; no default public listener")?;
    anyhow::ensure!(
        http.ip().is_loopback() || allow_insecure_network,
        "non-loopback --http requires --allow-insecure-network"
    );
    anyhow::ensure!(
        grpc.is_none_or(|address| address.ip().is_loopback()),
        "--grpc must be loopback"
    );
    let timeout_ms = timeout_ms.unwrap_or(15_000);
    anyhow::ensure!(
        (1..=60_000).contains(&timeout_ms),
        "--timeout-ms must be 1..=60000"
    );
    let drain_timeout_ms = drain_timeout_ms.unwrap_or(5_000);
    anyhow::ensure!(
        (1..=60_000).contains(&drain_timeout_ms),
        "--drain-timeout-ms must be 1..=60000"
    );
    Ok(Options {
        config: config.context("--config is required")?,
        http,
        grpc,
        timeout_ms,
        drain_timeout_ms,
        allow_insecure_network,
    })
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    endpoint: SocketAddr,
    identity: Identity,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberEndpoint {
    endpoint: SocketAddr,
    identity: Identity,
    graph_endpoint: SocketAddr,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    path: PathBuf,
    graph: std::num::NonZeroU64,
    generation: std::num::NonZeroU64,
    lineage: ProjectionLineage,
    applied: Position,
    partition_version: u64,
}

impl Checkpoint {
    fn open(self, control: &ExecutionControl) -> anyhow::Result<Arc<ProjectionBinding>> {
        anyhow::ensure!(
            self.path.is_absolute(),
            "projection checkpoint path must be absolute"
        );
        let read = OwnedServingProjection::open_checkpoint(
            &self.path,
            &self.lineage,
            QueryablePosition {
                applied: self.applied,
                version: self.partition_version,
            },
        )
        .context("projection checkpoint verification failed")?;
        let target = ProjectionTarget {
            graph: GraphId(self.graph),
            generation: GraphGeneration(self.generation),
            lineage: self.lineage,
            partition: self.applied.partition,
        };
        Ok(Arc::new(ProjectionBinding::new(target, read, control)?))
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoints {
    record: Entity,
    candidates: [Checkpoint; 2],
}
impl Checkpoints {
    fn open(self, timeout: Duration) -> anyhow::Result<(Entity, [Arc<ProjectionBinding>; 2])> {
        let [a, b] = self.candidates;
        anyhow::ensure!(
            a.graph == b.graph
                && a.applied.partition == b.applied.partition
                && a.generation != b.generation
                && a.lineage != b.lineage,
            "expected two distinct generations and builds for one graph and source partition"
        );
        let control = ExecutionControl::new(Default::default(), timeout)?;
        Ok((self.record, [a.open(&control)?, b.open(&control)?]))
    }
}
#[cfg(all(target_os = "linux", feature = "projection-restore"))]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublisherConfig {
    record: Entity,
    root: PathBuf,
    graph: std::num::NonZeroU64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServiceConfig {
    binding: Binding,
    coordinator: Endpoint,
    members: Vec<MemberEndpoint>,
    fixed_read_membership: Option<FixedReadMembership>,
    projection_checkpoints: Option<Checkpoints>,
    #[cfg(all(target_os = "linux", feature = "projection-restore"))]
    projection_publisher: Option<PublisherConfig>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FixedReadMembership {
    source: Endpoint,
    fallback_source: Option<Endpoint>,
    alternate: Endpoint,
}
fn read_config(path: &Path) -> anyhow::Result<ServiceConfig> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take((MAX_CONFIG_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    anyhow::ensure!(
        bytes.len() <= MAX_CONFIG_BYTES,
        "service configuration exceeds 64 KiB"
    );
    let config: ServiceConfig =
        serde_json::from_slice(&bytes).context("invalid service configuration")?;
    anyhow::ensure!(
        config
            .fixed_read_membership
            .as_ref()
            .is_none_or(|m| m.source.endpoint.ip().is_loopback()
                && m.alternate.endpoint.ip().is_loopback()
                && m.fallback_source
                    .as_ref()
                    .is_none_or(|f| f.endpoint.ip().is_loopback()))
            && config.coordinator.endpoint.ip().is_loopback()
            && config
                .members
                .iter()
                .all(|m| m.endpoint.ip().is_loopback() && m.graph_endpoint.ip().is_loopback()),
        "preview managed/graph routes must all be loopback"
    );
    Ok(config)
}
impl ServiceConfig {
    fn routes(self, deadline: Duration) -> anyhow::Result<(RemoteConfig, Vec<LocalGraphRoute>)> {
        let client = Client::new_grpc;
        let coordinator = client(
            self.coordinator.endpoint,
            self.coordinator.identity,
            deadline,
        )?;
        let mut members = Vec::with_capacity(self.members.len());
        let mut routes = Vec::with_capacity(self.members.len());
        for member in self.members {
            routes.push(LocalGraphRoute {
                endpoint: member.graph_endpoint,
                identity: RemoteIdentity {
                    group: member.identity.group,
                    node: member.identity.node,
                },
                managed_identity: member.identity.clone(),
            });
            members.push(client(member.endpoint, member.identity, deadline)?);
        }
        Ok((
            RemoteConfig {
                coordinator,
                binding: self.binding,
                members,
            },
            routes,
        ))
    }
}
async fn shutdown_signal() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! { result=tokio::signal::ctrl_c()=>result?, _=term.recv()=>{} }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let options = options(std::env::args().skip(1))?;
    let deadline = Duration::from_millis(options.timeout_ms);
    let mut config = read_config(Path::new(&options.config))?;
    #[cfg(all(target_os = "linux", feature = "projection-restore"))]
    let publisher = if let Some(p) = config.projection_publisher.take() {
        anyhow::ensure!(config.projection_checkpoints.is_none() && options.grpc.is_some() && options.http.ip().is_loopback() && p.root.is_absolute()
            && config.binding.cohort.members.iter().any(|m|m.shard==u64::from(p.record.partition)),
            "publisher requires exclusive projection mode, loopback, an absolute root and a configured record partition");
        Some((
            p.record,
            checkpoint_object_store::projection_publication::Publisher::open(&p.root, p.graph)?,
        ))
    } else {
        None
    };
    let projection = if let Some(checkpoints) = config.projection_checkpoints.take() {
        anyhow::ensure!(
            options.grpc.is_some() && options.http.ip().is_loopback(),
            "projection checkpoints require loopback HTTP and gRPC"
        );
        anyhow::ensure!(
            config
                .binding
                .cohort
                .members
                .iter()
                .any(|m| m.shard == u64::from(checkpoints.record.partition)),
            "release vertex partition is outside the configured cohort"
        );
        Some(checkpoints.open(deadline)?)
    } else {
        None
    };
    let membership = config.fixed_read_membership.take();
    let (config, routes) = config.routes(deadline)?;
    let gateway = if let Some(m) = membership {
        Service::remote_local_queries_grpc_with_proof_sources(
            config,
            routes,
            deadline,
            Client::new_grpc(m.source.endpoint, m.source.identity, deadline)?,
            m.fallback_source
                .map(|f| Client::new_grpc(f.endpoint, f.identity, deadline))
                .transpose()?,
            Client::new_grpc(m.alternate.endpoint, m.alternate.identity, deadline)?,
        )
        .await
    } else {
        Service::remote_local_queries_grpc(config, routes, deadline, 3, 1).await
    }
    .context("managed cohort validation failed; not serving")?;
    let bound_http = if options.allow_insecure_network {
        gateway
            .bind_http_trusted_network(options.http, deadline)
            .await
    } else {
        gateway.bind_http(options.http, deadline).await
    };
    let http = match bound_http {
        Ok(http) => http,
        Err(error) => {
            gateway.shutdown().await;
            return Err(error.into());
        }
    };
    #[cfg(all(target_os = "linux", feature = "projection-restore"))]
    let serves_publisher = publisher.is_some();
    let serves_checkpoints = projection.is_some();
    let grpc = if let Some(bind) = options.grpc {
        let bound = match projection {
            Some((record, candidates)) => {
                gateway
                    .bind_grpc_with_published_projections(bind, deadline, record, candidates)
                    .await
            }
            None => {
                #[cfg(all(target_os = "linux", feature = "projection-restore"))]
                if let Some((record, root)) = publisher {
                    gateway
                        .bind_grpc_with_projection_publisher(bind, deadline, record, root)
                        .await
                } else {
                    gateway.bind_grpc(bind, deadline).await
                }
                #[cfg(not(all(target_os = "linux", feature = "projection-restore")))]
                gateway.bind_grpc(bind, deadline).await
            }
        };
        match bound {
            Ok(grpc) => Some(grpc),
            Err(error) => {
                http.shutdown().await;
                gateway.shutdown().await;
                return Err(error.into());
            }
        }
    } else {
        None
    };
    let announce = (|| -> anyhow::Result<()> {
        let mut ready = serde_json::json!({"pid":std::process::id(),"http":http.local_addr(),"grpc":grpc.as_ref().map(|service|service.local_addr()),"grpc_api":grpc.as_ref().map(|_|"velagraph.public.managed.v1"),"state":"serving_live_managed_cohort","api":"velagraph.http.preview1","restore_supported":false,"production_ready":false});
        if serves_checkpoints {
            ready["projection_mode"] = "sealed_checkpoints".into();
        }
        #[cfg(all(target_os = "linux", feature = "projection-restore"))]
        if serves_publisher {
            ready["projection_mode"] = "leased_publisher".into();
        }
        println!("{ready}");
        std::io::stdout().flush()?;
        Ok(())
    })();
    let result = match announce {
        Ok(()) => shutdown_signal().await,
        Err(error) => Err(error),
    };
    // Fence both adapters before awaiting either one. This bounds the whole
    // drain window rather than stacking one grace period per protocol.
    let grace = Duration::from_millis(options.drain_timeout_ms);
    http.begin_drain(grace)?;
    if let Some(grpc) = &grpc {
        grpc.begin_drain(grace)?;
    }
    tokio::join!(http.shutdown(), async {
        if let Some(grpc) = grpc {
            grpc.shutdown().await;
        }
    });
    gateway.shutdown().await;
    result
}
#[cfg(test)]
mod tests {
    use super::*;
    fn parse(args: &[&str]) -> anyhow::Result<Options> {
        options(args.iter().map(|s| s.to_string()))
    }
    #[test]
    fn explicit_loopback_and_opt_in_are_required() {
        assert!(parse(&["--config", "x", "--http", "127.0.0.1:0"]).is_err());
        assert!(parse(&[
            "--allow-insecure-development",
            "--config",
            "x",
            "--http",
            "0.0.0.0:8080"
        ])
        .is_err());
        assert!(parse(&["--allow-insecure-development", "--config", "x"]).is_err());
        assert_eq!(
            parse(&[
                "--allow-insecure-development",
                "--config",
                "x",
                "--http",
                "127.0.0.1:0"
            ])
            .unwrap()
            .timeout_ms,
            15000
        );
    }
    #[test]
    fn external_http_requires_separate_explicit_opt_in() {
        let base = [
            "--allow-insecure-development",
            "--allow-insecure-network",
            "--config",
            "x",
            "--http",
            "192.0.2.2:8080",
        ];
        let selected = parse(&base).unwrap();
        assert!(selected.allow_insecure_network);
        assert_eq!(
            selected.http,
            "192.0.2.2:8080".parse::<SocketAddr>().unwrap()
        );
        let mut duplicate = base.to_vec();
        duplicate.push("--allow-insecure-network");
        assert!(parse(&duplicate).is_err());
        let mut public_grpc = base.to_vec();
        public_grpc.extend(["--grpc", "0.0.0.0:8081"]);
        assert!(parse(&public_grpc).is_err());
        assert!(parse(&[
            "--allow-insecure-network",
            "--config",
            "x",
            "--http",
            "192.0.2.2:8080"
        ])
        .is_err());
    }
    #[test]
    fn grpc_is_optional_explicit_and_loopback_only() {
        let base = [
            "--allow-insecure-development",
            "--config",
            "x",
            "--http",
            "127.0.0.1:0",
        ];
        assert_eq!(parse(&base).unwrap().grpc, None);
        let mut args = base.to_vec();
        args.extend(["--grpc", "127.0.0.1:0"]);
        assert!(parse(&args).unwrap().grpc.unwrap().ip().is_loopback());
        args.extend(["--grpc", "127.0.0.1:1"]);
        assert!(parse(&args).is_err());
        let mut args = base.to_vec();
        args.extend(["--grpc", "0.0.0.0:8081"]);
        assert!(parse(&args).is_err());
        assert!(parse(&[
            "--allow-insecure-development",
            "--config",
            "x",
            "--grpc",
            "127.0.0.1:0"
        ])
        .is_err());
    }
    #[test]
    fn legacy_transport_selection_is_rejected() {
        for flag in ["--internal-grpc", "--internal-tcp"] {
            assert!(parse(&[
                "--allow-insecure-development",
                "--config",
                "x",
                "--http",
                "127.0.0.1:0",
                flag,
            ])
            .is_err());
        }
    }
    #[test]
    fn repeated_flags_and_bad_budgets_reject() {
        for rest in [
            vec!["--drain-timeout-ms", "0"],
            vec!["--drain-timeout-ms", "60001"],
            vec!["--drain-timeout-ms", "1", "--drain-timeout-ms", "1"],
            vec!["--timeout-ms", "0"],
            vec!["--timeout-ms", "60001"],
            vec!["--http", "127.0.0.1:1"],
            vec!["--allow-insecure-development"],
        ] {
            let mut args = vec![
                "--allow-insecure-development",
                "--config",
                "x",
                "--http",
                "127.0.0.1:0",
            ];
            args.extend(rest);
            assert!(parse(&args).is_err());
        }
    }
    #[test]
    fn config_input_is_bounded_and_unknown_fields_reject() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        std::fs::write(&path, vec![b' '; MAX_CONFIG_BYTES + 1]).unwrap();
        assert!(read_config(&path).is_err());
        std::fs::write(&path, b"{\"set_ready\":true}").unwrap();
        assert!(read_config(&path).is_err());
    }
}
