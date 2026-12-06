//! Fixed-topology managed HTTP/gRPC preview, defaulting to loopback. This attaches
//! to already activated live managed nodes; it never bootstraps or restores them.
use anyhow::{bail, Context};
use d2_raft::managed_rpc::{Client, Identity};
use replicated_graph::{
    managed_gateway::{Binding, LocalGraphRoute, RemoteConfig, Service},
    remote::RemoteIdentity,
};
use serde::Deserialize;
use std::{
    io::{Read, Write},
    net::SocketAddr,
    path::Path,
    time::Duration,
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
struct ServiceConfig {
    binding: Binding,
    coordinator: Endpoint,
    members: Vec<MemberEndpoint>,
    fixed_read_membership: Option<FixedReadMembership>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FixedReadMembership {
    source: Endpoint,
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
        config.fixed_read_membership.as_ref().is_none_or(
            |m| m.source.endpoint.ip().is_loopback() && m.alternate.endpoint.ip().is_loopback()
        ) && config.coordinator.endpoint.ip().is_loopback()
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
    let membership = config.fixed_read_membership.take();
    let (config, routes) = config.routes(deadline)?;
    let gateway = if let Some(m) = membership {
        Service::remote_local_queries_grpc_with_fixed_membership(
            config,
            routes,
            deadline,
            Client::new_grpc(m.source.endpoint, m.source.identity, deadline)?,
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
    let grpc = match options.grpc {
        None => None,
        Some(bind) => match gateway.bind_grpc(bind, deadline).await {
            Ok(grpc) => Some(grpc),
            Err(error) => {
                http.shutdown().await;
                gateway.shutdown().await;
                return Err(error.into());
            }
        },
    };
    let announce = (|| -> anyhow::Result<()> {
        println!(
            "{}",
            serde_json::json!({"pid":std::process::id(),"http":http.local_addr(),"grpc":grpc.as_ref().map(|service|service.local_addr()),"grpc_api":grpc.as_ref().map(|_|"velagraph.public.managed.v1"),"state":"serving_live_managed_cohort","api":"velagraph.http.preview1","restore_supported":false,"production_ready":false})
        );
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
