//! Verify the prototype across three real OS processes and gRPC Raft sockets.
//!
//! The processes are started from the `d2-node` binary. No node shares memory
//! with another node or with the test driver.

use std::collections::BTreeMap;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use tempfile::TempDir;

use anyhow::{bail, Context};
use d2_raft::{send_control, ControlRequest, ControlResponse, NodeStatus};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout, Instant};

#[derive(Debug)]
struct NodeProcess {
    child: Child,
}

impl NodeProcess {
    fn spawn(
        id: u64,
        raft: &str,
        control: &str,
        data_dir: &str,
        bootstrap: Option<&str>,
    ) -> anyhow::Result<Self> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_d2-node"));
        command.args([
            "--id",
            &id.to_string(),
            "--raft",
            raft,
            "--control",
            control,
            "--data-dir",
            data_dir,
        ]);
        if let Some(members) = bootstrap {
            command.args(["--bootstrap", members]);
        }
        let child = command
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .with_context(|| format!("spawn d2-node {id}"))?;
        Ok(Self { child })
    }

    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for NodeProcess {
    fn drop(&mut self) {
        self.kill();
    }
}

async fn reserve_ports(count: usize) -> anyhow::Result<Vec<u16>> {
    let mut listeners = Vec::with_capacity(count);
    for _ in 0..count {
        listeners.push(TcpListener::bind("127.0.0.1:0").await?);
    }
    let ports = listeners
        .iter()
        .map(|listener| listener.local_addr().map(|addr| addr.port()))
        .collect::<Result<Vec<_>, _>>()?;
    drop(listeners);
    Ok(ports)
}

async fn wait_ready(control: &str, timeout_ms: u64) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        if send_control(control, ControlRequest::Status).await.is_ok() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!("control port {control} did not become ready");
        }
        sleep(Duration::from_millis(50)).await;
    }
}

async fn status(control: &str) -> anyhow::Result<NodeStatus> {
    match send_control(control, ControlRequest::Status).await? {
        ControlResponse::Status(status) => Ok(status),
        other => bail!("unexpected status response: {other:?}"),
    }
}

fn cli_raft_status(control: &str) -> anyhow::Result<NodeStatus> {
    let output = Command::new(env!("CARGO_BIN_EXE_d2-ctl"))
        .args([control, "status"])
        .output()?;
    anyhow::ensure!(
        output.status.success(),
        "status CLI: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    match serde_json::from_slice(&output.stdout)? {
        ControlResponse::Status(status) => Ok(status),
        other => bail!("unexpected CLI response: {other:?}"),
    }
}

async fn leader_of(controls: &BTreeMap<u64, String>, timeout_ms: u64) -> anyhow::Result<u64> {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        for (id, control) in controls {
            if let Ok(status) = status(control).await {
                if status.leader == Some(*id) {
                    return Ok(*id);
                }
            }
        }
        if Instant::now() >= deadline {
            bail!("no process reported itself as leader");
        }
        sleep(Duration::from_millis(50)).await;
    }
}

async fn write(control: &str, key: &str, value: &str) -> anyhow::Result<u64> {
    match send_control(
        control,
        ControlRequest::Write {
            key: key.to_owned(),
            value: value.to_owned(),
        },
    )
    .await?
    {
        ControlResponse::Index(index) => Ok(index),
        other => bail!("unexpected write response: {other:?}"),
    }
}

async fn wait_value(
    control: &str,
    key: &str,
    expected: &str,
    timeout_ms: u64,
) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        match send_control(
            control,
            ControlRequest::Get {
                key: key.to_owned(),
            },
        )
        .await?
        {
            ControlResponse::Value(Some(value)) if value == expected => return Ok(()),
            ControlResponse::Value(_) | ControlResponse::Err(_) => {}
            other => bail!("unexpected get response: {other:?}"),
        }
        if Instant::now() >= deadline {
            bail!("{control} did not expose {key}={expected}");
        }
        sleep(Duration::from_millis(50)).await;
    }
}

async fn scenario() -> anyhow::Result<()> {
    let mut nodes = BTreeMap::new();
    let mut raft_addrs = BTreeMap::new();
    let mut control_addrs = BTreeMap::new();
    let mut data_dirs: BTreeMap<u64, TempDir> = BTreeMap::new();
    let ports = reserve_ports(6).await?;
    for (index, id) in (1_u64..=3).enumerate() {
        raft_addrs.insert(id, format!("127.0.0.1:{}", ports[index * 2]));
        control_addrs.insert(id, format!("127.0.0.1:{}", ports[index * 2 + 1]));
        data_dirs.insert(id, tempfile::tempdir()?);
    }
    // Grow membership through the typed control endpoint, rather than only
    // exercising a startup bootstrap shortcut.
    let bootstrap_spec = format!("1={}", raft_addrs[&1]);
    for id in 1..=3 {
        let bootstrap = (id == 1).then_some(bootstrap_spec.as_str());
        let data_dir = data_dirs[&id].path().to_string_lossy().into_owned();
        nodes.insert(
            id,
            NodeProcess::spawn(
                id,
                &raft_addrs[&id],
                &control_addrs[&id],
                &data_dir,
                bootstrap,
            )?,
        );
    }
    for control in control_addrs.values() {
        wait_ready(control, 10_000).await?;
    }

    let leader = leader_of(&control_addrs, 10_000).await?;
    assert_eq!(leader, 1);
    for id in [2, 3] {
        assert!(matches!(
            send_control(
                &control_addrs[&leader],
                ControlRequest::AddLearner {
                    id,
                    addr: raft_addrs[&id].clone(),
                    blocking: true,
                }
            )
            .await?,
            ControlResponse::Index(_)
        ));
    }
    assert!(matches!(
        send_control(
            &control_addrs[&leader],
            ControlRequest::ChangeMembership {
                ids: [1, 2, 3].into_iter().collect(),
            }
        )
        .await?,
        ControlResponse::Index(_)
    ));
    for i in 0..50 {
        write(
            &control_addrs[&leader],
            &format!("k{i:02}"),
            &format!("v{i:02}"),
        )
        .await?;
    }
    assert!(
        matches!(send_control(&control_addrs[&leader], ControlRequest::Read {
        key: "k49".into(),
    }).await?, ControlResponse::Value(Some(value)) if value == "v49")
    );
    for control in control_addrs.values() {
        for i in [0_usize, 49] {
            wait_value(control, &format!("k{i:02}"), &format!("v{i:02}"), 10_000).await?;
        }
    }

    let observed = cli_raft_status(&control_addrs[&leader])?;
    assert_eq!(observed.id, leader);
    let before = observed.raft.context("leader Raft observation")?;
    assert_eq!(before.role, openraft::ServerState::Leader);

    let mut incarnations = BTreeMap::new();
    for (id, address) in &control_addrs {
        let status = cli_raft_status(address)?;
        assert_eq!(status.id, *id);
        let token = status
            .raft
            .and_then(|v| v.incarnation)
            .context("missing incarnation")?;
        assert!(
            !incarnations.values().any(|v| *v == token),
            "two nodes share an incarnation"
        );
        incarnations.insert(*id, token);
    }
    assert_eq!(before.incarnation, Some(incarnations[&leader]));

    // Kill the leader process; the two remaining processes must elect a leader.
    let mut old_leader = nodes.remove(&leader).context("leader process")?;
    old_leader.kill();
    let remaining: BTreeMap<u64, String> = control_addrs
        .iter()
        .filter(|(id, _)| **id != leader)
        .map(|(id, addr)| (*id, addr.clone()))
        .collect();
    let new_leader = leader_of(&remaining, 10_000).await?;
    write(&control_addrs[&new_leader], "after", "failover").await?;
    for control in remaining.values() {
        wait_value(control, "after", "failover", 10_000).await?;
    }

    let observed = cli_raft_status(&control_addrs[&new_leader])?;
    assert_eq!(
        (observed.id, observed.leader),
        (new_leader, Some(new_leader))
    );
    let after = observed.raft.context("new leader Raft observation")?;
    assert_eq!(after.role, openraft::ServerState::Leader);
    assert!(after.term > before.term);
    assert_eq!(after.incarnation, Some(incarnations[&new_leader]));

    // Restart the old leader against the same durable directories; it must
    // recover its log/state and then catch up through normal replication.
    let data_dir = data_dirs[&leader].path().to_string_lossy().into_owned();
    let restarted = NodeProcess::spawn(
        leader,
        &raft_addrs[&leader],
        &control_addrs[&leader],
        &data_dir,
        None,
    )?;
    nodes.insert(leader, restarted);
    wait_ready(&control_addrs[&leader], 10_000).await?;
    wait_value(&control_addrs[&leader], "after", "failover", 10_000).await?;
    let observed = cli_raft_status(&control_addrs[&leader])?;
    assert_eq!((observed.id, observed.leader), (leader, Some(new_leader)));
    let rejoined = observed
        .raft
        .context("restarted follower Raft observation")?;
    assert_eq!(rejoined.role, openraft::ServerState::Follower);
    assert!(rejoined.term >= after.term);
    let restarted_token = rejoined
        .incarnation
        .context("missing restarted incarnation")?;
    assert!(!incarnations.values().any(|v| *v == restarted_token));
    assert_eq!(
        cli_raft_status(&control_addrs[&leader])?
            .raft
            .and_then(|r| r.incarnation),
        Some(restarted_token)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_processes_replicate_fail_over_and_restart() {
    let result = timeout(Duration::from_secs(60), scenario()).await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(error)) => panic!("multi-process test failed: {error:#}"),
        Err(_) => panic!("multi-process test timed out"),
    }
}
