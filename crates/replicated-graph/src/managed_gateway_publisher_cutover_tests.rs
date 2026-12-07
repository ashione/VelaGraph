//! Publisher processes share only their synced intent. The managed gateway stays up.
use super::*;
use crate::managed_gateway as gateway;
#[path = "../examples/support/publication_intent.rs"]
mod publication_intent;
use publication_intent::Intent;
use std::{
    fs,
    io::Write as _,
    path::Path,
    process::{Command, Output, Stdio},
};

const WORKER: &str =
    "managed_gateway::tests::cutover_tests::shared::vector::recovery::publisher_worker";
const PHASE: &str = "VELA354_RECOVERY_PHASE";
const RUN: &str = "VELA354_RECOVERY_RUN";

fn seal(dir: &Path, name: &str, payload: &[u8]) -> anyhow::Result<()> {
    let mut out = tempfile::NamedTempFile::new_in(dir)?;
    out.write_all(payload)?;
    out.as_file().sync_all()?;
    out.persist_noclobber(dir.join(name))?;
    fs::File::open(dir)?.sync_all()?;
    Ok(())
}

#[tokio::test]
#[ignore = "private child process for the publication recovery regression"]
async fn publisher_worker() -> anyhow::Result<()> {
    let dir = std::path::PathBuf::from(std::env::var_os(RUN).context("missing run directory")?);
    match std::env::var(PHASE)?.as_str() {
        "before-send" => {
            let verified = fs::read(dir.join("verified.json"))?;
            seal(&dir, "intent.json", &verified)?;
            std::process::exit(71)
        }
        "after-ack" => {
            let _received = Intent::load(&dir.join("intent.json"))?.recover().await?;
            // No receipt, route tuple, or transaction ID is handed to the next process.
            std::process::exit(72)
        }
        _ => anyhow::bail!("unexpected fixture phase"),
    }
}

async fn run(mut command: Command) -> anyhow::Result<Output> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    tokio::task::spawn_blocking(move || -> anyhow::Result<Output> {
        let mut child = command.spawn()?;
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while child.try_wait()?.is_none() {
            if std::time::Instant::now() >= deadline {
                child.kill()?;
                let out = child.wait_with_output()?;
                anyhow::bail!("publisher process timed out: {out:?}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(child.wait_with_output()?)
    })
    .await?
}

async fn crash(dir: &Path, phase: &str, expected: i32) -> anyhow::Result<()> {
    let mut cmd = Command::new(std::env::current_exe()?);
    cmd.args(["--exact", WORKER, "--ignored", "--nocapture"])
        .env(PHASE, phase)
        .env(RUN, dir);
    let out = run(cmd).await?;
    anyhow::ensure!(out.status.code() == Some(expected), "{phase}: {out:?}");
    Ok(())
}

async fn restart(exe: &Path, intent: &Path) -> anyhow::Result<Output> {
    let mut cmd = Command::new(exe);
    cmd.arg(intent);
    run(cmd).await
}

fn fixture_intent(
    addr: std::net::SocketAddr,
    id: u8,
    old: Route,
    next: Route,
) -> anyhow::Result<Intent> {
    Ok(Intent {
        endpoint: addr,
        binding: bound(),
        external_id: [id; 16],
        vertex: entity(7, ROUTE),
        expected_release: serde_json::to_string(&old)?,
        next_release: serde_json::to_string(&next)?,
    })
}

async fn tip(client: &Reader) -> u64 {
    let s = client.open(None).await;
    let version = s.version;
    client.close(s).await;
    version
}

use anyhow::Context;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires VELA354_RECOVER_EXE pointing to the built recover_publication example"]
async fn publisher_restart_uses_original_receipt_and_conditional_write() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let executable = std::path::PathBuf::from(
        std::env::var_os("VELA354_RECOVER_EXE")
            .context("build the recover_publication example and set VELA354_RECOVER_EXE")?,
    );
    let dir = tempfile::tempdir()?;
    let f = Fixture::new().await;
    let (g, reports) = timing_gateway(&f, true).await;
    let reports = reports.unwrap();
    let submitted = || {
        reports
            .try_iter()
            .map(|r| r.external_id)
            .collect::<Vec<_>>()
    };
    let listener = g.bind_grpc("127.0.0.1:0".parse()?, TIMEOUT).await?;
    let addr = listener.local_addr();
    let client = Reader(GatewayClient::new(addr, bound()));
    let frontier = [
        Position {
            partition: Partition {
                source: [0xa1; 16],
                pair: 20,
                view: View::First,
            },
            offset: 101,
        },
        Position {
            partition: Partition {
                source: [0xb2; 16],
                pair: 30,
                view: View::First,
            },
            offset: 10,
        },
    ];
    // Input is an already verified immutable image and original release tuple.
    // Its source verification is independently exercised by joint_frontier_requires_both_source_partitions.
    let old_image = client.build(1, 3, [1085, 1015]).await;
    let image = client.build(4, 4, [85, 15]).await;
    let active = Route::new(old_image, frontier);
    let next = Route::new(image, frontier);
    client
        .write(
            7,
            create_record(
                ROUTE,
                BTreeMap::from([("release".into(), active.property())]),
            ),
        )
        .await;
    let old_session = read_route(&client, active, old_image, [1085, 1015]).await;
    let intent = fixture_intent(addr, 8, active, next)?;
    let write = intent.write();
    assert_eq!(write.mutation, active.replace(next));
    let root = dir.path();
    let file = root.join("intent.json");
    seal(root, "verified.json", &serde_json::to_vec(&intent)?)?;
    let before = tip(&client).await;
    assert_eq!(
        submitted(),
        (1u8..=7).map(|id| [id; 16]).collect::<Vec<_>>()
    );
    crash(root, "before-send", 71).await?;
    assert!(submitted().is_empty());
    assert_eq!(fs::read(&file)?, fs::read(root.join("verified.json"))?);
    assert!(matches!(
        client.call(Operation::Status(write.clone())).await,
        Reply::Write {
            status: WriteStatus::Absent,
            transaction_id: None,
            ..
        }
    ));
    check_route(&client, active, old_image, [1085, 1015]).await;
    assert_eq!(tip(&client).await, before);

    crash(root, "after-ack", 72).await?;
    assert!(!root.join("receipt.json").exists());
    assert_eq!(submitted(), [[8; 16]]);
    let original = client.call(Operation::Status(write.clone())).await;
    let (transaction, ordinal) = committed(&original);
    assert_eq!(ordinal, before + 1);
    assert_eq!(tip(&client).await, ordinal);
    check_route(&client, next, image, [85, 15]).await;
    client
        .check_view(old_image, &old_session, [1085, 1015])
        .await;

    // A second publisher with a different ID cannot claim the matching target or the first receipt.
    let other = fixture_intent(addr, 9, active, next)?;
    seal(root, "other.json", &serde_json::to_vec(&other)?)?;
    let refused = restart(&executable, &root.join("other.json")).await?;
    assert!(
        !refused.status.success() && refused.stdout.is_empty(),
        "{refused:?}"
    );
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("precondition did not match"),
        "{refused:?}"
    );
    assert!(matches!(
        client.call(Operation::Status(other.write())).await,
        Reply::Write {
            status: WriteStatus::Absent,
            transaction_id: None,
            ..
        }
    ));
    assert_eq!(tip(&client).await, ordinal);
    assert_eq!(submitted(), [[9; 16]]);

    // Another publisher advances just B while keeping this graph image. Recovery must report
    // the first publisher's receipt and leave the later release in place.
    let mut advanced = next;
    advanced.frontier[1].offset += 1;
    let changed = fixture_intent(addr, 8, active, advanced)?;
    seal(root, "changed.json", &serde_json::to_vec(&changed)?)?;
    let collision = restart(&executable, &root.join("changed.json")).await?;
    assert!(
        !collision.status.success() && collision.stdout.is_empty(),
        "{collision:?}"
    );
    assert_eq!(
        client
            .0
            .request(Operation::Status(changed.write()), TIMEOUT)
            .await,
        Err(Error::Identity)
    );
    assert_eq!(client.call(Operation::Status(write)).await, original);
    assert!(submitted().is_empty());
    assert_eq!(tip(&client).await, ordinal);

    let later = client.write(10, next.replace(advanced)).await;
    assert_eq!(later, ordinal + 1);
    assert_eq!(submitted(), [[10; 16]]);
    let recovered = restart(&executable, &file).await?;
    assert!(recovered.status.success(), "{recovered:?}");
    let receipt: Reply = serde_json::from_slice(&recovered.stdout)?;
    assert_eq!(receipt, original);
    assert!(
        submitted().is_empty(),
        "a recovered commit must not dispatch another Submit"
    );
    seal(root, "receipt.json", &recovered.stdout)?;
    assert_eq!(
        serde_json::from_slice::<Reply>(&fs::read(root.join("receipt.json"))?)?,
        original
    );
    assert_eq!(tip(&client).await, later);
    check_route(&client, advanced, image, [85, 15]).await;
    client
        .check_view(old_image, &old_session, [1085, 1015])
        .await;
    eprintln!("publisher exits 71/72; before V{before}, original receipt {}, transaction {transaction:?}; competing ID stayed absent; later route {:?}, final V{later}",serde_json::to_string(&receipt)?, advanced.frontier.map(|p|p.offset));
    // Install a real admitted plan with no decision. A blind Submit could drive it to commit.
    let mut pending_route = advanced;
    pending_route.frontier[0].offset += 1;
    let pending = fixture_intent(addr, 11, advanced, pending_route)?;
    let pending_write = pending.write();
    let cfg = OwnedConfig::from(f.config());
    let graph = cfg.graph();
    let snapshot = graph.snapshot(None, limit(), MAX_TTL).await?;
    let plan = pending_write.mutation.prepare(&snapshot)?;
    graph
        .admit_request(
            pending.external_id,
            canonical(&bound(), &pending_write.mutation)?,
            &plan,
        )
        .await?;
    seal(root, "pending.json", &serde_json::to_vec(&pending)?)?;
    let observed = client.call(Operation::Status(pending_write.clone())).await;
    assert!(
        matches!(&observed,Reply::Write{status:WriteStatus::Pending,transaction_id:Some(id),..} if *id==plan.id())
    );
    let blocked = restart(&executable, &root.join("pending.json")).await?;
    assert!(
        !blocked.status.success() && blocked.stdout.is_empty(),
        "{blocked:?}"
    );
    assert!(
        String::from_utf8_lossy(&blocked.stderr).contains("Pending"),
        "{blocked:?}"
    );
    assert_eq!(
        client.call(Operation::Status(pending_write)).await,
        observed
    );
    assert!(submitted().is_empty());
    assert_eq!(tip(&client).await, later);
    assert_eq!(selected(&client).await, advanced);
    eprintln!(
        "gateway Submit attempts: before-send 0, after-ack 1, recovered visible 0, pending 0"
    );
    client.close(old_session).await;
    client.0.close();
    listener.shutdown().await;
    g.shutdown().await;
    f.stop().await;
    Ok(())
}
