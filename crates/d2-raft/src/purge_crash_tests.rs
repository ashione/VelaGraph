//! Kill a process with the bound stores still open, then inspect both DBs
//! before normal Raft startup gets a chance to replay or clean them up.
use super::*;
use crate::{Cluster, DurableLogStore};
use openraft::storage::{RaftLogStorage, RaftLogStorageExt};
use openraft::RaftLogReader;

const PROFILE: CapacityProfile = CapacityProfile::LegacyCountV1;
const DIRECTORY: &str = "VELAGRAPH_PURGE_CRASH_TEST_DIR";
const PHASE: &str = "VELAGRAPH_PURGE_CRASH_TEST_PHASE";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Cut {
    BeforeStateSync,
    StateSynced,
    WorkerNotified,
    LogPurged,
    LaterAppended,
    LaterCommitSaved,
}

fn committed() -> Entry<TypeConfig> {
    entry(7, admit(PROFILE, 901, 2))
}
fn conflicting() -> Entry<TypeConfig> {
    entry(8, admit(PROFILE, 999, 99))
}
fn installed() -> Entry<TypeConfig> {
    let mut e = entry(8, abort(2));
    e.log_id = LogId::new(CommittedLeaderId::new(2, 1), 8);
    e
}
fn later() -> Entry<TypeConfig> {
    let mut e = entry(9, admit(PROFILE, 902, 3));
    e.log_id = LogId::new(installed().log_id.leader_id, 9);
    e
}

async fn hold_for_parent(path: &Path) -> anyhow::Result<()> {
    std::fs::write(path.join("reached"), b"ready")?;
    std::future::pending().await
}

async fn crash_writer(path: &Path, cut: Cut) -> anyhow::Result<()> {
    let (mut logs, mut worker) = DurableLogStore::open_for_node(path).await?;
    logs.worker_started();
    let old = worker.state.applied().await.unwrap();
    logs.save_committed(Some(old)).await?;
    logs.purge(old).await?;
    logs.blocking_append([committed(), conflicting()]).await?;
    logs.save_committed(Some(committed().log_id)).await?;

    let base = worker.state.get_current_snapshot().await?.unwrap();
    let mut source = Arc::new(StateMachine::default());
    source.install_snapshot(&base.meta, base.snapshot).await?;
    let results = source.apply([committed(), installed()]).await?;
    assert!(results.iter().all(|r| r.d1.as_ref().unwrap().is_ok()));
    let image = source.build_snapshot().await?;

    let mut purger = logs.clone();
    let mut purge = Box::pin(purger.purge(installed().log_id));
    tokio::select! {
        biased;
        result = &mut purge => panic!("purged before snapshot installation: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    if cut == Cut::BeforeStateSync {
        let state = worker.state.clone();
        let _pause = state.pause_state().await;
        let mut install = Box::pin(worker.install_snapshot(&image.meta, image.snapshot));
        tokio::select! {
            biased;
            result = &mut install => panic!("install bypassed publication lock: {result:?}"),
            _ = std::future::ready(()) => {}
        }
        return hold_for_parent(path).await;
    }
    if cut == Cut::StateSynced {
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (_release, release) = std::sync::mpsc::channel();
        *worker.state.snapshot_publish_gate.lock().unwrap() =
            Some(ApplyPublishGate { entered, release });
        let _installer =
            tokio::spawn(async move { worker.install_snapshot(&image.meta, image.snapshot).await });
        ready.await?;
        return hold_for_parent(path).await;
    }
    worker.install_snapshot(&image.meta, image.snapshot).await?;
    if cut == Cut::WorkerNotified {
        // The real worker has signalled. The waiting future has not been repolled.
        return hold_for_parent(path).await;
    }
    purge.await?;
    if matches!(cut, Cut::LaterAppended | Cut::LaterCommitSaved) {
        logs.blocking_append([later()]).await?;
    }
    if cut == Cut::LaterCommitSaved {
        logs.save_committed(Some(later().log_id)).await?;
    }
    hold_for_parent(path).await
}

async fn kill_at_cut(path: &Path, cut: Cut) -> anyhow::Result<()> {
    let mut child = Child(
        std::process::Command::new(std::env::current_exe()?)
            .args([
                "--ignored",
                "--exact",
                "state_machine::archive_recovery_tests::purge_crash_tests::writer_child",
                "--nocapture",
            ])
            .env(DIRECTORY, path)
            .env(PHASE, serde_json::to_string(&cut)?)
            .spawn()?,
    );
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !path.join("reached").exists() {
            anyhow::ensure!(
                child.0.try_wait()?.is_none(),
                "writer exited before {cut:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    child.0.kill()?;
    let status = child.0.wait()?;
    anyhow::ensure!(!status.success(), "writer returned normally at {cut:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "child process for the purge crash-cut test"]
async fn writer_child() -> anyhow::Result<()> {
    let Some(path) = std::env::var_os(DIRECTORY) else {
        return Ok(());
    };
    crash_writer(
        Path::new(&path),
        serde_json::from_str(&std::env::var(PHASE)?)?,
    )
    .await
}

#[tokio::test]
async fn coordinator_snapshot_purge_recovers_across_process_death() -> anyhow::Result<()> {
    for cut in [
        Cut::BeforeStateSync,
        Cut::StateSynced,
        Cut::WorkerNotified,
        Cut::LogPurged,
        Cut::LaterAppended,
        Cut::LaterCommitSaved,
    ] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("state.db");
        let mut state = Arc::new(StateMachine::open(&path)?);
        setup(&mut state, PROFILE).await;
        apply(&mut state, vec![admit(PROFILE, 900, 1), abort(1)]).await;
        let old = state.applied().await.unwrap();
        assert_eq!(old.index, 6);
        let base = state.build_snapshot().await?;
        let mut expected = Arc::new(StateMachine::default());
        expected.install_snapshot(&base.meta, base.snapshot).await?;
        let old_v = state
            .coordinator_terminal_prefix(7, 3, [1; 16], 1)
            .await
            .unwrap();
        drop(state);
        kill_at_cut(dir.path(), cut).await?;

        let before_install = cut == Cut::BeforeStateSync;
        let later_appended = matches!(cut, Cut::LaterAppended | Cut::LaterCommitSaved);
        let purged = cut == Cut::LogPurged || later_appended;
        let later_saved = cut == Cut::LaterCommitSaved;
        let mut raw = DurableLogStore::open(dir.path().join("raft.db"))?;
        assert_eq!(
            raw.read_committed().await?,
            Some(if later_saved {
                later().log_id
            } else {
                committed().log_id
            }),
            "{cut:?}"
        );
        assert_eq!(
            raw.get_log_state().await?.last_purged_log_id,
            Some(if purged { installed().log_id } else { old }),
            "{cut:?}"
        );
        let rows = if later_appended {
            vec![later()]
        } else if purged {
            vec![]
        } else {
            vec![committed(), conflicting()]
        };
        assert_eq!(
            serde_json::to_vec(&raw.try_get_log_entries(..).await?)?,
            serde_json::to_vec(&rows)?,
            "{cut:?}"
        );
        drop(raw);
        let disk = StateMachine::open(&path)?;
        assert_eq!(
            disk.applied().await,
            Some(if before_install {
                old
            } else {
                installed().log_id
            }),
            "{cut:?}"
        );
        drop(disk);

        let mut replay = vec![committed()];
        if !before_install {
            replay.push(installed());
        }
        if later_saved {
            replay.push(later());
        }
        let results = expected.apply(replay).await?;
        assert!(
            results.iter().all(|r| r.d1.as_ref().unwrap().is_ok()),
            "{cut:?}: {results:?}"
        );
        let cluster = Cluster::new();
        let node = cluster.start_durable(1, dir.path()).await?;
        let restored = &node.state_machine;
        assert_eq!(
            restored.applied().await,
            expected.applied().await,
            "{cut:?}"
        );
        // Lookup includes original request bytes, encoded Plan, transaction and cohort.
        for (key, present) in [(900, true), (901, true), (902, later_saved), (999, false)] {
            let oracle = lookup(&expected, key).await;
            assert_eq!(oracle.record.is_some(), present, "{cut:?}, ID {key}");
            assert_eq!(lookup(restored, key).await, oracle, "{cut:?}, ID {key}");
        }
        assert_eq!(
            restored
                .coordinator_terminal_prefix(7, 3, [1; 16], 1)
                .await
                .unwrap(),
            old_v,
            "{cut:?}"
        );
        cluster.shutdown(&node).await;
    }
    Ok(())
}
