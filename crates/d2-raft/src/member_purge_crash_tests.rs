//! Fixed-version reads through the managed participant RPC after a snapshot/purge crash.
use super::*;
use crate::managed_rpc::{Client, Error, Identity, NodeRef, Role, Server};
use crate::terminal_prefix::TerminalPrefix;
use crate::versioned_reads::{ReadLimit, Target};
use crate::{Cluster, DurableLogStore};
use openraft::storage::RaftLogStorage;
use std::time::Duration;

const GROUP: u64 = 702;
const DIRECTORY: &str = "D2_MEMBER_PURGE_CRASH_DIR";
const PHASE: &str = "D2_MEMBER_PURGE_CRASH_PHASE";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Cut {
    BeforeSync,
    SyncedBeforePublication,
    NotifiedBeforePurge,
    Purged,
    CommitPersisted,
}

async fn images(
    profile: CapacityProfile,
) -> anyhow::Result<(
    Snapshot<TypeConfig>,
    Snapshot<TypeConfig>,
    [TerminalPrefix; 3],
)> {
    // Carry a real voter membership into both images so recovery must elect a
    // leader and pass a read barrier before the managed RPC can serve data.
    let cluster = Cluster::new().in_group(GROUP);
    let voter = cluster.start(1).await?;
    voter
        .raft
        .initialize(BTreeMap::from([(1, BasicNode::default())]))
        .await?;
    cluster
        .wait_for_leader(std::slice::from_ref(&voter), 5000)
        .await?;
    voter.raft.client_write(crate::LogCommand::Noop).await?;
    let membership = voter.state_machine.clone().build_snapshot().await?;
    cluster.shutdown(&voter).await;

    let dir = tempfile::tempdir()?;
    let mut sm = Arc::new(StateMachine::open(dir.path())?);
    sm.install_snapshot(&membership.meta, membership.snapshot)
        .await?;
    setup(&mut sm, profile).await;
    let mut journal = observed_commit(&mut sm, profile).await;
    apply(&mut sm, advance(1, &journal.history_cursor().unwrap()))
        .await
        .unwrap();
    let old = sm.build_snapshot().await?;
    let zero = journal.terminal_prefix(0).unwrap();
    let one = journal.terminal_prefix(1).unwrap();
    let mut write = request(2);
    write.expected_sequence = Some(1);
    write.operations = vec![WriteOp::put("x", "replacement"), WriteOp::put("y", "new")];
    observe_write(&mut sm, &mut journal, profile, 1, id(100), write).await;
    apply(&mut sm, advance(2, &journal.history_cursor().unwrap()))
        .await
        .unwrap();
    let two = journal.terminal_prefix(2).unwrap();
    Ok((old, sm.build_snapshot().await?, [zero, one, two]))
}

async fn hold(path: &Path) -> anyhow::Result<()> {
    std::fs::write(path.join("reached"), b"ready")?;
    std::future::pending().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writer killed by the member fixed-version recovery test"]
async fn writer_child() -> anyhow::Result<()> {
    let Some(path) = std::env::var_os(DIRECTORY) else {
        return Ok(());
    };
    let path = Path::new(&path);
    let cut: Cut = serde_json::from_str(&std::env::var(PHASE)?)?;
    let image: StoredSnapshot =
        serde_json::from_slice(&std::fs::read(path.join("incoming.json"))?)?;
    let (mut logs, mut worker) = DurableLogStore::open_for_node(path).await?;
    logs.worker_started();
    let mut purge = Box::pin(logs.purge(image.meta.last_log_id.unwrap()));
    tokio::select! {
        biased;
        result = &mut purge => panic!("purged unpublished version: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    let payload = Box::new(Cursor::new(image.data));
    match cut {
        Cut::BeforeSync => {
            let state = worker.state.clone();
            let _pause = state.pause_state().await;
            let mut install = Box::pin(worker.install_snapshot(&image.meta, payload));
            tokio::select! {
                biased;
                result = &mut install => panic!("installed through publication lock: {result:?}"),
                _ = std::future::ready(()) => {}
            }
            hold(path).await
        }
        Cut::SyncedBeforePublication => {
            let (entered, ready) = tokio::sync::oneshot::channel();
            let (_release, release) = std::sync::mpsc::channel();
            *worker.state.snapshot_publish_gate.lock().unwrap() =
                Some(ApplyPublishGate { entered, release });
            let _install =
                tokio::spawn(async move { worker.install_snapshot(&image.meta, payload).await });
            ready.await?;
            hold(path).await
        }
        Cut::NotifiedBeforePurge | Cut::Purged | Cut::CommitPersisted => {
            worker.install_snapshot(&image.meta, payload).await?;
            if cut != Cut::NotifiedBeforePurge {
                purge.await?;
                if cut == Cut::CommitPersisted {
                    logs.save_committed(image.meta.last_log_id).await?;
                }
            }
            hold(path).await
        }
    }
}

async fn check_reads(
    dir: &Path,
    profile: CapacityProfile,
    proofs: &[TerminalPrefix; 3],
    cut: Cut,
) -> anyhow::Result<()> {
    let cluster = Cluster::new().in_group(GROUP);
    let node = Arc::new(cluster.start_durable(1, dir).await?);
    cluster
        .wait_for_leader(std::slice::from_ref(node.as_ref()), 5000)
        .await?;
    let target = Target {
        shard: 7,
        epoch: 1,
        mode: [7; 16],
    };
    let identity = Identity {
        group: GROUP,
        node: 1,
        target: target.clone(),
        role: Role::Participant,
        authority: authority(),
        cohort: cohort(profile),
    };
    let timeout = Duration::from_secs(2);
    let server = Server::bind(
        node.clone(),
        identity.clone(),
        "127.0.0.1:0".parse()?,
        timeout,
    )
    .await?;
    let client = Client::new(server.local_addr(), identity, timeout)?;
    let remote = NodeRef::Remote(&client);
    let limit = ReadLimit {
        rows: 4,
        bytes: 1024,
        operations: 10,
    };
    // Read V1 again after V2 so a later successful or rejected request cannot
    // hide loss of the old version behind the most recent view.
    for version in [0, 1, 2, 1] {
        let result = remote
            .read_terminal(&target, limit.clone(), &proofs[version as usize])
            .await;
        if version == 2 && cut == Cut::BeforeSync {
            assert_eq!(
                result,
                Err(Error::Application(D1Error::VisibilityNotApplied))
            );
            continue;
        }
        let view = result?;
        let rows = match version {
            0 => BTreeMap::new(),
            1 => BTreeMap::from([(b"x".to_vec(), b"committed".to_vec())]),
            2 => BTreeMap::from([
                (b"x".to_vec(), b"replacement".to_vec()),
                (b"y".to_vec(), b"new".to_vec()),
            ]),
            _ => unreachable!(),
        };
        assert_eq!(view.entries, rows, "{profile:?} {cut:?} V{version}");
        assert_eq!((view.version, view.local_sequence), (version, version));
        assert_eq!(
            view.applied_prefix,
            if cut == Cut::BeforeSync { 1 } else { 2 }
        );
        assert_eq!(view.baseline_sequence, 0);
        assert_eq!(view.cohort, Some(cohort(profile)));
        assert_eq!(view.authority, authority());
    }
    server.shutdown().await;
    cluster.shutdown(&node).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn member_fixed_version_reads_survive_snapshot_purge_crashes() -> anyhow::Result<()> {
    let _resources = crate::managed_rpc::test_resource_guard().await;
    for profile in [
        CapacityProfile::LegacyCountV1,
        CapacityProfile::ByteBound16MiBV1,
    ] {
        let (old, new, proofs) = images(profile).await?;
        let new_id = new.meta.last_log_id;
        let incoming = serde_json::to_vec(&StoredSnapshot {
            meta: new.meta,
            data: new.snapshot.into_inner(),
        })?;
        for cut in [
            Cut::BeforeSync,
            Cut::SyncedBeforePublication,
            Cut::NotifiedBeforePurge,
            Cut::Purged,
            Cut::CommitPersisted,
        ] {
            let dir = tempfile::tempdir()?;
            let path = dir.path();
            crate::node::bind_durable_identity(path, GROUP, 1)?;
            let old_id = old.meta.last_log_id.unwrap();
            {
                let (mut logs, mut worker) = DurableLogStore::open_for_node(path).await?;
                worker
                    .install_snapshot(&old.meta, old.snapshot.clone())
                    .await?;
                logs.save_vote(&openraft::Vote::new_committed(old_id.leader_id.term, 1))
                    .await?;
                logs.save_committed(Some(old_id)).await?;
                logs.purge(old_id).await?;
            }
            std::fs::write(path.join("incoming.json"), &incoming)?;
            let child = std::process::Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "--ignored",
                    "state_machine::member_checkpoint_tests::purge_crash_tests::writer_child",
                    "--nocapture",
                ])
                .env(DIRECTORY, path)
                .env(PHASE, serde_json::to_string(&cut)?)
                .spawn()?;
            kill_when_ready(child, &path.join("reached")).await?;
            {
                let mut logs = DurableLogStore::open(path.join("raft.db"))?;
                assert_eq!(
                    logs.read_committed().await?,
                    if cut == Cut::CommitPersisted {
                        new_id
                    } else {
                        Some(old_id)
                    }
                );
                assert_eq!(
                    logs.get_log_state().await?.last_purged_log_id,
                    if matches!(cut, Cut::Purged | Cut::CommitPersisted) {
                        new_id
                    } else {
                        Some(old_id)
                    }
                );
                assert_eq!(
                    StateMachine::open(path.join("state.db"))?.applied().await,
                    if cut == Cut::BeforeSync {
                        Some(old_id)
                    } else {
                        new_id
                    }
                );
            }
            check_reads(path, profile, &proofs, cut).await?;
        }
    }
    Ok(())
}
