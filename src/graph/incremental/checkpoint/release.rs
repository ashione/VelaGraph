//! Local full snapshots: seal immutable bytes before replacing the selector.
use super::*;
use std::path::{Path, PathBuf};

const CURRENT: &str = "CURRENT";
const MAX_MANIFEST: usize = 8 * 1024;

/// Durable selector for one exact local full snapshot. The serial orders
/// publications within a caller-owned directory, not graph/source versions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IncrementalCheckpointRelease {
    /// Successive publication number, starting at one.
    pub serial: u64,
    /// Digest of the canonical predecessor selector, absent only on first publish.
    pub predecessor_sha256: Option<[u8; 32]>,
    /// Identity, local graph sequence, size and immutable content digest.
    pub receipt: IncrementalCheckpointReceipt,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: u32,
    release: IncrementalCheckpointRelease,
}

fn manifest(release: &IncrementalCheckpointRelease) -> Result<Vec<u8>> {
    if release.serial == 0
        || (release.serial == 1) != release.predecessor_sha256.is_none()
        || release.receipt.token.identity.is_empty()
        || release.receipt.token.identity.len() > MAX_IDENTITY
        || !(HEADER_BYTES as u64..=MAX_FILE_BYTES as u64).contains(&release.receipt.encoded_bytes)
    {
        return Err(bad("invalid checkpoint release"));
    }
    let bytes = serde_json::to_vec(&Manifest {
        format: 1,
        release: release.clone(),
    })?;
    if bytes.len() > MAX_MANIFEST {
        return Err(limit("checkpoint release manifest"));
    }
    Ok(bytes)
}

fn source_path(root: &Path, receipt: &IncrementalCheckpointReceipt) -> PathBuf {
    use std::fmt::Write as _;
    let mut name = String::from("snapshot-");
    for byte in receipt.sha256 {
        write!(&mut name, "{byte:02x}").expect("writing to String cannot fail");
    }
    name.push_str(".vgim");
    root.join(name)
}

fn current(root: &Path) -> Result<Option<IncrementalCheckpointRelease>> {
    let path = root.join(CURRENT);
    match fs::symlink_metadata(&path) {
        Ok(m) if !m.file_type().is_file() => return Err(bad("CURRENT must be a regular file")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io(e)),
        _ => {}
    }
    let f = fs::File::open(path).map_err(io)?;
    let m = f.metadata().map_err(io)?;
    if !m.file_type().is_file() || m.len() > MAX_MANIFEST as u64 {
        return Err(bad("invalid CURRENT file"));
    }
    let mut bytes = Vec::new();
    f.take(MAX_MANIFEST as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(io)?;
    if bytes.len() > MAX_MANIFEST {
        return Err(limit("checkpoint release manifest"));
    }
    let found: Manifest = serde_json::from_slice(&bytes)?;
    if found.format != 1 || manifest(&found.release)? != bytes {
        return Err(bad("unknown format or noncanonical CURRENT"));
    }
    Ok(Some(found.release))
}

fn exists_exact(
    path: &Path,
    receipt: &IncrementalCheckpointReceipt,
    check: &dyn Fn() -> Result<()>,
) -> Result<()> {
    let bytes = read_checkpoint(path)?;
    if bytes.len() as u64 != receipt.encoded_bytes
        || checkpoint_sha256(&[&bytes], check)? != receipt.sha256
    {
        return Err(receipt_mismatch());
    }
    Ok(())
}

fn nonce() -> Result<u64> {
    let mut bytes = [0; 8];
    getrandom::fill(&mut bytes).map_err(|_| bad("checkpoint release nonce"))?;
    Ok(u64::from_le_bytes(bytes))
}

fn sync_directory(root: &Path) -> Result<()> {
    fs::File::open(root).and_then(|f| f.sync_all()).map_err(io)
}

struct StageDirectory(PathBuf);
impl Drop for StageDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct ManifestTemp(PathBuf);
impl Drop for ManifestTemp {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    BeforeSelectorRename,
    AfterSelectorRename,
}

impl IncrementalGraph {
    /// Atomically publish a complete full snapshot to an existing, private
    /// local directory, conditional on the exact previous selector. Use None
    /// only for the first publication. Another publication from the same
    /// predecessor with different bytes conflicts. An identical retry returns
    /// the same publication and finishes its directory sync.
    ///
    /// This stores an immutable checkpoint before replacing CURRENT. A failed
    /// final sync can leave the new selector visible; inspect the same directory
    /// and retry the original bytes and predecessor, not a fresh capture.
    /// Caller owns the directory and excludes non-cooperating modifications.
    /// The store is full-snapshot only: no delta WAL, live writer cut reconciliation,
    /// active in-memory switch, retained-file cleanup, or distributed durability.
    pub fn publish_checkpoint_release(
        &self,
        root: impl AsRef<Path>,
        expected: Option<&IncrementalCheckpointRelease>,
        control: &crate::ExecutionControl,
    ) -> Result<IncrementalCheckpointRelease> {
        self.publish_release(root.as_ref(), expected, control, &|_| {})
    }

    /// Load the selector without opening a graph. A missing CURRENT is None;
    /// malformed metadata is an error, not permission to scan older releases.
    pub fn current_checkpoint_release(
        root: impl AsRef<Path>,
    ) -> Result<Option<IncrementalCheckpointRelease>> {
        current(root.as_ref())
    }

    /// Open the exact immutable snapshot from a previously captured selector.
    /// Verify the full artifact and identity, including when CURRENT has moved.
    /// The caller must trust the supplied selector; the digest is not a signature.
    pub fn restore_checkpoint_release(
        root: impl AsRef<Path>,
        release: &IncrementalCheckpointRelease,
        mode: IncrementalMode,
        limits: IncrementalLimits,
        control: &crate::ExecutionControl,
    ) -> Result<Self> {
        manifest(release)?;
        Self::restore_verified(
            source_path(root.as_ref(), &release.receipt),
            &release.receipt,
            mode,
            limits,
            control,
        )
    }

    fn publish_release(
        &self,
        root: &Path,
        expected: Option<&IncrementalCheckpointRelease>,
        control: &crate::ExecutionControl,
        phase: &dyn Fn(Phase),
    ) -> Result<IncrementalCheckpointRelease> {
        control.check()?;
        let root = fs::canonicalize(root).map_err(io)?;
        let stage_path = root.join(format!(".release-stage-{:016x}", nonce()?));
        let mut builder = fs::DirBuilder::new();
        builder.recursive(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&stage_path).map_err(io)?;
        let stage = StageDirectory(stage_path);
        let input = stage.0.join("graph.vgim");
        let receipt = self.checkpoint_with_receipt(&input, control)?;
        let serial = expected
            .map_or(0, |old| old.serial)
            .checked_add(1)
            .ok_or_else(|| limit("checkpoint publication serial"))?;
        // Bind a replay to the exact expected predecessor, not merely its
        // serial. Otherwise a same-byte retry could acknowledge a false parent.
        let predecessor_sha256 = expected
            .map(|old| manifest(old).map(|bytes| Sha256::digest(bytes).into()))
            .transpose()?;
        let next = IncrementalCheckpointRelease {
            serial,
            predecessor_sha256,
            receipt,
        };
        let bytes = manifest(&next)?;
        let destination = source_path(&root, &next.receipt);

        control.check()?;
        let _guard = destination::lock(&root)?;
        control.check()?;
        let previous = current(&root)?;
        if previous.as_ref() == Some(&next) {
            exists_exact(&destination, &next.receipt, &|| control.check())?;
            sync_directory(&root)?;
            return Ok(next);
        }
        if previous.as_ref() != expected {
            return Err(Error::TransactionConflict);
        }
        match fs::hard_link(&input, &destination) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                exists_exact(&destination, &next.receipt, &|| control.check())?;
            }
            Err(e) => return Err(io(e)),
        }
        let temp = root.join(format!(".release-current-{:016x}.tmp", nonce()?));
        let mut opts = OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&temp).map_err(io)?;
        let temp = ManifestTemp(temp);
        f.write_all(&bytes).map_err(io)?;
        f.sync_all().map_err(io)?;
        drop(f);
        // The artifact name must be durable before any new selector can name it.
        sync_directory(&root)?;
        phase(Phase::BeforeSelectorRename);
        control.check()?;
        fs::rename(&temp.0, root.join(CURRENT)).map_err(io)?;
        phase(Phase::AfterSelectorRename);
        sync_directory(&root)?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CancellationToken, ExecutionControl, GremlinRow};
    use std::sync::Barrier;

    fn model(identity: &str, to: u64, cut: &[u8]) -> IncrementalGraph {
        IncrementalGraph::from_records(
            identity,
            IncrementalMode::Cow,
            IncrementalLimits::default(),
            (1..=4).map(Vertex::new).collect(),
            vec![Edge::new(1, 1, to, "LINK")],
            cut.to_vec(),
        )
        .unwrap()
    }

    fn budget() -> ExecutionControl {
        ExecutionControl::new(CancellationToken::default(), Duration::from_secs(15)).unwrap()
    }

    fn read(root: &Path, release: &IncrementalCheckpointRelease, to: u64, cut: &[u8]) {
        let graph = IncrementalGraph::restore_checkpoint_release(
            root,
            release,
            IncrementalMode::Cow,
            IncrementalLimits::default(),
            &budget(),
        )
        .unwrap();
        let snapshot = graph.read().unwrap();
        assert_eq!(snapshot.token(), release.receipt.token);
        assert_eq!(snapshot.metadata(), cut);
        assert_eq!(
            snapshot.execute_gremlin("g.V(1).out('LINK')").unwrap().rows,
            vec![GremlinRow::Vertex(to)]
        );
        assert_eq!(
            snapshot
                .execute_gremlin(&format!("g.V({to}).in('LINK')"))
                .unwrap()
                .rows,
            vec![GremlinRow::Vertex(1)]
        );
    }

    #[test]
    fn checkpoint_release_conflicts_and_corruption_do_not_replace_the_selector() {
        let d = tempfile::tempdir().unwrap();
        let root = d.path();
        assert_eq!(
            IncrementalGraph::current_checkpoint_release(root).unwrap(),
            None
        );
        let old_graph = model("dataset/g3", 2, b"position42");
        let old_view = old_graph.read().unwrap();
        let old = old_graph
            .publish_checkpoint_release(root, None, &budget())
            .unwrap();
        assert_eq!(old.serial, 1);
        assert_eq!(
            old_graph
                .publish_checkpoint_release(root, None, &budget())
                .unwrap(),
            old
        );

        let cancelled = CancellationToken::default();
        let control = ExecutionControl::new(cancelled.clone(), Duration::from_secs(10)).unwrap();
        let new_stage = model("dataset/g4", 3, b"position43");
        assert!(matches!(
            new_stage.publish_release(root, Some(&old), &control, &|phase| {
                if phase == Phase::BeforeSelectorRename {
                    cancelled.cancel();
                }
            }),
            Err(Error::ExecutionCancelled)
        ));
        assert_eq!(current(root).unwrap().unwrap(), old);
        read(root, &old, 2, b"position42");

        let barrier = Barrier::new(2);
        let (a, b) = std::thread::scope(|s| {
            let launch = |to| {
                s.spawn({
                    let barrier = &barrier;
                    let old = &old;
                    move || {
                        let graph = model("dataset/g4", to, b"position43");
                        barrier.wait();
                        graph.publish_checkpoint_release(root, Some(old), &budget())
                    }
                })
            };
            let a = launch(3);
            let b = launch(4);
            (a.join().unwrap(), b.join().unwrap())
        });
        let (new, to) = match (a, b) {
            (Ok(release), Err(Error::TransactionConflict)) => (release, 3),
            (Err(Error::TransactionConflict), Ok(release)) => (release, 4),
            _ => panic!("competing publications must produce one successor"),
        };
        assert_eq!(new.serial, 2);
        assert_eq!(current(root).unwrap().unwrap(), new);
        let mut wrong_parent = old.clone();
        wrong_parent.receipt.sha256[0] ^= 1;
        assert!(matches!(
            model("dataset/g4", to, b"position43").publish_checkpoint_release(
                root,
                Some(&wrong_parent),
                &budget()
            ),
            Err(Error::TransactionConflict)
        ));
        assert_eq!(
            model("dataset/g4", to, b"position43")
                .publish_checkpoint_release(root, Some(&old), &budget())
                .unwrap(),
            new
        );
        read(root, &new, to, b"position43");
        read(root, &old, 2, b"position42");
        assert_eq!(
            old_view.execute_gremlin("g.V(1).out('LINK')").unwrap().rows,
            vec![GremlinRow::Vertex(2)]
        );

        // An exact-looking blob name with incorrect bytes is not repaired by overwrite.
        let new_path = source_path(root, &new.receipt);
        fs::copy(source_path(root, &old.receipt), &new_path).unwrap();
        assert!(IncrementalGraph::restore_checkpoint_release(
            root,
            &new,
            IncrementalMode::Cow,
            IncrementalLimits::default(),
            &budget()
        )
        .is_err());
        assert!(model("dataset/g4", to, b"position43")
            .publish_checkpoint_release(root, Some(&old), &budget())
            .is_err());
        assert_eq!(current(root).unwrap().unwrap(), new);
        read(root, &old, 2, b"position42");
        fs::write(root.join(CURRENT), vec![b'x'; MAX_MANIFEST + 1]).unwrap();
        assert!(current(root).is_err());
        assert!(model("dataset/g5", 4, b"position44")
            .publish_checkpoint_release(root, Some(&new), &budget())
            .is_err());
        read(root, &old, 2, b"position42");
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "private checkpoint publication crash worker"]
    fn checkpoint_release_child() {
        let Some(root) = std::env::var_os("VELAGRAPH_TEST_RELEASE_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        let stop_at = match std::env::var("VELAGRAPH_TEST_RELEASE_PHASE")
            .unwrap()
            .as_str()
        {
            "before" => Phase::BeforeSelectorRename,
            "after" => Phase::AfterSelectorRename,
            _ => panic!("unknown fixture phase"),
        };
        let old = current(&root).unwrap().unwrap();
        model("dataset/g4", 3, b"position43")
            .publish_release(&root, Some(&old), &budget(), &|phase| {
                if phase == stop_at {
                    fs::write(root.join("child-ready"), std::process::id().to_string()).unwrap();
                    std::thread::park_timeout(Duration::from_secs(30));
                    panic!("parent did not kill the child");
                }
            })
            .unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn checkpoint_release_survives_real_process_kill_on_both_sides_of_rename() {
        use std::{
            os::unix::process::ExitStatusExt,
            process::{Child, Command},
            time::Instant,
        };
        struct LiveChild(Child);
        impl Drop for LiveChild {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        for (stage, expected_serial, expected_to, cut) in [
            ("before", 1, 2, b"position42"),
            ("after", 2, 3, b"position43"),
        ] {
            let d = tempfile::tempdir().unwrap();
            let root = d.path();
            let old = model("dataset/g3", 2, b"position42")
                .publish_checkpoint_release(root, None, &budget())
                .unwrap();
            let mut child = LiveChild(
                Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "--ignored",
                        "graph::incremental::checkpoint::release::tests::checkpoint_release_child",
                    ])
                    .env("VELAGRAPH_TEST_RELEASE_ROOT", root)
                    .env("VELAGRAPH_TEST_RELEASE_PHASE", stage)
                    .spawn()
                    .unwrap(),
            );
            let until = Instant::now() + Duration::from_secs(5);
            let marker = root.join("child-ready");
            loop {
                if fs::read_to_string(&marker).is_ok_and(|pid| pid == child.0.id().to_string()) {
                    break;
                }
                assert!(
                    child.0.try_wait().unwrap().is_none(),
                    "worker stopped before rename gate"
                );
                assert!(Instant::now() < until, "worker did not reach rename gate");
                std::thread::sleep(Duration::from_millis(5));
            }
            let observed = current(root).unwrap().unwrap();
            assert_eq!(observed.serial, expected_serial);
            read(root, &observed, expected_to, cut);
            child.0.kill().unwrap();
            assert_eq!(child.0.wait().unwrap().signal(), Some(9));
            assert_eq!(current(root).unwrap().unwrap(), observed);
            read(root, &observed, expected_to, cut);

            let replacement = model("dataset/g4", 3, b"position43");
            let retry = replacement
                .publish_checkpoint_release(root, Some(&old), &budget())
                .unwrap();
            assert_eq!(retry.serial, 2);
            if stage == "after" {
                assert_eq!(retry, observed);
            }
            assert_eq!(
                replacement
                    .publish_checkpoint_release(root, Some(&old), &budget())
                    .unwrap(),
                retry
            );
            read(root, &old, 2, b"position42");
            read(root, &retry, 3, b"position43");
            eprintln!("checkpoint_release_cut={stage} signal=9 observed_serial={expected_serial} observed_vertex={expected_to} retry_serial=2 pinned_old=2 published=3");
        }
    }
}
