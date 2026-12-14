//! A bounded, exclusively owned local spool for publishing projection sets.
//! Store serving replicas and the durable receipt catalog outside this root.
use super::{
    projection_set::Roster, safe_id, ChunkUploadMode, Error, ProjectionCheckpointStore, Receipt,
    Result,
};
use std::{
    fs::{self, File, OpenOptions},
    num::NonZeroUsize,
    path::{Path, PathBuf},
};

const LOCK: &str = ".projection-spool-v1";
const RETIRED: &str = ".retiring";

/// Keep this owner alive while building, publishing or resuming a generation.
/// The caller controls access to the directory and must finish and sync the
/// native checkpoints before publishing. Each generation ID identifies one
/// immutable input and roster, including across process restarts.
pub struct ProjectionSpool {
    root: PathBuf,
    limit: NonZeroUsize,
    _lock: File,
}

impl ProjectionSpool {
    /// Initialize a new or empty directory on a local filesystem with file
    /// locking, atomic rename and directory sync. Its parent must already exist.
    pub fn create(root: &Path, limit: NonZeroUsize) -> Result<Self> {
        match fs::create_dir(root) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if !fs::symlink_metadata(root)?.is_dir()
                    || fs::read_dir(root)?.next().transpose()?.is_some()
                {
                    return Err(e.into());
                }
            }
            Err(e) => return Err(e.into()),
        }
        File::create_new(root.join(LOCK))?;
        Self::open(root, limit)
    }

    /// Reopen a dedicated spool. Interrupted retirement is retried before
    /// admitting new builds. Pending inputs remain available for publication.
    pub fn open(root: &Path, limit: NonZeroUsize) -> Result<Self> {
        let root = fs::canonicalize(root)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join(LOCK))?;
        lock.try_lock().map_err(std::io::Error::from)?;
        // The creator may have exited immediately after creating the marker.
        // Make both directory entries durable before accepting work on reopen.
        lock.sync_all()?;
        File::open(&root)?.sync_all()?;
        let parent = root
            .parent()
            .ok_or_else(|| Error::Invalid("expected a spool below a parent directory".into()))?;
        File::open(parent)?.sync_all()?;
        let spool = Self {
            root,
            limit,
            _lock: lock,
        };
        spool.finish_retirement()?;
        Ok(spool)
    }

    /// List pending generation IDs in deterministic order, including interrupted builds.
    pub fn pending(&self) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name
                .to_str()
                .ok_or_else(|| Error::Invalid("invalid spool entry".into()))?;
            if name == LOCK || name == RETIRED {
                continue;
            }
            let id = name
                .strip_prefix("pending-")
                .ok_or_else(|| Error::Invalid("unexpected spool entry".into()))?;
            safe_id(id)?;
            if !entry.file_type()?.is_dir() {
                return Err(Error::Invalid(
                    "expected pending checkpoint directory".into(),
                ));
            }
            ids.push(id.to_owned());
        }
        ids.sort_unstable();
        Ok(ids)
    }

    /// Reserve one generation slot before starting a build.
    pub fn begin(&mut self, id: &str) -> Result<PathBuf> {
        self.begin_inner(id, None)
    }

    /// Admit a build only when the spool filesystem has space for the estimated
    /// additional peak bytes and the requested free-space floor. Sampled under
    /// the spool lock before creating the directory. This does not reserve blocks.
    pub fn begin_with_disk_budget(
        &mut self,
        id: &str,
        estimated_peak_bytes: u64,
        reserve_bytes: u64,
    ) -> Result<PathBuf> {
        self.begin_inner(id, Some((estimated_peak_bytes, reserve_bytes)))
    }

    fn begin_inner(&mut self, id: &str, budget: Option<(u64, u64)>) -> Result<PathBuf> {
        safe_id(id)?;
        self.finish_retirement()?;
        if self.pending()?.len() >= self.limit.get() {
            return Err(Error::Limit);
        }
        if let Some((peak, reserve)) = budget {
            self.check_disk_budget(peak, reserve)?;
        }
        let path = self.root.join(format!("pending-{id}"));
        fs::create_dir(&path)?;
        File::open(&self.root)?.sync_all()?;
        Ok(path)
    }

    /// Recheck free space before rebuilding an interrupted, unsealed input.
    pub fn check_disk_budget(&self, peak: u64, reserve: u64) -> Result<()> {
        let available = super::projection::filesystem_available(&self.root)?;
        super::projection::check_disk_budget("projection build", available, peak, reserve)
    }

    /// Locate a generation for resuming a build. Never change an input after
    /// starting its first publication attempt.
    pub fn pending_path(&self, id: &str) -> Result<PathBuf> {
        safe_id(id)?;
        // A filesystem lookup can match a different spelling of the ID.
        if !self.pending()?.iter().any(|pending| pending == id) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "no pending checkpoint with this exact ID",
            )
            .into());
        }
        Ok(self.root.join(format!("pending-{id}")))
    }

    /// Upload and verify the immutable set, then retire its local directory
    /// after the caller durably records the receipt. The callback must be
    /// idempotent: a crash or sync failure may require another attempt.
    pub async fn publish(
        &mut self,
        store: &ProjectionCheckpointStore,
        id: &str,
        roster: &Roster,
        acknowledge: impl AsyncFnOnce(&Receipt) -> Result<()>,
    ) -> Result<Receipt> {
        self.publish_inner(store, id, roster, ChunkUploadMode::CreateFirst, acknowledge)
            .await
    }

    /// Resume a publication with its existing sealed input, under the same
    /// spool lock and durable acknowledgement contract as `publish`.
    pub async fn resume_publish(
        &mut self,
        store: &ProjectionCheckpointStore,
        id: &str,
        roster: &Roster,
        acknowledge: impl AsyncFnOnce(&Receipt) -> Result<()>,
    ) -> Result<Receipt> {
        self.publish_inner(store, id, roster, ChunkUploadMode::VerifyFirst, acknowledge)
            .await
    }

    async fn publish_inner(
        &mut self,
        store: &ProjectionCheckpointStore,
        id: &str,
        roster: &Roster,
        mode: ChunkUploadMode,
        acknowledge: impl AsyncFnOnce(&Receipt) -> Result<()>,
    ) -> Result<Receipt> {
        let pending = self.pending_path(id)?;
        self.finish_retirement()?;
        let receipt = store.upload_set_inner(&pending, id, roster, mode).await?;
        acknowledge(&receipt).await?;
        fs::rename(&pending, self.root.join(RETIRED))?;
        self.finish_retirement()?;
        Ok(receipt)
    }

    fn finish_retirement(&self) -> Result<()> {
        let retired = self.root.join(RETIRED);
        match fs::symlink_metadata(&retired) {
            Ok(info) if info.is_dir() => {}
            Ok(_) => return Err(Error::Invalid("unexpected retirement entry".into())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        }
        let dir = File::open(&self.root)?;
        // Persist the rename before deleting the first file. A partial removal
        // can then only reappear under the retirement name after a crash.
        dir.sync_all()?;
        fs::remove_dir_all(retired)?;
        dir.sync_all()?;
        Ok(())
    }
}
