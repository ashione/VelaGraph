//! Transport for a completed native checkpoint of a single projection database.
use super::*;

/// Uses the same immutable chunks, size limits and verified publication protocol as
/// the backup transport. Projection manifests have a separate namespace and format.
pub struct ProjectionCheckpointStore {
    pub(super) reader: ProjectionCheckpointReader,
}

/// Verifies and restores projection bytes using only object GETs.
#[derive(Clone)]
pub struct ProjectionCheckpointReader {
    pub(super) inner: CheckpointStore,
    pub(super) capacity: Option<RestoreCapacity>,
    #[cfg(feature = "projection-sets")]
    pub(super) set_definition:
        Option<velagraph::ordered_projection::replay::ProjectionDefinitionDigest>,
}

type SpaceProbe = dyn Fn(&Path) -> std::io::Result<u64> + Send + Sync;

#[derive(Clone)]
pub(super) struct RestoreCapacity {
    reserve: u64,
    available: Arc<SpaceProbe>,
}

impl RestoreCapacity {
    pub(super) async fn check(&self, destination: &Path, payload: u64) -> Result<()> {
        let parent = destination
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .to_owned();
        let probe = self.available.clone();
        let available = tokio::task::spawn_blocking(move || probe(&parent))
            .await
            .map_err(std::io::Error::other)??;
        check_disk_budget("restore", available, payload, self.reserve)
    }
}

pub(super) fn check_disk_budget(
    operation: &str,
    available: u64,
    payload: u64,
    reserve: u64,
) -> Result<()> {
    if available
        .checked_sub(payload)
        .is_none_or(|left| left < reserve)
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            format!(
                "{operation} needs {payload} bytes plus {reserve} reserved; {available} available"
            ),
        )
        .into());
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn filesystem_available(path: &Path) -> std::io::Result<u64> {
    let stat = rustix::fs::statvfs(path)?;
    Ok(stat.f_bavail.saturating_mul(stat.f_frsize))
}

impl RemoteManifest {
    pub(super) fn restore_bytes(&self) -> Result<u64> {
        self.files
            .iter()
            .try_fold(self.physical_manifest.len() as u64, |sum, f| {
                sum.checked_add(f.size).ok_or(Error::Limit)
            })
    }
}

impl ProjectionCheckpointReader {
    /// Check the destination filesystem before downloading checkpoint files.
    /// This is an admission check; concurrent writers can still exhaust the volume.
    #[cfg(unix)]
    pub fn with_disk_reserve(self, bytes: u64) -> Self {
        self.with_space_probe(bytes, filesystem_available)
    }

    /// Supply the usable byte count for the destination parent, e.g. for a
    /// quota-managed volume. The callback runs on a blocking worker.
    pub fn with_space_probe(
        mut self,
        reserve: u64,
        available: impl Fn(&Path) -> std::io::Result<u64> + Send + Sync + 'static,
    ) -> Self {
        self.capacity = Some(RestoreCapacity {
            reserve,
            available: Arc::new(available),
        });
        self
    }

    pub fn new(store: Arc<dyn ObjectStore>, prefix: String, limits: Limits) -> Result<Self> {
        Ok(Self {
            inner: CheckpointStore::from_backend(store, prefix, limits, Layout::Projection)?,
            capacity: None,
            #[cfg(feature = "projection-sets")]
            set_definition: None,
        })
    }

    pub async fn verify(&self, receipt: &Receipt) -> Result<Verification> {
        self.inner.verify(receipt).await
    }

    /// Download to a fresh directory and publish verified files at `ready/db`.
    pub async fn download(&self, receipt: &Receipt, destination: &Path) -> Result<()> {
        tokio::time::timeout(self.inner.limits.timeout, async {
            let remote = self
                .inner
                .read_manifest(receipt, &mut InventoryBudget::new(&self.inner.limits))
                .await?;
            if let Some(capacity) = &self.capacity {
                capacity.check(destination, remote.restore_bytes()?).await?;
            }
            tokio::fs::create_dir(destination).await?;
            let pending = destination.join(".pending");
            self.inner.write_download(remote, &pending).await?;
            tokio::fs::rename(pending, destination.join("ready")).await?;
            tokio::fs::File::open(destination).await?.sync_all().await?;
            let parent = destination
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            tokio::fs::File::open(parent).await?.sync_all().await?;
            Ok(())
        })
        .await
        .map_err(|_| Error::Deadline)?
    }
}

impl ProjectionCheckpointStore {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        prefix: String,
        limits: Limits,
        _: CreateCapability,
    ) -> Result<Self> {
        let reader = ProjectionCheckpointReader::new(store, prefix, limits)?;
        Ok(Self { reader })
    }

    /// Upload root/db, an immutable directory created by RocksDB Checkpoint.
    /// Keep exclusive ownership of the staging root throughout this operation.
    pub async fn upload(&self, root: &Path, id: &str) -> Result<Receipt> {
        safe_id(id)?;
        let store = &self.reader.inner;
        tokio::time::timeout(store.limits.timeout, async {
            let physical = self
                .member_inventory(root, &mut InventoryBudget::new(&store.limits))
                .await?;
            store
                .upload_inventory(
                    root,
                    id,
                    physical,
                    None,
                    &mut BTreeSet::new(),
                    super::ChunkUploadMode::CreateFirst,
                )
                .await
        })
        .await
        .map_err(|_| Error::Deadline)?
    }

    pub(super) async fn member_inventory(
        &self,
        root: &Path,
        budget: &mut InventoryBudget,
    ) -> Result<PhysicalManifest> {
        let store = &self.reader.inner;
        let dir = root.join("db");
        require_directory(root).await?;
        require_directory(&dir).await?;
        let limits = &store.limits;
        let mut files = Vec::new();
        let mut entries = tokio::fs::read_dir(&dir).await?;
        let mut metadata_size = 0usize;
        while let Some(entry) = entries.next_entry().await? {
            let filename = entry
                .file_name()
                .into_string()
                .map_err(|_| Error::Invalid("non-UTF8 database filename".into()))?;
            safe_path(&filename)?;
            let name = format!("db/{filename}");
            metadata_size = metadata_size
                .checked_add(name.len() + 100)
                .ok_or(Error::Limit)?;
            if metadata_size > limits.manifest_bytes {
                return Err(Error::Limit);
            }
            let path = entry.path();
            require_file(&path).await?;
            let size = tokio::fs::metadata(&path).await?.len();
            budget.charge(std::iter::once(size))?;
            files.push(PhysicalFile {
                name,
                size,
                sha256: String::new(),
            });
        }
        files.sort_by(|a, b| a.name.cmp(&b.name));
        if !files.iter().any(|file| file.name == "db/CURRENT") {
            return Err(Error::Invalid("missing RocksDB CURRENT".into()));
        }
        Ok(PhysicalManifest {
            format: Layout::Projection.format(),
            files,
        })
    }

    pub async fn verify(&self, receipt: &Receipt) -> Result<Verification> {
        self.reader.verify(receipt).await
    }

    /// Restore to a new, caller-owned directory. Its ready/db path is published by
    /// a single rename after all files pass integrity checks and are synced.
    /// Use a fresh destination to retry an interrupted restore.
    pub async fn download(&self, receipt: &Receipt, destination: &Path) -> Result<()> {
        self.reader.download(receipt, destination).await
    }
}
