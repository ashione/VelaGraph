//! Immutable sets of local ordered-projection checkpoints. The caller freezes the
//! roster before building and owns immutable member roots throughout publication.
use super::*;
use std::collections::BTreeMap;
use velagraph::ordered_projection::{
    replay::{
        verify_baseline, verify_baseline_with_definition, Position, ProjectionDefinitionDigest,
    },
    View,
};

/// One subdirectory per physical database, each containing the native `db/` checkpoint.
/// Each pair/view has exactly one owner. Positions include the source incarnation.
pub type Roster = BTreeMap<String, Vec<Position>>;

const MAX_RETAINED_MANIFEST_BYTES: usize = 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: u32,
    generation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    definition_sha256: Option<ProjectionDefinitionDigest>,
    roster: Roster,
    members: BTreeMap<String, Receipt>,
}

fn canonical_roster(roster: &Roster, limits: &Limits) -> Result<Roster> {
    if roster.is_empty() || roster.len() > limits.files.min(1024) {
        return Err(Error::Limit);
    }
    let mut partitions = BTreeSet::new();
    for (name, cuts) in roster {
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            || cuts.is_empty()
        {
            return Err(Error::Invalid("invalid projection set member".into()));
        }
        for cut in cuts {
            if partitions.len() >= 16384 {
                return Err(Error::Limit);
            }
            if !partitions.insert((cut.partition.pair, cut.partition.view == View::Second)) {
                return Err(Error::Invalid("duplicate logical partition".into()));
            }
        }
    }
    let mut roster = roster.clone();
    for cuts in roster.values_mut() {
        cuts.sort_unstable_by_key(|cut| (cut.partition.pair, cut.partition.view == View::Second));
    }
    Ok(roster)
}

fn set_key(store: &CheckpointStore, generation: &str) -> ObjectPath {
    ObjectPath::from(format!(
        "{}/projection-sets/{generation}/set.json",
        store.prefix
    ))
}
fn member_id(generation: &str, member: &str) -> String {
    hash(format!("projection-set-v1/{generation}/{member}").as_bytes())
}
fn set_format(definition: Option<ProjectionDefinitionDigest>) -> u32 {
    if definition.is_some() {
        2
    } else {
        1
    }
}

async fn check_catalog(
    root: &Path,
    cuts: &[Position],
    definition: Option<ProjectionDefinitionDigest>,
) -> Result<()> {
    let db = root.join("db");
    let cuts = cuts.to_vec();
    tokio::task::spawn_blocking(move || match definition {
        Some(digest) => verify_baseline_with_definition(&db, &cuts, digest),
        None => verify_baseline(&db, &cuts),
    })
    .await
    .map_err(|_| Error::Invalid("native verification task failed".into()))?
    .map_err(|e| Error::Invalid(format!("native baseline verification: {e}")))
}

/// Local bytes checked against one immutable set receipt. This does not admit
/// replicas, verify remote chunk availability, or advance any source position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoredSetVerification {
    pub members: usize,
    /// Number of manifest-listed database files, including repeated payloads.
    pub files: usize,
    /// Logical database file bytes, not including the local manifest or info logs.
    pub bytes: u64,
}

async fn read_set_manifest(
    store: &CheckpointStore,
    receipt: &Receipt,
    expected: &Roster,
    definition: Option<ProjectionDefinitionDigest>,
) -> Result<Manifest> {
    let bytes = store
        .read_bounded(
            &set_key(store, &receipt.checkpoint_id),
            store.limits.manifest_bytes,
        )
        .await?;
    if hash(&bytes) != receipt.manifest_sha256 {
        return Err(Error::Integrity("set manifest".into()));
    }
    let m: Manifest = serde_json::from_slice(&bytes)?;
    if serde_json::to_vec(&m)? != bytes
        || m.format != set_format(definition)
        || m.definition_sha256 != definition
        || m.generation != receipt.checkpoint_id
        || &m.roster != expected
        || m.members.keys().ne(expected.keys())
    {
        return Err(Error::Invalid(
            "set identity, definition or roster mismatch".into(),
        ));
    }
    if m.members
        .iter()
        .any(|(name, receipt)| receipt.checkpoint_id != member_id(&m.generation, name))
    {
        return Err(Error::Invalid("unexpected member identity".into()));
    }
    Ok(m)
}

// Native read-only catalog verification can leave diagnostic files. They
// are not WALs and are outside the authenticated database file inventory.
const MAX_EXTRA_INFO_LOGS: usize = 32;

fn rocksdb_info_log(name: &str) -> bool {
    name == "LOG"
        || name
            .strip_prefix("LOG.old.")
            .is_some_and(|stamp| !stamp.is_empty() && stamp.bytes().all(|b| b.is_ascii_digit()))
}

async fn exact_entries(
    dir: &Path,
    mut expected: BTreeSet<&str>,
    allow_info_logs: bool,
    max_entries: usize,
) -> Result<()> {
    require_directory(dir).await?;
    let mut entries = tokio::fs::read_dir(dir).await?;
    let mut count = 0;
    while let Some(entry) = entries.next_entry().await? {
        if count >= max_entries {
            return Err(Error::Limit);
        }
        count += 1;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or_else(|| Error::Invalid("non-UTF8 restored entry".into()))?;
        if !(expected.remove(name)
            || allow_info_logs && rocksdb_info_log(name) && entry.file_type().await?.is_file())
        {
            return Err(Error::Invalid(format!("unexpected restored entry {name}")));
        }
    }
    if !expected.is_empty() {
        return Err(Error::Invalid("missing restored entries".into()));
    }
    Ok(())
}

async fn verify_local_file(
    path: &Path,
    size: u64,
    digest: &str,
    description: &str,
    buffer: &mut [u8],
) -> Result<()> {
    require_file(path).await?;
    let mut file = tokio::fs::File::open(path).await?;
    let mismatch = || Error::Integrity(format!("local {description}"));
    if file.metadata().await?.len() != size {
        return Err(mismatch());
    }
    let mut remaining = size;
    let mut hasher = Sha256::new();
    while remaining > 0 {
        let n = remaining.min(buffer.len() as u64) as usize;
        let n = file.read(&mut buffer[..n]).await?;
        if n == 0 {
            return Err(mismatch());
        }
        hasher.update(&buffer[..n]);
        remaining -= n as u64;
    }
    if file.read(&mut buffer[..1]).await? != 0 || format!("{:x}", hasher.finalize()) != digest {
        return Err(mismatch());
    }
    Ok(())
}

impl ProjectionCheckpointStore {
    /// Require this mapping in every native member and bind it to set publications
    /// and retries. Single-database byte transport is unchanged.
    pub fn with_set_definition(mut self, definition: ProjectionDefinitionDigest) -> Self {
        self.reader.set_definition = Some(definition);
        self
    }

    /// Publish a set receipt last. Retry the same generation only with the same sealed input.
    pub async fn upload_set(
        &self,
        root: &Path,
        generation: &str,
        roster: &Roster,
    ) -> Result<Receipt> {
        self.upload_set_inner(root, generation, roster, ChunkUploadMode::CreateFirst)
            .await
    }

    /// Retry publication of the exact same sealed generation and roster.
    /// Fully verify existing chunks before skipping their PUT. Only a missing
    /// chunk goes through atomic create and read-back. Manifests, bounds and
    /// final publication order remain identical to a fresh upload.
    pub async fn resume_upload_set(
        &self,
        root: &Path,
        generation: &str,
        roster: &Roster,
    ) -> Result<Receipt> {
        self.upload_set_inner(root, generation, roster, ChunkUploadMode::VerifyFirst)
            .await
    }

    pub(super) async fn upload_set_inner(
        &self,
        root: &Path,
        generation: &str,
        roster: &Roster,
        mode: ChunkUploadMode,
    ) -> Result<Receipt> {
        let store = &self.reader.inner;
        safe_id(generation)?;
        let roster = canonical_roster(roster, &store.limits)?;
        tokio::time::timeout(store.limits.timeout, async {
            require_directory(root).await?;
            let mut budget = InventoryBudget::new(&store.limits);
            let mut verified = BTreeSet::new();
            let mut members = BTreeMap::new();
            for (name, cuts) in &roster {
                let member = root.join(name);
                let inventory = self.member_inventory(&member, &mut budget).await?;
                check_catalog(&member, cuts, self.reader.set_definition).await?;
                let receipt = store
                    .upload_inventory(
                        &member,
                        &member_id(generation, name),
                        inventory,
                        None,
                        &mut verified,
                        mode,
                    )
                    .await?;
                members.insert(name.clone(), receipt);
            }
            let data = serde_json::to_vec(&Manifest {
                format: set_format(self.reader.set_definition),
                definition_sha256: self.reader.set_definition,
                generation: generation.into(),
                roster,
                members,
            })?;
            if data.len() > store.limits.manifest_bytes {
                return Err(Error::Limit);
            }
            let receipt = Receipt {
                checkpoint_id: generation.into(),
                manifest_sha256: hash(&data),
            };
            store
                .create_verified(&set_key(store, generation), data)
                .await?;
            Ok(receipt)
        })
        .await
        .map_err(|_| Error::Deadline)?
    }
}

impl ProjectionCheckpointReader {
    /// Pin the expected set definition independently of the remote receipt.
    /// Applies to set download and offline audit, not single-database transport.
    pub fn with_set_definition(mut self, definition: ProjectionDefinitionDigest) -> Self {
        self.set_definition = Some(definition);
        self
    }

    /// Return the caller's expected mapping for reopening a downloaded set member.
    /// This value is never derived from the remote envelope.
    pub fn expected_set_definition(&self) -> Option<ProjectionDefinitionDigest> {
        self.set_definition
    }

    /// Audit an already published, offline `destination/ready` against the
    /// trusted set receipt and independently supplied roster. Useful when a
    /// caller lost the result of a completed download. Fetches the set and
    /// member manifests, never chunk bodies, and does not open or modify the
    /// databases. Keep exclusive, immutable ownership of this directory;
    /// never apply to an opened or replayed replica. This does not re-sync
    /// files or grant read admission.
    pub async fn verify_restored_set(
        &self,
        receipt: &Receipt,
        expected: &Roster,
        destination: &Path,
    ) -> Result<RestoredSetVerification> {
        let store = &self.inner;
        safe_id(&receipt.checkpoint_id)?;
        let expected = canonical_roster(expected, &store.limits)?;
        if !valid_hash(&receipt.manifest_sha256) {
            return Err(Error::Invalid("set receipt digest".into()));
        }
        tokio::time::timeout(store.limits.timeout, async {
            exact_entries(destination, BTreeSet::from(["ready"]), false, 1).await?;
            let ready = destination.join("ready");
            exact_entries(
                &ready,
                expected.keys().map(String::as_str).collect(),
                false,
                expected.len(),
            )
            .await?;
            let manifest =
                read_set_manifest(store, receipt, &expected, self.set_definition).await?;
            let mut report = RestoredSetVerification {
                members: manifest.members.len(),
                files: 0,
                bytes: 0,
            };
            let mut budget = InventoryBudget::new(&store.limits);
            let mut buffer = vec![0; 64 * 1024];
            for (name, member) in manifest.members {
                let remote = store.read_manifest(&member, &mut budget).await?;
                let root = ready.join(&name);
                exact_entries(&root, BTreeSet::from(["checkpoint.json", "db"]), false, 2).await?;
                verify_local_file(
                    &root.join("checkpoint.json"),
                    remote.physical_manifest.len() as u64,
                    &hash(remote.physical_manifest.as_bytes()),
                    &format!("{name}/checkpoint.json"),
                    &mut buffer,
                )
                .await?;
                let names = remote
                    .files
                    .iter()
                    .map(|file| {
                        file.name.strip_prefix("db/").ok_or_else(|| {
                            Error::Invalid("unexpected restored database path".into())
                        })
                    })
                    .collect::<Result<_>>()?;
                exact_entries(
                    &root.join("db"),
                    names,
                    true,
                    remote.files.len().saturating_add(MAX_EXTRA_INFO_LOGS),
                )
                .await?;
                for file in remote.files {
                    verify_local_file(
                        &root.join(&file.name),
                        file.size,
                        &file.sha256,
                        &format!("{name}/{}", file.name),
                        &mut buffer,
                    )
                    .await?;
                    report.files = report.files.checked_add(1).ok_or(Error::Limit)?;
                    report.bytes = report.bytes.checked_add(file.size).ok_or(Error::Limit)?;
                }
            }
            Ok(report)
        })
        .await
        .map_err(|_| Error::Deadline)?
    }

    /// Restore the caller's pinned set into a fresh directory, publishing
    /// `ready/<member>/db` together. Replay and admission follow separately.
    pub async fn download_set(
        &self,
        receipt: &Receipt,
        expected: &Roster,
        destination: &Path,
    ) -> Result<()> {
        let store = &self.inner;
        safe_id(&receipt.checkpoint_id)?;
        let expected = canonical_roster(expected, &store.limits)?;
        if !valid_hash(&receipt.manifest_sha256) {
            return Err(Error::Invalid("set receipt digest".into()));
        }
        tokio::time::timeout(store.limits.timeout, async {
            // Do not use the remote store or capacity probe for a path we
            // already know is occupied. Use metadata without following links,
            // so even a dangling link occupies the target name.
            match tokio::fs::symlink_metadata(destination).await {
                Ok(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AlreadyExists,
                        "restore destination exists",
                    )
                    .into());
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            let m = read_set_manifest(store, receipt, &expected, self.set_definition).await?;
            let mut verified = BTreeMap::new();
            if let Some(capacity) = &self.capacity {
                // Hold only bounded raw bytes, never the whole decoded set.
                // Larger or excess manifests are loaded again under their receipt.
                let mut remaining = store.limits.manifest_bytes.min(MAX_RETAINED_MANIFEST_BYTES);
                let mut budget = InventoryBudget::new(&store.limits);
                let mut total = 0u64;
                for (name, member) in &m.members {
                    let bytes = store.read_verified_manifest_bytes(member).await?;
                    let manifest = store.parse_manifest(&bytes, &mut budget)?;
                    total = total
                        .checked_add(manifest.restore_bytes()?)
                        .ok_or(Error::Limit)?;
                    if let Some(left) = remaining.checked_sub(bytes.len()) {
                        verified.insert(name.clone(), bytes.into_boxed_slice());
                        remaining = left;
                    }
                }
                capacity.check(destination, total).await?;
            }
            // Still reserve the destination atomically: another caller can
            // have claimed it while we were reading the pinned manifests.
            tokio::fs::create_dir(destination).await?;
            let pending = destination.join(".pending");
            tokio::fs::create_dir(&pending).await?;
            let mut budget = InventoryBudget::new(&store.limits);
            for (name, member) in m.members {
                let manifest = match verified.remove(&name) {
                    Some(bytes) => store.parse_manifest(&bytes, &mut budget)?,
                    None => store.read_manifest(&member, &mut budget).await?,
                };
                let root = pending.join(&name);
                store.write_download(manifest, &root).await?;
                check_catalog(&root, &expected[&name], self.set_definition).await?;
            }
            tokio::fs::File::open(&pending).await?.sync_all().await?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use velagraph::ordered_projection::replay::Partition;

    #[test]
    fn format_one_set_receipt_golden() {
        let position = Position {
            partition: Partition {
                source: [1; 16],
                pair: 2,
                view: View::First,
            },
            offset: 3,
        };
        let member = Receipt {
            checkpoint_id: member_id("g", "m"),
            manifest_sha256: "a".repeat(64),
        };
        assert_eq!(
            member.checkpoint_id,
            "60342fbc30c0bd5d4671c0a73724c024c3fd69b102d9f2c90ba131cc7e3fe41a"
        );
        let manifest = Manifest {
            format: 1,
            definition_sha256: None,
            generation: "g".into(),
            roster: Roster::from([("m".into(), vec![position])]),
            members: BTreeMap::from([("m".into(), member)]),
        };
        assert_eq!(
            hash(&serde_json::to_vec(&manifest).unwrap()),
            "7621c9e59e188f3c4847997b2eabcf978ffdc01e5b51f80fc0931f74906331b8"
        );
        let bound = Manifest {
            format: 2,
            definition_sha256: Some(
                ProjectionDefinitionDigest::from_canonical(b"mapping-v1").unwrap(),
            ),
            ..manifest
        };
        assert_eq!(
            hash(&serde_json::to_vec(&bound).unwrap()),
            "e13ec1476e9e3c61552b85cc637ad7cb000f0588cdf7a551064648f4a5ae0bf9"
        );
    }
}
