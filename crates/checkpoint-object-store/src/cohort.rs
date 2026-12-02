//! Transport for the explicitly selected local D2 decision-prefix profile.
//! The caller owns immutable source and backend retention throughout each use.
use super::{
    hash, CheckpointReader, CheckpointStore, Error, InventoryBudget, ObjectPath, Receipt, Result,
};
use d2_raft::{
    cohort_inputs::generation::SelectedManifest, participant_writes::Authority,
    transaction_decisions::Cohort,
};
use serde::{Deserialize, Serialize};
use sha2::{digest::Output, Sha256};
use std::{num::NonZeroU64, path::Path};

const MAX_ENVELOPE: usize = 256 * 1024;

/// Store outside the backup with the backend, prefix and intended cut before
/// the final PUT. Both digests are required to verify after an uncertain ACK.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrefixReceipt {
    pub local_sha256: [u8; 32],
    pub envelope_sha256: String,
}

/// Trusted operator selection of one graph and dataset generation for D2 prefix transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GraphPrefixScope {
    pub graph_id: NonZeroU64,
    pub generation: NonZeroU64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PrefixRecord {
    local_record: String,
    replicas: Vec<Receipt>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "format", deny_unknown_fields)]
enum Envelope {
    #[serde(rename = "d2-prefix-transport-v1")]
    Legacy(PrefixRecord),
    #[serde(rename = "graph-d2-prefix-transport-v1")]
    Graph {
        scope: GraphPrefixScope,
        record: PrefixRecord,
    },
}

/// Uploaded replicas awaiting final readback, semantic validation and publication.
pub struct StagedPrefix<'a> {
    store: &'a CheckpointStore,
    selection: SelectedManifest,
    replicas: Vec<Receipt>,
    envelope: Vec<u8>,
    receipt: PrefixReceipt,
}

fn invalid_prefix(error: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("D2 prefix: {error:#}"))
}
fn digest_hex(digest: [u8; 32]) -> String {
    format!("{:x}", Output::<Sha256>::from(digest))
}
fn replica_id(local: &str, shard: u64) -> String {
    format!("d2-{local}-{shard}")
}

impl CheckpointStore {
    /// Bind D2 prefix publication to the configured dataset. Physical blobs remain shared.
    pub fn with_graph_prefix(mut self, scope: GraphPrefixScope) -> Self {
        self.graph_prefix = Some(scope);
        self
    }

    fn prefix_key(&self, digest: [u8; 32]) -> ObjectPath {
        let digest = digest_hex(digest);
        match self.graph_prefix {
            Some(scope) => ObjectPath::from(format!(
                "{}/graph-d2-prefixes/{}/{}/{digest}/generation.json",
                self.prefix, scope.graph_id, scope.generation
            )),
            None => ObjectPath::from(format!(
                "{}/d2-prefixes/{digest}/generation.json",
                self.prefix
            )),
        }
    }

    /// Reopen a published local generation selected by its trusted producer
    /// digest and cut. Upload its physical replicas using create-only receipts.
    /// Retrying requires the same backend, prefix, input and chunk size.
    pub async fn stage_prefix(
        &self,
        root: &Path,
        digest: [u8; 32],
        authority: &Authority,
        cohort: &Cohort,
        version: u64,
    ) -> Result<StagedPrefix<'_>> {
        tokio::time::timeout(self.limits.timeout, async {
            let selection = SelectedManifest::read(root, digest, authority, cohort, version)
                .map_err(invalid_prefix)?;
            let local = digest_hex(digest);
            let mut budget = InventoryBudget::new(&self.limits);
            let mut replicas = Vec::new();
            for (shard, physical_digest) in selection.replicas() {
                let receipt = self
                    .upload_inner(
                        &root.join(shard.to_string()),
                        &replica_id(&local, shard),
                        Some(physical_digest),
                        &mut budget,
                    )
                    .await?;
                replicas.push(receipt);
            }
            let record = std::str::from_utf8(selection.as_bytes()).map_err(invalid_prefix)?;
            let record = PrefixRecord {
                local_record: record.to_owned(),
                replicas: replicas.clone(),
            };
            let envelope = serde_json::to_vec(&match self.graph_prefix {
                Some(scope) => Envelope::Graph { scope, record },
                None => Envelope::Legacy(record),
            })?;
            if envelope.len() > MAX_ENVELOPE.min(self.limits.manifest_bytes) {
                return Err(Error::Limit);
            }
            let receipt = PrefixReceipt {
                local_sha256: digest,
                envelope_sha256: hash(&envelope),
            };
            Ok(StagedPrefix {
                store: self,
                selection,
                replicas,
                envelope,
                receipt,
            })
        })
        .await
        .map_err(|_| Error::Deadline)?
    }

    async fn verify_replicas(
        &self,
        selection: &SelectedManifest,
        replicas: &[Receipt],
        digest: [u8; 32],
        scratch_parent: &Path,
    ) -> Result<()> {
        let scratch = self
            .download_replicas(selection, replicas, digest, scratch_parent)
            .await?;
        selection
            .verify_components(scratch.path())
            .await
            .map_err(invalid_prefix)?;
        scratch.close()?;
        Ok(())
    }

    async fn download_replicas(
        &self,
        selection: &SelectedManifest,
        replicas: &[Receipt],
        digest: [u8; 32],
        scratch_parent: &Path,
    ) -> Result<tempfile::TempDir> {
        let local = digest_hex(digest);
        if selection.replicas().count() != replicas.len()
            || selection
                .replicas()
                .zip(replicas)
                .any(|((shard, _), receipt)| receipt.checkpoint_id != replica_id(&local, shard))
        {
            return Err(Error::Invalid("generation replica set".into()));
        }
        let mut directory = tempfile::Builder::new();
        directory.prefix("d2-prefix-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            directory.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let scratch = directory.tempdir_in(scratch_parent)?;
        super::guard_offline_directory(scratch.path()).await?;
        let mut budget = InventoryBudget::new(&self.limits);
        for ((shard, physical_digest), receipt) in selection.replicas().zip(replicas) {
            let remote = self.read_manifest(receipt, &mut budget).await?;
            if hash(remote.physical_manifest.as_bytes()) != digest_hex(physical_digest) {
                return Err(Error::Integrity(format!("group {shard} physical manifest")));
            }
            self.write_download(remote, &scratch.path().join(shard.to_string()))
                .await?;
        }
        Ok(scratch)
    }
}

impl StagedPrefix<'_> {
    pub fn receipt(&self) -> &PrefixReceipt {
        &self.receipt
    }

    /// Re-read the object closure into private scratch, verify the exact local
    /// capture and fixed V, then conditionally create the generation record.
    pub async fn publish(&self, scratch_parent: &Path) -> Result<()> {
        let start = tokio::time::Instant::now();
        tokio::time::timeout(self.store.limits.timeout, async {
            self.store
                .verify_replicas(
                    &self.selection,
                    &self.replicas,
                    self.receipt.local_sha256,
                    scratch_parent,
                )
                .await?;
            if start.elapsed() >= self.store.limits.timeout {
                return Err(Error::Deadline);
            }
            self.store
                .create_verified(
                    &self.store.prefix_key(self.receipt.local_sha256),
                    self.envelope.clone(),
                )
                .await
        })
        .await
        .map_err(|_| Error::Deadline)?
    }
}

impl CheckpointReader {
    /// Require the configured graph and generation when verifying or restoring a D2 prefix.
    pub fn with_graph_prefix(mut self, scope: GraphPrefixScope) -> Self {
        self.inner = self.inner.with_graph_prefix(scope);
        self
    }

    /// Verify an explicit receipt on a read-only backend. Every required
    /// manifest and chunk is fetched and the staged D2 state is reopened.
    /// Scratch is private to this call and successful verification grants no pin.
    pub async fn verify_prefix(
        &self,
        receipt: &PrefixReceipt,
        authority: &Authority,
        cohort: &Cohort,
        version: u64,
        scratch_parent: &Path,
    ) -> Result<()> {
        let start = tokio::time::Instant::now();
        tokio::time::timeout(self.inner.limits.timeout, async {
            let (selection, replicas) = self
                .read_prefix(receipt, authority, cohort, version)
                .await?;
            self.inner
                .verify_replicas(&selection, &replicas, receipt.local_sha256, scratch_parent)
                .await?;
            if start.elapsed() >= self.inner.limits.timeout {
                return Err(Error::Deadline);
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::Deadline)?
    }

    /// Restore a retained remote generation through a read-only backend. Download
    /// into private scratch, then restore to a fresh caller-owned offline path.
    /// Budget disk for both copies. On an uncertain result, verify the destination
    /// using the producer digest and cut; retry only in a fresh directory.
    pub async fn restore_prefix(
        &self,
        receipt: &PrefixReceipt,
        authority: &Authority,
        cohort: &Cohort,
        version: u64,
        scratch_parent: &Path,
        destination: &Path,
    ) -> Result<()> {
        let start = tokio::time::Instant::now();
        tokio::time::timeout(self.inner.limits.timeout, async {
            // Avoid downloading the cohort for an already occupied path. The
            // local restore still reserves it atomically after transfer.
            match tokio::fs::symlink_metadata(destination).await {
                Ok(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AlreadyExists,
                        "restore destination exists",
                    )
                    .into())
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            let (selection, replicas) = self
                .read_prefix(receipt, authority, cohort, version)
                .await?;
            let scratch = self
                .inner
                .download_replicas(&selection, &replicas, receipt.local_sha256, scratch_parent)
                .await?;
            selection
                .restore_components_offline(scratch.path(), destination)
                .await
                .map_err(|error| match error.downcast::<std::io::Error>() {
                    Ok(io) => Error::Io(io),
                    Err(error) => invalid_prefix(error),
                })?;
            scratch.close()?;
            if start.elapsed() >= self.inner.limits.timeout {
                return Err(Error::Deadline);
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::Deadline)?
    }

    async fn read_prefix(
        &self,
        receipt: &PrefixReceipt,
        authority: &Authority,
        cohort: &Cohort,
        version: u64,
    ) -> Result<(SelectedManifest, Vec<Receipt>)> {
        if !super::valid_hash(&receipt.envelope_sha256) {
            return Err(Error::Invalid("generation receipt digest".into()));
        }
        let bytes = self
            .inner
            .read_bounded(
                &self.inner.prefix_key(receipt.local_sha256),
                MAX_ENVELOPE.min(self.inner.limits.manifest_bytes),
            )
            .await?;
        if hash(&bytes) != receipt.envelope_sha256 {
            return Err(Error::Integrity("generation envelope".into()));
        }
        let record = match (
            self.inner.graph_prefix,
            serde_json::from_slice::<Envelope>(&bytes)?,
        ) {
            (None, Envelope::Legacy(record)) => record,
            (Some(expected), Envelope::Graph { scope, record }) if scope == expected => record,
            _ => {
                return Err(Error::Invalid(
                    "D2 prefix graph or generation mismatch".into(),
                ))
            }
        };
        let selection = SelectedManifest::decode(
            record.local_record.into_bytes(),
            receipt.local_sha256,
            authority,
            cohort,
            version,
        )
        .map_err(invalid_prefix)?;
        Ok((selection, record.replicas))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_envelope_wire_formats() {
        // This fixture pins the outer wire bytes only. Local D2 records and replicas
        // are semantically validated during stage, verify and restore.
        let record = || PrefixRecord {
            local_record: "{}".into(),
            replicas: vec![],
        };
        let legacy = r#"{"format":"d2-prefix-transport-v1","local_record":"{}","replicas":[]}"#;
        let scoped = r#"{"format":"graph-d2-prefix-transport-v1","scope":{"graph_id":2,"generation":7},"record":{"local_record":"{}","replicas":[]}}"#;
        let scope = GraphPrefixScope {
            graph_id: NonZeroU64::new(2).unwrap(),
            generation: NonZeroU64::new(7).unwrap(),
        };
        for (envelope, expected) in [
            (Envelope::Legacy(record()), legacy),
            (
                Envelope::Graph {
                    scope,
                    record: record(),
                },
                scoped,
            ),
        ] {
            assert_eq!(serde_json::to_string(&envelope).unwrap(), expected);
            let decoded: Envelope = serde_json::from_str(expected).unwrap();
            assert_eq!(serde_json::to_string(&decoded).unwrap(), expected);
        }
    }
}
