//! Immutable sets of local ordered-projection checkpoints. The caller freezes the
//! roster before building and owns immutable member roots throughout publication.
use super::*;
use std::collections::BTreeMap;
use velagraph::ordered_projection::{
    replay::{verify_baseline, Position},
    View,
};

/// One subdirectory per physical database, each containing the native `db/` checkpoint.
/// Each pair/view has exactly one owner. Positions include the source incarnation.
pub type Roster = BTreeMap<String, Vec<Position>>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: u32,
    generation: String,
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
async fn check_catalog(root: &Path, cuts: &[Position]) -> Result<()> {
    let db = root.join("db");
    let cuts = cuts.to_vec();
    tokio::task::spawn_blocking(move || verify_baseline(&db, &cuts))
        .await
        .map_err(|_| Error::Invalid("native verification task failed".into()))?
        .map_err(|e| Error::Invalid(format!("native baseline verification: {e}")))
}

impl ProjectionCheckpointStore {
    /// Publish a set receipt last. Retry the same generation only with the same sealed input.
    pub async fn upload_set(
        &self,
        root: &Path,
        generation: &str,
        roster: &Roster,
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
                check_catalog(&member, cuts).await?;
                let receipt = store
                    .upload_inventory(
                        &member,
                        &member_id(generation, name),
                        inventory,
                        None,
                        &mut verified,
                    )
                    .await?;
                members.insert(name.clone(), receipt);
            }
            let data = serde_json::to_vec(&Manifest {
                format: 1,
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
                || m.format != 1
                || m.generation != receipt.checkpoint_id
                || m.roster != expected
                || m.members.keys().ne(expected.keys())
            {
                return Err(Error::Invalid("set identity or roster mismatch".into()));
            }
            if let Some(capacity) = &self.capacity {
                // Re-read pinned manifests during restore to keep memory bounded
                // by one manifest even for large sets.
                let mut budget = InventoryBudget::new(&store.limits);
                let mut total = 0u64;
                for (name, member) in &m.members {
                    if member.checkpoint_id != member_id(&m.generation, name) {
                        return Err(Error::Invalid("unexpected member identity".into()));
                    }
                    let manifest = store.read_manifest(member, &mut budget).await?;
                    total = total
                        .checked_add(manifest.restore_bytes()?)
                        .ok_or(Error::Limit)?;
                }
                capacity.check(destination, total).await?;
            }
            tokio::fs::create_dir(destination).await?;
            let pending = destination.join(".pending");
            tokio::fs::create_dir(&pending).await?;
            let mut budget = InventoryBudget::new(&store.limits);
            for (name, member) in m.members {
                if member.checkpoint_id != member_id(&m.generation, &name) {
                    return Err(Error::Invalid("unexpected member identity".into()));
                }
                let manifest = store.read_manifest(&member, &mut budget).await?;
                let root = pending.join(&name);
                store.write_download(manifest, &root).await?;
                check_catalog(&root, &expected[&name]).await?;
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
            generation: "g".into(),
            roster: Roster::from([("m".into(), vec![position])]),
            members: BTreeMap::from([("m".into(), member)]),
        };
        assert_eq!(
            hash(&serde_json::to_vec(&manifest).unwrap()),
            "7621c9e59e188f3c4847997b2eabcf978ffdc01e5b51f80fc0931f74906331b8"
        );
    }
}
