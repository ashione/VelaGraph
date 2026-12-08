//! Admission of a warm, immutable serving copy from one trusted local publisher.
use crate::{Error, Receipt, Result};
use serde::{Deserialize, Serialize};
use std::{fs::File, io::Read, num::NonZeroU64, path::Path};
use velagraph::ordered_projection::replay::{Position, ProjectionLineage};

pub const CACHE: &str = "leased-read-cache-v1";
pub const MARKER: &str = ".owned-v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Owner {
    pub graph: NonZeroU64,
    pub generation: NonZeroU64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Build {
    pub owner: Owner,
    pub lineage: ProjectionLineage,
    pub partition_version: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub cut: Position,
    pub sha256: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Release {
    pub tick: u64,
    pub source: Source,
    pub receipt: Receipt,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<Build>,
}

fn invalid(msg: &str) -> Error {
    Error::Invalid(msg.into())
}
fn limited(path: &Path, max: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.take(max + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max {
        return Err(Error::Limit);
    }
    Ok(bytes)
}
impl Release {
    pub fn current(root: &Path) -> Result<Self> {
        let r: Self = serde_json::from_slice(&limited(&root.join("current.json"), 65536)?)?;
        if r.receipt.checkpoint_id != format!("tick-{}", r.tick)
            || r.receipt.manifest_sha256.len() != 64
            || !r
                .receipt
                .manifest_sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
        {
            return Err(invalid("invalid local release"));
        }
        Ok(r)
    }
    pub fn require_same(&self, other: &Self) -> Result<()> {
        if self.tick != other.tick
            || self.source != other.source
            || self.build != other.build
            || self.receipt.checkpoint_id != other.receipt.checkpoint_id
            || self.receipt.manifest_sha256 != other.receipt.manifest_sha256
        {
            return Err(invalid("selected release unavailable"));
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
pub use linux::{Pinned, Publisher};
#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use std::fs;
    use std::{
        os::{fd::AsRawFd, unix::fs::MetadataExt},
        path::PathBuf,
    };
    use velagraph::{
        ordered_projection::replay::{OwnedServingProjection, QueryablePosition},
        ExecutionControl,
    };
    fn anchored(directory: &File) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd()))
    }
    /// A trusted, dedicated Unix root. Keep its directory handle alive across calls
    /// so a replaced path (even one with the same name) cannot inherit admission.
    pub struct Publisher {
        root: PathBuf,
        directory: File,
        graph: NonZeroU64,
    }
    pub struct Pinned {
        db: OwnedServingProjection,
        _generation: File,
    }
    impl Pinned {
        pub fn serving(&self) -> velagraph::ordered_projection::replay::ServingProjection<'_> {
            self.db.serving()
        }
    }
    impl Publisher {
        pub fn open(root: &Path, graph: NonZeroU64) -> Result<Self> {
            let root = fs::canonicalize(root)?;
            let directory = File::open(&root)?;
            if !directory.metadata()?.is_dir() {
                return Err(invalid("expected publisher directory"));
            }
            Ok(Self {
                root,
                directory,
                graph,
            })
        }
        pub fn graph(&self) -> NonZeroU64 {
            self.graph
        }
        pub fn current(&self) -> Result<Release> {
            let release = Release::current(&anchored(&self.directory))?;
            if release.build.as_ref().map(|b| b.owner.graph) != Some(self.graph) {
                return Err(invalid("release has no matching graph admission"));
            }
            Ok(release)
        }
        /// Never install or reconstruct data on the query path. A cold copy, lock
        /// contention or a changed release yields unavailability for this request.
        pub fn pin(&self, selected: &Release, control: &ExecutionControl) -> Result<Pinned> {
            control.check().map_err(|e| invalid(&e.to_string()))?;
            let namespace = File::open(&self.root)?;
            let expected = self.directory.metadata()?;
            let actual = namespace.metadata()?;
            if (actual.dev(), actual.ino()) != (expected.dev(), expected.ino()) {
                return Err(invalid("publisher directory identity changed"));
            }
            namespace.try_lock_shared().map_err(std::io::Error::from)?;
            selected.require_same(&self.current()?)?;
            let build = selected
                .build
                .as_ref()
                .ok_or_else(|| invalid("missing build admission"))?;
            let cache = anchored(&namespace).join(CACHE);
            let marker = fs::symlink_metadata(cache.join(MARKER))?;
            if !fs::symlink_metadata(&cache)?.is_dir() || !marker.is_file() || marker.len() != 0 {
                return Err(invalid("unrecognized serving cache"));
            }
            let directory = cache.join(&selected.receipt.checkpoint_id);
            use rustix::fs::{open, Mode, OFlags};
            let generation = File::from(
                open(
                    &directory,
                    OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::NOFOLLOW,
                    Mode::empty(),
                )
                .map_err(std::io::Error::from)?,
            );
            generation.try_lock_shared().map_err(std::io::Error::from)?;
            let pinned_path = anchored(&generation);
            if limited(&pinned_path.join("digest"), 64)?
                != selected.receipt.manifest_sha256.as_bytes()
            {
                return Err(invalid("serving copy disagrees with receipt"));
            }
            selected.require_same(&self.current()?)?;
            let db = OwnedServingProjection::open_checkpoint(
                &pinned_path.join("ready/member/db"),
                &build.lineage,
                QueryablePosition {
                    applied: selected.source.cut,
                    version: build.partition_version,
                },
            )
            .map_err(|e| invalid(&e.to_string()))?;
            Ok(Pinned {
                db,
                _generation: generation,
            })
        }
    }
}
