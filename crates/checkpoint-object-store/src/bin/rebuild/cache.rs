//! Local serving copies only. The immutable publication store is outside this directory.
use super::{bytes, write_synced, Release, Result};
use checkpoint_object_store::{projection_set::Roster, Limits, ProjectionCheckpointReader};
use object_store::local::LocalFileSystem;
use serde::Deserialize;
use serde_json::json;
use std::{
    fs::{self, File},
    io::{BufRead, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use velagraph::{ordered_projection::replay::BaselineReader, ExecutionControl};

use checkpoint_object_store::projection_publication::{CACHE, MARKER};

// Serialize name lookup, installation, and retirement. The independent shared
// generation lock outlives this guard, covering every point read in a session.
fn namespace(root: &Path) -> Result<(File, PathBuf)> {
    let guard = File::open(root)?;
    guard.lock()?;
    let path = root.join(CACHE);
    match fs::create_dir(&path) {
        Ok(()) => {}
        Err(e)
            if e.kind() == std::io::ErrorKind::AlreadyExists
                && fs::symlink_metadata(&path)?.is_dir() => {}
        Err(e) => return Err(e.into()),
    }
    let marker = path.join(MARKER);
    match fs::symlink_metadata(&marker) {
        Ok(m) if m.is_file() && m.len() == 0 => {}
        Ok(_) => return Err("unrecognized serving cache marker".into()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // Recover the empty directory left by a crash before create_new.
            if fs::read_dir(&path)?.next().transpose()?.is_some() {
                return Err("refusing nonempty unmarked serving cache".into());
            }
            File::create_new(marker)?.sync_all()?;
            File::open(&path)?.sync_all()?;
            guard.sync_all()?;
        }
        Err(e) => return Err(e.into()),
    }
    Ok((guard, path))
}
struct Session {
    db: BaselineReader,
    release: Release,
    _lease: File, // Drop after the database closes.
}
async fn pin(root: &Path, selected: Option<&Release>) -> Result<Session> {
    let (_guard, cache) = namespace(root)?;
    let release = Release::current(root)?;
    if let Some(selected) = selected {
        selected.require_same(&release)?;
    }
    let dir = cache.join(&release.receipt.checkpoint_id);
    let stage = cache.join("installing");
    if !dir.try_exists()? {
        if stage.try_exists()? {
            fs::remove_dir_all(&stage)?;
        }
        let roster = Roster::from([("member".into(), vec![release.source.cut])]);
        let objects = Arc::new(LocalFileSystem::new_with_prefix(root.join("objects"))?);
        let reader = ProjectionCheckpointReader::new(objects, "rebuild".into(), Limits::default())?;
        reader
            .with_disk_reserve(0)
            .download_set(&release.receipt, &roster, &stage)
            .await?;
        write_synced(
            &stage.join("digest"),
            release.receipt.manifest_sha256.as_bytes(),
        )?;
        fs::rename(&stage, &dir)?;
        File::open(&cache)?.sync_all()?;
    }
    if bytes(&dir.join("digest"), 64)? != release.receipt.manifest_sha256.as_bytes() {
        return Err("cached generation disagrees with current receipt".into());
    }
    let lease = File::open(&dir)?;
    lease.lock_shared()?;
    // The publisher can atomically replace current.json during a cold download.
    // Recheck with the generation lease held, before opening the database.
    if let Some(selected) = selected {
        selected.require_same(&Release::current(root)?)?;
    }
    let db = BaselineReader::open(&dir.join("ready/member/db"), release.source.cut)?;
    if let Some(build) = &release.build {
        let (lineage, position) = db.build_position()?;
        if lineage != build.lineage || position.version != build.partition_version {
            return Err("serving database disagrees with the published build".into());
        }
    }
    Ok(Session {
        db,
        release,
        _lease: lease,
    })
}

pub(super) fn collect(root: &Path) -> Result<()> {
    if !root.join(CACHE).try_exists()? {
        return Ok(());
    }
    let (_guard, cache) = namespace(root)?;
    let current = Release::current(root)?.tick;
    // The installer holds the namespace lock throughout download and rename.
    // Here an unfinished staging directory has no live installer or readers.
    let stage = cache.join("installing");
    if stage.try_exists()? {
        fs::remove_dir_all(stage)?;
    }
    let trash = cache.join("retiring");
    if trash.try_exists()? {
        fs::remove_dir_all(&trash)?;
    }
    for entry in fs::read_dir(&cache)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(tick) = name
            .to_str()
            .and_then(|s| s.strip_prefix("tick-"))
            .and_then(|s| s.parse::<u64>().ok())
        else {
            continue;
        };
        if tick >= current || name.to_str() != Some(&format!("tick-{tick}")) {
            continue;
        }
        if !entry.file_type()?.is_dir() {
            return Err("invalid generation directory".into());
        }
        let lease = File::open(entry.path())?;
        match lease.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                println!("retained tick-{tick}");
                continue;
            }
            Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
        }
        let digest = bytes(&entry.path().join("digest"), 64)?;
        if digest.len() != 64 || !digest.iter().all(u8::is_ascii_hexdigit) {
            return Err("unrecognized generation cache entry".into());
        }
        fs::rename(entry.path(), &trash)?;
        File::open(&cache)?.sync_all()?;
        fs::remove_dir_all(&trash)?;
        File::open(&cache)?.sync_all()?;
        println!("collected tick-{tick}");
    }
    Ok(())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    row_id: u64,
    time: i64,
}
pub(super) async fn read(root: &Path, selected: Option<&Release>) -> Result<()> {
    let session = pin(root, selected).await?;
    let mut output = std::io::stdout().lock();
    writeln!(
        output,
        "{}",
        json!({"generation":session.release.receipt.checkpoint_id,"cut":session.release.source.cut})
    )?;
    output.flush()?;
    let input = std::io::stdin();
    let mut input = input.lock();
    loop {
        use std::io::Read;
        let mut line = String::new();
        if (&mut input).take(4097).read_line(&mut line)? == 0 {
            break;
        }
        if line.len() > 4096 {
            return Err("point request exceeds 4096 bytes".into());
        }
        let q: Query = serde_json::from_str(&line)?;
        let ctrl = ExecutionControl::new(Default::default(), Duration::from_secs(5))?;
        let row = session.db.point(q.time, q.row_id, &ctrl)?;
        writeln!(
            output,
            "{}",
            json!({"generation":session.release.receipt.checkpoint_id,"offset":session.release.source.cut.offset,"version":row.version,"ids":row.ids})
        )?;
        output.flush()?;
    }
    Ok(())
}
