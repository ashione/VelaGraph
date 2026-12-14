#[path = "cache.rs"]
mod cache;
use checkpoint_object_store::{
    projection_publication::{Build, Owner, Release, Source},
    projection_set::Roster,
    projection_spool::ProjectionSpool,
    CreateCapability, Limits, ProjectionCheckpointStore,
};
use object_store::local::LocalFileSystem;
use serde::{de::DeserializeOwned, Deserialize};
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    fs::{self, File},
    io::{Read, Write},
    num::{NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use velagraph::{
    ordered_projection::{
        replay::{Position, ReplayBuilder},
        Entry, RowChange,
    },
    ExecutionControl,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    collect_serving_cache: bool,
    owner: Option<Owner>,
    interval_seconds: Option<NonZeroU64>,
    root: Option<PathBuf>,
    snapshot: Option<PathBuf>,
    estimated_peak_bytes: Option<NonZeroU64>,
    reserve_bytes: Option<u64>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    cut: Position,
    rows: Vec<Row>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    id: u64,
    entries: Vec<Entry>,
}

fn bytes(path: &Path, limit: u64) -> std::io::Result<Vec<u8>> {
    let mut data = Vec::new();
    File::open(path)?.take(limit + 1).read_to_end(&mut data)?;
    if data.len() as u64 > limit {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "input too large",
        ));
    }
    Ok(data)
}
fn metadata<T: DeserializeOwned>(path: &Path) -> Result<T> {
    Ok(serde_json::from_slice(&bytes(path, 65536)?)?)
}
fn write_synced(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let mut file = File::create(path)?;
    file.write_all(data)?;
    file.sync_all()
}
fn validate(source: &Source, previous: Option<&Release>) -> Result<()> {
    if let Some(old) = previous {
        if source.cut.partition != old.source.cut.partition
            || source.cut.offset < old.source.cut.offset
            || (source.cut.offset == old.source.cut.offset && source != &old.source)
        {
            return Err("snapshot source changed, regressed, or differs at the same cut".into());
        }
    }
    Ok(())
}

fn seal(
    pending: &Path,
    snapshot: &Path,
    previous: Option<&Release>,
    owner: Option<Owner>,
) -> Result<Source> {
    let data = bytes(snapshot, 16 << 20)?;
    let input: Snapshot = serde_json::from_slice(&data)?;
    let source = Source {
        cut: input.cut,
        sha256: format!("{:x}", Sha256::digest(data)),
    };
    validate(&source, previous)?;
    if !input.rows.windows(2).all(|r| r[0].id < r[1].id) {
        return Err("expected strictly increasing row IDs".into());
    }
    // An incomplete build has never been submitted to the immutable store.
    let stage = pending.join("building");
    if stage.try_exists()? {
        fs::remove_dir_all(&stage)?;
    }
    fs::create_dir(&stage)?;
    let member = stage.join("member");
    fs::create_dir(&member)?;
    let mut builder = ReplayBuilder::create(&stage.join("work"), &[input.cut], true)?;
    let control = ExecutionControl::new(Default::default(), Duration::from_secs(120))?;
    let changes: Vec<_> = input
        .rows
        .into_iter()
        .map(|r| RowChange::Set {
            id: r.id,
            entries: r.entries,
        })
        .collect();
    for chunk in changes.chunks(128) {
        builder.append(input.cut.partition, chunk, &control)?;
    }
    builder.finish_partition(input.cut.partition)?;
    builder.checkpoint(&member.join("db"))?;
    if let Some(owner) = owner {
        let checkpoint = velagraph::ordered_projection::replay::BaselineReader::open(
            &member.join("db"),
            source.cut,
        )?;
        let (lineage, position) = checkpoint.build_position()?;
        let build = Build {
            owner,
            lineage,
            partition_version: position.version,
        };
        write_synced(&member.join("build.json"), &serde_json::to_vec(&build)?)?;
    }
    write_synced(&member.join("source.json"), &serde_json::to_vec(&source)?)?;
    File::open(&member)?.sync_all()?;
    fs::rename(&member, pending.join("member"))?;
    File::open(pending)?.sync_all()?;
    Ok(source)
}

pub(super) async fn run() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let path = PathBuf::from(
        args.next()
            .ok_or("usage: projection-rebuild CONFIG [TIMER_UNIX_SECONDS]")?,
    );
    if path == Path::new("--read-current") || path == Path::new("--read-selected") {
        let root = PathBuf::from(
            args.next()
                .ok_or("read mode requires a local publisher root")?,
        );
        let selected = if path == Path::new("--read-selected") {
            let file = args
                .next()
                .ok_or("--read-selected requires a saved release file")?;
            Some(metadata::<Release>(Path::new(&file))?)
        } else {
            None
        };
        if args.next().is_some() {
            return Err("unexpected extra argument".into());
        }
        return cache::read(&root, selected.as_ref()).await;
    }
    let now = match args.next() {
        Some(s) => s.to_str().ok_or("invalid timer timestamp")?.parse()?,
        None => SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
    };
    if args.next().is_some() {
        return Err("unexpected extra argument".into());
    }
    let cfg: Config = metadata(&path)?;
    if !cfg.enabled {
        println!("disabled");
        return Ok(());
    }
    let interval = cfg
        .interval_seconds
        .ok_or("interval_seconds required")?
        .get();
    let root = cfg.root.ok_or("root required")?;
    let snapshot = cfg.snapshot.ok_or("snapshot required")?;
    let peak = cfg
        .estimated_peak_bytes
        .ok_or("estimated_peak_bytes required")?
        .get();
    let reserve = cfg.reserve_bytes.ok_or("reserve_bytes required")?;
    let spool_path = root.join("spool");
    let mut spool = match ProjectionSpool::open(&spool_path, NonZeroUsize::MIN) {
        Err(checkpoint_object_store::Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            ProjectionSpool::create(&spool_path, NonZeroUsize::MIN)?
        }
        other => other?,
    };
    let current = root.join("current.json");
    let previous: Option<Release> = if current.try_exists()? {
        Some(metadata(&current)?)
    } else {
        None
    };
    // Reclaim eligible copies before disk admission too: a failed or overdue
    // build must not permanently prevent the collector from freeing space.
    if cfg.collect_serving_cache && previous.is_some() {
        cache::collect(&root)?;
    }
    let pending = spool.pending()?;
    let (id, tick, dir) = match pending.as_slice() {
        [] => {
            if previous
                .as_ref()
                .is_some_and(|p| now.saturating_sub(p.tick) < interval)
            {
                println!("not due");
                return Ok(());
            }
            let id = format!("tick-{now}");
            let dir = spool.begin_with_disk_budget(&id, peak, reserve)?;
            (id, now, dir)
        }
        [id] => {
            let tick: u64 = id
                .strip_prefix("tick-")
                .ok_or("foreign pending generation")?
                .parse()?;
            if *id != format!("tick-{tick}") || previous.as_ref().is_some_and(|p| p.tick > tick) {
                return Err("invalid pending generation".into());
            }
            (id.clone(), tick, spool.pending_path(id)?)
        }
        _ => return Err("expected at most one pending generation".into()),
    };
    if let Some((prior, old)) = previous
        .as_ref()
        .and_then(|p| p.build.as_ref().map(|b| (p, b)))
    {
        let owner = cfg.owner.ok_or("bound publisher requires an owner")?;
        if old.owner.graph != owner.graph
            || (prior.tick != tick && owner.generation <= old.owner.generation)
        {
            return Err("publisher graph changed or generation did not advance".into());
        }
    }
    let member = dir.join("member");
    let sealed_retry = member.try_exists()?;
    let source: Source = if sealed_retry {
        metadata(&member.join("source.json"))?
    } else {
        if previous.as_ref().is_some_and(|p| p.tick == tick) {
            return Err("missing sealed published input".into());
        }
        spool.check_disk_budget(peak, reserve)?;
        seal(&dir, &snapshot, previous.as_ref(), cfg.owner)?
    };
    validate(&source, previous.as_ref())?;
    let build: Option<Build> = match fs::symlink_metadata(member.join("build.json")) {
        Ok(_) => Some(metadata(&member.join("build.json"))?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    if build.as_ref().map(|b| b.owner) != cfg.owner {
        return Err("sealed build owner differs from configured owner".into());
    }
    let objects = root.join("objects");
    fs::create_dir_all(&objects)?;
    let store = ProjectionCheckpointStore::new(
        Arc::new(LocalFileSystem::new_with_prefix(&objects)?),
        "rebuild".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )?;
    let roster = Roster::from([("member".to_owned(), vec![source.cut])]);
    let acknowledge = async |receipt: &checkpoint_object_store::Receipt| {
        if let Some(old) = &previous {
            if old.tick == tick
                && (old.receipt.checkpoint_id != receipt.checkpoint_id
                    || old.receipt.manifest_sha256 != receipt.manifest_sha256
                    || old.build != build)
            {
                return Err(checkpoint_object_store::Error::Integrity(
                    "same tick has another receipt".into(),
                ));
            }
        }
        let release = Release {
            tick,
            build,
            source,
            receipt: receipt.clone(),
        };
        let tmp = root.join("current.tmp");
        write_synced(&tmp, &serde_json::to_vec(&release)?)?;
        fs::rename(tmp, &current)?;
        File::open(&root)?.sync_all()?;
        Ok(())
    };
    if sealed_retry {
        spool
            .resume_publish(&store, &id, &roster, acknowledge)
            .await?;
    } else {
        spool.publish(&store, &id, &roster, acknowledge).await?;
    }
    println!("published {id}");
    if cfg.collect_serving_cache {
        if let Err(error) = cache::collect(&root) {
            // The catalog acknowledgment is durable. Do not report a failed build.
            eprintln!("published {id}; serving cache cleanup deferred: {error}");
        }
    }
    Ok(())
}
