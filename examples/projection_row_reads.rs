//! Deterministic, paired warm-read benchmark for the local projection API.
use std::time::{Duration, Instant};
use velagraph::ordered_projection::{Entry, ProjectionStore, RowChange, View};
use velagraph::{CancellationToken, ExecutionControl};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const ROWS: u64 = 2048;
const BATCH: usize = 128;
const PAGE: usize = 128;

fn control() -> Result<ExecutionControl> {
    Ok(ExecutionControl::new(
        CancellationToken::default(),
        Duration::from_secs(120),
    )?)
}

fn entries(id: u64, width: usize) -> Vec<Entry> {
    (0..width)
        .map(|i| Entry {
            id: id * 1024 + i as u64,
            from: 0,
            to: 10,
        })
        .collect()
}

fn timed<T>(f: impl FnOnce() -> Result<T>) -> Result<(T, u128)> {
    let start = Instant::now();
    let value = f()?;
    Ok((value, start.elapsed().as_nanos()))
}

fn percentile(mut values: Vec<u128>, p: usize) -> f64 {
    values.sort_unstable();
    values[(values.len() * p).div_ceil(100) - 1] as f64 / 1000.
}

fn paired<T: PartialEq>(
    turn: usize,
    expected: &T,
    baseline: impl FnOnce() -> Result<T>,
    new: impl FnOnce() -> Result<T>,
    old_times: &mut Vec<u128>,
    new_times: &mut Vec<u128>,
) -> Result<()> {
    let (old, new) = if turn.is_multiple_of(2) {
        (timed(baseline)?, timed(new)?)
    } else {
        let new = timed(new)?;
        (timed(baseline)?, new)
    };
    assert!(old.0 == *expected && new.0 == *expected);
    if turn > 0 {
        old_times.push(old.1);
        new_times.push(new.1);
    }
    Ok(())
}

fn run(name: &str, width: usize, keep: u64, history: usize) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = ProjectionStore::open(dir.path(), false)?;
    let c = control()?;
    let mut version = 0;
    let mut seed_writes = Vec::new();
    for base in (0..ROWS).step_by(16) {
        let changes: Vec<_> = (base..base + 16)
            .map(|id| RowChange::Set {
                id,
                entries: entries(id, width),
            })
            .collect();
        let (next, ns) = timed(|| Ok(store.publish(0, View::First, version, &changes, &c)?))?;
        version = next;
        seed_writes.push(ns);
    }
    for chunk in (0..ROWS)
        .filter(|id| id % keep != 0)
        .collect::<Vec<_>>()
        .chunks(256)
    {
        version = store.publish(
            0,
            View::First,
            version,
            &chunk
                .iter()
                .map(|&id| RowChange::Remove { id })
                .collect::<Vec<_>>(),
            &c,
        )?;
    }
    let pinned = version;
    // Modify hot rows AFTER pinning to exercise historical seeks.
    for turn in 0..history {
        let id = turn as u64 % 8;
        version = store.publish(
            0,
            View::First,
            version,
            &[RowChange::Set {
                id,
                entries: entries(id, width),
            }],
            &c,
        )?;
    }
    drop(store);
    let mut file_bytes = 0;
    for entry in std::fs::read_dir(dir.path())? {
        let path = entry?.path();
        if matches!(
            path.extension().and_then(|x| x.to_str()),
            Some("sst" | "log")
        ) {
            file_bytes += path.metadata()?.len();
        }
    }
    let store = ProjectionStore::open(dir.path(), false)?;
    let c = control()?;
    let exists = |id: u64| -> Result<bool> {
        Ok(store
            .point(0, View::First, Some(pinned), 20, id, &c)?
            .ids
            .is_some())
    };
    let expected: Vec<_> = (0..ROWS).filter(|i| i % keep == 0).collect();
    let mut scan_old = Vec::new();
    let mut scan_new = Vec::new();
    for turn in 0..=15 {
        paired(
            turn,
            &expected,
            || {
                let mut ids = Vec::new();
                for id in 0..ROWS {
                    if exists(id)? {
                        ids.push(id);
                    }
                }
                Ok(ids)
            },
            || {
                let mut next = None;
                let mut ids = Vec::new();
                loop {
                    let page = store.scan_row_ids(0, View::First, Some(pinned), next, PAGE, &c)?;
                    ids.extend(page.ids);
                    next = page.next;
                    if next.is_none() {
                        break;
                    }
                }
                Ok(ids)
            },
            &mut scan_old,
            &mut scan_new,
        )?;
    }
    let mut rng = 7241u64;
    let mut batch_old = Vec::new();
    let mut batch_new = Vec::new();
    for turn in 0..=400 {
        let ids: Vec<_> = (0..BATCH)
            .map(|_| {
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                (rng >> 32) % (ROWS * 2)
            })
            .collect();
        let expected: Vec<_> = ids.iter().map(|&id| id < ROWS && id % keep == 0).collect();
        paired(
            turn,
            &expected,
            || ids.iter().map(|&id| exists(id)).collect(),
            || {
                Ok(store
                    .contains_rows(0, View::First, Some(pinned), &ids, &c)?
                    .present)
            },
            &mut batch_old,
            &mut batch_new,
        )?;
    }
    println!("{name} scan_point_p50_us={:.1} scan_page_p50_us={:.1} batch_point_p50_us={:.1} batch_contains_p50_us={:.1} batch_point_p99_us={:.1} batch_contains_p99_us={:.1} seed_publish_p50_us={:.1} wal_sst_bytes={file_bytes}",percentile(scan_old,50),percentile(scan_new,50),percentile(batch_old.clone(),50),percentile(batch_new.clone(),50),percentile(batch_old,99),percentile(batch_new,99),percentile(seed_writes,50));
    Ok(())
}
fn main() -> Result<()> {
    run("narrow_dense", 4, 1, 0)?;
    run("wide_dense", 512, 1, 0)?;
    run("wide_sparse_history", 512, 16, 256)
}
