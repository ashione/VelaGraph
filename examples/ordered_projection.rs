//! Generated local comparison of inline and peer-referenced ordered rows.
use std::time::{Duration, Instant};
use velagraph::{
    ordered_projection::{Entry, ProjectionStore, RowChange, View},
    CancellationToken, ExecutionControl,
};

fn entries(pair: u64, view: View, change: u64) -> Vec<Entry> {
    let mut entries: Vec<_> = (0..128)
        .map(|i| Entry {
            id: pair * 1000 + i / 2,
            from: -3,
            to: 9,
        })
        .collect();
    if matches!(view, View::Second) {
        entries[64].id += change;
    }
    entries
}

fn run(reuse: bool) -> Result<(), Box<dyn std::error::Error>> {
    let path = tempfile::tempdir()?;
    let control = ExecutionControl::new(CancellationToken::default(), Duration::from_secs(120))?;
    let store = ProjectionStore::open(path.path(), reuse)?;
    let started = Instant::now();
    for pair in 0..32 {
        for view in [View::First, View::Second] {
            let row = RowChange::Set {
                id: 1,
                entries: entries(pair, view, 0),
            };
            store.publish(pair, view, 0, &[row], &control)?;
        }
    }
    let seed = started.elapsed();
    let mut latency = Vec::new();
    let mut writes = Vec::new();
    let mut versions = [1u64; 32];
    for turn in 0..4096 {
        let pair = turn % 32;
        if turn % 32 == 0 {
            let writer = (turn / 32) % 32;
            let version = versions[writer];
            let row = RowChange::Set {
                id: 1,
                entries: entries(writer as u64, View::Second, version),
            };
            let start = Instant::now();
            store.publish(writer as u64, View::Second, version, &[row], &control)?;
            writes.push(start.elapsed().as_nanos());
            versions[writer] += 1;
        }
        let view = if (turn / 32) % 2 == 0 {
            View::First
        } else {
            View::Second
        };
        let start = Instant::now();
        let point = store.point(pair as u64, view, None, 0, 1, &control)?;
        latency.push(start.elapsed().as_nanos());
        let expected = match view {
            View::First => 1,
            View::Second => versions[pair],
        };
        assert_eq!(point.version, expected);
        assert_eq!(
            point.ids.unwrap(),
            entries(pair as u64, view, expected - 1)
                .iter()
                .map(|e| e.id)
                .collect::<Vec<_>>()
        );
    }
    drop(store);
    // Measure identical close conditions without an explicit compaction.
    let mut bytes = 0;
    for entry in std::fs::read_dir(path.path())? {
        let path = entry?.path();
        let numeric = path
            .file_stem()
            .and_then(|s| s.to_str())
            .is_some_and(|s| s.bytes().all(|b| b.is_ascii_digit()));
        if numeric
            && matches!(
                path.extension().and_then(|s| s.to_str()),
                Some("sst" | "log")
            )
        {
            bytes += path.metadata()?.len();
        }
    }
    latency.sort_unstable();
    writes.sort_unstable();
    println!("reuse_peer={reuse} seed_ms={} point_p50_ns={} point_p99_ns={} publish_p50_ns={} wal_sst_bytes={bytes}",
        seed.as_millis(),latency[2047],latency[(latency.len()*99).div_ceil(100)-1],writes[63]);
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    for reuse in [false, true, true, false] {
        run(reuse)?;
    }
    Ok(())
}
