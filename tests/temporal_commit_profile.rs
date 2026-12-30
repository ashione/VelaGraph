//! Reproducible diagnostic control. Never count these writes as mixed workload.
use std::time::{Duration, Instant};
use velagraph::{
    temporal_reference::Interval,
    temporal_store::{thread_cpu_ns, TemporalMutation, TemporalStore},
    Edge, ExecutionControl, Value, Vertex,
};

#[derive(Default)]
struct Samples {
    wall: Vec<u64>,
    cpu: Vec<u64>,
}

fn distribution(values: &mut [u64]) -> serde_json::Value {
    if values.is_empty() {
        return serde_json::Value::Null;
    }
    values.sort_unstable();
    let rank = |q: usize| values[(values.len() * q).div_ceil(100) - 1];
    serde_json::json!({"count": values.len(), "p50_ns": rank(50usize), "p99_ns": rank(99usize),
        "sum_ns":values.iter().sum::<u64>(), "max_ns":values[values.len()-1]})
}

#[test]
#[ignore = "explicit serial, synchronous storage timing control"]
fn temporal_commit_profile_cost() {
    // Mirror database order and alternate timings in ABBA blocks in each database.
    const WARMUP: u64 = 256;
    const COUNT: u64 = 4096;
    let mut samples: [Samples; 4] = Default::default();
    for (round, stats) in [false, true, true, false].into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let store = if stats {
            TemporalStore::open_profiled_with_interval_index(dir.path()).unwrap()
        } else {
            TemporalStore::open_with_interval_index(dir.path()).unwrap()
        };
        let valid = Interval { from: 1, to: None };
        let mut last = Vertex::new(0);
        let init: Vec<_> = (1..=96)
            .map(|id| TemporalMutation::Vertex {
                valid,
                vertex: Vertex::new(id),
            })
            .collect();
        assert_eq!(store.commit(&init).unwrap(), 1);
        for i in 0..WARMUP + COUNT {
            let source = 1 + i % 32;
            let target = source + 32 + 32 * ((i / 32) % 2);
            last = Vertex::new(target);
            last.properties
                .insert("epoch".into(), Value::Integer(i as i64));
            let batch = [
                TemporalMutation::Vertex {
                    valid,
                    vertex: last.clone(),
                },
                TemporalMutation::Edge {
                    valid,
                    edge: Edge::new(source, source, target, "link"),
                },
            ];
            let profiled = matches!(i % 4, 1 | 2) ^ (round >= 2);
            let control =
                ExecutionControl::new(Default::default(), Duration::from_secs(2)).unwrap();
            let cpu = thread_cpu_ns();
            let start = Instant::now();
            let (version, timing) = if profiled {
                let (v, t) = store
                    .commit_profiled_with_control(i + 1, &batch, &control)
                    .unwrap();
                (v, Some(t))
            } else {
                (
                    store.commit_with_control(i + 1, &batch, &control).unwrap(),
                    None,
                )
            };
            let wall = start.elapsed().as_nanos() as u64;
            let used = cpu.and_then(|v| thread_cpu_ns()?.checked_sub(v));
            assert_eq!(version, i + 2);
            if let Some(profile) = timing {
                assert_eq!(profile.wal_sync_ns.is_some(), stats);
                assert!(profile.wall_ns.iter().sum::<u64>() <= wall);
            }
            if i >= WARMUP {
                let group = &mut samples[2 * usize::from(stats) + usize::from(profiled)];
                group.wall.push(wall);
                if let Some(ns) = used {
                    group.cpu.push(ns);
                }
            }
        }
        drop(store);
        let reopened = TemporalStore::open(dir.path()).unwrap();
        let view = reopened.view(None, 1).unwrap();
        assert_eq!(view.version(), WARMUP + COUNT + 1);
        assert_eq!(view.get_vertex(last.id).unwrap(), Some(last));
    }
    for (i, g) in samples.iter_mut().enumerate() {
        assert_eq!(g.wall.len(), COUNT as usize);
        let result = serde_json::json!({"stats":i>=2,"profiled":i%2==1,
            "wall":distribution(&mut g.wall),"cpu":distribution(&mut g.cpu)});
        println!("{result}");
    }
}
