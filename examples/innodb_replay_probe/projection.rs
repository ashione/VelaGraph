//! Single-partition adapter for the disposable InnoDB fixture.
use std::{collections::VecDeque, io, path::Path, time::Duration};

use serde::Deserialize;
use serde_json::json;
use velagraph::ordered_projection::{
    replay::{
        checkpoint_partition_snapshot, verify_baseline, Event, FrozenPartitionSnapshot, Partition,
        Position, ProjectionLineage, ReplayReplica, ReplaySource, SnapshotSeal,
    },
    Entry, RowChange, View,
};
use velagraph::{Error, ExecutionControl};

use super::Result;

#[derive(Deserialize)]
struct Request {
    // Allocated once for this disposable source and mapping.
    source: [u8; 16],
    #[serde(flatten)]
    operation: Operation,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Operation {
    Build {
        opening: u64,
        closing: u64,
        count: u64,
        rows: VecDeque<(u64, u64)>,
    },
    Apply {
        lineage: ProjectionLineage,
        previous: u64,
        end: u64,
        rows: [(u64, u64, u64); 2],
    },
    Read {
        target: u64,
        lineage: Option<ProjectionLineage>,
    },
}

fn row(id: u64, value: u64) -> RowChange {
    RowChange::Set {
        id,
        entries: vec![Entry {
            id: value,
            from: 0,
            to: 2,
        }],
    }
}

struct Frozen {
    opening: Position,
    seal: SnapshotSeal,
    rows: VecDeque<(u64, u64)>,
}

impl FrozenPartitionSnapshot for Frozen {
    fn cut(&self) -> Position {
        self.opening
    }

    fn next_batch(&mut self, _: &ExecutionControl) -> velagraph::Result<Option<Vec<RowChange>>> {
        Ok(self
            .rows
            .pop_front()
            .map(|(id, amount)| vec![row(id, amount)]))
    }

    fn finish(self, _: &ExecutionControl) -> velagraph::Result<SnapshotSeal> {
        Ok(self.seal)
    }
}

// Read admission samples the source target supplied by the caller.
struct Watermark(Position);

impl ReplaySource for Watermark {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        Ok(vec![self.0])
    }

    fn next_after(&mut self, _: Position) -> velagraph::Result<Option<Event>> {
        Err(Error::InvalidTraversal(
            "read admission cannot fetch events".into(),
        ))
    }
}

pub(super) fn run(root: &Path) -> Result<()> {
    let req: Request = serde_json::from_reader(io::stdin().lock())?;
    let partition = Partition {
        source: req.source,
        pair: 1,
        view: View::First,
    };
    let at = |offset| Position { partition, offset };
    let ctl = ExecutionControl::new(Default::default(), Duration::from_secs(30))?;
    let replica_path = root.join("projection-replica");
    match req.operation {
        Operation::Build {
            opening,
            closing,
            count,
            rows,
        } => {
            let frozen = Frozen {
                opening: at(opening),
                seal: SnapshotSeal {
                    cut: at(closing),
                    rows: count,
                },
                rows,
            };
            let checkpoint = root.join("projection-checkpoint");
            let cut = checkpoint_partition_snapshot(
                &root.join("projection-build"),
                &checkpoint,
                partition,
                frozen,
                false,
                &ctl,
            )?;
            verify_baseline(&checkpoint, &[cut])?;
        }
        Operation::Apply {
            lineage,
            previous,
            end,
            rows,
        } => {
            let replica = ReplayReplica::open(&replica_path, false)?;
            replica.require_lineage(&lineage)?;
            if rows[0].0 != 1 || rows[1].0 != 2 {
                return Err("unexpected projection transaction keys".into());
            }
            replica.apply(
                &Event {
                    previous,
                    position: at(end),
                    changes: rows
                        .into_iter()
                        .map(|(id, _, after)| row(id, after))
                        .collect(),
                },
                &ctl,
            )?;
        }
        Operation::Read { target, lineage } => {
            let replica = ReplayReplica::open(&replica_path, false)?;
            if let Some(expected) = &lineage {
                replica.require_lineage(expected)?;
            }
            let target = at(target);
            let Some(view) = replica.admit(&mut Watermark(target), &ctl)? else {
                println!(
                    "{}",
                    json!({"applied": replica.position(partition)?.offset, "ready": false})
                );
                return Ok(());
            };
            let mut rows = Vec::new();
            let expected = lineage.as_ref().unwrap_or(view.lineage());
            let status = view.queryable_position(partition, &ctl)?;
            for id in [1, 2] {
                let observed =
                    view.observe_point_at_least_in_lineage(expected, target, 1, id, &ctl)?;
                let point = observed.row.ok_or("admitted row is pending")?;
                if observed.position != status || point.version != status.version {
                    return Err("inconsistent published version during exclusive read".into());
                }
                let amounts = point.ids.ok_or("missing projected account")?;
                let [amount] = amounts.as_slice() else {
                    return Err("expected one amount".into());
                };
                rows.push((id, *amount));
            }
            println!(
                "{}",
                json!({"applied": status.applied.offset, "ready": true,
                "version": status.version, "lineage": view.lineage(), "rows": rows})
            );
        }
    }
    Ok(())
}
