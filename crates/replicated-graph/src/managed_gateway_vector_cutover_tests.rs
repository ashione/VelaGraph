//! Caller-managed route for a fixed two-partition source roster, exercised over real gRPC.
use super::*;
use serde::{Deserialize, Serialize};
use velagraph::ordered_projection::{
    replay::{
        Partition, ProjectionLineage, QueryableBatch, ReplayBuilder, ReplayReplica, ReplaySource,
        ServingProjection,
    },
    View,
};

type Frontier = [Position; 2];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Route {
    generation: i64,
    mapping: i64,
    graph_version: u64,
    frontier: Frontier,
}

impl Route {
    fn new(image: Publication, frontier: Frontier) -> Self {
        Self {
            generation: image.generation,
            mapping: image.mapping,
            graph_version: image.graph_version,
            frontier,
        }
    }

    // The fixed roster is always encoded in mapping order, including incarnation, pair and view.
    fn property(self) -> Value {
        Value::Text(serde_json::to_string(&self).unwrap())
    }

    fn replace(self, next: Self) -> Mutation {
        Mutation::PatchVertexIf {
            vertex: entity(7, ROUTE),
            conditions: BTreeMap::from([(
                "release".into(),
                PropertyCondition::Value(self.property()),
            )]),
            patch: Patch {
                set: BTreeMap::from([("release".into(), next.property())]),
                remove: Default::default(),
            },
        }
    }
}

async fn selected(client: &Reader) -> Route {
    let session = client.open(None).await;
    let rows = client
        .rows(&session, 7, &format!("g.V({ROUTE}).values('release')"))
        .await;
    client.close(session).await;
    let [QueryRow::Value {
        source:
            Some(QualifiedElement::Vertex {
                partition: 7,
                id: ROUTE,
            }),
        value: Value::Text(encoded),
    }] = rows.as_slice()
    else {
        panic!("invalid managed release: {rows:?}");
    };
    serde_json::from_str(encoded).unwrap()
}

// Like an application reader, resolve the pointer then open the exact data V.
async fn read_route(
    client: &Reader,
    want: Route,
    image: Publication,
    amounts: [i64; 2],
) -> Session {
    let observed = selected(client).await;
    assert_eq!(observed, want);
    let s = client.open(Some(observed.graph_version)).await;
    client.check_view(image, &s, amounts).await;
    s
}

async fn check_route(client: &Reader, want: Route, image: Publication, amounts: [i64; 2]) {
    let s = read_route(client, want, image, amounts).await;
    client.close(s).await;
}

// Separate retained histories and independently advancing heads. Neither is
// derived from the consumer's applied cursor.
struct Histories {
    baseline: Frontier,
    events: [Vec<Event>; 2],
}
impl Histories {
    fn head(&self, stream: usize) -> Position {
        self.events[stream]
            .last()
            .map_or(self.baseline[stream], |e| e.position)
    }
    fn append(&mut self, stream: usize, next: u64, amount: u64) {
        let previous = self.head(stream);
        self.events[stream].push(event(
            previous.offset,
            Position {
                offset: next,
                ..previous
            },
            amount,
        ));
    }
}
impl ReplaySource for Histories {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        Ok(vec![self.head(0), self.head(1)])
    }
    fn next_after(&mut self, after: Position) -> velagraph::Result<Option<Event>> {
        let i = self
            .baseline
            .iter()
            .position(|b| b.partition == after.partition)
            .ok_or_else(|| velagraph::Error::InvalidTraversal("unknown fixture stream".into()))?;
        if self.head(i) == after {
            return Ok(None);
        }
        self.events[i]
            .iter()
            .find(|e| e.previous == after.offset)
            .cloned()
            .map(Some)
            .ok_or_else(|| velagraph::Error::InvalidTraversal("fixture gap".into()))
    }
}

fn event(previous: u64, position: Position, amount: u64) -> Event {
    Event {
        previous,
        position,
        changes: vec![RowChange::Set {
            id: 0,
            entries: vec![Entry {
                id: amount,
                from: 0,
                to: 10,
            }],
        }],
    }
}

// Prepare in two phases so a source commit can legally intervene after vector sampling.
// Neither an advanced component nor a point from another snapshot version certifies this image.
async fn verified(
    client: &Reader,
    serving: &ServingProjection<'_>,
    sample: &QueryableBatch,
    lineage: &ProjectionLineage,
    route: Route,
    image: Publication,
    control: &ExecutionControl,
) -> anyhow::Result<bool> {
    if &sample.lineage != lineage
        || sample.positions.len() != route.frontier.len()
        || route != Route::new(image, route.frontier)
    {
        return Ok(false);
    }
    let mut amounts = [0; 2];
    for (i, (observed, expected)) in sample.positions.iter().zip(route.frontier).enumerate() {
        if observed.applied != expected {
            return Ok(false);
        }
        let point = serving.observe_point_at_least_in_lineage(lineage, expected, 0, 0, control)?;
        if point.position != *observed {
            return Ok(false);
        }
        let Some(ids) = point.row.and_then(|row| row.ids) else {
            return Ok(false);
        };
        let [amount] = ids.as_slice() else {
            return Ok(false);
        };
        amounts[i] = i64::try_from(*amount)?
            + match route.mapping {
                3 => 1000,
                4 => 0,
                _ => anyhow::bail!("unknown fixture mapping"),
            };
    }
    let s = client.open(Some(route.graph_version)).await;
    let matches = client.matches_view(image, &s, amounts).await;
    client.close(s).await;
    Ok(matches)
}

async fn prepare(
    client: &Reader,
    serving: &ServingProjection<'_>,
    lineage: &ProjectionLineage,
    active: Route,
    candidate: Route,
    image: Publication,
    control: &ExecutionControl,
) -> anyhow::Result<Option<Mutation>> {
    if active.frontier != candidate.frontier {
        return Ok(None);
    }
    let Some(batch) = serving.queryable_batch_at_least(lineage, &candidate.frontier, control)?
    else {
        return Ok(None);
    };
    Ok(
        verified(client, serving, &batch, lineage, candidate, image, control)
            .await?
            .then(|| active.replace(candidate)),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joint_frontier_requires_both_source_partitions() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let temp = tempfile::tempdir()?;
    let control = ExecutionControl::new(Default::default(), Duration::from_secs(60))?;
    let baseline = [
        Position {
            partition: Partition {
                source: [0xa1; 16],
                pair: 20,
                view: View::First,
            },
            offset: 100,
        },
        Position {
            partition: Partition {
                source: [0xb2; 16],
                pair: 30,
                view: View::First,
            },
            offset: 8,
        },
    ];
    let frontier = [
        Position {
            offset: 101,
            ..baseline[0]
        },
        Position {
            offset: 9,
            ..baseline[1]
        },
    ];
    let mut builder = ReplayBuilder::create(&temp.path().join("source"), &baseline, false)?;
    for pos in baseline {
        builder.finish_partition(pos.partition)?;
    }
    let lineage = builder.lineage()?;
    let db = temp.path().join("checkpoint");
    builder.checkpoint(&db)?;
    drop(builder);
    let replica = ReplayReplica::open(&db, false)?;
    let mut logs = Histories {
        baseline,
        events: Default::default(),
    };
    logs.append(0, 101, 85);
    assert!(replica.poll(frontier[0].partition, &mut logs, &control)?);
    drop(replica);
    let replica = ReplayReplica::open(&db, false)?;
    let actual = [
        replica.position(baseline[0].partition)?,
        replica.position(baseline[1].partition)?,
    ];
    assert_eq!(actual, [frontier[0], baseline[1]]);
    let serving = replica.admit(&mut logs, &control)?.unwrap();
    let f = Fixture::new().await;
    let g = f.gateway().await;
    let listener = g.bind_grpc("127.0.0.1:0".parse()?, TIMEOUT).await?;
    let client = Reader(GatewayClient::new(listener.local_addr(), bound()));
    let old_image = client.build(1, 3, [1085, 1015]).await;
    let active = Route::new(old_image, frontier);
    client
        .write(
            4,
            create_record(
                ROUTE,
                BTreeMap::from([("release".into(), active.property())]),
            ),
        )
        .await;
    let image = client.build(5, 4, [85, 15]).await;
    let candidate = Route::new(image, frontier);
    logs.append(1, 9, 15);
    assert_eq!(logs.watermarks()?, frontier);
    let old_session = read_route(&client, active, old_image, [1085, 1015]).await;
    assert!(
        prepare(&client, &serving, &lineage, active, candidate, image, &control)
            .await?
            .is_none()
    );
    assert!(serving
        .queryable_batch_at_least(&lineage, &frontier, &control)?
        .is_none());
    check_route(&client, active, old_image, [1085, 1015]).await;
    eprintln!("after reopen durable vector [101,8], required [101,9], reader served G3");
    let mut foreign = frontier[1];
    foreign.partition.source = [0xff; 16];
    assert!(
        matches!(replica.apply(&event(8,foreign,15),&control),Err(velagraph::Error::InvalidTraversal(msg)) if msg.contains("unknown replay partition or source incarnation"))
    );
    assert_eq!(replica.position(frontier[1].partition)?, baseline[1]);
    check_route(&client, active, old_image, [1085, 1015]).await;
    assert!(replica.poll(frontier[1].partition, &mut logs, &control)?);
    let leaf = image.rows()[1];
    let mutate_leaf = |n| Mutation::PatchVertex {
        vertex: entity(8, leaf),
        patch: Patch {
            set: BTreeMap::from([("amount".into(), Value::Integer(n))]),
            remove: Default::default(),
        },
    };
    let wrong_image = Publication {
        graph_version: client.write(8, mutate_leaf(14)).await,
        ..image
    };
    assert!(prepare(
        &client,
        &serving,
        &lineage,
        active,
        Route::new(wrong_image, frontier),
        wrong_image,
        &control
    )
    .await?
    .is_none());
    check_route(&client, active, old_image, [1085, 1015]).await;
    let stale = prepare(
        &client, &serving, &lineage, active, candidate, image, &control,
    )
    .await?
    .unwrap();
    let sampled = serving
        .queryable_batch_at_least(&lineage, &frontier, &control)?
        .unwrap();
    let advanced = [
        frontier[0],
        Position {
            offset: 10,
            ..frontier[1]
        },
    ];
    // Only B advances. Its immutable event has the same projected amount.
    logs.append(1, 10, 15);
    assert!(replica.poll(frontier[1].partition, &mut logs, &control)?);
    assert!(!verified(&client, &serving, &sampled, &lineage, candidate, image, &control).await?);
    let batch = serving
        .queryable_batch_at_least(&lineage, &advanced, &control)?
        .unwrap();
    assert_eq!(batch.positions[0], sampled.positions[0]);
    assert_eq!(batch.positions[1].applied, advanced[1]);
    let current = Route::new(old_image, advanced);
    assert!(verified(&client, &serving, &batch, &lineage, current, old_image, &control).await?);
    client.write(9, active.replace(current)).await;
    assert_eq!(
        client
            .0
            .request(
                Operation::Submit(Write {
                    external_id: [10; 16],
                    mutation: stale
                }),
                TIMEOUT
            )
            .await,
        Err(Error::PreconditionFailed)
    );
    check_route(&client, current, old_image, [1085, 1015]).await;
    eprintln!("B advanced 9 -> 10 with unchanged graph rows; stale sampled proof and old full-vector CAS refused");
    let next = Route::new(image, advanced);
    let switch = prepare(&client, &serving, &lineage, current, next, image, &control)
        .await?
        .unwrap();
    let latest = changed_latest(&client, old_image, image, 11).await;
    client.close(latest).await;
    client.write(15, switch).await;
    check_route(&client, next, image, [85, 15]).await;
    client
        .check_view(old_image, &old_session, [1085, 1015])
        .await;
    eprintln!("published G{} at graph V{} with [101,10]; old G{} V{} [1085,1015], new [85,15], raw latest paths empty, leaves 998/999",next.generation,next.graph_version,active.generation,active.graph_version);
    client.close(old_session).await;
    client.0.close();
    listener.shutdown().await;
    g.shutdown().await;
    f.stop().await;
    Ok(())
}

#[cfg(unix)]
#[path = "managed_gateway_publisher_cutover_tests.rs"]
mod recovery;

#[path = "managed_gateway_rollback_cutover_tests.rs"]
mod rollback;

#[path = "managed_gateway_checkpoint_set_cutover_tests.rs"]
mod checkpoint_set;
