//! Real three-voter metadata and data groups. Numeric replica and graph IDs
//! deliberately overlap: placement must select both the group and partition.
use std::{collections::BTreeMap, time::Duration};

use d2_raft::{Cluster, D1Command, D1Result, LogCommand, NodeHandle};
use openraft::{storage::RaftStateMachine, BasicNode};
use replicated_graph::{
    catalog::{Catalog, Placement},
    routing::{RouteError, RouteResolver, RoutedPreparedMutation, RoutedReadView},
    run_blocking,
};
use tokio::time::{sleep, timeout};
use velagraph::{GremlinRow, KeyRange, ScanLimit, StorageNodeError, Value, Vertex};

const BUDGET: Duration = Duration::from_secs(20);
fn placement(group: u64) -> Placement {
    Placement {
        shard: group + 100,
        group,
        epoch: 1,
        replicas: vec![1, 2, 3],
    }
}
async fn leader(nodes: &[NodeHandle], excluded: Option<u64>) -> anyhow::Result<usize> {
    Ok(timeout(Duration::from_secs(10), async {
        loop {
            for (i, node) in nodes.iter().enumerate() {
                if Some(node.id) != excluded
                    && node.raft.metrics().borrow().current_leader == Some(node.id)
                    && matches!(
                        timeout(Duration::from_millis(150), node.raft.ensure_linearizable()).await,
                        Ok(Ok(_))
                    )
                {
                    return i;
                }
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?)
}
struct Group {
    cluster: Cluster,
    nodes: Vec<NodeHandle>,
    placement: Placement,
}
impl Group {
    async fn start(root: &Cluster, group: u64) -> anyhow::Result<Self> {
        let cluster = root.in_group(group);
        let mut nodes = Vec::new();
        for id in 1..=3 {
            nodes.push(cluster.start(id).await?);
        }
        nodes[0]
            .raft
            .initialize(
                (1..=3)
                    .map(|id| (id, BasicNode::default()))
                    .collect::<BTreeMap<_, _>>(),
            )
            .await?;
        let current = leader(&nodes, None).await?;
        let placement = placement(group);
        let result = nodes[current]
            .raft
            .client_write(LogCommand::D1V1(D1Command::Activate {
                shard: placement.shard,
                epoch: 1,
            }))
            .await?;
        assert_eq!(
            result.data.d1.unwrap(),
            Ok(D1Result::Activated {
                shard: placement.shard,
                epoch: 1
            })
        );
        Ok(Self {
            cluster,
            nodes,
            placement,
        })
    }
    async fn converge(&self) -> anyhow::Result<()> {
        let current = leader(&self.nodes, None).await?;
        let index = self.nodes[current]
            .state_machine
            .clone()
            .applied_state()
            .await?
            .0
            .unwrap()
            .index;
        for n in &self.nodes {
            self.cluster.wait_for_applied(n, index, 10_000).await?;
        }
        Ok(())
    }
    async fn isolate(&self, id: u64) {
        for n in &self.nodes {
            if n.id != id {
                self.cluster.policy.deny(id, n.id).await;
                self.cluster.policy.deny(n.id, id).await;
            }
        }
    }
    async fn stop(&self) {
        for n in &self.nodes {
            self.cluster.shutdown(n).await;
        }
    }
}
struct Fixture {
    metadata: Group,
    a: Group,
    b: Group,
    resolver: RouteResolver,
}
impl Fixture {
    async fn new() -> anyhow::Result<Self> {
        let root = Cluster::new();
        let metadata = Group::start(&root, 10).await?;
        let mut a = Group::start(&root, 20).await?;
        let mut b = Group::start(&root, 30).await?;
        let i = leader(&metadata.nodes, None).await?;
        let catalog = Catalog::new(&metadata.nodes[i], metadata.placement.clone(), BUDGET)?;
        for (partition, p) in [(1, a.placement.clone()), (2, b.placement.clone())] {
            let c = catalog.clone();
            run_blocking(move || {
                let prepared = c.prepare_registration([partition as u8; 16], partition, p)?;
                c.commit_registration(&prepared)
            })
            .await??;
        }
        let mut data = std::mem::take(&mut a.nodes);
        data.append(&mut b.nodes);
        let resolver = RouteResolver::new(metadata.placement.clone(), &metadata.nodes, &data)?;
        b.nodes = data.split_off(3);
        a.nodes = data;
        Ok(Self {
            metadata,
            a,
            b,
            resolver,
        })
    }
    async fn stop(&self) {
        self.metadata.stop().await;
        self.a.stop().await;
        self.b.stop().await;
    }
}
async fn read(r: &RouteResolver, partition: u32) -> Result<RoutedReadView, RouteError> {
    let r = r.clone();
    run_blocking(move || r.read_view(partition, BUDGET)).await?
}
async fn commit(
    r: &RouteResolver,
    p: &RoutedPreparedMutation,
    budget: Duration,
) -> Result<(), RouteError> {
    let (r, p) = (r.clone(), p.clone());
    run_blocking(move || r.commit_prepared(&p, budget)).await?
}
async fn prepare(
    r: &RouteResolver,
    partition: u32,
    id: u64,
    label: &'static str,
) -> anyhow::Result<RoutedPreparedMutation> {
    let view = read(r, partition).await?;
    Ok(run_blocking(move || {
        let mut v = Vertex::new(id);
        v.labels.push(label.into());
        view.prepare_create_vertex(&v)
    })
    .await??)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overlapping_ids_unknown_partition_and_metadata_quorum_fail_closed() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), async {
        let f = Fixture::new().await?;
        for (partition, label) in [(1, "alpha"), (2, "beta")] {
            let p = prepare(&f.resolver, partition, 1, label).await?;
            commit(&f.resolver, &p, BUDGET).await?;
        }
        for (partition, label, group) in [(1, "alpha", 20), (2, "beta", 30)] {
            let view = read(&f.resolver, partition).await?;
            run_blocking(move || {
                assert_eq!(view.placement().group, group);
                assert_eq!(view.sequence(), 1);
                assert_eq!(view.get_vertex(1)?.unwrap().labels, vec![label]);
                assert_eq!(
                    view.execute_gremlin("g.V().label()")?.rows,
                    vec![GremlinRow::Value(Value::Text(label.into()))]
                );
                Ok::<_, RouteError>(())
            })
            .await??;
        }
        assert!(matches!(
            read(&f.resolver, 999).await,
            Err(RouteError::MissingPartition(999))
        ));
        let pending = prepare(&f.resolver, 1, 2, "pending").await?;
        // Remove every metadata quorum, leaving both data groups healthy.
        for n in &f.metadata.nodes {
            f.metadata.isolate(n.id).await;
        }
        for partition in [1, 999] {
            let r = f.resolver.clone();
            let result =
                run_blocking(move || r.read_view(partition, Duration::from_millis(300))).await?;
            assert!(matches!(
                result,
                Err(RouteError::Storage(
                    StorageNodeError::Timeout { .. }
                        | StorageNodeError::Unavailable(_)
                        | StorageNodeError::NotLeader { .. }
                ))
            ));
        }
        assert!(matches!(
            commit(&f.resolver, &pending, Duration::from_millis(300)).await,
            Err(RouteError::Storage(
                StorageNodeError::Timeout { .. }
                    | StorageNodeError::Unavailable(_)
                    | StorageNodeError::NotLeader { .. }
            ))
        ));
        for group in [&f.a, &f.b] {
            group.converge().await?;
            for n in &group.nodes {
                assert_eq!(
                    n.state_machine.d1_metadata().await,
                    Some((group.placement.shard, 1, 1))
                );
            }
        }
        f.metadata.cluster.policy.clear().await;
        f.stop().await;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failover_keeps_retained_pages_and_queries_historical_then_fences_epoch(
) -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), async {
        let f = Fixture::new().await?;
        for id in [1, 2] {
            let p = prepare(&f.resolver, 1, id, "original").await?;
            commit(&f.resolver, &p, BUDGET).await?;
        }
        let retained = read(&f.resolver, 1).await?;
        let v = retained.clone();
        let first = run_blocking(move || {
            v.scan_page(KeyRange::all(), ScanLimit::new(1, 4096).unwrap(), None)
        })
        .await??;
        assert_eq!(first.rows.len(), 1);
        let cursor = first.next_cursor.expect("two vertices need a second page");
        f.a.converge().await?;
        let old = leader(&f.a.nodes, None).await?;
        let old_id = f.a.nodes[old].id;
        // The routed transaction must keep the replica selected at begin, even
        // after that replica learns the new leader's identity.
        let resolver = f.resolver.clone();
        let (ready, staged) = tokio::sync::oneshot::channel();
        let (resume, changed) = std::sync::mpsc::channel();
        let pinned = tokio::spawn(run_blocking(move || -> anyhow::Result<()> {
            let mut tx = resolver.begin_v1(1, [91; 16], BUDGET, Default::default())?;
            tx.stage(&velagraph::WriteOp::put(b"pinned", [1]))?;
            ready.send(()).unwrap();
            changed.recv_timeout(BUDGET)?;
            assert!(matches!(
                tx.commit(),
                Err(velagraph::TransactionError::Node(
                    StorageNodeError::NotLeader { .. }
                ))
            ));
            Ok(())
        }));
        staged.await?;
        f.a.isolate(old_id).await;
        let new = leader(&f.a.nodes, Some(old_id)).await?;
        assert_ne!(new, old);
        f.a.cluster.policy.clear().await;
        timeout(Duration::from_secs(10), async {
            while f.a.nodes[old].raft.metrics().borrow().current_leader != Some(f.a.nodes[new].id) {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        resume.send(())?;
        pinned.await???;
        let after = read(&f.resolver, 1).await?;
        assert_eq!(after.sequence(), 2);
        assert_eq!(run_blocking(move || after.get(b"pinned")).await??, None);
        // The same resolver must discover the new leader, without replacing handles.
        let p = prepare(&f.resolver, 1, 3, "later").await?;
        commit(&f.resolver, &p, BUDGET).await?;
        let fresh = read(&f.resolver, 1).await?;
        assert_eq!(fresh.sequence(), 3);
        run_blocking(move || {
            assert_eq!(
                fresh.execute_gremlin("g.V().count()")?.rows,
                vec![GremlinRow::Count(3)]
            );
            assert!(fresh.execute_gremlin("g.addV('forbidden')").is_err());
            Ok::<_, RouteError>(())
        })
        .await??;
        let v = retained.clone();
        run_blocking(move || {
            assert_eq!(v.sequence(), 2);
            assert!(v.get_vertex(3)?.is_none());
            assert_eq!(
                v.execute_gremlin("g.V().count()")?.rows,
                vec![GremlinRow::Count(2)]
            );
            let page = v.scan_page(
                KeyRange::all(),
                ScanLimit::new(1, 4096).unwrap(),
                Some(&cursor),
            )?;
            assert_eq!(page.rows.len(), 1);
            assert!(
                page.next_cursor.is_none(),
                "must not reroute into sequence 3"
            );
            Ok::<_, RouteError>(())
        })
        .await??;
        let result = f.a.nodes[new]
            .raft
            .client_write(LogCommand::D1V1(D1Command::SetEpoch {
                shard: f.a.placement.shard,
                expected_epoch: 1,
                new_epoch: 2,
            }))
            .await?;
        assert_eq!(result.data.d1.unwrap(), Ok(D1Result::Epoch { epoch: 2 }));
        f.a.converge().await?;
        run_blocking(move || {
            for id in [1, 99] {
                assert!(matches!(
                    retained.get_vertex(id),
                    Err(RouteError::Storage(StorageNodeError::Fenced {
                        current: 2,
                        ..
                    }))
                ));
            }
        })
        .await?;
        assert!(matches!(
            read(&f.resolver, 1).await,
            Err(RouteError::Storage(StorageNodeError::Fenced {
                current: 2,
                ..
            }))
        ));
        let resolver = f.resolver.clone();
        run_blocking(move || {
            assert!(matches!(
                resolver.begin_v1(1, [92; 16], BUDGET, Default::default()),
                Err(RouteError::Storage(StorageNodeError::Fenced {
                    current: 2,
                    ..
                }))
            ));
        })
        .await?;
        assert!(matches!(
            commit(&f.resolver, &p, BUDGET).await,
            Err(RouteError::Storage(StorageNodeError::Fenced {
                current: 2,
                ..
            }))
        ));
        assert_eq!(read(&f.resolver, 2).await?.sequence(), 0);
        f.stop().await;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn apply_locked_timeout_exact_retry_and_conflict_do_not_add_sequences() -> anyhow::Result<()>
{
    timeout(Duration::from_secs(60), async {
        let f = Fixture::new().await?;
        let p = prepare(&f.resolver, 1, 1, "committed").await?;
        let loser = prepare(&f.resolver, 1, 2, "conflicting").await?;
        assert_eq!(p.expected_sequence(), loser.expected_sequence());
        let i = leader(&f.a.nodes, None).await?;
        let guard = f.a.nodes[i].state_machine.pause_state().await;
        let result = commit(&f.resolver, &p, Duration::from_millis(500)).await;
        assert!(matches!(result, Err(RouteError::Storage(StorageNodeError::Timeout { request_id: Some(id) })) if id == p.request_id()));
        drop(guard);
        timeout(Duration::from_secs(5), async {
            while f.a.nodes[i].state_machine.d1_metadata().await != Some((f.a.placement.shard, 1, 1)) { sleep(Duration::from_millis(10)).await; }
        }).await?;
        // No re-preparation: preserve bytes, request identity and original CAS.
        commit(&f.resolver, &p, BUDGET).await?;
        commit(&f.resolver, &p, BUDGET).await?;
        for _ in 0..2 {
            assert!(matches!(commit(&f.resolver, &loser, BUDGET).await, Err(RouteError::Storage(StorageNodeError::Conflict { expected: 0, current: 1 }))));
        }
        f.a.converge().await?;
        for n in &f.a.nodes { assert_eq!(n.state_machine.d1_metadata().await, Some((f.a.placement.shard, 1, 1))); }
        let view = read(&f.resolver, 1).await?;
        run_blocking(move || { assert!(view.get_vertex(1)?.is_some()); assert!(view.get_vertex(2)?.is_none()); Ok::<_, RouteError>(()) }).await??;
        f.stop().await;
        Ok::<_, anyhow::Error>(())
    }).await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopped_first_candidates_do_not_hide_healthy_metadata_and_data_quorums(
) -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), async {
        let f = Fixture::new().await?;
        let p = prepare(&f.resolver, 1, 1, "before").await?;
        commit(&f.resolver, &p, BUDGET).await?;
        f.metadata.converge().await?;
        f.a.converge().await?;
        // The registered NodeHandle remains, but candidate 1 cannot answer.
        // Both groups still have the two voters needed for a fresh quorum.
        f.metadata.cluster.shutdown(&f.metadata.nodes[0]).await;
        f.a.cluster.shutdown(&f.a.nodes[0]).await;
        leader(&f.metadata.nodes, Some(1)).await?;
        leader(&f.a.nodes, Some(1)).await?;
        let view = read(&f.resolver, 1).await?;
        assert_eq!(view.sequence(), 1);
        let next = run_blocking(move || {
            assert!(view.get_vertex(1)?.is_some());
            view.prepare_create_vertex(&Vertex::new(2))
        })
        .await??;
        commit(&f.resolver, &next, BUDGET).await?;
        commit(&f.resolver, &p, BUDGET).await?;
        assert_eq!(read(&f.resolver, 1).await?.sequence(), 2);
        f.stop().await;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routed_crud_and_retained_session_absolute_deadline() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), async {
        let f = Fixture::new().await?;
        for id in [1, 2] {
            let p = prepare(&f.resolver, 1, id, "original").await?;
            commit(&f.resolver, &p, BUDGET).await?;
        }
        let v = read(&f.resolver, 1).await?;
        let edge =
            run_blocking(move || v.prepare_create_edge(&velagraph::Edge::new(10, 1, 2, "knows")))
                .await??;
        commit(&f.resolver, &edge, BUDGET).await?;
        let v = read(&f.resolver, 1).await?;
        let update = run_blocking(move || {
            let mut edge = v.get_edge(10)?.unwrap();
            edge.label = "likes".into();
            v.prepare_update_edge(&edge)
        })
        .await??;
        commit(&f.resolver, &update, BUDGET).await?;
        let v = read(&f.resolver, 1).await?;
        let update = run_blocking(move || {
            assert_eq!(v.get_edge(10)?.unwrap().label, "likes");
            assert_eq!(
                v.execute_gremlin("g.V(1).out('likes').count()")?.rows,
                vec![GremlinRow::Count(1)]
            );
            let mut vertex = v.get_vertex(1)?.unwrap();
            vertex.labels = vec!["updated".into()];
            v.prepare_update_vertex(&vertex)
        })
        .await??;
        commit(&f.resolver, &update, BUDGET).await?;
        let v = read(&f.resolver, 1).await?;
        let delete = run_blocking(move || v.prepare_delete_edge(10)).await??;
        commit(&f.resolver, &delete, BUDGET).await?;
        let v = read(&f.resolver, 1).await?;
        let delete = run_blocking(move || {
            assert!(v.get_edge(10)?.is_none());
            assert_eq!(v.get_vertex(1)?.unwrap().labels, vec!["updated"]);
            v.prepare_delete_vertex(1)
        })
        .await??;
        commit(&f.resolver, &delete, BUDGET).await?;
        let r = f.resolver.clone();
        let expired = run_blocking(move || r.read_view(1, Duration::from_millis(200))).await??;
        let clone = expired.clone();
        sleep(Duration::from_millis(250)).await;
        run_blocking(move || {
            assert!(matches!(
                expired.get_vertex(2),
                Err(RouteError::Storage(StorageNodeError::Timeout { .. }))
            ));
            assert!(matches!(
                clone.scan_page(KeyRange::all(), ScanLimit::default(), None),
                Err(RouteError::Storage(StorageNodeError::Timeout { .. }))
            ));
            assert!(matches!(
                clone.execute_gremlin("g.V().count()"),
                Err(RouteError::Storage(StorageNodeError::Timeout { .. }))
            ));
            assert!(matches!(
                clone.prepare_delete_vertex(2),
                Err(RouteError::Storage(StorageNodeError::Timeout { .. }))
            ));
        })
        .await?;
        let fresh = read(&f.resolver, 1).await?;
        run_blocking(move || {
            assert!(fresh.get_vertex(1)?.is_none());
            assert!(fresh.get_vertex(2)?.is_some());
            Ok::<_, RouteError>(())
        })
        .await??;
        f.stop().await;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn route_identity_validation_and_fresh_metadata_sequence() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), async {
        let f = Fixture::new().await?;
        for replicas in [vec![], vec![1, 1, 3], vec![3, 2, 1], (1..=32).collect()] {
            let metadata = Placement {
                replicas,
                ..f.metadata.placement.clone()
            };
            assert!(matches!(
                RouteResolver::new(metadata, &f.metadata.nodes, &f.a.nodes),
                Err(RouteError::Catalog(
                    replicated_graph::catalog::CatalogError::InvalidArgument(_)
                ))
            ));
        }
        assert!(matches!(
            RouteResolver::new(
                Placement {
                    group: 999,
                    ..f.metadata.placement.clone()
                },
                &f.metadata.nodes,
                &f.a.nodes
            ),
            Err(RouteError::Catalog(
                replicated_graph::catalog::CatalogError::MetadataMismatch
            ))
        ));
        assert!(matches!(
            RouteResolver::new(
                f.metadata.placement.clone(),
                &f.metadata.nodes[..2],
                &f.a.nodes
            ),
            Err(RouteError::InvalidArgument(_))
        ));
        assert!(matches!(
            RouteResolver::new(
                f.metadata.placement.clone(),
                &f.metadata.nodes,
                &f.metadata.nodes
            ),
            Err(RouteError::InvalidArgument(_))
        ));
        let incomplete = RouteResolver::new(
            f.metadata.placement.clone(),
            &f.metadata.nodes,
            &f.a.nodes[..2],
        )?;
        assert!(matches!(
            read(&incomplete, 1).await,
            Err(RouteError::MissingReplica { group: 20, node: 3 })
        ));

        let historical = read(&f.resolver, 1).await?;
        assert_eq!(historical.metadata_sequence(), 2);
        let v = historical.clone();
        let prepared = run_blocking(move || v.prepare_create_vertex(&Vertex::new(1))).await??;
        let guarded = RouteResolver::new_with_minimum_catalog_sequence(
            f.metadata.placement.clone(),
            &f.metadata.nodes,
            &f.a.nodes,
            3,
        )?;
        assert!(matches!(
            commit(&guarded, &prepared, BUDGET).await,
            Err(RouteError::Storage(StorageNodeError::Unavailable(_)))
        ));
        assert_eq!(read(&f.resolver, 1).await?.sequence(), 0);
        commit(&f.resolver, &prepared, BUDGET).await?;
        let i = leader(&f.metadata.nodes, None).await?;
        let catalog = Catalog::new(&f.metadata.nodes[i], f.metadata.placement.clone(), BUDGET)?;
        let p = f.b.placement.clone();
        run_blocking(move || {
            let registration = catalog.prepare_registration([3; 16], 3, p)?;
            catalog.commit_registration(&registration)
        })
        .await??;
        let fresh = read(&f.resolver, 1).await?;
        assert_eq!(read(&guarded, 1).await?.metadata_sequence(), 3);
        commit(&guarded, &prepared, BUDGET).await?;
        assert_eq!(fresh.metadata_sequence(), 3);
        assert_eq!(
            historical.metadata_sequence(),
            2,
            "retained metadata revision is historical"
        );
        assert_eq!(fresh.placement(), prepared.placement());
        commit(&f.resolver, &prepared, BUDGET).await?;
        assert_eq!(
            read(&f.resolver, 1).await?.sequence(),
            1,
            "unrelated metadata revision must not change exact retry identity"
        );

        // Reuse the empty second data group as an independent metadata authority.
        // Its partition 1 placement is byte-for-byte equal, but its authority is not.
        let i = leader(&f.b.nodes, None).await?;
        let other_catalog = Catalog::new(&f.b.nodes[i], f.b.placement.clone(), BUDGET)?;
        let p = f.a.placement.clone();
        run_blocking(move || {
            let registration = other_catalog.prepare_registration([4; 16], 1, p)?;
            other_catalog.commit_registration(&registration)
        })
        .await??;
        let other = RouteResolver::new(f.b.placement.clone(), &f.b.nodes, &f.a.nodes)?;
        assert_eq!(read(&other, 1).await?.placement(), prepared.placement());
        assert!(matches!(
            commit(&other, &prepared, BUDGET).await,
            Err(RouteError::PlacementMismatch)
        ));
        assert_eq!(read(&f.resolver, 1).await?.sequence(), 1);
        f.stop().await;
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_retained_admission_requires_last_clone_drop() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), async {
        let f = Fixture::new().await?;
        let mut views = Vec::new();
        for _ in 0..32 {
            views.push(read(&f.resolver, 1).await?);
        }
        assert!(matches!(
            read(&f.resolver, 2).await,
            Err(RouteError::Storage(StorageNodeError::ResourceExhausted(_)))
        ));
        let held = views.pop().unwrap();
        let clone = held.clone();
        drop(held);
        assert!(matches!(
            read(&f.resolver, 2).await,
            Err(RouteError::Storage(StorageNodeError::ResourceExhausted(_)))
        ));
        drop(clone);
        views.push(read(&f.resolver, 2).await?);
        assert!(matches!(
            read(&f.resolver, 1).await,
            Err(RouteError::Storage(StorageNodeError::ResourceExhausted(_)))
        ));
        drop(views);
        assert!(read(&f.resolver, 1).await.is_ok());
        f.stop().await;
        Ok(())
    })
    .await?
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_metadata_and_data_share_deadline() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), async {
        let f = Fixture::new().await?;
        let mi = leader(&f.metadata.nodes, None).await?;
        let di = leader(&f.a.nodes, None).await?;
        let mg = f.metadata.nodes[mi].state_machine.pause_state().await;
        let dg = f.a.nodes[di].state_machine.pause_state().await;
        let r = f.resolver.clone();
        let (ready, begun) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            run_blocking(move || {
                ready.send(std::time::Instant::now()).unwrap();
                r.read_view(1, Duration::from_secs(2))
            })
            .await
        });
        let started = begun.await?;
        sleep(Duration::from_millis(1500)).await;
        drop(mg);
        let result = task.await??;
        assert!(matches!(
            result,
            Err(RouteError::Storage(StorageNodeError::Timeout { .. }))
        ));
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "deadline renewed: {:?}",
            started.elapsed()
        );
        drop(dg);
        f.stop().await;
        Ok(())
    })
    .await?
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_expired_sessions_still_consume_slots_and_runtime_rejects() -> anyhow::Result<()>
{
    timeout(Duration::from_secs(60), async {
        let f = Fixture::new().await?;
        assert!(matches!(
            f.resolver.read_view(1, BUDGET),
            Err(RouteError::Storage(StorageNodeError::Unsupported(_)))
        ));
        let mut views = Vec::new();
        for _ in 0..32 {
            let r = f.resolver.clone();
            views.push(run_blocking(move || r.read_view(1, Duration::from_millis(200))).await??);
        }
        sleep(Duration::from_millis(250)).await;
        assert!(matches!(
            read(&f.resolver, 1).await,
            Err(RouteError::Storage(StorageNodeError::ResourceExhausted(_)))
        ));
        drop(views);
        assert!(read(&f.resolver, 1).await.is_ok());
        f.stop().await;
        Ok(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routed_transaction_shares_session_capacity_and_preserves_unknown_outcome(
) -> anyhow::Result<()> {
    use velagraph::{TransactionError, WriteOp};
    let f = Fixture::new().await?;
    let resolver = f.resolver.clone();
    let leader_index = leader(&f.a.nodes, None).await?;
    let (ready, staged) = tokio::sync::oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let writer = tokio::spawn(run_blocking(move || -> anyhow::Result<()> {
        let mut views = Vec::new();
        for _ in 1..replicated_graph::routing::MAX_OPERATIONS {
            views.push(resolver.read_view(2, BUDGET)?);
        }
        let aborted = resolver.begin_v1(1, [94; 16], BUDGET, Default::default())?;
        assert!(matches!(
            resolver.read_view(2, BUDGET),
            Err(RouteError::Storage(StorageNodeError::ResourceExhausted(_)))
        ));
        aborted.abort();
        let mut tx = resolver.begin_v1(1, [95; 16], Duration::from_secs(2), Default::default())?;
        tx.stage(&WriteOp::put(b"first", [1]))?;
        tx.stage(&WriteOp::put(b"second", [2]))?;
        ready.send(()).unwrap();
        paused.recv_timeout(BUDGET)?;
        assert!(
            matches!(tx.commit(), Err(TransactionError::UnknownOutcome {request_id, ..}) if request_id == [95;16])
        );
        assert_eq!(resolver.read_view(2, BUDGET)?.sequence(), 0);
        Ok(())
    }));
    timeout(BUDGET, staged).await??;
    let guard = f.a.nodes[leader_index].state_machine.pause_state().await;
    resume.send(())?;
    let worker_result = timeout(BUDGET, writer).await?;
    worker_result???;
    drop(guard);
    timeout(BUDGET, async {
        while f.a.nodes[leader_index].state_machine.d1_metadata().await
            != Some((f.a.placement.shard, 1, 1))
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let view = read(&f.resolver, 1).await?;
    assert_eq!(view.sequence(), 1);
    run_blocking(move || -> anyhow::Result<()> {
        assert_eq!(view.get(b"first")?, Some(vec![1]));
        assert_eq!(view.get(b"second")?, Some(vec![2]));
        Ok(())
    })
    .await??;
    f.stop().await;
    Ok(())
}

async fn two_partition_resolver(meta: &Group, data: &Group) -> anyhow::Result<RouteResolver> {
    let catalog = Catalog::new(
        &meta.nodes[leader(&meta.nodes, None).await?],
        meta.placement.clone(),
        BUDGET,
    )?;
    let placement = data.placement.clone();
    run_blocking(move || {
        for partition in [1, 2] {
            let registration = catalog.prepare_registration(
                [partition as u8; 16],
                partition,
                placement.clone(),
            )?;
            catalog.commit_registration(&registration)?;
        }
        Ok::<_, replicated_graph::catalog::CatalogError>(())
    })
    .await??;
    Ok(RouteResolver::new(
        meta.placement.clone(),
        &meta.nodes,
        &data.nodes,
    )?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_directory_isolates_overlapping_ids_retries_and_cursors() -> anyhow::Result<()> {
    use replicated_graph::routing::directory::{GraphDirectory, GraphId, VertexPartitionsV1};

    let root = Cluster::new();
    let a_meta = Group::start(&root, 10).await?;
    let b_meta = Group::start(&root, 11).await?;
    let a_data = Group::start(&root, 20).await?;
    let b_data = Group::start(&root, 21).await?;
    let a = two_partition_resolver(&a_meta, &a_data).await?;
    let b = two_partition_resolver(&b_meta, &b_data).await?;
    let ga = GraphId(1.try_into()?);
    let gb = GraphId(2.try_into()?);
    let layout = VertexPartitionsV1::new(2)?;
    assert_eq!(layout.partition(0), 1);
    assert_eq!(layout.partition(u64::MAX), 2);
    assert!(VertexPartitionsV1::new(0).is_err());
    assert!(VertexPartitionsV1::new(1025).is_err());
    let shared_data = RouteResolver::new(b_meta.placement.clone(), &b_meta.nodes, &a_data.nodes)?;
    assert!(matches!(
        GraphDirectory::new(vec![(ga, layout, a.clone()), (gb, layout, shared_data)]),
        Err(RouteError::InvalidArgument(_))
    ));
    assert!(matches!(
        GraphDirectory::new(vec![(ga, layout, a.clone()), (ga, layout, b.clone())]),
        Err(RouteError::InvalidArgument(_))
    ));
    assert!(GraphDirectory::new(vec![]).is_err());
    assert!(GraphDirectory::new(vec![
        (ga, layout, a.clone());
        GraphDirectory::MAX_GRAPHS + 1
    ])
    .is_err());
    let incomplete = GraphDirectory::new(vec![(ga, VertexPartitionsV1::new(3)?, a.clone())])?;
    let directory = GraphDirectory::new(vec![(ga, layout, a.clone()), (gb, layout, b.clone())])?;
    let renamed = GraphDirectory::new(vec![(gb, layout, a.clone())])?;
    let (old, cursor) = run_blocking(move || -> anyhow::Result<_> {
        // Both graphs use the same vertex and request IDs, but different bytes.
        for id in [8u8, 7] {
            let mut vertex_a = Vertex::new(u64::from(id));
            vertex_a.labels.push("graph_a".into());
            let mut vertex_b = Vertex::new(vertex_a.id);
            vertex_b.labels.push("graph_b".into());
            let prepared_a = directory.prepare_create_vertex(ga, &vertex_a, [id; 16], BUDGET)?;
            let prepared_b = directory.prepare_create_vertex(gb, &vertex_b, [id; 16], BUDGET)?;
            let conflict = directory.prepare_create_vertex(ga, &vertex_b, [id; 16], BUDGET)?;
            let before_a = directory.get_vertex(ga, vertex_a.id, BUDGET)?;
            let before_b = directory.get_vertex(gb, vertex_a.id, BUDGET)?;
            assert!(before_a.1.is_none() && before_b.1.is_none());
            // Reject even when a rebuilt directory points the wrong graph ID
            // at the original physical groups, or changes the partition count.
            for (target, graph) in [(&directory, gb), (&renamed, gb), (&incomplete, ga)] {
                assert!(matches!(
                    target.commit_create_vertex(graph, &prepared_a, BUDGET),
                    Err(RouteError::PlacementMismatch)
                ));
            }
            assert_eq!(directory.get_vertex(ga, vertex_a.id, BUDGET)?, before_a);
            assert_eq!(directory.get_vertex(gb, vertex_b.id, BUDGET)?, before_b);
            directory.commit_create_vertex(ga, &prepared_a, BUDGET)?;
            directory.commit_create_vertex(gb, &prepared_b, BUDGET)?;
            assert!(matches!(
                directory.commit_create_vertex(ga, &conflict, BUDGET),
                Err(RouteError::Storage(StorageNodeError::IdempotencyConflict(actual)))
                    if actual == [id; 16]
            ));
            directory.commit_create_vertex(ga, &prepared_a.clone(), BUDGET)?;
            directory.commit_create_vertex(gb, &prepared_b, BUDGET)?;
            assert_eq!(
                directory.get_vertex(ga, vertex_a.id, BUDGET)?,
                (before_a.0 + 1, Some(vertex_a))
            );
            assert_eq!(
                directory.get_vertex(gb, vertex_b.id, BUDGET)?,
                (before_b.0 + 1, Some(vertex_b))
            );
        }
        assert!(matches!(
            directory.read_view_for_vertex(GraphId(3.try_into()?), 7, BUDGET),
            Err(RouteError::UnknownGraph(_))
        ));
        assert!(matches!(
            incomplete.read_view_for_vertex(ga, 8, BUDGET),
            Err(RouteError::MissingPartition(3))
        ));
        for (graph, label) in [(ga, "graph_a"), (gb, "graph_b")] {
            for (id, colocated) in [(7, 8), (8, 7)] {
                let v = directory.read_view_for_vertex(graph, id, BUDGET)?;
                assert_eq!(v.get_vertex(id)?.unwrap().labels, [label]);
                assert!(v.get_vertex(colocated)?.is_none()); // colocated, different logical partition
            }
        }
        let old = directory.read_view_for_vertex(ga, 7, BUDGET)?;
        let other = directory.read_view_for_vertex(gb, 7, BUDGET)?;
        let limit = ScanLimit::new(1, 4096)?;
        let cursor = old
            .scan_page(KeyRange::all(), limit, None)?
            .next_cursor
            .unwrap();
        assert!(matches!(
            other.scan_page(KeyRange::all(), limit, Some(&cursor)),
            Err(RouteError::Storage(StorageNodeError::InvalidArgument(_)))
        ));
        Ok((old, cursor))
    })
    .await??;
    let later = prepare(&a, 2, 9, "later").await?;
    commit(&a, &later, BUDGET).await?;
    run_blocking(move || -> anyhow::Result<()> {
        let last = old.scan_page(KeyRange::all(), ScanLimit::new(1, 4096)?, Some(&cursor))?;
        assert_eq!(last.rows.len(), 1);
        assert!(last.next_cursor.is_none());
        assert!(old.get_vertex(9)?.is_none());
        Ok(())
    })
    .await??;
    assert!(run_blocking(move || a.read_view(2, BUDGET)?.get_vertex(9))
        .await??
        .is_some());
    for g in [&a_meta, &b_meta, &a_data, &b_data] {
        g.stop().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacing_one_graph_generation_preserves_the_other_graph() -> anyhow::Result<()> {
    use replicated_graph::routing::directory::{
        GraphDirectory, GraphGeneration, GraphId, GraphRoute, VertexPartitionsV1,
    };

    let root = Cluster::new();
    let meta_a = Group::start(&root, 10).await?;
    let data_a = Group::start(&root, 20).await?;
    let meta_b = Group::start(&root, 11).await?;
    let data_b = Group::start(&root, 21).await?;
    let meta_shadow = Group::start(&root, 12).await?;
    let data_shadow = Group::start(&root, 22).await?;
    let a = two_partition_resolver(&meta_a, &data_a).await?;
    let b = two_partition_resolver(&meta_b, &data_b).await?;
    let shadow = two_partition_resolver(&meta_shadow, &data_shadow).await?;

    run_blocking(move || -> anyhow::Result<()> {
        let graph_a = GraphId(1.try_into()?);
        let graph_b = GraphId(2.try_into()?);
        let layout = VertexPartitionsV1::new(2)?;
        let old = GraphDirectory::new(vec![
            (graph_a, layout, a.clone()),
            (graph_b, layout, b.clone()),
        ])?;
        let next = GraphGeneration(2.try_into()?);
        let replacement = |resolver| {
            GraphDirectory::with_generations(vec![
                (
                    graph_a,
                    GraphRoute {
                        generation: next,
                        layout,
                        resolver,
                    },
                ),
                (
                    graph_b,
                    GraphRoute {
                        generation: GraphGeneration::INITIAL,
                        layout,
                        resolver: b.clone(),
                    },
                ),
            ])
        };

        let mut original = Vertex::new(7);
        original.labels.push("original".into());
        let request_id = [7; 16];
        let retry_a = old.prepare_create_vertex(graph_a, &original, request_id, BUDGET)?;
        let retry_b = old.prepare_create_vertex(graph_b, &original, request_id, BUDGET)?;
        old.commit_create_vertex(graph_a, &retry_a, BUDGET)?;
        old.commit_create_vertex(graph_b, &retry_b, BUDGET)?;
        let pinned_a = old.read_view_for_vertex(graph_a, original.id, BUDGET)?;
        let pinned_b = old.read_view_for_vertex(graph_b, original.id, BUDGET)?;
        let pending_vertex = Vertex::new(9);
        let pending = old.prepare_create_vertex(graph_a, &pending_vertex, [9; 16], BUDGET)?;
        drop(old);

        // Generation is independently checked even when physical groups, layout,
        // original request bytes and shard epoch would all accept a duplicate.
        let same_groups = replacement(a)?;
        assert!(matches!(
            same_groups.commit_create_vertex(graph_a, &retry_a, BUDGET),
            Err(RouteError::PlacementMismatch)
        ));

        assert!(matches!(
            same_groups.commit_create_vertex(graph_a, &pending, BUDGET),
            Err(RouteError::PlacementMismatch)
        ));
        assert_eq!(
            same_groups.get_vertex(graph_a, pending_vertex.id, BUDGET)?,
            (pinned_a.sequence(), None)
        );

        let active = replacement(shadow)?;
        let empty = active.get_vertex(graph_a, original.id, BUDGET)?;
        assert!(empty.1.is_none());
        assert!(matches!(
            active.commit_create_vertex(graph_a, &retry_a, BUDGET),
            Err(RouteError::PlacementMismatch)
        ));
        assert_eq!(active.get_vertex(graph_a, original.id, BUDGET)?, empty);
        let mut rebuilt = Vertex::new(original.id);
        rebuilt.labels.push("rebuilt".into());
        let create = active.prepare_create_vertex(graph_a, &rebuilt, request_id, BUDGET)?;
        active.commit_create_vertex(graph_a, &create, BUDGET)?;
        assert_eq!(
            active.get_vertex(graph_a, original.id, BUDGET)?,
            (empty.0 + 1, Some(rebuilt))
        );

        active.commit_create_vertex(graph_b, &retry_b, BUDGET)?;
        assert_eq!(
            active.get_vertex(graph_b, original.id, BUDGET)?,
            (pinned_b.sequence(), Some(original.clone()))
        );
        assert_eq!(pinned_a.get_vertex(original.id)?, Some(original.clone()));
        assert_eq!(pinned_b.get_vertex(original.id)?, Some(original));
        Ok(())
    })
    .await??;
    for group in [
        &meta_a,
        &data_a,
        &meta_b,
        &data_b,
        &meta_shadow,
        &data_shadow,
    ] {
        group.stop().await;
    }
    Ok(())
}
