//! A positive lookup after failover must depend on a new CAT1 entry.
use super::*;
use replicated_graph::routing::directory::{GraphDirectory, GraphId, VertexPartitionsV1};
use velagraph::GraphRecordStore;

fn admin(metadata: &Group, index: usize) -> anyhow::Result<Catalog> {
    let replica = &metadata.replicas[index];
    Ok(Catalog::new_remote(
        replica.endpoint,
        replica.node,
        metadata.placement.clone(),
        BUDGET,
    )?)
}

fn person(id: u64, name: &str) -> Vertex {
    let mut v = Vertex::new(id);
    v.labels.push("person".into());
    v.properties.insert("name".into(), Value::Text(name.into()));
    v
}

fn require_unavailable<T>(operation: &str, result: Result<T, RouteError>) {
    let error = result
        .err()
        .expect("a cached placement cannot authorize a fresh operation");
    assert!(
        matches!(
            error,
            RouteError::Storage(
                StorageNodeError::Unavailable(_)
                    | StorageNodeError::NotLeader { .. }
                    | StorageNodeError::Timeout { request_id: None }
            )
        ),
        "unexpected route error: {error:?}"
    );
    eprintln!("metadata minority {operation}: {error:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_discovers_registration_after_metadata_leader_loss() -> anyhow::Result<()> {
    timeout(Duration::from_secs(130), scenario()).await?
}

async fn scenario() -> anyhow::Result<()> {
    let mut metadata = Group::start(10, 110).await?;
    let data = Group::start(20, 120).await?;
    let graph = GraphId(7.try_into()?);
    let resolver = RouteResolver::new_remote(
        metadata.placement.clone(),
        &metadata.replicas,
        &data.replicas,
    )?;
    let directory = GraphDirectory::new(vec![(graph, VertexPartitionsV1::new(2)?, resolver)])?;
    let previous = leader(&metadata, None).await?;
    let original = admin(&metadata, previous)?;
    let placement = data.placement.clone();
    let (directory, retained, registration) = run_blocking(move || -> anyhow::Result<_> {
        let first = original.prepare_registration([1; 16], 1, placement.clone())?;
        original.commit_registration(&first)?;
        let create =
            directory.prepare_create_vertex(graph, &person(2, "before"), [10; 16], BUDGET)?;
        directory.commit_create_vertex(graph, &create, BUDGET)?;
        let retained = directory.read_view_for_vertex(graph, 2, BUDGET)?;
        assert_eq!((retained.metadata_sequence(), retained.sequence()), (1, 1));
        assert_eq!(retained.get_vertex(2)?, Some(person(2, "before")));
        let registration = original.prepare_registration([2; 16], 2, placement)?;
        assert!(matches!(
            directory.get_vertex(graph, 1, BUDGET),
            Err(RouteError::MissingPartition(2))
        ));
        Ok((directory, retained, registration))
    })
    .await??;

    stop(&mut metadata.processes[previous])?;
    let current = leader(&metadata, Some(previous)).await?;
    eprintln!(
        "metadata leader {} -> {}, CAT1=1 data=1 partition 2 absent",
        previous + 1,
        current + 1
    );
    // Only the single-endpoint administrator is retargeted. The application
    // keeps the original directory and the same two fixed replica lists.
    let next = admin(&metadata, current)?;
    let (directory, blocked) = run_blocking(move || -> anyhow::Result<_> {
        assert_eq!(next.snapshot()?.sequence(), 1);
        next.commit_registration(&registration)?;
        next.commit_registration(&registration)?;
        assert_eq!(next.snapshot()?.sequence(), 2);
        let fresh = directory.read_view_for_vertex(graph, 1, BUDGET)?;
        assert_eq!((fresh.metadata_sequence(), fresh.sequence()), (2, 1));
        assert_eq!(fresh.get_vertex(1)?, None);
        let create =
            directory.prepare_create_vertex(graph, &person(1, "after"), [11; 16], BUDGET)?;
        directory.commit_create_vertex(graph, &create, BUDGET)?;
        directory.commit_create_vertex(graph, &create, BUDGET)?;
        assert_eq!(
            directory.get_vertex(graph, 1, BUDGET)?,
            (2, Some(person(1, "after")))
        );
        assert_eq!(
            directory.get_vertex(graph, 2, BUDGET)?,
            (2, Some(person(2, "before")))
        );
        let blocked =
            directory.prepare_create_vertex(graph, &person(3, "blocked"), [12; 16], BUDGET)?;
        eprintln!("CAT1=2 data=2 after both retries, partitions 1 and 2 readable");
        Ok((directory, blocked))
    })
    .await??;

    verify_minority(&mut metadata, previous, current, 2).await?;
    let replica = &data.replicas[leader(&data, None).await?];
    let shard = data.placement.shard;
    let direct = RemoteStorageNode::new_identified(
        replica.endpoint,
        replica.group,
        replica.node,
        shard,
        BUDGET,
    )?;
    run_blocking(move || -> anyhow::Result<()> {
        let limit = Duration::from_secs(2);
        require_unavailable("point", directory.get_vertex(graph, 1, limit));
        require_unavailable(
            "prepared create",
            directory.commit_create_vertex(graph, &blocked, limit),
        );
        // A fresh direct read still succeeds on the data group. The prepared
        // write was not applied and the retained view still has its old cut.
        let first = GraphRecordStore::new(direct.clone(), shard, 1);
        let original_partition = first.read_view()?;
        assert_eq!(original_partition.sequence(), 2);
        assert_eq!(original_partition.get_vertex(2)?, Some(person(2, "before")));
        let store = GraphRecordStore::new(direct, shard, 2);
        let live = store.read_view()?;
        assert_eq!(live.sequence(), 2);
        assert_eq!(live.get_vertex(1)?, Some(person(1, "after")));
        assert_eq!(live.get_vertex(3)?, None);
        assert_eq!((retained.metadata_sequence(), retained.sequence()), (1, 1));
        assert_eq!(retained.get_vertex(2)?, Some(person(2, "before")));
        eprintln!("direct data=2, vertex 3 absent, retained CAT1=1 data=1");
        Ok(())
    })
    .await??;
    Ok(())
}
