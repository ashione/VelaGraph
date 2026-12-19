//! Exercise the resolver's whole-catalog check with two isolated, valid CAT1 histories.
use super::*;
use crate::{catalog::CatalogError, routing::RouteError};

async fn register(meta: &NodeHandle, sequence: u8, partition: u32) -> anyhow::Result<()> {
    let placement = |group| Placement {
        group,
        shard: group,
        epoch: 1,
        replicas: vec![1],
    };
    let catalog = Catalog::new(meta, placement(101), BUDGET)?;
    run_blocking(move || -> anyhow::Result<()> {
        let registration =
            catalog.prepare_registration([sequence; 16], partition, placement(201))?;
        catalog.commit_registration(&registration)?;
        let snapshot = catalog.snapshot()?;
        assert_eq!(snapshot.sequence(), u64::from(sequence));
        assert_eq!(snapshot.placement(1), Some(&placement(201)));
        eprintln!(
            "CAT1 sequence={sequence} partitions={:?}",
            snapshot.partitions().collect::<Vec<_>>()
        );
        Ok(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unchanged_point_route_cannot_hide_a_catalog_conflict() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let f = Fixture::new().await;
    let gateway = f.gateway().await;
    let bind = "127.0.0.1:0".parse()?;
    let (original, node, _) =
        populate_partition(&f.cluster, 1, 1, 201, vec![labeled(0, "stable")]).await?;
    register(&original, 2, 2).await?;
    // The second history never joins the first cluster. Both keep partition 1
    // on the same live data service. Only unqueried bindings differ.
    let separate = Cluster::new();
    let (alternate, _) = activated(&separate, 101, 101).await?;
    register(&alternate, 1, 1).await?;
    register(&alternate, 2, 3).await?;
    let a = GraphService::start_managed(&original, bind, 101, 101, BUDGET).await?;
    let b = GraphService::start_managed(&alternate, bind, 101, 101, BUDGET).await?;
    let data = GraphService::start_managed(&node, bind, 201, 201, BUDGET).await?;
    let first = SnapshotServiceClient::connect(format!("http://{}", a.local_addr())).await?;
    let (endpoint, select, task) = serve_metadata(first.clone(), Default::default()).await?;
    let (id, _, resolver) = remote_entry(1, 101, endpoint, 201, data.local_addr())?;
    let directory = GraphDirectory::new(vec![(id, VertexPartitionsV1::new(4)?, resolver.clone())])?;
    let grpc = gateway
        .bind_grpc_with_graph_directory(bind, BUDGET, Arc::new(directory))
        .await?;
    let mut client =
        DirectoryServiceClient::connect(format!("http://{}", grpc.local_addr())).await?;
    let get = DirectoryVertexRequest {
        graph_id: 1,
        vertex_id: Some(0),
        timeout_millis: 4000,
        expected_graph_generation: Some(1),
        include_graph_generation: false,
    };
    let expected = client.get_vertex(get).await?.into_inner();
    assert_eq!(
        (
            expected.graph_id,
            expected.graph_generation,
            expected.shard_sequence,
            expected.vertex_id
        ),
        (1, 1, 1, 0)
    );
    let vertex = expected.vertex.as_ref().unwrap();
    assert_eq!(vertex.id, 0);
    assert_eq!(vertex.labels, ["stable"]);
    assert!(vertex.properties.is_empty());
    assert!(data.dispatched_requests() > 0);

    // Switch only between completed calls. The relay passes whole RPCs unchanged.
    select
        .send_replace(SnapshotServiceClient::connect(format!("http://{}", b.local_addr())).await?);
    let (_, _, independent) = remote_entry(1, 101, endpoint, 201, data.local_addr())?;
    for sequence in [2, 3] {
        if sequence == 3 {
            register(&alternate, 3, 4).await?;
        }
        let pages = b.snapshot_stats().pages;
        let before = data.dispatched_requests();
        let err = client.get_vertex(get).await.unwrap_err();
        assert_eq!(
            (err.code(), decode_grpc_error_detail(&err)?.reason),
            (Code::Unavailable, Reason::QueryUnavailable as i32)
        );
        assert!(b.snapshot_stats().pages > pages);
        assert_eq!(data.dispatched_requests(), before);
        let probe = resolver.clone();
        let cause = run_blocking(move || probe.read_view(1, BUDGET).err())
            .await?
            .unwrap();
        assert!(
            matches!(
                (sequence, &cause),
                (
                    2,
                    RouteError::Catalog(CatalogError::SnapshotConflict { sequence: 2 })
                ) | (3, RouteError::Catalog(CatalogError::BindingConflict))
            ),
            "{cause:?}"
        );
        assert_eq!(data.dispatched_requests(), before);
        eprintln!(
            "alternate CAT1={sequence} public={:?} cause={cause:?} data_ops=0",
            err.code()
        );

        // A resolver with only the alternate history can read through this
        // same endpoint. A broken relay or unreadable data cannot pass.
        let control = independent.clone();
        let (observed, row) = run_blocking(move || -> anyhow::Result<_> {
            let view = control.read_view(1, BUDGET)?;
            Ok((view.metadata_sequence(), view.get_vertex(0)?))
        })
        .await??;
        assert_eq!(observed, sequence);
        assert_eq!(row, Some(labeled(0, "stable")));
        assert!(data.dispatched_requests() > before);
        eprintln!("independent CAT1={observed} row={row:?}");
    }
    select.send_replace(first);
    let before = data.dispatched_requests();
    assert_eq!(client.get_vertex(get).await?.into_inner(), expected);
    assert!(data.dispatched_requests() > before);
    eprintln!("restored original CAT1=2 row={expected:?}");

    grpc.shutdown().await;
    task.abort();
    let _ = task.await;
    data.shutdown().await;
    a.shutdown().await;
    b.shutdown().await;
    f.cluster.in_group(101).shutdown(&original).await;
    f.cluster.in_group(201).shutdown(&node).await;
    separate.in_group(101).shutdown(&alternate).await;
    gateway.shutdown().await;
    f.stop().await;
    Ok(())
}
