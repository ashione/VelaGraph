//! Hold one real CAT1 page while a second public request accepts a newer snapshot.
use super::*;
use crate::remote::{grpc::wire, GraphService};
use tokio::sync::oneshot;
use tonic::{Request, Response, Status};
use wire::snapshot_service_client::SnapshotServiceClient;
use wire::snapshot_service_server::{SnapshotService, SnapshotServiceServer};

type Upstream = SnapshotServiceClient<tonic::transport::Channel>;
type PageGate = (oneshot::Sender<u64>, oneshot::Receiver<()>);

struct MetadataRelay {
    upstream: tokio::sync::watch::Receiver<Upstream>,
    next_page: Arc<std::sync::Mutex<Option<PageGate>>>,
}

impl MetadataRelay {
    fn current(&self) -> Upstream {
        self.upstream.borrow().clone()
    }
}

async fn serve_metadata(
    initial: Upstream,
    next_page: Arc<std::sync::Mutex<Option<PageGate>>>,
) -> anyhow::Result<(
    std::net::SocketAddr,
    tokio::sync::watch::Sender<Upstream>,
    tokio::task::JoinHandle<std::result::Result<(), tonic::transport::Error>>,
)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (select, upstream) = tokio::sync::watch::channel(initial);
    let relay = MetadataRelay {
        upstream,
        next_page,
    };
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(SnapshotServiceServer::new(relay))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    Ok((addr, select, task))
}

#[tonic::async_trait]
impl SnapshotService for MetadataRelay {
    async fn open(
        &self,
        req: Request<wire::OpenRequest>,
    ) -> std::result::Result<Response<wire::Descriptor>, Status> {
        self.current().open(req).await
    }

    async fn page(
        &self,
        req: Request<wire::PageRequest>,
    ) -> std::result::Result<Response<wire::PageResponse>, Status> {
        let page = self.current().page(req).await?;
        let hold = self.next_page.lock().unwrap().take();
        if let Some((reached, release)) = hold {
            let sequence = page.get_ref().descriptor.as_ref().unwrap().sequence;
            reached
                .send(sequence)
                .map_err(|_| Status::cancelled("test stopped"))?;
            release
                .await
                .map_err(|_| Status::cancelled("test stopped"))?;
        }
        Ok(page)
    }

    async fn close(
        &self,
        req: Request<wire::CloseRequest>,
    ) -> std::result::Result<Response<wire::Empty>, Status> {
        self.current().close(req).await
    }
}

fn labeled(id: u64, label: &str) -> Vertex {
    let mut vertex = Vertex::new(id);
    vertex.labels.push(label.into());
    vertex
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_catalog_page_cannot_replace_a_newer_public_route() -> anyhow::Result<()> {
    const BUDGET: Duration = Duration::from_secs(30);
    let _gate = TEST_GATE.lock().await;
    let f = Fixture::new().await;
    let gateway = f.gateway().await;
    let bind = "127.0.0.1:0".parse()?;
    let (ma, da, writer) =
        populate_partition(&f.cluster, 1, 1, 201, vec![labeled(0, "a_old")]).await?;
    let (mb, db, other) = populate_partition(&f.cluster, 2, 1, 202, vec![labeled(1, "b")]).await?;
    let metadata = GraphService::start_managed(&ma, bind, 101, 101, BUDGET).await?;
    let data = GraphService::start_managed(&da, bind, 201, 201, BUDGET).await?;
    let gate = Arc::new(std::sync::Mutex::new(None));
    let upstream = Upstream::connect(format!("http://{}", metadata.local_addr())).await?;
    let (addr, _select, task) = serve_metadata(upstream, gate.clone()).await?;
    let (ga, _, remote) = remote_entry(1, 101, addr, 201, data.local_addr())?;
    let gb = GraphId(2.try_into()?);
    let directory = Arc::new(GraphDirectory::new(vec![
        (ga, VertexPartitionsV1::new(2)?, remote),
        (gb, VertexPartitionsV1::new(1)?, other),
    ])?);
    let pin = directory.clone();
    let old_view = run_blocking(move || pin.read_view_for_vertex(ga, 0, BUDGET)).await??;
    let old_sequence = old_view.metadata_sequence();
    let grpc = gateway
        .bind_grpc_with_graph_directory(bind, BUDGET, directory)
        .await?;
    let mut client =
        DirectoryServiceClient::connect(format!("http://{}", grpc.local_addr())).await?;
    let get = |graph_id, vertex_id| DirectoryVertexRequest {
        graph_id,
        vertex_id: Some(vertex_id),
        timeout_millis: 30_000,
        expected_graph_generation: None,
        include_graph_generation: false,
    };
    let b_before = client.get_vertex(get(2, 1)).await?.into_inner();
    assert_eq!(b_before.vertex.as_ref().unwrap().labels, ["b"]);
    let (reached, held) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    *gate.lock().unwrap() = Some((reached, resume));
    let mut delayed = client.clone();
    let old = tokio::spawn(async move { delayed.get_vertex(get(1, 0)).await });
    assert_eq!(tokio::time::timeout(BUDGET, held).await??, old_sequence);
    let placement = |group| Placement {
        group,
        shard: group,
        epoch: 1,
        replicas: vec![1],
    };
    let catalog = Catalog::new(&ma, placement(101), BUDGET)?;
    let new_sequence = run_blocking(move || -> anyhow::Result<_> {
        let registration = catalog.prepare_registration([2; 16], 2, placement(201))?;
        catalog.commit_registration(&registration)?;
        let prepared = writer
            .read_view(2, BUDGET)?
            .prepare_create_vertex(&labeled(1, "a_new_partition"))?;
        writer.commit_prepared(&prepared, BUDGET)?;
        let update = writer
            .read_view(1, BUDGET)?
            .prepare_update_vertex(&labeled(0, "a_current"))?;
        writer.commit_prepared(&update, BUDGET)?;
        Ok(catalog.snapshot()?.sequence())
    })
    .await??;
    assert!(new_sequence > old_sequence);
    let added = client.get_vertex(get(1, 1)).await?.into_inner();
    assert_eq!(added.vertex.unwrap().labels, ["a_new_partition"]);
    assert_eq!(client.get_vertex(get(2, 1)).await?.into_inner(), b_before);
    release.send(()).unwrap();
    let error = old.await?.unwrap_err();
    assert_eq!(
        (error.code(), decode_grpc_error_detail(&error)?.reason),
        (Code::Unavailable, Reason::QueryUnavailable as i32)
    );
    let fresh = client.get_vertex(get(1, 0)).await?.into_inner();
    assert_eq!(fresh.vertex.unwrap().labels, ["a_current"]);
    assert_eq!(client.get_vertex(get(2, 1)).await?.into_inner(), b_before);
    let retained = run_blocking(move || old_view.get_vertex(0))
        .await??
        .unwrap();
    assert_eq!(retained.labels, ["a_old"]);
    grpc.shutdown().await;
    task.abort();
    let _ = task.await;
    data.shutdown().await;
    metadata.shutdown().await;
    gateway.shutdown().await;
    for node in [ma, da, mb, db] {
        f.cluster.in_group(node.group_id()).shutdown(&node).await;
    }
    f.stop().await;
    Ok(())
}

#[path = "managed_gateway_directory_conflict_tests.rs"]
mod conflict;
