//! Restart the gateway against the same live metadata and data authorities.
use super::*;
use crate::remote::GraphService;
use std::{
    net::SocketAddr,
    process::{Child, Command},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

const READY: &str = "VELA_TEST_CAT1_READY_PORT";
const START: Duration = Duration::from_secs(30);

fn local(port: u16) -> SocketAddr {
    ([127, 0, 0, 1], port).into()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "private directory gateway subprocess"]
async fn gateway_child() -> anyhow::Result<()> {
    let Ok(port) = std::env::var(READY) else {
        return Ok(());
    };
    let mut control = TcpStream::connect(local(port.parse()?)).await?;
    let metadata = control.read_u16().await?;
    let data = control.read_u16().await?;
    let minimum = control.read_u64().await?;
    let entry = if minimum == 0 {
        remote_entry(1, 101, local(metadata), 201, local(data))?
    } else {
        let replica = |group, port| RemoteReplica {
            group,
            node: 1,
            endpoint: local(port),
        };
        let route = RouteResolver::new_remote_with_minimum_catalog_sequence(
            placement(101),
            &[replica(101, metadata)],
            &[replica(201, data)],
            minimum,
        )?;
        (GraphId(1.try_into()?), VertexPartitionsV1::new(1)?, route)
    };
    let fixture = Fixture::new().await;
    let gateway = fixture.gateway().await;
    let directory = Arc::new(GraphDirectory::new(vec![entry])?);
    let grpc = gateway
        .bind_grpc_with_graph_directory(local(0), BUDGET, directory)
        .await?;
    control.write_u16(grpc.local_addr().port()).await?;
    // EOF also terminates the child if the test runner goes away.
    let _ = control.read_u8().await;
    grpc.shutdown().await;
    gateway.shutdown().await;
    fixture.stop().await;
    Ok(())
}

fn placement(group: u64) -> Placement {
    Placement {
        group,
        shard: group,
        epoch: 1,
        replicas: vec![1],
    }
}

struct Host(Child);
impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn launch(
    meta: &GraphService,
    data: &GraphService,
    minimum: u64,
) -> anyhow::Result<(
    Host,
    TcpStream,
    DirectoryServiceClient<tonic::transport::Channel>,
)> {
    let ready = TcpListener::bind(local(0)).await?;
    let module = module_path!().split_once("::").unwrap().1;
    let host = Host(
        Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                &format!("{module}::gateway_child"),
                "--ignored",
                "--nocapture",
            ])
            .env(READY, ready.local_addr()?.port().to_string())
            .spawn()?,
    );
    let (mut control, _) = ready.accept().await?;
    control.write_u16(meta.local_addr().port()).await?;
    control.write_u16(data.local_addr().port()).await?;
    control.write_u64(minimum).await?;
    let addr = local(control.read_u16().await?);
    let client = DirectoryServiceClient::connect(format!("http://{addr}")).await?;
    eprintln!("gateway pid={} minimum={minimum}", host.0.id());
    Ok((host, control, client))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_requires_catalog_floor_before_data_access() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let f = Fixture::new().await;
    let mut row = Vertex::new(0);
    row.labels.push("floor_row".into());
    let (ma, da, _) = populate_partition(&f.cluster, 1, 1, 201, vec![row]).await?;
    let meta = GraphService::start_managed(&ma, local(0), 101, 101, BUDGET).await?;
    let data = GraphService::start_managed(&da, local(0), 201, 201, BUDGET).await?;
    let catalog = Catalog::new(&ma, placement(101), BUDGET)?;
    let seq = run_blocking(move || catalog.snapshot().map(|s| s.sequence())).await??;
    assert_eq!(seq, 1);
    let get = DirectoryVertexRequest {
        graph_id: 1,
        vertex_id: Some(0),
        timeout_millis: 4000,
        expected_graph_generation: Some(1),
        include_graph_generation: false,
    };
    let (mut original, _control, mut client) =
        tokio::time::timeout(START, launch(&meta, &data, 0)).await??;
    let expected = client.get_vertex(get).await?.into_inner();
    assert_eq!(
        (
            expected.graph_id,
            expected.graph_generation,
            expected.vertex_id,
            expected.shard_sequence
        ),
        (1, 1, 0, 1)
    );
    let vertex = expected.vertex.as_ref().unwrap();
    assert_eq!(vertex.id, 0);
    assert_eq!(vertex.labels, ["floor_row"]);
    assert!(vertex.properties.is_empty());
    assert!(data.dispatched_requests() > 0);
    eprintln!(
        "default CAT1={seq} data_ops={} row={expected:?}",
        data.dispatched_requests()
    );
    original.0.kill()?;
    assert!(!original.0.wait()?.success());
    drop(client);
    let before = data.dispatched_requests();
    let minimum = seq + 1;
    let (_host, _link, mut restarted) =
        tokio::time::timeout(START, launch(&meta, &data, minimum)).await??;
    let pages = meta.snapshot_stats().pages;
    let err = restarted.get_vertex(get).await.unwrap_err();
    assert_eq!(
        (err.code(), decode_grpc_error_detail(&err)?.reason),
        (Code::Unavailable, Reason::QueryUnavailable as i32)
    );
    assert!(meta.snapshot_stats().pages > pages);
    assert_eq!(data.dispatched_requests(), before);
    eprintln!(
        "cold CAT1={seq} new_metadata_pages={} data_ops=0 UNAVAILABLE/QUERY_UNAVAILABLE",
        meta.snapshot_stats().pages - pages
    );

    // A fresh registration ID advances CAT1 without changing the route or data.
    let catalog = Catalog::new(&ma, placement(101), BUDGET)?;
    let now = run_blocking(move || -> anyhow::Result<_> {
        let same = catalog.prepare_registration([2; 16], 1, placement(201))?;
        catalog.commit_registration(&same)?;
        Ok(catalog.snapshot()?.sequence())
    })
    .await??;
    assert_eq!(now, minimum);
    let actual = restarted.get_vertex(get).await?.into_inner();
    assert_eq!(actual, expected);
    assert!(data.dispatched_requests() > before);
    eprintln!(
        "ready CAT1={now} data_ops={} row={actual:?}",
        data.dispatched_requests() - before
    );
    data.shutdown().await;
    meta.shutdown().await;
    for node in [ma, da] {
        f.cluster.in_group(node.group_id()).shutdown(&node).await;
    }
    f.stop().await;
    Ok(())
}
