//! Graph-qualified HTTP and gRPC reads against two separately populated D3 catalogs.
use super::*;
use crate::{
    catalog::{Catalog, Placement},
    routing::{
        directory::{GraphDirectory, GraphId, VertexPartitionsV1},
        RouteResolver,
    },
    run_blocking,
};
use public_proto::{
    directory_service_client::DirectoryServiceClient, error_detail::Reason, DirectoryVertexRequest,
};
use serde_json::json;
use tonic::Code;

const BUDGET: Duration = Duration::from_secs(5);
const PATH: &str = "/preview1/d3/vertices:get";

async fn activated(cluster: &Cluster, group: u64) -> anyhow::Result<(NodeHandle, Placement)> {
    let node = cluster.in_group(group).start(1).await?;
    node.raft
        .initialize(BTreeMap::from([(1, openraft::BasicNode::default())]))
        .await?;
    node.raft
        .wait(Some(BUDGET))
        .metrics(
            |m| m.current_leader == Some(1) && m.last_applied.is_some(),
            "D3 group ready",
        )
        .await?;
    let placement = Placement {
        group,
        shard: group,
        epoch: 1,
        replicas: vec![1],
    };
    submit(
        &node,
        D1Command::Activate {
            shard: group,
            epoch: 1,
        },
    )
    .await
    .unwrap();
    Ok((node, placement))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_graph_directory_selects_exact_graph_and_fails_closed() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let f = Fixture::new().await;
    let g = f.gateway().await;
    let mut entries = Vec::new();
    let mut nodes = Vec::new();
    let id = u64::MAX;
    for (graph_id, label) in [(1u64, "first"), (2, "second")] {
        let (meta, mp) = activated(&f.cluster, 100 + graph_id).await?;
        let (data, dp) = activated(&f.cluster, 200 + graph_id).await?;
        let catalog = Catalog::new(&meta, mp.clone(), BUDGET)?;
        let route =
            RouteResolver::new(mp, std::slice::from_ref(&meta), std::slice::from_ref(&data))?;
        let writer = route.clone();
        run_blocking(move || -> anyhow::Result<()> {
            // Both graphs intentionally contain only logical partition 2 of the two-partition layout.
            let registration = catalog.prepare_registration([1; 16], 2, dp)?;
            catalog.commit_registration(&registration)?;
            let mut vertex = Vertex::new(id);
            vertex.labels.push(label.into());
            vertex
                .properties
                .insert("n".into(), Value::Integer(i64::MIN));
            let write = writer
                .read_view(2, BUDGET)?
                .prepare_create_vertex(&vertex)?;
            writer.commit_prepared(&write, BUDGET)?;
            if graph_id == 1 {
                let mut large = Vertex::new(5);
                // Fits the graph record, exceeds the response cap after JSON escaping.
                for n in 0..1024 {
                    large
                        .properties
                        .insert(format!("key{n}"), Value::Text("\0".repeat(200)));
                }
                let write = writer.read_view(2, BUDGET)?.prepare_create_vertex(&large)?;
                writer.commit_prepared(&write, BUDGET)?;
                let mut oversized = Vertex::new(7);
                oversized
                    .properties
                    .insert("text".into(), Value::Text("x".repeat(MAX_RESPONSE_BYTES)));
                let write = writer
                    .read_view(2, BUDGET)?
                    .prepare_create_vertex(&oversized)?;
                writer.commit_prepared(&write, BUDGET)?;
            }
            Ok(())
        })
        .await??;
        nodes.extend([meta, data]);
        entries.push((
            GraphId(graph_id.try_into()?),
            VertexPartitionsV1::new(2)?,
            route,
        ));
    }
    let bind = "127.0.0.1:0".parse()?;
    let plain = g.bind_http(bind, BUDGET).await?;
    let directory = Arc::new(GraphDirectory::new(entries)?);
    let http = g
        .bind_http_with_graph_directory(bind, BUDGET, directory.clone())
        .await?;
    let grpc = g
        .bind_grpc_with_graph_directory(bind, BUDGET, directory)
        .await?;
    let default_grpc = g.bind_grpc(bind, BUDGET).await?;
    let mut client =
        DirectoryServiceClient::connect(format!("http://{}", grpc.local_addr())).await?;
    let call = |graph_id, vertex_id| DirectoryVertexRequest {
        graph_id,
        vertex_id,
        timeout_millis: 5000,
    };
    let mut plain_client =
        DirectoryServiceClient::connect(format!("http://{}", default_grpc.local_addr())).await?;
    assert_eq!(
        plain_client
            .get_vertex(call(1, Some(id)))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    let point = |graph_id: &str, id: u64| json!({"graph_id":graph_id,"vertex_id":id.to_string()});
    let addr = http.local_addr();
    for (graph, label, sequence) in [("1", "first", "3"), ("2", "second", "1")] {
        let (status, body) = http_post(addr, PATH, point(graph, id)).await;
        assert_eq!(status, 200);
        let typed = client
            .get_vertex(call(graph.parse()?, Some(id)))
            .await?
            .into_inner();
        assert_eq!(
            (typed.graph_id, typed.vertex_id, typed.shard_sequence),
            (graph.parse()?, id, sequence.parse()?)
        );
        let record = typed.vertex.unwrap();
        assert_eq!(record.id, id);
        assert_eq!(record.labels, [label]);
        assert_eq!(
            record.properties,
            [public_proto::Property {
                key: "n".into(),
                value: Some(public_proto::Scalar {
                    kind: Some(public_proto::scalar::Kind::Integer(i64::MIN))
                })
            }]
        );

        assert_eq!(
            body["result"],
            json!({"type":"d3_vertex","graph_id":graph,"vertex_id":id.to_string(),
            "shard_sequence":sequence,"vertex":{"id":id.to_string(),"labels":[label],
            "properties":{"n":{"type":"integer","value":i64::MIN.to_string()}}}})
        );
    }
    let (status, missing) = http_post(addr, PATH, point("1", 3)).await;
    assert_eq!(status, 200);
    assert_eq!(
        missing["result"].get("vertex"),
        Some(&serde_json::Value::Null)
    );
    for (listener, body, status, code) in [
        (addr, point("3", id), 404, "unknown_graph"),
        (addr, point("1", 5), 429, "resource_exhausted"),
        (addr, point("1", 2), 503, "d3_read_unavailable"),
        (addr, point("0", id), 400, "invalid_argument"),
        (addr, point("01", id), 400, "invalid_argument"),
        (addr, json!({"vertex_id":"7"}), 400, "invalid_argument"),
        (
            addr,
            json!({"graph_id":"1","vertex_id":7}),
            400,
            "invalid_argument",
        ),
        (addr, json!(["1", "7"]), 400, "invalid_argument"),
        (plain.local_addr(), point("1", id), 400, "invalid_argument"),
    ] {
        let (actual, response) = http_post(listener, PATH, body).await;
        assert_eq!(
            (actual, response["error"]["code"].as_str()),
            (status, Some(code))
        );
    }
    assert!(client
        .get_vertex(call(1, Some(3)))
        .await?
        .into_inner()
        .vertex
        .is_none());
    let compact = client
        .get_vertex(call(1, Some(5)))
        .await?
        .into_inner()
        .vertex
        .unwrap();
    assert_eq!(compact.properties.len(), 1024);
    for (input, code, reason) in [
        (call(3, Some(id)), Code::NotFound, Reason::UnknownGraph),
        (
            call(0, Some(id)),
            Code::InvalidArgument,
            Reason::InvalidArgument,
        ),
        (
            call(1, None),
            Code::InvalidArgument,
            Reason::InvalidArgument,
        ),
        (
            call(1, Some(0)),
            Code::Unavailable,
            Reason::QueryUnavailable,
        ),
        (
            call(1, Some(7)),
            Code::ResourceExhausted,
            Reason::ResourceExhausted,
        ),
        (
            DirectoryVertexRequest {
                timeout_millis: 0,
                ..call(1, Some(id))
            },
            Code::InvalidArgument,
            Reason::InvalidArgument,
        ),
        (
            DirectoryVertexRequest {
                timeout_millis: 60001,
                ..call(1, Some(id))
            },
            Code::InvalidArgument,
            Reason::InvalidArgument,
        ),
    ] {
        let error = client.get_vertex(input).await.unwrap_err();
        assert_eq!(
            (error.code(), decode_grpc_error_detail(&error)?.reason),
            (code, reason as i32)
        );
    }
    // Losing one graph's data leader must not route the request to its healthy neighbor.
    let lost = nodes.pop().unwrap();
    f.cluster.in_group(lost.group_id()).shutdown(&lost).await;
    assert_eq!(http_post(addr, PATH, point("2", id)).await.0, 503);
    assert_eq!(
        http_post(addr, PATH, point("1", id)).await.1["result"]["vertex"]["labels"],
        json!(["first"])
    );
    let error = client.get_vertex(call(2, Some(id))).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(
        client
            .get_vertex(call(1, Some(id)))
            .await?
            .into_inner()
            .vertex
            .unwrap()
            .labels,
        ["first"]
    );
    drop(client);
    drop(plain_client);
    grpc.shutdown().await;
    default_grpc.shutdown().await;
    http.shutdown().await;
    plain.shutdown().await;
    g.shutdown().await;
    for node in nodes {
        f.cluster.in_group(node.group_id()).shutdown(&node).await;
    }
    f.stop().await;
    Ok(())
}
