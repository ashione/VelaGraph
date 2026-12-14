//! Graph-qualified HTTP and gRPC reads against two separately populated D3 catalogs.
use super::*;
use crate::{
    catalog::{Catalog, Placement},
    routing::{
        directory::{GraphDirectory, GraphGeneration, GraphId, GraphRoute, VertexPartitionsV1},
        RemoteReplica, RouteResolver,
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

async fn activated(
    cluster: &Cluster,
    group: u64,
    shard: u64,
) -> anyhow::Result<(NodeHandle, Placement)> {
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
        shard,
        epoch: 1,
        replicas: vec![1],
    };
    submit(&node, D1Command::Activate { shard, epoch: 1 })
        .await
        .unwrap();
    Ok((node, placement))
}

async fn populate_partition(
    cluster: &Cluster,
    graph_id: u64,
    partition: u32,
    data_shard: u64,
    vertices: Vec<Vertex>,
) -> anyhow::Result<(NodeHandle, NodeHandle, RouteResolver)> {
    let (meta, mp) = activated(cluster, 100 + graph_id, 100 + graph_id).await?;
    let (data, dp) = activated(cluster, 200 + graph_id, data_shard).await?;
    let catalog = Catalog::new(&meta, mp.clone(), BUDGET)?;
    let route = RouteResolver::new(mp, std::slice::from_ref(&meta), std::slice::from_ref(&data))?;
    let writer = route.clone();
    run_blocking(move || -> anyhow::Result<()> {
        let registration = catalog.prepare_registration([1; 16], partition, dp)?;
        catalog.commit_registration(&registration)?;
        for vertex in vertices {
            let write = writer
                .read_view(partition, BUDGET)?
                .prepare_create_vertex(&vertex)?;
            writer.commit_prepared(&write, BUDGET)?;
        }
        Ok(())
    })
    .await??;
    Ok((meta, data, route))
}

fn remote_entry(
    graph_id: u64,
    metadata_group: u64,
    metadata_endpoint: std::net::SocketAddr,
    data_group: u64,
    data_endpoint: std::net::SocketAddr,
) -> anyhow::Result<(GraphId, VertexPartitionsV1, RouteResolver)> {
    let route = RouteResolver::new_remote(
        Placement {
            group: metadata_group,
            shard: metadata_group,
            epoch: 1,
            replicas: vec![1],
        },
        &[RemoteReplica {
            group: metadata_group,
            node: 1,
            endpoint: metadata_endpoint,
        }],
        &[RemoteReplica {
            group: data_group,
            node: 1,
            endpoint: data_endpoint,
        }],
    )?;
    Ok((
        GraphId(graph_id.try_into()?),
        VertexPartitionsV1::new(1)?,
        route,
    ))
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
        let mut vertex = Vertex::new(id);
        vertex.labels.push(label.into());
        vertex
            .properties
            .insert("n".into(), Value::Integer(i64::MIN));
        let mut vertices = vec![vertex];
        if graph_id == 1 {
            let mut large = Vertex::new(5);
            // Fits the graph record, exceeds the response cap after JSON escaping.
            for n in 0..1024 {
                large
                    .properties
                    .insert(format!("key{n}"), Value::Text("\0".repeat(200)));
            }
            let mut oversized = Vertex::new(7);
            oversized
                .properties
                .insert("text".into(), Value::Text("x".repeat(MAX_RESPONSE_BYTES)));
            vertices.extend([large, oversized]);
        }
        // Both graphs contain only logical partition 2 of the two-partition layout.
        let (meta, data, route) =
            populate_partition(&f.cluster, graph_id, 2, 200 + graph_id, vertices).await?;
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
        expected_graph_generation: None,
        include_graph_generation: false,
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
            (
                typed.graph_id,
                typed.vertex_id,
                typed.shard_sequence,
                typed.graph_generation
            ),
            (graph.parse()?, id, sequence.parse()?, 0)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_remote_point_reads_check_epoch_and_report_deadlines() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let f = Fixture::new().await;
    let gateway = f.gateway().await;
    let (meta, data, _) = populate_partition(&f.cluster, 1, 1, 201, vec![Vertex::new(0)]).await?;
    let bind = "127.0.0.1:0".parse()?;
    let metadata_group = meta.group_id();
    let data_group = data.group_id();
    let meta_service = crate::remote::GraphService::start_managed(
        &meta,
        bind,
        metadata_group,
        metadata_group,
        Duration::from_millis(250),
    )
    .await?;
    let data_service =
        crate::remote::GraphService::start_managed(&data, bind, data_group, data_group, BUDGET)
            .await?;
    let directory = GraphDirectory::new(vec![remote_entry(
        1,
        metadata_group,
        meta_service.local_addr(),
        data_group,
        data_service.local_addr(),
    )?])?;
    let grpc = gateway
        .bind_grpc_with_graph_directory(bind, BUDGET, Arc::new(directory))
        .await?;
    let mut client =
        DirectoryServiceClient::connect(format!("http://{}", grpc.local_addr())).await?;
    let request = |timeout_millis| DirectoryVertexRequest {
        graph_id: 1,
        vertex_id: Some(0),
        timeout_millis,
        expected_graph_generation: None,
        include_graph_generation: false,
    };
    let mut checks = Vec::new();
    for (id, expected) in [(0, Some(0)), (1, None)] {
        let before = data_service.metadata_requests();
        let result = client
            .get_vertex(DirectoryVertexRequest {
                vertex_id: Some(id),
                ..request(4000)
            })
            .await?
            .into_inner();
        assert_eq!(
            (result.graph_id, result.vertex_id, result.shard_sequence),
            (1, id, 1)
        );
        assert_eq!(result.vertex.map(|v| v.id), expected);
        checks.push(data_service.metadata_requests() - before);
    }
    assert_eq!(
        checks,
        [1, 1],
        "data-node metadata RPCs for a hit and a miss"
    );
    // Holding the metadata state prevents the snapshot read from completing.
    // First the storage node's own budget expires, then the caller's shorter one.
    let paused = meta.state_machine.pause_state().await;
    for budget in [4000, 40] {
        // The 4 s request must receive the storage error before its own timer fires.
        let error =
            tokio::time::timeout(Duration::from_secs(2), client.get_vertex(request(budget)))
                .await?
                .unwrap_err();
        assert_eq!(
            (error.code(), decode_grpc_error_detail(&error)?.reason),
            (Code::DeadlineExceeded, Reason::QueryDeadline as i32)
        );
    }
    drop(paused);
    assert!(client
        .get_vertex(request(4000))
        .await?
        .into_inner()
        .vertex
        .is_some());
    grpc.shutdown().await;
    data_service.shutdown().await;
    meta_service.shutdown().await;
    gateway.shutdown().await;
    for node in [meta, data] {
        f.cluster.in_group(node.group_id()).shutdown(&node).await;
    }
    f.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_directory_rejects_a_live_wrong_group_until_the_binding_is_corrected(
) -> anyhow::Result<()> {
    use crate::remote::GraphService;

    const DATA_SHARD: u64 = 200;

    let _gate = TEST_GATE.lock().await;
    let f = Fixture::new().await;
    let gateway = f.gateway().await;
    let bind = "127.0.0.1:0".parse()?;
    let mut groups = Vec::new();
    for (graph, label) in [(1, "first"), (2, "second")] {
        let mut row = Vertex::new(0);
        row.labels.push(label.into());
        let (meta, data, _) =
            populate_partition(&f.cluster, graph, 1, DATA_SHARD, vec![row]).await?;
        let catalog =
            GraphService::start_managed(&meta, bind, meta.group_id(), meta.group_id(), BUDGET)
                .await?;
        let storage =
            GraphService::start_managed(&data, bind, data.group_id(), DATA_SHARD, BUDGET).await?;
        groups.push((meta, data, catalog, storage));
    }
    let entry = |index: usize, endpoint| {
        let (meta, data, catalog, _) = &groups[index];
        remote_entry(
            index as u64 + 1,
            meta.group_id(),
            catalog.local_addr(),
            data.group_id(),
            endpoint,
        )
    };
    let first = groups[0].3.local_addr();
    let second = groups[1].3.local_addr();
    let request = |graph_id| DirectoryVertexRequest {
        graph_id,
        vertex_id: Some(0),
        timeout_millis: 5000,
        expected_graph_generation: None,
        include_graph_generation: false,
    };
    // Only graph 1's configured endpoint changes on the second bind. Both
    // live replicas match on node, shard, epoch, sequence and vertex ID.
    for (endpoint, corrected) in [(second, false), (first, true)] {
        let directory = GraphDirectory::new(vec![entry(0, endpoint)?, entry(1, second)?])?;
        let grpc = gateway
            .bind_grpc_with_graph_directory(bind, BUDGET, Arc::new(directory))
            .await?;
        let mut client =
            DirectoryServiceClient::connect(format!("http://{}", grpc.local_addr())).await?;
        for (graph, label) in [(2, "second"), (1, "first")] {
            let response = client.get_vertex(request(graph)).await;
            if graph == 1 && !corrected {
                let err = response.unwrap_err();
                assert_eq!(
                    (err.code(), decode_grpc_error_detail(&err)?.reason),
                    (Code::Unavailable, Reason::QueryUnavailable as i32)
                );
            } else {
                let hit = response?.into_inner();
                assert_eq!(
                    (hit.graph_id, hit.vertex_id, hit.shard_sequence),
                    (graph, 0, 1)
                );
                let record = hit.vertex.expect("expected the graph-specific row");
                assert_eq!(record.id, 0);
                assert_eq!(record.labels, [label]);
            }
        }
        grpc.shutdown().await;
    }
    for (meta, data, catalog, storage) in groups {
        storage.shutdown().await;
        catalog.shutdown().await;
        for node in [meta, data] {
            f.cluster.in_group(node.group_id()).shutdown(&node).await;
        }
    }
    gateway.shutdown().await;
    f.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires VELAGRAPH_GO_INTEROP_BIN; mandatory in Go interoperability CI"]
async fn go_client_against_directory_service() -> anyhow::Result<()> {
    let binary = std::env::var("VELAGRAPH_GO_INTEROP_BIN")?;
    let _gate = TEST_GATE.lock().await;
    let f = Fixture::new().await;
    let gateway = f.gateway().await;
    let mut zero = Vertex::new(0);
    zero.labels.push("GoDirectory".into());
    let (meta, data, route) = populate_partition(&f.cluster, 1, 1, 201, vec![zero]).await?;
    let directory = GraphDirectory::new(vec![(
        GraphId(1.try_into()?),
        VertexPartitionsV1::new(1)?,
        route,
    )])?;
    let grpc = gateway
        .bind_grpc_with_graph_directory("127.0.0.1:0".parse()?, BUDGET, Arc::new(directory))
        .await?;
    let endpoint = grpc.local_addr().to_string();
    let status = tokio::task::spawn_blocking(move || {
        std::process::Command::new(binary)
            .args(["-directory-endpoint", &endpoint])
            .status()
    })
    .await??;
    grpc.shutdown().await;
    gateway.shutdown().await;
    for node in [meta, data] {
        f.cluster.in_group(node.group_id()).shutdown(&node).await;
    }
    f.stop().await;
    anyhow::ensure!(status.success(), "Go directory client exited with {status}");
    Ok(())
}

#[path = "managed_gateway_directory_refresh_tests.rs"]
mod refresh;

#[path = "managed_gateway_directory_floor_tests.rs"]
mod floor;

#[cfg(feature = "projection-restore")]
#[path = "managed_gateway_projection_process_tests.rs"]
mod projection_process;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_http_and_grpc_reject_stale_generation_even_at_same_sequence(
) -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let fixture = Fixture::new().await;
    let gateway = fixture.gateway().await;
    let graph = GraphId(1.try_into()?);
    let other = GraphId(2.try_into()?);
    let old_generation = GraphGeneration::INITIAL;
    let rebuilt_generation = GraphGeneration(u64::MAX.try_into()?);
    let layout = VertexPartitionsV1::new(1)?;
    let mut nodes = Vec::new();
    let mut routes = Vec::new();
    for (groups, label) in [(1, "original"), (2, "neighbor"), (3, "rebuilt")] {
        let mut vertex = Vertex::new(0);
        vertex.labels.push(label.into());
        let (meta, data, route) =
            populate_partition(&fixture.cluster, groups, 1, 50 + groups, vec![vertex]).await?;
        nodes.push((meta, data));
        routes.push(route);
    }
    let build = |a: usize, generation| {
        GraphDirectory::with_generations(vec![
            (
                graph,
                GraphRoute {
                    generation,
                    layout,
                    resolver: routes[a].clone(),
                },
            ),
            (
                other,
                GraphRoute {
                    generation: old_generation,
                    layout,
                    resolver: routes[1].clone(),
                },
            ),
        ])
        .map(Arc::new)
    };
    let old = build(0, old_generation)?;
    let rebuilt = build(2, rebuilt_generation)?;
    let reader = old.clone();
    let pinned = run_blocking(move || reader.read_view_for_vertex(graph, 0, BUDGET)).await??;
    let bind = "127.0.0.1:0".parse()?;
    let old_http = gateway
        .bind_http_with_graph_directory(bind, BUDGET, old.clone())
        .await?;
    let old_grpc = gateway
        .bind_grpc_with_graph_directory(bind, BUDGET, old)
        .await?;
    let new_http = gateway
        .bind_http_with_graph_directory(bind, BUDGET, rebuilt.clone())
        .await?;
    let new_grpc = gateway
        .bind_grpc_with_graph_directory(bind, BUDGET, rebuilt)
        .await?;
    let mut first =
        DirectoryServiceClient::connect(format!("http://{}", old_grpc.local_addr())).await?;
    let mut next =
        DirectoryServiceClient::connect(format!("http://{}", new_grpc.local_addr())).await?;
    let request = |graph, vertex, expected| DirectoryVertexRequest {
        graph_id: graph,
        vertex_id: Some(vertex),
        timeout_millis: 5000,
        expected_graph_generation: expected,
        include_graph_generation: false,
    };
    let point = |graph: u64, vertex: u64, expected: Option<u64>| {
        let mut value = json!({"graph_id": graph.to_string(), "vertex_id": vertex.to_string()});
        if let Some(expected) = expected {
            value["expected_graph_generation"] = json!(expected.to_string());
        }
        value
    };
    let before = first.get_vertex(request(1, 0, Some(1))).await?.into_inner();
    let after = next
        .get_vertex(request(1, 0, Some(u64::MAX)))
        .await?
        .into_inner();
    assert_eq!(
        (before.graph_id, before.vertex_id, before.shard_sequence),
        (after.graph_id, after.vertex_id, after.shard_sequence)
    );
    assert_eq!(
        (before.graph_generation, after.graph_generation),
        (1, u64::MAX)
    );
    assert_eq!(before.vertex.unwrap().labels, ["original"]);
    assert_eq!(after.vertex.unwrap().labels, ["rebuilt"]);
    for (http, grpc, generation, label) in [
        (&old_http, &mut first, 1, "original"),
        (&new_http, &mut next, u64::MAX, "rebuilt"),
    ] {
        let (status, response) =
            http_post(http.local_addr(), PATH, point(1, 0, Some(generation))).await;
        assert_eq!(status, 200);
        assert_eq!(
            response["result"]["graph_generation"],
            generation.to_string()
        );
        assert_eq!(response["result"]["shard_sequence"], "1");
        assert_eq!(response["result"]["vertex"]["labels"], json!([label]));
        let mut discover = point(1, 8, None);
        discover["include_graph_generation"] = json!(true);
        let (status, miss) = http_post(http.local_addr(), PATH, discover).await;
        assert_eq!(status, 200);
        assert_eq!(miss["result"]["graph_generation"], generation.to_string());
        assert!(miss["result"]["vertex"].is_null());
        let absent = grpc
            .get_vertex(DirectoryVertexRequest {
                include_graph_generation: true,
                ..request(1, 8, None)
            })
            .await?
            .into_inner();
        assert_eq!(absent.graph_generation, generation);
        assert!(absent.vertex.is_none());
        let untouched = grpc.get_vertex(request(2, 0, Some(1))).await?.into_inner();
        assert_eq!(
            (untouched.graph_generation, untouched.shard_sequence),
            (1, 1)
        );
        assert_eq!(untouched.vertex.unwrap().labels, ["neighbor"]);
        let (status, neighbor) = http_post(http.local_addr(), PATH, point(2, 0, Some(1))).await;
        assert_eq!(status, 200);
        assert_eq!(neighbor["result"]["graph_generation"], "1");
        assert_eq!(neighbor["result"]["vertex"]["labels"], json!(["neighbor"]));
    }
    let old_read = run_blocking(move || pinned.get_vertex(0)).await??;
    assert_eq!(old_read.unwrap().labels, ["original"]);

    // Before and after stopping the rebuilt catalog, generation mismatch is
    // the same typed error, not a storage error, miss, or fallback to either graph.
    for offline in [false, true] {
        if offline {
            let node = &nodes[2].0;
            fixture
                .cluster
                .in_group(node.group_id())
                .shutdown(node)
                .await;
        }
        let addr = new_http.local_addr();
        for (input, code, reason) in [
            (point(1, 0, Some(1)), 409, "identity_mismatch"),
            (point(3, 0, Some(1)), 404, "unknown_graph"),
            (point(1, 0, Some(0)), 400, "invalid_argument"),
            (
                json!({"graph_id":"1","vertex_id":"0","expected_graph_generation":null}),
                400,
                "invalid_argument",
            ),
            (
                json!({"graph_id":"1","vertex_id":"0","expected_graph_generation":1}),
                400,
                "invalid_argument",
            ),
            (
                json!({"graph_id":"1","vertex_id":"0","expected_graph_generation":"01"}),
                400,
                "invalid_argument",
            ),
        ] {
            let (status, error) = http_post(addr, PATH, input).await;
            assert_eq!(
                (status, error["error"]["code"].as_str()),
                (code, Some(reason))
            );
            assert!(error.get("result").is_none());
        }
        for (input, code, reason) in [
            (
                request(1, 0, Some(1)),
                Code::FailedPrecondition,
                Reason::IdentityMismatch,
            ),
            (request(3, 0, Some(1)), Code::NotFound, Reason::UnknownGraph),
            (
                request(1, 0, Some(0)),
                Code::InvalidArgument,
                Reason::InvalidArgument,
            ),
        ] {
            let error = next.get_vertex(input).await.unwrap_err();
            assert_eq!(
                (error.code(), decode_grpc_error_detail(&error)?.reason),
                (code, reason as i32)
            );
        }
    }
    assert_eq!(
        http_post(new_http.local_addr(), PATH, point(1, 0, Some(u64::MAX)))
            .await
            .0,
        503
    );
    assert_eq!(
        next.get_vertex(request(1, 0, Some(u64::MAX)))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    let healthy = next.get_vertex(request(2, 0, Some(1))).await?.into_inner();
    assert_eq!(healthy.vertex.unwrap().labels, ["neighbor"]);
    let legacy = first.get_vertex(request(1, 0, None)).await?.into_inner();
    assert_eq!(legacy.graph_generation, 0);
    let (_, legacy_http) = http_post(old_http.local_addr(), PATH, point(1, 0, None)).await;
    assert!(legacy_http["result"].get("graph_generation").is_none());
    drop((first, next));
    old_grpc.shutdown().await;
    new_grpc.shutdown().await;
    old_http.shutdown().await;
    new_http.shutdown().await;
    gateway.shutdown().await;
    for (i, (meta, data)) in nodes.into_iter().enumerate() {
        if i != 2 {
            fixture
                .cluster
                .in_group(meta.group_id())
                .shutdown(&meta)
                .await;
        }
        fixture
            .cluster
            .in_group(data.group_id())
            .shutdown(&data)
            .await;
    }
    fixture.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unchanged_graph_accepts_its_pending_create_after_peer_generation_change(
) -> anyhow::Result<()> {
    use crate::routing::{
        directory::{GraphGeneration, GraphRoute},
        RouteError,
    };

    fn vertex(id: u64, label: &str) -> Vertex {
        let mut v = Vertex::new(id);
        v.labels.push(label.into());
        v
    }

    async fn point(
        client: &mut DirectoryServiceClient<tonic::transport::Channel>,
        graph: GraphId,
        id: u64,
        seq: u64,
        label: Option<&str>,
    ) -> anyhow::Result<()> {
        let response = client
            .get_vertex(DirectoryVertexRequest {
                graph_id: graph.0.get(),
                vertex_id: Some(id),
                timeout_millis: 5000,
                expected_graph_generation: None,
                include_graph_generation: false,
            })
            .await?
            .into_inner();
        assert_eq!(
            (
                response.graph_id,
                response.vertex_id,
                response.shard_sequence
            ),
            (graph.0.get(), id, seq)
        );
        assert_eq!(
            response.vertex,
            label.map(|label| public_proto::Vertex {
                id,
                labels: vec![label.into()],
                properties: vec![],
            })
        );
        Ok(())
    }

    let _gate = TEST_GATE.lock().await;
    let f = Fixture::new().await;
    let gw = f.gateway().await;
    let bind = "127.0.0.1:0".parse()?;
    let (a, b) = (GraphId(1.try_into()?), GraphId(2.try_into()?));
    let layout = VertexPartitionsV1::new(1)?;
    let (am, ad, first) = populate_partition(&f.cluster, 1, 1, 201, vec![vertex(0, "a1")]).await?;
    let (bm, bd, second) = populate_partition(&f.cluster, 2, 1, 202, vec![vertex(0, "b")]).await?;
    let (sm, sd, shadow) = populate_partition(&f.cluster, 3, 1, 203, vec![vertex(0, "a2")]).await?;
    let old = Arc::new(GraphDirectory::new(vec![
        (a, layout, first),
        (b, layout, second.clone()),
    ])?);
    let listener = gw
        .bind_grpc_with_graph_directory(bind, BUDGET, old.clone())
        .await?;
    let mut client =
        DirectoryServiceClient::connect(format!("http://{}", listener.local_addr())).await?;
    point(&mut client, a, 0, 1, Some("a1")).await?;
    point(&mut client, b, 0, 1, Some("b")).await?;
    let rid = [7; 16];
    let (old_a, pending_b) = run_blocking(move || -> anyhow::Result<_> {
        Ok((
            old.prepare_create_vertex(a, &vertex(7, "old_a"), rid, BUDGET)?,
            old.prepare_create_vertex(b, &vertex(7, "pending_b"), rid, BUDGET)?,
        ))
    })
    .await??;
    point(&mut client, b, 7, 1, None).await?;
    drop(client);
    listener.shutdown().await;

    // The host explicitly rebinds its static directory. Only A changes generation.
    let active = Arc::new(GraphDirectory::with_generations(vec![
        (
            a,
            GraphRoute {
                generation: GraphGeneration(2.try_into()?),
                layout,
                resolver: shadow,
            },
        ),
        (
            b,
            GraphRoute {
                generation: GraphGeneration::INITIAL,
                layout,
                resolver: second,
            },
        ),
    ])?);
    let listener = gw
        .bind_grpc_with_graph_directory(bind, BUDGET, active.clone())
        .await?;
    let mut client =
        DirectoryServiceClient::connect(format!("http://{}", listener.local_addr())).await?;
    point(&mut client, a, 0, 1, Some("a2")).await?;
    point(&mut client, b, 0, 1, Some("b")).await?;
    let writes = active.clone();
    run_blocking(move || -> anyhow::Result<()> {
        assert!(matches!(
            writes.commit_create_vertex(a, &old_a, BUDGET),
            Err(RouteError::PlacementMismatch)
        ));
        let new_a = writes.prepare_create_vertex(a, &vertex(7, "new_a"), rid, BUDGET)?;
        writes.commit_create_vertex(a, &new_a, BUDGET)?;
        Ok(())
    })
    .await??;
    point(&mut client, a, 7, 2, Some("new_a")).await?;
    point(&mut client, b, 7, 1, None).await?;
    // First delivery and duplicate use the exact preparation made on B before the rebind.
    for _ in 0..2 {
        let writes = active.clone();
        let request = pending_b.clone();
        run_blocking(move || writes.commit_create_vertex(b, &request, BUDGET)).await??;
        point(&mut client, b, 7, 2, Some("pending_b")).await?;
        point(&mut client, a, 7, 2, Some("new_a")).await?;
    }
    listener.shutdown().await;
    gw.shutdown().await;
    for node in [am, ad, bm, bd, sm, sd] {
        f.cluster.in_group(node.group_id()).shutdown(&node).await;
    }
    f.stop().await;
    Ok(())
}
