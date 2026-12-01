//! Graph-qualified HTTP reads against two separately populated D3 catalogs.
use super::*;
use crate::{
    catalog::{Catalog, Placement},
    routing::{
        directory::{GraphDirectory, GraphId, VertexPartitionsV1},
        RouteResolver,
    },
    run_blocking,
};
use serde_json::json;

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
async fn http_graph_directory_selects_exact_graph_and_fails_closed() -> anyhow::Result<()> {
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
        .bind_http_with_graph_directory(bind, BUDGET, directory)
        .await?;
    let point = |graph_id: &str, id: u64| json!({"graph_id":graph_id,"vertex_id":id.to_string()});
    let addr = http.local_addr();
    for (graph, label, sequence) in [("1", "first", "2"), ("2", "second", "1")] {
        let (status, body) = http_post(addr, PATH, point(graph, id)).await;
        assert_eq!(status, 200);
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
    // Losing one graph's data leader must not route the request to its healthy neighbor.
    let lost = nodes.pop().unwrap();
    f.cluster.in_group(lost.group_id()).shutdown(&lost).await;
    assert_eq!(http_post(addr, PATH, point("2", id)).await.0, 503);
    assert_eq!(
        http_post(addr, PATH, point("1", id)).await.1["result"]["vertex"]["labels"],
        json!(["first"])
    );
    http.shutdown().await;
    plain.shutdown().await;
    g.shutdown().await;
    for node in nodes {
        f.cluster.in_group(node.group_id()).shutdown(&node).await;
    }
    f.stop().await;
    Ok(())
}
