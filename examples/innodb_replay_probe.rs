//! Test-only consumer for the single two-row transaction in probe_innodb_snapshot.py.
use std::{env, error::Error, fs, io, path::Path};

use serde::{Deserialize, Serialize};
use serde_json::json;
use velagraph::{GraphEngine, GremlinRow, Value, Vertex};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Delivery {
    cut: (String, u64),
    end: (String, u64),
    gtid: String,
    xid: String,
    // Primary key, before image, after image.
    rows: [(u64, i64, i64); 2],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Seed {
    cut: (String, u64),
    rows: [(u64, i64); 2],
}

fn save_cursor(root: &Path, cut: &(String, u64)) -> Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(root)?;
    serde_json::to_writer(&mut temp, cut)?;
    temp.as_file().sync_all()?;
    temp.persist(root.join("cursor.json"))?;
    fs::File::open(root)?.sync_all()?;
    Ok(())
}

fn seed(graph: &GraphEngine, root: &Path, seed: Seed) -> Result<()> {
    let mut tx = graph.begin()?;
    for (expected, (id, amount)) in [1, 2].into_iter().zip(seed.rows) {
        if id != expected {
            return Err("unexpected snapshot key".into());
        }
        let mut vertex = Vertex::new(id);
        vertex
            .properties
            .insert("amount".into(), Value::Integer(amount));
        tx.create_vertex(&vertex)?;
    }
    tx.commit()?;
    save_cursor(root, &seed.cut)
}

// Vertex zero is reserved for a receipt in this isolated two-account graph.
fn apply(graph: &GraphEngine, root: &Path, delivery: Delivery, crash: bool) -> Result<()> {
    let cursor: (String, u64) = serde_json::from_reader(fs::File::open(root.join("cursor.json"))?)?;
    if cursor != delivery.cut || cursor.0 != delivery.end.0 || cursor.1 >= delivery.end.1 {
        return Err("discontinuous delivery".into());
    }
    let canonical = Value::Text(serde_json::to_string(&delivery)?);
    let mut tx = graph.begin()?;
    if let Some(receipt) = tx.get_vertex(0)? {
        if receipt.properties.get("delivery") != Some(&canonical) {
            return Err("conflicting redelivery".into());
        }
    } else {
        for (expected, (id, before, after)) in [1, 2].into_iter().zip(delivery.rows) {
            let mut vertex = tx.get_vertex(id)?.ok_or("missing snapshot row")?;
            if id != expected || vertex.properties.get("amount") != Some(&Value::Integer(before)) {
                return Err("source before image differs from graph".into());
            }
            vertex
                .properties
                .insert("amount".into(), Value::Integer(after));
            tx.update_vertex(&vertex)?;
        }
        let mut receipt = Vertex::new(0);
        receipt.properties.insert("delivery".into(), canonical);
        tx.create_vertex(&receipt)?;
    }
    tx.commit()?;
    if crash {
        // Process exit skips DB destructors and the external cursor update.
        std::process::exit(73);
    }
    save_cursor(root, &delivery.end)
}

fn inspect(graph: &GraphEngine) -> Result<()> {
    let view = graph.read_view();
    let mut rows = Vec::new();
    for id in [1, 2] {
        let result = graph.gremlin(&format!("g.V({id}).values('amount')"))?;
        let [GremlinRow::Value(Value::Integer(amount))] = result.rows.as_slice() else {
            return Err("expected one integer amount per key".into());
        };
        rows.push((id, *amount));
    }
    let receipt: Option<Delivery> = match view.get_vertex(0)? {
        None => None,
        Some(vertex) => match vertex.properties.get("delivery") {
            Some(Value::Text(value)) => Some(serde_json::from_str(value)?),
            _ => return Err("unreadable graph receipt".into()),
        },
    };
    println!(
        "{}",
        json!({"sequence": view.sequence(), "rows": rows, "receipt": receipt})
    );
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().collect();
    if args.len() != 3 {
        return Err(
            "usage: innodb_replay_probe seed|inspect|apply|crash-after-commit DIRECTORY".into(),
        );
    }
    let root = Path::new(&args[2]);
    let graph = GraphEngine::open(root.join("graph"))?;
    match args[1].to_str() {
        Some("seed") => seed(&graph, root, serde_json::from_reader(io::stdin().lock())?),
        Some("inspect") => inspect(&graph),
        Some(mode @ ("apply" | "crash-after-commit")) => apply(
            &graph,
            root,
            serde_json::from_reader(io::stdin().lock())?,
            mode == "crash-after-commit",
        ),
        _ => Err("unknown probe mode".into()),
    }
}
