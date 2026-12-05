//! Test-only consumer for the two-row transactions in probe_innodb_snapshot.py.
#[path = "innodb_replay_probe/projection.rs"]
mod projection;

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

fn advances(cut: &(String, u64), end: &(String, u64)) -> bool {
    fn number(filename: &str) -> Option<u32> {
        let digits = filename.strip_prefix("probe-bin.")?;
        if digits.len() != 6 || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        digits.parse().ok()
    }
    let (Some(old), Some(new)) = (number(&cut.0), number(&end.0)) else {
        return false;
    };
    cut.1 >= 4 && end.1 > 4 && ((old == new && end.1 > cut.1) || new == old + 1)
}

// In this isolated source the server and domain stay fixed and there are no
// intervening transactions. Every new GTID must immediately follow the last.
fn follows(previous: &Delivery, next: &Delivery) -> bool {
    fn split(gtid: &str) -> Option<(&str, u64)> {
        let (stream, sequence) = gtid.rsplit_once('-')?;
        Some((stream, sequence.parse().ok()?))
    }
    matches!((split(&previous.gtid), split(&next.gtid)),
        (Some((a, p)), Some((b, n))) if a == b && p.checked_add(1) == Some(n))
        && previous.end == next.cut
}

// Vertex zero is reserved for a receipt in this isolated two-account graph.
fn apply(graph: &GraphEngine, root: &Path, delivery: Delivery, crash: bool) -> Result<()> {
    let cursor: (String, u64) = serde_json::from_reader(fs::File::open(root.join("cursor.json"))?)?;
    if cursor != delivery.cut || !advances(&delivery.cut, &delivery.end) {
        return Err("discontinuous delivery".into());
    }
    let canonical = Value::Text(serde_json::to_string(&delivery)?);
    let mut tx = graph.begin()?;
    let previous = tx.get_vertex(0)?;
    let duplicate = match &previous {
        None => false,
        Some(vertex) => match vertex.properties.get("delivery") {
            Some(value) if value == &canonical => true,
            Some(Value::Text(raw)) if follows(&serde_json::from_str(raw)?, &delivery) => false,
            _ => return Err("conflicting or discontinuous delivery".into()),
        },
    };
    if !duplicate {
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
        if previous.is_some() {
            tx.update_vertex(&receipt)?;
        } else {
            tx.create_vertex(&receipt)?;
        }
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
            "usage: innodb_replay_probe seed|inspect|apply|crash-after-commit|projection DIRECTORY"
                .into(),
        );
    }
    let root = Path::new(&args[2]);
    if args[1] == "projection" {
        return projection::run(root);
    }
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
