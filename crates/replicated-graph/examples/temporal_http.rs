//! Loopback-only public HTTP example for the standalone temporal store.
//! One fresh database per run. No managed listener or Raft protocol changes.
#[path = "temporal_http/send.rs"]
mod send;
#[path = "temporal_http/watch.rs"]
mod watch;
use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    routing::post,
    Router,
};
use send::{Connection, TimedListener, Trace};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, Write},
    path::PathBuf,
    sync::Arc,
    time::Instant,
};
use tokio::sync::Semaphore;
use velagraph::{
    temporal_reference::{Interval, Key},
    temporal_store::{
        BoundedWalk, CommitTiming, NeighborRow, NeighborhoodQuery, TemporalMutation, TemporalStore,
        TemporalStoreError,
    },
    Edge, Error, ExecutionControl, TraversalDirection, Value, Vertex, GREMLIN_DEADLINE,
};

type Reply = Result<(HeaderMap, Vec<u8>), StatusCode>;
type TimedReply = Result<(HeaderMap, Vec<u8>, u64, u64), StatusCode>;

#[derive(Clone)]
struct Service {
    db: Arc<TemporalStore>,
    workers: Arc<Semaphore>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Valid {
    from: i64,
    to: Option<i64>,
}
impl From<Valid> for Interval {
    fn from(v: Valid) -> Self {
        Self {
            from: v.from,
            to: v.to,
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Mutation {
    PutVertex { valid: Valid, vertex: Vertex },
    PutEdge { valid: Valid, edge: Edge },
    DeleteVertex { valid: Valid, id: u64 },
    DeleteEdge { valid: Valid, id: u64 },
}

impl From<Mutation> for TemporalMutation {
    fn from(m: Mutation) -> Self {
        match m {
            Mutation::PutVertex { valid, vertex } => Self::Vertex {
                valid: valid.into(),
                vertex,
            },
            Mutation::PutEdge { valid, edge } => Self::Edge {
                valid: valid.into(),
                edge,
            },
            Mutation::DeleteVertex { valid, id } => Self::Absent {
                valid: valid.into(),
                key: Key::Vertex(id),
            },
            Mutation::DeleteEdge { valid, id } => Self::Absent {
                valid: valid.into(),
                key: Key::Edge(id),
            },
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    expected_version: u64,
    mutations: Vec<Mutation>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Filter {
    key: String,
    value: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    request_id: u64,
    version: Option<u64>,
    valid_time: i64,
    starts: Vec<u64>,
    direction: String,
    edge_label: Option<String>,
    min_hops: u8,
    max_hops: u8,
    keys: Vec<String>,
    filter: Option<Filter>,
}

#[derive(Serialize)]
struct ReadResult {
    request_id: u64,
    version: u64,
    valid_time: i64,
    rust_ns: u64,
    rows: Vec<NeighborRow>,
}

// Stop serialization at the wire cap, even for heavily escaped strings.
struct Body(Vec<u8>);
impl Write for Body {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > 8 * 1024 * 1024 - self.0.len() {
            return Err(io::Error::other("response limit"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn reply(result: impl Serialize, parse_ns: u64) -> TimedReply {
    let serialize = Instant::now();
    let mut body = Body(Vec::new());
    serde_json::to_writer(&mut body, &result).map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    let serialize_ns = serialize.elapsed().as_nanos() as u64;
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Ok((headers, body.0, parse_ns, serialize_ns))
}

fn status(e: TemporalStoreError) -> StatusCode {
    match e {
        TemporalStoreError::Graph(Error::TransactionConflict) => StatusCode::CONFLICT,
        TemporalStoreError::Graph(Error::ExecutionDeadlineExceeded) => StatusCode::GATEWAY_TIMEOUT,
        TemporalStoreError::Storage(_)
        | TemporalStoreError::Corrupt
        | TemporalStoreError::IncompatibleStore
        | TemporalStoreError::Node(_) => StatusCode::INTERNAL_SERVER_ERROR,
        _ => StatusCode::UNPROCESSABLE_ENTITY,
    }
}

// All times are measured by the blocking thread doing the work. Never
// subtract clocks across an await, or attribute I/O wait to CPU execution.
fn cpu_header(headers: &mut HeaderMap, token: u64, start: Option<u64>, end: Option<u64>) {
    if let Some(delta) = start.zip(end).and_then(|(a, b)| b.checked_sub(a)) {
        headers.insert(
            "x-velagraph-cpu-ns",
            format!("{token},{delta}").parse().unwrap(),
        );
    }
}

fn commit_header(headers: &mut HeaderMap, token: u64, t: CommitTiming) {
    use std::fmt::Write as _;
    let mut text = token.to_string();
    for ns in t.wall_ns {
        write!(text, ",{ns}").unwrap();
    }
    for i in 0..6 {
        let cpu = t.cpu_ns.map_or(-1, |v| i128::from(v[i]));
        write!(text, ",{cpu}").unwrap();
    }
    let wal = t.wal_sync_ns.map_or(-1, i128::from);
    write!(text, ",{wal},{}", t.index_lock_ns).unwrap();
    headers.insert("x-velagraph-commit-stages-ns", text.parse().unwrap());
    if let Some(metrics) = t.rocks {
        let mut rocks = token.to_string();
        for n in metrics {
            write!(rocks, ",{n}").unwrap();
        }
        headers.insert("x-velagraph-rocks-ns", rocks.parse().unwrap());
    }
}

fn cpu_start(token: u64) -> Option<u64> {
    #[cfg(not(test))]
    use velagraph::temporal_store::thread_cpu_ns;
    // Both endpoints sample twice on the same blocking thread. A deterministic
    // clock lets the loopback test require an exact header even in a sandbox.
    // The store uses its own thread clock for individual commit stages.
    #[cfg(test)]
    let thread_cpu_ns = || {
        thread_local! {
            static TICK: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
        }
        TICK.with(|tick| Some(tick.replace(tick.get() + 1)))
    };
    (token != 0).then(thread_cpu_ns).flatten()
}

fn commit(db: &TemporalStore, bytes: &[u8], control: &ExecutionControl, token: u64) -> TimedReply {
    let entered = Instant::now();
    let batch: Batch = serde_json::from_slice(bytes).map_err(|_| StatusCode::BAD_REQUEST)?;
    let mutations: Vec<_> = batch.mutations.into_iter().map(Into::into).collect();
    let registration = watch::enter(token);
    let cpu = cpu_start(token);
    let start = Instant::now();
    let (version, stages) = if token != 0 {
        let (v, t) = db
            .commit_profiled_with_control(batch.expected_version, &mutations, control)
            .map_err(status)?;
        (v, Some(t))
    } else {
        (
            db.commit_with_control(batch.expected_version, &mutations, control)
                .map_err(status)?,
            None,
        )
    };
    let elapsed = start.elapsed().as_nanos() as u64;
    let end = cpu_start(token);
    drop(registration);
    // Headers preserve the strict JSON contract for existing clients.
    let parse_ns = start.duration_since(entered).as_nanos() as u64;
    let (mut headers, body, parse, serialize) =
        reply(serde_json::json!({"version": version}), parse_ns)?;
    headers.insert("x-velagraph-commit-ns", elapsed.into());
    if let Some(t) = stages {
        cpu_header(&mut headers, token, cpu, end);
        commit_header(&mut headers, token, t);
    }
    Ok((headers, body, parse, serialize))
}

fn read(db: &TemporalStore, bytes: &[u8], control: &ExecutionControl, token: u64) -> TimedReply {
    let entered = Instant::now();
    let req: Read = serde_json::from_slice(bytes).map_err(|_| StatusCode::BAD_REQUEST)?;
    let direction = match req.direction.as_str() {
        "out" => TraversalDirection::Out,
        "in" => TraversalDirection::In,
        "both" => TraversalDirection::Both,
        _ => return Err(StatusCode::BAD_REQUEST),
    };
    let keys: Vec<_> = req.keys.iter().map(String::as_str).collect();
    let query = NeighborhoodQuery {
        walk: BoundedWalk {
            starts: &req.starts,
            direction,
            edge_label: req.edge_label.as_deref(),
            min_hops: req.min_hops,
            max_hops: req.max_hops,
        },
        keys: &keys,
        filter: req.filter.as_ref().map(|f| (f.key.as_str(), &f.value)),
    };
    // Exactly one snapshot and one complete traversal. No serialization in this interval.
    let cpu = cpu_start(token);
    let start = Instant::now();
    let view = db.view(req.version, req.valid_time).map_err(status)?;
    let rows = view
        .neighborhood(query, control, Default::default())
        .map_err(|e| match e {
            Error::ExecutionDeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
            Error::TemporalStore(e) => status(*e),
            Error::RocksDb(_) | Error::CorruptData(_) => StatusCode::INTERNAL_SERVER_ERROR,
            _ => StatusCode::UNPROCESSABLE_ENTITY,
        })?;
    let rust_ns = start.elapsed().as_nanos() as u64;
    let end = cpu_start(token);
    let mut result = reply(
        ReadResult {
            request_id: req.request_id,
            version: view.version(),
            valid_time: view.valid_time(),
            rust_ns,
            rows,
        },
        start.duration_since(entered).as_nanos() as u64,
    )?;
    cpu_header(&mut result.0, token, cpu, end);
    Ok(result)
}

async fn execute(
    service: Service,
    trace: Trace,
    body: Bytes,
    op: fn(&TemporalStore, &[u8], &ExecutionControl, u64) -> TimedReply,
) -> Reply {
    let permit = service
        .workers
        .try_acquire_owned()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    let control = ExecutionControl::new(Default::default(), GREMLIN_DEADLINE)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let token = trace.id();
    let queued = Instant::now();
    let (mut headers, body, parse, serialize, finished) = tokio::task::spawn_blocking(move || {
        let dispatch = queued.elapsed().as_nanos() as u64;
        let _permit = permit;
        let (mut headers, body, parse, serialize) = op(&service.db, &body, &control, token)?;
        headers.insert("x-velagraph-dispatch-ns", dispatch.into());
        Ok::<_, StatusCode>((headers, body, parse, serialize, Instant::now()))
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)??;
    let resume = finished.elapsed().as_nanos() as u64;
    trace.ready(&mut headers, body.len(), parse, serialize, resume);
    Ok((headers, body))
}

fn router(service: Service) -> Router {
    Router::new()
        .route(
            "/v1/temporal/read",
            post(|State(s), trace: Trace, b: Bytes| execute(s, trace, b, read)),
        )
        .route(
            "/v1/temporal/commit",
            post(|State(s), trace: Trace, b: Bytes| execute(s, trace, b, commit)),
        )
        .layer(DefaultBodyLimit::max(2 * 1024 * 1024))
        .with_state(service)
}

#[tokio::main(worker_threads = 2)]
async fn main() -> anyhow::Result<()> {
    let dir = PathBuf::from(
        std::env::args_os()
            .nth(1)
            .ok_or_else(|| anyhow::anyhow!("expected a new database path"))?,
    );
    std::fs::create_dir(&dir)?;
    let db = match std::env::args().nth(2).as_deref() {
        None => TemporalStore::open_with_interval_index(dir)?,
        Some("--profile-commits") => TemporalStore::open_profiled_with_interval_index(dir)?,
        Some(_) => anyhow::bail!("expected --profile-commits or no additional arguments"),
    };
    let service = Service {
        db: Arc::new(db),
        workers: Arc::new(Semaphore::new(64)),
    };
    let app = router(service).into_make_service_with_connect_info::<Connection>();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    println!("http://{}", listener.local_addr()?);
    io::stdout().flush()?;
    match std::env::args().nth(3).as_deref() {
        None => (),
        Some("--watch-stalls") => watch::start()?,
        _ => anyhow::bail!("expected --watch-stalls or no additional arguments"),
    }
    axum::serve(TimedListener(listener), app).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cpu_headers_distinguish_zero_from_missing_and_regressing_clocks() {
        let mut headers = HeaderMap::new();
        for (start, end) in [(None, Some(9)), (Some(9), None), (Some(9), Some(8))] {
            cpu_header(&mut headers, 5, start, end);
            assert!(!headers.contains_key("x-velagraph-cpu-ns"));
        }
        cpu_header(&mut headers, 5, Some(9), Some(9));
        assert_eq!(headers["x-velagraph-cpu-ns"], "5,0");
        cpu_header(&mut headers, 7, Some(9), Some(20));
        assert_eq!(headers["x-velagraph-cpu-ns"], "7,11");

        let mut t = CommitTiming::default();
        commit_header(&mut headers, 7, t);
        assert_eq!(
            headers["x-velagraph-commit-stages-ns"],
            "7,0,0,0,0,0,0,-1,-1,-1,-1,-1,-1,-1,0"
        );
        t.cpu_ns = Some([0, 1, 2, 3, 4, 5]);
        commit_header(&mut headers, 7, t);
        assert_eq!(
            headers["x-velagraph-commit-stages-ns"],
            "7,0,0,0,0,0,0,0,1,2,3,4,5,-1,0"
        );
    }

    #[test]
    fn rocks_header_matches_token_and_preserves_raw_counter_order() {
        let mut headers = HeaderMap::new();
        let mut t = CommitTiming::default();
        commit_header(&mut headers, 9, t);
        assert!(!headers.contains_key("x-velagraph-rocks-ns"));
        t.rocks = Some(std::array::from_fn(|i| i as u64));
        commit_header(&mut headers, 9, t);
        assert_eq!(
            headers["x-velagraph-rocks-ns"],
            "9,0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17"
        );
    }

    #[test]
    fn wire_pairs_timing_and_identity_with_exact_snapshot_and_missing_cells() {
        let dir = tempfile::tempdir().unwrap();
        let db = TemporalStore::open(dir.path()).unwrap();
        let control = ExecutionControl::new(Default::default(), GREMLIN_DEADLINE).unwrap();
        let data = json!({"expected_version":0,"mutations":[
            {"op":"put_vertex","valid":{"from":1},"vertex":{"id":7,"labels":[],"properties":{"k":"Null"}}}
        ]}).to_string();
        let (headers, body, ..) = commit(&db, data.as_bytes(), &control, 0).unwrap();
        assert_eq!(body, br#"{"version":1}"#);
        assert!(headers["x-velagraph-commit-ns"]
            .to_str()
            .unwrap()
            .parse::<u64>()
            .is_ok());
        assert_eq!(
            commit(&db, data.as_bytes(), &control, 0).unwrap_err(),
            StatusCode::CONFLICT
        );
        let delete = json!({"expected_version":1,"mutations":[
            {"op":"delete_vertex","id":7,"valid":{"from":2}}
        ]})
        .to_string();
        commit(&db, delete.as_bytes(), &control, 0).unwrap();
        let mut request = json!({"request_id":98,"version":1,"valid_time":2,"starts":[7],
            "direction":"in","min_hops":0,"max_hops":0,"keys":["k","absent"]});
        let execute = |q: &serde_json::Value| {
            let (_, wire, ..) = read(&db, q.to_string().as_bytes(), &control, 0).unwrap();
            serde_json::from_slice::<serde_json::Value>(&wire).unwrap()
        };
        let result = execute(&request);
        assert_eq!(result["request_id"], 98);
        assert_eq!(result["version"], 1);
        assert_eq!(result["valid_time"], 2);
        assert!(result["rust_ns"].is_u64());
        assert_eq!(
            result["rows"],
            json!([{"id":7,"depth":0,"start_index":0,"values":["Null",null]}])
        );
        request["version"] = json!(null);
        assert_eq!(execute(&request)["rows"], json!([]));
        request["version"] = json!(3);
        assert_eq!(
            read(&db, request.to_string().as_bytes(), &control, 0).unwrap_err(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }
}
