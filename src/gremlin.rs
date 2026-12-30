//! Standard Gremlin v0 parsing and execution.
//!
//! The text is parsed by [`gremlin_rs`], which is generated from Apache
//! TinkerPop's official `Gremlin.g4` grammar. This module only walks that parse
//! tree and maps the supported subset onto [`GraphEngine`]; it does not define
//! a second grammar or a dialect.
//!
//! The normative subset, semantics, limits, and errors live in
//! `docs/QUERY_SPEC.md`.

#[cfg(test)]
mod ordered_adjacency_tests;
mod walk;
pub use walk::BoundedWalk;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use gremlin_rs::{parse_query, ParseTree};

use crate::error::{Error, Result};
use crate::graph::{Edge, GraphEngine, Vertex};
use crate::query_memory::{self, Accounted, AccountedVec, Budget};
use crate::value::Value;

/// Query-only reads from one stable sequence. Implementations must never mix
/// live reads into a view, silently truncate an internal cap, or collect an
/// unbounded adjacency list. This is not a distributed storage-node contract.
pub(crate) trait QueryReadBackend {
    // A hint for one direction at one vertex. Expansion verifies the order
    // as it goes and falls back to the ordinary map on a repeated or lower ID.
    fn ordered_adjacency(&self) -> bool {
        false
    }
    fn get_vertex(&self, id: u64, budget: &Budget) -> Result<Option<Accounted<Vertex>>>;
    fn get_edge(&self, id: u64, budget: &Budget) -> Result<Option<Accounted<Edge>>>;
    // Optional borrowed reads. Defaults retain the existing owned backend's
    // integrity checks and reservations. References cannot outlive this view;
    // callers must keep full logical record reservations even for a borrow.
    fn query_vertex(&self, id: u64, budget: &Budget) -> Result<Option<Accounted<Cow<'_, Vertex>>>> {
        Ok(self.get_vertex(id, budget)?.map(|v| v.map(Cow::Owned)))
    }
    fn query_edge(&self, id: u64, budget: &Budget) -> Result<Option<Accounted<Cow<'_, Edge>>>> {
        Ok(self.get_edge(id, budget)?.map(|e| e.map(Cow::Owned)))
    }
    fn visit_query_edges<'a>(
        &'a self,
        vertex_id: u64,
        incoming: bool,
        label: Option<&str>,
        check: &mut impl FnMut() -> Result<()>,
        visit: &mut impl FnMut(Accounted<Cow<'a, Edge>>) -> Result<()>,
        budget: &Budget,
    ) -> Result<()> {
        self.visit_adjacent_edges(
            vertex_id,
            incoming,
            label,
            check,
            &mut |edge| visit(edge.map(Cow::Owned)),
            budget,
        )
    }

    fn scan_vertices_checked(
        &self,
        limit: usize,
        check: &mut impl FnMut() -> Result<()>,
        budget: &Budget,
    ) -> Result<(AccountedVec<Accounted<Vertex>>, bool)>;
    fn scan_edges_checked(
        &self,
        limit: usize,
        check: &mut impl FnMut() -> Result<()>,
        budget: &Budget,
    ) -> Result<(AccountedVec<Accounted<Edge>>, bool)>;
    fn visit_adjacent_edges(
        &self,
        vertex_id: u64,
        incoming: bool,
        label: Option<&str>,
        check: &mut impl FnMut() -> Result<()>,
        visit: &mut impl FnMut(Accounted<Edge>) -> Result<()>,
        budget: &Budget,
    ) -> Result<()>;
}

/// Default per-execution logical byte budget; not an allocator or RSS limit.
pub const MAX_GREMLIN_ACCOUNTED_BYTES: usize = 64 * 1024 * 1024;

/// Maximum adjacency steps in one query: `out`/`in`/`both` and, for
/// observed queries, `outE`/`inE`/`bothE` combined.
pub const MAX_GREMLIN_EDGE_STEPS: usize = 3;
/// Maximum iterations of one bounded experimental `repeat`.
/// Ordinary adjacency steps outside the repeat retain their separate three-step cap.
pub const MAX_OBSERVED_GREMLIN_REPEAT_TIMES: usize = 32;
/// Maximum rows materialized before an explicit `limit` is reached.
pub const MAX_GREMLIN_ROWS: usize = 10_000;
/// Default result cap when a query has no explicit `limit`.
pub const DEFAULT_GREMLIN_LIMIT: usize = 100;
/// Maximum explicit `limit(n)`.
pub const MAX_GREMLIN_LIMIT: usize = 1_000;
/// Maximum accepted query text.
pub const MAX_GREMLIN_QUERY_BYTES: usize = 16 * 1024;
/// Maximum raw structural marks (`()[]{},.:;`) before invoking the recursive
/// official parser. Marks inside strings and comments also count, deliberately.
/// This is a conservative resource limit, not a lexer or grammar validation.
pub const MAX_GREMLIN_STRUCTURAL_MARKS: usize = 64;
/// Wall-clock deadline for one query.
pub const GREMLIN_DEADLINE: Duration = Duration::from_secs(5);

// Rule numbers from the generated parser. They are part of the pinned
// `gremlin-rs` 0.1.0 grammar integration, not a replacement grammar.
const RULE_TRAVERSAL_SOURCE: usize = 3;
const RULE_ROOT_TRAVERSAL: usize = 5;
const RULE_SPAWN: usize = 14;
const RULE_SPAWN_E: usize = 17;
const RULE_SPAWN_V: usize = 18;
const RULE_CHAIN: usize = 26;
const RULE_NESTED_TRAVERSAL: usize = 27;
const RULE_METHOD: usize = 29;

const RULE_METHOD_BOTHE: usize = 45;
const RULE_METHOD_BOTHV: usize = 46;
const RULE_METHOD_INE: usize = 88;
const RULE_METHOD_INV: usize = 90;
const RULE_METHOD_OUTE: usize = 118;
const RULE_METHOD_OUTV: usize = 119;
const RULE_METHOD_BOTH: usize = 44;
const RULE_METHOD_COUNT: usize = 59;
const RULE_METHOD_CYCLIC_PATH: usize = 60;
const RULE_METHOD_DEDUP: usize = 63;
const RULE_METHOD_EMIT: usize = 70;
const RULE_METHOD_HAS: usize = 79;
const RULE_METHOD_HAS_LABEL: usize = 82;
const RULE_METHOD_ID: usize = 85;
const RULE_METHOD_IN: usize = 87;
const RULE_METHOD_IS: usize = 93;
const RULE_METHOD_LABEL: usize = 95;
const RULE_METHOD_LIMIT: usize = 97;
const RULE_METHOD_OUT: usize = 117;
const RULE_METHOD_PATH: usize = 121;
const RULE_METHOD_RANGE: usize = 129;
const RULE_METHOD_REPEAT: usize = 131;
const RULE_METHOD_SIMPLE_PATH: usize = 140;
const RULE_METHOD_TIMES: usize = 148;
const RULE_INTEGER_LITERAL: usize = 292;
const RULE_METHOD_VALUE_MAP: usize = 160;
const RULE_METHOD_VALUES: usize = 161;

mod prepared;
pub use prepared::{GremlinBindings, GremlinParameters, PreparedGremlinQuery};

/// Where a traversal starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GremlinStart {
    /// `V()` or `V(ids...)`. An empty vector means all vertices.
    Vertices(Vec<u64>),
    /// `E()` or `E(ids...)`. An empty vector means all edges.
    Edges(Vec<u64>),
}

/// One supported Gremlin step.
#[derive(Debug, Clone, PartialEq)]
pub enum GremlinStep {
    HasLabel(Vec<String>),
    Has { key: String, value: Option<Value> },
    Out(Option<String>),
    In(Option<String>),
    Both(Option<String>),
    Values(String),
    Id,
    Label,
    Limit(usize),
    Path,
    Count,
}

/// A validated Gremlin v0 query.
#[derive(Debug, Clone, PartialEq)]
pub struct GremlinQuery {
    start: GremlinStart,
    steps: Vec<GremlinStep>,
    explicit_limit: bool,
}

/// Additive steps for the experimental observed traversal API.
/// The legacy exhaustive [`GremlinStep`] enum remains unchanged.
#[derive(Debug, Clone, PartialEq)]
pub enum ObservedGremlinStep {
    Existing(GremlinStep),
    /// Element/scalar deduplication; each executor admits its own subset.
    Dedup,
    /// Keep element traversers whose actual object path has no repeated identity.
    SimplePath,
    /// Keep element traversers whose actual object path repeats an identity.
    CyclicPath,
    /// Strict literal equality on scalar streams; each executor admits its own subset.
    Is(Value),
    /// Bounded half-open positional range; each executor admits its own subset.
    Range {
        low: usize,
        high: usize,
    },
    /// Selected vertex properties; executed only by prepared hierarchy result jobs.
    ValueMap(Vec<String>),
    /// One incoming/outgoing vertex adjacency repeated a bounded number of times.
    /// `emit` is post-body only. Each executor admits its own subset.
    Repeat {
        incoming: bool,
        label: Option<String>,
        times: usize,
        emit: bool,
    },
    OutE(Option<String>),
    InE(Option<String>),
    BothE(Option<String>),
    InV,
    OutV,
    BothV,
}

/// A validated query for experimental observed execution, not v0 execution.
/// Parsing uses the same official grammar and admission limits as [`GremlinQuery`].
#[derive(Debug, Clone, PartialEq)]
pub struct ObservedGremlinQuery {
    start: GremlinStart,
    steps: Vec<ObservedGremlinStep>,
    explicit_limit: bool,
}

impl ObservedGremlinQuery {
    /// Parse the v0 subset plus observed edge/endpoint, dedup and bounded repeat steps.
    /// Ordinary adjacency steps share a maximum of three. One repeat has a separate
    /// 32-iteration bound; supporting executors also bound the combined depth. All
    /// steps share structural admission. `path`, `count` and `valueMap` must be terminal.
    pub fn parse(input: &str) -> Result<Self> {
        parse_validated_query(input, true)
    }

    /// Build the bounded explicit-vertex subset used by certified data-local RPCs.
    pub fn fixed_vertex_traversal(ids: Vec<u64>, steps: Vec<GremlinStep>) -> Result<Self> {
        if ids.is_empty() || ids.len() > 32 || ids.iter().any(|id| *id > i64::MAX as u64) {
            return Err(Error::UnsupportedGremlinArgument(
                "expected 1..32 signed-range vertex IDs".into(),
            ));
        }
        let mut hops = 0;
        for (index, step) in steps.iter().enumerate() {
            match step {
                GremlinStep::In(label) | GremlinStep::Out(label) => {
                    hops += 1;
                    if hops > MAX_GREMLIN_EDGE_STEPS {
                        return Err(Error::TraversalLimitExceeded(
                            "too many fixed traversal hops".into(),
                        ));
                    }
                    if let Some(label) = label {
                        validate_label(label)?;
                    }
                }
                GremlinStep::Count | GremlinStep::Path if index + 1 == steps.len() => {}
                _ => {
                    return Err(Error::UnsupportedGremlinArgument(
                        "unsupported fixed traversal step or ordering".into(),
                    ))
                }
            }
        }
        Ok(Self {
            start: GremlinStart::Vertices(ids),
            steps: steps
                .into_iter()
                .map(ObservedGremlinStep::Existing)
                .collect(),
            explicit_limit: false,
        })
    }

    pub fn start(&self) -> &GremlinStart {
        &self.start
    }

    pub fn steps(&self) -> &[ObservedGremlinStep] {
        &self.steps
    }
}

// Shared raw-byte admission for parsed source text and canonical bound plans.
#[derive(Clone, Copy, Debug, Default)]
struct QueryTextSize {
    bytes: usize,
    marks: usize,
}
impl QueryTextSize {
    fn measure(input: &str) -> Self {
        Self {
            bytes: input.len(),
            marks: input
                .bytes()
                .filter(|byte| b"()[]{},.:;".contains(byte))
                .count(),
        }
    }
    fn add(self, other: Self) -> Self {
        Self {
            bytes: self.bytes.saturating_add(other.bytes),
            marks: self.marks.saturating_add(other.marks),
        }
    }
    fn subtract(self, part: Self) -> Self {
        Self {
            bytes: self.bytes - part.bytes,
            marks: self.marks - part.marks,
        }
    }
    fn validate(self) -> Result<()> {
        validate_query_bytes(self.bytes)?;
        if self.marks > MAX_GREMLIN_STRUCTURAL_MARKS {
            return Err(Error::GremlinComplexityLimit {
                marks: self.marks,
                limit: MAX_GREMLIN_STRUCTURAL_MARKS,
            });
        }
        Ok(())
    }
}
pub(crate) fn validate_query_bytes(bytes: usize) -> Result<()> {
    if bytes > MAX_GREMLIN_QUERY_BYTES {
        return Err(Error::GremlinParse(format!(
            "query text is {bytes} bytes; the limit is {MAX_GREMLIN_QUERY_BYTES}"
        )));
    }
    Ok(())
}

fn validate_query_text(input: &str) -> Result<()> {
    // Reject oversized input before scanning. Raw marks inside quoted/commented
    // input still count, so lexer recovery cannot hide parser recursion.
    validate_query_bytes(input.len())?;
    QueryTextSize::measure(input).validate()?;
    if contains_unquoted_semicolon(input) {
        return Err(Error::GremlinParse(
            "multiple Gremlin traversals are not supported".into(),
        ));
    }
    Ok(())
}

fn parse_validated_query(input: &str, observed: bool) -> Result<ObservedGremlinQuery> {
    validate_query_text(input)?;
    let tree = parse_query(input).map_err(|error| Error::GremlinParse(error.to_string()))?;
    // `parse_query` can recover by stopping before invalid trailing input
    // instead of reporting a syntax error. Verify that the returned tree
    // covers the entire query before executing anything.
    if normalize_gremlin_text(input) != normalize_gremlin_text(&tree.text()) {
        return Err(Error::GremlinParse(
            "unrecognized or trailing input after the Gremlin traversal".into(),
        ));
    }

    // `parse_query` accepts a single `query`; require exactly one
    // `rootTraversal` child instead of accepting expression wrappers.
    let roots: Vec<&ParseTree> = tree
        .children()
        .iter()
        .filter(|child| rule_index(child) == Some(RULE_ROOT_TRAVERSAL))
        .collect();
    if roots.len() != 1 {
        return Err(Error::GremlinParse(
            "expected exactly one Gremlin traversal".into(),
        ));
    }
    let root = roots[0];
    // Terminal traversals (`next()`, `toList()`, ...) are siblings of the
    // root traversal in the generated grammar, not methods in its chain.
    // Reject them rather than executing only the part before the dot.
    for child in tree.children() {
        if rule_index(child) == Some(RULE_ROOT_TRAVERSAL) || child.text() == "." {
            continue;
        }
        return Err(Error::UnsupportedGremlinStep(child.text()));
    }
    if tree.children().iter().any(|child| child.text() == ".") {
        return Err(Error::GremlinParse(
            "trailing tokens after the Gremlin traversal".into(),
        ));
    }

    // The parse tree puts `g` (`traversal_source`), the spawn method
    // (`V`/`E`), and the chained traversal side by side under
    // `root_traversal`; the spawn node is not nested in the source node.
    root.children()
        .iter()
        .find(|child| rule_index(child) == Some(RULE_TRAVERSAL_SOURCE))
        .ok_or_else(|| Error::UnsupportedGremlinStep("g".into()))?;
    let spawn = root
        .children()
        .iter()
        .find(|child| rule_index(child) == Some(RULE_SPAWN))
        .ok_or_else(|| Error::UnsupportedGremlinStep("g".into()))?;
    // Reject terminal traversals such as `next()`/`toList()` and any
    // other root-level construct instead of silently running only `V()`.
    for child in root.children() {
        match rule_index(child) {
            Some(RULE_TRAVERSAL_SOURCE | RULE_SPAWN | RULE_CHAIN) => {}
            None if child.text() == "." => {}
            _ => return Err(Error::UnsupportedGremlinStep(child.text())),
        }
    }
    let source = root
        .children()
        .iter()
        .find(|child| rule_index(child) == Some(RULE_TRAVERSAL_SOURCE))
        .expect("source checked above");
    if source
        .children()
        .iter()
        .any(|child| rule_index(child).is_some())
    {
        return Err(Error::UnsupportedGremlinStep(source.text()));
    }
    let start_node = spawn
        .children()
        .iter()
        .find(|child| matches!(rule_index(child), Some(RULE_SPAWN_V | RULE_SPAWN_E)))
        .ok_or_else(|| Error::UnsupportedGremlinStep("g".into()))?;
    let start_rule = rule_index(start_node).expect("start node is a rule");
    let (start_name, start_args) = method_parts(start_node)?;
    let start = match start_rule {
        RULE_SPAWN_V => parse_start_ids("V", &start_name, &start_args, true)?,
        RULE_SPAWN_E => parse_start_ids("E", &start_name, &start_args, false)?,
        _ => unreachable!("rule matched above"),
    };

    let mut method_nodes = Vec::new();
    for child in root.children() {
        if rule_index(child) == Some(RULE_CHAIN) {
            collect_chain(child, &mut method_nodes)?;
        }
    }
    let steps = if observed {
        parse_observed_steps(&method_nodes)?
    } else {
        method_nodes
            .into_iter()
            .map(|node| parse_step(node).map(ObservedGremlinStep::Existing))
            .collect::<Result<Vec<_>>>()?
    };

    let edge_steps = steps
        .iter()
        .filter(|step| {
            matches!(
                step,
                ObservedGremlinStep::Existing(
                    GremlinStep::Out(_) | GremlinStep::In(_) | GremlinStep::Both(_)
                ) | ObservedGremlinStep::OutE(_)
                    | ObservedGremlinStep::InE(_)
                    | ObservedGremlinStep::BothE(_)
            )
        })
        .count();
    if edge_steps > MAX_GREMLIN_EDGE_STEPS {
        return Err(Error::TraversalLimitExceeded(format!(
            "query has {edge_steps} edge steps; the limit is {MAX_GREMLIN_EDGE_STEPS}"
        )));
    }
    if let Some((index, _)) = steps.iter().enumerate().find(|(index, step)| {
        matches!(
            step,
            ObservedGremlinStep::Existing(GremlinStep::Path | GremlinStep::Count)
                | ObservedGremlinStep::ValueMap(_)
        ) && *index + 1 != steps.len()
    }) {
        return Err(Error::UnsupportedGremlinArgument(format!(
            "{} must be the last step",
            match &steps[index] {
                ObservedGremlinStep::Existing(GremlinStep::Path) => "path",
                ObservedGremlinStep::Existing(GremlinStep::Count) => "count",
                ObservedGremlinStep::ValueMap(_) => "valueMap",
                _ => unreachable!(),
            }
        )));
    }
    let explicit_limit = steps.iter().any(|step| {
        matches!(
            step,
            ObservedGremlinStep::Existing(GremlinStep::Limit(_))
                | ObservedGremlinStep::Range { .. }
        )
    });

    Ok(ObservedGremlinQuery {
        start,
        steps,
        explicit_limit,
    })
}

impl GremlinQuery {
    /// Parse and validate one Gremlin traversal.
    pub fn parse(input: &str) -> Result<Self> {
        let parsed = parse_validated_query(input, false)?;
        Ok(Self {
            start: parsed.start,
            steps: parsed
                .steps
                .into_iter()
                .map(|step| match step {
                    ObservedGremlinStep::Existing(step) => step,
                    _ => unreachable!("legacy parser accepts only existing steps"),
                })
                .collect(),
            explicit_limit: parsed.explicit_limit,
        })
    }

    /// The traversal start, after parsing `V`/`E` and their ids.
    pub fn start(&self) -> &GremlinStart {
        &self.start
    }

    /// The validated step sequence, in execution order.
    pub fn steps(&self) -> &[GremlinStep] {
        &self.steps
    }

    /// Execute this query against one snapshot of `graph`.
    /// Concurrent commits become visible only to subsequent executions.
    pub fn execute(&self, graph: &GraphEngine) -> Result<GremlinResult> {
        let deadline = Instant::now() + GREMLIN_DEADLINE;
        self.execute_checked(graph, &|| {
            if Instant::now() >= deadline {
                Err(Error::TraversalLimitExceeded(
                    "query deadline exceeded".into(),
                ))
            } else {
                Ok(())
            }
        })
    }

    fn execute_checked(
        &self,
        graph: &GraphEngine,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<GremlinResult> {
        check()?;
        let view = graph.read_view();
        let backend = view.query_backend();
        self.execute_on_read(&backend, check)
    }

    /// Execute against one newly acquired D1 graph view. Its acquisition, including
    /// a replicated leader barrier, is included in the cooperative deadline.
    pub fn execute_records<S: crate::StorageNode>(
        &self,
        graph: &crate::GraphRecordStore<S>,
    ) -> Result<GremlinResult> {
        let deadline = Instant::now() + GREMLIN_DEADLINE;
        let view = graph.read_view()?;
        self.execute_on_read(&view, &|| check_deadline(deadline))
    }

    /// Execute against a retained D1 view without acquiring another read barrier.
    /// The originating adapter still enforces execution context and epoch fencing.
    pub fn execute_record_view<S: crate::StorageNode>(
        &self,
        view: &crate::GraphRecordReadView<'_, S>,
    ) -> Result<GremlinResult> {
        let deadline = Instant::now() + GREMLIN_DEADLINE;
        self.execute_on_read(view, &|| check_deadline(deadline))
    }

    // The backend represents one stable read view for the entire execution.
    fn execute_on_read(
        &self,
        graph: &impl QueryReadBackend,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<GremlinResult> {
        self.execute_on_read_budget(graph, check, &Budget::new(MAX_GREMLIN_ACCOUNTED_BYTES))
    }

    pub(crate) fn execute_on_read_budget(
        &self,
        graph: &impl QueryReadBackend,
        check: &dyn Fn() -> Result<()>,
        budget: &Budget,
    ) -> Result<GremlinResult> {
        let _control = budget.reserve(query_memory::CONTROL_BYTES)?;
        check()?;
        // A leading `limit` can be pushed into the start scan, so a large
        // graph does not fail the row cap before an explicit bound applies.
        let start_limit = match self.steps.first() {
            Some(GremlinStep::Limit(limit)) => Some(*limit),
            _ => None,
        };
        let mut rows = self.start_rows(graph, start_limit, check, budget)?;
        enforce_row_cap(rows.len())?;

        for step in &self.steps {
            check()?;
            rows = apply_step(graph, rows, step, check, budget)?;
            check()?;
            enforce_row_cap(rows.len())?;
        }

        // The default cap is a result cap, not a traversal cutoff; `count`
        // already observed the pre-cap rows it is supposed to count.
        if !self.explicit_limit
            && !rows.iter().any(|row| matches!(row.value, Row::Count(_)))
            && rows.len() > DEFAULT_GREMLIN_LIMIT
        {
            rows.truncate(DEFAULT_GREMLIN_LIMIT);
        }

        // The input iterator keeps its container charge while the output Vec
        // grows; payload reservations move with the rows, never cloning values.
        let mut output = AccountedVec::new(budget);
        let mut charges = AccountedVec::new(budget);
        for row in rows {
            check()?;
            let Accounted { value, mut charge } = row;
            let value = value.into_row();
            let bytes = result_payload_bytes(&value)?;
            charge.shrink(bytes);
            output.push(value)?;
            charges.push(charge)?;
        }
        check()?;
        let (rows, _slots) = output.into_parts();
        // Successful return transfers payload ownership out of the query budget.
        Ok(GremlinResult { rows })
    }

    fn start_rows<'a>(
        &self,
        graph: &'a impl QueryReadBackend,
        limit: Option<usize>,
        check: &dyn Fn() -> Result<()>,
        budget: &Budget,
    ) -> Result<AccountedVec<Accounted<Row<'a>>>> {
        let mut rows = AccountedVec::new(budget);
        match &self.start {
            GremlinStart::Vertices(ids) if ids.is_empty() => {
                let (vertices, truncated) = graph.scan_vertices_checked(
                    limit.unwrap_or(MAX_GREMLIN_ROWS),
                    &mut || check(),
                    budget,
                )?;
                if truncated && limit.is_none() {
                    return Err(Error::TraversalLimitExceeded(
                        "vertex row cap exceeded; add an explicit limit".into(),
                    ));
                }
                for vertex in vertices {
                    check()?;
                    rows.push(vertex_row(vertex.map(Cow::Owned), budget)?)?;
                }
            }
            GremlinStart::Vertices(ids) => {
                for id in ids {
                    check()?;
                    if let Some(vertex) = graph.query_vertex(*id, budget)? {
                        check()?;
                        enforce_row_cap(rows.len() + 1)?;
                        rows.push(vertex_row(vertex, budget)?)?;
                    }
                    if limit.is_some_and(|limit| rows.len() >= limit) {
                        break;
                    }
                }
            }
            GremlinStart::Edges(ids) if ids.is_empty() => {
                let (edges, truncated) = graph.scan_edges_checked(
                    limit.unwrap_or(MAX_GREMLIN_ROWS),
                    &mut || check(),
                    budget,
                )?;
                if truncated && limit.is_none() {
                    return Err(Error::TraversalLimitExceeded(
                        "edge row cap exceeded; add an explicit limit".into(),
                    ));
                }
                for edge in edges {
                    check()?;
                    rows.push(edge_row(edge.map(Cow::Owned))?)?;
                }
            }
            GremlinStart::Edges(ids) => {
                for id in ids {
                    check()?;
                    if let Some(edge) = graph.query_edge(*id, budget)? {
                        check()?;
                        enforce_row_cap(rows.len() + 1)?;
                        rows.push(edge_row(edge)?)?;
                    }
                    if limit.is_some_and(|limit| rows.len() >= limit) {
                        break;
                    }
                }
            }
        }
        Ok(rows)
    }
}

/// Query result: ordered rows.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct GremlinResult {
    pub rows: Vec<GremlinRow>,
}

/// One result row. These are the row shapes allowed by `QUERY_SPEC.md`.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub enum GremlinRow {
    Vertex(u64),
    Edge(u64),
    Value(Value),
    Path(Vec<PathElement>),
    Count(u64),
}

/// A vertex or edge id in a traversal path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum PathElement {
    Vertex(u64),
    Edge(u64),
}

#[derive(Debug, Clone, PartialEq)]
enum Element<'a> {
    Vertex(Cow<'a, Vertex>),
    Edge(Cow<'a, Edge>),
}

#[derive(Debug, Clone, PartialEq)]
enum Row<'a> {
    Element(Element<'a>, Vec<PathElement>),
    Value(Value),
    Path(Vec<PathElement>),
    Count(u64),
}

impl Row<'_> {
    fn into_row(self) -> GremlinRow {
        match self {
            Row::Element(Element::Vertex(vertex), _) => GremlinRow::Vertex(vertex.id),
            Row::Element(Element::Edge(edge), _) => GremlinRow::Edge(edge.id),
            Row::Value(value) => GremlinRow::Value(value),
            Row::Path(path) => GremlinRow::Path(path),
            Row::Count(count) => GremlinRow::Count(count),
        }
    }
}

fn vertex_row<'a>(
    mut vertex: Accounted<Cow<'a, Vertex>>,
    _budget: &Budget,
) -> Result<Accounted<Row<'a>>> {
    vertex.charge.grow(query_memory::PATH_ITEM)?;
    let id = vertex.id;
    Ok(vertex.map(|v| Row::Element(Element::Vertex(v), vec![PathElement::Vertex(id)])))
}
fn edge_row(edge: Accounted<Cow<'_, Edge>>) -> Result<Accounted<Row<'_>>> {
    let mut edge = edge;
    edge.charge.grow(query_memory::PATH_ITEM)?;
    let id = edge.id;
    Ok(edge.map(|e| Row::Element(Element::Edge(e), vec![PathElement::Edge(id)])))
}
fn value_bytes(value: &Value) -> usize {
    match value {
        Value::Text(s) => s.len(),
        _ => 0,
    }
}
fn result_payload_bytes(row: &GremlinRow) -> Result<usize> {
    match row {
        GremlinRow::Value(v) => Ok(value_bytes(v)),
        GremlinRow::Path(p) => query_memory::mul(p.len(), query_memory::PATH_ITEM),
        _ => Ok(0),
    }
}
fn apply_step<'a>(
    graph: &'a impl QueryReadBackend,
    rows: AccountedVec<Accounted<Row<'a>>>,
    step: &GremlinStep,
    check: &dyn Fn() -> Result<()>,
    budget: &Budget,
) -> Result<AccountedVec<Accounted<Row<'a>>>> {
    check()?;
    match step {
        GremlinStep::Out(label) => {
            return expand(graph, rows, Direction::Out, label.as_deref(), check, budget)
        }
        GremlinStep::In(label) => {
            return expand(graph, rows, Direction::In, label.as_deref(), check, budget)
        }
        GremlinStep::Both(label) => {
            return expand(
                graph,
                rows,
                Direction::Both,
                label.as_deref(),
                check,
                budget,
            )
        }
        GremlinStep::Limit(limit) => {
            let mut rows = rows;
            rows.truncate(*limit);
            return Ok(rows);
        }
        GremlinStep::Count => {
            let count = rows.len() as u64;
            drop(rows);
            let mut output = AccountedVec::new(budget);
            output.push(Accounted::new(Row::Count(count), budget.reserve(0)?))?;
            return Ok(output);
        }
        _ => {}
    }
    let mut output = AccountedVec::new(budget);
    for row in rows {
        check()?;
        let Accounted {
            value: row,
            mut charge,
        } = row;
        let Row::Element(element, path) = row else {
            return Err(invalid_traverser(
                "has/values/id/label/path",
                "a vertex or edge",
            ));
        };
        let next = match step {
            GremlinStep::HasLabel(labels) => {
                let matches = match &element {
                    Element::Vertex(v) => v.labels.iter().any(|l| labels.contains(l)),
                    Element::Edge(e) => labels.contains(&e.label),
                };
                matches.then_some(Row::Element(element, path))
            }
            GremlinStep::Has { key, value } => {
                let properties = match &element {
                    Element::Vertex(v) => &v.properties,
                    Element::Edge(e) => &e.properties,
                };
                let matches = match value {
                    Some(v) => properties.get(key) == Some(v),
                    None => properties.contains_key(key),
                };
                matches.then_some(Row::Element(element, path))
            }
            GremlinStep::Values(key) => {
                // Owned backends still move values without a temporary copy.
                // Borrowed records clone only the selected property; their full
                // logical reservation already covers the resulting owned value.
                let value = match element {
                    Element::Vertex(Cow::Owned(mut v)) => v.properties.remove(key),
                    Element::Edge(Cow::Owned(mut e)) => e.properties.remove(key),
                    Element::Vertex(Cow::Borrowed(v)) => v.properties.get(key).cloned(),
                    Element::Edge(Cow::Borrowed(e)) => e.properties.get(key).cloned(),
                };
                drop(path);
                charge.shrink(value.as_ref().map_or(0, value_bytes));
                value.map(Row::Value)
            }
            GremlinStep::Id => {
                let id = match element {
                    Element::Vertex(v) => v.id,
                    Element::Edge(e) => e.id,
                };
                let id = i64::try_from(id).map_err(|_| {
                    Error::UnsupportedGremlinValue(format!(
                        "id {id} does not fit the v0 integer row type"
                    ))
                })?;
                drop(path);
                charge.shrink(0);
                Some(Row::Value(Value::Integer(id)))
            }
            GremlinStep::Label => {
                let label = match element {
                    Element::Vertex(Cow::Owned(v)) => {
                        v.labels.into_iter().next().unwrap_or_default()
                    }
                    Element::Edge(Cow::Owned(e)) => e.label,
                    Element::Vertex(Cow::Borrowed(v)) => {
                        v.labels.first().cloned().unwrap_or_default()
                    }
                    Element::Edge(Cow::Borrowed(e)) => e.label.clone(),
                };
                drop(path);
                charge.shrink(label.len());
                Some(Row::Value(Value::Text(label)))
            }
            GremlinStep::Path => {
                drop(element);
                charge.shrink(query_memory::mul(path.len(), query_memory::PATH_ITEM)?);
                Some(Row::Path(path))
            }
            _ => unreachable!("handled above"),
        };
        if let Some(value) = next {
            output.push(Accounted::new(value, charge))?;
        }
    }
    Ok(output)
}

/// Apply a non-expanding element step to a qualified global row, reloading only
/// from its pinned partition view. Use the ordinary operator implementation so
/// strict values, labels and invalid traversers cannot drift between executors.
pub(crate) fn apply_global_element_step(
    graph: &impl QueryReadBackend,
    row: Accounted<GremlinRow>,
    step: &GremlinStep,
    check: &dyn Fn() -> Result<()>,
    budget: &Budget,
) -> Result<Option<Accounted<GremlinRow>>> {
    check()?;
    let row = match row.value {
        GremlinRow::Vertex(id) => match graph.query_vertex(id, budget)? {
            Some(vertex) => vertex_row(vertex, budget)?,
            None => return Ok(None),
        },
        GremlinRow::Edge(id) => match graph.query_edge(id, budget)? {
            Some(edge) => edge_row(edge)?,
            None => return Ok(None),
        },
        GremlinRow::Value(value) => Accounted::new(Row::Value(value), row.charge),
        _ => unreachable!("global planner excludes paths and intermediate count"),
    };
    let mut input = AccountedVec::new(budget);
    input.push(row)?;
    let output = apply_step(graph, input, step, check, budget)?;
    check()?;
    Ok(output.into_iter().next().map(|row| {
        let mut row = row.map(Row::into_row);
        if matches!(row.value, GremlinRow::Vertex(_) | GremlinRow::Edge(_)) {
            row.charge.shrink(0);
        }
        row
    }))
}

use crate::TraversalDirection as Direction;

fn expand<'a>(
    graph: &'a impl QueryReadBackend,
    rows: AccountedVec<Accounted<Row<'a>>>,
    direction: Direction,
    label: Option<&str>,
    check: &dyn Fn() -> Result<()>,
    budget: &Budget,
) -> Result<AccountedVec<Accounted<Row<'a>>>> {
    let mut next = AccountedVec::new(budget);
    for source in rows {
        check()?;
        let Row::Element(Element::Vertex(vertex), path) = &source.value else {
            return Err(invalid_traverser(
                "out/in/both",
                "a vertex (not an edge or value)",
            ));
        };
        // A single ordered scan can append instead of sorting by edge ID.
        // Both scans can overlap, so Both always uses the original map.
        let mut ordered = !matches!(direction, Direction::Both) && graph.ordered_adjacency();
        let mut prefix: AccountedVec<(u64, _)> = AccountedVec::new(budget);
        let mut adjacent = BTreeMap::new();
        let mut visit = |edge: Accounted<Cow<'a, Edge>>| -> Result<()> {
            check()?;
            let last = prefix.iter().next_back();
            if ordered && last.is_some_and(|(id, _)| *id >= edge.id) {
                // Move entries before duplicate detection and the target read.
                // The iterator keeps the slots charged throughout the transfer.
                adjacent.extend(std::mem::replace(&mut prefix, AccountedVec::new(budget)));
                ordered = false;
            }
            let count = prefix.len() + adjacent.len();
            let slot = if ordered {
                None
            } else {
                let std::collections::btree_map::Entry::Vacant(slot) = adjacent.entry(edge.id)
                else {
                    return Ok(());
                };
                Some(slot)
            };
            let target_id = match direction {
                Direction::Out => edge.to,
                Direction::In => edge.from,
                Direction::Both if edge.from == vertex.id => edge.to,
                Direction::Both => edge.from,
            };
            let Some(mut target) = graph.query_vertex(target_id, budget)? else {
                return Ok(());
            };
            check()?;
            enforce_row_cap(next.len() + count + 1)?;
            let len = query_memory::add(path.len(), 2)?;
            target
                .charge
                .grow(query_memory::mul(len, query_memory::PATH_ITEM)?)?;
            let map_slot = budget.reserve(query_memory::MAP_ENTRY)?;
            let mut next_path = Vec::with_capacity(len);
            next_path.extend_from_slice(path);
            next_path.push(PathElement::Edge(edge.id));
            next_path.push(PathElement::Vertex(target_id));
            let row = target.map(|v| Row::Element(Element::Vertex(v), next_path));
            if let Some(slot) = slot {
                slot.insert((row, map_slot));
            } else {
                prefix.push((edge.id, (row, map_slot)))?;
            }
            Ok(())
        };
        if matches!(direction, Direction::Out | Direction::Both) {
            graph.visit_query_edges(
                vertex.id,
                false,
                label,
                &mut || check(),
                &mut visit,
                budget,
            )?;
        }
        if matches!(direction, Direction::In | Direction::Both) {
            graph.visit_query_edges(vertex.id, true, label, &mut || check(), &mut visit, budget)?;
        }
        // Both paths keep the per-entry fee through destination admission.
        // The prefix iterator also retains its entire capacity during transfer.
        for (_, (row, _map_slot)) in prefix.into_iter().chain(adjacent) {
            check()?;
            next.push(row)?;
        }
    }
    check()?;
    Ok(next)
}

fn invalid_traverser(step: &str, expected: &str) -> Error {
    Error::InvalidGremlinTraverser(format!("`{step}` requires {expected}"))
}

fn enforce_row_cap(rows: usize) -> Result<()> {
    if rows > MAX_GREMLIN_ROWS {
        return Err(Error::TraversalLimitExceeded(format!(
            "query produced {rows} rows; the limit is {MAX_GREMLIN_ROWS}"
        )));
    }
    Ok(())
}

fn parse_start_ids(
    expected: &str,
    name: &str,
    args: &[String],
    vertices: bool,
) -> Result<GremlinStart> {
    if name != expected {
        return Err(Error::UnsupportedGremlinStep(name.to_string()));
    }
    let mut ids = Vec::with_capacity(args.len());
    for arg in args {
        let value = parse_literal(arg)?;
        let Value::Integer(id) = value else {
            return Err(Error::UnsupportedGremlinArgument(format!(
                "{expected}() ids must be integers"
            )));
        };
        if id < 0 {
            return Err(Error::UnsupportedGremlinArgument(format!(
                "{expected}() ids must be non-negative"
            )));
        }
        ids.push(id as u64);
    }
    Ok(if vertices {
        GremlinStart::Vertices(ids)
    } else {
        GremlinStart::Edges(ids)
    })
}

// Modulators belong to the immediately preceding repeat. Coalesce only the
// documented post-body forms, using official method/nested-traversal identities.
// Never search through nested methods or rewrite the original query text.
fn parse_observed_steps(nodes: &[&ParseTree]) -> Result<Vec<ObservedGremlinStep>> {
    let mut steps = Vec::with_capacity(nodes.len());
    let mut index = 0;
    let mut repeated = false;
    while index < nodes.len() {
        let specific = specific_method(nodes[index])?;
        if rule_index(specific) != Some(RULE_METHOD_REPEAT) {
            steps.push(parse_observed_step(nodes[index])?);
            index += 1;
            continue;
        }
        if repeated {
            return Err(Error::UnsupportedGremlinStep(
                "multiple repeat steps are not supported".into(),
            ));
        }
        repeated = true;
        let (incoming, label) = parse_repeat_body(specific)?;
        index += 1;
        let mut emit = false;
        if let Some(node) = nodes.get(index) {
            let specific = specific_method(node)?;
            if rule_index(specific) == Some(RULE_METHOD_EMIT) {
                validate_repeat_emit(specific)?;
                emit = true;
                index += 1;
            }
        }
        let times = nodes
            .get(index)
            .map(|node| specific_method(node))
            .transpose()?
            .filter(|node| rule_index(node) == Some(RULE_METHOD_TIMES))
            .ok_or_else(|| {
                Error::UnsupportedGremlinArgument(
                    "repeat requires an adjacent bounded times(n) modulator".into(),
                )
            })?;
        let times = parse_repeat_times(times)?;
        index += 1;
        // times(n).emit() is the same post-body form. A second emit remains an
        // unsupported standalone method rather than silently replacing the first.
        if !emit {
            if let Some(node) = nodes.get(index) {
                let specific = specific_method(node)?;
                if rule_index(specific) == Some(RULE_METHOD_EMIT) {
                    validate_repeat_emit(specific)?;
                    emit = true;
                    index += 1;
                }
            }
        }
        steps.push(ObservedGremlinStep::Repeat {
            incoming,
            label,
            times,
            emit,
        });
    }
    Ok(steps)
}

fn specific_method(node: &ParseTree) -> Result<&ParseTree> {
    node.children()
        .iter()
        .find(|child| rule_index(child).is_some_and(|index| index >= 30))
        .ok_or_else(|| Error::UnsupportedGremlinStep(node.text()))
}

fn parse_repeat_body(node: &ParseTree) -> Result<(bool, Option<String>)> {
    let arguments: Vec<_> = node
        .children()
        .iter()
        .filter(|child| rule_index(child).is_some())
        .collect();
    let [body] = arguments.as_slice() else {
        return Err(Error::UnsupportedGremlinArgument(
            "repeat accepts exactly one unnamed traversal".into(),
        ));
    };
    if rule_index(body) != Some(RULE_NESTED_TRAVERSAL) {
        return Err(Error::UnsupportedGremlinArgument(
            "repeat requires an anonymous traversal".into(),
        ));
    }
    let mut body_steps = Vec::new();
    for child in body.children() {
        match rule_index(child) {
            Some(RULE_CHAIN) => collect_chain(child, &mut body_steps)?,
            // The official nestedTraversal rule allows an optional `__.` prefix.
            None => {}
            _ => {
                return Err(Error::UnsupportedGremlinArgument(
                    "repeat requires a single in/out vertex adjacency".into(),
                ))
            }
        }
    }
    let [step] = body_steps.as_slice() else {
        return Err(Error::UnsupportedGremlinArgument(
            "repeat requires a single in/out vertex adjacency".into(),
        ));
    };
    match rule_index(specific_method(step)?) {
        Some(RULE_METHOD_OUT | RULE_METHOD_IN) => match parse_step(step)? {
            GremlinStep::Out(label) => Ok((false, label)),
            GremlinStep::In(label) => Ok((true, label)),
            _ => unreachable!("official adjacency rule checked above"),
        },
        _ => Err(Error::UnsupportedGremlinStep(
            "repeat body supports only a single in/out vertex adjacency".into(),
        )),
    }
}

fn validate_repeat_emit(node: &ParseTree) -> Result<()> {
    if node
        .children()
        .iter()
        .any(|child| rule_index(child).is_some())
    {
        return Err(Error::UnsupportedGremlinArgument(
            "repeat supports only unconditional emit()".into(),
        ));
    }
    Ok(())
}

fn parse_repeat_times(node: &ParseTree) -> Result<usize> {
    let literal = node
        .children()
        .iter()
        .find(|child| rule_index(child) == Some(RULE_INTEGER_LITERAL))
        .ok_or_else(|| {
            Error::UnsupportedGremlinArgument("times requires an integer literal".into())
        })?;
    let Value::Integer(times) = parse_literal(&literal.text())? else {
        return Err(Error::UnsupportedGremlinArgument(
            "times requires an integer literal".into(),
        ));
    };
    if times <= 0 {
        return Err(Error::UnsupportedGremlinArgument(
            "times requires a positive integer; times(0) is not supported".into(),
        ));
    }
    if times > MAX_OBSERVED_GREMLIN_REPEAT_TIMES as i64 {
        return Err(Error::TraversalLimitExceeded(format!(
            "repeat has {times} iterations; the limit is {MAX_OBSERVED_GREMLIN_REPEAT_TIMES}"
        )));
    }
    Ok(times as usize)
}

fn parse_observed_step(node: &ParseTree) -> Result<ObservedGremlinStep> {
    let specific = node
        .children()
        .iter()
        .find(|child| rule_index(child).is_some_and(|index| index >= 30))
        .ok_or_else(|| Error::UnsupportedGremlinStep(node.text()))?;
    let (name, args) = method_parts(specific)?;
    match rule_index(specific).expect("specific rule has an index") {
        RULE_METHOD_RANGE => {
            if args.len() != 2 {
                return Err(Error::UnsupportedGremlinArgument(
                    "range requires exactly two integer literals".into(),
                ));
            }
            let (Value::Integer(low), Value::Integer(high)) =
                (parse_literal(&args[0])?, parse_literal(&args[1])?)
            else {
                return Err(Error::UnsupportedGremlinArgument(
                    "range requires integer literals".into(),
                ));
            };
            if low < 0 || high < low || high > MAX_GREMLIN_LIMIT as i64 {
                return Err(Error::UnsupportedGremlinArgument(
                    "range requires 0 <= low <= high <= 1000".into(),
                ));
            }
            Ok(ObservedGremlinStep::Range {
                low: low as usize,
                high: high as usize,
            })
        }
        RULE_METHOD_IS => {
            if args.len() != 1 {
                return Err(Error::UnsupportedGremlinArgument(
                    "is requires exactly one scalar literal".into(),
                ));
            }
            Ok(ObservedGremlinStep::Is(parse_literal(&args[0])?))
        }
        RULE_METHOD_VALUE_MAP => {
            if !(1..=8).contains(&args.len()) {
                return Err(Error::UnsupportedGremlinArgument(
                    "valueMap requires between one and eight distinct property keys".into(),
                ));
            }
            let mut keys = Vec::with_capacity(args.len());
            for arg in &args {
                let key = parse_text_literal(arg)?;
                // Property names are not edge labels: Unicode is allowed. This
                // is a projection admission bound, not a storage-format rule.
                if key.is_empty() || key.len() > 64 || keys.contains(&key) {
                    return Err(Error::UnsupportedGremlinArgument(
                        "valueMap keys must be distinct, nonempty strings of at most 64 bytes"
                            .into(),
                    ));
                }
                keys.push(key);
            }
            Ok(ObservedGremlinStep::ValueMap(keys))
        }
        RULE_METHOD_SIMPLE_PATH => {
            require_no_args(&name, &args)?;
            Ok(ObservedGremlinStep::SimplePath)
        }
        RULE_METHOD_CYCLIC_PATH => {
            require_no_args(&name, &args)?;
            Ok(ObservedGremlinStep::CyclicPath)
        }
        RULE_METHOD_DEDUP => {
            require_no_args(&name, &args)?;
            Ok(ObservedGremlinStep::Dedup)
        }
        RULE_METHOD_OUTE => Ok(ObservedGremlinStep::OutE(parse_optional_label(
            &name, &args,
        )?)),
        RULE_METHOD_INE => Ok(ObservedGremlinStep::InE(parse_optional_label(
            &name, &args,
        )?)),
        RULE_METHOD_BOTHE => Ok(ObservedGremlinStep::BothE(parse_optional_label(
            &name, &args,
        )?)),
        RULE_METHOD_INV => {
            require_no_args(&name, &args)?;
            Ok(ObservedGremlinStep::InV)
        }
        RULE_METHOD_OUTV => {
            require_no_args(&name, &args)?;
            Ok(ObservedGremlinStep::OutV)
        }
        RULE_METHOD_BOTHV => {
            require_no_args(&name, &args)?;
            Ok(ObservedGremlinStep::BothV)
        }
        _ => parse_step(node).map(ObservedGremlinStep::Existing),
    }
}

fn parse_step(node: &ParseTree) -> Result<GremlinStep> {
    let children = node.children();
    let specific = children
        .iter()
        .find(|child| rule_index(child).is_some_and(|index| index >= 30))
        .ok_or_else(|| Error::UnsupportedGremlinStep(node.text()))?;
    let rule = rule_index(specific).expect("specific rule has an index");
    let (name, args) = method_parts(specific)?;
    match rule {
        RULE_METHOD_HAS_LABEL => {
            if args.is_empty() {
                return Err(Error::UnsupportedGremlinArgument(
                    "hasLabel requires at least one label".into(),
                ));
            }
            let labels = args
                .iter()
                .map(|arg| parse_text_literal(arg))
                .collect::<Result<Vec<_>>>()?;
            for label in &labels {
                validate_label(label)?;
            }
            Ok(GremlinStep::HasLabel(labels))
        }
        RULE_METHOD_HAS => {
            let key = args
                .first()
                .ok_or_else(|| {
                    Error::UnsupportedGremlinArgument("has requires a property key".into())
                })
                .and_then(|arg| parse_text_literal(arg))?;
            let value = match args.get(1) {
                Some(arg) => Some(parse_literal(arg)?),
                None => None,
            };
            if args.len() > 2 {
                return Err(Error::UnsupportedGremlinArgument(
                    "has accepts only a key and an optional value".into(),
                ));
            }
            Ok(GremlinStep::Has { key, value })
        }
        RULE_METHOD_OUT => Ok(GremlinStep::Out(parse_optional_label("out", &args)?)),
        RULE_METHOD_IN => Ok(GremlinStep::In(parse_optional_label("in", &args)?)),
        RULE_METHOD_BOTH => Ok(GremlinStep::Both(parse_optional_label("both", &args)?)),
        RULE_METHOD_VALUES => {
            if args.len() != 1 {
                return Err(Error::UnsupportedGremlinArgument(
                    "values requires exactly one property key".into(),
                ));
            }
            Ok(GremlinStep::Values(parse_text_literal(args[0].as_str())?))
        }
        RULE_METHOD_ID => {
            require_no_args("id", &args)?;
            Ok(GremlinStep::Id)
        }
        RULE_METHOD_LABEL => {
            require_no_args("label", &args)?;
            Ok(GremlinStep::Label)
        }
        RULE_METHOD_LIMIT => {
            if args.len() != 1 {
                return Err(Error::UnsupportedGremlinArgument(
                    "limit requires exactly one integer".into(),
                ));
            }
            let Value::Integer(limit) = parse_literal(args[0].as_str())? else {
                return Err(Error::UnsupportedGremlinArgument(
                    "limit requires an integer literal".into(),
                ));
            };
            if !(1..=MAX_GREMLIN_LIMIT as i64).contains(&limit) {
                return Err(Error::InvalidGremlinLimit(limit));
            }
            Ok(GremlinStep::Limit(limit as usize))
        }
        RULE_METHOD_PATH => {
            require_no_args("path", &args)?;
            Ok(GremlinStep::Path)
        }
        RULE_METHOD_COUNT => {
            require_no_args("count", &args)?;
            Ok(GremlinStep::Count)
        }
        _ => Err(Error::UnsupportedGremlinStep(name)),
    }
}

fn parse_optional_label(step: &str, args: &[String]) -> Result<Option<String>> {
    if args.len() > 1 {
        return Err(Error::UnsupportedGremlinArgument(format!(
            "{step} accepts at most one label in v0"
        )));
    }
    let label = match args.first() {
        Some(arg) => Some(parse_text_literal(arg)?),
        None => None,
    };
    if let Some(label) = &label {
        validate_label(label)?;
    }
    Ok(label)
}

fn require_no_args(step: &str, args: &[String]) -> Result<()> {
    if args.is_empty() {
        Ok(())
    } else {
        Err(Error::UnsupportedGremlinArgument(format!(
            "{step} takes no arguments"
        )))
    }
}

fn method_parts(node: &ParseTree) -> Result<(String, Vec<String>)> {
    let text = node.text();
    let (name, rest) = text.split_once('(').ok_or_else(|| {
        Error::UnsupportedGremlinArgument(format!("cannot read method from `{text}`"))
    })?;
    let args = rest.strip_suffix(')').ok_or_else(|| {
        Error::UnsupportedGremlinArgument(format!("unterminated argument list in `{text}`"))
    })?;
    let name = name.trim().to_string();
    let args = split_args(args)?;
    Ok((name, args))
}

fn split_args(input: &str) -> Result<Vec<String>> {
    let input = input.trim();
    if input.is_empty() {
        return Ok(Vec::new());
    }
    let mut args = Vec::new();
    let mut start = 0;
    let mut quote = None;
    let mut escaped = false;
    let mut depth = 0usize;
    for (index, ch) in input.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match quote {
            Some(_delimiter) if ch == '\\' => escaped = true,
            Some(delimiter) if ch == delimiter => quote = None,
            Some(_) => {}
            None => match ch {
                '\'' | '"' => quote = Some(ch),
                '(' | '[' | '{' => depth += 1,
                ')' | ']' | '}' => {
                    depth = depth.checked_sub(1).ok_or_else(|| {
                        Error::UnsupportedGremlinArgument("unbalanced argument delimiters".into())
                    })?;
                }
                ',' if depth == 0 => {
                    let arg = input[start..index].trim();
                    if arg.is_empty() {
                        return Err(Error::UnsupportedGremlinArgument("empty argument".into()));
                    }
                    args.push(arg.to_string());
                    start = index + ch.len_utf8();
                }
                _ => {}
            },
        }
    }
    if quote.is_some() || depth != 0 {
        return Err(Error::UnsupportedGremlinArgument(
            "unterminated argument".into(),
        ));
    }
    let arg = input[start..].trim();
    if arg.is_empty() {
        return Err(Error::UnsupportedGremlinArgument("empty argument".into()));
    }
    args.push(arg.to_string());
    Ok(args)
}

fn parse_text_literal(input: &str) -> Result<String> {
    match parse_literal(input)? {
        Value::Text(text) => Ok(text),
        _ => Err(Error::UnsupportedGremlinArgument(format!(
            "expected a string literal, got `{input}`"
        ))),
    }
}

fn parse_literal(input: &str) -> Result<Value> {
    let input = input.trim();
    if input.is_empty() {
        return Err(Error::UnsupportedGremlinValue("empty literal".into()));
    }
    if let Some(rest) = input.strip_prefix('\'') {
        return parse_string(rest, '\'');
    }
    if let Some(rest) = input.strip_prefix('"') {
        return parse_string(rest, '"');
    }
    match input {
        "true" => return Ok(Value::Boolean(true)),
        "false" => return Ok(Value::Boolean(false)),
        "null" => return Ok(Value::Null),
        _ => {}
    }
    if input.starts_with('[') || input.starts_with('{') {
        return Err(Error::UnsupportedGremlinValue(format!(
            "collection literal `{input}` is not supported in v0"
        )));
    }
    if let Some(integer) = input.strip_suffix('L').or_else(|| input.strip_suffix('l')) {
        return integer
            .parse::<i64>()
            .map(Value::Integer)
            .map_err(|_| Error::UnsupportedGremlinValue(input.into()));
    }
    if input.contains(['.', 'e', 'E']) {
        let value: f64 = input
            .parse()
            .map_err(|_| Error::UnsupportedGremlinValue(input.into()))?;
        if !value.is_finite() {
            return Err(Error::UnsupportedGremlinValue(format!(
                "non-finite number `{input}`"
            )));
        }
        Ok(Value::Real(value))
    } else {
        input
            .parse::<i64>()
            .map(Value::Integer)
            .map_err(|_| Error::UnsupportedGremlinValue(input.into()))
    }
}

fn parse_string(input: &str, delimiter: char) -> Result<Value> {
    let body = input
        .strip_suffix(delimiter)
        .ok_or_else(|| Error::UnsupportedGremlinValue(input.into()))?;
    let mut text = String::with_capacity(body.len());
    let mut chars = body.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            text.push(ch);
            continue;
        }
        let escaped = chars
            .next()
            .ok_or_else(|| Error::UnsupportedGremlinValue(input.into()))?;
        match escaped {
            'n' => text.push('\n'),
            'r' => text.push('\r'),
            't' => text.push('\t'),
            '\\' => text.push('\\'),
            '\'' => text.push('\''),
            '"' => text.push('"'),
            other => {
                text.push('\\');
                text.push(other);
            }
        }
    }
    Ok(Value::Text(text))
}

fn collect_chain<'a>(node: &'a ParseTree, out: &mut Vec<&'a ParseTree>) -> Result<()> {
    for child in node.children() {
        match rule_index(child) {
            Some(RULE_CHAIN) => collect_chain(child, out)?,
            Some(RULE_METHOD) => out.push(child),
            None if child.text() == "." => {}
            _ => return Err(Error::UnsupportedGremlinStep(child.text())),
        }
    }
    Ok(())
}

fn normalize_gremlin_text(input: &str) -> String {
    let mut normalized = String::with_capacity(input.len());
    let mut quote = None;
    let mut escaped = false;
    for ch in input.chars() {
        if escaped {
            normalized.push(ch);
            escaped = false;
            continue;
        }
        match quote {
            Some(_delimiter) if ch == '\\' => {
                normalized.push(ch);
                escaped = true;
            }
            Some(delimiter) if ch == delimiter => {
                normalized.push(ch);
                quote = None;
            }
            Some(_) => normalized.push(ch),
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                    normalized.push(ch);
                }
                ch if ch.is_whitespace() => {}
                ch => normalized.push(ch),
            },
        }
    }
    normalized
}

fn contains_unquoted_semicolon(input: &str) -> bool {
    let mut quote = None;
    let mut escaped = false;
    for ch in input.chars() {
        if escaped {
            escaped = false;
            continue;
        }
        match quote {
            Some(_delimiter) if ch == '\\' => escaped = true,
            Some(delimiter) if ch == delimiter => quote = None,
            Some(_) => {}
            None => match ch {
                '\'' | '"' => quote = Some(ch),
                ';' => return true,
                _ => {}
            },
        }
    }
    false
}

fn rule_index(node: &ParseTree) -> Option<usize> {
    match node {
        ParseTree::Rule(rule) => Some(rule.context().rule_index()),
        ParseTree::Terminal(_) | ParseTree::Error(_) => None,
    }
}

fn validate_label(label: &str) -> Result<()> {
    let valid_length = !label.is_empty() && label.len() <= 64;
    let valid_bytes = label.bytes().enumerate().all(|(index, byte)| {
        byte.is_ascii_alphabetic() || byte == b'_' || (index > 0 && byte.is_ascii_digit())
    });
    if valid_length && valid_bytes {
        Ok(())
    } else {
        Err(Error::InvalidGraphLabel(label.to_string()))
    }
}

impl GraphEngine {
    /// Parse and execute one standard Gremlin v0 traversal.
    pub fn gremlin(&self, query: &str) -> Result<GremlinResult> {
        GremlinQuery::parse(query)?.execute(self)
    }
}

#[cfg(test)]
mod budget_tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn deadline_failure_at_every_checkpoint_never_returns_partial_success() {
        let dir = tempfile::tempdir().unwrap();
        let graph = GraphEngine::open(dir.path()).unwrap();
        let mut vertex = Vertex::new(1);
        vertex.labels.push("person".into());
        vertex
            .properties
            .insert("name".into(), Value::Text("A".into()));
        graph.create_vertex(&vertex).unwrap();
        graph.create_edge(&Edge::new(1, 1, 1, "LOOP")).unwrap();
        for text in [
            "g.V()",
            "g.E()",
            "g.V(1).both().path()",
            "g.V(1).out().count()",
            "g.V(1).hasLabel('person').has('name').values('name')",
            "g.E(1).id()",
            "g.V(1).label()",
            "g.V(1).limit(1)",
        ] {
            let query = GremlinQuery::parse(text).unwrap();
            let calls = Cell::new(0);
            query
                .execute_checked(&graph, &|| {
                    calls.set(calls.get() + 1);
                    Ok(())
                })
                .unwrap();
            // Fail every checkpoint, including final-step and final result checks.
            // No sleep or dependence on thread scheduling / wall-clock timing.
            for fail_at in 1..=calls.get() {
                let current = Cell::new(0);
                let result = query.execute_checked(&graph, &|| {
                    current.set(current.get() + 1);
                    if current.get() == fail_at {
                        Err(Error::TraversalLimitExceeded("injected deadline".into()))
                    } else {
                        Ok(())
                    }
                });
                assert!(
                    matches!(result, Err(Error::TraversalLimitExceeded(_))),
                    "{text}, checkpoint {fail_at}"
                );
                assert_eq!(
                    current.get(),
                    fail_at,
                    "execution continued after cancellation"
                );
            }
        }
    }

    #[test]
    fn explicit_id_start_checks_cap_before_appending() {
        let dir = tempfile::tempdir().unwrap();
        let graph = GraphEngine::open(dir.path()).unwrap();
        graph.create_vertex(&Vertex::new(1)).unwrap();
        let query = GremlinQuery {
            start: GremlinStart::Vertices(vec![1; MAX_GREMLIN_ROWS + 1]),
            steps: vec![],
            explicit_limit: false,
        };
        assert!(matches!(
            query.execute(&graph),
            Err(Error::TraversalLimitExceeded(_))
        ));
        let bounded = GremlinQuery {
            steps: vec![GremlinStep::Limit(1)],
            explicit_limit: true,
            ..query
        };
        assert_eq!(
            bounded.execute(&graph).unwrap().rows,
            vec![GremlinRow::Vertex(1)]
        );
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use std::cell::Cell;
    use std::sync::Barrier;

    fn populate(graph: &GraphEngine) {
        for id in 1..=3 {
            let mut vertex = Vertex::new(id);
            vertex.labels.push("old".into());
            vertex
                .properties
                .insert("version".into(), Value::Integer(0));
            graph.create_vertex(&vertex).unwrap();
        }
        for (id, from, to, label) in [(9, 1, 2, "A"), (3, 1, 3, "Z"), (5, 2, 3, "A")] {
            graph.create_edge(&Edge::new(id, from, to, label)).unwrap();
        }
    }

    fn replace_graph(graph: &GraphEngine) {
        let mut transaction = graph.begin().unwrap();
        for id in 1..=3 {
            transaction.delete_vertex(id).unwrap();
        }
        for id in 1..=4 {
            let mut vertex = Vertex::new(id);
            vertex.labels.push("new".into());
            vertex
                .properties
                .insert("version".into(), Value::Integer(1));
            transaction.create_vertex(&vertex).unwrap();
        }
        transaction.create_edge(&Edge::new(3, 1, 4, "NEW")).unwrap();
        transaction.commit().unwrap();
    }

    #[test]
    fn old_view_keeps_points_scans_adjacency_and_properties_at_one_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let graph = GraphEngine::open(dir.path()).unwrap();
        populate(&graph);
        let view = graph.read_view();
        let sequence = view.sequence();
        let texts = [
            "g.V().values('version')",
            "g.V(3,1,1,99).label()",
            "g.E().label()",
            "g.E(9,3,9,99).id()",
            "g.V(1).out().path()",
            "g.V(3).in('A').id()",
            "g.V(2).both().id()",
            "g.V().limit(2).values('version')",
            "g.E().limit(2).id()",
            "g.V().hasLabel('old').has('version',0).count()",
            "g.V(1).out().out().values('version')",
        ];
        let queries: Vec<_> = texts
            .iter()
            .map(|text| GremlinQuery::parse(text).unwrap())
            .collect();
        let before: Vec<_> = queries
            .iter()
            .map(|q| {
                q.execute_on_read(&view.query_backend(), &|| Ok(()))
                    .unwrap()
            })
            .collect();
        std::thread::scope(|scope| scope.spawn(|| replace_graph(&graph)).join().unwrap());
        assert_eq!(view.sequence(), sequence);
        assert!(graph.read_view().sequence() > sequence);
        for (query, expected) in queries.iter().zip(before) {
            assert_eq!(
                query
                    .execute_on_read(&view.query_backend(), &|| Ok(()))
                    .unwrap(),
                expected
            );
            assert_ne!(query.execute(&graph).unwrap(), expected);
        }
    }

    #[test]
    fn concurrent_commit_at_every_execution_checkpoint_cannot_mix_snapshots() {
        // Synchronize the writer before continuing at each checkpoint; neither
        // sleeps nor a lucky thread schedule can make this test pass.
        for text in [
            "g.V().values('version')",
            "g.E().label()",
            "g.V(3,1,1).label()",
            "g.E(9,3,9).label()",
            "g.V(1).out().out().values('version')",
            "g.V(3).in('A').values('version')",
            "g.V(2).both().path()",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let graph = GraphEngine::open(dir.path()).unwrap();
            populate(&graph);
            let query = GremlinQuery::parse(text).unwrap();
            let calls = Cell::new(0);
            let expected = query
                .execute_checked(&graph, &|| {
                    calls.set(calls.get() + 1);
                    Ok(())
                })
                .unwrap();
            // Checkpoint 1 precedes snapshot acquisition. All later checkpoints
            // must observe the originally pinned sequence despite this commit.
            for pause_at in 2..=calls.get() {
                let current = Cell::new(0);
                let barrier = Barrier::new(2);
                let actual = std::thread::scope(|scope| {
                    let writer = scope.spawn(|| {
                        barrier.wait();
                        replace_graph(&graph);
                        barrier.wait();
                    });
                    let result = query.execute_checked(&graph, &|| {
                        current.set(current.get() + 1);
                        if current.get() == pause_at {
                            barrier.wait();
                            barrier.wait();
                        }
                        Ok(())
                    });
                    writer.join().unwrap();
                    result.unwrap()
                });
                assert_eq!(actual, expected, "{text} at checkpoint {pause_at}");
                assert_ne!(query.execute(&graph).unwrap(), expected);
                for id in 1..=4 {
                    graph.delete_vertex(id).unwrap();
                }
                populate(&graph);
            }
        }
    }
}

fn check_deadline(deadline: Instant) -> Result<()> {
    if Instant::now() >= deadline {
        Err(Error::TraversalLimitExceeded(
            "query deadline exceeded".into(),
        ))
    } else {
        Ok(())
    }
}

#[cfg(test)]
#[path = "graph_record_query_tests.rs"]
mod record_query_tests;

#[cfg(test)]
mod memory_overlap_tests {
    use super::*;

    #[test]
    fn individually_fitting_input_and_output_sets_cannot_bypass_overlap() {
        let dir = tempfile::tempdir().unwrap();
        let graph = GraphEngine::open(dir.path()).unwrap();
        for id in [1, 2] {
            let mut vertex = Vertex::new(id);
            vertex
                .properties
                .insert("p".into(), Value::Text("x".repeat(4096)));
            graph.create_vertex(&vertex).unwrap();
        }
        graph.create_edge(&Edge::new(1, 1, 2, "E")).unwrap();
        let view = graph.read_view();
        let mut individually = 0;
        for text in ["g.V(1,1)", "g.V(2,2)"] {
            let budget = Budget::new(MAX_GREMLIN_ACCOUNTED_BYTES);
            GremlinQuery::parse(text)
                .unwrap()
                .execute_on_read_budget(&view.query_backend(), &|| Ok(()), &budget)
                .unwrap();
            individually = individually.max(budget.peak());
            assert_eq!(budget.used(), 0);
        }
        let query = GremlinQuery::parse("g.V(1,1).out() ").unwrap();
        let tight = Budget::new(individually);
        assert!(matches!(
            query.execute_on_read_budget(&view.query_backend(), &|| Ok(()), &tight),
            Err(Error::TraversalLimitExceeded(_))
        ));
        assert_eq!(tight.used(), 0);
        let roomy = Budget::new(MAX_GREMLIN_ACCOUNTED_BYTES);
        assert_eq!(
            query
                .execute_on_read_budget(&view.query_backend(), &|| Ok(()), &roomy)
                .unwrap()
                .rows,
            vec![GremlinRow::Vertex(2), GremlinRow::Vertex(2)]
        );
        assert!(roomy.peak() > individually);
        assert_eq!(roomy.used(), 0);
    }
    #[test]
    #[ignore = "manual accounting high-water smoke benchmark"]
    fn accounted_high_water_smoke() {
        let dir = tempfile::tempdir().unwrap();
        let graph = GraphEngine::open(dir.path()).unwrap();
        for id in 0..10_000 {
            let mut vertex = Vertex::new(id);
            vertex.labels.push("V".into());
            vertex
                .properties
                .insert("n".into(), Value::Integer(id as i64));
            graph.create_vertex(&vertex).unwrap();
        }
        for id in 0..8 {
            graph.create_edge(&Edge::new(id, 0, 0, "E")).unwrap();
        }
        let mut short = Vertex::new(10_000);
        for id in 0..1000 {
            short.properties.insert(format!("p{id}"), Value::Null);
        }
        graph.create_vertex(&short).unwrap();
        let mut big = Vertex::new(10_001);
        big.properties
            .insert("big".into(), Value::Text("x".repeat(1024 * 1024)));
        graph.create_vertex(&big).unwrap();
        for id in 100..200 {
            graph.create_edge(&Edge::new(id, 1, 10_001, "BIG")).unwrap();
        }
        for text in [
            "g.V().limit(100).values('n')",
            "g.V().limit(1000).values('n')",
            "g.V(0).out().out().out().path()",
            "g.V(10000).count()",
            "g.V(1).out().count()",
        ] {
            let budget = Budget::new(MAX_GREMLIN_ACCOUNTED_BYTES);
            let result = GremlinQuery::parse(text).unwrap().execute_on_read_budget(
                &graph.read_view().query_backend(),
                &|| Ok(()),
                &budget,
            );
            println!(
                "{text}: peak_accounted_bytes={} rejected={}",
                budget.peak(),
                result.is_err()
            );
            assert_eq!(budget.used(), 0);
        }
        // Remove the extra benchmark records so the scan is exactly at row cap.
        graph.delete_vertex(10_000).unwrap();
        graph.delete_vertex(10_001).unwrap();
        let budget = Budget::new(MAX_GREMLIN_ACCOUNTED_BYTES);
        GremlinQuery::parse("g.V().count()")
            .unwrap()
            .execute_on_read_budget(&graph.read_view().query_backend(), &|| Ok(()), &budget)
            .unwrap();
        println!("g.V().count(): peak_accounted_bytes={}", budget.peak());
        assert_eq!(budget.used(), 0);
    }
}

#[cfg(test)]
mod value_map_parser_tests {
    use super::*;

    #[test]
    fn observed_value_map_uses_standard_terminal_syntax() {
        for text in [
            "g.V(1).valueMap('name','active')",
            "g.V(1).repeat(__.in('reports_to')).emit().times(32).valueMap('name','active')",
            "g.V(1).repeat(__.in('reports_to')).times(2).dedup().valueMap('姓名','country')",
        ] {
            let query = ObservedGremlinQuery::parse(text).unwrap();
            assert!(
                matches!(query.steps().last(), Some(ObservedGremlinStep::ValueMap(keys)) if keys.len() == 2)
            );
            assert!(matches!(
                GremlinQuery::parse(text),
                Err(Error::UnsupportedGremlinStep(_))
            ));
        }
        let query = ObservedGremlinQuery::parse(r"g.V(1).valueMap('姓名','a,b','a\'b')").unwrap();
        assert_eq!(
            query.steps(),
            &[ObservedGremlinStep::ValueMap(vec![
                "姓名".into(),
                "a,b".into(),
                "a'b".into(),
            ])]
        );
    }

    #[test]
    fn observed_value_map_rejects_unsupported_forms() {
        for text in [
            "g.V(1).valueMap()",
            "g.V(1).valueMap('')",
            "g.V(1).valueMap('name','name')",
            "g.V(1).valueMap('a','b','c','d','e','f','g','h','i')",
            "g.V(1).valueMap(true,'name')",
            "g.V(1).valueMap(false,'name')",
            "g.V(1).valueMap(1)",
            "g.V(1).valueMap(null)",
            "g.V(1).valueMap('name').count()",
            "g.V(1).valueMap('name').path()",
            "g.V(1).valueMap('name').dedup()",
            "g.V(1).valueMap('name').out()",
            "g.V(1).valueMap('name').valueMap('active')",
            "g.V(1).valueMap('name').by(__.unfold())",
            "g.V(1).count().valueMap('name')",
            "g.V(1).path().valueMap('name')",
        ] {
            assert!(
                ObservedGremlinQuery::parse(text).is_err(),
                "accepted {text}"
            );
        }
    }

    #[test]
    fn observed_value_map_key_bounds_count_utf8_bytes() {
        for key in ["a".repeat(64), "界".repeat(21)] {
            let text = format!("g.V(1).valueMap('{key}')");
            assert!(ObservedGremlinQuery::parse(&text).is_ok());
        }
        for key in ["a".repeat(65), "界".repeat(22)] {
            let text = format!("g.V(1).valueMap('{key}')");
            assert!(ObservedGremlinQuery::parse(&text).is_err());
        }
        assert!(
            ObservedGremlinQuery::parse("g.V(1).valueMap('a','b','c','d','e','f','g','h')").is_ok()
        );
    }
}

#[cfg(test)]
mod scalar_filter_parser_tests {
    use super::*;

    #[test]
    fn observed_is_maps_official_literal_ast_without_coercion() {
        for (literal, value) in [
            ("null", Value::Null),
            ("false", Value::Boolean(false)),
            ("true", Value::Boolean(true)),
            ("1", Value::Integer(1)),
            ("-9223372036854775808L", Value::Integer(i64::MIN)),
            ("9223372036854775807L", Value::Integer(i64::MAX)),
            ("1.0", Value::Real(1.0)),
            ("-0.0", Value::Real(-0.0)),
            ("'同值'", Value::Text("同值".into())),
            ("'a,b'", Value::Text("a,b".into())),
        ] {
            let text = format!("g.V().values('x').is({literal})");
            let query = ObservedGremlinQuery::parse(&text).unwrap();
            assert_eq!(query.steps().last(), Some(&ObservedGremlinStep::Is(value)));
            assert!(matches!(
                GremlinQuery::parse(&text),
                Err(Error::UnsupportedGremlinStep(_))
            ));
        }
        assert!(
            ObservedGremlinQuery::parse("g.E().id().is(1).dedup().is(1).limit(2).count()").is_ok()
        );
    }

    #[test]
    fn observed_is_rejects_predicates_collections_modulators_and_nonfinite() {
        for suffix in [
            "is()",
            "is(1,2)",
            "is(eq(1))",
            "is(P.eq(1))",
            "is(gt(1))",
            "is(within(1,2))",
            "is([1,2])",
            "is(1e999)",
            "is(9223372036854775808L)",
            "is(1).by('x')",
            "count().is(1)",
        ] {
            let text = format!("g.V(999).id().{suffix}");
            assert!(
                ObservedGremlinQuery::parse(&text).is_err(),
                "accepted {text}"
            );
        }
    }
}

#[cfg(test)]
mod range_parser_tests {
    use super::*;

    #[test]
    fn observed_range_maps_official_halfopen_ast_without_legacy_expansion() {
        for (low, high) in [(0, 0), (0, 1), (1, 1), (2, 8), (0, 1000), (1000, 1000)] {
            let text = format!("g.V().range({low}L,{high}L)");
            let query = ObservedGremlinQuery::parse(&text).unwrap();
            assert_eq!(query.steps(), &[ObservedGremlinStep::Range { low, high }]);
            assert!(query.explicit_limit);
            assert!(matches!(
                GremlinQuery::parse(&text),
                Err(Error::UnsupportedGremlinStep(_))
            ));
        }
        for text in [
            "g.E().range(1,2).inV().id().range(0,1).count()",
            "g.V().range(0,0).out().path()",
            "g.V().id().range(0,1000).is(1).dedup().limit(1)",
            "g.V().range(0,1000).valueMap('name')",
        ] {
            assert!(ObservedGremlinQuery::parse(text).is_ok(), "rejected {text}");
        }
    }

    #[test]
    fn observed_range_rejects_unbounded_scoped_and_invalid_arguments() {
        for suffix in [
            "range()",
            "range(1)",
            "range(1,2,3)",
            "range(local,0,1)",
            "range(global,0,1)",
            "range(Scope.global,0,1)",
            "range(-1,1)",
            "range(0,-1)",
            "range(2,1)",
            "range(0,1001)",
            "range(1001,1001)",
            "range(0,9223372036854775807L)",
            "range(0,9223372036854775808L)",
            "range(0.0,1)",
            "range(0,1.0)",
            "range('0',1)",
            "range(0,true)",
            "range(0,null)",
            "range(0,1).by('x')",
            "count().range(0,1)",
            "path().range(0,1)",
            "valueMap('x').range(0,1)",
            "repeat(out().range(0,1)).times(2)",
        ] {
            let text = format!("g.V(999).{suffix}");
            assert!(
                ObservedGremlinQuery::parse(&text).is_err(),
                "accepted {text}"
            );
        }
    }
}

#[cfg(test)]
mod path_filter_parser_tests {
    use super::*;

    #[test]
    fn path_filters_use_official_no_argument_ast_without_legacy_expansion() {
        for (name, step) in [
            ("simplePath", ObservedGremlinStep::SimplePath),
            ("cyclicPath", ObservedGremlinStep::CyclicPath),
        ] {
            let text = format!("g.V().{name}()");
            let query = ObservedGremlinQuery::parse(&text).unwrap();
            assert_eq!(query.steps(), &[step]);
            assert!(!query.explicit_limit);
            assert!(matches!(
                GremlinQuery::parse(&text),
                Err(Error::UnsupportedGremlinStep(_))
            ));
            for suffix in [
                format!("{name}(1)"),
                format!("{name}(local)"),
                format!("{name}().by('name')"),
                format!("{name}().from('a')"),
                format!("{name}().to('b')"),
                format!("repeat(out().{name}()).times(2)"),
                format!("path().{name}()"),
                format!("count().{name}()"),
                format!("valueMap('x').{name}()"),
            ] {
                let text = format!("g.V(999).{suffix}");
                assert!(ObservedGremlinQuery::parse(&text).is_err(), "{text}");
            }
        }
        for text in [
            "g.V().simplePath().outE().cyclicPath().inV().path()",
            "g.E().simplePath().bothV().cyclicPath().count()",
            "g.V().repeat(out()).times(2).emit().simplePath().id().dedup()",
        ] {
            assert!(ObservedGremlinQuery::parse(text).is_ok(), "{text}");
        }
    }
}
