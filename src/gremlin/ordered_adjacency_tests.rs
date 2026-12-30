use super::*;
use std::cell::RefCell;

// Run identical visits with and without the hint, including streams that a
// conforming directional RocksDB cursor would never return.
struct Scan<'a> {
    ordered: bool,
    edges: &'a [(u64, u64)],
    reads: RefCell<Vec<u64>>,
}

impl QueryReadBackend for Scan<'_> {
    fn ordered_adjacency(&self) -> bool {
        self.ordered
    }

    fn get_vertex(&self, id: u64, budget: &Budget) -> Result<Option<Accounted<Vertex>>> {
        self.reads.borrow_mut().push(id);
        match id {
            98 => Ok(None),
            99 => Err(Error::CorruptData("bad target".into())),
            _ => Ok(Some(Accounted::new(
                Vertex::new(id),
                budget.reserve(query_memory::RECORD_BASE)?,
            ))),
        }
    }

    fn visit_adjacent_edges(
        &self,
        id: u64,
        incoming: bool,
        _: Option<&str>,
        check: &mut impl FnMut() -> Result<()>,
        visit: &mut impl FnMut(Accounted<Edge>) -> Result<()>,
        budget: &Budget,
    ) -> Result<()> {
        for &(edge, target) in self.edges {
            check()?;
            let (from, to) = if incoming { (target, id) } else { (id, target) };
            visit(Accounted::new(
                Edge::new(edge, from, to, "link"),
                budget.reserve(query_memory::RECORD_BASE)?,
            ))?;
        }
        Ok(())
    }

    fn get_edge(&self, _: u64, _: &Budget) -> Result<Option<Accounted<Edge>>> {
        unreachable!()
    }
    fn scan_vertices_checked(
        &self,
        _: usize,
        _: &mut impl FnMut() -> Result<()>,
        _: &Budget,
    ) -> Result<(AccountedVec<Accounted<Vertex>>, bool)> {
        unreachable!()
    }
    fn scan_edges_checked(
        &self,
        _: usize,
        _: &mut impl FnMut() -> Result<()>,
        _: &Budget,
    ) -> Result<(AccountedVec<Accounted<Edge>>, bool)> {
        unreachable!()
    }
}

#[derive(Debug, PartialEq)]
struct Observation {
    paths: Vec<(usize, Vec<PathElement>)>,
    reads: Vec<u64>,
    live_at_checks: Vec<usize>,
    peak: usize,
    error: Option<String>,
}

fn run(edges: &[(u64, u64)], direction: Direction, ordered: bool, limit: usize) -> Observation {
    let backend = Scan {
        ordered,
        edges,
        reads: RefCell::default(),
    };
    let budget = Budget::new(limit);
    let checkpoints = RefCell::new(Vec::new());
    let mut paths = Vec::new();
    let result = BoundedWalk {
        starts: &[1, 1],
        direction,
        edge_label: None,
        min_hops: 1,
        max_hops: 1,
    }
    .visit(
        &backend,
        &|| {
            checkpoints.borrow_mut().push(budget.used());
            Ok(())
        },
        &budget,
        |i, _, path| {
            paths.push((i, path.to_vec()));
            Ok(())
        },
    );
    assert_eq!(budget.used(), 0);
    Observation {
        paths,
        reads: backend.reads.into_inner(),
        live_at_checks: checkpoints.into_inner(),
        peak: budget.peak(),
        error: result.err().map(|e| e.to_string()),
    }
}

#[test]
fn ordered_adjacency_preserves_paths_duplicate_checks_and_live_reservations() {
    let ordered = [
        (0, 1),
        (1, 2),
        (2, 2),
        (3, 98),
        (4, 3),
        (5, 1),
        (u64::MAX, 4),
    ];
    let reversed = [(2, 2), (4, 3), (1, 1), (2, 99), (5, 2)];
    let repeated = [(1, 98), (1, 2), (1, 99), (2, 2)];
    for edges in [ordered.as_slice(), &reversed, &repeated] {
        for direction in [Direction::Out, Direction::In, Direction::Both] {
            let baseline = run(edges, direction, false, MAX_GREMLIN_ACCOUNTED_BYTES);
            assert_eq!(baseline.error, None);
            let peak = baseline.peak;
            assert_eq!(run(edges, direction, true, peak), baseline);
            let tight = run(edges, direction, false, peak - 1);
            assert!(tight.error.is_some());
            assert_eq!(run(edges, direction, true, peak - 1), tight);
        }
    }
}

#[test]
fn ordered_adjacency_keeps_failure_order_before_and_after_fallback() {
    for edges in [[(0, 2), (1, 3), (2, 99)], [(2, 2), (4, 3), (1, 99)]] {
        let baseline = run(&edges, Direction::Out, false, MAX_GREMLIN_ACCOUNTED_BYTES);
        assert!(baseline.error.is_some());
        assert_eq!(
            run(&edges, Direction::Out, true, MAX_GREMLIN_ACCOUNTED_BYTES),
            baseline
        );
    }
}
