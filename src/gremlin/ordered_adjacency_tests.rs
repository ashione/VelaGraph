use super::*;
use query_memory::{Reservation, CONTROL_BYTES, MAP_ENTRY, PATH_ITEM, RECORD_BASE};
use std::cell::RefCell;
use std::mem::size_of;

const ROW: usize = size_of::<Accounted<Row<'static>>>();
const SLOT: usize = size_of::<(u64, (Accounted<Row<'static>>, Reservation))>();
const SOURCE: usize = CONTROL_BYTES + RECORD_BASE + PATH_ITEM + 4 * ROW;
const ENTRY: usize = RECORD_BASE + 3 * PATH_ITEM + MAP_ENTRY;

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
enum Failure {
    Cancelled,
    Limit(String),
    Corrupt(String),
}

#[derive(Debug, PartialEq)]
struct Observation {
    paths: Vec<(usize, Vec<PathElement>)>,
    reads: Vec<u64>,
    live_at_checks: Vec<usize>,
    peak: usize,
    error: Option<Failure>,
}

fn run(edges: &[(u64, u64)], direction: Direction, ordered: bool, limit: usize) -> Observation {
    run_until(edges, direction, ordered, limit, None)
}

fn run_until(
    edges: &[(u64, u64)],
    direction: Direction,
    ordered: bool,
    limit: usize,
    cancel_at: Option<usize>,
) -> Observation {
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
            let mut checkpoints = checkpoints.borrow_mut();
            checkpoints.push(budget.used());
            if Some(checkpoints.len()) == cancel_at {
                return Err(Error::ExecutionCancelled);
            }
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
        error: result.err().map(|e| match e {
            Error::ExecutionCancelled => Failure::Cancelled,
            Error::TraversalLimitExceeded(msg) => Failure::Limit(msg),
            Error::CorruptData(msg) => Failure::Corrupt(msg),
            other => panic!("unexpected error: {other:?}"),
        }),
    }
}

// Annotate the map trace with the expected prefix capacity after each
// edge visit. Every other charge and the order of reads must match exactly.
fn with_prefix_slots(
    mut baseline: Observation,
    edges: &[(u64, u64)],
    after_visit: &[usize],
    peak: usize,
) -> Observation {
    assert_eq!(edges.len(), after_visit.len());
    let mut slots = vec![0; 2]; // start and source
    let mut capacity = 0;
    for (&(_, target), &next) in edges.iter().zip(after_visit) {
        // Before and after acquiring the edge.
        slots.extend([capacity; 2]);
        // In these fixtures 98 is missing and 99 is corrupt or skipped as
        // a duplicate. Only visible targets reach the pre-insertion check.
        if !matches!(target, 98 | 99) {
            // Fallback frees the prefix before reading the target.
            slots.push(if next == 0 { 0 } else { capacity });
        }
        capacity = next;
    }
    if baseline.error.is_none() {
        let count = baseline.paths.len() / 2;
        slots.resize(slots.len() + count, capacity); // before each push
        slots.resize(slots.len() + 1 + count, 0); // expansion complete and emit
        slots.extend_from_within(..); // identical second start
        slots.push(0); // final check
    }
    assert_eq!(slots.len(), baseline.live_at_checks.len());
    for (bytes, count) in baseline.live_at_checks.iter_mut().zip(slots) {
        *bytes += count * SLOT;
    }
    baseline.peak = peak;
    baseline
}

#[test]
fn ordered_adjacency_reserves_capacity_before_growth_and_through_transfer() {
    let edges = [(0, 1), (1, 2), (2, 2), (3, 3), (4, 1)];
    for (count, capacity) in [(1, 4), (4, 4), (5, 8)] {
        let edges = &edges[..count];
        let scan = SOURCE + count * ENTRY + RECORD_BASE + capacity * SLOT;
        let output = SOURCE + count * ENTRY + capacity * SLOT;
        // The first output allocation overlaps every map fee. The fifth
        // grows the destination after four map fees have been released.
        let mut peak = scan.max(output + 4 * ROW);
        if count == 5 {
            peak = peak.max(output + 8 * ROW - 4 * MAP_ENTRY);
        }
        let baseline = run(edges, Direction::Out, false, MAX_GREMLIN_ACCOUNTED_BYTES);
        assert_eq!(baseline.peak + capacity * SLOT, peak);
        let capacities = [4, 4, 4, 4, 8];
        let expected = with_prefix_slots(baseline, edges, &capacities[..count], peak);
        assert_eq!(run(edges, Direction::Out, true, peak), expected);

        let rejected = run(edges, Direction::Out, true, scan - 1);
        assert!(matches!(rejected.error, Some(Failure::Limit(_))));
        assert!(rejected.paths.is_empty());
        // No transfer check is reached. On growth, the old slot count
        // remains in force when the additional four slots are denied.
        assert_eq!(rejected.live_at_checks.len(), 2 + 3 * count);
        let denied = if count == 4 { MAP_ENTRY } else { 4 * SLOT };
        assert_eq!(rejected.peak, scan - denied);
        let rejected = run(edges, Direction::Out, true, peak - 1);
        assert!(matches!(rejected.error, Some(Failure::Limit(_))));
        assert!(rejected.paths.is_empty());
        assert!(rejected.live_at_checks.len() > 2 + 3 * count);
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
    for (edges, slots, fallback_rows) in [
        (ordered.as_slice(), [4, 4, 4, 4, 4, 8, 8].as_slice(), None),
        (&reversed, &[4, 4, 0, 0, 0], Some(2)),
        (&repeated, &[0, 4, 0, 0], Some(1)),
    ] {
        for direction in [Direction::Out, Direction::In, Direction::Both] {
            let baseline = run(edges, direction, false, MAX_GREMLIN_ACCOUNTED_BYTES);
            assert_eq!(baseline.error, None);
            let map_peak = baseline.peak;
            let tight = run(edges, direction, false, map_peak - 1);
            assert!(matches!(tight.error, Some(Failure::Limit(_))));
            let expected = if matches!(direction, Direction::Both) {
                assert_eq!(run(edges, direction, true, map_peak - 1), tight);
                baseline
            } else {
                let peak = match fallback_rows {
                    Some(n) => map_peak.max(SOURCE + n * ENTRY + RECORD_BASE + 4 * SLOT),
                    None => map_peak + 8 * SLOT,
                };
                with_prefix_slots(baseline, edges, slots, peak)
            };
            assert_eq!(run(edges, direction, true, expected.peak), expected);
            for limit in [map_peak - 1, expected.peak - 1] {
                assert!(matches!(
                    run(edges, direction, true, limit).error,
                    Some(Failure::Limit(_))
                ));
            }
            for check in 1..=expected.live_at_checks.len() {
                let stopped = run_until(edges, direction, true, expected.peak, Some(check));
                assert_eq!(stopped.error, Some(Failure::Cancelled));
                assert_eq!(stopped.live_at_checks, expected.live_at_checks[..check]);
            }
        }
    }
}

#[test]
fn ordered_adjacency_keeps_failure_order_before_and_after_fallback() {
    for (edges, slots) in [
        ([(0, 2), (1, 3), (2, 99)], [4, 4, 4]),
        ([(2, 2), (4, 3), (1, 99)], [4, 4, 0]),
    ] {
        let baseline = run(&edges, Direction::Out, false, MAX_GREMLIN_ACCOUNTED_BYTES);
        assert_eq!(baseline.error, Some(Failure::Corrupt("bad target".into())));
        let peak = SOURCE + 2 * ENTRY + RECORD_BASE + 4 * SLOT;
        assert_eq!(
            run(&edges, Direction::Out, true, peak),
            with_prefix_slots(baseline, &edges, &slots, peak)
        );
    }
}
