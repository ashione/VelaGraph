//! Level-wise access to the same indexed expansion and paths used by Gremlin.
use super::{
    expand, vertex_row, AccountedVec, Budget, Error, PathElement, QueryReadBackend, Result,
};
use super::{Element, Row, MAX_GREMLIN_EDGE_STEPS, MAX_GREMLIN_ROWS};
use crate::{TraversalDirection, Vertex};

/// Traverse each input position independently, in order. Emit all walks
/// of length min_hops..=max_hops, including the start iff min_hops is zero.
#[derive(Clone, Copy, Debug)]
pub struct BoundedWalk<'a> {
    /// One to 64 vertex IDs. Duplicates retain their input positions.
    pub starts: &'a [u64],
    /// Follow outgoing, incoming or either direction at every step.
    pub direction: TraversalDirection,
    /// Exact label for every hop, or all labels when absent.
    pub edge_label: Option<&'a str>,
    /// First depth to emit. Zero emits a singleton for a visible start.
    pub min_hops: u8,
    /// Last depth to expand to, at most three.
    pub max_hops: u8,
}

impl BoundedWalk<'_> {
    // Keep the full frontier alive only until the next expansion. The callback
    // borrows vertices and paths while their original reservations are live.
    pub(crate) fn visit(
        self,
        graph: &impl QueryReadBackend,
        check: &dyn Fn() -> Result<()>,
        budget: &Budget,
        mut emit: impl FnMut(usize, &Vertex, &[PathElement]) -> Result<()>,
    ) -> Result<()> {
        if self.min_hops > self.max_hops || usize::from(self.max_hops) > MAX_GREMLIN_EDGE_STEPS {
            return Err(Error::InvalidTraversal("invalid walk depth".into()));
        }
        if let Some(label) = self.edge_label {
            if label.len() > crate::graph::MAX_LABEL_LEN {
                return Err(Error::InvalidTraversal("walk label too long".into()));
            }
            crate::graph::validate_label(label)?;
        }
        let _control = budget.reserve(crate::query_memory::CONTROL_BYTES)?;
        let mut remaining = MAX_GREMLIN_ROWS;
        for (index, &id) in self.starts.iter().enumerate() {
            check()?;
            let Some(start) = graph.query_vertex(id, budget)? else {
                continue;
            };
            let mut level = AccountedVec::new(budget);
            level.push(vertex_row(start, budget)?)?;
            for depth in 0..=self.max_hops {
                if level.len() == 0 {
                    break;
                }
                remaining = remaining.checked_sub(level.len()).ok_or_else(|| {
                    Error::TraversalLimitExceeded("walk visited row limit".into())
                })?;
                if depth >= self.min_hops {
                    for row in level.iter() {
                        check()?;
                        let Row::Element(Element::Vertex(vertex), path) = &row.value else {
                            return Err(super::invalid_traverser("walk", "a vertex"));
                        };
                        emit(index, vertex, path)?;
                    }
                }
                if depth < self.max_hops {
                    level = expand(graph, level, self.direction, self.edge_label, check, budget)?;
                }
            }
        }
        check()
    }
}
