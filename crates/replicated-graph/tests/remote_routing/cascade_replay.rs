use super::*;

pub(super) fn verify(resolver: &RouteResolver) -> anyhow::Result<()> {
    let view = || resolver.read_view(2, BUDGET);
    for id in [21, 22, 23] {
        resolver.commit_prepared(&view()?.prepare_create_vertex(&Vertex::new(id))?, BUDGET)?;
    }
    let incoming = Edge::new(81, 22, 21, "link");
    let outgoing = Edge::new(82, 21, 23, "link");
    let loop_edge = Edge::new(83, 21, 21, "link");
    let unrelated = Edge::new(84, 22, 23, "link");
    for edge in [&incoming, &outgoing, &unrelated] {
        resolver.commit_prepared(&view()?.prepare_create_edge(edge)?, BUDGET)?;
    }

    let id = [91; 16];
    let stale = view()?.prepare_delete_vertex_with_id(21, id)?;
    resolver.commit_prepared(&view()?.prepare_create_edge(&loop_edge)?, BUDGET)?;
    assert!(matches!(
        resolver.commit_prepared(&stale, BUDGET),
        Err(RouteError::Storage(StorageNodeError::Conflict { .. }))
    ));
    let before = view()?;
    assert_eq!(before.sequence(), stale.expected_sequence() + 1);
    let deletion = before.prepare_delete_vertex_with_id(21, id)?;
    let other = before.prepare_delete_vertex_with_id(22, id)?;
    assert_eq!(deletion.request_id(), id);
    assert_eq!(deletion.expected_sequence(), before.sequence());
    resolver.commit_prepared(&deletion, BUDGET)?;

    let after = view()?;
    assert_eq!(after.sequence(), before.sequence() + 1);
    assert_eq!(before.get_vertex(21)?, Some(Vertex::new(21)));
    assert_eq!(after.get_vertex(21)?, None);
    for edge in [incoming, outgoing, loop_edge] {
        assert_eq!(before.get_edge(edge.id)?, Some(edge.clone()));
        assert_eq!(after.get_edge(edge.id)?, None);
    }
    assert_eq!(after.get_vertex(22)?, Some(Vertex::new(22)));
    assert_eq!(after.get_vertex(23)?, Some(Vertex::new(23)));
    assert_eq!(after.get_edge(unrelated.id)?, Some(unrelated));
    for q in ["g.V(22).out('link').count()", "g.V(23).in('link').count()"] {
        assert_eq!(before.execute_gremlin(q)?.rows, vec![GremlinRow::Count(2)]);
        assert_eq!(after.execute_gremlin(q)?.rows, vec![GremlinRow::Count(1)]);
    }
    assert!(matches!(
        resolver.commit_prepared(&other, BUDGET),
        Err(RouteError::Storage(StorageNodeError::IdempotencyConflict(actual))) if actual == id
    ));

    // A delayed redelivery must acknowledge the original delete even after
    // the same numeric vertex ID and a new incident edge have been inserted.
    let mut replacement = Vertex::new(21);
    replacement.labels.push("replacement".into());
    resolver.commit_prepared(&after.prepare_create_vertex(&replacement)?, BUDGET)?;
    let new_edge = Edge::new(85, 21, 22, "new");
    resolver.commit_prepared(&view()?.prepare_create_edge(&new_edge)?, BUDGET)?;
    resolver.commit_prepared(&deletion, BUDGET)?;
    let current = view()?;
    assert_eq!(current.sequence(), after.sequence() + 2);
    assert_eq!(current.get_vertex(21)?, Some(replacement));
    assert_eq!(current.get_edge(new_edge.id)?, Some(new_edge));
    Ok(())
}
