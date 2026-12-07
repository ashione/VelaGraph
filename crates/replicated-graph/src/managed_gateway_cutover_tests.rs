//! Caller-side publication protocol for one synthetic two-row source transaction.
//! The route is a managed vertex. All readers follow its exact data version.
use super::*;
use crate::remote::query::QualifiedElement;

const ROUTE: u64 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Publication {
    generation: i64,
    source_cut: i64,
    mapping: i64,
    graph_version: u64,
}

impl Publication {
    fn fields(self) -> BTreeMap<String, Value> {
        [
            ("generation", self.generation),
            ("source_cut", self.source_cut),
            ("mapping", self.mapping),
            ("graph_version", self.graph_version.try_into().unwrap()),
        ]
        .map(|(name, n)| (name.to_owned(), Value::Integer(n)))
        .into()
    }

    fn rows(self) -> [u64; 2] {
        // Physical vertex IDs differ across builds, while the source keys stay the same.
        let base = u64::try_from(self.generation).unwrap() * 10;
        [base, base + 1]
    }
}

async fn submit(g: &Gateway, id: u8, mutation: Mutation) -> Result<Reply> {
    call(
        g,
        Operation::Submit(Write {
            external_id: [id; 16],
            mutation,
        }),
    )
    .await
}

fn create_record(id: u64, properties: BTreeMap<String, Value>) -> Mutation {
    let mut record = vertex(id);
    record.properties = properties;
    Mutation::CreateVertex {
        partition: 7,
        vertex: record,
    }
}

async fn write_amount(g: &Gateway, id: u8, row: u64, amount: i64, create_new: bool) -> u64 {
    let set = BTreeMap::from([("amount".into(), Value::Integer(amount))]);
    let mutation = if create_new {
        create_record(row, set)
    } else {
        Mutation::PatchVertex {
            vertex: entity(7, row),
            patch: Patch {
                set,
                remove: Default::default(),
            },
        }
    };
    committed(&submit(g, id, mutation).await.unwrap()).1
}

async fn traverse_rows(g: &Gateway, session: &Session, text: String) -> Vec<QueryRow> {
    match call(
        g,
        Operation::Traverse {
            session: session.clone(),
            query: query(7, &text),
        },
    )
    .await
    .unwrap()
    {
        Reply::Traverse {
            session: actual,
            data,
            ..
        } => {
            assert_eq!(actual, *session);
            data.rows
        }
        other => panic!("expected fixed traversal, got {other:?}"),
    }
}

async fn route(g: &Gateway) -> Publication {
    let session = open(g, None).await;
    let rows = traverse_rows(
        g,
        &session,
        format!("g.V({ROUTE}).valueMap('generation','source_cut','mapping','graph_version')"),
    )
    .await;
    close(g, session).await;
    decode_route(&rows)
}

fn decode_route(rows: &[QueryRow]) -> Publication {
    let [QueryRow::PropertyMap { source, properties }] = rows else {
        panic!("invalid route: {rows:?}")
    };
    assert_eq!(
        *source,
        QualifiedElement::Vertex {
            partition: 7,
            id: ROUTE
        }
    );
    let field = |name: &str| match properties[name].as_slice() {
        [Value::Integer(n)] => *n,
        other => panic!("invalid {name}: {other:?}"),
    };
    Publication {
        generation: field("generation"),
        source_cut: field("source_cut"),
        mapping: field("mapping"),
        graph_version: field("graph_version").try_into().unwrap(),
    }
}

// Independent source oracle for complete transactions at 41 and 44.
async fn complete(g: &Gateway, session: &Session, cut: Publication) -> bool {
    assert_eq!(session.version, cut.graph_version);
    let amounts = match cut.source_cut {
        41 => [110, 90],
        44 => [85, 115],
        other => panic!("unknown source transaction {other}"),
    };
    let [a, b] = cut.rows();
    let actual = traverse_rows(g, session, format!("g.V({a},{b}).values('amount')")).await;
    let expected: Vec<_> = [a, b]
        .into_iter()
        .zip(amounts)
        .map(|(id, n)| {
            value(
                QualifiedElement::Vertex { partition: 7, id },
                Value::Integer(n),
            )
        })
        .collect();
    actual == expected
}

async fn verified_switch(
    g: &Gateway,
    expected: Publication,
    target: Publication,
) -> Option<Mutation> {
    if expected.source_cut != target.source_cut {
        return None;
    }
    let session = open(g, Some(target.graph_version)).await;
    let valid = complete(g, &session, target).await;
    close(g, session).await;
    valid.then(|| replace_route(expected, target))
}

fn replace_route(expected: Publication, next: Publication) -> Mutation {
    Mutation::PatchVertexIf {
        vertex: entity(7, ROUTE),
        conditions: expected
            .fields()
            .into_iter()
            .map(|(k, v)| (k, PropertyCondition::Value(v)))
            .collect(),
        patch: Patch {
            set: next.fields(),
            remove: Default::default(),
        },
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_advance_between_verification_and_switch_rejects_stale_cutover() {
    let _test = TEST_GATE.lock().await;
    let f = Fixture::new().await;
    let g = f.gateway().await;
    write_amount(&g, 1, 10, 110, true).await;
    let active = Publication {
        generation: 1,
        source_cut: 41,
        mapping: 1,
        graph_version: write_amount(&g, 2, 11, 90, true).await,
    };
    committed(
        &submit(&g, 3, create_record(ROUTE, active.fields()))
            .await
            .unwrap(),
    );
    write_amount(&g, 4, 20, 110, true).await;
    let candidate = Publication {
        generation: 2,
        source_cut: 41,
        mapping: 2,
        graph_version: write_amount(&g, 5, 21, 90, true).await,
    };

    let selected = route(&g).await;
    assert_eq!(selected, active);
    let in_flight = open(&g, Some(selected.graph_version)).await;
    assert!(complete(&g, &in_flight, selected).await);
    let (validated, wait_validation) = tokio::sync::oneshot::channel();
    let (advanced, wait_advance) = tokio::sync::oneshot::channel();
    let stale_publisher = async {
        let expected = route(&g).await;
        let prepared = verified_switch(&g, expected, candidate).await.unwrap();
        validated.send(()).unwrap();
        wait_advance.await.unwrap();
        assert_eq!(
            submit(&g, 9, prepared).await,
            Err(Error::PreconditionFailed)
        );
    };
    let active_writer = async {
        wait_validation.await.unwrap();
        write_amount(&g, 6, 10, 85, false).await;
        let next = Publication {
            source_cut: 44,
            graph_version: write_amount(&g, 7, 11, 115, false).await,
            ..active
        };
        committed(&submit(&g, 8, replace_route(active, next)).await.unwrap());
        advanced.send(()).unwrap();
        next
    };
    let ((), current) = tokio::join!(stale_publisher, active_writer);
    assert_eq!(route(&g).await, current);
    let current_view = open(&g, Some(current.graph_version)).await;
    assert!(complete(&g, &current_view, current).await);
    close(&g, current_view).await;

    // Even a matching claimed frontier is insufficient while the second row is stale.
    assert!(verified_switch(&g, current, candidate).await.is_none());
    let partial = Publication {
        source_cut: 44,
        graph_version: write_amount(&g, 10, 20, 85, false).await,
        ..candidate
    };
    assert!(verified_switch(&g, current, partial).await.is_none());
    assert_eq!(route(&g).await, current);
    let caught_up = Publication {
        graph_version: write_amount(&g, 11, 21, 115, false).await,
        ..partial
    };
    // In the race the frontier and the data version moved together. Isolate
    // each condition so dropping one from the public write cannot pass the test.
    for (id, mismatched) in [
        (
            13,
            Publication {
                source_cut: 41,
                ..current
            },
        ),
        (
            14,
            Publication {
                generation: 2,
                ..current
            },
        ),
        (
            15,
            Publication {
                mapping: 2,
                ..current
            },
        ),
        (
            16,
            Publication {
                graph_version: active.graph_version,
                ..current
            },
        ),
    ] {
        assert_eq!(
            submit(&g, id, replace_route(mismatched, caught_up)).await,
            Err(Error::PreconditionFailed)
        );
    }
    assert_eq!(route(&g).await, current);
    let switch = verified_switch(&g, current, caught_up).await.unwrap();
    committed(&submit(&g, 12, switch).await.unwrap());

    let selected_after = route(&g).await;
    assert_eq!(selected_after, caught_up);
    let fresh = open(&g, Some(selected_after.graph_version)).await;
    assert!(complete(&g, &fresh, selected_after).await);
    assert!(complete(&g, &in_flight, selected).await);
    close(&g, fresh).await;
    close(&g, in_flight).await;
    g.shutdown().await;
    f.stop().await;
}

#[cfg(feature = "projection-restore")]
#[path = "managed_gateway_shared_cutover_tests.rs"]
mod shared;
