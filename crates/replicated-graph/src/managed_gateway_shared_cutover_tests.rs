//! The caller resolves the managed route and opens its immutable data version on one channel.
use super::super::projection::{test_publication, SingleEventLog};
use super::*;
use crate::routing::{directory::GraphGeneration, projection::ProjectionTarget};
use projection_proto::{
    observe_response::Outcome, projection_service_client::ProjectionServiceClient,
};
use tonic::transport::Channel;
use velagraph::{
    ordered_projection::{
        replay::{Event, Position},
        Entry, RowChange,
    },
    ExecutionControl,
};

const TIMEOUT: Duration = Duration::from_secs(10);

struct Reader(GatewayClient);

impl Reader {
    async fn call(&self, op: Operation) -> Reply {
        self.0.request(op, TIMEOUT).await.unwrap()
    }

    async fn open(&self, version: Option<u64>) -> Session {
        let Reply::OpenSession(s) = self
            .call(Operation::OpenSession {
                version,
                ttl_millis: 60000,
            })
            .await
        else {
            panic!("expected fixed session");
        };
        if let Some(expected) = version {
            assert_eq!(s.version, expected);
        }
        s
    }

    async fn rows(&self, s: &Session, partition: u32, text: &str) -> Vec<QueryRow> {
        let q = query(partition, text);
        let Reply::Traverse {
            session,
            query,
            data,
        } = self
            .call(Operation::Traverse {
                session: s.clone(),
                query: q.clone(),
            })
            .await
        else {
            panic!("expected fixed rows");
        };
        assert_eq!((session, query), (s.clone(), q));
        data.rows
    }

    async fn close(&self, session: Session) {
        assert_eq!(
            self.call(Operation::Close {
                session: session.clone()
            })
            .await,
            Reply::Close(session)
        );
    }

    async fn selected(&self) -> Publication {
        let s = self.open(None).await;
        let rows = self
            .rows(
                &s,
                7,
                &format!(
                    "g.V({ROUTE}).valueMap('generation','source_cut','mapping','graph_version')"
                ),
            )
            .await;
        self.close(s).await;
        decode_route(&rows)
    }

    async fn enter(&self) -> (Publication, Session) {
        let p = self.selected().await;
        (p, self.open(Some(p.graph_version)).await)
    }

    async fn write(&self, id: u8, mutation: Mutation) -> u64 {
        committed(
            &self
                .call(Operation::Submit(Write {
                    external_id: [id; 16],
                    mutation,
                }))
                .await,
        )
        .1
    }

    async fn amount(&self, s: &Session, partition: u32, id: u64) -> i64 {
        let rows = self
            .rows(s, partition, &format!("g.V({id}).values('amount')"))
            .await;
        let [QueryRow::Value {
            source:
                Some(QualifiedElement::Vertex {
                    partition: p,
                    id: v,
                }),
            value: Value::Integer(amount),
        }] = rows.as_slice()
        else {
            panic!("missing amount: {rows:?}");
        };
        assert_eq!((*p, *v), (partition, id));
        *amount
    }

    async fn matches_view(&self, p: Publication, s: &Session, amounts: [i64; 2]) -> bool {
        if s.version != p.graph_version {
            return false;
        }
        let [root, leaf] = p.rows();
        for ((partition, id), amount) in [(7, root), (8, leaf)].into_iter().zip(amounts) {
            let rows = self
                .rows(s, partition, &format!("g.V({id}).values('amount')"))
                .await;
            if rows
                != [value(
                    QualifiedElement::Vertex { partition, id },
                    Value::Integer(amount),
                )]
            {
                return false;
            }
        }
        let across = self
            .rows(
                s,
                7,
                &format!("g.V({root}).out('transfer').values('amount')"),
            )
            .await;
        let end = QualifiedElement::Vertex {
            partition: 8,
            id: leaf,
        };
        let path = self
            .rows(s, 7, &format!("g.V({root}).out('transfer').path()"))
            .await;
        across == [value(end, Value::Integer(amounts[1]))]
            && path
                == [QueryRow::Path(vec![
                    QualifiedElement::Vertex {
                        partition: 7,
                        id: root,
                    },
                    QualifiedElement::Edge {
                        partition: 7,
                        id: root,
                    },
                    end,
                ])]
    }

    async fn check_view(&self, p: Publication, s: &Session, amounts: [i64; 2]) {
        assert!(
            self.matches_view(p, s, amounts).await,
            "graph view {p:?} did not match {amounts:?}"
        );
    }

    async fn build(&self, first_id: u8, generation: i64, amounts: [i64; 2]) -> Publication {
        let mut p = Publication {
            generation,
            source_cut: 42,
            mapping: generation,
            graph_version: 0,
        };
        let [root, leaf] = p.rows();
        for (n, (partition, id)) in [(7, root), (8, leaf)].into_iter().enumerate() {
            let mut record = vertex(id);
            record
                .properties
                .insert("amount".into(), Value::Integer(amounts[n]));
            self.write(
                first_id + n as u8,
                Mutation::CreateVertex {
                    partition,
                    vertex: record,
                },
            )
            .await;
        }
        p.graph_version = self
            .write(
                first_id + 2,
                Mutation::CreateEdge {
                    edge: EdgeData {
                        id: root,
                        from: entity(7, root),
                        to: entity(8, leaf),
                        label: "transfer".into(),
                        properties: Default::default(),
                    },
                },
            )
            .await;
        p
    }
}

// Return the live control session after validating both deliberately changed images.
async fn changed_latest(
    client: &Reader,
    active: Publication,
    candidate: Publication,
    first_id: u8,
) -> Session {
    // Make accidental latest reads observable independently on both shards.
    // The path traverses shard 7's edge, then reads the amount on shard 8.
    for (id, p, decoy) in [(first_id, candidate, 999), (first_id + 2, active, 998)] {
        let [root, leaf] = p.rows();
        client
            .write(
                id,
                Mutation::PatchVertex {
                    vertex: entity(8, leaf),
                    patch: Patch {
                        set: BTreeMap::from([("amount".into(), Value::Integer(decoy))]),
                        remove: Default::default(),
                    },
                },
            )
            .await;
        client
            .write(
                id + 1,
                Mutation::DeleteEdge {
                    edge: entity(7, root),
                },
            )
            .await;
    }
    let latest = client.open(None).await;
    assert!(latest.version > candidate.graph_version);
    for (p, decoy) in [(candidate, 999), (active, 998)] {
        let [root, leaf] = p.rows();
        assert_eq!(client.amount(&latest, 8, leaf).await, decoy);
        assert!(client
            .rows(
                &latest,
                7,
                &format!("g.V({root}).out('transfer').values('amount')")
            )
            .await
            .is_empty());
    }
    latest
}

// Two unary observations are useful as one proof only if their full identity,
// exact source cut and partition version agree. The managed graph V is independent.
async fn prepare_switch(
    client: &Reader,
    proof: &mut ProjectionServiceClient<Channel>,
    target: &ProjectionTarget,
    active: Publication,
    candidate: Publication,
) -> anyhow::Result<Option<Mutation>> {
    anyhow::ensure!(
        active.source_cut == candidate.source_cut
            && candidate.generation == i64::try_from(target.generation.0.get())?
    );
    let cut = u64::try_from(candidate.source_cut)?;
    let mut version = None;
    let mut amounts = [0i64; 2];
    for (id, amount) in amounts.iter_mut().enumerate() {
        let request = projection_proto::ObserveRequest {
            target: Some(target.into()),
            minimum_offset: Some(cut),
            time: Some(0),
            row_id: Some(id as u64),
            timeout_millis: 3000,
        };
        let reply = proof.observe_point(request.clone()).await?.into_inner();
        anyhow::ensure!(reply.target == request.target);
        let Some(Outcome::Present(row)) = reply.outcome else {
            return Ok(None);
        };
        let [value] = row.ids.as_slice() else {
            return Ok(None);
        };
        if reply.applied_offset != cut || version.is_some_and(|v| v != reply.partition_version) {
            return Ok(None);
        }
        version = Some(reply.partition_version);
        *amount = i64::try_from(*value)?;
    }
    let s = client.open(Some(candidate.graph_version)).await;
    let matches = client.matches_view(candidate, &s, amounts).await;
    client.close(s).await;
    Ok(matches.then(|| replace_route(active, candidate)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_route_pins_complete_cross_shard_generations() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let temp = tempfile::tempdir()?;
    let (mut publication, store) = test_publication(temp.path()).await?;
    publication.target.generation = GraphGeneration(4.try_into()?);
    let target = publication.target.clone();
    let cut = Position {
        partition: target.partition,
        offset: 41,
    };
    let log = SingleEventLog {
        cut,
        event: Arc::new(Mutex::new(None)),
    };
    let control = ExecutionControl::new(Default::default(), Duration::from_secs(60))?;
    let mut restored = publication
        .restore(&store, &temp.path().join("copy"), log.clone())
        .await?;
    let binding = restored.admit(&control)?.unwrap();
    let f = Fixture::new().await;
    let g = f.gateway().await;
    let listener = g
        .bind_grpc_with_reads(
            "127.0.0.1:0".parse()?,
            TIMEOUT,
            GrpcReadServices {
                projection: Some(Arc::new(binding)),
                ..Default::default()
            },
        )
        .await?;
    let client = Reader(GatewayClient::new(listener.local_addr(), bound()));
    let mut proof =
        ProjectionServiceClient::connect(format!("http://{}", listener.local_addr())).await?;
    // Mapping 3 adds 1000. Mapping 4 stores source amounts unchanged.
    let active = client.build(1, 3, [1085, 1015]).await;
    client.write(4, create_record(ROUTE, active.fields())).await;
    let candidate = client.build(5, 4, [85, 15]).await;
    let (selected, old_session) = client.enter().await;
    assert_eq!(selected, active);
    client
        .check_view(selected, &old_session, [1085, 1015])
        .await;

    let record_source = |previous, next| {
        *log.event.lock().unwrap() = Some(Event {
            previous,
            position: Position {
                offset: next,
                ..cut
            },
            changes: [85, 15]
                .into_iter()
                .enumerate()
                .map(|(id, value)| RowChange::Set {
                    id: id as u64,
                    entries: vec![Entry {
                        id: value,
                        from: 0,
                        to: 10,
                    }],
                })
                .collect(),
        });
    };
    record_source(41, 42);
    assert!(
        prepare_switch(&client, &mut proof, &target, active, candidate)
            .await?
            .is_none()
    );
    let (p, s) = client.enter().await;
    assert_eq!(p, active);
    client.check_view(p, &s, [1085, 1015]).await;
    client.close(s).await;
    assert!(restored.poll(&control)?);
    let mut foreign = target.clone();
    foreign.partition.source = [20; 16];
    let err = prepare_switch(&client, &mut proof, &foreign, active, candidate)
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::FailedPrecondition
    );
    let (p, s) = client.enter().await;
    assert_eq!(p, active);
    client.check_view(p, &s, [1085, 1015]).await;
    client.close(s).await;

    let switch = prepare_switch(&client, &mut proof, &target, active, candidate)
        .await?
        .expect("verified candidate");
    let latest = changed_latest(&client, active, candidate, 8).await;
    let wrong_version = Publication {
        graph_version: latest.version,
        ..candidate
    };
    assert!(
        prepare_switch(&client, &mut proof, &target, active, wrong_version)
            .await?
            .is_none()
    );
    assert_eq!(client.selected().await, active);
    client.close(latest).await;

    // A minimum-offset RPC can legitimately return a newer complete transaction.
    // Same contents at 43 do not certify a fresh comparison for exactly 42.
    record_source(42, 43);
    assert!(restored.poll(&control)?);
    let newer = proof
        .observe_point(projection_proto::ObserveRequest {
            target: Some((&target).into()),
            minimum_offset: Some(42),
            row_id: Some(0),
            time: Some(0),
            timeout_millis: 3000,
        })
        .await?
        .into_inner();
    assert_eq!(newer.applied_offset, 43);
    assert!(matches!(newer.outcome,Some(Outcome::Present(ref row)) if row.ids==[85]));
    assert!(
        prepare_switch(&client, &mut proof, &target, active, candidate)
            .await?
            .is_none()
    );
    assert_eq!(client.selected().await, active);
    eprintln!("new verification rejected pending floor, mismatched source, mismatched graph image and newer applied cut {}",newer.applied_offset);
    // Commit the prior verified immutable graph V, conditional on the still-current active route.
    let (resolved, before_publish) = tokio::sync::oneshot::channel();
    let (published, after_publish) = tokio::sync::oneshot::channel();
    let delayed_open = async {
        let before = client.selected().await;
        assert_eq!(before, active);
        resolved.send(()).unwrap();
        after_publish.await.unwrap();
        let late = client.open(Some(before.graph_version)).await;
        client.check_view(before, &late, [1085, 1015]).await;
        client.close(late).await;
    };
    let publish = async {
        before_publish.await.unwrap();
        client.write(12, switch).await;
        let (fresh, new_session) = client.enter().await;
        assert_eq!(fresh, candidate);
        client.check_view(fresh, &new_session, [85, 15]).await;
        client.close(new_session).await;
        published.send(()).unwrap();
    };
    tokio::join!(delayed_open, publish);
    client
        .check_view(selected, &old_session, [1085, 1015])
        .await;
    eprintln!("one gateway, shared query channel: {active:?} -> {candidate:?}; old and delayed [1085, 1015], fresh [85, 15]; latest returned no path and leaf values 998/999");
    client.close(old_session).await;
    client.0.close();
    drop(proof);
    listener.shutdown().await;
    g.shutdown().await;
    f.stop().await;
    Ok(())
}

#[path = "managed_gateway_vector_cutover_tests.rs"]
mod vector;

#[path = "managed_gateway_source_window_cutover_tests.rs"]
mod source_window;

#[cfg(unix)]
#[path = "managed_gateway_archive_ack_cutover_tests.rs"]
mod archive_ack;
