use super::*;
use public_proto::write_service_client::WriteServiceClient;
use tonic::transport::Channel;

const PAIRS: u8 = 16;
const BUDGET: Duration = Duration::from_secs(15);

async fn submit_write(
    mut client: WriteServiceClient<Channel>,
    write: Write,
) -> std::result::Result<Option<u64>, tonic::Status> {
    let context = public_proto::Context {
        version: 2,
        timeout_millis: BUDGET.as_millis() as u64,
        identity: Some(public_proto::CallIdentity {
            request_id: write.external_id.to_vec(),
            binding: Some(grpc_client::encode_binding(&bound())),
        }),
    };
    let request = grpc_client::encode_write(Some(context.clone()), &write).unwrap();
    let reply = tokio::time::timeout(BUDGET, client.submit(request))
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("client wait expired"))??
        .into_inner();
    assert_eq!(reply.external_id, write.external_id);
    assert_eq!(reply.identity, context.identity);
    match reply.status {
        Some(public_proto::write_response::Status::Committed(decision)) if decision.visible => {
            Ok(Some(decision.ordinal))
        }
        Some(_) => Ok(None),
        None => panic!("missing write status"),
    }
}

fn percentiles_us(samples: impl Iterator<Item = Duration>) -> [u128; 3] {
    let mut samples: Vec<_> = samples.map(|elapsed| elapsed.as_micros()).collect();
    samples.sort_unstable();
    [50, 95, 99].map(|p| samples[(p * samples.len()).div_ceil(100) - 1])
}

async fn compare_arm(trial: usize, same_vertex: bool) {
    let f = Fixture::new().await;
    let (servers, config) = remote_config(&f).await;
    let (gateway, reports) =
        Gateway::bind_remote_with_timing(config, "127.0.0.1:0".parse().unwrap(), BUDGET)
            .await
            .unwrap();
    let client = WriteServiceClient::connect(format!("http://{}", gateway.local_addr()))
        .await
        .unwrap();
    for (id, partition) in [(1, 7), (2, 8)] {
        assert_eq!(
            submit_write(client.clone(), create(id, partition, 1))
                .await
                .unwrap(),
            Some(u64::from(id))
        );
    }
    assert_eq!(reports.try_iter().count(), 2);

    let mut commits = Vec::new();
    let mut timeouts = 0;
    let mut not_visible = 0;
    let mut errors = Vec::new();
    let start = Instant::now();
    for pair in 0..PAIRS {
        let [first, other] = if pair % 2 == 0 { [7, 8] } else { [8, 7] };
        let second = if same_vertex { first } else { other };
        let id = 3 + pair * 2;
        let send = |id: u8, partition| {
            submit_write(
                client.clone(),
                Write {
                    external_id: [id; 16],
                    mutation: Mutation::PatchVertex {
                        vertex: entity(partition, 1),
                        patch: patch(Value::Integer(i64::from(id))),
                    },
                },
            )
        };
        let (left, right) = tokio::join!(send(id, first), send(id + 1, second));
        for (result, id, partition) in [(left, id, first), (right, id + 1, second)] {
            match result {
                Ok(Some(ordinal)) => commits.push((ordinal, id, partition)),
                Ok(None) => not_visible += 1,
                Err(e) if e.code() == tonic::Code::DeadlineExceeded => timeouts += 1,
                Err(e) => errors.push(e.code()),
            }
        }
    }
    let wall = start.elapsed();
    let samples: Vec<_> = reports.try_iter().collect();
    let attempts = usize::from(2 * PAIRS);
    let visible = commits.len();
    assert_eq!(
        visible,
        attempts,
        "incomplete comparison: attempts={attempts}, visible={visible}, not_visible={not_visible}, deadline_exceeded={timeouts}, other={errors:?}"
    );
    let mut ids: Vec<_> = samples.iter().map(|s| s.external_id).collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        (3..3 + 2 * PAIRS).map(|id| [id; 16]).collect::<Vec<_>>()
    );
    for sample in &samples {
        assert_eq!(sample.completion, Completion::Returned);
        for phase in [
            Phase::Queue,
            Phase::Snapshot,
            Phase::Admission,
            Phase::Execute,
        ] {
            assert_eq!(sample.phases[phase as usize].calls, 1, "{phase:?}");
        }
    }

    // Derive expected state from the submitted values in returned commit order.
    // Read both partitions at every exact V, including the one left untouched.
    commits.sort_unstable();
    let mut weights = [None; 2];
    for (index, (version, id, partition)) in commits.into_iter().enumerate() {
        assert_eq!(version, 3 + index as u64);
        weights[(partition - 7) as usize] = Some(i64::from(id));
        let session = open(&gateway, Some(version)).await;
        assert_eq!(session.version, version);
        for (partition, weight) in [7, 8].into_iter().zip(weights) {
            let source = crate::remote::query::QualifiedElement::Vertex { partition, id: 1 };
            let expected: Vec<_> = weight
                .map(|w| value(source, Value::Integer(w)))
                .into_iter()
                .collect();
            assert_eq!(
                read(
                    &gateway,
                    &session,
                    query(partition, "g.V(1).values('weight')")
                )
                .await,
                expected
            );
        }
        close(&gateway, session).await;
    }
    let latest = open(&gateway, None).await;
    assert_eq!(latest.version, 2 + attempts as u64);
    close(&gateway, latest).await;

    let phase = |p: Phase| percentiles_us(samples.iter().map(|s| s.phases[p as usize].elapsed));
    let post_queue = percentiles_us(
        samples
            .iter()
            .map(|s| s.elapsed - s.phases[Phase::Queue as usize].elapsed),
    );
    let workload = if same_vertex {
        "same_vertex"
    } else {
        "disjoint"
    };
    eprintln!("submit_comparison trial={trial} workload={workload} attempts={attempts} visible={visible} not_visible={not_visible} deadline_exceeded={timeouts} other_errors={} wall_us={} visible_per_s={:.2} queue_us={:?} post_queue_us={post_queue:?} snapshot_us={:?} admission_us={:?} execute_us={:?}",
        errors.len(), wall.as_micros(), attempts as f64 / wall.as_secs_f64(),
        phase(Phase::Queue), phase(Phase::Snapshot), phase(Phase::Admission), phase(Phase::Execute));
    gateway.shutdown().await;
    for server in servers {
        server.shutdown().await;
    }
    f.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "opt-in public Submit phase comparison; run alone with --ignored --nocapture"]
async fn public_submit_partition_contention_comparison() {
    let _test = TEST_GATE.lock().await;
    for (trial, same_vertex) in [false, true, true, false].into_iter().enumerate() {
        compare_arm(trial + 1, same_vertex).await;
    }
}
