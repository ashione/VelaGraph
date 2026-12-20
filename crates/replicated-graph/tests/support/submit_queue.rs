//! A decided write can still own Submit while its acknowledgment is in flight.
use super::*;
use d2_raft::managed_rpc::grpc::wire::{
    self,
    managed_service_client::ManagedServiceClient,
    managed_service_server::{ManagedService, ManagedServiceServer},
};
use gateway::GatewayClient;
use replicated_graph::managed_submission_timing::{Completion, Phase, Reports};
use std::sync::Mutex;
use tokio::sync::oneshot;
use tonic::{Request, Response, Status};

#[path = "submit_read_progress.rs"]
mod read_progress;

type CommitLatch = Arc<Mutex<Option<oneshot::Sender<[u8; 16]>>>>;

#[derive(Clone)]
struct Gate {
    upstream: ManagedServiceClient<tonic::transport::Channel>,
    armed: CommitLatch,
}

#[tonic::async_trait]
impl ManagedService for Gate {
    async fn call(&self, request: Request<wire::Request>) -> Result<Response<wire::Reply>, Status> {
        let req = request.get_ref().clone();
        let reply = self.upstream.clone().call(request).await?;
        if let Some(event) = fixed_overlap_proxy::coordinator_commit(&req, reply.get_ref()) {
            let sender = self.armed.lock().unwrap().take();
            if let Some(sender) = sender {
                sender
                    .send(serde_json::from_value(event["transaction"].clone()).unwrap())
                    .unwrap();
                // Suppress only this correlated success. No synthetic transport
                // error that could let Decide immediately recover via Target.
                return std::future::pending().await;
            }
        }
        Ok(reply)
    }
}

fn patch(id: u8, partition: u32, name: &str) -> Write {
    Write {
        external_id: [id; 16],
        mutation: Mutation::PatchVertex {
            vertex: Entity { partition, id: 1 },
            patch: Patch {
                set: BTreeMap::from([("name".into(), Value::Text(name.into()))]),
                remove: BTreeSet::new(),
            },
        },
    }
}

async fn rows(g: &Gateway, s: &Session, v: u64, names: [&str; 2]) -> anyhow::Result<()> {
    assert_eq!(s.version, v);
    for (p, name) in [7, 8].into_iter().zip(names) {
        assert_eq!(
            traverse(g, s, p, "g.V(1).valueMap('name')").await?,
            vec![QueryRow::PropertyMap {
                source: element(p, 1),
                properties: BTreeMap::from([("name".into(), vec![Value::Text(name.into())])]),
            }]
        );
    }
    eprintln!("verified V{v} both partitions {names:?}");
    Ok(())
}

async fn expire(g: &Gateway, reports: &Reports, case: &str, write: &Write) -> anyhow::Result<()> {
    let client = GatewayClient::new(g.local_addr(), binding());
    // Warm a separate public channel before starting the short waiter budget.
    let s = client
        .request(
            Operation::OpenSession {
                version: Some(2),
                ttl_millis: 60000,
            },
            BUDGET,
        )
        .await?;
    let Reply::OpenSession(session) = s else {
        anyhow::bail!("missing V2")
    };
    assert_eq!(session.version, 2);
    client.request(Operation::Close { session }, BUDGET).await?;
    let budget = Duration::from_millis(500);
    let start = std::time::Instant::now();
    assert_eq!(
        client
            .request(Operation::Submit(write.clone()), budget)
            .await,
        Err(gateway::Error::Unknown)
    );
    let elapsed = start.elapsed();
    assert!(
        elapsed >= budget - Duration::from_millis(50),
        "early disconnect {elapsed:?}"
    );
    // One outstanding waiter at a time disambiguates the two identical IDs.
    let report = tokio::task::block_in_place(|| reports.recv_timeout(BUDGET))?;
    assert_eq!(report.external_id, write.external_id);
    assert_eq!(report.completion, Completion::Interrupted);
    assert_eq!(report.phases[Phase::Queue as usize].calls, 1);
    assert_eq!(report.phases.iter().map(|p| p.calls).sum::<u64>(), 1);
    eprintln!(
        "{case} id={} elapsed={elapsed:?} Unknown, interrupted only in Queue ({:?})",
        write.external_id[0],
        report.phases[Phase::Queue as usize].elapsed
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_ids_behind_unacknowledged_commit() -> anyhow::Result<()> {
    let _scenario = PROCESS_SCENARIO.lock().await;
    tokio::time::timeout(Duration::from_secs(60), scenario()).await?
}

async fn scenario() -> anyhow::Result<()> {
    let coordinator = Process::start(9).await?;
    let a = Process::start(7).await?;
    let b = Process::start(8).await?;
    let children = [coordinator.child.id(), a.child.id(), b.child.id()];
    assert_eq!(BTreeSet::from(children).len(), 3);
    eprintln!("coordinator/7/8 child PIDs={children:?}");
    let armed = Arc::new(Mutex::new(None));
    let gate = Gate {
        upstream: ManagedServiceClient::connect(format!("http://{}", coordinator.address)).await?,
        armed: armed.clone(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let proxy = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ManagedServiceServer::new(gate))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let config = RemoteConfig {
        coordinator: Client::new_grpc(address, identity(9), BUDGET)?,
        binding: binding(),
        members: vec![a.client()?, b.client()?],
    };
    let (g, reports) =
        Gateway::bind_remote_with_timing(config, "127.0.0.1:0".parse()?, BUDGET).await?;
    for (id, p, name) in [(1, 7, "A"), (2, 8, "B")] {
        let reply = call(
            &g,
            Operation::Submit(person_write(id, p, 1, "person", name)),
        )
        .await?;
        assert_eq!(committed(reply).1, u64::from(id));
    }
    assert_eq!(reports.try_iter().count(), 2);
    let held = open(&g, Some(2)).await?;
    let original = patch(3, 7, "A3");
    let changed = patch(3, 7, "conflict");
    let other = patch(4, 8, "B4");
    let owner = GatewayClient::new(g.local_addr(), binding());
    let (tx, rx) = oneshot::channel();
    *armed.lock().unwrap() = Some(tx);
    let first = tokio::spawn({
        let client = owner.clone();
        let op = Operation::Submit(original.clone());
        async move { client.request(op, BUDGET).await }
    });
    let transaction = tokio::time::timeout(BUDGET, rx).await??;
    let receipt = |visible| Reply::Write {
        external_id: original.external_id,
        transaction_id: Some(transaction),
        status: WriteStatus::Committed {
            ordinal: 3,
            visible,
        },
    };
    let status = || call(&g, Operation::Status(original.clone()));
    assert_eq!(status().await?, receipt(false));
    let direct = coordinator.client()?;
    let record = || async {
        Ok::<_, anyhow::Error>(
            NodeRef::Remote(&direct)
                .request(&authority(), 1, original.external_id)
                .await?
                .record
                .context("missing admitted request and Plan")?
                .record,
        )
    };
    let admitted = record().await?;
    assert_eq!(admitted.transaction_id, transaction);
    eprintln!("coordinator Commit held, Status={:?}", receipt(false));
    for (case, write) in [
        ("duplicate", &original),
        ("changed", &changed),
        ("disjoint", &other),
    ] {
        expire(&g, &reports, case, write).await?;
    }
    assert!(!first.is_finished());
    owner.close();
    assert_eq!(first.await?, Err(gateway::Error::Unknown));
    let interrupted = tokio::task::block_in_place(|| reports.recv_timeout(BUDGET))?;
    assert_eq!(interrupted.external_id, original.external_id);
    assert_eq!(interrupted.completion, Completion::Interrupted);
    for phase in [Phase::Admission, Phase::Decision] {
        assert_eq!(interrupted.phases[phase as usize].calls, 1);
    }
    assert_eq!(interrupted.phases[Phase::Cohort as usize].calls, 0);
    assert_eq!(status().await?, receipt(false));
    assert_eq!(
        call(&g, Operation::Status(other.clone())).await?,
        Reply::Write {
            external_id: other.external_id,
            transaction_id: None,
            status: WriteStatus::Absent,
        }
    );
    assert_eq!(
        call(&g, Operation::Submit(changed)).await,
        Err(gateway::Error::Identity)
    );
    assert_eq!(record().await?, admitted);
    assert_eq!(
        call(
            &g,
            Operation::OpenSession {
                version: Some(3),
                ttl_millis: 60000
            }
        )
        .await,
        Err(gateway::Error::Rejected)
    );
    let latest = open(&g, None).await?;
    rows(&g, &latest, 2, ["A", "B"]).await?;
    call(&g, Operation::Close { session: latest }).await?;
    eprintln!(
        "owner Unknown before cohort, changed Identity, disjoint Absent, fixed V3 Rejected, Status={:?}",
        receipt(false)
    );

    // Retry the disjoint request first. Its completion must cover V3 too.
    let fourth = call(&g, Operation::Submit(other.clone())).await?;
    eprintln!("disjoint Submit={fourth:?}");
    let (next, v) = committed(fourth.clone());
    assert_eq!(v, 4);
    assert_ne!(next, transaction);
    assert_eq!(status().await?, receipt(true));
    assert_eq!(call(&g, Operation::Status(other.clone())).await?, fourth);
    eprintln!("before original replay: Status={:?}", receipt(true));
    let third = open(&g, Some(3)).await?;
    rows(&g, &third, 3, ["A3", "B"]).await?;
    let before_retry = open(&g, None).await?;
    rows(&g, &before_retry, 4, ["A3", "B4"]).await?;
    call(
        &g,
        Operation::Close {
            session: before_retry,
        },
    )
    .await?;
    assert_eq!(
        call(&g, Operation::Submit(original.clone())).await?,
        receipt(true)
    );
    assert_eq!(call(&g, Operation::Submit(other)).await?, fourth);
    assert_eq!(status().await?, receipt(true));
    assert_eq!(record().await?, admitted);
    eprintln!(
        "after disjoint recovery/retries original record unchanged, Status={:?}",
        receipt(true)
    );
    let latest = open(&g, None).await?;
    rows(&g, &latest, 4, ["A3", "B4"]).await?;
    rows(&g, &held, 2, ["A", "B"]).await?;
    for session in [held, third, latest] {
        call(&g, Operation::Close { session }).await?;
    }
    g.shutdown().await;
    proxy.abort();
    Ok(())
}

#[path = "submit_completed.rs"]
mod completed;
