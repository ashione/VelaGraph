//! Separate a waiting Submit from a fresh capture and an already captured read.
use super::*;
use std::time::Instant;
use wire::{operation::Kind as Op, value::Kind as Val};

#[derive(Debug)]
enum Event {
    Decision([u8; 16]),
    ReadV2,
}

fn witness(req: &wire::Request, reply: &wire::Reply) -> Option<Event> {
    if let Some(commit) = fixed_overlap_proxy::coordinator_commit(req, reply) {
        return Some(Event::Decision(
            serde_json::from_value(commit["transaction"].clone()).unwrap(),
        ));
    }
    let Op::Read(read) = req.operation.as_ref()?.kind.as_ref()? else {
        return None;
    };
    let wire::reply::Result::Value(value) = reply.result.as_ref()? else {
        return None;
    };
    let Val::Snapshot(data) = value.kind.as_ref()? else {
        return None;
    };
    let snapshot = data.snapshot.as_ref()?;
    (req.identity.as_ref()?.group == 7
        && req.identity == reply.identity
        && req.nonce == reply.nonce
        && reply.operation == 7 // managed Read
        && read.proof == data.proof
        && req.version == reply.version
        && read.target.as_ref()?.shard == 7
        && read.proof.as_ref()?.through == 2
        && (snapshot.shard, snapshot.version) == (7, 2))
        .then_some(Event::ReadV2)
}

// Only real successful upstream replies can open either barrier.
type Signal = oneshot::Sender<(Event, oneshot::Sender<()>)>;
#[derive(Clone)]
struct Relay {
    upstream: ManagedServiceClient<tonic::transport::Channel>,
    armed: Arc<Mutex<Option<Signal>>>,
}

#[tonic::async_trait]
impl ManagedService for Relay {
    async fn call(&self, request: Request<wire::Request>) -> Result<Response<wire::Reply>, Status> {
        let req = request.get_ref().clone();
        let reply = self.upstream.clone().call(request).await?;
        if let Some(event) = witness(&req, reply.get_ref()) {
            let armed = self.armed.lock().unwrap().take();
            if let Some(tx) = armed {
                let (release, wait) = oneshot::channel();
                tx.send((event, release))
                    .map_err(|_| Status::cancelled("observer gone"))?;
                wait.await
                    .map_err(|_| Status::cancelled("release dropped"))?;
            }
        }
        Ok(reply)
    }
}

async fn relay(
    process: &Process,
    armed: Arc<Mutex<Option<Signal>>>,
) -> anyhow::Result<(
    Client,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let relay = Relay {
        upstream: ManagedServiceClient::connect(format!("http://{}", process.address)).await?,
        armed,
    };
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ManagedServiceServer::new(relay))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    Ok((
        Client::new_grpc(addr, identity(process.shard), BUDGET)?,
        server,
    ))
}

fn fixed(version: u64) -> Operation {
    Operation::OpenSession {
        version: Some(version),
        ttl_millis: 60000,
    }
}

async fn capture(c: &GatewayClient, v: u64) -> anyhow::Result<Session> {
    let Reply::OpenSession(s) = c.request(fixed(v), BUDGET).await? else {
        anyhow::bail!("missing V{v}")
    };
    assert_eq!(s.version, v);
    Ok(s)
}

async fn check(c: &GatewayClient, s: &Session, names: [&str; 2]) -> anyhow::Result<()> {
    for (partition, name) in [7, 8].into_iter().zip(names) {
        let query = Query {
            partition,
            text: "g.V(1).valueMap('name')".into(),
        };
        let op = Operation::Traverse {
            session: s.clone(),
            query: query.clone(),
        };
        let Reply::Traverse {
            session,
            query: echo,
            data,
        } = c.request(op, BUDGET).await?
        else {
            anyhow::bail!("missing rows")
        };
        assert_eq!(&session, s);
        assert_eq!(echo, query);
        assert_eq!(data.completeness, QueryCompleteness::Unverified);
        assert_eq!(
            data.rows,
            vec![QueryRow::PropertyMap {
                source: element(partition, 1),
                properties: BTreeMap::from([("name".into(), vec![Value::Text(name.into())])])
            }]
        );
    }
    eprintln!("V{} rows={names:?}", s.version);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_and_fresh_reads_during_decision_wait() -> anyhow::Result<()> {
    let _scenario = PROCESS_SCENARIO.lock().await;
    tokio::time::timeout(Duration::from_secs(60), scenario()).await?
}

async fn scenario() -> anyhow::Result<()> {
    let coordinator = Process::start(9).await?;
    let a = Process::start(7).await?;
    let b = Process::start(8).await?;
    let children = [coordinator.child.id(), a.child.id(), b.child.id()];
    assert_eq!(BTreeSet::from(children).len(), 3);
    eprintln!("children 9/7/8={children:?}");
    let decision = Arc::new(Mutex::new(None));
    let read = Arc::new(Mutex::new(None));
    let (coord, proxy9) = relay(&coordinator, decision.clone()).await?;
    let (member, proxy7) = relay(&a, read.clone()).await?;
    let config = RemoteConfig {
        binding: binding(),
        coordinator: coord,
        members: vec![member, b.client()?],
    };
    let (g, reports) =
        Gateway::bind_remote_with_timing(config, "127.0.0.1:0".parse()?, BUDGET).await?;
    let c = GatewayClient::new(g.local_addr(), binding());
    for (id, p, name) in [(1, 7, "A"), (2, 8, "B")] {
        assert_eq!(
            committed(
                c.request(
                    Operation::Submit(person_write(id, p, 1, "person", name)),
                    BUDGET
                )
                .await?
            )
            .1,
            u64::from(id)
        );
    }
    assert_eq!(reports.try_iter().count(), 2);
    let baseline = Instant::now();
    let held = capture(&c, 2).await?;
    let baseline_open = baseline.elapsed();
    check(&c, &held, ["A", "B"]).await?;
    let owner = patch(3, 7, "A3");
    let other = patch(4, 8, "B4");
    let (tx, rx) = oneshot::channel();
    *decision.lock().unwrap() = Some(tx);
    let first = tokio::spawn({
        let c = c.clone();
        let op = Operation::Submit(owner.clone());
        async move {
            let start = Instant::now();
            let result = c.request(op, BUDGET).await;
            (result, start.elapsed())
        }
    });
    let (Event::Decision(transaction), release_commit) = tokio::time::timeout(BUDGET, rx).await??
    else {
        anyhow::bail!("missing Commit")
    };
    let held_since = Instant::now();
    let receipt = |visible| Reply::Write {
        external_id: owner.external_id,
        transaction_id: Some(transaction),
        status: WriteStatus::Committed {
            ordinal: 3,
            visible,
        },
    };
    let status = || c.request(Operation::Status(owner.clone()), BUDGET);
    assert_eq!(status().await?, receipt(false));
    // Same client and V2 while only the decision is held.
    let start = Instant::now();
    let control = capture(&c, 2).await?;
    let control_open = start.elapsed();
    assert_ne!(control, held);
    check(&c, &control, ["A", "B"]).await?;
    c.request(Operation::Close { session: control }, BUDGET)
        .await?;
    let (tx, rx) = oneshot::channel();
    *read.lock().unwrap() = Some(tx);
    let fresh = tokio::spawn({
        let c = c.clone();
        async move {
            let start = Instant::now();
            let result = capture(&c, 2).await;
            (result, start.elapsed())
        }
    });
    let (Event::ReadV2, release_read) = tokio::time::timeout(BUDGET, rx).await?? else {
        anyhow::bail!("missing V2 snapshot")
    };
    let read_since = Instant::now();
    eprintln!(
        "held coordinator Commit={:?} and shard 7 V2 Read",
        receipt(false)
    );

    // Isolate the short deadline on its own channel, since expiry may close it.
    expire(&g, &reports, "during both replies", &other).await?;
    let absent = Reply::Write {
        external_id: other.external_id,
        transaction_id: None,
        status: WriteStatus::Absent,
    };
    assert_eq!(
        c.request(Operation::Status(other.clone()), BUDGET).await?,
        absent
    );
    eprintln!("waiter status={absent:?}");
    let retained = Instant::now();
    check(&c, &held, ["A", "B"]).await?;
    let traversal = retained.elapsed();
    assert!(!fresh.is_finished() && !first.is_finished());
    let read_hold = read_since.elapsed();
    release_read.send(()).unwrap();
    let (second, open_time) = fresh.await?;
    let second = second?;
    assert_ne!(held, second);
    check(&c, &second, ["A", "B"]).await?;
    assert_eq!(
        c.request(fixed(3), BUDGET).await,
        Err(gateway::Error::Rejected)
    );
    assert_eq!(status().await?, receipt(false));
    eprintln!("fresh V2 verified, V3 Rejected, owner still committed but not visible");
    assert!(!first.is_finished());
    let decision_hold = held_since.elapsed();
    release_commit.send(()).unwrap();
    let (result, submit_time) = first.await?;
    assert_eq!(result?, receipt(true));
    let report = reports.try_recv()?;
    assert_eq!(report.external_id, owner.external_id);
    assert_eq!(report.completion, Completion::Returned);
    let decision_time = report.phases[Phase::Decision as usize];
    assert_eq!(decision_time.calls, 1);
    assert!(decision_time.elapsed >= decision_hold && open_time >= read_hold);
    assert!(submit_time >= report.elapsed && report.elapsed >= decision_time.elapsed);
    eprintln!(
        "owner client={submit_time:?} decision={:?} commit_hold={decision_hold:?}",
        decision_time.elapsed
    );
    eprintln!(
        "V2 baseline_open={baseline_open:?} commit_only_open={control_open:?} fresh_open={open_time:?} read_hold={read_hold:?} retained_two_traversals={traversal:?}"
    );

    let retry_start = Instant::now();
    let fourth = c.request(Operation::Submit(other.clone()), BUDGET).await?;
    let retry_elapsed = retry_start.elapsed();
    let next = reports.try_recv()?;
    assert_eq!(next.external_id, other.external_id);
    assert_eq!(next.completion, Completion::Returned);
    assert_eq!(next.phases[Phase::Admission as usize].calls, 1);
    assert_eq!(next.phases[Phase::Queue as usize].calls, 1);
    let (other_tx, version) = committed(fourth.clone());
    assert_eq!(version, 4);
    assert_ne!(other_tx, transaction);
    assert_eq!(c.request(Operation::Status(other), BUDGET).await?, fourth);
    assert_eq!(
        c.request(Operation::Submit(owner.clone()), BUDGET).await?,
        receipt(true)
    );
    assert_eq!(status().await?, receipt(true));
    let replay = reports.try_recv()?;
    assert_eq!(replay.external_id, owner.external_id);
    assert_eq!(replay.completion, Completion::Returned);
    assert_eq!(replay.phases[Phase::Admission as usize].calls, 0);
    assert_eq!(replay.phases[Phase::Snapshot as usize].calls, 0);
    assert!(reports.try_recv().is_err());
    eprintln!(
        "released {:?} next {fourth:?} client={retry_elapsed:?} queue={:?}",
        receipt(true),
        next.phases[Phase::Queue as usize].elapsed
    );
    let third = capture(&c, 3).await?;
    let last = open(&g, None).await?;
    assert_eq!(last.version, 4);
    check(&c, &third, ["A3", "B"]).await?;
    check(&c, &last, ["A3", "B4"]).await?;
    for s in [&held, &second] {
        check(&c, s, ["A", "B"]).await?;
    }
    for session in [held, second, third, last] {
        c.request(Operation::Close { session }, BUDGET).await?;
    }
    g.shutdown().await;
    proxy9.abort();
    proxy7.abort();
    Ok(())
}
