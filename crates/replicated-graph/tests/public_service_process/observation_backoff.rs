//! Example caller policy for explicit observations. The gateway never consumes this advice.
use super::*;
use d2_raft::managed_rpc::{Error as RpcError, LeaderGeneration, ParticipantObservation};
use std::cell::Cell;

// One owner per approved endpoint, generation and target version. The example
// keeps no eligible fallback. Skipping a poll supplies no new evidence.
struct Schedule<'a> {
    client: &'a Client,
    generation: LeaderGeneration,
    next: Option<Duration>,
    delay: u64,
}

impl Schedule<'_> {
    fn classify(&self, sample: &ParticipantObservation) -> ReadEligibility {
        self.client
            .participant_eligibility(sample, VERSION, Some(self.generation))
    }

    async fn poll(
        &mut self,
        now: impl Fn() -> Duration,
    ) -> Result<Option<ParticipantObservation>, RpcError> {
        if self.next.is_none_or(|due| now() < due) {
            return Ok(None);
        }
        let result = self.client.observe_participant().await;
        let ready = match &result {
            Ok(sample) => self.classify(sample) == ReadEligibility::Candidate,
            Err(RpcError::Unavailable) => false,
            Err(_) => {
                self.next = None;
                return result.map(Some);
            }
        };
        if ready {
            self.delay = 1;
        }
        self.next = Some(now() + Duration::from_secs(self.delay));
        if !ready {
            self.delay = (self.delay * 2).min(8);
        }
        result.map(Some)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn operator_polling_backs_off_without_capturing_rows() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(60), exercise()).await?
}

async fn exercise() -> anyhow::Result<()> {
    use ReadEligibility::{Candidate, Ineligible, Unknown};
    let mut f = start_at_four().await?;
    let addr = f.gateway.address;
    // Separate observer transport. Gateway requests cannot consume its gates.
    let gate = Proxy::start(f.nodes[2].ready.control).await?;
    let observer = Client::new_grpc(gate.address, identity(8), BUDGET)?;
    let initial = observer.observe_participant().await?;
    assert_eq!(initial.applied_prefix(), Some(4));
    let generation = initial.quorum_generation().context("initial V4 leader")?;
    assert_eq!(observer.dispatched_calls(), 2);
    assert_eq!(gate.observation_counts(), (1, 1, 2));
    let mut schedule = Schedule {
        client: &observer,
        generation,
        next: Some(Duration::ZERO),
        delay: 1,
    };
    // Advance only the operator's schedule. All transport, sample lifetime,
    // majority proof, write and query deadlines use the original real clock.
    let clock = Cell::new(Duration::ZERO);
    let now = || clock.get();
    let mut suppressed = 0;
    for (at, expected_delay, expected, calls) in [
        (0, 1, Ok(Ineligible), 2),
        (1, 2, Ok(Ineligible), 2),
        (3, 4, Ok(Unknown), 2),
        (8, 8, Err(RpcError::Unavailable), 1),
        (16, 8, Ok(Unknown), 2),
        (24, 1, Ok(Candidate), 2),
        (25, 1, Ok(Candidate), 2),
    ] {
        if at == 3 {
            write(addr, 5, reachable::edge(5, 11, 8, 3)).await?;
        }
        let start = Duration::from_secs(at);
        let before = observer.dispatched_calls();
        if at > 0 {
            clock.set(start - Duration::from_nanos(1));
            for _ in 0..4 {
                assert!(schedule.poll(now).await?.is_none());
                suppressed += 1;
            }
            assert_eq!(observer.dispatched_calls(), before);
        }
        clock.set(start);
        let result = match at {
            3 | 16 => {
                // Release the real local reply. Hold the subsequent matching
                // V5 barrier until the client's optional proof budget expires.
                let (local, release) = gate.hold_reply(None);
                let hold = async {
                    local.await?;
                    // Make the first proof wait straddle a schedule tick.
                    // A delay measured from RPC start must now fail.
                    if at == 3 {
                        clock.set(start + Duration::from_secs(1));
                    }
                    let (proof, resume) = gate.hold_reply(Some((generation, VERSION)));
                    release.send(()).map_err(|()| anyhow!("lost local reply"))?;
                    proof.await?;
                    anyhow::Ok(resume)
                };
                let (result, resume) = tokio::join!(schedule.poll(now), hold);
                drop(resume?);
                result
            }
            8 => {
                // A missing first reply prevents even the optional proof RPC.
                let (local, release) = gate.hold_reply(None);
                let (result, entered) = tokio::join!(schedule.poll(now), local);
                entered?;
                drop(release);
                result
            }
            _ => schedule.poll(now).await,
        };
        let sent = observer.dispatched_calls() - before;
        // Classify at use time. A missing proof must be distinguishable
        // from an expired local reply or an unapplied V5.
        let result = result.map(|sample| {
            let sample = sample.expect("due poll");
            let eligibility = schedule.classify(&sample);
            assert!(sample.is_fresh());
            assert_eq!(sample.term(), generation.term);
            assert_eq!(sample.incarnation(), generation.incarnation);
            assert_eq!(
                sample.applied_prefix(),
                Some(if at < 3 { 4 } else { VERSION })
            );
            let proof = sample.quorum_generation();
            assert_eq!(proof, (!matches!(at, 3 | 16)).then_some(generation));
            eprintln!(
                "prefix={:?} fresh=true proof={}",
                sample.applied_prefix(),
                proof.is_some()
            );
            eligibility
        });
        assert_eq!(result, expected);
        assert_eq!(sent, calls);
        assert_eq!(
            schedule.next,
            Some(now() + Duration::from_secs(expected_delay))
        );
        eprintln!(
            "start_s={at} end_s={} result={result:?} dispatches={sent} delay_s={expected_delay}",
            now().as_secs()
        );
    }

    // All dispatches reached the observer proxy and were observation RPCs.
    assert_eq!(observer.dispatched_calls(), 15);
    let (probes, visibility, total) = gate.observation_counts();
    assert_eq!((probes, visibility, total), (8, 7, 15));
    assert_eq!(suppressed, 24);
    eprintln!(
        "suppressed={suppressed} observer_probes={probes} visibility={visibility} total={total}"
    );

    // A coordinator cannot be polled as a participant. This local identity
    // error must stop the schedule even after the maximum wait has elapsed.
    let coordinator = Client::new_grpc(f.nodes[0].ready.control, identity(9), BUDGET)?;
    let mut invalid = Schedule {
        client: &coordinator,
        ..schedule
    };
    clock.set(Duration::from_secs(26));
    assert_eq!(invalid.poll(now).await.unwrap_err(), RpcError::Identity);
    clock.set(Duration::from_secs(42));
    assert!(invalid.poll(now).await?.is_none());
    assert_eq!(invalid.next, None);
    assert_eq!(coordinator.dispatched_calls(), 0);
    eprintln!("coordinator=Identity schedule=stopped dispatches=0");

    // A recovered hint cannot replace a required shard's request-time capture.
    let capture = f.right.next_snapshot(true);
    let status = f.fixed.open(grpc_open()).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert_reason(&status, pb::error_detail::Reason::OutcomeUnknown);
    assert_eq!(capture.await?, (8, VERSION));
    read_complete(addr, &mut f.fixed, 2).await?;
    eprintln!("withheld=8@5 gRPC=OutcomeUnknown restored HTTP+gRPC V5=[10,11]");
    f.gateway.graceful_stop().await?;
    Ok(())
}
