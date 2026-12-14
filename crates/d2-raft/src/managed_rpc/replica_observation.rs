//! Explicit operator observation on a configured participant. Local metrics and
//! the independently obtained leader-barrier result have different authority.
use super::*;
use openraft::ServerState;
use tokio::time::Instant;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct ReplicaSample {
    pub(super) term: u64,
    pub(super) role: ServerState,
    pub(super) incarnation: [u8; 16],
    pub(super) applied_prefix: Option<u64>,
}

pub(super) async fn local_sample(
    node: &WorkNode,
    incarnation: [u8; 16],
    pinned: Option<&Identity>,
    target: &Target,
) -> Result<Value, Error> {
    let identity = pinned.ok_or(Error::Identity)?;
    check_participant_target(target, Some(identity))?;
    let info = node
        .state_machine
        .local_participant_visibility(target)
        .await
        .map_err(application_error)?;
    let applied_prefix = if let Some(info) = info {
        check_visibility(&info, Some(identity))?;
        Some(info.applied_prefix)
    } else {
        None
    };
    let rx = node.raft.metrics();
    let metrics = rx.borrow();
    if metrics.id != identity.node {
        return Err(Error::Identity);
    }
    if metrics.running_state.is_err() {
        return Err(Error::Unavailable);
    }
    Ok(Value::ReplicaSample(ReplicaSample {
        term: metrics.current_term,
        role: metrics.state,
        incarnation,
        applied_prefix,
    }))
}

/// A successful result means the configured participant replied. Local role
/// and progress are historical observations, including after expiration.
#[derive(Debug)]
pub struct ParticipantObservation {
    local: ReplicaSample,
    identity: Identity,
    address: SocketAddr,
    expires: Instant,
    proof: Option<ReadObservation>,
}

impl ParticipantObservation {
    pub fn role(&self) -> ServerState {
        self.local.role
    }
    pub fn term(&self) -> u64 {
        self.local.term
    }
    pub fn incarnation(&self) -> [u8; 16] {
        self.local.incarnation
    }
    pub fn applied_prefix(&self) -> Option<u64> {
        self.local.applied_prefix
    }
    pub fn is_fresh(&self) -> bool {
        Instant::now() < self.expires
    }
    /// Same-process, same-term barrier during this poll. None means unobserved.
    pub fn quorum_generation(&self) -> Option<LeaderGeneration> {
        self.proof.as_ref().and_then(ReadObservation::generation)
    }
}

impl Client {
    /// One identified local probe, and only for a ready local leader, one
    /// ordinary Visibility RPC. Both share the original timeout and hint TTL.
    pub async fn observe_participant(&self) -> Result<ParticipantObservation, Error> {
        let started = Instant::now();
        let expires = started + read_hint::MAX_AGE;
        let end = expires.min(started + self.timeout);
        let target = &self.identity.target;
        let Value::ReplicaSample(local) = self
            .call_at(
                Operation::ObserveReplica {
                    target: target.clone(),
                },
                end,
            )
            .await?
        else {
            return Err(Error::Protocol);
        };
        if local.incarnation == [0; 16]
            || local
                .applied_prefix
                .is_some_and(|v| v > self.identity.cohort.profile.max_transactions() as u64)
        {
            return Err(Error::Protocol);
        }
        let mut proof = None;
        if local.role == ServerState::Leader && local.term > 0 && local.applied_prefix.is_some() {
            // Reserve time for the local observation to reach its caller even
            // when a reachable leader cannot complete a majority barrier.
            let now = Instant::now();
            let budget = end.saturating_duration_since(now) / 2;
            let proof_end = now + budget;
            // Also bound the gRPC deadline sent to the peer. The clone shares
            // the existing channel, request counter and admission slots.
            let barrier = Client {
                timeout: budget,
                ..self.clone()
            };
            let generation = LeaderGeneration {
                term: local.term,
                incarnation: local.incarnation,
            };
            match tokio::time::timeout_at(proof_end, barrier.observe_read_visibility()).await {
                Ok(Ok(sample)) if sample.generation() == Some(generation) => proof = Some(sample),
                Ok(Ok(_)) | Ok(Err(Error::Unavailable)) | Err(_) => {}
                Ok(Err(error)) => return Err(error),
            }
        }
        Ok(ParticipantObservation {
            local,
            identity: self.identity.clone(),
            address: self.address,
            expires,
            proof,
        })
    }

    /// Advice only. Callers still certify the fixed cut on every required shard.
    pub fn participant_eligibility(
        &self,
        sample: &ParticipantObservation,
        version: u64,
        expected: Option<LeaderGeneration>,
    ) -> ReadEligibility {
        if !sample.is_fresh() {
            return ReadEligibility::Unknown;
        }
        if self.identity != sample.identity
            || self.address != sample.address
            || sample.role() != ServerState::Leader
            || sample
                .applied_prefix()
                .is_none_or(|prefix| prefix < version)
        {
            return ReadEligibility::Ineligible;
        }
        self.read_eligibility(sample.proof.as_ref(), version, expected)
    }
}
