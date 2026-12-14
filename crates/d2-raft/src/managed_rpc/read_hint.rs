//! Participant visibility observations for choosing among approved managed endpoints.
use super::{Client, Error, Identity, NodeRef, Role};
use crate::D1Error;
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, time::Duration};
use tokio::time::Instant;

// Includes queueing, the request, and time spent holding the reply.
pub(super) const MAX_AGE: Duration = Duration::from_secs(1);

/// One observed leader term of one running node instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaderGeneration {
    pub term: u64,
    pub incarnation: [u8; 16],
}

pub(super) fn leader_generation(
    raft: &crate::network::Raft,
    node: u64,
    incarnation: [u8; 16],
) -> Option<LeaderGeneration> {
    let metrics = raft.metrics();
    let m = metrics.borrow();
    (m.running_state.is_ok()
        && m.id == node
        && m.current_term > 0
        && m.state == openraft::ServerState::Leader
        && m.current_leader == Some(node)
        && m.last_applied.is_some())
    .then_some(LeaderGeneration {
        term: m.current_term,
        incarnation,
    })
}

/// Advice for a fixed-version request. Only `Candidate` can prioritize a replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadEligibility {
    Unknown,
    Ineligible,
    Candidate,
}

#[derive(Debug)]
enum Visibility {
    Unready,
    Applied {
        prefix: u64,
        leader: Option<LeaderGeneration>,
    },
}

/// A bounded, receiver-timed sample of one configured participant.
#[derive(Debug)]
pub struct ReadObservation {
    identity: Identity,
    address: SocketAddr,
    expires: Instant,
    visibility: Visibility,
}
impl ReadObservation {
    /// Last observed managed decision prefix, shared by reads at or below this version.
    pub fn applied_prefix(&self) -> Option<u64> {
        match self.visibility {
            Visibility::Applied { prefix, .. } => Some(prefix),
            Visibility::Unready => None,
        }
    }

    /// Leadership generation observed on this participant during the poll.
    pub fn generation(&self) -> Option<LeaderGeneration> {
        match self.visibility {
            Visibility::Applied { leader, .. } => leader,
            Visibility::Unready => None,
        }
    }
}

impl Client {
    /// Poll once via the existing identified Visibility RPC; no rows are captured.
    /// Discard the prior observation on failure. An older peer supplies no leader hint.
    pub async fn observe_read_visibility(&self) -> Result<ReadObservation, Error> {
        if self.identity.role != Role::Participant {
            return Err(Error::Identity);
        }
        let expires = Instant::now() + MAX_AGE;
        let response = tokio::time::timeout_at(
            expires,
            NodeRef::Remote(self).observed_visibility(&self.identity.target),
        )
        .await
        .map_err(|_| Error::Unavailable)?;
        let visibility = match response {
            Ok((info, leader)) => Visibility::Applied {
                prefix: info.applied_prefix,
                leader,
            },
            Err(Error::Application(D1Error::NotActivated | D1Error::VisibilityNotEnabled)) => {
                Visibility::Unready
            }
            Err(error) => return Err(error),
        };
        Ok(ReadObservation {
            identity: self.identity.clone(),
            address: self.address,
            expires,
            visibility,
        })
    }

    /// Check a hint at selection time. Supply the latest known generation when available.
    /// Callers must retain every required logical shard and run normal request-time checks.
    pub fn read_eligibility(
        &self,
        observation: Option<&ReadObservation>,
        version: u64,
        expected: Option<LeaderGeneration>,
    ) -> ReadEligibility {
        let Some(sample) = observation.filter(|s| Instant::now() < s.expires) else {
            return ReadEligibility::Unknown;
        };
        if self.identity != sample.identity || self.address != sample.address {
            return ReadEligibility::Ineligible;
        }
        match sample.visibility {
            Visibility::Unready => ReadEligibility::Ineligible,
            Visibility::Applied { leader: None, .. } => ReadEligibility::Unknown,
            Visibility::Applied {
                prefix,
                leader: Some(leader),
            } => {
                if version <= prefix && expected.is_none_or(|known| known == leader) {
                    ReadEligibility::Candidate
                } else {
                    ReadEligibility::Ineligible
                }
            }
        }
    }
}
