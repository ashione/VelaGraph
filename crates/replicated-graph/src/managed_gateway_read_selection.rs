//! Fixed-session reads with one configured alternate and optional voter checks.
use super::*;
use d2_raft::managed_rpc::Role;

pub(super) struct Alternate {
    index: usize,
    client: Client,
    membership: Option<FixedMembership>,
    #[cfg(test)]
    pub(super) counts: Counts,
}

/// Explicitly pinned authority for one configured pair of fixed-read endpoints.
struct FixedMembership {
    source: Client,
    fallback: Option<Client>,
    primary: u64,
    accepted: Mutex<AcceptedVoters>,
}

/// Only the high-water mark is retained. It cannot authorize another open.
#[derive(Default)]
struct AcceptedVoters(Option<(u64, BTreeSet<u64>)>);

impl AcceptedVoters {
    fn accept(
        &mut self,
        index: u64,
        voters: BTreeSet<u64>,
    ) -> std::result::Result<(), cohort_reads::Error> {
        if let Some((old_index, old_voters)) = self.0.as_ref() {
            if index < *old_index || (index == *old_index && old_voters != &voters) {
                return Err(cohort_reads::Error::Unavailable);
            }
        }
        self.0 = Some((index, voters));
        Ok(())
    }

    fn contains(&self, node: u64) -> bool {
        self.0
            .as_ref()
            .is_some_and(|(_, voters)| voters.contains(&node))
    }
}

#[cfg(test)]
#[derive(Default)]
pub(super) struct Counts {
    pub probe_before_open: std::sync::atomic::AtomicBool,
    pub probes: std::sync::atomic::AtomicU64,
    pub failed_attempts: std::sync::atomic::AtomicU64,
}

impl Alternate {
    pub(super) fn has_membership(&self) -> bool {
        self.membership.is_some()
    }
}

impl Gateway {
    /// Enable a second approved replica of one participant for explicit-version OpenSession.
    /// The caller supplies both endpoints. Existing sessions retain their materialized view.
    pub async fn bind_remote_with_read_alternate(
        config: RemoteConfig,
        alternate: Client,
        bind: SocketAddr,
        deadline: Duration,
    ) -> Result<Self> {
        let mut config: OwnedConfig = config.into();
        config.install_read_alternate(alternate, None)?;
        Self::bind_config(config, bind, deadline, None).await
    }
}

impl OwnedConfig {
    pub(super) fn install_read_alternate(
        &mut self,
        alternate: Client,
        sources: Option<(Client, Option<Client>)>,
    ) -> Result<()> {
        self.binding
            .cohort
            .validate()
            .map_err(|_| Error::Identity)?;
        if self.members.len() != self.binding.cohort.members.len() {
            return Err(Error::Identity);
        }
        let id = alternate.identity();
        let index = self
            .binding
            .cohort
            .members
            .iter()
            .position(|m| {
                (m.shard, m.epoch, m.mode) == (id.target.shard, id.target.epoch, id.target.mode)
            })
            .ok_or(Error::Identity)?;
        let primary = match self.members.get(index) {
            Some(OwnedNode::Remote(c)) => c.identity(),
            _ => return Err(Error::Identity),
        };
        let mut expected = primary.clone();
        expected.node = id.node;
        if id != &expected
            || id.node == primary.node
            || id.node == 0
            || id.role != Role::Participant
            || id.authority != self.binding.authority
            || id.cohort != self.binding.cohort
            || self
                .members
                .iter()
                .chain([&self.coordinator])
                .any(|n| matches!(n, OwnedNode::Remote(c) if c.address() == alternate.address()))
        {
            return Err(Error::Identity);
        }
        let membership = if let Some((source, fallback)) = sources {
            for proof in std::iter::once(&source).chain(fallback.as_ref()) {
                let mut expected = primary.clone();
                expected.node = proof.identity().node;
                let conflicts =
                    |c: &Client| c.address() == proof.address() && c.identity() != proof.identity();
                if proof.identity() != &expected
                    || expected.node == 0
                    || conflicts(&alternate)
                    || self
                        .members
                        .iter()
                        .chain([&self.coordinator])
                        .any(|node| matches!(node, OwnedNode::Remote(c) if conflicts(c)))
                {
                    return Err(Error::Identity);
                }
            }
            if fallback.as_ref().is_some_and(|f| {
                f.identity().node == source.identity().node || f.address() == source.address()
            }) {
                return Err(Error::Identity);
            }
            Some(FixedMembership {
                source: source.with_bounded_admission(),
                fallback: fallback.map(|f| f.with_bounded_admission()),
                primary: primary.node,
                accepted: Mutex::default(),
            })
        } else {
            None
        };
        self.alternate_read = Some(Alternate {
            index,
            client: alternate.with_bounded_admission(),
            membership,
            #[cfg(test)]
            counts: Counts::default(),
        });
        Ok(())
    }

    pub(super) async fn acquire_read(
        &self,
        alternate: Option<&Alternate>,
        version: Option<u64>,
        expires: Instant,
    ) -> std::result::Result<cohort_reads::SnapshotSession, cohort_reads::Error> {
        let mut members = self.endpoints();
        if let Some(alt) = alternate {
            members[alt.index].0 = NodeRef::Remote(&alt.client);
        }
        let ttl = expires
            .checked_duration_since(Instant::now())
            .filter(|ttl| !ttl.is_zero())
            .ok_or(cohort_reads::Error::Expired)?;
        cohort_reads::acquire_endpoints(
            self.coordinator.reference(),
            self.binding.authority.clone(),
            self.binding.cohort.coordinator_epoch,
            members,
            version,
            ReadLimit {
                rows: 10000,
                bytes: SNAPSHOT_CHARGE / 2,
                operations: 100000,
            },
            ttl,
        )
        .await
    }

    pub(super) async fn capture_at(
        &self,
        version: Option<u64>,
        expires: Instant,
        end: Instant,
    ) -> std::result::Result<cohort_reads::SnapshotSession, cohort_reads::Error> {
        let Some(alt) = &self.alternate_read else {
            return self.acquire_read(None, version, expires).await;
        };
        if alt.membership.is_none() && version.is_none() {
            return self.acquire_read(None, version, expires).await;
        }
        let end = end
            .min(expires)
            .min(Instant::now() + cohort_reads::MAX_ACQUIRE_TIME);
        let membership = alt.membership.as_ref();
        let proof = if let Some(m) = membership {
            // A cached configuration only rejects stale responses. Each open needs
            // a fresh quorum-backed response from the configured source.
            let reply = tokio::time::timeout_at(end.into(), async {
                if let (Some(fallback), Some(_)) = (&m.fallback, version) {
                    match m
                        .source
                        .read_voters_unless_connection_refused(end.into())
                        .await?
                    {
                        Some(proof) => Ok(proof),
                        None => fallback.certified_read_voters_at(end.into()).await,
                    }
                } else {
                    m.source.certified_read_voters().await
                }
            })
            .await;
            let now = Instant::now();
            if now >= expires {
                return Err(cohort_reads::Error::Expired);
            }
            if now >= end {
                return Err(cohort_reads::Error::Unavailable);
            }
            let (index, voters) = reply
                .map_err(|_| cohort_reads::Error::Unavailable)?
                .map_err(|_| cohort_reads::Error::Unavailable)?;
            // Keep only the configured data nodes certified by this open.
            // A later proof can revoke eligibility, but cannot grant it here.
            let approved =
                [m.primary, alt.client.identity().node].map(|node| voters.get(&node).copied());
            m.accepted.lock().unwrap().accept(index, voters)?;
            Some((m, approved))
        } else {
            None
        };
        let candidates = &[None, Some(alt)][..];
        #[cfg(test)]
        let candidates = if let (None, Some(v)) = (membership, version) {
            match alt.probe_preference(v, end).await? {
                d2_raft::managed_rpc::ReadEligibility::Candidate => &[Some(alt), None][..],
                d2_raft::managed_rpc::ReadEligibility::Ineligible => &[None][..],
                d2_raft::managed_rpc::ReadEligibility::Unknown => candidates,
            }
        } else {
            candidates
        };
        // Every attempt preserves the caller's version constraint, cohort, TTL and deadline.
        // A slow required shard can use the full budget on either route.
        for (i, candidate) in candidates.iter().copied().enumerate() {
            if Instant::now() >= end {
                break;
            }
            let permitted = || {
                proof.is_none_or(|(m, approved)| {
                    let node = candidate.map_or(m.primary, |a| a.client.identity().node);
                    approved.contains(&Some(node)) && m.accepted.lock().unwrap().contains(node)
                })
            };
            if !permitted() {
                continue;
            }
            let attempt =
                tokio::time::timeout_at(end.into(), self.acquire_read(candidate, version, expires))
                    .await;
            // A ready inner RPC can win the timer poll at the deadline.
            let outcome = match attempt {
                Ok(result) if Instant::now() < end => result,
                _ if Instant::now() >= expires => Err(cohort_reads::Error::Expired),
                _ => Err(cohort_reads::Error::Unavailable),
            };
            #[cfg(test)]
            if outcome.is_err() {
                alt.counts
                    .failed_attempts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            if !permitted() {
                continue;
            }
            match outcome {
                Err(
                    cohort_reads::Error::Unavailable
                    | cohort_reads::Error::Application(d2_raft::D1Error::VisibilityNotApplied),
                ) if i + 1 < candidates.len() => continue,
                result => return result,
            }
        }
        Err(if Instant::now() >= expires {
            cohort_reads::Error::Expired
        } else {
            cohort_reads::Error::Unavailable
        })
    }
}

// Test-only comparison arm. Counts actual transport dispatches on the isolated gateway.
#[cfg(test)]
impl Alternate {
    async fn probe_preference(
        &self,
        version: u64,
        end: Instant,
    ) -> std::result::Result<d2_raft::managed_rpc::ReadEligibility, cohort_reads::Error> {
        use d2_raft::managed_rpc::{Error as RpcError, ReadEligibility};
        use std::sync::atomic::Ordering;
        if !self.counts.probe_before_open.load(Ordering::Relaxed) {
            return Ok(ReadEligibility::Unknown);
        }
        let before = self.client.dispatched_calls();
        let budget = end.saturating_duration_since(Instant::now()) / 4;
        let observed = tokio::time::timeout(budget, self.client.observe_read_visibility()).await;
        self.counts
            .probes
            .fetch_add(self.client.dispatched_calls() - before, Ordering::Relaxed);
        match observed {
            Ok(Ok(sample)) => Ok(self.client.read_eligibility(Some(&sample), version, None)),
            Ok(Err(RpcError::Capacity | RpcError::Unavailable)) | Err(_) => {
                Ok(ReadEligibility::Unknown)
            }
            Ok(Err(error)) => Err(error.into()),
        }
    }
}

#[cfg(test)]
mod membership_tests {
    use super::AcceptedVoters;
    use std::collections::BTreeSet;

    #[test]
    fn late_membership_cannot_restore_a_removed_voter() {
        let mut observed = AcceptedVoters::default();
        let old = BTreeSet::from([1, 2, 3]);
        let current = BTreeSet::from([2, 3]);
        observed.accept(41, old.clone()).unwrap();
        observed.accept(44, current.clone()).unwrap();
        assert!(observed.accept(41, old.clone()).is_err());
        assert!(observed.accept(44, old).is_err());
        assert!(!observed.contains(1));
        assert!(observed.contains(2));
        observed.accept(44, current).unwrap();
    }
}
