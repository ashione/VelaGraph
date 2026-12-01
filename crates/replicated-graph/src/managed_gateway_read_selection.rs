//! Bounded read-only failover for an explicit version and one configured alternate.
use super::*;
use d2_raft::managed_rpc::Role;

pub(super) struct Alternate {
    index: usize,
    client: Client,
    #[cfg(test)]
    pub(super) counts: Counts,
}

#[cfg(test)]
#[derive(Default)]
pub(super) struct Counts {
    pub probe_before_open: std::sync::atomic::AtomicBool,
    pub probes: std::sync::atomic::AtomicU64,
    pub failed_attempts: std::sync::atomic::AtomicU64,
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
        config
            .binding
            .cohort
            .validate()
            .map_err(|_| Error::Identity)?;
        if config.members.len() != config.binding.cohort.members.len() {
            return Err(Error::Identity);
        }
        let id = alternate.identity();
        let index = config
            .binding
            .cohort
            .members
            .iter()
            .position(|m| {
                (m.shard, m.epoch, m.mode) == (id.target.shard, id.target.epoch, id.target.mode)
            })
            .ok_or(Error::Identity)?;
        let primary = config.members.get(index).ok_or(Error::Identity)?.identity();
        let mut expected = primary.clone();
        expected.node = id.node;
        if id != &expected
            || id.node == primary.node
            || id.node == 0
            || id.role != Role::Participant
            || id.authority != config.binding.authority
            || id.cohort != config.binding.cohort
            || config
                .members
                .iter()
                .chain([&config.coordinator])
                .any(|c| c.address() == alternate.address())
        {
            return Err(Error::Identity);
        }
        let mut config: OwnedConfig = config.into();
        config.alternate_read = Some(Alternate {
            index,
            client: alternate.with_bounded_admission(),
            #[cfg(test)]
            counts: Counts::default(),
        });
        Self::bind_config(config, bind, deadline, None).await
    }
}

impl OwnedConfig {
    async fn acquire_read(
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
        let (Some(alt), Some(v)) = (&self.alternate_read, version) else {
            return self.acquire_read(None, version, expires).await;
        };
        let end = end
            .min(expires)
            .min(Instant::now() + cohort_reads::MAX_ACQUIRE_TIME);
        let candidates = &[None, Some(alt)][..];
        #[cfg(test)]
        let candidates = match alt.probe_preference(v, end).await? {
            d2_raft::managed_rpc::ReadEligibility::Candidate => &[Some(alt), None][..],
            d2_raft::managed_rpc::ReadEligibility::Ineligible => &[None][..],
            d2_raft::managed_rpc::ReadEligibility::Unknown => candidates,
        };
        // Both attempts use the same V, complete cohort, absolute TTL and request deadline.
        // A slow required shard can use the full budget on either route.
        for (i, candidate) in candidates.iter().copied().enumerate() {
            if Instant::now() >= end {
                break;
            }
            let attempt =
                tokio::time::timeout_at(end.into(), self.acquire_read(candidate, Some(v), expires))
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
