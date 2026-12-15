//! Read-only observations of one admitted projection partition. No source, checkpoint or replica address comes from the wire.
use super::{admitted, codec, projection_proto as pb, ResponseEnd};
use crate::{
    managed_gateway::{check_deadline, Entity, Error, QueryFailure, Retained, SnapshotUse, State},
    routing::{
        projection::{ProjectionBinding, ProjectionTarget},
        RouteError,
    },
};
use prost::Message;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tonic::{Request, Response, Status};
use velagraph::{
    ordered_projection::{
        replay::{BatchObservationError, Position, ProjectionLineage, QueryablePosition},
        View,
    },
    ExecutionControl, Value,
};

#[cfg(all(test, target_os = "linux", feature = "projection-restore"))]
type PinHook = Arc<std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>>;

#[derive(Clone)]
pub(in crate::managed_gateway) enum Candidates {
    Admitted([Arc<ProjectionBinding>; 2]),
    #[cfg(all(target_os = "linux", feature = "projection-restore"))]
    Publisher {
        root: Arc<checkpoint_object_store::projection_publication::Publisher>,
        #[cfg(test)]
        after_pin: PinHook,
    },
}

#[derive(Clone)]
pub(super) enum Handler {
    Fixed(Arc<ProjectionBinding>),
    Published {
        state: Arc<State>,
        record: Entity,
        candidates: Candidates,
    },
}

// Matches the caller-managed, single-partition publication record. The host
// fixes the vertex and eligible bindings; the row cannot introduce an endpoint.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Release {
    graph: u64,
    generation: u64,
    lineage: ProjectionLineage,
    applied: Position,
    partition_version: u64,
    #[cfg(all(target_os = "linux", feature = "projection-restore"))]
    publication: Option<LocalReceipt>,
}
#[cfg(all(target_os = "linux", feature = "projection-restore"))]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalReceipt {
    checkpoint_id: String,
    manifest_sha256: String,
    source_sha256: String,
}
impl Release {
    fn selects(&self, binding: &ProjectionBinding) -> bool {
        #[cfg(all(target_os = "linux", feature = "projection-restore"))]
        if self.publication.is_some() {
            return false;
        }
        let t = binding.target();
        self.graph == t.graph.0.get()
            && self.generation == t.generation.0.get()
            && self.lineage == t.lineage
            && self.applied.partition == t.partition
    }
}

fn unavailable() -> Status {
    codec::error(Error::Query(QueryFailure::Unavailable))
}
fn timeout() -> Status {
    codec::error(Error::Query(QueryFailure::Timeout))
}

// Response metadata preserves the closed protobuf schema used by older clients.
const GRAPH_VERSION: &str = "velagraph-published-graph-version";

/// Return the fixed managed graph version that selected this exact published
/// partition cut. Pass the request and its own successful ObserveBatch reply
/// from a trusted listener, before calling into_inner(). None means that this
/// pair cannot establish publication at the requested floor. A caller must
/// separately know which target and source offset cover its batch.
pub fn published_batch_graph_version(
    request: &pb::ObserveBatchRequest,
    response: &Response<pb::ObserveBatchResponse>,
) -> Option<u64> {
    let reply = response.get_ref();
    let pb::observe_batch_response::Outcome::Ready(rows) = reply.outcome.as_ref()? else {
        return None;
    };
    if request.target.as_ref()? != reply.target.as_ref()?
        || reply.applied_offset < request.minimum_offset?
        || request.row_ids.is_empty()
        || rows.rows.len() != request.row_ids.len()
        || rows.rows.iter().any(|row| row.value.is_none())
    {
        return None;
    }
    let mut headers = response.metadata().get_all(GRAPH_VERSION).iter();
    let raw = headers.next()?.to_str().ok()?;
    let version = raw.parse::<u64>().ok()?;
    (headers.next().is_none() && version.to_string() == raw).then_some(version)
}

#[derive(Clone, Copy)]
struct PublishedCut {
    position: QueryablePosition,
    graph_version: u64,
}

impl Handler {
    fn requested(&self, target: Option<pb::Target>) -> Result<pb::Target, Status> {
        let requested = target.ok_or_else(|| codec::error(Error::Identity))?;
        let matches =
            |binding: &Arc<ProjectionBinding>| pb::Target::from(binding.target()) == requested;
        let allowed = match self {
            Self::Fixed(binding) => matches(binding),
            Self::Published {
                candidates: Candidates::Admitted(c),
                ..
            } => c.iter().any(matches),
            #[cfg(all(target_os = "linux", feature = "projection-restore"))]
            Self::Published {
                candidates: Candidates::Publisher { root, .. },
                ..
            } => root.graph().get() == requested.graph_id,
        };
        if !allowed {
            return Err(codec::error(Error::Identity));
        }
        Ok(requested)
    }

    // Keep the outer deadline separate from a completed read's application status.
    // The transport still needs time to deliver a deadline error on a queued read.
    async fn with_projection<T: Send + 'static>(
        &self,
        requested: pb::Target,
        call: &super::Call,
        end: Instant,
        read: impl FnOnce(&ProjectionBinding, Option<PublishedCut>, &ExecutionControl) -> Result<T, Status>
            + Send
            + 'static,
    ) -> Result<Result<T, Status>, Status> {
        let reading = async {
            let snapshot = match self {
                Self::Fixed(_) => None,
                Self::Published { state, .. } => {
                    // An automatic fixed session may legally choose the common older
                    // prefix of lagging shards. A published read must resolve the release
                    // at the coordinator's sampled head or report unavailability.
                    let config = &state.config;
                    let summary = config
                        .coordinator
                        .reference()
                        .summary(
                            &config.binding.authority,
                            config.binding.cohort.coordinator_epoch,
                        )
                        .await
                        .map_err(|_| unavailable())?;
                    if summary.cohort != config.binding.cohort {
                        return Err(unavailable());
                    }
                    let ttl = end
                        .checked_duration_since(Instant::now())
                        .ok_or_else(timeout)?;
                    Some(
                        state
                            .capture(
                                SnapshotUse::FixedSession(Some(summary.resolved_prefix)),
                                ttl,
                                end,
                                call.work.clone(),
                            )
                            .await
                            .map_err(|e| match e {
                                Error::Capacity => codec::error(e),
                                _ => unavailable(),
                            })?,
                    )
                }
            };
            let handler = self.clone();
            let work = call.work.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = work;
                let remaining = end
                    .checked_duration_since(Instant::now())
                    .ok_or_else(timeout)?;
                let control =
                    ExecutionControl::new(Default::default(), remaining).map_err(|_| timeout())?;
                let (binding, release) =
                    handler.select(snapshot.as_deref(), &requested, &control)?;
                if pb::Target::from(binding.target()) != requested {
                    return Err(codec::error(Error::Identity));
                }
                let cut = match release {
                    Some(release) => Some(PublishedCut {
                        position: QueryablePosition {
                            applied: release.applied,
                            version: release.partition_version,
                        },
                        // The same retained session supplied the release vertex in select().
                        graph_version: snapshot
                            .as_ref()
                            .ok_or_else(unavailable)?
                            .descriptor
                            .version,
                    }),
                    None => None,
                };
                read(&binding, cut, &control)
            })
            .await
            .map_err(|_| unavailable())?
        };
        let result = tokio::time::timeout_at(end.into(), reading)
            .await
            .map_err(|_| timeout())?;
        if Instant::now() >= end {
            return Err(timeout());
        }
        Ok(result)
    }

    fn select(
        &self,
        snapshot: Option<&Retained>,
        _requested: &pb::Target,
        _control: &ExecutionControl,
    ) -> Result<(Arc<ProjectionBinding>, Option<Release>), Status> {
        match self {
            Self::Fixed(binding) => Ok((binding.clone(), None)),
            Self::Published {
                record, candidates, ..
            } => {
                let vertex = snapshot
                    .ok_or_else(unavailable)?
                    .snapshot
                    .vertex(record.vertex())
                    .map_err(|_| unavailable())?
                    .ok_or_else(unavailable)?;
                let Some(Value::Text(text)) = vertex.properties.get("release") else {
                    return Err(unavailable());
                };
                let release: Release = serde_json::from_str(text).map_err(|_| unavailable())?;
                let binding = match candidates {
                    Candidates::Admitted(bindings) => bindings
                        .iter()
                        .find(|b| release.selects(b))
                        .cloned()
                        .ok_or_else(unavailable)?,
                    #[cfg(all(target_os = "linux", feature = "projection-restore"))]
                    Candidates::Publisher {
                        root,
                        #[cfg(test)]
                        after_pin,
                    } => {
                        // Both the committed graph record and the publisher's sealed
                        // build must independently name this exact native checkpoint.
                        let local = root.current().map_err(|_| unavailable())?;
                        let b = local.build.as_ref().ok_or_else(unavailable)?;
                        let target = ProjectionTarget {
                            graph: crate::routing::directory::GraphId(b.owner.graph),
                            generation: crate::routing::directory::GraphGeneration(
                                b.owner.generation,
                            ),
                            lineage: b.lineage.clone(),
                            partition: local.source.cut.partition,
                        };
                        let receipt = release.publication.as_ref().ok_or_else(unavailable)?;
                        if receipt.checkpoint_id != local.receipt.checkpoint_id
                            || receipt.manifest_sha256 != local.receipt.manifest_sha256
                            || receipt.source_sha256 != local.source.sha256
                            || release.graph != b.owner.graph.get()
                            || release.generation != b.owner.generation.get()
                            || release.lineage != b.lineage
                            || release.applied != local.source.cut
                            || release.partition_version != b.partition_version
                        {
                            return Err(unavailable());
                        }
                        if pb::Target::from(&target) != *_requested {
                            return Err(codec::error(Error::Identity));
                        }
                        let pinned = root.pin(&local, _control).map_err(|_| unavailable())?;
                        #[cfg(test)]
                        {
                            let pause = after_pin.lock().unwrap().take();
                            if let Some(pause) = pause {
                                pause();
                            }
                        }
                        Arc::new(
                            ProjectionBinding::leased(target, pinned, _control)
                                .map_err(|_| unavailable())?,
                        )
                    }
                };
                Ok((binding, Some(release)))
            }
        }
    }
}

impl From<&ProjectionTarget> for pb::Target {
    fn from(target: &ProjectionTarget) -> Self {
        Self {
            graph_id: target.graph.0.get(),
            generation: target.generation.0.get(),
            lineage: target.lineage.as_bytes().into(),
            source: target.partition.source.into(),
            pair: Some(target.partition.pair),
            view: match target.partition.view {
                View::First => pb::View::First,
                View::Second => pb::View::Second,
            } as i32,
        }
    }
}

#[tonic::async_trait]
impl pb::projection_service_server::ProjectionService for Handler {
    async fn observe_batch(
        &self,
        request: Request<pb::ObserveBatchRequest>,
    ) -> Result<Response<pb::ObserveBatchResponse>, Status> {
        let call = admitted(&request)?;
        let input = request.into_inner();
        let requested = self.requested(input.target)?;
        let floor = codec::required(input.minimum_offset).map_err(codec::error)?;
        let time = codec::required(input.time).map_err(codec::error)?;
        if input.row_ids.is_empty() {
            return Err(codec::error(Error::Protocol));
        }
        let budget = Duration::from_millis(input.timeout_millis);
        check_deadline(budget).map_err(codec::error)?;
        let end = call.end.min(call.started + budget);
        let (message, graph_version) = self
            .with_projection(requested, &call, end, move |binding, cut, control| {
                let observed = binding
                    .observe_batch(
                        cut.map(|c| c.position),
                        floor,
                        time,
                        &input.row_ids,
                        control,
                    )
                    .map_err(|err| match err {
                        BatchObservationError::Read(
                            velagraph::Error::ExecutionDeadlineExceeded,
                        ) => timeout(),
                        BatchObservationError::Capacity => codec::error(Error::Capacity),
                        _ => unavailable(),
                    })?
                    .ok_or_else(unavailable)?;
                use pb::observe_batch_response::Outcome;
                use pb::observed_row::Value;
                // A witnessed release can admit later local replay for ordinary reads.
                // Never label that newer cursor with the older graph's selection.
                let graph_version = cut
                    .filter(|c| observed.rows.is_some() && observed.position == c.position)
                    .map(|c| c.graph_version);
                let outcome = match observed.rows {
                    None => Outcome::Pending(pb::Empty {}),
                    Some(rows) => Outcome::Ready(pb::ObservedRows {
                        rows: rows
                            .into_iter()
                            .map(|row| pb::ObservedRow {
                                value: Some(match row.ids {
                                    Some(ids) => Value::Present(pb::ProjectionRow { ids }),
                                    None => Value::Missing(pb::Empty {}),
                                }),
                            })
                            .collect(),
                    }),
                };
                let message = pb::ObserveBatchResponse {
                    target: Some(binding.target().into()),
                    applied_offset: observed.position.applied.offset,
                    partition_version: observed.position.version,
                    outcome: Some(outcome),
                };
                if message.encoded_len() > super::MAX_RESPONSE_BYTES {
                    return Err(codec::error(Error::Capacity));
                }
                codec::bounded::validate_bytes::<pb::ObserveBatchResponse>(
                    &message.encode_to_vec(),
                )?;
                Ok((message, graph_version))
            })
            .await??;
        call.budget.send_replace(end);
        let mut response = Response::new(message);
        if let Some(version) = graph_version {
            response
                .metadata_mut()
                .insert(GRAPH_VERSION, version.into());
        }
        response.extensions_mut().insert(ResponseEnd(end));
        Ok(response)
    }

    async fn observe_point(
        &self,
        request: Request<pb::ObserveRequest>,
    ) -> Result<Response<pb::ObserveResponse>, Status> {
        let call = admitted(&request)?;
        let input = request.into_inner();
        let requested = self.requested(input.target)?;
        let floor = codec::required(input.minimum_offset).map_err(codec::error)?;
        let time = codec::required(input.time).map_err(codec::error)?;
        let id = codec::required(input.row_id).map_err(codec::error)?;
        let budget = Duration::from_millis(input.timeout_millis);
        check_deadline(budget).map_err(codec::error)?;
        let end = call.end.min(call.started + budget);
        let message = self
            .with_projection(requested, &call, end, move |binding, cut, control| {
                let observed = match cut {
                    Some(cut) => {
                        binding.observe_published_point(cut.position, floor, time, id, control)
                    }
                    None => binding
                        .observe_point(binding.target(), floor, time, id, control)
                        .map(Some),
                }
                .map_err(|e| {
                    codec::error(match e {
                        RouteError::PlacementMismatch => Error::Identity,
                        RouteError::Graph(velagraph::Error::ExecutionDeadlineExceeded) => {
                            Error::Query(QueryFailure::Timeout)
                        }
                        _ => Error::Query(QueryFailure::Unavailable),
                    })
                })?;
                let point = observed.ok_or_else(unavailable)?.point;
                use pb::observe_response::Outcome;
                let outcome = match point.row {
                    None => Outcome::Pending(pb::Empty {}),
                    Some(row) => match row.ids {
                        None => Outcome::Missing(pb::Empty {}),
                        Some(ids) => Outcome::Present(pb::ProjectionRow { ids }),
                    },
                };
                let message = pb::ObserveResponse {
                    target: Some(binding.target().into()),
                    applied_offset: point.position.applied.offset,
                    partition_version: point.position.version,
                    outcome: Some(outcome),
                };
                if message.encoded_len() > super::MAX_RESPONSE_BYTES {
                    return Err(codec::error(Error::Capacity));
                }
                codec::bounded::validate_bytes::<pb::ObserveResponse>(&message.encode_to_vec())?;
                Ok::<_, Status>(message)
            })
            .await?;
        call.budget.send_replace(end);
        let mut response = Response::new(message?);
        response.extensions_mut().insert(ResponseEnd(end));
        Ok(response)
    }
}
