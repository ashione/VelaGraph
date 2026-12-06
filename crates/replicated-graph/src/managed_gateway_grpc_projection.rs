//! One admitted point read. No source, checkpoint or replica address comes from the wire.
use super::{admitted, codec, projection_proto as pb, ResponseEnd};
use crate::{
    managed_gateway::{check_deadline, Error, QueryFailure},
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
use velagraph::{ordered_projection::View, ExecutionControl};

pub(super) struct Handler(pub(super) Arc<ProjectionBinding>);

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
    async fn observe_point(
        &self,
        request: Request<pb::ObserveRequest>,
    ) -> Result<Response<pb::ObserveResponse>, Status> {
        let call = admitted(&request)?;
        let input = request.into_inner();
        let target = pb::Target::from(self.0.target());
        if input.target.as_ref() != Some(&target) {
            return Err(codec::error(Error::Identity));
        }
        let floor = codec::required(input.minimum_offset).map_err(codec::error)?;
        let time = codec::required(input.time).map_err(codec::error)?;
        let id = codec::required(input.row_id).map_err(codec::error)?;
        let budget = Duration::from_millis(input.timeout_millis);
        check_deadline(budget).map_err(codec::error)?;
        let end = call.end.min(call.started + budget);
        let binding = self.0.clone();
        let work = call.work.clone();
        let timeout = || codec::error(Error::Query(QueryFailure::Timeout));
        let reading = tokio::task::spawn_blocking(move || {
            let _permit = work;
            let remaining = end
                .checked_duration_since(Instant::now())
                .ok_or_else(timeout)?;
            let control =
                ExecutionControl::new(Default::default(), remaining).map_err(|_| timeout())?;
            let point = binding
                .observe_point(binding.target(), floor, time, id, &control)
                .map_err(|e| {
                    codec::error(match e {
                        RouteError::PlacementMismatch => Error::Identity,
                        RouteError::Graph(velagraph::Error::ExecutionDeadlineExceeded) => {
                            Error::Query(QueryFailure::Timeout)
                        }
                        _ => Error::Query(QueryFailure::Unavailable),
                    })
                })?
                .point;
            use pb::observe_response::Outcome;
            let outcome = match point.row {
                None => Outcome::Pending(pb::Empty {}),
                Some(row) => match row.ids {
                    None => Outcome::Missing(pb::Empty {}),
                    Some(ids) => Outcome::Present(pb::ProjectionRow { ids }),
                },
            };
            let message = pb::ObserveResponse {
                target: Some(target),
                applied_offset: point.position.applied.offset,
                partition_version: point.position.version,
                outcome: Some(outcome),
            };
            if message.encoded_len() > super::MAX_RESPONSE_BYTES {
                return Err(codec::error(Error::Capacity));
            }
            codec::bounded::validate_bytes::<pb::ObserveResponse>(&message.encode_to_vec())?;
            Ok::<_, Status>(message)
        });
        let message = tokio::time::timeout_at(end.into(), reading)
            .await
            .map_err(|_| timeout())?
            .map_err(|_| codec::error(Error::Query(QueryFailure::Unavailable)))??;
        if Instant::now() >= end {
            return Err(timeout());
        }
        call.budget.send_replace(end);
        let mut response = Response::new(message);
        response.extensions_mut().insert(ResponseEnd(end));
        Ok(response)
    }
}
