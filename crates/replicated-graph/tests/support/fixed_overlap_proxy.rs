//! Loopback witness for the five-member failover fixture. No production listener.
use super::*;
use d2_raft::managed_rpc::grpc::wire::{
    self,
    managed_service_client::ManagedServiceClient,
    managed_service_server::{ManagedService, ManagedServiceServer},
    operation::Kind as Op,
    value::Kind as Val,
};
use std::sync::atomic::{AtomicBool, Ordering};
use tonic::{Request, Response, Status};

#[derive(Clone)]
struct Witness {
    upstream: ManagedServiceClient<tonic::transport::Channel>,
    directory: PathBuf,
    claimed: Arc<AtomicBool>,
    trace_voters: bool,
}

fn observation(req: &wire::Request, reply: &wire::Reply) -> Option<serde_json::Value> {
    let id = req.identity.as_ref()?;
    if reply.identity.as_ref() != Some(id)
        || reply.nonce != req.nonce
        || reply.version != req.version
    {
        return None;
    }
    let Some(wire::reply::Result::Value(value)) = &reply.result else {
        return None;
    };
    let op = req.operation.as_ref()?.kind.as_ref()?;
    // Reply.operation carries the managed protocol tag (not the protobuf oneof field).
    match (id.group, op, value.kind.as_ref()?) {
        (9, Op::Terminal(t), Val::Evidence(p))
            if reply.operation == 9 && t.version == 8 && p.through == 8 =>
        {
            Some(
                serde_json::json!({"stage":"terminal","version":8,"nonce":req.nonce,"node":id.node,"shard":9}),
            )
        }
        (7, op, Val::Status(status))
            if matches!(status.kind, Some(wire::status::Kind::Prepared(_))) =>
        {
            let write = match op {
                Op::Prepare(p) if reply.operation == 4 => p.request.as_ref()?,
                Op::PrepareRetained(p) if reply.operation == 18 => p.request.as_ref()?,
                _ => return None,
            };
            if write.shard != 7 || write.request_id.len() != 16 {
                return None;
            }
            Some(
                serde_json::json!({"stage":"prepared","transaction":write.request_id,"nonce":req.nonce,"node":id.node,"shard":7}),
            )
        }
        _ => None,
    }
}

#[tonic::async_trait]
impl ManagedService for Witness {
    async fn call(&self, request: Request<wire::Request>) -> Result<Response<wire::Reply>, Status> {
        let req = request.get_ref().clone();
        let trace = self.trace_voters
            && matches!(
                req.operation.as_ref().and_then(|op| op.kind.as_ref()),
                Some(Op::ReadVoters(_))
            );
        if trace {
            atomic_json(
                &self.directory.join(format!("attempt-{}.json", req.nonce)),
                &req.nonce,
            )
            .map_err(|e| Status::internal(e.to_string()))?;
        }
        let response = self.upstream.clone().call(request).await?;
        if trace {
            let r = response.get_ref();
            if let Some(wire::reply::Result::Value(wire::Value {
                kind: Some(Val::ReadVoters(voters)),
            })) = &r.result
            {
                if r.nonce == req.nonce
                    && r.operation == 19
                    && r.identity == req.identity
                    && r.version == req.version
                {
                    let event = serde_json::json!({"node":req.identity.as_ref().map(|id| id.node), "nonce":r.nonce, "index":voters.membership_index, "voters":voters.voters});
                    atomic_json(
                        &self.directory.join(format!("proof-{}.json", r.nonce)),
                        &event,
                    )
                    .map_err(|e| Status::internal(e.to_string()))?;
                }
            }
        }
        if self.directory.join("armed").exists() {
            if let Some(event) = observation(&req, response.get_ref()) {
                if !self.claimed.swap(true, Ordering::SeqCst) {
                    let record = |name| {
                        atomic_json(&self.directory.join(name), &event)
                            .map_err(|e| Status::internal(e.to_string()))
                    };
                    record("held.json")?;
                    tokio::time::timeout(Duration::from_secs(4), async {
                        while !self.directory.join("release").exists() {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    })
                    .await
                    .map_err(|_| Status::deadline_exceeded("fixture release deadline"))?;
                    record("released.json")?;
                }
            }
        }
        Ok(response)
    }
}

#[tokio::test]
#[ignore = "started by the isolated fixed overlap driver"]
async fn serve() -> anyhow::Result<()> {
    let endpoint: SocketAddr = std::env::var("OVERLAP_UPSTREAM")?.parse()?;
    anyhow::ensure!(endpoint.ip().is_loopback());
    let directory = PathBuf::from(std::env::var("OVERLAP_DIRECTORY")?);
    let trace_voters = directory.join("trace-voters").is_file();
    let upstream = if trace_voters {
        let channel =
            tonic::transport::Endpoint::from_shared(format!("http://{endpoint}"))?.connect_lazy();
        ManagedServiceClient::new(channel)
    } else {
        ManagedServiceClient::connect(format!("http://{endpoint}")).await?
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    atomic_json(&directory.join("ready.json"), &listener.local_addr()?)?;
    let proxy = Witness {
        upstream,
        directory,
        claimed: Arc::default(),
        trace_voters,
    };
    tonic::transport::Server::builder()
        .add_service(ManagedServiceServer::new(proxy))
        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
        .await?;
    Ok(())
}

#[test]
fn prepare_witness_requires_a_correlated_prepared_reply() {
    let id = Some(wire::Identity {
        group: 7,
        node: 1,
        ..Default::default()
    });
    let req = wire::Request {
        identity: id.clone(),
        nonce: 123,
        version: 1,
        operation: Some(wire::Operation {
            kind: Some(Op::Prepare(wire::Prepare {
                request: Some(wire::D1WriteRequest {
                    shard: 7,
                    request_id: vec![5; 16],
                    ..Default::default()
                }),
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    let result = |kind| {
        Some(wire::reply::Result::Value(wire::Value {
            kind: Some(Val::Status(wire::Status { kind: Some(kind) })),
        }))
    };
    let ok = wire::Reply {
        identity: id,
        nonce: 123,
        version: 1,
        operation: 4,
        result: result(wire::status::Kind::Prepared(wire::Empty {})),
    };
    assert_eq!(
        observation(&req, &ok).unwrap()["transaction"],
        serde_json::json!(vec![5; 16])
    );
    for wrong in [
        wire::Reply {
            result: None,
            ..ok.clone()
        },
        wire::Reply {
            result: result(wire::status::Kind::Unknown(wire::Empty {})),
            ..ok.clone()
        },
        wire::Reply {
            nonce: 124,
            ..ok.clone()
        },
        wire::Reply {
            operation: 5,
            ..ok.clone()
        },
        wire::Reply {
            identity: None,
            ..ok
        },
    ] {
        assert!(observation(&req, &wrong).is_none());
    }
}
