use super::gateway::{
    Binding, Entity, GatewayClient, Mutation, Operation, Patch, PropertyCondition, Reply, Write,
    WriteStatus, MAX_REQUEST_BYTES,
};
use anyhow::{bail, ensure, Context};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::File,
    io::Read,
    net::SocketAddr,
    path::Path,
    time::{Duration, Instant},
};
use velagraph::Value;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intent {
    pub endpoint: SocketAddr,
    pub binding: Binding,
    pub external_id: [u8; 16],
    pub vertex: Entity,
    pub expected_release: String,
    pub next_release: String,
}

impl Intent {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        // This local example accepts small intent files; the gateway also enforces its wire limits.
        let mut bytes = Vec::new();
        File::open(path)?
            .take((MAX_REQUEST_BYTES + 1) as u64)
            .read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() <= MAX_REQUEST_BYTES,
            "oversize publication intent"
        );
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub fn write(&self) -> Write {
        Write {
            external_id: self.external_id,
            mutation: Mutation::PatchVertexIf {
                vertex: self.vertex,
                conditions: BTreeMap::from([(
                    "release".into(),
                    PropertyCondition::Value(Value::Text(self.expected_release.clone())),
                )]),
                patch: Patch {
                    set: BTreeMap::from([(
                        "release".into(),
                        Value::Text(self.next_release.clone()),
                    )]),
                    remove: Default::default(),
                },
            },
        }
    }

    pub async fn recover(&self) -> anyhow::Result<Reply> {
        ensure!(
            self.endpoint.ip().is_loopback(),
            "expected the configured loopback gateway"
        );
        ensure!(
            self.expected_release != self.next_release,
            "release did not change"
        );
        let client = GatewayClient::new(self.endpoint, self.binding.clone());
        let write = self.write();
        let budget = Duration::from_secs(10);
        let start = Instant::now();
        let status = client
            .request(Operation::Status(write.clone()), budget)
            .await?;
        let result = match status {
            Reply::Write {
                external_id,
                transaction_id: None,
                status: WriteStatus::Absent,
            } if external_id == self.external_id => {
                let remaining = budget
                    .checked_sub(start.elapsed())
                    .context("publication deadline elapsed")?;
                client.request(Operation::Submit(write), remaining).await?
            }
            observed => observed,
        };
        match &result {
            Reply::Write {
                external_id,
                transaction_id: Some(_),
                status: WriteStatus::Committed { visible: true, .. },
            } if *external_id == self.external_id => Ok(result),
            other => bail!("publication has no visible commit receipt: {other:?}"),
        }
    }
}
