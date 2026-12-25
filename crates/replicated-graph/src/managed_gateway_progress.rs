//! Read the application-owned progress marker through a retained graph view.
use super::{
    Entity, Error, GatewayClient, Operation, Query, QueryData, Reply, Result, Session,
    VertexBatchProgress,
};
use crate::remote::query::{QualifiedElement, QueryCompleteness, QueryRow};
use std::time::Duration;
use velagraph::Value;

/// Application progress observed at one fixed graph version. The marker's
/// owner is responsible for source continuity and exclusive updates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VertexBatchObservation {
    pub marker: Entity,
    pub dataset: String,
    pub generation: i64,
    /// Actual value read from the marker in this view.
    pub source_offset: i64,
    /// Version of the retained session that returned the marker.
    pub graph_version: u64,
    /// Inclusive comparison with the requested next_offset, not a write receipt.
    pub reached: bool,
    /// Preserves the traversal's separate adjacency completeness contract.
    pub completeness: QueryCompleteness,
}

impl VertexBatchProgress {
    /// Observe this batch's source floor with one Traverse on an existing
    /// session. No new session, polling or submission. Use Status with the
    /// exact original Write to establish that particular request's outcome.
    ///
    /// A different dataset or generation returns Identity. A missing or
    /// malformed marker returns Protocol. The marker ID must fit a Gremlin
    /// integer literal. A valid earlier position is returned with reached=false.
    pub async fn observe_at(
        &self,
        client: &GatewayClient,
        session: &Session,
        deadline: Duration,
    ) -> Result<VertexBatchObservation> {
        self.validate_progress()?;
        let id = i64::try_from(self.marker.id).map_err(|_| Error::Protocol)?;
        let query = Query {
            partition: self.marker.partition,
            text: format!("g.V({id}).valueMap('dataset','generation','source_offset')"),
        };
        // GatewayClient already checks the echoed session, query and binding.
        let Reply::Traverse { session, data, .. } = client
            .request(
                Operation::Traverse {
                    session: session.clone(),
                    query,
                },
                deadline,
            )
            .await?
        else {
            return Err(Error::Protocol);
        };
        self.observation(session.version, data)
    }

    fn observation(&self, graph_version: u64, data: QueryData) -> Result<VertexBatchObservation> {
        let [QueryRow::PropertyMap { source, properties }] = data.rows.as_slice() else {
            return Err(Error::Protocol);
        };
        let marker = QualifiedElement::Vertex {
            partition: self.marker.partition,
            id: self.marker.id,
        };
        if *source != marker || properties.len() != 3 {
            return Err(Error::Protocol);
        }
        let get = |key: &str| properties.get(key).map(Vec::as_slice);
        let (
            Some([Value::Text(dataset)]),
            Some([Value::Integer(generation)]),
            Some([Value::Integer(offset)]),
        ) = (get("dataset"), get("generation"), get("source_offset"))
        else {
            return Err(Error::Protocol);
        };
        if dataset.is_empty() || *generation < 0 || *offset < 0 {
            return Err(Error::Protocol);
        }
        if *dataset != self.dataset || *generation != self.generation {
            return Err(Error::Identity);
        }
        Ok(VertexBatchObservation {
            marker: self.marker,
            dataset: dataset.clone(),
            generation: *generation,
            source_offset: *offset,
            graph_version,
            reached: *offset >= self.next_offset,
            completeness: data.completeness,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use Value::{Integer, Null, Text};

    #[test]
    fn progress_requires_one_complete_typed_marker() {
        let batch = VertexBatchProgress {
            marker: Entity {
                partition: 7,
                id: 1,
            },
            dataset: "orders".into(),
            generation: 3,
            expected_offset: 0,
            next_offset: 90,
        };
        let read = |rows| {
            batch.observation(
                5,
                QueryData {
                    rows,
                    completeness: QueryCompleteness::Unverified,
                },
            )
        };
        let source = QualifiedElement::Vertex {
            partition: 7,
            id: 1,
        };
        let values = BTreeMap::from([
            ("dataset".into(), vec![Text("orders".into())]),
            ("generation".into(), vec![Integer(3)]),
            ("source_offset".into(), vec![Integer(91)]),
        ]);
        let row = |source| QueryRow::PropertyMap {
            source,
            properties: values.clone(),
        };
        let ahead = read(vec![row(source)]).unwrap();
        assert!(ahead.reached);
        assert_eq!((ahead.source_offset, ahead.graph_version), (91, 5));
        for rows in [
            vec![],
            vec![QueryRow::Count(1)],
            vec![row(source), row(source)],
            vec![row(QualifiedElement::Vertex {
                partition: 8,
                id: 1,
            })],
            vec![row(QualifiedElement::Vertex {
                partition: 7,
                id: 2,
            })],
            vec![row(QualifiedElement::Edge {
                partition: 7,
                id: 1,
            })],
        ] {
            assert_eq!(read(rows), Err(Error::Protocol));
        }
        for (key, replacement) in [
            ("dataset", Some(vec![Text(String::new())])),
            ("generation", Some(vec![Integer(-1)])),
            ("generation", Some(vec![Text("3".into())])),
            ("source_offset", None),
            ("source_offset", Some(vec![])),
            ("source_offset", Some(vec![Null])),
            ("source_offset", Some(vec![Integer(-1)])),
            ("source_offset", Some(vec![Text("90".into())])),
            ("source_offset", Some(vec![Integer(90), Integer(91)])),
            ("extra", Some(vec![Integer(1)])),
        ] {
            let mut properties = values.clone();
            if let Some(v) = replacement {
                properties.insert(key.into(), v);
            } else {
                properties.remove(key);
            }
            assert_eq!(
                read(vec![QueryRow::PropertyMap { source, properties }]),
                Err(Error::Protocol)
            );
        }
    }
}
