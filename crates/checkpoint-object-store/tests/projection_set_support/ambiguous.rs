//! Exercise the publisher's outcome when S3 has acknowledged a conditional create.
use super::*;
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{aws::AmazonS3, prefix::PrefixStore, PutPayload, PutResult};
use std::{collections::BTreeMap, sync::Mutex};

#[derive(Debug, Default)]
struct Evidence {
    attempts: BTreeMap<String, (String, &'static str)>,
    acknowledged: Option<(Bytes, String)>,
    reconciliation_gets: usize,
}

#[derive(Debug, PartialEq)]
enum Fault {
    None,
    DropReply,
    DropReplyAndReadback,
}

#[derive(Debug)]
pub(super) struct Observer {
    key: Key,
    fault: Fault,
    evidence: Mutex<Evidence>,
}

impl Observer {
    fn new(key: Key, fault: Fault) -> Self {
        Self {
            key,
            fault,
            evidence: Mutex::default(),
        }
    }

    pub(super) fn record_only(key: Key) -> Self {
        Self::new(key, Fault::None)
    }

    pub(super) fn assert_existing_puts(&self, expected: &[(&Key, &[u8])]) {
        let evidence = self.evidence.lock().unwrap();
        assert_eq!(evidence.attempts.len(), expected.len());
        for (key, bytes) in expected {
            let (digest, outcome) = &evidence.attempts[&key.to_string()];
            assert_eq!(digest, &sha(bytes));
            assert!(matches!(*outcome, "already_exists" | "precondition"));
        }
        eprintln!("existing PUTs {:?}", evidence.attempts);
    }

    pub(super) fn after_put(
        &self,
        key: &Key,
        payload: PutPayload,
        result: object_store::Result<PutResult>,
    ) -> object_store::Result<PutResult> {
        let outcome = match &result {
            Ok(_) => "created",
            Err(object_store::Error::AlreadyExists { .. }) => "already_exists",
            Err(object_store::Error::Precondition { .. }) => "precondition",
            Err(_) => "other_error",
        };
        let bytes = Bytes::from(payload);
        let mut evidence = self.evidence.lock().unwrap();
        // A repeated attempt in the same invocation must not disappear into aggregate counts.
        assert!(evidence
            .attempts
            .insert(key.to_string(), (sha(&bytes), outcome))
            .is_none());
        if self.fault != Fault::None && key == &self.key {
            if let Ok(ack) = &result {
                evidence.acknowledged = Some((
                    bytes,
                    ack.e_tag.clone().expect("signed S3 PUT returned ETag"),
                ));
                return Err(injected("discarded successful PUT reply"));
            }
        }
        result
    }

    pub(super) fn before_get(&self, key: &Key) -> object_store::Result<()> {
        let mut evidence = self.evidence.lock().unwrap();
        if key == &self.key && evidence.acknowledged.is_some() {
            evidence.reconciliation_gets += 1;
            if self.fault == Fault::DropReplyAndReadback {
                return Err(injected("publisher cannot read back its ambiguous PUT"));
            }
        }
        Ok(())
    }
}

fn injected(message: &'static str) -> object_store::Error {
    object_store::Error::Generic {
        store: "synthetic publisher boundary",
        source: std::io::Error::other(message).into(),
    }
}

fn client(scope: &str) -> PrefixStore<AmazonS3> {
    PrefixStore::new(loopback_s3::disposable().1, scope)
}

async fn blob_inventory(store: &impl ObjectStore) -> BTreeMap<String, (u64, Option<String>)> {
    store
        .list(Some(&Key::from("fixture/blobs")))
        .map_ok(|m| (m.location.to_string(), (m.size, m.e_tag)))
        .try_collect()
        .await
        .unwrap()
}

fn publisher(scope: &str, observer: Observer) -> Arc<ObservedStore<PrefixStore<AmazonS3>>> {
    let mut backend = ObservedStore::new(client(scope));
    backend.acknowledgment = Some(observer);
    Arc::new(backend)
}

fn take_evidence(backend: &ObservedStore<PrefixStore<AmazonS3>>) -> Evidence {
    std::mem::take(
        &mut *backend
            .acknowledgment
            .as_ref()
            .unwrap()
            .evidence
            .lock()
            .unwrap(),
    )
}

pub(super) fn checked_restore(dir: &Path, scale: u64, suffix: u64, batch: usize) {
    let (_, replicas) = recover(dir, suffix, batch);
    check_rows(&replicas, scale, suffix);
    let positions: Vec<_> = replicas
        .iter()
        .flat_map(|(replica, cuts)| {
            cuts.iter()
                .map(|cut| replica.position(cut.partition).unwrap())
        })
        .collect();
    let (alpha, cuts) = &replicas[0];
    let mut log = Log {
        cuts: cuts.clone(),
        suffix,
        gap: false,
    };
    let handle = alpha.admit(&mut log, &control()).unwrap().unwrap();
    let sample = handle
        .point(cuts[0].partition, 1, 12, &control())
        .unwrap()
        .ids;
    assert_eq!(sample, (scale > 12).then(|| children(12, 0)));
    eprintln!(
        "restore {}",
        json!({"scale":scale,"suffix":suffix,"positions":positions,"alpha_row_12":sample})
    );
}

#[tokio::test]
#[ignore = "requires disposable loopback S3"]
async fn final_manifest_put_ack_lost() {
    let tmp = tempfile::Builder::new().prefix("ack-").tempdir().unwrap();
    let root = tmp.path();
    let scope = root.file_name().unwrap().to_str().unwrap();
    let roster = roster();
    let remote = Arc::new(client(scope));
    let old_source = root.join("old-source");
    build(&old_source, 11);
    let old = writer(remote.clone())
        .upload_set(&old_source, "old", &roster)
        .await
        .unwrap();
    fs::remove_dir_all(old_source).unwrap();
    let sealed = root.join("sealed");
    build(&sealed, 23);
    for name in roster.keys() {
        fs::remove_dir_all(sealed.join(name).join("work")).unwrap();
    }
    let generation = "new";
    let key = object(generation);
    assert!(matches!(
        remote.head(&key).await,
        Err(object_store::Error::NotFound { .. })
    ));

    let original = publisher(
        scope,
        Observer::new(key.clone(), Fault::DropReplyAndReadback),
    );
    let err = writer(original.clone())
        .upload_set(&sealed, generation, &roster)
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::OutcomeUnknown(reason) if reason.contains("discarded successful PUT reply"))
    );
    let evidence = take_evidence(&original);
    assert_eq!(evidence.reconciliation_gets, 1);
    let (submitted, etag) = evidence.acknowledged.unwrap();
    let first = evidence.attempts;
    drop(original);

    // The failed caller has no receipt. The oracle retains the exact intended
    // bytes and reads the committed manifest with an independent signed client.
    let read = reader(remote.clone(), Limits::default());
    let found = remote.get(&key).await.unwrap();
    assert_eq!(found.meta.e_tag.as_deref(), Some(etag.as_str()));
    let actual = found.bytes().await.unwrap();
    assert_eq!(actual, submitted);
    let pinned = Receipt {
        checkpoint_id: generation.into(),
        manifest_sha256: sha(&submitted),
    };
    let manifest: Value = serde_json::from_slice(&actual).unwrap();
    assert_eq!(manifest["roster"], json!(roster));
    assert_eq!(manifest["generation"], generation);
    assert_eq!(manifest["members"].as_object().unwrap().len(), 2);
    for member in roster.keys() {
        let r: Receipt = serde_json::from_value(manifest["members"][member].clone()).unwrap();
        let expected_id = sha(format!("projection-set-v1/{generation}/{member}").as_bytes());
        assert_eq!(r.checkpoint_id, expected_id);
        let path = Key::from(format!("fixture/projections/{expected_id}/checkpoint.json"));
        assert_eq!(
            sha(&remote.get(&path).await.unwrap().bytes().await.unwrap()),
            r.manifest_sha256
        );
    }
    eprintln!(
        "ambiguous {}",
        json!({"error":err.to_string(),"etag":etag,"old":old,"expected":pinned,"stored":manifest,"stored_utf8":std::str::from_utf8(&actual).unwrap(),"submitted_bytes":submitted.len(),"published_puts":first})
    );
    for (receipt, scale) in [(&old, 11), (&pinned, 23)] {
        let dst = root.join(&receipt.checkpoint_id);
        read.download_set(receipt, &roster, &dst).await.unwrap();
        checked_restore(&dst.join("ready"), scale, 0, 1);
    }

    let before = blob_inventory(remote.as_ref()).await;
    assert!(!before.is_empty());
    let fresh = publisher(scope, Observer::new(key.clone(), Fault::None));
    let receipt = writer(fresh.clone())
        .upload_set(&sealed, generation, &roster)
        .await
        .unwrap();
    assert_eq!(json!(receipt), json!(pinned));
    let retry = take_evidence(&fresh).attempts;
    assert_eq!(
        first.keys().collect::<Vec<_>>(),
        retry.keys().collect::<Vec<_>>()
    );
    for (path, (digest, outcome)) in &retry {
        assert_eq!(digest, &first[path].0);
        assert!(
            matches!(*outcome, "already_exists" | "precondition"),
            "immutable object unexpectedly created on retry: {path}"
        );
    }
    let after = blob_inventory(remote.as_ref()).await;
    assert_eq!(before, after);
    assert_eq!(
        remote.get(&key).await.unwrap().bytes().await.unwrap(),
        submitted
    );
    eprintln!(
        "retry {}",
        json!({"receipt":receipt,"puts":retry,"blobs_before":before,"blobs_after":after})
    );
    let dst = root.join("retried");
    read.download_set(&receipt, &roster, &dst).await.unwrap();
    checked_restore(&dst.join("ready"), 23, 3, 5);
    checked_restore(&dst.join("ready"), 23, 3, 1);

    // With only the success reply lost, the publisher reconciles its own PUT.
    let other = "ack-only";
    let readable = publisher(scope, Observer::new(object(other), Fault::DropReply));
    let confirmed = writer(readable.clone())
        .upload_set(&sealed, other, &roster)
        .await
        .unwrap();
    let evidence = take_evidence(&readable);
    assert_eq!(evidence.reconciliation_gets, 1);
    assert_eq!(
        confirmed.manifest_sha256,
        sha(&evidence.acknowledged.as_ref().unwrap().0)
    );
    eprintln!(
        "reconciled {}",
        json!({"receipt":confirmed,"readback_gets":evidence.reconciliation_gets})
    );

    // Losing beta's receipt cannot publish a collection on its own.
    let member_generation = "member-ack";
    let id = sha(format!("projection-set-v1/{member_generation}/beta").as_bytes());
    let member_key = Key::from(format!("fixture/projections/{id}/checkpoint.json"));
    let losing_member = publisher(
        scope,
        Observer::new(member_key.clone(), Fault::DropReplyAndReadback),
    );
    let err = writer(losing_member.clone())
        .upload_set(&sealed, member_generation, &roster)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::OutcomeUnknown(_)));
    let observed = take_evidence(&losing_member);
    assert_eq!(observed.reconciliation_gets, 1);
    assert!(!observed
        .attempts
        .contains_key(object(member_generation).as_ref()));
    let (expected_member, _) = observed.acknowledged.unwrap();
    assert_eq!(
        remote
            .get(&member_key)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        expected_member
    );
    assert!(matches!(
        remote.head(&object(member_generation)).await,
        Err(object_store::Error::NotFound { .. })
    ));
    eprintln!(
        "member_ack {}",
        json!({"member_digest":sha(&expected_member),"set_put_attempts":0,"set_head":"not_found"})
    );
}
