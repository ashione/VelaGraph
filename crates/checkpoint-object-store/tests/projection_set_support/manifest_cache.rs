use super::*;
use std::sync::atomic::Ordering;

async fn member_documents(backend: &Meter, generation: &str) -> (usize, Vec<Vec<u8>>) {
    let top = backend
        .get(&object(generation))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let set: Value = serde_json::from_slice(&top).unwrap();
    let mut members = Vec::new();
    for member in set["members"].as_object().unwrap().values() {
        let id = member["checkpoint_id"].as_str().unwrap();
        let key = Key::from(format!("fixture/projections/{id}/checkpoint.json"));
        members.push(
            backend
                .get(&key)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .to_vec(),
        );
    }
    (top.len(), members)
}

#[tokio::test]
async fn preflight_reuses_verified_documents_with_bounded_retention() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("input");
    build(&input, 7);
    let backend = Arc::new(Meter::default());
    let plan = roster();
    let receipt = writer(backend.clone())
        .upload_set(&input, "base", &plan)
        .await
        .unwrap();
    let (top, members) = member_documents(&backend, "base").await;
    let one = top.max(members.iter().map(Vec::len).max().unwrap());
    assert!(members.iter().map(Vec::len).sum::<usize>() > one);
    let mut measured = Vec::new();
    let mut payload = None;
    for (name, reserve, limit) in [
        ("no-preflight", false, Limits::default().manifest_bytes),
        ("both-fit", true, Limits::default().manifest_bytes),
        ("only-first-fits", true, one),
    ] {
        let reader = reader(
            backend.clone(),
            Limits {
                manifest_bytes: limit,
                ..Limits::default()
            },
        );
        let reader = if reserve {
            reader.with_space_probe(0, |_| Ok(u64::MAX))
        } else {
            reader
        };
        let destination = tmp.path().join(name);
        let before = backend.counts();
        let blobs = backend.blob_gets.load(Ordering::Relaxed);
        reader
            .download_set(&receipt, &plan, &destination)
            .await
            .unwrap();
        let after = backend.counts();
        let blobs = backend.blob_gets.load(Ordering::Relaxed) - blobs;
        let manifests = after[1] - before[1] - blobs;
        println!(
            "{name} manifest_gets={manifests} blob_gets={blobs} read_payload_bytes={}",
            after[3] - before[3]
        );
        assert_eq!(after[0], before[0]);
        assert!(blobs > 0);
        assert_eq!(blobs, *payload.get_or_insert(blobs));
        read_checked(&destination.join("ready"), 7, 0, 2);
        measured.push(manifests);
    }
    assert_eq!(measured, [3, 3, 4]);
}

#[tokio::test]
async fn retained_manifests_do_not_bypass_payload_integrity() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("input");
    build(&input, 7);
    let backend = Arc::new(Meter::default());
    let plan = roster();
    let receipt = writer(backend.clone())
        .upload_set(&input, "base", &plan)
        .await
        .unwrap();
    let (_, members) = member_documents(&backend, "base").await;
    let beta: Value = serde_json::from_slice(&members[1]).unwrap();
    let sst = beta["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|file| file["name"].as_str().unwrap().ends_with(".sst"))
        .unwrap();
    let chunk = &sst["chunks"][0];
    let key = Key::from(format!(
        "fixture/blobs/{}",
        chunk["sha256"].as_str().unwrap()
    ));
    let size = chunk["size"].as_u64().unwrap() as usize;
    let mut bytes = backend
        .get(&key)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec();
    assert_eq!(bytes.len(), size);
    bytes[0] ^= 1;
    let inject = backend.clone();
    let reader = reader(backend.clone(), Limits::default()).with_space_probe(0, move |_| {
        // The verified inventories have been read; corrupt only the matching
        // content blob without changing its size before the first payload GET.
        futures::executor::block_on(inject.put(&key, bytes.clone().into()))
            .map_err(std::io::Error::other)?;
        Ok(u64::MAX)
    });
    let destination = tmp.path().join("corrupt");
    assert!(matches!(
        reader.download_set(&receipt, &plan, &destination).await,
        Err(Error::Integrity(_))
    ));
    assert!(!destination.join("ready").exists());
}
