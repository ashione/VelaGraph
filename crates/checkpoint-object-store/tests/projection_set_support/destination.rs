use super::*;
use std::{io::ErrorKind, sync::atomic::Ordering};

#[tokio::test]
async fn occupied_destination_rejects_before_remote_io() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("input");
    build(&input, 7);
    let backend = Arc::new(Meter::default());
    let plan = roster();
    let receipt = writer(backend.clone())
        .upload_set(&input, "base", &plan)
        .await
        .unwrap();
    let read = reader(backend.clone(), Limits::default());
    let completed = tmp.path().join("completed");
    read.download_set(&receipt, &plan, &completed)
        .await
        .unwrap();
    let pending = tmp.path().join("pending");
    fs::create_dir_all(pending.join(".pending")).unwrap();
    fs::write(pending.join(".pending/owner"), b"first restore").unwrap();
    let file = tmp.path().join("file");
    fs::write(&file, b"unrelated").unwrap();
    let destinations = vec![completed.clone(), pending.clone(), file.clone()];
    #[cfg(unix)]
    let destinations = {
        let mut destinations = destinations;
        let dangling = tmp.path().join("dangling");
        std::os::unix::fs::symlink("nonexistent", &dangling).unwrap();
        destinations.push(dangling);
        destinations
    };

    let mut trafficked = Vec::new();
    for reserve in [false, true] {
        let read = if reserve {
            read.clone().with_space_probe(0, |_| Ok(u64::MAX))
        } else {
            read.clone()
        };
        for destination in &destinations {
            let [before_put, before_get, before_sent, before_read] = backend.counts();
            let result = read.download_set(&receipt, &plan, destination).await;
            let [after_put, after_get, after_sent, after_read] = backend.counts();
            println!(
                "occupied reserve={reserve} path={} gets={} payload_bytes={}",
                destination.file_name().unwrap().to_str().unwrap(),
                after_get - before_get,
                after_read - before_read,
            );
            assert!(matches!(result, Err(Error::Io(e)) if e.kind() == ErrorKind::AlreadyExists));
            if [after_put, after_get, after_sent, after_read]
                != [before_put, before_get, before_sent, before_read]
            {
                trafficked.push((reserve, destination.file_name().unwrap()));
            }
        }
    }
    assert_eq!(
        fs::read(pending.join(".pending/owner")).unwrap(),
        b"first restore"
    );
    assert_eq!(fs::read(file).unwrap(), b"unrelated");
    read_checked(&completed.join("ready"), 7, 0, 2);
    assert!(
        trafficked.is_empty(),
        "occupied destinations triggered object-store traffic: {trafficked:?}"
    );
}

#[tokio::test]
async fn competing_creator_after_preflight_still_owns_destination() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("input");
    build(&input, 7);
    let backend = Arc::new(Meter::default());
    let plan = roster();
    let receipt = writer(backend.clone())
        .upload_set(&input, "base", &plan)
        .await
        .unwrap();
    let occupied = tmp.path().join("racing");
    let rival = occupied.clone();
    let read = reader(backend.clone(), Limits::default()).with_space_probe(0, move |_| {
        // The caller did not see a path at entry. Another restore now wins
        // the directory reservation, without relying on sleep or scheduling.
        fs::create_dir(&rival)?;
        fs::write(rival.join("owner"), b"rival")?;
        Ok(u64::MAX)
    });
    let before = backend.counts();
    let blobs = backend.blob_gets.load(Ordering::Relaxed);
    let error = read
        .download_set(&receipt, &plan, &occupied)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Io(e) if e.kind() == ErrorKind::AlreadyExists));
    assert_eq!(fs::read(occupied.join("owner")).unwrap(), b"rival");
    assert_eq!(fs::read_dir(&occupied).unwrap().count(), 1);
    let after = backend.counts();
    assert_eq!(after[1] - before[1], 3, "set and its two member manifests");
    assert_eq!(backend.blob_gets.load(Ordering::Relaxed), blobs);
    println!("rival won during preflight: manifest_gets=3 blob_gets=0");
}
