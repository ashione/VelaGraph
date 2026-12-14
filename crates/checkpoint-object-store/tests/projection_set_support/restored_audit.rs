use super::*;
use std::{collections::BTreeMap, path::PathBuf, sync::atomic::Ordering};

fn inventory(root: &Path) -> BTreeMap<PathBuf, (u64, String)> {
    fn walk(root: &Path, current: &Path, out: &mut BTreeMap<PathBuf, (u64, String)>) {
        for entry in fs::read_dir(current).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                walk(root, &path, out);
            } else {
                let data = fs::read(&path).unwrap();
                out.insert(
                    path.strip_prefix(root).unwrap().to_owned(),
                    (data.len() as u64, sha(&data)),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

#[tokio::test]
async fn whole_ready_set_audit_is_read_only_and_refuses_inexact_local_bytes() {
    let temp = tempfile::tempdir().unwrap();
    let backend = Arc::new(Meter::default());
    let writer = writer(backend.clone());
    let plain_reader = reader(backend.clone(), Limits::default());
    let local_audit = plain_reader.clone().with_space_probe(0, |_| {
        panic!("read-only audit must not check space for a new download");
    });
    let sealed = temp.path().join("sealed");
    build(&sealed, 5);
    let receipt = writer
        .upload_set(&sealed, "first", &roster())
        .await
        .unwrap();
    let dst = temp.path().join("candidate");
    plain_reader
        .download_set(&receipt, &roster(), &dst)
        .await
        .unwrap();
    let db = dst.join("ready/beta/db");
    let manifest = dst.join("ready/alpha/checkpoint.json");
    let before = inventory(&dst);
    let [_, gets, _, bytes] = backend.counts();
    let blob_gets = backend.blob_gets.load(Ordering::Relaxed);
    let report = local_audit
        .verify_restored_set(&receipt, &roster(), &dst)
        .await
        .unwrap_or_else(|e| panic!("{e}: {:?}", before.keys().collect::<Vec<_>>()));
    assert_eq!(report.members, 2);
    assert!(report.files >= 6 && report.bytes > 0);
    let counts = backend.counts();
    assert_eq!(counts[1] - gets, 3);
    assert!(counts[3] > bytes);
    assert_eq!(backend.blob_gets.load(Ordering::Relaxed), blob_gets);
    assert_eq!(inventory(&dst), before);

    let bad_digest = Receipt {
        manifest_sha256: "0".repeat(64),
        ..receipt.clone()
    };
    assert!(matches!(
        local_audit
            .verify_restored_set(&bad_digest, &roster(), &dst)
            .await,
        Err(Error::Integrity(_))
    ));
    let mut wrong_cut = roster();
    wrong_cut.get_mut("beta").unwrap()[0].offset += 1;
    assert!(matches!(
        local_audit
            .verify_restored_set(&receipt, &wrong_cut, &dst)
            .await,
        Err(Error::Invalid(_))
    ));
    let alternate = temp.path().join("alternate");
    build(&alternate, 7);
    let alternate = writer
        .upload_set(&alternate, "second", &roster())
        .await
        .unwrap();
    let after_publish_blobs = backend.blob_gets.load(Ordering::Relaxed);
    assert!(matches!(
        local_audit
            .verify_restored_set(&alternate, &roster(), &dst)
            .await,
        Err(Error::Integrity(_))
    ));

    let pending = temp.path().join("incomplete");
    fs::create_dir_all(pending.join(".pending")).unwrap();
    let gets = backend.counts()[1];
    assert!(local_audit
        .verify_restored_set(&receipt, &roster(), &pending)
        .await
        .is_err());
    assert_eq!(backend.counts()[1], gets);
    assert!(!pending.join("ready").exists());

    let beta = dst.join("ready/beta");
    let parked = temp.path().join("parked");
    fs::rename(&beta, &parked).unwrap();
    assert!(matches!(
        local_audit
            .verify_restored_set(&receipt, &roster(), &dst)
            .await,
        Err(Error::Invalid(_))
    ));
    fs::rename(parked, beta).unwrap();

    let original_manifest = fs::read(&manifest).unwrap();
    let mut damaged = original_manifest.clone();
    damaged[0] ^= 1;
    fs::write(&manifest, damaged).unwrap();
    assert!(matches!(
        local_audit
            .verify_restored_set(&receipt, &roster(), &dst)
            .await,
        Err(Error::Integrity(_))
    ));
    fs::write(&manifest, original_manifest).unwrap();

    let sst = fs::read_dir(&db)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|name| name == "sst"))
        .unwrap();
    let original_sst = fs::read(&sst).unwrap();
    let mut damaged = original_sst.clone();
    damaged[0] ^= 1;
    fs::write(&sst, damaged).unwrap();
    assert!(matches!(
        local_audit
            .verify_restored_set(&receipt, &roster(), &dst)
            .await,
        Err(Error::Integrity(_))
    ));
    fs::write(&sst, &original_sst).unwrap();

    #[cfg(unix)]
    {
        let copy = temp.path().join("copy.sst");
        fs::write(&copy, &original_sst).unwrap();
        fs::remove_file(&sst).unwrap();
        std::os::unix::fs::symlink(&copy, &sst).unwrap();
        assert!(matches!(
            local_audit
                .verify_restored_set(&receipt, &roster(), &dst)
                .await,
            Err(Error::Invalid(_))
        ));
        fs::remove_file(&sst).unwrap();
        fs::write(&sst, &original_sst).unwrap();
    }
    let extra_wal = db.join("999999.log");
    fs::write(&extra_wal, "unlisted WAL").unwrap();
    assert!(matches!(
        local_audit
            .verify_restored_set(&receipt, &roster(), &dst)
            .await,
        Err(Error::Invalid(_))
    ));
    fs::remove_file(&extra_wal).unwrap();
    assert!(matches!(
        reader(
            backend.clone(),
            Limits {
                total_bytes: report.bytes - 1,
                ..Limits::default()
            }
        )
        .verify_restored_set(&receipt, &roster(), &dst)
        .await,
        Err(Error::Limit)
    ));
    assert_eq!(
        local_audit
            .verify_restored_set(&receipt, &roster(), &dst)
            .await
            .unwrap(),
        report
    );
    assert_eq!(
        backend.blob_gets.load(Ordering::Relaxed),
        after_publish_blobs
    );
    assert_eq!(inventory(&dst), before);
    read_checked(&dst.join("ready"), 5, 0, 4);
}
