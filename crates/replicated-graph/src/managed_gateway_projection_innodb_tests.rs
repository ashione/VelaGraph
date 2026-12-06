//! Import the sealed checkpoint and decoded transactions from the Linux InnoDB job.
use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Import {
    source: [u8; 16],
    lineage: ProjectionLineage,
    positions: [(String, u32); 3],
    gap: [[u64; 2]; 1],
    complete: [[u64; 2]; 2],
    expected: [[(u64, u64); 2]; 2],
    versions: [u64; 3],
}

fn packed(coord: &(String, u32)) -> anyhow::Result<u64> {
    let (name, byte) = coord;
    let file = name.strip_prefix("probe-bin.").unwrap_or("");
    anyhow::ensure!(file.len() == 6 && file.bytes().all(|b| b.is_ascii_digit()) && *byte >= 4);
    Ok((file.parse::<u64>()? << 32) | u64::from(*byte))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the sealed checkpoint and decoder output from the InnoDB workflow"]
async fn managed_source_archive() -> anyhow::Result<()> {
    let input = PathBuf::from(std::env::var("VELA_INNODB_IMPORT")?);
    let imported: Import = load(&input.join("import.json"))?;
    let position = |i: usize| -> anyhow::Result<Position> {
        Ok(Position {
            partition: Partition {
                source: imported.source,
                pair: 1,
                view: View::First,
            },
            offset: packed(&imported.positions[i])?,
        })
    };
    let root = tempfile::tempdir()?;
    let root = root.path();
    let cut = position(0)?;
    fs::create_dir(root.join("bucket"))?;
    let writer = ProjectionCheckpointStore::new(
        Arc::new(LocalFileSystem::new_with_prefix(root.join("bucket"))?),
        "fixture".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )?;
    let receipt = writer
        .upload_set(
            &input.join("archive/stage"),
            "release",
            &Roster::from([("accounts".into(), vec![cut])]),
        )
        .await?;
    let publication = Publication {
        graph: 7.try_into()?,
        generation: 3.try_into()?,
        lineage: imported.lineage.clone(),
        cut,
        receipt,
    };
    let final_floor = position(2)?.offset;
    for (i, prefix) in [imported.gap.as_slice(), imported.complete.as_slice()]
        .into_iter()
        .enumerate()
    {
        let events = prefix
            .iter()
            .enumerate()
            .map(|(n, &balances)| {
                Ok(Transfer {
                    cut: position(n)?,
                    commit: position(n + 1)?,
                    balances,
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        fs::write(
            root.join("retained-transfer.json"),
            serde_json::to_vec(&events)?,
        )?;
        let run = root.join(["gap", "complete"][i]);
        let addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        let mut host = Host::start(root, &run, addr, &publication)?;
        host.wait(&run, Some("before-replay")).await?;
        unbound(addr).await?;
        host.command(b'R')?;
        host.wait(&run, Some("listening")).await?;
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))?
            .timeout(BUDGET)
            .connect()
            .await?;
        let mut client = ProjectionServiceClient::new(channel);
        let floor = position(i + 1)?.offset;
        for (id, amount) in imported.expected[i] {
            let request = ObserveRequest {
                target: Some((&publication.target()).into()),
                minimum_offset: Some(floor),
                time: Some(1),
                row_id: Some(id),
                timeout_millis: 3000,
            };
            let point = client.observe_point(request.clone()).await?.into_inner();
            assert_eq!(point.target, request.target);
            assert_eq!(point.partition_version, imported.versions[i + 1]);
            let actual_file = format!("probe-bin.{:06}", point.applied_offset >> 32);
            let actual_byte = point.applied_offset as u32;
            assert_eq!(
                (actual_file.clone(), actual_byte),
                imported.positions[i + 1]
            );
            assert_eq!(
                point.outcome,
                Some(Outcome::Present(ProjectionRow { ids: vec![amount] }))
            );
            eprintln!("grpc host={} client={} row={id} amount={amount} applied={actual_file}:{actual_byte} version={}",
                host.0.id(), std::process::id(), point.partition_version);
            if i == 0 {
                let pending = client
                    .observe_point(ObserveRequest {
                        minimum_offset: Some(final_floor),
                        ..request
                    })
                    .await?
                    .into_inner();
                assert_eq!(pending.target, point.target);
                assert!(matches!(pending.outcome, Some(Outcome::Pending(_))));
                assert_eq!(
                    (pending.applied_offset, pending.partition_version),
                    (point.applied_offset, point.partition_version)
                );
            }
        }
        host.command(b'Q')?;
        assert!(host.wait(&run, None).await?.unwrap().success());
    }
    Ok(())
}
