//! Caller-managed route over two private, quiescent RocksDB copies.
//! Admission is per database. The only joint write is the existing route CAS.
use super::*;
use checkpoint_object_store::{
    projection_set::Roster, CreateCapability, Limits, ProjectionCheckpointReader,
    ProjectionCheckpointStore,
};
use object_store::local::LocalFileSystem;
use std::{fs, num::NonZeroUsize, path::Path};
use velagraph::ordered_projection::replay::BaselineReader;

struct Retained {
    heads: Vec<Position>,
    available: Option<Event>,
}

impl ReplaySource for Retained {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        Ok(self.heads.clone())
    }

    fn next_after(&mut self, after: Position) -> velagraph::Result<Option<Event>> {
        Ok(self
            .available
            .as_ref()
            .filter(|e| e.position.partition == after.partition && e.previous == after.offset)
            .cloned())
    }
}

fn seal(
    root: &Path,
    name: &str,
    cuts: &[Position],
    amount: u64,
    control: &ExecutionControl,
) -> anyhow::Result<ProjectionLineage> {
    let mut builder = ReplayBuilder::create(&root.join(name), cuts, false)?;
    builder.append(
        cuts[0].partition,
        &event(0, cuts[0], amount).changes,
        control,
    )?;
    // Alpha also has a completed, empty partition.
    for cut in cuts {
        builder.finish_partition(cut.partition)?;
    }
    let member = root.join("sealed").join(name);
    fs::create_dir_all(&member)?;
    builder.checkpoint(&member.join("db"))?;
    Ok(builder.lineage()?)
}

const SWITCH: u8 = 12;

#[derive(Debug, PartialEq)]
enum PublicationAttempt {
    WaitingFor(Partition),
    Published(u64),
}

// This fixture has two mapped amounts and an immutable empty partition.
// Never combine these separate admission samples into a cross-DB snapshot.
async fn publish_if_admitted(
    client: &Reader,
    copies: [&ReplayReplica; 2],
    builds: &[ProjectionLineage; 2],
    empty: Position,
    active: Route,
    image: Publication,
    control: &ExecutionControl,
) -> anyhow::Result<PublicationAttempt> {
    let mut amounts = [0; 2];
    for (i, db) in copies.into_iter().enumerate() {
        let wanted = active.frontier[i];
        let mut heads = vec![wanted];
        if i == 0 {
            heads.push(empty);
        }
        let mut source = Retained {
            heads,
            available: None,
        };
        db.require_lineage(&builds[i])?;
        let Some(view) = db.admit(&mut source, control)? else {
            return Ok(PublicationAttempt::WaitingFor(wanted.partition));
        };
        let batch = view
            .queryable_batch_at_least(&builds[i], &source.heads, control)?
            .unwrap();
        assert_eq!(
            batch
                .positions
                .iter()
                .map(|p| p.applied)
                .collect::<Vec<_>>(),
            source.heads
        );
        if i == 0 {
            let page = view.scan_row_ids(empty.partition, None, 1, control)?;
            assert!(page.ids.is_empty() && page.next.is_none());
        }
        let point = view.observe_point_at_least_in_lineage(&builds[i], wanted, 0, 0, control)?;
        assert_eq!(point.position, batch.positions[0]);
        let ids = point.row.unwrap().ids.unwrap();
        let [amount] = ids.as_slice() else {
            anyhow::bail!("expected one projected amount")
        };
        amounts[i] = i64::try_from(*amount)?;
        eprintln!("member {i} admitted {:?}, amount {amount}", batch.positions);
    }
    let pinned = client.open(Some(image.graph_version)).await;
    let matches = client.matches_view(image, &pinned, amounts).await;
    client.close(pinned).await;
    anyhow::ensure!(matches, "candidate graph does not match the admitted rows");
    let switch = active.replace(Route::new(image, active.frontier));
    Ok(PublicationAttempt::Published(
        client.write(SWITCH, switch).await,
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn route_waits_for_both_restored_databases() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let control = ExecutionControl::new(Default::default(), Duration::from_secs(60))?;
    let cut = |pair: u64, offset| Position {
        partition: Partition {
            source: [pair as u8; 16],
            pair,
            view: View::First,
        },
        offset,
    };
    let (a, empty, b) = (cut(20, 100), cut(25, 53), cut(30, 8));
    let frontier = [cut(20, 101), cut(30, 9)];
    let roster = Roster::from([("alpha".into(), vec![a, empty]), ("beta".into(), vec![b])]);
    let builds = [
        seal(root, "alpha", &roster["alpha"], 80, &control)?,
        seal(root, "beta", &roster["beta"], 15, &control)?,
    ];
    assert_ne!(builds[0], builds[1]);
    fs::create_dir(root.join("objects"))?;
    let backend = Arc::new(LocalFileSystem::new_with_prefix(root.join("objects"))?);
    let writer = ProjectionCheckpointStore::new(
        backend.clone(),
        "test".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )?;
    let receipt = writer
        .upload_set(&root.join("sealed"), "candidate", &roster)
        .await?;
    let reader = ProjectionCheckpointReader::new(backend, "test".into(), Limits::default())?;
    let dst = root.join("copy");
    reader.download_set(&receipt, &roster, &dst).await?;
    let open = |name: &str| ReplayReplica::open(&dst.join("ready").join(name).join("db"), false);

    // Check the restored immutable input before opening the writable replica.
    {
        let baseline = BaselineReader::open(&dst.join("ready/beta/db"), b)?;
        let (build, state) = baseline.build_position()?;
        assert_eq!(build, builds[1]);
        assert_eq!(state.applied, b);
        assert_eq!(baseline.point(0, 0, &control)?.ids, Some(vec![15]));
        eprintln!("beta baseline offset 8 already contains 15");
    }
    let f = Fixture::new().await;
    let g = f.gateway().await;
    let listener = g.bind_grpc("127.0.0.1:0".parse()?, TIMEOUT).await?;
    let client = Reader(GatewayClient::new(listener.local_addr(), bound()));
    let old = client.build(1, 3, [1085, 1015]).await;
    let active = Route::new(old, frontier);
    assert_eq!(
        client
            .write(
                4,
                create_record(
                    ROUTE,
                    BTreeMap::from([("release".into(), active.property())])
                )
            )
            .await,
        4
    );
    let held = read_route(&client, active, old, [1085, 1015]).await;
    let image = client.build(5, 4, [85, 15]).await;
    assert_eq!((old.graph_version, image.graph_version), (3, 7));
    let candidate = client.open(Some(7)).await;
    client.check_view(image, &candidate, [85, 15]).await;
    client.close(candidate).await;

    let latest = changed_latest(&client, old, image, 8).await;
    assert_eq!(latest.version, 11);
    client.close(latest).await;
    eprintln!("raw V11: G3/G4 leaves 998/999, neither path remains");

    let batch = NonZeroUsize::new(1).unwrap();
    {
        let alpha = open("alpha")?;
        let beta = open("beta")?;
        alpha.require_lineage(&builds[0])?;
        beta.require_lineage(&builds[1])?;
        let mut first = Retained {
            heads: vec![frontier[0], empty],
            available: Some(event(100, frontier[0], 85)),
        };
        assert!(alpha.catch_up(&mut first, batch, &control)?.is_some());
        // Beta already contains 15, but the same-value successor is unavailable.
        let mut last = Retained {
            heads: vec![frontier[1]],
            available: None,
        };
        assert!(beta.catch_up(&mut last, batch, &control)?.is_none());
        assert_eq!(beta.position(b.partition)?, b);
    }
    {
        let alpha = open("alpha")?;
        let beta = open("beta")?;
        assert_eq!(alpha.position(a.partition)?, frontier[0]);
        assert_eq!(beta.position(b.partition)?, b);
        assert_eq!(
            publish_if_admitted(
                &client,
                [&alpha, &beta],
                &builds,
                empty,
                active,
                image,
                &control
            )
            .await?,
            PublicationAttempt::WaitingFor(b.partition)
        );
        assert!(journal(&f).await.request([SWITCH; 16]).is_none());
        check_route(&client, active, old, [1085, 1015]).await;
        client.check_view(old, &held, [1085, 1015]).await;
        eprintln!("reopened [101,53,8], required [101,53,9]; route G3/V3, no switch submitted");
        let mut complete = Retained {
            heads: vec![frontier[1]],
            available: Some(event(8, frontier[1], 15)),
        };
        assert!(beta.poll(b.partition, &mut complete, &control)?);
    }
    let alpha = open("alpha")?;
    let beta = open("beta")?;
    assert_eq!(beta.position(b.partition)?, frontier[1]);
    check_route(&client, active, old, [1085, 1015]).await;
    assert_eq!(
        publish_if_admitted(
            &client,
            [&alpha, &beta],
            &builds,
            empty,
            active,
            image,
            &control
        )
        .await?,
        PublicationAttempt::Published(12)
    );
    check_route(&client, Route::new(image, frontier), image, [85, 15]).await;
    client.check_view(old, &held, [1085, 1015]).await;
    eprintln!("route CAS V12 selected G4/V7 [85,15]; fixed G3/V3 [1085,1015] still served");
    client.close(held).await;
    client.0.close();
    listener.shutdown().await;
    g.shutdown().await;
    f.stop().await;
    Ok(())
}
