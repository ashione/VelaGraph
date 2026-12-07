//! Retain the old build and prove it can serve the current source cut before routing back.
use super::*;

fn retained_projection(
    root: &std::path::Path,
    baseline: Frontier,
    control: &ExecutionControl,
) -> anyhow::Result<(ReplayReplica, ProjectionLineage)> {
    std::fs::create_dir(root)?;
    let mut builder = ReplayBuilder::create(&root.join("build"), &baseline, false)?;
    for (position, amount) in baseline.into_iter().zip([85, 15]) {
        builder.append(
            position.partition,
            &event(0, position, amount).changes,
            control,
        )?;
        builder.finish_partition(position.partition)?;
    }
    let lineage = builder.lineage()?;
    builder.checkpoint(&root.join("checkpoint"))?;
    drop(builder);
    Ok((
        ReplayReplica::open(&root.join("checkpoint"), false)?,
        lineage,
    ))
}

async fn set_leaf(client: &Reader, id: u8, image: Publication, amount: i64) -> Publication {
    let version = client
        .write(
            id,
            Mutation::PatchVertex {
                vertex: entity(8, image.rows()[1]),
                patch: Patch {
                    set: BTreeMap::from([("amount".into(), Value::Integer(amount))]),
                    remove: Default::default(),
                },
            },
        )
        .await;
    Publication {
        graph_version: version,
        ..image
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rollback_preserves_post_switch_update() -> anyhow::Result<()> {
    let _gate = TEST_GATE.lock().await;
    let temp = tempfile::tempdir()?;
    let control = ExecutionControl::new(Default::default(), Duration::from_secs(60))?;
    let baseline = [
        Position {
            partition: Partition {
                source: [0xa1; 16],
                pair: 20,
                view: View::First,
            },
            offset: 101,
        },
        Position {
            partition: Partition {
                source: [0xb2; 16],
                pair: 30,
                view: View::First,
            },
            offset: 10,
        },
    ];
    let mut logs = Histories {
        baseline,
        events: Default::default(),
    };
    let (old_db, old_lineage) = retained_projection(&temp.path().join("g3"), baseline, &control)?;
    let (new_db, new_lineage) = retained_projection(&temp.path().join("g4"), baseline, &control)?;
    assert_ne!(old_lineage, new_lineage);
    let old_proof = old_db.admit(&mut logs, &control)?.unwrap();
    let new_proof = new_db.admit(&mut logs, &control)?.unwrap();

    let f = Fixture::new().await;
    let g = f.gateway().await;
    let listener = g.bind_grpc("127.0.0.1:0".parse()?, TIMEOUT).await?;
    let client = Reader(GatewayClient::new(listener.local_addr(), bound()));
    let old = client.build(1, 3, [1085, 1015]).await;
    let new = client.build(4, 4, [85, 15]).await;
    let g3 = Route::new(old, baseline);
    let g4 = Route::new(new, baseline);
    client
        .write(
            7,
            create_record(ROUTE, BTreeMap::from([("release".into(), g3.property())])),
        )
        .await;
    let original = read_route(&client, g3, old, [1085, 1015]).await;
    let switch = prepare(&client, &new_proof, &new_lineage, g3, g4, new, &control)
        .await?
        .unwrap();
    client.write(8, switch).await;
    let before_update = read_route(&client, g4, new, [85, 15]).await;
    let stale_rollback = prepare(&client, &old_proof, &old_lineage, g4, g3, old, &control)
        .await?
        .unwrap();

    // The source writes after G4 is visible. Only the active projection consumes it initially.
    logs.append(1, 11, 27);
    let required = [baseline[0], logs.head(1)];
    assert!(new_db.poll(required[1].partition, &mut logs, &control)?);
    let live_image = set_leaf(&client, 9, new, 27).await;
    let live = Route::new(live_image, required);
    let batch = new_proof
        .queryable_batch_at_least(&new_lineage, &required, &control)?
        .unwrap();
    assert!(
        verified(
            &client,
            &new_proof,
            &batch,
            &new_lineage,
            live,
            live_image,
            &control
        )
        .await?
    );
    client.write(10, g4.replace(live)).await;
    let after_update = read_route(&client, live, live_image, [85, 27]).await;
    assert_eq!(
        client
            .0
            .request(
                Operation::Submit(Write {
                    external_id: [11; 16],
                    mutation: stale_rollback,
                }),
                TIMEOUT
            )
            .await,
        Err(Error::PreconditionFailed)
    );

    // A published floor alone cannot certify the retained database or its stale graph image.
    let previous_image_at_floor = Route::new(old, required);
    assert_eq!(old_db.position(required[1].partition)?, baseline[1]);
    assert!(prepare(
        &client,
        &old_proof,
        &old_lineage,
        live,
        previous_image_at_floor,
        old,
        &control
    )
    .await?
    .is_none());
    check_route(&client, live, live_image, [85, 27]).await;
    assert!(old_db.poll(required[1].partition, &mut logs, &control)?);
    assert_eq!(old_db.position(required[1].partition)?, required[1]);
    assert!(prepare(
        &client,
        &old_proof,
        &old_lineage,
        live,
        previous_image_at_floor,
        old,
        &control
    )
    .await?
    .is_none());
    check_route(&client, live, live_image, [85, 27]).await;

    let restored = set_leaf(&client, 12, old, 1027).await;
    let rollback = Route::new(restored, required);
    // With the retained graph's values correct, a newer immutable version lacks only the edge.
    let broken = Publication {
        graph_version: client
            .write(
                13,
                Mutation::DeleteEdge {
                    edge: entity(7, old.rows()[0]),
                },
            )
            .await,
        ..restored
    };
    let probe = client.open(Some(broken.graph_version)).await;
    assert_eq!(client.amount(&probe, 7, old.rows()[0]).await, 1085);
    assert_eq!(client.amount(&probe, 8, old.rows()[1]).await, 1027);
    client.close(probe).await;
    assert!(prepare(
        &client,
        &old_proof,
        &old_lineage,
        live,
        Route::new(broken, required),
        broken,
        &control
    )
    .await?
    .is_none());
    check_route(&client, live, live_image, [85, 27]).await;

    let foreign = prepare(
        &client,
        &new_proof,
        &old_lineage,
        live,
        rollback,
        restored,
        &control,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(foreign.downcast_ref::<velagraph::Error>(), Some(velagraph::Error::InvalidTraversal(msg)) if msg.contains("projection checkpoint lineage differs"))
    );
    let switch_back = prepare(
        &client,
        &old_proof,
        &old_lineage,
        live,
        rollback,
        restored,
        &control,
    )
    .await?
    .unwrap();
    let visible = client.write(14, switch_back).await;
    check_route(&client, rollback, restored, [1085, 1027]).await;
    for (image, session, amounts) in [
        (old, original, [1085, 1015]),
        (new, before_update, [85, 15]),
        (live_image, after_update, [85, 27]),
    ] {
        client.check_view(image, &session, amounts).await;
        client.close(session).await;
    }
    eprintln!("rollback retained B=10 until replay; stale CAS and old graph image rejected; B=11, G4 V{} [85,27], G3 V{} [1085,1027], rollback receipt V{visible}",live_image.graph_version,restored.graph_version);
    client.0.close();
    listener.shutdown().await;
    g.shutdown().await;
    f.stop().await;
    Ok(())
}
