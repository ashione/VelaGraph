use super::*;

struct Capture {
    scope: GraphPrefixScope,
    label: &'static str,
    receipt: PrefixReceipt,
    nodes: [NodeHandle; 3],
    source: tempfile::TempDir,
}

fn marked(id: u64, label: &str) -> Vertex {
    let mut vertex = Vertex::new(id);
    vertex.labels.push(label.to_owned());
    vertex
}

async fn insert(graph: &GraphCohort<'_>, partition: u32, record: &Vertex) -> anyhow::Result<()> {
    let plan = snapshot(graph).await.prepare_vertex(partition, record)?;
    assert!(matches!(
        graph.execute(&plan).await?,
        Outcome::Committed { visible: true, .. }
    ));
    Ok(())
}

fn check_rows(view: &GraphSnapshot, version: u64, label: &str) -> anyhow::Result<()> {
    assert_eq!(view.version()?, version);
    assert_eq!(
        view.vertex(VertexRef {
            partition: 7,
            id: 1
        })?,
        Some(marked(1, label))
    );
    let later = (version == 2).then(|| marked(2, label));
    assert_eq!(
        view.vertex(VertexRef {
            partition: 8,
            id: 2
        })?,
        later
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_graph_receipts_restore_only_at_their_configured_scope() -> anyhow::Result<()> {
    let scratch = tempfile::tempdir()?;
    let objects_dir = tempfile::tempdir()?;
    let objects = Arc::new(LocalFileSystem::new_with_prefix(objects_dir.path())?);
    let writer = CheckpointStore::new(
        objects.clone(),
        "backup".into(),
        Limits::default(),
        CreateCapability::AtomicCreateVerified,
    )?;
    let reader = CheckpointReader::new(objects, "backup".into(), Limits::default())?;
    let output = tempfile::tempdir()?;
    let auth = authority();
    let cohort = binding();
    let mut captures = Vec::new();
    for (id, label) in [(11u64, "amber"), (22, "blue")] {
        let scope = GraphPrefixScope {
            graph_id: id.try_into()?,
            generation: 7.try_into()?,
        };
        let source = tempfile::tempdir()?;
        let nodes = durable_prefix_nodes(source.path()).await;
        let [c, a, b] = &nodes;
        let graph = graph(c, a, b);
        insert(&graph, 7, &marked(1, label)).await?;
        let local = source.path().join("capture");
        let cut = generation::prepare(&local, &auth, &cohort, 1, c, &[a, b]).await?;
        cut.publish().await?;
        let publisher = writer.clone().with_graph_prefix(scope);
        let staged = publisher
            .stage_prefix(&local, cut.digest(), &auth, &cohort, 1)
            .await?;
        staged.publish(scratch.path()).await?;
        let receipt = staged.receipt().clone();
        // The active data has a later vertex that must survive both refused restores.
        insert(&graph, 8, &marked(2, label)).await?;
        check_rows(&snapshot(&graph).await, 2, label)?;
        captures.push(Capture {
            scope,
            label,
            receipt,
            nodes,
            source,
        });
    }
    assert_ne!(
        captures[0].receipt.local_sha256,
        captures[1].receipt.local_sha256
    );
    assert_ne!(
        captures[0].receipt.envelope_sha256,
        captures[1].receipt.envelope_sha256
    );

    for (i, capture) in captures.iter().enumerate() {
        let Capture {
            scope,
            label,
            receipt,
            ..
        } = capture;
        let target = reader.clone().with_graph_prefix(*scope);
        let restored = output.path().join(label);
        target
            .restore_prefix(receipt, &auth, &cohort, 1, scratch.path(), &restored)
            .await?;
        // Use only authentic, independently published receipts. The target scope
        // selects an object namespace before any destination is reserved.
        let wrong = &captures[1 - i].receipt;
        let err = target
            .restore_prefix(
                wrong,
                &auth,
                &cohort,
                1,
                scratch.path(),
                capture.source.path(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::Io(ref e) if e.kind() == std::io::ErrorKind::AlreadyExists),
            "{err:?}"
        );
        let next = GraphPrefixScope {
            generation: 8.try_into()?,
            ..*scope
        };
        for (selection, offered) in [(*scope, wrong), (next, receipt)] {
            let destination = output.path().join("rejected");
            let err = reader
                .clone()
                .with_graph_prefix(selection)
                .restore_prefix(offered, &auth, &cohort, 1, scratch.path(), &destination)
                .await
                .unwrap_err();
            let StoreError::Store(object_store::Error::NotFound { path, .. }) = err else {
                anyhow::bail!("unexpected error {err:?}");
            };
            let expected_key = format!(
                "backup/graph-d2-prefixes/{}/{}/{:x}/generation.json",
                selection.graph_id,
                selection.generation,
                sha2::digest::Output::<Sha256>::from(offered.local_sha256)
            );
            // The filesystem backend can report the absolute local object path.
            assert!(Path::new(&path).ends_with(&expected_key), "{path}");
            assert!(!destination.try_exists()?);
            assert_eq!(fs::read_dir(scratch.path())?.count(), 0);
            eprintln!(
                "rejected scope={selection:?} missing={expected_key} destination_absent=true"
            );
        }
    }

    for Capture {
        scope,
        label,
        receipt,
        nodes: [c, a, b],
        ..
    } in &captures
    {
        let restored = output.path().join(label);
        assert!(restored.join("RESTORED_OFFLINE_ONLY").is_file());
        let selected = generation::read_snapshot(
            &restored,
            receipt.local_sha256,
            &auth,
            &cohort,
            1,
            limit(),
            Duration::from_secs(60),
        )
        .await?;
        check_rows(&GraphSnapshot::from_session(selected)?, 1, label)?;
        check_rows(&snapshot(&graph(c, a, b)).await, 2, label)?;
        eprintln!("graph={} generation={} restored=V1 7:1={label} 8:2=absent active=V2 7:1={label} 8:2={label} occupied_active_root=AlreadyExists",scope.graph_id,scope.generation);
        for node in [c, a, b] {
            node.raft.shutdown().await?;
        }
    }
    Ok(())
}
