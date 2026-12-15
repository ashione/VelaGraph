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

async fn reopen(
    root: &Path,
    expected: &Capture,
) -> anyhow::Result<d2_raft::cohort_reads::SnapshotSession> {
    generation::read_snapshot(
        root,
        expected.receipt.local_sha256,
        &authority(),
        &binding(),
        1,
        limit(),
        Duration::from_secs(60),
    )
    .await
}

// Both digest guards currently return untyped errors. Do not count a
// missing file or a session acquisition failure as a successful control.
fn check_rejection(error: &anyhow::Error) {
    assert!(!error.is::<std::io::Error>(), "{error:#}");
    assert!(!error.is::<d2_raft::cohort_reads::Error>(), "{error:#}");
}

// Change only the offline selection. The caller keeps the producer digest
// associated with the requested graph, independently of the directory.
async fn check_offline_selection(output: &Path, captures: [&Capture; 2]) -> anyhow::Result<()> {
    let mut pinned = Vec::new();
    for capture in captures {
        let root = output.join(capture.label);
        let view = GraphSnapshot::from_session(reopen(&root, capture).await?)?;
        check_rows(&view, 1, capture.label)?;
        pinned.push(view);
    }
    let [first, second] = captures;
    for (capture, other) in [(first, second), (second, first)] {
        let error = reopen(&output.join(other.label), capture)
            .await
            .unwrap_err();
        check_rejection(&error);
        eprintln!(
            "V1 graph={} other_root={} rejected={error:#}",
            capture.scope.graph_id, other.scope.graph_id
        );
    }

    // Both replicas use group 7, node 1 and vertex 1. Exchange the complete
    // offline replicas between calls, leaving both authentic selectors intact.
    let left = output.join(first.label).join("7");
    let right = output.join(second.label).join("7");
    let swap = || -> std::io::Result<()> {
        let spare = output.join("spare");
        fs::rename(&left, &spare)?;
        fs::rename(&right, &left)?;
        fs::rename(spare, &right)
    };
    swap()?;
    for (capture, view) in captures.into_iter().zip(&pinned) {
        let root = output.join(capture.label);
        let manifest = generation::SelectedManifest::read(
            &root,
            capture.receipt.local_sha256,
            &authority(),
            &binding(),
            1,
        )?;
        d2_raft::verify_physical_checkpoint(root.join("7"), 7, 1)?;
        let (_, expected) = manifest.replicas().find(|(group, _)| *group == 7).unwrap();
        let actual = Sha256::digest(fs::read(root.join("7/checkpoint.json"))?);
        assert_ne!(expected, <[u8; 32]>::from(actual));
        let error = reopen(&root, capture).await.unwrap_err();
        check_rejection(&error);
        eprintln!(
            "V1 graph={} intact_selector=true valid_group_7=true mixed_rejected={error:#}",
            capture.scope.graph_id
        );
        check_rows(view, 1, capture.label)?;
        let [c, a, b] = &capture.nodes;
        check_rows(&snapshot(&graph(c, a, b)).await, 2, capture.label)?;
    }
    swap()?;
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

    check_offline_selection(output.path(), [&captures[0], &captures[1]]).await?;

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
