use super::*;

// Both sources advertise three events. In the interrupted run beta can supply
// only the first one. Only that event changes beta row 1.
pub(super) struct Suffix {
    log: Log,
    beta_through: u64,
}

impl Suffix {
    pub(super) fn new(cuts: &[Position], beta_through: u64) -> Self {
        Self {
            log: Log {
                cuts: cuts.to_vec(),
                suffix: 3,
                gap: false,
            },
            beta_through,
        }
    }
}

impl ReplaySource for Suffix {
    fn watermarks(&mut self) -> velagraph::Result<Vec<Position>> {
        self.log.watermarks()
    }

    fn next_after(&mut self, after: Position) -> velagraph::Result<Option<Event>> {
        let beta = cut(3);
        if after.partition == beta.partition && after.offset >= self.beta_through {
            return Ok(None);
        }
        let mut event = self.log.next_after(after)?;
        if after == beta {
            if let Some(first) = &mut event {
                first.changes.push(row(1, 1));
            }
        }
        Ok(event)
    }
}

#[tokio::test]
async fn partial_beta_suffix_survives_reopen_without_read_admission() {
    let tmp = tempfile::tempdir().unwrap();
    let sealed = tmp.path().join("sealed");
    build(&sealed, 5);
    let backend = Arc::new(Meter::default());
    let plan = roster();
    let receipt = writer(backend.clone())
        .upload_set(&sealed, "baseline", &plan)
        .await
        .unwrap();
    let reader = reader(backend, Limits::default());
    let candidate = tmp.path().join("candidate");
    let reference = tmp.path().join("reference");
    for dst in [&candidate, &reference] {
        reader.download_set(&receipt, &plan, dst).await.unwrap();
    }
    let open = |dst: &Path, member: &str| {
        ReplayReplica::open(&dst.join("ready").join(member).join("db"), true).unwrap()
    };
    let control = control();
    let batch = NonZeroUsize::new(3).unwrap();
    let beta_cut = cut(3);
    let partial = Position {
        offset: beta_cut.offset + 1,
        ..beta_cut
    };
    let beta_target = Position {
        offset: beta_cut.offset + 3,
        ..beta_cut
    };
    let alpha = open(&candidate, "alpha");
    let mut alpha_log = Suffix::new(&plan["alpha"], beta_target.offset);
    let alpha_handle = alpha
        .catch_up(&mut alpha_log, batch, &control)
        .unwrap()
        .unwrap();
    for &cut in &plan["alpha"] {
        assert_eq!(
            alpha_handle
                .queryable_position(cut.partition, &control)
                .unwrap()
                .applied,
            Position {
                offset: cut.offset + 3,
                ..cut
            }
        );
    }

    // Create a fresh source as well as a fresh DB handle on each open. Only
    // the cursor and rows on disk can carry progress across this boundary.
    for expected_on_open in [beta_cut, partial] {
        let beta = open(&candidate, "beta");
        assert_eq!(beta.position(beta_cut.partition).unwrap(), expected_on_open);
        let mut missing = Suffix::new(&plan["beta"], partial.offset);
        assert_eq!(missing.watermarks().unwrap(), vec![beta_target]);
        assert!(beta.admit(&mut missing, &control).unwrap().is_none());
        assert!(beta
            .catch_up(&mut missing, batch, &control)
            .unwrap()
            .is_none());
        assert_eq!(beta.position(beta_cut.partition).unwrap(), partial);
        assert!(beta.admit(&mut missing, &control).unwrap().is_none());
        assert_eq!(
            alpha_handle
                .point(cut(1).partition, 1, 0, &control)
                .unwrap()
                .ids,
            Some(children(0, 3))
        );
    }
    drop(alpha);

    for (name, cuts) in &plan {
        let actual = open(&candidate, name);
        let oracle = open(&reference, name);
        let mut actual_source = Suffix::new(cuts, beta_target.offset);
        let mut oracle_source = Suffix::new(cuts, beta_target.offset);
        let a = actual
            .catch_up(&mut actual_source, batch, &control)
            .unwrap()
            .unwrap();
        let b = oracle
            .catch_up(&mut oracle_source, batch, &control)
            .unwrap()
            .unwrap();
        for &cut in cuts {
            let part = cut.partition;
            let position = a.queryable_position(part, &control).unwrap();
            assert_eq!(position, b.queryable_position(part, &control).unwrap());
            assert_eq!(
                position.applied,
                Position {
                    offset: cut.offset + 3,
                    ..cut
                }
            );
            let n = rows(part.pair, 5).max(1);
            for handle in [&a, &b] {
                let page = handle.scan_row_ids(part, None, 16, &control).unwrap();
                assert_eq!(page.ids, (0..n).collect::<Vec<_>>());
                assert!(page.next.is_none());
                for id in 0..n {
                    let applied = if id == 0 {
                        3
                    } else if part == beta_cut.partition && id == 1 {
                        1
                    } else {
                        0
                    };
                    assert_eq!(
                        handle.point(part, 1, id, &control).unwrap().ids,
                        Some(children(id, applied))
                    );
                }
                assert_eq!(
                    handle.point(part, 3, 0, &control).unwrap().ids,
                    Some(vec![])
                );
                assert_eq!(handle.point(part, 1, n, &control).unwrap().ids, None);
            }
        }
    }
}
