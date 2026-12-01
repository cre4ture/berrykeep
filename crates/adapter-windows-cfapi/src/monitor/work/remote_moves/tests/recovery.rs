use super::*;
use crate::placeholder_metadata::NamespacePathGuard;

pub(super) fn reopen(work: CfapiWork) -> CfapiWork {
    let path = work.store.path().to_owned();
    let root = work.root.clone();
    let provider = work.provider;
    drop(work);
    CfapiWork::new(
        root,
        provider,
        WorkStore::open_for_executor(path).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap()
}

/// Simulate abrupt stop at each real protocol boundary without weakening the
/// production executor or adding success-only replay shortcuts.
pub(super) fn stop_at(work: &CfapiWork, step: usize) {
    let lease = work
        .store
        .claim_next(REMOTE_NAMESPACE_SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    let job: FileMove = serde_json::from_value(lease.work.payload.clone()).unwrap();
    if step == 0 {
        return;
    }
    let checkpoint = |phase| {
        assert!(
            work.store
                .checkpoint(
                    &lease,
                    &MoveProgress {
                        phase,
                        source: job.effect.source.clone()
                    }
                )
                .unwrap()
        );
    };
    checkpoint(MovePhase::Prepared);
    if step == 1 {
        return;
    }
    let mut held =
        NamespacePathGuard::open_for_move(&work.root, &job.effect.source, Some(&job.target.path))
            .unwrap();
    if let Some(fingerprint) = job.warm_fingerprint.as_deref() {
        held = held.verify_warm_file(&work.root, fingerprint).unwrap();
    }
    held.rename_same_parent(&job.target.path).unwrap();
    if step == 2 {
        return;
    }
    checkpoint(MovePhase::Renamed);
    if step == 3 {
        return;
    }
    if job.warm_fingerprint.is_some() {
        held.bind_same_content_moved_file(
            &job.target_identity().unwrap(),
            job.target.size_bytes.unwrap(),
        )
        .unwrap();
    } else {
        held.bind_moved_file(
            &job.target_identity().unwrap(),
            job.target.size_bytes.unwrap(),
        )
        .unwrap();
    }
    if step == 4 {
        return;
    }
    checkpoint(MovePhase::Bound);
}

#[test]
fn durable_move_recovers_all_receipted_boundaries_without_a_fresh_snapshot() {
    for step in [0, 1, 3, 4, 5] {
        let (root, work) = fixture("move-replay-boundary", "B", "R2");
        let original = PhysicalSourceProof::capture(&work.root, "A")
            .unwrap()
            .unwrap()
            .physical_identity;
        stop_at(&work, step);
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
            1,
            "step{step}: {:?}",
            work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
        );
        assert!(!root.root_path.join("A").exists());
        let target = PhysicalSourceProof::capture(&work.root, "B")
            .unwrap()
            .unwrap();
        assert_eq!(target.physical_identity, original);
        assert_eq!(target.identity_path, "B");
        assert_eq!(target.revision.as_deref(), Some("R2"));
        assert_eq!(target.on_disk_data_size, 0);
        assert!(target.in_sync);
        assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
    }
}

#[test]
fn durable_move_effect_before_positive_receipt_retains_ambiguous_origin() {
    let (root, work) = fixture("move-ambiguous-gap", "B", "R2");
    stop_at(&work, 2);
    let work = reopen(work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    assert!(root.root_path.join("B").exists());
    assert_eq!(
        PhysicalSourceProof::capture(&work.root, "B")
            .unwrap()
            .unwrap()
            .identity_path,
        "A"
    );
    assert!(work.prior().contains_key("A"));
    assert!(!work.prior().contains_key("B"));
}

#[test]
fn durable_move_positive_receipt_preserves_replacement_moved_or_dirty_target() {
    for changed in 0..4 {
        let (root, work) = fixture("move-receipt-counterevidence", "B", "R2");
        stop_at(&work, if changed == 3 { 5 } else { 3 });
        match changed {
            0 => {
                std::fs::remove_file(root.root_path.join("B")).unwrap();
                std::fs::write(root.root_path.join("B"), b"replacement").unwrap();
            }
            1 => {
                std::fs::rename(root.root_path.join("B"), root.root_path.join("user-target"))
                    .unwrap();
            }
            2 => {
                std::fs::write(root.root_path.join("A"), b"replacement at old source").unwrap();
            }
            _ => {
                crate::cfapi::cf_set_not_in_sync_metadata_only(&root.root_path.join("B")).unwrap();
            }
        }
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1,
            "variant{changed}"
        );
        assert!(work.prior().contains_key("A"));
        if changed == 0 {
            assert_eq!(
                std::fs::read(root.root_path.join("B")).unwrap(),
                b"replacement"
            );
        }
        if changed == 1 {
            assert!(root.root_path.join("user-target").exists());
        }
        if changed == 2 {
            assert_eq!(
                std::fs::read(root.root_path.join("A")).unwrap(),
                b"replacement at old source"
            );
        }
    }
}

#[test]
fn durable_move_positive_receipt_retains_dangling_reparse_at_old_source() {
    let (root, work) = fixture("move-dangling-source", "B", "R2");
    stop_at(&work, 3);
    let destination = root.root_path.join("dangling-destination");
    std::fs::create_dir(&destination).unwrap();
    let created = std::process::Command::new("cmd.exe")
        .args(["/c", "mklink", "/J"])
        .arg(root.root_path.join("A"))
        .arg(&destination)
        .output()
        .unwrap();
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    std::fs::remove_dir(destination).unwrap();
    assert!(std::fs::metadata(root.root_path.join("A")).is_err());
    assert!(std::fs::symlink_metadata(root.root_path.join("A")).is_ok());
    let work = reopen(work);
    work.drain_remote_namespace().unwrap();
    let status = work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap();
    std::fs::remove_dir(root.root_path.join("A")).unwrap();
    assert_eq!(
        status.conflicts, 1,
        "a dangling redirect still occupies the old source"
    );
    assert_eq!(
        PhysicalSourceProof::capture(&root.root_path, "B")
            .unwrap()
            .unwrap()
            .identity_path,
        "A"
    );
}

#[test]
fn durable_move_publication_cas_retains_independent_observation_after_effect() {
    use sync_agent_core::sync_work::PublicationOutcome;
    let (root, work) = fixture("move-post-effect-cas", "B", "R2");
    let lease = work
        .store
        .claim_next(REMOTE_NAMESPACE_SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    let id = PhysicalSourceProof::capture(&work.root, "A")
        .unwrap()
        .unwrap()
        .physical_identity
        .1;
    let registry = crate::namespace_fetches::NamespaceFetches::for_root(&work.root);
    let _exclusive = registry.exclude(id).unwrap();
    let held = std::cell::RefCell::new(super::super::execution::MoveHolds::default());
    let protection = work.journal_protection().unwrap();
    let control = WorkStore::open(work.store.path()).unwrap();
    let independent = PriorPath {
        is_dir: false,
        object_id: Some("other-object".into()),
        revision: Some("newer".into()),
    };
    let (_, publication) = work
        .store
        .execute_with_observations(&lease, || {
            let (changes, _) = work
                .apply_remote_file_move(&lease, &protection, true, &held)
                .unwrap();
            assert!(
                registry.admit(id).is_none(),
                "FETCH excluded across effect and publication"
            );
            control
                .observe_paths(BASELINE_SCOPE, &[("B".into(), independent.clone())], &[])
                .unwrap();
            (WorkResult::Complete, changes)
        })
        .unwrap();
    assert!(matches!(
        publication,
        PublicationOutcome::ObservationChanged { .. }
    ));
    work.store
        .finish(
            &lease,
            WorkResult::Conflict("independent observation".into()),
            now_ms(),
        )
        .unwrap();
    drop(held);
    assert!(
        work.store
            .path_observations::<super::super::Placement>(super::super::PLACEMENT_SCOPE)
            .unwrap()
            .is_empty()
    );
    assert!(
        work.store
            .path_observations::<RevisionFence>(super::super::MOVE_FENCE_SCOPE)
            .unwrap()
            .is_empty()
    );
    assert!(root.root_path.join("B").exists());
    work.persist_prior(&work.prior(), &HashMap::new()).unwrap();
    assert_eq!(
        control
            .path_observations::<PriorPath>(BASELINE_SCOPE)
            .unwrap()
            .get("B"),
        Some(&independent)
    );
    assert!(
        control
            .path_observations::<PriorPath>(BASELINE_SCOPE)
            .unwrap()
            .contains_key("A")
    );
}

#[test]
fn durable_move_committed_publication_recovers_before_ram_refresh_without_echo() {
    let (root, work) = fixture("move-post-publication-crash", "B", "R2");
    let lease = work
        .store
        .claim_next(REMOTE_NAMESPACE_SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    let protection = work.journal_protection().unwrap();
    let held = std::cell::RefCell::new(super::super::execution::MoveHolds::default());
    let registry = crate::namespace_fetches::NamespaceFetches::for_root(&work.root);
    let file_id = PhysicalSourceProof::capture(&work.root, "A")
        .unwrap()
        .unwrap()
        .physical_identity
        .1;
    let exclusive = registry.exclude(file_id).unwrap();
    let (_, publication) = work
        .store
        .execute_with_observations(&lease, || {
            let (changes, _) = work
                .apply_remote_file_move(&lease, &protection, true, &held)
                .unwrap();
            (WorkResult::Complete, changes)
        })
        .unwrap();
    assert_eq!(
        publication,
        sync_agent_core::sync_work::PublicationOutcome::Applied
    );
    assert!(
        work.prior().contains_key("A"),
        "simulate stop before RAM publication"
    );
    drop(held);
    drop(exclusive);
    let work = reopen(work);
    assert!(!work.prior().contains_key("A"));
    assert!(work.prior().contains_key("B"));
    let mut monitor = SyncRootMonitor::from_store(
        "move-publication-recovery",
        root.root_path.clone(),
        work.provider,
        Arc::new(crate::runtime::DemoUploader),
        work.store.clone(),
    )
    .unwrap();
    monitor.prepare_startup().unwrap();
    monitor.try_walk().unwrap();
    assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
    assert!(work.store.work(UPLOAD_SCOPE).unwrap().is_empty());
}
