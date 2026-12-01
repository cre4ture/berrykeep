use super::super::super::{
    MoveRoute,
    anchored::{AnchorPhase, AnchorProgress},
};
use super::*;
use crate::cfapi_safe_wrap::namespace_handles::{DirectoryAnchor, StageOpen};
use crate::placeholder_metadata::NamespacePathGuard;

pub(super) fn fixture() -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
    NamespacePlan,
    sync_core::SyncSnapshot,
    String,
) {
    let result = super::super::warm::fixture("warm-anchor-recovery", "destination/B", "R2");
    std::fs::create_dir(result.0.root_path.join("destination")).unwrap();
    result
}
pub(super) fn stop_at(work: &CfapiWork, step: usize) -> String {
    let lease = work
        .store
        .claim_next(REMOTE_NAMESPACE_SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    let job: FileMove = serde_json::from_value(lease.work.payload.clone()).unwrap();
    let MoveRoute::Anchored { path, nonce } = &job.route else {
        panic!("expected anchored route")
    };
    if step == 0 {
        return path.clone();
    }
    let mut source = NamespacePathGuard::open_for_move(&work.root, &job.effect.source, None)
        .unwrap()
        .verify_warm_file(&work.root, job.warm_fingerprint.as_deref().unwrap())
        .unwrap();
    let mut anchor = DirectoryAnchor::parent(
        &work.root,
        path,
        *nonce,
        &lease.work.key,
        None,
        Some(&source),
    )
    .unwrap();
    let checkpoint = |phase, id| {
        assert!(
            work.store
                .checkpoint(
                    &lease,
                    &AnchorProgress {
                        phase,
                        parent_identity: anchor.parent_identity(),
                        anchor_identity: id,
                        source: job.effect.source.clone()
                    }
                )
                .unwrap()
        )
    };
    checkpoint(AnchorPhase::Creating, None);
    if step == 1 {
        return path.clone();
    }
    let created = std::cell::Cell::new(false);
    anchor.open(StageOpen::Create(&created)).unwrap();
    let id = anchor.anchor_identity();
    if step == 2 {
        return path.clone();
    }
    // Save parent proof outside the closure so later capability mutation cannot
    // overlap an immutable borrow retained by this checkpoint helper.
    let parent_identity = anchor.parent_identity();
    let checkpoint = |phase| {
        assert!(
            work.store
                .checkpoint(
                    &lease,
                    &AnchorProgress {
                        phase,
                        parent_identity,
                        anchor_identity: id,
                        source: job.effect.source.clone()
                    }
                )
                .unwrap()
        )
    };
    checkpoint(AnchorPhase::Created);
    if step == 3 {
        return path.clone();
    }
    anchor.allow_rename().unwrap();
    checkpoint(AnchorPhase::Prepared);
    if step == 4 {
        return path.clone();
    }
    anchor.rename(&mut source, &job.target.path).unwrap();
    if step == 5 {
        return path.clone();
    }
    checkpoint(AnchorPhase::Renamed);
    if step == 6 {
        return path.clone();
    }
    source
        .bind_same_content_moved_file(
            &job.target_identity().unwrap(),
            job.effect.source.logical_size,
        )
        .unwrap();
    if step == 7 {
        return path.clone();
    }
    checkpoint(AnchorPhase::Bound);
    if step == 8 {
        return path.clone();
    }
    anchor.cleanup().unwrap();
    if step == 9 {
        return path.clone();
    }
    checkpoint(AnchorPhase::Deleted);
    path.clone()
}

#[test]
fn durable_warm_anchored_move_replays_positive_receipts_before_local_inference() {
    for step in [0, 2, 3, 4, 6, 7, 8, 10] {
        let (root, work, plan, snapshot, _) = fixture();
        work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
        let anchor = stop_at(&work, step);
        let work = super::super::super::tests::recovery::reopen(work);
        let (_connection, calls) =
            crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
                &root.root_path,
                work.provider,
            );
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
            1,
            "step={step}: {:?}",
            work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
        );
        assert!(!root.root_path.join(anchor).exists());
        assert!(!root.root_path.join("cold").exists());
        let target = PhysicalSourceProof::capture(&root.root_path, "destination/B")
            .unwrap()
            .unwrap();
        assert_eq!(target.on_disk_data_size, 8193);
        assert_eq!(target.revision.as_deref(), Some("R2"));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        let mut monitor = SyncRootMonitor::from_store(
            "anchor-restart",
            root.root_path.clone(),
            work.provider,
            Arc::new(crate::runtime::DemoUploader),
            work.store.clone(),
        )
        .unwrap();
        monitor.prepare_startup().unwrap();
        monitor.try_walk().unwrap();
        assert!(
            work.store.work(LOCAL_SCOPE).unwrap().is_empty(),
            "provider move echoed at step={step}"
        );
    }
}

#[test]
fn durable_warm_anchored_move_retains_missing_positive_receipt_ambiguity() {
    for step in [1, 5, 9] {
        let (root, work, plan, snapshot, _) = fixture();
        work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
        stop_at(&work, step);
        let work = super::super::super::tests::recovery::reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1,
            "step={step}"
        );
        let existing = if step == 1 { "cold" } else { "destination/B" };
        assert_eq!(
            std::fs::read(root.root_path.join(existing)).unwrap(),
            vec![0x5a; 8193]
        );
        assert!(
            work.store
                .path_observations::<PriorPath>(BASELINE_SCOPE)
                .unwrap()
                .contains_key("cold")
        );
    }
}
