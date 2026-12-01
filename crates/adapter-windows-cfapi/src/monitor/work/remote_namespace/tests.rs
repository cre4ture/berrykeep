use super::super::*;
use super::{PreparedDelete, REMOTE_NAMESPACE_SCOPE};
use crate::placeholder_metadata::tests::{
    create_clean_provider_placeholder, registered_test_sync_root,
};
use crate::placeholder_metadata::{
    RemoteObjectResolution, ResolvedRemoteTombstone, namespace_plan::*, source_proof::*,
};
mod empty_directories;
mod issuance;
pub(in crate::monitor::work) mod warm_files;

fn fixture(
    name: &str,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
    NamespacePlan,
) {
    let (root, provider) = registered_test_sync_root(name);
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "cold", 1);
    let store =
        WorkStore::open_for_executor(root.root_path.with_extension("remote-work.sqlite")).unwrap();
    let work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        store,
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    seed(&work);
    let plan = deletion_plan(&root.root_path, provider);
    work.enqueue_remote_deletes(&plan).unwrap();
    (root, work, plan)
}

fn prepare(
    work: &CfapiWork,
    plan: &NamespacePlan,
    deleted: bool,
) -> sync_agent_core::sync_work::WorkLease {
    let lease = work
        .store
        .claim_next(REMOTE_NAMESPACE_SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    work.store
        .checkpoint(
            &lease,
            &serde_json::to_value(PreparedDelete {
                source: plan.effects[0].source.clone(),
                deleted,
            })
            .unwrap(),
        )
        .unwrap();
    lease
}

fn reopen(work: CfapiWork) -> CfapiWork {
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

fn no_fence(work: &CfapiWork) {
    assert!(
        work.store
            .path_observations::<RevisionFence>(FENCE_SCOPE)
            .unwrap()
            .is_empty()
    );
}

fn make_retry_due(work: &CfapiWork) {
    let lease = work
        .store
        .claim_next(REMOTE_NAMESPACE_SCOPE, now_ms() + 300_000, 120_000)
        .unwrap()
        .unwrap();
    work.store
        .finish(
            &lease,
            WorkResult::Retry("test due deadline".into()),
            now_ms() - 300_000,
        )
        .unwrap();
}

#[test]
fn checkpoint_before_effect_preserves_moved_identity_and_original_provenance() {
    for deleted_receipt in [false, true] {
        let (root, work, plan) = fixture("origin-move-before-effect");
        prepare(&work, &plan, deleted_receipt);
        std::fs::rename(root.root_path.join("cold"), root.root_path.join("moved")).unwrap();
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        assert!(root.root_path.join("moved").exists());
        assert!(work.prior().contains_key("cold"));
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1
        );
        no_fence(&work);
        let mut monitor = SyncRootMonitor::from_store(
            "origin-test",
            root.root_path.clone(),
            work.provider,
            Arc::new(crate::runtime::DemoUploader),
            work.store.clone(),
        )
        .unwrap();
        monitor.prepare_startup().unwrap();
        assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
        assert!(
            work.store
                .path_observations::<PriorPath>(BASELINE_SCOPE)
                .unwrap()
                .contains_key("cold")
        );
    }
}

#[test]
fn effect_receipt_replays_before_local_inference_and_after_publication_restart() {
    let (root, work, plan) = fixture("origin-receipt-before-publication");
    let lease = prepare(&work, &plan, false);
    crate::placeholder_metadata::NamespacePathGuard::open_for_delete(
        &root.root_path,
        &plan.effects[0].source,
    )
    .unwrap()
    .delete_file()
    .unwrap();
    work.store
        .checkpoint(
            &lease,
            &serde_json::to_value(PreparedDelete {
                source: plan.effects[0].source.clone(),
                deleted: true,
            })
            .unwrap(),
        )
        .unwrap();
    let work = reopen(work);
    let mut monitor = SyncRootMonitor::from_store(
        "origin-test",
        root.root_path.clone(),
        work.provider,
        Arc::new(crate::runtime::DemoUploader),
        work.store.clone(),
    )
    .unwrap();
    monitor.prepare_startup().unwrap();
    assert!(!monitor.prior_paths.contains_key("cold"));
    assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1
    );
    drop(monitor);
    let work = reopen(work);
    assert!(!work.prior().contains_key("cold"));
    assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
}

#[test]
fn effect_before_receipt_retains_visible_ambiguity_instead_of_retiring_identity() {
    let (root, work, plan) = fixture("origin-effect-before-receipt");
    prepare(&work, &plan, false);
    crate::placeholder_metadata::NamespacePathGuard::open_for_delete(
        &root.root_path,
        &plan.effects[0].source,
    )
    .unwrap()
    .delete_file()
    .unwrap();
    let work = reopen(work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    assert!(work.prior().contains_key("cold"));
    no_fence(&work);
}

#[test]
fn pending_origin_survives_scan_removal_during_retry_backoff() {
    let (root, work, plan) = fixture("origin-backoff-preserves-baseline");
    let lease = prepare(&work, &plan, true);
    crate::placeholder_metadata::NamespacePathGuard::open_for_delete(
        &root.root_path,
        &plan.effects[0].source,
    )
    .unwrap()
    .delete_file()
    .unwrap();
    work.store
        .finish(
            &lease,
            WorkResult::Retry("injected publication unavailable".into()),
            now_ms(),
        )
        .unwrap();
    let mut monitor = SyncRootMonitor::from_store(
        "origin-test",
        root.root_path.clone(),
        work.provider,
        Arc::new(crate::runtime::DemoUploader),
        work.store.clone(),
    )
    .unwrap();
    monitor.prepare_startup().unwrap();
    assert!(
        work.store
            .path_observations::<PriorPath>(BASELINE_SCOPE)
            .unwrap()
            .contains_key("cold")
    );
    assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
    drop(monitor);
    let work = reopen(work);
    make_retry_due(&work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1
    );
}

#[test]
fn queued_fetch_prevents_delete_until_finalized_and_idle_retry_needs_no_snapshot() {
    let (root, work, plan) = fixture("origin-queued-fetch");
    let registry = crate::namespace_fetches::NamespaceFetches::for_root(&root.root_path);
    let queued = registry
        .admit(plan.effects[0].source.physical_identity.1)
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert!(root.root_path.join("cold").exists());
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
        1
    );
    no_fence(&work);
    drop(queued);
    let work = reopen(work);
    // Recovery does not reset retry deadlines; select the ready future lease,
    // release it with its original progress, then use a due retry for this test.
    let lease = work
        .store
        .claim_next(REMOTE_NAMESPACE_SCOPE, now_ms() + 300_000, 120_000)
        .unwrap()
        .unwrap();
    work.store
        .finish(
            &lease,
            WorkResult::Retry("fetch completed".into()),
            now_ms() - 300_000,
        )
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert!(!root.root_path.join("cold").exists());
}

#[test]
fn local_intent_or_source_revision_fence_blocks_late_provider_delete() {
    for fence in [false, true] {
        let (root, work, _) = fixture("origin-late-local-protection");
        if fence {
            work.record_fence(
                fence_lookup_key(Some("object-cold"), Some("r1")).unwrap(),
                RevisionFence {
                    object_id: "object-cold".into(),
                    revision: "r1".into(),
                },
            )
            .unwrap();
        } else {
            work.enqueue_intent(&LocalMutation::Rename {
                from: "cold".into(),
                to: "moved".into(),
                object_id: "object-cold".into(),
                revision: "r1".into(),
                is_dir: false,
                preserve_local_content: false,
            })
            .unwrap();
        }
        work.drain_remote_namespace().unwrap();
        assert!(root.root_path.join("cold").exists());
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1
        );
    }
}

#[test]
fn case_only_local_move_is_preserved_before_origin_effect() {
    let (root, work, _) = fixture("origin-case-before-delete");
    std::fs::rename(root.root_path.join("cold"), root.root_path.join("COLD")).unwrap();
    let work = reopen(work);
    work.drain_remote_namespace().unwrap();
    assert!(root.root_path.join("COLD").exists());
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    no_fence(&work);
}

#[test]
fn malformed_origin_is_quarantined_without_acknowledging_or_losing_unknown_reservation() {
    let (_root, work, _) = fixture("origin-poison-payload");
    work.store
        .enqueue_once(
            REMOTE_NAMESPACE_SCOPE,
            &[PlannedWork::new(
                "poison",
                "unknown",
                serde_json::json!({"broken":true}),
            )],
        )
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().running,
        0
    );
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    assert!(work.remote_namespace_protection().unwrap().unknown);
    assert!(work.protected_paths().unwrap().contains(""));
    assert!(
        CfapiWork::conflicts_in(&work.store)
            .unwrap()
            .iter()
            .any(|entry| entry.operation == "unsupported journal operation"
                && entry.review_token.is_none()
                && entry.reason.contains("unsupported"))
    );
}

#[test]
fn positive_receipt_never_unlinks_a_present_path_again() {
    for replacement in [false, true] {
        let (root, work, plan) = fixture("origin-receipt-present-source");
        prepare(&work, &plan, true);
        if replacement {
            std::fs::rename(root.root_path.join("cold"), root.root_path.join("retired")).unwrap();
            std::fs::write(root.root_path.join("cold"), b"new local bytes").unwrap();
        }
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        assert!(root.root_path.join("cold").exists());
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1
        );
        no_fence(&work);
        if replacement {
            assert_eq!(
                std::fs::read(root.root_path.join("cold")).unwrap(),
                b"new local bytes"
            );
        }
    }
}

#[test]
fn origin_cas_mismatch_and_subsequent_monitor_preserve_independent_newer_baseline() {
    let (root, work, plan) = fixture("origin-publication-newer-baseline");
    let lease = prepare(&work, &plan, true);
    crate::placeholder_metadata::NamespacePathGuard::open_for_delete(
        &root.root_path,
        &plan.effects[0].source,
    )
    .unwrap()
    .delete_file()
    .unwrap();
    work.store
        .finish(
            &lease,
            WorkResult::Retry("publication delayed".into()),
            now_ms() - 300_000,
        )
        .unwrap();
    let newer = PriorPath {
        is_dir: false,
        object_id: Some("independent-object".into()),
        revision: Some("r9".into()),
    };
    let control = WorkStore::open(work.store.path()).unwrap();
    control
        .observe_paths(BASELINE_SCOPE, &[("cold".into(), newer.clone())], &[])
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    assert_eq!(work.prior().get("cold"), Some(&newer));
    no_fence(&work);
    let mut monitor = SyncRootMonitor::from_store(
        "origin-test",
        root.root_path.clone(),
        work.provider,
        Arc::new(crate::runtime::DemoUploader),
        work.store.clone(),
    )
    .unwrap();
    monitor.prepare_startup().unwrap();
    monitor.try_walk().unwrap();
    assert_eq!(
        control
            .path_observations::<PriorPath>(BASELINE_SCOPE)
            .unwrap()
            .get("cold"),
        Some(&newer)
    );
    assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
}

#[test]
fn file_delete_policy_accepts_empty_or_cold_and_preserves_resident_dirty_partial_bytes() {
    let (root, work, plan) = fixture("origin-empty-policy");
    let cold = plan.effects[0].source.clone();
    assert!(super::clean_nonresident_or_empty(&cold));
    for variant in 0..4 {
        let mut changed = cold.clone();
        match variant {
            0 => changed.in_sync = false,
            1 => changed.modified_data_size = 1,
            2 => {
                changed.availability = ContentAvailability::Partial;
                changed.on_disk_data_size = 1;
            }
            _ => {
                changed.availability = ContentAvailability::Complete;
                changed.on_disk_data_size = changed.logical_size;
            }
        }
        assert!(
            !super::clean_nonresident_or_empty(&changed),
            "policy variant {variant}"
        );
    }
    // Live dirty metadata must be checked again, after the plan was frozen.
    crate::cfapi::cf_set_not_in_sync_metadata_only(&root.root_path.join("cold")).unwrap();
    work.drain_remote_namespace().unwrap();
    assert!(root.root_path.join("cold").exists());
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );

    drop(work);
    drop(root); // Each fixture owns the global native-registration lock.
    let (root, provider) = registered_test_sync_root("origin-empty-native");
    crate::runtime::apply_action_plan(
        &root.root_path,
        &CfapiActionPlan {
            actions: vec![CfapiAction::EnsurePlaceholder {
                path: "cold".into(),
                object_id: Some("object-cold".into()),
                remote_version: "r1".into(),
                remote_content_hash: "cold".into(),
                remote_size: Some(0),
                remote_content_fingerprint: None,
                remote_modified_at_unix: None,
                remote_media: None,
            }],
        },
        provider,
        true,
    )
    .unwrap();
    let work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    seed(&work);
    let plan = deletion_plan(&root.root_path, provider);
    assert_eq!(plan.effects.len(), 1, "{plan:?}");
    work.enqueue_remote_deletes(&plan).unwrap();
    work.drain_remote_namespace().unwrap();
    assert!(!root.root_path.join("cold").exists());
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1
    );
}

#[test]
fn incomplete_recovery_walk_retains_provenance_and_retries_after_sharing_releases() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::*;
    let (root, work, plan) = fixture("origin-incomplete-inventory");
    let lease = prepare(&work, &plan, true);
    crate::placeholder_metadata::NamespacePathGuard::open_for_delete(
        &root.root_path,
        &plan.effects[0].source,
    )
    .unwrap()
    .delete_file()
    .unwrap();
    work.store
        .finish(
            &lease,
            WorkResult::Retry("publication delayed".into()),
            now_ms() - 300_000,
        )
        .unwrap();
    std::fs::create_dir(root.root_path.join("unreadable")).unwrap();
    std::fs::write(root.root_path.join("unreadable/child"), b"user bytes").unwrap();
    let blocker = std::fs::OpenOptions::new()
        .access_mode(FILE_LIST_DIRECTORY)
        .share_mode(0)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(root.root_path.join("unreadable"))
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
        1
    );
    assert!(work.prior().contains_key("cold"));
    no_fence(&work);
    drop(blocker);
    make_retry_due(&work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1
    );
    assert_eq!(
        std::fs::read(root.root_path.join("unreadable/child")).unwrap(),
        b"user bytes"
    );
}

fn deletion_plan(root: &std::path::Path, provider: uuid::Uuid) -> NamespacePlan {
    plan_namespace(
        &SourceInventory::scan(root).unwrap(),
        &[NamespaceRequest {
            object_id: "object-cold".into(),
            source_revision: "r1".into(),
            resolution: RemoteObjectResolution::Tombstone(ResolvedRemoteTombstone {
                predecessor_revision: Some("r1".into()),
            }),
        }],
        provider,
        &NamespaceProtection::default(),
    )
}

fn seed(work: &CfapiWork) {
    work.persist_prior(
        &HashMap::new(),
        &HashMap::from([(
            "cold".into(),
            PriorPath {
                is_dir: false,
                object_id: Some("object-cold".into()),
                revision: Some("r1".into()),
            },
        )]),
    )
    .unwrap();
}

#[test]
fn immutable_file_delete_replays_without_snapshot_and_publishes_namespace_atomically() {
    let (root, provider) = registered_test_sync_root("remote-file-delete-replay");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "cold", 1);
    let db = root.root_path.with_extension("remote-work.sqlite");
    let store = WorkStore::open_for_executor(&db).unwrap();
    let work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        store,
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    seed(&work);
    let candidate = deletion_plan(&root.root_path, provider);
    assert_eq!(candidate.effects.len(), 1, "{candidate:?}");
    work.enqueue_remote_deletes(&candidate).unwrap();
    drop(work);
    let work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        WorkStore::open_for_executor(&db).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    work.drain_remote_namespace().unwrap();
    assert!(!root.root_path.join("cold").exists());
    assert!(!work.prior().contains_key("cold"));
    assert!(
        work.store
            .path_observations::<PriorPath>(BASELINE_SCOPE)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        work.store
            .status(super::REMOTE_NAMESPACE_SCOPE)
            .unwrap()
            .completed,
        1
    );
    assert!(
        work.store
            .path_observations::<RevisionFence>(FENCE_SCOPE)
            .unwrap()
            .values()
            .any(|fence| fence.object_id == "object-cold" && fence.revision == "r1")
    );
}
