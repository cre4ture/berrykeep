use super::super::*;
use super::{FileMove, MovePhase, MoveProgress, REMOTE_NAMESPACE_SCOPE};
mod projection;
mod recovery;
mod warm;
mod warm_projection;
use crate::placeholder_metadata::{
    RemoteObjectResolution, ResolvedRemoteObject,
    namespace_plan::*,
    source_proof::*,
    tests::{create_clean_provider_placeholder, registered_test_sync_root},
};

fn plan(
    work: &CfapiWork,
    source: &str,
    target: &str,
    revision: &str,
) -> (NamespacePlan, sync_core::SyncSnapshot) {
    let inventory = SourceInventory::scan(&work.root).unwrap();
    let proof = PhysicalSourceProof::capture(&work.root, source)
        .unwrap()
        .unwrap();
    let id = proof.object_id.unwrap();
    let plan = plan_namespace(
        &inventory,
        &[NamespaceRequest {
            object_id: id.clone(),
            source_revision: proof.revision.unwrap(),
            resolution: RemoteObjectResolution::Present(ResolvedRemoteObject {
                object_id: id.clone(),
                path: target.into(),
                revision: Some(revision.into()),
            }),
        }],
        work.provider,
        &NamespaceProtection::default(),
    );
    assert_eq!(plan.effects.len(), 1, "{plan:?}");
    let snapshot = sync_core::SyncSnapshot {
        local: vec![],
        remote: vec![
            sync_core::NamespaceEntry::file_sized(target, revision, "cold", Some(1024))
                .with_object_id(id),
        ],
    };
    (plan, snapshot)
}

#[test]
fn durable_same_parent_move_occurrences_survive_three_same_revision_legs() {
    let (root, provider) = registered_test_sync_root("durable-move-occurrences");
    create_clean_provider_placeholder(&root.root_path, provider, "A", "R", "cold", 1);
    let initial_physical = PhysicalSourceProof::capture(&root.root_path, "A")
        .unwrap()
        .unwrap()
        .physical_identity;
    let mut first_completed = None;
    let journal = root.root_path.with_extension("move-work.sqlite");
    let mut work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        WorkStore::open_for_executor(&journal).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    work.persist_prior(
        &HashMap::new(),
        &HashMap::from([(
            "A".into(),
            PriorPath {
                is_dir: false,
                object_id: Some("object-cold".into()),
                revision: Some("R".into()),
            },
        )]),
    )
    .unwrap();
    for (leg, (source, target)) in [("A", "B"), ("B", "A"), ("A", "B")].into_iter().enumerate() {
        let (plan, snapshot) = plan(&work, source, target, "R");
        assert_eq!(
            work.enqueue_remote_file_moves(&plan, &snapshot)
                .unwrap()
                .len(),
            1
        );
        assert!(
            work.enqueue_remote_file_moves(&plan, &snapshot)
                .unwrap()
                .is_empty()
        );
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store
                .status(super::REMOTE_NAMESPACE_SCOPE)
                .unwrap()
                .completed,
            leg as u64 + 1,
            "{:?}",
            work.store
                .conflict_details(super::REMOTE_NAMESPACE_SCOPE)
                .unwrap()
        );
        let proof = PhysicalSourceProof::capture(&root.root_path, target)
            .unwrap()
            .unwrap();
        assert_eq!(proof.identity_path, target);
        assert_eq!(proof.physical_identity, initial_physical);
        assert_eq!(proof.revision.as_deref(), Some("R"));
        assert_eq!(proof.on_disk_data_size, 0);
        assert!(proof.in_sync);
        assert!(!work.prior().contains_key(source));
        assert!(work.prior().contains_key(target));
        let action = |path: &str| CfapiAction::EnsureDirectory {
            path: path.into(),
            object_id: Some("object-cold".into()),
            remote_version: Some("R".into()),
        };
        assert!(
            work.suppressed_by_fence(&action(source)),
            "old source placement must remain fenced"
        );
        assert!(
            !work.suppressed_by_fence(&action(target)),
            "accepted same-revision target must not fence itself"
        );
        assert_eq!(
            work.store
                .status(super::REMOTE_NAMESPACE_SCOPE)
                .unwrap()
                .completed,
            leg as u64 + 1
        );
        let read_only = rusqlite::Connection::open_with_flags(
            work.store.path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        if let Some((key, payload, progress)) = &first_completed {
            let retained: (String, String) = read_only
                .query_row(
                    "SELECT payload,progress FROM sync_work WHERE scope=?1 AND key=?2",
                    rusqlite::params![REMOTE_NAMESPACE_SCOPE, key],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert_eq!(
                (&retained.0, &retained.1),
                (payload, progress),
                "first completed intent/checkpoint is immutable across later legs"
            );
        } else {
            let row: (String, String, String) = read_only
                .query_row(
                    "SELECT key,payload,progress FROM sync_work WHERE scope=?1",
                    [REMOTE_NAMESPACE_SCOPE],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap();
            first_completed = Some(row);
        }
        drop(read_only);
        let before = work.store.path().to_owned();
        drop(work);
        work = CfapiWork::new(
            root.root_path.clone(),
            provider,
            WorkStore::open_for_executor(before).unwrap(),
            RemoteAppliedTracker::default(),
        )
        .unwrap();
        assert_eq!(
            PhysicalSourceProof::capture(&work.root, target)
                .unwrap()
                .unwrap()
                .physical_identity,
            initial_physical
        );
    }
}

fn fixture(
    name: &str,
    target: &str,
    revision: &str,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
) {
    fixture_with_size(name, target, revision, 1024)
}

fn fixture_with_size(
    name: &str,
    target: &str,
    revision: &str,
    size: u64,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
) {
    let (root, provider) = registered_test_sync_root(name);
    create_clean_provider_placeholder(&root.root_path, provider, "A", "R", "cold", 1);
    let work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        WorkStore::open_for_executor(root.root_path.with_extension("move-work.sqlite")).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    work.persist_prior(
        &HashMap::new(),
        &HashMap::from([(
            "A".into(),
            PriorPath {
                is_dir: false,
                object_id: Some("object-cold".into()),
                revision: Some("R".into()),
            },
        )]),
    )
    .unwrap();
    let (candidate, mut snapshot) = plan(&work, "A", target, revision);
    snapshot.remote[0].size_bytes = Some(size);
    work.enqueue_remote_file_moves(&candidate, &snapshot)
        .unwrap();
    (root, work)
}

#[test]
fn durable_move_invalid_required_target_identity_never_changes_source() {
    let (root, provider) = registered_test_sync_root("move-invalid-metadata");
    create_clean_provider_placeholder(&root.root_path, provider, "A", "R", "cold", 1);
    let work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    work.persist_prior(
        &HashMap::new(),
        &HashMap::from([(
            "A".into(),
            PriorPath {
                is_dir: false,
                object_id: Some("object-cold".into()),
                revision: Some("R".into()),
            },
        )]),
    )
    .unwrap();
    for revision in ["R".repeat(5000), "R\np=other".into()] {
        let (candidate, snapshot) = plan(&work, "A", "B", &revision);
        let report = work.issue_namespace(&candidate, &snapshot).unwrap();
        assert_eq!(report.deferred.len(), 1);
        assert!(report.inserted.is_empty());
        assert!(root.root_path.join("A").exists());
        assert!(!root.root_path.join("B").exists());
    }
}

#[test]
fn durable_move_case_only_repairs_binding_and_restores_in_sync() {
    let (root, work) = fixture("move-case-leaf", "a", "R2");
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store
            .status(super::REMOTE_NAMESPACE_SCOPE)
            .unwrap()
            .completed,
        1,
        "{:?}",
        work.store
            .conflict_details(super::REMOTE_NAMESPACE_SCOPE)
            .unwrap()
    );
    let proof = PhysicalSourceProof::capture(&root.root_path, "a")
        .unwrap()
        .unwrap();
    assert_eq!(proof.identity_path, "a");
    assert!(
        std::fs::read_dir(&root.root_path)
            .unwrap()
            .any(|entry| entry.unwrap().file_name() == "a")
    );
    assert_eq!(proof.revision.as_deref(), Some("R2"));
    assert!(proof.in_sync);
    assert_eq!(proof.on_disk_data_size, 0);
    assert!(!work.prior().contains_key("A"));
}

#[test]
fn durable_move_unicode_case_alias_uses_nonreplacing_held_source() {
    let (root, work) = fixture("move-unicode-alias", "unused", "R2");
    for old in work.store.work(super::REMOTE_NAMESPACE_SCOPE).unwrap() {
        work.store
            .cancel(super::REMOTE_NAMESPACE_SCOPE, &old.key)
            .unwrap();
    }
    std::fs::remove_file(root.root_path.join("A")).unwrap();
    create_clean_provider_placeholder(&root.root_path, work.provider, "Ä.txt", "R", "cold", 1);
    work.persist_prior(
        &work.prior(),
        &HashMap::from([(
            "Ä.txt".into(),
            PriorPath {
                is_dir: false,
                object_id: Some("object-cold".into()),
                revision: Some("R".into()),
            },
        )]),
    )
    .unwrap();
    let (candidate, snapshot) = plan(&work, "Ä.txt", "ä.txt", "R2");
    work.enqueue_remote_file_moves(&candidate, &snapshot)
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store
            .status(super::REMOTE_NAMESPACE_SCOPE)
            .unwrap()
            .completed,
        1
    );
    assert_eq!(
        PhysicalSourceProof::capture(&root.root_path, "ä.txt")
            .unwrap()
            .unwrap()
            .identity_path,
        "ä.txt"
    );
    assert!(
        std::fs::read_dir(&root.root_path)
            .unwrap()
            .any(|entry| entry.unwrap().file_name() == "ä.txt")
    );
}

#[test]
fn durable_move_occupied_target_and_local_source_replacement_are_preserved() {
    for changed_source in [false, true] {
        let (root, work) = fixture("move-collision", "B", "R2");
        let preserved = if changed_source { "A" } else { "B" };
        if changed_source {
            std::fs::remove_file(root.root_path.join("A")).unwrap();
        }
        std::fs::write(root.root_path.join(preserved), b"user sentinel").unwrap();
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store
                .status(super::REMOTE_NAMESPACE_SCOPE)
                .unwrap()
                .conflicts,
            1
        );
        assert_eq!(
            std::fs::read(root.root_path.join(preserved)).unwrap(),
            b"user sentinel"
        );
        assert!(work.prior().contains_key("A"));
    }
}

#[test]
fn durable_move_source_moved_before_first_effect_remains_visible_conflict() {
    let (root, work) = fixture("move-local-source-rename", "B", "R2");
    std::fs::rename(
        root.root_path.join("A"),
        root.root_path.join("user-location"),
    )
    .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store
            .status(super::REMOTE_NAMESPACE_SCOPE)
            .unwrap()
            .conflicts,
        1
    );
    assert!(root.root_path.join("user-location").exists());
    assert!(!root.root_path.join("B").exists());
    assert!(work.prior().contains_key("A"));
}

#[test]
fn durable_move_empty_revision_is_quarantined_without_blocking_healthy_sibling() {
    let (root, work) = fixture("move-empty-poison", "B", "R2");
    let mut invalid = work.store.work(REMOTE_NAMESPACE_SCOPE).unwrap().remove(0);
    invalid.payload["effect"]["kind"]["MoveFile"]["target_revision"] = serde_json::json!("");
    invalid.payload["target"]["version"] = serde_json::json!("");
    invalid.payload["target_placement"]["revision"] = serde_json::json!("");
    work.store
        .enqueue(REMOTE_NAMESPACE_SCOPE, &[invalid])
        .unwrap();
    create_clean_provider_placeholder(&root.root_path, work.provider, "C", "R", "healthy", 1);
    let mut current = work.prior();
    current.insert(
        "C".into(),
        PriorPath {
            is_dir: false,
            object_id: Some("object-healthy".into()),
            revision: Some("R".into()),
        },
    );
    work.persist_prior(&work.prior(), &current).unwrap();
    let (candidate, snapshot) = plan(&work, "C", "D", "R2");
    work.enqueue_remote_file_moves(&candidate, &snapshot)
        .unwrap();
    work.drain_remote_namespace().unwrap();
    let status = work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap();
    assert_eq!(status.conflicts, 1);
    assert_eq!(status.completed, 1);
    assert!(root.root_path.join("A").exists());
    assert!(!root.root_path.join("B").exists());
    assert!(root.root_path.join("D").exists());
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
            WorkResult::Retry("test retry now due".into()),
            now_ms() - 300_000,
        )
        .unwrap();
}

#[test]
fn durable_move_queued_fetch_and_native_reader_retry_then_exact_metadata_no_echo() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::*;
    let (root, work) = fixture_with_size("move-fetch-and-reader", "B", "R2", 8192);
    let original = PhysicalSourceProof::capture(&work.root, "A")
        .unwrap()
        .unwrap();
    let registry = crate::namespace_fetches::NamespaceFetches::for_root(&work.root);
    let queued = registry.admit(original.physical_identity.1).unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
        1
    );
    assert!(root.root_path.join("A").exists());
    drop(queued);
    make_retry_due(&work);
    let reader = std::fs::OpenOptions::new()
        .access_mode(FILE_READ_DATA)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(root.root_path.join("A"))
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
        1
    );
    drop(reader);
    make_retry_due(&work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1
    );
    let accepted = PhysicalSourceProof::capture(&work.root, "B")
        .unwrap()
        .unwrap();
    assert_eq!(accepted.physical_identity, original.physical_identity);
    assert_eq!(accepted.logical_size, 8192);
    assert_eq!(accepted.on_disk_data_size, 0);
    assert!(accepted.in_sync);
    assert_eq!(accepted.revision.as_deref(), Some("R2"));
    assert!(registry.admit(accepted.physical_identity.1).is_some());
    let mut monitor = SyncRootMonitor::from_store(
        "move-no-echo",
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

#[test]
fn durable_move_rechecks_dirty_source_and_preserves_local_mutation_fences() {
    for local_fence in [false, true] {
        let (root, work) = fixture("move-fresh-dirty-or-fence", "B", "R2");
        if local_fence {
            work.record_fence(
                fence_lookup_key(Some("object-cold"), Some("R")).unwrap(),
                RevisionFence {
                    object_id: "object-cold".into(),
                    revision: "R".into(),
                },
            )
            .unwrap();
        } else {
            crate::cfapi::cf_set_not_in_sync_metadata_only(&root.root_path.join("A")).unwrap();
        }
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1
        );
        assert!(root.root_path.join("A").exists());
        assert!(!root.root_path.join("B").exists());
        assert_eq!(
            PhysicalSourceProof::capture(&root.root_path, "A")
                .unwrap()
                .unwrap()
                .on_disk_data_size,
            0
        );
    }
}

#[test]
fn durable_move_independent_target_observation_prevents_effect_and_survives_scan() {
    let (root, work) = fixture("move-independent-observation", "B", "R2");
    let independent = PriorPath {
        is_dir: false,
        object_id: Some("other-object".into()),
        revision: Some("newer".into()),
    };
    let control = WorkStore::open(work.store.path()).unwrap();
    control
        .observe_paths(BASELINE_SCOPE, &[("B".into(), independent.clone())], &[])
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    assert!(root.root_path.join("A").exists());
    work.persist_prior(&work.prior(), &HashMap::new()).unwrap();
    assert_eq!(
        control
            .path_observations::<PriorPath>(BASELINE_SCOPE)
            .unwrap()
            .get("B"),
        Some(&independent)
    );
}

#[test]
fn durable_move_accepted_target_exception_never_overrides_local_fence() {
    let (_root, work) = fixture("move-absolute-local-fence", "B", "R");
    work.drain_remote_namespace().unwrap();
    let action = CfapiAction::EnsureDirectory {
        path: "B".into(),
        object_id: Some("object-cold".into()),
        remote_version: Some("R".into()),
    };
    assert!(!work.suppressed_by_fence(&action));
    work.record_fence(
        fence_lookup_key(Some("object-cold"), Some("R")).unwrap(),
        RevisionFence {
            object_id: "object-cold".into(),
            revision: "R".into(),
        },
    )
    .unwrap();
    assert!(work.suppressed_by_fence(&action));
}

#[test]
fn durable_move_empty_source_supports_exact_remote_size_without_hydration() {
    let (root, provider) = registered_test_sync_root("move-empty-source");
    crate::runtime::apply_action_plan(
        &root.root_path,
        &CfapiActionPlan {
            actions: vec![CfapiAction::EnsurePlaceholder {
                path: "A".into(),
                object_id: Some("object-cold".into()),
                remote_version: "R".into(),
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
    work.persist_prior(
        &HashMap::new(),
        &HashMap::from([(
            "A".into(),
            PriorPath {
                is_dir: false,
                object_id: Some("object-cold".into()),
                revision: Some("R".into()),
            },
        )]),
    )
    .unwrap();
    let (candidate, mut snapshot) = plan(&work, "A", "B", "R2");
    snapshot.remote[0].size_bytes = Some(0);
    work.enqueue_remote_file_moves(&candidate, &snapshot)
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1,
        "{:?}",
        work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
    );
    let target = PhysicalSourceProof::capture(&root.root_path, "B")
        .unwrap()
        .unwrap();
    assert_eq!(target.logical_size, 0);
    assert_eq!(target.on_disk_data_size, 0);
    assert!(target.in_sync);
    assert_eq!(target.identity_path, "B");
}
