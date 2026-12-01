use super::super::{
    MoveRoute,
    projection::{ProjectionPhase, ProjectionProgress},
};
use super::*;
use crate::cfapi_safe_wrap::namespace_handles::{OwnedStage, StageOpen};
mod policy;

fn checkpoint(
    work: &CfapiWork,
    lease: &sync_agent_core::sync_work::WorkLease,
    job: &FileMove,
    phase: ProjectionPhase,
    id: Option<(u32, u64)>,
) {
    assert!(
        work.store
            .checkpoint(
                lease,
                &ProjectionProgress {
                    phase,
                    stage_identity: id,
                    source: job.effect.source.clone()
                }
            )
            .unwrap()
    );
}
fn reopen(work: CfapiWork) -> CfapiWork {
    let root = work.root.clone();
    let provider = work.provider;
    let path = work.store.path().to_owned();
    drop(work);
    CfapiWork::new(
        root,
        provider,
        WorkStore::open_for_executor(path).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap()
}
fn stop_at(work: &CfapiWork, step: usize) -> (String, Option<(u32, u64)>) {
    let lease = work
        .store
        .claim_next(REMOTE_NAMESPACE_SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    let job: FileMove = serde_json::from_value(lease.work.payload.clone()).unwrap();
    let MoveRoute::Projection { path, nonce } = &job.route else {
        panic!("expected projection")
    };
    if step == 0 {
        return (path.clone(), None);
    }
    checkpoint(work, &lease, &job, ProjectionPhase::Creating, None);
    if step == 1 {
        return (path.clone(), None);
    }
    let created = std::cell::Cell::new(false);
    let mut stage = OwnedStage::acquire(
        &work.root,
        path,
        *nonce,
        &lease.work.key,
        StageOpen::Create(&created),
    )
    .unwrap();
    let id = stage.physical_identity();
    if step == 2 {
        return (path.clone(), Some(id));
    }
    checkpoint(work, &lease, &job, ProjectionPhase::Created, Some(id));
    if step == 3 {
        return (path.clone(), Some(id));
    }
    stage
        .prepare(
            &work.root,
            &job.target_identity().unwrap(),
            job.target.size_bytes.unwrap(),
        )
        .unwrap();
    if step == 4 {
        return (path.clone(), Some(id));
    }
    checkpoint(work, &lease, &job, ProjectionPhase::Ready, Some(id));
    if step == 5 {
        return (path.clone(), Some(id));
    }
    stage.publish(&job.target.path).unwrap();
    if step == 6 {
        return (path.clone(), Some(id));
    }
    stage
        .restore_published(
            &work.root,
            &job.target_identity().unwrap(),
            job.target.size_bytes.unwrap(),
            true,
        )
        .unwrap();
    checkpoint(work, &lease, &job, ProjectionPhase::Published, Some(id));
    if step == 7 {
        return (path.clone(), Some(id));
    }
    crate::placeholder_metadata::NamespacePathGuard::open_for_delete(
        &work.root,
        &job.effect.source,
    )
    .unwrap()
    .delete_file()
    .unwrap();
    if step == 8 {
        return (path.clone(), Some(id));
    }
    checkpoint(work, &lease, &job, ProjectionPhase::SourceDeleted, Some(id));
    (path.clone(), Some(id))
}

fn fixture() -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
) {
    fixture_sizes(1024, 8192)
}
fn fixture_sizes(
    source_size: u64,
    target_size: u64,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
) {
    let (root, provider) = registered_test_sync_root("durable-cross-directory-projection");
    crate::runtime::apply_action_plan(
        &root.root_path,
        &CfapiActionPlan {
            actions: vec![
                CfapiAction::EnsureDirectory {
                    path: "source".into(),
                    object_id: Some("dir-source".into()),
                    remote_version: Some("dirR".into()),
                },
                CfapiAction::EnsureDirectory {
                    path: "target".into(),
                    object_id: Some("dir-target".into()),
                    remote_version: Some("dirR".into()),
                },
            ],
        },
        provider,
        true,
    )
    .unwrap();
    crate::runtime::apply_action_plan(
        &root.root_path,
        &CfapiActionPlan {
            actions: vec![CfapiAction::EnsurePlaceholder {
                path: "source/A".into(),
                object_id: Some("object-cold".into()),
                remote_version: "R1".into(),
                remote_content_hash: "cold".into(),
                remote_size: Some(source_size),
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
        WorkStore::open_for_executor(root.root_path.with_extension("move-work.sqlite")).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    work.persist_prior(
        &HashMap::new(),
        &HashMap::from([
            (
                "source/A".into(),
                PriorPath {
                    is_dir: false,
                    object_id: Some("object-cold".into()),
                    revision: Some("R1".into()),
                },
            ),
            (
                "source".into(),
                PriorPath {
                    is_dir: true,
                    object_id: Some("dir-source".into()),
                    revision: Some("dirR".into()),
                },
            ),
            (
                "target".into(),
                PriorPath {
                    is_dir: true,
                    object_id: Some("dir-target".into()),
                    revision: Some("dirR".into()),
                },
            ),
        ]),
    )
    .unwrap();
    let (candidate, mut snapshot) = plan(&work, "source/A", "target/B", "R2");
    snapshot.remote[0].size_bytes = Some(target_size);
    assert_eq!(
        work.enqueue_remote_file_moves(&candidate, &snapshot)
            .unwrap()
            .len(),
        1
    );
    assert!(
        work.enqueue_remote_file_moves(&candidate, &snapshot)
            .unwrap()
            .is_empty()
    );
    (root, work)
}

#[test]
fn durable_projection_moves_cold_file_to_existing_parent_without_echo() {
    let (root, work) = fixture();
    let old = PhysicalSourceProof::capture(&work.root, "source/A")
        .unwrap()
        .unwrap()
        .physical_identity;
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1,
        "{:?}",
        work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
    );
    assert!(!root.root_path.join("source/A").exists());
    let target = PhysicalSourceProof::capture(&work.root, "target/B")
        .unwrap()
        .unwrap();
    assert_ne!(target.physical_identity, old);
    assert_eq!(target.object_id.as_deref(), Some("object-cold"));
    assert_eq!(target.identity_path, "target/B");
    assert_eq!(target.revision.as_deref(), Some("R2"));
    assert_eq!(target.logical_size, 8192);
    assert_eq!(target.on_disk_data_size, 0);
    assert!(target.in_sync);
    assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
    assert_eq!(
        std::fs::read_dir(root.root_path.join("target"))
            .unwrap()
            .count(),
        1
    );
    let mut monitor = SyncRootMonitor::from_store(
        "projection-no-echo",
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
fn durable_projection_ready_and_published_receipts_never_clear_new_dirty_state() {
    for step in [5, 7] {
        let (root, work) = fixture();
        let (stage, _) = stop_at(&work, step);
        let path = if step == 5 {
            stage.as_str()
        } else {
            "target/B"
        };
        crate::cfapi::cf_set_not_in_sync_metadata_only(&root.root_path.join(path)).unwrap();
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1,
            "step{step}"
        );
        assert!(root.root_path.join("source/A").exists());
        assert!(
            !PhysicalSourceProof::capture(&work.root, path)
                .unwrap()
                .unwrap()
                .in_sync
        );
    }
}

#[test]
fn durable_projection_replays_creation_binding_publication_and_cleanup_receipts() {
    for step in [0, 2, 3, 4, 5, 6, 7, 9] {
        let (root, work) = fixture();
        let (_, physical) = stop_at(&work, step);
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
            1,
            "step{step}: {:?}",
            work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
        );
        let proof = PhysicalSourceProof::capture(&work.root, "target/B")
            .unwrap()
            .unwrap();
        if let Some(physical) = physical {
            assert_eq!(
                proof.physical_identity, physical,
                "must reuse exact EA-owned inode"
            );
        }
        assert_eq!(proof.logical_size, 8192);
        assert_eq!(proof.on_disk_data_size, 0);
        assert!(proof.in_sync);
        assert!(!root.root_path.join("source/A").exists());
        assert_eq!(
            std::fs::read_dir(root.root_path.join("target"))
                .unwrap()
                .count(),
            1
        );
    }
}

#[test]
fn durable_projection_missing_creation_or_cleanup_receipt_keeps_visible_ambiguity() {
    for step in [1, 8] {
        let (root, work) = fixture();
        stop_at(&work, step);
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1,
            "step{step}"
        );
        assert!(work.prior().contains_key("source/A"));
        if step == 1 {
            assert!(root.root_path.join("source/A").exists());
            assert!(!root.root_path.join("target/B").exists());
        } else {
            assert!(root.root_path.join("target/B").exists());
        }
    }
}

#[test]
fn durable_projection_preserves_source_target_and_stage_replacements() {
    for variant in 0..5 {
        let (root, work) = fixture();
        let stage = if variant == 0 {
            work.store.work(REMOTE_NAMESPACE_SCOPE).unwrap()[0].payload["route"]["Projection"]["path"]
                .as_str()
                .unwrap()
                .to_owned()
        } else {
            stop_at(&work, if variant == 1 { 3 } else { 7 }).0
        };
        let retained = match variant {
            0 => stage.as_str(),
            1 => {
                std::fs::rename(
                    root.root_path.join(&stage),
                    root.root_path.join("user-moved-stage"),
                )
                .unwrap();
                stage.as_str()
            }
            2 => {
                std::fs::remove_file(root.root_path.join("target/B")).unwrap();
                "target/B"
            }
            3 => {
                std::fs::remove_file(root.root_path.join("source/A")).unwrap();
                "source/A"
            }
            _ => {
                std::fs::rename(
                    root.root_path.join("target/B"),
                    root.root_path.join("user-moved-target"),
                )
                .unwrap();
                "target/B"
            }
        };
        std::fs::write(root.root_path.join(retained), b"user sentinel").unwrap();
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1,
            "variant{variant}"
        );
        assert_eq!(
            std::fs::read(root.root_path.join(retained)).unwrap(),
            b"user sentinel"
        );
        if variant != 3 {
            assert!(root.root_path.join("source/A").exists());
        }
    }
}

#[test]
fn durable_projection_stage_nonce_and_frozen_physical_identity_are_independent_proofs() {
    let (root, work) = fixture();
    let (path, physical) = stop_at(&work, 3);
    let row = work.store.work(REMOTE_NAMESPACE_SCOPE).unwrap().remove(0);
    let job: FileMove = serde_json::from_value(row.payload).unwrap();
    let MoveRoute::Projection { nonce, .. } = job.route else {
        panic!("projection")
    };
    std::fs::rename(
        root.root_path.join(&path),
        root.root_path.join("user-stage"),
    )
    .unwrap();
    let created = std::cell::Cell::new(false);
    let replacement = OwnedStage::acquire(
        &work.root,
        &path,
        nonce,
        &row.key,
        StageOpen::Create(&created),
    )
    .unwrap();
    assert_ne!(Some(replacement.physical_identity()), physical);
    drop(replacement);
    let work = reopen(work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    assert!(root.root_path.join("source/A").exists());
    assert!(root.root_path.join("user-stage").exists());
    assert!(!root.root_path.join("target/B").exists());
}

#[test]
fn durable_projection_moved_ordinary_stage_cannot_be_echoed_as_an_upload() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Uploads(AtomicUsize);
    impl crate::runtime::Uploader for Uploads {
        fn upload_reader(
            &self,
            path: &str,
            _: &mut dyn std::io::Read,
            _: u64,
        ) -> Result<crate::runtime::UploadReceipt> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(crate::runtime::UploadReceipt {
                object_id: Some(format!("uploaded-{path}")),
                remote_version: Some("uploaded".into()),
                in_sync_content_fingerprint: None,
            })
        }
    }
    let (root, work) = fixture();
    let (stage, _) = stop_at(&work, 3);
    std::fs::rename(
        root.root_path.join(stage),
        root.root_path.join("moved-stage"),
    )
    .unwrap();
    let work = reopen(work);
    let inner = Arc::new(Uploads(AtomicUsize::new(0)));
    let uploader = JournaledUploader {
        work: work.clone(),
        inner: inner.clone(),
    };
    assert!(
        uploader
            .upload_reader("moved-stage", &mut std::io::Cursor::new(b""), 0)
            .is_err()
    );
    assert_eq!(inner.0.load(Ordering::SeqCst), 0);
    // Even a damaged current envelope retains its moved EA reservation.
    let mut row = work.store.work(REMOTE_NAMESPACE_SCOPE).unwrap().remove(0);
    row.payload = serde_json::json!({"unsupported":true});
    work.store.enqueue(REMOTE_NAMESPACE_SCOPE, &[row]).unwrap();
    assert!(
        uploader
            .upload_reader("moved-stage", &mut std::io::Cursor::new(b""), 0)
            .is_err()
    );
    std::fs::write(
        root.root_path.join(".berrykeep-stage-ordinary-user-name"),
        b"user",
    )
    .unwrap();
    uploader
        .upload_reader(
            ".berrykeep-stage-ordinary-user-name",
            &mut std::io::Cursor::new(b"user"),
            4,
        )
        .unwrap();
    assert_eq!(
        inner.0.load(Ordering::SeqCst),
        1,
        "filename prefixes alone confer no ownership"
    );
    assert_eq!(
        std::fs::metadata(root.root_path.join("moved-stage"))
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn durable_projection_both_fetch_admissions_gate_effects_and_retry_without_snapshot() {
    let (root, work) = fixture();
    let original = PhysicalSourceProof::capture(&work.root, "source/A")
        .unwrap()
        .unwrap();
    let registry = crate::namespace_fetches::NamespaceFetches::for_root(&work.root);
    let queued_source = registry.admit(original.physical_identity.1).unwrap();
    work.drain_remote_namespace().unwrap();
    assert!(root.root_path.join("source/A").exists());
    assert!(!root.root_path.join("target/B").exists());
    drop(queued_source);
    super::make_retry_due(&work);
    let (stage, physical) = stop_at(&work, 3);
    let work = reopen(work);
    let registry = crate::namespace_fetches::NamespaceFetches::for_root(&work.root);
    let queued_target = registry.admit(physical.unwrap().1).unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
        1
    );
    assert!(
        PhysicalSourceProof::capture(&work.root, &stage)
            .unwrap()
            .is_none(),
        "must not convert before target admission"
    );
    drop(queued_target);
    super::make_retry_due(&work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1
    );
    assert!(
        !work.projection_reserves_upload("target/B").unwrap(),
        "completed owner does not reserve future local edits"
    );
}

#[test]
fn durable_projection_moved_stage_is_not_recreated_when_publication_is_unproven() {
    for step in [3, 5] {
        let (root, work) = fixture();
        let (stage, _) = stop_at(&work, step);
        std::fs::rename(
            root.root_path.join(&stage),
            root.root_path.join("user-stage"),
        )
        .unwrap();
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1,
            "step{step}"
        );
        assert!(root.root_path.join("source/A").exists());
        assert!(root.root_path.join("user-stage").exists());
        assert!(!root.root_path.join("target/B").exists());
        assert!(!root.root_path.join(stage).exists());
    }
}

#[test]
fn durable_projection_cleanup_receipt_retains_reappeared_or_moved_source_provenance() {
    for moved in [false, true] {
        let (root, work) = fixture();
        let (_, physical) = stop_at(&work, if moved { 7 } else { 9 });
        if moved {
            let lease = work
                .store
                .claim_next(REMOTE_NAMESPACE_SCOPE, now_ms() + 300_000, 120_000)
                .unwrap()
                .unwrap();
            let job: FileMove = serde_json::from_value(lease.work.payload.clone()).unwrap();
            checkpoint(
                &work,
                &lease,
                &job,
                ProjectionPhase::SourceDeleted,
                physical,
            );
            std::fs::rename(
                root.root_path.join("source/A"),
                root.root_path.join("user-source"),
            )
            .unwrap();
        } else {
            std::fs::write(root.root_path.join("source/A"), b"new local source").unwrap();
        }
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1
        );
        assert!(work.prior().contains_key("source/A"));
        assert!(root.root_path.join("target/B").exists());
        if moved {
            assert!(root.root_path.join("user-source").exists());
        } else {
            assert_eq!(
                std::fs::read(root.root_path.join("source/A")).unwrap(),
                b"new local source"
            );
        }
    }
}
