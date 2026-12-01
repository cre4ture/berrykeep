use super::*;
use sync_agent_core::sync_work::WorkStore;

fn production_monitor(
    root: &Path,
    provider: uuid::Uuid,
    journal: WorkStore,
    inner: Arc<MockUploader>,
) -> SyncRootMonitor {
    let mut monitor = SyncRootMonitor::from_store(
        "startup-upload",
        root.into(),
        provider,
        inner.clone(),
        journal,
    )
    .unwrap();
    monitor.uploader = Arc::new(work::JournaledUploader {
        inner,
        work: monitor.work.clone(),
    });
    monitor
}

#[test]
fn ordinary_directory_upload_survives_startup_preparation_and_restart() {
    let (root, provider) = registered_monitor_test_sync_root("startup-directory-intent");
    std::fs::create_dir(root.root_path.join("local")).unwrap();
    let journal_path = root.root_path.with_extension("startup.sqlite");
    let uploader = Arc::new(MockUploader::default());
    let mut monitor = production_monitor(
        &root.root_path,
        provider,
        WorkStore::open(&journal_path).unwrap(),
        uploader.clone(),
    );
    monitor.prepare_startup().unwrap();
    drop(monitor);
    let mut reopened = production_monitor(
        &root.root_path,
        provider,
        WorkStore::open(&journal_path).unwrap(),
        uploader.clone(),
    );
    reopened.prepare_startup().unwrap();
    reopened.try_walk().unwrap();
    reopened.try_walk().unwrap();
    assert_eq!(*uploader.uploads.lock().unwrap(), vec!["local/"]);
    assert!(reopened.work.pending_uploads().unwrap().is_empty());
}

#[test]
fn startup_provider_implicit_parents_are_never_promoted_to_markers() {
    for legacy in [false, true] {
        let (root, provider) = registered_monitor_test_sync_root("startup-implicit-parents");
        let plan = CfapiActionPlan {
            actions: vec![CfapiAction::EnsurePlaceholder {
                object_id: Some("remote-file".into()),
                path: "provider/nested/file".into(),
                remote_version: "r1".into(),
                remote_content_hash: "hash".into(),
                remote_size: Some(1),
                remote_content_fingerprint: None,
                remote_modified_at_unix: None,
                remote_media: None,
            }],
        };
        if legacy {
            apply_action_plan(&root.root_path, &plan, provider, true).unwrap();
        }
        let uploader = Arc::new(MockUploader::default());
        let mut monitor = production_monitor(
            &root.root_path,
            provider,
            WorkStore::open(":memory:").unwrap(),
            uploader.clone(),
        );
        if !legacy {
            monitor
                .work
                .schedule(&plan, &std::collections::BTreeMap::new())
                .unwrap();
            monitor.work.drain_materialization().unwrap();
        }
        monitor.prepare_startup().unwrap();
        monitor.try_walk().unwrap();
        assert!(
            uploader.uploads.lock().unwrap().is_empty(),
            "legacy={legacy}"
        );
        assert!(monitor.work.pending_uploads().unwrap().is_empty());
    }
}

#[test]
fn startup_directory_replaced_by_file_does_not_leave_a_marker_job() {
    let (root, provider) = registered_monitor_test_sync_root("startup-directory-kind");
    std::fs::create_dir(root.root_path.join("entry")).unwrap();
    let uploader = Arc::new(MockUploader::default());
    let mut monitor = production_monitor(
        &root.root_path,
        provider,
        WorkStore::open(":memory:").unwrap(),
        uploader.clone(),
    );
    monitor.prepare_startup().unwrap();
    std::fs::remove_dir(root.root_path.join("entry")).unwrap();
    std::fs::write(root.root_path.join("entry"), b"new file").unwrap();
    monitor.try_walk().unwrap();
    monitor.try_walk().unwrap();
    assert_eq!(*uploader.uploads.lock().unwrap(), vec!["entry"]);
    assert!(monitor.work.pending_uploads().unwrap().is_empty());
}

#[test]
fn unclassified_new_directory_is_not_acknowledged_before_it_can_upload() {
    for partial in [false, true] {
        let (root, provider) = registered_monitor_test_sync_root("startup-unknown-directory");
        std::fs::create_dir(root.root_path.join("uncertain")).unwrap();
        let uploader = Arc::new(MockUploader::default());
        let mut monitor = production_monitor(
            &root.root_path,
            provider,
            WorkStore::open(":memory:").unwrap(),
            uploader.clone(),
        );
        let mut entries = monitor.snapshot_entries().entries;
        entries
            .get_mut("uncertain")
            .unwrap()
            .placeholder_inspection_error = Some("temporary metadata failure".into());
        if partial {
            monitor.update_partial_observation_baseline(&entries, &HashSet::new());
        } else {
            monitor.replace_observation_baseline(&entries);
        }
        monitor.try_walk().unwrap();
        assert_eq!(
            *uploader.uploads.lock().unwrap(),
            vec!["uncertain/"],
            "partial={partial}"
        );
    }
}

#[test]
fn failed_inspection_keeps_the_previous_namespace_kind_and_binding() {
    let (root, provider) = registered_monitor_test_sync_root("startup-unknown-kind");
    std::fs::create_dir(root.root_path.join("entry")).unwrap();
    let mut monitor = production_monitor(
        &root.root_path,
        provider,
        WorkStore::open(":memory:").unwrap(),
        Arc::new(MockUploader::default()),
    );
    let previous = PriorPath {
        is_dir: false,
        object_id: Some("old-file".into()),
        revision: Some("r1".into()),
    };
    monitor.prior_paths.insert("entry".into(), previous.clone());
    let mut entries = monitor.snapshot_entries().entries;
    entries
        .get_mut("entry")
        .unwrap()
        .placeholder_inspection_error = Some("unknown current identity".into());
    monitor.replace_observation_baseline(&entries);
    assert_eq!(monitor.prior_paths["entry"], previous);
}

#[test]
fn unreadable_or_unenumerated_provider_children_defer_parent_marker_authority() {
    for partial in [false, true] {
        let (root, provider) = registered_monitor_test_sync_root("startup-uncertain-parent");
        apply_action_plan(
            &root.root_path,
            &CfapiActionPlan {
                actions: vec![CfapiAction::EnsurePlaceholder {
                    object_id: Some("remote-file".into()),
                    path: "provider/nested/file".into(),
                    remote_version: "r1".into(),
                    remote_content_hash: "hash".into(),
                    remote_size: Some(1),
                    remote_content_fingerprint: None,
                    remote_modified_at_unix: None,
                    remote_media: None,
                }],
            },
            provider,
            true,
        )
        .unwrap();
        let uploader = Arc::new(MockUploader::default());
        std::fs::create_dir(root.root_path.join("local")).unwrap();
        let mut monitor = production_monitor(
            &root.root_path,
            provider,
            WorkStore::open(":memory:").unwrap(),
            uploader.clone(),
        );
        let mut entries = monitor.snapshot_entries().entries;
        if partial {
            entries.remove("provider/nested/file");
        } else {
            let child = entries.get_mut("provider/nested/file").unwrap();
            child.placeholder_inspection_error = Some("temporarily unreadable".into());
            child.placeholder_object_id = None;
            child.placeholder_revision = None;
            child.placeholder_identity_path = None;
        }
        monitor
            .stage_local_uploads(
                &mut entries,
                !partial,
                &RootProbeContext::new(&root.root_path),
            )
            .unwrap();
        let expected = if partial {
            HashSet::new()
        } else {
            HashSet::from(["local".into()])
        };
        assert_eq!(
            monitor.work.pending_uploads().unwrap(),
            expected,
            "partial={partial}"
        );
        monitor.prior_paths = monitor.observed_prior_paths(&entries);
        monitor.try_walk().unwrap();
        assert_eq!(
            *uploader.uploads.lock().unwrap(),
            vec!["local/"],
            "recovery must adopt implicit parents, partial={partial}"
        );
        assert!(monitor.work.pending_uploads().unwrap().is_empty());
    }
}

#[test]
fn directory_replaced_after_scan_is_uploaded_as_file_under_its_gate() {
    let (root, provider) = registered_monitor_test_sync_root("startup-stale-directory-kind");
    let full = root.root_path.join("entry");
    std::fs::create_dir(&full).unwrap();
    let uploader = Arc::new(MockUploader::default());
    let mut monitor = production_monitor(
        &root.root_path,
        provider,
        WorkStore::open(":memory:").unwrap(),
        uploader.clone(),
    );
    let mut entries = monitor.snapshot_entries().entries;
    std::fs::remove_dir(&full).unwrap();
    std::fs::write(&full, b"user file").unwrap();
    monitor.handle_entry(&full, "entry".into(), &mut entries);
    assert_eq!(*uploader.uploads.lock().unwrap(), vec!["entry"]);
}

#[test]
fn acknowledged_provider_directory_does_not_leave_a_local_upload_job() {
    let (root, provider) = registered_monitor_test_sync_root("startup-provider-suppression");
    std::fs::create_dir(root.root_path.join("provider")).unwrap();
    let uploader = Arc::new(MockUploader::default());
    let mut monitor = production_monitor(
        &root.root_path,
        provider,
        WorkStore::open(":memory:").unwrap(),
        uploader.clone(),
    );
    monitor
        .remote_applied_tracker
        .record_plan(&CfapiActionPlan {
            actions: vec![CfapiAction::EnsureDirectory {
                object_id: None,
                path: "provider".into(),
                remote_version: None,
            }],
        });
    monitor.try_walk().unwrap();
    assert!(uploader.uploads.lock().unwrap().is_empty());
    assert!(monitor.work.pending_uploads().unwrap().is_empty());
}

#[test]
fn accepted_directory_receipt_is_not_reinterpreted_as_new_local_creation() {
    let (root, provider) = registered_monitor_test_sync_root("startup-directory-receipt");
    std::fs::create_dir(root.root_path.join("entry")).unwrap();
    let uploader = Arc::new(MockUploader::default());
    let mut monitor = production_monitor(
        &root.root_path,
        provider,
        WorkStore::open(":memory:").unwrap(),
        uploader.clone(),
    );
    monitor
        .work
        .record_accepted_receipt(
            "entry/",
            None,
            None,
            &UploadReceipt {
                object_id: Some("accepted-directory".into()),
                remote_version: Some("r2".into()),
                in_sync_content_fingerprint: None,
            },
        )
        .unwrap();
    monitor.prior_paths.extend(monitor.work.prior());
    let mut entries = monitor.snapshot_entries().entries;
    monitor
        .stage_local_uploads(&mut entries, true, &RootProbeContext::new(&root.root_path))
        .unwrap();
    assert!(monitor.work.pending_uploads().unwrap().is_empty());
    monitor.work.drain_upload_receipts().unwrap();
    monitor.try_walk().unwrap();
    assert!(uploader.uploads.lock().unwrap().is_empty());
}
