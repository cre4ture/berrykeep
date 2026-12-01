use super::*;

pub(super) fn fixture(
    name: &str,
    target: &str,
    revision: &str,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
    NamespacePlan,
    sync_core::SyncSnapshot,
    String,
) {
    let (root, work, _, fingerprint) =
        crate::monitor::work::remote_namespace::tests::warm_files::warm_fixture_size(name, 8193);
    let (candidate, mut snapshot) = plan(&work, "cold", target, revision);
    snapshot.remote[0].size_bytes = Some(8193);
    snapshot.remote[0].content_fingerprint = Some(fingerprint.clone());
    (root, work, candidate, snapshot, fingerprint)
}

#[test]
fn durable_same_parent_warm_move_preserves_resident_inode_for_equal_r1_r2_content() {
    use windows_sys::Win32::Storage::CloudFilters::*;
    for pin in [CF_PIN_STATE_PINNED, CF_PIN_STATE_UNPINNED] {
        for target in ["B", "COLD"] {
            let (root, work, plan, mut snapshot, _) =
                fixture("warm-same-content-move", target, "R2");
            snapshot.remote[0].modified_at_unix = Some(1725000003);
            let (_connection, calls) =
                crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
                    &root.root_path,
                    work.provider,
                );
            crate::cfapi_safe_wrap::with_cf_metadata_update_handle(
                &root.root_path.join("cold"),
                |handle| crate::cfapi_safe_wrap::set_pin_state(handle, pin, CF_SET_PIN_FLAG_NONE),
            )
            .unwrap();
            let before = PhysicalSourceProof::capture(&root.root_path, "cold")
                .unwrap()
                .unwrap();
            work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
            work.drain_remote_namespace().unwrap();
            assert_eq!(
                work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
                1,
                "{:?}",
                work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
            );
            let after = PhysicalSourceProof::capture(&root.root_path, target)
                .unwrap()
                .unwrap();
            assert_eq!(after.physical_identity, before.physical_identity);
            assert_eq!(after.on_disk_data_size, before.on_disk_data_size);
            assert!(after.in_sync);
            assert_eq!(after.identity_path, target);
            assert_eq!(after.revision.as_deref(), Some("R2"));
            assert_eq!(
                std::fs::read(root.root_path.join(target)).unwrap(),
                vec![0x5a; 8193]
            );
            assert_eq!(pin_state(&root.root_path.join(target)), pin);
            let actual = {
                let file =
                    crate::cfapi_safe_wrap::open_read_attributes_file(&root.root_path.join(target))
                        .unwrap();
                crate::helpers::decode_placeholder_file_identity(
                    crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
                        .unwrap()
                        .file_identity(),
                )
                .unwrap()
            };
            assert_eq!(actual.remote_modified_at_unix, Some(1725000003));
            assert_eq!(actual.remote_size_bytes, Some(8193));
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }
}

fn pin_state(path: &std::path::Path) -> i32 {
    let file = crate::cfapi_safe_wrap::open_read_attributes_file(path).unwrap();
    crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
        .unwrap()
        .info()
        .PinState
}

#[test]
fn durable_warm_move_preserves_always_full_without_changing_unpinned_policy() {
    use windows_sys::Win32::Storage::CloudFilters::*;
    let (root, work, plan, snapshot, _) = fixture("warm-move-always-full", "B", "R2");
    let source = root.root_path.join("cold");
    let identity = {
        let file = crate::cfapi_safe_wrap::open_read_attributes_file(&source).unwrap();
        crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
            .unwrap()
            .file_identity()
            .to_vec()
    };
    crate::cfapi_safe_wrap::with_cf_metadata_update_handle(&source, |handle| {
        crate::cfapi_safe_wrap::set_pin_state(handle, CF_PIN_STATE_UNPINNED, CF_SET_PIN_FLAG_NONE)?;
        crate::cfapi_safe_wrap::update_placeholder(
            handle,
            None,
            &identity,
            None,
            CF_UPDATE_FLAG_MARK_IN_SYNC | CF_UPDATE_FLAG_ALWAYS_FULL,
        )
    })
    .unwrap();
    let assert_dehydration_disallowed = |path: &std::path::Path, relative: &str| {
        assert_eq!(pin_state(path), CF_PIN_STATE_UNPINNED);
        let error = crate::cfapi::cf_dehydrate_placeholder_with_oplock(path, relative)
            .expect_err(&format!("{relative} must retain per-file AlwaysFull"));
        assert!(
            crate::helpers::error_chain_has_win32_hresult(
                &error,
                windows_sys::Win32::Foundation::ERROR_CLOUD_FILE_DEHYDRATION_DISALLOWED,
            ),
            "{error:#}"
        );
        assert_eq!(
            PhysicalSourceProof::capture(&root.root_path, relative)
                .unwrap()
                .unwrap()
                .on_disk_data_size,
            8193
        );
    };
    assert_dehydration_disallowed(&source, "cold");
    work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1
    );
    assert_dehydration_disallowed(&root.root_path.join("B"), "B");
}

#[test]
fn durable_warm_move_rejects_changed_missing_or_wrong_size_target_before_effect() {
    for change in ["changed", "missing", "size"] {
        let (root, work, plan, mut snapshot, _) = fixture("warm-wrong-target", "B", "R2");
        let before = PhysicalSourceProof::capture(&root.root_path, "cold")
            .unwrap()
            .unwrap();
        match change {
            "changed" => {
                snapshot.remote[0].content_fingerprint = Some("cfp-another-content".into())
            }
            "missing" => snapshot.remote[0].content_fingerprint = None,
            "size" => snapshot.remote[0].size_bytes = Some(16384),
            _ => unreachable!(),
        }
        let report = work.issue_namespace(&plan, &snapshot).unwrap();
        assert_eq!(report.deferred.len(), 1);
        assert!(report.inserted.is_empty());
        assert!(
            work.store
                .all_work(REMOTE_NAMESPACE_SCOPE)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            PhysicalSourceProof::capture(&root.root_path, "cold")
                .unwrap()
                .unwrap(),
            before
        );
        assert!(!root.root_path.join("B").exists());
    }
}

#[test]
fn durable_warm_move_replays_receipted_cache_preserving_boundaries() {
    for step in [0, 1, 3, 4, 5] {
        let (root, work, plan, snapshot, _) = fixture("warm-move-receipt", "B", "R2");
        work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
        super::recovery::stop_at(&work, step);
        let work = super::recovery::reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
            1,
            "step={step}: {:?}",
            work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
        );
        let target = PhysicalSourceProof::capture(&root.root_path, "B")
            .unwrap()
            .unwrap();
        assert_eq!(target.on_disk_data_size, 8193);
        assert_eq!(target.identity_path, "B");
        assert_eq!(target.revision.as_deref(), Some("R2"));
        assert_eq!(
            std::fs::read(root.root_path.join("B")).unwrap(),
            vec![0x5a; 8193]
        );
        let mut monitor = SyncRootMonitor::from_store(
            "warm-move",
            root.root_path.clone(),
            work.provider,
            Arc::new(crate::runtime::DemoUploader),
            work.store.clone(),
        )
        .unwrap();
        monitor.prepare_startup().unwrap();
        monitor.try_walk().unwrap();
        assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
    }
}

#[test]
fn durable_warm_move_uses_fresh_empty_cache_without_stranding_own_rename() {
    for after_rename in [false, true] {
        let (root, work, plan, snapshot, _) = fixture("warm-move-cache-eviction", "B", "R2");
        work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
        let path = if after_rename {
            super::recovery::stop_at(&work, 3);
            // Only fixture setup marks its own metadata-only rename clean in
            // order to request ordinary OS dehydration before restart.
            crate::cfapi::cf_set_in_sync_metadata_only(&root.root_path.join("B")).unwrap();
            "B"
        } else {
            "cold"
        };
        crate::cfapi::cf_dehydrate_placeholder_with_oplock(&root.root_path.join(path), path)
            .unwrap();
        assert_eq!(
            PhysicalSourceProof::capture(&root.root_path, path)
                .unwrap()
                .unwrap()
                .on_disk_data_size,
            0
        );
        let work = super::recovery::reopen(work);
        let (_connection, calls) =
            crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
                &root.root_path,
                work.provider,
            );
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
            1,
            "after_rename={after_rename}: {:?}",
            work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
        );
        let target = PhysicalSourceProof::capture(&root.root_path, "B")
            .unwrap()
            .unwrap();
        assert_eq!(target.on_disk_data_size, 0);
        assert_eq!(target.revision.as_deref(), Some("R2"));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
}

#[test]
fn durable_warm_move_preserves_changed_source_certificate_before_rename_even_when_cold() {
    for changed in ["bytes", "cold-certificate", "cold-missing"] {
        let (root, work, plan, snapshot, _) = fixture("warm-move-source-change", "B", "R2");
        work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
        let path = root.root_path.join("cold");
        if changed == "bytes" {
            std::fs::write(&path, vec![0x77; 8193]).unwrap();
            crate::cfapi::cf_set_in_sync_metadata_only(&path).unwrap();
        } else {
            crate::cfapi::cf_dehydrate_placeholder_with_oplock(&path, "cold").unwrap();
            let mut identity = {
                let file = crate::cfapi_safe_wrap::open_read_attributes_file(&path).unwrap();
                crate::helpers::decode_placeholder_file_identity(
                    crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
                        .unwrap()
                        .file_identity(),
                )
                .unwrap()
            };
            identity.in_sync_content_fingerprint = if changed == "cold-missing" {
                None
            } else {
                Some("cfp-independent-repair".into())
            };
            identity.remote_content_fingerprint = identity.in_sync_content_fingerprint.clone();
            crate::cfapi::cf_update_placeholder_file_identity_metadata_only(
                &path,
                &identity.encoded(),
            )
            .unwrap();
            crate::cfapi::cf_set_in_sync_metadata_only(&path).unwrap();
        }
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1
        );
        assert!(path.exists());
        assert!(!root.root_path.join("B").exists());
        let db = rusqlite::Connection::open_with_flags(
            work.store.path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let progress: Option<String> = db
            .query_row(
                "SELECT progress FROM sync_work WHERE scope=?1",
                [REMOTE_NAMESPACE_SCOPE],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            progress.is_none(),
            "predictable preconditions must fail before checkpoint/effect"
        );
        assert!(
            work.store
                .path_observations::<RevisionFence>(super::super::MOVE_FENCE_SCOPE)
                .unwrap()
                .is_empty()
        );
        if changed == "bytes" {
            assert_eq!(std::fs::read(&path).unwrap(), vec![0x77; 8193]);
        }
    }
}

#[test]
fn durable_warm_move_preserves_ambiguous_or_independently_changed_receipt_targets() {
    for change in ["ambiguous", "edited", "replacement", "old-source"] {
        let (root, work, plan, snapshot, _) = fixture("warm-move-receipt-change", "B", "R2");
        work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
        super::recovery::stop_at(&work, if change == "ambiguous" { 2 } else { 3 });
        match change {
            "edited" => {
                std::fs::write(root.root_path.join("B"), vec![0x33; 8193]).unwrap();
                crate::cfapi::cf_set_in_sync_metadata_only(&root.root_path.join("B")).unwrap();
            }
            "replacement" => {
                std::fs::remove_file(root.root_path.join("B")).unwrap();
                std::fs::write(root.root_path.join("B"), b"user replacement").unwrap();
            }
            "old-source" => {
                std::fs::write(root.root_path.join("cold"), b"new local source").unwrap()
            }
            _ => {}
        }
        let work = super::recovery::reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1,
            "{change}"
        );
        assert!(root.root_path.join("B").exists());
        if change == "edited" {
            assert_eq!(
                std::fs::read(root.root_path.join("B")).unwrap(),
                vec![0x33; 8193]
            );
        }
        if change == "replacement" {
            assert_eq!(
                std::fs::read(root.root_path.join("B")).unwrap(),
                b"user replacement"
            );
        }
        if change == "old-source" {
            assert_eq!(
                std::fs::read(root.root_path.join("cold")).unwrap(),
                b"new local source"
            );
        }
        assert!(work.prior().contains_key("cold"));
    }
}

#[test]
fn durable_warm_move_same_revision_occurrences_remain_distinct_across_three_legs() {
    let (root, mut work, _, _, fingerprint) = fixture("warm-move-occurrences", "B", "r1");
    let physical = PhysicalSourceProof::capture(&root.root_path, "cold")
        .unwrap()
        .unwrap()
        .physical_identity;
    let mut first: Option<(String, String, String)> = None;
    for (leg, (from, to)) in [("cold", "B"), ("B", "cold"), ("cold", "B")]
        .into_iter()
        .enumerate()
    {
        let (candidate, mut snapshot) = plan(&work, from, to, "r1");
        snapshot.remote[0].size_bytes = Some(8193);
        snapshot.remote[0].content_fingerprint = Some(fingerprint.clone());
        let keys = work
            .enqueue_remote_file_moves(&candidate, &snapshot)
            .unwrap();
        assert_eq!(keys.len(), 1);
        assert!(
            work.enqueue_remote_file_moves(&candidate, &snapshot)
                .unwrap()
                .is_empty()
        );
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
            leg as u64 + 1
        );
        let current = PhysicalSourceProof::capture(&root.root_path, to)
            .unwrap()
            .unwrap();
        assert_eq!(current.physical_identity, physical);
        assert_eq!(current.on_disk_data_size, 8193);
        assert!(!work.suppressed_by_fence(&CfapiAction::EnsurePlaceholder {
            object_id: Some("object-cold".into()),
            path: to.into(),
            remote_version: "r1".into(),
            remote_content_hash: "cold".into(),
            remote_size: Some(8193),
            remote_content_fingerprint: Some(fingerprint.clone()),
            remote_modified_at_unix: None,
            remote_media: None,
        }));
        let db = rusqlite::Connection::open_with_flags(
            work.store.path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        if let Some((key, payload, progress)) = &first {
            let retained: (String, String) = db
                .query_row(
                    "SELECT payload,progress FROM sync_work WHERE scope=?1 AND key=?2",
                    rusqlite::params![REMOTE_NAMESPACE_SCOPE, key],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(retained, (payload.clone(), progress.clone()));
        } else {
            first = Some(
                db.query_row(
                    "SELECT key,payload,progress FROM sync_work WHERE scope=?1",
                    [REMOTE_NAMESPACE_SCOPE],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap(),
            );
        }
        drop(db);
        work = super::recovery::reopen(work);
    }
}
