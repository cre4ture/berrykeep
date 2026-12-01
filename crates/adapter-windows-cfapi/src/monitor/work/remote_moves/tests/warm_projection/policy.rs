use super::*;
use windows_sys::Win32::Storage::CloudFilters::*;

fn identity(path: &std::path::Path) -> crate::helpers::PlaceholderFileIdentity {
    let file = crate::cfapi_safe_wrap::open_read_attributes_file(path).unwrap();
    crate::helpers::decode_placeholder_file_identity(
        crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
            .unwrap()
            .file_identity(),
    )
    .unwrap()
}

#[test]
fn durable_warm_anchor_keeps_actual_pin_and_always_full_across_parent_policies() {
    for pin in [
        CF_PIN_STATE_PINNED,
        CF_PIN_STATE_UNPINNED,
        CF_PIN_STATE_UNSPECIFIED,
    ] {
        for always_full in [false, true] {
            let (root, work, plan, mut snapshot, _) = super::recovery::fixture();
            snapshot.remote[0].modified_at_unix = Some(1725000003);
            crate::cfapi_safe_wrap::with_cf_metadata_update_handle(
                &root.root_path.join("destination"),
                |handle| {
                    crate::cfapi_safe_wrap::set_pin_state(
                        handle,
                        if pin == CF_PIN_STATE_PINNED {
                            CF_PIN_STATE_UNPINNED
                        } else {
                            CF_PIN_STATE_PINNED
                        },
                        CF_SET_PIN_FLAG_NONE,
                    )
                },
            )
            .unwrap();
            crate::cfapi_safe_wrap::with_cf_metadata_update_handle(
                &root.root_path.join("cold"),
                |handle| {
                    if pin != CF_PIN_STATE_UNSPECIFIED {
                        crate::cfapi_safe_wrap::set_pin_state(handle, pin, CF_SET_PIN_FLAG_NONE)?;
                    }
                    crate::cfapi_safe_wrap::update_placeholder(
                        handle,
                        None,
                        &identity(&root.root_path.join("cold")).encoded(),
                        None,
                        CF_UPDATE_FLAG_MARK_IN_SYNC
                            | if always_full {
                                CF_UPDATE_FLAG_ALWAYS_FULL
                            } else {
                                0
                            },
                    )
                },
            )
            .unwrap();
            let physical = PhysicalSourceProof::capture(&root.root_path, "cold")
                .unwrap()
                .unwrap()
                .physical_identity;
            let (_connection, calls) =
                crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
                    &root.root_path,
                    work.provider,
                );
            work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
            work.drain_remote_namespace().unwrap();
            assert_eq!(
                work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
                1,
                "{:?}",
                work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
            );
            let target = root.root_path.join("destination/B");
            let proof = PhysicalSourceProof::capture(&root.root_path, "destination/B")
                .unwrap()
                .unwrap();
            assert_eq!(proof.physical_identity, physical);
            assert_eq!(proof.on_disk_data_size, 8193);
            assert_eq!(identity(&target).remote_modified_at_unix, Some(1725000003));
            let file = crate::cfapi_safe_wrap::open_read_attributes_file(&target).unwrap();
            assert_eq!(
                crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
                    .unwrap()
                    .info()
                    .PinState,
                pin
            );
            drop(file);
            assert_eq!(std::fs::read(&target).unwrap(), vec![0x5a; 8193]);
            crate::cfapi_safe_wrap::with_cf_metadata_update_handle(&target, |handle| {
                crate::cfapi_safe_wrap::set_pin_state(
                    handle,
                    CF_PIN_STATE_UNPINNED,
                    CF_SET_PIN_FLAG_NONE,
                )
            })
            .unwrap();
            let result =
                crate::cfapi::cf_dehydrate_placeholder_with_oplock(&target, "destination/B");
            if always_full {
                assert!(crate::helpers::error_chain_has_win32_hresult(
                    &result.unwrap_err(),
                    windows_sys::Win32::Foundation::ERROR_CLOUD_FILE_DEHYDRATION_DISALLOWED
                ));
            } else {
                result.unwrap();
            }
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }
}

#[test]
fn durable_warm_anchor_hashes_multichunk_bytes_and_adapts_to_clean_cache_eviction() {
    for transition in [
        "multichunk",
        "before-enqueue",
        "before-effect",
        "after-rename",
    ] {
        let size = if transition == "multichunk" {
            2 * 1024 * 1024 + 123
        } else {
            8193
        };
        let (root, work, _, fingerprint) =
            crate::monitor::work::remote_namespace::tests::warm_files::warm_fixture_size(
                "anchor-cache-mode",
                size,
            );
        std::fs::create_dir(root.root_path.join("destination")).unwrap();
        if transition == "before-enqueue" {
            crate::cfapi::cf_dehydrate_placeholder_with_oplock(
                &root.root_path.join("cold"),
                "cold",
            )
            .unwrap();
        }
        let (plan, mut snapshot) = plan(&work, "cold", "destination/B", "R2");
        snapshot.remote[0].size_bytes = Some(size as u64);
        snapshot.remote[0].content_fingerprint = Some(fingerprint);
        work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
        let path = if transition == "after-rename" {
            super::recovery::stop_at(&work, 6);
            crate::cfapi::cf_set_in_sync_metadata_only(&root.root_path.join("destination/B"))
                .unwrap();
            "destination/B"
        } else {
            "cold"
        };
        if matches!(transition, "before-effect" | "after-rename") {
            crate::cfapi::cf_dehydrate_placeholder_with_oplock(&root.root_path.join(path), path)
                .unwrap();
        }
        let work = super::super::recovery::reopen(work);
        let (_connection, calls) =
            crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
                &root.root_path,
                work.provider,
            );
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
            1,
            "transition={transition}: {:?}",
            work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
        );
        let proof = PhysicalSourceProof::capture(&root.root_path, "destination/B")
            .unwrap()
            .unwrap();
        assert_eq!(
            proof.on_disk_data_size,
            if transition == "multichunk" {
                size as u64
            } else {
                0
            }
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
}

#[test]
fn durable_anchor_refuses_source_ancestor_target_before_creating_origin() {
    let (root, work, _, _, _) = super::recovery::fixture();
    std::fs::create_dir(root.root_path.join("destination/sub")).unwrap();
    let source = "destination/sub/source";
    std::fs::rename(root.root_path.join("cold"), root.root_path.join(source)).unwrap();
    let mut binding = identity(&root.root_path.join(source));
    binding.path = source.into();
    crate::cfapi::cf_update_placeholder_file_identity_metadata_only(
        &root.root_path.join(source),
        &binding.encoded(),
    )
    .unwrap();
    crate::cfapi::cf_set_in_sync_metadata_only(&root.root_path.join(source)).unwrap();
    let prior = work.baseline.lock().unwrap().remove("cold").unwrap();
    work.baseline
        .lock()
        .unwrap()
        .insert(source.into(), prior.clone());
    work.store
        .observe_paths(
            BASELINE_SCOPE,
            &[(source.to_owned(), prior)],
            &["cold".to_owned()],
        )
        .unwrap();
    let (plan, mut snapshot) = plan(&work, source, "destination/B", "R2");
    snapshot.remote[0].size_bytes = Some(8193);
    snapshot.remote[0].content_fingerprint = binding.remote_content_fingerprint;
    work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    assert!(root.root_path.join(source).exists());
    assert!(!root.root_path.join("destination/B").exists());
    assert_eq!(
        std::fs::read_dir(root.root_path.join("destination"))
            .unwrap()
            .count(),
        1,
        "no directory origin may be created for an unsupported overlapping parent"
    );
}

#[test]
fn durable_anchor_moved_origin_subtree_never_echoes_as_an_upload() {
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
    let (root, work, plan, snapshot, _) = super::recovery::fixture();
    work.enqueue_remote_file_moves(&plan, &snapshot).unwrap();
    let anchor = super::recovery::stop_at(&work, 3);
    std::fs::rename(
        root.root_path.join(anchor),
        root.root_path.join("moved-origin"),
    )
    .unwrap();
    std::fs::write(root.root_path.join("moved-origin/child"), b"user child").unwrap();
    let work = super::super::recovery::reopen(work);
    let inner = Arc::new(Uploads(AtomicUsize::new(0)));
    let uploader = JournaledUploader {
        work: work.clone(),
        inner: inner.clone(),
    };
    for path in ["moved-origin/", "moved-origin/child"] {
        assert!(
            uploader
                .upload_reader(path, &mut std::io::Cursor::new(b"user child"), 10)
                .is_err()
        );
    }
    assert_eq!(inner.0.load(Ordering::SeqCst), 0);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    let mut row = work.store.work(REMOTE_NAMESPACE_SCOPE).unwrap().remove(0);
    row.payload = serde_json::json!({"unsupported":true});
    work.store.enqueue(REMOTE_NAMESPACE_SCOPE, &[row]).unwrap();
    assert!(
        uploader
            .upload_reader(
                "moved-origin/child",
                &mut std::io::Cursor::new(b"user child"),
                10
            )
            .is_err()
    );
    std::fs::write(
        root.root_path.join(".berrykeep-anchor-ordinary-user-name"),
        b"user",
    )
    .unwrap();
    uploader
        .upload_reader(
            ".berrykeep-anchor-ordinary-user-name",
            &mut std::io::Cursor::new(b"user"),
            4,
        )
        .unwrap();
    assert_eq!(inner.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        std::fs::read(root.root_path.join("moved-origin/child")).unwrap(),
        b"user child"
    );
}
