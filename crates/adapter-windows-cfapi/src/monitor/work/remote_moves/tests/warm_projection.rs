use super::*;
mod interference;
mod policy;
mod recovery;
mod topology;

#[test]
fn native_directory_anchor_tests_same_inode_warm_cross_directory_capability() {
    use windows_sys::Win32::Storage::CloudFilters::*;
    for pin in [
        CF_PIN_STATE_PINNED,
        CF_PIN_STATE_UNPINNED,
        CF_PIN_STATE_UNSPECIFIED,
    ] {
        for always_full in [false, true] {
            let (root, work, _, _, fingerprint) =
                super::warm::fixture("warm-anchored-capability", "destination/B", "R2");
            if pin == CF_PIN_STATE_UNSPECIFIED && always_full {
                crate::runtime::apply_action_plan(
                    &root.root_path,
                    &crate::adapter::CfapiActionPlan {
                        actions: vec![crate::adapter::CfapiAction::EnsureDirectory {
                            path: "destination".into(),
                            object_id: Some("bound-parent".into()),
                            remote_version: Some("directory-R0".into()),
                        }],
                    },
                    work.provider,
                    true,
                )
                .unwrap();
                assert!(
                    PhysicalSourceProof::capture(&root.root_path, "destination")
                        .unwrap()
                        .is_some()
                );
            } else {
                std::fs::create_dir(root.root_path.join("destination")).unwrap();
            }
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
            let mut identity = {
                let file =
                    crate::cfapi_safe_wrap::open_read_attributes_file(&root.root_path.join("cold"))
                        .unwrap();
                crate::helpers::decode_placeholder_file_identity(
                    crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
                        .unwrap()
                        .file_identity(),
                )
                .unwrap()
            };
            crate::cfapi_safe_wrap::with_cf_metadata_update_handle(
                &root.root_path.join("cold"),
                |handle| {
                    if pin != CF_PIN_STATE_UNSPECIFIED {
                        crate::cfapi_safe_wrap::set_pin_state(handle, pin, CF_SET_PIN_FLAG_NONE)?;
                    }
                    crate::cfapi_safe_wrap::update_placeholder(
                        handle,
                        None,
                        &identity.encoded(),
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
            let source = PhysicalSourceProof::capture(&root.root_path, "cold")
                .unwrap()
                .unwrap();
            identity.path = "destination/B".into();
            identity.remote_version = Some("R2".into());
            let (_connection, calls) =
                crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
                    &root.root_path,
                    work.provider,
                );
            let fetches = crate::namespace_fetches::NamespaceFetches::for_root(&root.root_path);
            let _fetch = fetches.exclude(source.physical_identity.1).unwrap();
            crate::cfapi_safe_wrap::namespace_handles::tests::anchor_probe::run(
                &root.root_path,
                &source,
                &identity,
                &fingerprint,
            );
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
            let file = crate::cfapi_safe_wrap::open_read_attributes_file(
                &root.root_path.join("destination/B"),
            )
            .unwrap();
            assert_eq!(
                crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
                    .unwrap()
                    .info()
                    .PinState,
                pin
            );
            drop(file);
            // Explicit test-only unpin AFTER checking preserved preference distinguishes
            // actual AlwaysFull from the unrelated pinned-dehydration refusal.
            crate::cfapi_safe_wrap::with_cf_metadata_update_handle(
                &root.root_path.join("destination/B"),
                |handle| {
                    crate::cfapi_safe_wrap::set_pin_state(
                        handle,
                        CF_PIN_STATE_UNPINNED,
                        CF_SET_PIN_FLAG_NONE,
                    )
                },
            )
            .unwrap();
            let result = crate::cfapi::cf_dehydrate_placeholder_with_oplock(
                &root.root_path.join("destination/B"),
                "destination/B",
            );
            if always_full {
                let error = result.unwrap_err();
                assert!(
                    crate::helpers::error_chain_has_win32_hresult(
                        &error,
                        windows_sys::Win32::Foundation::ERROR_CLOUD_FILE_DEHYDRATION_DISALLOWED
                    ),
                    "{error:#}"
                );
            } else {
                result.unwrap();
            }
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }
}

#[test]
fn durable_warm_cross_directory_move_preserves_verified_inode_without_fetch() {
    let (root, work, plan, snapshot, _) =
        super::warm::fixture("warm-cross-directory", "destination/B", "R2");
    std::fs::create_dir(root.root_path.join("destination")).unwrap();
    let (_connection, calls) =
        crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
            &root.root_path,
            work.provider,
        );
    let source = PhysicalSourceProof::capture(&root.root_path, "cold")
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
    assert!(!root.root_path.join("cold").exists());
    let target = PhysicalSourceProof::capture(&root.root_path, "destination/B")
        .unwrap()
        .unwrap();
    assert_eq!(target.physical_identity, source.physical_identity);
    assert_eq!(target.on_disk_data_size, 8193);
    assert_eq!(target.revision.as_deref(), Some("R2"));
    assert!(target.in_sync);
    assert_eq!(
        std::fs::read(root.root_path.join("destination/B")).unwrap(),
        vec![0x5a; 8193]
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
}
