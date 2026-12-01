use super::*;
mod interference;
mod recovery;

fn fixture(
    source: &str,
    target: &str,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
    NamespacePlan,
    sync_core::SyncSnapshot,
) {
    fixture_size(source, target, 8193)
}
fn fixture_size(
    source: &str,
    target: &str,
    size: usize,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
    NamespacePlan,
    sync_core::SyncSnapshot,
) {
    fixture_location(source, target, size, false)
}
fn fixture_location(
    source: &str,
    target: &str,
    size: usize,
    nested: bool,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
    NamespacePlan,
    sync_core::SyncSnapshot,
) {
    let (root, work, _, fingerprint) =
        crate::monitor::work::remote_namespace::tests::warm_files::warm_fixture_location(
            "warm-ancestor-topology",
            size,
            nested,
        );
    // Explicit provider parents make later monitor checks distinguish their
    // retained markers from user-created ordinary directories.
    let parent = source.rsplit_once('/').unwrap().0;
    let mut prefix = String::new();
    let mut actions = Vec::new();
    for component in parent.split('/') {
        if !prefix.is_empty() {
            prefix.push('/');
        }
        prefix.push_str(component);
        actions.push(CfapiAction::EnsureDirectory {
            path: prefix.clone(),
            object_id: Some(format!("parent-{prefix}")),
            remote_version: Some("directory-r1".into()),
        });
    }
    crate::runtime::apply_action_plan(
        &root.root_path,
        &CfapiActionPlan { actions },
        work.provider,
        true,
    )
    .unwrap();
    std::fs::rename(root.root_path.join("cold"), root.root_path.join(source)).unwrap();
    let mut binding = {
        let file = crate::cfapi_safe_wrap::open_read_attributes_file(&root.root_path.join(source))
            .unwrap();
        crate::helpers::decode_placeholder_file_identity(
            crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
                .unwrap()
                .file_identity(),
        )
        .unwrap()
    };
    binding.path = source.into();
    crate::cfapi::cf_update_placeholder_file_identity_metadata_only(
        &root.root_path.join(source),
        &binding.encoded(),
    )
    .unwrap();
    crate::cfapi::cf_set_in_sync_metadata_only(&root.root_path.join(source)).unwrap();
    let old = work.prior();
    let mut new = old.clone();
    let prior = new.remove("cold").unwrap();
    new.insert(source.into(), prior);
    for entry in SourceInventory::scan(&root.root_path).unwrap().sources() {
        if entry.is_dir {
            new.insert(
                entry.relative_path.clone(),
                PriorPath {
                    is_dir: true,
                    object_id: entry.object_id.clone(),
                    revision: entry.revision.clone(),
                },
            );
        }
    }
    work.persist_prior(&old, &new).unwrap();
    let (plan, mut snapshot) = plan(&work, source, target, "R2");
    snapshot.remote[0].size_bytes = Some(size as u64);
    snapshot.remote[0].content_fingerprint = Some(fingerprint);
    (root, work, plan, snapshot)
}
fn assert_move(source: &str, target: &str) {
    let (root, work, plan, snapshot) = fixture(source, target);
    let before = PhysicalSourceProof::capture(&root.root_path, source)
        .unwrap()
        .unwrap();
    let (_connection, calls) =
        crate::monitor::work::remote_namespace::tests::warm_files::connect_counting(
            &root.root_path,
            work.provider,
        );
    let report = work.issue_namespace(&plan, &snapshot).unwrap();
    assert_eq!(report.inserted.len(), 1, "{report:?}");
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1,
        "status={:?}; retained={}",
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap(),
        rusqlite::Connection::open(work.store.path())
            .unwrap()
            .query_row(
                "SELECT json_array(state,error,progress) FROM sync_work WHERE scope=?1",
                [REMOTE_NAMESPACE_SCOPE],
                |row| row.get::<_, String>(0)
            )
            .unwrap()
    );
    let after = PhysicalSourceProof::capture(&root.root_path, target)
        .unwrap()
        .unwrap();
    assert_eq!(after.physical_identity, before.physical_identity);
    assert_eq!(after.on_disk_data_size, 8193);
    assert!(after.in_sync);
    assert_eq!(after.identity_path, target);
    assert_eq!(after.revision.as_deref(), Some("R2"));
    assert!(!root.root_path.join(source).exists());
    assert_eq!(
        std::fs::read(root.root_path.join(target)).unwrap(),
        vec![0x5a; 8193]
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
}
#[test]
fn durable_warm_move_into_source_ancestor_preserves_the_resident_inode() {
    assert_move("d/sub/A", "d/A");
}
#[test]
fn durable_warm_move_into_root_parent_preserves_the_resident_inode() {
    assert_move("d/A", "A");
}

fn binding(path: &std::path::Path) -> crate::helpers::PlaceholderFileIdentity {
    let file = crate::cfapi_safe_wrap::open_read_attributes_file(path).unwrap();
    crate::helpers::decode_placeholder_file_identity(
        crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
            .unwrap()
            .file_identity(),
    )
    .unwrap()
}
#[test]
fn upward_and_root_moves_preserve_pin_always_full_and_multichunk_content() {
    use windows_sys::Win32::Storage::CloudFilters::*;
    for (source, target) in [("d/sub/A", "d/a"), ("d/A", "a")] {
        for (pin, always_full, size) in [
            (CF_PIN_STATE_PINNED, false, 8193),
            (CF_PIN_STATE_UNPINNED, true, 8193),
            (CF_PIN_STATE_UNSPECIFIED, false, 2 * 1024 * 1024 + 7),
        ] {
            let (root, work, plan, snapshot) = fixture_size(source, target, size);
            let from = root.root_path.join(source);
            crate::cfapi_safe_wrap::with_cf_metadata_update_handle(
                &root.root_path.join("d"),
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
            let identity = binding(&from);
            crate::cfapi_safe_wrap::with_cf_metadata_update_handle(&from, |handle| {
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
            })
            .unwrap();
            let before = PhysicalSourceProof::capture(&root.root_path, source)
                .unwrap()
                .unwrap();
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
            let to = root.root_path.join(target);
            let file = crate::cfapi_safe_wrap::open_read_attributes_file(&to).unwrap();
            let info = crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file).unwrap();
            assert_eq!(info.info().PinState, pin);
            assert!(crate::cfapi_safe_wrap::complete_on_disk_ranges(&file, size as u64).unwrap());
            assert!(crate::cfapi_safe_wrap::complete_validated_ranges(&file, size as u64).unwrap());
            drop(file);
            assert_eq!(
                PhysicalSourceProof::capture(&root.root_path, target)
                    .unwrap()
                    .unwrap()
                    .physical_identity,
                before.physical_identity
            );
            assert_eq!(std::fs::read(&to).unwrap(), vec![0x5a; size]);
            assert_eq!(binding(&to).remote_version.as_deref(), Some("R2"));
            let mut monitor = SyncRootMonitor::from_store(
                "ancestor-no-echo",
                root.root_path.clone(),
                work.provider,
                Arc::new(crate::runtime::DemoUploader),
                work.store.clone(),
            )
            .unwrap();
            monitor.prepare_startup().unwrap();
            monitor.try_walk().unwrap();
            assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
            crate::cfapi_safe_wrap::with_cf_metadata_update_handle(&to, |handle| {
                crate::cfapi_safe_wrap::set_pin_state(
                    handle,
                    CF_PIN_STATE_UNPINNED,
                    CF_SET_PIN_FLAG_NONE,
                )
            })
            .unwrap();
            let dehydrate = crate::cfapi::cf_dehydrate_placeholder_with_oplock(&to, target);
            if always_full {
                assert!(crate::helpers::error_chain_has_win32_hresult(
                    &dehydrate.unwrap_err(),
                    windows_sys::Win32::Foundation::ERROR_CLOUD_FILE_DEHYDRATION_DISALLOWED
                ));
            } else {
                dehydrate.unwrap();
            }
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }
}

#[test]
fn both_parent_transitions_retain_root_ancestor_and_anchor_guards() {
    for (source, target) in [("d/sub/A", "d/A"), ("d/A", "A")] {
        let (root, work, plan, snapshot) = fixture_location(source, target, 8193, true);
        let calls = crate::cfapi_safe_wrap::namespace_handles::tests::parent_transitions::install(
            &root.root_path,
            target.rsplit_once('/').map(|(parent, _)| parent),
        );
        let (_connection, fetches) =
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
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 4);
        assert_eq!(fetches.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
}
