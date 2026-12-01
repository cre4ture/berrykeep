use super::*;

fn warm_fixture(
    name: &str,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
    NamespacePlan,
    String,
) {
    warm_fixture_size(name, 256 * 1024)
}

pub(in crate::monitor::work) fn warm_fixture_size(
    name: &str,
    size: usize,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
    NamespacePlan,
    String,
) {
    warm_fixture_location(name, size, false)
}
pub(in crate::monitor::work) fn warm_fixture_location(
    name: &str,
    size: usize,
    nested: bool,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
    NamespacePlan,
    String,
) {
    let (root, provider) = if nested {
        crate::placeholder_metadata::tests::registered_nested_test_sync_root(name)
    } else {
        registered_test_sync_root(name)
    };

    if nested {
        eprintln!("nested warm fixture registered");
    }
    let bytes = vec![0x5a; size];
    let path = root.root_path.join("cold");
    let mut builder =
        crate::content_fingerprint::ContentFingerprintBuilder::new(bytes.len() as u64);
    builder.update(&bytes);
    let fingerprint = builder.finish().unwrap();
    let action_plan = CfapiActionPlan {
        actions: vec![CfapiAction::EnsurePlaceholder {
            path: "cold".into(),
            object_id: Some("object-cold".into()),
            remote_version: "r1".into(),
            remote_content_hash: "not-a-content-fingerprint".into(),
            remote_size: Some(bytes.len() as u64),
            remote_content_fingerprint: Some(fingerprint.clone()),
            remote_modified_at_unix: None,
            remote_media: None,
        }],
    };
    crate::runtime::apply_action_plan(&root.root_path, &action_plan, provider, true).unwrap();
    if nested {
        eprintln!("nested warm fixture placeholder created");
    }
    struct WarmHydrator(Vec<u8>);
    impl crate::runtime::Hydrator for WarmHydrator {
        fn hydrate(&self, _: &str, _: &str, _: &str) -> anyhow::Result<Vec<u8>> {
            Ok(self.0.clone())
        }
    }
    let registration = crate::runtime::SyncRootRegistration::new(
        "warm-fixture",
        "Warm Fixture",
        &root.root_path,
        uuid::Uuid::new_v4(),
        None,
    );
    let connection = crate::runtime::connect_sync_root(
        &registration,
        provider,
        Arc::new(crate::runtime::CfapiRuntime::from_action_plan(&action_plan)),
        Box::new(WarmHydrator(bytes.clone())),
        Arc::new(crate::runtime::DemoUploader),
    )
    .unwrap();
    if nested {
        eprintln!("nested warm fixture connected, reading");
    }
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    if nested {
        eprintln!("nested warm fixture hydrated");
    }
    drop(connection);
    let metadata = crate::cfapi_safe_wrap::open_read_attributes_file(&path).unwrap();
    assert!(
        crate::cfapi_safe_wrap::complete_on_disk_ranges(&metadata, bytes.len() as u64).unwrap()
    );
    assert!(
        crate::cfapi_safe_wrap::complete_validated_ranges(&metadata, bytes.len() as u64).unwrap()
    );
    drop(metadata);
    let work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        WorkStore::open_for_executor(root.root_path.with_extension("warm-work.sqlite")).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    seed(&work);
    let plan = deletion_plan(&root.root_path, provider);
    assert_eq!(plan.effects.len(), 1, "{plan:?}");
    let source = &plan.effects[0].source;
    assert_eq!(source.availability, ContentAvailability::Complete);
    assert!(source.in_sync);
    assert_eq!(source.modified_data_size, 0);
    assert!(source.on_disk_data_size >= source.logical_size);
    (root, work, plan, fingerprint)
}

#[test]
fn durable_warm_file_delete_verifies_resident_r1_and_reopens_without_echo() {
    let (root, work, plan, _) = warm_fixture("origin-verified-warm");
    assert_eq!(work.enqueue_remote_deletes(&plan).unwrap().len(), 1);
    let work = reopen(work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1
    );
    assert!(!root.root_path.join("cold").exists());
    let work = reopen(work);
    let mut monitor = SyncRootMonitor::from_store(
        "warm-origin",
        root.root_path.clone(),
        work.provider,
        Arc::new(crate::runtime::DemoUploader),
        work.store.clone(),
    )
    .unwrap();
    monitor.prepare_startup().unwrap();
    monitor.try_walk().unwrap();
    assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
    assert!(
        !work
            .store
            .path_observations::<PriorPath>(BASELINE_SCOPE)
            .unwrap()
            .contains_key("cold")
    );
}

#[test]
fn durable_warm_delete_recovery_requires_positive_receipt_after_verified_unlink() {
    for positive in [false, true] {
        let (root, work, plan, fingerprint) = warm_fixture("warm-receipt-recovery");
        work.enqueue_remote_deletes(&plan).unwrap();
        let lease = prepare(&work, &plan, false);
        let fetches = crate::namespace_fetches::NamespaceFetches::for_root(&root.root_path);
        let exclusion = fetches
            .exclude(plan.effects[0].source.physical_identity.1)
            .unwrap();
        let guard = crate::placeholder_metadata::NamespacePathGuard::open_for_delete(
            &root.root_path,
            &plan.effects[0].source,
        )
        .unwrap()
        .verify_warm_file(&root.root_path, &fingerprint)
        .unwrap();
        let fresh = guard.source_proof().clone();
        guard.delete_file().unwrap();
        if positive {
            work.store
                .checkpoint(
                    &lease,
                    &serde_json::to_value(PreparedDelete {
                        source: fresh,
                        deleted: true,
                    })
                    .unwrap(),
                )
                .unwrap();
        }
        drop(exclusion);
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        if positive {
            assert_eq!(
                work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
                1
            );
            assert!(!work.prior().contains_key("cold"));
        } else {
            assert_eq!(
                work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
                1
            );
            assert!(work.prior().contains_key("cold"));
            no_fence(&work);
        }
        let mut monitor = SyncRootMonitor::from_store(
            "warm-recovery",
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
fn native_warm_delete_pins_original_then_verifies_held_link() {
    for size in [8193, 262144] {
        let (root, _work, plan, fingerprint) =
            warm_fixture_size("warm-native-readable-capability", size);
        let fetches = crate::namespace_fetches::NamespaceFetches::for_root(&root.root_path);
        let _exclusion = fetches
            .exclude(plan.effects[0].source.physical_identity.1)
            .unwrap();
        let guard = crate::placeholder_metadata::NamespacePathGuard::open_for_delete(
            &root.root_path,
            &plan.effects[0].source,
        )
        .unwrap();
        assert_eq!(
            guard.source_in_sync_fingerprint().unwrap().as_deref(),
            Some(fingerprint.as_str())
        );
        let guard = guard
            .verify_warm_file(&root.root_path, &fingerprint)
            .unwrap();
        assert!(
            std::fs::OpenOptions::new()
                .write(true)
                .open(root.root_path.join("cold"))
                .is_err()
        );
        guard.delete_file().unwrap();
        assert!(!root.root_path.join("cold").exists());
    }
}

fn conflict_retains_warm(work: &CfapiWork, root: &std::path::Path) {
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    assert!(root.join("cold").exists());
    assert!(work.prior().contains_key("cold"));
    no_fence(work);
}

#[test]
fn durable_warm_delete_preserves_false_clean_same_size_bytes() {
    let (root, work, plan, _) = warm_fixture("warm-changed-bytes");
    work.enqueue_remote_deletes(&plan).unwrap();
    std::fs::write(root.root_path.join("cold"), vec![0x99; 262144]).unwrap();
    crate::cfapi::cf_set_in_sync_metadata_only(&root.root_path.join("cold")).unwrap();
    conflict_retains_warm(&work, &root.root_path);
    assert_eq!(
        std::fs::read(root.root_path.join("cold")).unwrap(),
        vec![0x99; 262144]
    );
}

#[test]
fn durable_warm_delete_requires_frozen_same_revision_baseline_not_remote_hash() {
    for missing in [false, true] {
        let (root, work, plan, fingerprint) = warm_fixture("warm-unproven-baseline");
        let path = root.root_path.join("cold");
        let mut identity = {
            let file = crate::cfapi_safe_wrap::open_read_attributes_file(&path).unwrap();
            crate::helpers::decode_placeholder_file_identity(
                crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
                    .unwrap()
                    .file_identity(),
            )
            .unwrap()
        };
        identity.remote_content_hash = Some(fingerprint);
        if missing {
            identity.in_sync_content_fingerprint = None;
        } else {
            identity.remote_content_fingerprint = Some("cfp-another-remote-revision".into());
        }
        crate::cfapi::cf_update_placeholder_file_identity_metadata_only(&path, &identity.encoded())
            .unwrap();
        crate::cfapi::cf_set_in_sync_metadata_only(&path).unwrap();
        work.enqueue_remote_deletes(&plan).unwrap();
        conflict_retains_warm(&work, &root.root_path);
    }
}

#[test]
fn native_warm_handoff_revalidates_sharing_moves_replacements_and_baseline_before_read() {
    use std::cell::{Cell, RefCell};
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::*;
    for change in ["move", "replace", "write", "share", "baseline"] {
        let (root, _work, plan, fingerprint) = warm_fixture("warm-handoff-change");
        let path = root.root_path.join("cold");
        let source = plan.effects[0].source.clone();
        let guard = crate::placeholder_metadata::NamespacePathGuard::open_for_delete(
            &root.root_path,
            &source,
        )
        .unwrap();
        let read = Cell::new(false);
        let held = RefCell::new(None);
        let outcome = guard.verify_warm_file_after_handoff(
            &root.root_path,
            &fingerprint,
            || match change {
                "move" => move_held_leaf(&root.root_path, &source, "moved"),
                "replace" => {
                    move_held_leaf(&root.root_path, &source, "moved");
                    std::fs::write(&path, b"user replacement").unwrap();
                }
                "write" => {
                    std::fs::write(&path, vec![0x77; 262144]).unwrap();
                    crate::cfapi::cf_set_in_sync_metadata_only(&path).unwrap();
                }
                "share" => {
                    *held.borrow_mut() = Some(
                        std::fs::OpenOptions::new()
                            .access_mode(FILE_READ_DATA)
                            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
                            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
                            .open(&path)
                            .unwrap(),
                    )
                }
                "baseline" => {
                    let mut identity = {
                        let file =
                            crate::cfapi_safe_wrap::open_read_attributes_file(&path).unwrap();
                        crate::helpers::decode_placeholder_file_identity(
                            crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
                                .unwrap()
                                .file_identity(),
                        )
                        .unwrap()
                    };
                    identity.in_sync_content_fingerprint =
                        Some("cfp-new-independent-baseline".into());
                    identity.remote_content_fingerprint =
                        identity.in_sync_content_fingerprint.clone();
                    crate::cfapi::cf_update_placeholder_file_identity_metadata_only(
                        &path,
                        &identity.encoded(),
                    )
                    .unwrap();
                    crate::cfapi::cf_set_in_sync_metadata_only(&path).unwrap();
                }
                _ => unreachable!(),
            },
            || read.set(true),
        );
        assert!(outcome.is_err(), "{change}");
        assert_eq!(read.get(), change == "write", "{change}");
        if change == "replace" {
            assert_eq!(std::fs::read(&path).unwrap(), b"user replacement");
        } else if change == "move" {
            assert!(root.root_path.join("moved").exists());
        } else {
            assert!(path.exists());
        }
    }
}

fn move_held_leaf(root: &std::path::Path, source: &PhysicalSourceProof, target: &str) {
    // Win32 MoveFileEx may need a parent write-open excluded by our held
    // ancestry. Native same-parent rename is a real concurrent operation that
    // remains possible while only the metadata identity pin protects the leaf.
    let mut mover =
        crate::placeholder_metadata::NamespacePathGuard::open_for_move(root, source, Some(target))
            .unwrap();
    mover.rename_same_parent(target).unwrap();
}

pub(in crate::monitor::work) fn connect_counting(
    root: &std::path::Path,
    provider: uuid::Uuid,
) -> (
    crate::runtime::SyncRootConnection,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    struct Counter(Arc<std::sync::atomic::AtomicUsize>);
    impl crate::runtime::Hydrator for Counter {
        fn hydrate(&self, _: &str, _: &str, _: &str) -> anyhow::Result<Vec<u8>> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(vec![0x5a; 262144])
        }
    }
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let registration = crate::runtime::SyncRootRegistration::new(
        "warm-no-recall",
        "Warm No Recall",
        root,
        uuid::Uuid::new_v4(),
        None,
    );
    let connection = crate::runtime::connect_sync_root(
        &registration,
        provider,
        Arc::new(crate::runtime::CfapiRuntime::from_action_plan(
            &CfapiActionPlan { actions: vec![] },
        )),
        Box::new(Counter(calls.clone())),
        Arc::new(crate::runtime::DemoUploader),
    )
    .unwrap();
    (connection, calls)
}

#[test]
fn native_warm_handoff_cold_replacement_never_fetches_or_grows_residency() {
    use std::cell::Cell;
    let (root, work, plan, fingerprint) = warm_fixture("warm-cold-replacement");
    create_clean_provider_placeholder(
        &root.root_path,
        work.provider,
        "incoming",
        "r2",
        "new-object",
        1,
    );
    let incoming_path = root.root_path.join("incoming");
    let mut identity = {
        let file = crate::cfapi_safe_wrap::open_read_attributes_file(&incoming_path).unwrap();
        crate::helpers::decode_placeholder_file_identity(
            crate::cfapi::cf_get_placeholder_standard_info_with_identity(&file)
                .unwrap()
                .file_identity(),
        )
        .unwrap()
    };
    identity.path = "cold".into();
    crate::cfapi::cf_update_placeholder_file_identity_metadata_only(
        &incoming_path,
        &identity.encoded(),
    )
    .unwrap();
    let incoming = PhysicalSourceProof::capture(&root.root_path, "incoming")
        .unwrap()
        .unwrap();
    assert_eq!(incoming.on_disk_data_size, 0);
    let (_connection, calls) = connect_counting(&root.root_path, work.provider);
    let fetches = crate::namespace_fetches::NamespaceFetches::for_root(&root.root_path);
    let _exclusion = fetches
        .exclude(plan.effects[0].source.physical_identity.1)
        .unwrap();
    let guard = crate::placeholder_metadata::NamespacePathGuard::open_for_delete(
        &root.root_path,
        &plan.effects[0].source,
    )
    .unwrap();
    let read = Cell::new(false);
    let outcome = guard.verify_warm_file_after_handoff(
        &root.root_path,
        &fingerprint,
        || {
            move_held_leaf(&root.root_path, &plan.effects[0].source, "moved");
            move_held_leaf(&root.root_path, &incoming, "cold");
            crate::cfapi::cf_set_in_sync_metadata_only(&root.root_path.join("cold")).unwrap();
        },
        || read.set(true),
    );
    assert!(matches!(
        outcome,
        Err(crate::placeholder_metadata::NamespacePathError::Conflict(_))
    ));
    assert!(!read.get());
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    let replacement = PhysicalSourceProof::capture(&root.root_path, "cold")
        .unwrap()
        .unwrap();
    assert_eq!(replacement.on_disk_data_size, 0);
    assert_eq!(replacement.physical_identity, incoming.physical_identity);
    assert!(root.root_path.join("moved").exists());
}

#[test]
fn durable_warm_delete_preserves_partial_and_dirty_without_fetching_missing_ranges() {
    for partial in [false, true] {
        let (root, work, plan, _) = warm_fixture("warm-dirty-partial");
        work.enqueue_remote_deletes(&plan).unwrap();
        let (_connection, calls) = connect_counting(&root.root_path, work.provider);
        if partial {
            crate::cfapi::cf_dehydrate_placeholder_with_oplock(
                &root.root_path.join("cold"),
                "cold",
            )
            .unwrap();
            // Explicit hydration requests only one owned R1 page; ordinary reads
            // may legitimately request full-file read-ahead instead.
            crate::cfapi_safe_wrap::hydrate_fixture_range(&root.root_path.join("cold"), 0, 4096)
                .unwrap();
        } else {
            crate::cfapi::cf_set_not_in_sync_metadata_only(&root.root_path.join("cold")).unwrap();
        }
        let before = PhysicalSourceProof::capture(&root.root_path, "cold")
            .unwrap()
            .unwrap();
        if partial {
            assert!(
                before.on_disk_data_size > 0 && before.on_disk_data_size < before.logical_size,
                "{before:?} setup fetches={}",
                calls.load(std::sync::atomic::Ordering::SeqCst)
            );
        }
        let fetches = crate::namespace_fetches::NamespaceFetches::for_root(&root.root_path);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            if let Some(idle) = fetches.exclude(before.physical_identity.1) {
                drop(idle);
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "fixture hydration did not finalize"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        calls.store(0, std::sync::atomic::Ordering::SeqCst);
        conflict_retains_warm(&work, &root.root_path);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(
            PhysicalSourceProof::capture(&root.root_path, "cold")
                .unwrap()
                .unwrap()
                .on_disk_data_size,
            before.on_disk_data_size
        );
    }
}

#[test]
fn actual_warm_delete_does_not_block_an_unrelated_receipted_upload() {
    struct Upload;
    impl Uploader for Upload {
        fn upload_reader(
            &self,
            _: &str,
            _: &mut dyn std::io::Read,
            _: u64,
        ) -> Result<crate::runtime::UploadReceipt> {
            Ok(crate::runtime::UploadReceipt {
                object_id: Some("object-unrelated".into()),
                remote_version: Some("r1".into()),
                in_sync_content_fingerprint: None,
            })
        }
    }
    for independent_change in [false, true] {
        let (root, work, plan, _) = warm_fixture_size("warm-drain-unrelated-writer", 8193);
        work.enqueue_remote_deletes(&plan).unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        crate::placeholder_metadata::NamespacePathGuard::before_warm_read_once(
            &root.root_path,
            "cold",
            move || {
                entered_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(20)).unwrap();
            },
        );
        let worker = work.clone();
        let drain = std::thread::spawn(move || worker.drain_remote_namespace());
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let uploader = JournaledUploader {
            work: work.clone(),
            inner: Arc::new(Upload),
        };
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let upload = std::thread::spawn(move || {
            let result =
                uploader.upload_reader_for_object("unrelated", None, None, &mut &b"x"[..], 1);
            done_tx.send(result.is_ok()).unwrap();
            result
        });
        let completed = done_rx.recv_timeout(Duration::from_secs(2));
        let newer = PriorPath {
            is_dir: false,
            object_id: Some("independent-source".into()),
            revision: Some("r2".into()),
        };
        if independent_change {
            WorkStore::open(work.store.path())
                .unwrap()
                .observe_paths(BASELINE_SCOPE, &[("cold".into(), newer.clone())], &[])
                .unwrap();
        }
        release_tx.send(()).unwrap();
        drain.join().unwrap().unwrap();
        upload.join().unwrap().unwrap();
        assert_eq!(
            completed,
            Ok(true),
            "unrelated real uploader must publish before the paused source hash resumes"
        );
        assert_eq!(
            work.prior()["unrelated"].object_id.as_deref(),
            Some("object-unrelated")
        );
        assert_eq!(
            work.store
                .path_observations::<PriorPath>(BASELINE_SCOPE)
                .unwrap()["unrelated"],
            work.prior()["unrelated"]
        );
        assert!(!root.root_path.join("cold").exists());
        if independent_change {
            assert_eq!(work.prior()["cold"], newer);
            assert_eq!(
                work.store
                    .path_observations::<PriorPath>(BASELINE_SCOPE)
                    .unwrap()["cold"],
                newer
            );
            assert_eq!(
                work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
                1
            );
            no_fence(&work);
        }
    }
}
