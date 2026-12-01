use super::*;

fn empty_directory_fixture(
    name: &str,
) -> (
    crate::placeholder_metadata::tests::RegisteredTestSyncRoot,
    CfapiWork,
    NamespacePlan,
) {
    let (root, provider) = registered_test_sync_root(name);
    crate::runtime::apply_action_plan(
        &root.root_path,
        &CfapiActionPlan {
            actions: vec![CfapiAction::EnsureDirectory {
                path: "empty".into(),
                object_id: Some("object-empty".into()),
                remote_version: Some("r1".into()),
            }],
        },
        provider,
        true,
    )
    .unwrap();
    crate::cfapi::cf_set_in_sync_metadata_only(&root.root_path.join("empty")).unwrap();
    let work = CfapiWork::new(
        root.root_path.clone(),
        provider,
        WorkStore::open_for_executor(root.root_path.with_extension("empty-work.sqlite")).unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    work.persist_prior(
        &HashMap::new(),
        &HashMap::from([(
            "empty".into(),
            PriorPath {
                is_dir: true,
                object_id: Some("object-empty".into()),
                revision: Some("r1".into()),
            },
        )]),
    )
    .unwrap();
    let plan = plan_namespace(
        &SourceInventory::scan(&root.root_path).unwrap(),
        &[NamespaceRequest {
            object_id: "object-empty".into(),
            source_revision: "r1".into(),
            resolution: RemoteObjectResolution::Tombstone(ResolvedRemoteTombstone {
                predecessor_revision: Some("r1".into()),
            }),
        }],
        provider,
        &NamespaceProtection::default(),
    );
    assert_eq!(plan.effects.len(), 1, "{plan:?}");
    assert_eq!(
        plan.effects[0].kind,
        NamespaceEffectKind::RemoveEmptyDirectory
    );
    assert!(plan.effects[0].depends_on.is_empty());
    (root, work, plan)
}

#[test]
fn durable_empty_directory_delete_finishes_without_snapshot_and_does_not_echo() {
    let (root, work, plan) = empty_directory_fixture("origin-empty-directory");
    assert_eq!(work.enqueue_remote_deletes(&plan).unwrap().len(), 1);
    let work = reopen(work);
    work.drain_remote_namespace().unwrap();
    assert!(!root.root_path.join("empty").exists());
    assert!(!work.prior().contains_key("empty"));
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1
    );
    let work = reopen(work);
    let mut monitor = SyncRootMonitor::from_store(
        "empty-origin",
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
            .contains_key("empty")
    );
    assert_eq!(
        work.store
            .path_observations::<RevisionFence>(FENCE_SCOPE)
            .unwrap()
            .len(),
        1
    );
}

fn enqueue(work: &CfapiWork, plan: &NamespacePlan) {
    assert_eq!(work.enqueue_remote_deletes(plan).unwrap().len(), 1);
}

fn conflicted(work: &CfapiWork) {
    let status = work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap();
    assert_eq!(status.conflicts, 1);
    assert_eq!(status.running, 0);
    assert_eq!(status.completed, 0);
    assert!(work.prior().contains_key("empty"));
    no_fence(work);
}

fn unlink(root: &std::path::Path, plan: &NamespacePlan) {
    crate::placeholder_metadata::NamespacePathGuard::open_for_empty_directory_delete(
        root,
        &plan.effects[0].source,
    )
    .unwrap()
    .delete_empty_directory()
    .unwrap();
}

#[test]
fn durable_empty_directory_delete_never_recurses_into_late_ordinary_or_cold_children() {
    for cold in [false, true] {
        let (root, work, plan) = empty_directory_fixture("origin-directory-late-child");
        enqueue(&work, &plan);
        if cold {
            create_clean_provider_placeholder(
                &root.root_path,
                work.provider,
                "empty/child",
                "r1",
                "hash",
                1,
            );
        } else {
            std::fs::write(root.root_path.join("empty/child"), b"local bytes").unwrap();
        }
        // Even a stale/explicit InSync flag must not stand in for emptiness.
        crate::cfapi::cf_set_in_sync_metadata_only(&root.root_path.join("empty")).unwrap();
        work.drain_remote_namespace().unwrap();
        conflicted(&work);
        assert!(root.root_path.join("empty/child").exists());
        if cold {
            assert_eq!(
                PhysicalSourceProof::capture(&root.root_path, "empty/child")
                    .unwrap()
                    .unwrap()
                    .on_disk_data_size,
                0
            );
        } else {
            assert_eq!(
                std::fs::read(root.root_path.join("empty/child")).unwrap(),
                b"local bytes"
            );
        }
    }
}

#[test]
fn durable_empty_directory_delete_missing_source_requires_positive_receipt_on_recovery() {
    for phase in [None, Some(false), Some(true)] {
        let (root, work, plan) = empty_directory_fixture("origin-directory-missing");
        enqueue(&work, &plan);
        if let Some(deleted) = phase {
            prepare(&work, &plan, deleted);
        }
        unlink(&root.root_path, &plan);
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        if phase == Some(true) {
            assert_eq!(
                work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
                1
            );
            assert!(!work.prior().contains_key("empty"));
        } else {
            conflicted(&work);
        }
    }
}

#[test]
fn durable_empty_directory_delete_receipts_preserve_reappearance_moves_and_identity_aliases() {
    for positive in [false, true] {
        for counterevidence in [
            "present",
            "moved",
            "case",
            "replacement",
            "file",
            "same-object",
        ] {
            if !positive && counterevidence == "present" {
                continue; // Prepared + unchanged present source can execute normally.
            }
            let (root, work, plan) = empty_directory_fixture("origin-directory-counterevidence");
            enqueue(&work, &plan);
            prepare(&work, &plan, positive);
            match counterevidence {
                "present" => {}
                "moved" => {
                    std::fs::rename(root.root_path.join("empty"), root.root_path.join("moved"))
                        .unwrap()
                }
                "case" => {
                    std::fs::rename(root.root_path.join("empty"), root.root_path.join("EMPTY"))
                        .unwrap()
                }
                "replacement" => {
                    std::fs::rename(
                        root.root_path.join("empty"),
                        root.root_path.join("original"),
                    )
                    .unwrap();
                    std::fs::create_dir(root.root_path.join("empty")).unwrap();
                    std::fs::write(root.root_path.join("empty/user"), b"retain replacement")
                        .unwrap();
                }
                "same-object" => {
                    unlink(&root.root_path, &plan);
                    crate::runtime::apply_action_plan(
                        &root.root_path,
                        &CfapiActionPlan {
                            actions: vec![CfapiAction::EnsureDirectory {
                                path: "alias".into(),
                                object_id: Some("object-empty".into()),
                                remote_version: Some("r1".into()),
                            }],
                        },
                        work.provider,
                        true,
                    )
                    .unwrap();
                }
                "file" => {
                    std::fs::rename(
                        root.root_path.join("empty"),
                        root.root_path.join("original"),
                    )
                    .unwrap();
                    create_clean_provider_placeholder(
                        &root.root_path,
                        work.provider,
                        "empty",
                        "r2",
                        "replacement",
                        1,
                    );
                }
                _ => unreachable!(),
            }
            let work = reopen(work);
            work.drain_remote_namespace().unwrap();
            conflicted(&work);
            let expected = match counterevidence {
                "moved" => "moved",
                "same-object" => "alias",
                _ => "empty",
            };
            assert!(
                root.root_path.join(expected).exists(),
                "{counterevidence} receipt={positive}"
            );
            if counterevidence == "replacement" {
                assert_eq!(
                    std::fs::read(root.root_path.join("empty/user")).unwrap(),
                    b"retain replacement"
                );
            }
            if counterevidence == "file" {
                assert_eq!(
                    PhysicalSourceProof::capture(&root.root_path, "empty")
                        .unwrap()
                        .unwrap()
                        .on_disk_data_size,
                    0
                );
            }
        }
    }
}

#[test]
fn durable_empty_directory_delete_sharing_retry_is_independent_of_remote_snapshots() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::*;
    let (root, work, plan) = empty_directory_fixture("origin-directory-sharing");
    enqueue(&work, &plan);
    let deny_delete = std::fs::OpenOptions::new()
        .access_mode(FILE_LIST_DIRECTORY)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(root.root_path.join("empty"))
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
        1
    );
    assert!(root.root_path.join("empty").exists());
    no_fence(&work);
    drop(deny_delete);
    make_retry_due(&work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1
    );
    assert!(!root.root_path.join("empty").exists());
}

#[test]
fn durable_empty_directory_delete_retains_independent_observation_after_effect() {
    let (root, work, plan) = empty_directory_fixture("origin-directory-newer-baseline");
    enqueue(&work, &plan);
    let newer = PriorPath {
        is_dir: true,
        object_id: Some("independent".into()),
        revision: Some("r9".into()),
    };
    let control = WorkStore::open(work.store.path()).unwrap();
    let lease = work
        .store
        .claim_next(REMOTE_NAMESPACE_SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    let protection = work.journal_protection().unwrap();
    let fetches = crate::namespace_fetches::NamespaceFetches::for_root(&root.root_path);
    let exclusion = fetches
        .exclude(plan.effects[0].source.physical_identity.1)
        .unwrap();
    let baseline = work.baseline.lock().unwrap();
    let recovery = std::cell::OnceCell::new();
    let (result, publication) = work
        .store
        .execute_with_observations(&lease, || {
            let changes = work
                .apply_remote_delete(&lease, &baseline, &recovery, true, &protection, &mut None)
                .unwrap();
            assert!(!root.root_path.join("empty").exists());
            control
                .observe_paths(BASELINE_SCOPE, &[("empty".into(), newer.clone())], &[])
                .unwrap();
            (WorkResult::Complete, changes)
        })
        .unwrap();
    assert!(matches!(result, WorkResult::Complete));
    assert!(matches!(
        publication,
        sync_agent_core::sync_work::PublicationOutcome::ObservationChanged { .. }
    ));
    drop(baseline);
    drop(exclusion);
    no_fence(&work);
    let work = reopen(work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
        1
    );
    assert_eq!(work.prior().get("empty"), Some(&newer));
    no_fence(&work);
    let mut monitor = SyncRootMonitor::from_store(
        "empty-origin",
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
            .get("empty"),
        Some(&newer)
    );
    assert!(work.store.work(LOCAL_SCOPE).unwrap().is_empty());
}

#[test]
fn durable_empty_directory_delete_does_not_treat_semantic_dependencies_as_executable_keys() {
    let (_root, work, mut plan) = empty_directory_fixture("origin-directory-dependencies");
    plan.effects[0]
        .depends_on
        .push("untranslated-semantic-child".into());
    let report = work
        .issue_namespace(
            &plan,
            &sync_core::SyncSnapshot {
                local: vec![],
                remote: vec![],
            },
        )
        .unwrap();
    assert_eq!(report.deferred.len(), 1);
    assert!(report.inserted.is_empty());
    assert!(
        work.store
            .all_work(REMOTE_NAMESPACE_SCOPE)
            .unwrap()
            .is_empty()
    );
    assert!(work.prior().contains_key("empty"));
    no_fence(&work);
}

#[test]
fn durable_empty_directory_delete_preserves_unproven_dirty_empty_source() {
    let (root, work, plan) = empty_directory_fixture("origin-directory-dirty-empty");
    enqueue(&work, &plan);
    crate::cfapi::cf_set_not_in_sync_metadata_only(&root.root_path.join("empty")).unwrap();
    work.drain_remote_namespace().unwrap();
    conflicted(&work);
    assert!(root.root_path.join("empty").exists());
    assert!(
        std::fs::read_dir(root.root_path.join("empty"))
            .unwrap()
            .next()
            .is_none()
    );
}

#[test]
fn durable_empty_directory_delete_never_follows_replacement_junctions() {
    struct RemoveLink(std::path::PathBuf);
    impl Drop for RemoveLink {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir(&self.0);
        }
    }
    for positive in [false, true] {
        let (root, work, plan) = empty_directory_fixture("origin-directory-junction");
        enqueue(&work, &plan);
        prepare(&work, &plan, positive);
        std::fs::rename(
            root.root_path.join("empty"),
            root.root_path.join("original"),
        )
        .unwrap();
        std::fs::create_dir(root.root_path.join("redirected")).unwrap();
        std::fs::write(root.root_path.join("redirected/local"), b"retain target").unwrap();
        let link = root.root_path.join("empty");
        let output = std::process::Command::new("cmd")
            .args(["/c", "mklink", "/J"])
            .arg(&link)
            .arg(root.root_path.join("redirected"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let _link = RemoveLink(link.clone());
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        conflicted(&work);
        assert!(std::fs::symlink_metadata(&link).is_ok());
        assert!(root.root_path.join("original").exists());
        assert_eq!(
            std::fs::read(root.root_path.join("redirected/local")).unwrap(),
            b"retain target"
        );
    }
}
