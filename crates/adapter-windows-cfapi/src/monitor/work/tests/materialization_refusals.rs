use super::*;

fn run(work: &CfapiWork, actions: Vec<CfapiAction>) -> WorkResult {
    work.apply_materialization(&Materialization {
        actions,
        availability: ContentAvailability::MetadataOnly,
    })
    .unwrap()
}

#[test]
fn permanent_materialization_refusals_conflict_and_preserve_healthy_siblings() {
    let (sync_root, provider) =
        super::super::super::tests::registered_monitor_test_sync_root("permanent-refusals");
    let work = CfapiWork::new(
        sync_root.root_path.clone(),
        provider,
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let mut missing_id = file("missing.txt");
    if let CfapiAction::EnsurePlaceholder { object_id, .. } = &mut missing_id {
        *object_id = None;
    }
    let mut duplicate = file("duplicate.txt");
    if let CfapiAction::EnsurePlaceholder { object_id, .. } = &mut duplicate {
        *object_id = Some("object-first.txt".into());
    }
    let result = run(
        &work,
        vec![
            missing_id,
            file("first.txt"),
            duplicate,
            file("healthy.txt"),
            CfapiAction::EnsureDirectory {
                path: "incomplete".into(),
                object_id: Some("directory-id".into()),
                remote_version: None,
            },
        ],
    );
    let WorkResult::Conflict(reason) = result else {
        panic!("expected permanent conflict, got {result:?}");
    };
    let conflicts: Vec<serde_json::Value> = serde_json::from_str(&reason).unwrap();
    let paths = conflicts
        .iter()
        .map(|entry| entry["path"].as_str().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        paths,
        BTreeSet::from(["missing.txt", "first.txt", "duplicate.txt", "incomplete"])
    );
    assert!(work.root.join("healthy.txt").exists());
    assert!(work.prior().contains_key("healthy.txt"));
    for path in paths {
        assert!(
            !work.root.join(path).exists(),
            "refused path {path} was created"
        );
    }
}

#[test]
fn duplicate_observed_identity_and_cold_conflict_stop_retrying() {
    let (sync_root, provider) =
        super::super::super::tests::registered_monitor_test_sync_root("cold-refusal");
    crate::runtime::apply_action_plan(
        &sync_root.root_path,
        &CfapiActionPlan {
            actions: vec![file("old.txt"), file("cold.txt")],
        },
        provider,
        true,
    )
    .unwrap();
    let work = CfapiWork::new(
        sync_root.root_path.clone(),
        provider,
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let mut duplicate = file("new.txt");
    if let CfapiAction::EnsurePlaceholder { object_id, .. } = &mut duplicate {
        *object_id = Some("object-old.txt".into());
    }
    let cold: CfapiAction = serde_json::from_value(serde_json::json!({
        "MarkConflict": {
            "path": "cold.txt", "object_id": "object-cold.txt", "remote_version": "r2",
            "remote_content_hash": "changed", "local_content_hash": "local"
        }
    }))
    .unwrap();
    let result = run(&work, vec![duplicate, cold, file("healthy.txt")]);
    assert!(matches!(result, WorkResult::Conflict(_)), "{result:?}");
    assert!(!work.root.join("new.txt").exists());
    let entry = snapshot_entry(&work.root, "cold.txt", &work.root.join("cold.txt"), false);
    assert_eq!(entry.placeholder_revision.as_deref(), Some("r1"));
    assert_eq!(entry.placeholder_state.unwrap().on_disk_data_size, 0);
    assert!(work.prior().contains_key("healthy.txt"));
}

#[test]
fn empty_placeholder_can_receive_conflict_metadata_without_hydration() {
    let (sync_root, provider) =
        super::super::super::tests::registered_monitor_test_sync_root("empty-conflict-metadata");
    let mut empty = file("empty.txt");
    if let CfapiAction::EnsurePlaceholder { remote_size, .. } = &mut empty {
        *remote_size = Some(0);
    }
    crate::runtime::apply_action_plan(
        &sync_root.root_path,
        &CfapiActionPlan {
            actions: vec![empty],
        },
        provider,
        true,
    )
    .unwrap();
    let work = CfapiWork::new(
        sync_root.root_path.clone(),
        provider,
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let conflict = CfapiAction::MarkConflict {
        object_id: Some("object-empty.txt".into()),
        path: "empty.txt".into(),
        local_version: Some("r1".into()),
        remote_version: Some("r2".into()),
        remote_content_hash: Some("changed".into()),
        remote_size: Some(0),
        remote_content_fingerprint: None,
        remote_modified_at_unix: None,
        remote_media: None,
    };
    let result = run(&work, vec![conflict]);
    assert!(matches!(result, WorkResult::Complete), "{result:?}");
    let entry = snapshot_entry(&work.root, "empty.txt", &work.root.join("empty.txt"), false);
    assert_eq!(entry.placeholder_revision.as_deref(), Some("r2"));
    assert_eq!(
        std::fs::metadata(work.root.join("empty.txt"))
            .unwrap()
            .len(),
        0
    );
    assert_eq!(entry.placeholder_state.unwrap().on_disk_data_size, 0);
}

#[test]
fn observed_object_disappearance_waits_without_recreating_it() {
    let (sync_root, provider) =
        super::super::super::tests::registered_monitor_test_sync_root("observed-disappearance");
    let work = CfapiWork::new(
        sync_root.root_path.clone(),
        provider,
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    *work.inventory.lock().unwrap() = BTreeMap::from([(
        "object-gone.txt".into(),
        BTreeSet::from(["gone.txt".into()]),
    )]);
    let result = run(&work, vec![file("gone.txt"), file("healthy.txt")]);
    assert!(matches!(result, WorkResult::Retry(_)), "{result:?}");
    assert!(!work.root.join("gone.txt").exists());
    assert!(work.prior().contains_key("healthy.txt"));
}

#[test]
fn transient_batch_failure_cannot_split_ambiguous_identity_into_creates() {
    let (sync_root, provider) =
        super::super::super::tests::registered_monitor_test_sync_root("refusal-partial-failure");
    let work = CfapiWork::new(
        sync_root.root_path.clone(),
        provider,
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    std::fs::write(work.root.join("blocked-parent"), b"local file").unwrap();
    let mut duplicate = file("duplicate.txt");
    if let CfapiAction::EnsurePlaceholder { object_id, .. } = &mut duplicate {
        *object_id = Some("object-first.txt".into());
    }
    let result = run(
        &work,
        vec![
            file("first.txt"),
            duplicate,
            file("blocked-parent/child.txt"),
            file("healthy.txt"),
        ],
    );
    assert!(matches!(result, WorkResult::Retry(_)), "{result:?}");
    assert!(!work.root.join("first.txt").exists());
    assert!(!work.root.join("duplicate.txt").exists());
    assert!(work.prior().contains_key("healthy.txt"));
    assert_eq!(
        std::fs::read(work.root.join("blocked-parent")).unwrap(),
        b"local file"
    );
}

#[test]
fn matching_revision_does_not_acknowledge_failed_metadata_refresh() {
    let (sync_root, provider) =
        super::super::super::tests::registered_monitor_test_sync_root("metadata-refresh-retry");
    crate::runtime::apply_action_plan(
        &sync_root.root_path,
        &CfapiActionPlan {
            actions: vec![file("same-revision.txt")],
        },
        provider,
        true,
    )
    .unwrap();
    let work = CfapiWork::new(
        sync_root.root_path.clone(),
        provider,
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let mut action = file("same-revision.txt");
    if let CfapiAction::EnsurePlaceholder {
        remote_content_hash,
        ..
    } = &mut action
    {
        // Exceeds CFAPI's identity limit, producing a real metadata API error
        // while the already-applied object ID and revision still match.
        *remote_content_hash = "x".repeat(32_768);
    }
    let result = run(&work, vec![action.clone(), file("healthy.txt")]);
    assert!(matches!(result, WorkResult::Retry(_)), "{result:?}");
    assert!(work.prior().contains_key("healthy.txt"));
    assert!(!work.prior().contains_key("same-revision.txt"));
    assert!(matches!(
        run(&work, vec![file("same-revision.txt")]),
        WorkResult::Complete
    ));
}

#[test]
fn completed_move_is_not_conflicted_by_pre_move_inventory() {
    let (sync_root, provider) =
        super::super::super::tests::registered_monitor_test_sync_root("pre-move-inventory");
    crate::runtime::apply_action_plan(
        &sync_root.root_path,
        &CfapiActionPlan {
            actions: vec![file("old.txt")],
        },
        provider,
        true,
    )
    .unwrap();
    let work = CfapiWork::new(
        sync_root.root_path.clone(),
        provider,
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    std::fs::rename(work.root.join("old.txt"), work.root.join("new.txt")).unwrap();
    crate::placeholder_metadata::record_uploaded_object_state(
        &work.root,
        "new.txt",
        provider,
        "object-old.txt",
        "r1",
        None,
    )
    .unwrap();
    let mut moved = file("new.txt");
    if let CfapiAction::EnsurePlaceholder { object_id, .. } = &mut moved {
        *object_id = Some("object-old.txt".into());
    }
    assert!(matches!(run(&work, vec![moved]), WorkResult::Complete));
}

#[test]
fn stale_inventory_rechecks_replaced_and_unreadable_old_bindings() {
    for replacement in ["ordinary", "other-object", "malformed"] {
        let (sync_root, provider) =
            super::super::super::tests::registered_monitor_test_sync_root("replaced-old-path");
        crate::runtime::apply_action_plan(
            &sync_root.root_path,
            &CfapiActionPlan {
                actions: vec![file("old.txt")],
            },
            provider,
            true,
        )
        .unwrap();
        let work = CfapiWork::new(
            sync_root.root_path.clone(),
            provider,
            WorkStore::open(":memory:").unwrap(),
            RemoteAppliedTracker::default(),
        )
        .unwrap();
        std::fs::rename(work.root.join("old.txt"), work.root.join("new.txt")).unwrap();
        crate::placeholder_metadata::record_uploaded_object_state(
            &work.root,
            "new.txt",
            provider,
            "object-old.txt",
            "r1",
            None,
        )
        .unwrap();
        if replacement == "ordinary" {
            std::fs::write(work.root.join("old.txt"), b"user replacement").unwrap();
        } else {
            let mut replacement_action = file("old.txt");
            if let CfapiAction::EnsurePlaceholder { object_id, .. } = &mut replacement_action {
                *object_id = Some("replacement-object".into());
            }
            crate::runtime::apply_action_plan(
                &work.root,
                &CfapiActionPlan {
                    actions: vec![replacement_action],
                },
                provider,
                true,
            )
            .unwrap();
            if replacement == "malformed" {
                crate::cfapi::cf_update_placeholder_file_identity_metadata_only(
                    &work.root.join("old.txt"),
                    &[0xff, 0xfe],
                )
                .unwrap();
            }
        }
        let mut moved = file("new.txt");
        if let CfapiAction::EnsurePlaceholder { object_id, .. } = &mut moved {
            *object_id = Some("object-old.txt".into());
        }
        let result = run(&work, vec![moved, file("healthy.txt")]);
        if replacement == "malformed" {
            assert!(matches!(result, WorkResult::Retry(_)), "{result:?}");
        } else {
            assert!(matches!(result, WorkResult::Complete), "{result:?}");
            assert!(work.prior().contains_key("new.txt"));
        }
        assert!(work.prior().contains_key("healthy.txt"));
        assert!(work.root.join("old.txt").exists());
    }
}
