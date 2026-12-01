use super::*;
use crate::sync_work::PlannedWork;

fn unsupported(f: &Fixture, path: &str, state: Option<WorkResult>) -> PlannedWork {
    let job = PlannedWork::new(
        format!("1:{path}"),
        path,
        serde_json::json!({"future_operation":true,"path":path,"resolution":"KeepLocal"}),
    );
    f.journal
        .enqueue_once(SCOPE, std::slice::from_ref(&job))
        .unwrap();
    if let Some(state) = state {
        let lease = f
            .journal
            .claim_key(SCOPE, &job.key, now_ms(), 120_000)
            .unwrap()
            .unwrap();
        f.journal
            .checkpoint(&lease, &serde_json::json!({"accepted":"opaque-receipt"}))
            .unwrap();
        f.journal.finish(&lease, state, now_ms()).unwrap();
    }
    job
}

fn healthy() -> sync_core::NamespaceEntry {
    sync_core::NamespaceEntry::file("healthy", "r1", "fingerprint-healthy")
}

#[test]
fn malformed_lease_is_quarantined_and_disjoint_sibling_finishes() {
    let mut f = Fixture::new();
    let job = unsupported(&f, "bad", None);
    let result = f.apply(vec![healthy()], &["healthy".into()]);
    assert!(
        result.is_ok(),
        "unsupported row aborted the provider: {result:?}"
    );
    assert!(f.backend.local_entries.contains_key("healthy"));
    assert_eq!(f.journal.status(SCOPE).unwrap().running, 0);
    let conflict = f.journal.conflict_detail(SCOPE, &job.key).unwrap().unwrap();
    assert_eq!(conflict.work, job);
    assert!(f.state.load_conflict("bad").unwrap().is_some());
}

#[test]
fn selected_unsupported_contracts_keep_payload_progress_and_resource_reservations() {
    for result in [
        None,
        Some(WorkResult::Conflict("older schema".into())),
        Some(WorkResult::Complete),
    ] {
        let mut f = Fixture::new();
        f.synced_file("blocked");
        let had_progress = result.is_some();
        let job = unsupported(&f, "blocked", result);
        let result = f.apply(
            vec![
                healthy(),
                sync_core::NamespaceEntry::file("blocked", "r2", "changed"),
            ],
            &["blocked".into(), "healthy".into()],
        );
        assert!(
            result.is_ok(),
            "selected unsupported history aborted scheduling: {result:?}"
        );
        assert!(f.backend.local_entries.contains_key("healthy"));
        assert_eq!(f.backend.local_entries["blocked"].modified_unix_ms, 1);
        assert_eq!(
            f.journal
                .all_work(SCOPE)
                .unwrap()
                .into_iter()
                .find(|row| row.key == job.key),
            Some(job.clone())
        );
        assert!(
            materialization::blocked_local_paths(&f.journal)
                .unwrap()
                .contains("blocked")
        );
        assert!(f.state.load_conflict("blocked").unwrap().is_some());
        if had_progress {
            let progress: String = rusqlite::Connection::open(f.journal.path())
                .unwrap()
                .query_row(
                    "SELECT progress FROM sync_work WHERE scope=?1 AND key=?2",
                    rusqlite::params![SCOPE, job.key],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&progress).unwrap(),
                serde_json::json!({"accepted":"opaque-receipt"})
            );
        }
    }
}

#[test]
fn unknown_descendant_prevents_parent_only_recursive_removal() {
    let mut f = Fixture::new();
    let parent = "tree%_[x]";
    let child = format!("{parent}/child");
    f.synced_file(&child);
    f.backend.local_entries.insert(
        parent.into(),
        LocalEntryState {
            kind: LocalEntryKind::Directory,
            size_bytes: 0,
            modified_unix_ms: 1,
        },
    );
    f.state
        .upsert_baseline_entry(parent, &f.backend.local_entries[parent])
        .unwrap();
    f.index.directories.insert(parent.into());
    let job = unsupported(
        &f,
        &child,
        Some(WorkResult::Conflict("future child contract".into())),
    );
    let result = f.apply(vec![healthy()], &[parent.into(), "healthy".into()]);
    assert!(result.is_ok(), "{result:?}");
    assert!(
        f.backend.local_entries.contains_key(&child),
        "recursive parent apply crossed unknown child intent"
    );
    assert!(f.backend.local_entries.contains_key("healthy"));
    assert_eq!(
        f.journal
            .conflict_detail(SCOPE, &job.key)
            .unwrap()
            .unwrap()
            .work,
        job
    );
}

#[test]
fn malformed_resolution_fields_are_never_a_reviewed_startup_choice() {
    let f = Fixture::new();
    unsupported(&f, "victim", None);
    assert!(
        !materialization::resolution_paths(&f.journal)
            .unwrap()
            .contains("victim")
    );
}

#[test]
fn one_shot_reports_unsupported_completed_contract_after_processing_siblings() {
    let mut f = Fixture::new();
    unsupported(&f, "blocked", Some(WorkResult::Complete));
    f.options.run_once = true;
    let result = f.apply(
        vec![
            healthy(),
            sync_core::NamespaceEntry::file("blocked", "r2", "changed"),
        ],
        &["blocked".into(), "healthy".into()],
    );
    assert!(
        result.is_err(),
        "one-shot incorrectly reported complete synchronization"
    );
    assert!(
        f.backend.local_entries.contains_key("healthy"),
        "healthy sibling was not processed before reporting incomplete work"
    );
}

#[test]
fn unsupported_completed_diagnostics_survive_startup_conflict_replacement_and_cannot_authorize_choices()
 {
    let mut f = Fixture::new();
    unsupported(&f, "blocked", Some(WorkResult::Complete));
    f.apply(
        vec![
            healthy(),
            sync_core::NamespaceEntry::file("blocked", "r2", "changed"),
        ],
        &["blocked".into(), "healthy".into()],
    )
    .unwrap();
    f.state.persist_startup_conflicts(&[]).unwrap();
    assert!(f.state.load_conflict("blocked").unwrap().is_none());
    materialization::publish_conflicts(&f.journal, &f.state).unwrap();
    let conflict = f.state.load_conflict("blocked").unwrap().unwrap();
    assert!(materialization::unsupported_conflict(&conflict));
    let data = f.journal.path().parent().unwrap().join("choice-data");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::write(data.join("blocked"), b"user data").unwrap();
    for strategy in [
        crate::ConflictResolutionStrategy::KeepLocal,
        crate::ConflictResolutionStrategy::KeepRemote,
    ] {
        assert!(
            crate::resolve_conflict_action(
                &data, None, None, None, None, &f.scope, &f.state, "blocked", strategy, true, None
            )
            .is_err()
        );
        assert_eq!(std::fs::read(data.join("blocked")).unwrap(), b"user data");
        assert!(f.state.load_conflict("blocked").unwrap().is_some());
    }
}

#[test]
fn unsupported_paths_keep_accepted_baseline_and_hashes_through_startup_persistence() {
    let mut f = Fixture::new();
    f.synced_file("blocked");
    let accepted = f.state.load_local_baseline().unwrap();
    unsupported(&f, "blocked", Some(WorkResult::Complete));
    f.apply(
        vec![
            healthy(),
            sync_core::NamespaceEntry::file("blocked", "r2", "changed"),
        ],
        &["blocked".into(), "healthy".into()],
    )
    .unwrap();
    let mut observed = f.backend.local_entries.clone();
    observed.get_mut("blocked").unwrap().modified_unix_ms = 999;
    materialization::preserve_unsupported_baseline(&f.journal, &mut observed, Some(&accepted))
        .unwrap();
    f.state.persist_local_baseline(&observed).unwrap();
    assert_eq!(
        f.state.load_local_baseline().unwrap()["blocked"],
        accepted["blocked"]
    );
    assert_eq!(
        f.state.load_local_baseline_hashes().unwrap()["blocked"],
        "fingerprint-blocked"
    );
    assert!(observed.contains_key("healthy"));
}

#[test]
fn unbounded_unsupported_resource_blocks_local_side_effects_too() {
    let mut f = Fixture::new();
    unsupported(&f, "/outside", None);
    f.apply(vec![healthy()], &["healthy".into()]).unwrap();
    let blocked = materialization::blocked_local_paths(&f.journal).unwrap();
    assert!(blocked.contains(""));
    f.backend.local_entries.insert(
        "user-file".into(),
        LocalEntryState {
            kind: LocalEntryKind::File,
            size_bytes: 7,
            modified_unix_ms: 1,
        },
    );
    let outcome = sync_local_changes(
        &mut f.backend,
        &f.options,
        &BerryKeepClient::from_direct_base_url("http://127.0.0.1:1"),
        &mut LocalTreeState::new(),
        Some(&f.state),
        &f.scope,
        &mut f.index,
        &mut BTreeMap::new(),
        None,
        None,
        None,
        None,
        Some(&blocked),
    )
    .unwrap();
    assert_eq!(outcome.changed_path_count, 0);
    assert!(f.backend.operations.is_empty());
}

#[test]
fn unknown_ancestor_context_does_not_expand_partial_write_authority() {
    let mut f = Fixture::new();
    let snapshot = SyncSnapshot {
        local: vec![],
        remote: vec![sync_core::NamespaceEntry::directory("parent")],
    };
    let known = folder_materialization_plan(&snapshot, &f.scope, None, &f.index, &[])
        .unwrap()
        .remove(0);
    f.journal
        .enqueue_once(SCOPE, std::slice::from_ref(&known))
        .unwrap();
    unsupported(&f, "parent", None);
    f.apply(
        vec![sync_core::NamespaceEntry::file("parent/new", "r2", "new")],
        &["parent/new".into()],
    )
    .unwrap();
    assert_eq!(
        f.journal
            .all_work(SCOPE)
            .unwrap()
            .into_iter()
            .find(|job| job.key == known.key),
        Some(known)
    );
    assert!(!f.backend.local_entries.contains_key("parent/new"));
}

#[test]
fn conflict_table_replacement_cannot_open_a_legacy_resolution_bypass() {
    let mut f = Fixture::new();
    f.journal = WorkStore::open(f.state.path.with_file_name("sync-work.sqlite")).unwrap();
    unsupported(&f, "blocked", Some(WorkResult::Complete));
    f.apply(
        vec![sync_core::NamespaceEntry::file("blocked", "r2", "changed")],
        &["blocked".into()],
    )
    .unwrap();
    f.state.persist_startup_conflicts(&[]).unwrap();
    let result = crate::resolve_conflict_action(
        &f.options.root_dir,
        None,
        None,
        None,
        None,
        &f.scope,
        &f.state,
        "blocked",
        crate::ConflictResolutionStrategy::KeepLocal,
        false,
        None,
    );
    assert!(
        result.is_err(),
        "diagnostic replacement allowed bypassing a retained work reservation"
    );
}

#[test]
fn selected_completed_ancestor_keeps_opaque_progress_through_maintenance() {
    let mut f = Fixture::new();
    let job = unsupported(&f, "parent", Some(WorkResult::Complete));
    rusqlite::Connection::open(f.journal.path())
        .unwrap()
        .execute(
            "UPDATE sync_work SET finished_at=1 WHERE key=?1",
            [&job.key],
        )
        .unwrap();
    f.journal.observe("scheduler-maintenance", &0_i64).unwrap();
    f.apply(
        vec![sync_core::NamespaceEntry::file("parent/child", "r1", "new")],
        &["parent/child".into()],
    )
    .unwrap();
    let progress: String = rusqlite::Connection::open(f.journal.path())
        .unwrap()
        .query_row(
            "SELECT progress FROM sync_work WHERE scope=?1 AND key=?2",
            rusqlite::params![SCOPE, job.key],
            |row| row.get(0),
        )
        .expect("selected unsupported ancestor was pruned");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&progress).unwrap(),
        serde_json::json!({"accepted":"opaque-receipt"})
    );
}

#[test]
fn ready_parent_cannot_cross_an_unselected_unsupported_child() {
    let mut f = Fixture::new();
    let parent = if cfg!(windows) { "PARENT" } else { "parent" };
    let child = format!("{parent}/child");
    f.synced_file(&child);
    let directory = LocalEntryState {
        kind: LocalEntryKind::Directory,
        size_bytes: 0,
        modified_unix_ms: 1,
    };
    f.backend
        .local_entries
        .insert(parent.into(), directory.clone());
    f.state.upsert_baseline_entry(parent, &directory).unwrap();
    f.index.directories.insert(parent.into());
    // Persist a valid destructive parent first, before the unknown child exists.
    let mut plan = folder_materialization_plan(
        &SyncSnapshot {
            local: vec![],
            remote: vec![sync_core::NamespaceEntry::file(parent, "r2", "replacement")],
        },
        &f.scope,
        Some(&[parent.into()]),
        &f.index,
        &[],
    )
    .unwrap();
    plan[0].payload["initial_local"] = serde_json::to_value(&directory).unwrap();
    plan[0].payload["precondition_recorded"] = true.into();
    plan[0].payload["subtree"] = serde_json::json!({(child.clone()):[f.backend.local_entries[&child],format!("fingerprint-{child}")]});
    f.journal.enqueue_once(SCOPE, &plan).unwrap();
    unsupported(
        &f,
        "parent/child",
        Some(WorkResult::Conflict("future child".into())),
    );
    f.apply(vec![healthy()], &["healthy".into()]).unwrap();
    assert!(
        f.backend.local_entries.contains_key(&child),
        "parent crossed an unselected unsupported child"
    );
    assert_eq!(
        f.backend.local_entries[parent].kind,
        LocalEntryKind::Directory
    );
    assert!(f.backend.local_entries.contains_key("healthy"));
}

#[test]
fn existing_directory_marker_does_not_decode_descendant_history() {
    let mut f = Fixture::new();
    f.backend.local_entries.insert(
        "parent".into(),
        LocalEntryState {
            kind: LocalEntryKind::Directory,
            size_bytes: 0,
            modified_unix_ms: 1,
        },
    );
    let job = unsupported(&f, "parent/old", Some(WorkResult::Complete));
    rusqlite::Connection::open(f.journal.path())
        .unwrap()
        .execute(
            "UPDATE sync_work SET payload='unread descendant history' WHERE key=?1",
            [&job.key],
        )
        .unwrap();
    let result = f.apply(
        vec![sync_core::NamespaceEntry::directory("parent"), healthy()],
        &["parent".into(), "healthy".into()],
    );
    assert!(
        result.is_ok(),
        "positive directory marker decoded unrelated descendants: {result:?}"
    );
    assert!(f.backend.local_entries.contains_key("healthy"));
}

#[test]
fn raw_path_hints_only_expand_unsupported_reservations() {
    let mut f = Fixture::new();
    f.synced_file("victim");
    let job = PlannedWork::new(
        "future",
        "header",
        serde_json::json!({"path":"victim","future_operation":true}),
    );
    f.journal.enqueue_once(SCOPE, &[job]).unwrap();
    f.apply(vec![healthy()], &["header".into(), "healthy".into()])
        .unwrap();
    let paths = materialization::blocked_local_paths(&f.journal).unwrap();
    assert!(paths.contains("header") && paths.contains("victim"));
    assert_eq!(f.backend.local_entries["victim"].modified_unix_ms, 1);
    assert!(f.backend.local_entries.contains_key("healthy"));
}

#[test]
fn controls_detect_unselected_unknown_descendants_and_old_diagnostics() {
    let mut f = Fixture::new();
    f.journal = WorkStore::open(f.state.path.with_file_name("sync-work.sqlite")).unwrap();
    let job = unsupported(&f, "parent/child", Some(WorkResult::Complete));
    f.state
        .upsert_conflict(
            "parent/child",
            "queued_remote_materialization",
            &serde_json::to_string(&job).unwrap(),
        )
        .unwrap();
    assert!(materialization::unsupported_conflict(
        &f.state.load_conflict("parent/child").unwrap().unwrap()
    ));
    // No scheduling or diagnostic publication has classified this journal yet.
    for strategy in [
        crate::ConflictResolutionStrategy::KeepLocal,
        crate::ConflictResolutionStrategy::KeepRemote,
    ] {
        assert!(
            crate::resolve_conflict_action(
                &f.options.root_dir,
                None,
                None,
                None,
                None,
                &f.scope,
                &f.state,
                "parent",
                strategy,
                true,
                None
            )
            .is_err()
        );
    }
}

#[cfg(windows)]
#[test]
fn windows_case_aliases_keep_unsupported_content_reserved() {
    let mut f = Fixture::new();
    f.synced_file("blocked");
    unsupported(&f, "blocked", Some(WorkResult::Complete));
    f.apply(vec![healthy()], &["blocked".into(), "healthy".into()])
        .unwrap();
    assert!(
        materialization::path_blocked(
            "BLOCKED",
            &materialization::blocked_local_paths(&f.journal).unwrap()
        ),
        "case alias escaped reservation"
    );
    let original = f.backend.local_entries.remove("blocked").unwrap();
    f.backend
        .local_entries
        .insert("BLOCKED".into(), original.clone());
    f.apply(
        vec![sync_core::NamespaceEntry::file(
            "BLOCKED",
            "r2",
            "replacement",
        )],
        &["BLOCKED".into()],
    )
    .unwrap();
    assert_eq!(
        f.backend.local_entries["BLOCKED"], original,
        "case-only rename bypassed unsupported reservation"
    );
}

#[test]
fn recognized_replacement_clears_only_its_stale_unsupported_diagnostic() {
    let mut f = Fixture::new();
    unsupported(&f, "blocked", Some(WorkResult::Complete));
    f.apply(vec![healthy()], &["blocked".into(), "healthy".into()])
        .unwrap();
    assert!(f.state.load_conflict("blocked").unwrap().is_some());
    let entry = sync_core::NamespaceEntry::file("blocked", "r2", "new");
    let plan = folder_materialization_plan(
        &SyncSnapshot {
            local: vec![],
            remote: vec![entry.clone()],
        },
        &f.scope,
        Some(&["blocked".into()]),
        &f.index,
        &[],
    )
    .unwrap();
    f.journal
        .reconcile_resources(SCOPE, &["blocked".into()], &plan)
        .unwrap();
    f.options.run_once = true;
    f.apply(vec![entry], &["blocked".into()]).unwrap();
    assert!(f.backend.local_entries.contains_key("blocked"));
    assert!(
        f.state.load_conflict("blocked").unwrap().is_none(),
        "recognized completion left a disabled unsupported diagnostic"
    );
}
