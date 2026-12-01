use super::*;
use crate::sync_work::{PlannedWork, WorkLease};

fn child() -> sync_core::NamespaceEntry {
    sync_core::NamespaceEntry::file("a/child", "r1", "fingerprint-a/child")
}
fn marker() -> sync_core::NamespaceEntry {
    let mut entry = sync_core::NamespaceEntry::directory("a").with_object_id("directory-a");
    entry.version = Some("marker-r1".into());
    entry
}
fn full(f: &mut Fixture, entries: Vec<sync_core::NamespaceEntry>) -> Result<RemoteApplyOutcome> {
    apply_remote_snapshot_with_journal(
        &f.journal,
        &mut f.backend,
        &f.options,
        &BerryKeepClient::from_direct_base_url("http://127.0.0.1:1"),
        &SyncSnapshot {
            local: vec![],
            remote: entries,
        },
        None,
        None,
        None,
        None,
        Some(&f.state),
        &f.scope,
        &mut BTreeMap::new(),
        &mut f.index,
        None,
        None,
    )
}
fn blocked_family() -> (Fixture, WorkLease) {
    let mut f = Fixture::new();
    f.journal
        .enqueue_once(
            "test-blocker",
            &[PlannedWork::new("parent", "a", serde_json::json!({}))],
        )
        .unwrap();
    let blocker = f
        .journal
        .claim_next("test-blocker", now_ms(), 120_000)
        .unwrap()
        .unwrap();
    f.apply(vec![marker(), child()], &["a".into(), "a/child".into()])
        .unwrap();
    (f, blocker)
}

#[test]
fn full_marker_removal_retains_pending_directory_prerequisite_and_reopens_to_finish() {
    let (mut f, blocker) = blocked_family();
    let old = f.journal.work_for_resources(SCOPE, &["a".into()]).unwrap();
    let old_child = f
        .journal
        .work_for_resources(SCOPE, &["a/child".into()])
        .unwrap();
    assert_eq!(old_child[0].depends_on, vec!["0:a"]);
    full(&mut f, vec![child()]).unwrap();
    assert_eq!(
        f.journal.work_for_resources(SCOPE, &["a".into()]).unwrap(),
        old,
        "implicit directory still supplies the exact old prerequisite"
    );
    assert_eq!(
        f.journal
            .work_for_resources(SCOPE, &["a/child".into()])
            .unwrap(),
        old_child
    );
    f.journal
        .finish(&blocker, WorkResult::Complete, now_ms())
        .unwrap();
    f.journal = WorkStore::open(f.journal.path()).unwrap();
    f.apply(vec![child()], &[]).unwrap();
    assert!(f.backend.local_entries.contains_key("a/child"));
    assert_eq!(f.journal.status(SCOPE).unwrap().pending, 0);
}

fn stored(f: &Fixture, key: &str) -> String {
    rusqlite::Connection::open(f.journal.path()).unwrap().query_row(
        "SELECT json_array(payload,dependencies,progress,state,generation,token,attempts,available_at,lease_until,error,finished_at,conflict_nonce) FROM sync_work WHERE scope=?1 AND key=?2",
        rusqlite::params![SCOPE,key],|row|row.get(0)).unwrap()
}
fn remove_marker(f: &mut Fixture, partial_first: bool) {
    if partial_first {
        f.apply(vec![child()], &["a".into()]).unwrap();
    }
    full(f, vec![child()]).unwrap();
}

#[test]
fn implicit_directory_retains_exact_pending_retry_conflict_and_completed_parent_contracts() {
    for partial_first in [false, true] {
        for lifecycle in 0..4 {
            let (mut f, blocker) = blocked_family();
            f.journal
                .enqueue_once(
                    "test-blocker",
                    &[PlannedWork::new("child", "a/child", serde_json::json!({}))],
                )
                .unwrap();
            let _child_blocker = f
                .journal
                .claim_next("test-blocker", now_ms(), 120_000)
                .unwrap()
                .unwrap();
            if lifecycle != 0 {
                f.journal
                    .finish(&blocker, WorkResult::Complete, now_ms())
                    .unwrap();
                let parent = f
                    .journal
                    .claim_key(SCOPE, "0:a", now_ms(), 120_000)
                    .unwrap()
                    .unwrap();
                f.journal
                    .checkpoint(
                        &parent,
                        &serde_json::json!({"frozen-parent-progress":"keep"}),
                    )
                    .unwrap();
                let result = match lifecycle {
                    1 => WorkResult::Retry("parent transport retry".into()),
                    2 => WorkResult::Conflict("parent choice required".into()),
                    _ => {
                        f.backend.ensure_local_directory(&f.options, "a").unwrap();
                        f.state
                            .upsert_baseline_entry("a", &f.backend.local_entries["a"])
                            .unwrap();
                        WorkResult::Complete
                    }
                };
                f.journal
                    .finish(
                        &parent,
                        result,
                        if lifecycle == 1 {
                            now_ms() + 100_000
                        } else {
                            now_ms()
                        },
                    )
                    .unwrap();
            }
            let old_parent = stored(&f, "0:a");
            let old_child = stored(&f, "1:a/child");
            let old_review = f.journal.conflict_detail(SCOPE, "0:a").unwrap();
            let operations = f.backend.operations.clone();
            remove_marker(&mut f, partial_first);
            assert_eq!(
                stored(&f, "0:a"),
                old_parent,
                "parent lifecycle={lifecycle} partial={partial_first}"
            );
            assert_eq!(
                stored(&f, "1:a/child"),
                old_child,
                "child contract cannot be rearmed or lose its dependency"
            );
            assert_eq!(f.backend.operations, operations);
            if let Some(old) = old_review {
                assert!(
                    old.same_review(&f.journal.conflict_detail(SCOPE, "0:a").unwrap().unwrap())
                );
            }
            f.journal = WorkStore::open(f.journal.path()).unwrap();
            full(&mut f, vec![child()]).unwrap();
            assert_eq!(stored(&f, "0:a"), old_parent);
            assert_eq!(stored(&f, "1:a/child"), old_child);
        }
    }
}

#[test]
fn implicit_directory_cannot_rearm_completed_children_or_restore_local_parent_edits() {
    for local_change in 0..3 {
        for partial_first in [false, true] {
            let mut f = Fixture::new();
            f.apply(vec![marker(), child()], &["a".into(), "a/child".into()])
                .unwrap();
            let parent = stored(&f, "0:a");
            let completed_child = stored(&f, "1:a/child");
            match local_change {
                0 => {
                    f.backend
                        .fingerprints
                        .insert("a/child".into(), "new local bytes".into());
                }
                1 => {
                    f.backend.local_entries.clear();
                }
                _ => {
                    f.backend.local_entries.clear();
                    f.backend.local_entries.insert(
                        "a".into(),
                        LocalEntryState {
                            kind: LocalEntryKind::File,
                            size_bytes: 17,
                            modified_unix_ms: 23,
                        },
                    );
                    f.backend
                        .fingerprints
                        .insert("a".into(), "local replacement".into());
                }
            }
            let current = f.backend.local_entries.clone();
            let hashes = f.backend.fingerprints.clone();
            let operations = f.backend.operations.clone();
            remove_marker(&mut f, partial_first);
            assert_eq!(stored(&f, "0:a"), parent);
            assert_eq!(stored(&f, "1:a/child"), completed_child);
            assert_eq!(f.backend.local_entries, current);
            assert_eq!(f.backend.fingerprints, hashes);
            assert_eq!(f.backend.operations, operations);
            assert_eq!(f.journal.status(SCOPE).unwrap().completed, 2);
        }
    }
}

#[test]
fn implicit_directory_keeps_unsupported_parent_reservation_and_disjoint_progress() {
    let (mut f, _blocker) = blocked_family();
    let mut parent = f
        .journal
        .work_for_resources(SCOPE, &["a".into()])
        .unwrap()
        .remove(0);
    parent.payload = serde_json::json!({"future_directory":true,"path":"a"});
    f.journal
        .enqueue(SCOPE, std::slice::from_ref(&parent))
        .unwrap();
    let opaque = stored(&f, "0:a");
    let child_before = stored(&f, "1:a/child");
    let safe = sync_core::NamespaceEntry::file("safe", "r1", "fingerprint-safe");
    f.apply(vec![child(), safe.clone()], &["a".into(), "safe".into()])
        .unwrap();
    full(&mut f, vec![child(), safe]).unwrap();
    assert_eq!(stored(&f, "0:a"), opaque);
    assert_eq!(stored(&f, "1:a/child"), child_before);
    assert!(!f.backend.local_entries.contains_key("a/child"));
    assert!(f.backend.local_entries.contains_key("safe"));
    assert!(
        materialization::blocked_local_paths(&f.journal)
            .unwrap()
            .contains("a")
    );
}

#[test]
fn explicit_file_parent_wins_over_implicit_directory_evidence() {
    let (mut f, blocker) = blocked_family();
    full(
        &mut f,
        vec![
            sync_core::NamespaceEntry::file("a", "file-r2", "fingerprint-a"),
            child(),
        ],
    )
    .unwrap();
    let parent = f.journal.work_for_resources(SCOPE, &["a".into()]).unwrap();
    assert_eq!(parent.len(), 1);
    assert_eq!(parent[0].key, "1:a");
    f.journal
        .finish(&blocker, WorkResult::Complete, now_ms())
        .unwrap();
    f.apply(vec![], &[]).unwrap();
    assert_eq!(f.backend.local_entries["a"].kind, LocalEntryKind::File);
    assert!(!f.backend.local_entries.contains_key("a/child"));
}

#[test]
fn implicit_evidence_does_not_relabel_absences_or_widen_ancestor_delete_authority() {
    let mut f = Fixture::new();
    let old = folder_materialization_plan(
        &SyncSnapshot::default(),
        &f.scope,
        Some(&["a".into()]),
        &f.index,
        &[],
    )
    .unwrap();
    assert_eq!(old[0].key, "2:a");
    let positive = folder_materialization_plan(
        &SyncSnapshot {
            local: vec![],
            remote: vec![child()],
        },
        &f.scope,
        None,
        &f.index,
        &old,
    )
    .unwrap();
    assert!(positive.iter().all(|job| job.key != "2:a"));
    let parent = positive.iter().find(|job| job.key == "0:a").unwrap();
    assert_ne!(
        parent.payload, old[0].payload,
        "absence proof is not a retained positive contract"
    );
    let (blocked, _) = blocked_family();
    f.index = blocked.index;
    let full_positive = blocked.journal.all_work(SCOPE).unwrap();
    let selected = folder_materialization_plan(
        &SyncSnapshot::default(),
        &f.scope,
        Some(&["a/child".into()]),
        &f.index,
        &full_positive,
    )
    .unwrap();
    assert!(
        selected.iter().all(|job| job.resource != "a"),
        "child absence gives no ancestor mutation authority"
    );
}
