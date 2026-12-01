use super::*;

#[test]
fn completion_cleanup_preserves_newer_durable_and_republished_reviews() {
    let root = crate::test_support::test_root();
    let scope = PathScope::new(None);
    let state = StartupStateStore::new_with_state_root(&root, &scope, "test", &root.join("state"));
    let journal = WorkStore::open(state.path.with_file_name("sync-work.sqlite")).unwrap();
    let job = PlannedWork::new(
        "1:file",
        "file",
        serde_json::json!({"path":"file","entry":sync_core::NamespaceEntry::file("file","r1","content"),"startup":false,"availability":"Complete"}),
    );
    let seed = || {
        journal.cancel(SCOPE, &job.key).unwrap();
        journal.enqueue(SCOPE, std::slice::from_ref(&job)).unwrap();
        let lease = journal
            .claim_key(SCOPE, &job.key, now_ms(), 120_000)
            .unwrap()
            .unwrap();
        journal
            .finish(
                &lease,
                WorkResult::Conflict("local changed".into()),
                now_ms(),
            )
            .unwrap();
        let review = journal.conflict_detail(SCOPE, &job.key).unwrap().unwrap();
        publish_conflict(&state, &review).unwrap();
        review
    };
    seed();
    let old = state.load_conflict("file").unwrap().unwrap();
    let current = seed();
    let newer = state.load_conflict("file").unwrap().unwrap();
    clear_resolved_conflict(&journal, &state, &old).unwrap();
    assert_eq!(
        state.load_conflict("file").unwrap().unwrap().details_json,
        newer.details_json
    );
    clear_resolved_conflict(&journal, &state, &newer).unwrap();
    assert!(
        state.load_conflict("file").unwrap().is_some(),
        "completion erased a currently durable conflict"
    );
    assert!(journal.complete_conflict(SCOPE, &current).unwrap());
    clear_resolved_conflict(&journal, &state, &old).unwrap();
    assert!(
        state.load_conflict("file").unwrap().is_some(),
        "old completion erased a newer published review"
    );
    clear_resolved_conflict(&journal, &state, &newer).unwrap();
    assert!(state.load_conflict("file").unwrap().is_none());
}

#[test]
fn conditional_diagnostic_removal_preserves_a_newer_nonqueued_conflict() {
    let root = crate::test_support::test_root();
    let scope = PathScope::new(None);
    let state = StartupStateStore::new_with_state_root(&root, &scope, "test", &root.join("state"));
    state
        .upsert_conflict("file", CONFLICT_REASON, "old review")
        .unwrap();
    let reviewed = state.load_conflict("file").unwrap().unwrap();
    state
        .upsert_conflict("file", "dual_modify_conflict", "new startup conflict")
        .unwrap();
    assert_eq!(state.remove_reviewed_conflict(&reviewed).unwrap(), 0);
    assert_eq!(
        state.load_conflict("file").unwrap().unwrap().reason,
        "dual_modify_conflict"
    );
}
