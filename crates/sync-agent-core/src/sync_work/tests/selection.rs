use super::*;

#[test]
fn journal_change_stamp_tracks_local_and_external_writes_without_changing_on_reads() {
    let (root, store) = store();
    let first = store.change_stamp().unwrap();
    assert_eq!(store.clone().change_stamp().unwrap(), first);
    store.status("scope").unwrap();
    assert_eq!(store.change_stamp().unwrap(), first);
    store.observe("control", &1).unwrap();
    let own = store.change_stamp().unwrap();
    assert_ne!(own, first);
    store.observe("control", &1).unwrap();
    assert_eq!(store.change_stamp().unwrap(), own);
    let control = WorkStore::open(root.join("work.sqlite")).unwrap();
    control.observe("control", &2).unwrap();
    assert_ne!(store.change_stamp().unwrap(), own);
}

#[test]
fn successful_one_time_work_retires_atomically_and_can_be_planned_again() {
    let (root, store) = store();
    store
        .reconcile("scope", &[op("delete", 1), op("positive", 1)])
        .unwrap();
    let lease = store
        .claim_key("scope", "delete", now_ms(), 120_000)
        .unwrap()
        .unwrap();
    let (result, applied) = store
        .execute_and_retire(&lease, || WorkResult::Complete)
        .unwrap();
    assert!(matches!(result, WorkResult::Complete) && applied);
    drop(store);
    let store = WorkStore::open(root.join("work.sqlite")).unwrap();
    assert_eq!(store.all_work("scope").unwrap(), vec![op("positive", 1)]);
    store
        .reconcile_resources("scope", &["delete".into()], &[op("delete", 1)])
        .unwrap();
    let next = store
        .claim_key("scope", "delete", now_ms(), 120_000)
        .unwrap()
        .unwrap();
    assert!(
        !store
            .execute_and_retire(&lease, || WorkResult::Complete)
            .unwrap()
            .1
    );
    assert!(
        store
            .checkpoint(&next, &json!({"new_generation":true}))
            .unwrap()
    );
    let (_, applied) = store
        .execute_and_retire(&next, || WorkResult::Retry("offline".into()))
        .unwrap();
    assert!(applied);
    assert_eq!(store.status("scope").unwrap().pending, 2);
}

#[test]
fn one_time_completion_retains_proof_needed_by_active_dependents() {
    let (_, store) = store();
    let mut child = op("child", 1);
    child.depends_on.push("parent".into());
    store.reconcile("scope", &[op("parent", 1), child]).unwrap();
    let parent = store
        .claim_key("scope", "parent", now_ms(), 120_000)
        .unwrap()
        .unwrap();
    assert!(
        store
            .execute_and_retire(&parent, || WorkResult::Complete)
            .unwrap()
            .1
    );
    assert_eq!(store.status("scope").unwrap().completed, 1);
    assert!(
        store
            .claim_key("scope", "child", now_ms(), 120_000)
            .unwrap()
            .is_some()
    );
}

#[test]
fn selected_reads_ignore_unrelated_corrupt_history_and_use_indexes() {
    let (root, store) = store();
    store
        .enqueue("scope", &[op("wanted", 1), op("unrelated", 2)])
        .unwrap();
    let done = store
        .claim_key("scope", "wanted", 100, 50)
        .unwrap()
        .unwrap();
    store.finish(&done, WorkResult::Complete, 101).unwrap();
    store
        .observe_paths(
            "proof",
            &[("wanted".into(), json!(1)), ("unrelated".into(), json!(2))],
            &[],
        )
        .unwrap();
    let db = rusqlite::Connection::open(root.join("work.sqlite")).unwrap();
    db.execute_batch("UPDATE sync_work SET payload='broken' WHERE key='unrelated'; UPDATE sync_path_observations SET payload='broken' WHERE path='unrelated';").unwrap();
    let selected = vec!["wanted".into(), "wanted".into(), "missing".into()];
    assert_eq!(
        store.work_for_resources("scope", &selected).unwrap(),
        vec![op("wanted", 1)]
    );
    assert!(
        store
            .active_work_for_resources("scope", &selected)
            .unwrap()
            .is_empty()
    );
    let proofs = store
        .path_observations_for_keys::<u64>("proof", &selected)
        .unwrap();
    assert_eq!(proofs.len(), 1);
    assert_eq!(proofs["wanted"], 1);
    assert!(
        store
            .work_for_resources("scope", &["unrelated".into()])
            .is_err()
    );
    assert!(
        store
            .path_observations_for_keys::<u64>("proof", &["unrelated".into()])
            .is_err()
    );
    let (work_plan, proof_plan) = store.selection_query_plans().unwrap();
    assert!(
        work_plan
            .iter()
            .any(|line| line.contains("SEARCH w USING INDEX sync_work_resource")),
        "{work_plan:?}"
    );
    assert!(
        proof_plan
            .iter()
            .any(|line| line
                .contains("SEARCH p USING INDEX sqlite_autoindex_sync_path_observations_1")),
        "{proof_plan:?}"
    );
}

#[test]
fn resource_reconciliation_preserves_unselected_leases_conflicts_and_dependencies() {
    let (_, store) = store();
    store
        .reconcile(
            "scope",
            &[op("a", 1), op("b", 1), op("conflict", 1), op("obsolete", 1)],
        )
        .unwrap();
    let a = store.claim_key("scope", "a", 100, 50).unwrap().unwrap();
    let b = store.claim_key("scope", "b", 100, 50).unwrap().unwrap();
    let conflict = store
        .claim_key("scope", "conflict", 100, 50)
        .unwrap()
        .unwrap();
    store
        .finish(&conflict, WorkResult::Conflict("review me".into()), 101)
        .unwrap();
    let mut replacement = op("a", 2);
    replacement.depends_on.push("b".into());
    store
        .reconcile_resources(
            "scope",
            &["a".into(), "obsolete".into()],
            &[replacement.clone()],
        )
        .unwrap();
    assert!(store.checkpoint(&b, &json!({"accepted":true})).unwrap());
    assert_eq!(
        store.conflict_details("scope").unwrap()[0].reason,
        "review me"
    );
    assert_eq!(
        store
            .conflicts_for_resources("scope", &["conflict".into()])
            .unwrap(),
        vec![op("conflict", 1)]
    );
    assert!(
        store
            .claim_key("scope", "obsolete", 102, 50)
            .unwrap()
            .is_none()
    );
    assert!(store.claim_key("scope", "a", 102, 50).unwrap().is_none());
    store.finish(&b, WorkResult::Complete, 103).unwrap();
    assert!(
        store.claim_key("scope", "a", 149, 50).unwrap().is_none(),
        "superseded executor still owns the resource until expiry"
    );
    assert!(!store.finish(&a, WorkResult::Complete, 149).unwrap());
    let next = store.claim_key("scope", "a", 150, 50).unwrap().unwrap();
    assert_eq!(next.work, replacement);
    store.finish(&next, WorkResult::Complete, 151).unwrap();
    assert_eq!(store.status("scope").unwrap().completed, 2);
}

#[test]
fn cancelling_a_selected_parent_blocks_unselected_dependents() {
    let (_, store) = store();
    let mut child = op("child", 1);
    child.depends_on.push("parent".into());
    store
        .reconcile("scope", &[op("parent", 1), child.clone()])
        .unwrap();
    let parent = store
        .claim_key("scope", "parent", 100, 50)
        .unwrap()
        .unwrap();
    store.finish(&parent, WorkResult::Complete, 101).unwrap();
    assert_eq!(store.ready_count("scope").unwrap(), 1);
    store
        .reconcile_resources("scope", &["parent".into()], &[])
        .unwrap();
    assert_eq!(store.all_work("scope").unwrap(), vec![child]);
    assert_eq!(store.ready_count("scope").unwrap(), 0);
    assert!(store.claim_next("scope", 150, 50).unwrap().is_none());
}

#[test]
fn partial_reconciliation_cannot_move_work_outside_its_authority() {
    let (_, store) = store();
    store.reconcile("scope", &[op("a", 1)]).unwrap();
    let mut moved = op("a", 2);
    moved.resource = "b".into();
    assert!(
        store
            .reconcile_resources("scope", &["b".into()], &[moved.clone()])
            .is_err()
    );
    assert_eq!(store.all_work("scope").unwrap(), vec![op("a", 1)]);
    assert!(
        store
            .reconcile_resources("scope", &["a".into()], &[moved.clone()])
            .is_err()
    );
    store
        .reconcile_resources("scope", &["a".into(), "b".into()], &[moved.clone()])
        .unwrap();
    assert_eq!(store.all_work("scope").unwrap(), vec![moved]);
}
