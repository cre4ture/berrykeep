use super::*;

#[test]
fn observation_path_relations_are_indexed_literal_and_do_not_decode_context_payloads() {
    let (_, store) = store();
    store
        .observe_paths(
            "paths",
            &[
                ("a/blocked".into(), json!({"opaque":1})),
                ("sibling".into(), json!(null)),
                ("wild%/child".into(), json!(false)),
                ("case/File".into(), json!(3)),
            ],
            &[],
        )
        .unwrap();
    assert_eq!(store.path_observation_count("paths").unwrap(), 4);
    assert_eq!(store.path_observation_count("other").unwrap(), 0);
    assert_eq!(
        store
            .related_observation_paths("paths", &[String::new()])
            .unwrap(),
        std::collections::BTreeSet::from([String::new()])
    );
    assert_eq!(
        store
            .related_observation_paths(
                "paths",
                &[
                    "a".into(),
                    "a/blocked/child".into(),
                    "a/other".into(),
                    "wild%".into(),
                    "wildX".into(),
                    "case/file".into(),
                    "sibling".into(),
                    "sibling".into()
                ]
            )
            .unwrap(),
        std::collections::BTreeSet::from([
            "a".into(),
            "a/blocked/child".into(),
            "wild%".into(),
            "sibling".into()
        ])
    );
    assert!(
        store
            .related_observation_paths("other", &["a".into()])
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .related_observation_paths("paths", &[])
            .unwrap()
            .is_empty()
    );
    store
        .observe_paths("paths", &[("".into(), json!({"global":true}))], &[])
        .unwrap();
    assert_eq!(
        store
            .related_observation_paths("paths", &["unrelated".into()])
            .unwrap(),
        std::collections::BTreeSet::from(["unrelated".into()])
    );
}

#[test]
fn exact_key_selection_includes_completed_contracts_without_changing_ownership() {
    let (_, store) = store();
    let complete = op("complete", 1);
    let mut running = op("running", 2);
    running.resource = "opaque-resource".into();
    running.depends_on = vec![complete.key.clone()];
    store
        .enqueue_once(
            "scope",
            &[
                complete.clone(),
                running.clone(),
                op("cancelled", 3),
                op("unrelated", 4),
            ],
        )
        .unwrap();
    store.enqueue_once("other", &[op("complete", 99)]).unwrap();
    let finished = store
        .claim_key("scope", "complete", now_ms(), 120_000)
        .unwrap()
        .unwrap();
    store
        .finish(&finished, WorkResult::Complete, now_ms())
        .unwrap();
    let lease = store
        .claim_key("scope", "running", now_ms(), 120_000)
        .unwrap()
        .unwrap();
    let progress = json!({"frozen":"exact"});
    assert!(store.checkpoint(&lease, &progress).unwrap());
    store.cancel("scope", "cancelled").unwrap();
    let before = store.status("scope").unwrap();
    assert_eq!(
        store
            .work_for_keys(
                "scope",
                &[
                    "running".into(),
                    "complete".into(),
                    "cancelled".into(),
                    "missing".into(),
                    "complete".into()
                ]
            )
            .unwrap(),
        vec![complete, running]
    );
    assert!(store.work_for_keys("scope", &[]).unwrap().is_empty());
    assert!(
        store
            .work_for_keys("unknown", &["complete".into()])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.work_for_keys("other", &["complete".into()]).unwrap(),
        vec![op("complete", 99)]
    );
    assert_eq!(store.status("scope").unwrap(), before);
    assert!(store.renew(&lease, now_ms(), 120_000).unwrap());
    let saved: String = rusqlite::Connection::open(store.path())
        .unwrap()
        .query_row(
            "SELECT progress FROM sync_work WHERE scope='scope' AND key='running'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&saved).unwrap(),
        progress
    );
}

#[test]
fn duplicate_work_keys_reject_the_whole_plan_without_changing_live_work() {
    fn desired_keys(store: &WorkStore) -> Vec<String> {
        let connection = rusqlite::Connection::open(store.path()).unwrap();
        let mut query = connection
            .prepare("SELECT key FROM sync_work_desired WHERE scope='scope' ORDER BY key")
            .unwrap();
        query
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    }

    for mode in ["append", "all", "resources", "immutable"] {
        for duplicate_revision in [1, 2] {
            let (_, store) = store();
            store
                .reconcile("scope", &[op("keep", 1), op("retire", 1)])
                .unwrap();
            let lease = store
                .claim_key("scope", "keep", now_ms(), 120_000)
                .unwrap()
                .unwrap();
            let progress = json!({"phase":"before"});
            assert!(store.checkpoint(&lease, &progress).unwrap());
            let original = store.all_work("scope").unwrap();
            let original_status = store.status("scope").unwrap();
            let original_desired = desired_keys(&store);
            let work = [
                op("new", 9),
                op("keep", 2),
                op("duplicate", 1),
                op("duplicate", duplicate_revision),
            ];
            let result = match mode {
                "append" => store.enqueue("scope", &work),
                "all" => store.reconcile("scope", &work),
                "resources" => store.reconcile_resources(
                    "scope",
                    &[
                        "keep".into(),
                        "retire".into(),
                        "new".into(),
                        "duplicate".into(),
                    ],
                    &work,
                ),
                "immutable" => store.enqueue_once("scope", &work).map(|_| ()),
                _ => unreachable!(),
            };
            let error = result.expect_err("duplicate keys must reject the entire plan");
            assert!(
                error
                    .to_string()
                    .contains("duplicate sync work key: duplicate"),
                "{mode}: {error:#}"
            );
            assert_eq!(store.all_work("scope").unwrap(), original, "{mode}");
            assert_eq!(store.status("scope").unwrap(), original_status, "{mode}");
            assert_eq!(desired_keys(&store), original_desired, "{mode}");
            assert!(store.renew(&lease, now_ms(), 120_000).unwrap(), "{mode}");
            let saved: String = rusqlite::Connection::open(store.path())
                .unwrap()
                .query_row(
                    "SELECT progress FROM sync_work WHERE scope='scope' AND key='keep'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&saved).unwrap(),
                progress
            );
        }
    }
}

#[test]
fn case_folded_protection_context_is_indexed_and_does_not_change_authority() {
    let (_, store) = store();
    let child = PlannedWork::new("opaque", "ÄBC/Child", json!({"future":true}));
    store
        .enqueue_once("scope", std::slice::from_ref(&child))
        .unwrap();
    assert_eq!(
        store
            .work_for_path_context("scope", &[], &["äbc".into()], true)
            .unwrap(),
        vec![child.clone()]
    );
    assert!(
        store
            .work_for_path_context("scope", &[], &["äbc".into()], false)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .work_for_path_context("scope", &["äbc/child".into()], &[], true)
            .unwrap(),
        vec![child]
    );
    let mut moved = PlannedWork::new("move", "Old/Child", json!({}));
    store
        .enqueue("moves", std::slice::from_ref(&moved))
        .unwrap();
    moved.resource = "New/Child".into();
    store
        .reconcile_resources(
            "moves",
            &["Old/Child".into(), "New/Child".into()],
            std::slice::from_ref(&moved),
        )
        .unwrap();
    assert!(
        store
            .work_for_path_context("moves", &[], &["old".into()], true)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .work_for_path_context("moves", &[], &["new".into()], true)
            .unwrap(),
        vec![moved]
    );
}

#[test]
fn folded_resource_upgrade_preserves_original_envelopes_and_progress() {
    let (root, store) = store();
    let job = PlannedWork::new("legacy", "Üpper%_[x]/Child", json!({"opaque":true}));
    store
        .enqueue_once("scope", std::slice::from_ref(&job))
        .unwrap();
    let lease = store
        .claim_key("scope", &job.key, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    store.checkpoint(&lease, &json!({"receipt":7})).unwrap();
    store
        .finish(&lease, WorkResult::Conflict("held".into()), now_ms())
        .unwrap();
    drop(store);
    let path = root.join("work.sqlite");
    rusqlite::Connection::open(&path).unwrap().execute_batch("DROP INDEX sync_work_folded_resource; ALTER TABLE sync_work DROP COLUMN folded_resource; PRAGMA user_version=3;").unwrap();
    let store = WorkStore::open(&path).unwrap();
    assert_eq!(
        store
            .work_for_path_context("scope", &[], &["üpper%_[x]".into()], true)
            .unwrap(),
        vec![job]
    );
    let connection = rusqlite::Connection::open(path).unwrap();
    let progress: String = connection
        .query_row("SELECT progress FROM sync_work", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&progress).unwrap(),
        json!({"receipt":7})
    );
    let plan=connection.prepare("EXPLAIN QUERY PLAN SELECT key FROM sync_work INDEXED BY sync_work_folded_resource WHERE folded_resource>=?1||'/' AND folded_resource<?1||'0' AND scope='scope'").unwrap().query_map(["üpper%_[x]"],|row|row.get::<_,String>(3)).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
    assert!(
        plan.iter()
            .any(|line| line.contains("SEARCH") && line.contains("sync_work_folded_resource")),
        "{plan:?}"
    );
}

#[test]
fn opaque_retention_is_atomic_and_preserves_execution_progress() {
    let (root, store) = store();
    let job = op("opaque", 1);
    store
        .enqueue_once("scope", std::slice::from_ref(&job))
        .unwrap();
    let lease = store
        .claim_key("scope", &job.key, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    store
        .checkpoint(&lease, &json!({"accepted":"receipt"}))
        .unwrap();
    store.finish(&lease, WorkResult::Complete, 1).unwrap();
    assert!(
        !store
            .retain_contracts("scope", &[job.clone(), op("missing", 1)])
            .unwrap()
    );
    let connection = rusqlite::Connection::open(root.join("work.sqlite")).unwrap();
    assert_eq!(
        connection
            .query_row("SELECT count(*) FROM sync_work_desired", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    let before = store.envelope_stamp("scope").unwrap();
    assert!(
        store
            .retain_contracts("scope", std::slice::from_ref(&job))
            .unwrap()
    );
    assert_eq!(store.envelope_stamp("scope").unwrap(), before);
    assert_eq!(store.prune(now_ms(), 0).unwrap(), 0);
    let (state, progress): (String, String) = connection
        .query_row(
            "SELECT state,progress FROM sync_work WHERE scope='scope' AND key='opaque'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, "complete");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&progress).unwrap(),
        json!({"accepted":"receipt"})
    );
    let mut changed = job;
    changed.depends_on.push("different".into());
    assert!(!store.retain_contracts("scope", &[changed]).unwrap());
}

#[test]
fn subtree_selection_uses_literal_boundaries_and_ignores_other_history() {
    let (root, store) = store();
    let paths = [
        "tree%_[x]",
        "tree%_[x]/a",
        "tree%_[x]/a/b",
        "tree%_[x]0",
        "treeOTHER/child",
    ];
    store
        .enqueue_once(
            "scope",
            &paths
                .iter()
                .map(|path| PlannedWork::new(*path, *path, json!({})))
                .collect::<Vec<_>>(),
        )
        .unwrap();
    rusqlite::Connection::open(root.join("work.sqlite")).unwrap().execute("UPDATE sync_work SET payload='unrelated malformed history' WHERE resource='treeOTHER/child'",[]).unwrap();
    let selected = store
        .work_for_resource_subtrees("scope", &["tree%_[x]".into(), "tree%_[x]/a".into()])
        .unwrap();
    assert_eq!(
        selected
            .into_iter()
            .map(|job| job.resource)
            .collect::<Vec<_>>(),
        paths[..3]
    );
    assert!(
        store
            .work_for_resource_subtrees("scope", &[])
            .unwrap()
            .is_empty()
    );
}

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

#[test]
fn observation_relation_ancestor_lookup_seeks_exact_keys_instead_of_scanning_a_scope() {
    let (_, store) = store();
    let plan = store.observation_relation_query_plan().unwrap();
    assert!(
        plan.iter().any(|step| step.contains("scope=? AND path=?")),
        "{plan:?}"
    );
    assert!(
        !plan
            .iter()
            .any(|step| step.contains("SEARCH p") && step.ends_with("(scope=?)")),
        "{plan:?}"
    );
}
