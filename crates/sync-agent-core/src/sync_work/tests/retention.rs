use super::*;

fn dependent(key: &str, parent: &str) -> PlannedWork {
    let mut work = op(key, 1);
    work.depends_on.push(parent.into());
    work
}

fn complete(store: &WorkStore, scope: &str, key: &str, at: i64) {
    let lease = store.claim_key(scope, key, at, 1_000).unwrap().unwrap();
    assert!(store.finish(&lease, WorkResult::Complete, at).unwrap());
}

#[test]
fn retained_completed_child_can_rearm_after_pruning_and_reopen() {
    let (_, store) = store();
    store
        .enqueue_once("keep", &[op("parent", 1), dependent("child", "parent")])
        .unwrap();
    complete(&store, "keep", "parent", 100);
    complete(&store, "keep", "child", 200);
    // The same key in another scope has no surviving dependent.
    store.enqueue_once("other", &[op("parent", 1)]).unwrap();
    complete(&store, "other", "parent", 100);
    store.prune(250, 100).unwrap();
    store.rearm_completed("keep", "child").unwrap();
    let replay = store.claim_key("keep", "child", 251, 1_000).unwrap();
    assert!(
        replay.is_some(),
        "pruning discarded the retained child's prerequisite"
    );
    assert!(
        store
            .finish(&replay.unwrap(), WorkResult::Complete, 252)
            .unwrap()
    );
    assert!(store.all_work("other").unwrap().is_empty());
    assert_eq!(store.all_work("keep").unwrap().len(), 2);
    let path = store.path().to_owned();
    drop(store);
    let reopened = WorkStore::open(path).unwrap();
    reopened.rearm_completed("keep", "child").unwrap();
    assert!(
        reopened
            .claim_key("keep", "child", 253, 1_000)
            .unwrap()
            .is_some()
    );
}

#[test]
fn desired_completed_work_retains_its_transitive_prerequisites() {
    let (_, store) = store();
    let leaf = dependent("leaf", "middle");
    store
        .enqueue_once(
            "scope",
            &[op("root", 1), dependent("middle", "root"), leaf.clone()],
        )
        .unwrap();
    for key in ["root", "middle", "leaf"] {
        complete(&store, "scope", key, 100);
    }
    assert!(store.retain_contracts("scope", &[leaf]).unwrap());
    assert_eq!(store.prune(250, 100).unwrap(), 0);
    store.rearm_completed("scope", "leaf").unwrap();
    assert_eq!(store.ready_count("scope").unwrap(), 1);
    // Once the last retained root leaves desired work, the entire old graph
    // can be reclaimed rather than pinning every historical ancestor forever.
    store
        .reconcile_resources("scope", &["leaf".into()], &[])
        .unwrap();
    assert_eq!(store.prune(i64::MAX / 2, 0).unwrap(), 3);
    assert!(store.all_work("scope").unwrap().is_empty());
}

#[test]
fn expired_terminal_chains_and_cancelled_cycles_are_reclaimed_together() {
    let (_, store) = store();
    store
        .enqueue_once(
            "scope",
            &[
                op("root", 1),
                dependent("middle", "root"),
                dependent("leaf", "middle"),
                dependent("cycle-a", "cycle-b"),
                dependent("cycle-b", "cycle-a"),
            ],
        )
        .unwrap();
    for key in ["root", "middle", "leaf"] {
        complete(&store, "scope", key, 100);
    }
    store.cancel("scope", "cycle-a").unwrap();
    store.cancel("scope", "cycle-b").unwrap();
    assert_eq!(store.prune(now_ms().saturating_add(1), 0).unwrap(), 5);
    assert!(store.all_work("scope").unwrap().is_empty());
}

#[test]
fn retention_never_fabricates_success_for_cancelled_or_missing_prerequisites() {
    let (_, store) = store();
    store
        .enqueue_once(
            "scope",
            &[
                op("cancelled", 1),
                dependent("blocked-cancelled", "cancelled"),
                dependent("blocked-missing", "never-existed"),
            ],
        )
        .unwrap();
    store.cancel("scope", "cancelled").unwrap();
    assert_eq!(store.prune(now_ms().saturating_add(1), 0).unwrap(), 0);
    assert!(
        store
            .claim_next("scope", now_ms(), 1_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(store.status("scope").unwrap().pending, 2);
}
