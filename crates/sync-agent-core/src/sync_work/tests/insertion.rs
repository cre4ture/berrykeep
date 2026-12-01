use super::*;

fn snapshot(
    path: &std::path::Path,
    scope: &str,
    key: &str,
) -> Vec<Vec<Vec<rusqlite::types::Value>>> {
    let connection = rusqlite::Connection::open(path).unwrap();
    [
        "SELECT * FROM sync_work WHERE scope=?1 AND key=?2",
        "SELECT * FROM sync_work_dependencies WHERE scope=?1 AND key=?2 ORDER BY dependency",
        "SELECT * FROM sync_work_resources WHERE scope=?1 AND key=?2",
        "SELECT * FROM sync_work_ready WHERE scope=?1 AND key=?2",
        "SELECT * FROM sync_work_desired WHERE scope=?1 AND key=?2",
    ]
    .iter()
    .map(|sql| {
        let mut query = connection.prepare(sql).unwrap();
        query
            .query_map(rusqlite::params![scope, key], |row| {
                (0..row.as_ref().column_count())
                    .map(|index| row.get(index))
                    .collect()
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    })
    .collect()
}

#[test]
fn immutable_insertion_preserves_every_lifecycle_field_and_running_checkpoint() {
    for state in [
        "pending",
        "running",
        "retry",
        "conflict",
        "complete",
        "cancelled",
    ] {
        let (root, store) = store();
        let path = root.join("work.sqlite");
        let mut original = op("intent", 1);
        original.depends_on = vec!["b".into(), "a".into()];
        store
            .reconcile("origin", &[op("a", 1), op("b", 1), original.clone()])
            .unwrap();
        for key in ["a", "b"] {
            let lease = store.claim_key("origin", key, 10, 100).unwrap().unwrap();
            assert!(store.finish(&lease, WorkResult::Complete, 20).unwrap());
        }
        let mut running = None;
        if state != "pending" {
            let lease = store
                .claim_key("origin", "intent", 100, 1000)
                .unwrap()
                .unwrap();
            assert!(
                store
                    .checkpoint(&lease, &json!({"accepted_revision":"r2"}))
                    .unwrap()
            );
            match state {
                "running" => running = Some(lease),
                "retry" => {
                    assert!(
                        store
                            .finish(&lease, WorkResult::Retry("offline".into()), 110)
                            .unwrap()
                    );
                }
                "conflict" => {
                    assert!(
                        store
                            .finish(&lease, WorkResult::Conflict("review required".into()), 110)
                            .unwrap()
                    );
                }
                "complete" => {
                    assert!(store.finish(&lease, WorkResult::Complete, 110).unwrap());
                }
                "cancelled" => store.cancel("origin", "intent").unwrap(),
                _ => unreachable!(),
            }
        }
        let before = snapshot(&path, "origin", "intent");
        let stamp = store.change_stamp().unwrap();
        let mut enrichment = op("intent", 2);
        enrichment.resource = "different-resource".into();
        enrichment.depends_on = vec!["new-parent".into()];
        assert!(
            store
                .enqueue_once("origin", &[enrichment])
                .unwrap()
                .is_empty()
        );
        assert_eq!(snapshot(&path, "origin", "intent"), before, "{state}");
        assert_eq!(
            store.change_stamp().unwrap(),
            stamp,
            "{state} duplicate must not write"
        );
        let reopened = WorkStore::open(&path).unwrap();
        assert_eq!(snapshot(&path, "origin", "intent"), before);
        if let Some(lease) = running {
            assert!(reopened.renew(&lease, 120, 1000).unwrap());
            assert!(reopened.finish(&lease, WorkResult::Complete, 130).unwrap());
        }
        if state == "retry" {
            assert!(
                reopened
                    .claim_key("origin", "intent", 111, 100)
                    .unwrap()
                    .is_none()
            );
            let replay = reopened
                .claim_key("origin", "intent", 10_000, 100)
                .unwrap()
                .unwrap();
            assert_eq!(replay.work, original);
            assert_eq!(replay.progress, Some(json!({"accepted_revision":"r2"})));
        }
    }
}

#[test]
fn immutable_batch_installs_dependencies_only_for_inserted_work_and_is_scope_local() {
    let (_, store) = store();
    let mut child = op("child", 1);
    child.depends_on = vec!["parent".into()];
    assert_eq!(
        store.enqueue_once("origin", &[child.clone()]).unwrap(),
        vec!["child"]
    );
    assert!(store.claim_next("origin", 0, 100).unwrap().is_none());
    assert_eq!(
        store.enqueue_once("origin", &[op("parent", 1)]).unwrap(),
        vec!["parent"]
    );
    let parent = store
        .claim_key("origin", "parent", 0, 100)
        .unwrap()
        .unwrap();
    assert!(store.finish(&parent, WorkResult::Complete, 10).unwrap());
    let lease = store.claim_next("origin", 10, 100).unwrap().unwrap();
    assert_eq!(lease.work, child);
    assert_eq!(
        store.enqueue_once("other", &[op("child", 2)]).unwrap(),
        vec!["child"]
    );
    assert!(store.claim_next("other", 10, 100).unwrap().is_none());
    assert!(store.finish(&lease, WorkResult::Complete, 11).unwrap());
    assert_eq!(
        store
            .claim_next("other", 12, 100)
            .unwrap()
            .unwrap()
            .work
            .payload,
        json!({"revision":2})
    );
}

#[test]
fn competing_connections_freeze_exactly_one_first_intent() {
    let (root, store) = store();
    let other = WorkStore::open(root.join("work.sqlite")).unwrap();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let handles = [store.clone(), other]
        .into_iter()
        .enumerate()
        .map(|(index, store)| {
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                let work = op("intent", index as u64);
                (work.clone(), store.enqueue_once("origin", &[work]).unwrap())
            })
        })
        .collect::<Vec<_>>();
    let results = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect::<Vec<_>>();
    let winners = results
        .iter()
        .filter(|(_, inserted)| !inserted.is_empty())
        .collect::<Vec<_>>();
    assert_eq!(winners.len(), 1);
    assert_eq!(
        store.all_work("origin").unwrap(),
        vec![winners[0].0.clone()]
    );
}

#[test]
fn invalid_duplicate_or_failed_batch_never_publishes_partial_intents() {
    let (root, store) = store();
    assert!(
        store
            .enqueue_once("origin", &[op("same", 1), op("same", 2)])
            .is_err()
    );
    let mut invalid = op("invalid", 1);
    invalid.depends_on = vec!["invalid".into()];
    assert!(
        store
            .enqueue_once("origin", &[op("first", 1), invalid])
            .is_err()
    );
    assert!(store.all_work("origin").unwrap().is_empty());
    rusqlite::Connection::open(root.join("work.sqlite"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER reject_intent BEFORE INSERT ON sync_work WHEN NEW.key='bad'
         BEGIN SELECT RAISE(ABORT,'injected insert failure'); END;",
        )
        .unwrap();
    let mut dependent = op("dependent", 1);
    dependent.depends_on = vec!["first".into()];
    assert!(
        store
            .enqueue_once("origin", &[op("first", 1), dependent, op("bad", 1)])
            .is_err()
    );
    assert!(store.all_work("origin").unwrap().is_empty());
    assert_eq!(store.ready_count("origin").unwrap(), 0);
    assert_eq!(
        rusqlite::Connection::open(root.join("work.sqlite"))
            .unwrap()
            .query_row(
                "SELECT count(*) FROM sync_work_dependencies WHERE scope='origin'",
                [],
                |row| row.get::<_, u64>(0)
            )
            .unwrap(),
        0
    );
    assert!(
        store
            .observation::<i64>("scheduler-maintenance")
            .unwrap()
            .is_none()
    );
}

#[test]
fn immutable_insertion_never_maintains_or_prunes_existing_completion() {
    let (_, store) = store();
    assert_eq!(
        store.enqueue_once("origin", &[op("old", 1)]).unwrap(),
        vec!["old"]
    );
    assert!(
        store
            .observation::<i64>("scheduler-maintenance")
            .unwrap()
            .is_none()
    );
    let old = store.claim_next("origin", 0, 100).unwrap().unwrap();
    assert!(store.finish(&old, WorkResult::Complete, 1).unwrap());
    let before = store.change_stamp().unwrap();
    assert!(
        store
            .enqueue_once("origin", &[op("old", 2)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.change_stamp().unwrap(), before);
    assert_eq!(store.status("origin").unwrap().completed, 1);
    assert!(
        store
            .observation::<i64>("scheduler-maintenance")
            .unwrap()
            .is_none()
    );
    // "Once" is scoped to retained keys, not an unbounded historical deduplication promise.
    assert_eq!(store.prune(now_ms(), 0).unwrap(), 1);
    assert_eq!(
        store.enqueue_once("origin", &[op("old", 2)]).unwrap(),
        vec!["old"]
    );
}
