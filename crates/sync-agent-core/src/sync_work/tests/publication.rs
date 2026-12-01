use super::*;
use serde_json::Value;

#[test]
fn observation_only_publication_is_atomic_guarded_and_does_not_ack_work() {
    let (root, store) = store();
    store.enqueue("work", &[op("active", 1)]).unwrap();
    let lease = store.claim_next("work", 10, 100).unwrap().unwrap();
    let changes = vec![
        change("diagnostic", "object", None, Some(json!({"path":"a"}))),
        change("index", "a", None, Some(json!(["object"]))),
    ];
    let sql = rusqlite::Connection::open(root.join("work.sqlite")).unwrap();
    sql.execute_batch("CREATE TRIGGER reject_index BEFORE INSERT ON sync_path_observations WHEN NEW.scope='index' BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
    assert!(store.publish_observations(&changes).is_err());
    assert!(
        store
            .path_observations::<Value>("diagnostic")
            .unwrap()
            .is_empty()
    );
    sql.execute_batch("DROP TRIGGER reject_index;").unwrap();
    assert!(store.publish_observations(&changes).unwrap());
    assert!(!store.publish_observations(&changes).unwrap());
    let changed = vec![
        change("diagnostic", "object", Some(json!({"path":"a"})), None),
        change("index", "a", Some(json!(["other"])), None),
    ];
    assert!(!store.publish_observations(&changed).unwrap());
    assert_eq!(
        store
            .path_observations::<Value>("diagnostic")
            .unwrap()
            .len(),
        1
    );
    assert!(
        store
            .publish_observations(&[changes[0].clone(), changes[0].clone()])
            .is_err()
    );
    assert!(store.finish(&lease, WorkResult::Complete, 20).unwrap());
}

fn change(
    scope: &str,
    key: &str,
    expected: Option<Value>,
    value: Option<Value>,
) -> ObservationChange {
    ObservationChange {
        scope: scope.into(),
        key: key.into(),
        expected,
        value,
    }
}

#[test]
fn successful_publication_updates_multiple_scopes_and_releases_dependents_atomically() {
    let (root, store) = store();
    store
        .observe_paths("namespace", &[("old".into(), json!({"z":2,"a":1}))], &[])
        .unwrap();
    // Existing callers can serialize equivalent object fields in any order.
    rusqlite::Connection::open(root.join("work.sqlite")).unwrap().execute("UPDATE sync_path_observations SET payload=' { \"z\": 2, \"a\": 1 } ' WHERE scope='namespace' AND path='old'", []).unwrap();
    let mut dependent = op("child", 1);
    dependent.depends_on = vec!["parent".into()];
    store
        .enqueue("remote", &[op("parent", 1), dependent])
        .unwrap();
    let lease = store
        .claim_key("remote", "parent", 10, 100)
        .unwrap()
        .unwrap();
    let changes = vec![
        change("namespace", "old", Some(json!({"a":1,"z":2})), None),
        change(
            "namespace",
            "new",
            None,
            Some(json!({"id":"object","revision":"r2"})),
        ),
        change(
            "fences",
            "object:r1",
            None,
            Some(json!({"id":"object","revision":"r1"})),
        ),
    ];
    assert_eq!(
        store
            .complete_with_observations(&lease, 20, &changes)
            .unwrap(),
        PublicationOutcome::Applied
    );
    assert!(
        !store
            .path_observations::<Value>("namespace")
            .unwrap()
            .contains_key("old")
    );
    assert_eq!(
        store.path_observations::<Value>("namespace").unwrap()["new"],
        json!({"id":"object","revision":"r2"})
    );
    assert_eq!(store.path_observations::<Value>("fences").unwrap().len(), 1);
    assert_eq!(store.status("remote").unwrap().completed, 1);
    assert_eq!(
        store
            .claim_key("remote", "child", 20, 100)
            .unwrap()
            .unwrap()
            .work
            .key,
        "child"
    );
    assert_eq!(
        store
            .complete_with_observations(&lease, 21, &changes)
            .unwrap(),
        PublicationOutcome::SupersededLease
    );
}

#[test]
fn observation_conflict_preserves_all_proof_and_keeps_the_lease_active_until_retry() {
    let (_, store) = store();
    store
        .observe_paths(
            "namespace",
            &[("source".into(), json!("newer-receipt"))],
            &[],
        )
        .unwrap();
    store.enqueue("remote", &[op("move", 1)]).unwrap();
    let lease = store.claim_next("remote", 10, 100).unwrap().unwrap();
    store
        .checkpoint(&lease, &json!({"effect":"moved"}))
        .unwrap();
    let changes = [
        change("fences", "old", None, Some(json!("proof"))),
        change("namespace", "source", Some(json!("old")), None),
    ];
    assert!(
        matches!(store.complete_with_observations(&lease, 20, &changes).unwrap(), PublicationOutcome::ObservationChanged { scope, key } if scope == "namespace" && key == "source")
    );
    assert!(
        store
            .path_observations::<Value>("fences")
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.path_observations::<Value>("namespace").unwrap()["source"],
        json!("newer-receipt")
    );
    assert_eq!(store.status("remote").unwrap().running, 1);
    assert!(
        store.renew(&lease, 21, 100).unwrap(),
        "observation mismatch must not release ownership"
    );
    assert!(
        store
            .finish(
                &lease,
                WorkResult::Retry("reinspect observations".into()),
                22
            )
            .unwrap()
    );
    let retry = store.claim_next("remote", 100_000, 100).unwrap().unwrap();
    assert_eq!(retry.progress, Some(json!({"effect":"moved"})));
}

#[test]
fn missing_observation_and_json_null_are_distinct_preconditions() {
    let (_, store) = store();
    store
        .observe_paths("facts", &[("present".into(), Value::Null)], &[])
        .unwrap();
    store.enqueue("remote", &[op("op", 1)]).unwrap();
    let lease = store.claim_next("remote", 10, 100).unwrap().unwrap();
    for update in [
        change("facts", "present", None, Some(json!(1))),
        change("facts", "absent", Some(Value::Null), Some(json!(2))),
    ] {
        assert!(matches!(
            store
                .complete_with_observations(&lease, 20, &[update])
                .unwrap(),
            PublicationOutcome::ObservationChanged { .. }
        ));
    }
    assert_eq!(
        store
            .complete_with_observations(
                &lease,
                20,
                &[
                    change("facts", "present", Some(Value::Null), None),
                    change("facts", "absent", None, Some(Value::Null))
                ]
            )
            .unwrap(),
        PublicationOutcome::Applied
    );
    assert_eq!(
        store.path_observations::<Value>("facts").unwrap(),
        std::collections::HashMap::from([("absent".into(), Value::Null)])
    );
}

#[test]
fn stale_or_replaced_resource_owner_cannot_publish_observations() {
    for another_key in [false, true] {
        let (_, store) = store();
        store
            .enqueue("remote", &[PlannedWork::new("a", "shared", json!(1))])
            .unwrap();
        let old = store.claim_key("remote", "a", 10, 10).unwrap().unwrap();
        let key = if another_key { "b" } else { "a" };
        store
            .enqueue("remote", &[PlannedWork::new(key, "shared", json!(2))])
            .unwrap();
        let newer = store.claim_key("remote", key, 100, 100).unwrap().unwrap();
        assert_eq!(
            store
                .complete_with_observations(
                    &old,
                    101,
                    &[change("facts", "path", None, Some(json!("stale")))]
                )
                .unwrap(),
            PublicationOutcome::SupersededLease
        );
        assert!(
            store
                .path_observations::<Value>("facts")
                .unwrap()
                .is_empty()
        );
        assert!(
            store.renew(&newer, 102, 100).unwrap(),
            "stale publication cannot release another resource owner"
        );
        assert_eq!(
            store
                .complete_with_observations(
                    &newer,
                    103,
                    &[change("facts", "path", None, Some(json!("new")))]
                )
                .unwrap(),
            PublicationOutcome::Applied
        );
    }
}

#[test]
fn duplicate_changes_are_rejected_without_acknowledging_work() {
    let (_, store) = store();
    store.enqueue("remote", &[op("op", 1)]).unwrap();
    let lease = store.claim_next("remote", 10, 100).unwrap().unwrap();
    let changes = [
        change("facts", "a", None, Some(json!(1))),
        change("facts", "a", Some(json!(1)), None),
    ];
    assert!(
        store
            .complete_with_observations(&lease, 20, &changes)
            .is_err()
    );
    assert!(
        store
            .path_observations::<Value>("facts")
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.status("remote").unwrap().running, 1);
}

#[test]
fn publication_requires_the_claimed_resource_identity() {
    let (_, store) = store();
    store.enqueue("remote", &[op("op", 1)]).unwrap();
    let lease = store.claim_next("remote", 10, 100).unwrap().unwrap();
    let mut wrong = lease.clone();
    wrong.work.resource = "different-resource".into();
    assert_eq!(
        store
            .complete_with_observations(&wrong, 20, &[change("facts", "a", None, Some(json!(1)))])
            .unwrap(),
        PublicationOutcome::SupersededLease
    );
    assert!(
        store
            .path_observations::<Value>("facts")
            .unwrap()
            .is_empty()
    );
    assert!(store.renew(&lease, 21, 100).unwrap());
}

#[test]
fn ordinary_mutation_and_executor_cleanup_reject_a_changed_resource_proof() {
    for operation in ["checkpoint", "finish", "executor"] {
        let (_, store) = store();
        store.enqueue("remote", &[op("op", 1)]).unwrap();
        let lease = store
            .claim_next("remote", now_ms(), 120_000)
            .unwrap()
            .unwrap();
        let mut wrong = lease.clone();
        wrong.work.resource = "different-resource".into();
        match operation {
            "checkpoint" => assert!(!store.checkpoint(&wrong, &json!("bad")).unwrap()),
            "finish" => assert!(
                !store
                    .finish(&wrong, WorkResult::Complete, now_ms())
                    .unwrap()
            ),
            _ => assert_eq!(
                store
                    .execute_with_observations(&wrong, || (
                        WorkResult::Complete,
                        vec![change("facts", "a", None, Some(json!(1)))]
                    ))
                    .unwrap()
                    .1,
                PublicationOutcome::SupersededLease
            ),
        }
        assert!(
            store
                .path_observations::<Value>("facts")
                .unwrap()
                .is_empty()
        );
        assert_eq!(store.status("remote").unwrap().running, 1);
        assert!(store.renew(&lease, now_ms(), 120_000).unwrap());
    }
}

#[test]
fn superseded_publication_executor_releases_its_old_resource_without_publishing() {
    let (_, store) = store();
    let now = now_ms();
    store.enqueue("remote", &[op("op", 1)]).unwrap();
    let old = store.claim_next("remote", now, 120_000).unwrap().unwrap();
    store.enqueue("remote", &[op("op", 2)]).unwrap();
    assert!(
        store
            .claim_next("remote", now_ms(), 120_000)
            .unwrap()
            .is_none()
    );
    let (_, outcome) = store
        .execute_with_observations(&old, || {
            (
                WorkResult::Complete,
                vec![change("facts", "a", None, Some(json!(1)))],
            )
        })
        .unwrap();
    assert_eq!(outcome, PublicationOutcome::SupersededLease);
    assert!(
        store
            .path_observations::<Value>("facts")
            .unwrap()
            .is_empty()
    );
    let newer = store
        .claim_next("remote", now_ms(), 120_000)
        .unwrap()
        .expect("finished superseded execution must release only its old resource");
    assert_eq!(newer.work.payload, json!({"revision":2}));
    assert!(store.renew(&newer, now_ms(), 120_000).unwrap());
}

#[test]
fn selected_malformed_observation_rolls_back_publication_and_retains_progress() {
    let (root, store) = store();
    store.enqueue("remote", &[op("op", 1)]).unwrap();
    store
        .observe_paths("facts", &[("bad".into(), json!(1))], &[])
        .unwrap();
    rusqlite::Connection::open(root.join("work.sqlite")).unwrap().execute("UPDATE sync_path_observations SET payload='invalid json' WHERE scope='facts' AND path='bad'", []).unwrap();
    let lease = store.claim_next("remote", 10, 100).unwrap().unwrap();
    store.checkpoint(&lease, &json!("effect applied")).unwrap();
    assert!(
        store
            .complete_with_observations(
                &lease,
                20,
                &[
                    change("new", "a", None, Some(json!(1))),
                    change("facts", "bad", Some(json!(1)), None)
                ]
            )
            .is_err()
    );
    assert!(store.path_observations::<Value>("new").unwrap().is_empty());
    assert_eq!(store.status("remote").unwrap().running, 1);
    assert!(store.renew(&lease, 21, 100).unwrap());
    assert!(
        store
            .finish(
                &lease,
                WorkResult::Retry("repair selected proof".into()),
                22
            )
            .unwrap()
    );
    assert_eq!(
        store
            .claim_next("remote", 100_000, 100)
            .unwrap()
            .unwrap()
            .progress,
        Some(json!("effect applied"))
    );
}

#[test]
fn sql_failure_mid_publication_rolls_back_both_observations_and_completion() {
    for fail_at_ack in [false, true] {
        let (root, store) = store();
        store.enqueue("remote", &[op("op", 1)]).unwrap();
        let lease = store.claim_next("remote", 10, 100).unwrap().unwrap();
        let connection = rusqlite::Connection::open(root.join("work.sqlite")).unwrap();
        connection.execute_batch(if fail_at_ack {
        "CREATE TRIGGER fail_publication BEFORE UPDATE ON sync_work WHEN NEW.state='complete' BEGIN SELECT RAISE(ABORT,'acknowledgement failure'); END;"
    } else {
        "CREATE TRIGGER fail_publication BEFORE INSERT ON sync_path_observations WHEN NEW.scope='second' BEGIN SELECT RAISE(ABORT,'publication failure'); END;"
    }).unwrap();
        let changes = [
            change("first", "a", None, Some(json!(1))),
            change("second", "b", None, Some(json!(2))),
        ];
        assert!(
            store
                .complete_with_observations(&lease, 20, &changes)
                .is_err()
        );
        assert!(
            store
                .path_observations::<Value>("first")
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .path_observations::<Value>("second")
                .unwrap()
                .is_empty()
        );
        assert_eq!(store.status("remote").unwrap().running, 1);
        assert!(store.renew(&lease, 21, 100).unwrap());
        connection
            .execute_batch("DROP TRIGGER fail_publication")
            .unwrap();
        assert_eq!(
            store
                .complete_with_observations(&lease, 22, &changes)
                .unwrap(),
            PublicationOutcome::Applied
        );
    }
}

#[test]
fn observation_executor_shares_finish_rules_and_requires_success_before_publication() {
    for result in [
        WorkResult::Complete,
        WorkResult::Retry("later".into()),
        WorkResult::Conflict("review".into()),
    ] {
        let (_, store) = store();
        store.enqueue("remote", &[op("op", 1)]).unwrap();
        let lease = store
            .claim_next("remote", now_ms(), 120_000)
            .unwrap()
            .unwrap();
        let successful = matches!(result, WorkResult::Complete);
        let (_, outcome) = store
            .execute_with_observations(&lease, || {
                (
                    result,
                    if successful {
                        vec![change("facts", "a", None, Some(json!(1)))]
                    } else {
                        Vec::new()
                    },
                )
            })
            .unwrap();
        assert_eq!(outcome, PublicationOutcome::Applied);
        assert_eq!(
            store.path_observations::<Value>("facts").unwrap().len(),
            usize::from(successful)
        );
        assert_eq!(store.status("remote").unwrap().running, 0);
    }
    let (_, store) = store();
    store.enqueue("remote", &[op("invalid", 1)]).unwrap();
    let lease = store
        .claim_next("remote", now_ms(), 120_000)
        .unwrap()
        .unwrap();
    assert!(
        store
            .execute_with_observations(&lease, || (
                WorkResult::Retry("later".into()),
                vec![change("facts", "a", None, Some(json!(1)))]
            ))
            .is_err()
    );
    assert!(
        store
            .path_observations::<Value>("facts")
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.status("remote").unwrap().running, 1);
}
