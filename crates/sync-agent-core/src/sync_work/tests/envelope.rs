use super::*;

#[test]
fn scope_envelope_stamp_ignores_execution_but_tracks_real_envelope_and_membership_writers() {
    let (_, store) = store();
    let scope = "a";
    let initial = store.envelope_stamp(scope).unwrap();
    let item = op("one", 1);
    store.enqueue(scope, std::slice::from_ref(&item)).unwrap();
    let enqueued = store.envelope_stamp(scope).unwrap();
    assert_ne!(initial, enqueued);
    store.enqueue(scope, std::slice::from_ref(&item)).unwrap();
    store
        .enqueue_once(scope, std::slice::from_ref(&item))
        .unwrap();
    assert_eq!(enqueued, store.envelope_stamp(scope).unwrap());
    store.enqueue("unrelated", &[op("other", 1)]).unwrap();
    assert_eq!(enqueued, store.envelope_stamp(scope).unwrap());
    let lease = store.claim_next(scope, 100, 50).unwrap().unwrap();
    store.checkpoint(&lease, &json!({"phase":1})).unwrap();
    store.renew(&lease, 101, 50).unwrap();
    store
        .finish(&lease, WorkResult::Conflict("unsupported".into()), 102)
        .unwrap();
    assert_eq!(enqueued, store.envelope_stamp(scope).unwrap());
    let reviewed = store.conflict_detail(scope, &item.key).unwrap().unwrap();
    store
        .authorize_conflict(scope, &reviewed, &json!({"revision":2}))
        .unwrap();
    let authorized = store.envelope_stamp(scope).unwrap();
    assert_ne!(enqueued, authorized);
    let lease = store.claim_next(scope, 200, 50).unwrap().unwrap();
    store.finish(&lease, WorkResult::Complete, 201).unwrap();
    assert_eq!(authorized, store.envelope_stamp(scope).unwrap());
    store.rearm_completed(scope, "one").unwrap();
    let rearmed = store.envelope_stamp(scope).unwrap();
    assert_ne!(authorized, rearmed);
    store.cancel(scope, "one").unwrap();
    let cancelled = store.envelope_stamp(scope).unwrap();
    assert_ne!(rearmed, cancelled);
    store.enqueue(scope, &[op("one", 2)]).unwrap();
    assert_ne!(cancelled, store.envelope_stamp(scope).unwrap());
}

#[test]
fn envelope_stamps_share_clone_epochs_detect_control_writes_and_do_not_commit_rollback_epochs() {
    let (root, store) = store();
    let clone = store.clone();
    let initial = store.envelope_stamp("a").unwrap();
    clone.enqueue_once("a", &[op("one", 1)]).unwrap();
    let current = store.envelope_stamp("a").unwrap();
    assert_ne!(initial, current);
    assert_eq!(current, clone.envelope_stamp("a").unwrap());
    let mut invalid = op("invalid", 2);
    invalid.resource.clear();
    assert!(
        store
            .enqueue("a", &[op("rolled-back", 3), invalid])
            .is_err()
    );
    assert_eq!(current, store.envelope_stamp("a").unwrap());
    let control = WorkStore::open(root.join("work.sqlite")).unwrap();
    control
        .enqueue(
            "a",
            &[PlannedWork::new(
                "one",
                "changed-resource",
                json!({"future":true}),
            )],
        )
        .unwrap();
    assert_ne!(current, store.envelope_stamp("a").unwrap());
    let selected = store
        .active_work_for_keys("a", &["one".into(), "one".into()])
        .unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].resource, "changed-resource");
}

#[test]
fn envelope_stamp_tracks_terminal_prune_and_exact_key_reads_exclude_unrelated_payloads() {
    let (root, store) = store();
    store
        .enqueue_once("a", &[op("one", 1), op("other", 2)])
        .unwrap();
    let lease = store.claim_key("a", "one", 100, 50).unwrap().unwrap();
    store.finish(&lease, WorkResult::Complete, 101).unwrap();
    let before = store.envelope_stamp("a").unwrap();
    assert_eq!(store.prune(200, 0).unwrap(), 1);
    assert_ne!(before, store.envelope_stamp("a").unwrap());
    store
        .enqueue(
            "a",
            &[
                PlannedWork::new("selected", "shared-resource", json!({})),
                PlannedWork::new("other", "shared-resource", json!({})),
            ],
        )
        .unwrap();
    rusqlite::Connection::open(root.join("work.sqlite"))
        .unwrap()
        .execute(
            "UPDATE sync_work SET payload='invalid json' WHERE key='other'",
            [],
        )
        .unwrap();
    assert!(
        store
            .active_work_for_keys("a", &["missing".into()])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .active_work_for_keys("a", &["selected".into()])
            .unwrap()
            .len(),
        1,
        "do not deserialize unrelated siblings sharing a grouped resource"
    );
}

#[test]
fn envelope_delta_is_exact_for_local_growth_and_explicitly_falls_back_for_overflow_or_external_commits()
 {
    let (root, store) = store();
    let initial = store.envelope_stamp("a").unwrap();
    store.enqueue("a", &[op("one", 1), op("two", 2)]).unwrap();
    store.cancel("a", "one").unwrap();
    store
        .enqueue(
            "a",
            &[PlannedWork::new(
                "one",
                "new-resource",
                json!({"revision":3}),
            )],
        )
        .unwrap();
    assert_eq!(
        store.envelope_changed_keys("a", initial).unwrap(),
        Some(vec!["one".into(), "two".into()])
    );
    let current = store.envelope_stamp("a").unwrap();
    assert_eq!(
        store.envelope_changed_keys("a", current).unwrap(),
        Some(vec![])
    );
    for index in 0..80 {
        store
            .enqueue_once("a", &[op(&format!("growth-{index}"), 1)])
            .unwrap();
    }
    assert_eq!(
        store.envelope_changed_keys("a", current).unwrap(),
        None,
        "bounded history requires a full refresh"
    );
    let before_external = store.envelope_stamp("a").unwrap();
    WorkStore::open(root.join("work.sqlite"))
        .unwrap()
        .enqueue("a", &[op("external", 1)])
        .unwrap();
    assert_eq!(
        store.envelope_changed_keys("a", before_external).unwrap(),
        None
    );
}

#[test]
fn a_single_oversized_envelope_event_becomes_full_refresh_without_retaining_its_keys() {
    for items in [
        vec![op(&"x".repeat(70_000), 1)],
        (0..1_025)
            .map(|index| op(&format!("key-{index}"), 1))
            .collect(),
    ] {
        let (_, store) = store();
        let before = store.envelope_stamp("large").unwrap();
        store.enqueue_once("large", &items).unwrap();
        assert_eq!(store.envelope_changed_keys("large", before).unwrap(), None);
        let after = store.envelope_stamp("large").unwrap();
        store.enqueue_once("large", &[op("next", 1)]).unwrap();
        assert_eq!(
            store.envelope_changed_keys("large", after).unwrap(),
            Some(vec!["next".into()])
        );
    }
}
