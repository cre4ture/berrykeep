use super::*;

fn conflict(store: &WorkStore, job: &PlannedWork) -> WorkConflict {
    store.enqueue("scope", std::slice::from_ref(job)).unwrap();
    let lease = store
        .claim_key("scope", &job.key, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    store
        .checkpoint(&lease, &json!({"accepted":"receipt"}))
        .unwrap();
    assert!(
        store
            .finish(
                &lease,
                WorkResult::Conflict("review required".into()),
                now_ms()
            )
            .unwrap()
    );
    store.conflict_detail("scope", &job.key).unwrap().unwrap()
}

#[test]
fn identical_conflict_after_cancel_cannot_revive_an_old_review() {
    let (_, store) = store();
    let job = op("a", 1);
    let old = conflict(&store, &job);
    store.cancel("scope", &job.key).unwrap();
    let current = conflict(&store, &job);
    assert_eq!(old.work, current.work);
    assert_ne!(
        old.review_token("scope").unwrap(),
        current.review_token("scope").unwrap()
    );
    assert!(
        !store
            .authorize_conflict("scope", &old, &json!({"revision":2}))
            .unwrap()
    );
    assert!(!store.complete_conflict("scope", &old).unwrap());
    assert!(
        store
            .conflict_detail("scope", &job.key)
            .unwrap()
            .unwrap()
            .same_review(&current)
    );
    assert!(
        store
            .authorize_conflict("scope", &current, &json!({"revision":2}))
            .unwrap()
    );
}

#[test]
fn completed_or_authorized_conflict_gets_a_new_occurrence_on_reentry() {
    for complete in [false, true] {
        let (_, store) = store();
        let job = op("a", 1);
        let old = conflict(&store, &job);
        if complete {
            assert!(store.complete_conflict("scope", &old).unwrap());
            store.rearm_completed("scope", &job.key).unwrap();
        } else {
            assert!(
                store
                    .authorize_conflict("scope", &old, &job.payload)
                    .unwrap()
            );
        }
        let current = conflict(&store, &job);
        assert!(!old.same_review(&current));
        assert!(!store.complete_conflict("scope", &old).unwrap());
        assert!(
            !store
                .authorize_conflict("scope", &old, &job.payload)
                .unwrap()
        );
        assert!(store.complete_conflict("scope", &current).unwrap());
    }
}

#[test]
fn pruned_and_reinserted_key_cannot_recreate_the_old_review() {
    let (_, store) = store();
    let job = op("a", 1);
    let old = conflict(&store, &job);
    store.cancel("scope", &job.key).unwrap();
    assert_eq!(store.prune(now_ms().saturating_add(1), 0).unwrap(), 1);
    let current = conflict(&store, &job);
    assert!(!old.same_review(&current));
    assert!(!store.complete_conflict("scope", &old).unwrap());
    assert!(store.complete_conflict("scope", &current).unwrap());
}

#[test]
fn conflict_controls_compare_the_whole_review_and_ignore_diagnostic_reason() {
    let (_, store) = store();
    let job = op("a", 1);
    let review = conflict(&store, &job);
    for field in ["key", "resource", "payload", "dependencies", "proof"] {
        let mut changed = review.clone();
        match field {
            "key" => changed.work.key = "different".into(),
            "resource" => changed.work.resource = "different".into(),
            "payload" => changed.work.payload = json!({"revision":2}),
            "dependencies" => changed.work.depends_on.push("different".into()),
            _ => {
                let mut value = serde_json::to_value(&changed).unwrap();
                value["proof"] = "forged".into();
                changed = serde_json::from_value(value).unwrap();
            }
        }
        assert!(
            !store.complete_conflict("scope", &changed).unwrap(),
            "{field}"
        );
        assert!(
            !store
                .authorize_conflict("scope", &changed, &json!({"revision":9}))
                .unwrap(),
            "{field}"
        );
        assert!(
            store
                .conflict_detail("scope", &job.key)
                .unwrap()
                .unwrap()
                .same_review(&review)
        );
    }
    assert!(!store.complete_conflict("other-scope", &review).unwrap());
    let mut diagnostic = review.clone();
    diagnostic.reason = "different diagnostic text".into();
    assert!(diagnostic.same_review(&review));
    assert_eq!(
        diagnostic.review_token("scope").unwrap(),
        review.review_token("scope").unwrap()
    );
    assert!(
        store
            .authorize_conflict("scope", &diagnostic, &job.payload)
            .unwrap()
    );
}

#[test]
fn unchanged_plans_and_reopen_preserve_a_required_review_proof() {
    let (root, store) = store();
    let job = op("a", 1);
    let review = conflict(&store, &job);
    store
        .reconcile("scope", std::slice::from_ref(&job))
        .unwrap();
    store
        .enqueue_once("scope", std::slice::from_ref(&job))
        .unwrap();
    let reopened = WorkStore::open(root.join("work.sqlite")).unwrap();
    assert!(
        reopened
            .conflict_detail("scope", &job.key)
            .unwrap()
            .unwrap()
            .same_review(&review)
    );
    let mut old_format = serde_json::to_value(review).unwrap();
    old_format.as_object_mut().unwrap().remove("proof");
    assert!(serde_json::from_value::<WorkConflict>(old_format).is_err());
}

#[test]
fn stale_finish_cannot_rotate_a_newer_conflict_proof() {
    let (_, store) = store();
    let job = op("a", 1);
    let review = conflict(&store, &job);
    store
        .authorize_conflict("scope", &review, &job.payload)
        .unwrap();
    let old = store
        .claim_key("scope", &job.key, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    let replacement = op("a", 2);
    store
        .enqueue("scope", std::slice::from_ref(&replacement))
        .unwrap();
    assert!(
        !store
            .finish(&old, WorkResult::Conflict("stale".into()), now_ms())
            .unwrap()
    );
    let current = conflict(&store, &replacement);
    assert!(
        !store
            .finish(&old, WorkResult::Conflict("stale again".into()), now_ms())
            .unwrap()
    );
    assert!(
        store
            .conflict_detail("scope", &job.key)
            .unwrap()
            .unwrap()
            .same_review(&current)
    );
}

#[test]
fn concurrent_schema_upgrade_assigns_each_legacy_conflict_proof_once() {
    let (root, store) = store();
    let original = conflict(&store, &op("a", 1));
    drop(store);
    let path = root.join("work.sqlite");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("ALTER TABLE sync_work DROP COLUMN conflict_nonce; PRAGMA user_version=4;")
        .unwrap();
    let barrier = std::sync::Barrier::new(4);
    let reviews = std::thread::scope(|threads| {
        let handles = (0..4)
            .map(|_| {
                threads.spawn(|| {
                    barrier.wait();
                    WorkStore::open(&path)
                        .unwrap()
                        .conflict_detail("scope", "a")
                        .unwrap()
                        .unwrap()
                })
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert!(!reviews[0].same_review(&original));
    assert!(reviews.iter().all(|review| review.same_review(&reviews[0])));
    let reopened = WorkStore::open(path).unwrap();
    assert!(
        reopened
            .conflict_detail("scope", "a")
            .unwrap()
            .unwrap()
            .same_review(&reviews[0])
    );
    assert!(
        reopened
            .authorize_conflict("scope", &reviews[0], &json!({"revision":2}))
            .unwrap()
    );
}

#[test]
fn competing_controls_can_consume_a_review_only_once() {
    let (root, store) = store();
    let review = conflict(&store, &op("a", 1));
    let path = root.join("work.sqlite");
    let barrier = std::sync::Barrier::new(2);
    let results = std::thread::scope(|threads| {
        let handles = (0..2)
            .map(|index| {
                let review = &review;
                let path = &path;
                let barrier = &barrier;
                threads.spawn(move || {
                    let control = WorkStore::open(path).unwrap();
                    barrier.wait();
                    if index == 0 {
                        control.complete_conflict("scope", review).unwrap()
                    } else {
                        control
                            .authorize_conflict("scope", review, &json!({"revision":2}))
                            .unwrap()
                    }
                })
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(results.into_iter().filter(|applied| *applied).count(), 1);
}
