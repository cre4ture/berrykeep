use super::*;
use crate::sync_work::{PlannedWork, WorkConflict, WorkResult};
use serde_json::json;

fn conflicted() -> (WorkStore, WorkStore, WorkConflict) {
    let path = crate::test_support::test_root().join("work.sqlite");
    let journal = WorkStore::open(&path).unwrap();
    let work = PlannedWork::new("file", "file", json!({"revision":1}));
    journal.enqueue(SCOPE, std::slice::from_ref(&work)).unwrap();
    let lease = journal
        .claim_next(SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    journal
        .finish(
            &lease,
            WorkResult::Conflict("choice required".into()),
            now_ms(),
        )
        .unwrap();
    let control = WorkStore::open(path).unwrap();
    let review = journal.conflict_detail(SCOPE, &work.key).unwrap().unwrap();
    (journal, control, review)
}

#[test]
fn unchanged_conflicts_have_no_work_timer_or_repeated_due_queries() {
    let (journal, _, _) = conflicted();
    let mut schedule = Schedule::new(&journal);
    let queries = std::cell::Cell::new(0);
    for _ in 0..50 {
        assert!(
            schedule
                .refresh_with(|journal| {
                    queries.set(queries.get() + 1);
                    journal.next_ready_at(SCOPE)
                })
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(queries.get(), 1);
}

#[test]
fn external_choices_wake_cached_conflicts_and_own_completion_clears_the_deadline() {
    let (journal, control, work) = conflicted();
    let mut schedule = Schedule::new(&journal);
    assert!(schedule.refresh().unwrap().is_none());
    assert!(
        control
            .authorize_conflict(SCOPE, &work, &json!({"revision":2}))
            .unwrap()
    );
    assert!(
        schedule
            .refresh()
            .unwrap()
            .is_some_and(|deadline| deadline <= Instant::now())
    );
    let lease = journal
        .claim_next(SCOPE, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    journal
        .finish(&lease, WorkResult::Complete, now_ms())
        .unwrap();
    assert!(schedule.refresh().unwrap().is_none());
}

#[test]
fn a_choice_between_due_query_and_cache_publication_cannot_be_lost() {
    let (journal, control, work) = conflicted();
    let mut schedule = Schedule::new(&journal);
    assert!(
        schedule
            .refresh_with(|journal| {
                let old = journal.next_ready_at(SCOPE)?;
                assert!(control.authorize_conflict(SCOPE, &work, &json!({"revision":2}))?);
                Ok(old)
            })
            .unwrap()
            .is_none()
    );
    assert!(
        schedule
            .refresh()
            .unwrap()
            .is_some_and(|deadline| deadline <= Instant::now())
    );
}

#[test]
fn cached_wall_deadlines_are_rebased_against_current_clock_without_a_stale_instant() {
    let instant = Instant::now();
    assert_eq!(
        deadline_for_due(1_000, 500, instant),
        instant + Duration::from_millis(500)
    );
    assert_eq!(deadline_for_due(1_000, 1_500, instant), instant);
}
