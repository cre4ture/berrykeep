use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

struct SummaryCounter(Arc<AtomicUsize>);
impl tracing::Subscriber for SummaryCounter {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().fields().field("conflicts").is_some() {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn seed_conflict(work: &CfapiWork, key: &str) {
    work.store
        .enqueue(
            MATERIALIZATION_SCOPE,
            &[PlannedWork::new(
                key,
                key,
                serde_json::to_value(Materialization {
                    actions: vec![file(key)],
                    availability: ContentAvailability::MetadataOnly,
                })
                .unwrap(),
            )],
        )
        .unwrap();
    let lease = work
        .store
        .claim_key(MATERIALIZATION_SCOPE, key, now_ms(), 120_000)
        .unwrap()
        .unwrap();
    work.store
        .finish(
            &lease,
            WorkResult::Conflict("needs review".into()),
            now_ms(),
        )
        .unwrap();
}

#[test]
fn idle_materialization_reports_conflicts_once_and_rearms_after_clear() {
    let work = CfapiWork::new(
        root(),
        uuid::Uuid::nil(),
        WorkStore::open(":memory:").unwrap(),
        RemoteAppliedTracker::default(),
    )
    .unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    tracing::subscriber::with_default(SummaryCounter(count.clone()), || {
        work.drain_materialization().unwrap();
        seed_conflict(&work, "first");
        for _ in 0..5 {
            work.clone().drain_materialization().unwrap();
        }
        assert_eq!(
            count.load(Ordering::Relaxed),
            1,
            "unchanged conflicts must not log at every monitor wake"
        );
        work.store.cancel(MATERIALIZATION_SCOPE, "first").unwrap();
        work.drain_materialization().unwrap();
        seed_conflict(&work, "second");
        for _ in 0..5 {
            work.drain_materialization().unwrap();
        }
        assert_eq!(
            count.load(Ordering::Relaxed),
            2,
            "a later conflict must become visible again"
        );
    });
}
