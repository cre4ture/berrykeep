use super::*;
use crate::sync_work::{PlannedWork, WorkResult, WorkStore, now_ms};
use serde_json::json;
use std::sync::mpsc::Receiver;

fn configured(executor: bool) -> (WorkStore, Receiver<Event>) {
    let path = crate::test_support::test_root().join("work.sqlite");
    let mut store = if executor {
        WorkStore::open_for_executor(path)
    } else {
        WorkStore::open(path)
    }
    .unwrap();
    let (service, events) = RenewalService::for_test(Arc::downgrade(&store.connection));
    store.renewal = Arc::new(service);
    (store, events)
}

fn lease(store: &WorkStore, key: &str) -> super::super::WorkLease {
    store
        .enqueue("scope", &[PlannedWork::new(key, key, json!({"desired":1}))])
        .unwrap();
    store
        .claim_key("scope", key, now_ms(), 50)
        .unwrap()
        .unwrap()
}

fn wait_for(events: &Receiver<Event>, predicate: impl Fn(&Event) -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let event = events
            .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
            .expect("heartbeat event deadline");
        if predicate(&event) {
            return;
        }
    }
}

fn until(store: &WorkStore, resource: &str) -> i64 {
    store
        .lock()
        .unwrap()
        .query_row(
            "SELECT lease_until FROM sync_work_resources WHERE resource=?1",
            [resource],
            |row| row.get(0),
        )
        .unwrap()
}

#[test]
fn one_worker_serves_short_executions_and_clones_without_idle_ticks() {
    let (store, events) = configured(false);
    for number in 0..50 {
        let item = lease(&store, &format!("item-{number}"));
        assert!(
            store
                .clone()
                .execute(&item, || WorkResult::Complete)
                .unwrap()
                .1
        );
    }
    assert_eq!(store.renewal.barrier().unwrap(), 0);
    let recorded = events.try_iter().collect::<Vec<_>>();
    assert_eq!(
        recorded
            .iter()
            .filter(|event| matches!(event, Event::Started))
            .count(),
        1
    );
    assert!(recorded.iter().any(|event| matches!(event, Event::Idle)));
    assert!(
        events.recv_timeout(Duration::from_millis(30)).is_err(),
        "idle service must have no renewal timer"
    );
}

#[test]
fn renewal_remains_active_through_finalization_and_after_supersession() {
    let (store, events) = configured(false);
    let item = lease(&store, "item");
    let initial = until(&store, "item");
    store.execute_with_finalizer(&item, || (), |_| {
        store.enqueue("scope", &[PlannedWork::new("item", "item", json!({"desired":2}))])?;
        wait_for(&events, |event| matches!(event, Event::Renewed(keys) if keys.contains(&"item".to_owned())));
        assert!(until(&store, "item") > initial, "old effect still owns its resource even though desired generation changed");
        assert!(store.claim_key("scope", "item", initial + 1, 50)?.is_none());
        assert!(!store.finish(&item, WorkResult::Complete, now_ms())?);
        Ok(())
    }).unwrap();
    assert!(
        store
            .claim_key("scope", "item", now_ms(), 50)
            .unwrap()
            .is_some()
    );
}

#[test]
fn panic_unregisters_renewal_and_does_not_pin_the_abandoned_claim() {
    let (store, events) = configured(false);
    let item = lease(&store, "panic");
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = store.execute(&item, || {
            wait_for(&events, |event| matches!(event, Event::Renewed(_)));
            panic!("injected effect panic");
        });
    }));
    assert!(result.is_err());
    assert_eq!(store.renewal.barrier().unwrap(), 0);
    let remaining = events.try_iter().collect::<Vec<_>>();
    assert!(
        remaining
            .iter()
            .any(|event| matches!(event, Event::Stopped))
    );
    let expires = until(&store, "panic");
    assert!(events.recv_timeout(Duration::from_millis(30)).is_err());
    assert!(
        store
            .claim_key("scope", "panic", expires, 50)
            .unwrap()
            .is_some()
    );
}

#[test]
fn renewal_worker_does_not_retain_executor_ownership() {
    let (store, events) = configured(true);
    let item = lease(&store, "recovery");
    let registration = store.renewal.register(&item).unwrap();
    wait_for(&events, |event| matches!(event, Event::Renewed(_)));
    let path = store.path().to_owned();
    drop(store);
    let recovered = WorkStore::open_for_executor(path)
        .expect("renewal service must not own the executor sidecar");
    assert!(
        recovered
            .claim_next("scope", now_ms(), 50)
            .unwrap()
            .is_some()
    );
    drop(registration);
}

#[test]
fn command_churn_and_old_stops_cannot_starve_or_unregister_live_renewal() {
    let (store, events) = configured(false);
    let item = lease(&store, "anchor");
    let registration = store.renewal.register(&item).unwrap();
    std::thread::scope(|scope| {
        let service = store.renewal.clone();
        let proof = item.clone();
        let running = Arc::new(std::sync::atomic::AtomicBool::new(true));
        struct StopProducer(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for StopProducer {
            fn drop(&mut self) {
                self.0.store(false, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let _stop_on_panic = StopProducer(running.clone());
        let producing = running.clone();
        let producer = scope.spawn(move || {
            while producing.load(std::sync::atomic::Ordering::Relaxed) {
                drop(service.register(&proof).unwrap());
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        wait_for(&events, |event| matches!(event, Event::Renewed(_)));
        running.store(false, std::sync::atomic::Ordering::Relaxed);
        producer.join().unwrap();
    });
    assert_eq!(store.renewal.barrier().unwrap(), 1);
    events.try_iter().for_each(drop);
    wait_for(
        &events,
        |event| matches!(event, Event::Renewed(keys) if keys.contains(&"anchor".to_owned())),
    );
    drop(registration);
}

#[test]
fn transient_sql_failure_keeps_registration_for_the_next_renewal() {
    let (store, events) = configured(false);
    let item = lease(&store, "retry");
    let initial = until(&store, "retry");
    store
        .lock()
        .unwrap()
        .busy_timeout(Duration::from_millis(5))
        .unwrap();
    let blocker = Connection::open(store.path()).unwrap();
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    let registration = store.renewal.register(&item).unwrap();
    wait_for(&events, |event| matches!(event, Event::Failed));
    blocker.execute_batch("COMMIT").unwrap();
    wait_for(
        &events,
        |event| matches!(event, Event::Renewed(keys) if keys.contains(&"retry".to_owned())),
    );
    assert!(until(&store, "retry") > initial);
    drop(registration);
}

#[test]
fn invalid_renewal_duration_cannot_shorten_the_resource_claim() {
    let (store, _) = configured(false);
    let item = lease(&store, "duration");
    let initial = until(&store, "duration");
    for duration in [0, -1] {
        assert!(store.renew(&item, now_ms(), duration).is_err());
        assert_eq!(until(&store, "duration"), initial);
    }
}
