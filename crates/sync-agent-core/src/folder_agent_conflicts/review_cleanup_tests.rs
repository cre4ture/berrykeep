use super::*;
use crate::sync_work::{PlannedWork, WorkResult, WorkStore, now_ms};
use axum::{Router, http::StatusCode, routing::post};

fn publish_queued_review(state: &StartupStateStore) {
    let journal = WorkStore::open(state.path.with_file_name("sync-work.sqlite")).unwrap();
    let job = PlannedWork::new(
        "1:file",
        "file",
        serde_json::json!({
            "path":"file",
            "entry":sync_core::NamespaceEntry::file("file", "r2", "remote"),
            "startup":false,
            "availability":"Complete",
            "precondition_recorded":true
        }),
    );
    journal.enqueue("folder-materialization", &[job]).unwrap();
    let lease = journal
        .claim_next("folder-materialization", now_ms(), 120_000)
        .unwrap()
        .unwrap();
    journal
        .finish(
            &lease,
            WorkResult::Conflict("new local change".into()),
            now_ms(),
        )
        .unwrap();
    let review = journal
        .conflict_detail("folder-materialization", "1:file")
        .unwrap()
        .unwrap();
    state
        .upsert_conflict(
            "file",
            "queued_remote_materialization",
            &serde_json::to_string(&review).unwrap(),
        )
        .unwrap();
}

#[tokio::test]
async fn legacy_resolution_rpc_cannot_erase_a_newer_queued_review() {
    for replace_during_rpc in [true, false] {
        let root = crate::test_support::test_root();
        fs::write(root.join("file"), b"local draft").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server_url = format!("http://{}", listener.local_addr().unwrap());
        let scope = PathScope::new(None);
        let state =
            StartupStateStore::new_with_state_root(&root, &scope, &server_url, &root.join("state"));
        state
            .upsert_conflict("file", "modify_delete_conflict", "old review")
            .unwrap();
        let publisher = state.clone();
        let app = Router::new().route(
            "/api/v1/store/delete",
            post(move || {
                let publisher = publisher.clone();
                async move {
                    // The old action is waiting for this RPC response when the
                    // background worker publishes a different review.
                    if replace_during_rpc {
                        publish_queued_review(&publisher);
                    }
                    StatusCode::NO_CONTENT
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let action_state = state.clone();
        let result = tokio::task::spawn_blocking(move || {
            resolve_conflict_action(
                &root,
                Some(&server_url),
                None,
                None,
                None,
                &scope,
                &action_state,
                "file",
                ConflictResolutionStrategy::KeepRemote,
                false,
                None,
            )
        })
        .await
        .unwrap();
        server.abort();
        let result = result.unwrap();
        if replace_during_rpc {
            assert_eq!(result.removed_conflict_rows, 0);
            let current = state.load_conflict("file").unwrap().unwrap();
            assert_eq!(current.reason, "queued_remote_materialization");
            assert!(conflict_review_token(&current).unwrap().is_some());
        } else {
            assert_eq!(result.removed_conflict_rows, 1);
            assert!(state.load_conflict("file").unwrap().is_none());
        }
    }
}

#[test]
fn missing_captured_conflict_cannot_clear_a_later_review() {
    let root = crate::test_support::test_root();
    let scope = PathScope::new(None);
    let state = StartupStateStore::new_with_state_root(&root, &scope, "test", &root.join("state"));
    let captured = state.load_conflict("file").unwrap();
    assert!(captured.is_none());
    publish_queued_review(&state);
    assert_eq!(
        remove_captured_conflict(&state, captured.as_ref()).unwrap(),
        0
    );
    let current = state.load_conflict("file").unwrap().unwrap();
    assert!(conflict_review_token(&current).unwrap().is_some());
}

#[test]
fn keep_local_clears_only_its_captured_legacy_diagnostic() {
    let root = crate::test_support::test_root();
    fs::write(root.join("file"), b"local draft").unwrap();
    let scope = PathScope::new(None);
    let state = StartupStateStore::new_with_state_root(&root, &scope, "test", &root.join("state"));
    state
        .upsert_conflict("file", "dual_modify_conflict", "old review")
        .unwrap();
    let result = resolve_conflict_action(
        &root,
        None,
        None,
        None,
        None,
        &scope,
        &state,
        "file",
        ConflictResolutionStrategy::KeepLocal,
        false,
        None,
    )
    .unwrap();
    assert_eq!(result.removed_conflict_rows, 1);
    assert!(state.load_conflict("file").unwrap().is_none());
    assert_eq!(fs::read(root.join("file")).unwrap(), b"local draft");
}
