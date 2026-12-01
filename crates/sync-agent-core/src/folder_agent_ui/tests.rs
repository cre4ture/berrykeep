use super::*;
use crate::sync_work::{PlannedWork, WorkConflict, WorkResult, WorkStore, now_ms};

const SCOPE: &str = "folder-materialization";

struct Fixture {
    ui: FolderAgentUiState,
    journal: WorkStore,
    state: StartupStateStore,
    job: PlannedWork,
}

impl Fixture {
    fn new() -> Self {
        let root = crate::test_support::test_root();
        let scope = PathScope::new(None);
        let state = StartupStateStore::new_with_state_root(
            &root,
            &scope,
            "http://127.0.0.1:1",
            &root.join("state"),
        );
        let journal = WorkStore::open(state.path.with_file_name("sync-work.sqlite")).unwrap();
        let modifications =
            ModificationLogStore::from_state_store(&state, &root, &scope, "http://127.0.0.1:1");
        let ui = FolderAgentUiState::new(
            root,
            "test".into(),
            None,
            None,
            None,
            None,
            scope,
            state.clone(),
            modifications,
        );
        let job = PlannedWork::new(
            "1:file",
            "file",
            serde_json::json!({"path":"file","entry":sync_core::NamespaceEntry::file("file","r1","content"),"startup":false,"availability":"Complete","precondition_recorded":true}),
        );
        Self {
            ui,
            journal,
            state,
            job,
        }
    }

    fn conflict(&self) -> WorkConflict {
        self.journal.cancel(SCOPE, &self.job.key).unwrap();
        self.journal
            .enqueue(SCOPE, std::slice::from_ref(&self.job))
            .unwrap();
        let lease = self
            .journal
            .claim_key(SCOPE, &self.job.key, now_ms(), 120_000)
            .unwrap()
            .unwrap();
        self.journal
            .finish(
                &lease,
                WorkResult::Conflict("local changed".into()),
                now_ms(),
            )
            .unwrap();
        let review = self
            .journal
            .conflict_detail(SCOPE, &self.job.key)
            .unwrap()
            .unwrap();
        self.state
            .upsert_conflict(
                "file",
                "queued_remote_materialization",
                &serde_json::to_string(&review).unwrap(),
            )
            .unwrap();
        review
    }

    async fn resolve(&self, token: Option<&str>) -> Response {
        let mut value = serde_json::json!({"path":"file","strategy":"keep-local","delete_conflict_copies":false});
        if let Some(token) = token {
            value["review_token"] = token.into();
        }
        resolve_conflict(
            State(self.ui.clone()),
            Json(serde_json::from_value(value).unwrap()),
        )
        .await
    }
}

#[tokio::test]
async fn listed_conflict_carries_an_opaque_review_token_without_rendering_its_proof() {
    let f = Fixture::new();
    let review = f.conflict();
    let response = list_conflicts(State(f.ui.clone())).await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let item = &body["conflicts"][0];
    assert_eq!(
        item["review_token"].as_str(),
        Some(review.review_token(SCOPE).unwrap().as_str())
    );
    assert!(
        item["details"].get("proof").is_none(),
        "opaque proof leaked into rendered details"
    );
}

#[tokio::test]
async fn stale_listed_choice_cannot_authorize_an_identical_new_conflict() {
    let f = Fixture::new();
    let old = f.conflict();
    let current = f.conflict();
    assert_eq!(old.work, current.work);
    let old_token = old.review_token(SCOPE).unwrap();
    assert_eq!(
        f.resolve(Some(&old_token)).await.status(),
        StatusCode::BAD_REQUEST
    );
    assert!(
        f.journal
            .conflict_detail(SCOPE, &f.job.key)
            .unwrap()
            .unwrap()
            .same_review(&current)
    );
    let token = current.review_token(SCOPE).unwrap();
    assert_eq!(f.resolve(Some(&token)).await.status(), StatusCode::OK);
    assert!(f.state.load_conflict("file").unwrap().is_none());
    assert_eq!(f.journal.status(SCOPE).unwrap().pending, 1);
}

#[tokio::test]
async fn missing_or_replaced_diagnostic_cannot_open_a_legacy_control_bypass() {
    for replaced in [false, true] {
        let f = Fixture::new();
        let review = f.conflict();
        f.state.persist_startup_conflicts(&[]).unwrap();
        if replaced {
            f.state
                .upsert_conflict("file", "modify_delete_conflict", "{}")
                .unwrap();
        }
        assert_eq!(
            f.resolve(None).await.status(),
            StatusCode::BAD_REQUEST,
            "token-less choice bypassed durable queued conflict"
        );
        let token = review.review_token(SCOPE).unwrap();
        assert_eq!(
            f.resolve(Some(&token)).await.status(),
            StatusCode::BAD_REQUEST,
            "stale queued choice fell back to legacy control"
        );
        assert!(
            f.journal
                .conflict_detail(SCOPE, &f.job.key)
                .unwrap()
                .unwrap()
                .same_review(&review)
        );
    }
}

#[tokio::test]
async fn queued_choice_requires_its_listed_token() {
    let f = Fixture::new();
    let review = f.conflict();
    assert_eq!(f.resolve(None).await.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        f.resolve(Some("malformed")).await.status(),
        StatusCode::BAD_REQUEST
    );
    assert!(
        f.journal
            .conflict_detail(SCOPE, &f.job.key)
            .unwrap()
            .unwrap()
            .same_review(&review)
    );
}

#[tokio::test]
async fn diagnostic_path_mismatch_never_offers_queued_choices() {
    let f = Fixture::new();
    let review = f.conflict();
    f.state.remove_conflict("file").unwrap();
    f.state
        .upsert_conflict(
            "other",
            "queued_remote_materialization",
            &serde_json::to_string(&review).unwrap(),
        )
        .unwrap();
    let response = list_conflicts(State(f.ui.clone())).await;
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        body["conflicts"][0]["supported_strategies"],
        serde_json::json!([])
    );
    assert!(body["conflicts"][0]["review_token"].is_null());
    assert!(body["conflicts"][0]["details"].get("proof").is_none());
}
