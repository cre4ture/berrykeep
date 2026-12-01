use crate::{
    ConflictResolutionResult, ConflictResolutionStrategy, ModificationHistoryPage,
    ModificationLogStore, ModificationOperation, PathScope, StartupStateStore, StoredConflict,
    newest_remote_conflict_copy, resolve_conflict_action,
};
use anyhow::Result;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::http::header::{CONTENT_TYPE, HeaderValue};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const INDEX_HTML: &str = include_str!("folder_agent_ui/index.html");
const APP_CSS: &str = include_str!("folder_agent_ui/app.css");
const APP_JS: &str = include_str!("folder_agent_ui/app.js");
#[cfg(test)]
mod tests;

#[derive(Clone)]
pub struct FolderAgentUiState {
    inner: Arc<FolderAgentUiStateInner>,
}

struct FolderAgentUiStateInner {
    root_dir: PathBuf,
    connection_target: String,
    server_base_url: Option<String>,
    client_bootstrap_json: Option<String>,
    server_ca_pem: Option<String>,
    client_identity_json: Option<String>,
    scope: PathScope,
    state_store: StartupStateStore,
    modification_log_store: ModificationLogStore,
    operation_lock: Mutex<()>,
}

impl FolderAgentUiState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        root_dir: PathBuf,
        connection_target: String,
        server_base_url: Option<String>,
        client_bootstrap_json: Option<String>,
        server_ca_pem: Option<String>,
        client_identity_json: Option<String>,
        scope: PathScope,
        state_store: StartupStateStore,
        modification_log_store: ModificationLogStore,
    ) -> Self {
        Self {
            inner: Arc::new(FolderAgentUiStateInner {
                root_dir,
                connection_target,
                server_base_url,
                client_bootstrap_json,
                server_ca_pem,
                client_identity_json,
                scope,
                state_store,
                modification_log_store,
                operation_lock: Mutex::new(()),
            }),
        }
    }
}

fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(serde_json::json!({ "error": message.into() }))).into_response()
}

pub fn spawn_ui_server(
    listener: std::net::TcpListener,
    state: FolderAgentUiState,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
        {
            Ok(value) => value,
            Err(err) => {
                tracing::warn!("ui: failed to build runtime: {err}");
                return;
            }
        };

        runtime.block_on(async move {
            let listener = match tokio::net::TcpListener::from_std(listener) {
                Ok(value) => value,
                Err(err) => {
                    tracing::warn!("ui: failed to adopt listener: {err}");
                    return;
                }
            };

            let app = router(state);
            if let Err(err) = axum::serve(listener, app).await {
                tracing::warn!("ui: server stopped: {err}");
            }
        })
    })
}

fn router(state: FolderAgentUiState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/ui/app.css", get(app_css))
        .route("/ui/app.js", get(app_js))
        .route("/api/health", get(health))
        .route("/api/info", get(info))
        .route("/api/modifications", get(list_modifications))
        .route("/api/conflicts", get(list_conflicts))
        .route("/api/conflicts/resolve", post(resolve_conflict))
        .with_state(state)
}

async fn health() -> impl IntoResponse {
    StatusCode::OK
}

async fn index() -> Html<String> {
    Html(INDEX_HTML.to_string())
}

async fn app_css() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(
            CONTENT_TYPE,
            HeaderValue::from_static("text/css; charset=utf-8"),
        )],
        APP_CSS,
    )
}

async fn app_js() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(
            CONTENT_TYPE,
            HeaderValue::from_static("application/javascript; charset=utf-8"),
        )],
        APP_JS,
    )
}

#[derive(Debug, Serialize)]
struct InfoResponse {
    root_dir: String,
    connection_target: String,
    prefix: Option<String>,
    state_db_path: String,
    modification_log_db_path: String,
}

async fn info(State(state): State<FolderAgentUiState>) -> impl IntoResponse {
    let inner = state.inner;
    (
        StatusCode::OK,
        Json(InfoResponse {
            root_dir: inner.root_dir.display().to_string(),
            connection_target: inner.connection_target.clone(),
            prefix: inner.scope.remote_prefix().map(ToString::to_string),
            state_db_path: inner.state_store.path.display().to_string(),
            modification_log_db_path: inner.modification_log_store.path().display().to_string(),
        }),
    )
}

#[derive(Debug, Deserialize)]
struct ModificationsQuery {
    limit: Option<usize>,
    before_id: Option<i64>,
    operation: Option<ModificationOperation>,
}

async fn list_modifications(
    State(state): State<FolderAgentUiState>,
    Query(query): Query<ModificationsQuery>,
) -> Response {
    let inner = state.inner.clone();

    let outcome = tokio::task::spawn_blocking(move || -> Result<ModificationHistoryPage> {
        inner
            .modification_log_store
            .list(query.limit, query.before_id, query.operation)
    })
    .await;

    match outcome {
        Ok(Ok(history)) => (StatusCode::OK, Json(history)).into_response(),
        Ok(Err(err)) => error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
        Err(err) => error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

#[derive(Debug, Serialize)]
struct ConflictsResponse {
    conflicts: Vec<ConflictItem>,
}

#[derive(Debug, Serialize)]
struct ConflictItem {
    path: String,
    reason: String,
    created_unix_ms: i64,
    details: serde_json::Value,
    supported_strategies: Vec<ConflictResolutionStrategy>,
    review_token: Option<String>,
}

fn keep_remote_supported(root_dir: &Path, conflict: &StoredConflict) -> bool {
    match conflict.reason.as_str() {
        "dual_modify_conflict" | "dual_modify_missing_baseline" => {
            newest_remote_conflict_copy(root_dir, conflict.path.as_str()).is_ok()
        }
        "modify_delete_conflict" | "add_delete_ambiguous_missing_baseline" => true,
        _ => false,
    }
}

async fn list_conflicts(State(state): State<FolderAgentUiState>) -> Response {
    let inner = state.inner.clone();

    let outcome = tokio::task::spawn_blocking(move || -> Result<Vec<ConflictItem>> {
        let conflicts = inner.state_store.load_conflicts()?;
        let mut items = Vec::with_capacity(conflicts.len());
        for conflict in conflicts {
            let mut details =
                serde_json::from_str::<serde_json::Value>(conflict.details_json.as_str())
                    .unwrap_or_else(|_| serde_json::Value::String(conflict.details_json.clone()));
            let review_token = crate::conflict_review_token(&conflict)?;
            if let Ok(review) =
                serde_json::from_str::<crate::sync_work::WorkConflict>(&conflict.details_json)
            {
                details = serde_json::to_value(&review.work)?;
            }
            let unsupported =
                crate::folder_agent_runtime::materialization::unsupported_conflict(&conflict);
            let mut supported = if unsupported {
                vec![]
            } else {
                vec![ConflictResolutionStrategy::KeepLocal]
            };
            if !unsupported && keep_remote_supported(&inner.root_dir, &conflict) {
                supported.push(ConflictResolutionStrategy::KeepRemote);
            }
            items.push(ConflictItem {
                path: conflict.path,
                reason: conflict.reason,
                created_unix_ms: conflict.created_unix_ms,
                details,
                supported_strategies: supported,
                review_token,
            });
        }
        Ok(items)
    })
    .await;

    match outcome {
        Ok(Ok(conflicts)) => {
            (StatusCode::OK, Json(ConflictsResponse { conflicts })).into_response()
        }
        Ok(Err(err)) => error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
        Err(err) => error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

#[derive(Debug, Deserialize)]
struct ResolveRequest {
    path: String,
    strategy: ConflictResolutionStrategy,
    delete_conflict_copies: Option<bool>,
    review_token: Option<String>,
}

#[derive(Debug, Serialize)]
struct ResolveResponse {
    result: ConflictResolutionResult,
}

async fn resolve_conflict(
    State(state): State<FolderAgentUiState>,
    Json(request): Json<ResolveRequest>,
) -> Response {
    let inner = state.inner.clone();
    let strategy = request.strategy;
    let path = request.path.clone();
    let delete_copies = request.delete_conflict_copies.unwrap_or(false);

    let outcome = tokio::task::spawn_blocking(move || -> Result<ConflictResolutionResult> {
        let _guard = inner
            .operation_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        resolve_conflict_action(
            &inner.root_dir,
            inner.server_base_url.as_deref(),
            inner.client_bootstrap_json.as_deref(),
            inner.server_ca_pem.as_deref(),
            inner.client_identity_json.as_deref(),
            &inner.scope,
            &inner.state_store,
            path.as_str(),
            strategy,
            delete_copies,
            request.review_token.as_deref(),
        )
    })
    .await;

    match outcome {
        Ok(Ok(result)) => (StatusCode::OK, Json(ResolveResponse { result })).into_response(),
        Ok(Err(err)) => error_response(StatusCode::BAD_REQUEST, err.to_string()),
        Err(err) => error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}
