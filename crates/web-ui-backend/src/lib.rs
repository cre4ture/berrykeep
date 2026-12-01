use anyhow::{Context, Result, anyhow};
use axum::body::Body;
use axum::extract::{Path, Query, Request, State};
use axum::http::header::{
    ACCEPT_RANGES, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_LENGTH,
    CONTENT_RANGE, CONTENT_TYPE, COOKIE, ETAG, HOST, RANGE, RETRY_AFTER, SET_COOKIE,
};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use bytes::Bytes;
use client_sdk::{
    BerryKeepClient, ClientConnectionRouteSnapshot, ClientIdentityMaterial, ClientNode,
    ConnectionBootstrap, ConnectionBootstrapDiagnosticTargets, LatencyProbeComparison,
    LatencyProbeConfig, LatencyProbeResult, RelayMode, RendezvousClientConfig,
    RendezvousControlClient, RendezvousEndpointConnectionState, RendezvousEndpointStatus,
    RequestedRange, StoreIndexMediaFilter, StoreIndexRequestOptions, StoreIndexSortOrder,
    StoreIndexView, StoreIndexViewport, UploadMode,
    berrykeep_client::{DownloadRangeRequest, RelativePathResponse},
    build_client_with_optional_identity_from_planned_target, build_http_client_from_pem,
    build_http_client_with_identity_from_pem, compare_direct_and_relay_latency,
    public_key_fingerprint,
};
use common::{
    logging::{LogBuffer, LogBufferEntry},
    parse_comma_separated_labels,
};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::io::{self, Write};
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;
use tracing::info;
use uuid::Uuid;

const BACKEND_VERSION: &str = env!("CARGO_PKG_VERSION");
const BACKEND_REVISION: &str = git_version::git_version!(
    fallback = "unknown",
    args = ["--tags", "--always", "--dirty=-dirty", "--abbrev=12"]
);
const MAX_FULL_LOGICAL_FILE_GET_BYTES: u64 = 64 * 1024 * 1024;
const WEB_LATENCY_PROBE_TIMEOUT_MIN_MS: u64 = 8_000;
const WEB_LATENCY_PROBE_TIMEOUT_CONNECT_SLACK_MS: u64 = 3_000;
const WEB_LATENCY_PROBE_TIMEOUT_PER_REQUEST_SLACK_MS: u64 = 3_000;
const DEFAULT_DIAGNOSTIC_LOG_WINDOW_SECS: u64 = 3 * 60;
const MAX_DIAGNOSTIC_LOG_WINDOW_SECS: u64 = 60 * 60;
const WEB_API_V1_PREFIX: &str = "/api/v1";
const DIAGNOSTIC_CONTEXT_HEADER: &str = "x-berrykeep-diagnostic-context";
pub const EMBEDDED_WEB_UI_SESSION_HEADER: &str = "x-berrykeep-web-ui-session";
const EMBEDDED_WEB_UI_SESSION_COOKIE: &str = "berrykeep_web_ui_session";
const EMBEDDED_WEB_UI_SESSION_TTL: Duration = Duration::from_secs(15 * 60);

#[cfg(test)]
mod binary_stream_tests;
mod bounded_body;
#[cfg(test)]
mod service_health_tests;
mod web_service_gateway;

#[derive(Clone, Default)]
struct RequestCancellation {
    cancelled: Arc<AtomicBool>,
}

impl RequestCancellation {
    fn new() -> Self {
        Self::default()
    }

    fn flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancelled)
    }

    fn guard(&self) -> RequestCancellationGuard {
        RequestCancellationGuard {
            cancelled: Arc::clone(&self.cancelled),
        }
    }
}

struct RequestCancellationGuard {
    cancelled: Arc<AtomicBool>,
}

impl Drop for RequestCancellationGuard {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Relaxed);
    }
}

pub mod assets {
    mod generated_assets {
        include!(concat!(env!("OUT_DIR"), "/client_ui_assets.rs"));
    }

    pub fn app_html() -> String {
        include_str!(concat!(env!("OUT_DIR"), "/client_ui_index.html")).to_string()
    }

    pub(crate) fn index_html() -> &'static str {
        include_str!(concat!(env!("OUT_DIR"), "/client_ui_index.html"))
    }

    pub(crate) fn app_js() -> &'static str {
        include_str!(concat!(env!("OUT_DIR"), "/client_ui_app.js"))
    }

    pub(crate) fn app_css() -> &'static str {
        include_str!(concat!(env!("OUT_DIR"), "/client_ui_app.css"))
    }

    pub(crate) fn favicon_svg() -> &'static str {
        include_str!("../../../docs/assets/berrykeep-favicon.svg")
    }

    pub(crate) fn extra_asset(path: &str) -> Option<(&'static [u8], &'static str)> {
        generated_assets::asset(path)
    }
}

/// Authorizes one isolated embedded Web UI session without putting credentials in its URL.
///
/// The native host submits this secret only on the initial document request. The router then
/// exchanges it for an HttpOnly, same-site cookie scoped to its ephemeral loopback listener.
#[derive(Clone)]
pub struct EmbeddedWebUiSessionAuthorization {
    token: Arc<str>,
    expires_at: Instant,
}

impl EmbeddedWebUiSessionAuthorization {
    pub fn new() -> Self {
        Self::with_ttl(EMBEDDED_WEB_UI_SESSION_TTL)
    }

    pub fn with_ttl(ttl: Duration) -> Self {
        Self {
            token: Uuid::new_v4().simple().to_string().into(),
            expires_at: Instant::now() + ttl,
        }
    }

    pub fn token(&self) -> &str {
        &self.token
    }

    /// Returns whether this one-time bootstrap authorization will expire within
    /// `window`. Embedded hosts use this to replace a listener before handing a
    /// caller a token that may expire while its WebView is starting.
    pub fn expires_within(&self, window: Duration) -> bool {
        self.expires_at.saturating_duration_since(Instant::now()) <= window
    }

    fn accepts(&self, candidate: Option<&str>) -> bool {
        !self.expires_within(Duration::ZERO)
            && candidate.is_some_and(|candidate| candidate == self.token.as_ref())
    }

    fn cookie(&self) -> Option<HeaderValue> {
        let seconds_remaining = self
            .expires_at
            .saturating_duration_since(Instant::now())
            .as_secs()
            .max(1);
        HeaderValue::from_str(&format!(
            "{EMBEDDED_WEB_UI_SESSION_COOKIE}={}; HttpOnly; SameSite=Strict; Path=/; Max-Age={seconds_remaining}",
            self.token
        ))
        .ok()
    }
}

impl Default for EmbeddedWebUiSessionAuthorization {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for EmbeddedWebUiSessionAuthorization {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EmbeddedWebUiSessionAuthorization")
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct WebUiConfig {
    pub server_url: String,
    pub service_name: String,
    pub server_ca_pem: Option<String>,
    pub client_identity: Option<ClientIdentityMaterial>,
    pub connection_bootstrap: Option<ConnectionBootstrap>,
    pub connection_bootstrap_persistence: Option<WebUiBootstrapPersistence>,
    pub transport_client: Option<BerryKeepClient>,
    pub log_buffer: Option<Arc<LogBuffer>>,
    embedded_session_authorization: Option<EmbeddedWebUiSessionAuthorization>,
}

type PersistBootstrapFn = dyn Fn(&ConnectionBootstrap) -> Result<()> + Send + Sync;

#[derive(Clone)]
pub struct WebUiBootstrapPersistence {
    source: &'static str,
    persist: Arc<PersistBootstrapFn>,
}

impl WebUiBootstrapPersistence {
    pub fn new<F>(source: &'static str, persist: F) -> Self
    where
        F: Fn(&ConnectionBootstrap) -> Result<()> + Send + Sync + 'static,
    {
        Self {
            source,
            persist: Arc::new(persist),
        }
    }

    fn persist(&self, bootstrap: &ConnectionBootstrap) -> Result<()> {
        (self.persist)(bootstrap)
    }

    fn source(&self) -> &'static str {
        self.source
    }
}

impl WebUiConfig {
    pub fn new(server_url: impl Into<String>) -> Self {
        Self {
            server_url: server_url.into(),
            service_name: "berrykeep-web".to_string(),
            server_ca_pem: None,
            client_identity: None,
            connection_bootstrap: None,
            connection_bootstrap_persistence: None,
            transport_client: None,
            log_buffer: None,
            embedded_session_authorization: None,
        }
    }

    pub fn from_client(client: BerryKeepClient) -> Self {
        Self {
            server_url: String::new(),
            service_name: "berrykeep-web".to_string(),
            server_ca_pem: None,
            client_identity: None,
            connection_bootstrap: None,
            connection_bootstrap_persistence: None,
            transport_client: Some(client),
            log_buffer: None,
            embedded_session_authorization: None,
        }
    }

    pub fn with_service_name(mut self, service_name: impl Into<String>) -> Self {
        self.service_name = service_name.into();
        self
    }

    pub fn with_server_ca_pem(mut self, server_ca_pem: impl Into<String>) -> Self {
        self.server_ca_pem = Some(server_ca_pem.into());
        self
    }

    pub fn with_client_identity(mut self, client_identity: ClientIdentityMaterial) -> Self {
        self.client_identity = Some(client_identity);
        self
    }

    pub fn with_connection_bootstrap(mut self, bootstrap: ConnectionBootstrap) -> Self {
        self.connection_bootstrap = Some(bootstrap);
        self
    }

    pub fn with_connection_bootstrap_persistence(
        mut self,
        persistence: WebUiBootstrapPersistence,
    ) -> Self {
        self.connection_bootstrap_persistence = Some(persistence);
        self
    }

    pub fn with_transport_client(mut self, client: BerryKeepClient) -> Self {
        self.transport_client = Some(client);
        self
    }

    pub fn with_log_buffer(mut self, log_buffer: Arc<LogBuffer>) -> Self {
        self.log_buffer = Some(log_buffer);
        self
    }

    pub fn with_embedded_session_authorization(
        mut self,
        authorization: EmbeddedWebUiSessionAuthorization,
    ) -> Self {
        self.embedded_session_authorization = Some(authorization);
        self
    }
}

#[derive(Clone)]
struct WebState {
    map_perf_logging_enabled: bool,
    service_name: String,
    client_cache_scope: Option<String>,
    client_device_identity: WebClientDeviceIdentityView,
    log_buffer: Arc<LogBuffer>,
    gallery_map_upstream_routes: Arc<RwLock<GalleryMapUpstreamRoutes>>,
    web_service_gateway: web_service_gateway::WebServiceGateway,
    runtime: Arc<RwLock<WebRuntime>>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum GalleryMapUpstreamRoute {
    #[default]
    Canonical,
    Legacy,
}

impl GalleryMapUpstreamRoute {
    const fn path(self, endpoint: GalleryMapUpstreamEndpoint) -> &'static str {
        match (self, endpoint) {
            (Self::Canonical, GalleryMapUpstreamEndpoint::Clusters) => "/gallery/map/clusters",
            (Self::Canonical, GalleryMapUpstreamEndpoint::ClusterEntries) => {
                "/gallery/map/cluster-entries"
            }
            (Self::Legacy, GalleryMapUpstreamEndpoint::Clusters) => "/store/map/clusters",
            (Self::Legacy, GalleryMapUpstreamEndpoint::ClusterEntries) => {
                "/store/map/cluster-entries"
            }
        }
    }
}

#[derive(Clone, Copy)]
enum GalleryMapUpstreamEndpoint {
    Clusters,
    ClusterEntries,
}

#[derive(Default)]
struct GalleryMapUpstreamRoutes {
    clusters: GalleryMapUpstreamRoute,
    cluster_entries: GalleryMapUpstreamRoute,
}

struct WebRuntime {
    sdk: BerryKeepClient,
    client: ClientNode,
    rendezvous: Option<WebRendezvousRuntimeConfig>,
    last_rendezvous_probe_error: Option<String>,
    last_rendezvous_probe_statuses: Vec<RendezvousEndpointStatus>,
}

#[derive(Clone)]
struct WebRendezvousRuntimeConfig {
    bootstrap: ConnectionBootstrap,
    client_identity: Option<ClientIdentityMaterial>,
    persistence: Option<WebUiBootstrapPersistence>,
}

pub fn router(config: WebUiConfig) -> Router {
    let embedded_session_authorization = config.embedded_session_authorization.clone();
    let client_cache_scope =
        client_cache_scope(&config.service_name, config.client_identity.as_ref());
    let client_device_identity =
        WebClientDeviceIdentityView::from_identity(config.client_identity.as_ref());
    let sdk = match config.transport_client {
        Some(client) => client,
        None if config.connection_bootstrap.is_some() => config
            .connection_bootstrap
            .as_ref()
            .unwrap()
            .build_client_with_optional_identity(config.client_identity.as_ref())
            .unwrap_or_else(|error| panic!("failed building web ui bootstrap client: {error:#}")),
        None => {
            let server_url =
                Url::parse(config.server_url.trim_end_matches('/')).unwrap_or_else(|error| {
                    panic!("invalid web ui server url {}: {error}", config.server_url)
                });
            match config.client_identity.as_ref() {
                Some(identity) => build_http_client_with_identity_from_pem(
                    config.server_ca_pem.as_deref(),
                    server_url.as_str(),
                    identity,
                )
                .unwrap_or_else(|error| {
                    panic!("failed building web ui authenticated client: {error:#}")
                }),
                None => {
                    build_http_client_from_pem(config.server_ca_pem.as_deref(), server_url.as_str())
                        .unwrap_or_else(|error| panic!("failed building web ui client: {error:#}"))
                }
            }
        }
    };
    let map_perf_logging_enabled = env_flag_is_truthy("BERRYKEEP_MAP_PERF_LOG");
    if map_perf_logging_enabled {
        info!("map performance logging enabled via BERRYKEEP_MAP_PERF_LOG");
    }
    let log_buffer = config
        .log_buffer
        .unwrap_or_else(|| Arc::new(LogBuffer::new(LogBuffer::DEFAULT_DIAGNOSTIC_CAPACITY)));
    let state = WebState {
        map_perf_logging_enabled,
        service_name: config.service_name,
        client_cache_scope,
        client_device_identity,
        log_buffer,
        gallery_map_upstream_routes: Arc::new(RwLock::new(GalleryMapUpstreamRoutes::default())),
        web_service_gateway: web_service_gateway::WebServiceGateway::default(),
        runtime: Arc::new(RwLock::new(WebRuntime {
            sdk: sdk.clone(),
            client: ClientNode::with_client(sdk),
            rendezvous: config
                .connection_bootstrap
                .map(|bootstrap| WebRendezvousRuntimeConfig {
                    bootstrap,
                    client_identity: config.client_identity,
                    persistence: config.connection_bootstrap_persistence,
                }),
            last_rendezvous_probe_error: None,
            last_rendezvous_probe_statuses: Vec::new(),
        })),
    };

    let api_v1 = Router::new()
        .route("/cache-context", get(web_cache_context))
        .route("/device-identity", get(web_device_identity))
        .route("/media/thumbnail", get(web_media_thumbnail))
        .route("/media/cache/retry", post(web_media_cache_retry))
        .route("/maps/config", get(web_map_config))
        .route("/maps/mbtiles-metadata", get(web_map_mbtiles_metadata))
        .route("/maps/logical-file", get(web_map_logical_file))
        .route("/maps/tiles/{z}/{x}/{y}", get(web_map_xyz_tile))
        .route("/maps/vector-tiles/{z}/{x}/{y}", get(web_map_vector_tile))
        .route("/maps/fonts/{fontstack}/{range}", get(web_map_font_range))
        .route("/health", get(web_health))
        .route("/logs", get(web_logs))
        .route("/diagnostics/log-export", get(web_diagnostic_log_export))
        .route("/snapshots", get(web_snapshots))
        .route("/versions", get(web_versions))
        .route(
            "/versions/{key}/restore/{version_id}",
            post(web_version_restore),
        )
        .route("/cluster/status", get(web_cluster_status))
        .route("/cluster/nodes", get(web_cluster_nodes))
        .route("/cluster/task-queues", get(web_cluster_task_queues))
        .route("/cluster/replication/plan", get(web_replication_plan))
        .route("/store/list", get(web_store_list))
        .route("/store/history", get(web_store_history))
        .route("/store/history/restore", post(web_store_history_restore))
        .route("/store/index/delta", get(web_store_index_delta))
        .route("/gallery/map/clusters", get(web_gallery_map_clusters))
        .route(
            "/gallery/map/cluster-entries",
            get(web_gallery_map_cluster_entries),
        )
        // Keep the store-scoped map paths for embedded clients that have not yet migrated.
        .route("/store/map/clusters", get(web_gallery_map_clusters))
        .route(
            "/store/map/cluster-entries",
            get(web_gallery_map_cluster_entries),
        )
        .route("/store/get", get(web_store_get))
        .route("/store/put", post(web_store_put))
        .route("/store/labels", post(web_store_labels))
        .route("/store/rename", post(web_store_rename))
        .route("/store/delete", delete(web_store_delete))
        .route("/store/restore", post(web_store_restore))
        .route("/store/uploads/start", post(web_store_upload_start))
        .route(
            "/store/uploads/{upload_id}/chunk/{index}",
            put(web_store_upload_chunk),
        )
        .route(
            "/store/uploads/{upload_id}/complete",
            post(web_store_upload_complete),
        )
        .route("/store/get-binary", get(web_store_get_binary))
        .route("/store/stream-binary", get(web_store_stream_binary))
        .route("/store/put-binary", post(web_store_put_binary))
        .route("/connection-routes", get(web_connection_routes))
        .route("/web-services", get(web_service_gateway::list_services))
        .route(
            "/web-services/nodes",
            get(web_service_gateway::list_service_nodes),
        )
        .route(
            "/web-services/nodes/{node_id}",
            get(web_service_gateway::list_services_on_node),
        )
        .route(
            "/web-services/{node_id}/{service_id}/launch",
            post(web_service_gateway::launch_service),
        )
        .route(
            "/connection-routes/refresh",
            post(web_refresh_connection_routes),
        )
        .route(
            "/rendezvous",
            get(web_rendezvous).put(web_update_rendezvous),
        )
        .route("/rendezvous/refresh", post(web_refresh_rendezvous))
        .route("/connection-services", get(web_connection_services))
        .route("/latency-test", post(web_latency_test))
        .route("/ping", get(web_ping));

    let legacy_api = Router::new()
        .route("/api/device-identity", get(web_device_identity))
        .route("/media/thumbnail", get(web_media_thumbnail))
        .route("/media/cache/retry", post(web_media_cache_retry))
        .route("/api/maps/config", get(web_map_config))
        .route("/api/maps/mbtiles-metadata", get(web_map_mbtiles_metadata))
        .route("/api/maps/logical-file", get(web_map_logical_file))
        .route("/api/maps/tiles/{z}/{x}/{y}", get(web_map_xyz_tile))
        .route(
            "/api/maps/vector-tiles/{z}/{x}/{y}",
            get(web_map_vector_tile),
        )
        .route(
            "/api/maps/fonts/{fontstack}/{range}",
            get(web_map_font_range),
        )
        .route("/api/health", get(web_health))
        .route("/api/logs", get(web_logs))
        .route(
            "/api/diagnostics/log-export",
            get(web_diagnostic_log_export),
        )
        .route("/api/snapshots", get(web_snapshots))
        .route("/api/versions", get(web_versions))
        .route(
            "/api/versions/{key}/restore/{version_id}",
            post(web_version_restore),
        )
        .route("/api/cluster/status", get(web_cluster_status))
        .route("/api/cluster/nodes", get(web_cluster_nodes))
        .route("/api/cluster/task-queues", get(web_cluster_task_queues))
        .route("/api/cluster/replication/plan", get(web_replication_plan))
        .route("/api/store/list", get(web_store_list))
        .route("/api/store/history", get(web_store_history))
        .route(
            "/api/store/history/restore",
            post(web_store_history_restore),
        )
        .route("/api/store/index/delta", get(web_store_index_delta))
        .route("/api/gallery/map/clusters", get(web_gallery_map_clusters))
        .route(
            "/api/gallery/map/cluster-entries",
            get(web_gallery_map_cluster_entries),
        )
        // Keep the store-scoped map paths for embedded clients that have not yet migrated.
        .route("/api/store/map/clusters", get(web_gallery_map_clusters))
        .route(
            "/api/store/map/cluster-entries",
            get(web_gallery_map_cluster_entries),
        )
        .route("/api/store/get", get(web_store_get))
        .route("/api/store/put", post(web_store_put))
        .route("/api/store/labels", post(web_store_labels))
        .route("/api/store/rename", post(web_store_rename))
        .route("/api/store/delete", delete(web_store_delete))
        .route("/api/store/restore", post(web_store_restore))
        .route("/api/store/uploads/start", post(web_store_upload_start))
        .route(
            "/api/store/uploads/{upload_id}/chunk/{index}",
            put(web_store_upload_chunk),
        )
        .route(
            "/api/store/uploads/{upload_id}/complete",
            post(web_store_upload_complete),
        )
        .route("/api/store/get-binary", get(web_store_get_binary))
        .route("/api/store/stream-binary", get(web_store_stream_binary))
        .route("/api/store/put-binary", post(web_store_put_binary))
        .route("/api/connection-routes", get(web_connection_routes))
        .route(
            "/api/connection-routes/refresh",
            post(web_refresh_connection_routes),
        )
        .route(
            "/api/rendezvous",
            get(web_rendezvous).put(web_update_rendezvous),
        )
        .route("/api/rendezvous/refresh", post(web_refresh_rendezvous))
        .route("/api/connection-services", get(web_connection_services))
        .route("/api/latency-test", post(web_latency_test))
        .route("/api/ping", get(web_ping));

    let app = Router::new()
        .route("/", get(web_static_index))
        .route("/berrykeep-favicon.svg", get(web_static_favicon))
        .nest(WEB_API_V1_PREFIX, api_v1)
        .merge(legacy_api)
        .route("/{*path}", get(web_static_file))
        .with_state(state.clone());

    let app = match embedded_session_authorization {
        Some(authorization) => app.layer(middleware::from_fn_with_state(
            authorization,
            require_embedded_web_ui_session,
        )),
        None => app,
    };
    app.layer(middleware::from_fn(require_same_origin_web_ui_write))
        .layer(middleware::from_fn_with_state(
            state,
            web_service_gateway::dispatch_service_origin,
        ))
}

async fn require_embedded_web_ui_session(
    State(authorization): State<EmbeddedWebUiSessionAuthorization>,
    request: Request,
    next: Next,
) -> Response {
    let preserves_map_asset_cache_control =
        is_embedded_web_ui_cacheable_map_asset_request(request.method(), request.uri().path());
    let supplied_header = request
        .headers()
        .get(EMBEDDED_WEB_UI_SESSION_HEADER)
        .and_then(|value| value.to_str().ok());
    let authorized_by_header = authorization.accepts(supplied_header);
    let authorized_by_cookie = cookie_values(request.headers(), EMBEDDED_WEB_UI_SESSION_COOKIE)
        .any(|value| authorization.accepts(Some(value)));

    if !authorized_by_header && !authorized_by_cookie {
        return StatusCode::UNAUTHORIZED.into_response();
    }

    let mut response = next.run(request).await;
    if !preserves_map_asset_cache_control
        || !response.status().is_success()
        || !response.headers().contains_key(CACHE_CONTROL)
    {
        response
            .headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static("no-store, private"));
    }
    response
        .headers_mut()
        .insert("referrer-policy", HeaderValue::from_static("no-referrer"));
    response.headers_mut().insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    if authorized_by_header && let Some(cookie) = authorization.cookie() {
        response.headers_mut().append(SET_COOKIE, cookie);
    }
    response
}

fn is_embedded_web_ui_cacheable_map_asset_request(method: &Method, path: &str) -> bool {
    if *method != Method::GET {
        return false;
    }

    let Some(asset_path) = path
        .strip_prefix("/api/v1/maps/")
        .or_else(|| path.strip_prefix("/api/maps/"))
    else {
        return false;
    };

    asset_path.starts_with("tiles/")
        || asset_path.starts_with("vector-tiles/")
        || asset_path.starts_with("fonts/")
}

async fn require_same_origin_web_ui_write(request: Request, next: Next) -> Response {
    if is_safe_web_ui_method(request.method()) {
        return next.run(request).await;
    }
    let local_origin = request
        .headers()
        .get(HOST)
        .and_then(|value| value.to_str().ok())
        .and_then(trusted_loopback_origin);
    if !local_origin.is_some_and(|origin| {
        web_service_gateway::request_origin_allowed(request.headers(), &origin)
    }) {
        return error_response(
            StatusCode::FORBIDDEN,
            "cross-origin writes to the local web UI are not allowed",
        );
    }
    next.run(request).await
}

fn trusted_loopback_origin(authority: &str) -> Option<String> {
    let origin = format!("http://{authority}");
    let url = Url::parse(&origin).ok()?;
    if url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    let host = url.host_str()?;
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback());
    loopback.then_some(origin)
}

fn is_safe_web_ui_method(method: &Method) -> bool {
    matches!(
        method,
        &Method::GET | &Method::HEAD | &Method::OPTIONS | &Method::TRACE
    )
}

fn cookie_values<'a>(headers: &'a HeaderMap, name: &'a str) -> impl Iterator<Item = &'a str> {
    headers
        .get_all(COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(move |part| {
            let (candidate_name, value) = part.trim().split_once('=')?;
            (candidate_name == name).then_some(value)
        })
}

fn env_flag_is_truthy(name: &str) -> bool {
    common::legacy_compatibility::var(name)
        .ok()
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

fn unix_ts_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn unix_ts() -> u64 {
    unix_ts_ms() / 1_000
}

#[derive(Debug, Deserialize)]
struct WebStoreListQuery {
    prefix: Option<String>,
    depth: Option<usize>,
    snapshot: Option<String>,
    view: Option<String>,
    offset: Option<usize>,
    limit: Option<usize>,
    sort: Option<String>,
    media_filter: Option<String>,
    captured_from_unix: Option<u64>,
    captured_until_unix: Option<u64>,
    require_labels: Option<String>,
    exclude_labels: Option<String>,
    south: Option<f64>,
    west: Option<f64>,
    north: Option<f64>,
    east: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct WebStoreHistoryQuery {
    prefix: Option<String>,
    depth: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct WebStoreIndexDeltaQuery {
    token: String,
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct WebGalleryMapClustersQuery {
    prefix: Option<String>,
    depth: Option<usize>,
    media_filter: Option<String>,
    captured_from_unix: Option<u64>,
    captured_until_unix: Option<u64>,
    south: f64,
    west: f64,
    north: f64,
    east: f64,
    /// Integral legacy wire field accepted by all deployed nodes.
    zoom: Option<u8>,
    /// Additive fractional camera zoom, ignored by nodes that predate it.
    zoom_precise: Option<f64>,
    require_labels: Option<String>,
    exclude_labels: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WebGalleryMapClusterEntriesQuery {
    query_token: String,
    cluster_id: String,
    offset: Option<usize>,
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct WebStoreGetQuery {
    key: String,
    snapshot: Option<String>,
    version: Option<String>,
    object_id: Option<String>,
    preview_bytes: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct WebStorePutRequest {
    key: String,
    value: String,
}

#[derive(Debug, Deserialize)]
struct WebStoreLabelsRequest {
    path: String,
    labels: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct WebStoreRenameRequest {
    from_path: String,
    to_path: String,
    #[serde(default)]
    overwrite: bool,
}

#[derive(Debug, Deserialize)]
struct WebStoreDeleteQuery {
    key: String,
}

#[derive(Debug, Deserialize)]
struct WebStoreRestoreRequest {
    snapshot: String,
    source_path: String,
    target_path: String,
    #[serde(default)]
    recursive: bool,
}

#[derive(Debug, Deserialize, Serialize)]
struct WebStoreHistoryRestoreEntry {
    path: String,
    restore_source_path: String,
    restore_source_object_id: String,
    restore_version_id: String,
}

#[derive(Debug, Deserialize, Serialize)]
struct WebStoreHistoryRestoreRequest {
    entries: Vec<WebStoreHistoryRestoreEntry>,
}

#[derive(Debug, Deserialize)]
struct WebVersionRestoreRequest {
    #[serde(alias = "target_path")]
    to_path: String,
}

#[derive(Debug, Deserialize)]
struct WebStoreBinaryGetQuery {
    key: String,
    snapshot: Option<String>,
    version: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WebStoreBinaryPutQuery {
    key: String,
}

#[derive(Debug, Deserialize)]
struct WebStoreUploadSessionStartRequest {
    key: String,
    total_size_bytes: u64,
}

#[derive(Debug, Deserialize)]
struct WebMediaThumbnailQuery {
    key: String,
    snapshot: Option<String>,
    version: Option<String>,
    read_mode: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WebMapLogicalFileQuery {
    manifest_key: String,
}

#[derive(Clone, Debug, Deserialize)]
struct SplitLogicalFileManifest {
    manifest_version: u32,
    #[serde(rename = "type")]
    manifest_type: String,
    logical_format: String,
    logical_key: String,
    logical_size_bytes: u64,
    parts_count: usize,
    parts: Vec<SplitLogicalFilePart>,
}

#[derive(Clone, Debug, Deserialize)]
struct SplitLogicalFilePart {
    part_id: String,
    key: String,
    offset_bytes: u64,
    size_bytes: u64,
}

#[derive(Clone, Debug)]
struct LoadedSplitLogicalFileManifest {
    manifest: SplitLogicalFileManifest,
    etag: String,
}

#[derive(Clone, Copy, Debug)]
struct LogicalFileByteRange {
    start: u64,
    end_inclusive: u64,
}

#[derive(Debug, Deserialize)]
struct WebVersionsQuery {
    key: String,
}

#[derive(Debug, Deserialize)]
struct WebRendezvousUpdateRequest {
    rendezvous_urls: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct WebLatencyProbeRequest {
    sample_count: Option<usize>,
    warmup_count: Option<usize>,
    response_bytes: Option<usize>,
    server_delay_ms: Option<u64>,
    pause_between_samples_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct WebLogsQuery {
    limit: Option<usize>,
}

#[derive(Debug, Serialize)]
struct WebLogsResponse {
    entries: Vec<LogBufferEntry>,
}

#[derive(Debug, Deserialize)]
struct WebDiagnosticLogExportQuery {
    window_secs: Option<u64>,
}

#[derive(Debug, Serialize)]
struct WebDiagnosticLogExportResponse {
    generated_at_unix: u64,
    requested_window_secs: u64,
    entries: Vec<LogBufferEntry>,
}

/// Non-secret identity metadata for the local client runtime.
///
/// This intentionally excludes private keys and both the issued credential and
/// rendezvous mTLS certificate. Fingerprints allow a user to compare this
/// identity with the server administration UI without exposing those secrets.
#[derive(Debug, Clone, Serialize)]
struct WebClientDeviceIdentityView {
    available: bool,
    cluster_id: Option<String>,
    device_id: Option<String>,
    label: Option<String>,
    public_key_fingerprint: Option<String>,
    credential_fingerprint: Option<String>,
    issued_at_unix: Option<u64>,
    expires_at_unix: Option<u64>,
    rendezvous_mtls_identity_available: bool,
}

impl WebClientDeviceIdentityView {
    fn from_identity(identity: Option<&ClientIdentityMaterial>) -> Self {
        let Some(identity) = identity else {
            return Self {
                available: false,
                cluster_id: None,
                device_id: None,
                label: None,
                public_key_fingerprint: None,
                credential_fingerprint: None,
                issued_at_unix: None,
                expires_at_unix: None,
                rendezvous_mtls_identity_available: false,
            };
        };

        Self {
            available: true,
            cluster_id: Some(identity.cluster_id.to_string()),
            device_id: Some(identity.device_id.to_string()),
            label: identity.label.clone(),
            public_key_fingerprint: public_key_fingerprint(&identity.public_key_pem).ok(),
            credential_fingerprint: identity.credential_fingerprint().ok().flatten(),
            issued_at_unix: identity.issued_at_unix,
            expires_at_unix: identity.expires_at_unix,
            rendezvous_mtls_identity_available: identity.rendezvous_client_identity_pem.is_some(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
struct WebClientRendezvousView {
    available: bool,
    editable: bool,
    transport_mode: &'static str,
    relay_mode: Option<RelayMode>,
    configured_urls: Vec<String>,
    direct_url: Option<String>,
    direct_target_node_id: Option<String>,
    active_url: Option<String>,
    active_target_node_id: Option<String>,
    mtls_required: bool,
    persistence_source: &'static str,
    last_probe_error: Option<String>,
    endpoint_statuses: Vec<WebClientRendezvousEndpointStatus>,
}

#[derive(Debug, Clone, Serialize)]
struct WebClientRendezvousEndpointStatus {
    url: String,
    status: &'static str,
    last_attempt_unix: Option<u64>,
    last_success_unix: Option<u64>,
    consecutive_failures: u64,
    last_error: Option<String>,
    active: bool,
}

#[derive(Debug, Clone, Serialize)]
struct WebLatencyProbeTargetResult {
    path_id: String,
    label: String,
    transport_mode: String,
    uses_current_runtime: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    target: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<LatencyProbeResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
struct WebLatencyProbeResponse {
    generated_at_unix_ms: u64,
    config: LatencyProbeConfig,
    targets: Vec<WebLatencyProbeTargetResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    comparison: Option<LatencyProbeComparison>,
}

struct WebLatencyProbeTask {
    path_id: String,
    label: String,
    transport_mode: String,
    uses_current_runtime: bool,
    target: Option<String>,
    client: BerryKeepClient,
}

enum PendingWebLatencyProbeEntry {
    Ready(WebLatencyProbeTargetResult),
    Running {
        fallback: WebLatencyProbeTargetResult,
        handle: tokio::task::JoinHandle<WebLatencyProbeTargetResult>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ErrorResponseBody {
    error: String,
}

fn error_response(status: StatusCode, message: impl Into<String>) -> axum::response::Response {
    (
        status,
        Json(ErrorResponseBody {
            error: message.into(),
        }),
    )
        .into_response()
}

fn push_runtime_log(state: &WebState, level: &str, message: impl AsRef<str>) {
    state
        .log_buffer
        .push(format!("{level} web_ui_backend {}", message.as_ref()));
}

fn logged_error_response(
    state: &WebState,
    status: StatusCode,
    context: &str,
    message: impl Into<String>,
) -> axum::response::Response {
    let message = message.into();
    if status.is_server_error() {
        push_runtime_log(state, "ERROR", format!("{context}: {message}"));
    }
    error_response(status, message)
}

async fn fetch_server_json(state: &WebState, path: &str) -> Result<serde_json::Value> {
    fetch_server_json_with_diagnostic_context(state, path, None).await
}

async fn fetch_server_json_with_diagnostic_context(
    state: &WebState,
    path: &str,
    diagnostic_context: Option<&str>,
) -> Result<serde_json::Value> {
    let request_started_unix_ms = unix_ts_ms();
    let started_at = Instant::now();
    let sdk = current_sdk(state).await;
    let result = sdk.get_json_path(path).await;
    let outcome = if result.is_ok() { "success" } else { "error" };
    let transport_diagnostics = format_transport_attempt_diagnostics(
        &sdk.connection_route_snapshot(),
        path,
        request_started_unix_ms,
    );
    let diagnostic_context = format_diagnostic_context(diagnostic_context);
    push_runtime_log(
        state,
        "INFO",
        format!(
            "upstream JSON request finished{diagnostic_context} path={path} outcome={outcome} duration_ms={} {transport_diagnostics}",
            started_at.elapsed().as_millis(),
        ),
    );
    result
}

fn diagnostic_context_from_headers(headers: &HeaderMap) -> Option<String> {
    let context = headers
        .get(DIAGNOSTIC_CONTEXT_HEADER)?
        .to_str()
        .ok()?
        .trim();
    (!context.is_empty()
        && context.len() <= 96
        && context
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_')))
    .then(|| context.to_string())
}

fn format_diagnostic_context(diagnostic_context: Option<&str>) -> String {
    diagnostic_context
        .map(|context| format!(" context={context}"))
        .unwrap_or_default()
}

fn format_transport_attempt_diagnostics(
    snapshot: &ClientConnectionRouteSnapshot,
    path: &str,
    request_started_unix_ms: u64,
) -> String {
    let mut attempts = snapshot
        .endpoints
        .iter()
        .flat_map(|endpoint| {
            endpoint
                .recent_attempts
                .iter()
                .filter(move |attempt| {
                    attempt.started_unix_ms >= request_started_unix_ms
                        && attempt.method == "GET"
                        && request_attempt_matches_path(&attempt.url, path)
                })
                .map(move |attempt| (endpoint, attempt))
        })
        .collect::<Vec<_>>();
    attempts.sort_by_key(|(_, attempt)| attempt.started_unix_ms);

    if attempts.is_empty() {
        return "transport_attempts=none".to_string();
    }

    let details = attempts
        .into_iter()
        .map(|(endpoint, attempt)| {
            format!(
                "endpoint_index={} route_kind={:?} last_used_unix_ms={:?} outcome={} status_code={:?} total_us={:?} server_us={:?} transport_overhead_us={:?} network_transfer_us={:?} session_setup_us={} relay_pairing_us={} session_reused={} timeout_ms={:?} error={:?}",
                endpoint.index,
                endpoint.path_kind,
                endpoint.last_used_unix_ms,
                attempt.outcome,
                attempt.status_code,
                attempt.total_duration_us,
                attempt.server_processing_duration_us,
                attempt.transport_overhead_us,
                attempt.network_transfer_duration_us,
                attempt.session_setup_duration_us,
                attempt.relay_pairing_duration_us,
                attempt.session_reused,
                attempt.timeout_ms,
                attempt.error,
            )
        })
        .collect::<Vec<_>>()
        .join(" | ");
    format!("transport_attempts=[{details}]")
}

fn request_attempt_matches_path(attempt_url: &str, path: &str) -> bool {
    let path = path.trim_end_matches('/');
    Url::parse(attempt_url)
        .map(|url| url.path().trim_end_matches('/').ends_with(path))
        .unwrap_or_else(|_| attempt_url.contains(path))
}

fn request_attempt_status_code(
    snapshot: &ClientConnectionRouteSnapshot,
    path: &str,
    request_started_unix_ms: u64,
) -> Option<u16> {
    snapshot
        .endpoints
        .iter()
        .flat_map(|endpoint| endpoint.recent_attempts.iter())
        .filter(|attempt| {
            attempt.started_unix_ms >= request_started_unix_ms
                && attempt.method == "GET"
                && request_attempt_matches_path(&attempt.url, path)
        })
        .max_by_key(|attempt| attempt.started_unix_ms)
        .and_then(|attempt| attempt.status_code)
}

fn log_local_diagnostic_request(
    state: &WebState,
    diagnostic_context: Option<&str>,
    path: &str,
    started_at: Instant,
) {
    let Some(diagnostic_context) = diagnostic_context else {
        return;
    };
    push_runtime_log(
        state,
        "INFO",
        format!(
            "local web UI request finished context={diagnostic_context} path={path} duration_ms={}",
            started_at.elapsed().as_millis()
        ),
    );
}

async fn current_sdk(state: &WebState) -> BerryKeepClient {
    state.runtime.read().await.sdk.clone()
}

async fn gallery_map_upstream_route(
    state: &WebState,
    endpoint: GalleryMapUpstreamEndpoint,
) -> GalleryMapUpstreamRoute {
    let routes = state.gallery_map_upstream_routes.read().await;
    match endpoint {
        GalleryMapUpstreamEndpoint::Clusters => routes.clusters,
        GalleryMapUpstreamEndpoint::ClusterEntries => routes.cluster_entries,
    }
}

async fn remember_gallery_map_upstream_route(
    state: &WebState,
    endpoint: GalleryMapUpstreamEndpoint,
    route: GalleryMapUpstreamRoute,
) {
    let mut routes = state.gallery_map_upstream_routes.write().await;
    match endpoint {
        GalleryMapUpstreamEndpoint::Clusters => routes.clusters = route,
        GalleryMapUpstreamEndpoint::ClusterEntries => routes.cluster_entries = route,
    }
}

fn gallery_map_upstream_path(
    endpoint: GalleryMapUpstreamEndpoint,
    route: GalleryMapUpstreamRoute,
    canonical_path: &str,
) -> String {
    if route == GalleryMapUpstreamRoute::Canonical {
        return canonical_path.to_string();
    }
    let query = canonical_path
        .split_once('?')
        .map(|(_, query)| format!("?{query}"))
        .unwrap_or_default();
    format!("{}{}", route.path(endpoint), query)
}

async fn proxy_gallery_map_request(
    state: &WebState,
    endpoint: GalleryMapUpstreamEndpoint,
    canonical_path: &str,
) -> Result<RelativePathResponse> {
    let mut route = gallery_map_upstream_route(state, endpoint).await;
    let client = current_sdk(state).await;
    let mut response = client
        .get_relative_path(&gallery_map_upstream_path(endpoint, route, canonical_path))
        .await?;
    if route == GalleryMapUpstreamRoute::Canonical && response.status == StatusCode::NOT_FOUND {
        route = GalleryMapUpstreamRoute::Legacy;
        remember_gallery_map_upstream_route(state, endpoint, route).await;
        response = client
            .get_relative_path(&gallery_map_upstream_path(endpoint, route, canonical_path))
            .await?;
    }
    Ok(response)
}

fn relative_request_path(url: &Url) -> String {
    let mut path = url.path().to_string();
    if let Some(query) = url.query() {
        path.push('?');
        path.push_str(query);
    }
    path
}

fn server_map_manifest_path(route: &str, manifest_key: &str) -> String {
    let mut url =
        Url::parse("http://web-ui.invalid").expect("the local web UI origin is a valid URL");
    url.set_path(route);
    url.query_pairs_mut()
        .append_pair("manifest_key", manifest_key);
    relative_request_path(&url)
}

fn server_map_font_path(fontstack: &str, range: &str) -> String {
    let mut url =
        Url::parse("http://web-ui.invalid/").expect("the server map font route is a valid URL");
    {
        let mut segments = url
            .path_segments_mut()
            .expect("the server map font URL supports path segments");
        segments
            .push("maps")
            .push("fonts")
            .push(fontstack)
            .push(range);
    }
    relative_request_path(&url)
}

fn is_safe_map_fontstack_segment(value: &str) -> bool {
    let trimmed = value.trim();
    !trimmed.is_empty()
        && trimmed != "."
        && trimmed != ".."
        && !value.contains('/')
        && !value.contains('\\')
        && !value.contains('\0')
}

fn is_safe_map_glyph_range_segment(value: &str) -> bool {
    if value.contains('/') || value.contains('\\') || value.contains('\0') {
        return false;
    }
    let Some((start, end)) = value.split_once('-') else {
        return false;
    };
    let Some(end) = end.strip_suffix(".pbf") else {
        return false;
    };
    !start.is_empty()
        && !end.is_empty()
        && start.chars().all(|character| character.is_ascii_digit())
        && end.chars().all(|character| character.is_ascii_digit())
}

async fn proxy_server_map_request(state: &WebState, path: &str) -> Result<RelativePathResponse> {
    current_sdk(state)
        .await
        .request_relative_path_without_route_diagnostics(Method::GET, path, Vec::new(), None)
        .await
}

fn proxied_map_response(response: RelativePathResponse) -> Response {
    let mut headers = HeaderMap::new();
    for header_name in [CONTENT_TYPE, CONTENT_ENCODING] {
        if let Some(value) = response.headers.get(&header_name).cloned() {
            headers.insert(header_name, value);
        }
    }
    if let Some(value) = response.headers.get(CACHE_CONTROL) {
        headers.insert(CACHE_CONTROL, private_map_asset_cache_control(value));
    }
    (response.status, headers, response.body).into_response()
}

fn private_map_asset_cache_control(value: &HeaderValue) -> HeaderValue {
    let Ok(value) = value.to_str() else {
        return HeaderValue::from_static("private");
    };
    let mut directives = value
        .split(',')
        .map(str::trim)
        .filter(|directive| !directive.is_empty() && !directive.eq_ignore_ascii_case("public"))
        .collect::<Vec<_>>();
    if !directives
        .iter()
        .any(|directive| directive.eq_ignore_ascii_case("private"))
    {
        directives.push("private");
    }

    HeaderValue::from_str(&directives.join(", "))
        .unwrap_or_else(|_| HeaderValue::from_static("private"))
}

async fn current_client(state: &WebState) -> ClientNode {
    state.runtime.read().await.client.clone()
}

fn web_latency_probe_config(payload: WebLatencyProbeRequest) -> LatencyProbeConfig {
    let mut config = LatencyProbeConfig::default();
    if let Some(sample_count) = payload.sample_count {
        config.sample_count = sample_count;
    }
    if let Some(warmup_count) = payload.warmup_count {
        config.warmup_count = warmup_count;
    }
    if let Some(response_bytes) = payload.response_bytes {
        config.response_bytes = response_bytes;
    }
    if let Some(server_delay_ms) = payload.server_delay_ms {
        config.server_delay_ms = server_delay_ms;
    }
    if let Some(pause_between_samples_ms) = payload.pause_between_samples_ms {
        config.pause_between_samples_ms = pause_between_samples_ms;
    }
    config
}

fn web_latency_target_description(client: &BerryKeepClient) -> Option<String> {
    if client.uses_relay_transport() {
        let rendezvous_hint = client
            .rendezvous_client()
            .and_then(|rendezvous| rendezvous.config().rendezvous_urls.first().cloned())
            .unwrap_or_else(|| "rendezvous".to_string());
        return client.relay_target_node_id().map(|node_id| {
            format!(
                "relay://{node_id}@{}",
                rendezvous_hint.trim_end_matches('/')
            )
        });
    }

    client
        .direct_server_base_url()
        .map(|url| url.trim_end_matches('/').to_string())
}

impl WebLatencyProbeTask {
    fn empty_result(&self) -> WebLatencyProbeTargetResult {
        WebLatencyProbeTargetResult {
            path_id: self.path_id.clone(),
            label: self.label.clone(),
            transport_mode: self.transport_mode.clone(),
            uses_current_runtime: self.uses_current_runtime,
            target: self.target.clone(),
            result: None,
            error: None,
        }
    }

    fn into_result(
        self,
        result: Option<LatencyProbeResult>,
        error: Option<String>,
    ) -> WebLatencyProbeTargetResult {
        WebLatencyProbeTargetResult {
            path_id: self.path_id,
            label: self.label,
            transport_mode: self.transport_mode,
            uses_current_runtime: self.uses_current_runtime,
            target: self.target,
            result,
            error,
        }
    }
}

fn web_latency_probe_timeout(config: &LatencyProbeConfig) -> Duration {
    let total_requests = config.sample_count.saturating_add(config.warmup_count) as u64;
    let per_request_budget_ms = config
        .server_delay_ms
        .saturating_add(config.pause_between_samples_ms)
        .saturating_add(WEB_LATENCY_PROBE_TIMEOUT_PER_REQUEST_SLACK_MS);
    let total_budget_ms = WEB_LATENCY_PROBE_TIMEOUT_CONNECT_SLACK_MS
        .saturating_add(total_requests.saturating_mul(per_request_budget_ms));
    Duration::from_millis(total_budget_ms.max(WEB_LATENCY_PROBE_TIMEOUT_MIN_MS))
}

fn web_latency_probe_timeout_error(timeout: Duration) -> String {
    format!(
        "latency probe exceeded the per-path time budget after {:.1} s; skipped this path",
        timeout.as_secs_f64()
    )
}

fn spawn_web_latency_probe_task(
    task: WebLatencyProbeTask,
    config: &LatencyProbeConfig,
) -> PendingWebLatencyProbeEntry {
    let fallback = task.empty_result();
    let config = config.clone();
    let handle = tokio::spawn(async move { probe_web_latency_client(task, config).await });
    PendingWebLatencyProbeEntry::Running { fallback, handle }
}

async fn collect_web_latency_probe_entries(
    entries: Vec<PendingWebLatencyProbeEntry>,
) -> Vec<WebLatencyProbeTargetResult> {
    let mut results = Vec::with_capacity(entries.len());

    for entry in entries {
        match entry {
            PendingWebLatencyProbeEntry::Ready(result) => results.push(result),
            PendingWebLatencyProbeEntry::Running {
                mut fallback,
                handle,
            } => match handle.await {
                Ok(result) => results.push(result),
                Err(error) => {
                    fallback.error = Some(format!(
                        "latency probe task terminated unexpectedly: {error}"
                    ));
                    results.push(fallback);
                }
            },
        }
    }

    results
}

async fn probe_web_latency_client(
    task: WebLatencyProbeTask,
    config: LatencyProbeConfig,
) -> WebLatencyProbeTargetResult {
    let timeout = web_latency_probe_timeout(&config);
    match tokio::time::timeout(timeout, task.client.run_latency_probe(config)).await {
        Ok(Ok(result)) => task.into_result(Some(result), None),
        Ok(Err(error)) => task.into_result(None, Some(error.to_string())),
        Err(_) => task.into_result(None, Some(web_latency_probe_timeout_error(timeout))),
    }
}

fn push_web_relay_latency_probe_entries(
    entries: &mut Vec<PendingWebLatencyProbeEntry>,
    current_client: &BerryKeepClient,
    diagnostic_targets: &ConnectionBootstrapDiagnosticTargets,
    identity: Option<&ClientIdentityMaterial>,
    config: &LatencyProbeConfig,
    include_current_runtime_if_relay: bool,
) {
    let starting_len = entries.len();

    if include_current_runtime_if_relay && current_client.uses_relay_transport() {
        entries.push(spawn_web_latency_probe_task(
            WebLatencyProbeTask {
                path_id: "relay-current".to_string(),
                label: "Relay path (current runtime)".to_string(),
                transport_mode: "relay".to_string(),
                uses_current_runtime: true,
                target: web_latency_target_description(current_client),
                client: current_client.clone(),
            },
            config,
        ));
    }

    if diagnostic_targets.relay.is_empty() {
        if entries.len() == starting_len {
            entries.push(PendingWebLatencyProbeEntry::Ready(
                WebLatencyProbeTargetResult {
                    path_id: "relay".to_string(),
                    label: "Relay path".to_string(),
                    transport_mode: "relay".to_string(),
                    uses_current_runtime: false,
                    target: None,
                    result: None,
                    error: Some(
                        "no relay bootstrap target is available for diagnostics".to_string(),
                    ),
                },
            ));
        }
        return;
    }

    for (index, target) in diagnostic_targets.relay.iter().enumerate() {
        let rendezvous_hint = target
            .rendezvous_urls
            .first()
            .map(|url| url.trim_end_matches('/').to_string())
            .unwrap_or_else(|| "rendezvous".to_string());
        let target_description = target
            .target_node_id
            .map(|node_id| format!("relay://{node_id}@{rendezvous_hint}"));
        let path_id = format!("relay-{}", index + 1);
        let label = format!("Relay via {rendezvous_hint}");

        match build_client_with_optional_identity_from_planned_target(target, identity) {
            Ok(client) => {
                entries.push(spawn_web_latency_probe_task(
                    WebLatencyProbeTask {
                        path_id,
                        label,
                        transport_mode: "relay".to_string(),
                        uses_current_runtime: false,
                        target: target_description,
                        client,
                    },
                    config,
                ));
            }
            Err(error) => {
                entries.push(PendingWebLatencyProbeEntry::Ready(
                    WebLatencyProbeTargetResult {
                        path_id,
                        label,
                        transport_mode: "relay".to_string(),
                        uses_current_runtime: false,
                        target: target_description
                            .or_else(|| target.target_node_id.map(|node_id| node_id.to_string())),
                        result: None,
                        error: Some(error.to_string()),
                    },
                ));
            }
        }
    }
}

fn dedup_web_latency_targets(targets: &mut Vec<WebLatencyProbeTargetResult>) {
    let mut seen = std::collections::HashSet::new();
    targets.retain(|target| {
        let key = format!(
            "{}:{}",
            target.transport_mode,
            target.target.as_deref().unwrap_or_default()
        );
        seen.insert(key)
    });
}

fn select_web_direct_and_relay_results(
    targets: &[WebLatencyProbeTargetResult],
) -> Option<(&LatencyProbeResult, &LatencyProbeResult)> {
    let direct = targets.iter().find_map(|target| {
        (target.path_id == "direct" || target.transport_mode == "direct")
            .then_some(target.result.as_ref())?
    })?;
    let relay = targets.iter().find_map(|target| {
        (target.path_id == "relay" || target.transport_mode == "relay")
            .then_some(target.result.as_ref())?
    })?;
    Some((direct, relay))
}

fn normalize_store_restore_path(path: &str, is_prefix: bool) -> String {
    let trimmed = path.trim().trim_start_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }

    if is_prefix || trimmed.ends_with('/') {
        return format!("{}/", trimmed.trim_end_matches('/'));
    }

    trimmed.to_string()
}

fn normalize_rendezvous_urls(urls: &[String]) -> Vec<String> {
    let mut normalized = Vec::new();
    for url in urls {
        let trimmed = url.trim().trim_end_matches('/');
        if trimmed.is_empty() || normalized.iter().any(|existing| existing == trimmed) {
            continue;
        }
        normalized.push(trimmed.to_string());
    }
    normalized
}

fn normalize_runtime_url(value: &str) -> String {
    value.trim().trim_end_matches('/').to_string()
}

fn endpoint_status_label(state: &RendezvousEndpointConnectionState) -> &'static str {
    match state {
        RendezvousEndpointConnectionState::Unknown => "unknown",
        RendezvousEndpointConnectionState::Connected => "connected",
        RendezvousEndpointConnectionState::Disconnected => "disconnected",
    }
}

fn map_endpoint_statuses(
    statuses: Vec<RendezvousEndpointStatus>,
) -> Vec<WebClientRendezvousEndpointStatus> {
    statuses
        .into_iter()
        .map(|status| WebClientRendezvousEndpointStatus {
            url: status.url,
            status: endpoint_status_label(&status.status),
            last_attempt_unix: status.last_attempt_unix,
            last_success_unix: status.last_success_unix,
            consecutive_failures: status.consecutive_failures,
            last_error: status.last_error,
            active: status.active,
        })
        .collect()
}

fn merge_endpoint_statuses(
    configured_urls: &[String],
    statuses: Vec<WebClientRendezvousEndpointStatus>,
) -> Vec<WebClientRendezvousEndpointStatus> {
    let mut merged = Vec::new();
    let mut by_url = statuses
        .into_iter()
        .map(|status| (normalize_runtime_url(&status.url), status))
        .collect::<HashMap<_, _>>();

    for configured_url in configured_urls {
        let normalized_url = normalize_runtime_url(configured_url);
        if let Some(status) = by_url.remove(&normalized_url) {
            merged.push(status);
            continue;
        }
        merged.push(WebClientRendezvousEndpointStatus {
            url: configured_url.clone(),
            status: "unknown",
            last_attempt_unix: None,
            last_success_unix: None,
            consecutive_failures: 0,
            last_error: None,
            active: false,
        });
    }

    let mut remaining = by_url.into_values().collect::<Vec<_>>();
    remaining.sort_by(|left, right| left.url.cmp(&right.url));
    merged.extend(remaining);
    merged
}

fn build_rendezvous_probe_client(
    config: &WebRendezvousRuntimeConfig,
) -> Result<Option<RendezvousControlClient>> {
    let rendezvous_urls = config.bootstrap.effective_rendezvous_urls()?;
    if rendezvous_urls.is_empty() {
        return Ok(None);
    }

    let rendezvous_client_identity_pem = config
        .client_identity
        .as_ref()
        .and_then(|identity| identity.rendezvous_client_identity_pem.as_deref());
    if config.bootstrap.rendezvous_mtls_required && rendezvous_client_identity_pem.is_none() {
        return Err(anyhow!(
            "rendezvous probing requires rendezvous client identity material when mTLS is enabled"
        ));
    }

    Ok(Some(RendezvousControlClient::new(
        RendezvousClientConfig {
            cluster_id: config.bootstrap.cluster_id,
            rendezvous_urls,
            heartbeat_interval_secs: 15,
        },
        config
            .bootstrap
            .trust_roots
            .rendezvous_ca_pem
            .as_deref()
            .or(config.bootstrap.trust_roots.cluster_ca_pem.as_deref()),
        rendezvous_client_identity_pem.map(str::as_bytes),
    )?))
}

async fn build_rendezvous_view(state: &WebState) -> WebClientRendezvousView {
    let runtime = state.runtime.read().await;
    let transport_mode = if runtime.sdk.uses_relay_transport() {
        "relay"
    } else {
        "direct"
    };

    let relay_client = runtime.sdk.rendezvous_client();
    let relay_runtime_state = relay_client
        .as_ref()
        .map(RendezvousControlClient::runtime_state);
    let relay_mode = runtime
        .rendezvous
        .as_ref()
        .map(|config| config.bootstrap.relay_mode);
    let configured_urls = runtime
        .rendezvous
        .as_ref()
        .map(|config| normalize_rendezvous_urls(&config.bootstrap.rendezvous_urls))
        .unwrap_or_else(|| {
            relay_client
                .as_ref()
                .map(|client| normalize_rendezvous_urls(&client.config().rendezvous_urls))
                .unwrap_or_default()
        });
    let active_url = relay_runtime_state
        .as_ref()
        .and_then(|snapshot| snapshot.active_url.clone());
    let direct_url = runtime
        .sdk
        .direct_server_base_url()
        .as_deref()
        .map(normalize_runtime_url);
    let direct_target_node_id = runtime.rendezvous.as_ref().and_then(|config| {
        let direct_url = direct_url.as_ref()?;
        config
            .bootstrap
            .direct_endpoints
            .iter()
            .find_map(|endpoint| {
                (normalize_runtime_url(&endpoint.url) == *direct_url)
                    .then(|| endpoint.node_id.map(|node_id| node_id.to_string()))
                    .flatten()
            })
    });
    let endpoint_statuses = relay_runtime_state
        .map(|snapshot| map_endpoint_statuses(snapshot.endpoint_statuses))
        .unwrap_or_else(|| map_endpoint_statuses(runtime.last_rendezvous_probe_statuses.clone()));
    let endpoint_statuses = merge_endpoint_statuses(&configured_urls, endpoint_statuses);

    WebClientRendezvousView {
        available: runtime.rendezvous.is_some() || relay_client.is_some(),
        editable: runtime.rendezvous.is_some(),
        transport_mode,
        relay_mode,
        configured_urls,
        direct_url,
        direct_target_node_id,
        active_url,
        active_target_node_id: runtime
            .sdk
            .relay_target_node_id()
            .map(|node_id| node_id.to_string()),
        mtls_required: runtime
            .rendezvous
            .as_ref()
            .map(|config| config.bootstrap.rendezvous_mtls_required)
            .unwrap_or(false),
        persistence_source: runtime
            .rendezvous
            .as_ref()
            .and_then(|config| {
                config
                    .persistence
                    .as_ref()
                    .map(WebUiBootstrapPersistence::source)
            })
            .unwrap_or_else(|| {
                if runtime.rendezvous.is_some() {
                    "runtime_only"
                } else {
                    "unavailable"
                }
            }),
        last_probe_error: runtime.last_rendezvous_probe_error.clone(),
        endpoint_statuses,
    }
}

async fn probe_rendezvous_and_build_view(state: &WebState) -> WebClientRendezvousView {
    let (relay_client, rendezvous_config) = {
        let runtime = state.runtime.read().await;
        (runtime.sdk.rendezvous_client(), runtime.rendezvous.clone())
    };

    let probe_result = if let Some(rendezvous_config) = rendezvous_config {
        match build_rendezvous_probe_client(&rendezvous_config) {
            Ok(Some(client)) => client.probe_health_endpoints().await,
            Ok(None) => Ok(client_sdk::RendezvousRuntimeState {
                active_url: None,
                endpoint_statuses: Vec::new(),
            }),
            Err(error) => Err(error),
        }
    } else if let Some(relay_client) = relay_client {
        relay_client.probe_health_endpoints().await
    } else {
        Ok(client_sdk::RendezvousRuntimeState {
            active_url: None,
            endpoint_statuses: Vec::new(),
        })
    };

    {
        let mut runtime = state.runtime.write().await;
        match probe_result {
            Ok(snapshot) => {
                let active_url = snapshot.active_url.clone();
                runtime.last_rendezvous_probe_statuses = snapshot.endpoint_statuses;
                runtime.last_rendezvous_probe_error = None;
                if let Some(active_url) = active_url.as_deref() {
                    push_runtime_log(
                        state,
                        "INFO",
                        format!(
                            "rendezvous probe connected via {}",
                            active_url.trim_end_matches('/')
                        ),
                    );
                }
            }
            Err(error) => {
                runtime.last_rendezvous_probe_error = Some(error.to_string());
                push_runtime_log(state, "ERROR", format!("rendezvous probe failed: {error}"));
            }
        }
    }

    build_rendezvous_view(state).await
}

async fn apply_runtime_client(
    state: &WebState,
    sdk: BerryKeepClient,
    bootstrap: ConnectionBootstrap,
    client_identity: Option<ClientIdentityMaterial>,
    persistence: Option<WebUiBootstrapPersistence>,
) -> Result<()> {
    let mut runtime = state.runtime.write().await;
    runtime.sdk = sdk.clone();
    runtime.client = ClientNode::with_client(sdk);
    runtime.rendezvous = Some(WebRendezvousRuntimeConfig {
        bootstrap,
        client_identity,
        persistence,
    });
    runtime.last_rendezvous_probe_error = None;
    runtime.last_rendezvous_probe_statuses = Vec::new();
    drop(runtime);
    state.web_service_gateway.clear_service_clients().await;
    push_runtime_log(state, "INFO", "runtime client configuration updated");
    Ok(())
}

fn build_relative_path(segments: &[&str], query: &[(&str, &str)]) -> Result<String> {
    let mut url = Url::parse("https://web-ui.invalid/")
        .context("failed to create placeholder URL for relative path building")?;
    {
        let mut path_segments = url
            .path_segments_mut()
            .map_err(|_| anyhow!("placeholder URL cannot be a base"))?;
        path_segments.clear();
        for segment in segments {
            path_segments.push(segment);
        }
    }
    if !query.is_empty() {
        let mut pairs = url.query_pairs_mut();
        for (key, value) in query {
            pairs.append_pair(key, value);
        }
    }

    let mut path = url.path().to_string();
    if let Some(query) = url.query() {
        path.push('?');
        path.push_str(query);
    }
    Ok(path)
}

fn build_versions_request_path(key: &str) -> Result<String> {
    build_relative_path(&["versions", key], &[])
}

fn build_store_history_request_path(query: &WebStoreHistoryQuery) -> Result<String> {
    let depth = query.depth.unwrap_or(1).clamp(1, 64).to_string();
    let mut query_pairs = vec![("depth", depth.as_str())];
    if let Some(prefix) = query
        .prefix
        .as_deref()
        .map(str::trim)
        .filter(|prefix| !prefix.is_empty())
    {
        query_pairs.push(("prefix", prefix));
    }
    build_relative_path(&["store", "history"], &query_pairs)
}

fn media_selector_query_pairs(query: &WebMediaThumbnailQuery) -> Vec<(&str, &str)> {
    let mut query_pairs = vec![("key", query.key.as_str())];
    if let Some(snapshot) = query.snapshot.as_deref() {
        query_pairs.push(("snapshot", snapshot));
    }
    if let Some(version) = query.version.as_deref() {
        query_pairs.push(("version", version));
    }
    if let Some(read_mode) = query.read_mode.as_deref() {
        query_pairs.push(("read_mode", read_mode));
    }
    query_pairs
}

fn build_media_thumbnail_request_path(query: &WebMediaThumbnailQuery) -> Result<String> {
    build_relative_path(&["media", "thumbnail"], &media_selector_query_pairs(query))
}

fn build_media_cache_retry_request_path(query: &WebMediaThumbnailQuery) -> Result<String> {
    build_relative_path(
        &["media", "cache", "retry"],
        &media_selector_query_pairs(query),
    )
}

fn parse_logical_file_range(value: &str, total_size_bytes: u64) -> Option<LogicalFileByteRange> {
    if total_size_bytes == 0 {
        return None;
    }

    let trimmed = value.trim();
    let range_spec = trimmed.strip_prefix("bytes=")?.trim();
    if range_spec.contains(',') {
        return None;
    }

    let (start_raw, end_raw) = range_spec.split_once('-')?;
    if start_raw.is_empty() {
        let suffix_length = end_raw.parse::<u64>().ok()?;
        if suffix_length == 0 {
            return None;
        }

        let start = total_size_bytes.saturating_sub(suffix_length);
        return Some(LogicalFileByteRange {
            start,
            end_inclusive: total_size_bytes.saturating_sub(1),
        });
    }

    let start = start_raw.parse::<u64>().ok()?;
    if start >= total_size_bytes {
        return None;
    }

    let end_inclusive = if end_raw.is_empty() {
        total_size_bytes.saturating_sub(1)
    } else {
        let end = end_raw.parse::<u64>().ok()?;
        if end < start {
            return None;
        }
        end.min(total_size_bytes.saturating_sub(1))
    };

    Some(LogicalFileByteRange {
        start,
        end_inclusive,
    })
}

fn logical_file_content_type(logical_format: &str) -> &'static str {
    if logical_format.eq_ignore_ascii_case("mbtiles") {
        "application/vnd.sqlite3"
    } else {
        "application/octet-stream"
    }
}

fn file_name_from_key(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

fn inline_binary_content_type_for(key: &str) -> &str {
    mime_guess::from_path(key)
        .first_raw()
        .unwrap_or("application/octet-stream")
}

fn build_inline_content_disposition(key: &str) -> String {
    let filename = file_name_from_key(key).replace('"', "_");
    format!("inline; filename=\"{filename}\"")
}

fn build_attachment_content_disposition(key: &str) -> String {
    let filename = file_name_from_key(key);
    let filename = if filename.is_empty() {
        "object.bin"
    } else {
        filename
    }
    .replace('"', "_");
    format!("attachment; filename=\"{filename}\"")
}

fn validate_split_logical_file_manifest(
    mut manifest: SplitLogicalFileManifest,
) -> Result<SplitLogicalFileManifest> {
    if manifest.manifest_version != 1 {
        return Err(anyhow!(
            "unsupported split logical file manifest version: {}",
            manifest.manifest_version
        ));
    }
    if manifest.manifest_type != "split_file_manifest" {
        return Err(anyhow!(
            "unsupported split logical file manifest type: {}",
            manifest.manifest_type
        ));
    }
    if manifest.logical_key.trim().is_empty() {
        return Err(anyhow!("logical_key must not be empty"));
    }
    if manifest.parts_count != manifest.parts.len() {
        return Err(anyhow!(
            "parts_count mismatch: declared={} actual={}",
            manifest.parts_count,
            manifest.parts.len()
        ));
    }
    if manifest.parts.is_empty() {
        return Err(anyhow!(
            "split logical file manifest must contain at least one part"
        ));
    }

    manifest.parts.sort_by_key(|part| part.offset_bytes);
    let mut expected_offset = 0_u64;
    for part in &manifest.parts {
        if part.part_id.trim().is_empty() {
            return Err(anyhow!("manifest part_id must not be empty"));
        }
        if part.key.trim().is_empty() {
            return Err(anyhow!("manifest part key must not be empty"));
        }
        if part.size_bytes == 0 {
            return Err(anyhow!("manifest part {} has zero size", part.part_id));
        }
        if part.offset_bytes != expected_offset {
            return Err(anyhow!(
                "manifest part {} offset mismatch: expected={} actual={}",
                part.part_id,
                expected_offset,
                part.offset_bytes
            ));
        }
        expected_offset = expected_offset
            .checked_add(part.size_bytes)
            .ok_or_else(|| anyhow!("manifest logical size overflow"))?;
    }

    if expected_offset != manifest.logical_size_bytes {
        return Err(anyhow!(
            "manifest logical_size_bytes mismatch: declared={} actual={}",
            manifest.logical_size_bytes,
            expected_offset
        ));
    }

    Ok(manifest)
}

async fn load_split_logical_file_manifest(
    state: &WebState,
    manifest_key: &str,
) -> Result<LoadedSplitLogicalFileManifest> {
    let started = Instant::now();
    let manifest_payload = current_client(state)
        .await
        .get_with_selector(manifest_key, None, None)
        .await
        .with_context(|| format!("failed to fetch split logical file manifest {manifest_key}"))?;
    let manifest = serde_json::from_slice::<SplitLogicalFileManifest>(&manifest_payload)
        .with_context(|| format!("failed to parse split logical file manifest {manifest_key}"))?;
    let manifest = validate_split_logical_file_manifest(manifest)?;

    if state.map_perf_logging_enabled {
        info!(
            manifest_key = %manifest_key,
            parts = manifest.parts.len(),
            logical_size_bytes = manifest.logical_size_bytes,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "map perf: loaded split logical file manifest"
        );
    }

    Ok(LoadedSplitLogicalFileManifest {
        manifest,
        etag: format!("\"{}\"", blake3::hash(&manifest_payload).to_hex()),
    })
}

struct ObjectRangeSelection {
    key: String,
    snapshot: Option<String>,
    version: Option<String>,
    start: u64,
    length: u64,
}

struct ObjectRangeDownloadRequest {
    sdk: BerryKeepClient,
    selection: ObjectRangeSelection,
    perf_logging_enabled: bool,
    cancelled: Arc<AtomicBool>,
}

async fn download_object_range_bytes(request: ObjectRangeDownloadRequest) -> Result<Vec<u8>> {
    tokio::task::spawn_blocking(move || {
        let ObjectRangeDownloadRequest {
            sdk,
            selection,
            perf_logging_enabled,
            cancelled,
        } = request;
        let ObjectRangeSelection {
            key,
            snapshot,
            version,
            start,
            length,
        } = selection;
        let started = Instant::now();
        let mut body = Vec::with_capacity(length.min(1024 * 1024) as usize);
        let mut on_progress = |_progress: client_sdk::berrykeep_client::DownloadProgress| {};
        let should_cancel = || cancelled.load(Ordering::Relaxed);
        sdk.download_range_to_writer_with_progress_blocking(
            DownloadRangeRequest {
                key: key.as_str(),
                snapshot: snapshot.as_deref(),
                version: version.as_deref(),
                object_id: None,
                range: RequestedRange {
                    offset: start,
                    length,
                },
            },
            &mut body,
            &mut on_progress,
            &should_cancel,
        )
        .with_context(|| {
            format!(
                "failed to download logical file segment key={key} start={start} length={length}"
            )
        })?;
        if perf_logging_enabled {
            info!(
                key = %key,
                snapshot = snapshot.as_deref().unwrap_or("<current>"),
                version = version.as_deref().unwrap_or("<latest>"),
                start,
                length,
                bytes = body.len(),
                elapsed_ms = started.elapsed().as_millis() as u64,
                "map perf: downloaded logical file segment"
            );
        }
        Ok::<Vec<u8>, anyhow::Error>(body)
    })
    .await
    .context("logical file range download task join failed")?
}

fn content_type_for(path: &str) -> &'static str {
    if path.ends_with(".css") {
        "text/css; charset=utf-8"
    } else if path.ends_with(".js") {
        "application/javascript; charset=utf-8"
    } else if path.ends_with(".json") {
        "application/json; charset=utf-8"
    } else {
        "text/html; charset=utf-8"
    }
}

async fn web_static_index() -> Response {
    (
        StatusCode::OK,
        [("content-type", "text/html; charset=utf-8")],
        assets::index_html().as_bytes().to_vec(),
    )
        .into_response()
}

async fn web_static_file(Path(path): Path<String>) -> Response {
    if path.starts_with("api/") {
        return StatusCode::NOT_FOUND.into_response();
    }

    if path.is_empty() || path == "index.html" {
        return web_static_index().await;
    }

    let body = match path.as_str() {
        "app.js" => Some(assets::app_js().as_bytes().to_vec()),
        "app.css" => Some(assets::app_css().as_bytes().to_vec()),
        _ => None,
    };

    match body {
        Some(bytes) => (
            StatusCode::OK,
            [("content-type", content_type_for(&path))],
            bytes,
        )
            .into_response(),
        None => match assets::extra_asset(&path) {
            Some((bytes, content_type)) => (
                StatusCode::OK,
                [("content-type", content_type)],
                bytes.to_vec(),
            )
                .into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        },
    }
}

async fn web_static_favicon() -> Response {
    (
        StatusCode::OK,
        [("content-type", "image/svg+xml; charset=utf-8")],
        assets::favicon_svg().as_bytes().to_vec(),
    )
        .into_response()
}

async fn web_ping(State(state): State<WebState>, headers: HeaderMap) -> impl IntoResponse {
    let started_at = Instant::now();
    let diagnostic_context = diagnostic_context_from_headers(&headers);
    log_local_diagnostic_request(&state, diagnostic_context.as_deref(), "/ping", started_at);
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "ok": true,
            "service": state.service_name,
            "backend_version": BACKEND_VERSION,
            "backend_revision": BACKEND_REVISION,
        })),
    )
        .into_response()
}

fn client_cache_scope(
    service_name: &str,
    identity: Option<&ClientIdentityMaterial>,
) -> Option<String> {
    let identity = identity?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"berrykeep-client-cache-scope-v1\0");
    hasher.update(service_name.as_bytes());
    hasher.update(b"\0");
    hasher.update(identity.cluster_id.as_bytes());
    hasher.update(identity.device_id.as_bytes());
    hasher.update(identity.public_key_pem.as_bytes());
    Some(hasher.finalize().to_hex().to_string())
}

async fn web_cache_context(State(state): State<WebState>) -> impl IntoResponse {
    (
        [
            ("cache-control", "no-store, private"),
            ("pragma", "no-cache"),
        ],
        Json(serde_json::json!({
            "schema_version": 1,
            // This opaque digest contains no credential material. Its only
            // purpose is partitioning browser storage by the authenticated
            // cluster/device/application profile.
            "scope": state.client_cache_scope,
        })),
    )
}

async fn web_device_identity(State(state): State<WebState>) -> impl IntoResponse {
    (
        [
            ("cache-control", "no-store, private"),
            ("pragma", "no-cache"),
        ],
        Json(state.client_device_identity.clone()),
    )
}

async fn web_logs(
    State(state): State<WebState>,
    Query(query): Query<WebLogsQuery>,
) -> impl IntoResponse {
    let limit = query.limit.unwrap_or(200).clamp(1, 1000);
    (
        StatusCode::OK,
        Json(WebLogsResponse {
            entries: state.log_buffer.recent(limit),
        }),
    )
        .into_response()
}

async fn web_diagnostic_log_export(
    State(state): State<WebState>,
    Query(query): Query<WebDiagnosticLogExportQuery>,
) -> impl IntoResponse {
    let requested_window_secs = query
        .window_secs
        .unwrap_or(DEFAULT_DIAGNOSTIC_LOG_WINDOW_SECS)
        .clamp(1, MAX_DIAGNOSTIC_LOG_WINDOW_SECS);
    let generated_at_unix = unix_ts();
    let entries = state
        .log_buffer
        .recent_since(generated_at_unix.saturating_sub(requested_window_secs));

    (
        StatusCode::OK,
        Json(WebDiagnosticLogExportResponse {
            generated_at_unix,
            requested_window_secs,
            entries,
        }),
    )
        .into_response()
}

async fn web_health(State(state): State<WebState>, headers: HeaderMap) -> impl IntoResponse {
    let diagnostic_context = diagnostic_context_from_headers(&headers);
    match fetch_server_json_with_diagnostic_context(
        &state,
        "/health",
        diagnostic_context.as_deref(),
    )
    .await
    {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "health request failed",
            err.to_string(),
        ),
    }
}

async fn web_snapshots(State(state): State<WebState>) -> impl IntoResponse {
    match current_sdk(&state).await.list_snapshots().await {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "snapshots request failed",
            err.to_string(),
        ),
    }
}

async fn web_versions(
    State(state): State<WebState>,
    Query(query): Query<WebVersionsQuery>,
) -> impl IntoResponse {
    if query.key.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "key must not be empty");
    }

    let versions_path = match build_versions_request_path(&query.key) {
        Ok(path) => path,
        Err(err) => return error_response(StatusCode::BAD_REQUEST, err.to_string()),
    };

    match current_sdk(&state)
        .await
        .get_json_path(&versions_path)
        .await
    {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "version history request failed",
            err.to_string(),
        ),
    }
}

async fn web_version_restore(
    State(state): State<WebState>,
    Path((key, version_id)): Path<(String, String)>,
    Json(request): Json<WebVersionRestoreRequest>,
) -> impl IntoResponse {
    if key.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "key must not be empty");
    }
    if version_id.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "version_id must not be empty");
    }

    let target_path = normalize_store_restore_path(&request.to_path, false);
    if target_path.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "target_path must not be empty");
    }

    match current_client(&state)
        .await
        .restore_version_path(key, version_id, target_path, false)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "version restore failed",
            err.to_string(),
        ),
    }
}

async fn web_media_thumbnail(
    State(state): State<WebState>,
    Query(query): Query<WebMediaThumbnailQuery>,
) -> impl IntoResponse {
    if query.key.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "key must not be empty");
    }

    let thumbnail_path = match build_media_thumbnail_request_path(&query) {
        Ok(path) => path,
        Err(err) => return error_response(StatusCode::BAD_REQUEST, err.to_string()),
    };

    let response = match current_sdk(&state)
        .await
        .get_relative_path(&thumbnail_path)
        .await
    {
        Ok(response) => response,
        Err(err) => {
            return logged_error_response(
                &state,
                StatusCode::BAD_GATEWAY,
                "thumbnail request failed",
                err.to_string(),
            );
        }
    };

    let mut headers = HeaderMap::new();
    if let Some(value) = response.headers.get(CONTENT_TYPE).cloned() {
        headers.insert(CONTENT_TYPE, value);
    }
    if let Some(value) = response.headers.get(CACHE_CONTROL).cloned() {
        headers.insert(CACHE_CONTROL, value);
    }

    (response.status, headers, response.body).into_response()
}

async fn web_media_cache_retry(
    State(state): State<WebState>,
    Query(query): Query<WebMediaThumbnailQuery>,
) -> impl IntoResponse {
    if query.key.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "key must not be empty");
    }

    let retry_path = match build_media_cache_retry_request_path(&query) {
        Ok(path) => path,
        Err(err) => return error_response(StatusCode::BAD_REQUEST, err.to_string()),
    };

    let response = match current_sdk(&state)
        .await
        .post_relative_path(&retry_path)
        .await
    {
        Ok(response) => response,
        Err(err) => {
            return logged_error_response(
                &state,
                StatusCode::BAD_GATEWAY,
                "media cache retry failed",
                err.to_string(),
            );
        }
    };

    let mut headers = HeaderMap::new();
    if let Some(value) = response.headers.get(CONTENT_TYPE).cloned() {
        headers.insert(CONTENT_TYPE, value);
    }

    (response.status, headers, response.body).into_response()
}

async fn web_map_config(State(state): State<WebState>) -> impl IntoResponse {
    let request_started_unix_ms = unix_ts_ms();
    let started_at = Instant::now();
    let sdk = current_sdk(&state).await;
    let result = sdk.get_relative_path("/maps/config").await;
    let connection_snapshot = sdk.connection_route_snapshot();
    let transport_diagnostics = format_transport_attempt_diagnostics(
        &connection_snapshot,
        "/maps/config",
        request_started_unix_ms,
    );
    let upstream_status_code = request_attempt_status_code(
        &connection_snapshot,
        "/maps/config",
        request_started_unix_ms,
    );

    let response = match result {
        Ok(response) if response.status.is_success() => response,
        Ok(response) => {
            push_runtime_log(
                &state,
                "WARN",
                format!(
                    "upstream map configuration request finished path=/maps/config outcome=http_error status_code={} duration_ms={} {transport_diagnostics}",
                    response.status,
                    started_at.elapsed().as_millis(),
                ),
            );
            response
        }
        Err(err) => {
            push_runtime_log(
                &state,
                "ERROR",
                format!(
                    "upstream map configuration request finished path=/maps/config outcome=transport_error upstream_status_code={} duration_ms={} {transport_diagnostics}",
                    upstream_status_code
                        .map(|status| status.to_string())
                        .unwrap_or_else(|| "unavailable".to_string()),
                    started_at.elapsed().as_millis(),
                ),
            );
            return logged_error_response(
                &state,
                StatusCode::BAD_GATEWAY,
                "map configuration request failed",
                err.to_string(),
            );
        }
    };

    let mut headers = HeaderMap::new();
    if let Some(value) = response.headers.get(CONTENT_TYPE).cloned() {
        headers.insert(CONTENT_TYPE, value);
    }
    (response.status, headers, response.body).into_response()
}

async fn web_map_mbtiles_metadata(
    State(state): State<WebState>,
    Query(query): Query<WebMapLogicalFileQuery>,
) -> impl IntoResponse {
    let manifest_key = query.manifest_key.trim();
    if manifest_key.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "manifest_key must not be empty");
    }

    let path = server_map_manifest_path("/maps/mbtiles-metadata", manifest_key);
    match proxy_server_map_request(&state, &path).await {
        Ok(response) => proxied_map_response(response),
        Err(error) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "map metadata request failed",
            error.to_string(),
        ),
    }
}

async fn web_map_logical_file(
    State(state): State<WebState>,
    method: Method,
    headers: HeaderMap,
    Query(query): Query<WebMapLogicalFileQuery>,
) -> impl IntoResponse {
    let request_cancellation = RequestCancellation::new();
    let _request_cancellation_guard = request_cancellation.guard();
    let started = Instant::now();
    if query.manifest_key.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "manifest_key must not be empty");
    }

    let loaded_manifest =
        match load_split_logical_file_manifest(&state, query.manifest_key.trim()).await {
            Ok(manifest) => manifest,
            Err(err) => {
                return logged_error_response(
                    &state,
                    StatusCode::BAD_GATEWAY,
                    "logical map manifest request failed",
                    err.to_string(),
                );
            }
        };

    let total_size_bytes = loaded_manifest.manifest.logical_size_bytes;
    let selected_range = match headers
        .get(RANGE)
        .and_then(|value| value.to_str().ok())
        .map(|value| parse_logical_file_range(value, total_size_bytes))
    {
        Some(Some(range)) => Some(range),
        Some(None) => {
            let mut response = StatusCode::RANGE_NOT_SATISFIABLE.into_response();
            let headers = response.headers_mut();
            headers.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            headers.insert(
                CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes */{total_size_bytes}"))
                    .unwrap_or_else(|_| HeaderValue::from_static("bytes */0")),
            );
            headers.insert(
                ETAG,
                HeaderValue::from_str(&loaded_manifest.etag)
                    .unwrap_or_else(|_| HeaderValue::from_static("\"invalid-etag\"")),
            );
            return response;
        }
        None => None,
    };

    if method != Method::HEAD
        && selected_range.is_none()
        && total_size_bytes > MAX_FULL_LOGICAL_FILE_GET_BYTES
    {
        return error_response(
            StatusCode::BAD_REQUEST,
            format!(
                "full logical file GET is disabled for files larger than {MAX_FULL_LOGICAL_FILE_GET_BYTES} bytes; use range requests"
            ),
        );
    }

    let mut response_headers = HeaderMap::new();
    response_headers.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    response_headers.insert(
        ETAG,
        HeaderValue::from_str(&loaded_manifest.etag)
            .unwrap_or_else(|_| HeaderValue::from_static("\"invalid-etag\"")),
    );
    response_headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(logical_file_content_type(
            &loaded_manifest.manifest.logical_format,
        )),
    );
    response_headers.insert(
        CONTENT_DISPOSITION,
        HeaderValue::from_str(&format!(
            "inline; filename=\"{}\"",
            file_name_from_key(&loaded_manifest.manifest.logical_key)
        ))
        .unwrap_or_else(|_| HeaderValue::from_static("inline")),
    );

    let content_length = selected_range
        .map(|range| range.end_inclusive - range.start + 1)
        .unwrap_or(total_size_bytes);
    response_headers.insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&content_length.to_string())
            .unwrap_or_else(|_| HeaderValue::from_static("0")),
    );

    if let Some(range) = selected_range {
        response_headers.insert(
            CONTENT_RANGE,
            HeaderValue::from_str(&format!(
                "bytes {}-{}/{}",
                range.start, range.end_inclusive, total_size_bytes
            ))
            .unwrap_or_else(|_| HeaderValue::from_static("bytes */0")),
        );
    }

    if method == Method::HEAD {
        return (
            selected_range
                .map(|_| StatusCode::PARTIAL_CONTENT)
                .unwrap_or(StatusCode::OK),
            response_headers,
            Vec::<u8>::new(),
        )
            .into_response();
    }

    let range_start = selected_range.map(|range| range.start).unwrap_or(0);
    let range_end_exclusive = selected_range
        .map(|range| range.end_inclusive.saturating_add(1))
        .unwrap_or(total_size_bytes);
    let sdk = current_sdk(&state).await;
    let mut body = Vec::with_capacity(content_length.min(1024 * 1024) as usize);

    for part in &loaded_manifest.manifest.parts {
        let part_start = part.offset_bytes;
        let part_end_exclusive = part.offset_bytes + part.size_bytes;
        if part_end_exclusive <= range_start || part_start >= range_end_exclusive {
            continue;
        }

        let segment_start = range_start.max(part_start);
        let segment_end_exclusive = range_end_exclusive.min(part_end_exclusive);
        let local_start = segment_start - part_start;
        let segment_length = segment_end_exclusive - segment_start;
        if segment_length == 0 {
            continue;
        }

        match download_object_range_bytes(ObjectRangeDownloadRequest {
            sdk: sdk.clone(),
            selection: ObjectRangeSelection {
                key: part.key.clone(),
                snapshot: None,
                version: None,
                start: local_start,
                length: segment_length,
            },
            perf_logging_enabled: state.map_perf_logging_enabled,
            cancelled: request_cancellation.flag(),
        })
        .await
        {
            Ok(bytes) => body.extend_from_slice(&bytes),
            Err(err) => {
                return logged_error_response(
                    &state,
                    StatusCode::BAD_GATEWAY,
                    "logical map range download failed",
                    err.to_string(),
                );
            }
        }
    }

    if body.len() as u64 != content_length {
        return error_response(
            StatusCode::BAD_GATEWAY,
            format!(
                "logical file reconstruction produced {} bytes, expected {content_length}",
                body.len()
            ),
        );
    }

    if state.map_perf_logging_enabled {
        info!(
            manifest_key = %query.manifest_key.trim(),
            method = %method,
            range_start,
            range_end_exclusive,
            content_length,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "map perf: served logical file bytes"
        );
    }

    (
        selected_range
            .map(|_| StatusCode::PARTIAL_CONTENT)
            .unwrap_or(StatusCode::OK),
        response_headers,
        body,
    )
        .into_response()
}

async fn web_map_xyz_tile(
    State(state): State<WebState>,
    Path((z, x, y)): Path<(u32, u32, u32)>,
    Query(query): Query<WebMapLogicalFileQuery>,
) -> impl IntoResponse {
    let manifest_key = query.manifest_key.trim();
    if manifest_key.is_empty() {
        return StatusCode::BAD_REQUEST.into_response();
    }

    let path = server_map_manifest_path(&format!("/maps/tiles/{z}/{x}/{y}"), manifest_key);
    match proxy_server_map_request(&state, &path).await {
        Ok(response) => proxied_map_response(response),
        Err(_) => StatusCode::BAD_GATEWAY.into_response(),
    }
}

async fn web_map_vector_tile(
    State(state): State<WebState>,
    Path((z, x, y)): Path<(u32, u32, u32)>,
    Query(query): Query<WebMapLogicalFileQuery>,
) -> impl IntoResponse {
    let manifest_key = query.manifest_key.trim();
    if manifest_key.is_empty() {
        return StatusCode::BAD_REQUEST.into_response();
    }

    let path = server_map_manifest_path(&format!("/maps/vector-tiles/{z}/{x}/{y}"), manifest_key);
    match proxy_server_map_request(&state, &path).await {
        Ok(response) => proxied_map_response(response),
        Err(_) => StatusCode::BAD_GATEWAY.into_response(),
    }
}

async fn web_map_font_range(
    State(state): State<WebState>,
    Path((fontstack, range)): Path<(String, String)>,
) -> impl IntoResponse {
    // Reject dot segments before constructing the SDK URL. Url::join normalizes
    // them and could otherwise redirect a malformed font request to another
    // authenticated /maps endpoint.
    if !is_safe_map_fontstack_segment(&fontstack) || !is_safe_map_glyph_range_segment(&range) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let path = server_map_font_path(&fontstack, &range);
    match proxy_server_map_request(&state, &path).await {
        Ok(response) => proxied_map_response(response),
        Err(_) => StatusCode::BAD_GATEWAY.into_response(),
    }
}

async fn web_cluster_status(
    State(state): State<WebState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let diagnostic_context = diagnostic_context_from_headers(&headers);
    match fetch_server_json_with_diagnostic_context(
        &state,
        "/cluster/status",
        diagnostic_context.as_deref(),
    )
    .await
    {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "cluster status request failed",
            err.to_string(),
        ),
    }
}

async fn web_cluster_nodes(State(state): State<WebState>) -> impl IntoResponse {
    match fetch_server_json(&state, "/cluster/nodes").await {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "cluster nodes request failed",
            err.to_string(),
        ),
    }
}

async fn web_cluster_task_queues(
    State(state): State<WebState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let diagnostic_context = diagnostic_context_from_headers(&headers);
    match fetch_server_json_with_diagnostic_context(
        &state,
        "/cluster/task-queues",
        diagnostic_context.as_deref(),
    )
    .await
    {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "cluster task queue request failed",
            err.to_string(),
        ),
    }
}

async fn web_replication_plan(State(state): State<WebState>) -> impl IntoResponse {
    match fetch_server_json(&state, "/cluster/replication/plan").await {
        Ok(value) => (StatusCode::OK, Json(value)).into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "replication plan request failed",
            err.to_string(),
        ),
    }
}

async fn web_store_list(
    State(state): State<WebState>,
    Query(query): Query<WebStoreListQuery>,
) -> impl IntoResponse {
    let view = match query.view.as_deref() {
        None => None,
        Some("tree") => Some(StoreIndexView::Tree),
        Some("raw") => Some(StoreIndexView::Raw),
        Some("children") => Some(StoreIndexView::Children),
        Some(other) => {
            return error_response(
                StatusCode::BAD_REQUEST,
                format!("unsupported store list view: {other}"),
            );
        }
    };

    let sort = match query.sort.as_deref() {
        None => None,
        Some("path_asc") => Some(StoreIndexSortOrder::PathAsc),
        Some("path_desc") => Some(StoreIndexSortOrder::PathDesc),
        Some("captured_asc") => Some(StoreIndexSortOrder::CapturedAsc),
        Some("captured_desc") => Some(StoreIndexSortOrder::CapturedDesc),
        Some("type_asc") => Some(StoreIndexSortOrder::TypeAsc),
        Some("type_desc") => Some(StoreIndexSortOrder::TypeDesc),
        Some("size_asc") => Some(StoreIndexSortOrder::SizeAsc),
        Some("size_desc") => Some(StoreIndexSortOrder::SizeDesc),
        Some("modified_asc") => Some(StoreIndexSortOrder::ModifiedAsc),
        Some("modified_desc") => Some(StoreIndexSortOrder::ModifiedDesc),
        Some(other) => {
            return error_response(
                StatusCode::BAD_REQUEST,
                format!("unsupported store list sort: {other}"),
            );
        }
    };

    let media_filter = match query.media_filter.as_deref() {
        None => None,
        Some("all") => Some(StoreIndexMediaFilter::All),
        Some("image") => Some(StoreIndexMediaFilter::Image),
        Some("video") => Some(StoreIndexMediaFilter::Video),
        Some(other) => {
            return error_response(
                StatusCode::BAD_REQUEST,
                format!("unsupported store list media filter: {other}"),
            );
        }
    };
    let viewport = match (query.south, query.west, query.north, query.east) {
        (None, None, None, None) => None,
        (Some(south), Some(west), Some(north), Some(east)) => Some(StoreIndexViewport {
            south,
            west,
            north,
            east,
        }),
        _ => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "south, west, north, and east must be provided together",
            );
        }
    };
    let require_labels = match web_label_filter_values(query.require_labels.as_deref()) {
        Ok(labels) => labels,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    let exclude_labels = match web_label_filter_values(query.exclude_labels.as_deref()) {
        Ok(labels) => labels,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };

    match current_sdk(&state)
        .await
        .store_index_with_options(
            query.prefix.as_deref(),
            query.depth.unwrap_or(1).max(1),
            query.snapshot.as_deref(),
            StoreIndexRequestOptions {
                view,
                cursor: None,
                page_size: None,
                offset: query.offset,
                limit: query.limit,
                sort,
                media_filter,
                captured_from_unix: query.captured_from_unix,
                captured_until_unix: query.captured_until_unix,
                viewport,
                require_labels,
                exclude_labels,
                synthesize_missing_folder_markers: matches!(
                    view,
                    Some(StoreIndexView::Tree | StoreIndexView::Children)
                ) && query.offset.is_none()
                    && query.limit.is_none()
                    && sort.is_none()
                    && media_filter.is_none(),
            },
        )
        .await
    {
        Ok(value) => (StatusCode::OK, Json(serde_json::json!(value))).into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "store list request failed",
            err.to_string(),
        ),
    }
}

async fn web_store_history(
    State(state): State<WebState>,
    Query(query): Query<WebStoreHistoryQuery>,
) -> impl IntoResponse {
    let request_path = match build_store_history_request_path(&query) {
        Ok(path) => path,
        Err(err) => return error_response(StatusCode::BAD_REQUEST, err.to_string()),
    };

    match current_sdk(&state)
        .await
        .request_relative_path(Method::GET, &request_path, Vec::new(), None)
        .await
    {
        Ok(response) => {
            let mut headers = HeaderMap::new();
            if let Some(value) = response.headers.get(CONTENT_TYPE).cloned() {
                headers.insert(CONTENT_TYPE, value);
            }
            (response.status, headers, response.body).into_response()
        }
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "store history request failed",
            err.to_string(),
        ),
    }
}

async fn web_store_history_restore(
    State(state): State<WebState>,
    Json(request): Json<WebStoreHistoryRestoreRequest>,
) -> impl IntoResponse {
    let payload = match serde_json::to_vec(&request) {
        Ok(payload) => payload,
        Err(err) => return error_response(StatusCode::BAD_REQUEST, err.to_string()),
    };
    match current_sdk(&state)
        .await
        .request_relative_path(
            Method::POST,
            "/store/history/restore",
            vec![("content-type".to_string(), "application/json".to_string())],
            Some(payload),
        )
        .await
    {
        Ok(response) => {
            let mut headers = HeaderMap::new();
            if let Some(value) = response.headers.get(CONTENT_TYPE).cloned() {
                headers.insert(CONTENT_TYPE, value);
            }
            (response.status, headers, response.body).into_response()
        }
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "store history restore request failed",
            err.to_string(),
        ),
    }
}

async fn web_gallery_map_clusters(
    State(state): State<WebState>,
    Query(query): Query<WebGalleryMapClustersQuery>,
) -> impl IntoResponse {
    let media_filter = match query.media_filter.as_deref() {
        None | Some("all") => StoreIndexMediaFilter::All,
        Some("image") => StoreIndexMediaFilter::Image,
        Some("video") => StoreIndexMediaFilter::Video,
        Some(other) => {
            return error_response(
                StatusCode::BAD_REQUEST,
                format!("unsupported gallery map media filter: {other}"),
            );
        }
    };
    let media_filter_value = match media_filter {
        StoreIndexMediaFilter::All => "all",
        StoreIndexMediaFilter::Image => "image",
        StoreIndexMediaFilter::Video => "video",
    };
    let zoom = query.zoom.unwrap_or(1).min(20);
    let zoom_precise = match query.zoom_precise {
        Some(zoom) if zoom.is_finite() => Some(zoom.clamp(0.0, 20.0)),
        None => None,
        _ => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "zoom_precise must be a finite number",
            );
        }
    };
    let mut request_url = Url::parse("http://web-ui.invalid/gallery/map/clusters")
        .expect("the gallery map clusters path is a valid URL");
    {
        let mut params = request_url.query_pairs_mut();
        if let Some(prefix) = query
            .prefix
            .as_deref()
            .map(str::trim)
            .filter(|prefix| !prefix.is_empty())
        {
            params.append_pair("prefix", prefix);
        }
        params
            .append_pair("depth", &query.depth.unwrap_or(1).max(1).to_string())
            .append_pair("media_filter", media_filter_value)
            .append_pair("south", &query.south.to_string())
            .append_pair("west", &query.west.to_string())
            .append_pair("north", &query.north.to_string())
            .append_pair("east", &query.east.to_string())
            .append_pair("zoom", &zoom.to_string());
        if let Some(zoom_precise) = zoom_precise {
            params.append_pair("zoom_precise", &zoom_precise.to_string());
        }
        if let Some(captured_from_unix) = query.captured_from_unix {
            params.append_pair("captured_from_unix", &captured_from_unix.to_string());
        }
        if let Some(captured_until_unix) = query.captured_until_unix {
            params.append_pair("captured_until_unix", &captured_until_unix.to_string());
        }
        if let Some(require_labels) = query
            .require_labels
            .as_deref()
            .map(str::trim)
            .filter(|labels| !labels.is_empty())
        {
            params.append_pair("require_labels", require_labels);
        }
        if let Some(exclude_labels) = query
            .exclude_labels
            .as_deref()
            .map(str::trim)
            .filter(|labels| !labels.is_empty())
        {
            params.append_pair("exclude_labels", exclude_labels);
        }
    }
    let mut path = request_url.path().to_string();
    if let Some(query) = request_url.query() {
        path.push('?');
        path.push_str(query);
    }
    match proxy_gallery_map_request(&state, GalleryMapUpstreamEndpoint::Clusters, &path).await {
        Ok(response) => {
            let mut headers = HeaderMap::new();
            if let Some(value) = response.headers.get(CONTENT_TYPE).cloned() {
                headers.insert(CONTENT_TYPE, value);
            }
            (response.status, headers, response.body).into_response()
        }
        Err(error) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "gallery map cluster request failed",
            error.to_string(),
        ),
    }
}

fn web_label_filter_values(raw: Option<&str>) -> std::result::Result<Vec<String>, &'static str> {
    parse_comma_separated_labels(raw)
}

async fn web_gallery_map_cluster_entries(
    State(state): State<WebState>,
    Query(query): Query<WebGalleryMapClusterEntriesQuery>,
) -> impl IntoResponse {
    if query.query_token.trim().is_empty() || query.cluster_id.trim().is_empty() {
        return error_response(
            StatusCode::BAD_REQUEST,
            "query_token and cluster_id are required",
        );
    }
    let mut request_url = Url::parse("http://web-ui.invalid/gallery/map/cluster-entries")
        .expect("the gallery map cluster entries path is a valid URL");
    request_url
        .query_pairs_mut()
        .append_pair("query_token", &query.query_token)
        .append_pair("cluster_id", &query.cluster_id)
        .append_pair("offset", &query.offset.unwrap_or(0).to_string())
        .append_pair("limit", &query.limit.unwrap_or(100).max(1).to_string());
    let mut path = request_url.path().to_string();
    if let Some(query) = request_url.query() {
        path.push('?');
        path.push_str(query);
    }
    match proxy_gallery_map_request(&state, GalleryMapUpstreamEndpoint::ClusterEntries, &path).await
    {
        Ok(response) => {
            let mut headers = HeaderMap::new();
            if let Some(value) = response.headers.get(CONTENT_TYPE).cloned() {
                headers.insert(CONTENT_TYPE, value);
            }
            (response.status, headers, response.body).into_response()
        }
        Err(error) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "gallery map cluster entries request failed",
            error.to_string(),
        ),
    }
}

async fn web_store_index_delta(
    State(state): State<WebState>,
    Query(query): Query<WebStoreIndexDeltaQuery>,
) -> impl IntoResponse {
    if query.token.trim().is_empty()
        || !query
            .token
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
    {
        return error_response(StatusCode::BAD_REQUEST, "token is malformed");
    }
    let mut path = format!("/store/index/delta?token={}", query.token);
    if let Some(limit) = query.limit {
        path.push_str(&format!("&limit={}", limit.max(1)));
    }
    match current_sdk(&state).await.get_relative_path(&path).await {
        Ok(response) => {
            let mut headers = HeaderMap::new();
            if let Some(value) = response.headers.get(CONTENT_TYPE).cloned() {
                headers.insert(CONTENT_TYPE, value);
            }
            (response.status, headers, response.body).into_response()
        }
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "store index delta request failed",
            err.to_string(),
        ),
    }
}

async fn web_store_get(
    State(state): State<WebState>,
    Query(query): Query<WebStoreGetQuery>,
) -> impl IntoResponse {
    if query.key.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "key must not be empty");
    }

    let source_object_id = query.object_id.as_deref().map(str::trim);
    if source_object_id.is_some_and(str::is_empty)
        || (source_object_id.is_some() && query.snapshot.is_some())
        || (source_object_id.is_some() && query.version.is_none())
    {
        return error_response(
            StatusCode::BAD_REQUEST,
            "object_id requires a version and cannot be combined with a snapshot",
        );
    }

    let client = current_client(&state).await;
    let payload_result = if let Some(object_id) = source_object_id {
        client
            .get_history_source_version(
                &query.key,
                object_id,
                query.version.as_deref().expect("checked above"),
            )
            .await
    } else if query.snapshot.is_none() && query.version.is_none() {
        client.get_cached_or_fetch(&query.key).await
    } else {
        client
            .get_with_selector(
                &query.key,
                query.snapshot.as_deref(),
                query.version.as_deref(),
            )
            .await
    };

    match payload_result {
        Ok(payload) => {
            let total_size_bytes = payload.len();
            let preview_size_bytes = query
                .preview_bytes
                .filter(|limit| *limit > 0)
                .map(|limit| limit.min(total_size_bytes));
            let truncated = preview_size_bytes
                .map(|preview_size_bytes| preview_size_bytes < total_size_bytes)
                .unwrap_or(false);
            let visible_payload = match preview_size_bytes {
                Some(preview_size_bytes) => &payload[..preview_size_bytes],
                None => payload.as_ref(),
            };

            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "key": query.key,
                    "snapshot": query.snapshot,
                    "version": query.version,
                    "value": String::from_utf8_lossy(visible_payload),
                    "truncated": truncated,
                    "total_size_bytes": total_size_bytes,
                    "preview_size_bytes": preview_size_bytes,
                })),
            )
                .into_response()
        }
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "store get request failed",
            err.to_string(),
        ),
    }
}

async fn web_store_put(
    State(state): State<WebState>,
    Json(payload): Json<WebStorePutRequest>,
) -> impl IntoResponse {
    let WebStorePutRequest { key, value } = payload;

    if key.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "key must not be empty");
    }

    match current_client(&state)
        .await
        .put(key, Bytes::from(value))
        .await
    {
        Ok(meta) => (
            StatusCode::CREATED,
            Json(serde_json::json!({
                "key": meta.key,
                "size_bytes": meta.size_bytes
            })),
        )
            .into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "store put request failed",
            err.to_string(),
        ),
    }
}

async fn web_store_labels(
    State(state): State<WebState>,
    Json(request): Json<WebStoreLabelsRequest>,
) -> impl IntoResponse {
    let path = request.path.trim();
    if path.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "path must not be empty");
    }

    match current_sdk(&state)
        .await
        .set_media_labels(path, request.labels)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "store labels request failed",
            err.to_string(),
        ),
    }
}

async fn web_store_rename(
    State(state): State<WebState>,
    Json(request): Json<WebStoreRenameRequest>,
) -> impl IntoResponse {
    if request.from_path.trim().is_empty() || request.to_path.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "paths must not be empty");
    }

    match current_client(&state)
        .await
        .rename_path(
            request.from_path.clone(),
            request.to_path.clone(),
            request.overwrite,
        )
        .await
    {
        Ok(()) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "from_path": request.from_path,
                "to_path": request.to_path,
                "renamed": true
            })),
        )
            .into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "store rename request failed",
            err.to_string(),
        ),
    }
}

async fn web_store_delete(
    State(state): State<WebState>,
    Query(query): Query<WebStoreDeleteQuery>,
) -> impl IntoResponse {
    if query.key.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "key must not be empty");
    }

    let client = current_client(&state).await;
    match client.delete_path(&query.key).await {
        Ok(()) => {
            let _ = client.remove_cached(&query.key).await;
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "key": query.key,
                    "deleted": true
                })),
            )
                .into_response()
        }
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "store delete request failed",
            err.to_string(),
        ),
    }
}

async fn web_store_restore(
    State(state): State<WebState>,
    Json(request): Json<WebStoreRestoreRequest>,
) -> impl IntoResponse {
    let snapshot = request.snapshot.trim();
    if snapshot.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "snapshot must not be empty");
    }

    let source_path = normalize_store_restore_path(&request.source_path, request.recursive);
    if source_path.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "source_path must not be empty");
    }

    let target_path = normalize_store_restore_path(&request.target_path, request.recursive);
    if target_path.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "target_path must not be empty");
    }

    match current_client(&state)
        .await
        .restore_path_from_snapshot(
            snapshot.to_string(),
            source_path.clone(),
            target_path.clone(),
            request.recursive,
            false,
        )
        .await
    {
        Ok(report) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "snapshot": report.snapshot_id,
                "source_path": report.source_path,
                "target_path": report.target_path,
                "recursive": report.recursive,
                "restored_count": report.restored_count,
            })),
        )
            .into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "store restore request failed",
            err.to_string(),
        ),
    }
}

async fn web_store_upload_start(
    State(state): State<WebState>,
    Json(request): Json<WebStoreUploadSessionStartRequest>,
) -> impl IntoResponse {
    if request.key.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "key must not be empty");
    }

    match current_sdk(&state)
        .await
        .begin_upload_session(request.key.trim(), request.total_size_bytes)
        .await
    {
        Ok(session) => (StatusCode::CREATED, Json(session)).into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "upload session start failed",
            err.to_string(),
        ),
    }
}

async fn web_store_upload_chunk(
    State(state): State<WebState>,
    Path((upload_id, index)): Path<(String, usize)>,
    payload: Bytes,
) -> impl IntoResponse {
    if upload_id.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "upload_id must not be empty");
    }

    match current_sdk(&state)
        .await
        .upload_session_chunk_bytes(upload_id.trim(), index, payload.to_vec())
        .await
    {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "upload session chunk failed",
            err.to_string(),
        ),
    }
}

async fn web_store_upload_complete(
    State(state): State<WebState>,
    Path(upload_id): Path<String>,
) -> impl IntoResponse {
    if upload_id.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "upload_id must not be empty");
    }

    match current_sdk(&state)
        .await
        .finalize_upload_session(upload_id.trim())
        .await
    {
        Ok(response) => (StatusCode::CREATED, Json(response)).into_response(),
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "upload session completion failed",
            err.to_string(),
        ),
    }
}

async fn web_store_put_binary(
    State(state): State<WebState>,
    Query(query): Query<WebStoreBinaryPutQuery>,
    payload: Bytes,
) -> impl IntoResponse {
    if query.key.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "key must not be empty");
    }

    match current_client(&state)
        .await
        .put_large_aware(query.key.clone(), payload)
        .await
    {
        Ok(report) => {
            let upload_mode = match report.upload_mode {
                UploadMode::Direct => "direct",
                UploadMode::Chunked => "chunked",
            };

            (
                StatusCode::CREATED,
                Json(serde_json::json!({
                    "key": report.meta.key,
                    "size_bytes": report.meta.size_bytes,
                    "upload_mode": upload_mode,
                    "chunk_size_bytes": report.chunk_size_bytes,
                    "chunk_count": report.chunk_count,
                })),
            )
                .into_response()
        }
        Err(err) => logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "binary put request failed",
            err.to_string(),
        ),
    }
}

#[derive(Clone, Copy)]
enum BinaryResponsePresentation {
    Attachment,
    Inline,
}

impl BinaryResponsePresentation {
    fn producer_class(self) -> bounded_body::StreamProducerClass {
        match self {
            Self::Attachment => bounded_body::StreamProducerClass::Attachment,
            Self::Inline => bounded_body::StreamProducerClass::Inline,
        }
    }
}

struct SelectedRangeWriter<'a> {
    output: &'a mut dyn Write,
    cancellation: &'a bounded_body::StreamCancellation,
    selection_start: u64,
    selection_end_exclusive: u64,
    source_offset: u64,
}

impl<'a> SelectedRangeWriter<'a> {
    fn new(
        output: &'a mut dyn Write,
        cancellation: &'a bounded_body::StreamCancellation,
        selection: LogicalFileByteRange,
    ) -> Self {
        Self {
            output,
            cancellation,
            selection_start: selection.start,
            selection_end_exclusive: selection.end_inclusive.saturating_add(1),
            source_offset: 0,
        }
    }
}

impl Write for SelectedRangeWriter<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.cancellation.mark_activity();
        let buffer_start = self.source_offset;
        let buffer_end = buffer_start.saturating_add(buffer.len() as u64);
        self.source_offset = buffer_end;

        let selected_start = buffer_start.max(self.selection_start);
        let selected_end = buffer_end.min(self.selection_end_exclusive);
        if selected_start < selected_end {
            let local_start = (selected_start - buffer_start) as usize;
            let local_end = (selected_end - buffer_start) as usize;
            self.output.write_all(&buffer[local_start..local_end])?;
        }
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

async fn binary_stream_body(
    sdk: BerryKeepClient,
    query: WebStoreBinaryGetQuery,
    total_size_bytes: u64,
    selected_range: Option<LogicalFileByteRange>,
    upstream_accepts_ranges: bool,
    presentation: BinaryResponsePresentation,
) -> io::Result<Body> {
    let output_length = selected_range
        .map(|range| range.end_inclusive - range.start + 1)
        .unwrap_or(total_size_bytes);
    if output_length == 0 {
        return Ok(Body::empty());
    }

    bounded_body::from_blocking_writer(
        output_length,
        presentation.producer_class(),
        move |writer, cancellation| {
            let (download_range, slice_selection) = match (selected_range, upstream_accepts_ranges)
            {
                (Some(range), false) => (
                    RequestedRange {
                        offset: 0,
                        length: total_size_bytes,
                    },
                    Some(range),
                ),
                (Some(range), true) => (
                    RequestedRange {
                        offset: range.start,
                        length: output_length,
                    },
                    None,
                ),
                (None, _) => (
                    RequestedRange {
                        offset: 0,
                        length: total_size_bytes,
                    },
                    None,
                ),
            };
            let mut selected_writer;
            let download_writer: &mut dyn Write = if let Some(selection) = slice_selection {
                selected_writer = SelectedRangeWriter::new(writer, cancellation, selection);
                &mut selected_writer
            } else {
                writer
            };
            let mut on_progress = |_progress: client_sdk::berrykeep_client::DownloadProgress| {};
            let should_cancel = || cancellation.is_cancelled();
            sdk.download_range_to_writer_with_progress_blocking(
                DownloadRangeRequest {
                    key: query.key.as_str(),
                    snapshot: query.snapshot.as_deref(),
                    version: query.version.as_deref(),
                    object_id: None,
                    range: download_range,
                },
                download_writer,
                &mut on_progress,
                &should_cancel,
            )
            .with_context(|| format!("failed streaming binary object key={}", query.key))?;
            Ok(())
        },
    )
    .await
}

fn binary_content_headers(
    key: &str,
    presentation: BinaryResponsePresentation,
) -> Result<HeaderMap> {
    let (content_type, content_disposition) = match presentation {
        BinaryResponsePresentation::Attachment => (
            "application/octet-stream",
            build_attachment_content_disposition(key),
        ),
        BinaryResponsePresentation::Inline => (
            inline_binary_content_type_for(key),
            build_inline_content_disposition(key),
        ),
    };
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_str(content_type)?);
    headers.insert(
        CONTENT_DISPOSITION,
        HeaderValue::from_str(&content_disposition)?,
    );
    Ok(headers)
}

async fn web_store_binary_response(
    state: WebState,
    method: Method,
    headers: HeaderMap,
    query: WebStoreBinaryGetQuery,
    presentation: BinaryResponsePresentation,
) -> Response {
    if query.key.trim().is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "key must not be empty");
    }

    let sdk = current_sdk(&state).await;
    let head = match sdk
        .head_object(
            &query.key,
            query.snapshot.as_deref(),
            query.version.as_deref(),
        )
        .await
    {
        Ok(head) => head,
        Err(err) => {
            return logged_error_response(
                &state,
                StatusCode::BAD_GATEWAY,
                "binary head request failed",
                err.to_string(),
            );
        }
    };

    let total_size_bytes = head.total_size_bytes;
    let selected_range = match headers
        .get(RANGE)
        .and_then(|value| value.to_str().ok())
        .map(|value| parse_logical_file_range(value, total_size_bytes))
    {
        Some(Some(range)) => Some(range),
        Some(None) => {
            let mut response = StatusCode::RANGE_NOT_SATISFIABLE.into_response();
            let response_headers = response.headers_mut();
            response_headers.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            response_headers.insert(
                CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes */{total_size_bytes}"))
                    .unwrap_or_else(|_| HeaderValue::from_static("bytes */0")),
            );
            if let Some(etag) = head.etag.as_deref()
                && let Ok(value) = HeaderValue::from_str(etag)
            {
                response_headers.insert(ETAG, value);
            }
            return response;
        }
        None => None,
    };

    let mut response_headers = match binary_content_headers(&query.key, presentation) {
        Ok(headers) => headers,
        Err(err) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("invalid binary response header: {err}"),
            );
        }
    };
    response_headers.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if let Some(etag) = head.etag.as_deref()
        && let Ok(value) = HeaderValue::from_str(etag)
    {
        response_headers.insert(ETAG, value);
    }

    let content_length = selected_range
        .map(|range| {
            range
                .end_inclusive
                .saturating_sub(range.start)
                .saturating_add(1)
        })
        .unwrap_or(total_size_bytes);
    response_headers.insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&content_length.to_string())
            .unwrap_or_else(|_| HeaderValue::from_static("0")),
    );

    if let Some(range) = selected_range {
        response_headers.insert(
            CONTENT_RANGE,
            HeaderValue::from_str(&format!(
                "bytes {}-{}/{}",
                range.start, range.end_inclusive, total_size_bytes
            ))
            .unwrap_or_else(|_| HeaderValue::from_static("bytes */0")),
        );
    }

    if method == Method::HEAD {
        return (
            selected_range
                .map(|_| StatusCode::PARTIAL_CONTENT)
                .unwrap_or(StatusCode::OK),
            response_headers,
            Body::empty(),
        )
            .into_response();
    }

    let body = match binary_stream_body(
        sdk,
        query,
        total_size_bytes,
        selected_range,
        head.accept_ranges,
        presentation,
    )
    .await
    {
        Ok(body) => body,
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
            tracing::warn!(%error, "binary stream capacity unavailable");
            let mut response = error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "binary stream capacity is temporarily exhausted",
            );
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from_static("1"));
            return response;
        }
        Err(error) => {
            return logged_error_response(
                &state,
                StatusCode::INTERNAL_SERVER_ERROR,
                "binary stream producer failed to start",
                error.to_string(),
            );
        }
    };

    (
        selected_range
            .map(|_| StatusCode::PARTIAL_CONTENT)
            .unwrap_or(StatusCode::OK),
        response_headers,
        body,
    )
        .into_response()
}

async fn web_store_get_binary(
    State(state): State<WebState>,
    method: Method,
    headers: HeaderMap,
    Query(query): Query<WebStoreBinaryGetQuery>,
) -> Response {
    web_store_binary_response(
        state,
        method,
        headers,
        query,
        BinaryResponsePresentation::Attachment,
    )
    .await
}

async fn web_store_stream_binary(
    State(state): State<WebState>,
    method: Method,
    headers: HeaderMap,
    Query(query): Query<WebStoreBinaryGetQuery>,
) -> Response {
    web_store_binary_response(
        state,
        method,
        headers,
        query,
        BinaryResponsePresentation::Inline,
    )
    .await
}

async fn web_rendezvous(State(state): State<WebState>, headers: HeaderMap) -> impl IntoResponse {
    let started_at = Instant::now();
    let diagnostic_context = diagnostic_context_from_headers(&headers);
    let view = build_rendezvous_view(&state).await;
    log_local_diagnostic_request(
        &state,
        diagnostic_context.as_deref(),
        "/rendezvous",
        started_at,
    );
    (StatusCode::OK, Json(view)).into_response()
}

async fn web_connection_routes(State(state): State<WebState>) -> impl IntoResponse {
    let snapshot: ClientConnectionRouteSnapshot = {
        let runtime = state.runtime.read().await;
        runtime.sdk.connection_route_snapshot()
    };
    (StatusCode::OK, Json(snapshot)).into_response()
}

async fn web_refresh_connection_routes(State(state): State<WebState>) -> impl IntoResponse {
    let sdk = {
        let runtime = state.runtime.read().await;
        runtime.sdk.clone()
    };
    (
        StatusCode::OK,
        Json(sdk.refresh_connection_route_snapshot().await),
    )
        .into_response()
}

async fn web_connection_services(State(state): State<WebState>) -> Response {
    let probe_client = {
        let runtime = state.runtime.read().await;
        match runtime.rendezvous.as_ref() {
            Some(config) => build_rendezvous_probe_client(config),
            None => Ok(runtime.sdk.rendezvous_client()),
        }
    };
    let snapshot = match probe_client {
        Ok(Some(client)) => client.probe_service_health().await,
        Ok(None) => Ok(client_sdk::RendezvousServiceHealthSnapshot {
            generated_at_unix_ms: unix_ts_ms(),
            endpoints: Vec::new(),
        }),
        Err(error) => Err(error),
    };
    match snapshot {
        Ok(snapshot) => ([(CACHE_CONTROL, "no-store")], Json(snapshot)).into_response(),
        Err(error) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Cannot check connection services: {error:#}"),
        ),
    }
}

async fn web_refresh_rendezvous(State(state): State<WebState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(probe_rendezvous_and_build_view(&state).await),
    )
        .into_response()
}

async fn web_latency_test(
    State(state): State<WebState>,
    Json(payload): Json<WebLatencyProbeRequest>,
) -> impl IntoResponse {
    let config = web_latency_probe_config(payload);
    if let Err(error) = config.validate() {
        return error_response(StatusCode::BAD_REQUEST, error.to_string());
    }

    let (current_client, diagnostic_targets, identity) = {
        let runtime = state.runtime.read().await;
        let diagnostic_targets = runtime
            .rendezvous
            .as_ref()
            .map(|config| config.bootstrap.diagnostic_targets())
            .transpose();
        let diagnostic_targets = match diagnostic_targets {
            Ok(targets) => targets.unwrap_or_default(),
            Err(error) => {
                return logged_error_response(
                    &state,
                    StatusCode::BAD_GATEWAY,
                    "latency diagnostics bootstrap expansion failed",
                    error.to_string(),
                );
            }
        };
        (
            runtime.sdk.clone(),
            diagnostic_targets,
            runtime
                .rendezvous
                .as_ref()
                .and_then(|config| config.client_identity.clone()),
        )
    };

    let mut entries = vec![spawn_web_latency_probe_task(
        WebLatencyProbeTask {
            path_id: "current".to_string(),
            label: "Current runtime path".to_string(),
            transport_mode: if current_client.uses_relay_transport() {
                "relay".to_string()
            } else {
                "direct".to_string()
            },
            uses_current_runtime: true,
            target: web_latency_target_description(&current_client),
            client: current_client.clone(),
        },
        &config,
    )];

    if current_client.uses_relay_transport()
        && let Some(target) = diagnostic_targets.direct.as_ref()
    {
        match build_client_with_optional_identity_from_planned_target(target, identity.as_ref()) {
            Ok(client) => {
                entries.push(spawn_web_latency_probe_task(
                    WebLatencyProbeTask {
                        path_id: "direct".to_string(),
                        label: "Direct bootstrap path".to_string(),
                        transport_mode: "direct".to_string(),
                        uses_current_runtime: false,
                        target: target.server_base_url.clone(),
                        client,
                    },
                    &config,
                ));
            }
            Err(error) => entries.push(PendingWebLatencyProbeEntry::Ready(
                WebLatencyProbeTargetResult {
                    path_id: "direct".to_string(),
                    label: "Direct bootstrap path".to_string(),
                    transport_mode: "direct".to_string(),
                    uses_current_runtime: false,
                    target: target.server_base_url.clone(),
                    result: None,
                    error: Some(error.to_string()),
                },
            )),
        }
    }

    push_web_relay_latency_probe_entries(
        &mut entries,
        &current_client,
        &diagnostic_targets,
        identity.as_ref(),
        &config,
        true,
    );
    let mut targets = collect_web_latency_probe_entries(entries).await;
    dedup_web_latency_targets(&mut targets);

    let comparison = select_web_direct_and_relay_results(&targets)
        .and_then(|(direct, relay)| compare_direct_and_relay_latency(Some(direct), Some(relay)));

    (
        StatusCode::OK,
        Json(WebLatencyProbeResponse {
            generated_at_unix_ms: unix_ts_ms(),
            config,
            targets,
            comparison,
        }),
    )
        .into_response()
}

async fn web_update_rendezvous(
    State(state): State<WebState>,
    Json(payload): Json<WebRendezvousUpdateRequest>,
) -> impl IntoResponse {
    let rendezvous = {
        let runtime = state.runtime.read().await;
        runtime.rendezvous.clone()
    };
    let Some(existing) = rendezvous else {
        return error_response(
            StatusCode::BAD_REQUEST,
            "rendezvous configuration is only editable when the web UI was started from a bootstrap-based client",
        );
    };

    let mut bootstrap = existing.bootstrap.clone();
    bootstrap.rendezvous_urls = normalize_rendezvous_urls(&payload.rendezvous_urls);
    if let Err(error) = bootstrap.validate() {
        return error_response(StatusCode::BAD_REQUEST, error.to_string());
    }

    let build_bootstrap = bootstrap.clone();
    let build_identity = existing.client_identity.clone();
    let sdk_result = tokio::task::spawn_blocking(move || {
        build_bootstrap.build_client_with_optional_identity(build_identity.as_ref())
    })
    .await;
    let sdk = match sdk_result {
        Ok(Ok(client)) => client,
        Ok(Err(error)) => {
            return logged_error_response(
                &state,
                StatusCode::BAD_GATEWAY,
                "rendezvous client rebuild failed",
                error.to_string(),
            );
        }
        Err(error) => {
            return logged_error_response(
                &state,
                StatusCode::BAD_GATEWAY,
                "rendezvous client rebuild task failed",
                format!("client rebuild task panicked: {error}"),
            );
        }
    };

    if let Some(persistence) = existing.persistence.as_ref()
        && let Err(error) = persistence.persist(&bootstrap)
    {
        return logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "rendezvous bootstrap persistence failed",
            error.to_string(),
        );
    }

    if let Err(error) = apply_runtime_client(
        &state,
        sdk,
        bootstrap,
        existing.client_identity,
        existing.persistence,
    )
    .await
    {
        return logged_error_response(
            &state,
            StatusCode::BAD_GATEWAY,
            "runtime client swap failed",
            error.to_string(),
        );
    }

    (
        StatusCode::OK,
        Json(probe_rendezvous_and_build_view(&state).await),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::{
        DIAGNOSTIC_CONTEXT_HEADER, EMBEDDED_WEB_UI_SESSION_COOKIE, EMBEDDED_WEB_UI_SESSION_HEADER,
        EmbeddedWebUiSessionAuthorization, ErrorResponseBody, WebUiConfig, client_cache_scope,
        error_response, is_safe_map_fontstack_segment, is_safe_map_glyph_range_segment,
        is_safe_web_ui_method, normalize_store_restore_path, router, trusted_loopback_origin,
        web_latency_probe_timeout,
    };
    use axum::body::to_bytes;
    use axum::extract::{Path, Query};
    use axum::http::header::{CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE, HOST, ORIGIN};
    use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
    use axum::response::{IntoResponse, Response};
    use axum::routing::get;
    use axum::{Router, middleware};
    use client_sdk::{
        BerryKeepClient, ClientIdentityMaterial, LatencyProbeConfig,
        berrykeep_client::RelativePathResponse,
    };
    use common::logging::LogBuffer;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::task::JoinHandle;
    use uuid::Uuid;

    async fn start_session_test_server(
        authorization: EmbeddedWebUiSessionAuthorization,
    ) -> (String, JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener should bind");
        let address = listener
            .local_addr()
            .expect("test listener should have a local address");
        assert!(address.ip().is_loopback());

        let app = router(
            WebUiConfig::from_client(BerryKeepClient::from_direct_base_url("http://127.0.0.1:9"))
                .with_embedded_session_authorization(authorization),
        );
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        (format!("http://{address}"), task)
    }

    async fn start_embedded_map_asset_test_server(
        authorization: EmbeddedWebUiSessionAuthorization,
    ) -> (String, JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener should bind");
        let address = listener
            .local_addr()
            .expect("test listener should have a local address");
        let app = Router::new()
            .route(
                "/api/v1/maps/tiles/{z}/{x}/{y}",
                get(|| async {
                    (
                        StatusCode::OK,
                        [(
                            CACHE_CONTROL.as_str(),
                            "private, max-age=3600, stale-while-revalidate=86400",
                        )],
                    )
                }),
            )
            .layer(middleware::from_fn_with_state(
                authorization,
                super::require_embedded_web_ui_session,
            ));
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        (format!("http://{address}"), task)
    }

    const MAP_PROXY_TEST_MANIFEST_KEY: &str = "sys/maps/client-proxy.mbtiles.manifest.json";

    async fn map_proxy_test_metadata(Query(query): Query<HashMap<String, String>>) -> Response {
        match query.get("manifest_key").map(String::as_str) {
            Some(MAP_PROXY_TEST_MANIFEST_KEY) => (
                StatusCode::OK,
                [(CONTENT_TYPE.as_str(), "application/json")],
                r#"{"name":"Client proxy map","format":"png"}"#,
            )
                .into_response(),
            Some("sys/maps/missing.mbtiles.manifest.json") => (
                StatusCode::NOT_FOUND,
                [(CONTENT_TYPE.as_str(), "application/json")],
                r#"{"error":"map does not exist"}"#,
            )
                .into_response(),
            _ => StatusCode::BAD_REQUEST.into_response(),
        }
    }

    async fn map_proxy_test_raster(
        Path((z, x, y)): Path<(u32, u32, u32)>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Response {
        if (z, x, y) == (3, 4, 5)
            && query.get("manifest_key").map(String::as_str) == Some(MAP_PROXY_TEST_MANIFEST_KEY)
        {
            (
                StatusCode::OK,
                [
                    (CONTENT_TYPE.as_str(), "image/png"),
                    (
                        CACHE_CONTROL.as_str(),
                        "public, max-age=3600, stale-while-revalidate=86400",
                    ),
                ],
                b"raster-tile".as_slice(),
            )
                .into_response()
        } else {
            StatusCode::BAD_REQUEST.into_response()
        }
    }

    async fn map_proxy_test_vector(
        Path((z, x, y)): Path<(u32, u32, u32)>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Response {
        if (z, x, y) == (3, 4, 5)
            && query.get("manifest_key").map(String::as_str) == Some(MAP_PROXY_TEST_MANIFEST_KEY)
        {
            (
                StatusCode::OK,
                [(CONTENT_TYPE.as_str(), "application/vnd.mapbox-vector-tile")],
                b"vector-tile".as_slice(),
            )
                .into_response()
        } else {
            StatusCode::BAD_REQUEST.into_response()
        }
    }

    async fn map_proxy_test_glyph(Path((fontstack, range)): Path<(String, String)>) -> Response {
        if fontstack == "Noto Sans Regular" && range == "0-255.pbf" {
            (
                StatusCode::OK,
                [
                    (CONTENT_TYPE.as_str(), "application/x-protobuf"),
                    (
                        CACHE_CONTROL.as_str(),
                        "public, max-age=86400, stale-while-revalidate=604800",
                    ),
                ],
                b"glyph-range".as_slice(),
            )
                .into_response()
        } else {
            StatusCode::BAD_REQUEST.into_response()
        }
    }

    fn map_proxy_test_upstream_router() -> Router {
        Router::new()
            .route(
                "/api/v1/maps/mbtiles-metadata",
                get(map_proxy_test_metadata),
            )
            .route("/api/v1/maps/tiles/{z}/{x}/{y}", get(map_proxy_test_raster))
            .route(
                "/api/v1/maps/vector-tiles/{z}/{x}/{y}",
                get(map_proxy_test_vector),
            )
            .route(
                "/api/v1/maps/fonts/{fontstack}/{range}",
                get(map_proxy_test_glyph),
            )
    }

    #[test]
    fn web_ui_writes_require_their_own_browser_origin() {
        let mut headers = HeaderMap::new();
        headers.insert(HOST, HeaderValue::from_static("localhost:4100"));
        assert!(super::web_service_gateway::request_origin_allowed(
            &headers,
            "http://localhost:4100"
        ));

        headers.insert(ORIGIN, HeaderValue::from_static("http://localhost:4100"));
        headers.insert("sec-fetch-site", HeaderValue::from_static("same-origin"));
        assert!(super::web_service_gateway::request_origin_allowed(
            &headers,
            "http://localhost:4100"
        ));

        headers.insert(
            ORIGIN,
            HeaderValue::from_static("http://home-nas.localhost:4100"),
        );
        assert!(!super::web_service_gateway::request_origin_allowed(
            &headers,
            "http://localhost:4100"
        ));
        assert!(is_safe_web_ui_method(&Method::GET));
        assert!(!is_safe_web_ui_method(&Method::POST));
    }

    #[test]
    fn local_web_ui_origin_is_limited_to_loopback_authorities() {
        assert_eq!(
            trusted_loopback_origin("localhost:4100").as_deref(),
            Some("http://localhost:4100")
        );
        assert_eq!(
            trusted_loopback_origin("127.0.0.1:4100").as_deref(),
            Some("http://127.0.0.1:4100")
        );
        assert_eq!(
            trusted_loopback_origin("[::1]:4100").as_deref(),
            Some("http://[::1]:4100")
        );
        assert!(trusted_loopback_origin("home-nas.localhost:4100").is_none());
        assert!(trusted_loopback_origin("evil.example:4100").is_none());
    }

    #[tokio::test]
    async fn cross_origin_binary_store_writes_are_rejected_before_reaching_the_client() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("web listener should bind");
        let address = listener
            .local_addr()
            .expect("web listener should have an address");
        let server = tokio::spawn(async move {
            let app = router(WebUiConfig::from_client(
                BerryKeepClient::from_direct_base_url("http://127.0.0.1:9"),
            ));
            let _ = axum::serve(listener, app).await;
        });

        let response = reqwest::Client::new()
            .post(format!(
                "http://{address}/api/v1/store/put-binary?key=cross-origin-write"
            ))
            .header(ORIGIN, "http://home-nas.localhost:4100")
            .header("sec-fetch-site", "same-site")
            .body("blocked")
            .send()
            .await
            .expect("cross-origin request should receive an HTTP response");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        let rebinding_response = reqwest::Client::new()
            .post(format!(
                "http://{address}/api/v1/store/put-binary?key=dns-rebinding-write"
            ))
            .header(HOST, "evil.example")
            .header(ORIGIN, "http://evil.example")
            .header("sec-fetch-site", "same-origin")
            .body("blocked")
            .send()
            .await
            .expect("DNS-rebinding request should receive an HTTP response");
        assert_eq!(rebinding_response.status(), StatusCode::FORBIDDEN);

        server.abort();
    }

    #[tokio::test]
    async fn gallery_map_cluster_entries_preserve_the_upstream_stale_reset() {
        let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("upstream listener should bind");
        let upstream_address = upstream_listener
            .local_addr()
            .expect("upstream listener should have an address");
        let upstream = tokio::spawn(async move {
            let app = axum::Router::new().route(
                "/api/v1/gallery/map/cluster-entries",
                axum::routing::get(|| async {
                    (
                        StatusCode::CONFLICT,
                        axum::Json(serde_json::json!({
                            "code": "gallery_map_cluster_stale",
                            "reset": true,
                        })),
                    )
                }),
            );
            let _ = axum::serve(upstream_listener, app).await;
        });

        let web_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("web listener should bind");
        let web_address = web_listener
            .local_addr()
            .expect("web listener should have an address");
        let app = router(WebUiConfig::from_client(
            BerryKeepClient::from_direct_base_url(format!("http://{upstream_address}")),
        ));
        let web = tokio::spawn(async move {
            let _ = axum::serve(web_listener, app).await;
        });

        let response = reqwest::get(format!(
            "http://{web_address}/api/v1/gallery/map/cluster-entries?query_token=token&cluster_id=0_0"
        ))
        .await
        .expect("web proxy request should complete");
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(
            response
                .json::<serde_json::Value>()
                .await
                .expect("stale response should remain JSON"),
            serde_json::json!({ "code": "gallery_map_cluster_stale", "reset": true })
        );

        web.abort();
        upstream.abort();
    }

    #[tokio::test]
    async fn gallery_map_clusters_forward_the_capture_time_range_upstream() {
        let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("upstream listener should bind");
        let upstream_address = upstream_listener
            .local_addr()
            .expect("upstream listener should have an address");
        let upstream = tokio::spawn(async move {
            let app = axum::Router::new().route(
                "/api/v1/gallery/map/clusters",
                axum::routing::get(|Query(query): Query<HashMap<String, String>>| async move {
                    axum::Json(query)
                }),
            );
            let _ = axum::serve(upstream_listener, app).await;
        });

        let web_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("web listener should bind");
        let web_address = web_listener
            .local_addr()
            .expect("web listener should have an address");
        let app = router(WebUiConfig::from_client(
            BerryKeepClient::from_direct_base_url(format!("http://{upstream_address}")),
        ));
        let web = tokio::spawn(async move {
            let _ = axum::serve(web_listener, app).await;
        });

        let response = reqwest::get(format!(
            "http://{web_address}/api/v1/gallery/map/clusters?depth=1&media_filter=all&captured_from_unix=20&captured_until_unix=30&south=-90&west=-180&north=90&east=180&zoom=1"
        ))
        .await
        .expect("web proxy clusters request should complete");
        assert_eq!(response.status(), StatusCode::OK);
        let forwarded_query = response
            .json::<HashMap<String, String>>()
            .await
            .expect("upstream query should remain JSON");
        assert_eq!(
            forwarded_query
                .get("captured_from_unix")
                .map(String::as_str),
            Some("20")
        );
        assert_eq!(
            forwarded_query
                .get("captured_until_unix")
                .map(String::as_str),
            Some("30")
        );

        web.abort();
        upstream.abort();
    }

    #[tokio::test]
    async fn gallery_map_proxy_falls_back_to_legacy_upstream_routes() {
        let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("upstream listener should bind");
        let upstream_address = upstream_listener
            .local_addr()
            .expect("upstream listener should have an address");
        let upstream = tokio::spawn(async move {
            let app = axum::Router::new()
                .route(
                    "/api/v1/gallery/map/clusters",
                    axum::routing::get(|| async { StatusCode::NOT_FOUND }),
                )
                .route(
                    "/api/v1/gallery/map/cluster-entries",
                    axum::routing::get(|| async { StatusCode::NOT_FOUND }),
                )
                .route(
                    "/api/v1/store/map/clusters",
                    axum::routing::get(|| async {
                        axum::Json(serde_json::json!({ "source": "legacy" }))
                    }),
                )
                .route(
                    "/api/v1/store/map/cluster-entries",
                    axum::routing::get(|| async {
                        (
                            StatusCode::CONFLICT,
                            axum::Json(serde_json::json!({
                                "code": "gallery_map_cluster_stale",
                                "reset": true,
                            })),
                        )
                    }),
                );
            let _ = axum::serve(upstream_listener, app).await;
        });

        let web_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("web listener should bind");
        let web_address = web_listener
            .local_addr()
            .expect("web listener should have an address");
        let app = router(WebUiConfig::from_client(
            BerryKeepClient::from_direct_base_url(format!("http://{upstream_address}")),
        ));
        let web = tokio::spawn(async move {
            let _ = axum::serve(web_listener, app).await;
        });

        let clusters = reqwest::get(format!(
            "http://{web_address}/api/v1/gallery/map/clusters?depth=1&media_filter=all&south=-90&west=-180&north=90&east=180&zoom=1"
        ))
        .await
        .expect("web proxy clusters request should complete");
        assert_eq!(clusters.status(), StatusCode::OK);
        assert_eq!(
            clusters
                .json::<serde_json::Value>()
                .await
                .expect("legacy cluster response should remain JSON"),
            serde_json::json!({ "source": "legacy" })
        );

        let entries = reqwest::get(format!(
            "http://{web_address}/api/v1/gallery/map/cluster-entries?query_token=token&cluster_id=0_0"
        ))
        .await
        .expect("web proxy cluster entries request should complete");
        assert_eq!(entries.status(), StatusCode::CONFLICT);
        assert_eq!(
            entries
                .json::<serde_json::Value>()
                .await
                .expect("legacy cluster entries response should remain JSON"),
            serde_json::json!({ "code": "gallery_map_cluster_stale", "reset": true })
        );

        web.abort();
        upstream.abort();
    }

    #[tokio::test]
    async fn client_map_routes_proxy_server_map_assets_without_local_fallback() {
        let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("upstream listener should bind");
        let upstream_address = upstream_listener
            .local_addr()
            .expect("upstream listener should have an address");
        let upstream = tokio::spawn(async move {
            let app = map_proxy_test_upstream_router();
            let _ = axum::serve(upstream_listener, app).await;
        });

        let web_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("web listener should bind");
        let web_address = web_listener
            .local_addr()
            .expect("web listener should have an address");
        let upstream_sdk =
            BerryKeepClient::from_direct_base_url(format!("http://{upstream_address}"));
        let app = router(WebUiConfig::from_client(upstream_sdk.clone()));
        let web = tokio::spawn(async move {
            let _ = axum::serve(web_listener, app).await;
        });
        let client = reqwest::Client::new();
        let manifest_key = MAP_PROXY_TEST_MANIFEST_KEY;

        let metadata = client
            .get(format!(
                "http://{web_address}/api/v1/maps/mbtiles-metadata?manifest_key={manifest_key}"
            ))
            .send()
            .await
            .expect("metadata proxy request should complete");
        assert_eq!(metadata.status(), StatusCode::OK);
        assert_eq!(
            metadata
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(
            metadata
                .text()
                .await
                .expect("metadata proxy response should be readable"),
            r#"{"name":"Client proxy map","format":"png"}"#
        );

        let raster = client
            .get(format!(
                "http://{web_address}/api/v1/maps/tiles/3/4/5?manifest_key={manifest_key}"
            ))
            .send()
            .await
            .expect("raster tile proxy request should complete");
        assert_eq!(raster.status(), StatusCode::OK);
        assert_eq!(
            raster
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("image/png")
        );
        assert_eq!(
            raster
                .headers()
                .get(CACHE_CONTROL)
                .and_then(|value| value.to_str().ok()),
            Some("max-age=3600, stale-while-revalidate=86400, private")
        );
        assert_eq!(
            raster
                .bytes()
                .await
                .expect("raster tile proxy response should be readable")
                .as_ref(),
            b"raster-tile"
        );

        let vector = client
            .get(format!(
                "http://{web_address}/api/v1/maps/vector-tiles/3/4/5?manifest_key={manifest_key}"
            ))
            .send()
            .await
            .expect("vector tile proxy request should complete");
        assert_eq!(vector.status(), StatusCode::OK);
        assert_eq!(
            vector
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("application/vnd.mapbox-vector-tile")
        );
        assert_eq!(
            vector
                .bytes()
                .await
                .expect("vector tile proxy response should be readable")
                .as_ref(),
            b"vector-tile"
        );

        let glyph = client
            .get(format!(
                "http://{web_address}/api/v1/maps/fonts/Noto%20Sans%20Regular/0-255.pbf"
            ))
            .send()
            .await
            .expect("glyph proxy request should complete");
        assert_eq!(glyph.status(), StatusCode::OK);
        assert_eq!(
            glyph
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("application/x-protobuf")
        );
        assert_eq!(
            glyph
                .bytes()
                .await
                .expect("glyph proxy response should be readable")
                .as_ref(),
            b"glyph-range"
        );

        // A server-side map error is preserved rather than triggering the previous
        // client-side MBTiles reconstruction path.
        let missing = client
            .get(format!(
                "http://{web_address}/api/v1/maps/mbtiles-metadata?manifest_key=sys/maps/missing.mbtiles.manifest.json"
            ))
            .send()
            .await
            .expect("missing map metadata request should complete");
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            missing
                .text()
                .await
                .expect("missing map response should be readable"),
            r#"{"error":"map does not exist"}"#
        );
        assert!(
            upstream_sdk
                .connection_diagnostics()
                .endpoints
                .iter()
                .all(|endpoint| endpoint.recent_attempts.is_empty()),
            "map assets must not displace foreground route diagnostics"
        );

        web.abort();
        upstream.abort();
    }

    #[tokio::test]
    async fn proxied_map_response_preserves_server_content_encoding() {
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/vnd.mapbox-vector-tile"),
        );
        headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        headers.insert(
            CACHE_CONTROL,
            HeaderValue::from_static("public, max-age=3600, stale-while-revalidate=86400"),
        );
        let response = super::proxied_map_response(RelativePathResponse {
            status: StatusCode::OK,
            headers,
            body: b"compressed-vector-tile".to_vec().into(),
        });

        assert_eq!(
            response
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("application/vnd.mapbox-vector-tile")
        );
        assert_eq!(
            response
                .headers()
                .get(CONTENT_ENCODING)
                .and_then(|value| value.to_str().ok()),
            Some("gzip")
        );
        assert_eq!(
            response
                .headers()
                .get(CACHE_CONTROL)
                .and_then(|value| value.to_str().ok()),
            Some("max-age=3600, stale-while-revalidate=86400, private")
        );
        assert_eq!(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("proxied map response should be readable")
                .as_ref(),
            b"compressed-vector-tile"
        );
    }

    #[test]
    fn map_asset_cache_control_keeps_private_upstream_directives() {
        let private = HeaderValue::from_static("private, max-age=3600");
        let sanitized = super::private_map_asset_cache_control(&private);

        assert_eq!(sanitized, private);
    }

    #[tokio::test]
    async fn map_tile_transport_failures_do_not_fill_diagnostic_logs() {
        let buffer = Arc::new(LogBuffer::new(32));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("web UI listener should bind");
        let address = listener
            .local_addr()
            .expect("web UI listener should have a local address");
        let map_sdk = BerryKeepClient::from_direct_base_url("http://127.0.0.1:9");
        let app =
            router(WebUiConfig::from_client(map_sdk.clone()).with_log_buffer(Arc::clone(&buffer)));
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let response = reqwest::Client::new()
            .get(format!(
                "http://{address}/api/v1/maps/tiles/3/4/5?manifest_key=sys/maps/test.mbtiles.manifest.json"
            ))
            .send()
            .await
            .expect("map tile request should complete");
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert!(
            buffer.recent(32).is_empty(),
            "high-volume map tile failures must not evict useful diagnostics"
        );
        let endpoint = &map_sdk.connection_diagnostics().endpoints[0];
        assert_eq!(endpoint.total_failures, 1);
        assert!(endpoint.recent_attempts.is_empty());
        assert!(
            map_sdk.connection_route_snapshot().endpoints[0]
                .circuit_open_until_unix_ms
                .is_some()
        );

        server.abort();
    }

    #[test]
    fn normalize_store_restore_path_distinguishes_files_and_prefixes() {
        assert_eq!(
            normalize_store_restore_path("  /docs/readme.txt ", false),
            "docs/readme.txt"
        );
        assert_eq!(
            normalize_store_restore_path("docs/archive", true),
            "docs/archive/"
        );
        assert_eq!(
            normalize_store_restore_path("/docs/archive/", true),
            "docs/archive/"
        );
        assert_eq!(normalize_store_restore_path("   ", false), "");
    }

    #[test]
    fn map_font_proxy_rejects_dot_segments_before_url_normalization() {
        assert!(!is_safe_map_fontstack_segment(".."));
        assert!(!is_safe_map_fontstack_segment("."));
        assert!(!is_safe_map_fontstack_segment("Noto/Regular"));
        assert!(is_safe_map_fontstack_segment("Noto Sans Regular"));

        assert!(!is_safe_map_glyph_range_segment(".."));
        assert!(!is_safe_map_glyph_range_segment("0-255.pbf/.."));
        assert!(!is_safe_map_glyph_range_segment("0-255.pbf\\.."));
        assert!(is_safe_map_glyph_range_segment("0-255.pbf"));
    }

    #[tokio::test]
    async fn map_font_proxy_rejects_encoded_dot_segments_without_contacting_the_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("web UI listener should bind");
        let address = listener
            .local_addr()
            .expect("web UI listener should have a local address");
        let sdk = BerryKeepClient::from_direct_base_url("http://127.0.0.1:9");
        let app = router(WebUiConfig::from_client(sdk.clone()));
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut socket = tokio::net::TcpStream::connect(address)
            .await
            .expect("web UI listener should accept a connection");
        socket
            .write_all(
                b"GET /api/v1/maps/fonts/%2E%2E/0-255.pbf HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            .await
            .expect("raw encoded dot-segment request should be writable");
        let mut response = Vec::new();
        socket
            .read_to_end(&mut response)
            .await
            .expect("raw encoded dot-segment response should be readable");
        assert!(
            String::from_utf8_lossy(&response).starts_with("HTTP/1.1 400"),
            "encoded dot segment should be rejected locally: {}",
            String::from_utf8_lossy(&response)
        );
        assert!(
            sdk.connection_diagnostics()
                .endpoints
                .iter()
                .all(|endpoint| endpoint.recent_attempts.is_empty()),
            "an invalid local font path must not make an upstream request"
        );

        server.abort();
    }

    #[test]
    fn web_store_list_label_filters_preserve_escaped_label_characters() {
        assert_eq!(
            super::web_label_filter_values(Some(r"family\, close,travel\\journal")),
            Ok(vec![
                "family, close".to_string(),
                "travel\\journal".to_string()
            ])
        );
        assert_eq!(
            super::web_label_filter_values(Some(r"invalid\q")),
            Err("label filters may only escape commas and backslashes")
        );
    }

    #[test]
    fn web_latency_probe_timeout_applies_floor_for_short_probes() {
        let timeout = web_latency_probe_timeout(&LatencyProbeConfig {
            sample_count: 1,
            warmup_count: 0,
            response_bytes: 1024,
            server_delay_ms: 0,
            pause_between_samples_ms: 0,
        });

        assert_eq!(timeout, Duration::from_millis(8_000));
    }

    #[test]
    fn web_latency_probe_timeout_scales_with_requested_probe_work() {
        let timeout = web_latency_probe_timeout(&LatencyProbeConfig {
            sample_count: 6,
            warmup_count: 1,
            response_bytes: 1024,
            server_delay_ms: 500,
            pause_between_samples_ms: 125,
        });

        assert_eq!(timeout, Duration::from_millis(28_375));
    }

    #[test]
    fn client_cache_scope_is_stable_and_identity_partitioned() {
        let cluster_id = Uuid::now_v7();
        let identity = ClientIdentityMaterial::generate(
            cluster_id,
            Some(Uuid::now_v7()),
            Some("gallery-device".to_string()),
        )
        .expect("identity should be generated");
        let other_identity = ClientIdentityMaterial::generate(
            cluster_id,
            Some(Uuid::now_v7()),
            Some("other-device".to_string()),
        )
        .expect("other identity should be generated");

        let scope = client_cache_scope("berrykeep-ios", Some(&identity));
        assert_eq!(scope, client_cache_scope("berrykeep-ios", Some(&identity)));
        assert_ne!(
            scope,
            client_cache_scope("berrykeep-android", Some(&identity))
        );
        assert_ne!(
            scope,
            client_cache_scope("berrykeep-ios", Some(&other_identity))
        );
        assert_eq!(client_cache_scope("berrykeep-ios", None), None);
    }

    #[tokio::test]
    async fn cache_context_is_non_secret_and_never_http_cached() {
        let identity = ClientIdentityMaterial::generate(
            Uuid::now_v7(),
            Some(Uuid::now_v7()),
            Some("gallery-device".to_string()),
        )
        .expect("identity should be generated");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener should bind");
        let address = listener
            .local_addr()
            .expect("test listener should have a local address");
        let app = router(
            WebUiConfig::from_client(BerryKeepClient::from_direct_base_url("http://127.0.0.1:9"))
                .with_service_name("client-cache-test")
                .with_client_identity(identity),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let response = reqwest::get(format!("http://{address}/api/v1/cache-context"))
            .await
            .expect("cache context request should complete");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("no-store, private")
        );
        let payload: serde_json::Value = response
            .json()
            .await
            .expect("cache context should return JSON");
        assert_eq!(payload["schema_version"], 1);
        assert_eq!(
            payload["scope"].as_str().map(str::len),
            Some(64),
            "scope should expose only a fixed-size digest"
        );
        assert!(payload.get("cluster_id").is_none());
        assert!(payload.get("device_id").is_none());

        server.abort();
    }

    #[tokio::test]
    async fn device_identity_exposes_non_secret_authentication_metadata() {
        let mut identity = ClientIdentityMaterial::generate(
            Uuid::now_v7(),
            Some(Uuid::now_v7()),
            Some("dashboard-device".to_string()),
        )
        .expect("identity should be generated");
        identity.credential_pem = Some("issued-credential".to_string());
        identity.rendezvous_client_identity_pem = Some("rendezvous-identity".to_string());
        identity.issued_at_unix = Some(100);
        identity.expires_at_unix = Some(200);
        let expected_credential_fingerprint = identity
            .credential_fingerprint()
            .expect("credential fingerprint should be generated")
            .expect("issued credential should have a fingerprint");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener should bind");
        let address = listener
            .local_addr()
            .expect("test listener should have a local address");
        let app = router(
            WebUiConfig::from_client(BerryKeepClient::from_direct_base_url("http://127.0.0.1:9"))
                .with_client_identity(identity.clone()),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let response = reqwest::get(format!("http://{address}/api/v1/device-identity"))
            .await
            .expect("device identity request should complete");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("no-store, private")
        );
        let payload: serde_json::Value = response
            .json()
            .await
            .expect("device identity should return JSON");
        assert_eq!(payload["available"], true);
        assert_eq!(payload["cluster_id"], identity.cluster_id.to_string());
        assert_eq!(payload["device_id"], identity.device_id.to_string());
        assert_eq!(payload["label"], "dashboard-device");
        assert_eq!(
            payload["public_key_fingerprint"],
            blake3::hash(identity.public_key_pem.trim().as_bytes())
                .to_hex()
                .to_string()
        );
        assert_eq!(
            payload["credential_fingerprint"],
            expected_credential_fingerprint
        );
        assert_eq!(payload["issued_at_unix"], 100);
        assert_eq!(payload["expires_at_unix"], 200);
        assert_eq!(payload["rendezvous_mtls_identity_available"], true);
        assert!(payload.get("private_key_pem").is_none());
        assert!(payload.get("credential_pem").is_none());
        assert!(payload.get("rendezvous_client_identity_pem").is_none());

        server.abort();
    }

    #[test]
    fn device_identity_marks_anonymous_clients_as_unavailable() {
        let identity = super::WebClientDeviceIdentityView::from_identity(None);

        assert!(!identity.available);
        assert!(identity.cluster_id.is_none());
        assert!(identity.device_id.is_none());
        assert!(!identity.rendezvous_mtls_identity_available);
    }

    #[tokio::test]
    async fn error_response_preserves_public_json_contract() {
        let response = error_response(StatusCode::BAD_REQUEST, "bad input");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("error response body should be readable");
        let payload: ErrorResponseBody =
            serde_json::from_slice(&body).expect("error response should be valid json");

        assert_eq!(
            payload,
            ErrorResponseBody {
                error: "bad input".to_string(),
            }
        );
    }

    #[tokio::test]
    async fn embedded_session_rejects_unauthenticated_and_stale_requests() {
        let current = EmbeddedWebUiSessionAuthorization::new();
        let stale = EmbeddedWebUiSessionAuthorization::new();
        let (base_url, server) = start_session_test_server(current.clone()).await;
        let client = reqwest::Client::new();

        let unauthenticated = client
            .get(format!("{base_url}/api/v1/ping"))
            .send()
            .await
            .expect("unauthenticated request should complete");
        assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);

        let stale_request = client
            .get(format!("{base_url}/api/v1/ping"))
            .header(EMBEDDED_WEB_UI_SESSION_HEADER, stale.token())
            .send()
            .await
            .expect("stale request should complete");
        assert_eq!(stale_request.status(), StatusCode::UNAUTHORIZED);

        let expired = EmbeddedWebUiSessionAuthorization::with_ttl(Duration::ZERO);
        let expired_request = client
            .get(format!("{base_url}/api/v1/ping"))
            .header(EMBEDDED_WEB_UI_SESSION_HEADER, expired.token())
            .send()
            .await
            .expect("expired request should complete");
        assert_eq!(expired_request.status(), StatusCode::UNAUTHORIZED);

        server.abort();
    }

    #[tokio::test]
    async fn embedded_session_exchanges_header_for_private_cookie() {
        let authorization = EmbeddedWebUiSessionAuthorization::new();
        let (base_url, server) = start_session_test_server(authorization.clone()).await;
        let client = reqwest::Client::new();

        let bootstrap = client
            .get(format!("{base_url}/api/v1/ping"))
            .header(EMBEDDED_WEB_UI_SESSION_HEADER, authorization.token())
            .send()
            .await
            .expect("authorized bootstrap request should complete");
        assert_eq!(bootstrap.status(), StatusCode::OK);
        assert_eq!(
            bootstrap
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("no-store, private")
        );
        assert_eq!(
            bootstrap
                .headers()
                .get("referrer-policy")
                .and_then(|value| value.to_str().ok()),
            Some("no-referrer")
        );
        let cookie = bootstrap
            .headers()
            .get("set-cookie")
            .expect("bootstrap response should set a session cookie")
            .to_str()
            .expect("session cookie should be valid header text");
        assert!(cookie.starts_with(&format!("{EMBEDDED_WEB_UI_SESSION_COOKIE}=")));
        assert!(cookie.contains("HttpOnly"));
        assert!(cookie.contains("SameSite=Strict"));

        let cookie_value = cookie
            .split(';')
            .next()
            .expect("session cookie should have a name and value");
        let cookie_authenticated = client
            .get(format!("{base_url}/api/v1/ping"))
            .header("cookie", cookie_value)
            .send()
            .await
            .expect("cookie-authenticated request should complete");
        assert_eq!(cookie_authenticated.status(), StatusCode::OK);

        server.abort();
    }

    #[tokio::test]
    async fn embedded_session_preserves_private_map_asset_cache_control() {
        let authorization = EmbeddedWebUiSessionAuthorization::new();
        let (base_url, server) = start_embedded_map_asset_test_server(authorization.clone()).await;

        let response = reqwest::Client::new()
            .get(format!("{base_url}/api/v1/maps/tiles/3/4/5"))
            .header(EMBEDDED_WEB_UI_SESSION_HEADER, authorization.token())
            .send()
            .await
            .expect("authorized embedded map request should complete");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(CACHE_CONTROL)
                .and_then(|value| value.to_str().ok()),
            Some("private, max-age=3600, stale-while-revalidate=86400")
        );

        server.abort();
    }

    #[tokio::test]
    async fn diagnostic_log_export_returns_the_requested_retained_time_window() {
        let buffer = Arc::new(LogBuffer::new(8));
        let now = super::unix_ts();
        buffer.push_with_timestamp(
            now.saturating_sub(600),
            "outside requested window".to_string(),
        );
        buffer.push_with_timestamp(now, "inside requested window".to_string());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener should bind");
        let address = listener
            .local_addr()
            .expect("test listener should have a local address");
        let app = router(
            WebUiConfig::from_client(BerryKeepClient::from_direct_base_url("http://127.0.0.1:9"))
                .with_log_buffer(Arc::clone(&buffer)),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let response = reqwest::Client::new()
            .get(format!(
                "http://{address}/api/v1/diagnostics/log-export?window_secs=180"
            ))
            .send()
            .await
            .expect("diagnostic log export request should complete");
        assert_eq!(response.status(), StatusCode::OK);

        let payload: serde_json::Value = response
            .json()
            .await
            .expect("diagnostic log export should return JSON");
        assert_eq!(payload["requested_window_secs"], 180);
        assert_eq!(payload["entries"].as_array().map(Vec::len), Some(1));
        assert_eq!(payload["entries"][0]["line"], "inside requested window");

        server.abort();
    }

    #[tokio::test]
    async fn health_diagnostic_log_includes_the_dashboard_context_and_transport_attempt() {
        let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("upstream listener should bind");
        let upstream_address = upstream_listener
            .local_addr()
            .expect("upstream listener should have a local address");
        let upstream = tokio::spawn(async move {
            let app = axum::Router::new().route(
                "/api/v1/health",
                axum::routing::get(|| async { axum::Json(serde_json::json!({ "ok": true })) }),
            );
            let _ = axum::serve(upstream_listener, app).await;
        });

        let buffer = Arc::new(LogBuffer::new(32));
        let client = BerryKeepClient::from_direct_base_url(format!("http://{upstream_address}"));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("web UI listener should bind");
        let address = listener
            .local_addr()
            .expect("web UI listener should have a local address");
        let app = router(WebUiConfig::from_client(client).with_log_buffer(Arc::clone(&buffer)));
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let response = reqwest::Client::new()
            .get(format!("http://{address}/api/v1/health"))
            .header(DIAGNOSTIC_CONTEXT_HEADER, "overview-refresh-123")
            .send()
            .await
            .expect("health request should complete");
        assert_eq!(response.status(), StatusCode::OK);

        let log_entry = buffer
            .recent(32)
            .into_iter()
            .find(|entry| entry.line.contains("upstream JSON request finished"))
            .expect("health request should create a transport diagnostic entry");
        assert!(log_entry.line.contains("context=overview-refresh-123"));
        assert!(log_entry.line.contains("path=/health"));
        assert!(
            log_entry
                .line
                .contains("transport_attempts=[endpoint_index=0")
        );
        assert!(log_entry.line.contains("total_us=Some("));

        server.abort();
        upstream.abort();
    }

    #[tokio::test]
    async fn map_config_retryable_http_error_is_retained_with_transport_diagnostics() {
        let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("upstream listener should bind");
        let upstream_address = upstream_listener
            .local_addr()
            .expect("upstream listener should have a local address");
        let upstream = tokio::spawn(async move {
            let app = axum::Router::new().route(
                "/api/v1/maps/config",
                axum::routing::get(|| async {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        axum::Json(serde_json::json!({ "error": "temporarily unavailable" })),
                    )
                }),
            );
            let _ = axum::serve(upstream_listener, app).await;
        });

        let buffer = Arc::new(LogBuffer::new(32));
        let client = BerryKeepClient::from_direct_base_url(format!("http://{upstream_address}"));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("web UI listener should bind");
        let address = listener
            .local_addr()
            .expect("web UI listener should have a local address");
        let app = router(WebUiConfig::from_client(client).with_log_buffer(Arc::clone(&buffer)));
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let response = reqwest::Client::new()
            .get(format!("http://{address}/api/v1/maps/config"))
            .send()
            .await
            .expect("map configuration request should complete");
        let response_status = response.status();
        let response_body = response
            .text()
            .await
            .expect("map configuration response body should be readable");
        assert_eq!(
            response_status,
            StatusCode::BAD_GATEWAY,
            "unexpected map configuration response: {response_body}; diagnostics={:?}",
            buffer.recent(32),
        );

        let log_entry = buffer
            .recent(32)
            .into_iter()
            .find(|entry| {
                entry
                    .line
                    .contains("upstream map configuration request finished")
            })
            .expect("map configuration HTTP error should create a diagnostic entry");
        assert!(log_entry.line.contains("path=/maps/config"));
        assert!(log_entry.line.contains("outcome=transport_error"));
        assert!(log_entry.line.contains("upstream_status_code=503"));
        assert!(log_entry.line.contains("duration_ms="));
        assert!(
            log_entry
                .line
                .contains("transport_attempts=[endpoint_index=0")
        );
        assert!(log_entry.line.contains("status_code=Some(503)"));

        server.abort();
        upstream.abort();
    }
}
