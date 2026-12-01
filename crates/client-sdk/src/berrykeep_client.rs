mod download_source;
use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use common::{NodeId, StorageObjectMeta};
use download_source::ObjectReadSource;
use futures_util::future::join_all;
use futures_util::io::{
    AsyncRead, AsyncReadExt as FuturesAsyncReadExt, AsyncWrite,
    AsyncWriteExt as FuturesAsyncWriteExt,
};
use futures_util::stream::{Stream, StreamExt};
use reqwest::Client as HttpClient;
use reqwest::Method;
use reqwest::RequestBuilder;
use reqwest::StatusCode;
use reqwest::Url;
use reqwest::header::{
    ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, ETAG, HeaderMap, HeaderName, HeaderValue,
    IF_RANGE, RANGE,
};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use sync_core::{EntryKind, NamespaceEntry, SyncSnapshot};
use transport_sdk::{
    BufferedTransportRequest, BufferedTransportResponse as MultiplexBufferedTransportResponse,
    ClientIdentityMaterial, ConnectionCandidate, ExpectedNodeServerIdentity,
    HEADER_SERVER_PROCESSING_DURATION_US, HEADER_SERVER_RECEIVED_UNIX_MS,
    HEADER_SERVER_RESPONDED_UNIX_MS, MultiplexStream, PeerIdentity, RelayHttpHeader,
    RelayTunnelSourceSecurityConfig, RendezvousControlClient, TransportHeader, TransportPathKind,
    TransportRequestHead, TransportStreamKind, build_signed_request_headers,
    read_buffered_transport_response, read_transport_response_head,
    write_buffered_transport_request, write_transport_request_head,
};
use uuid::Uuid;

use crate::iroh_lease_budget::IrohRelayLeaseBudget;
use crate::route_supervisor::{
    AttemptDisposition, RequestExecutor, RouteAdmission, RouteCircuitState, RouteId,
    RouteProbeState, RouteSupervisor, RouteValidationState,
};
use crate::session_pool::{
    DirectQuicSetupWaiter, TransportSessionPool, TransportSessionPoolSnapshot,
};
use crate::staged_download_coordination::coordinate_staged_download;

mod object_read;
use object_read::{ObjectReadFailure, ObjectReadOptions, read_object_response_to_writer};

const LARGE_UPLOAD_THRESHOLD_BYTES: usize = 1024 * 1024;
const CHUNK_UPLOAD_SIZE_BYTES: usize = 1024 * 1024;
const DOWNLOAD_SEGMENT_SIZE_BYTES: usize = 1024 * 1024;
const DOWNLOAD_INTERRUPTED_RANGE_RETRIES: u32 = 2;
const DOWNLOAD_RANGE_RETRY_DELAY: Duration = Duration::from_millis(250);
const STAGED_DOWNLOAD_COPY_BUFFER_SIZE_BYTES: usize = 64 * 1024;
const TRANSPORT_STREAM_COPY_BUFFER_SIZE_BYTES: usize = 64 * 1024;
const CLIENT_ROUTE_UNKNOWN_LATENCY_MS: f64 = 75.0;
const CLIENT_ROUTE_RELAY_PENALTY_MS: f64 = 500.0;
const CLIENT_ROUTE_DIRECT_QUIC_BONUS_MS: f64 = 100.0;
const CLIENT_ROUTE_FAILURE_PENALTY_MS: f64 = 250.0;
/// A priority level is a soft route-quality preference. Circuit breaking and
/// repeated failures still take precedence so a preferred node cannot prevent failover.
const CLIENT_ROUTE_NODE_PRIORITY_BONUS_MS: f64 = 25.0;
const CLIENT_ROUTE_CIRCUIT_BASE_BACKOFF_MS: u64 = 1_500;
const CLIENT_ROUTE_CIRCUIT_MAX_BACKOFF_MS: u64 = 30_000;
const CLIENT_ROUTE_RETIRED_FAILURE_STATE_TTL_MS: u64 = 10 * 60 * 1_000;
const CLIENT_ROUTE_RETIRED_FAILURE_STATE_LIMIT: usize = 256;
const CLIENT_ROUTE_BACKGROUND_REFRESH_STALE_MS: u64 = 30_000;
const CLIENT_ROUTE_BACKGROUND_REFRESH_MIN_INTERVAL_MS: u64 = 5_000;
const CLIENT_ROUTE_INITIAL_BACKGROUND_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
const CLIENT_ROUTE_BACKGROUND_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
const CLIENT_ROUTE_BACKGROUND_PROBE_WARMUP_COUNT: usize = 1;
const CLIENT_ROUTE_BACKGROUND_PROBE_SAMPLE_COUNT: usize = 3;
const CLIENT_ROUTE_RECENT_ATTEMPT_LIMIT: usize = 64;
const CLIENT_BUFFERED_REQUEST_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);
// A warm multiplexed session should fail over quickly. Cold Direct-QUIC setup has its own
// ten-second budget in `session_pool`.
const CLIENT_WARM_MULTIPLEX_REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
const CLIENT_LONG_RUNNING_REQUEST_GRACE: Duration = Duration::from_secs(10);
const MOBILE_CONNECTION_LOG_TARGET: &str = "berrykeep_mobile_connection";
const STORE_INDEX_WAIT_DEFAULT_TIMEOUT_MS: u64 = 25_000;
const STORE_INDEX_WAIT_MIN_TIMEOUT_MS: u64 = 250;
const STORE_INDEX_WAIT_MAX_TIMEOUT_MS: u64 = 60_000;
const STORE_INDEX_CHILDREN_VIEW_REPROBE_AFTER: Duration = Duration::from_secs(5 * 60);
pub(crate) const CLIENT_API_V1_PREFIX: &str = "/api/v1";
const GALLERY_MAP_CLUSTERS_PATH: &str = "/gallery/map/clusters";
const GALLERY_MAP_CLUSTER_ENTRIES_PATH: &str = "/gallery/map/cluster-entries";
const LEGACY_GALLERY_MAP_CLUSTERS_PATH: &str = "/store/map/clusters";
const LEGACY_GALLERY_MAP_CLUSTER_ENTRIES_PATH: &str = "/store/map/cluster-entries";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestedRange {
    pub offset: u64,
    pub length: u64,
}

/// Controls supervisor-owned health maintenance for inactive client routes.
///
/// Foreground requests and transport-failure failover remain independent from
/// this policy. It defines the availability target and bounds synthetic `/health`
/// traffic used to validate and refresh backup routes. Hard Rendezvous ticket
/// limits remain independent transport safety limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientRouteMaintenancePolicy {
    /// Number of usable routes the maintenance supervisor targets. Foreground requests still
    /// return after their first successful route and never wait for this target.
    pub minimum_usable_routes: usize,
    /// Number of validated alternatives maintained beyond the usable minimum.
    pub desired_validated_backups: usize,
    /// Maximum number of synthetic probes that may be active at once.
    pub max_probe_concurrency: usize,
    /// Upper bound on routes the supervisor deliberately keeps warm. Foreground
    /// failover may transiently touch more routes; it never waits for this target.
    pub max_warm_sessions: usize,
    pub background_probe_stale_after: Duration,
    pub background_probe_min_interval: Duration,
    pub background_probe_batch_min_interval: Duration,
    pub max_background_probe_candidates: usize,
    pub background_probe_warmup_count: usize,
    pub background_probe_sample_count: usize,
}

impl ClientRouteMaintenancePolicy {
    pub const fn mobile_background() -> Self {
        Self {
            minimum_usable_routes: 1,
            desired_validated_backups: 1,
            max_probe_concurrency: 1,
            max_warm_sessions: 2,
            background_probe_stale_after: Duration::from_secs(15 * 60),
            background_probe_min_interval: Duration::from_secs(15 * 60),
            background_probe_batch_min_interval: Duration::from_secs(15 * 60),
            max_background_probe_candidates: 1,
            background_probe_warmup_count: 0,
            background_probe_sample_count: 1,
        }
    }

    fn normalized(self) -> Self {
        Self {
            minimum_usable_routes: self.minimum_usable_routes.max(1),
            max_warm_sessions: self
                .max_warm_sessions
                .max(self.minimum_usable_routes.max(1)),
            max_background_probe_candidates: if self.max_probe_concurrency == 0 {
                0
            } else {
                self.max_background_probe_candidates
                    .min(self.max_probe_concurrency)
            },
            background_probe_sample_count: self.background_probe_sample_count.max(1),
            ..self
        }
    }
}

impl Default for ClientRouteMaintenancePolicy {
    fn default() -> Self {
        Self {
            minimum_usable_routes: 1,
            desired_validated_backups: usize::MAX,
            max_probe_concurrency: usize::MAX,
            max_warm_sessions: usize::MAX,
            background_probe_stale_after: Duration::from_millis(
                CLIENT_ROUTE_BACKGROUND_REFRESH_STALE_MS,
            ),
            background_probe_min_interval: Duration::from_millis(
                CLIENT_ROUTE_BACKGROUND_REFRESH_MIN_INTERVAL_MS,
            ),
            background_probe_batch_min_interval: Duration::ZERO,
            max_background_probe_candidates: usize::MAX,
            background_probe_warmup_count: CLIENT_ROUTE_BACKGROUND_PROBE_WARMUP_COUNT,
            background_probe_sample_count: CLIENT_ROUTE_BACKGROUND_PROBE_SAMPLE_COUNT,
        }
    }
}

impl std::fmt::Display for RequestedRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "@{}+{}", self.offset, self.length)
    }
}

#[derive(Clone)]
pub struct BerryKeepClient {
    transport_router: ClientEndpointRouter,
    iroh_relay_lease_budget: Arc<RwLock<IrohRelayLeaseBudget>>,
    auth: Arc<RwLock<ClientRequestAuth>>,
    connection_name: Option<String>,
    connection_diagnostic_impact: ClientConnectionDiagnosticImpact,
    upload_session_affinities: Arc<Mutex<HashMap<String, NodeRouteAffinity>>>,
    gallery_map_api_routes: Arc<RwLock<GalleryMapApiRoutes>>,
    store_index_children_view_capability: Arc<Mutex<StoreIndexChildrenViewCapability>>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum GalleryMapApiRoute {
    #[default]
    Canonical,
    Legacy,
}

impl GalleryMapApiRoute {
    const fn path(self, endpoint: GalleryMapApiEndpoint) -> &'static str {
        match (self, endpoint) {
            (Self::Canonical, GalleryMapApiEndpoint::Clusters) => GALLERY_MAP_CLUSTERS_PATH,
            (Self::Canonical, GalleryMapApiEndpoint::ClusterEntries) => {
                GALLERY_MAP_CLUSTER_ENTRIES_PATH
            }
            (Self::Legacy, GalleryMapApiEndpoint::Clusters) => LEGACY_GALLERY_MAP_CLUSTERS_PATH,
            (Self::Legacy, GalleryMapApiEndpoint::ClusterEntries) => {
                LEGACY_GALLERY_MAP_CLUSTER_ENTRIES_PATH
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum GalleryMapApiEndpoint {
    Clusters,
    ClusterEntries,
}

#[derive(Debug, Default)]
struct GalleryMapApiRoutes {
    clusters: GalleryMapApiRoute,
    cluster_entries: GalleryMapApiRoute,
}

#[derive(Debug, Default)]
struct StoreIndexChildrenViewCapability {
    unsupported_until_by_route: HashMap<RouteId, Instant>,
}

#[derive(Debug)]
enum StoreIndexChildrenViewRoutePlan {
    Children(Option<RouteId>),
    LegacyTree(RouteId),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct WebServiceSummary {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    #[serde(alias = "node_id")]
    pub node_id: NodeId,
}

/// A clear-text HTTP connection to one fixed node-side web service.
///
/// The bytes remain protected by the selected BerryKeep transport. For HTTPS
/// services TLS is terminated and verified by the target node before this stream
/// is acknowledged, so local browsers never need to trust the upstream certificate.
pub struct WebServiceProxyConnection {
    pub stream: MultiplexStream,
    pub authority: String,
    pub base_path: String,
    pub upstream_scheme: String,
    pub node_id: NodeId,
    pub service_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ClientConnectionAttempt {
    pub started_unix_ms: u64,
    pub finished_unix_ms: Option<u64>,
    pub method: String,
    pub url: String,
    /// Classification captured when this individual operation was recorded.
    ///
    /// Route state is shared between client clones, so this must not be inferred
    /// later from the client that happens to publish a diagnostics snapshot.
    #[serde(default)]
    pub impact: ClientConnectionDiagnosticImpact,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    pub outcome: String,
    #[serde(default)]
    pub status_code: Option<u16>,
    #[serde(default)]
    pub total_duration_us: Option<u64>,
    #[serde(default)]
    pub server_processing_duration_us: Option<u64>,
    #[serde(default)]
    pub transport_overhead_us: Option<u64>,
    #[serde(default)]
    pub session_setup_duration_us: u64,
    #[serde(default)]
    pub relay_pairing_duration_us: u64,
    #[serde(default)]
    pub network_transfer_duration_us: Option<u64>,
    #[serde(default)]
    pub session_reused: bool,
    #[serde(default)]
    pub request_bytes: u64,
    #[serde(default)]
    pub response_bytes: u64,
    #[serde(default)]
    pub response_body_complete: bool,
    #[serde(default)]
    pub server_received_unix_ms: Option<u64>,
    #[serde(default)]
    pub server_responded_unix_ms: Option<u64>,
    #[serde(default)]
    pub clock_offset_us: Option<i64>,
    #[serde(default)]
    pub clock_uncertainty_us: Option<u64>,
    #[serde(default)]
    pub error: Option<String>,
}

/// The route attempt that completed a routed client operation.
///
/// A failed candidate that is followed by another route is intentionally not an operation result.
/// Consumers can therefore use this value for user-facing connection state while retaining the
/// full per-route attempt history from [`ClientConnectionDiagnostics`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConnectionOperationResult {
    pub endpoint_locator: String,
    pub path_kind: String,
    pub attempt: ClientConnectionAttempt,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ClientEndpointDiagnostics {
    pub path_kind: String,
    #[serde(default)]
    pub transport_path_kind: Option<String>,
    #[serde(default)]
    pub target_node_id: Option<NodeId>,
    /// Descriptive operating-system host name for `target_node_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_node_hostname: Option<String>,
    /// Iroh relay URLs currently configured for this Direct QUIC endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iroh_relay_urls: Option<Vec<String>>,
    /// Relay selected by Iroh for the most recently established QUIC path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_successful_iroh_relay_url: Option<String>,
    pub locator: String,
    pub request_base_url: String,
    pub consecutive_failures: u32,
    pub total_failures: u64,
    pub total_successes: u64,
    #[serde(default)]
    pub last_attempt_unix_ms: Option<u64>,
    #[serde(default)]
    pub last_success_unix_ms: Option<u64>,
    #[serde(default)]
    pub last_used_unix_ms: Option<u64>,
    #[serde(default)]
    pub last_user_facing_success_unix_ms: Option<u64>,
    #[serde(default)]
    pub last_user_facing_success_url: Option<String>,
    #[serde(default)]
    pub last_failure_unix_ms: Option<u64>,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub recent_attempts: Vec<ClientConnectionAttempt>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ClientConnectionDiagnostics {
    #[serde(default)]
    pub generated_at_unix_ms: u64,
    #[serde(default)]
    pub endpoints: Vec<ClientEndpointDiagnostics>,
    #[serde(default)]
    pub last_success_unix_ms: Option<u64>,
}

/// Describes whether a connection's diagnostics represent a user-visible
/// operation or internal route maintenance.
///
/// Consumers can retain both kinds of diagnostics while only using
/// [`Self::UserFacing`] failures to drive user-facing connection health.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ClientConnectionDiagnosticImpact {
    #[default]
    UserFacing,
    BackgroundMaintenance,
}

impl ClientConnectionDiagnosticImpact {
    pub const fn affects_user_facing_connection_status(self) -> bool {
        matches!(self, Self::UserFacing)
    }
}

#[derive(Debug, Clone)]
pub struct ClientConnectionDiagnosticsEvent {
    pub connection_name: Option<String>,
    pub impact: ClientConnectionDiagnosticImpact,
    /// The terminal route attempt for the foreground operation that triggered this event.
    /// Background maintenance snapshots do not carry an operation result.
    pub completed_operation: Option<ClientConnectionOperationResult>,
    pub diagnostics: ClientConnectionDiagnostics,
}

#[derive(Clone)]
enum ClientRequestAuth {
    None,
    SignedIdentity(ClientIdentityMaterial),
}

#[derive(Clone)]
enum ClientTransport {
    DirectHttp {
        http: HttpClient,
        server_base_url: String,
        target_node_id: Option<NodeId>,
        session_pool: TransportSessionPool,
    },
    DirectQuic {
        request_base_url: String,
        target_node_id: Option<NodeId>,
        route_identity: String,
        session_pool: TransportSessionPool,
    },
    Relay(ClientRelayTransport),
}

#[derive(Debug, Clone)]
struct NodeRouteAffinity {
    preferred_route_id: Option<RouteId>,
    target_node_id: Option<NodeId>,
    preferred_request_base_url: Option<String>,
}

#[derive(Clone)]
struct ClientRelayTransport {
    rendezvous: RendezvousControlClient,
    request_base_url: String,
    target_node_id: NodeId,
    session_pool: TransportSessionPool,
}

#[derive(Clone)]
struct ClientEndpointRouter {
    runtime_id: Uuid,
    /// Route membership changes after Rendezvous discovery. Readers always copy the
    /// small immutable endpoint list before doing network I/O, so reconciliation
    /// never holds this lock across a request or a probe.
    endpoints: Arc<RwLock<Vec<ClientEndpoint>>>,
    retired_failure_states: Arc<std::sync::Mutex<HashMap<RouteId, RetiredRouteFailureState>>>,
    transport_failure_refresh_observer: Arc<TransportFailureRefreshObserverSlot>,
    relay_connection_refresh_observer: Arc<RelayConnectionRefreshObserverSlot>,
    route_maintenance_policy: Arc<RwLock<ClientRouteMaintenancePolicy>>,
    background_probe_scheduler: Arc<std::sync::Mutex<BackgroundProbeSchedulerState>>,
    route_probe_execution: Arc<tokio::sync::Mutex<()>>,
    route_supervisor: RouteSupervisor,
}

#[derive(Debug, Default)]
struct BackgroundProbeSchedulerState {
    last_batch_unix_ms: Option<u64>,
}

#[derive(Clone, Copy)]
struct ClientRequestAttemptContext<'a> {
    method: &'a Method,
    url: &'a Url,
    timeout: Option<Duration>,
    started_unix_ms: u64,
    session_pool_before: TransportSessionPoolSnapshot,
}

struct ClientRequestSuccessMeasurement<'a> {
    total_duration_ms: f64,
    request_bytes: usize,
    response_bytes: usize,
    status: StatusCode,
    response_headers: &'a HeaderMap,
    response_body_complete: bool,
}

#[derive(Clone, Copy)]
struct ClientRequestSuccessTiming {
    total_duration_us: u64,
    server_processing_duration_us: Option<u64>,
    transport_overhead_us: Option<u64>,
    session_pool_after: TransportSessionPoolSnapshot,
    session_setup_duration_us: u64,
    relay_pairing_duration_us: u64,
    network_transfer_duration_us: Option<u64>,
    route_latency_us: u64,
}

impl ClientRequestSuccessTiming {
    fn measure(
        endpoint: &ClientEndpoint,
        attempt: ClientRequestAttemptContext<'_>,
        measurement: &ClientRequestSuccessMeasurement<'_>,
    ) -> Self {
        let total_duration_us = duration_ms_as_u64_micros(measurement.total_duration_ms);
        let server_processing_duration_us = parse_header_u64(
            measurement.response_headers,
            HEADER_SERVER_PROCESSING_DURATION_US,
        );
        let transport_overhead_us = server_processing_duration_us
            .map(|server_duration| total_duration_us.saturating_sub(server_duration));
        let session_pool_after = endpoint.transport.session_pool_snapshot();
        let session_setup_duration_us = session_pool_after
            .connect_duration_us
            .saturating_sub(attempt.session_pool_before.connect_duration_us);
        let relay_pairing_duration_us = session_pool_after
            .relay_pairing_duration_us
            .saturating_sub(attempt.session_pool_before.relay_pairing_duration_us);
        let network_transfer_duration_us = transport_overhead_us
            .map(|overhead| overhead.saturating_sub(session_setup_duration_us));
        let route_latency_us = route_latency_duration_us(
            total_duration_us,
            server_processing_duration_us,
            session_setup_duration_us,
        );

        Self {
            total_duration_us,
            server_processing_duration_us,
            transport_overhead_us,
            session_pool_after,
            session_setup_duration_us,
            relay_pairing_duration_us,
            network_transfer_duration_us,
            route_latency_us,
        }
    }
}

#[derive(Clone)]
struct ClientEndpoint {
    descriptor: ClientEndpointDescriptor,
    transport: ClientTransport,
    state: Arc<std::sync::Mutex<ClientEndpointState>>,
}

#[derive(Clone)]
struct BackgroundProbeCandidate {
    claimed_index: usize,
    route_id: RouteId,
    endpoint: ClientEndpoint,
    timeout: Duration,
    sampling: BackgroundProbeSampling,
}

#[derive(Debug, Clone, Copy)]
struct BackgroundProbeSampling {
    warmup_count: usize,
    sample_count: usize,
}

impl From<ClientRouteMaintenancePolicy> for BackgroundProbeSampling {
    fn from(policy: ClientRouteMaintenancePolicy) -> Self {
        let policy = policy.normalized();
        Self {
            warmup_count: policy.background_probe_warmup_count,
            sample_count: policy.background_probe_sample_count,
        }
    }
}

#[derive(Debug, Clone)]
struct ClientEndpointDescriptor {
    route_id: RouteId,
    path_kind: ClientEndpointPathKind,
    transport_path_kind: TransportPathKind,
    locator: String,
    bootstrap_rank: usize,
    target_node_hostname: Option<String>,
    node_connection_priority: i16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientEndpointPathKind {
    Direct,
    Relay,
}

impl ClientEndpointPathKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Relay => "relay",
        }
    }
}

#[derive(Debug, Default)]
struct ClientEndpointState {
    /// Every newly constructed route remains on probation until a foreground
    /// request or a background health probe succeeds on that exact route.
    validation: RouteValidationState,
    ewma_latency_ms: Option<f64>,
    ewma_throughput_bytes_per_sec: Option<f64>,
    consecutive_failures: u32,
    total_failures: u64,
    total_successes: u64,
    last_measurement_unix_ms: Option<u64>,
    last_success_unix_ms: Option<u64>,
    /// Most recent real request attempt on this route. Synthetic background
    /// probes deliberately do not update this value.
    last_used_unix_ms: Option<u64>,
    /// Completion of real traffic, including auxiliary requests, never health probes.
    last_successful_use_unix_ms: Option<u64>,
    last_user_facing_success_unix_ms: Option<u64>,
    last_user_facing_success_url: Option<String>,
    last_failure_unix_ms: Option<u64>,
    circuit: RouteCircuitState,
    probe: RouteProbeState,
    last_background_probe_unix_ms: Option<u64>,
    last_error: Option<String>,
    recent_attempts: Vec<ClientConnectionAttempt>,
    timing_session_pool_baseline: TransportSessionPoolSnapshot,
}

impl ClientEndpointState {
    fn begin_probe(&mut self, started_unix_ms: u64) -> bool {
        if self.probe.is_in_flight() {
            return false;
        }
        self.probe = RouteProbeState::InFlight { started_unix_ms };
        self.last_background_probe_unix_ms = Some(started_unix_ms);
        true
    }

    fn finish_probe(&mut self) {
        self.probe = RouteProbeState::Idle;
    }

    fn record_success(
        &mut self,
        latency_ms: f64,
        bytes_transferred: usize,
        background_probe: bool,
    ) {
        self.validation = RouteValidationState::Validated;
        self.ewma_latency_ms = Some(update_ewma(self.ewma_latency_ms, latency_ms));
        if latency_ms > 0.0 && bytes_transferred > 0 {
            let throughput_bytes_per_sec = bytes_transferred as f64 / (latency_ms / 1000.0);
            self.ewma_throughput_bytes_per_sec = Some(update_ewma(
                self.ewma_throughput_bytes_per_sec,
                throughput_bytes_per_sec,
            ));
        }
        let now_unix_ms = unix_ts_ms();
        self.consecutive_failures = 0;
        self.total_successes = self.total_successes.saturating_add(1);
        self.last_measurement_unix_ms = Some(now_unix_ms);
        self.last_success_unix_ms = Some(now_unix_ms);
        self.circuit = RouteCircuitState::Closed;
        self.last_error = None;
        if background_probe {
            self.finish_probe();
        }
    }

    fn record_failure(&mut self, error: &str, background_probe: bool) {
        let now_unix_ms = unix_ts_ms();
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.total_failures = self.total_failures.saturating_add(1);
        self.last_measurement_unix_ms = Some(now_unix_ms);
        self.last_failure_unix_ms = Some(now_unix_ms);
        self.circuit = RouteCircuitState::OpenUntil(
            now_unix_ms + endpoint_failure_backoff_ms(self.consecutive_failures),
        );
        self.last_error = Some(error.to_string());
        if background_probe {
            self.finish_probe();
        }
    }
}

#[derive(Debug)]
struct RetiredRouteFailureState {
    consecutive_failures: u32,
    total_failures: u64,
    last_measurement_unix_ms: Option<u64>,
    last_failure_unix_ms: Option<u64>,
    circuit: RouteCircuitState,
    last_background_probe_unix_ms: Option<u64>,
    last_error: Option<String>,
    recent_attempts: Vec<ClientConnectionAttempt>,
    expires_at_unix_ms: u64,
}

impl RetiredRouteFailureState {
    fn capture(state: &ClientEndpointState, retired_at_unix_ms: u64) -> Option<Self> {
        if state.consecutive_failures == 0 {
            return None;
        }

        Some(Self {
            consecutive_failures: state.consecutive_failures,
            total_failures: state.total_failures,
            last_measurement_unix_ms: state.last_measurement_unix_ms,
            last_failure_unix_ms: state.last_failure_unix_ms,
            circuit: state.circuit,
            last_background_probe_unix_ms: state.last_background_probe_unix_ms,
            last_error: state.last_error.clone(),
            recent_attempts: state.recent_attempts.clone(),
            expires_at_unix_ms: retired_at_unix_ms
                .saturating_add(CLIENT_ROUTE_RETIRED_FAILURE_STATE_TTL_MS)
                .max(state.circuit.open_until().unwrap_or_default()),
        })
    }

    fn apply_to(&self, state: &mut ClientEndpointState) {
        state.consecutive_failures = self.consecutive_failures;
        state.total_failures = self.total_failures;
        state.last_measurement_unix_ms = self.last_measurement_unix_ms;
        state.last_failure_unix_ms = self.last_failure_unix_ms;
        state.circuit = self.circuit;
        state.last_background_probe_unix_ms = self.last_background_probe_unix_ms;
        state.last_error = self.last_error.clone();
        state.recent_attempts = self.recent_attempts.clone();
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ClientConnectionRouteSnapshot {
    pub generated_at_unix_ms: u64,
    #[serde(default)]
    pub ranked_indices: Vec<usize>,
    #[serde(default)]
    pub endpoints: Vec<ClientConnectionRouteEndpointSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ClientConnectionRouteEndpointSnapshot {
    pub index: usize,
    pub path_kind: TransportPathKind,
    #[serde(default)]
    pub hole_punching_mode: Option<String>,
    pub locator: String,
    pub bootstrap_rank: usize,
    #[serde(default)]
    pub target_node_id: Option<NodeId>,
    /// Descriptive operating-system host name for `target_node_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_node_hostname: Option<String>,
    /// Effective server-node priority after applying an optional client override.
    #[serde(default)]
    pub node_connection_priority: i16,
    /// Iroh relay URLs currently configured for this Direct QUIC endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iroh_relay_urls: Option<Vec<String>>,
    /// Relay selected by Iroh for the most recently established QUIC path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_successful_iroh_relay_url: Option<String>,
    pub score: f64,
    #[serde(default)]
    pub ewma_latency_ms: Option<f64>,
    #[serde(default)]
    pub ewma_throughput_bytes_per_sec: Option<f64>,
    pub consecutive_failures: u32,
    pub total_failures: u64,
    pub total_successes: u64,
    #[serde(default)]
    pub last_measurement_unix_ms: Option<u64>,
    #[serde(default)]
    pub last_success_unix_ms: Option<u64>,
    #[serde(default)]
    pub last_used_unix_ms: Option<u64>,
    /// Last completed real request; unlike `last_success_unix_ms`, excludes probes.
    #[serde(default)]
    pub last_successful_use_unix_ms: Option<u64>,
    #[serde(default)]
    pub last_failure_unix_ms: Option<u64>,
    #[serde(default)]
    pub circuit_open_until_unix_ms: Option<u64>,
    pub background_probe_in_flight: bool,
    #[serde(default)]
    pub last_background_probe_unix_ms: Option<u64>,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub recent_attempts: Vec<ClientConnectionAttempt>,
    #[serde(default)]
    pub transport_session_pool: TransportSessionPoolSnapshot,
}

#[derive(Debug)]
struct BufferedTransportResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

#[derive(Debug)]
struct RoutedBufferedTransportResponse {
    route_affinity: NodeRouteAffinity,
    endpoint_context: String,
    response: BufferedTransportResponse,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RouteDiagnosticsTracking {
    Enabled,
    Disabled,
}

impl RouteDiagnosticsTracking {
    const fn is_enabled(self) -> bool {
        matches!(self, Self::Enabled)
    }
}

/// Shared foreground failover policy. Transport-specific functions perform I/O and construct
/// measurements; this executor is the single owner of stable candidate resolution, admission,
/// retry/stop classification, circuit transitions, and terminal diagnostics publication.
struct ForegroundRequestExecutor<'a> {
    client: &'a BerryKeepClient,
    routes: RequestExecutor,
    route_diagnostics_tracking: RouteDiagnosticsTracking,
    last_error: Option<anyhow::Error>,
    last_completed_operation: Option<ClientConnectionOperationResult>,
}

impl<'a> ForegroundRequestExecutor<'a> {
    fn new(client: &'a BerryKeepClient, route_ids: Vec<RouteId>) -> Self {
        Self::new_with_route_diagnostics_tracking(
            client,
            route_ids,
            RouteDiagnosticsTracking::Enabled,
        )
    }

    /// Some high-volume auxiliary requests, such as map tiles, use normal
    /// route selection and transport-error failover without adding their
    /// request attempts to foreground connection diagnostics. Retryable HTTP
    /// responses are returned to the caller without route fanout because they
    /// can describe an application-level map-data failure rather than an
    /// unhealthy transport.
    fn new_without_route_diagnostics_tracking(
        client: &'a BerryKeepClient,
        route_ids: Vec<RouteId>,
    ) -> Self {
        Self::new_with_route_diagnostics_tracking(
            client,
            route_ids,
            RouteDiagnosticsTracking::Disabled,
        )
    }

    fn new_with_route_diagnostics_tracking(
        client: &'a BerryKeepClient,
        route_ids: Vec<RouteId>,
        route_diagnostics_tracking: RouteDiagnosticsTracking,
    ) -> Self {
        Self {
            client,
            routes: RequestExecutor::new(route_ids),
            route_diagnostics_tracking,
            last_error: None,
            last_completed_operation: None,
        }
    }

    fn next(&mut self) -> Option<(usize, ClientEndpoint)> {
        while let Some(route_id) = self.routes.next_route(
            || self.client.transport_router.foreground_route_ids(),
            |route_id| self.client.transport_router.route_admission(route_id),
        ) {
            let Some((index, endpoint)) = self.client.transport_router.endpoint_by_id(&route_id)
            else {
                continue;
            };
            self.client
                .transport_router
                .log_route_candidate_scheduled(index, &endpoint);
            return Some((index, endpoint));
        }
        None
    }

    fn record_route_used(&self, index: usize, endpoint: &ClientEndpoint, used_at_unix_ms: u64) {
        if self.route_diagnostics_tracking.is_enabled() {
            self.client
                .record_route_used(index, endpoint, used_at_unix_ms);
        }
    }

    fn record_preflight_failure(&mut self, endpoint: &ClientEndpoint, error: anyhow::Error) {
        self.client
            .record_route_failure(endpoint, &format!("{error:#}"));
        if !self.route_diagnostics_tracking.is_enabled() {
            self.client.signal_route_supervisor();
        }
        self.last_error = Some(error);
    }

    fn record_retryable_status(
        &mut self,
        index: usize,
        endpoint: &ClientEndpoint,
        attempt: ClientRequestAttemptContext<'_>,
        status: StatusCode,
        error: anyhow::Error,
    ) {
        debug_assert_eq!(
            RequestExecutor::classify_http_status(is_retryable_transport_status(status)),
            AttemptDisposition::RetryNextRoute
        );
        if self.route_diagnostics_tracking.is_enabled() {
            self.last_completed_operation = Some(self.client.record_request_failure_with_status(
                index,
                endpoint,
                attempt,
                &format!("{error:#}"),
                Some(status),
            ));
        }
        self.last_error = Some(error);
    }

    fn record_transport_failure(
        &mut self,
        index: usize,
        endpoint: &ClientEndpoint,
        attempt: ClientRequestAttemptContext<'_>,
        error: anyhow::Error,
        request_body_reusable: bool,
    ) -> AttemptDisposition {
        let disposition = RequestExecutor::classify_transport_error(
            should_suppress_route_fanout(&error),
            request_body_reusable,
        );
        if self.route_diagnostics_tracking.is_enabled() {
            self.last_completed_operation = Some(self.client.record_request_failure(
                index,
                endpoint,
                attempt,
                &format!("{error:#}"),
            ));
        } else {
            self.client.record_transport_failure_without_diagnostics(
                index,
                endpoint,
                &format!("{error:#}"),
            );
            self.client.signal_route_supervisor();
        }
        self.last_error = Some(error);
        if disposition == AttemptDisposition::Stop {
            tracing::info!(
                event = "client_route_fanout_suppressed",
                reason = if request_body_reusable {
                    "rendezvous_backpressure"
                } else {
                    "request_body_consumed"
                },
                "stopping route failover"
            );
        }
        disposition
    }

    fn record_success(
        &mut self,
        index: usize,
        endpoint: &ClientEndpoint,
        attempt: ClientRequestAttemptContext<'_>,
        measurement: ClientRequestSuccessMeasurement<'_>,
    ) {
        if self.route_diagnostics_tracking.is_enabled() {
            let completed_operation =
                self.client
                    .record_request_success(index, endpoint, attempt, measurement);
            self.client
                .publish_connection_diagnostics(Some(completed_operation));
            self.client.signal_route_supervisor();
        } else {
            let timing = ClientRequestSuccessTiming::measure(endpoint, attempt, &measurement);
            self.client.record_transport_success_without_diagnostics(
                index,
                endpoint,
                timing.route_latency_us as f64 / 1_000.0,
                measurement.response_bytes,
            );
        }
    }

    fn finish<T>(mut self, no_routes: impl FnOnce() -> anyhow::Error) -> Result<T> {
        let error = self.last_error.take().unwrap_or_else(no_routes);
        self.finish_with_error(error)
    }

    fn finish_with_error<T>(self, error: anyhow::Error) -> Result<T> {
        if self.route_diagnostics_tracking.is_enabled() {
            self.client
                .publish_connection_diagnostics(self.last_completed_operation);
            self.client.signal_route_supervisor();
        }
        Err(error)
    }
}

impl ClientTransport {
    fn set_iroh_relay_lease_budget(&self, budget: IrohRelayLeaseBudget) {
        if let Self::DirectQuic { session_pool, .. } = self {
            session_pool.set_iroh_relay_lease_budget(budget);
        }
    }

    fn retire(&self) {
        if let Self::DirectQuic { session_pool, .. } = self {
            session_pool.retire();
        }
    }

    fn path_kind(&self) -> ClientEndpointPathKind {
        match self {
            Self::DirectHttp { .. } | Self::DirectQuic { .. } => ClientEndpointPathKind::Direct,
            Self::Relay(_) => ClientEndpointPathKind::Relay,
        }
    }

    fn transport_path_kind(&self) -> TransportPathKind {
        match self {
            Self::DirectHttp { .. } => TransportPathKind::DirectHttps,
            Self::DirectQuic { .. } => TransportPathKind::DirectQuic,
            Self::Relay(_) => TransportPathKind::RelayTunnel,
        }
    }

    fn request_base_url(&self) -> &str {
        match self {
            Self::DirectHttp {
                server_base_url, ..
            } => server_base_url.as_str(),
            Self::DirectQuic {
                request_base_url, ..
            } => request_base_url.as_str(),
            Self::Relay(relay) => relay.request_base_url.as_str(),
        }
    }

    fn endpoint_locator(&self) -> String {
        match self {
            Self::DirectHttp {
                server_base_url, ..
            } => server_base_url.clone(),
            Self::DirectQuic {
                request_base_url, ..
            } => request_base_url.clone(),
            Self::Relay(relay) => {
                let rendezvous_hint = relay
                    .rendezvous
                    .config()
                    .rendezvous_urls
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "rendezvous".to_string());
                format!(
                    "relay://{}@{}",
                    relay.target_node_id,
                    rendezvous_hint.trim_end_matches('/')
                )
            }
        }
    }

    fn direct_server_base_url(&self) -> Option<&str> {
        match self {
            Self::DirectHttp {
                server_base_url, ..
            } => Some(server_base_url.as_str()),
            Self::DirectQuic { .. } => None,
            Self::Relay(_) => None,
        }
    }

    fn target_node_id(&self) -> Option<NodeId> {
        match self {
            Self::DirectHttp { target_node_id, .. } | Self::DirectQuic { target_node_id, .. } => {
                *target_node_id
            }
            Self::Relay(relay) => Some(relay.target_node_id),
        }
    }

    fn relay_target_node_id(&self) -> Option<NodeId> {
        match self {
            Self::DirectHttp { .. } | Self::DirectQuic { .. } => None,
            Self::Relay(relay) => Some(relay.target_node_id),
        }
    }

    fn rendezvous_client(&self) -> Option<RendezvousControlClient> {
        match self {
            Self::DirectHttp { .. } | Self::DirectQuic { .. } => None,
            Self::Relay(relay) => Some(relay.rendezvous.clone()),
        }
    }

    fn session_pool_snapshot(&self) -> TransportSessionPoolSnapshot {
        match self {
            Self::DirectHttp { session_pool, .. } | Self::DirectQuic { session_pool, .. } => {
                session_pool.snapshot()
            }
            Self::Relay(relay) => relay.session_pool.snapshot(),
        }
    }

    fn set_route_index(&self, route_index: usize) {
        match self {
            Self::DirectHttp { session_pool, .. } | Self::DirectQuic { session_pool, .. } => {
                session_pool.set_route_index(route_index);
            }
            Self::Relay(relay) => relay.session_pool.set_route_index(route_index),
        }
    }

    fn hole_punching_mode(&self) -> Option<String> {
        match self {
            Self::DirectQuic { session_pool, .. } => {
                session_pool.hole_punching_mode().map(str::to_string)
            }
            Self::DirectHttp { .. } | Self::Relay(_) => None,
        }
    }

    fn iroh_relay_urls(&self) -> Option<Vec<String>> {
        match self {
            Self::DirectQuic { session_pool, .. } => Some(session_pool.iroh_relay_urls()),
            Self::DirectHttp { .. } | Self::Relay(_) => None,
        }
    }

    fn last_successful_iroh_relay_url(&self) -> Option<String> {
        match self {
            Self::DirectQuic { session_pool, .. } => session_pool.last_successful_iroh_relay_url(),
            Self::DirectHttp { .. } | Self::Relay(_) => None,
        }
    }

    fn rewrite_url(&self, url: &Url) -> Result<Url> {
        let base_url = Url::parse(self.request_base_url())
            .with_context(|| format!("invalid endpoint base URL: {}", self.request_base_url()))?;
        base_url
            .join(path_and_query(url).trim_start_matches('/'))
            .with_context(|| {
                format!(
                    "failed to rewrite request URL for endpoint {}",
                    self.endpoint_locator()
                )
            })
    }
}

impl ClientEndpoint {
    fn new(transport: ClientTransport, bootstrap_rank: usize) -> Self {
        Self {
            descriptor: ClientEndpointDescriptor {
                route_id: stable_route_id(&transport),
                path_kind: transport.path_kind(),
                transport_path_kind: transport.transport_path_kind(),
                locator: transport.endpoint_locator(),
                bootstrap_rank,
                target_node_hostname: None,
                node_connection_priority: 0,
            },
            transport,
            state: Arc::new(std::sync::Mutex::new(ClientEndpointState::default())),
        }
    }

    fn rewrite_url(&self, url: &Url) -> Result<Url> {
        self.transport.rewrite_url(url)
    }

    fn with_bootstrap_rank(&self, bootstrap_rank: usize) -> Self {
        Self {
            descriptor: ClientEndpointDescriptor {
                bootstrap_rank,
                ..self.descriptor.clone()
            },
            transport: self.transport.clone(),
            state: self.state.clone(),
        }
    }

    fn with_node_connection_priority(&self, node_connection_priority: i16) -> Self {
        Self {
            descriptor: ClientEndpointDescriptor {
                node_connection_priority,
                ..self.descriptor.clone()
            },
            transport: self.transport.clone(),
            state: self.state.clone(),
        }
    }

    fn with_target_node_hostname(&self, target_node_hostname: Option<String>) -> Self {
        Self {
            descriptor: ClientEndpointDescriptor {
                target_node_hostname,
                ..self.descriptor.clone()
            },
            transport: self.transport.clone(),
            state: self.state.clone(),
        }
    }

    fn with_retired_failure_state(self, retired: &RetiredRouteFailureState) -> Self {
        retired.apply_to(&mut lock_endpoint_state(&self.state));
        self
    }
}

type ConnectionDiagnosticsObserver =
    Arc<dyn Fn(ClientConnectionDiagnosticsEvent) + Send + Sync + 'static>;
type ConnectionDiagnosticsObserverSlot = RwLock<Option<ConnectionDiagnosticsObserver>>;
type TransportFailureRefreshObserver = Arc<dyn Fn() + Send + Sync + 'static>;
type TransportFailureRefreshObserverSlot = RwLock<Option<TransportFailureRefreshObserver>>;
type RelayConnectionRefreshObserver = Arc<dyn Fn(NodeId) + Send + Sync + 'static>;
type RelayConnectionRefreshObserverSlot = RwLock<Option<RelayConnectionRefreshObserver>>;

fn connection_diagnostics_observer() -> &'static ConnectionDiagnosticsObserverSlot {
    static OBSERVER: OnceLock<ConnectionDiagnosticsObserverSlot> = OnceLock::new();
    OBSERVER.get_or_init(|| RwLock::new(None))
}

pub fn set_connection_diagnostics_observer(observer: Option<ConnectionDiagnosticsObserver>) {
    let mut slot = connection_diagnostics_observer()
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *slot = observer;
}

impl NodeRouteAffinity {
    fn from_endpoint(endpoint: &ClientEndpoint) -> Self {
        Self {
            preferred_route_id: Some(endpoint.descriptor.route_id.clone()),
            target_node_id: endpoint.transport.target_node_id(),
            preferred_request_base_url: Some(endpoint.transport.request_base_url().to_string()),
        }
    }

    fn matches_endpoint(&self, endpoint: &ClientEndpoint) -> bool {
        if self
            .preferred_route_id
            .as_ref()
            .is_some_and(|route_id| route_id == &endpoint.descriptor.route_id)
        {
            return true;
        }
        if let Some(target_node_id) = self.target_node_id
            && endpoint.transport.target_node_id() == Some(target_node_id)
        {
            return true;
        }

        self.preferred_request_base_url
            .as_deref()
            .is_some_and(|base_url| endpoint.transport.request_base_url() == base_url)
    }
}

impl ClientEndpointRouter {
    fn new(endpoints: Vec<ClientEndpoint>) -> Self {
        Self {
            runtime_id: Uuid::now_v7(),
            endpoints: Arc::new(RwLock::new(endpoints)),
            retired_failure_states: Arc::new(std::sync::Mutex::new(HashMap::new())),
            transport_failure_refresh_observer: Arc::new(RwLock::new(None)),
            relay_connection_refresh_observer: Arc::new(RwLock::new(None)),
            route_maintenance_policy: Arc::new(
                RwLock::new(ClientRouteMaintenancePolicy::default()),
            ),
            background_probe_scheduler: Arc::new(std::sync::Mutex::new(
                BackgroundProbeSchedulerState::default(),
            )),
            route_probe_execution: Arc::new(tokio::sync::Mutex::new(())),
            route_supervisor: RouteSupervisor::default(),
        }
    }

    fn set_route_maintenance_policy(&self, policy: ClientRouteMaintenancePolicy) {
        *self
            .route_maintenance_policy
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = policy.normalized();
    }

    fn route_maintenance_policy(&self) -> ClientRouteMaintenancePolicy {
        *self
            .route_maintenance_policy
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn runtime_id(&self) -> Uuid {
        self.runtime_id
    }

    fn endpoints_snapshot(&self) -> Vec<ClientEndpoint> {
        self.endpoints
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    #[cfg(test)]
    fn endpoint(&self, index: usize) -> Option<ClientEndpoint> {
        self.endpoints_snapshot().get(index).cloned()
    }

    fn endpoint_by_id(&self, route_id: &RouteId) -> Option<(usize, ClientEndpoint)> {
        self.endpoints_snapshot()
            .into_iter()
            .enumerate()
            .find(|(_, endpoint)| &endpoint.descriptor.route_id == route_id)
    }

    fn route_admission(&self, route_id: &RouteId) -> RouteAdmission {
        let Some((_index, endpoint)) = self.endpoint_by_id(route_id) else {
            return RouteAdmission::Missing;
        };
        let state = lock_endpoint_state(&endpoint.state);
        match state.circuit.open_until() {
            Some(until_unix_ms) if until_unix_ms > unix_ts_ms() => {
                RouteAdmission::CoolingUntil(until_unix_ms)
            }
            Some(_) | None => RouteAdmission::Available,
        }
    }

    fn current_endpoint(&self) -> Option<ClientEndpoint> {
        self.foreground_route_ids()
            .into_iter()
            .next()
            .and_then(|route_id| self.endpoint_by_id(&route_id).map(|(_, endpoint)| endpoint))
            .or_else(|| self.endpoints_snapshot().into_iter().next())
    }

    fn log_route_candidate_scheduled(&self, index: usize, endpoint: &ClientEndpoint) {
        endpoint.transport.set_route_index(index);
        tracing::info!(
            target: MOBILE_CONNECTION_LOG_TARGET,
            event = "selected_route_index",
            selected_route_index = index,
            candidate_index = index,
            path_kind = transport_path_kind_label(endpoint.transport.transport_path_kind()),
            locator = %endpoint.descriptor.locator,
            preferred_index = ?self.best_ranked_index(),
            ranked_indices = ?self.rank_indices(),
            selection_phase = "scheduled",
            "selected_route_index"
        );
    }

    fn log_timeout_route_reprioritized(&self, timed_out_index: usize, timeout_error: &str) {
        let ranked_indices = self.rank_indices();

        tracing::warn!(
            target: MOBILE_CONNECTION_LOG_TARGET,
            event = "route_reprioritized_after_timeout",
            timed_out_index,
            preferred_index = ?ranked_indices.first(),
            ranked_indices = ?ranked_indices,
            timeout_error = %timeout_error,
            "route_reprioritized_after_timeout"
        );
    }

    fn best_ranked_index(&self) -> Option<usize> {
        self.rank_indices().into_iter().next()
    }

    fn rank_indices(&self) -> Vec<usize> {
        let endpoints = self.endpoints_snapshot();
        Self::rank_indices_for(&endpoints)
    }

    fn rank_indices_for(endpoints: &[ClientEndpoint]) -> Vec<usize> {
        let now_unix_ms = unix_ts_ms();
        let mut available = Vec::new();
        let mut cooling = Vec::new();

        for (index, endpoint) in endpoints.iter().enumerate() {
            let state = lock_endpoint_state(&endpoint.state);
            let score = endpoint_score(&endpoint.descriptor, &state);
            if let Some(until_unix_ms) = state
                .circuit
                .open_until()
                .filter(|until_unix_ms| *until_unix_ms > now_unix_ms)
            {
                cooling.push((index, until_unix_ms, score));
            } else {
                available.push((index, score));
            }
        }

        available.sort_by(|left, right| compare_scores(left.1, right.1, left.0, right.0));
        cooling.sort_by(|left, right| left.1.cmp(&right.1).then_with(|| left.0.cmp(&right.0)));

        if available.is_empty() {
            return cooling.into_iter().map(|(index, _, _)| index).collect();
        }

        available
            .into_iter()
            .map(|(index, _)| index)
            .chain(cooling.into_iter().map(|(index, _, _)| index))
            .collect()
    }

    /// Foreground traffic follows score order among validated routes. Routes
    /// still on probation are ordered behind every selectable validated route,
    /// so they remain available only as same-request fallback or bootstrap
    /// paths until a foreground request or background probe validates them.
    #[cfg(test)]
    fn foreground_route_indices(&self) -> Vec<usize> {
        let endpoints = self.endpoints_snapshot();
        Self::foreground_route_indices_for(&endpoints)
    }

    fn foreground_route_ids(&self) -> Vec<RouteId> {
        let endpoints = self.endpoints_snapshot();
        Self::foreground_route_indices_for(&endpoints)
            .into_iter()
            .filter_map(|index| endpoints.get(index))
            .map(|endpoint| endpoint.descriptor.route_id.clone())
            .collect()
    }

    fn foreground_route_indices_for(endpoints: &[ClientEndpoint]) -> Vec<usize> {
        let now_unix_ms = unix_ts_ms();
        let mut validated_available = Vec::new();
        let mut probation_available = Vec::new();
        let mut cooling = Vec::new();

        for index in Self::rank_indices_for(endpoints) {
            let Some(endpoint) = endpoints.get(index) else {
                continue;
            };
            let state = lock_endpoint_state(&endpoint.state);
            if !state.circuit.is_selectable_at(now_unix_ms) {
                cooling.push(index);
            } else if state.validation == RouteValidationState::Validated {
                validated_available.push(index);
            } else {
                probation_available.push(index);
            }
        }

        if !validated_available.is_empty() {
            validated_available.extend(probation_available);
            validated_available.extend(cooling);
            return validated_available;
        }

        if !probation_available.is_empty() {
            probation_available.extend(cooling);
            return probation_available;
        }

        cooling
    }

    fn claim_background_probe_candidates(&self) -> Vec<BackgroundProbeCandidate> {
        let policy = self.route_maintenance_policy();
        if policy.max_background_probe_candidates == 0 {
            return Vec::new();
        }
        let endpoints = self.endpoints_snapshot();
        if endpoints.len() <= 1 {
            return Vec::new();
        }

        let now_unix_ms = unix_ts_ms();
        let active_probes = endpoints
            .iter()
            .filter(|endpoint| lock_endpoint_state(&endpoint.state).probe.is_in_flight())
            .count();
        let candidate_limit = policy
            .max_background_probe_candidates
            .min(policy.max_probe_concurrency.saturating_sub(active_probes));
        if candidate_limit == 0 {
            return Vec::new();
        }
        let desired_validated_routes = policy
            .minimum_usable_routes
            .saturating_add(policy.desired_validated_backups)
            .min(policy.max_warm_sessions)
            .min(endpoints.len());
        let validated_usable_routes = endpoints
            .iter()
            .filter(|endpoint| {
                let state = lock_endpoint_state(&endpoint.state);
                state.validation == RouteValidationState::Validated
                    && state.circuit.is_selectable_at(now_unix_ms)
            })
            .count();
        let mut missing_validated_routes =
            desired_validated_routes.saturating_sub(validated_usable_routes);
        let mut scheduler = self
            .background_probe_scheduler
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let batch_min_interval_ms =
            duration_to_u64_ms(policy.background_probe_batch_min_interval).unwrap_or(u64::MAX);
        if scheduler
            .last_batch_unix_ms
            .is_some_and(|last_batch_unix_ms| {
                now_unix_ms.saturating_sub(last_batch_unix_ms) < batch_min_interval_ms
            })
        {
            return Vec::new();
        }
        let foreground_route_indices = Self::foreground_route_indices_for(&endpoints);
        let preferred_index = foreground_route_indices.first().copied();
        let has_foreground_route_use = endpoints.iter().any(|endpoint| {
            lock_endpoint_state(&endpoint.state)
                .last_used_unix_ms
                .is_some()
        });
        let mut claimed = Vec::new();

        for index in foreground_route_indices {
            let Some(endpoint) = endpoints.get(index) else {
                continue;
            };
            let mut state = lock_endpoint_state(&endpoint.state);
            // At cold start, foreground traffic owns the preferred candidate
            // while background work probes its alternatives. Once real traffic
            // has used any route, a newly discovered preferred route still
            // needs a probe before it can leave probation. A failed preferred route also
            // needs recovery probes after its circuit expires, even when its old latency
            // score still ranks ahead of a slower healthy fallback.
            if Some(index) == preferred_index
                && state.consecutive_failures == 0
                && (state.validation == RouteValidationState::Validated
                    || !has_foreground_route_use)
            {
                continue;
            }
            if !background_probe_due(&state, now_unix_ms, policy) {
                continue;
            }
            let is_probation = state.validation == RouteValidationState::Probation;
            // Once the explicit availability target is met, leave additional
            // probation routes cold. Validated backups are still refreshed when
            // their measurements become stale.
            if is_probation && missing_validated_routes == 0 {
                continue;
            }
            let timeout = background_probe_timeout(&state);
            if !state.begin_probe(now_unix_ms) {
                continue;
            }
            claimed.push(BackgroundProbeCandidate {
                claimed_index: index,
                route_id: endpoint.descriptor.route_id.clone(),
                endpoint: endpoint.clone(),
                timeout,
                sampling: policy.into(),
            });
            if is_probation {
                missing_validated_routes = missing_validated_routes.saturating_sub(1);
            }
            if claimed.len() >= candidate_limit {
                break;
            }
        }
        if !claimed.is_empty() {
            scheduler.last_batch_unix_ms = Some(now_unix_ms);
        }

        claimed
    }

    fn registered_background_probe_endpoint(
        &self,
        candidate: &BackgroundProbeCandidate,
    ) -> Option<(usize, ClientEndpoint)> {
        self.endpoints_snapshot()
            .into_iter()
            .enumerate()
            .find(|(_, endpoint)| {
                endpoint.descriptor.route_id == candidate.route_id
                    && Arc::ptr_eq(&endpoint.state, &candidate.endpoint.state)
            })
    }

    fn record_background_probe_candidate_successes(
        &self,
        candidate: &BackgroundProbeCandidate,
        latency_samples_ms: &[f64],
    ) -> bool {
        let Some((_index, endpoint)) = self.registered_background_probe_endpoint(candidate) else {
            return false;
        };
        let probe_succeeded = !latency_samples_ms.is_empty();
        let mut state = lock_endpoint_state(&endpoint.state);
        let first_relay_connection = probe_succeeded
            && state.total_successes == 0
            && endpoint.transport.relay_target_node_id().is_some();
        for (sample_index, latency_ms) in latency_samples_ms.iter().copied().enumerate() {
            record_endpoint_success_sample(
                &mut state,
                latency_ms,
                0,
                sample_index + 1 == latency_samples_ms.len(),
            );
        }
        if latency_samples_ms.is_empty() {
            state.finish_probe();
        }
        drop(state);

        if first_relay_connection
            && let Some((current_index, current_endpoint)) =
                self.registered_background_probe_endpoint(candidate)
        {
            self.notify_first_relay_connection(current_index, &current_endpoint);
        }
        true
    }

    fn record_background_probe_candidate_failure(
        &self,
        candidate: &BackgroundProbeCandidate,
        error: &str,
    ) -> bool {
        let Some((_index, endpoint)) = self.registered_background_probe_endpoint(candidate) else {
            return false;
        };
        let mut state = lock_endpoint_state(&endpoint.state);
        let started_unix_ms = state
            .probe
            .started_unix_ms()
            .or(state.last_background_probe_unix_ms)
            .unwrap_or_else(unix_ts_ms);
        record_endpoint_failure_sample(&mut state, error, true);
        record_endpoint_attempt(
            &mut state,
            ClientConnectionAttempt {
                started_unix_ms,
                finished_unix_ms: Some(unix_ts_ms()),
                method: "PROBE".to_string(),
                url: endpoint.transport.request_base_url().to_string(),
                impact: ClientConnectionDiagnosticImpact::BackgroundMaintenance,
                outcome: "failure".to_string(),
                total_duration_us: Some(
                    unix_ts_ms()
                        .saturating_sub(started_unix_ms)
                        .saturating_mul(1_000),
                ),
                error: Some(error.to_string()),
                ..ClientConnectionAttempt::default()
            },
        );
        drop(state);
        if is_timeout_error_message(error) {
            self.log_background_probe_timeout(candidate, error);
        }
        true
    }

    #[cfg(test)]
    fn record_failure(&self, index: usize, error: &str) {
        let Some(endpoint) = self.endpoint(index) else {
            return;
        };
        self.record_endpoint_failure(&endpoint, error);
    }

    fn record_endpoint_failure(&self, endpoint: &ClientEndpoint, error: &str) {
        let had_selectable_route = self.has_selectable_route();
        let mut state = lock_endpoint_state(&endpoint.state);
        record_endpoint_failure_sample(&mut state, error, false);
        drop(state);
        self.notify_transport_failure_when_exhausted(had_selectable_route);
    }

    /// Updates failure backoff for an actual transport error without adding a
    /// high-volume auxiliary request to the foreground attempt history.
    fn record_transport_failure_without_diagnostics(
        &self,
        index: usize,
        endpoint: &ClientEndpoint,
        error: &str,
    ) {
        let had_selectable_route = self.has_selectable_route();
        let mut state = lock_endpoint_state(&endpoint.state);
        record_endpoint_failure_sample(&mut state, error, false);
        drop(state);
        if is_timeout_error_message(error) {
            self.log_timeout_route_reprioritized(index, error);
        }
        self.notify_transport_failure_when_exhausted(had_selectable_route);
    }

    /// Updates endpoint health for a successful high-volume auxiliary request
    /// without adding an entry to the foreground attempt history.
    fn record_transport_success_without_diagnostics(
        &self,
        index: usize,
        endpoint: &ClientEndpoint,
        route_latency_ms: f64,
        response_bytes: usize,
    ) {
        let mut state = lock_endpoint_state(&endpoint.state);
        let first_relay_connection =
            state.total_successes == 0 && endpoint.transport.relay_target_node_id().is_some();
        record_endpoint_success_sample(&mut state, route_latency_ms, response_bytes, false);
        state.last_successful_use_unix_ms = Some(unix_ts_ms());
        drop(state);
        if first_relay_connection {
            self.notify_first_relay_connection(index, endpoint);
        }
    }

    #[cfg(test)]
    fn record_background_probe_successes(&self, index: usize, latency_samples_ms: &[f64]) {
        let Some(candidate) = self.background_probe_candidate_at_index(index) else {
            return;
        };
        self.record_background_probe_candidate_successes(&candidate, latency_samples_ms);
    }

    #[cfg(test)]
    fn record_background_probe_failure(&self, index: usize, error: &str) {
        let Some(candidate) = self.background_probe_candidate_at_index(index) else {
            return;
        };
        self.record_background_probe_candidate_failure(&candidate, error);
    }

    #[cfg(test)]
    fn background_probe_candidate_at_index(
        &self,
        index: usize,
    ) -> Option<BackgroundProbeCandidate> {
        let endpoint = self.endpoint(index)?;
        Some(BackgroundProbeCandidate {
            claimed_index: index,
            route_id: endpoint.descriptor.route_id.clone(),
            endpoint,
            timeout: CLIENT_ROUTE_BACKGROUND_PROBE_TIMEOUT,
            sampling: ClientRouteMaintenancePolicy::default().into(),
        })
    }

    fn log_background_probe_timeout(
        &self,
        candidate: &BackgroundProbeCandidate,
        timeout_error: &str,
    ) {
        let Some((candidate_index, endpoint)) =
            self.registered_background_probe_endpoint(candidate)
        else {
            return;
        };
        tracing::warn!(
            target: MOBILE_CONNECTION_LOG_TARGET,
            event = "background_probe_failed",
            candidate_index,
            timed_out_route_key = %candidate.route_id,
            locator = %endpoint.descriptor.locator,
            preferred_index = ?self.best_ranked_index(),
            timeout_error = %timeout_error,
            "background_probe_failed"
        );
    }

    fn snapshot(&self) -> ClientConnectionRouteSnapshot {
        let ranked_indices = self.rank_indices();
        let endpoints = self
            .endpoints_snapshot()
            .iter()
            .enumerate()
            .map(|(index, endpoint)| {
                let state = lock_endpoint_state(&endpoint.state);
                let session_pool = endpoint.transport.session_pool_snapshot();
                ClientConnectionRouteEndpointSnapshot {
                    index,
                    path_kind: endpoint.transport.transport_path_kind(),
                    hole_punching_mode: endpoint.transport.hole_punching_mode(),
                    locator: endpoint.descriptor.locator.clone(),
                    bootstrap_rank: endpoint.descriptor.bootstrap_rank,
                    target_node_id: endpoint.transport.target_node_id(),
                    target_node_hostname: endpoint.descriptor.target_node_hostname.clone(),
                    node_connection_priority: endpoint.descriptor.node_connection_priority,
                    iroh_relay_urls: endpoint.transport.iroh_relay_urls(),
                    last_successful_iroh_relay_url: endpoint
                        .transport
                        .last_successful_iroh_relay_url(),
                    score: endpoint_score(&endpoint.descriptor, &state),
                    ewma_latency_ms: state.ewma_latency_ms,
                    ewma_throughput_bytes_per_sec: state.ewma_throughput_bytes_per_sec,
                    consecutive_failures: state.consecutive_failures,
                    total_failures: state.total_failures,
                    total_successes: state.total_successes,
                    last_measurement_unix_ms: state.last_measurement_unix_ms,
                    last_success_unix_ms: state.last_success_unix_ms,
                    last_used_unix_ms: state.last_used_unix_ms,
                    last_successful_use_unix_ms: state.last_successful_use_unix_ms,
                    last_failure_unix_ms: state.last_failure_unix_ms,
                    circuit_open_until_unix_ms: state.circuit.open_until(),
                    background_probe_in_flight: state.probe.is_in_flight(),
                    last_background_probe_unix_ms: state.last_background_probe_unix_ms,
                    last_error: state.last_error.clone(),
                    recent_attempts: state.recent_attempts.clone(),
                    transport_session_pool: transport_session_pool_delta(
                        session_pool,
                        state.timing_session_pool_baseline,
                    ),
                }
            })
            .collect();

        ClientConnectionRouteSnapshot {
            generated_at_unix_ms: unix_ts_ms(),
            ranked_indices,
            endpoints,
        }
    }

    fn reset_timing_measurement(&self) {
        for endpoint in self.endpoints_snapshot() {
            let session_pool_baseline = endpoint.transport.session_pool_snapshot();
            let mut state = lock_endpoint_state(&endpoint.state);
            reset_endpoint_timing_measurement(&mut state, session_pool_baseline);
        }
    }

    fn record_route_used(&self, index: usize, endpoint: &ClientEndpoint, used_at_unix_ms: u64) {
        let mut state = lock_endpoint_state(&endpoint.state);
        state.last_used_unix_ms = Some(
            state
                .last_used_unix_ms
                .map_or(used_at_unix_ms, |previous| previous.max(used_at_unix_ms)),
        );
        drop(state);
        tracing::info!(
            target: MOBILE_CONNECTION_LOG_TARGET,
            event = "route_used",
            route_index = index,
            path_kind = transport_path_kind_label(endpoint.transport.transport_path_kind()),
            locator = %endpoint.descriptor.locator,
            last_used_unix_ms = used_at_unix_ms,
            preferred_index = ?self.best_ranked_index(),
            "route_used"
        );
    }

    // Record against the endpoint captured when the attempt started. Rendezvous reconciliation can
    // change index membership while transport I/O is awaiting completion.
    fn record_request_success(
        &self,
        index: usize,
        endpoint: &ClientEndpoint,
        attempt: ClientRequestAttemptContext<'_>,
        measurement: ClientRequestSuccessMeasurement<'_>,
        impact: ClientConnectionDiagnosticImpact,
    ) -> ClientConnectionOperationResult {
        let mut state = lock_endpoint_state(&endpoint.state);
        let first_relay_connection =
            state.total_successes == 0 && endpoint.transport.relay_target_node_id().is_some();
        let finished_unix_ms = unix_ts_ms();
        state.last_successful_use_unix_ms = Some(finished_unix_ms);
        let timing = ClientRequestSuccessTiming::measure(endpoint, attempt, &measurement);
        record_endpoint_success_sample(
            &mut state,
            timing.route_latency_us as f64 / 1_000.0,
            measurement.response_bytes,
            false,
        );
        let session_reused =
            timing.session_pool_after.reuse_count > attempt.session_pool_before.reuse_count;
        let server_received_unix_ms =
            parse_header_u64(measurement.response_headers, HEADER_SERVER_RECEIVED_UNIX_MS);
        let server_responded_unix_ms = parse_header_u64(
            measurement.response_headers,
            HEADER_SERVER_RESPONDED_UNIX_MS,
        );
        let (clock_offset_us, clock_uncertainty_us) = estimate_clock_offset(
            attempt.started_unix_ms,
            finished_unix_ms,
            server_received_unix_ms,
            server_responded_unix_ms,
            timing.transport_overhead_us,
        );
        let display_url = attempt_display_url(endpoint, attempt.url);
        if impact.affects_user_facing_connection_status() {
            state.last_user_facing_success_unix_ms = Some(finished_unix_ms);
            state.last_user_facing_success_url = Some(display_url.clone());
        }
        let completed_attempt = ClientConnectionAttempt {
            started_unix_ms: attempt.started_unix_ms,
            finished_unix_ms: Some(finished_unix_ms),
            method: attempt.method.to_string(),
            url: display_url,
            impact,
            timeout_ms: attempt.timeout.and_then(duration_to_u64_ms),
            outcome: "success".to_string(),
            status_code: Some(measurement.status.as_u16()),
            total_duration_us: Some(timing.total_duration_us),
            server_processing_duration_us: timing.server_processing_duration_us,
            transport_overhead_us: timing.transport_overhead_us,
            session_setup_duration_us: timing.session_setup_duration_us,
            relay_pairing_duration_us: timing.relay_pairing_duration_us,
            network_transfer_duration_us: timing.network_transfer_duration_us,
            session_reused,
            request_bytes: usize_as_u64(measurement.request_bytes),
            response_bytes: usize_as_u64(measurement.response_bytes),
            response_body_complete: measurement.response_body_complete,
            server_received_unix_ms,
            server_responded_unix_ms,
            clock_offset_us,
            clock_uncertainty_us,
            error: None,
        };
        record_endpoint_attempt(&mut state, completed_attempt.clone());
        drop(state);
        if first_relay_connection {
            self.notify_first_relay_connection(index, endpoint);
        }
        ClientConnectionOperationResult {
            endpoint_locator: endpoint.descriptor.locator.clone(),
            path_kind: endpoint.descriptor.path_kind.as_str().to_string(),
            attempt: completed_attempt,
        }
    }

    fn record_request_failure(
        &self,
        index: usize,
        endpoint: &ClientEndpoint,
        attempt: ClientRequestAttemptContext<'_>,
        error: &str,
        impact: ClientConnectionDiagnosticImpact,
    ) -> ClientConnectionOperationResult {
        self.record_request_failure_with_status(index, endpoint, attempt, error, None, impact)
    }

    fn record_request_failure_with_status(
        &self,
        index: usize,
        endpoint: &ClientEndpoint,
        attempt: ClientRequestAttemptContext<'_>,
        error: &str,
        status: Option<StatusCode>,
        impact: ClientConnectionDiagnosticImpact,
    ) -> ClientConnectionOperationResult {
        let had_selectable_route = self.has_selectable_route();
        let mut state = lock_endpoint_state(&endpoint.state);
        let session_pool_after = endpoint.transport.session_pool_snapshot();
        let session_setup_duration_us = session_pool_after
            .connect_duration_us
            .saturating_sub(attempt.session_pool_before.connect_duration_us);
        let relay_pairing_duration_us = session_pool_after
            .relay_pairing_duration_us
            .saturating_sub(attempt.session_pool_before.relay_pairing_duration_us);
        record_endpoint_failure_sample(&mut state, error, false);
        let completed_attempt = ClientConnectionAttempt {
            started_unix_ms: attempt.started_unix_ms,
            finished_unix_ms: Some(unix_ts_ms()),
            method: attempt.method.to_string(),
            url: attempt_display_url(endpoint, attempt.url),
            impact,
            timeout_ms: attempt.timeout.and_then(duration_to_u64_ms),
            outcome: "failure".to_string(),
            status_code: status.map(|status| status.as_u16()),
            total_duration_us: Some(
                unix_ts_ms()
                    .saturating_sub(attempt.started_unix_ms)
                    .saturating_mul(1_000),
            ),
            session_setup_duration_us,
            relay_pairing_duration_us,
            session_reused: session_pool_after.reuse_count
                > attempt.session_pool_before.reuse_count,
            error: Some(error.to_string()),
            ..ClientConnectionAttempt::default()
        };
        record_endpoint_attempt(&mut state, completed_attempt.clone());
        drop(state);
        if is_timeout_error_message(error) {
            self.log_timeout_route_reprioritized(index, error);
        }
        self.notify_transport_failure_when_exhausted(had_selectable_route);
        ClientConnectionOperationResult {
            endpoint_locator: endpoint.descriptor.locator.clone(),
            path_kind: endpoint.descriptor.path_kind.as_str().to_string(),
            attempt: completed_attempt,
        }
    }

    fn set_transport_failure_refresh_observer(
        &self,
        observer: Option<TransportFailureRefreshObserver>,
    ) {
        *self
            .transport_failure_refresh_observer
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = observer;
    }

    fn set_relay_connection_refresh_observer(
        &self,
        observer: Option<RelayConnectionRefreshObserver>,
    ) {
        *self
            .relay_connection_refresh_observer
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = observer;
    }

    fn notify_first_relay_connection(&self, index: usize, endpoint: &ClientEndpoint) {
        let Some(target_node_id) = endpoint.transport.relay_target_node_id() else {
            return;
        };
        let observer = self
            .relay_connection_refresh_observer
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let Some(observer) = observer else {
            return;
        };
        tracing::info!(
            target: MOBILE_CONNECTION_LOG_TARGET,
            event = "relay_connection_established",
            candidate_index = index,
            target_node_id = %target_node_id,
            "first successful relay connection established"
        );
        observer(target_node_id);
    }

    fn has_selectable_route(&self) -> bool {
        let now_unix_ms = unix_ts_ms();
        self.endpoints_snapshot().iter().any(|endpoint| {
            let state = lock_endpoint_state(&endpoint.state);
            state.circuit.is_selectable_at(now_unix_ms)
        })
    }

    /// Request one managed discovery pass precisely when the last selectable
    /// route enters its circuit-breaker window. The observer is weakly owned by
    /// the managed controller, so normal static clients keep no extra task or
    /// policy attached.
    fn notify_transport_failure_when_exhausted(&self, had_selectable_route: bool) {
        if !had_selectable_route || self.has_selectable_route() {
            return;
        }

        let observer = self
            .transport_failure_refresh_observer
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(observer) = observer {
            observer();
        }
    }

    fn diagnostics_snapshot(&self) -> ClientConnectionDiagnostics {
        let endpoints = self
            .endpoints_snapshot()
            .iter()
            .map(|endpoint| {
                let state = lock_endpoint_state(&endpoint.state);
                ClientEndpointDiagnostics {
                    path_kind: endpoint.descriptor.path_kind.as_str().to_string(),
                    transport_path_kind: Some(
                        transport_path_kind_label(endpoint.descriptor.transport_path_kind)
                            .to_string(),
                    ),
                    target_node_id: endpoint.transport.target_node_id(),
                    target_node_hostname: endpoint.descriptor.target_node_hostname.clone(),
                    iroh_relay_urls: endpoint.transport.iroh_relay_urls(),
                    last_successful_iroh_relay_url: endpoint
                        .transport
                        .last_successful_iroh_relay_url(),
                    locator: endpoint.descriptor.locator.clone(),
                    request_base_url: endpoint.transport.request_base_url().to_string(),
                    consecutive_failures: state.consecutive_failures,
                    total_failures: state.total_failures,
                    total_successes: state.total_successes,
                    last_attempt_unix_ms: state.last_measurement_unix_ms,
                    last_success_unix_ms: state.last_success_unix_ms,
                    last_used_unix_ms: state.last_used_unix_ms,
                    last_user_facing_success_unix_ms: state.last_user_facing_success_unix_ms,
                    last_user_facing_success_url: state.last_user_facing_success_url.clone(),
                    last_failure_unix_ms: state.last_failure_unix_ms,
                    last_error: state.last_error.clone(),
                    recent_attempts: state.recent_attempts.clone(),
                }
            })
            .collect::<Vec<_>>();
        let last_success_unix_ms = endpoints
            .iter()
            .filter_map(|endpoint| endpoint.last_success_unix_ms)
            .max();
        let generated_at_unix_ms = unix_ts_ms();
        ClientConnectionDiagnostics {
            generated_at_unix_ms,
            endpoints,
            last_success_unix_ms,
        }
    }

    /// Replace route membership while preserving the endpoint object (and therefore
    /// its circuit-breaker state and live session pool) for every stable route key
    /// that is still desired. A recently retired route recovers only its failure
    /// history, never its old transport, so an open circuit survives disappearance
    /// without reviving stale sessions. No network I/O is performed here.
    fn reconcile(&self, desired: Vec<ClientEndpoint>) -> (usize, usize, usize) {
        let now_unix_ms = unix_ts_ms();
        let mut routes = self
            .endpoints
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut retired_failure_states = self
            .retired_failure_states
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        retired_failure_states.retain(|_, retired| retired.expires_at_unix_ms > now_unix_ms);
        let old_by_key = routes
            .iter()
            .cloned()
            .map(|endpoint| (endpoint.descriptor.route_id.clone(), endpoint))
            .collect::<HashMap<_, _>>();
        let mut retained = 0usize;
        let mut added = 0usize;
        let mut next = Vec::with_capacity(desired.len());
        let mut desired_keys = BTreeSet::new();

        for endpoint in desired {
            let route_id = endpoint.descriptor.route_id.clone();
            if !desired_keys.insert(route_id.clone()) {
                continue;
            }
            if let Some(existing) = old_by_key.get(&route_id) {
                retained = retained.saturating_add(1);
                next.push(
                    existing
                        .with_bootstrap_rank(endpoint.descriptor.bootstrap_rank)
                        .with_node_connection_priority(endpoint.descriptor.node_connection_priority)
                        .with_target_node_hostname(
                            endpoint.descriptor.target_node_hostname.clone(),
                        ),
                );
            } else {
                added = added.saturating_add(1);
                let endpoint = match retired_failure_states.remove(&route_id) {
                    Some(retired) => endpoint.with_retired_failure_state(&retired),
                    None => endpoint,
                };
                next.push(endpoint);
            }
        }

        let removed_keys = old_by_key
            .keys()
            .filter(|route_key| !desired_keys.contains(*route_key))
            .cloned()
            .collect::<Vec<_>>();
        for route_key in &removed_keys {
            let Some(endpoint) = old_by_key.get(route_key) else {
                continue;
            };
            let state = lock_endpoint_state(&endpoint.state);
            if let Some(retired) = RetiredRouteFailureState::capture(&state, now_unix_ms) {
                retired_failure_states.insert(route_key.clone(), retired);
            }
            endpoint.transport.retire();
        }
        for route_key in &desired_keys {
            retired_failure_states.remove(route_key);
        }
        prune_retired_failure_states(&mut retired_failure_states);

        let removed = removed_keys.len();
        *routes = next;
        (added, removed, retained)
    }
}

fn prune_retired_failure_states(
    retired_failure_states: &mut HashMap<RouteId, RetiredRouteFailureState>,
) {
    while retired_failure_states.len() > CLIENT_ROUTE_RETIRED_FAILURE_STATE_LIMIT {
        let Some(oldest_route_key) = retired_failure_states
            .iter()
            .min_by_key(|(_, retired)| retired.expires_at_unix_ms)
            .map(|(route_key, _)| route_key.clone())
        else {
            break;
        };
        retired_failure_states.remove(&oldest_route_key);
    }
}

fn stable_route_id(transport: &ClientTransport) -> RouteId {
    let target_node_id = transport
        .target_node_id()
        .map(|node_id| node_id.to_string())
        .unwrap_or_default();
    let route_identity = match transport {
        ClientTransport::DirectQuic { route_identity, .. } => route_identity.clone(),
        ClientTransport::DirectHttp { .. } | ClientTransport::Relay(_) => {
            transport.endpoint_locator()
        }
    };
    RouteId::new(format!(
        "{:?}#{target_node_id}#{route_identity}",
        transport.transport_path_kind()
    ))
}

fn direct_quic_route_identity(candidate: &ConnectionCandidate) -> String {
    let hints = candidate.transport_hints.as_ref();
    let transport_id = hints
        .and_then(|hints| hints.transport_id.as_deref())
        .unwrap_or_default();
    let alpn = hints
        .and_then(|hints| hints.alpn.as_deref())
        .unwrap_or(transport_sdk::DEFAULT_DIRECT_QUIC_ALPN);
    let relay_url = hints
        .and_then(|hints| hints.relay_url.as_deref())
        .unwrap_or_default();
    let relay_auth_identity = hints
        .and_then(|hints| hints.relay_auth_token.as_deref())
        .map(|token| blake3::hash(token.as_bytes()).to_hex().to_string())
        .unwrap_or_default();
    format!(
        "{}#{transport_id}#{alpn}#{relay_url}#{relay_auth_identity}",
        candidate.endpoint.trim().trim_end_matches('/')
    )
}

fn lock_endpoint_state(
    state: &std::sync::Mutex<ClientEndpointState>,
) -> std::sync::MutexGuard<'_, ClientEndpointState> {
    match state.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn endpoint_score(descriptor: &ClientEndpointDescriptor, state: &ClientEndpointState) -> f64 {
    let mut score = descriptor.bootstrap_rank as f64;
    score -= descriptor.node_connection_priority as f64 * CLIENT_ROUTE_NODE_PRIORITY_BONUS_MS;
    score += state
        .ewma_latency_ms
        .unwrap_or(CLIENT_ROUTE_UNKNOWN_LATENCY_MS);
    if descriptor.path_kind == ClientEndpointPathKind::Relay {
        score += CLIENT_ROUTE_RELAY_PENALTY_MS;
    }
    if descriptor.transport_path_kind == TransportPathKind::DirectQuic {
        score -= CLIENT_ROUTE_DIRECT_QUIC_BONUS_MS;
    }
    score += state.consecutive_failures as f64 * CLIENT_ROUTE_FAILURE_PENALTY_MS;
    if let Some(throughput_bytes_per_sec) = state.ewma_throughput_bytes_per_sec {
        score -= (throughput_bytes_per_sec / 250_000.0).min(50.0);
    }
    score
}

fn compare_scores(
    left_score: f64,
    right_score: f64,
    left_index: usize,
    right_index: usize,
) -> std::cmp::Ordering {
    left_score
        .partial_cmp(&right_score)
        .unwrap_or(std::cmp::Ordering::Equal)
        .then_with(|| left_index.cmp(&right_index))
}

fn transport_path_kind_label(path_kind: TransportPathKind) -> &'static str {
    match path_kind {
        TransportPathKind::DirectHttps => "direct_https",
        TransportPathKind::DirectQuic => "direct_quic",
        TransportPathKind::RelayTunnel => "relay_tunnel",
    }
}

fn endpoint_context(route_index: usize, endpoint: &ClientEndpoint) -> String {
    let target_node_id = endpoint
        .transport
        .target_node_id()
        .map(|node_id| node_id.to_string())
        .unwrap_or_else(|| "<unknown>".to_string());
    format!(
        "endpoint_index={route_index} endpoint_locator={} target_node_id={target_node_id} transport_path_kind={}",
        endpoint.descriptor.locator,
        transport_path_kind_label(endpoint.descriptor.transport_path_kind),
    )
}

fn is_timeout_error_message(error: &str) -> bool {
    let error = error.to_ascii_lowercase();
    error.contains("timed out") || error.contains("timeout")
}

fn update_ewma(current: Option<f64>, sample: f64) -> f64 {
    const ALPHA: f64 = 0.35;
    match current {
        Some(current) => current + ALPHA * (sample - current),
        None => sample,
    }
}

fn endpoint_failure_backoff_ms(consecutive_failures: u32) -> u64 {
    let shift = consecutive_failures.saturating_sub(1).min(8);
    let multiplier = 1_u64 << shift;
    (CLIENT_ROUTE_CIRCUIT_BASE_BACKOFF_MS * multiplier).min(CLIENT_ROUTE_CIRCUIT_MAX_BACKOFF_MS)
}

fn record_endpoint_success_sample(
    state: &mut ClientEndpointState,
    latency_ms: f64,
    bytes_transferred: usize,
    background_probe: bool,
) {
    state.record_success(latency_ms, bytes_transferred, background_probe);
}

fn record_endpoint_failure_sample(
    state: &mut ClientEndpointState,
    error: &str,
    background_probe: bool,
) {
    state.record_failure(error, background_probe);
}

fn record_endpoint_attempt(state: &mut ClientEndpointState, attempt: ClientConnectionAttempt) {
    if state.recent_attempts.len() >= CLIENT_ROUTE_RECENT_ATTEMPT_LIMIT {
        let drop_count = state
            .recent_attempts
            .len()
            .saturating_sub(CLIENT_ROUTE_RECENT_ATTEMPT_LIMIT - 1);
        state.recent_attempts.drain(0..drop_count);
    }
    state.recent_attempts.push(attempt);
}

fn reset_endpoint_timing_measurement(
    state: &mut ClientEndpointState,
    session_pool_baseline: TransportSessionPoolSnapshot,
) {
    state.recent_attempts.clear();
    state.timing_session_pool_baseline = session_pool_baseline;
}

fn transport_session_pool_delta(
    current: TransportSessionPoolSnapshot,
    baseline: TransportSessionPoolSnapshot,
) -> TransportSessionPoolSnapshot {
    TransportSessionPoolSnapshot {
        connect_count: current.connect_count.saturating_sub(baseline.connect_count),
        reuse_count: current.reuse_count.saturating_sub(baseline.reuse_count),
        reset_count: current.reset_count.saturating_sub(baseline.reset_count),
        connect_duration_us: current
            .connect_duration_us
            .saturating_sub(baseline.connect_duration_us),
        relay_pairing_duration_us: current
            .relay_pairing_duration_us
            .saturating_sub(baseline.relay_pairing_duration_us),
    }
}

fn attempt_display_url(endpoint: &ClientEndpoint, url: &Url) -> String {
    match endpoint.descriptor.path_kind {
        ClientEndpointPathKind::Direct => url.to_string(),
        ClientEndpointPathKind::Relay => {
            format!("{}{}", endpoint.descriptor.locator, path_and_query(url))
        }
    }
}

fn duration_to_u64_ms(duration: Duration) -> Option<u64> {
    duration.as_millis().try_into().ok()
}

fn duration_ms_as_u64_micros(duration_ms: f64) -> u64 {
    if !duration_ms.is_finite() || duration_ms <= 0.0 {
        return 0;
    }
    (duration_ms * 1_000.0).round().min(u64::MAX as f64) as u64
}

fn route_latency_duration_us(
    total_duration_us: u64,
    server_processing_duration_us: Option<u64>,
    session_setup_duration_us: u64,
) -> u64 {
    total_duration_us
        .saturating_sub(server_processing_duration_us.unwrap_or_default())
        .saturating_sub(session_setup_duration_us)
}

fn usize_as_u64(value: usize) -> u64 {
    value.try_into().unwrap_or(u64::MAX)
}

fn parse_header_u64(headers: &HeaderMap, name: &str) -> Option<u64> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
}

fn estimate_clock_offset(
    client_started_unix_ms: u64,
    client_finished_unix_ms: u64,
    server_received_unix_ms: Option<u64>,
    server_responded_unix_ms: Option<u64>,
    transport_overhead_us: Option<u64>,
) -> (Option<i64>, Option<u64>) {
    let (Some(server_received_unix_ms), Some(server_responded_unix_ms)) =
        (server_received_unix_ms, server_responded_unix_ms)
    else {
        return (None, None);
    };
    if server_responded_unix_ms < server_received_unix_ms {
        return (None, None);
    }

    let t0 = i128::from(client_started_unix_ms) * 1_000;
    let t1 = i128::from(server_received_unix_ms) * 1_000;
    let t2 = i128::from(server_responded_unix_ms) * 1_000;
    let t3 = i128::from(client_finished_unix_ms) * 1_000;
    let offset = ((t1 - t0) + (t2 - t3)) / 2;
    let offset = i64::try_from(offset).ok();
    let uncertainty = transport_overhead_us.map(|duration| {
        duration
            .saturating_add(1)
            .saturating_div(2)
            .saturating_add(1_000)
    });
    (offset, uncertainty)
}

fn background_probe_due(
    state: &ClientEndpointState,
    now_unix_ms: u64,
    policy: ClientRouteMaintenancePolicy,
) -> bool {
    if state.probe.is_in_flight() {
        return false;
    }
    if state
        .circuit
        .open_until()
        .is_some_and(|until_unix_ms| until_unix_ms > now_unix_ms)
    {
        return false;
    }
    if state
        .last_background_probe_unix_ms
        .is_some_and(|last_probe_unix_ms| {
            now_unix_ms.saturating_sub(last_probe_unix_ms)
                < duration_to_u64_ms(policy.background_probe_min_interval).unwrap_or(u64::MAX)
        })
    {
        return false;
    }

    state.last_measurement_unix_ms.is_none()
        || state.consecutive_failures > 0
        || state
            .last_measurement_unix_ms
            .is_some_and(|last_measurement_unix_ms| {
                now_unix_ms.saturating_sub(last_measurement_unix_ms)
                    >= duration_to_u64_ms(policy.background_probe_stale_after).unwrap_or(u64::MAX)
            })
}

fn background_probe_timeout(state: &ClientEndpointState) -> Duration {
    if state.last_measurement_unix_ms.is_none() {
        CLIENT_ROUTE_INITIAL_BACKGROUND_PROBE_TIMEOUT
    } else {
        CLIENT_ROUTE_BACKGROUND_PROBE_TIMEOUT
    }
}

fn is_retryable_transport_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT
    )
}

fn should_suppress_route_fanout(error: &anyhow::Error) -> bool {
    transport_sdk::is_rendezvous_backpressure(error)
}

const CLIENT_SNAPSHOT_SELECTOR_PREFIX: &str = "snapshot-v1:";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ClientSnapshotSelector<'a> {
    owner_node_id: Option<NodeId>,
    snapshot_id: &'a str,
}

fn client_snapshot_selector(owner_node_id: NodeId, snapshot_id: &str) -> String {
    format!("{CLIENT_SNAPSHOT_SELECTOR_PREFIX}{owner_node_id}:{snapshot_id}")
}

fn parse_client_snapshot_selector(value: &str) -> Result<ClientSnapshotSelector<'_>> {
    let value = value.trim();
    if value.is_empty() {
        bail!("snapshot selector must not be empty");
    }
    let Some(qualified) = value.strip_prefix(CLIENT_SNAPSHOT_SELECTOR_PREFIX) else {
        return Ok(ClientSnapshotSelector {
            owner_node_id: None,
            snapshot_id: value,
        });
    };
    let (node_id, snapshot_id) = qualified.split_once(':').ok_or_else(|| {
        anyhow!(
            "qualified snapshot selector must use {CLIENT_SNAPSHOT_SELECTOR_PREFIX}<node-id>:<snapshot-id>"
        )
    })?;
    let owner_node_id = node_id
        .parse::<NodeId>()
        .with_context(|| format!("qualified snapshot selector has invalid node ID {node_id}"))?;
    let snapshot_id = snapshot_id.trim();
    if snapshot_id.is_empty() {
        bail!("qualified snapshot selector must include a snapshot ID");
    }
    Ok(ClientSnapshotSelector {
        owner_node_id: Some(owner_node_id),
        snapshot_id,
    })
}

fn normalize_client_snapshot_selector_in_url(url: &mut Url) -> Result<Option<NodeId>> {
    let mut pairs = url
        .query_pairs()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    let mut owner_node_id = None;
    let mut snapshot_parameter_count = 0usize;
    let mut changed = false;
    for (name, value) in &mut pairs {
        if name != "snapshot" {
            continue;
        }
        snapshot_parameter_count += 1;
        let selector = parse_client_snapshot_selector(value)?;
        let qualified_snapshot = selector
            .owner_node_id
            .map(|node_id| (node_id, selector.snapshot_id.to_string()));
        if let Some((node_id, snapshot_id)) = qualified_snapshot {
            owner_node_id = Some(node_id);
            *value = snapshot_id;
            changed = true;
        }
    }
    if snapshot_parameter_count > 1 {
        bail!("request URL must not contain more than one snapshot selector");
    }
    if changed {
        url.set_query(None);
        let mut query = url.query_pairs_mut();
        for (name, value) in pairs {
            query.append_pair(&name, &value);
        }
    }
    Ok(owner_node_id)
}

fn header_value_for_log(headers: &HeaderMap, name: &str) -> String {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(ToString::to_string)
        .unwrap_or_else(|| "<none>".to_string())
}

fn normalize_connection_name(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }

    let mut normalized = String::with_capacity(trimmed.len().min(128));
    let mut previous_was_dash = false;
    for ch in trimmed.chars() {
        if normalized.len() >= 128 {
            break;
        }

        let mapped = if ch.is_ascii_alphanumeric() {
            previous_was_dash = false;
            ch.to_ascii_lowercase()
        } else if matches!(ch, '/' | '.' | '_' | '-') {
            previous_was_dash = false;
            ch
        } else {
            if previous_was_dash || normalized.is_empty() {
                continue;
            }
            previous_was_dash = true;
            '-'
        };
        normalized.push(mapped);
    }

    let normalized = normalized
        .trim_matches(|ch| matches!(ch, '-' | '/' | '.' | '_'))
        .to_string();
    if normalized.is_empty() {
        None
    } else {
        Some(normalized)
    }
}

fn lock_route_affinities(
    affinities: &Mutex<HashMap<String, NodeRouteAffinity>>,
) -> std::sync::MutexGuard<'_, HashMap<String, NodeRouteAffinity>> {
    match affinities.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn upload_session_affinity_from_resumable_state(
    state: &ResumableUploadFileState,
) -> Option<NodeRouteAffinity> {
    if state.target_node_id.is_none() && state.preferred_request_base_url.is_none() {
        return None;
    }

    Some(NodeRouteAffinity {
        preferred_route_id: None,
        target_node_id: state.target_node_id,
        preferred_request_base_url: state.preferred_request_base_url.clone(),
    })
}

fn connection_name_header(connection_name: &str) -> RelayHttpHeader {
    RelayHttpHeader {
        name: transport_sdk::HEADER_CONNECTION_NAME.to_string(),
        value: connection_name.to_string(),
    }
}

fn build_identity_request_auth_headers(
    identity: &ClientIdentityMaterial,
    method: &str,
    path_and_query: &str,
) -> Result<Vec<RelayHttpHeader>> {
    let signed_headers =
        build_signed_request_headers(identity, method, path_and_query, unix_ts(), None)?;
    Ok(vec![
        RelayHttpHeader {
            name: transport_sdk::HEADER_CLUSTER_ID.to_string(),
            value: signed_headers.cluster_id.to_string(),
        },
        RelayHttpHeader {
            name: transport_sdk::HEADER_DEVICE_ID.to_string(),
            value: signed_headers.device_id,
        },
        RelayHttpHeader {
            name: transport_sdk::HEADER_CREDENTIAL_FINGERPRINT.to_string(),
            value: signed_headers.credential_fingerprint,
        },
        RelayHttpHeader {
            name: transport_sdk::HEADER_AUTH_TIMESTAMP.to_string(),
            value: signed_headers.timestamp_unix.to_string(),
        },
        RelayHttpHeader {
            name: transport_sdk::HEADER_AUTH_NONCE.to_string(),
            value: signed_headers.nonce,
        },
        RelayHttpHeader {
            name: transport_sdk::HEADER_AUTH_SIGNATURE.to_string(),
            value: signed_headers.signature_base64,
        },
    ])
}

fn request_auth_headers_for_auth(
    auth: &ClientRequestAuth,
    method: &Method,
    url: &Url,
    connection_name: Option<&str>,
) -> Result<Vec<RelayHttpHeader>> {
    let mut headers = match auth {
        ClientRequestAuth::None => Ok(Vec::new()),
        ClientRequestAuth::SignedIdentity(identity) => {
            build_identity_request_auth_headers(identity, method.as_str(), &path_and_query(url))
        }
    }?;
    if let Some(connection_name) = connection_name {
        headers.push(connection_name_header(connection_name));
    }
    Ok(headers)
}

/// Builds the headers for one transport attempt. Retries must call this again so a
/// server that consumed an earlier request cannot reject the fallback as a nonce replay.
/// Caller-provided headers remain stable, including the operation ID for mutations.
fn request_headers_for_attempt(
    auth: &ClientRequestAuth,
    method: &Method,
    url: &Url,
    connection_name: Option<&str>,
    request_headers: &[RelayHttpHeader],
) -> Result<Vec<RelayHttpHeader>> {
    let mut attempt_headers = request_auth_headers_for_auth(auth, method, url, connection_name)?;
    attempt_headers.extend_from_slice(request_headers);
    Ok(attempt_headers)
}

fn method_uses_operation_id(method: &Method) -> bool {
    matches!(
        method,
        &Method::POST | &Method::PUT | &Method::DELETE | &Method::PATCH
    )
}

fn ensure_operation_id_header(method: &Method, headers: &mut Vec<RelayHttpHeader>) {
    if !method_uses_operation_id(method) {
        return;
    }

    if let Some(header) = headers.iter_mut().find(|header| {
        header
            .name
            .eq_ignore_ascii_case(transport_sdk::HEADER_OPERATION_ID)
    }) {
        if header.value.trim().is_empty() {
            header.value = Uuid::now_v7().to_string();
        }
        return;
    }

    headers.push(RelayHttpHeader {
        name: transport_sdk::HEADER_OPERATION_ID.to_string(),
        value: Uuid::now_v7().to_string(),
    });
}

fn buffered_request_timeout(url: &Url) -> Option<Duration> {
    let route = strip_client_api_v1_prefix(url.path());
    if route == "/store/index/changes/wait" {
        let wait_timeout_ms = request_query_u64(url, "timeout_ms")
            .unwrap_or(STORE_INDEX_WAIT_DEFAULT_TIMEOUT_MS)
            .clamp(
                STORE_INDEX_WAIT_MIN_TIMEOUT_MS,
                STORE_INDEX_WAIT_MAX_TIMEOUT_MS,
            );
        return Some(
            Duration::from_millis(wait_timeout_ms)
                .saturating_add(CLIENT_LONG_RUNNING_REQUEST_GRACE),
        );
    }
    if route == "/diagnostics/latency"
        && let Some(server_delay_ms) = request_query_u64(url, "server_delay_ms")
        && server_delay_ms > 0
    {
        return Some(
            Duration::from_millis(server_delay_ms)
                .saturating_add(CLIENT_LONG_RUNNING_REQUEST_GRACE),
        );
    }
    Some(CLIENT_BUFFERED_REQUEST_ATTEMPT_TIMEOUT)
}

fn request_query_u64(url: &Url, expected_name: &str) -> Option<u64> {
    url.query_pairs().find_map(|(name, value)| {
        (name == expected_name)
            .then(|| value.parse::<u64>().ok())
            .flatten()
    })
}

fn streaming_object_write_timeout_for_transport(
    transport: &ClientTransport,
    auth: &ClientRequestAuth,
    request_timeout: Option<Duration>,
) -> Option<Duration> {
    match (transport, auth) {
        (
            ClientTransport::DirectHttp { .. } | ClientTransport::DirectQuic { .. },
            ClientRequestAuth::SignedIdentity(_),
        )
        | (ClientTransport::Relay(_), ClientRequestAuth::SignedIdentity(_)) => request_timeout,
        _ => None,
    }
}

fn relay_source_identity_for_auth(auth: &ClientRequestAuth) -> Result<PeerIdentity> {
    match auth {
        ClientRequestAuth::SignedIdentity(identity) => Ok(PeerIdentity::Device(identity.device_id)),
        ClientRequestAuth::None => {
            bail!("relay-backed client transport requires signed client identity material")
        }
    }
}

fn apply_headers_to_request(
    request: RequestBuilder,
    headers: &[RelayHttpHeader],
) -> RequestBuilder {
    headers.iter().fold(request, |request, header| {
        request.header(header.name.as_str(), header.value.as_str())
    })
}

#[derive(Clone, Copy)]
struct TransportRequestOptions<'a> {
    connection_name: Option<&'a str>,
    request_timeout: Option<Duration>,
    direct_quic_setup_waiter: DirectQuicSetupWaiter,
}

impl<'a> TransportRequestOptions<'a> {
    const fn new(connection_name: Option<&'a str>, request_timeout: Option<Duration>) -> Self {
        Self {
            connection_name,
            request_timeout,
            direct_quic_setup_waiter: DirectQuicSetupWaiter::SessionConsumer,
        }
    }

    const fn for_background_health_probe(mut self, probe_index: usize) -> Self {
        self.direct_quic_setup_waiter =
            DirectQuicSetupWaiter::BackgroundHealthProbe { probe_index };
        self
    }

    const fn without_request_timeout(self) -> Self {
        Self {
            connection_name: self.connection_name,
            request_timeout: None,
            direct_quic_setup_waiter: self.direct_quic_setup_waiter,
        }
    }
}

async fn execute_buffered_request_for_transport(
    transport: &ClientTransport,
    auth: &ClientRequestAuth,
    options: TransportRequestOptions<'_>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body: &[u8],
) -> Result<BufferedTransportResponse> {
    match transport {
        ClientTransport::DirectHttp {
            http,
            server_base_url,
            session_pool,
            ..
        } => {
            if let ClientRequestAuth::SignedIdentity(identity) = auth {
                let direct = DirectMultiplexSessionContext {
                    transport_locator: server_base_url,
                    session_pool,
                    identity,
                    connection_name: options.connection_name,
                    direct_quic_setup_waiter: options.direct_quic_setup_waiter,
                };
                return execute_direct_multiplex_buffered_request(
                    direct,
                    method,
                    url,
                    headers,
                    body,
                    options.request_timeout,
                )
                .await
                .with_context(|| format!("failed to execute multiplexed {} {}", method, url));
            }

            let mut request =
                apply_headers_to_request(http.request(method.clone(), url.clone()), headers);
            if let Some(timeout) = options.request_timeout {
                request = request.timeout(timeout);
            }
            if !body.is_empty() {
                request = request.body(body.to_vec());
            }
            let response = request
                .send()
                .await
                .with_context(|| format!("failed to execute {} {}", method, url))?;
            let status = response.status();
            let headers = response.headers().clone();
            let body = response
                .bytes()
                .await
                .with_context(|| format!("failed to read response body for {} {}", method, url))?;
            Ok(BufferedTransportResponse {
                status,
                headers,
                body,
            })
        }
        ClientTransport::DirectQuic {
            request_base_url,
            session_pool,
            ..
        } => {
            let ClientRequestAuth::SignedIdentity(identity) = auth else {
                bail!("direct QUIC client transport requires signed client identity material");
            };
            let direct = DirectMultiplexSessionContext {
                transport_locator: request_base_url,
                session_pool,
                identity,
                connection_name: options.connection_name,
                direct_quic_setup_waiter: options.direct_quic_setup_waiter,
            };
            execute_direct_multiplex_buffered_request(
                direct,
                method,
                url,
                headers,
                body,
                options.request_timeout,
            )
            .await
            .with_context(|| format!("failed to execute multiplexed {} {}", method, url))
        }
        ClientTransport::Relay(relay) => {
            let source = relay_source_identity_for_auth(auth)?;
            execute_relay_multiplex_buffered_request(
                RelayMultiplexSessionContext {
                    relay,
                    source,
                    connection_name: options.connection_name,
                },
                method,
                url,
                headers,
                body,
                options.request_timeout,
            )
            .await
            .with_context(|| format!("failed to relay {} {}", method, url))
        }
    }
}

async fn execute_streaming_read_request_for_transport(
    transport: &ClientTransport,
    auth: &ClientRequestAuth,
    connection_name: Option<&str>,
    response_head_timeout: Option<Duration>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
) -> Result<StreamedRelativePathResponse> {
    match transport {
        ClientTransport::DirectHttp {
            http,
            server_base_url,
            session_pool,
            ..
        } => {
            if let ClientRequestAuth::SignedIdentity(identity) = auth {
                return execute_direct_multiplex_streaming_read_request(
                    DirectMultiplexSessionContext {
                        transport_locator: server_base_url,
                        session_pool,
                        identity,
                        connection_name,
                        direct_quic_setup_waiter: DirectQuicSetupWaiter::SessionConsumer,
                    },
                    response_head_timeout,
                    method,
                    url,
                    headers,
                )
                .await
                .with_context(|| format!("failed to execute streamed {} {}", method, url));
            }

            execute_direct_http_streaming_read_request(
                http,
                method,
                url,
                headers,
                response_head_timeout,
            )
            .await
        }
        ClientTransport::DirectQuic {
            request_base_url,
            session_pool,
            ..
        } => {
            let ClientRequestAuth::SignedIdentity(identity) = auth else {
                bail!("direct QUIC client transport requires signed client identity material");
            };
            execute_direct_multiplex_streaming_read_request(
                DirectMultiplexSessionContext {
                    transport_locator: request_base_url,
                    session_pool,
                    identity,
                    connection_name,
                    direct_quic_setup_waiter: DirectQuicSetupWaiter::SessionConsumer,
                },
                response_head_timeout,
                method,
                url,
                headers,
            )
            .await
            .with_context(|| format!("failed to execute streamed {} {}", method, url))
        }
        ClientTransport::Relay(relay) => {
            let source = relay_source_identity_for_auth(auth)?;
            execute_relay_multiplex_streaming_read_request(
                RelayMultiplexSessionContext {
                    relay,
                    source,
                    connection_name,
                },
                response_head_timeout,
                method,
                url,
                headers,
            )
            .await
            .with_context(|| format!("failed to relay streamed {} {}", method, url))
        }
    }
}

async fn execute_streaming_object_read_request_for_transport(
    transport: &ClientTransport,
    auth: &ClientRequestAuth,
    connection_name: Option<&str>,
    url: &Url,
    headers: &[RelayHttpHeader],
    options: ObjectReadOptions,
    writer: &mut dyn Write,
) -> std::result::Result<StreamedTransportResponseMeta, ObjectReadFailure> {
    let response = execute_streaming_read_request_for_transport(
        transport,
        auth,
        connection_name,
        buffered_request_timeout(url),
        &Method::GET,
        url,
        headers,
    )
    .await
    .map_err(|error| ObjectReadFailure::Transport {
        error,
        output_reusable: true,
    })?;
    read_object_response_to_writer(response, options, writer).await
}

async fn execute_streaming_object_write_request_for_transport(
    transport: &ClientTransport,
    auth: &ClientRequestAuth,
    options: TransportRequestOptions<'_>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body: &[u8],
) -> Result<BufferedTransportResponse> {
    match transport {
        ClientTransport::DirectHttp {
            server_base_url,
            session_pool,
            ..
        } => {
            if let ClientRequestAuth::SignedIdentity(identity) = auth {
                let direct = DirectMultiplexSessionContext {
                    transport_locator: server_base_url,
                    session_pool,
                    identity,
                    connection_name: options.connection_name,
                    direct_quic_setup_waiter: options.direct_quic_setup_waiter,
                };
                return execute_direct_multiplex_streaming_object_write_request(
                    direct,
                    method,
                    url,
                    headers,
                    body,
                    options.request_timeout,
                )
                .await
                .with_context(|| format!("failed to execute streamed {} {}", method, url));
            }

            execute_buffered_request_for_transport(
                transport,
                auth,
                options.without_request_timeout(),
                method,
                url,
                headers,
                body,
            )
            .await
        }
        ClientTransport::DirectQuic {
            request_base_url,
            session_pool,
            ..
        } => {
            let ClientRequestAuth::SignedIdentity(identity) = auth else {
                bail!("direct QUIC client transport requires signed client identity material");
            };
            let direct = DirectMultiplexSessionContext {
                transport_locator: request_base_url,
                session_pool,
                identity,
                connection_name: options.connection_name,
                direct_quic_setup_waiter: options.direct_quic_setup_waiter,
            };
            execute_direct_multiplex_streaming_object_write_request(
                direct,
                method,
                url,
                headers,
                body,
                options.request_timeout,
            )
            .await
            .with_context(|| format!("failed to execute streamed {} {}", method, url))
        }
        ClientTransport::Relay(relay) => {
            let source = relay_source_identity_for_auth(auth)?;
            execute_relay_multiplex_streaming_object_write_request(
                RelayMultiplexSessionContext {
                    relay,
                    source,
                    connection_name: options.connection_name,
                },
                method,
                url,
                headers,
                body,
                options.request_timeout,
            )
            .await
            .with_context(|| format!("failed to relay streamed {} {}", method, url))
        }
    }
}

async fn execute_streaming_write_request_for_transport(
    transport: &ClientTransport,
    auth: &ClientRequestAuth,
    options: TransportRequestOptions<'_>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body_stream: RequestBodyStream,
) -> Result<BufferedTransportResponse> {
    match transport {
        ClientTransport::DirectHttp {
            http,
            server_base_url,
            session_pool,
            ..
        } => {
            if let ClientRequestAuth::SignedIdentity(identity) = auth {
                let direct = DirectMultiplexSessionContext {
                    transport_locator: server_base_url,
                    session_pool,
                    identity,
                    connection_name: options.connection_name,
                    direct_quic_setup_waiter: options.direct_quic_setup_waiter,
                };
                return execute_direct_multiplex_streaming_write_request(
                    direct,
                    method,
                    url,
                    headers,
                    body_stream,
                    options.request_timeout,
                )
                .await
                .with_context(|| format!("failed to execute streamed {} {}", method, url));
            }

            let mut payload = Vec::new();
            let mut body_stream = body_stream;
            while let Some(chunk) = body_stream.next().await {
                let chunk = chunk.context("failed reading streamed request body chunk")?;
                payload.extend_from_slice(chunk.as_ref());
            }
            let mut request =
                apply_headers_to_request(http.request(method.clone(), url.clone()), headers)
                    .body(payload);
            if let Some(timeout) = options.request_timeout {
                request = request.timeout(timeout);
            }
            let response = request
                .send()
                .await
                .with_context(|| format!("failed to execute streamed {} {}", method, url))?;
            let status = response.status();
            let headers = response.headers().clone();
            let body = response.bytes().await.with_context(|| {
                format!(
                    "failed to read streamed response body for {} {}",
                    method, url
                )
            })?;
            Ok(BufferedTransportResponse {
                status,
                headers,
                body,
            })
        }
        ClientTransport::DirectQuic {
            request_base_url,
            session_pool,
            ..
        } => {
            let ClientRequestAuth::SignedIdentity(identity) = auth else {
                bail!("direct QUIC client transport requires signed client identity material");
            };
            let direct = DirectMultiplexSessionContext {
                transport_locator: request_base_url,
                session_pool,
                identity,
                connection_name: options.connection_name,
                direct_quic_setup_waiter: options.direct_quic_setup_waiter,
            };
            execute_direct_multiplex_streaming_write_request(
                direct,
                method,
                url,
                headers,
                body_stream,
                options.request_timeout,
            )
            .await
            .with_context(|| format!("failed to execute streamed {} {}", method, url))
        }
        ClientTransport::Relay(relay) => {
            let source = relay_source_identity_for_auth(auth)?;
            execute_relay_multiplex_streaming_write_request(
                RelayMultiplexSessionContext {
                    relay,
                    source,
                    connection_name: options.connection_name,
                },
                method,
                url,
                headers,
                body_stream,
                options.request_timeout,
            )
            .await
            .with_context(|| format!("failed to relay streamed {} {}", method, url))
        }
    }
}

async fn probe_endpoint_background_quality(
    endpoint: &ClientEndpoint,
    auth: &ClientRequestAuth,
    connection_name: Option<&str>,
    timeout: Duration,
    sampling: BackgroundProbeSampling,
) -> Result<Vec<f64>> {
    let base_url = Url::parse(endpoint.transport.request_base_url()).with_context(|| {
        format!(
            "invalid background probe base URL for endpoint {}",
            endpoint.descriptor.locator
        )
    })?;
    let method = Method::GET;
    let url = base_url
        .join(normalize_client_api_path("/health").trim_start_matches('/'))
        .with_context(|| {
            format!(
                "failed to build background health probe URL for endpoint {}",
                endpoint.descriptor.locator
            )
        })?;
    let mut latency_samples_ms = Vec::with_capacity(sampling.sample_count);
    let total_probe_count = sampling.warmup_count + sampling.sample_count;
    for probe_index in 0..total_probe_count {
        let headers = request_auth_headers_for_auth(auth, &method, &url, connection_name)?;
        let started_at = std::time::Instant::now();
        let response = match tokio::time::timeout(
            timeout,
            execute_buffered_request_for_transport(
                &endpoint.transport,
                auth,
                TransportRequestOptions::new(connection_name, None)
                    .for_background_health_probe(probe_index),
                &method,
                &url,
                &headers,
                &[],
            ),
        )
        .await
        {
            Ok(response) => response?,
            Err(_) => {
                tracing::info!(
                    target: MOBILE_CONNECTION_LOG_TARGET,
                    event = "background_health_probe_timed_out",
                    path_kind =
                        transport_path_kind_label(endpoint.transport.transport_path_kind()),
                    locator = %endpoint.descriptor.locator,
                    probe_index,
                    timeout_ms = timeout.as_millis(),
                    "background_health_probe_timed_out"
                );
                bail!(
                    "background health probe timed out after {} ms for {}",
                    timeout.as_millis(),
                    endpoint.descriptor.locator
                );
            }
        };
        if !response.status.is_success() {
            bail!(
                "background health probe returned {} from {}",
                response.status,
                endpoint.descriptor.locator
            );
        }
        if probe_index >= sampling.warmup_count {
            latency_samples_ms.push(started_at.elapsed().as_secs_f64() * 1000.0);
        }
    }
    Ok(latency_samples_ms)
}

pub(crate) fn blocking_runtime() -> Result<&'static tokio::runtime::Runtime> {
    static RUNTIME: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();

    match RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .thread_name("berrykeep-client-blocking")
            .build()
            .map_err(|error| error.to_string())
    }) {
        Ok(runtime) => Ok(runtime),
        Err(error) => Err(anyhow!(
            "failed to initialize shared blocking runtime: {error}"
        )),
    }
}

#[derive(Debug, Clone)]
pub struct RelativePathResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

pub struct StreamedRelativePathResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: ResponseBodyStream,
}

type RequestBodyStream =
    Pin<Box<dyn Stream<Item = std::result::Result<Bytes, std::io::Error>> + Send>>;
pub type ResponseBodyStream =
    Pin<Box<dyn Stream<Item = std::result::Result<Bytes, std::io::Error>> + Send>>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum UploadMode {
    Direct,
    Chunked,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadResult {
    pub meta: StorageObjectMeta,
    pub upload_mode: UploadMode,
    pub chunk_size_bytes: Option<usize>,
    pub chunk_count: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadSessionStatus {
    pub upload_id: String,
    pub key: String,
    pub total_size_bytes: u64,
    pub chunk_size_bytes: usize,
    pub chunk_count: usize,
    pub received_indexes: Vec<usize>,
    pub completed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadSessionChunkRef {
    pub hash: String,
    pub size_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadSessionChunkStatus {
    pub stored: bool,
    pub received_index: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadSessionCompleteInfo {
    pub snapshot_id: String,
    pub version_id: String,
    pub manifest_hash: String,
    pub state: String,
    pub new_chunks: usize,
    pub dedup_reused_chunks: usize,
    pub created_new_version: bool,
    pub total_size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectHeadInfo {
    pub total_size_bytes: u64,
    pub etag: Option<String>,
    pub accept_ranges: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DownloadProgress {
    pub object_size_bytes: u64,
    pub range: RequestedRange,
    pub bytes_downloaded: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DownloadRangeResult {
    pub object_size_bytes: u64,
    pub range: RequestedRange,
    pub bytes_downloaded: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DownloadRangeRequest<'a> {
    pub key: &'a str,
    pub snapshot: Option<&'a str>,
    pub version: Option<&'a str>,
    /// Pin historical bytes to this object, even after the path is reused.
    /// Requires an explicit version and cannot be combined with a snapshot.
    pub object_id: Option<&'a str>,
    pub range: RequestedRange,
}

#[derive(Debug, Serialize, Deserialize)]
struct UploadSessionStartRequest {
    key: String,
    total_size_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<String>,
    #[serde(default)]
    parent: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    object_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expected_revision: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    chunk_refs: Vec<UploadSessionChunkRef>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct UploadSessionView {
    upload_id: String,
    key: String,
    total_size_bytes: u64,
    chunk_size_bytes: usize,
    chunk_count: usize,
    #[serde(default, alias = "received_chunks")]
    received_indexes: Vec<usize>,
    completed: bool,
    #[serde(default)]
    completed_result: Option<UploadSessionCompleteResponse>,
    #[allow(dead_code)]
    expires_at_unix: u64,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct UploadSessionChunkResponse {
    #[allow(dead_code)]
    stored: bool,
    received_index: usize,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct UploadSessionCompleteResponse {
    #[serde(default)]
    object_id: String,
    snapshot_id: String,
    version_id: String,
    manifest_hash: String,
    state: String,
    new_chunks: usize,
    dedup_reused_chunks: usize,
    created_new_version: bool,
    total_size_bytes: u64,
}

#[derive(Debug, Clone)]
struct ObjectHeadResponse {
    total_size_bytes: u64,
    etag: Option<String>,
    accept_ranges: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResumableUploadFileState {
    upload_id: String,
    key: String,
    source_size_bytes: u64,
    source_modified_unix_ms: u128,
    chunk_size_bytes: usize,
    #[serde(default)]
    target_node_id: Option<NodeId>,
    #[serde(default)]
    preferred_request_base_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ResumableDownloadFileState {
    key: String,
    snapshot: Option<String>,
    version: Option<String>,
    #[serde(default)]
    object_id: Option<String>,
    expected_size_bytes: u64,
    etag: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreIndexEntry {
    pub path: String,
    pub entry_type: String,
    #[serde(default)]
    pub object_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    /// True only when the response could authoritatively read the entry's
    /// XMP-sidecar labels. Callers must not replace labels when false.
    #[serde(default)]
    pub labels_resolved: bool,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub content_hash: Option<String>,
    #[serde(default)]
    pub size_bytes: Option<u64>,
    #[serde(default)]
    pub modified_at_unix: Option<u64>,
    #[serde(default)]
    pub content_fingerprint: Option<String>,
    #[serde(default)]
    pub media: Option<StoreIndexMedia>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreIndexResponse {
    #[serde(default)]
    pub prefix: String,
    #[serde(default)]
    pub depth: usize,
    #[serde(default)]
    pub entry_count: usize,
    #[serde(default)]
    pub total_entry_count: usize,
    #[serde(default)]
    pub offset: usize,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub has_more: bool,
    #[serde(default)]
    pub next_cursor: Option<String>,
    #[serde(default)]
    pub sync_token: Option<String>,
    #[serde(default)]
    pub consistency_token: Option<String>,
    #[serde(default)]
    pub media_summary: StoreIndexMediaSummary,
    #[serde(default)]
    pub entries: Vec<StoreIndexEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VersionConsistencyState {
    Provisional,
    Confirmed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PreferredHeadReason {
    ConfirmedPreferredOverProvisional,
    ProvisionalFallbackNoConfirmed,
    DeterministicTiebreakVersionId,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VersionRecordSummary {
    pub version_id: String,
    pub logical_path: Option<String>,
    pub parent_version_ids: Vec<String>,
    pub state: VersionConsistencyState,
    pub created_at_unix: u64,
    pub copied_from_object_id: Option<String>,
    pub copied_from_version_id: Option<String>,
    pub copied_from_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VersionGraphSummary {
    pub key: String,
    pub object_id: String,
    #[serde(default)]
    pub preferred_head_version_id: Option<String>,
    #[serde(default)]
    pub preferred_head_reason: Option<PreferredHeadReason>,
    #[serde(default)]
    pub head_version_ids: Vec<String>,
    #[serde(default)]
    pub versions: Vec<VersionRecordSummary>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreIndexView {
    Raw,
    Tree,
    /// Prefix-scoped tree entries without the marker for the queried prefix.
    Children,
}

impl StoreIndexView {
    fn as_query_value(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Tree => "tree",
            Self::Children => "children",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreIndexSortOrder {
    PathAsc,
    PathDesc,
    CapturedAsc,
    CapturedDesc,
    TypeAsc,
    TypeDesc,
    SizeAsc,
    SizeDesc,
    ModifiedAsc,
    ModifiedDesc,
}

impl StoreIndexSortOrder {
    fn as_query_value(self) -> &'static str {
        match self {
            Self::PathAsc => "path_asc",
            Self::PathDesc => "path_desc",
            Self::CapturedAsc => "captured_asc",
            Self::CapturedDesc => "captured_desc",
            Self::TypeAsc => "type_asc",
            Self::TypeDesc => "type_desc",
            Self::SizeAsc => "size_asc",
            Self::SizeDesc => "size_desc",
            Self::ModifiedAsc => "modified_asc",
            Self::ModifiedDesc => "modified_desc",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreIndexMediaFilter {
    All,
    Image,
    Video,
}

impl StoreIndexMediaFilter {
    fn as_query_value(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Image => "image",
            Self::Video => "video",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StoreIndexMediaSummary {
    #[serde(default)]
    pub ready_count: usize,
    #[serde(default)]
    pub pending_count: usize,
    #[serde(default)]
    pub incomplete_count: usize,
    #[serde(default)]
    pub image_count: usize,
    #[serde(default)]
    pub video_count: usize,
    #[serde(default)]
    pub geotagged_count: usize,
}

#[derive(Debug, Clone)]
pub struct StoreIndexRequestOptions {
    pub view: Option<StoreIndexView>,
    pub cursor: Option<String>,
    pub page_size: Option<usize>,
    pub offset: Option<usize>,
    pub limit: Option<usize>,
    pub sort: Option<StoreIndexSortOrder>,
    pub media_filter: Option<StoreIndexMediaFilter>,
    /// Inclusive lower bound for the effective media capture timestamp.
    pub captured_from_unix: Option<u64>,
    /// Exclusive upper bound for the effective media capture timestamp.
    pub captured_until_unix: Option<u64>,
    pub viewport: Option<StoreIndexViewport>,
    /// Labels that must all be present on an entry.
    pub require_labels: Vec<String>,
    /// Labels that must not be present on an entry.
    pub exclude_labels: Vec<String>,
    pub synthesize_missing_folder_markers: bool,
}

impl Default for StoreIndexRequestOptions {
    fn default() -> Self {
        Self {
            view: None,
            cursor: None,
            page_size: None,
            offset: None,
            limit: None,
            sort: None,
            media_filter: None,
            captured_from_unix: None,
            captured_until_unix: None,
            viewport: None,
            require_labels: Vec::new(),
            exclude_labels: Vec::new(),
            synthesize_missing_folder_markers: true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StoreIndexViewport {
    pub south: f64,
    pub west: f64,
    pub north: f64,
    pub east: f64,
}

#[derive(Debug, Clone)]
pub struct GalleryMapClustersRequest {
    pub prefix: Option<String>,
    pub depth: usize,
    pub media_filter: StoreIndexMediaFilter,
    pub viewport: StoreIndexViewport,
    pub zoom: f64,
    /// Labels that must all be present in map aggregates.
    pub require_labels: Vec<String>,
    /// Labels that must not affect map aggregates or cluster entries.
    pub exclude_labels: Vec<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct GalleryMapBounds {
    pub south: f64,
    pub west: f64,
    pub north: f64,
    pub east: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GalleryMapCluster {
    pub cluster_id: String,
    pub count: usize,
    pub latitude: f64,
    pub longitude: f64,
    pub bounds: GalleryMapBounds,
    #[serde(default)]
    pub entry: Option<StoreIndexEntry>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq)]
pub struct GallerySummaryStatus {
    #[serde(default)]
    pub refreshing: bool,
    #[serde(default)]
    pub progress_percent: Option<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GalleryMapClustersResponse {
    pub prefix: String,
    pub depth: usize,
    /// Integral legacy wire field. The precise request zoom only affects resolution.
    pub zoom: u8,
    pub resolution: u32,
    pub total_entry_count: usize,
    pub visible_geotagged_count: usize,
    #[serde(default)]
    pub media_summary: StoreIndexMediaSummary,
    /// Whether `total_entry_count`/`media_summary` may lag behind the current gallery state and,
    /// if so, roughly how far along the server's background refresh is. Older servers omit this
    /// field, in which case it defaults to "not refreshing".
    #[serde(default)]
    pub summary_status: GallerySummaryStatus,
    pub query_token: String,
    #[serde(default)]
    pub clusters: Vec<GalleryMapCluster>,
}

fn gallery_map_zoom_for_request(zoom: f64) -> Result<f64> {
    if !zoom.is_finite() {
        bail!("zoom must be a finite number");
    }
    Ok(zoom.clamp(0.0, 20.0))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GalleryMapClusterEntriesResponse {
    pub cluster_id: String,
    pub entry_count: usize,
    pub total_entry_count: usize,
    pub offset: usize,
    pub limit: usize,
    pub has_more: bool,
    pub query_token: String,
    #[serde(default)]
    pub entries: Vec<StoreIndexEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreIndexDeltaResponse {
    pub next_token: String,
    pub has_more: bool,
    #[serde(default)]
    pub upserts: Vec<StoreIndexEntry>,
    #[serde(default)]
    pub removals: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StoreIndexChangeWaitResponse {
    pub sequence: u64,
    pub changed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreIndexMedia {
    pub status: String,
    pub content_fingerprint: String,
    #[serde(default)]
    pub media_type: Option<String>,
    #[serde(default)]
    pub mime_type: Option<String>,
    #[serde(default)]
    pub width: Option<u32>,
    #[serde(default)]
    pub height: Option<u32>,
    #[serde(default)]
    pub orientation: Option<u16>,
    #[serde(default)]
    pub taken_at_unix: Option<u64>,
    #[serde(default)]
    pub date_encoded_unix: Option<u64>,
    #[serde(default)]
    pub duration_millis: Option<u64>,
    #[serde(default)]
    pub frame_rate_millihertz: Option<u32>,
    #[serde(default)]
    pub total_bitrate_bps: Option<u64>,
    #[serde(default)]
    pub codec_name: Option<String>,
    #[serde(default)]
    pub codec_fourcc: Option<String>,
    #[serde(default)]
    pub gps: Option<StoreIndexGps>,
    #[serde(default)]
    pub photo: Option<StoreIndexPhoto>,
    #[serde(default)]
    pub thumbnail: Option<StoreIndexThumbnail>,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreIndexGps {
    pub latitude: f64,
    pub longitude: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreIndexPhoto {
    #[serde(default)]
    pub camera_manufacturer: Option<String>,
    #[serde(default)]
    pub camera_model: Option<String>,
    #[serde(default)]
    pub lens_manufacturer: Option<String>,
    #[serde(default)]
    pub lens_model: Option<String>,
    #[serde(default)]
    pub iso_speed: Option<u32>,
    #[serde(default)]
    pub exposure_time_seconds: Option<f64>,
    #[serde(default)]
    pub f_number: Option<f64>,
    #[serde(default)]
    pub focal_length_mm: Option<f64>,
    #[serde(default)]
    pub flash: Option<u16>,
    #[serde(default)]
    pub white_balance: Option<u16>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreIndexThumbnail {
    pub url: String,
    pub profile: String,
    pub width: u32,
    pub height: u32,
    pub format: String,
    pub size_bytes: u64,
}

#[derive(Debug, Serialize)]
struct PathMutationRequest {
    from_path: String,
    to_path: String,
    overwrite: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    expected_revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    object_id: Option<String>,
}

#[derive(Debug, Serialize)]
struct ObjectRenameRequest {
    to_path: String,
    overwrite: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    expected_revision: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ObjectLookup {
    pub object_id: String,
    pub path: String,
    pub revision: Option<String>,
    #[serde(default)]
    pub tombstone_predecessor_revision: Option<String>,
    pub entry_type: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ObjectMutationResult {
    pub object_id: String,
    pub path: String,
    pub revision: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ObjectMutationUploadResult {
    pub object_id: String,
    pub path: String,
    pub revision: String,
    pub size_bytes: usize,
}

/// A server-side compare-and-swap or namespace collision rejected an object mutation.
/// Callers must preserve the local change and reconcile instead of retrying the
/// mutation as an unguarded path operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMutationConflict {
    operation: &'static str,
    target: String,
}

impl ObjectMutationConflict {
    /// Represent a confirmed identity or revision precondition conflict in a
    /// higher-level durable executor using the same typed handling as HTTP409.
    pub fn new(operation: &'static str, target: impl Into<String>) -> Self {
        Self {
            operation,
            target: target.into(),
        }
    }
}

impl std::fmt::Display for ObjectMutationConflict {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "409 Conflict during {} for {}",
            self.operation, self.target
        )
    }
}

impl std::error::Error for ObjectMutationConflict {}

#[derive(Debug, Serialize)]
struct SnapshotRestoreRequest {
    snapshot: String,
    from_path: String,
    to_path: String,
    recursive: bool,
    overwrite: bool,
}

#[derive(Debug, Serialize)]
struct VersionRestoreRequest {
    to_path: String,
    overwrite: bool,
}

#[derive(Debug, Serialize)]
struct MediaLabelsRequest {
    path: String,
    labels: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotRestoreResponse {
    pub snapshot_id: String,
    pub source_path: String,
    pub target_path: String,
    pub recursive: bool,
    pub restored_count: usize,
}

#[derive(Debug, Clone, Deserialize)]
struct ServerSnapshotInfo {
    id: String,
    created_at_unix: u64,
    object_count: usize,
}

/// A snapshot reference returned to client-facing consumers.
///
/// `id` is an opaque selector. When the serving route identifies its target
/// node, the selector includes that node so later snapshot requests can be
/// routed back to the owner. `snapshot_id` preserves the server-local ID for
/// diagnostics and display.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClientSnapshotInfo {
    pub id: String,
    pub snapshot_id: String,
    pub server_node_id: Option<NodeId>,
    pub created_at_unix: u64,
    pub object_count: usize,
}

impl BerryKeepClient {
    pub(crate) fn with_node_connection_priority(self, node_connection_priority: i16) -> Self {
        {
            let mut endpoints = self
                .transport_router
                .endpoints
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for endpoint in endpoints.iter_mut() {
                *endpoint = endpoint.with_node_connection_priority(node_connection_priority);
            }
        }
        self
    }

    pub(crate) fn with_target_node_hostname(self, target_node_hostname: Option<String>) -> Self {
        {
            let mut endpoints = self
                .transport_router
                .endpoints
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for endpoint in endpoints.iter_mut() {
                *endpoint = endpoint.with_target_node_hostname(target_node_hostname.clone());
            }
        }
        self
    }

    pub fn from_direct_base_url(server_base_url: impl Into<String>) -> Self {
        Self::from_direct_http_client(server_base_url, HttpClient::new())
    }

    pub fn from_direct_http_client(server_base_url: impl Into<String>, http: HttpClient) -> Self {
        Self::from_direct_http_client_with_ca_pem(server_base_url, http, None)
    }

    pub fn from_direct_http_client_with_ca_pem(
        server_base_url: impl Into<String>,
        http: HttpClient,
        server_ca_pem: Option<String>,
    ) -> Self {
        Self::from_direct_http_client_with_target_node_id_and_ca_pem(
            server_base_url,
            http,
            None,
            None,
            server_ca_pem,
        )
    }

    pub(crate) fn from_direct_http_client_with_target_node_id_and_ca_pem(
        server_base_url: impl Into<String>,
        http: HttpClient,
        target_node_id: Option<NodeId>,
        expected_server_identity: Option<ExpectedNodeServerIdentity>,
        server_ca_pem: Option<String>,
    ) -> Self {
        let server_base_url = server_base_url.into().trim_end_matches('/').to_string();
        Self {
            transport_router: ClientEndpointRouter::new(vec![ClientEndpoint::new(
                ClientTransport::DirectHttp {
                    http,
                    target_node_id,
                    session_pool: TransportSessionPool::new_direct(
                        server_base_url.clone(),
                        server_ca_pem,
                        expected_server_identity,
                    ),
                    server_base_url,
                },
                0,
            )]),
            iroh_relay_lease_budget: Arc::new(RwLock::new(IrohRelayLeaseBudget::default())),
            auth: Arc::new(RwLock::new(ClientRequestAuth::None)),
            connection_name: None,
            connection_diagnostic_impact: ClientConnectionDiagnosticImpact::UserFacing,
            upload_session_affinities: Arc::new(Mutex::new(HashMap::new())),
            gallery_map_api_routes: Arc::new(RwLock::new(GalleryMapApiRoutes::default())),
            store_index_children_view_capability: Arc::new(Mutex::new(
                StoreIndexChildrenViewCapability::default(),
            )),
        }
    }

    pub fn from_direct_quic_candidate_with_target_node_id(
        candidate: ConnectionCandidate,
        target_node_id: Option<NodeId>,
    ) -> Self {
        Self::from_direct_quic_candidate_with_rendezvous(candidate, target_node_id, None, None)
    }

    pub(crate) fn from_direct_quic_candidate_with_rendezvous(
        candidate: ConnectionCandidate,
        target_node_id: Option<NodeId>,
        rendezvous: Option<RendezvousControlClient>,
        relay_ca_pem: Option<String>,
    ) -> Self {
        Self::from_direct_quic_candidate_with_rendezvous_and_lease_budget(
            candidate,
            target_node_id,
            rendezvous,
            relay_ca_pem,
            IrohRelayLeaseBudget::default(),
        )
    }

    pub(crate) fn from_direct_quic_candidate_with_rendezvous_and_lease_budget(
        candidate: ConnectionCandidate,
        target_node_id: Option<NodeId>,
        rendezvous: Option<RendezvousControlClient>,
        relay_ca_pem: Option<String>,
        lease_budget: IrohRelayLeaseBudget,
    ) -> Self {
        let request_base_url = candidate.endpoint.trim().trim_end_matches('/').to_string();
        let route_identity = direct_quic_route_identity(&candidate);
        Self {
            transport_router: ClientEndpointRouter::new(vec![ClientEndpoint::new(
                ClientTransport::DirectQuic {
                    request_base_url,
                    target_node_id,
                    route_identity,
                    session_pool: TransportSessionPool::new_direct_quic_with_lease_budget(
                        candidate,
                        target_node_id,
                        rendezvous,
                        relay_ca_pem,
                        lease_budget.clone(),
                    ),
                },
                0,
            )]),
            iroh_relay_lease_budget: Arc::new(RwLock::new(lease_budget)),
            auth: Arc::new(RwLock::new(ClientRequestAuth::None)),
            connection_name: None,
            connection_diagnostic_impact: ClientConnectionDiagnosticImpact::UserFacing,
            upload_session_affinities: Arc::new(Mutex::new(HashMap::new())),
            gallery_map_api_routes: Arc::new(RwLock::new(GalleryMapApiRoutes::default())),
            store_index_children_view_capability: Arc::new(Mutex::new(
                StoreIndexChildrenViewCapability::default(),
            )),
        }
    }

    pub fn with_relay_transport(
        request_base_url: impl Into<String>,
        rendezvous: RendezvousControlClient,
        target_node_id: NodeId,
        source_security: RelayTunnelSourceSecurityConfig,
    ) -> Self {
        let request_base_url = request_base_url.into().trim_end_matches('/').to_string();
        let session_pool =
            TransportSessionPool::new_relay(rendezvous.clone(), target_node_id, source_security);
        Self {
            transport_router: ClientEndpointRouter::new(vec![ClientEndpoint::new(
                ClientTransport::Relay(ClientRelayTransport {
                    rendezvous,
                    request_base_url,
                    target_node_id,
                    session_pool,
                }),
                0,
            )]),
            iroh_relay_lease_budget: Arc::new(RwLock::new(IrohRelayLeaseBudget::default())),
            auth: Arc::new(RwLock::new(ClientRequestAuth::None)),
            connection_name: None,
            connection_diagnostic_impact: ClientConnectionDiagnosticImpact::UserFacing,
            upload_session_affinities: Arc::new(Mutex::new(HashMap::new())),
            gallery_map_api_routes: Arc::new(RwLock::new(GalleryMapApiRoutes::default())),
            store_index_children_view_capability: Arc::new(Mutex::new(
                StoreIndexChildrenViewCapability::default(),
            )),
        }
    }

    pub(crate) fn combine(clients: Vec<Self>) -> Result<Self> {
        Self::combine_with_iroh_relay_lease_budget(clients, IrohRelayLeaseBudget::default())
    }

    pub(crate) fn combine_with_iroh_relay_lease_budget(
        clients: Vec<Self>,
        lease_budget: IrohRelayLeaseBudget,
    ) -> Result<Self> {
        if clients.is_empty() {
            bail!("cannot combine zero client transport endpoints");
        }

        let mut combined_auth = None;
        let mut endpoints = Vec::with_capacity(clients.len());

        for (bootstrap_rank, client) in clients.into_iter().enumerate() {
            let client_auth = client.auth_snapshot();
            match (&combined_auth, &client_auth) {
                (None, auth) => combined_auth = Some(auth.clone()),
                (Some(ClientRequestAuth::None), ClientRequestAuth::None)
                | (
                    Some(ClientRequestAuth::SignedIdentity(_)),
                    ClientRequestAuth::SignedIdentity(_),
                ) => {}
                _ => bail!("cannot combine client transports with incompatible auth modes"),
            }

            let endpoint = client
                .transport_router
                .endpoints_snapshot()
                .into_iter()
                .next()
                .ok_or_else(|| anyhow!("cannot combine an empty client transport router"))?;
            endpoint
                .transport
                .set_iroh_relay_lease_budget(lease_budget.clone());
            endpoints.push(endpoint.with_bootstrap_rank(bootstrap_rank));
        }

        Ok(Self {
            transport_router: ClientEndpointRouter::new(endpoints),
            iroh_relay_lease_budget: Arc::new(RwLock::new(lease_budget)),
            auth: Arc::new(RwLock::new(
                combined_auth.unwrap_or(ClientRequestAuth::None),
            )),
            connection_name: None,
            connection_diagnostic_impact: ClientConnectionDiagnosticImpact::UserFacing,
            upload_session_affinities: Arc::new(Mutex::new(HashMap::new())),
            gallery_map_api_routes: Arc::new(RwLock::new(GalleryMapApiRoutes::default())),
            store_index_children_view_capability: Arc::new(Mutex::new(
                StoreIndexChildrenViewCapability::default(),
            )),
        })
    }

    /// Reconciles this client's route registry with a freshly constructed set of
    /// transport targets. Clones of this client retain the same router, so callers
    /// never have to replace their public client handle after discovery.
    pub(crate) fn reconcile_transport_membership(
        &self,
        refreshed: &BerryKeepClient,
    ) -> (usize, usize, usize) {
        refreshed.adopt_iroh_relay_lease_budget(self.iroh_relay_lease_budget());
        let membership = self
            .transport_router
            .reconcile(refreshed.transport_router.endpoints_snapshot());
        *self
            .auth
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = refreshed.auth_snapshot();
        self.signal_route_supervisor();
        membership
    }

    fn iroh_relay_lease_budget(&self) -> IrohRelayLeaseBudget {
        self.iroh_relay_lease_budget
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn adopt_iroh_relay_lease_budget(&self, budget: IrohRelayLeaseBudget) {
        *self
            .iroh_relay_lease_budget
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = budget.clone();
        for endpoint in self.transport_router.endpoints_snapshot() {
            endpoint
                .transport
                .set_iroh_relay_lease_budget(budget.clone());
        }
    }

    pub(crate) fn set_single_transport_route_key(&self, route_key: String) -> Result<()> {
        let mut endpoints = self
            .transport_router
            .endpoints
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let [endpoint] = endpoints.as_mut_slice() else {
            bail!("a planned transport route key requires exactly one client endpoint");
        };
        endpoint.descriptor.route_id = RouteId::new(route_key);
        Ok(())
    }

    fn auth_snapshot(&self) -> ClientRequestAuth {
        self.auth
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub(crate) fn set_transport_failure_refresh_observer(
        &self,
        observer: Option<Arc<dyn Fn() + Send + Sync + 'static>>,
    ) {
        self.transport_router
            .set_transport_failure_refresh_observer(observer);
    }

    pub(crate) fn set_relay_connection_refresh_observer(
        &self,
        observer: Option<Arc<dyn Fn(NodeId) + Send + Sync + 'static>>,
    ) {
        self.transport_router
            .set_relay_connection_refresh_observer(observer);
    }

    pub fn with_client_identity(mut self, identity: ClientIdentityMaterial) -> Self {
        self.auth = Arc::new(RwLock::new(ClientRequestAuth::SignedIdentity(identity)));
        self
    }

    pub fn with_connection_name(mut self, connection_name: impl Into<String>) -> Self {
        self.connection_name = normalize_connection_name(&connection_name.into());
        self
    }

    pub fn with_route_maintenance_policy(self, policy: ClientRouteMaintenancePolicy) -> Self {
        self.transport_router.set_route_maintenance_policy(policy);
        self
    }

    /// Sets how emitted connection diagnostics affect user-facing connection
    /// status. This is independent from the optional display/telemetry name.
    pub fn with_connection_diagnostic_impact(
        mut self,
        impact: ClientConnectionDiagnosticImpact,
    ) -> Self {
        self.connection_diagnostic_impact = impact;
        self
    }

    pub const fn connection_diagnostic_impact(&self) -> ClientConnectionDiagnosticImpact {
        self.connection_diagnostic_impact
    }

    pub fn connection_route_snapshot(&self) -> ClientConnectionRouteSnapshot {
        self.transport_router.snapshot()
    }

    /// Stable identifier for this client's shared transport router.
    ///
    /// Clones of a client keep this identifier because they share route and
    /// transport state. A rebuilt client receives a new identifier.
    pub fn connection_runtime_id(&self) -> Uuid {
        self.transport_router.runtime_id()
    }

    /// Starts a fresh timing window without changing route selection or health state.
    pub fn reset_connection_timing_measurement(&self) -> ClientConnectionRouteSnapshot {
        self.transport_router.reset_timing_measurement();
        self.connection_route_snapshot()
    }

    pub async fn refresh_connection_route_snapshot(&self) -> ClientConnectionRouteSnapshot {
        let _probe_execution = self.transport_router.route_probe_execution.lock().await;
        let candidates = self
            .transport_router
            .endpoints_snapshot()
            .into_iter()
            .enumerate()
            .map(|(claimed_index, endpoint)| {
                let timeout = background_probe_timeout(&lock_endpoint_state(&endpoint.state));
                BackgroundProbeCandidate {
                    claimed_index,
                    route_id: endpoint.descriptor.route_id.clone(),
                    endpoint,
                    timeout,
                    sampling: ClientRouteMaintenancePolicy::default().into(),
                }
            })
            .collect::<Vec<_>>();
        self.run_background_probe_candidates(candidates).await;

        self.connection_route_snapshot()
    }

    /// Reprobes only inactive routes whose health data is missing, failed, or stale.
    ///
    /// Unlike [`Self::refresh_connection_route_snapshot`], this is cheap to call from a
    /// periodic status poll because recently measured routes are skipped.
    pub async fn refresh_due_connection_route_snapshot(&self) -> ClientConnectionRouteSnapshot {
        self.transport_router
            .route_supervisor
            .refresh_due(self.clone())
            .await;
        self.connection_route_snapshot()
    }

    pub(crate) async fn run_due_route_maintenance(&self) {
        let _probe_execution = self.transport_router.route_probe_execution.lock().await;
        let candidates = self.transport_router.claim_background_probe_candidates();
        self.run_background_probe_candidates(candidates).await;
    }

    async fn run_background_probe_candidates(&self, candidates: Vec<BackgroundProbeCandidate>) {
        for candidate in &candidates {
            self.transport_router
                .log_route_candidate_scheduled(candidate.claimed_index, &candidate.endpoint);
        }
        let tasks = candidates.into_iter().map(|candidate| {
            let auth = self.auth_snapshot();
            let connection_name = self.connection_name.clone();
            async move {
                let result = probe_endpoint_background_quality(
                    &candidate.endpoint,
                    &auth,
                    connection_name.as_deref(),
                    candidate.timeout,
                    candidate.sampling,
                )
                .await;
                (candidate, result)
            }
        });

        let mut recorded_background_probe_failure = false;
        for (candidate, result) in join_all(tasks).await {
            match result {
                Ok(latency_samples_ms) => {
                    self.transport_router
                        .record_background_probe_candidate_successes(
                            &candidate,
                            &latency_samples_ms,
                        );
                }
                Err(error) => {
                    recorded_background_probe_failure |= self
                        .transport_router
                        .record_background_probe_candidate_failure(&candidate, &error.to_string());
                }
            }
        }
        if recorded_background_probe_failure {
            self.publish_background_connection_diagnostics();
        }
    }

    pub(crate) fn spawn_due_connection_route_refresh(&self) -> bool {
        self.transport_router.route_supervisor.signal(self.clone())
    }

    pub fn connection_diagnostics(&self) -> ClientConnectionDiagnostics {
        self.transport_router.diagnostics_snapshot()
    }

    fn record_request_success(
        &self,
        index: usize,
        endpoint: &ClientEndpoint,
        attempt: ClientRequestAttemptContext<'_>,
        measurement: ClientRequestSuccessMeasurement<'_>,
    ) -> ClientConnectionOperationResult {
        self.transport_router.record_request_success(
            index,
            endpoint,
            attempt,
            measurement,
            self.connection_diagnostic_impact,
        )
    }

    fn record_route_used(&self, index: usize, endpoint: &ClientEndpoint, used_at_unix_ms: u64) {
        self.transport_router
            .record_route_used(index, endpoint, used_at_unix_ms);
    }

    fn record_route_failure(&self, endpoint: &ClientEndpoint, error: &str) {
        self.transport_router
            .record_endpoint_failure(endpoint, error);
    }

    fn record_transport_failure_without_diagnostics(
        &self,
        index: usize,
        endpoint: &ClientEndpoint,
        error: &str,
    ) {
        self.transport_router
            .record_transport_failure_without_diagnostics(index, endpoint, error);
    }

    fn record_transport_success_without_diagnostics(
        &self,
        index: usize,
        endpoint: &ClientEndpoint,
        route_latency_ms: f64,
        response_bytes: usize,
    ) {
        self.transport_router
            .record_transport_success_without_diagnostics(
                index,
                endpoint,
                route_latency_ms,
                response_bytes,
            );
    }

    fn record_request_failure(
        &self,
        index: usize,
        endpoint: &ClientEndpoint,
        attempt: ClientRequestAttemptContext<'_>,
        error: &str,
    ) -> ClientConnectionOperationResult {
        self.transport_router.record_request_failure(
            index,
            endpoint,
            attempt,
            error,
            self.connection_diagnostic_impact,
        )
    }

    fn record_request_failure_with_status(
        &self,
        index: usize,
        endpoint: &ClientEndpoint,
        attempt: ClientRequestAttemptContext<'_>,
        error: &str,
        status: Option<StatusCode>,
    ) -> ClientConnectionOperationResult {
        self.transport_router.record_request_failure_with_status(
            index,
            endpoint,
            attempt,
            error,
            status,
            self.connection_diagnostic_impact,
        )
    }

    fn publish_connection_diagnostics(
        &self,
        completed_operation: Option<ClientConnectionOperationResult>,
    ) {
        self.publish_connection_diagnostics_with_impact(
            self.connection_diagnostic_impact,
            completed_operation,
        );
    }

    fn publish_background_connection_diagnostics(&self) {
        self.publish_connection_diagnostics_with_impact(
            ClientConnectionDiagnosticImpact::BackgroundMaintenance,
            None,
        );
    }

    fn publish_connection_diagnostics_with_impact(
        &self,
        impact: ClientConnectionDiagnosticImpact,
        completed_operation: Option<ClientConnectionOperationResult>,
    ) {
        let observer = connection_diagnostics_observer()
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let Some(observer) = observer else {
            return;
        };
        observer(ClientConnectionDiagnosticsEvent {
            connection_name: self.connection_name.clone(),
            impact,
            completed_operation,
            diagnostics: self.connection_diagnostics(),
        });
    }

    pub fn uses_relay_transport(&self) -> bool {
        self.transport_router
            .current_endpoint()
            .map(|endpoint| matches!(endpoint.transport, ClientTransport::Relay(_)))
            .unwrap_or(false)
    }

    pub fn relay_target_node_id(&self) -> Option<NodeId> {
        self.transport_router
            .current_endpoint()
            .and_then(|endpoint| endpoint.transport.relay_target_node_id())
    }

    pub fn target_node_ids(&self) -> Vec<NodeId> {
        let mut node_ids = self
            .connection_diagnostics()
            .endpoints
            .into_iter()
            .filter_map(|endpoint| endpoint.target_node_id)
            .collect::<Vec<_>>();
        node_ids.sort_unstable();
        node_ids.dedup();
        node_ids
    }

    pub fn direct_server_base_url(&self) -> Option<String> {
        self.transport_router
            .current_endpoint()
            .and_then(|endpoint| {
                endpoint
                    .transport
                    .direct_server_base_url()
                    .map(ToString::to_string)
            })
    }

    pub fn rendezvous_client(&self) -> Option<RendezvousControlClient> {
        self.transport_router
            .current_endpoint()
            .and_then(|endpoint| endpoint.transport.rendezvous_client())
    }

    pub fn transport_session_pool_snapshot(&self) -> TransportSessionPoolSnapshot {
        self.transport_router
            .current_endpoint()
            .map(|endpoint| endpoint.transport.session_pool_snapshot())
            .unwrap_or_default()
    }

    fn server_base_url(&self) -> String {
        self.transport_router
            .current_endpoint()
            .map(|endpoint| endpoint.transport.request_base_url().to_string())
            .expect("berrykeep client must contain at least one transport endpoint")
    }

    fn signal_route_supervisor(&self) {
        self.transport_router.route_supervisor.signal(self.clone());
    }

    fn route_ids_for_upload_session(&self, upload_id: &str) -> Vec<RouteId> {
        let affinity = {
            let affinities = lock_route_affinities(&self.upload_session_affinities);
            affinities.get(upload_id).cloned()
        };
        self.route_ids_for_affinity(affinity.as_ref())
    }

    fn route_ids_for_affinity(&self, affinity: Option<&NodeRouteAffinity>) -> Vec<RouteId> {
        let ranked = self.transport_router.foreground_route_ids();
        let Some(affinity) = affinity else {
            return ranked;
        };

        let mut matching = ranked
            .iter()
            .filter(|route_id| {
                self.transport_router
                    .endpoint_by_id(route_id)
                    .map(|(_, endpoint)| endpoint)
                    .is_some_and(|endpoint| affinity.matches_endpoint(&endpoint))
            })
            .cloned()
            .collect::<Vec<_>>();

        if let Some(preferred_route_id) = affinity.preferred_route_id.as_ref()
            && let Some(position) = matching
                .iter()
                .position(|route_id| route_id == preferred_route_id)
        {
            let preferred = matching.remove(position);
            matching.insert(0, preferred);
        }

        if matching.is_empty() {
            ranked
        } else {
            matching
        }
    }

    fn route_ids_for_target_node(&self, target_node_id: NodeId) -> Result<Vec<RouteId>> {
        let matching = self
            .transport_router
            .foreground_route_ids()
            .into_iter()
            .filter(|route_id| {
                self.transport_router
                    .endpoint_by_id(route_id)
                    .map(|(_, endpoint)| endpoint)
                    .is_some_and(|endpoint| {
                        endpoint.transport.target_node_id() == Some(target_node_id)
                    })
            })
            .collect::<Vec<_>>();
        if matching.is_empty() {
            bail!("no client transport route targets snapshot owner node {target_node_id}");
        }
        Ok(matching)
    }

    fn route_ids_for_web_service_node(&self, target_node_id: NodeId) -> Result<Vec<RouteId>> {
        if let Ok(routes) = self.route_ids_for_target_node(target_node_id) {
            return Ok(routes);
        }
        // Older direct-only bootstrap inputs did not carry their target node id.
        // A single unbound route is still unambiguous after the authenticated
        // service listing returned the node id. Never guess between multiple
        // anonymous routes.
        let unbound = self
            .transport_router
            .foreground_route_ids()
            .into_iter()
            .filter(|route_id| {
                self.transport_router
                    .endpoint_by_id(route_id)
                    .map(|(_, endpoint)| endpoint.transport.target_node_id().is_none())
                    .unwrap_or(false)
            })
            .collect::<Vec<_>>();
        if unbound.len() == 1 {
            Ok(unbound)
        } else {
            bail!("no unambiguous client route targets web service node {target_node_id}")
        }
    }

    fn upload_session_affinity(&self, upload_id: &str) -> Option<NodeRouteAffinity> {
        let affinities = lock_route_affinities(&self.upload_session_affinities);
        affinities.get(upload_id).cloned()
    }

    fn remember_upload_session_affinity(&self, upload_id: &str, affinity: NodeRouteAffinity) {
        let mut affinities = lock_route_affinities(&self.upload_session_affinities);
        affinities.insert(upload_id.to_string(), affinity);
    }

    fn clear_upload_session_affinity(&self, upload_id: &str) {
        let mut affinities = lock_route_affinities(&self.upload_session_affinities);
        affinities.remove(upload_id);
    }

    async fn execute_buffered_request_on_routes(
        &self,
        method: Method,
        url: Url,
        headers: Vec<RelayHttpHeader>,
        body: Option<Vec<u8>>,
        route_ids: &[RouteId],
    ) -> Result<RoutedBufferedTransportResponse> {
        self.execute_buffered_request_on_routes_with_route_diagnostics_tracking(
            method,
            url,
            headers,
            body,
            route_ids,
            RouteDiagnosticsTracking::Enabled,
        )
        .await
    }

    async fn execute_buffered_request_on_routes_without_route_diagnostics_tracking(
        &self,
        method: Method,
        url: Url,
        headers: Vec<RelayHttpHeader>,
        body: Option<Vec<u8>>,
        route_ids: &[RouteId],
    ) -> Result<RoutedBufferedTransportResponse> {
        self.execute_buffered_request_on_routes_with_route_diagnostics_tracking(
            method,
            url,
            headers,
            body,
            route_ids,
            RouteDiagnosticsTracking::Disabled,
        )
        .await
    }

    async fn execute_buffered_request_on_routes_with_route_diagnostics_tracking(
        &self,
        method: Method,
        url: Url,
        mut headers: Vec<RelayHttpHeader>,
        body: Option<Vec<u8>>,
        route_ids: &[RouteId],
        route_diagnostics_tracking: RouteDiagnosticsTracking,
    ) -> Result<RoutedBufferedTransportResponse> {
        ensure_operation_id_header(&method, &mut headers);
        let request_timeout = buffered_request_timeout(&url);

        let auth = self.auth_snapshot();

        let mut execution = if route_diagnostics_tracking.is_enabled() {
            ForegroundRequestExecutor::new(self, route_ids.to_vec())
        } else {
            ForegroundRequestExecutor::new_without_route_diagnostics_tracking(
                self,
                route_ids.to_vec(),
            )
        };
        while let Some((index, endpoint)) = execution.next() {
            let endpoint_context = endpoint_context(index, &endpoint);
            let endpoint_url = endpoint
                .rewrite_url(&url)
                .with_context(|| format!("failed to rewrite {} {}", method, url));
            let endpoint_url = match endpoint_url {
                Ok(endpoint_url) => endpoint_url,
                Err(error) => {
                    let error = error.context(endpoint_context);
                    execution.record_preflight_failure(&endpoint, error);
                    continue;
                }
            };
            let attempt_headers = request_headers_for_attempt(
                &auth,
                &method,
                &url,
                self.connection_name.as_deref(),
                &headers,
            )?;
            let session_pool_before = endpoint.transport.session_pool_snapshot();
            let started_at = std::time::Instant::now();
            let started_unix_ms = unix_ts_ms();
            execution.record_route_used(index, &endpoint, started_unix_ms);
            match execute_buffered_request_for_transport(
                &endpoint.transport,
                &auth,
                TransportRequestOptions::new(self.connection_name.as_deref(), request_timeout),
                &method,
                &endpoint_url,
                &attempt_headers,
                body.as_deref().unwrap_or_default(),
            )
            .await
            {
                Ok(response)
                    if RequestExecutor::classify_http_status(is_retryable_transport_status(
                        response.status,
                    )) == AttemptDisposition::RetryNextRoute =>
                {
                    if !route_diagnostics_tracking.is_enabled() {
                        return Ok(RoutedBufferedTransportResponse {
                            route_affinity: NodeRouteAffinity::from_endpoint(&endpoint),
                            endpoint_context,
                            response,
                        });
                    }
                    execution.record_retryable_status(
                        index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &method,
                            url: &endpoint_url,
                            timeout: request_timeout,
                            started_unix_ms,
                            session_pool_before,
                        },
                        response.status,
                        anyhow!(
                            "retryable transport response {} ({endpoint_context})",
                            response.status,
                        ),
                    );
                }
                Ok(response) => {
                    execution.record_success(
                        index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &method,
                            url: &endpoint_url,
                            timeout: request_timeout,
                            started_unix_ms,
                            session_pool_before,
                        },
                        ClientRequestSuccessMeasurement {
                            total_duration_ms: started_at.elapsed().as_secs_f64() * 1000.0,
                            request_bytes: body.as_deref().unwrap_or_default().len(),
                            response_bytes: response.body.len(),
                            status: response.status,
                            response_headers: &response.headers,
                            response_body_complete: true,
                        },
                    );
                    return Ok(RoutedBufferedTransportResponse {
                        route_affinity: NodeRouteAffinity::from_endpoint(&endpoint),
                        endpoint_context,
                        response,
                    });
                }
                Err(error) => {
                    let error = error.context(endpoint_context);
                    let disposition = execution.record_transport_failure(
                        index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &method,
                            url: &endpoint_url,
                            timeout: request_timeout,
                            started_unix_ms,
                            session_pool_before,
                        },
                        error,
                        true,
                    );
                    if disposition == AttemptDisposition::Stop {
                        break;
                    }
                }
            }
        }

        execution.finish(|| {
            anyhow!(
                "no client transport endpoints are available for {} {}",
                method,
                url
            )
        })
    }

    async fn execute_upload_session_chunk_on_routes(
        &self,
        upload_id: &str,
        index: usize,
        url: Url,
        payload: Vec<u8>,
        route_ids: &[RouteId],
    ) -> Result<RoutedBufferedTransportResponse> {
        let mut operation_headers = Vec::new();
        ensure_operation_id_header(&Method::PUT, &mut operation_headers);
        let request_timeout = buffered_request_timeout(&url);
        let auth = self.auth_snapshot();
        if matches!(&auth, ClientRequestAuth::None) {
            return self
                .execute_buffered_request_on_routes(
                    Method::PUT,
                    url,
                    operation_headers,
                    Some(payload),
                    route_ids,
                )
                .await;
        }

        let mut execution = ForegroundRequestExecutor::new(self, route_ids.to_vec());
        while let Some((route_index, endpoint)) = execution.next() {
            let endpoint_url = endpoint
                .rewrite_url(&url)
                .with_context(|| format!("failed to rewrite streamed PUT {}", url));
            let endpoint_url = match endpoint_url {
                Ok(endpoint_url) => endpoint_url,
                Err(error) => {
                    execution.record_preflight_failure(&endpoint, error);
                    continue;
                }
            };
            let attempt_headers = request_headers_for_attempt(
                &auth,
                &Method::PUT,
                &url,
                self.connection_name.as_deref(),
                &operation_headers,
            )?;
            let session_pool_before = endpoint.transport.session_pool_snapshot();
            let started_at = std::time::Instant::now();
            let started_unix_ms = unix_ts_ms();
            self.record_route_used(route_index, &endpoint, started_unix_ms);
            match execute_streaming_object_write_request_for_transport(
                &endpoint.transport,
                &auth,
                TransportRequestOptions::new(self.connection_name.as_deref(), request_timeout),
                &Method::PUT,
                &endpoint_url,
                &attempt_headers,
                &payload,
            )
            .await
            {
                Ok(candidate_response)
                    if RequestExecutor::classify_http_status(is_retryable_transport_status(
                        candidate_response.status,
                    )) == AttemptDisposition::RetryNextRoute =>
                {
                    execution.record_retryable_status(
                        route_index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &Method::PUT,
                            url: &endpoint_url,
                            timeout: streaming_object_write_timeout_for_transport(
                                &endpoint.transport,
                                &auth,
                                request_timeout,
                            ),
                            started_unix_ms,
                            session_pool_before,
                        },
                        candidate_response.status,
                        anyhow!(
                            "retryable transport response {} from {}",
                            candidate_response.status,
                            endpoint.descriptor.locator
                        ),
                    );
                }
                Ok(candidate_response) => {
                    execution.record_success(
                        route_index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &Method::PUT,
                            url: &endpoint_url,
                            timeout: streaming_object_write_timeout_for_transport(
                                &endpoint.transport,
                                &auth,
                                request_timeout,
                            ),
                            started_unix_ms,
                            session_pool_before,
                        },
                        ClientRequestSuccessMeasurement {
                            total_duration_ms: started_at.elapsed().as_secs_f64() * 1000.0,
                            request_bytes: payload.len(),
                            response_bytes: candidate_response.body.len(),
                            status: candidate_response.status,
                            response_headers: &candidate_response.headers,
                            response_body_complete: true,
                        },
                    );
                    return Ok(RoutedBufferedTransportResponse {
                        route_affinity: NodeRouteAffinity::from_endpoint(&endpoint),
                        endpoint_context: endpoint_context(route_index, &endpoint),
                        response: candidate_response,
                    });
                }
                Err(error) => {
                    let disposition = execution.record_transport_failure(
                        route_index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &Method::PUT,
                            url: &endpoint_url,
                            timeout: streaming_object_write_timeout_for_transport(
                                &endpoint.transport,
                                &auth,
                                request_timeout,
                            ),
                            started_unix_ms,
                            session_pool_before,
                        },
                        error,
                        true,
                    );
                    if disposition == AttemptDisposition::Stop {
                        break;
                    }
                }
            }
        }

        execution.finish(|| {
            anyhow!(
                "no client transport endpoints accepted streamed upload for session={} index={}",
                upload_id,
                index
            )
        })
    }

    async fn execute_buffered_request(
        &self,
        method: Method,
        url: Url,
        headers: Vec<RelayHttpHeader>,
        body: Option<Vec<u8>>,
    ) -> Result<BufferedTransportResponse> {
        let routed = self
            .execute_buffered_request_with_route(method, url, headers, body)
            .await?;
        Ok(routed.response)
    }

    async fn execute_buffered_request_with_route(
        &self,
        method: Method,
        url: Url,
        headers: Vec<RelayHttpHeader>,
        body: Option<Vec<u8>>,
    ) -> Result<RoutedBufferedTransportResponse> {
        self.execute_buffered_request_with_route_diagnostics_tracking(
            method,
            url,
            headers,
            body,
            RouteDiagnosticsTracking::Enabled,
        )
        .await
    }

    async fn execute_buffered_request_with_route_diagnostics_tracking(
        &self,
        method: Method,
        mut url: Url,
        headers: Vec<RelayHttpHeader>,
        body: Option<Vec<u8>>,
        route_diagnostics_tracking: RouteDiagnosticsTracking,
    ) -> Result<RoutedBufferedTransportResponse> {
        let snapshot_owner_node_id = normalize_client_snapshot_selector_in_url(&mut url)?;
        let route_ids = match snapshot_owner_node_id {
            Some(node_id) => self.route_ids_for_target_node(node_id)?,
            None => self.transport_router.foreground_route_ids(),
        };
        if route_diagnostics_tracking.is_enabled() {
            self.execute_buffered_request_on_routes(method, url, headers, body, &route_ids)
                .await
        } else {
            self.execute_buffered_request_on_routes_without_route_diagnostics_tracking(
                method, url, headers, body, &route_ids,
            )
            .await
        }
    }

    pub async fn put(&self, key: impl Into<String>, data: Bytes) -> Result<StorageObjectMeta> {
        self.put_with_expected_revision(key, data, None).await
    }

    pub async fn put_with_expected_revision(
        &self,
        key: impl Into<String>,
        data: Bytes,
        expected_revision: Option<&str>,
    ) -> Result<StorageObjectMeta> {
        let key = key.into();
        let size_bytes = data.len();
        let mutation = self
            .put_with_expected_revision_result(key.clone(), data, expected_revision)
            .await?;
        Ok(StorageObjectMeta {
            key,
            size_bytes,
            object_id: mutation.map(|mutation| mutation.object_id),
        })
    }

    pub async fn put_with_expected_revision_result(
        &self,
        key: impl Into<String>,
        data: Bytes,
        expected_revision: Option<&str>,
    ) -> Result<Option<ObjectMutationUploadResult>> {
        let key = key.into();
        let size_bytes = data.len();
        let mut url = self.store_key_url(&key)?;
        append_optional_query(&mut url, "expected_revision", expected_revision);

        let response = self
            .execute_buffered_request(Method::PUT, url, Vec::new(), Some(data.to_vec()))
            .await
            .with_context(|| format!("failed to PUT object key={key}"))?;
        if response.status == StatusCode::CONFLICT {
            return Err(ObjectMutationConflict::new("PUT", format!("path={key}")).into());
        }
        if !response.status.is_success() {
            bail!("server rejected PUT for key={key}: {}", response.status);
        }

        let mutation = if response.body.is_empty() {
            None
        } else {
            let mutation = serde_json::from_slice::<ObjectMutationResult>(&response.body)
                .context("failed to parse PUT object identity response")?;
            if mutation.path != key || mutation.revision.trim().is_empty() {
                bail!("server returned an inconsistent PUT object identity response");
            }
            Some(ObjectMutationUploadResult {
                object_id: mutation.object_id,
                path: mutation.path,
                revision: mutation.revision,
                size_bytes,
            })
        };
        Ok(mutation)
    }

    pub async fn lookup_object_by_id(
        &self,
        object_id: impl AsRef<str>,
    ) -> Result<Option<ObjectLookup>> {
        let object_id = object_id.as_ref();
        let url = self.object_url(object_id)?;
        let response = self
            .execute_buffered_request(Method::GET, url, Vec::new(), None)
            .await
            .with_context(|| format!("failed to look up object_id={object_id}"))?;
        match response.status {
            StatusCode::OK => serde_json::from_slice::<ObjectLookup>(&response.body)
                .map(Some)
                .context("failed to parse object identity lookup response"),
            StatusCode::NOT_FOUND => Ok(None),
            status => Err(anyhow!(
                "object identity lookup failed for {object_id}: {status}"
            )),
        }
    }

    pub async fn put_by_object_id(
        &self,
        object_id: impl AsRef<str>,
        data: Bytes,
        expected_revision: Option<&str>,
    ) -> Result<StorageObjectMeta> {
        let mutation = self
            .put_by_object_id_with_result(object_id, data, expected_revision)
            .await?;
        Ok(StorageObjectMeta {
            key: mutation.path,
            size_bytes: mutation.size_bytes,
            object_id: Some(mutation.object_id),
        })
    }

    pub async fn put_by_object_id_with_result(
        &self,
        object_id: impl AsRef<str>,
        data: Bytes,
        expected_revision: Option<&str>,
    ) -> Result<ObjectMutationUploadResult> {
        let object_id = object_id.as_ref();
        let size_bytes = data.len();
        let mut url = self.object_url(object_id)?;
        append_optional_query(&mut url, "expected_revision", expected_revision);
        let response = self
            .execute_buffered_request(Method::PUT, url, Vec::new(), Some(data.to_vec()))
            .await
            .with_context(|| format!("failed to PUT object_id={object_id}"))?;
        if response.status == StatusCode::CONFLICT {
            return Err(
                ObjectMutationConflict::new("PUT", format!("object_id={object_id}")).into(),
            );
        }
        if !response.status.is_success() {
            bail!(
                "server rejected PUT for object_id={object_id}: {}",
                response.status
            );
        }
        let mutation = serde_json::from_slice::<ObjectMutationResult>(&response.body)
            .context("failed to parse object-id PUT response")?;
        if mutation.object_id != object_id || mutation.revision.trim().is_empty() {
            bail!("server returned an inconsistent object-id PUT response");
        }
        Ok(ObjectMutationUploadResult {
            object_id: mutation.object_id,
            path: mutation.path,
            revision: mutation.revision,
            size_bytes,
        })
    }

    pub async fn rename_object_by_id(
        &self,
        object_id: impl AsRef<str>,
        to_path: impl Into<String>,
        overwrite: bool,
        expected_revision: Option<&str>,
    ) -> Result<()> {
        self.rename_object_by_id_with_result(object_id, to_path, overwrite, expected_revision)
            .await
            .map(|_| ())
    }

    pub async fn rename_object_by_id_with_result(
        &self,
        object_id: impl AsRef<str>,
        to_path: impl Into<String>,
        overwrite: bool,
        expected_revision: Option<&str>,
    ) -> Result<ObjectMutationResult> {
        let object_id = object_id.as_ref();
        let to_path = to_path.into();
        let payload = serde_json::to_vec(&ObjectRenameRequest {
            to_path: to_path.clone(),
            overwrite,
            expected_revision: expected_revision.map(str::to_string),
        })
        .context("failed to encode object-id rename request")?;
        let response = self
            .execute_buffered_request(
                Method::POST,
                self.object_rename_url(object_id)?,
                vec![json_content_type_header()],
                Some(payload),
            )
            .await
            .with_context(|| format!("failed to rename object_id={object_id} to {to_path}"))?;
        match response.status {
            StatusCode::OK => {
                let mutation = serde_json::from_slice::<ObjectMutationResult>(&response.body)
                    .context("failed to parse object-id rename response")?;
                if mutation.object_id != object_id || mutation.revision.trim().is_empty() {
                    bail!("server returned an inconsistent object-id rename response");
                }
                Ok(mutation)
            }
            // Older servers returned 204. Resolve the identity immediately so
            // callers never mark a locally renamed object in sync with the
            // predecessor revision that was just consumed by the rename CAS.
            StatusCode::NO_CONTENT => {
                let resolved = self
                    .lookup_object_by_id(object_id)
                    .await?
                    .ok_or_else(|| anyhow!("renamed object identity not found: {object_id}"))?;
                let revision = resolved
                    .revision
                    .filter(|revision| !revision.trim().is_empty())
                    .ok_or_else(|| {
                        anyhow!("renamed object has no concrete revision: {object_id}")
                    })?;
                Ok(ObjectMutationResult {
                    object_id: resolved.object_id,
                    path: resolved.path,
                    revision,
                })
            }
            StatusCode::NOT_FOUND => bail!("object identity not found: {object_id}"),
            StatusCode::CONFLICT => Err(ObjectMutationConflict::new(
                "rename",
                format!("object_id={object_id} target={to_path}"),
            )
            .into()),
            status => Err(anyhow!("rename failed for object_id={object_id}: {status}")),
        }
    }

    pub async fn delete_object_by_id(
        &self,
        object_id: impl AsRef<str>,
        expected_revision: Option<&str>,
    ) -> Result<()> {
        self.delete_object_by_id_with_recursive(object_id, expected_revision, false)
            .await
    }

    pub async fn delete_object_by_id_with_recursive(
        &self,
        object_id: impl AsRef<str>,
        expected_revision: Option<&str>,
        recursive: bool,
    ) -> Result<()> {
        let object_id = object_id.as_ref();
        let mut url = self.object_url(object_id)?;
        append_optional_query(&mut url, "expected_revision", expected_revision);
        if recursive {
            url.query_pairs_mut().append_pair("recursive", "true");
        }
        let response = self
            .execute_buffered_request(Method::DELETE, url, Vec::new(), None)
            .await
            .with_context(|| format!("failed to delete object_id={object_id}"))?;
        match response.status {
            StatusCode::CREATED | StatusCode::NO_CONTENT => Ok(()),
            StatusCode::NOT_FOUND => bail!("object identity not found: {object_id}"),
            StatusCode::CONFLICT => {
                Err(ObjectMutationConflict::new("delete", format!("object_id={object_id}")).into())
            }
            status => Err(anyhow!("delete failed for object_id={object_id}: {status}")),
        }
    }

    pub async fn get(&self, key: impl AsRef<str>) -> Result<Bytes> {
        self.get_with_selector(key, None, None).await
    }

    pub async fn get_with_selector(
        &self,
        key: impl AsRef<str>,
        snapshot: Option<&str>,
        version: Option<&str>,
    ) -> Result<Bytes> {
        let key = key.as_ref();
        let mut url = self.store_key_url(key)?;
        append_optional_query(&mut url, "snapshot", snapshot);
        append_optional_query(&mut url, "version", version);

        let routed = self
            .execute_buffered_request_with_route(Method::GET, url, Vec::new(), None)
            .await
            .map_err(|error| anyhow!("failed to GET object key={key}: {error:#}"))?;
        let endpoint_context = routed.endpoint_context;
        let response = routed.response;
        if !response.status.is_success() {
            bail!(
                "object not found or inaccessible key={key}: {} ({endpoint_context})",
                response.status,
            );
        }
        Ok(response.body)
    }

    pub async fn get_history_source_version(
        &self,
        key: impl AsRef<str>,
        source_object_id: &str,
        version: &str,
    ) -> Result<Bytes> {
        let key = key.as_ref();
        let source_object_id = source_object_id.trim();
        let version = version.trim();
        if source_object_id.is_empty() || version.is_empty() {
            bail!("history source object id and version must not be empty");
        }
        let mut url = self.store_key_url(key)?;
        append_optional_query(&mut url, "object_id", Some(source_object_id));
        append_optional_query(&mut url, "version", Some(version));

        let routed = self
            .execute_buffered_request_with_route(Method::GET, url, Vec::new(), None)
            .await
            .map_err(|error| anyhow!("failed to GET historical object key={key}: {error:#}"))?;
        let endpoint_context = routed.endpoint_context;
        let response = routed.response;
        if !response.status.is_success() {
            bail!(
                "historical object not found or inaccessible key={key}: {} ({endpoint_context})",
                response.status,
            );
        }
        Ok(response.body)
    }

    pub async fn rename_path(
        &self,
        from_path: impl Into<String>,
        to_path: impl Into<String>,
        overwrite: bool,
    ) -> Result<()> {
        self.rename_path_with_expected_revision(from_path, to_path, overwrite, None)
            .await
    }

    pub async fn rename_path_with_expected_revision(
        &self,
        from_path: impl Into<String>,
        to_path: impl Into<String>,
        overwrite: bool,
        expected_revision: Option<&str>,
    ) -> Result<()> {
        let from_path = from_path.into();
        let to_path = to_path.into();
        let url = self.store_rename_url()?;
        let payload = serde_json::to_vec(&PathMutationRequest {
            from_path: from_path.clone(),
            to_path: to_path.clone(),
            overwrite,
            expected_revision: expected_revision.map(str::to_string),
            object_id: None,
        })
        .context("failed to encode rename request")?;

        let response = self
            .execute_buffered_request(
                Method::POST,
                url,
                vec![json_content_type_header()],
                Some(payload),
            )
            .await
            .with_context(|| format!("failed to rename {from_path} -> {to_path}"))?;

        match response.status {
            StatusCode::NO_CONTENT => Ok(()),
            StatusCode::NOT_FOUND => bail!("rename source path not found: {from_path}"),
            StatusCode::CONFLICT => bail!("rename target path already exists: {to_path}"),
            status => Err(anyhow!(
                "rename failed for {from_path} -> {to_path}: {status}"
            )),
        }
    }

    pub async fn copy_path(
        &self,
        from_path: impl Into<String>,
        to_path: impl Into<String>,
        overwrite: bool,
    ) -> Result<()> {
        let from_path = from_path.into();
        let to_path = to_path.into();
        let url = self.store_copy_url()?;
        let payload = serde_json::to_vec(&PathMutationRequest {
            from_path: from_path.clone(),
            to_path: to_path.clone(),
            overwrite,
            expected_revision: None,
            object_id: None,
        })
        .context("failed to encode copy request")?;

        let response = self
            .execute_buffered_request(
                Method::POST,
                url,
                vec![json_content_type_header()],
                Some(payload),
            )
            .await
            .with_context(|| format!("failed to copy {from_path} -> {to_path}"))?;

        match response.status {
            StatusCode::NO_CONTENT => Ok(()),
            StatusCode::NOT_FOUND => bail!("copy source path not found: {from_path}"),
            StatusCode::CONFLICT => bail!("copy target path already exists: {to_path}"),
            status => Err(anyhow!(
                "copy failed for {from_path} -> {to_path}: {status}"
            )),
        }
    }

    pub async fn restore_path_from_snapshot(
        &self,
        snapshot: impl Into<String>,
        from_path: impl Into<String>,
        to_path: impl Into<String>,
        recursive: bool,
        overwrite: bool,
    ) -> Result<SnapshotRestoreResponse> {
        let snapshot = snapshot.into();
        let snapshot_selector = parse_client_snapshot_selector(&snapshot)?;
        let from_path = from_path.into();
        let to_path = to_path.into();
        let url = self.store_restore_url()?;
        let payload = serde_json::to_vec(&SnapshotRestoreRequest {
            snapshot: snapshot_selector.snapshot_id.to_string(),
            from_path: from_path.clone(),
            to_path: to_path.clone(),
            recursive,
            overwrite,
        })
        .context("failed to encode snapshot restore request")?;

        let route_ids = match snapshot_selector.owner_node_id {
            Some(node_id) => self.route_ids_for_target_node(node_id)?,
            None => self.transport_router.foreground_route_ids(),
        };
        let response = self
            .execute_buffered_request_on_routes(
                Method::POST,
                url,
                vec![json_content_type_header()],
                Some(payload),
                &route_ids,
            )
            .await
            .with_context(|| {
                format!(
                    "failed to restore snapshot={} path {} -> {}",
                    snapshot, from_path, to_path
                )
            })?;

        match response.response.status {
            StatusCode::OK => {
                serde_json::from_slice::<SnapshotRestoreResponse>(&response.response.body)
                    .context("failed to parse snapshot restore response")
            }
            StatusCode::NOT_FOUND => {
                bail!("snapshot restore source path not found in snapshot={snapshot}: {from_path}")
            }
            StatusCode::CONFLICT => {
                bail!("snapshot restore target path already exists: {to_path}")
            }
            status => Err(anyhow!(
                "snapshot restore failed for {from_path} -> {to_path}: {status}"
            )),
        }
    }

    pub async fn delete_path(&self, key: impl AsRef<str>) -> Result<()> {
        self.delete_path_with_expected_revision(key, None).await
    }

    pub async fn delete_path_with_expected_revision(
        &self,
        key: impl AsRef<str>,
        expected_revision: Option<&str>,
    ) -> Result<()> {
        let key = key.as_ref();
        let mut url = self.store_delete_url()?;
        url.query_pairs_mut().append_pair("key", key);
        append_optional_query(&mut url, "expected_revision", expected_revision);
        if key.ends_with('/') {
            url.query_pairs_mut().append_pair("recursive", "true");
        }

        let response = self
            .execute_buffered_request(Method::POST, url, Vec::new(), None)
            .await
            .with_context(|| format!("failed to delete path {key}"))?;

        match response.status {
            StatusCode::CREATED | StatusCode::NO_CONTENT => Ok(()),
            status => Err(anyhow!("delete failed for {key}: {status}")),
        }
    }

    pub async fn list_versions(&self, key: impl AsRef<str>) -> Result<Option<VersionGraphSummary>> {
        let key = key.as_ref();
        let url = self.store_versions_url(key)?;

        let response = self
            .execute_buffered_request(Method::GET, url, Vec::new(), None)
            .await
            .with_context(|| format!("failed to request /versions/{key}"))?;

        match response.status {
            StatusCode::OK => serde_json::from_slice::<VersionGraphSummary>(&response.body)
                .map(Some)
                .context("failed to parse /versions response"),
            StatusCode::NOT_FOUND => Ok(None),
            status => Err(anyhow!("versions lookup failed for {key}: {status}")),
        }
    }

    pub async fn list_snapshots(&self) -> Result<Vec<ClientSnapshotInfo>> {
        let url = self.relative_url("/snapshots")?;
        let routed = self
            .execute_buffered_request_with_route(Method::GET, url, Vec::new(), None)
            .await
            .context("failed to request /snapshots")?;
        if !routed.response.status.is_success() {
            bail!(
                "/snapshots returned non-success status: {}",
                routed.response.status
            );
        }

        let snapshots = serde_json::from_slice::<Vec<ServerSnapshotInfo>>(&routed.response.body)
            .context("failed to parse /snapshots response")?;
        let server_node_id = routed.route_affinity.target_node_id;
        Ok(snapshots
            .into_iter()
            .map(|snapshot| ClientSnapshotInfo {
                id: server_node_id
                    .map(|node_id| client_snapshot_selector(node_id, &snapshot.id))
                    .unwrap_or_else(|| snapshot.id.clone()),
                snapshot_id: snapshot.id,
                server_node_id,
                created_at_unix: snapshot.created_at_unix,
                object_count: snapshot.object_count,
            })
            .collect())
    }

    pub async fn restore_version_path(
        &self,
        key: impl Into<String>,
        version_id: impl Into<String>,
        to_path: impl Into<String>,
        overwrite: bool,
    ) -> Result<()> {
        let key = key.into();
        let version_id = version_id.into();
        let to_path = to_path.into();
        let url = self.store_version_restore_url(&key, &version_id)?;
        let payload = serde_json::to_vec(&VersionRestoreRequest {
            to_path: to_path.clone(),
            overwrite,
        })
        .context("failed to encode version restore request")?;

        let response = self
            .execute_buffered_request(
                Method::POST,
                url,
                vec![json_content_type_header()],
                Some(payload),
            )
            .await
            .with_context(|| {
                format!(
                    "failed to restore version {} for {} -> {}",
                    version_id, key, to_path
                )
            })?;

        match response.status {
            StatusCode::NO_CONTENT => Ok(()),
            StatusCode::NOT_FOUND => bail!(
                "version restore source not found for {}@{}",
                key,
                version_id
            ),
            StatusCode::CONFLICT => {
                bail!("version restore target path already exists: {to_path}")
            }
            status => Err(anyhow!(
                "version restore failed for {}@{} -> {}: {status}",
                key,
                version_id,
                to_path
            )),
        }
    }

    pub fn list_versions_blocking(
        &self,
        key: impl AsRef<str>,
    ) -> Result<Option<VersionGraphSummary>> {
        let key = key.as_ref().to_string();
        let runtime = blocking_runtime()?;
        runtime.block_on(self.list_versions(key))
    }

    pub async fn store_index(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
    ) -> Result<StoreIndexResponse> {
        self.store_index_with_options(prefix, depth, snapshot, StoreIndexRequestOptions::default())
            .await
    }

    pub async fn store_index_with_view(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
        view: Option<StoreIndexView>,
    ) -> Result<StoreIndexResponse> {
        self.store_index_with_options(
            prefix,
            depth,
            snapshot,
            StoreIndexRequestOptions {
                view,
                ..StoreIndexRequestOptions::default()
            },
        )
        .await
    }

    pub async fn store_index_with_options(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
        options: StoreIndexRequestOptions,
    ) -> Result<StoreIndexResponse> {
        let can_fallback_to_tree = options.view == Some(StoreIndexView::Children)
            && options.cursor.is_none()
            && options.page_size.is_none();
        let preferred_children_route = if can_fallback_to_tree {
            match self.store_index_children_view_route_plan(snapshot)? {
                StoreIndexChildrenViewRoutePlan::Children(route_id) => route_id,
                StoreIndexChildrenViewRoutePlan::LegacyTree(route_id) => {
                    return self
                        .store_index_with_legacy_tree_projection(
                            prefix,
                            depth,
                            snapshot,
                            &options,
                            Some(&route_id),
                        )
                        .await;
                }
            }
        } else {
            None
        };

        let routed_response = self
            .request_store_index_on_route(
                prefix,
                depth,
                snapshot,
                &options,
                preferred_children_route.as_ref(),
            )
            .await?;

        // `children` was introduced after the original tree projection. Older
        // nodes reject unknown enum values while deserializing the query, so
        // retry their established tree view and project the current marker out
        // locally. The fallback deliberately fetches the unpaged tree: the
        // server must apply the children projection before pagination for its
        // offset and total to remain meaningful.
        let children_view_was_rejected = options.view == Some(StoreIndexView::Children)
            && store_index_view_was_rejected(&routed_response.response, StoreIndexView::Children);
        if children_view_was_rejected {
            let rejected_route_id = routed_response.route_affinity.preferred_route_id.clone();
            if let Some(route_id) = rejected_route_id.as_ref() {
                self.remember_store_index_children_view_is_unsupported(route_id);
            }
            if can_fallback_to_tree {
                return self
                    .store_index_with_legacy_tree_projection(
                        prefix,
                        depth,
                        snapshot,
                        &options,
                        rejected_route_id.as_ref(),
                    )
                    .await;
            }
        }

        decode_store_index_response(routed_response.response, &options)
    }

    fn store_index_children_view_route_plan(
        &self,
        snapshot: Option<&str>,
    ) -> Result<StoreIndexChildrenViewRoutePlan> {
        let mut url = self.store_index_url()?;
        append_optional_query(&mut url, "snapshot", snapshot);
        let route_ids = self.normalized_request_route_ids(&mut url, None)?;
        let mut capability = self
            .store_index_children_view_capability
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = Instant::now();
        capability
            .unsupported_until_by_route
            .retain(|_, unsupported_until| now < *unsupported_until);
        if let Some(route_id) = route_ids.iter().find(|route_id| {
            !capability
                .unsupported_until_by_route
                .contains_key(*route_id)
        }) {
            return Ok(StoreIndexChildrenViewRoutePlan::Children(Some(
                route_id.clone(),
            )));
        }
        Ok(route_ids
            .into_iter()
            .next()
            .map(StoreIndexChildrenViewRoutePlan::LegacyTree)
            .unwrap_or(StoreIndexChildrenViewRoutePlan::Children(None)))
    }

    fn remember_store_index_children_view_is_unsupported(&self, route_id: &RouteId) {
        let mut capability = self
            .store_index_children_view_capability
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        capability.unsupported_until_by_route.insert(
            route_id.clone(),
            Instant::now() + STORE_INDEX_CHILDREN_VIEW_REPROBE_AFTER,
        );
    }

    async fn store_index_with_legacy_tree_projection(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
        options: &StoreIndexRequestOptions,
        route_id: Option<&RouteId>,
    ) -> Result<StoreIndexResponse> {
        let mut fallback_options = options.clone();
        fallback_options.view = Some(StoreIndexView::Tree);
        fallback_options.cursor = None;
        fallback_options.page_size = None;
        fallback_options.offset = None;
        fallback_options.limit = None;
        // Synthesize only after recreating the requested children page below.
        // Otherwise this unpaged fallback would add folder markers from later
        // pages and reorder the complete tree before applying the caller's
        // offset and limit.
        fallback_options.synthesize_missing_folder_markers = false;

        // A legacy node exposes no durable token that is safe across request
        // routes or process restarts. Fetch its complete tree for every
        // projected request instead of risking a stale live listing. The
        // rejected capability itself is cached above, so this does not repeat
        // the doomed `children` request until the reprobe window expires.
        let fallback_response = self
            .request_store_index_on_route(prefix, depth, snapshot, &fallback_options, route_id)
            .await?;
        let response = decode_store_index_response(fallback_response.response, &fallback_options)?;
        let mut response = project_store_index_children_response(&response, prefix, options);
        synthesize_missing_folder_markers_for_page(&mut response, options);
        Ok(response)
    }

    async fn request_store_index_on_route(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
        options: &StoreIndexRequestOptions,
        route_id: Option<&RouteId>,
    ) -> Result<RoutedBufferedTransportResponse> {
        let mut url = self.store_index_request_url(prefix, depth, snapshot, options)?;
        match route_id {
            Some(route_id) => {
                let route_ids = self.normalized_request_route_ids(&mut url, Some(route_id))?;
                if route_ids.is_empty() {
                    bail!("no client transport endpoints are available for /store/index");
                }
                self.execute_buffered_request_on_routes(
                    Method::GET,
                    url,
                    Vec::new(),
                    None,
                    &route_ids,
                )
                .await
            }
            None => {
                self.execute_buffered_request_with_route(Method::GET, url, Vec::new(), None)
                    .await
            }
        }
        .context("failed to request /store/index")
    }

    fn normalized_request_route_ids(
        &self,
        url: &mut Url,
        preferred_route_id: Option<&RouteId>,
    ) -> Result<Vec<RouteId>> {
        let snapshot_owner_node_id = normalize_client_snapshot_selector_in_url(url)?;
        let mut route_ids = match snapshot_owner_node_id {
            Some(node_id) => self.route_ids_for_target_node(node_id)?,
            None => self.transport_router.foreground_route_ids(),
        };
        if let Some(preferred_route_id) = preferred_route_id
            && let Some(position) = route_ids
                .iter()
                .position(|route_id| route_id == preferred_route_id)
        {
            let route_id = route_ids.remove(position);
            route_ids.insert(0, route_id);
        }
        Ok(route_ids)
    }

    fn store_index_request_url(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
        options: &StoreIndexRequestOptions,
    ) -> Result<Url> {
        let mut url = self.store_index_url()?;
        url.query_pairs_mut()
            .append_pair("depth", &depth.max(1).to_string());
        append_optional_query(&mut url, "prefix", prefix);
        append_optional_query(&mut url, "snapshot", snapshot);
        if let Some(view) = options.view {
            url.query_pairs_mut()
                .append_pair("view", view.as_query_value());
        }
        if let Some(cursor) = options.cursor.as_deref() {
            url.query_pairs_mut().append_pair("cursor", cursor);
        }
        if let Some(page_size) = options.page_size {
            url.query_pairs_mut()
                .append_pair("page_size", &page_size.max(1).to_string());
        }
        if let Some(offset) = options.offset {
            url.query_pairs_mut()
                .append_pair("offset", &offset.to_string());
        }
        if let Some(limit) = options.limit {
            url.query_pairs_mut()
                .append_pair("limit", &limit.max(1).to_string());
        }
        if let Some(sort) = options.sort {
            url.query_pairs_mut()
                .append_pair("sort", sort.as_query_value());
        }
        if let Some(media_filter) = options.media_filter {
            url.query_pairs_mut()
                .append_pair("media_filter", media_filter.as_query_value());
        }
        if let Some(captured_from_unix) = options.captured_from_unix {
            url.query_pairs_mut()
                .append_pair("captured_from_unix", &captured_from_unix.to_string());
        }
        if let Some(captured_until_unix) = options.captured_until_unix {
            url.query_pairs_mut()
                .append_pair("captured_until_unix", &captured_until_unix.to_string());
        }
        if let Some(viewport) = options.viewport {
            url.query_pairs_mut()
                .append_pair("south", &viewport.south.to_string())
                .append_pair("west", &viewport.west.to_string())
                .append_pair("north", &viewport.north.to_string())
                .append_pair("east", &viewport.east.to_string());
        }
        append_comma_separated_labels(&mut url, "require_labels", &options.require_labels);
        append_comma_separated_labels(&mut url, "exclude_labels", &options.exclude_labels);
        Ok(url)
    }

    pub fn store_index_blocking(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
    ) -> Result<StoreIndexResponse> {
        self.store_index_with_options_blocking(
            prefix,
            depth,
            snapshot,
            StoreIndexRequestOptions::default(),
        )
    }

    pub fn store_index_with_view_blocking(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
        view: Option<StoreIndexView>,
    ) -> Result<StoreIndexResponse> {
        self.store_index_with_options_blocking(
            prefix,
            depth,
            snapshot,
            StoreIndexRequestOptions {
                view,
                ..StoreIndexRequestOptions::default()
            },
        )
    }

    pub fn store_index_with_options_blocking(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
        options: StoreIndexRequestOptions,
    ) -> Result<StoreIndexResponse> {
        let runtime = blocking_runtime()?;
        runtime.block_on(self.store_index_with_options(prefix, depth, snapshot, options))
    }

    /// Replaces the XMP sidecar labels attached to a media object.
    pub async fn set_media_labels(
        &self,
        key: impl Into<String>,
        labels: Vec<String>,
    ) -> Result<()> {
        let key = key.into();
        let payload = serde_json::to_vec(&MediaLabelsRequest {
            path: key.clone(),
            labels,
        })
        .context("failed to encode media labels request")?;
        let response = self
            .execute_buffered_request(
                Method::POST,
                self.store_labels_url()?,
                vec![json_content_type_header()],
                Some(payload),
            )
            .await
            .with_context(|| format!("failed to update media labels for {key}"))?;

        if response.status == StatusCode::NO_CONTENT {
            Ok(())
        } else {
            bail!(
                "updating media labels for {key} returned non-success status: {}",
                response.status
            )
        }
    }

    pub fn set_media_labels_blocking(
        &self,
        key: impl Into<String>,
        labels: Vec<String>,
    ) -> Result<()> {
        let runtime = blocking_runtime()?;
        runtime.block_on(self.set_media_labels(key, labels))
    }

    pub async fn wait_for_store_index_change(
        &self,
        since: u64,
        timeout_ms: u64,
    ) -> Result<StoreIndexChangeWaitResponse> {
        let mut url = self.store_index_change_wait_url()?;
        url.query_pairs_mut()
            .append_pair("since", &since.to_string())
            .append_pair("timeout_ms", &timeout_ms.max(250).to_string());

        let response = self
            .execute_buffered_request(Method::GET, url, Vec::new(), None)
            .await
            .context("failed to request /store/index/changes/wait")?;
        if !response.status.is_success() {
            bail!(
                "/store/index/changes/wait returned non-success status: {}",
                response.status
            );
        }
        serde_json::from_slice::<StoreIndexChangeWaitResponse>(&response.body)
            .context("failed to parse /store/index/changes/wait response")
    }

    pub fn wait_for_store_index_change_blocking(
        &self,
        since: u64,
        timeout_ms: u64,
    ) -> Result<StoreIndexChangeWaitResponse> {
        let runtime = blocking_runtime()?;
        runtime.block_on(self.wait_for_store_index_change(since, timeout_ms))
    }

    fn gallery_map_api_route(&self, endpoint: GalleryMapApiEndpoint) -> GalleryMapApiRoute {
        let routes = self
            .gallery_map_api_routes
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match endpoint {
            GalleryMapApiEndpoint::Clusters => routes.clusters,
            GalleryMapApiEndpoint::ClusterEntries => routes.cluster_entries,
        }
    }

    fn remember_gallery_map_api_route(
        &self,
        endpoint: GalleryMapApiEndpoint,
        route: GalleryMapApiRoute,
    ) {
        let mut routes = self
            .gallery_map_api_routes
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match endpoint {
            GalleryMapApiEndpoint::Clusters => routes.clusters = route,
            GalleryMapApiEndpoint::ClusterEntries => routes.cluster_entries = route,
        }
    }

    fn gallery_map_clusters_url(
        &self,
        path: &str,
        request: &GalleryMapClustersRequest,
        zoom: u8,
        zoom_precise: f64,
    ) -> Result<Url> {
        let mut url = self.relative_url(path)?;
        let mut query = url.query_pairs_mut();
        if let Some(prefix) = request
            .prefix
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            query.append_pair("prefix", prefix);
        }
        query
            .append_pair("depth", &request.depth.max(1).to_string())
            .append_pair("media_filter", request.media_filter.as_query_value())
            .append_pair("south", &request.viewport.south.to_string())
            .append_pair("west", &request.viewport.west.to_string())
            .append_pair("north", &request.viewport.north.to_string())
            .append_pair("east", &request.viewport.east.to_string())
            .append_pair("zoom", &zoom.to_string())
            .append_pair("zoom_precise", &zoom_precise.to_string());
        drop(query);
        append_comma_separated_labels(&mut url, "require_labels", &request.require_labels);
        append_comma_separated_labels(&mut url, "exclude_labels", &request.exclude_labels);
        Ok(url)
    }

    fn gallery_map_cluster_entries_url(
        &self,
        path: &str,
        query_token: &str,
        cluster_id: &str,
        offset: usize,
        limit: usize,
    ) -> Result<Url> {
        let mut url = self.relative_url(path)?;
        url.query_pairs_mut()
            .append_pair("query_token", query_token)
            .append_pair("cluster_id", cluster_id)
            .append_pair("offset", &offset.to_string())
            .append_pair("limit", &limit.max(1).to_string());
        Ok(url)
    }

    pub async fn gallery_map_clusters(
        &self,
        request: GalleryMapClustersRequest,
    ) -> Result<GalleryMapClustersResponse> {
        let zoom_precise = gallery_map_zoom_for_request(request.zoom)?;
        let zoom = zoom_precise.floor() as u8;
        let endpoint = GalleryMapApiEndpoint::Clusters;
        let mut route = self.gallery_map_api_route(endpoint);
        let mut response = self
            .execute_buffered_request(
                Method::GET,
                self.gallery_map_clusters_url(route.path(endpoint), &request, zoom, zoom_precise)?,
                Vec::new(),
                None,
            )
            .await
            .with_context(|| format!("failed to request {}", route.path(endpoint)))?;
        if route == GalleryMapApiRoute::Canonical && response.status == StatusCode::NOT_FOUND {
            route = GalleryMapApiRoute::Legacy;
            self.remember_gallery_map_api_route(endpoint, route);
            response = self
                .execute_buffered_request(
                    Method::GET,
                    self.gallery_map_clusters_url(
                        route.path(endpoint),
                        &request,
                        zoom,
                        zoom_precise,
                    )?,
                    Vec::new(),
                    None,
                )
                .await
                .with_context(|| format!("failed to request {}", route.path(endpoint)))?;
        }
        if !response.status.is_success() {
            bail!(
                "{} returned non-success status: {} body={}",
                route.path(endpoint),
                response.status,
                String::from_utf8_lossy(&response.body)
            );
        }
        serde_json::from_slice(&response.body)
            .with_context(|| format!("failed to parse {} response", route.path(endpoint)))
    }

    pub async fn gallery_map_cluster_entries(
        &self,
        query_token: &str,
        cluster_id: &str,
        offset: usize,
        limit: usize,
    ) -> Result<GalleryMapClusterEntriesResponse> {
        let endpoint = GalleryMapApiEndpoint::ClusterEntries;
        let mut route = self.gallery_map_api_route(endpoint);
        let mut response = self
            .execute_buffered_request(
                Method::GET,
                self.gallery_map_cluster_entries_url(
                    route.path(endpoint),
                    query_token,
                    cluster_id,
                    offset,
                    limit,
                )?,
                Vec::new(),
                None,
            )
            .await
            .with_context(|| format!("failed to request {}", route.path(endpoint)))?;
        if route == GalleryMapApiRoute::Canonical && response.status == StatusCode::NOT_FOUND {
            route = GalleryMapApiRoute::Legacy;
            self.remember_gallery_map_api_route(endpoint, route);
            response = self
                .execute_buffered_request(
                    Method::GET,
                    self.gallery_map_cluster_entries_url(
                        route.path(endpoint),
                        query_token,
                        cluster_id,
                        offset,
                        limit,
                    )?,
                    Vec::new(),
                    None,
                )
                .await
                .with_context(|| format!("failed to request {}", route.path(endpoint)))?;
        }
        if !response.status.is_success() {
            bail!(
                "{} returned non-success status: {} body={}",
                route.path(endpoint),
                response.status,
                String::from_utf8_lossy(&response.body)
            );
        }
        serde_json::from_slice(&response.body)
            .with_context(|| format!("failed to parse {} response", route.path(endpoint)))
    }

    pub async fn store_index_delta(
        &self,
        token: &str,
        limit: Option<usize>,
    ) -> Result<StoreIndexDeltaResponse> {
        let mut url = self.store_index_url()?;
        url.path_segments_mut()
            .map_err(|_| anyhow!("server URL cannot be a base"))?
            .push("delta");
        url.query_pairs_mut().append_pair("token", token);
        if let Some(limit) = limit {
            url.query_pairs_mut()
                .append_pair("limit", &limit.max(1).to_string());
        }
        let response = self
            .execute_buffered_request(Method::GET, url, Vec::new(), None)
            .await
            .context("failed to request /store/index/delta")?;
        if !response.status.is_success() {
            bail!(
                "/store/index/delta returned non-success status: {} body={}",
                response.status,
                String::from_utf8_lossy(&response.body)
            );
        }
        serde_json::from_slice(&response.body)
            .context("failed to parse /store/index/delta response")
    }

    pub async fn request_relative_path(
        &self,
        method: Method,
        path: &str,
        headers: Vec<(String, String)>,
        body: Option<Vec<u8>>,
    ) -> Result<RelativePathResponse> {
        self.request_relative_path_with_route_diagnostics_tracking(
            method,
            path,
            headers,
            body,
            RouteDiagnosticsTracking::Enabled,
        )
        .await
    }

    /// Requests a relative path using normal route selection and transport-error
    /// failover, but leaves high-volume request attempts out of connection
    /// diagnostics. Retryable HTTP responses are returned without route fanout.
    ///
    /// This is for high-volume auxiliary traffic where an HTTP failure does not
    /// by itself indicate an unhealthy transport or failed product operation.
    /// Actual transport failures still update route backoff so this traffic
    /// cannot hammer an unreachable endpoint. Callers should keep ordinary
    /// application requests on [`Self::request_relative_path`] so connection
    /// diagnostics continue to represent product traffic.
    pub async fn request_relative_path_without_route_diagnostics(
        &self,
        method: Method,
        path: &str,
        headers: Vec<(String, String)>,
        body: Option<Vec<u8>>,
    ) -> Result<RelativePathResponse> {
        self.request_relative_path_with_route_diagnostics_tracking(
            method,
            path,
            headers,
            body,
            RouteDiagnosticsTracking::Disabled,
        )
        .await
    }

    async fn request_relative_path_with_route_diagnostics_tracking(
        &self,
        method: Method,
        path: &str,
        headers: Vec<(String, String)>,
        body: Option<Vec<u8>>,
        route_diagnostics_tracking: RouteDiagnosticsTracking,
    ) -> Result<RelativePathResponse> {
        let url = self.relative_url(path)?;
        let headers = headers
            .into_iter()
            .map(|(name, value)| RelayHttpHeader { name, value })
            .collect::<Vec<_>>();
        let response = self
            .execute_buffered_request_with_route_diagnostics_tracking(
                method,
                url,
                headers,
                body,
                route_diagnostics_tracking,
            )
            .await
            .with_context(|| format!("failed to request {path}"))?;
        Ok(RelativePathResponse {
            status: response.response.status,
            headers: response.response.headers,
            body: response.response.body,
        })
    }

    pub async fn list_web_services_on_node(
        &self,
        target_node_id: NodeId,
    ) -> Result<Vec<WebServiceSummary>> {
        let path = "/web-services";
        let url = self.relative_url(path)?;
        let route_ids = self.route_ids_for_web_service_node(target_node_id)?;
        let response = self
            .execute_buffered_request_on_routes(Method::GET, url, Vec::new(), None, &route_ids)
            .await
            .with_context(|| format!("failed to request {path} on node {target_node_id}"))?
            .response;
        if response.status == StatusCode::NOT_FOUND {
            return Ok(Vec::new());
        }
        if !response.status.is_success() {
            bail!(
                "web service listing on node {target_node_id} returned {}: {}",
                response.status,
                String::from_utf8_lossy(&response.body)
            );
        }
        let services: Vec<WebServiceSummary> = serde_json::from_slice(&response.body)
            .with_context(|| format!("failed parsing web services from node {target_node_id}"))?;
        if services
            .iter()
            .any(|service| service.node_id != target_node_id)
        {
            bail!("node {target_node_id} returned a web service descriptor for another node");
        }
        Ok(services)
    }

    pub async fn list_web_services(&self) -> Result<Vec<WebServiceSummary>> {
        let node_ids = self.target_node_ids();
        if node_ids.is_empty() {
            let response = self
                .request_relative_path(Method::GET, "/web-services", Vec::new(), None)
                .await?;
            if response.status == StatusCode::NOT_FOUND {
                return Ok(Vec::new());
            }
            if !response.status.is_success() {
                bail!("web service listing returned {}", response.status);
            }
            return serde_json::from_slice(&response.body)
                .context("failed parsing web services from the direct node");
        }
        let results = join_all(
            node_ids
                .into_iter()
                .map(|node_id| self.list_web_services_on_node(node_id)),
        )
        .await;
        let mut services = Vec::new();
        let mut errors = Vec::new();
        let mut successful_nodes = 0_usize;
        for result in results {
            match result {
                Ok(mut node_services) => {
                    successful_nodes += 1;
                    services.append(&mut node_services);
                }
                Err(error) => errors.push(error),
            }
        }
        if successful_nodes == 0 && !errors.is_empty() {
            return Err(errors.remove(0)).context("failed listing node web services");
        }
        services.sort_by(|left, right| {
            left.name
                .cmp(&right.name)
                .then(left.node_id.cmp(&right.node_id))
                .then(left.id.cmp(&right.id))
        });
        Ok(services)
    }

    pub async fn open_web_service_proxy(
        &self,
        target_node_id: NodeId,
        service_id: &str,
    ) -> Result<WebServiceProxyConnection> {
        validate_web_service_id(service_id)?;
        let path = format!("/api/v1/web-services/{service_id}/connect");
        let url = self.relative_url(&path)?;
        let method = Method::CONNECT;
        let auth = self.auth_snapshot();
        let ClientRequestAuth::SignedIdentity(identity) = &auth else {
            bail!("web service proxy requires signed client identity material");
        };
        let route_ids = self.route_ids_for_web_service_node(target_node_id)?;
        let mut last_error = None;
        for route_id in route_ids {
            let Some((_index, endpoint)) = self.transport_router.endpoint_by_id(&route_id) else {
                continue;
            };
            let headers = request_headers_for_attempt(
                &auth,
                &method,
                &url,
                self.connection_name.as_deref(),
                &[],
            )?;
            match open_web_service_proxy_stream(
                &endpoint.transport,
                identity,
                self.connection_name.as_deref(),
                &path,
                &headers,
            )
            .await
            {
                Ok((stream, response_headers)) => {
                    let authority = required_transport_header(
                        &response_headers,
                        "x-berrykeep-web-service-authority",
                    )?;
                    let base_path = required_transport_header(
                        &response_headers,
                        "x-berrykeep-web-service-base-path",
                    )?;
                    let upstream_scheme = required_transport_header(
                        &response_headers,
                        "x-berrykeep-web-service-scheme",
                    )?;
                    if !matches!(upstream_scheme.as_str(), "http" | "https") {
                        bail!("node returned an invalid web service upstream scheme");
                    }
                    if !base_path.starts_with('/')
                        || base_path.contains('?')
                        || base_path.contains('#')
                    {
                        bail!("node returned an invalid web service base path");
                    }
                    let origin = Url::parse(&format!("{upstream_scheme}://{authority}/"))
                        .context("node returned an invalid web service authority")?;
                    if origin.host_str().is_none()
                        || !origin.username().is_empty()
                        || origin.password().is_some()
                        || origin.path() != "/"
                        || origin.query().is_some()
                        || origin.fragment().is_some()
                    {
                        bail!("node returned an invalid web service authority");
                    }
                    return Ok(WebServiceProxyConnection {
                        stream,
                        authority,
                        base_path,
                        upstream_scheme,
                        node_id: target_node_id,
                        service_id: service_id.to_string(),
                    });
                }
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| anyhow!("no route accepted the web service proxy")))
            .with_context(|| {
                format!("failed opening web service {service_id} on node {target_node_id}")
            })
    }

    pub async fn request_relative_path_streaming_response(
        &self,
        method: Method,
        path: &str,
        headers: Vec<(String, String)>,
    ) -> Result<StreamedRelativePathResponse> {
        if method != Method::GET {
            bail!(
                "streamed relative-path responses only support GET, received {}",
                method
            );
        }

        let normalized_path = normalize_client_api_path(path);
        let path_only = normalized_path
            .split_once('?')
            .map(|(path, _)| path)
            .unwrap_or(normalized_path.as_ref());
        let stream_path = strip_client_api_v1_prefix(path_only);
        let supports_s3_streaming =
            stream_path == "/s3" || stream_path == "/s3/" || stream_path.starts_with("/s3/");
        if !stream_path.starts_with("/store/") && !supports_s3_streaming {
            bail!(
                "streamed relative-path responses currently support only /store/* or /s3/* paths, received {}",
                path
            );
        }

        let mut url = self.relative_url(path)?;
        let snapshot_owner_node_id = normalize_client_snapshot_selector_in_url(&mut url)?;
        let route_ids = match snapshot_owner_node_id {
            Some(node_id) => self.route_ids_for_target_node(node_id)?,
            None => self.transport_router.foreground_route_ids(),
        };
        let response_timeout = buffered_request_timeout(&url);
        let headers = headers
            .into_iter()
            .map(|(name, value)| RelayHttpHeader { name, value })
            .collect::<Vec<_>>();
        let auth = self.auth_snapshot();
        let mut execution = ForegroundRequestExecutor::new(self, route_ids);
        while let Some((index, endpoint)) = execution.next() {
            let endpoint_url = endpoint
                .rewrite_url(&url)
                .with_context(|| format!("failed to rewrite streamed {} {}", method, url));
            let endpoint_url = match endpoint_url {
                Ok(endpoint_url) => endpoint_url,
                Err(error) => {
                    execution.record_preflight_failure(&endpoint, error);
                    continue;
                }
            };
            let attempt_headers = request_headers_for_attempt(
                &auth,
                &method,
                &url,
                self.connection_name.as_deref(),
                &headers,
            )?;
            let session_pool_before = endpoint.transport.session_pool_snapshot();
            let started_at = std::time::Instant::now();
            let started_unix_ms = unix_ts_ms();
            self.record_route_used(index, &endpoint, started_unix_ms);
            match execute_streaming_read_request_for_transport(
                &endpoint.transport,
                &auth,
                self.connection_name.as_deref(),
                response_timeout,
                &method,
                &endpoint_url,
                &attempt_headers,
            )
            .await
            {
                Ok(response)
                    if RequestExecutor::classify_http_status(is_retryable_transport_status(
                        response.status,
                    )) == AttemptDisposition::RetryNextRoute =>
                {
                    execution.record_retryable_status(
                        index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &method,
                            url: &endpoint_url,
                            timeout: response_timeout,
                            started_unix_ms,
                            session_pool_before,
                        },
                        response.status,
                        anyhow!(
                            "retryable transport response {} from {}",
                            response.status,
                            endpoint.descriptor.locator
                        ),
                    );
                }
                Ok(response) => {
                    let bytes_hint = response
                        .headers
                        .get(CONTENT_LENGTH)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.parse::<usize>().ok())
                        .unwrap_or_default();
                    execution.record_success(
                        index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &method,
                            url: &endpoint_url,
                            timeout: response_timeout,
                            started_unix_ms,
                            session_pool_before,
                        },
                        ClientRequestSuccessMeasurement {
                            total_duration_ms: started_at.elapsed().as_secs_f64() * 1000.0,
                            request_bytes: 0,
                            response_bytes: bytes_hint,
                            status: response.status,
                            response_headers: &response.headers,
                            response_body_complete: false,
                        },
                    );
                    return Ok(response);
                }
                Err(error) => {
                    let disposition = execution.record_transport_failure(
                        index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &method,
                            url: &endpoint_url,
                            timeout: response_timeout,
                            started_unix_ms,
                            session_pool_before,
                        },
                        error,
                        true,
                    );
                    if disposition == AttemptDisposition::Stop {
                        break;
                    }
                }
            }
        }

        execution.finish(|| {
            anyhow!(
                "no client transport endpoints are available for streamed {} {}",
                method,
                url
            )
        })
    }

    pub async fn request_relative_path_streaming_body<S>(
        &self,
        method: Method,
        path: &str,
        headers: Vec<(String, String)>,
        body_stream: S,
    ) -> Result<RelativePathResponse>
    where
        S: Stream<Item = std::result::Result<Bytes, std::io::Error>> + Send + 'static,
    {
        let url = self.relative_url(path)?;
        let response_timeout = buffered_request_timeout(&url);
        let headers = headers
            .into_iter()
            .map(|(name, value)| RelayHttpHeader { name, value })
            .collect::<Vec<_>>();
        let auth = self.auth_snapshot();
        let mut body_stream = Some(Box::pin(body_stream) as RequestBodyStream);

        let mut execution =
            ForegroundRequestExecutor::new(self, self.transport_router.foreground_route_ids());
        while let Some((index, endpoint)) = execution.next() {
            let endpoint_url = endpoint
                .rewrite_url(&url)
                .with_context(|| format!("failed to rewrite streamed {} {}", method, url));
            let endpoint_url = match endpoint_url {
                Ok(endpoint_url) => endpoint_url,
                Err(error) => {
                    execution.record_preflight_failure(&endpoint, error);
                    continue;
                }
            };
            let attempt_headers = request_headers_for_attempt(
                &auth,
                &method,
                &url,
                self.connection_name.as_deref(),
                &headers,
            )?;
            let session_pool_before = endpoint.transport.session_pool_snapshot();
            let started_at = std::time::Instant::now();
            let started_unix_ms = unix_ts_ms();
            let Some(request_body_stream) = body_stream.take() else {
                bail!("streamed relative-path request body was already consumed");
            };
            self.record_route_used(index, &endpoint, started_unix_ms);
            match execute_streaming_write_request_for_transport(
                &endpoint.transport,
                &auth,
                TransportRequestOptions::new(self.connection_name.as_deref(), response_timeout),
                &method,
                &endpoint_url,
                &attempt_headers,
                request_body_stream,
            )
            .await
            {
                Ok(response) => {
                    execution.record_success(
                        index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &method,
                            url: &endpoint_url,
                            timeout: response_timeout,
                            started_unix_ms,
                            session_pool_before,
                        },
                        ClientRequestSuccessMeasurement {
                            total_duration_ms: started_at.elapsed().as_secs_f64() * 1000.0,
                            request_bytes: 0,
                            response_bytes: response.body.len(),
                            status: response.status,
                            response_headers: &response.headers,
                            response_body_complete: true,
                        },
                    );
                    return Ok(RelativePathResponse {
                        status: response.status,
                        headers: response.headers,
                        body: response.body,
                    });
                }
                Err(error) => {
                    execution.record_transport_failure(
                        index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &method,
                            url: &endpoint_url,
                            timeout: response_timeout,
                            started_unix_ms,
                            session_pool_before,
                        },
                        error,
                        false,
                    );
                    return execution.finish(|| anyhow!("streamed request body was consumed"));
                }
            }
        }

        execution.finish(|| {
            anyhow!(
                "no client transport endpoints are available for streamed {} {}",
                method,
                url
            )
        })
    }

    pub fn request_relative_path_blocking(
        &self,
        method: Method,
        path: &str,
        headers: Vec<(String, String)>,
        body: Option<Vec<u8>>,
    ) -> Result<RelativePathResponse> {
        let path = path.to_string();
        let runtime = blocking_runtime()?;
        runtime.block_on(self.request_relative_path(method, &path, headers, body))
    }

    pub async fn get_json_path(&self, path: &str) -> Result<serde_json::Value> {
        let url = self.relative_url(path)?;
        let response = self
            .execute_buffered_request(Method::GET, url, Vec::new(), None)
            .await
            .with_context(|| format!("failed to request {path}"))?;
        if !response.status.is_success() {
            bail!("{path} returned non-success status: {}", response.status);
        }
        serde_json::from_slice::<serde_json::Value>(&response.body)
            .with_context(|| format!("failed to parse JSON response from {path}"))
    }

    pub fn get_json_path_blocking(&self, path: &str) -> Result<serde_json::Value> {
        let path = path.to_string();
        let runtime = blocking_runtime()?;
        runtime.block_on(self.get_json_path(&path))
    }

    pub async fn get_relative_path(&self, path: &str) -> Result<RelativePathResponse> {
        let url = self.relative_url(path)?;
        let response = self
            .execute_buffered_request(Method::GET, url, Vec::new(), None)
            .await
            .with_context(|| format!("failed to request {path}"))?;
        Ok(RelativePathResponse {
            status: response.status,
            headers: response.headers,
            body: response.body,
        })
    }

    pub fn get_relative_path_blocking(&self, path: &str) -> Result<RelativePathResponse> {
        let path = path.to_string();
        let runtime = blocking_runtime()?;
        runtime.block_on(self.get_relative_path(&path))
    }

    pub async fn post_relative_path(&self, path: &str) -> Result<RelativePathResponse> {
        let url = self.relative_url(path)?;
        let response = self
            .execute_buffered_request(Method::POST, url, Vec::new(), None)
            .await
            .with_context(|| format!("failed to request {path}"))?;
        Ok(RelativePathResponse {
            status: response.status,
            headers: response.headers,
            body: response.body,
        })
    }

    async fn start_upload_session(
        &self,
        key: &str,
        total_size_bytes: u64,
    ) -> Result<UploadSessionView> {
        self.start_upload_session_with_chunk_refs(key, total_size_bytes, Vec::new())
            .await
    }

    async fn start_upload_session_with_chunk_refs(
        &self,
        key: &str,
        total_size_bytes: u64,
        chunk_refs: Vec<UploadSessionChunkRef>,
    ) -> Result<UploadSessionView> {
        self.start_upload_session_with_mutation(key, total_size_bytes, chunk_refs, None, None)
            .await
    }

    async fn start_upload_session_with_mutation(
        &self,
        key: &str,
        total_size_bytes: u64,
        chunk_refs: Vec<UploadSessionChunkRef>,
        object_id: Option<&str>,
        expected_revision: Option<&str>,
    ) -> Result<UploadSessionView> {
        let url = self.store_upload_session_start_url()?;
        let payload = serde_json::to_vec(&UploadSessionStartRequest {
            key: key.to_string(),
            total_size_bytes,
            state: None,
            parent: Vec::new(),
            version_id: None,
            object_id: object_id.map(ToString::to_string),
            expected_revision: expected_revision.map(ToString::to_string),
            chunk_refs,
        })
        .context("failed to encode upload session start payload")?;

        let routed = self
            .execute_buffered_request_on_routes(
                Method::POST,
                url,
                vec![json_content_type_header()],
                Some(payload),
                &self.transport_router.foreground_route_ids(),
            )
            .await
            .with_context(|| format!("failed to start upload session for key={key}"))?;
        let response = routed.response;
        if response.status == StatusCode::CONFLICT {
            return Err(ObjectMutationConflict::new(
                "upload-session-start",
                match (object_id, expected_revision) {
                    (Some(object_id), Some(expected_revision)) => {
                        format!("object_id={object_id} expected_revision={expected_revision}")
                    }
                    (Some(object_id), None) => format!("object_id={object_id}"),
                    _ => format!("path={key}"),
                },
            )
            .into());
        }
        if !response.status.is_success() {
            bail!(
                "server rejected upload session start for key={key}: {}",
                response.status
            );
        }

        let view = serde_json::from_slice::<UploadSessionView>(&response.body)
            .with_context(|| format!("failed to parse upload session start response for {key}"))?;
        self.remember_upload_session_affinity(&view.upload_id, routed.route_affinity);
        Ok(view)
    }

    pub async fn begin_upload_session(
        &self,
        key: impl AsRef<str>,
        total_size_bytes: u64,
    ) -> Result<UploadSessionStatus> {
        self.begin_upload_session_with_chunk_refs(key, total_size_bytes, Vec::new())
            .await
    }

    pub async fn begin_upload_session_with_chunk_refs(
        &self,
        key: impl AsRef<str>,
        total_size_bytes: u64,
        chunk_refs: Vec<UploadSessionChunkRef>,
    ) -> Result<UploadSessionStatus> {
        let view = self
            .start_upload_session_with_chunk_refs(key.as_ref(), total_size_bytes, chunk_refs)
            .await?;
        Ok(upload_session_status_from_view(view))
    }

    async fn get_upload_session(&self, upload_id: &str) -> Result<Option<UploadSessionView>> {
        let url = self.store_upload_session_url(upload_id)?;
        let routed = self
            .execute_buffered_request_on_routes(
                Method::GET,
                url,
                Vec::new(),
                None,
                &self.route_ids_for_upload_session(upload_id),
            )
            .await
            .with_context(|| format!("failed to query upload session {upload_id}"))?;
        let response = routed.response;

        match response.status {
            StatusCode::OK => {
                let view = serde_json::from_slice::<UploadSessionView>(&response.body)
                    .with_context(|| format!("failed to parse upload session {upload_id}"))?;
                self.remember_upload_session_affinity(upload_id, routed.route_affinity);
                Ok(Some(view))
            }
            StatusCode::NOT_FOUND => {
                self.clear_upload_session_affinity(upload_id);
                Ok(None)
            }
            StatusCode::FORBIDDEN => Ok(None),
            status => Err(anyhow!(
                "upload session query failed for {upload_id}: {status}"
            )),
        }
    }

    async fn upload_session_chunk(
        &self,
        upload_id: &str,
        index: usize,
        payload: Vec<u8>,
    ) -> Result<UploadSessionChunkResponse> {
        let url = self.store_upload_session_chunk_url(upload_id, index)?;
        let routed = self
            .execute_upload_session_chunk_on_routes(
                upload_id,
                index,
                url,
                payload,
                &self.route_ids_for_upload_session(upload_id),
            )
            .await
            .with_context(|| format!("failed to upload chunk {index} for session={upload_id}"))?;
        let response = routed.response;
        if !response.status.is_success() {
            bail!(
                "upload session chunk rejected for session={upload_id} index={index}: {}",
                response.status
            );
        }

        self.remember_upload_session_affinity(upload_id, routed.route_affinity);

        serde_json::from_slice::<UploadSessionChunkResponse>(&response.body).with_context(|| {
            format!("failed to parse upload session chunk response for session={upload_id}")
        })
    }

    pub async fn upload_session_chunk_bytes(
        &self,
        upload_id: &str,
        index: usize,
        payload: Vec<u8>,
    ) -> Result<UploadSessionChunkStatus> {
        let response = self.upload_session_chunk(upload_id, index, payload).await?;
        Ok(UploadSessionChunkStatus {
            stored: response.stored,
            received_index: response.received_index,
        })
    }

    async fn complete_upload_session(
        &self,
        upload_id: &str,
    ) -> Result<UploadSessionCompleteResponse> {
        let url = self.store_upload_session_complete_url(upload_id)?;
        let routed = self
            .execute_buffered_request_on_routes(
                Method::POST,
                url,
                Vec::new(),
                None,
                &self.route_ids_for_upload_session(upload_id),
            )
            .await
            .with_context(|| format!("failed to complete upload session {upload_id}"))?;
        let response = routed.response;

        if response.status == StatusCode::CONFLICT {
            self.clear_upload_session_affinity(upload_id);
            return Err(ObjectMutationConflict::new(
                "upload-session-complete",
                format!("session={upload_id}"),
            )
            .into());
        }
        if !response.status.is_success() {
            bail!(
                "upload session completion rejected for session={upload_id}: {}",
                response.status
            );
        }

        let completed = serde_json::from_slice::<UploadSessionCompleteResponse>(&response.body)
            .with_context(|| {
                format!("failed to parse upload session completion response for {upload_id}")
            })?;
        self.remember_upload_session_affinity(upload_id, routed.route_affinity);
        self.clear_upload_session_affinity(upload_id);
        Ok(completed)
    }

    pub async fn finalize_upload_session(
        &self,
        upload_id: &str,
    ) -> Result<UploadSessionCompleteInfo> {
        let response = self.complete_upload_session(upload_id).await?;
        Ok(upload_session_complete_info_from_response(response))
    }

    async fn head_object_response(
        &self,
        key: &str,
        snapshot: Option<&str>,
        version: Option<&str>,
    ) -> Result<ObjectHeadResponse> {
        self.head_object_source_response(ObjectReadSource {
            key,
            snapshot,
            version,
            object_id: None,
        })
        .await
    }

    async fn head_object_source_response(
        &self,
        source: ObjectReadSource<'_>,
    ) -> Result<ObjectHeadResponse> {
        let key = source.key;
        let snapshot = source.snapshot;
        let version = source.version;
        let url = source.url(self)?;

        let routed = self
            .execute_buffered_request_with_route(Method::HEAD, url, Vec::new(), None)
            .await
            .map_err(|error| anyhow!("failed to HEAD object key={key}: {error:#}"))?;
        let endpoint_context = routed.endpoint_context;
        let response = routed.response;
        if !response.status.is_success() {
            bail!(
                "object not found or inaccessible key={key}: {} ({endpoint_context})",
                response.status,
            );
        }

        let total_size_bytes = response
            .headers
            .get("x-berrykeep-object-size")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .or_else(|| {
                response
                    .headers
                    .get(CONTENT_LENGTH)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<u64>().ok())
            })
            .unwrap_or(0);

        let head_response = ObjectHeadResponse {
            total_size_bytes,
            etag: response
                .headers
                .get(ETAG)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string),
            accept_ranges: response
                .headers
                .get(ACCEPT_RANGES)
                .and_then(|value| value.to_str().ok())
                .map(|value| value.eq_ignore_ascii_case("bytes"))
                .unwrap_or(false),
        };

        tracing::info!(
            "client head-object response: key={} snapshot={} version={} status={} content_length={} object_size={} etag={} accept_ranges={}",
            key,
            snapshot.unwrap_or("<none>"),
            version.unwrap_or("<none>"),
            response.status,
            header_value_for_log(&response.headers, CONTENT_LENGTH.as_str()),
            head_response.total_size_bytes,
            head_response.etag.as_deref().unwrap_or("<none>"),
            head_response.accept_ranges
        );

        Ok(head_response)
    }

    async fn stream_object_source_to_writer(
        &self,
        source: ObjectReadSource<'_>,
        mut options: ObjectReadOptions,
        if_range: Option<&str>,
        writer: &mut dyn Write,
    ) -> Result<StreamedTransportResponseMeta> {
        let key = source.key;
        let snapshot = source.snapshot;
        let version = source.version;
        let range = options.range;
        let mut url = source.url(self)?;
        let snapshot_owner_node_id = normalize_client_snapshot_selector_in_url(&mut url)?;
        let route_ids = match snapshot_owner_node_id {
            Some(node_id) => self.route_ids_for_target_node(node_id)?,
            None => self.transport_router.foreground_route_ids(),
        };

        let auth = self.auth_snapshot();

        let mut response = None;
        let mut resumed_bytes = 0;
        let mut execution = ForegroundRequestExecutor::new(self, route_ids);
        let mut interrupted_range = false;
        let mut range_retries = 0;
        loop {
            let Some((index, endpoint)) = execution.next() else {
                if !interrupted_range || range_retries == DOWNLOAD_INTERRUPTED_RANGE_RETRIES {
                    break;
                }
                tokio::time::sleep(DOWNLOAD_RANGE_RETRY_DELAY * (1 << range_retries)).await;
                range_retries += 1;
                interrupted_range = false;
                // Discovery may have changed membership or ranking during the failed read.
                // Keep qualified snapshots restricted to their owner when replanning.
                let route_ids = match snapshot_owner_node_id {
                    Some(node_id) => match self.route_ids_for_target_node(node_id) {
                        Ok(route_ids) => route_ids,
                        Err(error) => return execution.finish(|| error),
                    },
                    None => self.transport_router.foreground_route_ids(),
                };
                execution.routes = RequestExecutor::new(route_ids);
                tracing::info!(
                    key,
                    ?range,
                    remaining_range = ?options.range,
                    range_retries,
                    "retrying interrupted object range after route failover was exhausted"
                );
                continue;
            };
            let endpoint_url = endpoint
                .rewrite_url(&url)
                .with_context(|| format!("failed to rewrite streamed GET {}", url));
            let endpoint_url = match endpoint_url {
                Ok(endpoint_url) => endpoint_url,
                Err(error) => {
                    execution.record_preflight_failure(&endpoint, error);
                    continue;
                }
            };
            let mut headers = Vec::new();
            if let Some((start, end_inclusive)) = options.range {
                headers.push(range_header(start, end_inclusive));
            }
            if let Some(if_range) = if_range {
                headers.push(simple_header(IF_RANGE, if_range)?);
            }
            let attempt_headers = request_headers_for_attempt(
                &auth,
                &Method::GET,
                &url,
                self.connection_name.as_deref(),
                &headers,
            )?;
            let session_pool_before = endpoint.transport.session_pool_snapshot();
            let started_at = std::time::Instant::now();
            let started_unix_ms = unix_ts_ms();
            self.record_route_used(index, &endpoint, started_unix_ms);
            match execute_streaming_object_read_request_for_transport(
                &endpoint.transport,
                &auth,
                self.connection_name.as_deref(),
                &endpoint_url,
                &attempt_headers,
                options,
                writer,
            )
            .await
            {
                Ok(mut candidate_response) => {
                    execution.record_success(
                        index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &Method::GET,
                            url: &endpoint_url,
                            timeout: None,
                            started_unix_ms,
                            session_pool_before,
                        },
                        ClientRequestSuccessMeasurement {
                            total_duration_ms: started_at.elapsed().as_secs_f64() * 1000.0,
                            request_bytes: 0,
                            response_bytes: candidate_response.bytes_written as usize,
                            status: candidate_response.status,
                            response_headers: &candidate_response.headers,
                            response_body_complete: true,
                        },
                    );
                    candidate_response.bytes_written += resumed_bytes;
                    response = Some(candidate_response);
                    break;
                }
                Err(failure) => {
                    let (error, output_reusable) = match failure {
                        ObjectReadFailure::Output(error) => {
                            return execution.finish_with_error(error);
                        }
                        ObjectReadFailure::RejectedResponse(status) => {
                            let error =
                                anyhow!("server rejected object download for key={key}: {status}");
                            if RequestExecutor::classify_http_status(is_retryable_transport_status(
                                status,
                            )) == AttemptDisposition::RetryNextRoute
                            {
                                execution.record_retryable_status(
                                    index,
                                    &endpoint,
                                    ClientRequestAttemptContext {
                                        method: &Method::GET,
                                        url: &endpoint_url,
                                        timeout: None,
                                        started_unix_ms,
                                        session_pool_before,
                                    },
                                    status,
                                    error,
                                );
                                continue;
                            }
                            return execution.finish_with_error(error);
                        }
                        ObjectReadFailure::InterruptedRange {
                            error,
                            bytes_written,
                        } => {
                            let can_resume = options
                                .range
                                .is_some_and(|(start, end)| bytes_written <= end - start)
                                && (bytes_written == 0
                                    || if_range.is_some()
                                    || snapshot.is_some()
                                    || version.is_some());
                            if can_resume {
                                options.resume_after(bytes_written);
                                resumed_bytes += bytes_written;
                                interrupted_range = true;
                            }
                            (error, can_resume)
                        }
                        ObjectReadFailure::Transport {
                            error,
                            output_reusable,
                        } => (error, output_reusable),
                    };
                    let disposition = execution.record_transport_failure(
                        index,
                        &endpoint,
                        ClientRequestAttemptContext {
                            method: &Method::GET,
                            url: &endpoint_url,
                            timeout: None,
                            started_unix_ms,
                            session_pool_before,
                        },
                        error,
                        output_reusable,
                    );
                    if disposition == AttemptDisposition::Stop {
                        break;
                    }
                }
            }
        }

        let response = match response {
            Some(response) => response,
            None => {
                return execution.finish(|| {
                    anyhow!(
                        "no client transport endpoints are available for streamed GET {}",
                        url
                    )
                });
            }
        };

        tracing::info!(
            "client streamed object-read: key={} snapshot={} version={} range_start={} range_end={} status={} content_length={} content_range={} object_size={} etag={} accept_ranges={} bytes_written={} resumed_bytes={}",
            key,
            snapshot.unwrap_or("<none>"),
            version.unwrap_or("<none>"),
            range
                .map(|(start, _)| start.to_string())
                .unwrap_or_else(|| "<none>".to_string()),
            range
                .map(|(_, end)| end.to_string())
                .unwrap_or_else(|| "<none>".to_string()),
            response.status,
            header_value_for_log(&response.headers, CONTENT_LENGTH.as_str()),
            header_value_for_log(&response.headers, CONTENT_RANGE.as_str()),
            header_value_for_log(&response.headers, "x-berrykeep-object-size"),
            header_value_for_log(&response.headers, ETAG.as_str()),
            header_value_for_log(&response.headers, ACCEPT_RANGES.as_str()),
            response.bytes_written,
            resumed_bytes
        );

        Ok(response)
    }

    async fn download_with_range_requests(
        &self,
        key: &str,
        snapshot: Option<&str>,
        version: Option<&str>,
        writer: &mut dyn Write,
    ) -> Result<()> {
        self.download_source_with_range_requests(
            ObjectReadSource {
                key,
                snapshot,
                version,
                object_id: None,
            },
            writer,
        )
        .await
    }

    async fn download_source_with_range_requests(
        &self,
        source: ObjectReadSource<'_>,
        writer: &mut dyn Write,
    ) -> Result<()> {
        let key = source.key;
        let head = self.head_object_source_response(source).await?;
        if head.total_size_bytes == 0 {
            writer
                .flush()
                .with_context(|| format!("failed to flush output for key={key}"))?;
            return Ok(());
        }

        if !head.accept_ranges {
            let response = self
                .stream_object_source_to_writer(source, ObjectReadOptions::FULL, None, writer)
                .await?;
            if response.status != StatusCode::OK {
                bail!(
                    "server rejected object download for key={key}: {}",
                    response.status
                );
            }
            return Ok(());
        }

        let mut offset = 0_u64;
        while offset < head.total_size_bytes {
            let end_inclusive = std::cmp::min(
                offset + DOWNLOAD_SEGMENT_SIZE_BYTES as u64 - 1,
                head.total_size_bytes - 1,
            );
            let response = self
                .stream_object_source_to_writer(
                    source,
                    ObjectReadOptions::range((offset, end_inclusive), offset == 0),
                    head.etag.as_deref(),
                    writer,
                )
                .await?;

            match response.status {
                StatusCode::PARTIAL_CONTENT => {
                    let expected_len = (end_inclusive - offset + 1) as usize;
                    if response.bytes_written != expected_len as u64 {
                        tracing::info!(
                            "client range-response length mismatch: key={} range_start={} range_end={} expected_len={} actual_len={} status={} content_length={} content_range={} object_size={} etag={}",
                            key,
                            offset,
                            end_inclusive,
                            expected_len,
                            response.bytes_written,
                            response.status,
                            header_value_for_log(&response.headers, CONTENT_LENGTH.as_str()),
                            header_value_for_log(&response.headers, CONTENT_RANGE.as_str()),
                            header_value_for_log(&response.headers, "x-berrykeep-object-size"),
                            header_value_for_log(&response.headers, ETAG.as_str())
                        );
                        bail!(
                            "server returned unexpected range length for key={key}: expected={expected_len} actual={}",
                            response.bytes_written
                        );
                    }
                    offset = end_inclusive + 1;
                }
                StatusCode::OK if offset == 0 => {
                    offset = head.total_size_bytes;
                }
                status => {
                    bail!("server rejected ranged download for key={key}: {status}");
                }
            }
        }

        writer
            .flush()
            .with_context(|| format!("failed to flush output for key={key}"))?;
        Ok(())
    }

    pub async fn download_range_to_writer_with_progress(
        &self,
        request: DownloadRangeRequest<'_>,
        writer: &mut dyn Write,
        on_progress: &mut dyn FnMut(DownloadProgress),
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<DownloadRangeResult> {
        let key = request.key;
        let source = ObjectReadSource {
            key,
            snapshot: request.snapshot,
            version: request.version,
            object_id: request.object_id,
        };
        let head = await_download_with_cancellation(
            self.head_object_source_response(source),
            should_cancel,
            format!("download canceled for key={key}"),
        )
        .await?;
        let range_start = request.range.offset.min(head.total_size_bytes);
        let range_end_exclusive = range_start
            .saturating_add(request.range.length)
            .min(head.total_size_bytes);
        let range_length = range_end_exclusive.saturating_sub(range_start);

        on_progress(DownloadProgress {
            object_size_bytes: head.total_size_bytes,
            range: RequestedRange {
                offset: range_start,
                length: range_length,
            },
            bytes_downloaded: 0,
        });

        if range_length == 0 {
            writer
                .flush()
                .with_context(|| format!("failed to flush output for key={key}"))?;
            return Ok(DownloadRangeResult {
                object_size_bytes: head.total_size_bytes,
                range: RequestedRange {
                    offset: range_start,
                    length: range_length,
                },
                bytes_downloaded: 0,
            });
        }

        if !head.accept_ranges {
            if range_start != 0 || range_length != head.total_size_bytes {
                bail!(
                    "server does not support byte ranges for key={key}, cannot satisfy requested range start={range_start} length={range_length}"
                );
            }

            if should_cancel() {
                bail!("download canceled for key={key}");
            }

            let response = await_download_with_cancellation(
                self.stream_object_source_to_writer(source, ObjectReadOptions::FULL, None, writer),
                should_cancel,
                format!("download canceled for key={key}"),
            )
            .await?;
            if response.status != StatusCode::OK {
                bail!(
                    "server rejected object download for key={key}: {}",
                    response.status
                );
            }

            let bytes_downloaded = response.bytes_written;
            on_progress(DownloadProgress {
                object_size_bytes: head.total_size_bytes,
                range: RequestedRange {
                    offset: range_start,
                    length: range_length,
                },
                bytes_downloaded,
            });

            return Ok(DownloadRangeResult {
                object_size_bytes: head.total_size_bytes,
                range: RequestedRange {
                    offset: range_start,
                    length: range_length,
                },
                bytes_downloaded,
            });
        }

        let mut offset = range_start;
        let mut bytes_downloaded = 0_u64;
        while offset < range_end_exclusive {
            if should_cancel() {
                bail!("download canceled for key={key}");
            }

            let end_inclusive = std::cmp::min(
                offset + DOWNLOAD_SEGMENT_SIZE_BYTES as u64 - 1,
                range_end_exclusive - 1,
            );
            let response = await_download_with_cancellation(
                self.stream_object_source_to_writer(
                    source,
                    ObjectReadOptions::range(
                        (offset, end_inclusive),
                        offset == 0 && range_length == head.total_size_bytes,
                    ),
                    head.etag.as_deref(),
                    writer,
                ),
                should_cancel,
                format!("download canceled for key={key}"),
            )
            .await?;

            match response.status {
                StatusCode::PARTIAL_CONTENT => {
                    let expected_len = (end_inclusive - offset + 1) as usize;
                    if response.bytes_written != expected_len as u64 {
                        bail!(
                            "server returned unexpected range length for key={key}: expected={expected_len} actual={}",
                            response.bytes_written
                        );
                    }
                    bytes_downloaded += response.bytes_written;
                    offset = end_inclusive + 1;
                    on_progress(DownloadProgress {
                        object_size_bytes: head.total_size_bytes,
                        range: RequestedRange {
                            offset: range_start,
                            length: range_length,
                        },
                        bytes_downloaded,
                    });
                }
                StatusCode::OK if offset == 0 && range_length == head.total_size_bytes => {
                    bytes_downloaded = response.bytes_written;
                    offset = range_end_exclusive;
                    on_progress(DownloadProgress {
                        object_size_bytes: head.total_size_bytes,
                        range: RequestedRange {
                            offset: range_start,
                            length: range_length,
                        },
                        bytes_downloaded,
                    });
                }
                status => {
                    bail!("server rejected ranged download for key={key}: {status}");
                }
            }
        }

        writer
            .flush()
            .with_context(|| format!("failed to flush output for key={key}"))?;
        Ok(DownloadRangeResult {
            object_size_bytes: head.total_size_bytes,
            range: RequestedRange {
                offset: range_start,
                length: range_length,
            },
            bytes_downloaded,
        })
    }

    pub fn put_file_resumable(
        &self,
        key: impl Into<String>,
        source_path: impl AsRef<Path>,
        state_path: impl AsRef<Path>,
    ) -> Result<UploadResult> {
        let key = key.into();
        let source_path = source_path.as_ref();
        let state_path = state_path.as_ref();
        let metadata = fs::metadata(source_path).with_context(|| {
            format!("failed to inspect upload source {}", source_path.display())
        })?;
        let source_size_bytes = metadata.len();
        let source_modified_unix_ms = file_modified_unix_ms(&metadata);

        if source_size_bytes <= LARGE_UPLOAD_THRESHOLD_BYTES as u64 {
            let mut file = File::open(source_path).with_context(|| {
                format!("failed to open upload source {}", source_path.display())
            })?;
            return self.put_large_aware_reader(key, &mut file, source_size_bytes);
        }

        let runtime = blocking_runtime()?;

        let persisted = load_json_file::<ResumableUploadFileState>(state_path)?.filter(|state| {
            state.key == key
                && state.source_size_bytes == source_size_bytes
                && state.source_modified_unix_ms == source_modified_unix_ms
        });

        let mut session = match persisted {
            Some(state) => {
                if let Some(affinity) = upload_session_affinity_from_resumable_state(&state) {
                    self.remember_upload_session_affinity(&state.upload_id, affinity);
                }

                match runtime.block_on(self.get_upload_session(&state.upload_id))? {
                    Some(session)
                        if session.key == key && session.total_size_bytes == source_size_bytes =>
                    {
                        session
                    }
                    _ => {
                        self.clear_upload_session_affinity(&state.upload_id);
                        remove_file_if_exists(state_path)?;
                        let chunk_refs =
                            upload_session_chunk_refs_for_file(source_path, source_size_bytes)?;
                        runtime.block_on(self.start_upload_session_with_chunk_refs(
                            &key,
                            source_size_bytes,
                            chunk_refs,
                        ))?
                    }
                }
            }
            None => {
                let chunk_refs =
                    upload_session_chunk_refs_for_file(source_path, source_size_bytes)?;
                runtime.block_on(self.start_upload_session_with_chunk_refs(
                    &key,
                    source_size_bytes,
                    chunk_refs,
                ))?
            }
        };

        persist_json_file_atomic(
            state_path,
            &ResumableUploadFileState {
                upload_id: session.upload_id.clone(),
                key: key.clone(),
                source_size_bytes,
                source_modified_unix_ms,
                chunk_size_bytes: session.chunk_size_bytes,
                target_node_id: self
                    .upload_session_affinity(&session.upload_id)
                    .and_then(|affinity| affinity.target_node_id),
                preferred_request_base_url: self
                    .upload_session_affinity(&session.upload_id)
                    .and_then(|affinity| affinity.preferred_request_base_url),
            },
        )?;
        maybe_abort_after_resumable_upload_state_persist(&key, state_path);

        if session.completed {
            self.clear_upload_session_affinity(&session.upload_id);
            remove_file_if_exists(state_path)?;
            if let Some(ref completed) = session.completed_result {
                return Ok(upload_result_from_session_complete(
                    &key, &session, completed,
                ));
            }
        }

        let received = session
            .received_indexes
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        let mut file = File::open(source_path)
            .with_context(|| format!("failed to open upload source {}", source_path.display()))?;
        let mut buffer = vec![0_u8; session.chunk_size_bytes];

        for index in 0..session.chunk_count {
            if received.contains(&index) {
                continue;
            }

            let offset = (index as u64)
                .checked_mul(session.chunk_size_bytes as u64)
                .context("upload chunk offset overflow")?;
            file.seek(SeekFrom::Start(offset)).with_context(|| {
                format!("failed to seek upload source {}", source_path.display())
            })?;

            let expected_size = expected_chunk_size(
                session.total_size_bytes,
                session.chunk_size_bytes,
                session.chunk_count,
                index,
            )
            .context("failed to determine expected upload chunk size")?;
            file.read_exact(&mut buffer[..expected_size])
                .with_context(|| {
                    format!(
                        "failed to read upload chunk index={index} from {}",
                        source_path.display()
                    )
                })?;

            let response = runtime.block_on(self.upload_session_chunk(
                &session.upload_id,
                index,
                buffer[..expected_size].to_vec(),
            ))?;
            if response.received_index != index {
                bail!(
                    "server acknowledged unexpected upload chunk index={} expected={index}",
                    response.received_index
                );
            }
        }

        let completed = runtime.block_on(self.complete_upload_session(&session.upload_id))?;
        self.clear_upload_session_affinity(&session.upload_id);
        remove_file_if_exists(state_path)?;
        session.completed_result = Some(completed.clone());
        Ok(upload_result_from_session_complete(
            &key, &session, &completed,
        ))
    }

    fn put_sized_reader_via_upload_session(
        &self,
        key: impl Into<String>,
        reader: &mut dyn Read,
        total_size_bytes: u64,
    ) -> Result<UploadResult> {
        let key = key.into();
        let runtime = blocking_runtime()?;
        let session = runtime.block_on(self.start_upload_session(&key, total_size_bytes))?;
        let mut buffer = vec![0_u8; session.chunk_size_bytes];

        for index in 0..session.chunk_count {
            let expected_size = expected_chunk_size(
                total_size_bytes,
                session.chunk_size_bytes,
                session.chunk_count,
                index,
            )
            .context("failed to determine expected upload chunk size")?;
            reader
                .read_exact(&mut buffer[..expected_size])
                .with_context(|| {
                    format!("failed reading upload chunk index={index} for key={key}")
                })?;
            let response = runtime.block_on(self.upload_session_chunk(
                &session.upload_id,
                index,
                buffer[..expected_size].to_vec(),
            ))?;
            if response.received_index != index {
                bail!(
                    "server acknowledged unexpected upload chunk index={} expected={index}",
                    response.received_index
                );
            }
        }

        let completed = runtime.block_on(self.complete_upload_session(&session.upload_id))?;
        self.clear_upload_session_affinity(&session.upload_id);
        Ok(upload_result_from_session_complete(
            &key, &session, &completed,
        ))
    }

    fn put_sized_reader_via_upload_session_with_identity(
        &self,
        path: &str,
        object_id: Option<&str>,
        expected_revision: Option<&str>,
        reader: &mut dyn Read,
        total_size_bytes: u64,
    ) -> Result<ObjectMutationUploadResult> {
        let runtime = blocking_runtime()?;
        let session = runtime.block_on(self.start_upload_session_with_mutation(
            path,
            total_size_bytes,
            Vec::new(),
            object_id,
            expected_revision,
        ))?;
        let mut buffer = vec![0_u8; session.chunk_size_bytes];

        for index in 0..session.chunk_count {
            let expected_size = expected_chunk_size(
                total_size_bytes,
                session.chunk_size_bytes,
                session.chunk_count,
                index,
            )
            .context("failed to determine expected upload chunk size")?;
            reader
                .read_exact(&mut buffer[..expected_size])
                .with_context(|| {
                    format!("failed reading upload chunk index={index} for key={path}")
                })?;
            let response = runtime.block_on(self.upload_session_chunk(
                &session.upload_id,
                index,
                buffer[..expected_size].to_vec(),
            ))?;
            if response.received_index != index {
                bail!(
                    "server acknowledged unexpected upload chunk index={} expected={index}",
                    response.received_index
                );
            }
        }

        let completed = runtime.block_on(self.complete_upload_session(&session.upload_id))?;
        self.clear_upload_session_affinity(&session.upload_id);
        let returned_object_id = completed.object_id.trim();
        if returned_object_id.is_empty() {
            bail!("server did not return object identity for chunked upload path={path}");
        }
        if let Some(expected_object_id) = object_id
            && returned_object_id != expected_object_id
        {
            bail!(
                "server returned a different object identity for chunked upload path={path}: expected={expected_object_id} actual={returned_object_id}"
            );
        }
        Ok(ObjectMutationUploadResult {
            object_id: returned_object_id.to_string(),
            path: path.to_string(),
            revision: completed.version_id,
            size_bytes: usize::try_from(total_size_bytes)
                .context("chunked upload size exceeds this platform's addressable range")?,
        })
    }

    pub fn download_file_resumable(
        &self,
        key: impl AsRef<str>,
        snapshot: Option<&str>,
        version: Option<&str>,
        target_path: impl AsRef<Path>,
        temp_path: impl AsRef<Path>,
        state_path: impl AsRef<Path>,
    ) -> Result<()> {
        self.download_file_resumable_from_source(
            ObjectReadSource {
                key: key.as_ref(),
                snapshot,
                version,
                object_id: None,
            },
            target_path.as_ref(),
            temp_path.as_ref(),
            state_path.as_ref(),
        )
    }

    fn download_file_resumable_from_source(
        &self,
        source: ObjectReadSource<'_>,
        target_path: &Path,
        temp_path: &Path,
        state_path: &Path,
    ) -> Result<()> {
        let key = source.key;
        let snapshot = source.snapshot;
        let version = source.version;
        let snapshot_owned = snapshot.map(ToString::to_string);
        let version_owned = version.map(ToString::to_string);

        let runtime = blocking_runtime()?;
        let head = runtime.block_on(self.head_object_source_response(source))?;

        if head.total_size_bytes == 0 {
            if let Some(parent) = target_path.parent() {
                fs::create_dir_all(parent).with_context(|| {
                    format!("failed to create target directory {}", parent.display())
                })?;
            }
            fs::write(target_path, []).with_context(|| {
                format!("failed to write empty object {}", target_path.display())
            })?;
            remove_file_if_exists(temp_path)?;
            remove_file_if_exists(state_path)?;
            return Ok(());
        }

        if !head.accept_ranges {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(temp_path)
                .with_context(|| format!("failed to create temp file {}", temp_path.display()))?;
            runtime.block_on(self.download_source_with_range_requests(source, &mut file))?;
            file.sync_all()
                .with_context(|| format!("failed to flush temp file {}", temp_path.display()))?;
            place_downloaded_file(temp_path, target_path)?;
            remove_file_if_exists(state_path)?;
            return Ok(());
        }

        let Some(current_etag) = head.etag.clone() else {
            bail!("server omitted ETag for resumable download key={key}");
        };

        let expected_state = ResumableDownloadFileState {
            key: key.to_string(),
            snapshot: snapshot_owned.clone(),
            version: version_owned.clone(),
            object_id: source.object_id.map(ToString::to_string),
            expected_size_bytes: head.total_size_bytes,
            etag: current_etag.clone(),
        };

        let should_reset = load_json_file::<ResumableDownloadFileState>(state_path)?
            .is_some_and(|persisted| persisted != expected_state);
        if should_reset {
            remove_file_if_exists(temp_path)?;
            remove_file_if_exists(state_path)?;
        }

        persist_json_file_atomic(state_path, &expected_state)?;
        if let Some(parent) = temp_path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create temp directory {}", parent.display()))?;
        }
        if let Some(parent) = target_path.parent() {
            fs::create_dir_all(parent).with_context(|| {
                format!("failed to create target directory {}", parent.display())
            })?;
        }

        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(temp_path)
            .with_context(|| {
                format!("failed to open temp download file {}", temp_path.display())
            })?;

        let mut offset = file
            .metadata()
            .with_context(|| format!("failed to inspect temp file {}", temp_path.display()))?
            .len();
        if offset > head.total_size_bytes {
            file.set_len(0)
                .with_context(|| format!("failed to reset temp file {}", temp_path.display()))?;
            offset = 0;
        }
        file.seek(SeekFrom::Start(offset))
            .with_context(|| format!("failed to seek temp file {}", temp_path.display()))?;
        if offset == 0 {
            file.set_len(0)
                .with_context(|| format!("failed to reset temp file {}", temp_path.display()))?;
            file.seek(SeekFrom::Start(0))
                .with_context(|| format!("failed to seek temp file {}", temp_path.display()))?;
        }

        while offset < head.total_size_bytes {
            let end_inclusive = std::cmp::min(
                offset + DOWNLOAD_SEGMENT_SIZE_BYTES as u64 - 1,
                head.total_size_bytes - 1,
            );
            let response = runtime.block_on(self.stream_object_source_to_writer(
                source,
                ObjectReadOptions::range((offset, end_inclusive), offset == 0),
                Some(current_etag.as_str()),
                &mut file,
            ))?;

            match response.status {
                StatusCode::PARTIAL_CONTENT => {
                    let expected_len = (end_inclusive - offset + 1) as usize;
                    if response.bytes_written != expected_len as u64 {
                        bail!(
                            "server returned unexpected range length for key={key}: expected={expected_len} actual={}",
                            response.bytes_written
                        );
                    }
                    file.sync_data().with_context(|| {
                        format!(
                            "failed to persist temp download file {}",
                            temp_path.display()
                        )
                    })?;
                    offset = end_inclusive + 1;
                }
                StatusCode::OK if offset == 0 => {
                    file.sync_data().with_context(|| {
                        format!(
                            "failed to persist temp download file {}",
                            temp_path.display()
                        )
                    })?;
                    offset = response.bytes_written;
                }
                status => {
                    bail!("server rejected resumable download for key={key}: {status}");
                }
            }
        }

        file.sync_all()
            .with_context(|| format!("failed to flush temp file {}", temp_path.display()))?;
        place_downloaded_file(temp_path, target_path)?;
        remove_file_if_exists(state_path)?;
        Ok(())
    }

    pub fn download_to_writer_resumable_staged(
        &self,
        key: impl AsRef<str>,
        snapshot: Option<&str>,
        version: Option<&str>,
        writer: &mut dyn Write,
        staging_root: impl AsRef<Path>,
    ) -> Result<()> {
        self.download_to_writer_resumable_staged_from_source(
            ObjectReadSource {
                key: key.as_ref(),
                snapshot,
                version,
                object_id: None,
            },
            writer,
            staging_root.as_ref(),
        )
    }

    /// Stream exactly this object's immutable version, regardless of path reuse.
    pub fn download_object_to_writer_resumable_staged(
        &self,
        key: impl AsRef<str>,
        object_id: &str,
        version: &str,
        writer: &mut dyn Write,
        staging_root: impl AsRef<Path>,
    ) -> Result<()> {
        self.download_to_writer_resumable_staged_from_source(
            ObjectReadSource {
                key: key.as_ref(),
                snapshot: None,
                version: Some(version),
                object_id: Some(object_id),
            },
            writer,
            staging_root.as_ref(),
        )
    }

    fn download_to_writer_resumable_staged_from_source(
        &self,
        source: ObjectReadSource<'_>,
        writer: &mut dyn Write,
        staging_root: &Path,
    ) -> Result<()> {
        let (target_path, temp_path, state_path) = source.staged_paths(staging_root)?;
        fs::create_dir_all(staging_root).with_context(|| {
            format!(
                "failed to create download staging directory {}",
                staging_root.display()
            )
        })?;
        coordinate_staged_download(&target_path, || {
            self.download_file_resumable_from_source(
                source,
                &target_path,
                &temp_path,
                &state_path,
            )?;
            stream_staged_download_and_cleanup(
                &target_path,
                &temp_path,
                &state_path,
                writer,
                source.key,
            )
        })
    }
    pub async fn load_snapshot_from_server(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
    ) -> Result<SyncSnapshot> {
        let response = self.store_index(prefix, depth, snapshot).await?;
        Ok(snapshot_from_store_index_entries(response.entries))
    }

    pub fn load_snapshot_from_server_blocking(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
    ) -> Result<SyncSnapshot> {
        let runtime = blocking_runtime()?;
        runtime.block_on(self.load_snapshot_from_server(prefix, depth, snapshot))
    }

    pub fn delete_path_blocking(&self, key: impl AsRef<str>) -> Result<()> {
        let key = key.as_ref().to_string();

        let runtime = blocking_runtime()?;
        runtime.block_on(self.delete_path(key))
    }

    pub fn lookup_object_by_id_blocking(
        &self,
        object_id: impl AsRef<str>,
    ) -> Result<Option<ObjectLookup>> {
        let object_id = object_id.as_ref().to_string();
        let runtime = blocking_runtime()?;
        runtime.block_on(self.lookup_object_by_id(object_id))
    }

    pub fn put_reader_with_identity_blocking(
        &self,
        path: impl Into<String>,
        object_id: Option<&str>,
        expected_revision: Option<&str>,
        reader: &mut dyn std::io::Read,
        length: u64,
    ) -> Result<ObjectMutationUploadResult> {
        let path = path.into();
        let object_id = object_id.map(str::trim).filter(|value| !value.is_empty());
        if length > LARGE_UPLOAD_THRESHOLD_BYTES as u64 {
            return self.put_sized_reader_via_upload_session_with_identity(
                &path,
                object_id,
                expected_revision,
                reader,
                length,
            );
        }
        let initial_capacity = usize::try_from(length)
            .unwrap_or(8_192)
            .min(LARGE_UPLOAD_THRESHOLD_BYTES);
        let mut payload = Vec::with_capacity(initial_capacity);
        reader
            .take(length)
            .read_to_end(&mut payload)
            .with_context(|| format!("failed reading upload payload for {path}"))?;
        if payload.len() as u64 != length {
            bail!(
                "upload payload length changed while reading {path}: expected={length} actual={}",
                payload.len()
            );
        }
        let runtime = blocking_runtime()?;
        match object_id {
            Some(object_id) => runtime.block_on(self.put_by_object_id_with_result(
                object_id,
                Bytes::from(payload),
                expected_revision,
            )),
            None => runtime
                .block_on(self.put_with_expected_revision_result(
                    path.clone(),
                    Bytes::from(payload),
                    expected_revision,
                ))?
                .ok_or_else(|| {
                    anyhow!("server did not return object identity for newly created path {path}")
                }),
        }
    }

    pub fn rename_object_by_id_blocking(
        &self,
        object_id: impl AsRef<str>,
        to_path: impl Into<String>,
        overwrite: bool,
        expected_revision: Option<&str>,
    ) -> Result<()> {
        self.rename_object_by_id_with_result_blocking(
            object_id,
            to_path,
            overwrite,
            expected_revision,
        )
        .map(|_| ())
    }

    pub fn rename_object_by_id_with_result_blocking(
        &self,
        object_id: impl AsRef<str>,
        to_path: impl Into<String>,
        overwrite: bool,
        expected_revision: Option<&str>,
    ) -> Result<ObjectMutationResult> {
        let object_id = object_id.as_ref().to_string();
        let to_path = to_path.into();
        let runtime = blocking_runtime()?;
        runtime.block_on(self.rename_object_by_id_with_result(
            object_id,
            to_path,
            overwrite,
            expected_revision,
        ))
    }

    pub fn delete_object_by_id_blocking(
        &self,
        object_id: impl AsRef<str>,
        expected_revision: Option<&str>,
    ) -> Result<()> {
        let object_id = object_id.as_ref().to_string();
        let runtime = blocking_runtime()?;
        runtime.block_on(self.delete_object_by_id(object_id, expected_revision))
    }

    pub fn rename_path_blocking(
        &self,
        from_path: impl Into<String>,
        to_path: impl Into<String>,
        overwrite: bool,
    ) -> Result<()> {
        let from_path = from_path.into();
        let to_path = to_path.into();

        let runtime = blocking_runtime()?;
        runtime.block_on(self.rename_path(from_path, to_path, overwrite))
    }

    pub async fn put_large_aware(
        &self,
        key: impl Into<String>,
        data: Bytes,
    ) -> Result<UploadResult> {
        let key = key.into();
        let length = data.len();

        if length <= LARGE_UPLOAD_THRESHOLD_BYTES {
            let meta = self.put(key, data).await?;
            return Ok(UploadResult {
                meta,
                upload_mode: UploadMode::Direct,
                chunk_size_bytes: None,
                chunk_count: None,
            });
        }
        let session = self
            .start_upload_session_with_chunk_refs(
                &key,
                length as u64,
                upload_session_chunk_refs_for_bytes(&data),
            )
            .await?;
        let received = session
            .received_indexes
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        for (index, chunk) in data.chunks(CHUNK_UPLOAD_SIZE_BYTES).enumerate() {
            if received.contains(&index) {
                continue;
            }
            self.upload_session_chunk(&session.upload_id, index, chunk.to_vec())
                .await?;
        }
        let completed = self.complete_upload_session(&session.upload_id).await?;
        Ok(upload_result_from_session_complete(
            &key, &session, &completed,
        ))
    }

    pub fn put_large_aware_reader(
        &self,
        key: impl Into<String>,
        reader: &mut dyn std::io::Read,
        length: u64,
    ) -> Result<UploadResult> {
        let key = key.into();

        tracing::info!("starting upload for key={key} with length={length} bytes");

        if length <= LARGE_UPLOAD_THRESHOLD_BYTES as u64 {
            tracing::info!("using direct upload for key={key} with length={length} bytes");

            let mut buf = Vec::with_capacity(std::cmp::min(length as usize, 8192));
            let mut limited = reader.take(length);
            std::io::Read::read_to_end(&mut limited, &mut buf)
                .with_context(|| format!("failed reading payload for key={key}"))?;

            let runtime = blocking_runtime()?;
            return runtime.block_on(async {
                let meta = self.put(key, Bytes::from(buf)).await?;
                Ok(UploadResult {
                    meta,
                    upload_mode: UploadMode::Direct,
                    chunk_size_bytes: None,
                    chunk_count: None,
                })
            });
        }

        tracing::info!("using chunked upload for key={key} with length={length} bytes");

        self.put_sized_reader_via_upload_session(key, reader, length)
    }

    pub fn get_with_selector_writer(
        &self,
        key: impl AsRef<str>,
        snapshot: Option<&str>,
        version: Option<&str>,
        writer: &mut dyn Write,
    ) -> Result<()> {
        let key = key.as_ref();
        let runtime = blocking_runtime()?;
        runtime.block_on(self.download_with_range_requests(key, snapshot, version, writer))
    }

    pub fn download_range_to_writer_with_progress_blocking(
        &self,
        request: DownloadRangeRequest<'_>,
        writer: &mut dyn Write,
        on_progress: &mut dyn FnMut(DownloadProgress),
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<DownloadRangeResult> {
        let key_owned = request.key.to_string();
        let snapshot_owned = request.snapshot.map(ToString::to_string);
        let version_owned = request.version.map(ToString::to_string);
        let object_id_owned = request.object_id.map(ToString::to_string);
        let runtime = blocking_runtime()?;
        runtime.block_on(self.download_range_to_writer_with_progress(
            DownloadRangeRequest {
                key: key_owned.as_str(),
                snapshot: snapshot_owned.as_deref(),
                version: version_owned.as_deref(),
                object_id: object_id_owned.as_deref(),
                range: request.range,
            },
            writer,
            on_progress,
            should_cancel,
        ))
    }

    pub async fn get_object_size(
        &self,
        key: impl AsRef<str>,
        snapshot: Option<&str>,
        version: Option<&str>,
    ) -> Result<u64> {
        let key = key.as_ref();
        let mut url = self.store_key_url(key)?;
        append_optional_query(&mut url, "snapshot", snapshot);
        append_optional_query(&mut url, "version", version);

        let response = self.head_object_response(key, snapshot, version).await?;

        Ok(response.total_size_bytes)
    }

    pub async fn head_object(
        &self,
        key: impl AsRef<str>,
        snapshot: Option<&str>,
        version: Option<&str>,
    ) -> Result<ObjectHeadInfo> {
        let key = key.as_ref();
        let response = self.head_object_response(key, snapshot, version).await?;
        Ok(ObjectHeadInfo {
            total_size_bytes: response.total_size_bytes,
            etag: response.etag,
            accept_ranges: response.accept_ranges,
        })
    }

    pub fn head_object_blocking(
        &self,
        key: impl AsRef<str>,
        snapshot: Option<&str>,
        version: Option<&str>,
    ) -> Result<ObjectHeadInfo> {
        let key = key.as_ref().to_string();
        let snapshot = snapshot.map(|value| value.to_string());
        let version = version.map(|value| value.to_string());
        let runtime = blocking_runtime()?;
        runtime.block_on(self.head_object(&key, snapshot.as_deref(), version.as_deref()))
    }

    pub fn get_object_size_blocking(
        &self,
        key: impl AsRef<str>,
        snapshot: Option<&str>,
        version: Option<&str>,
    ) -> Result<u64> {
        let key = key.as_ref().to_string();
        let snapshot = snapshot.map(|value| value.to_string());
        let version = version.map(|value| value.to_string());

        let runtime = blocking_runtime()?;
        runtime.block_on(self.get_object_size(&key, snapshot.as_deref(), version.as_deref()))
    }

    fn client_api_base_url(&self) -> Result<Url> {
        let server_base_url = self.server_base_url();
        let mut url = reqwest::Url::parse(&server_base_url)
            .with_context(|| format!("invalid server URL: {server_base_url}"))?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("api");
            segments.push("v1");
        }

        Ok(url)
    }

    fn store_key_url(&self, key: &str) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        let mut segments = url
            .path_segments_mut()
            .map_err(|_| anyhow!("server URL cannot be a base"))?;
        segments.push("store");
        segments.push(key);
        drop(segments);

        Ok(url)
    }

    fn object_url(&self, object_id: &str) -> Result<Url> {
        let mut url = self.client_api_base_url()?;
        let mut segments = url
            .path_segments_mut()
            .map_err(|_| anyhow!("server URL cannot be a base"))?;
        segments.push("objects");
        segments.push(object_id);
        drop(segments);
        Ok(url)
    }

    fn object_rename_url(&self, object_id: &str) -> Result<Url> {
        let mut url = self.object_url(object_id)?;
        url.path_segments_mut()
            .map_err(|_| anyhow!("server URL cannot be a base"))?
            .push("rename");
        Ok(url)
    }

    fn relative_url(&self, path: &str) -> Result<Url> {
        let path = path.trim();
        if path.is_empty() {
            bail!("relative request path is empty");
        }

        let normalized_path = normalize_client_api_path(path);
        let server_base_url = self.server_base_url();
        let base_url = reqwest::Url::parse(&server_base_url)
            .with_context(|| format!("invalid server URL: {server_base_url}"))?;
        base_url
            .join(normalized_path.trim_start_matches('/'))
            .with_context(|| {
                format!(
                    "failed to build request URL from {} and {}",
                    base_url, normalized_path
                )
            })
    }

    fn store_index_url(&self) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("store");
            segments.push("index");
        }

        Ok(url)
    }

    fn store_labels_url(&self) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("store");
            segments.push("labels");
        }

        Ok(url)
    }

    fn store_versions_url(&self, key: &str) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("versions");
            segments.push(key);
        }

        Ok(url)
    }

    fn store_version_restore_url(&self, key: &str, version_id: &str) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("versions");
            segments.push(key);
            segments.push("restore");
            segments.push(version_id);
        }

        Ok(url)
    }

    fn store_index_change_wait_url(&self) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("store");
            segments.push("index");
            segments.push("changes");
            segments.push("wait");
        }

        Ok(url)
    }

    fn store_rename_url(&self) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("store");
            segments.push("rename");
        }

        Ok(url)
    }

    fn store_copy_url(&self) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("store");
            segments.push("copy");
        }

        Ok(url)
    }

    fn store_delete_url(&self) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("store");
            segments.push("delete");
        }

        Ok(url)
    }

    fn store_restore_url(&self) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("store");
            segments.push("restore");
        }

        Ok(url)
    }

    fn store_upload_session_start_url(&self) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("store");
            segments.push("uploads");
            segments.push("start");
        }

        Ok(url)
    }

    fn store_upload_session_url(&self, upload_id: &str) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("store");
            segments.push("uploads");
            segments.push(upload_id);
        }

        Ok(url)
    }

    fn store_upload_session_chunk_url(&self, upload_id: &str, index: usize) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("store");
            segments.push("uploads");
            segments.push(upload_id);
            segments.push("chunk");
            segments.push(&index.to_string());
        }

        Ok(url)
    }

    fn store_upload_session_complete_url(&self, upload_id: &str) -> Result<Url> {
        let mut url = self.client_api_base_url()?;

        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow!("server URL cannot be a base"))?;
            segments.push("store");
            segments.push("uploads");
            segments.push(upload_id);
            segments.push("complete");
        }

        Ok(url)
    }
}

/// Appends a label filter using the stable comma-separated wire format accepted
/// by the node and web proxy. Commas and backslashes inside label names are
/// escaped so the server can recover each exact label. Empty labels are ignored
/// consistently across the store index and map clients.
fn append_comma_separated_labels(url: &mut Url, parameter: &str, labels: &[String]) {
    let labels = labels
        .iter()
        .map(|label| label.trim())
        .filter(|label| !label.is_empty())
        .map(|label| label.replace('\\', "\\\\").replace(',', "\\,"))
        .collect::<Vec<_>>();
    if !labels.is_empty() {
        url.query_pairs_mut()
            .append_pair(parameter, &labels.join(","));
    }
}

async fn await_download_with_cancellation<T, F>(
    future: F,
    should_cancel: &dyn Fn() -> bool,
    cancel_message: String,
) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    if should_cancel() {
        bail!("{cancel_message}");
    }

    tokio::select! {
        result = future => result,
        _ = wait_for_download_cancellation(should_cancel) => bail!("{cancel_message}"),
    }
}

async fn wait_for_download_cancellation(should_cancel: &dyn Fn() -> bool) {
    loop {
        if should_cancel() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn buffered_response_from_multiplex(
    response: MultiplexBufferedTransportResponse,
) -> Result<BufferedTransportResponse> {
    let status = StatusCode::from_u16(response.status)
        .with_context(|| format!("invalid multiplexed transport status {}", response.status))?;
    let mut headers = HeaderMap::new();
    for header in response.headers {
        let name = HeaderName::from_bytes(header.name.as_bytes())
            .with_context(|| format!("invalid multiplexed header name {}", header.name))?;
        let value = HeaderValue::from_str(&header.value)
            .with_context(|| format!("invalid multiplexed header value for {}", header.name))?;
        headers.append(name, value);
    }
    Ok(BufferedTransportResponse {
        status,
        headers,
        body: Bytes::from(response.body),
    })
}

fn transport_headers_from_relay_headers(headers: &[RelayHttpHeader]) -> Vec<TransportHeader> {
    headers
        .iter()
        .map(|header| TransportHeader {
            name: header.name.clone(),
            value: header.value.clone(),
        })
        .collect()
}

#[derive(Debug, Clone)]
struct StreamedTransportResponseMeta {
    status: StatusCode,
    headers: HeaderMap,
    bytes_written: u64,
}

fn header_map_from_transport_headers(headers: &[TransportHeader]) -> Result<HeaderMap> {
    let mut header_map = HeaderMap::new();
    for header in headers {
        let name = HeaderName::from_bytes(header.name.as_bytes())
            .with_context(|| format!("invalid multiplexed header name {}", header.name))?;
        let value = HeaderValue::from_str(&header.value)
            .with_context(|| format!("invalid multiplexed header value for {}", header.name))?;
        header_map.append(name, value);
    }
    Ok(header_map)
}

async fn read_streaming_transport_response_head<S>(
    stream: &mut S,
) -> Result<(StatusCode, HeaderMap)>
where
    S: futures_util::io::AsyncRead + futures_util::io::AsyncWrite + Unpin,
{
    let response_head = read_transport_response_head(stream)
        .await
        .context("failed reading streamed transport response head")?;
    let status = StatusCode::from_u16(response_head.status).with_context(|| {
        format!(
            "invalid multiplexed transport status {}",
            response_head.status
        )
    })?;
    let headers = header_map_from_transport_headers(&response_head.headers)?;
    Ok((status, headers))
}

fn multiplex_body_stream<S>(stream: S) -> ResponseBodyStream
where
    S: futures_util::io::AsyncRead + futures_util::io::AsyncWrite + Unpin + Send + 'static,
{
    Box::pin(futures_util::stream::try_unfold(
        (stream, vec![0_u8; TRANSPORT_STREAM_COPY_BUFFER_SIZE_BYTES]),
        |(mut stream, mut buffer)| async move {
            let bytes_read = stream.read(&mut buffer).await.map_err(|err| {
                io::Error::other(format!(
                    "failed reading streamed transport response body: {err}"
                ))
            })?;
            if bytes_read == 0 {
                Ok(None)
            } else {
                Ok(Some((
                    Bytes::copy_from_slice(&buffer[..bytes_read]),
                    (stream, buffer),
                )))
            }
        },
    ))
}

async fn read_streaming_transport_response<S>(
    mut stream: S,
    path_kind: ClientEndpointPathKind,
    method: &Method,
    url: &Url,
    response_head_timeout: Option<Duration>,
) -> Result<StreamedRelativePathResponse>
where
    S: futures_util::io::AsyncRead + futures_util::io::AsyncWrite + Unpin + Send + 'static,
{
    let response_head = async { read_streaming_transport_response_head(&mut stream).await };
    let (status, headers) = match response_head_timeout {
        Some(timeout) => match tokio::time::timeout(timeout, response_head).await {
            Ok(response_head) => response_head,
            Err(_) => {
                return Err(multiplex_request_timeout_error(
                    path_kind, method, url, timeout,
                ));
            }
        },
        None => response_head.await,
    }?;
    Ok(StreamedRelativePathResponse {
        status,
        headers,
        body: multiplex_body_stream(stream),
    })
}

fn transport_stream_kind_for_path(path: &str) -> TransportStreamKind {
    let path = strip_client_api_v1_prefix(path);
    if path == "/health" || path.starts_with("/diagnostics/") {
        TransportStreamKind::Diagnostics
    } else {
        TransportStreamKind::Rpc
    }
}

fn validate_web_service_id(service_id: &str) -> Result<()> {
    if service_id.is_empty()
        || service_id.len() > 63
        || !service_id
            .bytes()
            .all(|value| value.is_ascii_lowercase() || value.is_ascii_digit() || value == b'-')
        || service_id.starts_with('-')
        || service_id.ends_with('-')
    {
        bail!("web service id must be a lowercase DNS label");
    }
    Ok(())
}

fn required_transport_header(headers: &[TransportHeader], name: &str) -> Result<String> {
    headers
        .iter()
        .find(|header| header.name.eq_ignore_ascii_case(name))
        .map(|header| header.value.clone())
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow!("web service proxy response omitted {name}"))
}

async fn open_web_service_proxy_stream(
    transport: &ClientTransport,
    identity: &ClientIdentityMaterial,
    connection_name: Option<&str>,
    path: &str,
    headers: &[RelayHttpHeader],
) -> Result<(MultiplexStream, Vec<TransportHeader>)> {
    let session = match transport {
        ClientTransport::DirectHttp { session_pool, .. }
        | ClientTransport::DirectQuic { session_pool, .. } => session_pool
            .ensure_direct_session(
                identity,
                connection_name,
                DirectQuicSetupWaiter::SessionConsumer,
            )
            .await
            .context("failed ensuring direct web service transport session")?,
        ClientTransport::Relay(relay) => relay
            .session_pool
            .ensure_relay_session(PeerIdentity::Device(identity.device_id), connection_name)
            .await
            .with_context(|| {
                format!(
                    "failed ensuring relay web service transport session to node {}",
                    relay.target_node_id
                )
            })?,
    };
    let mut stream = session
        .open_stream()
        .await
        .context("failed opening web service transport stream")?;
    write_transport_request_head(
        &mut stream,
        &TransportRequestHead {
            request_id: Uuid::now_v7().to_string(),
            kind: TransportStreamKind::WebServiceProxy,
            method: Method::CONNECT.as_str().to_string(),
            path: path.to_string(),
            headers: transport_headers_from_relay_headers(headers),
            end_of_stream: false,
        },
    )
    .await
    .context("failed writing web service CONNECT head")?;
    let response = read_transport_response_head(&mut stream)
        .await
        .context("failed reading web service CONNECT response")?;
    if response.status != StatusCode::OK.as_u16() {
        let error = response
            .headers
            .iter()
            .find(|header| header.name.eq_ignore_ascii_case("x-berrykeep-error"))
            .map(|header| header.value.as_str())
            .unwrap_or("node rejected the web service proxy");
        bail!("web service proxy returned {}: {error}", response.status);
    }
    Ok((stream, response.headers))
}

async fn execute_multiplex_streaming_read_request(
    session: &transport_sdk::MultiplexedSession,
    path_kind: ClientEndpointPathKind,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    response_head_timeout: Option<Duration>,
) -> Result<StreamedRelativePathResponse> {
    let request_path = path_and_query(url);
    let mut stream = session
        .open_stream()
        .await
        .context("failed opening streamed object-read transport stream")?;
    write_transport_request_head(
        &mut stream,
        &TransportRequestHead {
            request_id: Uuid::now_v7().to_string(),
            kind: TransportStreamKind::ObjectRead,
            method: method.as_str().to_string(),
            path: request_path,
            headers: transport_headers_from_relay_headers(headers),
            end_of_stream: true,
        },
    )
    .await
    .context("failed writing streamed object-read request head")?;
    stream
        .close()
        .await
        .context("failed closing streamed object-read request body")?;
    read_streaming_transport_response(stream, path_kind, method, url, response_head_timeout).await
}

async fn execute_multiplex_streaming_object_write_request(
    session: &transport_sdk::MultiplexedSession,
    path_kind: ClientEndpointPathKind,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body: &[u8],
    response_head_timeout: Option<Duration>,
) -> Result<BufferedTransportResponse> {
    let request_path = path_and_query(url);
    let mut stream = session
        .open_stream()
        .await
        .context("failed opening streamed object-write transport stream")?;
    write_transport_request_head(
        &mut stream,
        &TransportRequestHead {
            request_id: Uuid::now_v7().to_string(),
            kind: TransportStreamKind::ObjectWrite,
            method: method.as_str().to_string(),
            path: request_path,
            headers: transport_headers_from_relay_headers(headers),
            end_of_stream: body.is_empty(),
        },
    )
    .await
    .context("failed writing streamed object-write request head")?;
    if !body.is_empty() {
        stream
            .write_all(body)
            .await
            .context("failed writing streamed object-write request body")?;
    }
    stream
        .close()
        .await
        .context("failed closing streamed object-write request body")?;
    read_multiplex_buffered_response(&mut stream, path_kind, method, url, response_head_timeout)
        .await
        .context("failed reading streamed object-write response")
}

async fn execute_multiplex_streaming_write_request(
    session: &transport_sdk::MultiplexedSession,
    path_kind: ClientEndpointPathKind,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    mut body_stream: RequestBodyStream,
    response_head_timeout: Option<Duration>,
) -> Result<BufferedTransportResponse> {
    let request_path = path_and_query(url);
    let mut stream = session
        .open_stream()
        .await
        .context("failed opening streamed transport request stream")?;
    write_transport_request_head(
        &mut stream,
        &TransportRequestHead {
            request_id: Uuid::now_v7().to_string(),
            kind: TransportStreamKind::ObjectWrite,
            method: method.as_str().to_string(),
            path: request_path,
            headers: transport_headers_from_relay_headers(headers),
            end_of_stream: false,
        },
    )
    .await
    .context("failed writing streamed transport request head")?;
    while let Some(chunk) = body_stream.next().await {
        let chunk = chunk.context("failed reading streamed request body chunk")?;
        if !chunk.is_empty() {
            stream
                .write_all(chunk.as_ref())
                .await
                .context("failed writing streamed transport request body chunk")?;
        }
    }
    stream
        .close()
        .await
        .context("failed closing streamed transport request body")?;
    read_multiplex_buffered_response(&mut stream, path_kind, method, url, response_head_timeout)
        .await
        .context("failed reading streamed transport response")
}

async fn execute_direct_http_streaming_read_request(
    http: &HttpClient,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    response_head_timeout: Option<Duration>,
) -> Result<StreamedRelativePathResponse> {
    let mut request = http.request(method.clone(), url.clone());
    for header in headers {
        request = request.header(header.name.as_str(), header.value.as_str());
    }
    let response = match response_head_timeout {
        Some(timeout) => tokio::time::timeout(timeout, request.send())
            .await
            .map_err(|_| {
                anyhow!(
                    "direct HTTP {} {} response head timed out after {:?}",
                    method,
                    url,
                    timeout
                )
            })?,
        None => request.send().await,
    }
    .with_context(|| format!("failed to execute streaming {} {}", method, url))?;
    let status = response.status();
    let response_headers = response.headers().clone();
    let url_for_errors = url.clone();
    let body = Box::pin(futures_util::stream::try_unfold(
        response,
        move |mut response| {
            let url_for_errors = url_for_errors.clone();
            async move {
                let chunk = response.chunk().await.map_err(|err| {
                    io::Error::other(format!(
                        "failed reading streaming response chunk for {}: {err}",
                        url_for_errors
                    ))
                })?;
                Ok(chunk.map(|chunk| (chunk, response)))
            }
        },
    ));
    Ok(StreamedRelativePathResponse {
        status,
        headers: response_headers,
        body,
    })
}

#[derive(Clone, Copy)]
struct DirectMultiplexSessionContext<'a> {
    transport_locator: &'a str,
    session_pool: &'a TransportSessionPool,
    identity: &'a ClientIdentityMaterial,
    connection_name: Option<&'a str>,
    direct_quic_setup_waiter: DirectQuicSetupWaiter,
}

struct RelayMultiplexSessionContext<'a> {
    relay: &'a ClientRelayTransport,
    source: PeerIdentity,
    connection_name: Option<&'a str>,
}

#[derive(Debug)]
struct DirectMultiplexRequestTimeout {
    method: String,
    url: String,
    timeout: Duration,
}

impl std::fmt::Display for DirectMultiplexRequestTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "direct multiplex {} {} timed out after {:?}",
            self.method, self.url, self.timeout
        )
    }
}

impl std::error::Error for DirectMultiplexRequestTimeout {}

#[derive(Debug)]
struct RelayMultiplexRequestTimeout {
    method: String,
    url: String,
    timeout: Duration,
}

impl std::fmt::Display for RelayMultiplexRequestTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "relay multiplex {} {} timed out after {:?}",
            self.method, self.url, self.timeout
        )
    }
}

impl std::error::Error for RelayMultiplexRequestTimeout {}

fn is_multiplex_request_timeout(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<DirectMultiplexRequestTimeout>()
            .is_some()
            || cause
                .downcast_ref::<RelayMultiplexRequestTimeout>()
                .is_some()
    })
}

fn multiplex_request_timeout_error(
    path_kind: ClientEndpointPathKind,
    method: &Method,
    url: &Url,
    timeout: Duration,
) -> anyhow::Error {
    match path_kind {
        ClientEndpointPathKind::Direct => DirectMultiplexRequestTimeout {
            method: method.to_string(),
            url: url.to_string(),
            timeout,
        }
        .into(),
        ClientEndpointPathKind::Relay => RelayMultiplexRequestTimeout {
            method: method.to_string(),
            url: url.to_string(),
            timeout,
        }
        .into(),
    }
}

async fn read_multiplex_buffered_response<T>(
    reader: &mut T,
    path_kind: ClientEndpointPathKind,
    method: &Method,
    url: &Url,
    response_head_timeout: Option<Duration>,
) -> Result<BufferedTransportResponse>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    let response_head = match response_head_timeout {
        Some(timeout) => {
            match tokio::time::timeout(timeout, read_transport_response_head(reader)).await {
                Ok(response_head) => response_head,
                Err(_) => {
                    return Err(multiplex_request_timeout_error(
                        path_kind, method, url, timeout,
                    ));
                }
            }
        }
        None => read_transport_response_head(reader).await,
    }
    .context("failed reading multiplex response head")?;

    let mut body = Vec::new();
    reader
        .read_to_end(&mut body)
        .await
        .context("failed reading direct multiplex response body")?;
    buffered_response_from_multiplex(MultiplexBufferedTransportResponse {
        request_id: response_head.request_id,
        status: response_head.status,
        headers: response_head.headers,
        body,
    })
}

async fn execute_direct_multiplex_streaming_read_request(
    direct: DirectMultiplexSessionContext<'_>,
    response_head_timeout: Option<Duration>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
) -> Result<StreamedRelativePathResponse> {
    for attempt in 0..2 {
        let session = direct
            .session_pool
            .ensure_direct_session(
                direct.identity,
                direct.connection_name,
                direct.direct_quic_setup_waiter,
            )
            .await
            .context("failed ensuring direct multiplex session")?;
        let result = execute_multiplex_streaming_read_request(
            session.as_ref(),
            ClientEndpointPathKind::Direct,
            method,
            url,
            headers,
            response_head_timeout,
        )
        .await;
        match result {
            Ok(response) => return Ok(response),
            Err(err) if attempt == 0 && !is_multiplex_request_timeout(&err) => {
                direct.session_pool.invalidate().await;
                tracing::debug!(
                    error = %err,
                    transport_locator = direct.transport_locator,
                    "retrying streamed direct object read after resetting cached session"
                );
            }
            Err(err) => {
                direct.session_pool.invalidate().await;
                return Err(err);
            }
        }
    }

    bail!(
        "streamed direct object read retried without producing a response for {}",
        direct.transport_locator
    )
}

async fn execute_relay_multiplex_streaming_read_request(
    relay: RelayMultiplexSessionContext<'_>,
    response_head_timeout: Option<Duration>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
) -> Result<StreamedRelativePathResponse> {
    for attempt in 0..2 {
        let session = relay
            .relay
            .session_pool
            .ensure_relay_session(relay.source.clone(), relay.connection_name)
            .await
            .with_context(|| {
                format!(
                    "failed ensuring multiplex relay session for target node {}",
                    relay.relay.target_node_id
                )
            })?;
        let result = execute_multiplex_streaming_read_request(
            session.as_ref(),
            ClientEndpointPathKind::Relay,
            method,
            url,
            headers,
            response_head_timeout,
        )
        .await;
        match result {
            Ok(response) => return Ok(response),
            Err(err) if attempt == 0 && !is_multiplex_request_timeout(&err) => {
                relay.relay.session_pool.invalidate().await;
                tracing::debug!(
                    error = %err,
                    target_node_id = %relay.relay.target_node_id,
                    "retrying streamed relay object read after resetting cached session"
                );
            }
            Err(err) => {
                relay.relay.session_pool.invalidate().await;
                return Err(err);
            }
        }
    }

    bail!(
        "streamed relay object read retried without producing a response for target node {}",
        relay.relay.target_node_id
    )
}

async fn execute_direct_multiplex_streaming_object_write_request(
    direct: DirectMultiplexSessionContext<'_>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body: &[u8],
    response_head_timeout: Option<Duration>,
) -> Result<BufferedTransportResponse> {
    for attempt in 0..2 {
        let session = direct
            .session_pool
            .ensure_direct_session(
                direct.identity,
                direct.connection_name,
                direct.direct_quic_setup_waiter,
            )
            .await
            .context("failed ensuring direct multiplex session")?;
        let result = execute_multiplex_streaming_object_write_request(
            session.as_ref(),
            ClientEndpointPathKind::Direct,
            method,
            url,
            headers,
            body,
            response_head_timeout,
        )
        .await;
        match result {
            Ok(response) => return Ok(response),
            Err(err) if attempt == 0 && !is_multiplex_request_timeout(&err) => {
                direct.session_pool.invalidate().await;
                tracing::debug!(
                    error = %err,
                    transport_locator = direct.transport_locator,
                    "retrying streamed direct object write after resetting cached session"
                );
            }
            Err(err) => {
                direct.session_pool.invalidate().await;
                return Err(err);
            }
        }
    }

    bail!(
        "streamed direct object write retried without producing a response for {}",
        direct.transport_locator
    )
}

async fn execute_relay_multiplex_streaming_object_write_request(
    relay: RelayMultiplexSessionContext<'_>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body: &[u8],
    response_head_timeout: Option<Duration>,
) -> Result<BufferedTransportResponse> {
    for attempt in 0..2 {
        let session = relay
            .relay
            .session_pool
            .ensure_relay_session(relay.source.clone(), relay.connection_name)
            .await
            .with_context(|| {
                format!(
                    "failed ensuring multiplex relay session for target node {}",
                    relay.relay.target_node_id
                )
            })?;
        let result = execute_multiplex_streaming_object_write_request(
            session.as_ref(),
            ClientEndpointPathKind::Relay,
            method,
            url,
            headers,
            body,
            response_head_timeout,
        )
        .await;
        match result {
            Ok(response) => return Ok(response),
            Err(err) if attempt == 0 && !is_multiplex_request_timeout(&err) => {
                relay.relay.session_pool.invalidate().await;
                tracing::debug!(
                    error = %err,
                    target_node_id = %relay.relay.target_node_id,
                    "retrying streamed relay object write after resetting cached session"
                );
            }
            Err(err) => {
                relay.relay.session_pool.invalidate().await;
                return Err(err);
            }
        }
    }

    bail!(
        "streamed relay object write retried without producing a response for target node {}",
        relay.relay.target_node_id
    )
}

async fn execute_direct_multiplex_streaming_write_request(
    direct: DirectMultiplexSessionContext<'_>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body_stream: RequestBodyStream,
    response_head_timeout: Option<Duration>,
) -> Result<BufferedTransportResponse> {
    let session = direct
        .session_pool
        .ensure_direct_session(
            direct.identity,
            direct.connection_name,
            direct.direct_quic_setup_waiter,
        )
        .await
        .context("failed ensuring direct multiplex session")?;
    execute_multiplex_streaming_write_request(
        session.as_ref(),
        ClientEndpointPathKind::Direct,
        method,
        url,
        headers,
        body_stream,
        response_head_timeout,
    )
    .await
}

async fn execute_relay_multiplex_streaming_write_request(
    relay: RelayMultiplexSessionContext<'_>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body_stream: RequestBodyStream,
    response_head_timeout: Option<Duration>,
) -> Result<BufferedTransportResponse> {
    let session = relay
        .relay
        .session_pool
        .ensure_relay_session(relay.source, relay.connection_name)
        .await
        .with_context(|| {
            format!(
                "failed ensuring streamed relay session for target node {}",
                relay.relay.target_node_id
            )
        })?;
    execute_multiplex_streaming_write_request(
        session.as_ref(),
        ClientEndpointPathKind::Relay,
        method,
        url,
        headers,
        body_stream,
        response_head_timeout,
    )
    .await
}

async fn execute_direct_multiplex_buffered_request(
    direct: DirectMultiplexSessionContext<'_>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body: &[u8],
    request_timeout: Option<Duration>,
) -> Result<BufferedTransportResponse> {
    let Some(timeout) = request_timeout else {
        return execute_direct_multiplex_buffered_request_without_timeout(
            direct, method, url, headers, body,
        )
        .await;
    };
    let timeout = if timeout == CLIENT_BUFFERED_REQUEST_ATTEMPT_TIMEOUT
        && direct.session_pool.has_cached_session().await
    {
        CLIENT_WARM_MULTIPLEX_REQUEST_TIMEOUT
    } else {
        timeout
    };

    match tokio::time::timeout(
        timeout,
        Box::pin(execute_direct_multiplex_buffered_request_without_timeout(
            direct, method, url, headers, body,
        )),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => {
            direct.session_pool.invalidate().await;
            Err(DirectMultiplexRequestTimeout {
                method: method.to_string(),
                url: url.to_string(),
                timeout,
            }
            .into())
        }
    }
}

async fn execute_direct_multiplex_buffered_request_without_timeout(
    direct: DirectMultiplexSessionContext<'_>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body: &[u8],
) -> Result<BufferedTransportResponse> {
    let request_path = path_and_query(url);
    let request_headers = transport_headers_from_relay_headers(headers);

    for attempt in 0..2 {
        let session = direct
            .session_pool
            .ensure_direct_session(
                direct.identity,
                direct.connection_name,
                direct.direct_quic_setup_waiter,
            )
            .await
            .context("failed ensuring direct multiplex session")?;
        let request = BufferedTransportRequest::new(
            transport_stream_kind_for_path(&request_path),
            method.as_str(),
            request_path.clone(),
            request_headers.clone(),
            body.to_vec(),
        );

        let result = async {
            let mut stream = session
                .open_stream()
                .await
                .context("failed opening direct multiplex request stream")?;
            write_buffered_transport_request(&mut stream, &request)
                .await
                .context("failed writing direct multiplex request")?;
            read_multiplex_buffered_response(
                &mut stream,
                ClientEndpointPathKind::Direct,
                method,
                url,
                None,
            )
            .await
        }
        .await;

        match result {
            Ok(response) => return Ok(response),
            Err(err) if attempt == 0 && !is_multiplex_request_timeout(&err) => {
                direct.session_pool.invalidate().await;
                tracing::debug!(
                    error = %err,
                    transport_locator = direct.transport_locator,
                    "retrying direct multiplex request after resetting cached session"
                );
            }
            Err(err) => {
                direct.session_pool.invalidate().await;
                return Err(err);
            }
        }
    }

    bail!(
        "direct multiplex request retried without producing a response for {}",
        direct.transport_locator
    )
}

async fn execute_relay_multiplex_buffered_request(
    relay: RelayMultiplexSessionContext<'_>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body: &[u8],
    request_timeout: Option<Duration>,
) -> Result<BufferedTransportResponse> {
    let Some(timeout) = request_timeout else {
        return execute_relay_multiplex_buffered_request_without_timeout(
            &relay, method, url, headers, body,
        )
        .await;
    };

    match tokio::time::timeout(
        timeout,
        Box::pin(execute_relay_multiplex_buffered_request_without_timeout(
            &relay, method, url, headers, body,
        )),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => {
            relay.relay.session_pool.invalidate().await;
            Err(RelayMultiplexRequestTimeout {
                method: method.to_string(),
                url: url.to_string(),
                timeout,
            }
            .into())
        }
    }
}

async fn execute_relay_multiplex_buffered_request_without_timeout(
    relay: &RelayMultiplexSessionContext<'_>,
    method: &Method,
    url: &Url,
    headers: &[RelayHttpHeader],
    body: &[u8],
) -> Result<BufferedTransportResponse> {
    let request_path = path_and_query(url);
    let request_headers = transport_headers_from_relay_headers(headers);

    for attempt in 0..2 {
        let session = relay
            .relay
            .session_pool
            .ensure_relay_session(relay.source.clone(), relay.connection_name)
            .await
            .with_context(|| {
                format!(
                    "failed ensuring multiplex relay session for target node {}",
                    relay.relay.target_node_id
                )
            })?;
        let request = BufferedTransportRequest::new(
            transport_stream_kind_for_path(&request_path),
            method.as_str(),
            request_path.clone(),
            request_headers.clone(),
            body.to_vec(),
        );

        let result = async {
            let mut stream = session
                .open_stream()
                .await
                .context("failed opening multiplex relay request stream")?;
            write_buffered_transport_request(&mut stream, &request)
                .await
                .context("failed writing multiplex relay request")?;
            let response = read_buffered_transport_response(&mut stream)
                .await
                .context("failed reading multiplex relay response")?;
            buffered_response_from_multiplex(response)
        }
        .await;

        match result {
            Ok(response) => return Ok(response),
            Err(err) if attempt == 0 => {
                relay.relay.session_pool.invalidate().await;
                tracing::debug!(
                    error = %err,
                    target_node_id = %relay.relay.target_node_id,
                    "retrying multiplex relay request after resetting cached session"
                );
            }
            Err(err) => {
                relay.relay.session_pool.invalidate().await;
                return Err(err);
            }
        }
    }

    bail!(
        "multiplex relay request retried without producing a response for target node {}",
        relay.relay.target_node_id
    )
}

fn json_content_type_header() -> RelayHttpHeader {
    RelayHttpHeader {
        name: "content-type".to_string(),
        value: "application/json".to_string(),
    }
}

fn range_header(start: u64, end_inclusive: u64) -> RelayHttpHeader {
    RelayHttpHeader {
        name: RANGE.as_str().to_string(),
        value: format!("bytes={start}-{end_inclusive}"),
    }
}

fn simple_header(name: HeaderName, value: &str) -> Result<RelayHttpHeader> {
    let header_value =
        HeaderValue::from_str(value).with_context(|| format!("invalid header value for {name}"))?;
    Ok(RelayHttpHeader {
        name: name.as_str().to_string(),
        value: header_value
            .to_str()
            .context("header value must be valid utf-8")?
            .to_string(),
    })
}

fn expected_chunk_size(
    total_size_bytes: u64,
    chunk_size_bytes: usize,
    chunk_count: usize,
    index: usize,
) -> Option<usize> {
    if index >= chunk_count {
        return None;
    }
    if total_size_bytes == 0 {
        return Some(0);
    }
    if index + 1 == chunk_count {
        let remainder = total_size_bytes as usize % chunk_size_bytes;
        return Some(if remainder == 0 {
            chunk_size_bytes
        } else {
            remainder
        });
    }
    Some(chunk_size_bytes)
}

fn upload_session_chunk_refs_for_bytes(data: &[u8]) -> Vec<UploadSessionChunkRef> {
    data.chunks(CHUNK_UPLOAD_SIZE_BYTES)
        .map(|chunk| UploadSessionChunkRef {
            hash: hash_hex(chunk),
            size_bytes: chunk.len(),
        })
        .collect()
}

fn upload_session_chunk_refs_for_file(
    source_path: &Path,
    total_size_bytes: u64,
) -> Result<Vec<UploadSessionChunkRef>> {
    if total_size_bytes == 0 {
        return Ok(Vec::new());
    }

    let mut file = File::open(source_path)
        .with_context(|| format!("failed to open upload source {}", source_path.display()))?;
    let mut remaining = total_size_bytes;
    let mut buffer = vec![0_u8; CHUNK_UPLOAD_SIZE_BYTES];
    let mut chunk_refs = Vec::new();

    while remaining > 0 {
        let next_chunk_size = remaining.min(CHUNK_UPLOAD_SIZE_BYTES as u64) as usize;
        file.read_exact(&mut buffer[..next_chunk_size])
            .with_context(|| {
                format!(
                    "failed to hash upload chunk from source {}",
                    source_path.display()
                )
            })?;
        chunk_refs.push(UploadSessionChunkRef {
            hash: hash_hex(&buffer[..next_chunk_size]),
            size_bytes: next_chunk_size,
        });
        remaining -= next_chunk_size as u64;
    }

    Ok(chunk_refs)
}

fn hash_hex(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

fn upload_result_from_session_complete(
    key: &str,
    session: &UploadSessionView,
    completed: &UploadSessionCompleteResponse,
) -> UploadResult {
    let _ = (
        &completed.snapshot_id,
        &completed.version_id,
        &completed.manifest_hash,
        &completed.state,
        completed.new_chunks,
        completed.dedup_reused_chunks,
        completed.created_new_version,
    );
    UploadResult {
        meta: StorageObjectMeta {
            key: key.to_string(),
            size_bytes: completed.total_size_bytes as usize,
            object_id: (!completed.object_id.is_empty()).then(|| completed.object_id.clone()),
        },
        upload_mode: UploadMode::Chunked,
        chunk_size_bytes: Some(session.chunk_size_bytes),
        chunk_count: Some(session.chunk_count),
    }
}

fn maybe_abort_after_resumable_upload_state_persist(key: &str, state_path: &Path) {
    if !cfg!(debug_assertions) {
        return;
    }

    let crash_key =
        common::legacy_compatibility::var("BERRYKEEP_TEST_CRASH_AFTER_UPLOAD_STATE_KEY").ok();
    if crash_key.as_deref() == Some(key) && state_path.is_file() {
        std::process::abort();
    }
}

fn upload_session_status_from_view(view: UploadSessionView) -> UploadSessionStatus {
    UploadSessionStatus {
        upload_id: view.upload_id,
        key: view.key,
        total_size_bytes: view.total_size_bytes,
        chunk_size_bytes: view.chunk_size_bytes,
        chunk_count: view.chunk_count,
        received_indexes: view.received_indexes,
        completed: view.completed,
    }
}

fn upload_session_complete_info_from_response(
    response: UploadSessionCompleteResponse,
) -> UploadSessionCompleteInfo {
    UploadSessionCompleteInfo {
        snapshot_id: response.snapshot_id,
        version_id: response.version_id,
        manifest_hash: response.manifest_hash,
        state: response.state,
        new_chunks: response.new_chunks,
        dedup_reused_chunks: response.dedup_reused_chunks,
        created_new_version: response.created_new_version,
        total_size_bytes: response.total_size_bytes,
    }
}

fn staged_download_paths(
    staging_root: &Path,
    key: &str,
    snapshot: Option<&str>,
    version: Option<&str>,
) -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf) {
    let stem = staged_download_stem(key, snapshot, version);
    (
        staging_root.join(format!("{stem}.bin")),
        staging_root.join(format!("{stem}.part")),
        staging_root.join(format!("{stem}.json")),
    )
}

fn staged_download_stem(key: &str, snapshot: Option<&str>, version: Option<&str>) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(key.as_bytes());
    hasher.update(&[0]);
    hasher.update(snapshot.unwrap_or_default().as_bytes());
    hasher.update(&[0]);
    hasher.update(version.unwrap_or_default().as_bytes());
    hasher.finalize().to_hex().to_string()
}

fn stream_staged_download_and_cleanup(
    target_path: &Path,
    temp_path: &Path,
    state_path: &Path,
    writer: &mut dyn Write,
    key: &str,
) -> Result<()> {
    let stream_result = (|| -> Result<()> {
        let mut file = File::open(target_path)
            .with_context(|| format!("failed to open staged download {}", target_path.display()))?;
        let mut buffer = vec![0_u8; STAGED_DOWNLOAD_COPY_BUFFER_SIZE_BYTES];
        loop {
            let read = file.read(&mut buffer).with_context(|| {
                format!("failed to read staged download {}", target_path.display())
            })?;
            if read == 0 {
                break;
            }
            writer
                .write_all(&buffer[..read])
                .with_context(|| format!("failed to write staged download output for key={key}"))?;
        }
        writer
            .flush()
            .with_context(|| format!("failed to flush staged download output for key={key}"))?;
        Ok(())
    })();

    if stream_result.is_ok() {
        remove_file_if_exists(target_path)?;
        remove_file_if_exists(temp_path)?;
        remove_file_if_exists(state_path)?;
    }

    stream_result
}

fn load_json_file<T>(path: &Path) -> Result<Option<T>>
where
    T: for<'de> Deserialize<'de>,
{
    match fs::read(path) {
        Ok(payload) => serde_json::from_slice(&payload)
            .with_context(|| format!("failed to parse {}", path.display()))
            .map(Some),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("failed to read {}", path.display())),
    }
}

fn persist_json_file_atomic<T>(path: &Path, value: &T) -> Result<()>
where
    T: Serialize,
{
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    let payload = serde_json::to_vec_pretty(value)
        .with_context(|| format!("failed to encode {}", path.display()))?;
    let temp_path = path.with_extension(format!(
        "{}tmp",
        path.extension()
            .and_then(|value| value.to_str())
            .map(|value| format!("{value}."))
            .unwrap_or_default()
    ));
    fs::write(&temp_path, payload)
        .with_context(|| format!("failed to write {}", temp_path.display()))?;
    fs::rename(&temp_path, path).with_context(|| {
        format!(
            "failed to place transfer state {} into {}",
            temp_path.display(),
            path.display()
        )
    })?;
    Ok(())
}

fn remove_file_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("failed to remove {}", path.display())),
    }
}

fn place_downloaded_file(temp_path: &Path, target_path: &Path) -> Result<()> {
    if let Some(parent) = target_path.parent() {
        fs::create_dir_all(parent).with_context(|| {
            format!(
                "failed to create download target directory {}",
                parent.display()
            )
        })?;
    }
    match fs::remove_file(target_path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to replace {}", target_path.display()));
        }
    }
    fs::rename(temp_path, target_path).with_context(|| {
        format!(
            "failed to place downloaded file {} into {}",
            temp_path.display(),
            target_path.display()
        )
    })
}

fn file_modified_unix_ms(metadata: &fs::Metadata) -> u128 {
    metadata
        .modified()
        .ok()
        .and_then(|value| value.duration_since(UNIX_EPOCH).ok())
        .map(|value| value.as_millis())
        .unwrap_or(0)
}

pub fn normalize_server_base_url(input: &str) -> Result<Url> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(anyhow!("server base URL is empty"));
    }

    let with_scheme = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    };

    let mut normalized =
        Url::parse(&with_scheme).with_context(|| format!("invalid server base URL: {input}"))?;
    if !normalized.path().ends_with('/') {
        let path = format!("{}/", normalized.path());
        normalized.set_path(&path);
    }

    Ok(normalized)
}

fn ensure_missing_folder_markers(entries: &mut Vec<StoreIndexEntry>, scope_prefix: &str) {
    let mut existing = BTreeSet::new();
    for entry in entries.iter() {
        existing.insert(entry.path.clone());
    }

    let scope_segments = scope_prefix
        .trim_matches('/')
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>();
    let mut to_add = BTreeSet::new();
    for entry in entries.iter() {
        let path = entry.path.trim_end_matches('/');
        if path.is_empty() {
            continue;
        }

        let segments: Vec<&str> = path
            .split('/')
            .filter(|segment| !segment.is_empty())
            .collect();
        if segments.len() < 2 {
            continue;
        }
        if !scope_segments.is_empty()
            && (segments.len() <= scope_segments.len()
                || segments[..scope_segments.len()] != scope_segments)
        {
            continue;
        }

        for index in (scope_segments.len() + 1)..segments.len() {
            let marker = format!("{}/", segments[..index].join("/"));
            if !existing.contains(&marker) {
                to_add.insert(marker);
            }
        }
    }

    for marker in to_add {
        if existing.insert(marker.clone()) {
            entries.push(StoreIndexEntry {
                path: marker,
                entry_type: "prefix".to_string(),
                object_id: None,
                labels: Vec::new(),
                labels_resolved: false,
                version: None,
                content_hash: None,
                size_bytes: None,
                modified_at_unix: None,
                content_fingerprint: None,
                media: None,
            });
        }
    }

    let (mut folders, files): (Vec<_>, Vec<_>) = std::mem::take(entries)
        .into_iter()
        .partition(|entry| entry.entry_type == "prefix" || entry.path.ends_with('/'));
    folders.sort_by(|left, right| left.path.cmp(&right.path));
    folders.extend(files);
    *entries = folders;
}

fn synthesize_missing_folder_markers_for_page(
    response: &mut StoreIndexResponse,
    options: &StoreIndexRequestOptions,
) {
    let is_first_page = options.cursor.is_none() && options.offset.unwrap_or(0) == 0;
    if !options.synthesize_missing_folder_markers || !is_first_page {
        return;
    }

    ensure_missing_folder_markers(&mut response.entries, &response.prefix);
    response.entry_count = response.entries.len();
    response.total_entry_count = response.total_entry_count.max(response.entry_count);
}

fn decode_store_index_response(
    response: BufferedTransportResponse,
    options: &StoreIndexRequestOptions,
) -> Result<StoreIndexResponse> {
    if !response.status.is_success() {
        bail!(
            "/store/index returned non-success status: {}",
            response.status
        );
    }

    let mut response = serde_json::from_slice::<StoreIndexResponse>(&response.body)
        .context("failed to parse /store/index response")?;
    synthesize_missing_folder_markers_for_page(&mut response, options);
    Ok(response)
}

fn store_index_view_was_rejected(
    response: &BufferedTransportResponse,
    requested_view: StoreIndexView,
) -> bool {
    if response.status != StatusCode::BAD_REQUEST {
        return false;
    }

    let body = String::from_utf8_lossy(&response.body);
    body.contains("unknown variant") && body.contains(requested_view.as_query_value())
}

fn project_store_index_children_response(
    response: &StoreIndexResponse,
    prefix: Option<&str>,
    requested_options: &StoreIndexRequestOptions,
) -> StoreIndexResponse {
    let normalized_prefix = prefix
        .map(str::trim)
        .map(|value| value.trim_matches('/'))
        .filter(|value| !value.is_empty());

    let is_visible_entry = |entry: &StoreIndexEntry| {
        normalized_prefix.is_none_or(|normalized_prefix| {
            entry.path.trim().trim_matches('/') != normalized_prefix
        })
    };
    let total_entry_count = response
        .entries
        .iter()
        .filter(|entry| is_visible_entry(entry))
        .count();
    let offset = requested_options.offset.unwrap_or(0);
    let limit = requested_options.limit.map(|limit| limit.max(1));
    let page_end = limit
        .map(|limit| offset.saturating_add(limit).min(total_entry_count))
        .unwrap_or(total_entry_count);
    let entries = response
        .entries
        .iter()
        .filter(|entry| is_visible_entry(entry))
        .skip(offset)
        .take(page_end.saturating_sub(offset))
        .cloned()
        .collect::<Vec<_>>();
    StoreIndexResponse {
        prefix: response.prefix.clone(),
        depth: response.depth,
        entry_count: entries.len(),
        total_entry_count,
        offset,
        limit,
        has_more: page_end < total_entry_count,
        next_cursor: None,
        sync_token: response.sync_token.clone(),
        consistency_token: response.consistency_token.clone(),
        media_summary: response.media_summary.clone(),
        entries,
    }
}

fn append_optional_query(url: &mut Url, key: &str, value: Option<&str>) {
    if let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) {
        url.query_pairs_mut().append_pair(key, value);
    }
}

fn path_and_query(url: &Url) -> String {
    match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_string(),
    }
}

fn normalize_client_api_path(path: &str) -> Cow<'_, str> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return Cow::Borrowed(trimmed);
    }

    if trimmed == CLIENT_API_V1_PREFIX || trimmed.starts_with(&format!("{CLIENT_API_V1_PREFIX}/")) {
        return Cow::Borrowed(trimmed);
    }

    let path_with_slash = if trimmed.starts_with('/') {
        trimmed
    } else {
        return Cow::Owned(format!("{CLIENT_API_V1_PREFIX}/{trimmed}"));
    };

    let path_only = path_with_slash
        .split_once('?')
        .map(|(value, _)| value)
        .unwrap_or(path_with_slash);

    if path_only == "/health"
        || path_only.starts_with("/diagnostics/")
        || path_only.starts_with("/transport/")
        || path_only.starts_with("/snapshots")
        || path_only.starts_with("/store/")
        || path_only.starts_with("/versions/")
        || path_only.starts_with("/cluster/")
        || path_only.starts_with("/auth/")
        || path_only.starts_with("/storage/")
        || path_only.starts_with("/media/")
        || path_only.starts_with("/gallery/")
        || path_only.starts_with("/web-services")
        || path_only.starts_with("/maps/")
        || path_only.starts_with("/maintenance/")
    {
        Cow::Owned(format!("{CLIENT_API_V1_PREFIX}{path_with_slash}"))
    } else {
        Cow::Borrowed(path_with_slash)
    }
}

fn strip_client_api_v1_prefix(path: &str) -> &str {
    if let Some(rest) = path.strip_prefix(CLIENT_API_V1_PREFIX)
        && !rest.is_empty()
        && (rest.starts_with('/') || rest.starts_with('?'))
    {
        rest
    } else {
        path
    }
}

fn unix_ts() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn unix_ts_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn snapshot_from_store_index_entries(entries: Vec<StoreIndexEntry>) -> SyncSnapshot {
    let mut remote = Vec::with_capacity(entries.len());

    for entry in entries {
        if let Some(entry) = namespace_entry_from_store_index_entry(entry) {
            remote.push(entry);
        }
    }

    SyncSnapshot {
        local: Vec::new(),
        remote,
    }
}

/// Converts a store-index result without inventing a revision. A file can
/// carry its stable object identity only together with the concrete revision
/// required for a subsequent compare-and-swap mutation.
pub(crate) fn namespace_entry_from_store_index_entry(
    entry: StoreIndexEntry,
) -> Option<NamespaceEntry> {
    if (entry.entry_type == "prefix") || entry.path.ends_with('/') {
        let directory_path = entry.path.trim_end_matches('/').to_string();
        if directory_path.is_empty() {
            return None;
        }

        let revision = entry.version.filter(|value| !value.trim().is_empty());
        let mut directory = NamespaceEntry::directory(directory_path);
        directory.object_id = revision.is_some().then_some(entry.object_id).flatten();
        directory.version = revision;
        directory.content_hash = entry.content_hash;
        directory.content_fingerprint = entry.content_fingerprint;
        directory.size_bytes = entry.size_bytes;
        directory.modified_at_unix = entry.modified_at_unix;
        directory.media = entry.media.map(namespace_media_metadata);
        return Some(directory);
    }

    let revision = entry.version.filter(|value| !value.trim().is_empty());
    let has_cas_baseline = revision.is_some();
    Some(NamespaceEntry {
        path: entry.path,
        kind: EntryKind::File,
        // A response without a concrete revision cannot safely be used for a
        // mutation. Retain neither half of the CAS tuple in the snapshot.
        object_id: has_cas_baseline.then_some(entry.object_id).flatten(),
        version: revision,
        content_hash: entry.content_hash,
        content_fingerprint: entry.content_fingerprint,
        size_bytes: entry.size_bytes,
        modified_at_unix: entry.modified_at_unix,
        media: entry.media.map(namespace_media_metadata),
    })
}

pub fn namespace_media_metadata(media: StoreIndexMedia) -> sync_core::NamespaceMediaMetadata {
    sync_core::NamespaceMediaMetadata {
        media_type: media.media_type,
        mime_type: media.mime_type,
        width: media.width,
        height: media.height,
        orientation: media.orientation,
        taken_at_unix: media.taken_at_unix,
        date_encoded_unix: media.date_encoded_unix,
        duration_millis: media.duration_millis,
        frame_rate_millihertz: media.frame_rate_millihertz,
        total_bitrate_bps: media.total_bitrate_bps,
        codec_name: media.codec_name,
        codec_fourcc: media.codec_fourcc,
        gps: media.gps.map(|gps| sync_core::NamespaceGpsCoordinates {
            latitude: gps.latitude,
            longitude: gps.longitude,
        }),
        photo: media.photo.map(|photo| sync_core::NamespacePhotoMetadata {
            camera_manufacturer: photo.camera_manufacturer,
            camera_model: photo.camera_model,
            lens_manufacturer: photo.lens_manufacturer,
            lens_model: photo.lens_model,
            iso_speed: photo.iso_speed,
            exposure_time_seconds: photo.exposure_time_seconds,
            f_number: photo.f_number,
            focal_length_mm: photo.focal_length_mm,
            flash: photo.flash,
            white_balance: photo.white_balance,
        }),
    }
}

#[cfg(test)]
#[path = "berrykeep_client/tests.rs"]
mod tests;
