use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use client_sdk::berrykeep_client::DownloadRangeRequest;
use client_sdk::{
    ClientConnectionAttempt, ClientConnectionDiagnostics, ClientConnectionRouteSnapshot,
    ClientEndpointDiagnostics, ClientIdentityMaterial, ClientNode, ManagedBerryKeepClient,
    ObjectHeadInfo, RequestedRange, StoreIndexEntry, StoreIndexMediaFilter,
    StoreIndexRequestOptions, StoreIndexResponse, StoreIndexSortOrder, StoreIndexView,
    TitleLatencyMonitor, TitleLatencyProbeConfig, TitleLatencyProbeStatus, VersionGraphSummary,
    enroll_client_connection_blocking,
};
#[cfg(test)]
use client_sdk::{ConnectionBootstrap, EnrolledClientConnection};
use common::StorageObjectMeta;
use mobile_client_core::{
    MobileClient, MobileClientConfiguration, MobileClientOptions, MobileClientSession,
    MobileWebUiCommandResult, MobileWebUiSession, MobileWebUiState, MobileWebUiSurface,
};
use serde::{Deserialize, Serialize};
use std::ffi::{CStr, CString};
use std::future::Future;
use std::os::raw::{c_char, c_int, c_void};
use std::path::PathBuf;
use std::ptr;
use std::sync::{Arc, Mutex, OnceLock};
use tokio::runtime::{Builder, Runtime};
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

const FFI_OK: c_int = 0;
const FFI_ERR: c_int = 1;
const MAX_IOS_FILE_PROVIDER_RANGE_BYTES: usize = 4 * 1024 * 1024;

fn ios_diagnostic_log_buffer() -> Arc<common::logging::LogBuffer> {
    static LOG_BUFFER: OnceLock<Arc<common::logging::LogBuffer>> = OnceLock::new();
    Arc::clone(LOG_BUFFER.get_or_init(|| {
        Arc::new(common::logging::LogBuffer::new(
            common::logging::LogBuffer::MOBILE_DIAGNOSTIC_CAPACITY,
        ))
    }))
}

fn init_ios_tracing() {
    static TRACING_INIT: std::sync::Once = std::sync::Once::new();
    TRACING_INIT.call_once(|| {
        let env_filter = common::logging::env_filter_from_default_env("info");
        let _ = tracing_subscriber::registry()
            .with(env_filter)
            .with(common::logging::compact_fmt_layer())
            .with(common::logging::LogCaptureLayer::new(
                ios_diagnostic_log_buffer(),
            ))
            .try_init();
    });
}

pub struct IosStorageApp {
    runtime: Option<Runtime>,
    _mobile_session: Option<MobileClientSession>,
    sdk: client_sdk::BerryKeepClient,
    managed_client: Option<ManagedBerryKeepClient>,
    client: ClientNode,
    connection_name: Option<String>,
    fallback_title_latency_monitor: Option<Mutex<TitleLatencyMonitor>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AppleItemKind {
    File,
    Directory,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AppleListEntry {
    pub path: String,
    pub item_id: String,
    pub kind: AppleItemKind,
    pub entry_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_head_version_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified_at_unix: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_fingerprint: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AppleListResponse {
    pub prefix: String,
    pub depth: usize,
    pub entry_count: usize,
    pub entries: Vec<AppleListEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppleMetadataResponse {
    pub key: String,
    pub item_id: String,
    pub kind: AppleItemKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_object: Option<ObjectHeadInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_graph: Option<VersionGraphSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApplePutResponse {
    pub meta: StorageObjectMeta,
    pub item_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_graph: Option<VersionGraphSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppleDeleteResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_graph: Option<VersionGraphSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct AppleConnectionAttempt {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_label: Option<String>,
    pub endpoint_locator: String,
    pub path_kind: String,
    pub started_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_unix_ms: Option<u64>,
    pub method: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct AppleEndpointDiagnostics {
    pub path_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iroh_relay_urls: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_successful_iroh_relay_url: Option<String>,
    pub locator: String,
    pub request_base_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_used_unix_ms: Option<u64>,
    pub consecutive_failures: u32,
    pub total_failures: u64,
    pub total_successes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_attempt_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_success_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_failure_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default)]
    pub recent_attempts: Vec<AppleConnectionAttempt>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct AppleConnectionDiagnosticsResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_name: Option<String>,
    pub generated_at_unix_ms: u64,
    #[serde(default)]
    pub endpoints: Vec<AppleEndpointDiagnostics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_success_unix_ms: Option<u64>,
}

impl AppleConnectionAttempt {
    fn from_client_attempt(
        endpoint_locator: &str,
        path_kind: &str,
        value: ClientConnectionAttempt,
    ) -> Self {
        Self {
            source_label: None,
            endpoint_locator: endpoint_locator.to_string(),
            path_kind: path_kind.to_string(),
            started_unix_ms: value.started_unix_ms,
            finished_unix_ms: value.finished_unix_ms,
            method: value.method,
            url: value.url,
            timeout_ms: value.timeout_ms,
            outcome: value.outcome,
            error: value.error,
        }
    }
}

impl AppleEndpointDiagnostics {
    fn from_client_endpoint(value: ClientEndpointDiagnostics) -> Self {
        let endpoint_locator = value.locator.clone();
        let path_kind = value.path_kind.clone();
        Self {
            path_kind: path_kind.clone(),
            target_node_id: value.target_node_id.map(|node_id| node_id.to_string()),
            iroh_relay_urls: value.iroh_relay_urls,
            last_successful_iroh_relay_url: value.last_successful_iroh_relay_url,
            locator: endpoint_locator.clone(),
            request_base_url: value.request_base_url,
            last_used_unix_ms: value.last_used_unix_ms,
            consecutive_failures: value.consecutive_failures,
            total_failures: value.total_failures,
            total_successes: value.total_successes,
            last_attempt_unix_ms: value.last_attempt_unix_ms,
            last_success_unix_ms: value.last_success_unix_ms,
            last_failure_unix_ms: value.last_failure_unix_ms,
            last_error: value.last_error,
            recent_attempts: value
                .recent_attempts
                .into_iter()
                .map(|attempt| {
                    AppleConnectionAttempt::from_client_attempt(
                        &endpoint_locator,
                        &path_kind,
                        attempt,
                    )
                })
                .collect(),
        }
    }
}

impl AppleConnectionDiagnosticsResponse {
    fn from_snapshot(
        connection_name: Option<String>,
        diagnostics: ClientConnectionDiagnostics,
    ) -> Self {
        Self {
            connection_name,
            generated_at_unix_ms: diagnostics.generated_at_unix_ms,
            endpoints: diagnostics
                .endpoints
                .into_iter()
                .map(AppleEndpointDiagnostics::from_client_endpoint)
                .collect(),
            last_success_unix_ms: diagnostics.last_success_unix_ms,
        }
    }
}

#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct BerryKeepIosBytes {
    pub data: *mut u8,
    pub len: usize,
    pub capacity: usize,
}

/// Compatibility type alias for clients compiled against the former Rust API.
#[deprecated(note = "use BerryKeepIosBytes")]
pub type IronmeshIosBytes = BerryKeepIosBytes;

impl IosStorageApp {
    pub fn new(connection_input: impl Into<String>) -> Result<Self> {
        Self::configured(connection_input, None, None, None)
    }

    pub fn configured(
        connection_input: impl Into<String>,
        server_ca_pem: Option<String>,
        client_identity_json: Option<String>,
        connection_name: Option<String>,
    ) -> Result<Self> {
        init_ios_tracing();
        let connection_name = normalize_optional_string(connection_name);
        let mobile_session = ios_mobile_client()?.connect_input(
            connection_input.into(),
            server_ca_pem,
            client_identity_json,
        )?;
        let mut sdk = mobile_session.base_client();

        if let Some(name) = connection_name.as_ref() {
            sdk = sdk.with_connection_name(name.clone());
        }

        Self::with_configured_sdk(
            None,
            sdk,
            connection_name,
            mobile_session.managed_client(),
            Some(mobile_session),
        )
    }

    pub fn configured_from_bootstrap(
        bootstrap_json: impl Into<String>,
        client_identity_json: Option<String>,
    ) -> Result<Self> {
        Self::configured(bootstrap_json, None, client_identity_json, None)
    }

    pub fn with_sdk(
        sdk: client_sdk::BerryKeepClient,
        _client_identity: Option<ClientIdentityMaterial>,
        connection_name: Option<String>,
    ) -> Result<Self> {
        Self::with_configured_sdk(Some(build_runtime()?), sdk, connection_name, None, None)
    }

    fn with_configured_sdk(
        runtime: Option<Runtime>,
        sdk: client_sdk::BerryKeepClient,
        connection_name: Option<String>,
        managed_client: Option<ManagedBerryKeepClient>,
        mobile_session: Option<MobileClientSession>,
    ) -> Result<Self> {
        let client = match (mobile_session.as_ref(), connection_name.as_ref()) {
            (Some(session), Some(connection_name)) => session.client_node(connection_name.clone()),
            (Some(session), None) => session.base_client_node(),
            (None, _) => ClientNode::with_client(sdk.clone()),
        };
        let fallback_title_latency_monitor = mobile_session
            .is_none()
            .then(|| Mutex::new(TitleLatencyMonitor::disabled()));
        Ok(Self {
            runtime,
            _mobile_session: mobile_session,
            sdk,
            managed_client,
            client,
            connection_name,
            fallback_title_latency_monitor,
        })
    }

    fn block_on<F>(&self, future: F) -> F::Output
    where
        F: Future,
    {
        match self._mobile_session.as_ref() {
            Some(session) => session.block_on(future),
            None => self
                .runtime
                .as_ref()
                .expect("an injected iOS SDK owns a runtime")
                .block_on(future),
        }
    }

    pub fn put(&self, key: impl Into<String>, data: Vec<u8>) -> Result<ApplePutResponse> {
        self.put_with_expected_revision(key, data, None)
    }

    pub fn put_with_expected_revision(
        &self,
        key: impl Into<String>,
        data: Vec<u8>,
        expected_revision: Option<&str>,
    ) -> Result<ApplePutResponse> {
        let key = key.into();
        self.block_on(self.put_async(key, data, expected_revision))
    }

    pub fn fetch(&self, key: impl AsRef<str>) -> Result<Vec<u8>> {
        let key = key.as_ref().to_string();
        self.block_on(self.fetch_async(key))
    }

    pub fn object_size(
        &self,
        key: impl AsRef<str>,
        snapshot: Option<&str>,
        version: Option<&str>,
    ) -> Result<u64> {
        self.block_on(self.sdk.get_object_size(key.as_ref(), snapshot, version))
    }

    pub fn fetch_range(
        &self,
        key: impl AsRef<str>,
        offset: u64,
        length: usize,
        snapshot: Option<&str>,
        version: Option<&str>,
    ) -> Result<Vec<u8>> {
        anyhow::ensure!(
            length <= MAX_IOS_FILE_PROVIDER_RANGE_BYTES,
            "range length exceeds the iOS File Provider limit"
        );
        let mut bytes = Vec::with_capacity(length);
        let mut on_progress = |_progress| {};
        let should_cancel = || false;
        let report = self.block_on(self.sdk.download_range_to_writer_with_progress(
            DownloadRangeRequest {
                key: key.as_ref(),
                snapshot,
                version,
                object_id: None,
                range: RequestedRange {
                    offset,
                    length: length as u64,
                },
            },
            &mut bytes,
            &mut on_progress,
            &should_cancel,
        ))?;
        anyhow::ensure!(
            report.bytes_downloaded == length as u64 && bytes.len() == length,
            "range response size mismatch: requested={length} reported={} actual={}",
            report.bytes_downloaded,
            bytes.len()
        );
        Ok(bytes)
    }

    pub fn fetch_relative_path(&self, path: impl AsRef<str>) -> Result<Vec<u8>> {
        let path = path.as_ref().to_string();
        self.block_on(async {
            let response = self.sdk.get_relative_path(&path).await?;
            if !response.status.is_success() {
                bail!("{path} returned non-success status: {}", response.status);
            }
            Ok(response.body.to_vec())
        })
    }

    pub fn list(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
    ) -> Result<AppleListResponse> {
        self.block_on(self.list_async(prefix, depth, snapshot))
    }

    pub fn metadata(&self, key: impl AsRef<str>) -> Result<AppleMetadataResponse> {
        let key = key.as_ref().to_string();
        self.block_on(self.metadata_async(key))
    }

    pub fn delete_path(&self, key: impl AsRef<str>) -> Result<()> {
        let key = key.as_ref().to_string();
        self.block_on(self.client.delete_path(key))
    }

    pub fn move_path(
        &self,
        from_path: impl Into<String>,
        to_path: impl Into<String>,
        overwrite: bool,
    ) -> Result<()> {
        self.move_path_with_expected_revision(from_path, to_path, overwrite, None)
    }

    pub fn move_path_with_expected_revision(
        &self,
        from_path: impl Into<String>,
        to_path: impl Into<String>,
        overwrite: bool,
        expected_revision: Option<&str>,
    ) -> Result<()> {
        let from_path = from_path.into();
        let to_path = to_path.into();
        self.block_on(self.client.rename_path_with_expected_revision(
            from_path,
            to_path,
            overwrite,
            expected_revision,
        ))
    }

    pub fn web_gui_html(&self) -> String {
        web_ui_backend::assets::app_html()
    }

    pub fn connection_diagnostics(&self) -> AppleConnectionDiagnosticsResponse {
        AppleConnectionDiagnosticsResponse::from_snapshot(
            self.connection_name.clone(),
            self.sdk.connection_diagnostics(),
        )
    }

    pub fn connection_route_snapshot(&self, refresh: bool) -> ClientConnectionRouteSnapshot {
        if refresh {
            if let Some(managed_client) = self.managed_client.as_ref() {
                let _ = self.block_on(
                    managed_client
                        .refresh_routes(client_sdk::RouteRefreshReason::ExplicitDiagnosticRequest),
                );
            }
            self.block_on(self.sdk.refresh_connection_route_snapshot())
        } else {
            self.sdk.connection_route_snapshot()
        }
    }

    pub fn notify_foregrounded(&self) {
        tracing::info!(
            event = "foreground_runtime_started",
            platform = "ios",
            runtime_kind = "rust_tokio",
            lifecycle = "foregrounded",
            connection_name = ?self.connection_name,
            "foreground_runtime_started"
        );
        if let Some(managed_client) = self.managed_client.as_ref() {
            let _ = self.block_on(managed_client.notify_foregrounded());
        }
    }

    pub fn take_client_identity_update_json(&self) -> Result<Option<String>> {
        self.managed_client
            .as_ref()
            .and_then(ManagedBerryKeepClient::take_identity_update)
            .map(|identity| identity.to_json_pretty())
            .transpose()
    }

    /// Returns a serialized bootstrap update containing an authenticated
    /// cluster-managed Rendezvous contact list. The Swift/App Group owner
    /// persists it beside the original immutable bootstrap bundle.
    pub fn take_connection_bootstrap_update_json(&self) -> Result<Option<String>> {
        self.managed_client
            .as_ref()
            .and_then(ManagedBerryKeepClient::take_connection_bootstrap_update)
            .map(|bootstrap| bootstrap.to_json_pretty())
            .transpose()
    }

    pub fn configure_title_latency_monitor(
        &self,
        config: TitleLatencyProbeConfig,
    ) -> Result<TitleLatencyProbeStatus> {
        if let Some(session) = self._mobile_session.as_ref() {
            return ios_mobile_client()?
                .configure_title_latency_monitor(session.configuration().clone(), config);
        }

        let next_monitor = TitleLatencyMonitor::start(self.sdk.clone(), config)?;
        let status = next_monitor.status();
        *self
            .fallback_title_latency_monitor
            .as_ref()
            .expect("an injected iOS SDK owns a latency monitor")
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = next_monitor;
        Ok(status)
    }

    pub fn title_latency_status(&self) -> TitleLatencyProbeStatus {
        if self._mobile_session.is_some() {
            return ios_mobile_client()
                .expect("a configured iOS session has an initialized mobile client")
                .title_latency_status();
        }

        self.fallback_title_latency_monitor
            .as_ref()
            .expect("an injected iOS SDK owns a latency monitor")
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .status()
    }

    pub fn store_index_with_options(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
        options: StoreIndexRequestOptions,
    ) -> Result<StoreIndexResponse> {
        self.block_on(
            self.sdk
                .store_index_with_options(prefix, depth, snapshot, options),
        )
    }

    async fn put_async(
        &self,
        key: String,
        data: Vec<u8>,
        expected_revision: Option<&str>,
    ) -> Result<ApplePutResponse> {
        let meta = self
            .client
            .put_with_expected_revision(key.clone(), Bytes::from(data), expected_revision)
            .await?;
        let version_graph = self.client.list_versions(&key).await?;
        let object_id = version_graph.as_ref().map(|graph| graph.object_id.clone());
        let item_id = apple_item_id_for_file(&key, object_id.as_deref());

        Ok(ApplePutResponse {
            meta,
            item_id,
            object_id,
            version_graph,
        })
    }

    async fn fetch_async(&self, key: String) -> Result<Vec<u8>> {
        Ok(self.client.get_cached_or_fetch(&key).await?.to_vec())
    }

    async fn list_async(
        &self,
        prefix: Option<&str>,
        depth: usize,
        snapshot: Option<&str>,
    ) -> Result<AppleListResponse> {
        let response = self
            .sdk
            .store_index_with_view(prefix, depth, snapshot, Some(StoreIndexView::Children))
            .await?;
        let mut entries = Vec::with_capacity(response.entries.len());

        for entry in response.entries {
            entries.push(self.enrich_store_index_entry(entry).await?);
        }

        Ok(AppleListResponse {
            prefix: response.prefix,
            depth: response.depth,
            entry_count: entries.len(),
            entries,
        })
    }

    async fn metadata_async(&self, key: String) -> Result<AppleMetadataResponse> {
        let version_graph = self.client.list_versions(&key).await?;
        let head_object = self.client.head_object(&key, None, None).await.ok();
        let object_id = version_graph.as_ref().map(|graph| graph.object_id.clone());
        let kind = apple_item_kind_for_key(&key);
        let item_id = match kind {
            AppleItemKind::Directory => apple_item_id_for_directory(&key),
            AppleItemKind::File => apple_item_id_for_file(&key, object_id.as_deref()),
        };

        Ok(AppleMetadataResponse {
            key,
            item_id,
            kind,
            object_id,
            head_object,
            version_graph,
        })
    }

    async fn enrich_store_index_entry(&self, entry: StoreIndexEntry) -> Result<AppleListEntry> {
        let kind = apple_item_kind_for_store_index_entry(&entry);
        let (object_id, preferred_head_version_id) = if matches!(kind, AppleItemKind::File) {
            match self.client.list_versions(&entry.path).await? {
                Some(version_graph) => (
                    Some(version_graph.object_id.clone()),
                    version_graph.preferred_head_version_id,
                ),
                None => (None, None),
            }
        } else {
            (None, None)
        };

        let item_id = match kind {
            AppleItemKind::Directory => apple_item_id_for_directory(&entry.path),
            AppleItemKind::File => apple_item_id_for_file(&entry.path, object_id.as_deref()),
        };

        Ok(AppleListEntry {
            path: entry.path,
            item_id,
            kind,
            entry_type: entry.entry_type,
            object_id,
            preferred_head_version_id,
            version: entry.version,
            content_hash: entry.content_hash,
            size_bytes: entry.size_bytes,
            modified_at_unix: entry.modified_at_unix,
            content_fingerprint: entry.content_fingerprint,
        })
    }
}

fn ios_mobile_client() -> Result<&'static MobileClient> {
    static CLIENT: OnceLock<std::result::Result<MobileClient, String>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            let mut options = MobileClientOptions::new("ios");
            options.web_ui_log_buffer = Some(ios_diagnostic_log_buffer());
            MobileClient::new(options).map_err(|error| format!("{error:#}"))
        })
        .as_ref()
        .map_err(|message| anyhow!(message.clone()))
}

fn start_embedded_web_ui(
    bootstrap_json: String,
    server_ca_pem: Option<String>,
    client_identity_json: Option<String>,
    _cache_root: PathBuf,
    surface: MobileWebUiSurface,
) -> Result<MobileWebUiSession> {
    start_embedded_web_ui_command(bootstrap_json, server_ca_pem, client_identity_json, surface)?
        .into_started_session(surface)
}

fn start_embedded_web_ui_command(
    bootstrap_json: String,
    server_ca_pem: Option<String>,
    client_identity_json: Option<String>,
    surface: MobileWebUiSurface,
) -> Result<MobileWebUiCommandResult> {
    init_ios_tracing();
    let configuration =
        MobileClientConfiguration::new(bootstrap_json, server_ca_pem, client_identity_json)?;
    Ok(ios_mobile_client()?.start_web_ui(configuration, surface))
}

fn stop_embedded_web_ui() -> Result<MobileWebUiCommandResult> {
    Ok(ios_mobile_client()?.stop_web_ui(MobileWebUiSurface::WebUi))
}

fn stop_embedded_web_ui_surface(surface: MobileWebUiSurface) -> Result<MobileWebUiCommandResult> {
    Ok(ios_mobile_client()?.stop_web_ui(surface))
}

fn parse_web_ui_surface(value: &str) -> Result<MobileWebUiSurface> {
    match value.trim() {
        "web_ui" => Ok(MobileWebUiSurface::WebUi),
        "gallery_map" => Ok(MobileWebUiSurface::GalleryMap),
        other => bail!("unsupported embedded Web UI surface: {other}"),
    }
}

fn abort_embedded_web_ui() -> Result<MobileWebUiCommandResult> {
    Ok(ios_mobile_client()?.abort_web_ui())
}

fn embedded_web_ui_state() -> Result<MobileWebUiState> {
    Ok(ios_mobile_client()?.web_ui_state())
}

pub fn create_handle(
    connection_input: impl Into<String>,
    server_ca_pem: Option<String>,
    client_identity_json: Option<String>,
    connection_name: Option<String>,
) -> Result<*mut c_void> {
    let facade = IosStorageApp::configured(
        connection_input,
        server_ca_pem,
        client_identity_json,
        connection_name,
    )?;
    Ok(Box::into_raw(Box::new(facade)) as *mut c_void)
}

#[allow(unsafe_code)]
pub fn free_handle(handle: *mut c_void) {
    if handle.is_null() {
        return;
    }

    unsafe {
        drop(Box::from_raw(handle as *mut IosStorageApp));
    }
}

#[allow(unsafe_code)]
fn list_json(
    handle: *mut c_void,
    prefix: Option<&str>,
    depth: usize,
    snapshot: Option<&str>,
) -> Result<String> {
    let app = unsafe { handle_to_app(handle)? };
    serde_json::to_string(&app.list(prefix, depth, snapshot)?)
        .context("failed to serialize Apple list response")
}

#[allow(unsafe_code)]
fn metadata_json(handle: *mut c_void, key: impl AsRef<str>) -> Result<String> {
    let app = unsafe { handle_to_app(handle)? };
    serde_json::to_string(&app.metadata(key)?)
        .context("failed to serialize Apple metadata response")
}

#[allow(unsafe_code)]
#[allow(clippy::too_many_arguments)]
fn store_index_with_options_json(
    handle: *mut c_void,
    prefix: Option<&str>,
    depth: usize,
    snapshot: Option<&str>,
    view: Option<&str>,
    offset: Option<usize>,
    limit: Option<usize>,
    sort: Option<&str>,
    media_filter: Option<&str>,
    captured_from_unix: Option<u64>,
    captured_until_unix: Option<u64>,
    exclude_labels: Vec<String>,
) -> Result<String> {
    let app = unsafe { handle_to_app(handle)? };
    let view = parse_store_index_view(view)?;
    let options = StoreIndexRequestOptions {
        view,
        cursor: None,
        page_size: None,
        offset,
        limit,
        sort: parse_store_index_sort_order(sort)?,
        media_filter: parse_store_index_media_filter(media_filter)?,
        captured_from_unix,
        captured_until_unix,
        viewport: None,
        require_labels: Vec::new(),
        exclude_labels,
        synthesize_missing_folder_markers: matches!(
            view,
            Some(StoreIndexView::Tree | StoreIndexView::Children)
        ) && offset.is_none()
            && limit.is_none()
            && sort.is_none()
            && media_filter.is_none(),
    };
    serde_json::to_string(&app.store_index_with_options(prefix, depth, snapshot, options)?)
        .context("failed to serialize Apple store index response")
}

#[allow(unsafe_code)]
fn fetch_bytes(handle: *mut c_void, key: impl AsRef<str>) -> Result<Vec<u8>> {
    let app = unsafe { handle_to_app(handle)? };
    app.fetch(key)
}

#[allow(unsafe_code)]
fn object_size(
    handle: *mut c_void,
    key: impl AsRef<str>,
    snapshot: Option<&str>,
    version: Option<&str>,
) -> Result<u64> {
    let app = unsafe { handle_to_app(handle)? };
    app.object_size(key, snapshot, version)
}

#[allow(unsafe_code)]
fn fetch_range_bytes(
    handle: *mut c_void,
    key: impl AsRef<str>,
    offset: u64,
    length: usize,
    snapshot: Option<&str>,
    version: Option<&str>,
) -> Result<Vec<u8>> {
    let app = unsafe { handle_to_app(handle)? };
    app.fetch_range(key, offset, length, snapshot, version)
}

#[allow(unsafe_code)]
fn fetch_relative_bytes(handle: *mut c_void, path: impl AsRef<str>) -> Result<Vec<u8>> {
    let app = unsafe { handle_to_app(handle)? };
    app.fetch_relative_path(path)
}

#[allow(unsafe_code)]
fn put_json(handle: *mut c_void, key: impl Into<String>, data: Vec<u8>) -> Result<String> {
    put_with_expected_revision_json(handle, key, data, None)
}

#[allow(unsafe_code)]
fn put_with_expected_revision_json(
    handle: *mut c_void,
    key: impl Into<String>,
    data: Vec<u8>,
    expected_revision: Option<&str>,
) -> Result<String> {
    let app = unsafe { handle_to_app(handle)? };
    serde_json::to_string(&app.put_with_expected_revision(key, data, expected_revision)?)
        .context("failed to serialize Apple put response")
}

#[allow(unsafe_code)]
fn delete_path(handle: *mut c_void, key: impl AsRef<str>) -> Result<()> {
    let app = unsafe { handle_to_app(handle)? };
    app.delete_path(key)
}

#[allow(unsafe_code)]
fn delete_with_expected_revision_json(
    handle: *mut c_void,
    key: impl Into<String>,
    expected_revision: Option<&str>,
) -> Result<String> {
    let app = unsafe { handle_to_app(handle)? };
    let key = key.into();
    app.block_on(async {
        app.client
            .delete_path_with_expected_revision(key.clone(), expected_revision)
            .await?;
        let version_graph = app.client.list_versions(&key).await?;
        serde_json::to_string(&AppleDeleteResponse { version_graph })
            .context("failed to serialize Apple delete response")
    })
}

#[allow(unsafe_code)]
fn move_path(
    handle: *mut c_void,
    from_path: impl Into<String>,
    to_path: impl Into<String>,
    overwrite: bool,
) -> Result<()> {
    move_path_with_expected_revision(handle, from_path, to_path, overwrite, None)
}

#[allow(unsafe_code)]
fn move_path_with_expected_revision(
    handle: *mut c_void,
    from_path: impl Into<String>,
    to_path: impl Into<String>,
    overwrite: bool,
    expected_revision: Option<&str>,
) -> Result<()> {
    let app = unsafe { handle_to_app(handle)? };
    app.move_path_with_expected_revision(from_path, to_path, overwrite, expected_revision)
}

#[allow(unsafe_code)]
fn connection_diagnostics_json(handle: *mut c_void) -> Result<String> {
    let app = unsafe { handle_to_app(handle)? };
    serde_json::to_string(&app.connection_diagnostics())
        .context("failed to serialize Apple connection diagnostics")
}

#[allow(unsafe_code)]
fn connection_route_snapshot_json(handle: *mut c_void, refresh: bool) -> Result<String> {
    let app = unsafe { handle_to_app(handle)? };
    serde_json::to_string(&app.connection_route_snapshot(refresh))
        .context("failed to serialize Apple connection route snapshot")
}

#[allow(unsafe_code)]
fn notify_foregrounded(handle: *mut c_void) -> Result<()> {
    let app = unsafe { handle_to_app(handle)? };
    app.notify_foregrounded();
    Ok(())
}

#[allow(unsafe_code)]
fn take_client_identity_update_json(handle: *mut c_void) -> Result<String> {
    let app = unsafe { handle_to_app(handle)? };
    Ok(app.take_client_identity_update_json()?.unwrap_or_default())
}

#[allow(unsafe_code)]
fn take_connection_bootstrap_update_json(handle: *mut c_void) -> Result<String> {
    let app = unsafe { handle_to_app(handle)? };
    Ok(app
        .take_connection_bootstrap_update_json()?
        .unwrap_or_default())
}

#[allow(unsafe_code)]
fn configure_title_latency_monitor_json(
    handle: *mut c_void,
    enabled: bool,
    period_seconds: u64,
) -> Result<String> {
    let app = unsafe { handle_to_app(handle)? };
    let status = app.configure_title_latency_monitor(TitleLatencyProbeConfig {
        enabled,
        period_seconds,
    })?;
    serde_json::to_string(&status).context("failed to serialize Apple title latency status")
}

#[allow(unsafe_code)]
fn title_latency_status_json(handle: *mut c_void) -> Result<String> {
    let app = unsafe { handle_to_app(handle)? };
    serde_json::to_string(&app.title_latency_status())
        .context("failed to serialize Apple title latency status")
}

fn stop_title_latency_monitor() -> Result<()> {
    let _ = ios_mobile_client()?.stop_title_latency_monitor();
    Ok(())
}

pub fn enroll_connection_input_json(
    connection_input: impl AsRef<str>,
    device_id_override: Option<&str>,
    device_label_override: Option<&str>,
) -> Result<String> {
    init_ios_tracing();
    let connection = enroll_client_connection_blocking(
        connection_input.as_ref(),
        device_id_override,
        device_label_override,
    )?;
    serde_json::to_string(&connection).context("failed to serialize Apple enrolled connection")
}

pub fn web_gui_html() -> String {
    web_ui_backend::assets::app_html()
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_create(
    connection_input: *const c_char,
    server_ca_pem: *const c_char,
    client_identity_json: *const c_char,
    out_error: *mut *mut c_char,
) -> *mut c_void {
    berrykeep_ios_facade_create_named(
        connection_input,
        server_ca_pem,
        client_identity_json,
        ptr::null(),
        out_error,
    )
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_create_named(
    connection_input: *const c_char,
    server_ca_pem: *const c_char,
    client_identity_json: *const c_char,
    connection_name: *const c_char,
    out_error: *mut *mut c_char,
) -> *mut c_void {
    init_ios_tracing();
    clear_error(out_error);
    let result = (|| -> Result<*mut c_void> {
        let connection_input = required_c_string(connection_input, "connection_input")?;
        let server_ca_pem = optional_c_string(server_ca_pem)?;
        let client_identity_json = optional_c_string(client_identity_json)?;
        let connection_name = optional_c_string(connection_name)?;
        create_handle(
            connection_input,
            server_ca_pem,
            client_identity_json,
            connection_name,
        )
    })();

    match result {
        Ok(handle) => handle,
        Err(err) => {
            write_error(out_error, err);
            ptr::null_mut()
        }
    }
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_free(handle: *mut c_void) {
    free_handle(handle);
}

/// # Safety
///
/// `value` must be a pointer previously returned by this library via
/// `CString::into_raw`, and it must not be freed more than once.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn berrykeep_ios_string_free(value: *mut c_char) {
    if value.is_null() {
        return;
    }

    unsafe {
        drop(CString::from_raw(value));
    }
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_bytes_free(value: BerryKeepIosBytes) {
    if value.data.is_null() && value.len == 0 && value.capacity == 0 {
        return;
    }

    unsafe {
        drop(Vec::from_raw_parts(value.data, value.len, value.capacity));
    }
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_diagnostic_log(
    out_log: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    init_ios_tracing();
    clear_string_out(out_log);
    clear_error(out_error);
    run_ffi_string_result(out_log, out_error, || {
        Ok(ios_diagnostic_log_buffer().render_text())
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_list_json(
    handle: *mut c_void,
    prefix: *const c_char,
    depth: usize,
    snapshot: *const c_char,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        let prefix = optional_c_string(prefix)?;
        let snapshot = optional_c_string(snapshot)?;
        list_json(handle, prefix.as_deref(), depth, snapshot.as_deref())
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_metadata_json(
    handle: *mut c_void,
    key: *const c_char,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        metadata_json(handle, required_c_string(key, "key")?)
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_store_index_with_options_json(
    handle: *mut c_void,
    prefix: *const c_char,
    depth: usize,
    snapshot: *const c_char,
    view: *const c_char,
    offset: isize,
    limit: isize,
    sort: *const c_char,
    media_filter: *const c_char,
    captured_from_unix: u64,
    captured_until_unix: u64,
    exclude_labels: *const c_char,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        let prefix = optional_c_string(prefix)?;
        let snapshot = optional_c_string(snapshot)?;
        let view = optional_c_string(view)?;
        let sort = optional_c_string(sort)?;
        let media_filter = optional_c_string(media_filter)?;
        let exclude_labels = optional_c_string(exclude_labels)?
            .map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|label| !label.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let offset = if offset < 0 {
            None
        } else {
            Some(offset as usize)
        };
        let limit = if limit < 0 {
            None
        } else {
            Some(limit as usize)
        };
        store_index_with_options_json(
            handle,
            prefix.as_deref(),
            depth,
            snapshot.as_deref(),
            view.as_deref(),
            offset,
            limit,
            sort.as_deref(),
            media_filter.as_deref(),
            (captured_from_unix != u64::MAX).then_some(captured_from_unix),
            (captured_until_unix != u64::MAX).then_some(captured_until_unix),
            exclude_labels,
        )
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
/// Replaces the XMP-sidecar labels for one media path.
///
/// # Safety
///
/// `handle` must be a live handle returned by this facade. `key` and
/// `labels_json` must each point to valid, NUL-terminated UTF-8 strings for
/// the duration of the call. When non-null, `out_error` must point to writable
/// storage for a C string pointer owned by this facade.
pub unsafe extern "C" fn berrykeep_ios_facade_set_media_labels_json(
    handle: *mut c_void,
    key: *const c_char,
    labels_json: *const c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_error(out_error);
    run_ffi_unit_result(out_error, || {
        let app = unsafe { handle_to_app(handle)? };
        let key = required_c_string(key, "key")?;
        let labels_json = required_c_string(labels_json, "labels_json")?;
        let labels = serde_json::from_str::<Vec<String>>(&labels_json)
            .context("failed to parse media label JSON")?;
        app.sdk.set_media_labels_blocking(key, labels)
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_connection_diagnostics_json(
    handle: *mut c_void,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || connection_diagnostics_json(handle))
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_connection_route_snapshot_json(
    handle: *mut c_void,
    refresh: c_int,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        connection_route_snapshot_json(handle, refresh != 0)
    })
}

/// Gives a suspended iOS client an opportunistic shared-route refresh when the
/// app returns to the foreground. It does not create a permanent background task.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_notify_foregrounded(
    handle: *mut c_void,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_error(out_error);
    match notify_foregrounded(handle) {
        Ok(()) => FFI_OK,
        Err(error) => {
            write_error(out_error, error);
            FFI_ERR
        }
    }
}

/// Returns a renewed serialized identity once for the Swift/App Group owner to
/// persist. An empty string means that no renewal has occurred since the previous
/// call; the in-memory managed client remains usable either way.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_take_client_identity_update_json(
    handle: *mut c_void,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        take_client_identity_update_json(handle)
    })
}

/// Returns a serialized bootstrap update once for the Swift/App Group owner to
/// persist. It only contains a list returned by the authenticated cluster API;
/// an empty string means that no new version has been learned.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_take_connection_bootstrap_update_json(
    handle: *mut c_void,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        take_connection_bootstrap_update_json(handle)
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_configure_title_latency_monitor_json(
    handle: *mut c_void,
    enabled: c_int,
    period_seconds: u64,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        configure_title_latency_monitor_json(handle, enabled != 0, period_seconds)
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_title_latency_status_json(
    handle: *mut c_void,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || title_latency_status_json(handle))
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_stop_title_latency_monitor(
    out_error: *mut *mut c_char,
) -> c_int {
    clear_error(out_error);
    run_ffi_unit_result(out_error, stop_title_latency_monitor)
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_fetch_bytes(
    handle: *mut c_void,
    key: *const c_char,
    out_bytes: *mut BerryKeepIosBytes,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_bytes_out(out_bytes);
    clear_error(out_error);
    run_ffi_bytes_result(out_bytes, out_error, || {
        let bytes = fetch_bytes(handle, required_c_string(key, "key")?)?;
        Ok(bytes)
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_object_size(
    handle: *mut c_void,
    key: *const c_char,
    snapshot: *const c_char,
    version: *const c_char,
    out_size: *mut u64,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_u64_out(out_size);
    clear_error(out_error);
    let result = (|| {
        object_size(
            handle,
            required_c_string(key, "key")?,
            optional_c_string(snapshot)?.as_deref(),
            optional_c_string(version)?.as_deref(),
        )
    })();
    match result {
        Ok(size) => match write_u64(out_size, size) {
            Ok(()) => FFI_OK,
            Err(error) => {
                write_error(out_error, error);
                FFI_ERR
            }
        },
        Err(error) => {
            write_error(out_error, error);
            FFI_ERR
        }
    }
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_fetch_range_bytes(
    handle: *mut c_void,
    key: *const c_char,
    offset: u64,
    length: usize,
    snapshot: *const c_char,
    version: *const c_char,
    out_bytes: *mut BerryKeepIosBytes,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_bytes_out(out_bytes);
    clear_error(out_error);
    run_ffi_bytes_result(out_bytes, out_error, || {
        let snapshot = optional_c_string(snapshot)?;
        let version = optional_c_string(version)?;
        fetch_range_bytes(
            handle,
            required_c_string(key, "key")?,
            offset,
            length,
            snapshot.as_deref(),
            version.as_deref(),
        )
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_fetch_relative_bytes(
    handle: *mut c_void,
    path: *const c_char,
    out_bytes: *mut BerryKeepIosBytes,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_bytes_out(out_bytes);
    clear_error(out_error);
    run_ffi_bytes_result(out_bytes, out_error, || {
        fetch_relative_bytes(handle, required_c_string(path, "path")?)
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_put_bytes(
    handle: *mut c_void,
    key: *const c_char,
    data: *const u8,
    len: usize,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        let key = required_c_string(key, "key")?;
        let payload = raw_bytes_to_vec(data, len)?;
        put_json(handle, key, payload)
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_put_bytes_with_expected_revision(
    handle: *mut c_void,
    key: *const c_char,
    data: *const u8,
    len: usize,
    expected_revision: *const c_char,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        let key = required_c_string(key, "key")?;
        let payload = raw_bytes_to_vec(data, len)?;
        let expected_revision = optional_c_string(expected_revision)?;
        put_with_expected_revision_json(handle, key, payload, expected_revision.as_deref())
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_delete_path_with_expected_revision(
    handle: *mut c_void,
    key: *const c_char,
    expected_revision: *const c_char,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        let key = required_c_string(key, "key")?;
        let expected_revision = optional_c_string(expected_revision)?;
        delete_with_expected_revision_json(handle, key, expected_revision.as_deref())
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_enroll_with_bootstrap(
    connection_input: *const c_char,
    device_id_override: *const c_char,
    device_label_override: *const c_char,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        let connection_input = required_c_string(connection_input, "connection_input")?;
        let device_id_override = optional_c_string(device_id_override)?;
        let device_label_override = optional_c_string(device_label_override)?;
        enroll_connection_input_json(
            connection_input,
            device_id_override.as_deref(),
            device_label_override.as_deref(),
        )
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_delete_path(
    handle: *mut c_void,
    key: *const c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_error(out_error);
    run_ffi_unit_result(out_error, || {
        delete_path(handle, required_c_string(key, "key")?)
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_move_path(
    handle: *mut c_void,
    from_path: *const c_char,
    to_path: *const c_char,
    overwrite: c_int,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_error(out_error);
    run_ffi_unit_result(out_error, || {
        move_path(
            handle,
            required_c_string(from_path, "from_path")?,
            required_c_string(to_path, "to_path")?,
            overwrite != 0,
        )
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_move_path_with_expected_revision(
    handle: *mut c_void,
    from_path: *const c_char,
    to_path: *const c_char,
    overwrite: c_int,
    expected_revision: *const c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_error(out_error);
    run_ffi_unit_result(out_error, || {
        let expected_revision = optional_c_string(expected_revision)?;
        move_path_with_expected_revision(
            handle,
            required_c_string(from_path, "from_path")?,
            required_c_string(to_path, "to_path")?,
            overwrite != 0,
            expected_revision.as_deref(),
        )
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_start_web_ui(
    connection_input: *const c_char,
    server_ca_pem: *const c_char,
    client_identity_json: *const c_char,
    cache_root: *const c_char,
    out_url: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_url);
    clear_error(out_error);
    run_ffi_string_result(out_url, out_error, || {
        serde_json::to_string(&start_embedded_web_ui(
            required_c_string(connection_input, "connection_input")?,
            optional_c_string(server_ca_pem)?,
            optional_c_string(client_identity_json)?,
            PathBuf::from(required_c_string(cache_root, "cache_root")?),
            MobileWebUiSurface::WebUi,
        )?)
        .context("failed to serialize embedded web ui launch")
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_start_web_ui_for_surface(
    connection_input: *const c_char,
    server_ca_pem: *const c_char,
    client_identity_json: *const c_char,
    cache_root: *const c_char,
    surface: *const c_char,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        let surface = required_c_string(surface, "surface")?;
        serde_json::to_string(&start_embedded_web_ui(
            required_c_string(connection_input, "connection_input")?,
            optional_c_string(server_ca_pem)?,
            optional_c_string(client_identity_json)?,
            PathBuf::from(required_c_string(cache_root, "cache_root")?),
            parse_web_ui_surface(&surface)?,
        )?)
        .context("failed to serialize embedded Web UI session")
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_start_web_ui_for_surface_result_json(
    connection_input: *const c_char,
    server_ca_pem: *const c_char,
    client_identity_json: *const c_char,
    cache_root: *const c_char,
    surface: *const c_char,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        let surface = required_c_string(surface, "surface")?;
        let _cache_root = PathBuf::from(required_c_string(cache_root, "cache_root")?);
        serde_json::to_string(&start_embedded_web_ui_command(
            required_c_string(connection_input, "connection_input")?,
            optional_c_string(server_ca_pem)?,
            optional_c_string(client_identity_json)?,
            parse_web_ui_surface(&surface)?,
        )?)
        .context("failed to serialize embedded Web UI start result")
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_stop_web_ui(out_error: *mut *mut c_char) -> c_int {
    clear_error(out_error);
    run_ffi_unit_result(out_error, || stop_embedded_web_ui().map(drop))
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_stop_web_ui_surface(
    surface: *const c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_error(out_error);
    run_ffi_unit_result(out_error, || {
        let surface = required_c_string(surface, "surface")?;
        stop_embedded_web_ui_surface(parse_web_ui_surface(&surface)?).map(drop)
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_stop_web_ui_surface_result_json(
    surface: *const c_char,
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        let surface = required_c_string(surface, "surface")?;
        serde_json::to_string(&stop_embedded_web_ui_surface(parse_web_ui_surface(
            &surface,
        )?)?)
        .context("failed to serialize embedded Web UI stop result")
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_abort_web_ui(out_error: *mut *mut c_char) -> c_int {
    clear_error(out_error);
    run_ffi_unit_result(out_error, || abort_embedded_web_ui().map(drop))
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_abort_web_ui_result_json(
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        serde_json::to_string(&abort_embedded_web_ui()?)
            .context("failed to serialize embedded Web UI abort result")
    })
}

#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn berrykeep_ios_facade_web_ui_state_json(
    out_json: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_string_out(out_json);
    clear_error(out_error);
    run_ffi_string_result(out_json, out_error, || {
        serde_json::to_string(&embedded_web_ui_state()?)
            .context("failed to serialize embedded Web UI state")
    })
}

fn build_runtime() -> Result<Runtime> {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .context("failed to create iOS facade runtime")?;
    tracing::info!(
        event = "foreground_runtime_started",
        platform = "ios",
        runtime_kind = "rust_tokio",
        lifecycle = "created",
        "foreground_runtime_started"
    );
    Ok(runtime)
}

#[allow(unsafe_code)]
unsafe fn handle_to_app<'a>(handle: *mut c_void) -> Result<&'a IosStorageApp> {
    if handle.is_null() {
        bail!("iOS facade handle is null");
    }

    Ok(unsafe { &*(handle as *mut IosStorageApp) })
}

fn apple_item_kind_for_store_index_entry(entry: &StoreIndexEntry) -> AppleItemKind {
    if entry.entry_type == "prefix" || entry.path.ends_with('/') {
        AppleItemKind::Directory
    } else {
        AppleItemKind::File
    }
}

fn apple_item_kind_for_key(key: &str) -> AppleItemKind {
    if key.trim().ends_with('/') {
        AppleItemKind::Directory
    } else {
        AppleItemKind::File
    }
}

fn apple_item_id_for_directory(path: &str) -> String {
    let normalized = normalize_item_path(path);
    if normalized.is_empty() {
        "dir:root".to_string()
    } else {
        format!("dir:path:{normalized}")
    }
}

fn apple_item_id_for_file(path: &str, object_id: Option<&str>) -> String {
    match object_id {
        Some(object_id) if !object_id.trim().is_empty() => format!("file:object:{object_id}"),
        _ => {
            let normalized = normalize_item_path(path);
            if normalized.is_empty() {
                "file:root".to_string()
            } else {
                format!("file:path:{normalized}")
            }
        }
    }
}

fn normalize_item_path(path: &str) -> String {
    path.trim().trim_matches('/').to_string()
}

fn normalize_optional_string(value: Option<String>) -> Option<String> {
    value.and_then(|value| {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

fn parse_store_index_view(value: Option<&str>) -> Result<Option<StoreIndexView>> {
    match value.map(str::trim).filter(|value| !value.is_empty()) {
        Some("raw") => Ok(Some(StoreIndexView::Raw)),
        Some("tree") => Ok(Some(StoreIndexView::Tree)),
        Some("children") => Ok(Some(StoreIndexView::Children)),
        Some(other) => bail!("unsupported store index view: {other}"),
        None => Ok(None),
    }
}

fn parse_store_index_sort_order(value: Option<&str>) -> Result<Option<StoreIndexSortOrder>> {
    match value.map(str::trim).filter(|value| !value.is_empty()) {
        Some("path_asc") => Ok(Some(StoreIndexSortOrder::PathAsc)),
        Some("path_desc") => Ok(Some(StoreIndexSortOrder::PathDesc)),
        Some("captured_asc") => Ok(Some(StoreIndexSortOrder::CapturedAsc)),
        Some("captured_desc") => Ok(Some(StoreIndexSortOrder::CapturedDesc)),
        Some(other) => bail!("unsupported store index sort order: {other}"),
        None => Ok(None),
    }
}

fn parse_store_index_media_filter(value: Option<&str>) -> Result<Option<StoreIndexMediaFilter>> {
    match value.map(str::trim).filter(|value| !value.is_empty()) {
        Some("all") => Ok(Some(StoreIndexMediaFilter::All)),
        Some("image") => Ok(Some(StoreIndexMediaFilter::Image)),
        Some("video") => Ok(Some(StoreIndexMediaFilter::Video)),
        Some(other) => bail!("unsupported store index media filter: {other}"),
        None => Ok(None),
    }
}

fn required_c_string(value: *const c_char, name: &str) -> Result<String> {
    let value = optional_c_string(value)?;
    value.ok_or_else(|| anyhow!("{name} pointer must not be null"))
}

#[allow(unsafe_code)]
fn optional_c_string(value: *const c_char) -> Result<Option<String>> {
    if value.is_null() {
        return Ok(None);
    }

    let c_str = unsafe { CStr::from_ptr(value) };
    let text = c_str
        .to_str()
        .context("C string contained invalid UTF-8")?
        .trim()
        .to_string();
    if text.is_empty() {
        Ok(None)
    } else {
        Ok(Some(text))
    }
}

#[allow(unsafe_code)]
fn raw_bytes_to_vec(data: *const u8, len: usize) -> Result<Vec<u8>> {
    if len == 0 {
        return Ok(Vec::new());
    }

    if data.is_null() {
        bail!("byte buffer pointer must not be null when len > 0");
    }

    let bytes = unsafe { std::slice::from_raw_parts(data, len) };
    Ok(bytes.to_vec())
}

#[allow(unsafe_code)]
fn write_error(out_error: *mut *mut c_char, error: anyhow::Error) {
    if out_error.is_null() {
        return;
    }

    let message = error.to_string().replace('\0', " ");
    let c_string = CString::new(message).expect("sanitized error string should be valid");
    unsafe {
        *out_error = c_string.into_raw();
    }
}

#[allow(unsafe_code)]
fn clear_error(out_error: *mut *mut c_char) {
    if out_error.is_null() {
        return;
    }

    unsafe {
        *out_error = ptr::null_mut();
    }
}

#[allow(unsafe_code)]
fn clear_string_out(out_value: *mut *mut c_char) {
    if out_value.is_null() {
        return;
    }

    unsafe {
        *out_value = ptr::null_mut();
    }
}

#[allow(unsafe_code)]
fn clear_bytes_out(out_value: *mut BerryKeepIosBytes) {
    if out_value.is_null() {
        return;
    }

    unsafe {
        *out_value = BerryKeepIosBytes {
            data: ptr::null_mut(),
            len: 0,
            capacity: 0,
        };
    }
}

#[allow(unsafe_code)]
fn clear_u64_out(out_value: *mut u64) {
    if out_value.is_null() {
        return;
    }
    unsafe {
        *out_value = 0;
    }
}

#[allow(unsafe_code)]
fn write_string(out_value: *mut *mut c_char, value: String) -> Result<()> {
    if out_value.is_null() {
        bail!("output string pointer must not be null");
    }

    let c_string = CString::new(value).context("output string contained an interior NUL")?;
    unsafe {
        *out_value = c_string.into_raw();
    }
    Ok(())
}

#[allow(unsafe_code)]
fn write_bytes(out_value: *mut BerryKeepIosBytes, bytes: Vec<u8>) -> Result<()> {
    if out_value.is_null() {
        bail!("output byte buffer pointer must not be null");
    }

    let mut bytes = bytes;
    let value = BerryKeepIosBytes {
        data: bytes.as_mut_ptr(),
        len: bytes.len(),
        capacity: bytes.capacity(),
    };
    std::mem::forget(bytes);

    unsafe {
        *out_value = value;
    }
    Ok(())
}

#[allow(unsafe_code)]
fn write_u64(out_value: *mut u64, value: u64) -> Result<()> {
    if out_value.is_null() {
        bail!("output integer pointer must not be null");
    }
    unsafe {
        *out_value = value;
    }
    Ok(())
}

fn run_ffi_string_result<F>(out_value: *mut *mut c_char, out_error: *mut *mut c_char, f: F) -> c_int
where
    F: FnOnce() -> Result<String>,
{
    match f() {
        Ok(value) => match write_string(out_value, value) {
            Ok(()) => FFI_OK,
            Err(err) => {
                write_error(out_error, err);
                FFI_ERR
            }
        },
        Err(err) => {
            write_error(out_error, err);
            FFI_ERR
        }
    }
}

fn run_ffi_bytes_result<F>(
    out_value: *mut BerryKeepIosBytes,
    out_error: *mut *mut c_char,
    f: F,
) -> c_int
where
    F: FnOnce() -> Result<Vec<u8>>,
{
    match f() {
        Ok(value) => match write_bytes(out_value, value) {
            Ok(()) => FFI_OK,
            Err(err) => {
                write_error(out_error, err);
                FFI_ERR
            }
        },
        Err(err) => {
            write_error(out_error, err);
            FFI_ERR
        }
    }
}

fn run_ffi_unit_result<F>(out_error: *mut *mut c_char, f: F) -> c_int
where
    F: FnOnce() -> Result<()>,
{
    match f() {
        Ok(()) => FFI_OK,
        Err(err) => {
            write_error(out_error, err);
            FFI_ERR
        }
    }
}

#[cfg(test)]
#[allow(unsafe_code)]
mod tests {
    use super::*;
    use axum::extract::{OriginalUri, Path, State};
    use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
    use axum::response::IntoResponse;
    use axum::routing::{get, post, put};
    use axum::{Json, Router};
    use client_sdk::{
        PreferredHeadReason, StoreIndexEntry, StoreIndexResponse, VersionConsistencyState,
        VersionRecordSummary,
    };
    use serde::Deserialize;
    use std::collections::BTreeMap;
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct TestServerState {
        objects: Arc<Mutex<BTreeMap<String, TestObject>>>,
        last_store_index_query: Arc<Mutex<Option<String>>>,
        last_relative_path: Arc<Mutex<Option<String>>>,
        omit_store_index_folder_markers: bool,
    }

    #[derive(Clone)]
    struct TestObject {
        bytes: Vec<u8>,
        object_id: String,
    }

    #[derive(Deserialize)]
    struct PathMutationRequest {
        from_path: String,
        to_path: String,
        overwrite: bool,
    }

    fn test_router(state: TestServerState) -> Router {
        Router::new()
            .route("/health", get(health))
            .route("/api/v1/health", get(health))
            .route("/auth/device/enroll", post(enroll_device))
            .route("/api/v1/auth/device/enroll", post(enroll_device))
            .route("/api/v1/store/index", get(list_store_index))
            .route("/api/v1/media/thumbnail", get(get_media_thumbnail))
            .route("/api/v1/store/delete", post(delete_by_query))
            .route("/api/v1/store/rename", post(rename_path))
            .route(
                "/api/v1/store/{*key}",
                put(put_object)
                    .get(get_object)
                    .head(head_object)
                    .delete(delete_object),
            )
            .route("/store/index", get(list_store_index))
            .route("/store/delete", post(delete_by_query))
            .route("/store/rename", post(rename_path))
            .route(
                "/store/{*key}",
                put(put_object)
                    .get(get_object)
                    .head(head_object)
                    .delete(delete_object),
            )
            .route("/api/v1/versions/{*key}", get(list_versions))
            .route("/versions/{*key}", get(list_versions))
            .with_state(state)
    }

    async fn health() -> impl IntoResponse {
        StatusCode::OK
    }

    async fn enroll_device(
        State(_state): State<TestServerState>,
        Json(request): Json<client_sdk::DeviceEnrollmentRequest>,
    ) -> impl IntoResponse {
        let response = client_sdk::DeviceEnrollmentResponse {
            cluster_id: request.cluster_id,
            device_id: request
                .device_id
                .unwrap_or_else(|| common::ClusterId::now_v7().to_string()),
            label: request.label,
            public_key_pem: request.public_key_pem,
            credential_pem: "credential-pem".to_string(),
            rendezvous_client_identity_pem: Some("rendezvous-client-identity-pem".to_string()),
            created_at_unix: Some(123),
            expires_at_unix: Some(456),
        };
        (StatusCode::CREATED, Json(response))
    }

    async fn put_object(
        State(state): State<TestServerState>,
        Path(key): Path<String>,
        body: axum::body::Bytes,
    ) -> impl IntoResponse {
        let mut objects = state.objects.lock().expect("lock poisoned");
        let object_id = objects
            .get(&key)
            .map(|existing| existing.object_id.clone())
            .unwrap_or_else(|| format!("object-{}", key.replace('/', "_")));
        objects.insert(
            key,
            TestObject {
                bytes: body.to_vec(),
                object_id,
            },
        );
        StatusCode::CREATED
    }

    async fn get_object(
        State(state): State<TestServerState>,
        Path(key): Path<String>,
        headers: HeaderMap,
    ) -> impl IntoResponse {
        let objects = state.objects.lock().expect("lock poisoned");
        match objects.get(&key) {
            Some(object) => {
                let Some(range) = headers
                    .get(header::RANGE)
                    .and_then(|value| value.to_str().ok())
                else {
                    return (StatusCode::OK, object.bytes.clone()).into_response();
                };
                let Some((start, end)) = range
                    .strip_prefix("bytes=")
                    .and_then(|value| value.split_once('-'))
                    .and_then(|(start, end)| {
                        Some((start.parse::<usize>().ok()?, end.parse::<usize>().ok()?))
                    })
                else {
                    return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
                };
                if start > end || end >= object.bytes.len() {
                    return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
                }
                let bytes = object.bytes[start..=end].to_vec();
                let mut response = (StatusCode::PARTIAL_CONTENT, bytes).into_response();
                response.headers_mut().insert(
                    header::CONTENT_RANGE,
                    HeaderValue::from_str(&format!("bytes {start}-{end}/{}", object.bytes.len()))
                        .expect("valid content-range header"),
                );
                response
                    .headers_mut()
                    .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
                response
            }
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }

    async fn head_object(
        State(state): State<TestServerState>,
        Path(key): Path<String>,
    ) -> impl IntoResponse {
        let objects = state.objects.lock().expect("lock poisoned");
        match objects.get(&key) {
            Some(object) => axum::response::Response::builder()
                .status(StatusCode::OK)
                .header("x-berrykeep-object-size", object.bytes.len().to_string())
                .header(header::ACCEPT_RANGES, "bytes")
                .header(header::CONTENT_LENGTH, object.bytes.len().to_string())
                .body(axum::body::Body::empty())
                .expect("head response should build"),
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }

    async fn delete_object(
        State(state): State<TestServerState>,
        Path(key): Path<String>,
    ) -> impl IntoResponse {
        let mut objects = state.objects.lock().expect("lock poisoned");
        if objects.remove(&key).is_some() {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::NOT_FOUND
        }
    }

    async fn delete_by_query(
        State(state): State<TestServerState>,
        axum::extract::Query(query): axum::extract::Query<
            std::collections::HashMap<String, String>,
        >,
    ) -> impl IntoResponse {
        let Some(key) = query.get("key") else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let recursive = query
            .get("recursive")
            .map(|value| value == "true")
            .unwrap_or(false);
        let mut objects = state.objects.lock().expect("lock poisoned");
        let removed = if recursive && key.ends_with('/') {
            let prefix = key.trim_end_matches('/');
            let keys = objects
                .keys()
                .filter(|candidate| {
                    candidate == &key || candidate.starts_with(&format!("{prefix}/"))
                })
                .cloned()
                .collect::<Vec<_>>();
            let count = keys.len();
            for candidate in keys {
                objects.remove(&candidate);
            }
            count > 0
        } else {
            objects.remove(key).is_some()
        };
        if removed {
            StatusCode::NO_CONTENT.into_response()
        } else {
            StatusCode::NOT_FOUND.into_response()
        }
    }

    async fn rename_path(
        State(state): State<TestServerState>,
        Json(request): Json<PathMutationRequest>,
    ) -> impl IntoResponse {
        let mut objects = state.objects.lock().expect("lock poisoned");
        if objects.contains_key(&request.to_path) && !request.overwrite {
            return StatusCode::CONFLICT.into_response();
        }
        let Some(object) = objects.remove(&request.from_path) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        objects.insert(request.to_path, object);
        StatusCode::NO_CONTENT.into_response()
    }

    async fn list_versions(
        State(state): State<TestServerState>,
        Path(key): Path<String>,
    ) -> impl IntoResponse {
        let objects = state.objects.lock().expect("lock poisoned");
        let Some(object) = objects.get(&key) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let response = VersionGraphSummary {
            key: key.clone(),
            object_id: object.object_id.clone(),
            preferred_head_version_id: Some(format!("version-{}", object.object_id)),
            preferred_head_reason: Some(PreferredHeadReason::ConfirmedPreferredOverProvisional),
            head_version_ids: vec![format!("version-{}", object.object_id)],
            versions: vec![VersionRecordSummary {
                version_id: format!("version-{}", object.object_id),
                logical_path: Some(key),
                parent_version_ids: Vec::new(),
                state: VersionConsistencyState::Confirmed,
                created_at_unix: 123,
                copied_from_object_id: None,
                copied_from_version_id: None,
                copied_from_path: None,
            }],
        };
        (StatusCode::OK, Json(response)).into_response()
    }

    async fn list_store_index(
        State(state): State<TestServerState>,
        OriginalUri(uri): OriginalUri,
    ) -> impl IntoResponse {
        *state.last_store_index_query.lock().expect("lock poisoned") =
            uri.query().map(ToOwned::to_owned);
        let objects = state.objects.lock().expect("lock poisoned");
        let mut prefixes = std::collections::BTreeSet::new();
        let mut entries = Vec::new();

        for (key, object) in objects.iter() {
            let parts: Vec<&str> = key.split('/').filter(|part| !part.is_empty()).collect();
            if parts.len() > 1 {
                for depth in 1..parts.len() {
                    prefixes.insert(format!("{}/", parts[..depth].join("/")));
                }
            }
            entries.push(StoreIndexEntry {
                path: key.clone(),
                entry_type: "key".to_string(),
                object_id: Some(object.object_id.clone()),
                labels: Vec::new(),
                labels_resolved: false,
                version: None,
                content_hash: Some(format!("hash-{}", object.object_id)),
                size_bytes: Some(object.bytes.len() as u64),
                modified_at_unix: Some(123),
                content_fingerprint: Some(format!("fingerprint-{}", object.object_id)),
                media: None,
            });
        }

        if !state.omit_store_index_folder_markers {
            for prefix in prefixes {
                entries.push(StoreIndexEntry {
                    path: prefix,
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

        let is_children_view = uri
            .query()
            .is_some_and(|query| query.split('&').any(|pair| pair == "view=children"));
        let response_prefix = uri
            .query()
            .filter(|query| {
                query
                    .split('&')
                    .any(|pair| matches!(pair, "prefix=docs" | "prefix=docs%2F"))
            })
            .map(|_| "docs".to_string())
            .unwrap_or_default();
        if is_children_view && !response_prefix.is_empty() {
            entries.retain(|entry| entry.path.trim_matches('/') != response_prefix);
        }
        entries.sort_by(|left, right| left.path.cmp(&right.path));
        let response = StoreIndexResponse {
            prefix: response_prefix,
            depth: 1,
            entry_count: entries.len(),
            total_entry_count: entries.len(),
            offset: 0,
            limit: None,
            has_more: false,
            next_cursor: None,
            sync_token: None,
            consistency_token: None,
            media_summary: Default::default(),
            entries,
        };
        (StatusCode::OK, Json(response)).into_response()
    }

    async fn get_media_thumbnail(
        State(state): State<TestServerState>,
        OriginalUri(uri): OriginalUri,
    ) -> impl IntoResponse {
        *state.last_relative_path.lock().expect("lock poisoned") = Some(uri.to_string());
        (StatusCode::OK, b"authenticated thumbnail".to_vec())
    }

    fn spawn_test_server() -> SocketAddr {
        let state = TestServerState::default();
        spawn_test_server_with_state(state).0
    }

    fn spawn_test_server_with_state(state: TestServerState) -> (SocketAddr, TestServerState) {
        let app = test_router(state.clone());
        let std_listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("test server should bind");
        std_listener
            .set_nonblocking(true)
            .expect("listener should become nonblocking");
        let addr = std_listener
            .local_addr()
            .expect("listener should have address");

        std::thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().expect("server runtime should build");
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(std_listener)
                    .expect("listener should convert");
                let _ = axum::serve(listener, app.into_make_service()).await;
            });
        });

        (addr, state)
    }

    fn create_handle_for_server(addr: SocketAddr) -> *mut c_void {
        let bootstrap = build_test_bootstrap(format!("http://{addr}"), common::ClusterId::now_v7())
            .to_json_pretty()
            .expect("bootstrap should serialize");
        let bootstrap = CString::new(bootstrap).expect("bootstrap should be valid");
        let mut error = ptr::null_mut();
        let handle =
            berrykeep_ios_facade_create(bootstrap.as_ptr(), ptr::null(), ptr::null(), &mut error);
        if !error.is_null() {
            let message = unsafe { CStr::from_ptr(error).to_string_lossy().into_owned() };
            unsafe { berrykeep_ios_string_free(error) };
            panic!("failed to create facade: {message}");
        }
        handle
    }

    fn read_string(ptr: *mut c_char) -> String {
        unsafe {
            let value = CStr::from_ptr(ptr).to_string_lossy().into_owned();
            berrykeep_ios_string_free(ptr);
            value
        }
    }

    fn read_bytes(value: BerryKeepIosBytes) -> Vec<u8> {
        unsafe {
            let bytes = std::slice::from_raw_parts(value.data, value.len).to_vec();
            berrykeep_ios_bytes_free(value);
            bytes
        }
    }

    fn build_test_bootstrap(
        server_base_url: String,
        cluster_id: common::ClusterId,
    ) -> ConnectionBootstrap {
        ConnectionBootstrap {
            version: 1,
            cluster_id,
            rendezvous_urls: Vec::new(),
            rendezvous_contact_list: None,
            rendezvous_mtls_required: false,
            direct_endpoints: vec![client_sdk::BootstrapEndpoint {
                url: server_base_url,
                usage: Some(client_sdk::BootstrapEndpointUse::PublicApi),
                node_id: None,
                node_hostname: None,
            }],
            relay_mode: client_sdk::RelayMode::Disabled,
            trust_roots: client_sdk::BootstrapTrustRoots {
                cluster_ca_pem: None,
                public_api_ca_pem: None,
                rendezvous_ca_pem: None,
            },
            pairing_token: Some("correct horse battery staple".to_string()),
            device_label: Some("iphone".to_string()),
            device_id: None,
            node_priority_overrides: Default::default(),
        }
    }

    #[test]
    fn ios_client_rejects_legacy_direct_server_url() {
        let error = match IosStorageApp::configured(
            "https://storage.example.test",
            None,
            None,
            Some("test".to_string()),
        ) {
            Ok(_) => panic!("a direct server URL must not be accepted as app configuration"),
            Err(error) => error,
        };

        assert!(
            error
                .to_string()
                .contains("failed to parse mobile connection bootstrap JSON")
        );
    }

    #[test]
    fn apple_endpoint_diagnostics_preserve_target_server_node() {
        let target_node_id = common::NodeId::new_v4();
        let expected_target_node_id = target_node_id.to_string();

        let diagnostics =
            AppleEndpointDiagnostics::from_client_endpoint(ClientEndpointDiagnostics {
                target_node_id: Some(target_node_id),
                iroh_relay_urls: Some(vec!["https://relay.example".to_string()]),
                last_successful_iroh_relay_url: Some("https://relay.example".to_string()),
                ..ClientEndpointDiagnostics::default()
            });

        assert_eq!(
            diagnostics.target_node_id.as_deref(),
            Some(expected_target_node_id.as_str())
        );
        assert_eq!(
            diagnostics.iroh_relay_urls,
            Some(vec!["https://relay.example".to_string()])
        );
        assert_eq!(
            diagnostics.last_successful_iroh_relay_url.as_deref(),
            Some("https://relay.example")
        );
    }

    #[test]
    fn enroll_connection_input_returns_persisted_bootstrap_and_client_identity_json() {
        let addr = spawn_test_server();
        let cluster_id = common::ClusterId::now_v7();
        let bootstrap = build_test_bootstrap(format!("http://{addr}"), cluster_id);
        let bootstrap_json = bootstrap
            .to_json_pretty()
            .expect("bootstrap should serialize");
        let bootstrap_json = CString::new(bootstrap_json).expect("bootstrap json should be valid");
        let mut json_out = ptr::null_mut();
        let mut error_out = ptr::null_mut();
        let status = berrykeep_ios_facade_enroll_with_bootstrap(
            bootstrap_json.as_ptr(),
            ptr::null(),
            ptr::null(),
            &mut json_out,
            &mut error_out,
        );
        assert_eq!(status, FFI_OK);
        assert!(error_out.is_null());

        let response: EnrolledClientConnection = serde_json::from_str(&read_string(json_out))
            .expect("enrolled connection response should parse");
        assert_eq!(response.cluster_id, cluster_id);
        assert!(!response.connection_input.is_empty());
        assert!(!response.client_identity_json.is_empty());

        let client_identity = ClientIdentityMaterial::from_json_str(&response.client_identity_json)
            .expect("client identity json should parse");
        assert_eq!(client_identity.cluster_id, cluster_id);
        assert!(client_identity.credential_pem.is_some());
        assert!(!client_identity.public_key_pem.is_empty());

        let persisted_bootstrap = ConnectionBootstrap::from_json_str(&response.connection_input)
            .expect("persisted bootstrap should parse");
        assert_eq!(persisted_bootstrap.cluster_id, cluster_id);
        assert_eq!(
            persisted_bootstrap
                .device_id
                .as_ref()
                .map(ToString::to_string),
            Some(response.device_id)
        );
        assert_eq!(
            persisted_bootstrap.device_label.as_deref(),
            response.device_label.as_deref()
        );
        assert!(persisted_bootstrap.pairing_token.is_none());
    }

    #[test]
    fn connection_route_snapshot_ffi_serializes_the_rich_cached_route_contract() {
        let addr = spawn_test_server();
        let handle = create_handle_for_server(addr);
        let mut json_out = ptr::null_mut();
        let mut error_out = ptr::null_mut();

        let status = berrykeep_ios_facade_connection_route_snapshot_json(
            handle,
            0,
            &mut json_out,
            &mut error_out,
        );

        assert_eq!(status, FFI_OK);
        assert!(error_out.is_null());
        let snapshot: serde_json::Value = serde_json::from_str(&read_string(json_out))
            .expect("route snapshot response should parse");
        assert!(snapshot["generated_at_unix_ms"].as_u64().is_some());
        assert!(snapshot.get("active_index").is_none());
        assert_eq!(snapshot["ranked_indices"], serde_json::json!([0]));

        let endpoint = &snapshot["endpoints"][0];
        assert_eq!(endpoint["path_kind"], "direct_https");
        assert!(endpoint.get("active").is_none());
        for field in [
            "score",
            "ewma_latency_ms",
            "ewma_throughput_bytes_per_sec",
            "consecutive_failures",
            "total_failures",
            "total_successes",
            "last_measurement_unix_ms",
            "last_success_unix_ms",
            "last_used_unix_ms",
            "last_failure_unix_ms",
            "circuit_open_until_unix_ms",
            "background_probe_in_flight",
            "last_background_probe_unix_ms",
            "last_error",
        ] {
            assert!(endpoint.get(field).is_some(), "missing JSON field {field}");
        }

        berrykeep_ios_facade_free(handle);
    }

    #[test]
    fn connection_diagnostics_ffi_includes_its_snapshot_timestamp() {
        let addr = spawn_test_server();
        let handle = create_handle_for_server(addr);
        let mut json_out = ptr::null_mut();
        let mut error_out = ptr::null_mut();

        let status =
            berrykeep_ios_facade_connection_diagnostics_json(handle, &mut json_out, &mut error_out);

        assert_eq!(status, FFI_OK);
        assert!(error_out.is_null());
        let snapshot: serde_json::Value = serde_json::from_str(&read_string(json_out))
            .expect("connection diagnostics response should parse");
        assert!(snapshot["generated_at_unix_ms"].as_u64().is_some());

        berrykeep_ios_facade_free(handle);
    }

    #[test]
    fn title_latency_monitor_ffi_returns_disabled_status_without_starting_a_probe() {
        let addr = spawn_test_server();
        let handle = create_handle_for_server(addr);
        let mut json_out = ptr::null_mut();
        let mut error_out = ptr::null_mut();

        let status = berrykeep_ios_facade_configure_title_latency_monitor_json(
            handle,
            0,
            client_sdk::TITLE_LATENCY_PROBE_DEFAULT_PERIOD_SECONDS,
            &mut json_out,
            &mut error_out,
        );

        assert_eq!(status, FFI_OK);
        assert!(error_out.is_null());
        let response: TitleLatencyProbeStatus =
            serde_json::from_str(&read_string(json_out)).expect("status response should decode");
        assert_eq!(response.state, client_sdk::TitleLatencyProbeState::Disabled);
        assert_eq!(
            response.connection_type,
            client_sdk::TitleLatencyConnectionType::Unknown
        );

        berrykeep_ios_facade_free(handle);
    }

    #[test]
    fn blocking_facade_children_view_synthesizes_missing_folder_markers() {
        let state = TestServerState {
            omit_store_index_folder_markers: true,
            ..TestServerState::default()
        };
        state.objects.lock().expect("lock poisoned").insert(
            "docs/a/b.txt".to_string(),
            TestObject {
                bytes: b"nested document".to_vec(),
                object_id: "nested-document".to_string(),
            },
        );
        let (addr, _) = spawn_test_server_with_state(state);
        let handle = create_handle_for_server(addr);

        let prefix = CString::new("docs").expect("prefix should be valid");
        let view = CString::new("children").expect("view should be valid");
        let mut json_out = ptr::null_mut();
        let mut error_out = ptr::null_mut();
        let status = berrykeep_ios_facade_store_index_with_options_json(
            handle,
            prefix.as_ptr(),
            2,
            ptr::null(),
            view.as_ptr(),
            -1,
            -1,
            ptr::null(),
            ptr::null(),
            u64::MAX,
            u64::MAX,
            ptr::null(),
            &mut json_out,
            &mut error_out,
        );

        assert_eq!(status, FFI_OK);
        assert!(error_out.is_null());
        let response: StoreIndexResponse =
            serde_json::from_str(&read_string(json_out)).expect("store index should parse");
        assert!(
            response
                .entries
                .iter()
                .any(|entry| { entry.path == "docs/a/" && entry.entry_type == "prefix" })
        );

        berrykeep_ios_facade_free(handle);
    }

    #[test]
    fn blocking_facade_maps_store_index_options_and_fetches_relative_bytes() {
        let state = TestServerState::default();
        let (addr, state) = spawn_test_server_with_state(state);
        let handle = create_handle_for_server(addr);

        let prefix = CString::new("photos").expect("prefix should be valid");
        let view = CString::new("raw").expect("view should be valid");
        let sort = CString::new("captured_desc").expect("sort should be valid");
        let media_filter = CString::new("image").expect("filter should be valid");
        let mut json_out = ptr::null_mut();
        let mut index_error = ptr::null_mut();
        let status = berrykeep_ios_facade_store_index_with_options_json(
            handle,
            prefix.as_ptr(),
            64,
            ptr::null(),
            view.as_ptr(),
            32,
            32,
            sort.as_ptr(),
            media_filter.as_ptr(),
            1_700_000_000,
            1_700_086_400,
            ptr::null(),
            &mut json_out,
            &mut index_error,
        );

        assert_eq!(status, FFI_OK);
        assert!(index_error.is_null());
        let response: StoreIndexResponse =
            serde_json::from_str(&read_string(json_out)).expect("store index should parse");
        assert_eq!(response.entry_count, 0);
        assert_eq!(
            state
                .last_store_index_query
                .lock()
                .expect("lock poisoned")
                .as_deref(),
            Some(
                "depth=64&prefix=photos&view=raw&offset=32&limit=32&sort=captured_desc&media_filter=image&captured_from_unix=1700000000&captured_until_unix=1700086400"
            )
        );

        let relative_path = CString::new("/media/thumbnail?key=photos%2Fcat%20one.jpg")
            .expect("relative path should be valid");
        let mut bytes_out = BerryKeepIosBytes {
            data: ptr::null_mut(),
            len: 0,
            capacity: 0,
        };
        let mut relative_error = ptr::null_mut();
        let status = berrykeep_ios_facade_fetch_relative_bytes(
            handle,
            relative_path.as_ptr(),
            &mut bytes_out,
            &mut relative_error,
        );

        assert_eq!(status, FFI_OK);
        assert!(relative_error.is_null());
        assert_eq!(read_bytes(bytes_out), b"authenticated thumbnail");
        assert_eq!(
            state
                .last_relative_path
                .lock()
                .expect("lock poisoned")
                .as_deref(),
            Some("/api/v1/media/thumbnail?key=photos%2Fcat%20one.jpg")
        );

        let missing_path = CString::new("/media/missing").expect("path should be valid");
        let mut missing_bytes = BerryKeepIosBytes {
            data: ptr::null_mut(),
            len: 0,
            capacity: 0,
        };
        let mut missing_error = ptr::null_mut();
        let status = berrykeep_ios_facade_fetch_relative_bytes(
            handle,
            missing_path.as_ptr(),
            &mut missing_bytes,
            &mut missing_error,
        );
        assert_eq!(status, FFI_ERR);
        assert!(!missing_error.is_null());
        unsafe { berrykeep_ios_string_free(missing_error) };

        berrykeep_ios_facade_free(handle);
    }

    #[test]
    fn blocking_facade_round_trips_list_metadata_fetch_put_move_and_delete() {
        let state = TestServerState::default();
        let (addr, state) = spawn_test_server_with_state(state);
        let handle = create_handle_for_server(addr);

        let payload = b"hello apple facade";
        let key = CString::new("docs/readme.txt").expect("key should be valid");
        let mut json_out = ptr::null_mut();
        let mut error_out = ptr::null_mut();
        let status = berrykeep_ios_facade_put_bytes(
            handle,
            key.as_ptr(),
            payload.as_ptr(),
            payload.len(),
            &mut json_out,
            &mut error_out,
        );
        assert_eq!(status, FFI_OK);
        assert!(error_out.is_null());
        let put_response: ApplePutResponse =
            serde_json::from_str(&read_string(json_out)).expect("put response should parse");
        assert_eq!(put_response.meta.key, "docs/readme.txt");
        assert_eq!(put_response.meta.size_bytes, payload.len());
        assert!(put_response.object_id.is_some());

        let mut list_json = ptr::null_mut();
        let mut list_error = ptr::null_mut();
        let prefix = CString::new("docs/").expect("prefix should be valid");
        let snapshot = CString::new("").expect("empty snapshot is valid");
        let status = berrykeep_ios_facade_list_json(
            handle,
            prefix.as_ptr(),
            1,
            snapshot.as_ptr(),
            &mut list_json,
            &mut list_error,
        );
        assert_eq!(status, FFI_OK);
        assert!(list_error.is_null());
        let list_response: AppleListResponse =
            serde_json::from_str(&read_string(list_json)).expect("list response should parse");
        assert_eq!(list_response.entries.len(), 1);
        assert!(
            list_response
                .entries
                .iter()
                .all(|entry| entry.path != "docs/")
        );
        assert!(
            list_response
                .entries
                .iter()
                .any(|entry| entry.path == "docs/readme.txt")
        );
        assert!(
            state
                .last_store_index_query
                .lock()
                .expect("lock poisoned")
                .as_deref()
                .is_some_and(|query| query.contains("view=children"))
        );

        let root_prefix = CString::new("").expect("empty prefix is valid");
        let mut root_list_json = ptr::null_mut();
        let mut root_list_error = ptr::null_mut();
        let status = berrykeep_ios_facade_list_json(
            handle,
            root_prefix.as_ptr(),
            1,
            snapshot.as_ptr(),
            &mut root_list_json,
            &mut root_list_error,
        );
        assert_eq!(status, FFI_OK);
        assert!(root_list_error.is_null());
        let root_list_response: AppleListResponse =
            serde_json::from_str(&read_string(root_list_json)).expect("root list should parse");
        assert!(
            root_list_response
                .entries
                .iter()
                .any(|entry| entry.path == "docs/"),
            "the root children projection must retain its child directories"
        );

        let mut metadata_json = ptr::null_mut();
        let mut metadata_error = ptr::null_mut();
        let status = berrykeep_ios_facade_metadata_json(
            handle,
            key.as_ptr(),
            &mut metadata_json,
            &mut metadata_error,
        );
        assert_eq!(status, FFI_OK);
        let metadata: AppleMetadataResponse =
            serde_json::from_str(&read_string(metadata_json)).expect("metadata should parse");
        assert_eq!(metadata.key, "docs/readme.txt");
        assert!(metadata.version_graph.is_some());
        assert!(metadata.head_object.is_some());

        let mut bytes_out = BerryKeepIosBytes {
            data: ptr::null_mut(),
            len: 0,
            capacity: 0,
        };
        let mut fetch_error = ptr::null_mut();
        let status = berrykeep_ios_facade_fetch_bytes(
            handle,
            key.as_ptr(),
            &mut bytes_out,
            &mut fetch_error,
        );
        assert_eq!(status, FFI_OK);
        assert!(fetch_error.is_null());
        assert_eq!(read_bytes(bytes_out), payload);

        let mut object_size = 0;
        let mut size_error = ptr::null_mut();
        let status = berrykeep_ios_facade_object_size(
            handle,
            key.as_ptr(),
            ptr::null(),
            ptr::null(),
            &mut object_size,
            &mut size_error,
        );
        assert_eq!(status, FFI_OK);
        assert!(size_error.is_null());
        assert_eq!(object_size, payload.len() as u64);

        let mut range_bytes = BerryKeepIosBytes {
            data: ptr::null_mut(),
            len: 0,
            capacity: 0,
        };
        let mut range_error = ptr::null_mut();
        let status = berrykeep_ios_facade_fetch_range_bytes(
            handle,
            key.as_ptr(),
            6,
            5,
            ptr::null(),
            ptr::null(),
            &mut range_bytes,
            &mut range_error,
        );
        assert_eq!(status, FFI_OK);
        assert!(range_error.is_null());
        assert_eq!(read_bytes(range_bytes), b"apple");

        let mut oversized_range = BerryKeepIosBytes {
            data: ptr::null_mut(),
            len: 0,
            capacity: 0,
        };
        let mut oversized_error = ptr::null_mut();
        let status = berrykeep_ios_facade_fetch_range_bytes(
            handle,
            key.as_ptr(),
            0,
            MAX_IOS_FILE_PROVIDER_RANGE_BYTES + 1,
            ptr::null(),
            ptr::null(),
            &mut oversized_range,
            &mut oversized_error,
        );
        assert_eq!(status, FFI_ERR);
        assert!(oversized_range.data.is_null());
        assert!(!oversized_error.is_null());
        unsafe { berrykeep_ios_string_free(oversized_error) };

        let new_key = CString::new("docs/guide.txt").expect("new key should be valid");
        let mut move_error = ptr::null_mut();
        let status = berrykeep_ios_facade_move_path(
            handle,
            key.as_ptr(),
            new_key.as_ptr(),
            0,
            &mut move_error,
        );
        assert_eq!(status, FFI_OK);
        assert!(move_error.is_null());

        let mut moved_bytes = BerryKeepIosBytes {
            data: ptr::null_mut(),
            len: 0,
            capacity: 0,
        };
        let mut moved_fetch_error = ptr::null_mut();
        let status = berrykeep_ios_facade_fetch_bytes(
            handle,
            new_key.as_ptr(),
            &mut moved_bytes,
            &mut moved_fetch_error,
        );
        assert_eq!(status, FFI_OK);
        assert_eq!(read_bytes(moved_bytes), payload);

        let mut delete_error = ptr::null_mut();
        let status = berrykeep_ios_facade_delete_path(handle, new_key.as_ptr(), &mut delete_error);
        assert_eq!(status, FFI_OK);
        assert!(delete_error.is_null());

        let mut post_delete_error = ptr::null_mut();
        let mut post_delete_bytes = BerryKeepIosBytes {
            data: ptr::null_mut(),
            len: 0,
            capacity: 0,
        };
        let status = berrykeep_ios_facade_fetch_bytes(
            handle,
            new_key.as_ptr(),
            &mut post_delete_bytes,
            &mut post_delete_error,
        );
        assert_eq!(status, FFI_ERR);
        assert!(!post_delete_error.is_null());
        unsafe { berrykeep_ios_string_free(post_delete_error) };

        berrykeep_ios_facade_free(handle);
    }
}
