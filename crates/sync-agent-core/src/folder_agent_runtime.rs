use anyhow::{Context, Result};
use client_sdk::remote_sync::RemoteSnapshotFetchProgress;
use client_sdk::{
    BerryKeepClient, ClientConnectionDiagnostics, ClientIdentityMaterial, ConnectionBootstrap,
    ManagedBerryKeepClient, ManagedClientOptions, RemoteSnapshotFetcher, RemoteSnapshotPoller,
    RemoteSnapshotScope,
};
use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use sync_core::{EntryKind, SyncSnapshot};

use crate::{
    FolderAgentUiState, LocalEntryKind, LocalEntryState, LocalTreeScanProgress, LocalTreeState,
    ModificationLogContext, ModificationLogStore, ModificationOperation, ModificationOutcome,
    ModificationPhase, ModificationTriggerSource, PathScope, RemoteTreeIndex, StartupStateStore,
    absolute_path, build_configured_client, cleanup_berrykeep_part_files,
    describe_connection_target, diff_local_trees, download_transfer_state_path,
    download_transfer_temp_path, load_local_baseline_hashes_with_retries,
    load_local_baseline_with_retries, local_entry_state_for_path, local_file_content_fingerprint,
    local_paths_matching_remote_on_startup, local_paths_to_preserve_on_startup_with_hash,
    materialize_remote_conflict_copies, normalized_optional_string, parent_directories,
    remote_file_paths_by_local_path, remove_local_path, scan_local_tree_with_progress,
    spawn_ui_server, startup_add_delete_conflicts, startup_baseline_state_from_remote_index,
    startup_dual_modify_conflicts_with_hash, startup_remote_delete_wins_paths_with_hash,
    try_record_modification, upload_local_file,
};

pub(crate) mod materialization;
mod remote_observations;
#[cfg(test)]
use materialization::apply_remote_snapshot;
use remote_observations::{RemoteObservation, SnapshotFreshness};

pub type FolderAgentClientIdentityPersistence = fn(&ClientIdentityMaterial) -> Result<()>;

/// A preconfigured client owned by the embedding process.
///
/// Embedders such as the Android app use this handle to give every folder-sync
/// runtime the same transport router and managed route controller as the rest
/// of the process. Cloning the handle does not construct or probe another
/// client; `BerryKeepClient` and `ManagedBerryKeepClient` both retain their
/// existing Arc-backed shared state.
#[derive(Clone)]
pub struct FolderAgentSharedClient {
    client: BerryKeepClient,
    managed_client: Option<ManagedBerryKeepClient>,
}

impl std::fmt::Debug for FolderAgentSharedClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FolderAgentSharedClient")
            .field(
                "connection_runtime_id",
                &self.client.connection_runtime_id(),
            )
            .field("managed", &self.managed_client.is_some())
            .finish()
    }
}

impl FolderAgentSharedClient {
    pub fn from_client(client: BerryKeepClient) -> Self {
        Self {
            client,
            managed_client: None,
        }
    }

    pub fn from_managed_client(managed_client: ManagedBerryKeepClient) -> Self {
        Self {
            client: managed_client.client(),
            managed_client: Some(managed_client),
        }
    }

    fn client(&self) -> BerryKeepClient {
        self.client.clone()
    }

    fn managed_client(&self) -> Option<ManagedBerryKeepClient> {
        self.managed_client.clone()
    }
}

#[derive(Debug, Clone)]
pub struct FolderAgentRuntimeOptions {
    pub root_dir: PathBuf,
    pub state_root_dir: Option<PathBuf>,
    pub connection_name: Option<String>,
    pub local_tree_uri: Option<String>,
    pub server_base_url: Option<String>,
    pub client_bootstrap_json: Option<String>,
    pub server_ca_pem: Option<String>,
    pub client_identity_json: Option<String>,
    pub persist_client_identity: Option<FolderAgentClientIdentityPersistence>,
    pub managed_client_options: ManagedClientOptions,
    /// Reuses a client owned by the embedding process instead of constructing
    /// another client from the connection fields above.
    pub shared_client: Option<FolderAgentSharedClient>,
    pub prefix: Option<String>,
    pub depth: usize,
    pub remote_refresh_interval_ms: u64,
    pub remote_notification_wait_timeout_ms: u64,
    pub local_scan_interval_ms: u64,
    pub local_watch_fallback_scan_interval_ms: u64,
    pub no_watch_local: bool,
    pub run_once: bool,
    pub ui_bind: Option<String>,
}

pub fn run_folder_agent(options: &FolderAgentRuntimeOptions) -> Result<()> {
    let running = Arc::new(AtomicBool::new(true));
    run_folder_agent_with_control(options, running, true, None)
}

pub type FolderAgentStatusCallback = Arc<dyn Fn(FolderAgentRuntimeStatus) + Send + Sync + 'static>;
pub type FolderAgentWakeCallback = Arc<dyn Fn() + Send + Sync + 'static>;

#[derive(Debug, Clone, Serialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FolderAgentRuntimeMetrics {
    pub local_entry_count: u64,
    pub local_file_count: u64,
    pub local_directory_count: u64,
    pub remote_entry_count: u64,
    pub remote_file_count: u64,
    pub remote_directory_count: u64,
    pub changed_path_count: u64,
    pub uploaded_file_count: u64,
    pub downloaded_file_count: u64,
    pub deleted_remote_file_count: u64,
    pub removed_local_path_count: u64,
    pub ensured_directory_count: u64,
    pub preserved_local_file_count: u64,
    pub startup_conflict_count: u64,
}

impl FolderAgentRuntimeMetrics {
    pub fn from_states(
        local_state: Option<&LocalTreeState>,
        remote_index: Option<&RemoteTreeIndex>,
    ) -> Self {
        let mut metrics = Self::default();
        if let Some(local_state) = local_state {
            metrics.apply_local_state(local_state);
        }
        if let Some(remote_index) = remote_index {
            metrics.apply_remote_index(remote_index);
        }
        metrics
    }

    pub fn apply_local_state(&mut self, local_state: &LocalTreeState) {
        self.local_entry_count = usize_to_u64(local_state.len());
        self.local_file_count = usize_to_u64(
            local_state
                .values()
                .filter(|entry| entry.kind == LocalEntryKind::File)
                .count(),
        );
        self.local_directory_count = self.local_entry_count.saturating_sub(self.local_file_count);
    }

    pub fn apply_remote_index(&mut self, remote_index: &RemoteTreeIndex) {
        self.remote_directory_count = usize_to_u64(remote_index.directories.len());
        self.remote_file_count = usize_to_u64(remote_index.files.len());
        self.remote_entry_count = self
            .remote_directory_count
            .saturating_add(self.remote_file_count);
    }

    pub fn apply_snapshot(&mut self, snapshot: &SyncSnapshot, scope: &PathScope) {
        let mut remote_directory_count = 0usize;
        let mut remote_file_count = 0usize;

        for entry in &snapshot.remote {
            let remote_path = crate::normalize_relative_path(&entry.path);
            let Some(local_path) = scope.remote_to_local(&remote_path) else {
                continue;
            };
            if local_path.is_empty() {
                continue;
            }

            match entry.kind {
                EntryKind::Directory => remote_directory_count += 1,
                EntryKind::File => remote_file_count += 1,
            }
        }

        self.remote_directory_count = usize_to_u64(remote_directory_count);
        self.remote_file_count = usize_to_u64(remote_file_count);
        self.remote_entry_count = self
            .remote_directory_count
            .saturating_add(self.remote_file_count);
    }
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct FolderAgentRuntimeStatus {
    pub state: String,
    pub message: String,
    pub updated_unix_ms: u64,
    pub phase: String,
    pub activity: String,
    pub scope_label: String,
    pub root_dir: String,
    pub local_tree_uri: Option<String>,
    pub connection_target: Option<String>,
    pub storage_mode: String,
    pub watch_mode: String,
    pub run_mode: String,
    pub last_success_unix_ms: Option<u64>,
    pub last_error: Option<String>,
    pub connection_diagnostics: Option<ClientConnectionDiagnostics>,
    pub metrics: FolderAgentRuntimeMetrics,
}

impl FolderAgentRuntimeStatus {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        options: &FolderAgentRuntimeOptions,
        connection_target: Option<&str>,
        storage_mode: &str,
        watch_mode: &str,
        state: impl Into<String>,
        phase: impl Into<String>,
        activity: impl Into<String>,
        message: impl Into<String>,
        metrics: FolderAgentRuntimeMetrics,
        last_success_unix_ms: Option<u64>,
        last_error: Option<String>,
    ) -> Self {
        Self {
            state: state.into(),
            message: message.into(),
            updated_unix_ms: now_unix_ms(),
            phase: phase.into(),
            activity: activity.into(),
            scope_label: options.prefix.as_deref().unwrap_or("<root>").to_string(),
            root_dir: options.root_dir.display().to_string(),
            local_tree_uri: options.local_tree_uri.clone(),
            connection_target: connection_target.map(ToOwned::to_owned),
            storage_mode: storage_mode.to_string(),
            watch_mode: watch_mode.to_string(),
            run_mode: if options.run_once {
                "once".to_string()
            } else {
                "continuous".to_string()
            },
            last_success_unix_ms,
            last_error,
            connection_diagnostics: None,
            metrics,
        }
    }

    pub fn with_connection_diagnostics(
        mut self,
        connection_diagnostics: ClientConnectionDiagnostics,
    ) -> Self {
        self.connection_diagnostics = Some(connection_diagnostics);
        self
    }
}

pub trait FolderAgentLocalBackend {
    fn storage_mode_label(&self, options: &FolderAgentRuntimeOptions) -> &'static str;

    fn watch_mode_label(&self, options: &FolderAgentRuntimeOptions) -> &'static str;

    fn local_tree_label(&self, _options: &FolderAgentRuntimeOptions) -> &'static str {
        "local files"
    }

    fn file_hash_label(&self, _options: &FolderAgentRuntimeOptions) -> &'static str {
        "local file"
    }

    fn watch_idle_message(&self, _options: &FolderAgentRuntimeOptions) -> String {
        "Watching for changes; local and remote state are aligned".to_string()
    }

    fn watch_after_local_sync_message(
        &self,
        _options: &FolderAgentRuntimeOptions,
        summary: &str,
    ) -> String {
        format!("Watching for changes after local sync: {summary}")
    }

    fn state_identity_root(&self, options: &FolderAgentRuntimeOptions) -> Result<PathBuf>;

    fn prepare(&mut self, options: &FolderAgentRuntimeOptions) -> Result<()>;

    fn cleanup_startup_artifacts(&mut self, _options: &FolderAgentRuntimeOptions) -> Result<()> {
        Ok(())
    }

    fn materialize_remote_conflict_copies(
        &mut self,
        _options: &FolderAgentRuntimeOptions,
        _client: &BerryKeepClient,
        _scope: &PathScope,
        _conflicts: &[crate::StartupConflict],
    ) -> Result<()> {
        Ok(())
    }

    fn preserve_local_conflict(
        &mut self,
        _options: &FolderAgentRuntimeOptions,
        _path: &str,
    ) -> Result<()> {
        anyhow::bail!("this storage backend does not support preserving a local conflict copy")
    }

    fn scan_local_tree_with_progress(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        on_progress: &mut dyn FnMut(&LocalTreeScanProgress),
    ) -> Result<LocalTreeState>;

    fn local_entry_state(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<Option<LocalEntryState>>;

    fn file_content_fingerprint(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<String>;

    fn ensure_local_directory(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<()>;

    fn upload_local_file(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        client: &BerryKeepClient,
        scope: &PathScope,
        relative_path: &str,
        size_bytes: u64,
    ) -> Result<String>;

    fn download_remote_file(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        client: &BerryKeepClient,
        local_relative_path: &str,
        remote_key: &str,
    ) -> Result<()>;

    fn remove_local_path(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<()>;

    fn start_local_change_monitor(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        on_local_change: FolderAgentWakeCallback,
    ) -> Result<()>;

    fn local_watch_hints_available(&self, _options: &FolderAgentRuntimeOptions) -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum LocalChangeMonitorState {
    #[default]
    Uninitialized,
    WatchHints,
    PollingFallback,
}

enum FolderAgentRuntimeEvent {
    RemoteUpdate(RemoteObservation),
    LocalHint,
    Shutdown,
}

#[derive(Default)]
struct NativeFilesystemBackend {
    watcher: Option<RecommendedWatcher>,
    local_change_monitor_state: LocalChangeMonitorState,
}

impl FolderAgentLocalBackend for NativeFilesystemBackend {
    fn storage_mode_label(&self, _options: &FolderAgentRuntimeOptions) -> &'static str {
        "filesystem"
    }

    fn watch_mode_label(&self, options: &FolderAgentRuntimeOptions) -> &'static str {
        watch_mode_label(options, self.local_change_monitor_state)
    }

    fn state_identity_root(&self, options: &FolderAgentRuntimeOptions) -> Result<PathBuf> {
        Ok(options.root_dir.clone())
    }

    fn prepare(&mut self, options: &FolderAgentRuntimeOptions) -> Result<()> {
        fs::create_dir_all(&options.root_dir).with_context(|| {
            format!(
                "failed to create root directory {}",
                options.root_dir.display()
            )
        })
    }

    fn cleanup_startup_artifacts(&mut self, options: &FolderAgentRuntimeOptions) -> Result<()> {
        cleanup_berrykeep_part_files(&options.root_dir, false).map(|_| ())
    }

    fn materialize_remote_conflict_copies(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        client: &BerryKeepClient,
        scope: &PathScope,
        conflicts: &[crate::StartupConflict],
    ) -> Result<()> {
        materialize_remote_conflict_copies(&options.root_dir, client, scope, conflicts)
    }

    fn preserve_local_conflict(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        path: &str,
    ) -> Result<()> {
        crate::folder_agent_conflicts::preserve_local_conflict_copy(
            &options.root_dir,
            path,
            &absolute_path(&options.root_dir, path),
        )
    }

    fn scan_local_tree_with_progress(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        on_progress: &mut dyn FnMut(&LocalTreeScanProgress),
    ) -> Result<LocalTreeState> {
        scan_local_tree_with_progress(&options.root_dir, |progress| on_progress(progress))
    }

    fn local_entry_state(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<Option<LocalEntryState>> {
        local_entry_state_for_path(&options.root_dir, relative_path)
    }

    fn file_content_fingerprint(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<String> {
        local_file_content_fingerprint(&options.root_dir, relative_path)
    }

    fn ensure_local_directory(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<()> {
        let absolute = absolute_path(&options.root_dir, relative_path);
        match fs::metadata(&absolute) {
            Ok(metadata) if metadata.is_dir() => return Ok(()),
            Ok(_) => {
                fs::remove_file(&absolute).with_context(|| {
                    format!(
                        "failed to remove local file before materializing remote directory {}",
                        absolute.display()
                    )
                })?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("failed to inspect local path {}", absolute.display())
                });
            }
        }
        fs::create_dir_all(&absolute).with_context(|| {
            format!(
                "failed to materialize remote directory {}",
                absolute.display()
            )
        })
    }

    fn upload_local_file(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        client: &BerryKeepClient,
        scope: &PathScope,
        relative_path: &str,
        size_bytes: u64,
    ) -> Result<String> {
        upload_local_file(
            &options.root_dir,
            client,
            scope,
            relative_path,
            size_bytes,
            None,
            None,
        )
    }

    fn download_remote_file(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        client: &BerryKeepClient,
        local_relative_path: &str,
        remote_key: &str,
    ) -> Result<()> {
        download_remote_file(
            &options.root_dir,
            client,
            local_relative_path,
            remote_key,
            None,
            None,
            None,
            None,
        )
    }

    fn remove_local_path(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<()> {
        remove_local_path(&options.root_dir, relative_path, None, None, None)
    }

    fn start_local_change_monitor(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        on_local_change: FolderAgentWakeCallback,
    ) -> Result<()> {
        self.watcher = None;
        self.local_change_monitor_state = LocalChangeMonitorState::PollingFallback;

        if options.run_once || options.no_watch_local {
            return Ok(());
        }

        match start_local_watcher(options.root_dir.clone(), on_local_change) {
            Ok(watcher) => {
                self.watcher = Some(watcher);
                self.local_change_monitor_state = LocalChangeMonitorState::WatchHints;
            }
            Err(error) => {
                tracing::warn!(
                    "local-watch: failed to start filesystem watcher for {}; falling back to periodic rescans: {error:#}",
                    options.root_dir.display()
                );
            }
        }
        Ok(())
    }

    fn local_watch_hints_available(&self, _options: &FolderAgentRuntimeOptions) -> bool {
        self.local_change_monitor_state == LocalChangeMonitorState::WatchHints
    }
}

pub fn run_folder_agent_with_control(
    options: &FolderAgentRuntimeOptions,
    running: Arc<AtomicBool>,
    install_signal_handler: bool,
    status_callback: Option<FolderAgentStatusCallback>,
) -> Result<()> {
    let mut backend = NativeFilesystemBackend::default();
    run_folder_agent_with_backend_control(
        options,
        running,
        install_signal_handler,
        status_callback,
        &mut backend,
    )
}

pub fn run_folder_agent_with_backend_control<B: FolderAgentLocalBackend>(
    options: &FolderAgentRuntimeOptions,
    running: Arc<AtomicBool>,
    install_signal_handler: bool,
    status_callback: Option<FolderAgentStatusCallback>,
    backend: &mut B,
) -> Result<()> {
    common::logging::init_compact_tracing_default("info");
    let prefix_label = options.prefix.as_deref().unwrap_or("<root>");
    emit_status(
        status_callback.as_ref(),
        options,
        None,
        backend.storage_mode_label(options),
        backend.watch_mode_label(options),
        "starting",
        "startup",
        "initializing",
        format!(
            "Starting folder sync runtime for prefix={prefix_label} root={}",
            options.root_dir.display()
        ),
        FolderAgentRuntimeMetrics::default(),
        None,
        None,
    );
    let result = run_folder_agent_inner(
        options,
        running,
        install_signal_handler,
        status_callback.clone(),
        backend,
    );

    if let Err(error) = &result {
        emit_status(
            status_callback.as_ref(),
            options,
            None,
            backend.storage_mode_label(options),
            backend.watch_mode_label(options),
            "error",
            "error",
            "failed",
            format!("Folder sync runtime failed: {error:#}"),
            FolderAgentRuntimeMetrics::default(),
            None,
            Some(format!("{error:#}")),
        );
    }

    result
}

#[derive(Debug, Clone, Copy, Default)]
struct LocalSyncOutcome {
    changed_path_count: usize,
    ensured_directory_count: usize,
    uploaded_file_count: usize,
    deleted_remote_file_count: usize,
}

impl LocalSyncOutcome {
    fn is_empty(self) -> bool {
        self.ensured_directory_count == 0
            && self.uploaded_file_count == 0
            && self.deleted_remote_file_count == 0
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct RemoteApplyOutcome {
    changed_path_count: usize,
    ensured_directory_count: usize,
    downloaded_file_count: usize,
    removed_local_path_count: usize,
    completed_work_count: usize,
    local_mutation_attempt_count: usize,
}

impl RemoteApplyOutcome {
    fn accumulate(&mut self, other: Self) {
        self.changed_path_count += other.changed_path_count;
        self.ensured_directory_count += other.ensured_directory_count;
        self.downloaded_file_count += other.downloaded_file_count;
        self.removed_local_path_count += other.removed_local_path_count;
        self.completed_work_count += other.completed_work_count;
        self.local_mutation_attempt_count += other.local_mutation_attempt_count;
    }
}

#[derive(Debug, Clone)]
struct BlockingStatusProgress {
    options: FolderAgentRuntimeOptions,
    connection_target: Option<String>,
    storage_mode: String,
    watch_mode: String,
    state: String,
    phase: String,
    activity: String,
    base_message: String,
    metrics: FolderAgentRuntimeMetrics,
    last_success_unix_ms: Option<u64>,
    last_error: Option<String>,
}

#[derive(Debug, Clone)]
struct LocalScanStatusContext {
    options: FolderAgentRuntimeOptions,
    connection_target: String,
    state: String,
    phase: String,
    base_message: String,
    last_success_unix_ms: Option<u64>,
}

fn run_folder_agent_inner<B: FolderAgentLocalBackend>(
    options: &FolderAgentRuntimeOptions,
    running: Arc<AtomicBool>,
    install_signal_handler: bool,
    status_callback: Option<FolderAgentStatusCallback>,
    backend: &mut B,
) -> Result<()> {
    let scope = PathScope::new(options.prefix.clone());
    let storage_mode = backend.storage_mode_label(options);
    let watch_mode = backend.watch_mode_label(options);
    let local_tree_label = backend.local_tree_label(options);
    let file_hash_label = backend.file_hash_label(options);
    let idle_watch_message = backend.watch_idle_message(options);
    let connection_target = describe_connection_target(
        options.server_base_url.as_deref(),
        options.client_bootstrap_json.as_deref(),
    )?;
    let mut last_success_unix_ms = None;
    let last_success_shared = Arc::new(AtomicU64::new(0));
    let state_identity_root = backend.state_identity_root(options)?;
    let state_store = match options.state_root_dir.as_deref() {
        Some(state_root_dir) => StartupStateStore::new_with_state_root(
            &state_identity_root,
            &scope,
            &connection_target,
            state_root_dir,
        ),
        None => StartupStateStore::new(&state_identity_root, &scope, &connection_target),
    };
    let materialization_journal = materialization::open(&state_store)?;
    let modification_log_store = match options.state_root_dir.as_deref() {
        Some(state_root_dir) => ModificationLogStore::new_with_state_root(
            &state_identity_root,
            &options.root_dir,
            &scope,
            &connection_target,
            state_root_dir,
        ),
        None => ModificationLogStore::new(
            &state_identity_root,
            &options.root_dir,
            &scope,
            &connection_target,
        ),
    };
    let startup_reconcile_log_context = ModificationLogContext::new(
        ModificationPhase::Startup,
        ModificationTriggerSource::StartupReconcile,
    );
    let remote_refresh_log_context = ModificationLogContext::new(
        ModificationPhase::SteadyState,
        ModificationTriggerSource::RemoteRefresh,
    );
    let local_watch_log_context = ModificationLogContext::new(
        ModificationPhase::SteadyState,
        ModificationTriggerSource::LocalWatch,
    );
    let local_scan_log_context = ModificationLogContext::new(
        ModificationPhase::SteadyState,
        ModificationTriggerSource::LocalScan,
    );

    backend.prepare(options)?;

    let _ui_handle = if let Some(bind_addr) = options.ui_bind.as_deref() {
        let listener = std::net::TcpListener::bind(bind_addr)
            .with_context(|| format!("ui: failed to bind to {bind_addr}"))?;
        listener
            .set_nonblocking(true)
            .context("ui: failed to set listener to nonblocking")?;
        let addr = listener
            .local_addr()
            .context("ui: failed to determine bound address")?;
        tracing::info!("ui: listening on http://{addr}");

        let ui_state = FolderAgentUiState::new(
            options.root_dir.clone(),
            connection_target.clone(),
            options.server_base_url.clone(),
            options.client_bootstrap_json.clone(),
            options.server_ca_pem.clone(),
            options.client_identity_json.clone(),
            scope.clone(),
            state_store.clone(),
            modification_log_store.clone(),
        );
        Some(spawn_ui_server(listener, ui_state))
    } else {
        None
    };

    if let Err(error) = backend.cleanup_startup_artifacts(options) {
        tracing::warn!("startup-state: failed to cleanup partial download artifacts: {error}");
    }

    let initial_scan_message = format!("Scanning {local_tree_label} before initial reconciliation");

    emit_status(
        status_callback.as_ref(),
        options,
        Some(&connection_target),
        storage_mode,
        watch_mode,
        "starting",
        "startup",
        "scanning-local-tree",
        &initial_scan_message,
        FolderAgentRuntimeMetrics::default(),
        last_success_unix_ms,
        None,
    );
    let local_state_before_remote_sync = scan_local_tree_with_status_progress(
        backend,
        options,
        &connection_target,
        status_callback.as_ref(),
        "starting",
        "startup",
        &initial_scan_message,
        None,
        last_success_unix_ms,
    )
    .context("failed to scan local state before initial remote sync")?;
    let local_scan_sample = sample_local_paths(&local_state_before_remote_sync, 5);
    let local_scan_metrics =
        FolderAgentRuntimeMetrics::from_states(Some(&local_state_before_remote_sync), None);
    emit_status(
        status_callback.as_ref(),
        options,
        Some(&connection_target),
        storage_mode,
        watch_mode,
        "starting",
        "startup",
        "scanning-local-tree",
        format!(
            "Initial local scan found {} path(s) under root={} sample=[{}]",
            local_state_before_remote_sync.len(),
            options.root_dir.display(),
            local_scan_sample
        ),
        local_scan_metrics.clone(),
        last_success_unix_ms,
        None,
    );

    let baseline_before_remote_sync =
        match load_local_baseline_with_retries(&state_store, 6, Duration::from_millis(100)) {
            Ok(state) => Some(state),
            Err(error) => {
                tracing::warn!("startup-state: failed to load sqlite baseline: {error}");
                state_store.quarantine_corrupt().ok();
                None
            }
        };
    let baseline_hashes_before_remote_sync = if baseline_before_remote_sync.is_some() {
        match load_local_baseline_hashes_with_retries(&state_store, 6, Duration::from_millis(100)) {
            Ok(hashes) => hashes,
            Err(error) => {
                tracing::warn!("startup-state: failed to load sqlite baseline hashes: {error}");
                BTreeMap::new()
            }
        }
    } else {
        BTreeMap::new()
    };

    let configured_client = configured_client(options)?;
    if configured_client.managed_client.is_some() {
        tracing::info!("using shared Rendezvous-managed client routes for folder sync");
    }
    let client = configured_client.client.clone();
    let status_callback = attach_connection_diagnostics(status_callback, client.clone());
    let snapshot_scope = RemoteSnapshotScope::new(
        scope.remote_prefix().map(ToString::to_string),
        options.depth,
        None,
    );

    emit_status(
        status_callback.as_ref(),
        options,
        Some(&connection_target),
        storage_mode,
        watch_mode,
        "starting",
        "startup",
        "fetching-remote-snapshot",
        "Fetching initial remote snapshot",
        local_scan_metrics.clone(),
        last_success_unix_ms,
        None,
    );
    let initial_fetcher = RemoteSnapshotFetcher::new(client.clone(), snapshot_scope.clone());
    let initial_snapshot = fetch_remote_snapshot_with_status_progress(
        options,
        &connection_target,
        "filesystem",
        watch_mode,
        status_callback.as_ref(),
        "starting",
        "startup",
        "fetching-remote-snapshot",
        "Fetching initial remote snapshot",
        &initial_fetcher,
        local_scan_metrics.clone(),
        last_success_unix_ms,
        None,
    )
    .context("failed to fetch initial remote snapshot")?;
    let remote_files_before_remote_sync =
        remote_file_paths_by_local_path(&initial_snapshot, &scope);
    let remote_hashes_before_remote_sync =
        crate::remote_file_content_fingerprints_by_local_path(&initial_snapshot, &scope);
    let preserve_local_files = local_paths_to_preserve_on_startup_with_hash(
        &local_state_before_remote_sync,
        baseline_before_remote_sync.as_ref(),
        &baseline_hashes_before_remote_sync,
        &remote_hashes_before_remote_sync,
        file_hash_label,
        |path| backend.file_content_fingerprint(options, path),
    );
    let matching_remote_files = local_paths_matching_remote_on_startup(
        &local_state_before_remote_sync,
        baseline_before_remote_sync.as_ref(),
        &baseline_hashes_before_remote_sync,
        &remote_hashes_before_remote_sync,
        file_hash_label,
        |path| backend.file_content_fingerprint(options, path),
    );
    for path in &matching_remote_files {
        let Some(entry_state) = local_state_before_remote_sync.get(path) else {
            continue;
        };
        state_store
            .upsert_baseline_entry_with_hash(
                path,
                entry_state,
                remote_hashes_before_remote_sync
                    .get(path)
                    .map(String::as_str),
            )
            .with_context(|| {
                format!("failed to repair baseline fingerprint for startup-matched file {path}")
            })?;
    }
    let remote_delete_wins_paths = startup_remote_delete_wins_paths_with_hash(
        &local_state_before_remote_sync,
        baseline_before_remote_sync.as_ref(),
        &baseline_hashes_before_remote_sync,
        &remote_files_before_remote_sync,
        &preserve_local_files,
        file_hash_label,
        |path| backend.file_content_fingerprint(options, path),
    );
    let mut startup_conflicts = startup_add_delete_conflicts(
        &local_state_before_remote_sync,
        baseline_before_remote_sync.as_ref(),
        &remote_files_before_remote_sync,
        &preserve_local_files,
        &remote_delete_wins_paths,
    );
    startup_conflicts.extend(startup_dual_modify_conflicts_with_hash(
        &local_state_before_remote_sync,
        baseline_before_remote_sync.as_ref(),
        &baseline_hashes_before_remote_sync,
        &remote_hashes_before_remote_sync,
        &preserve_local_files,
        file_hash_label,
        |path| backend.file_content_fingerprint(options, path),
    ));
    if let Err(error) =
        backend.materialize_remote_conflict_copies(options, &client, &scope, &startup_conflicts)
    {
        tracing::warn!("startup-state: failed to materialize conflict copies: {error}");
    }

    let mut startup_metrics =
        FolderAgentRuntimeMetrics::from_states(Some(&local_state_before_remote_sync), None);
    startup_metrics.apply_snapshot(&initial_snapshot, &scope);
    startup_metrics.preserved_local_file_count = usize_to_u64(preserve_local_files.len());
    startup_metrics.startup_conflict_count = usize_to_u64(startup_conflicts.len());
    startup_metrics.removed_local_path_count = usize_to_u64(remote_delete_wins_paths.len());
    emit_status(
        status_callback.as_ref(),
        options,
        Some(&connection_target),
        storage_mode,
        watch_mode,
        "starting",
        "startup",
        "reconciling-startup",
        format!(
            "Reconciling startup state: {} remote entrie(s), {} preserved local file(s), {} startup conflict(s), {} remote-delete winner(s)",
            startup_metrics.remote_entry_count,
            startup_metrics.preserved_local_file_count,
            startup_metrics.startup_conflict_count,
            startup_metrics.removed_local_path_count,
        ),
        startup_metrics,
        last_success_unix_ms,
        None,
    );

    let mut local_state = local_state_before_remote_sync;
    let mut remote_index = RemoteTreeIndex::default();
    let mut suppressed_uploads: BTreeMap<String, LocalEntryState> = BTreeMap::new();
    // Capture only choices still awaiting execution at this startup. They may
    // finish during the initial drain, but completed history from an earlier
    // startup must never suppress a newly detected conflict at the same path.
    let explicit_resolutions = materialization::resolution_paths(&materialization_journal)?;
    let mut initial_remote_outcome = materialization::apply_remote_snapshot_with_journal(
        &materialization_journal,
        backend,
        options,
        &client,
        &initial_snapshot,
        Some(&mut local_state),
        None,
        Some(&preserve_local_files),
        Some(&matching_remote_files),
        Some(&state_store),
        &scope,
        &mut suppressed_uploads,
        &mut remote_index,
        Some(&modification_log_store),
        Some(&startup_reconcile_log_context),
    )?;
    for path in &remote_delete_wins_paths {
        let remote_key = scope.local_to_remote(path).unwrap_or_else(|| path.clone());
        remove_local_path_with_logging(
            backend,
            options,
            path,
            remote_key.as_str(),
            Some(&state_store),
            Some(&modification_log_store),
            Some(&startup_reconcile_log_context),
        )?;
        suppressed_uploads.remove(path);
        remove_local_state_path_and_descendants(&mut local_state, path);
    }
    initial_remote_outcome.removed_local_path_count += remote_delete_wins_paths.len();
    local_state = startup_baseline_state_from_remote_index(
        &local_state,
        &remote_index,
        &preserve_local_files,
    );
    seed_downloaded_remote_files_into_local_state(
        &mut local_state,
        &remote_index,
        &suppressed_uploads,
        Some(&preserve_local_files),
    );
    state_store
        .persist_local_baseline(&local_state)
        .context("failed to persist sqlite baseline after remote apply during startup")?;

    let mut initial_remote_metrics =
        FolderAgentRuntimeMetrics::from_states(Some(&local_state), Some(&remote_index));
    initial_remote_metrics.changed_path_count =
        usize_to_u64(initial_remote_outcome.changed_path_count);
    initial_remote_metrics.downloaded_file_count =
        usize_to_u64(initial_remote_outcome.downloaded_file_count);
    initial_remote_metrics.ensured_directory_count =
        usize_to_u64(initial_remote_outcome.ensured_directory_count);
    initial_remote_metrics.removed_local_path_count =
        usize_to_u64(initial_remote_outcome.removed_local_path_count);
    initial_remote_metrics.preserved_local_file_count = usize_to_u64(preserve_local_files.len());
    initial_remote_metrics.startup_conflict_count = usize_to_u64(startup_conflicts.len());
    emit_status(
        status_callback.as_ref(),
        options,
        Some(&connection_target),
        storage_mode,
        watch_mode,
        "syncing",
        "startup",
        "applying-remote-snapshot",
        format!(
            "Applied startup remote snapshot: {}",
            format_remote_apply_summary(initial_remote_outcome)
        ),
        initial_remote_metrics,
        last_success_unix_ms,
        None,
    );

    let startup_local_sync_message =
        format!("Scanning {local_tree_label} and reconciling startup local changes");

    let blocked_startup_paths = materialization::blocked_local_paths(&materialization_journal)?;
    let initial_local_sync_outcome = run_with_status_heartbeat(
        status_callback.clone(),
        BlockingStatusProgress {
            options: options.clone(),
            connection_target: Some(connection_target.clone()),
            storage_mode: storage_mode.to_string(),
            watch_mode: watch_mode.to_string(),
            state: "syncing".to_string(),
            phase: "startup".to_string(),
            activity: "scanning-local-tree".to_string(),
            base_message: startup_local_sync_message.clone(),
            metrics: FolderAgentRuntimeMetrics::from_states(
                Some(&local_state),
                Some(&remote_index),
            ),
            last_success_unix_ms,
            last_error: None,
        },
        || {
            sync_local_changes(
                backend,
                options,
                &client,
                &mut local_state,
                Some(&state_store),
                &scope,
                &mut remote_index,
                &mut suppressed_uploads,
                Some(&modification_log_store),
                Some(&startup_reconcile_log_context),
                status_callback.as_ref(),
                Some(&LocalScanStatusContext {
                    options: options.clone(),
                    connection_target: connection_target.clone(),
                    state: "syncing".to_string(),
                    phase: "startup".to_string(),
                    base_message: startup_local_sync_message.clone(),
                    last_success_unix_ms,
                }),
                Some(&blocked_startup_paths),
            )
        },
    )?;

    state_store
        .persist_local_baseline(&local_state)
        .context("failed to persist sqlite baseline after startup reconciliation")?;
    startup_conflicts.retain(|conflict| !explicit_resolutions.contains(&conflict.path));
    state_store
        .persist_startup_conflicts(&startup_conflicts)
        .context("failed to persist startup conflicts")?;
    materialization::publish_conflicts(&materialization_journal, &state_store)?;

    last_success_unix_ms = Some(now_unix_ms());
    let mut initial_runtime_metrics =
        FolderAgentRuntimeMetrics::from_states(Some(&local_state), Some(&remote_index));
    initial_runtime_metrics.changed_path_count = usize_to_u64(
        initial_remote_outcome.changed_path_count + initial_local_sync_outcome.changed_path_count,
    );
    initial_runtime_metrics.uploaded_file_count =
        usize_to_u64(initial_local_sync_outcome.uploaded_file_count);
    initial_runtime_metrics.downloaded_file_count =
        usize_to_u64(initial_remote_outcome.downloaded_file_count);
    initial_runtime_metrics.deleted_remote_file_count =
        usize_to_u64(initial_local_sync_outcome.deleted_remote_file_count);
    initial_runtime_metrics.removed_local_path_count =
        usize_to_u64(initial_remote_outcome.removed_local_path_count);
    initial_runtime_metrics.ensured_directory_count = usize_to_u64(
        initial_remote_outcome.ensured_directory_count
            + initial_local_sync_outcome.ensured_directory_count,
    );
    initial_runtime_metrics.preserved_local_file_count = usize_to_u64(preserve_local_files.len());
    initial_runtime_metrics.startup_conflict_count = usize_to_u64(startup_conflicts.len());
    let initial_sync_message = materialization::status_message(
        &materialization_journal,
        format!(
            "Initial sync complete: {} and {}",
            format_remote_apply_summary(initial_remote_outcome),
            format_local_sync_summary(initial_local_sync_outcome)
        ),
    )?;

    if options.run_once {
        emit_status(
            status_callback.as_ref(),
            options,
            Some(&connection_target),
            storage_mode,
            watch_mode,
            "stopped",
            "shutdown",
            "completed-one-shot",
            initial_sync_message,
            initial_runtime_metrics,
            last_success_unix_ms,
            None,
        );
        return Ok(());
    }

    let (runtime_event_tx, runtime_event_rx) = mpsc::channel::<FolderAgentRuntimeEvent>();
    let wake_runtime: FolderAgentWakeCallback = Arc::new({
        let runtime_event_tx = runtime_event_tx.clone();
        move || {
            let _ = runtime_event_tx.send(FolderAgentRuntimeEvent::Shutdown);
        }
    });
    if install_signal_handler {
        install_ctrlc_handler(running.clone(), Some(wake_runtime))?;
    }
    emit_status(
        status_callback.as_ref(),
        options,
        Some(&connection_target),
        storage_mode,
        watch_mode,
        "running",
        "steady-state",
        "watching-for-changes",
        initial_sync_message,
        initial_runtime_metrics.clone(),
        last_success_unix_ms,
        None,
    );

    let refresh_interval = Duration::from_millis(options.remote_refresh_interval_ms.max(250));

    let notification_wait_timeout = remote_notification_wait_timeout(options);
    let refresh_poller =
        RemoteSnapshotPoller::server_notifications(notification_wait_timeout, refresh_interval);
    let refresh_fetcher = RemoteSnapshotFetcher::new(client.clone(), snapshot_scope);
    let latest_metrics = Arc::new(Mutex::new(initial_runtime_metrics.clone()));
    store_optional_unix_ms(&last_success_shared, last_success_unix_ms);
    let remote_running = running.clone();
    let remote_stop_signal = running.clone();
    let remote_status_callback = status_callback.clone();
    let remote_options = options.clone();
    let remote_connection_target = connection_target.clone();
    let remote_storage_mode = storage_mode.to_string();
    let remote_watch_mode = watch_mode.to_string();
    let remote_latest_metrics = latest_metrics.clone();
    let remote_last_success = last_success_shared.clone();
    let remote_idle_message = "Watching for remote changes".to_owned();
    let remote_event_tx = runtime_event_tx.clone();
    let snapshot_freshness = SnapshotFreshness::default();
    let fetch_freshness = snapshot_freshness.clone();
    let delivery_freshness = snapshot_freshness.clone();
    let refresh_freshness = snapshot_freshness.clone();

    let remote_thread = refresh_poller
        .spawn_fetcher_loop_with_fetch_and_unchanged_snapshot_refresh(
            remote_running,
            Some(initial_snapshot),
            refresh_fetcher,
            move |refresh_fetcher| {
                fetch_freshness.begin_fetch();
                fetch_remote_snapshot_with_status_progress(
                    &remote_options,
                    &remote_connection_target,
                    &remote_storage_mode,
                    &remote_watch_mode,
                    remote_status_callback.as_ref(),
                    "running",
                    "steady-state",
                    "checking-remote-snapshot",
                    "Checking remote snapshot for changes",
                    refresh_fetcher,
                    latest_metrics_value(&remote_latest_metrics),
                    load_optional_unix_ms(&remote_last_success),
                    Some(remote_idle_message.as_str()),
                )
            },
            move |update| {
                if remote_event_tx
                    .send(FolderAgentRuntimeEvent::RemoteUpdate(
                        delivery_freshness.tag(update),
                    ))
                    .is_err()
                {
                    remote_stop_signal.store(false, Ordering::SeqCst);
                }
            },
            move || refresh_freshness.needs_refresh(),
        );

    let local_change_wake: FolderAgentWakeCallback = Arc::new({
        let runtime_event_tx = runtime_event_tx.clone();
        move || {
            let _ = runtime_event_tx.send(FolderAgentRuntimeEvent::LocalHint);
        }
    });
    backend.start_local_change_monitor(options, local_change_wake)?;

    let mut next_local_scan = Instant::now()
        + steady_state_local_scan_interval(options, backend.local_watch_hints_available(options));
    let mut pending_local_scan_hint = false;
    let mut pending_remote_updates = Vec::new();
    let mut deferred_remote_paths = BTreeSet::new();
    let mut materialization_schedule = materialization::Schedule::new(&materialization_journal);

    while running.load(Ordering::SeqCst) {
        if !drain_runtime_events(
            &runtime_event_rx,
            &mut pending_remote_updates,
            &mut pending_local_scan_hint,
        ) {
            break;
        }

        let mut next_materialization_retry = materialization_schedule.refresh()?;
        let mut baseline_dirty = false;
        let mut remote_updates_applied = false;
        let mut remote_plan_changed = false;
        let mut combined_remote_outcome = RemoteApplyOutcome::default();
        for update in std::mem::take(&mut pending_remote_updates) {
            let Some(update) = snapshot_freshness.accept(update, &mut deferred_remote_paths) else {
                continue;
            };
            let mut remote_pending_metrics =
                FolderAgentRuntimeMetrics::from_states(Some(&local_state), Some(&remote_index));
            remote_pending_metrics.changed_path_count = usize_to_u64(update.changed_paths.len());
            emit_status(
                status_callback.as_ref(),
                options,
                Some(&connection_target),
                storage_mode,
                watch_mode,
                "syncing",
                "steady-state",
                "applying-remote-snapshot",
                format!("Applying {} remote change(s)", update.changed_paths.len()),
                remote_pending_metrics,
                last_success_unix_ms,
                None,
            );
            let progress = materialization::apply_remote_snapshot_with_journal(
                &materialization_journal,
                backend,
                options,
                &client,
                &update.snapshot,
                Some(&mut local_state),
                Some(&update.changed_paths),
                None,
                None,
                Some(&state_store),
                &scope,
                &mut suppressed_uploads,
                &mut remote_index,
                Some(&modification_log_store),
                Some(&remote_refresh_log_context),
            )?;
            remote_updates_applied |= progress.completed_work_count > 0;
            if progress.local_mutation_attempt_count > 0 {
                snapshot_freshness.local_mutations_committed();
            }
            remote_plan_changed = true;
            combined_remote_outcome.accumulate(progress);
        }

        if !snapshot_freshness.local_writes_paused()
            && next_materialization_retry.is_some_and(|deadline| Instant::now() >= deadline)
        {
            let progress = materialization::drain_remote_work(
                &materialization_journal,
                backend,
                options,
                &client,
                Some(&mut local_state),
                Some(&state_store),
                &scope,
                &mut suppressed_uploads,
                &mut remote_index,
                Some(&modification_log_store),
                Some(&remote_refresh_log_context),
            )?;
            remote_updates_applied |= progress.completed_work_count > 0;
            if progress.local_mutation_attempt_count > 0 {
                snapshot_freshness.local_mutations_committed();
            }
            combined_remote_outcome.accumulate(progress);
        }
        if !snapshot_freshness.local_writes_paused()
            && (remote_plan_changed
                || remote_updates_applied
                || next_materialization_retry.is_some_and(|deadline| Instant::now() >= deadline))
        {
            next_materialization_retry = materialization_schedule.refresh()?;
        }

        if remote_updates_applied {
            seed_downloaded_remote_files_into_local_state(
                &mut local_state,
                &remote_index,
                &suppressed_uploads,
                None,
            );
            // Remote handlers persist successful path baselines incrementally.
            let local_scan_deadline = Instant::now()
                + steady_state_local_scan_interval(
                    options,
                    backend.local_watch_hints_available(options),
                );
            if local_scan_deadline < next_local_scan {
                next_local_scan = local_scan_deadline;
            }
            last_success_unix_ms = Some(now_unix_ms());
            store_optional_unix_ms(&last_success_shared, last_success_unix_ms);
            let mut remote_runtime_metrics =
                FolderAgentRuntimeMetrics::from_states(Some(&local_state), Some(&remote_index));
            remote_runtime_metrics.changed_path_count =
                usize_to_u64(combined_remote_outcome.changed_path_count);
            remote_runtime_metrics.downloaded_file_count =
                usize_to_u64(combined_remote_outcome.downloaded_file_count);
            remote_runtime_metrics.ensured_directory_count =
                usize_to_u64(combined_remote_outcome.ensured_directory_count);
            remote_runtime_metrics.removed_local_path_count =
                usize_to_u64(combined_remote_outcome.removed_local_path_count);
            emit_status(
                status_callback.as_ref(),
                options,
                Some(&connection_target),
                storage_mode,
                watch_mode,
                "running",
                "steady-state",
                "watching-for-changes",
                materialization::status_message(
                    &materialization_journal,
                    format!(
                        "Applied remote changes: {}",
                        format_remote_apply_summary(combined_remote_outcome)
                    ),
                )?,
                remote_runtime_metrics.clone(),
                last_success_unix_ms,
                None,
            );
            set_latest_metrics(&latest_metrics, &remote_runtime_metrics);
        }

        let watch_hints_available = backend.local_watch_hints_available(options);
        let local_scan_interval = steady_state_local_scan_interval(options, watch_hints_available);
        let local_scan_trigger = local_scan_trigger(
            pending_local_scan_hint,
            Instant::now(),
            next_local_scan,
            watch_hints_available,
        )
        .filter(|_| !snapshot_freshness.local_writes_paused());

        if let Some(local_scan_trigger) = local_scan_trigger {
            let local_scan_state = if matches!(local_scan_trigger, LocalScanTrigger::WatchHint) {
                "syncing"
            } else {
                "running"
            };
            let (local_scan_message, local_scan_base_message) = match local_scan_trigger {
                LocalScanTrigger::WatchHint => (
                    format!("Local change detected; scanning {local_tree_label}"),
                    format!(
                        "Scanning {local_tree_label} and reconciling event-driven local changes"
                    ),
                ),
                LocalScanTrigger::PollingInterval => (
                    format!("Checking {local_tree_label} for changes"),
                    format!("Checking {local_tree_label} for changes"),
                ),
                LocalScanTrigger::WatchFallbackInterval => (
                    format!("Verifying {local_tree_label} after a quiet watch interval"),
                    format!("Verifying {local_tree_label} after a quiet watch interval"),
                ),
            };
            emit_status(
                status_callback.as_ref(),
                options,
                Some(&connection_target),
                storage_mode,
                watch_mode,
                local_scan_state,
                "steady-state",
                "scanning-local-tree",
                &local_scan_message,
                FolderAgentRuntimeMetrics::from_states(Some(&local_state), Some(&remote_index)),
                last_success_unix_ms,
                None,
            );
            let blocked_paths = materialization::blocked_local_paths(&materialization_journal)?;
            let local_sync_outcome = run_with_status_heartbeat(
                status_callback.clone(),
                BlockingStatusProgress {
                    options: options.clone(),
                    connection_target: Some(connection_target.clone()),
                    storage_mode: storage_mode.to_string(),
                    watch_mode: watch_mode.to_string(),
                    state: local_scan_state.to_string(),
                    phase: "steady-state".to_string(),
                    activity: "scanning-local-tree".to_string(),
                    base_message: local_scan_base_message.clone(),
                    metrics: FolderAgentRuntimeMetrics::from_states(
                        Some(&local_state),
                        Some(&remote_index),
                    ),
                    last_success_unix_ms,
                    last_error: None,
                },
                || {
                    sync_local_changes(
                        backend,
                        options,
                        &client,
                        &mut local_state,
                        Some(&state_store),
                        &scope,
                        &mut remote_index,
                        &mut suppressed_uploads,
                        Some(&modification_log_store),
                        Some(if pending_local_scan_hint {
                            &local_watch_log_context
                        } else {
                            &local_scan_log_context
                        }),
                        status_callback.as_ref(),
                        Some(&LocalScanStatusContext {
                            options: options.clone(),
                            connection_target: connection_target.clone(),
                            state: local_scan_state.to_string(),
                            phase: "steady-state".to_string(),
                            base_message: local_scan_base_message.clone(),
                            last_success_unix_ms,
                        }),
                        Some(&blocked_paths),
                    )
                },
            );
            // Errors may follow a successful RPC in a multi-step local pass.
            if local_sync_outcome.as_ref().is_err()
                || local_sync_outcome
                    .as_ref()
                    .is_ok_and(|outcome| !outcome.is_empty())
            {
                snapshot_freshness.local_mutations_committed();
            }
            let local_sync_outcome = local_sync_outcome?;
            if local_sync_outcome.changed_path_count > 0 {
                baseline_dirty = true;
            }
            if matches!(local_scan_trigger, LocalScanTrigger::WatchHint) {
                pending_local_scan_hint = false;
            }
            next_local_scan = Instant::now() + local_scan_interval;
            last_success_unix_ms = Some(now_unix_ms());
            store_optional_unix_ms(&last_success_shared, last_success_unix_ms);
            let mut local_runtime_metrics =
                FolderAgentRuntimeMetrics::from_states(Some(&local_state), Some(&remote_index));
            local_runtime_metrics.changed_path_count =
                usize_to_u64(local_sync_outcome.changed_path_count);
            local_runtime_metrics.uploaded_file_count =
                usize_to_u64(local_sync_outcome.uploaded_file_count);
            local_runtime_metrics.deleted_remote_file_count =
                usize_to_u64(local_sync_outcome.deleted_remote_file_count);
            local_runtime_metrics.ensured_directory_count =
                usize_to_u64(local_sync_outcome.ensured_directory_count);
            emit_status(
                status_callback.as_ref(),
                options,
                Some(&connection_target),
                storage_mode,
                watch_mode,
                "running",
                "steady-state",
                "watching-for-changes",
                if local_sync_outcome.is_empty() {
                    materialization::status_message(
                        &materialization_journal,
                        idle_watch_message.clone(),
                    )?
                } else {
                    backend.watch_after_local_sync_message(
                        options,
                        &format_local_sync_summary(local_sync_outcome),
                    )
                },
                local_runtime_metrics.clone(),
                last_success_unix_ms,
                None,
            );
            set_latest_metrics(&latest_metrics, &local_runtime_metrics);
        }

        if baseline_dirty {
            state_store
                .persist_local_baseline(&local_state)
                .context("failed to persist sqlite baseline during runtime")?;
        }
        if !remote_updates_applied
            && local_scan_trigger.is_none()
            && !wait_for_runtime_event(
                &runtime_event_rx,
                running.as_ref(),
                runtime_work_deadline(
                    Instant::now(),
                    snapshot_freshness.local_writes_paused(),
                    next_local_scan,
                    next_materialization_retry,
                ),
                &mut pending_remote_updates,
                &mut pending_local_scan_hint,
            )
        {
            break;
        }
    }

    running.store(false, Ordering::SeqCst);
    let _ = remote_thread.join();
    set_latest_metrics(
        &latest_metrics,
        &FolderAgentRuntimeMetrics::from_states(Some(&local_state), Some(&remote_index)),
    );
    emit_status(
        status_callback.as_ref(),
        options,
        Some(&connection_target),
        storage_mode,
        watch_mode,
        "stopped",
        "shutdown",
        "stopped",
        "Folder sync runtime stopped",
        FolderAgentRuntimeMetrics::from_states(Some(&local_state), Some(&remote_index)),
        last_success_unix_ms,
        None,
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn emit_status(
    callback: Option<&FolderAgentStatusCallback>,
    options: &FolderAgentRuntimeOptions,
    connection_target: Option<&str>,
    storage_mode: &str,
    watch_mode: &str,
    state: impl Into<String>,
    phase: impl Into<String>,
    activity: impl Into<String>,
    message: impl Into<String>,
    metrics: FolderAgentRuntimeMetrics,
    last_success_unix_ms: Option<u64>,
    last_error: Option<String>,
) {
    let Some(callback) = callback else {
        return;
    };
    callback(FolderAgentRuntimeStatus::new(
        options,
        connection_target,
        storage_mode,
        watch_mode,
        state,
        phase,
        activity,
        message,
        metrics,
        last_success_unix_ms,
        last_error,
    ));
}

fn attach_connection_diagnostics(
    callback: Option<FolderAgentStatusCallback>,
    client: BerryKeepClient,
) -> Option<FolderAgentStatusCallback> {
    callback.map(|callback| {
        let diagnostics_client = client.clone();
        Arc::new(move |status: FolderAgentRuntimeStatus| {
            callback(
                status.with_connection_diagnostics(diagnostics_client.connection_diagnostics()),
            );
        }) as FolderAgentStatusCallback
    })
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn sample_local_paths(local_state: &LocalTreeState, limit: usize) -> String {
    let mut sample = local_state
        .keys()
        .take(limit)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if sample.is_empty() {
        sample.push_str("<none>");
    }
    sample
}

fn seed_downloaded_remote_files_into_local_state(
    local_state: &mut LocalTreeState,
    remote_index: &RemoteTreeIndex,
    suppressed_uploads: &BTreeMap<String, LocalEntryState>,
    excluded_paths: Option<&BTreeSet<String>>,
) {
    for (path, entry_state) in suppressed_uploads {
        if entry_state.kind != LocalEntryKind::File {
            continue;
        }
        if !remote_index.files.contains(path) {
            continue;
        }
        if excluded_paths.is_some_and(|paths| paths.contains(path)) {
            continue;
        }
        local_state
            .entry(path.clone())
            .or_insert_with(|| entry_state.clone());
    }
}

fn remove_local_state_path_and_descendants(local_state: &mut LocalTreeState, path: &str) {
    let prefix = format!("{path}/");
    local_state.retain(|entry_path, _| entry_path != path && !entry_path.starts_with(&prefix));
}

fn sync_local_state_parent_directories<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    mut local_state: Option<&mut LocalTreeState>,
    state_store: Option<&StartupStateStore>,
    path: &str,
) -> Result<()> {
    if local_state.is_none() && state_store.is_none() {
        return Ok(());
    }
    let mut accepted_parents = LocalTreeState::new();
    for parent in parent_directories(path) {
        match backend.local_entry_state(options, &parent)? {
            Some(entry_state) if entry_state.kind == LocalEntryKind::Directory => {
                if let Some(local_state) = local_state.as_deref_mut() {
                    local_state.insert(parent.clone(), entry_state.clone());
                }
                if state_store.is_some() {
                    accepted_parents.insert(parent, entry_state);
                }
            }
            _ => {
                if let Some(local_state) = local_state.as_deref_mut() {
                    remove_local_state_path_and_descendants(local_state, &parent);
                }
            }
        }
    }
    if let Some(store) = state_store {
        // Missing/replaced parents do not erase earlier proof of a local delete.
        store.upsert_baseline_entries(&accepted_parents)?;
    }
    Ok(())
}

fn sync_local_state_path_and_parents<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    mut local_state: Option<&mut LocalTreeState>,
    state_store: Option<&StartupStateStore>,
    path: &str,
    entry_state: Option<LocalEntryState>,
) -> Result<()> {
    sync_local_state_parent_directories(
        backend,
        options,
        local_state.as_deref_mut(),
        state_store,
        path,
    )?;
    let Some(local_state) = local_state else {
        return Ok(());
    };

    let entry_state = match entry_state {
        Some(entry_state) => Some(entry_state),
        None => backend.local_entry_state(options, path)?,
    };

    match entry_state {
        Some(entry_state) => {
            if entry_state.kind == LocalEntryKind::File {
                remove_local_state_path_and_descendants(local_state, path);
            }
            local_state.insert(path.to_string(), entry_state);
        }
        None => remove_local_state_path_and_descendants(local_state, path),
    }

    Ok(())
}

fn local_path_diverged_since_baseline<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    local_state: Option<&LocalTreeState>,
    path: &str,
) -> Result<bool> {
    let Some(local_state) = local_state else {
        return Ok(false);
    };

    let current = backend.local_entry_state(options, path)?;
    Ok(local_state.get(path) != current.as_ref())
}

struct ConfiguredFolderAgentClient {
    client: BerryKeepClient,
    managed_client: Option<ManagedBerryKeepClient>,
}

fn configured_client(options: &FolderAgentRuntimeOptions) -> Result<ConfiguredFolderAgentClient> {
    if let Some(shared_client) = options.shared_client.as_ref() {
        let client = shared_client.client();
        let client = match options.connection_name.as_deref() {
            Some(connection_name) => client.with_connection_name(connection_name),
            None => client,
        };
        return Ok(ConfiguredFolderAgentClient {
            client,
            managed_client: shared_client.managed_client(),
        });
    }

    let server_ca_pem = normalized_optional_string(options.server_ca_pem.as_deref());
    let client_bootstrap_json =
        normalized_optional_string(options.client_bootstrap_json.as_deref());
    let client_identity_json = normalized_optional_string(options.client_identity_json.as_deref());
    let client_identity = client_identity_json
        .as_deref()
        .map(ClientIdentityMaterial::from_json_str)
        .transpose()
        .context("failed to parse client identity JSON")?;

    if let Some(raw_bootstrap) = client_bootstrap_json.as_deref() {
        let mut bootstrap = ConnectionBootstrap::from_json_str(raw_bootstrap)
            .context("failed to parse connection bootstrap JSON")?;
        if let Some(server_ca_pem) = server_ca_pem.as_ref() {
            bootstrap.trust_roots.public_api_ca_pem = Some(server_ca_pem.clone());
        }

        let managed_client = bootstrap.build_managed_client_blocking(
            client_identity,
            options.managed_client_options.clone(),
        )?;
        if let Some(identity) = managed_client.latest_identity_update()
            && let Some(persist_client_identity) = options.persist_client_identity
        {
            persist_client_identity(&identity)
                .context("failed to persist renewed folder sync client identity")?;
        }
        let client = managed_client.client();
        let client = match options.connection_name.as_deref() {
            Some(connection_name) => client.with_connection_name(connection_name),
            None => client,
        };
        return Ok(ConfiguredFolderAgentClient {
            client,
            managed_client: Some(managed_client),
        });
    }

    let client = build_configured_client(
        options.server_base_url.as_deref(),
        options.client_bootstrap_json.as_deref(),
        options.server_ca_pem.as_deref(),
        options.client_identity_json.as_deref(),
    )?;
    let client = match options.connection_name.as_deref() {
        Some(connection_name) => client.with_connection_name(connection_name),
        None => client,
    };
    Ok(ConfiguredFolderAgentClient {
        client,
        managed_client: None,
    })
}

fn install_ctrlc_handler(
    running: Arc<AtomicBool>,
    on_stop: Option<FolderAgentWakeCallback>,
) -> Result<()> {
    ctrlc::set_handler(move || {
        running.store(false, Ordering::SeqCst);
        if let Some(on_stop) = on_stop.as_ref() {
            on_stop();
        }
    })
    .context("failed to install Ctrl+C handler")
}

fn start_local_watcher(
    root_dir: PathBuf,
    on_local_change: FolderAgentWakeCallback,
) -> Result<RecommendedWatcher> {
    let mut watcher =
        notify::recommended_watcher(move |result: notify::Result<notify::Event>| match result {
            Ok(event) => match event.kind {
                EventKind::Access(_) => {}
                _ => {
                    on_local_change();
                }
            },
            Err(error) => {
                tracing::warn!("local-watch: event error: {error}");
            }
        })
        .context("failed to create local filesystem watcher")?;

    watcher
        .watch(&root_dir, RecursiveMode::Recursive)
        .with_context(|| format!("failed to watch {}", root_dir.display()))?;

    Ok(watcher)
}

fn scan_local_tree_without_status<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
) -> Result<LocalTreeState> {
    let mut on_progress = |_progress: &LocalTreeScanProgress| {};
    backend.scan_local_tree_with_progress(options, &mut on_progress)
}

#[allow(clippy::too_many_arguments)]
fn upload_local_file_with_logging<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    client: &BerryKeepClient,
    scope: &PathScope,
    relative_path: &str,
    size_bytes: u64,
    modification_log: Option<&ModificationLogStore>,
    modification_context: Option<&ModificationLogContext>,
) -> Result<String> {
    let remote_key = scope.local_to_remote(relative_path).ok_or_else(|| {
        anyhow::anyhow!("refusing to upload local root without concrete scoped path")
    })?;

    match backend.upload_local_file(options, client, scope, relative_path, size_bytes) {
        Ok(content_fingerprint) => {
            try_record_modification(
                modification_log,
                modification_context,
                ModificationOperation::Upload,
                ModificationOutcome::Success,
                relative_path,
                remote_key.as_str(),
                Some(size_bytes),
                Some(content_fingerprint.as_str()),
                None,
            );
            Ok(content_fingerprint)
        }
        Err(error) => {
            let error = error.context(format!(
                "failed to upload local file {relative_path} to {remote_key}"
            ));
            try_record_modification(
                modification_log,
                modification_context,
                ModificationOperation::Upload,
                ModificationOutcome::Error,
                relative_path,
                remote_key.as_str(),
                Some(size_bytes),
                None,
                Some(&format!("{error:#}")),
            );
            Err(error)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn download_remote_file_with_logging<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    client: &BerryKeepClient,
    local_relative_path: &str,
    remote_key: &str,
    remote_content_hash: Option<&str>,
    state_store: Option<&StartupStateStore>,
    modification_log: Option<&ModificationLogStore>,
    modification_context: Option<&ModificationLogContext>,
) -> Result<LocalEntryState> {
    match backend.download_remote_file(options, client, local_relative_path, remote_key) {
        Ok(()) => {
            let entry_state = backend
                .local_entry_state(options, local_relative_path)?
                .filter(|entry| entry.kind == LocalEntryKind::File)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "downloaded remote file {remote_key} did not materialize as a local file"
                    )
                })?;

            if let Some(store) = state_store {
                store
                    .upsert_baseline_entry_with_hash(
                        local_relative_path,
                        &entry_state,
                        remote_content_hash,
                    )
                    .with_context(|| {
                        format!("failed to persist baseline file entry for {local_relative_path}")
                    })?;
            }

            try_record_modification(
                modification_log,
                modification_context,
                ModificationOperation::Download,
                ModificationOutcome::Success,
                local_relative_path,
                remote_key,
                Some(entry_state.size_bytes),
                remote_content_hash,
                None,
            );
            Ok(entry_state)
        }
        Err(error) => {
            let error = error.context(format!("failed to download remote file {remote_key}"));
            try_record_modification(
                modification_log,
                modification_context,
                ModificationOperation::Download,
                ModificationOutcome::Error,
                local_relative_path,
                remote_key,
                None,
                remote_content_hash,
                Some(&format!("{error:#}")),
            );
            Err(error)
        }
    }
}

fn delete_remote_file_with_logging(
    client: &BerryKeepClient,
    scope: &PathScope,
    file_path: &str,
    modification_log: Option<&ModificationLogStore>,
    modification_context: Option<&ModificationLogContext>,
) -> Result<()> {
    let Some(remote_key) = scope.local_to_remote(file_path) else {
        return Ok(());
    };

    delete_remote_path_with_logging(
        client,
        file_path,
        remote_key.as_str(),
        modification_log,
        modification_context,
    )
}

fn delete_remote_path_with_logging(
    client: &BerryKeepClient,
    local_relative_path: &str,
    remote_key: &str,
    modification_log: Option<&ModificationLogStore>,
    modification_context: Option<&ModificationLogContext>,
) -> Result<()> {
    let result = client.delete_path_blocking(remote_key);
    if let Err(error) = result {
        let error = error.context(format!("failed to delete remote path {remote_key}"));
        try_record_modification(
            modification_log,
            modification_context,
            ModificationOperation::DeleteRemote,
            ModificationOutcome::Error,
            local_relative_path,
            remote_key,
            None,
            None,
            Some(&format!("{error:#}")),
        );
        return Err(error);
    }

    try_record_modification(
        modification_log,
        modification_context,
        ModificationOperation::DeleteRemote,
        ModificationOutcome::Success,
        local_relative_path,
        remote_key,
        None,
        None,
        None,
    );

    Ok(())
}

fn remove_remote_directory_subtree_from_index(remote_index: &mut RemoteTreeIndex, path: &str) {
    let prefix = format!("{path}/");
    remote_index
        .directories
        .retain(|entry| entry != path && !entry.starts_with(&prefix));
    remote_index
        .files
        .retain(|entry| !entry.starts_with(&prefix));
}

fn remove_suppressed_upload_path_and_descendants(
    suppressed_uploads: &mut BTreeMap<String, LocalEntryState>,
    path: &str,
) {
    let prefix = format!("{path}/");
    suppressed_uploads
        .retain(|entry_path, _| entry_path != path && !entry_path.starts_with(&prefix));
}

#[allow(clippy::too_many_arguments)]
fn remove_local_path_with_logging<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    relative_path: &str,
    remote_key: &str,
    state_store: Option<&StartupStateStore>,
    modification_log: Option<&ModificationLogStore>,
    modification_context: Option<&ModificationLogContext>,
) -> Result<()> {
    match backend.remove_local_path(options, relative_path) {
        Ok(()) => {
            if let Some(store) = state_store {
                store
                    .remove_baseline_entry(relative_path)
                    .with_context(|| {
                        format!("failed to remove baseline entry for {relative_path}")
                    })?;
            }

            try_record_modification(
                modification_log,
                modification_context,
                ModificationOperation::DeleteLocal,
                ModificationOutcome::Success,
                relative_path,
                remote_key,
                None,
                None,
                None,
            );
            Ok(())
        }
        Err(error) => {
            let error = error.context(format!("failed to remove local path {relative_path}"));
            try_record_modification(
                modification_log,
                modification_context,
                ModificationOperation::DeleteLocal,
                ModificationOutcome::Error,
                relative_path,
                remote_key,
                None,
                None,
                Some(&format!("{error:#}")),
            );
            Err(error)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn sync_local_changes<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    client: &BerryKeepClient,
    local_state: &mut LocalTreeState,
    state_store: Option<&StartupStateStore>,
    scope: &PathScope,
    remote_index: &mut RemoteTreeIndex,
    suppressed_uploads: &mut BTreeMap<String, LocalEntryState>,
    modification_log: Option<&ModificationLogStore>,
    modification_context: Option<&ModificationLogContext>,
    status_callback: Option<&FolderAgentStatusCallback>,
    local_scan_status: Option<&LocalScanStatusContext>,
    blocked_paths: Option<&BTreeSet<String>>,
) -> Result<LocalSyncOutcome> {
    let mut current = match local_scan_status {
        Some(progress) => scan_local_tree_with_status_progress(
            backend,
            &progress.options,
            &progress.connection_target,
            status_callback,
            &progress.state,
            &progress.phase,
            &progress.base_message,
            Some(remote_index),
            progress.last_success_unix_ms,
        )
        .context("failed to scan local root")?,
        None => {
            scan_local_tree_without_status(backend, options).context("failed to scan local root")?
        }
    };
    if let Some(blocked) = blocked_paths {
        let related = |path: &str| {
            blocked.contains(path)
                || parent_directories(path)
                    .iter()
                    .any(|parent| blocked.contains(parent))
                || blocked
                    .range(format!("{path}/")..)
                    .next()
                    .is_some_and(|candidate| candidate.starts_with(&format!("{path}/")))
        };
        current.retain(|path, _| !related(path));
        current.extend(
            local_state
                .iter()
                .filter(|(path, _)| related(path))
                .map(|(path, state)| (path.clone(), state.clone())),
        );
    }
    let diff = diff_local_trees(local_state, &current);
    let mut outcome = LocalSyncOutcome {
        changed_path_count: diff.created_directories.len()
            + diff.created_or_modified_files.len()
            + diff.deleted_paths.len(),
        ..LocalSyncOutcome::default()
    };

    for path in &diff.created_directories {
        if remote_index.files.contains(path) || suppressed_uploads.contains_key(path) {
            delete_remote_file_with_logging(
                client,
                scope,
                path,
                modification_log,
                modification_context,
            )?;
            outcome.deleted_remote_file_count += 1;
            remote_index.files.remove(path);
            suppressed_uploads.remove(path);
        }

        if remote_index.directories.contains(path) {
            continue;
        }

        ensure_remote_directory_marker(client, scope, path)?;
        outcome.ensured_directory_count += 1;
        remote_index.directories.insert(path.clone());
        if let Some(store) = state_store
            && let Some(entry_state) = current.get(path)
        {
            store
                .upsert_baseline_entry(path, entry_state)
                .with_context(|| {
                    format!("failed to persist baseline directory entry for {path}")
                })?;
        }
        tracing::info!("local-sync: uploaded directory marker {path}/");
    }

    for path in &diff.created_or_modified_files {
        let Some(entry_state) = current.get(path) else {
            continue;
        };

        if remote_index.directories.contains(path) {
            let Some(mut remote_key) = scope.local_to_remote(path) else {
                continue;
            };
            remote_key.push('/');
            delete_remote_path_with_logging(
                client,
                path,
                remote_key.as_str(),
                modification_log,
                modification_context,
            )?;
            outcome.deleted_remote_file_count += 1;
            remove_remote_directory_subtree_from_index(remote_index, path);
            remove_suppressed_upload_path_and_descendants(suppressed_uploads, path);
        }

        if let Some(expected) = suppressed_uploads.get(path)
            && expected == entry_state
        {
            suppressed_uploads.remove(path);
            continue;
        }

        let content_hash = upload_local_file_with_logging(
            backend,
            options,
            client,
            scope,
            path,
            entry_state.size_bytes,
            modification_log,
            modification_context,
        )?;
        outcome.uploaded_file_count += 1;
        remote_index.files.insert(path.clone());
        for parent in parent_directories(path) {
            remote_index.directories.insert(parent);
        }
        if let Some(store) = state_store {
            store
                .upsert_baseline_entry_with_hash(path, entry_state, Some(content_hash.as_str()))
                .with_context(|| format!("failed to persist baseline file entry for {path}"))?;
        }
        tracing::info!("local-sync: uploaded file {path}");
    }

    if !diff.deleted_paths.is_empty() {
        let mut deleted_paths = diff.deleted_paths.clone();
        deleted_paths.sort_by(|left, right| {
            right
                .matches('/')
                .count()
                .cmp(&left.matches('/').count())
                .then_with(|| right.cmp(left))
        });

        for path in deleted_paths {
            let Some(previous) = local_state.get(&path) else {
                continue;
            };

            if previous.kind == LocalEntryKind::Directory {
                let prefix = format!("{path}/");
                let known_remote_directory = remote_index.directories.contains(&path)
                    || remote_index
                        .files
                        .iter()
                        .any(|entry| entry.starts_with(&prefix))
                    || suppressed_uploads
                        .keys()
                        .any(|entry| entry == &path || entry.starts_with(&prefix));

                if !known_remote_directory {
                    remove_suppressed_upload_path_and_descendants(suppressed_uploads, &path);
                    continue;
                }

                let Some(mut remote_key) = scope.local_to_remote(&path) else {
                    remove_suppressed_upload_path_and_descendants(suppressed_uploads, &path);
                    continue;
                };
                remote_key.push('/');
                delete_remote_path_with_logging(
                    client,
                    &path,
                    remote_key.as_str(),
                    modification_log,
                    modification_context,
                )?;
                outcome.deleted_remote_file_count += 1;
                remove_remote_directory_subtree_from_index(remote_index, &path);
                remove_suppressed_upload_path_and_descendants(suppressed_uploads, &path);
                if let Some(store) = state_store {
                    store
                        .remove_baseline_entry(&path)
                        .with_context(|| format!("failed to remove baseline entry for {path}"))?;
                }
                tracing::info!("local-sync: deleted remote directory marker {path}/");
                continue;
            }

            let known_remote_file =
                remote_index.files.contains(&path) || suppressed_uploads.contains_key(&path);
            if !known_remote_file {
                suppressed_uploads.remove(&path);
                continue;
            }

            delete_remote_file_with_logging(
                client,
                scope,
                &path,
                modification_log,
                modification_context,
            )?;
            outcome.deleted_remote_file_count += 1;
            suppressed_uploads.remove(&path);
            remote_index.files.remove(&path);
            if let Some(store) = state_store {
                store
                    .remove_baseline_entry(&path)
                    .with_context(|| format!("failed to remove baseline entry for {path}"))?;
            }
            tracing::info!("local-sync: deleted remote file {path}");
        }
    }

    *local_state = current;
    Ok(outcome)
}

fn matching_local_entry_for_remote_file_change<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    path: &str,
    remote_content_hash: Option<&str>,
    state_store: Option<&StartupStateStore>,
) -> Result<Option<LocalEntryState>> {
    let Some(remote_content_hash) = remote_content_hash.filter(|hash| !hash.trim().is_empty())
    else {
        return Ok(None);
    };

    let local_entry_state = match backend.local_entry_state(options, path) {
        Ok(state) => state,
        Err(error) => {
            tracing::warn!(
                "remote-sync: failed to stat local file {path} while checking for a redundant download: {error:#}"
            );
            return Ok(None);
        }
    };
    let Some(entry_state) = local_entry_state else {
        return Ok(None);
    };
    if entry_state.kind != LocalEntryKind::File {
        return Ok(None);
    }

    let local_content_hash = match backend.file_content_fingerprint(options, path) {
        Ok(hash) => hash,
        Err(error) => {
            tracing::warn!(
                "remote-sync: failed to fingerprint local file {path} while checking for a redundant download: {error:#}"
            );
            return Ok(None);
        }
    };
    if local_content_hash != remote_content_hash {
        return Ok(None);
    }

    if let Some(store) = state_store {
        store
            .upsert_baseline_entry_with_hash(path, &entry_state, Some(remote_content_hash))
            .with_context(|| format!("failed to persist baseline file entry for {path}"))?;
    }

    Ok(Some(entry_state))
}

fn remote_index_contains_path_or_descendants(remote_index: &RemoteTreeIndex, path: &str) -> bool {
    if remote_index.files.contains(path) || remote_index.directories.contains(path) {
        return true;
    }

    let prefix = format!("{path}/");
    remote_index
        .files
        .range(prefix.clone()..)
        .next()
        .is_some_and(|entry| entry.starts_with(&prefix))
        || remote_index
            .directories
            .range(prefix.clone()..)
            .next()
            .is_some_and(|entry| entry.starts_with(&prefix))
}

#[allow(clippy::too_many_arguments)]
fn apply_remote_snapshot_entry<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    client: &BerryKeepClient,
    snapshot: &SyncSnapshot,
    mut local_state: Option<&mut LocalTreeState>,
    changed_paths: Option<&[String]>,
    preserve_local_files: Option<&BTreeSet<String>>,
    matching_remote_files: Option<&BTreeSet<String>>,
    state_store: Option<&StartupStateStore>,
    scope: &PathScope,
    suppressed_uploads: &mut BTreeMap<String, LocalEntryState>,
    remote_index: &mut RemoteTreeIndex,
    modification_log: Option<&ModificationLogStore>,
    modification_context: Option<&ModificationLogContext>,
) -> Result<RemoteApplyOutcome> {
    let mut outcome = RemoteApplyOutcome::default();
    let mut next_index = RemoteTreeIndex::default();
    let mut entry_kinds: BTreeMap<String, (EntryKind, String)> = BTreeMap::new();
    let mut entry_hashes: BTreeMap<String, String> = BTreeMap::new();

    for entry in &snapshot.remote {
        let remote_path = crate::normalize_relative_path(&entry.path);
        let Some(local_path) = scope.remote_to_local(&remote_path) else {
            continue;
        };
        if local_path.is_empty() {
            continue;
        }

        match entry.kind {
            EntryKind::Directory => {
                next_index.directories.insert(local_path.clone());
            }
            EntryKind::File => {
                next_index.files.insert(local_path.clone());
                if let Some(content_hash) = entry
                    .content_fingerprint
                    .as_deref()
                    .or(entry.content_hash.as_deref())
                    && !content_hash.trim().is_empty()
                {
                    entry_hashes.insert(local_path.clone(), content_hash.to_string());
                }
            }
        }
        entry_kinds.insert(local_path, (entry.kind, remote_path));
    }

    match changed_paths {
        Some(changed_paths) => {
            let mut changed_local_paths = BTreeSet::new();
            for changed in changed_paths {
                let Some(path) = scope.remote_to_local(changed) else {
                    continue;
                };
                if path.is_empty() {
                    continue;
                }
                changed_local_paths.insert(path);
            }

            // Directories first: ensures type transitions (file→directory) complete
            // before any file download, so a transient download error cannot prevent
            // directory creation for an unrelated path.
            for path in &changed_local_paths {
                let path = path.as_str();
                if let Some((EntryKind::Directory, _)) = entry_kinds.get(path) {
                    if local_state
                        .as_deref()
                        .is_some_and(|state| state.contains_key(path))
                        && local_path_diverged_since_baseline(
                            backend,
                            options,
                            local_state.as_deref(),
                            path,
                        )?
                    {
                        tracing::info!(
                            "remote-sync: skipped stale remote directory apply for {path}; local path diverged since the previous baseline"
                        );
                        continue;
                    }
                    outcome.changed_path_count += 1;
                    outcome.ensured_directory_count += 1;
                    backend.ensure_local_directory(options, path)?;
                    let entry_state = if state_store.is_some() || local_state.is_some() {
                        backend.local_entry_state(options, path)?
                    } else {
                        None
                    };
                    if let Some(store) = state_store
                        && let Some(entry_state) = entry_state.as_ref()
                    {
                        store
                            .upsert_baseline_entry(path, entry_state)
                            .with_context(|| {
                                format!("failed to persist baseline directory entry for {path}")
                            })?;
                    }
                    sync_local_state_path_and_parents(
                        backend,
                        options,
                        local_state.as_deref_mut(),
                        state_store,
                        path,
                        entry_state,
                    )?;
                }
            }

            for path in changed_local_paths {
                let path = path.as_str();
                match entry_kinds.get(path) {
                    Some((EntryKind::Directory, _)) => {
                        // Already handled above.
                    }
                    Some((EntryKind::File, remote_key)) => {
                        if local_state
                            .as_deref()
                            .is_some_and(|state| state.contains_key(path))
                            && local_path_diverged_since_baseline(
                                backend,
                                options,
                                local_state.as_deref(),
                                path,
                            )?
                        {
                            tracing::info!(
                                "remote-sync: skipped stale remote file apply for {path}; local path diverged since the previous baseline"
                            );
                            continue;
                        }
                        outcome.changed_path_count += 1;
                        let content_hash = entry_hashes.get(path).map(|hash| hash.as_str());
                        if let Some(entry_state) = matching_local_entry_for_remote_file_change(
                            backend,
                            options,
                            path,
                            content_hash,
                            state_store,
                        )? {
                            tracing::info!(
                                "remote-sync: skipped download for {path}; local file already matches remote content"
                            );
                            sync_local_state_path_and_parents(
                                backend,
                                options,
                                local_state.as_deref_mut(),
                                state_store,
                                path,
                                Some(entry_state.clone()),
                            )?;
                            suppressed_uploads.insert(path.to_string(), entry_state);
                            continue;
                        }

                        outcome.downloaded_file_count += 1;
                        let entry_state = download_remote_file_with_logging(
                            backend,
                            options,
                            client,
                            path,
                            remote_key,
                            content_hash,
                            state_store,
                            modification_log,
                            modification_context,
                        )?;
                        sync_local_state_path_and_parents(
                            backend,
                            options,
                            local_state.as_deref_mut(),
                            state_store,
                            path,
                            Some(entry_state.clone()),
                        )?;
                        suppressed_uploads.insert(path.to_string(), entry_state);
                    }
                    None => {
                        outcome.changed_path_count += 1;
                        let local_entry = backend.local_entry_state(options, path)?;
                        if local_entry.is_some()
                            && !remote_index_contains_path_or_descendants(remote_index, path)
                        {
                            tracing::info!(
                                "remote-sync: skipped stale remote delete for {path}; local path was recreated after the remote path was already known absent"
                            );
                            continue;
                        }
                        outcome.removed_local_path_count += 1;
                        let remote_key = scope
                            .local_to_remote(path)
                            .unwrap_or_else(|| path.to_string());
                        remove_local_path_with_logging(
                            backend,
                            options,
                            path,
                            remote_key.as_str(),
                            state_store,
                            modification_log,
                            modification_context,
                        )?;
                        suppressed_uploads.remove(path);
                        if let Some(local_state) = local_state.as_deref_mut() {
                            remove_local_state_path_and_descendants(local_state, path);
                            sync_local_state_parent_directories(
                                backend,
                                options,
                                Some(local_state),
                                None,
                                path,
                            )?;
                        }
                    }
                }
            }
            *remote_index = next_index;
        }
        None => {
            for directory in &next_index.directories {
                if backend
                    .local_entry_state(options, directory)?
                    .is_some_and(|entry| entry.kind == LocalEntryKind::Directory)
                {
                    continue;
                }
                outcome.changed_path_count += 1;
                outcome.ensured_directory_count += 1;
                backend.ensure_local_directory(options, directory)?;
                let entry_state = if state_store.is_some() || local_state.is_some() {
                    backend.local_entry_state(options, directory)?
                } else {
                    None
                };
                if let Some(store) = state_store
                    && let Some(entry_state) = entry_state.as_ref()
                {
                    store
                        .upsert_baseline_entry(directory, entry_state)
                        .with_context(|| {
                            format!(
                                "failed to persist baseline directory entry for {}",
                                directory
                            )
                        })?;
                }
                sync_local_state_path_and_parents(
                    backend,
                    options,
                    local_state.as_deref_mut(),
                    state_store,
                    directory,
                    entry_state,
                )?;
            }

            for file in &next_index.files {
                let Some((EntryKind::File, remote_key)) = entry_kinds.get(file) else {
                    continue;
                };
                let local_entry_state = backend.local_entry_state(options, file)?;
                if preserve_local_files.is_some_and(|set| set.contains(file))
                    && local_entry_state
                        .as_ref()
                        .is_some_and(|entry| entry.kind == LocalEntryKind::File)
                {
                    continue;
                }
                if matching_remote_files.is_some_and(|set| set.contains(file))
                    && local_entry_state
                        .as_ref()
                        .is_some_and(|entry| entry.kind == LocalEntryKind::File)
                {
                    continue;
                }
                outcome.changed_path_count += 1;
                outcome.downloaded_file_count += 1;
                let content_hash = entry_hashes.get(file).map(|hash| hash.as_str());
                let entry_state = download_remote_file_with_logging(
                    backend,
                    options,
                    client,
                    file,
                    remote_key,
                    content_hash,
                    state_store,
                    modification_log,
                    modification_context,
                )?;
                sync_local_state_path_and_parents(
                    backend,
                    options,
                    local_state.as_deref_mut(),
                    state_store,
                    file,
                    Some(entry_state.clone()),
                )?;
                suppressed_uploads.insert(file.clone(), entry_state);
            }

            *remote_index = next_index;
        }
    }

    Ok(outcome)
}

fn usize_to_u64(value: usize) -> u64 {
    value.try_into().unwrap_or(u64::MAX)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalScanTrigger {
    WatchHint,
    PollingInterval,
    WatchFallbackInterval,
}

const LOCAL_SCAN_INTERVAL_FLOOR: Duration = Duration::from_millis(250);
const WATCH_LOCAL_FALLBACK_SCAN_INTERVAL: Duration = Duration::from_secs(60);
const REMOTE_NOTIFICATION_WAIT_TIMEOUT_FLOOR: Duration = Duration::from_secs(2);
const REMOTE_NOTIFICATION_WAIT_TIMEOUT_CEILING: Duration = Duration::from_secs(60);
const IDLE_STOP_CHECK_INTERVAL: Duration = Duration::from_secs(1);

fn remote_notification_wait_timeout(options: &FolderAgentRuntimeOptions) -> Duration {
    Duration::from_millis(options.remote_notification_wait_timeout_ms).clamp(
        REMOTE_NOTIFICATION_WAIT_TIMEOUT_FLOOR,
        REMOTE_NOTIFICATION_WAIT_TIMEOUT_CEILING,
    )
}

fn watch_mode_label(
    options: &FolderAgentRuntimeOptions,
    local_change_monitor_state: LocalChangeMonitorState,
) -> &'static str {
    if options.run_once {
        "not-watching"
    } else if options.no_watch_local {
        "polling-only"
    } else if local_change_monitor_state == LocalChangeMonitorState::PollingFallback {
        "polling-fallback"
    } else {
        "fs-notify+fallback-polling"
    }
}

fn steady_state_local_scan_interval(
    options: &FolderAgentRuntimeOptions,
    watch_hints_available: bool,
) -> Duration {
    let configured =
        Duration::from_millis(options.local_scan_interval_ms).max(LOCAL_SCAN_INTERVAL_FLOOR);
    if watch_hints_available && !options.no_watch_local {
        let watch_fallback_interval =
            Duration::from_millis(options.local_watch_fallback_scan_interval_ms)
                .max(WATCH_LOCAL_FALLBACK_SCAN_INTERVAL);
        configured.max(watch_fallback_interval)
    } else {
        configured
    }
}

fn local_scan_trigger(
    local_scan_requested: bool,
    now: Instant,
    next_local_scan: Instant,
    watch_hints_available: bool,
) -> Option<LocalScanTrigger> {
    if local_scan_requested {
        Some(LocalScanTrigger::WatchHint)
    } else if now < next_local_scan {
        None
    } else if watch_hints_available {
        Some(LocalScanTrigger::WatchFallbackInterval)
    } else {
        Some(LocalScanTrigger::PollingInterval)
    }
}

fn enqueue_runtime_event(
    event: FolderAgentRuntimeEvent,
    pending_remote_updates: &mut Vec<RemoteObservation>,
    pending_local_scan_hint: &mut bool,
) -> bool {
    match event {
        FolderAgentRuntimeEvent::RemoteUpdate(update) => pending_remote_updates.push(update),
        FolderAgentRuntimeEvent::LocalHint => *pending_local_scan_hint = true,
        FolderAgentRuntimeEvent::Shutdown => return false,
    }
    true
}

fn drain_runtime_events(
    runtime_event_rx: &mpsc::Receiver<FolderAgentRuntimeEvent>,
    pending_remote_updates: &mut Vec<RemoteObservation>,
    pending_local_scan_hint: &mut bool,
) -> bool {
    while let Ok(event) = runtime_event_rx.try_recv() {
        if !enqueue_runtime_event(event, pending_remote_updates, pending_local_scan_hint) {
            return false;
        }
    }
    true
}

fn runtime_work_deadline(
    now: Instant,
    local_writes_paused: bool,
    next_local_scan: Instant,
    next_materialization_retry: Option<Instant>,
) -> Instant {
    if local_writes_paused {
        // Both local passes and queued keep-local resolutions can issue RPCs.
        // Ignore their overdue timers while waiting on the remote event channel.
        now + IDLE_STOP_CHECK_INTERVAL
    } else {
        next_materialization_retry.map_or(next_local_scan, |deadline| next_local_scan.min(deadline))
    }
}

fn idle_wait_timeout(now: Instant, next_local_scan: Instant) -> Duration {
    next_local_scan
        .saturating_duration_since(now)
        .min(IDLE_STOP_CHECK_INTERVAL)
}

fn wait_for_runtime_event(
    runtime_event_rx: &mpsc::Receiver<FolderAgentRuntimeEvent>,
    running: &AtomicBool,
    next_local_scan: Instant,
    pending_remote_updates: &mut Vec<RemoteObservation>,
    pending_local_scan_hint: &mut bool,
) -> bool {
    if !running.load(Ordering::SeqCst) {
        return false;
    }

    match runtime_event_rx.recv_timeout(idle_wait_timeout(Instant::now(), next_local_scan)) {
        Ok(event) => enqueue_runtime_event(event, pending_remote_updates, pending_local_scan_hint),
        Err(mpsc::RecvTimeoutError::Timeout) => running.load(Ordering::SeqCst),
        Err(mpsc::RecvTimeoutError::Disconnected) => false,
    }
}

const BLOCKING_STATUS_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);
const LOCAL_SCAN_PROGRESS_INTERVAL: Duration = Duration::from_millis(750);
const LOCAL_SCAN_PROGRESS_ENTRY_STRIDE: u64 = 256;
const REMOTE_FETCH_PROGRESS_INTERVAL: Duration = Duration::from_millis(750);
const REMOTE_FETCH_PROGRESS_ENTRY_STRIDE: u64 = 512;

fn run_with_status_heartbeat<T, F>(
    callback: Option<FolderAgentStatusCallback>,
    progress: BlockingStatusProgress,
    operation: F,
) -> Result<T>
where
    F: FnOnce() -> Result<T>,
{
    let progress_thread = callback.map(|callback| {
        let progress = progress.clone();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let handle = thread::Builder::new()
            .name("berrykeep-folder-status-heartbeat".to_string())
            .spawn(move || {
                let started = Instant::now();
                loop {
                    match done_rx.recv_timeout(BLOCKING_STATUS_HEARTBEAT_INTERVAL) {
                        Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            callback(FolderAgentRuntimeStatus::new(
                                &progress.options,
                                progress.connection_target.as_deref(),
                                &progress.storage_mode,
                                &progress.watch_mode,
                                progress.state.clone(),
                                progress.phase.clone(),
                                progress.activity.clone(),
                                blocking_progress_message(
                                    &progress.base_message,
                                    started.elapsed(),
                                ),
                                progress.metrics.clone(),
                                progress.last_success_unix_ms,
                                progress.last_error.clone(),
                            ));
                        }
                    }
                }
            });
        (done_tx, handle)
    });

    let result = operation();

    if let Some((done_tx, progress_thread)) = progress_thread {
        let _ = done_tx.send(());
        if let Ok(handle) = progress_thread {
            let _ = handle.join();
        }
    }

    result
}

#[allow(clippy::too_many_arguments)]
fn scan_local_tree_with_status_progress<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    connection_target: &str,
    status_callback: Option<&FolderAgentStatusCallback>,
    state: &str,
    phase: &str,
    base_message: &str,
    remote_index: Option<&RemoteTreeIndex>,
    last_success_unix_ms: Option<u64>,
) -> Result<LocalTreeState> {
    let Some(callback) = status_callback.cloned() else {
        return scan_local_tree_without_status(backend, options);
    };

    let storage_mode = backend.storage_mode_label(options).to_string();
    let watch_mode = backend.watch_mode_label(options).to_string();

    let last_reported_at = Arc::new(Mutex::new(Instant::now() - LOCAL_SCAN_PROGRESS_INTERVAL));
    let last_reported_entry_count = Arc::new(AtomicU64::new(0));

    backend.scan_local_tree_with_progress(options, &mut {
        let callback = callback.clone();
        let options = options.clone();
        let connection_target = connection_target.to_string();
        let storage_mode = storage_mode.clone();
        let watch_mode = watch_mode.clone();
        let remote_metrics = FolderAgentRuntimeMetrics::from_states(None, remote_index);
        let last_reported_at = last_reported_at.clone();
        let last_reported_entry_count = last_reported_entry_count.clone();

        move |progress| {
            let should_report = {
                let previous_entry_count = last_reported_entry_count.load(Ordering::SeqCst);
                let enough_entries = progress.scanned_entry_count
                    >= previous_entry_count.saturating_add(LOCAL_SCAN_PROGRESS_ENTRY_STRIDE);
                let enough_time = last_reported_at
                    .lock()
                    .map(|instant| instant.elapsed() >= LOCAL_SCAN_PROGRESS_INTERVAL)
                    .unwrap_or(true);
                enough_entries || enough_time || progress.pending_directory_count == 0
            };

            if !should_report {
                return;
            }

            last_reported_entry_count.store(progress.scanned_entry_count, Ordering::SeqCst);
            if let Ok(mut instant) = last_reported_at.lock() {
                *instant = Instant::now();
            }

            let mut metrics = remote_metrics.clone();
            apply_local_scan_progress_metrics(&mut metrics, progress);
            callback(FolderAgentRuntimeStatus::new(
                &options,
                Some(&connection_target),
                &storage_mode,
                &watch_mode,
                state.to_string(),
                phase.to_string(),
                "scanning-local-tree".to_string(),
                format_local_scan_progress_message(base_message, progress),
                metrics,
                last_success_unix_ms,
                None,
            ));
        }
    })
}

fn apply_local_scan_progress_metrics(
    metrics: &mut FolderAgentRuntimeMetrics,
    progress: &LocalTreeScanProgress,
) {
    metrics.local_entry_count = progress.scanned_entry_count;
    metrics.local_directory_count = progress.scanned_directory_count;
    metrics.local_file_count = progress
        .scanned_entry_count
        .saturating_sub(progress.scanned_directory_count);
}

fn format_local_scan_progress_message(
    base_message: &str,
    progress: &LocalTreeScanProgress,
) -> String {
    let current_path = progress.current_path.as_deref().unwrap_or("<complete>");
    format!(
        "{base_message}: {} entrie(s) examined, {} directorie(s) visited, {} directorie(s) pending, current={current_path}",
        progress.scanned_entry_count,
        progress.scanned_directory_count,
        progress.pending_directory_count,
    )
}

#[allow(clippy::too_many_arguments)]
fn fetch_remote_snapshot_with_status_progress(
    options: &FolderAgentRuntimeOptions,
    connection_target: &str,
    storage_mode: &str,
    watch_mode: &str,
    status_callback: Option<&FolderAgentStatusCallback>,
    state: &str,
    phase: &str,
    activity: &str,
    base_message: &str,
    fetcher: &RemoteSnapshotFetcher,
    base_metrics: FolderAgentRuntimeMetrics,
    last_success_unix_ms: Option<u64>,
    restore_idle_message: Option<&str>,
) -> Result<SyncSnapshot> {
    let Some(callback) = status_callback.cloned() else {
        return fetcher.fetch_snapshot_blocking();
    };

    let mut last_reported_at = Instant::now() - REMOTE_FETCH_PROGRESS_INTERVAL;
    let mut last_reported_processed = 0u64;
    let detailed_progress = restore_idle_message.is_none();

    let snapshot = run_with_status_heartbeat(
        Some(callback.clone()),
        BlockingStatusProgress {
            options: options.clone(),
            connection_target: Some(connection_target.to_string()),
            storage_mode: storage_mode.to_string(),
            watch_mode: watch_mode.to_string(),
            state: state.to_string(),
            phase: phase.to_string(),
            activity: activity.to_string(),
            base_message: base_message.to_string(),
            metrics: base_metrics.clone(),
            last_success_unix_ms,
            last_error: None,
        },
        || {
            fetcher.fetch_snapshot_blocking_with_progress(|progress| {
                let should_report = progress.phase != "building-snapshot"
                    || progress.processed_entry_count == progress.entry_count
                    || progress.processed_entry_count
                        >= last_reported_processed
                            .saturating_add(REMOTE_FETCH_PROGRESS_ENTRY_STRIDE)
                    || last_reported_at.elapsed() >= REMOTE_FETCH_PROGRESS_INTERVAL;

                if !should_report {
                    return;
                }

                last_reported_at = Instant::now();
                last_reported_processed = progress.processed_entry_count;

                let mut metrics = base_metrics.clone();
                if detailed_progress {
                    apply_remote_fetch_progress_metrics(&mut metrics, &progress);
                }
                callback(FolderAgentRuntimeStatus::new(
                    options,
                    Some(connection_target),
                    storage_mode,
                    watch_mode,
                    state.to_string(),
                    phase.to_string(),
                    activity.to_string(),
                    format_remote_fetch_progress_message(
                        base_message,
                        &progress,
                        detailed_progress,
                    ),
                    metrics,
                    last_success_unix_ms,
                    None,
                ));
            })
        },
    )?;

    if let Some(idle_message) = restore_idle_message {
        callback(FolderAgentRuntimeStatus::new(
            options,
            Some(connection_target),
            storage_mode,
            watch_mode,
            "running",
            phase,
            "watching-for-changes",
            idle_message,
            base_metrics,
            last_success_unix_ms,
            None,
        ));
    }

    Ok(snapshot)
}

fn apply_remote_fetch_progress_metrics(
    metrics: &mut FolderAgentRuntimeMetrics,
    progress: &RemoteSnapshotFetchProgress,
) {
    metrics.remote_entry_count = progress.entry_count;
    metrics.remote_file_count = progress.file_count;
    metrics.remote_directory_count = progress.directory_count;
}

fn format_remote_fetch_progress_message(
    base_message: &str,
    progress: &RemoteSnapshotFetchProgress,
    detailed_progress: bool,
) -> String {
    if !detailed_progress {
        return match progress.phase.as_str() {
            "requesting-store-index" => base_message.to_string(),
            "received-store-index" => {
                format!("{base_message}: received remote snapshot header")
            }
            "building-snapshot" => {
                format!("{base_message}: rebuilding remote comparison view")
            }
            "completed" => format!("{base_message}: remote snapshot check complete"),
            _ => base_message.to_string(),
        };
    }

    match progress.phase.as_str() {
        "requesting-store-index" => format!("{base_message}: requesting store index from server"),
        "received-store-index" => format!(
            "{base_message}: received store index metadata for {} entrie(s)",
            progress.entry_count
        ),
        "building-snapshot" => format!(
            "{base_message}: normalized {} / {} entrie(s) ({} file(s), {} directorie(s)); current={}",
            progress.processed_entry_count,
            progress.entry_count,
            progress.file_count,
            progress.directory_count,
            progress.current_path.as_deref().unwrap_or("<none>"),
        ),
        "completed" => format!(
            "{base_message}: snapshot ready with {} entrie(s) ({} file(s), {} directorie(s))",
            progress.entry_count, progress.file_count, progress.directory_count,
        ),
        _ => base_message.to_string(),
    }
}

fn blocking_progress_message(base_message: &str, elapsed: Duration) -> String {
    format!(
        "{base_message} (still working, {} elapsed)",
        format_elapsed_duration(elapsed)
    )
}

fn format_elapsed_duration(elapsed: Duration) -> String {
    let seconds = elapsed.as_secs();
    if seconds < 60 {
        format!("{seconds}s")
    } else {
        let minutes = seconds / 60;
        let remaining_seconds = seconds % 60;
        format!("{minutes}m {remaining_seconds}s")
    }
}

fn set_latest_metrics(
    latest_metrics: &Arc<Mutex<FolderAgentRuntimeMetrics>>,
    metrics: &FolderAgentRuntimeMetrics,
) {
    if let Ok(mut current) = latest_metrics.lock() {
        *current = metrics.clone();
    }
}

fn latest_metrics_value(
    latest_metrics: &Arc<Mutex<FolderAgentRuntimeMetrics>>,
) -> FolderAgentRuntimeMetrics {
    latest_metrics
        .lock()
        .map(|metrics| metrics.clone())
        .unwrap_or_default()
}

fn store_optional_unix_ms(target: &AtomicU64, value: Option<u64>) {
    target.store(value.unwrap_or(0), Ordering::SeqCst);
}

fn load_optional_unix_ms(target: &AtomicU64) -> Option<u64> {
    match target.load(Ordering::SeqCst) {
        0 => None,
        value => Some(value),
    }
}

fn format_local_sync_summary(outcome: LocalSyncOutcome) -> String {
    let mut parts = Vec::new();
    if outcome.uploaded_file_count > 0 {
        parts.push(format!("{} upload(s)", outcome.uploaded_file_count));
    }
    if outcome.deleted_remote_file_count > 0 {
        parts.push(format!(
            "{} remote delete(s)",
            outcome.deleted_remote_file_count
        ));
    }
    if outcome.ensured_directory_count > 0 {
        parts.push(format!(
            "{} directory marker upload(s)",
            outcome.ensured_directory_count
        ));
    }

    if parts.is_empty() {
        "no local uploads or deletes were needed".to_string()
    } else {
        parts.join(", ")
    }
}

fn format_remote_apply_summary(outcome: RemoteApplyOutcome) -> String {
    let mut parts = Vec::new();
    if outcome.downloaded_file_count > 0 {
        parts.push(format!("{} download(s)", outcome.downloaded_file_count));
    }
    if outcome.ensured_directory_count > 0 {
        parts.push(format!(
            "{} directory materialization(s)",
            outcome.ensured_directory_count
        ));
    }
    if outcome.removed_local_path_count > 0 {
        parts.push(format!(
            "{} local removal(s)",
            outcome.removed_local_path_count
        ));
    }

    if parts.is_empty() {
        "no remote materialization was needed".to_string()
    } else {
        parts.join(", ")
    }
}

#[allow(clippy::too_many_arguments)]
fn download_remote_file(
    root_dir: &Path,
    client: &BerryKeepClient,
    local_relative_path: &str,
    remote_key: &str,
    remote_content_hash: Option<&str>,
    state_store: Option<&StartupStateStore>,
    modification_log: Option<&ModificationLogStore>,
    modification_context: Option<&ModificationLogContext>,
) -> Result<()> {
    let target = absolute_path(root_dir, local_relative_path);
    let temp_path = download_transfer_temp_path(root_dir, remote_key)?;
    let state_path = download_transfer_state_path(root_dir, remote_key)?;

    if target.is_dir() {
        fs::remove_dir_all(&target)
            .with_context(|| format!("failed to remove local directory {}", target.display()))?;
    }

    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create parent directory {}", parent.display()))?;
    }
    let download_result =
        client.download_file_resumable(remote_key, None, None, &target, &temp_path, &state_path);
    if let Err(error) = download_result {
        let error = error.context(format!("failed to download remote file {remote_key}"));
        try_record_modification(
            modification_log,
            modification_context,
            ModificationOperation::Download,
            ModificationOutcome::Error,
            local_relative_path,
            remote_key,
            None,
            remote_content_hash,
            Some(&format!("{error:#}")),
        );
        return Err(error);
    }

    let size_bytes = fs::metadata(&target)
        .with_context(|| format!("failed to inspect downloaded file {}", target.display()))?
        .len();
    if let Some(store) = state_store {
        let metadata = fs::metadata(&target)
            .with_context(|| format!("failed to inspect downloaded file {}", target.display()))?;
        let entry_state = local_entry_state_from_metadata(&metadata);
        store
            .upsert_baseline_entry_with_hash(local_relative_path, &entry_state, remote_content_hash)
            .with_context(|| {
                format!("failed to persist baseline file entry for {local_relative_path}")
            })?;
    }

    try_record_modification(
        modification_log,
        modification_context,
        ModificationOperation::Download,
        ModificationOutcome::Success,
        local_relative_path,
        remote_key,
        Some(size_bytes),
        remote_content_hash,
        None,
    );

    Ok(())
}

fn ensure_remote_directory_marker(
    client: &BerryKeepClient,
    scope: &PathScope,
    directory_path: &str,
) -> Result<()> {
    let Some(remote_directory) = scope.local_to_remote(directory_path) else {
        return Ok(());
    };

    let marker_key = format!("{}/", remote_directory);
    let mut empty = Cursor::new(Vec::<u8>::new());
    client
        .put_large_aware_reader(marker_key, &mut empty, 0)
        .with_context(|| format!("failed to upload directory marker for {remote_directory}"))?;

    Ok(())
}

fn local_entry_state_from_metadata(metadata: &fs::Metadata) -> LocalEntryState {
    let kind = if metadata.is_dir() {
        LocalEntryKind::Directory
    } else {
        LocalEntryKind::File
    };
    let modified_unix_ms = metadata
        .modified()
        .ok()
        .and_then(|value| value.duration_since(UNIX_EPOCH).ok())
        .map(|value| value.as_millis())
        .unwrap_or(0);

    LocalEntryState {
        kind,
        size_bytes: metadata.len(),
        modified_unix_ms,
    }
}

#[cfg(test)]
mod tests {
    mod incremental_materialization;
    mod parent_baselines;

    use super::materialization::{apply_remote_snapshot_with_journal, folder_materialization_plan};
    use super::*;
    use anyhow::{Result, bail};
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::PathBuf;

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum BackendOperation {
        EnsureDirectory(String),
        DownloadFile {
            local_path: String,
            remote_key: String,
        },
        RemoveLocalPath(String),
        UploadFile(String),
        PreserveLocalPath(String),
    }

    #[derive(Debug, Default)]
    struct RecordingBackend {
        local_entries: LocalTreeState,
        operations: Vec<BackendOperation>,
        fail_download_for: Option<String>,
        fail_remove: bool,
        fingerprints: BTreeMap<String, String>,
        scan_count: usize,
        allow_upload: bool,
        backups: LocalTreeState,
    }

    impl RecordingBackend {
        fn with_download_failure(path: &str) -> Self {
            Self {
                fail_download_for: Some(path.to_string()),
                ..Self::default()
            }
        }
    }

    impl FolderAgentLocalBackend for RecordingBackend {
        fn storage_mode_label(&self, _options: &FolderAgentRuntimeOptions) -> &'static str {
            "test"
        }

        fn watch_mode_label(&self, _options: &FolderAgentRuntimeOptions) -> &'static str {
            "test"
        }

        fn state_identity_root(&self, _options: &FolderAgentRuntimeOptions) -> Result<PathBuf> {
            Ok(PathBuf::from("/tmp"))
        }

        fn prepare(&mut self, _options: &FolderAgentRuntimeOptions) -> Result<()> {
            Ok(())
        }

        fn preserve_local_conflict(
            &mut self,
            _options: &FolderAgentRuntimeOptions,
            path: &str,
        ) -> Result<()> {
            self.operations
                .push(BackendOperation::PreserveLocalPath(path.to_owned()));
            let prefix = format!("{path}/");
            self.backups.extend(
                self.local_entries
                    .iter()
                    .filter(|(candidate, _)| *candidate == path || candidate.starts_with(&prefix))
                    .map(|(path, state)| (path.clone(), state.clone())),
            );
            remove_local_state_path_and_descendants(&mut self.local_entries, path);
            Ok(())
        }

        fn scan_local_tree_with_progress(
            &mut self,
            _options: &FolderAgentRuntimeOptions,
            _on_progress: &mut dyn FnMut(&LocalTreeScanProgress),
        ) -> Result<LocalTreeState> {
            self.scan_count += 1;
            Ok(self.local_entries.clone())
        }

        fn local_entry_state(
            &mut self,
            _options: &FolderAgentRuntimeOptions,
            relative_path: &str,
        ) -> Result<Option<LocalEntryState>> {
            Ok(self.local_entries.get(relative_path).cloned())
        }

        fn file_content_fingerprint(
            &mut self,
            _options: &FolderAgentRuntimeOptions,
            relative_path: &str,
        ) -> Result<String> {
            Ok(self
                .fingerprints
                .get(relative_path)
                .cloned()
                .unwrap_or_else(|| format!("fingerprint-{relative_path}")))
        }

        fn ensure_local_directory(
            &mut self,
            _options: &FolderAgentRuntimeOptions,
            relative_path: &str,
        ) -> Result<()> {
            self.operations
                .push(BackendOperation::EnsureDirectory(relative_path.to_string()));
            for parent in parent_directories(relative_path) {
                self.local_entries.insert(
                    parent,
                    LocalEntryState {
                        kind: LocalEntryKind::Directory,
                        size_bytes: 0,
                        modified_unix_ms: 0,
                    },
                );
            }
            self.local_entries.insert(
                relative_path.to_string(),
                LocalEntryState {
                    kind: LocalEntryKind::Directory,
                    size_bytes: 0,
                    modified_unix_ms: 0,
                },
            );
            Ok(())
        }

        fn upload_local_file(
            &mut self,
            options: &FolderAgentRuntimeOptions,
            _client: &BerryKeepClient,
            _scope: &PathScope,
            relative_path: &str,
            _size_bytes: u64,
        ) -> Result<String> {
            assert!(self.allow_upload, "unexpected upload in this test");
            self.operations
                .push(BackendOperation::UploadFile(relative_path.to_owned()));
            self.file_content_fingerprint(options, relative_path)
        }

        fn download_remote_file(
            &mut self,
            _options: &FolderAgentRuntimeOptions,
            _client: &BerryKeepClient,
            local_relative_path: &str,
            remote_key: &str,
        ) -> Result<()> {
            self.operations.push(BackendOperation::DownloadFile {
                local_path: local_relative_path.to_string(),
                remote_key: remote_key.to_string(),
            });
            if self.fail_download_for.as_deref() == Some(local_relative_path) {
                bail!("simulated download failure");
            }
            self.fingerprints.remove(local_relative_path);
            remove_local_state_path_and_descendants(&mut self.local_entries, local_relative_path);
            for parent in parent_directories(local_relative_path) {
                self.local_entries.insert(
                    parent,
                    LocalEntryState {
                        kind: LocalEntryKind::Directory,
                        size_bytes: 0,
                        modified_unix_ms: 0,
                    },
                );
            }
            self.local_entries.insert(
                local_relative_path.to_string(),
                LocalEntryState {
                    kind: LocalEntryKind::File,
                    size_bytes: 7,
                    modified_unix_ms: 0,
                },
            );
            Ok(())
        }

        fn remove_local_path(
            &mut self,
            _options: &FolderAgentRuntimeOptions,
            relative_path: &str,
        ) -> Result<()> {
            if self.fail_remove {
                bail!("simulated remove failure");
            }
            self.operations
                .push(BackendOperation::RemoveLocalPath(relative_path.to_string()));
            remove_local_state_path_and_descendants(&mut self.local_entries, relative_path);
            for parent in parent_directories(relative_path) {
                if let Some(entry) = self.local_entries.get_mut(&parent)
                    && entry.kind == LocalEntryKind::Directory
                {
                    entry.modified_unix_ms = 17;
                }
            }
            Ok(())
        }

        fn start_local_change_monitor(
            &mut self,
            _options: &FolderAgentRuntimeOptions,
            _on_local_change: FolderAgentWakeCallback,
        ) -> Result<()> {
            Ok(())
        }
    }

    fn test_runtime_options() -> FolderAgentRuntimeOptions {
        FolderAgentRuntimeOptions {
            root_dir: PathBuf::from("/tmp"),
            state_root_dir: None,
            connection_name: None,
            local_tree_uri: None,
            server_base_url: None,
            client_bootstrap_json: None,
            server_ca_pem: None,
            client_identity_json: None,
            persist_client_identity: None,
            managed_client_options: ManagedClientOptions::default(),
            shared_client: None,
            prefix: None,
            depth: 0,
            remote_refresh_interval_ms: 1000,
            remote_notification_wait_timeout_ms: 2_000,
            local_scan_interval_ms: 1000,
            local_watch_fallback_scan_interval_ms: 60_000,
            no_watch_local: true,
            run_once: true,
            ui_bind: None,
        }
    }

    #[test]
    fn configured_client_prefers_the_injected_shared_runtime() {
        let shared = client_sdk::build_http_client_from_pem(None, "http://127.0.0.1:18080")
            .expect("test client should build");
        let shared_runtime_id = shared.connection_runtime_id();
        let mut options = test_runtime_options();
        options.connection_name = Some("shared-folder-sync".to_string());
        options.client_bootstrap_json = Some("invalid bootstrap must not be parsed".to_string());
        options.shared_client = Some(FolderAgentSharedClient::from_client(shared));

        let configured = configured_client(&options)
            .expect("the injected shared client should bypass client construction");

        assert_eq!(configured.client.connection_runtime_id(), shared_runtime_id);
        assert!(configured.managed_client.is_none());
    }

    #[test]
    fn steady_state_local_scan_interval_keeps_polling_cadence_without_watch_hints() {
        let mut options = test_runtime_options();
        options.run_once = false;
        options.no_watch_local = true;
        options.local_scan_interval_ms = 2_000;

        assert_eq!(
            steady_state_local_scan_interval(&options, false),
            Duration::from_secs(2)
        );
    }

    #[test]
    fn steady_state_local_scan_interval_slows_periodic_verification_with_watch_hints() {
        let mut options = test_runtime_options();
        options.run_once = false;
        options.no_watch_local = false;
        options.local_scan_interval_ms = 2_000;

        assert_eq!(
            steady_state_local_scan_interval(&options, true),
            WATCH_LOCAL_FALLBACK_SCAN_INTERVAL
        );
    }

    #[test]
    fn steady_state_local_scan_interval_honors_longer_watch_fallback() {
        let mut options = test_runtime_options();
        options.run_once = false;
        options.no_watch_local = false;
        options.local_scan_interval_ms = 2_000;
        options.local_watch_fallback_scan_interval_ms = 30 * 60 * 1_000;

        assert_eq!(
            steady_state_local_scan_interval(&options, true),
            Duration::from_secs(30 * 60)
        );
    }

    #[test]
    fn remote_notification_wait_timeout_is_bounded_by_server_contract() {
        let mut options = test_runtime_options();
        options.remote_notification_wait_timeout_ms = 55_000;
        assert_eq!(
            remote_notification_wait_timeout(&options),
            Duration::from_secs(55)
        );

        options.remote_notification_wait_timeout_ms = 1;
        assert_eq!(
            remote_notification_wait_timeout(&options),
            REMOTE_NOTIFICATION_WAIT_TIMEOUT_FLOOR
        );

        options.remote_notification_wait_timeout_ms = 120_000;
        assert_eq!(
            remote_notification_wait_timeout(&options),
            REMOTE_NOTIFICATION_WAIT_TIMEOUT_CEILING
        );
    }

    #[test]
    fn local_scan_trigger_prefers_watch_hints_over_due_timers() {
        let now = Instant::now();

        assert_eq!(
            local_scan_trigger(true, now, now, true),
            Some(LocalScanTrigger::WatchHint)
        );
    }

    #[test]
    fn local_scan_trigger_uses_watch_fallback_after_quiet_interval() {
        let now = Instant::now();

        assert_eq!(
            local_scan_trigger(false, now, now, true),
            Some(LocalScanTrigger::WatchFallbackInterval)
        );
        assert_eq!(
            local_scan_trigger(false, now, now, false),
            Some(LocalScanTrigger::PollingInterval)
        );
    }

    #[test]
    fn idle_wait_timeout_caps_shutdown_polling() {
        let now = Instant::now();

        assert_eq!(
            idle_wait_timeout(now, now + Duration::from_millis(250)),
            Duration::from_millis(250)
        );
        assert_eq!(
            idle_wait_timeout(now, now + Duration::from_secs(30)),
            IDLE_STOP_CHECK_INTERVAL
        );
    }

    #[test]
    fn sustained_local_writes_pause_ignores_overdue_work_deadlines() {
        let now = Instant::now();
        assert_eq!(
            runtime_work_deadline(now, true, now, Some(now)),
            now + IDLE_STOP_CHECK_INTERVAL,
        );
        assert_eq!(runtime_work_deadline(now, false, now, Some(now)), now);
        assert_eq!(
            runtime_work_deadline(
                now,
                false,
                now + Duration::from_secs(5),
                Some(now + Duration::from_secs(2)),
            ),
            now + Duration::from_secs(2),
        );
    }

    #[test]
    fn seed_downloaded_remote_files_into_local_state_preserves_recent_downloads() {
        let mut local_state = LocalTreeState::new();
        let mut remote_index = RemoteTreeIndex::default();
        let mut suppressed_uploads = BTreeMap::new();

        remote_index.files.insert("docs/readme.txt".to_string());
        suppressed_uploads.insert(
            "docs/readme.txt".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 9,
                modified_unix_ms: 123,
            },
        );

        seed_downloaded_remote_files_into_local_state(
            &mut local_state,
            &remote_index,
            &suppressed_uploads,
            None,
        );

        assert_eq!(
            local_state.get("docs/readme.txt"),
            suppressed_uploads.get("docs/readme.txt")
        );
    }

    #[test]
    fn seed_downloaded_remote_files_into_local_state_respects_exclusions() {
        let mut local_state = LocalTreeState::new();
        let mut remote_index = RemoteTreeIndex::default();
        let mut suppressed_uploads = BTreeMap::new();
        let mut excluded_paths = BTreeSet::new();

        remote_index.files.insert("docs/readme.txt".to_string());
        suppressed_uploads.insert(
            "docs/readme.txt".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 9,
                modified_unix_ms: 123,
            },
        );
        excluded_paths.insert("docs/readme.txt".to_string());

        seed_downloaded_remote_files_into_local_state(
            &mut local_state,
            &remote_index,
            &suppressed_uploads,
            Some(&excluded_paths),
        );

        assert!(!local_state.contains_key("docs/readme.txt"));
    }

    #[test]
    fn apply_remote_snapshot_ensures_directories_before_failing_file_downloads() {
        let mut backend = RecordingBackend::with_download_failure("a-file.txt");
        let options = test_runtime_options();
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![
                sync_core::NamespaceEntry::file("a-file.txt", "v1", "h1"),
                sync_core::NamespaceEntry::directory("z-dir"),
            ],
        };
        let changed_paths = vec!["a-file.txt".to_string(), "z-dir".to_string()];
        let scope = PathScope::new(None);
        let mut suppressed_uploads = BTreeMap::new();
        let mut remote_index = RemoteTreeIndex::default();

        let error = apply_remote_snapshot(
            &mut backend,
            &options,
            &client,
            &snapshot,
            None,
            Some(&changed_paths),
            None,
            None,
            None,
            &scope,
            &mut suppressed_uploads,
            &mut remote_index,
            None,
            None,
        )
        .expect_err("file download should fail");

        assert!(
            error
                .to_string()
                .contains("failed to download remote file a-file.txt"),
            "unexpected error: {error:#}"
        );
        assert_eq!(
            backend.operations,
            vec![
                BackendOperation::EnsureDirectory("z-dir".to_string()),
                BackendOperation::DownloadFile {
                    local_path: "a-file.txt".to_string(),
                    remote_key: "a-file.txt".to_string(),
                },
            ]
        );
        assert_eq!(
            backend.local_entries.get("z-dir"),
            Some(&LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 0,
            })
        );
        assert!(suppressed_uploads.is_empty());
        assert!(remote_index.directories.is_empty());
        assert!(remote_index.files.is_empty());
    }

    #[test]
    fn remote_materialization_resumes_pending_work_without_changed_paths() {
        let root = crate::test_support::test_root();
        let journal = crate::sync_work::WorkStore::open(root.join("sync-work.sqlite")).unwrap();
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::file("a.txt", "v1", "h1")],
        };
        let scope = PathScope::new(None);
        let mut backend = RecordingBackend::default();
        let mut options = test_runtime_options();
        options.run_once = false;
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let work = folder_materialization_plan(
            &snapshot,
            &scope,
            Some(&["a.txt".into()]),
            &RemoteTreeIndex::default(),
            &[],
        )
        .unwrap();
        journal.reconcile("folder-materialization", &work).unwrap();
        let lease = journal
            .claim_next("folder-materialization", 0, 10)
            .unwrap()
            .unwrap();
        // Model an interrupted process. No changed-path notification is sent after recovery.
        assert_eq!(lease.work.resource, "a.txt");
        let mut index = RemoteTreeIndex::default();
        let mut suppressed = BTreeMap::new();
        apply_remote_snapshot_with_journal(
            &journal,
            &mut backend,
            &options,
            &client,
            &snapshot,
            None,
            Some(&[]),
            None,
            None,
            None,
            &scope,
            &mut suppressed,
            &mut index,
            None,
            None,
        )
        .unwrap();
        assert!(backend.local_entries.contains_key("a.txt"));
        assert_eq!(
            journal.status("folder-materialization").unwrap().completed,
            1
        );
    }

    #[test]
    fn apply_remote_snapshot_skips_stale_remote_delete_for_locally_recreated_path() {
        let mut backend = RecordingBackend::default();
        backend.local_entries.insert(
            "empty-lifecycle/marker-only".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 16,
                modified_unix_ms: 42,
            },
        );
        let options = test_runtime_options();
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::directory("empty-lifecycle")],
        };
        let changed_paths = vec!["empty-lifecycle/marker-only".to_string()];
        let scope = PathScope::new(None);
        let mut suppressed_uploads = BTreeMap::new();
        let mut remote_index = RemoteTreeIndex::default();
        remote_index
            .directories
            .insert("empty-lifecycle".to_string());

        let outcome = apply_remote_snapshot(
            &mut backend,
            &options,
            &client,
            &snapshot,
            None,
            Some(&changed_paths),
            None,
            None,
            None,
            &scope,
            &mut suppressed_uploads,
            &mut remote_index,
            None,
            None,
        )
        .expect("stale remote delete should be skipped");

        assert_eq!(outcome.changed_path_count, 1);
        assert_eq!(outcome.removed_local_path_count, 0);
        assert!(
            backend
                .local_entries
                .contains_key("empty-lifecycle/marker-only"),
            "locally recreated file should be preserved"
        );
        assert!(backend.operations.is_empty());
        assert!(suppressed_uploads.is_empty());
        assert_eq!(
            remote_index.directories,
            BTreeSet::from(["empty-lifecycle".to_string()])
        );
        assert!(remote_index.files.is_empty());
    }

    #[test]
    fn remote_delete_requires_prior_remote_or_synced_baseline_evidence() {
        for (synced_before, locally_changed) in [(false, false), (true, false), (true, true)] {
            let root = crate::test_support::test_root();
            let scope = PathScope::new(None);
            let state = StartupStateStore::new_with_state_root(
                &root,
                &scope,
                "http://127.0.0.1:1",
                &root.join("state"),
            );
            let original = LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 16,
                modified_unix_ms: 1,
            };
            if synced_before {
                state
                    .upsert_baseline_entry_with_hash("item", &original, Some("synced"))
                    .unwrap();
            }
            let mut backend = RecordingBackend::default();
            backend.local_entries.insert(
                "item".into(),
                LocalEntryState {
                    modified_unix_ms: if locally_changed { 2 } else { 1 },
                    ..original
                },
            );
            backend.fingerprints.insert(
                "item".into(),
                if locally_changed { "edited" } else { "synced" }.into(),
            );
            let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
            let mut options = test_runtime_options();
            options.run_once = false;
            apply_remote_snapshot_with_journal(
                &journal,
                &mut backend,
                &options,
                &BerryKeepClient::from_direct_base_url("http://127.0.0.1:1"),
                &SyncSnapshot::default(),
                None,
                Some(&["item".into()]),
                None,
                None,
                Some(&state),
                &scope,
                &mut BTreeMap::new(),
                &mut RemoteTreeIndex::default(),
                None,
                None,
            )
            .unwrap();
            let conflict = synced_before && locally_changed;
            let removed = synced_before && !locally_changed;
            assert_eq!(
                journal.status("folder-materialization").unwrap().conflicts,
                u64::from(conflict)
            );
            assert_eq!(backend.local_entries.contains_key("item"), !removed);
            assert_eq!(backend.operations.len(), usize::from(removed));
            assert_eq!(
                materialization::blocked_local_paths(&journal)
                    .unwrap()
                    .is_empty(),
                !conflict
            );
        }
    }

    #[test]
    fn delayed_startup_work_preserves_offline_and_new_local_files() {
        let root = crate::test_support::test_root();
        let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
        let mut snapshot = SyncSnapshot::default();
        for index in 0..64 {
            snapshot.remote.push(sync_core::NamespaceEntry::file(
                format!("a{index:03}"),
                "r1",
                "remote",
            ));
        }
        snapshot
            .remote
            .push(sync_core::NamespaceEntry::file("z-offline", "r1", "remote"));
        snapshot
            .remote
            .push(sync_core::NamespaceEntry::file("z-user", "r1", "remote"));
        let local_file = LocalEntryState {
            kind: LocalEntryKind::File,
            size_bytes: 7,
            modified_unix_ms: 99,
        };
        let mut backend = RecordingBackend::default();
        backend
            .local_entries
            .insert("z-offline".into(), local_file.clone());
        let mut options = test_runtime_options();
        options.run_once = false;
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let scope = PathScope::new(None);
        let preserve = BTreeSet::from(["z-offline".into()]);
        let mut suppressed = BTreeMap::new();
        let mut index = RemoteTreeIndex::default();
        apply_remote_snapshot_with_journal(
            &journal,
            &mut backend,
            &options,
            &client,
            &snapshot,
            None,
            None,
            Some(&preserve),
            None,
            None,
            &scope,
            &mut suppressed,
            &mut index,
            None,
            None,
        )
        .unwrap();
        backend
            .local_entries
            .insert("z-user".into(), local_file.clone());
        apply_remote_snapshot_with_journal(
            &journal,
            &mut backend,
            &options,
            &client,
            &snapshot,
            None,
            Some(&[]),
            None,
            None,
            None,
            &scope,
            &mut suppressed,
            &mut index,
            None,
            None,
        )
        .unwrap();
        assert_eq!(backend.local_entries.get("z-offline"), Some(&local_file));
        assert_eq!(backend.local_entries.get("z-user"), Some(&local_file));
        assert!(!backend.operations.iter().any(|op|matches!(op,BackendOperation::DownloadFile{local_path,..} if local_path.starts_with("z-"))));
        assert_eq!(
            journal.status("folder-materialization").unwrap().conflicts,
            1
        );
    }

    #[test]
    fn queued_delete_retries_original_but_preserves_recreated_file() {
        for replaced in [false, true] {
            let root = crate::test_support::test_root();
            let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
            let mut backend = RecordingBackend {
                fail_remove: true,
                ..RecordingBackend::default()
            };
            backend.local_entries.insert(
                "a.txt".into(),
                LocalEntryState {
                    kind: LocalEntryKind::File,
                    size_bytes: 7,
                    modified_unix_ms: 1,
                },
            );
            let mut options = test_runtime_options();
            options.run_once = false;
            let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
            let snapshot = SyncSnapshot::default();
            let scope = PathScope::new(None);
            let mut index = RemoteTreeIndex::default();
            index.files.insert("a.txt".into());
            let mut suppressed = BTreeMap::new();
            apply_remote_snapshot_with_journal(
                &journal,
                &mut backend,
                &options,
                &client,
                &snapshot,
                None,
                Some(&["a.txt".into()]),
                None,
                None,
                None,
                &scope,
                &mut suppressed,
                &mut index,
                None,
                None,
            )
            .unwrap();
            assert!(index.files.is_empty());
            let retry = journal
                .claim_next(
                    "folder-materialization",
                    crate::sync_work::now_ms() + 10_000,
                    120_000,
                )
                .unwrap()
                .unwrap();
            journal
                .finish(
                    &retry,
                    crate::sync_work::WorkResult::Retry("ready".into()),
                    0,
                )
                .unwrap();
            backend.fail_remove = false;
            if replaced {
                backend
                    .local_entries
                    .get_mut("a.txt")
                    .unwrap()
                    .modified_unix_ms = 2;
            }
            apply_remote_snapshot_with_journal(
                &journal,
                &mut backend,
                &options,
                &client,
                &snapshot,
                None,
                Some(&[]),
                None,
                None,
                None,
                &scope,
                &mut suppressed,
                &mut index,
                None,
                None,
            )
            .unwrap();
            assert_eq!(backend.local_entries.contains_key("a.txt"), replaced);
            assert_eq!(
                journal.status("folder-materialization").unwrap().conflicts,
                u64::from(replaced)
            );
        }
    }

    #[test]
    fn queued_destructive_work_checks_contents_even_when_metadata_is_unchanged() {
        for directory in [false, true] {
            let root = crate::test_support::test_root();
            let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
            let mut backend = RecordingBackend {
                fail_remove: true,
                ..RecordingBackend::default()
            };
            let file = LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 1,
            };
            let (path, content_path) = if directory {
                ("docs", "docs/a.txt")
            } else {
                ("a.txt", "a.txt")
            };
            backend.local_entries.insert(
                path.into(),
                if directory {
                    LocalEntryState {
                        kind: LocalEntryKind::Directory,
                        size_bytes: 0,
                        modified_unix_ms: 1,
                    }
                } else {
                    file.clone()
                },
            );
            backend.local_entries.insert(content_path.into(), file);
            let mut options = test_runtime_options();
            options.run_once = false;
            let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
            let snapshot = SyncSnapshot::default();
            let scope = PathScope::new(None);
            let mut index = RemoteTreeIndex::default();
            if directory {
                index.directories.insert(path.into());
            } else {
                index.files.insert(path.into());
            }
            let mut suppressed = BTreeMap::new();
            apply_remote_snapshot_with_journal(
                &journal,
                &mut backend,
                &options,
                &client,
                &snapshot,
                None,
                Some(&[path.into()]),
                None,
                None,
                None,
                &scope,
                &mut suppressed,
                &mut index,
                None,
                None,
            )
            .unwrap();
            let retry = journal
                .claim_next(
                    "folder-materialization",
                    crate::sync_work::now_ms() + 10_000,
                    120_000,
                )
                .unwrap()
                .unwrap();
            journal
                .finish(
                    &retry,
                    crate::sync_work::WorkResult::Retry("ready".into()),
                    0,
                )
                .unwrap();
            backend.fail_remove = false;
            backend
                .fingerprints
                .insert(content_path.into(), "edited-same-size-and-mtime".into());
            apply_remote_snapshot_with_journal(
                &journal,
                &mut backend,
                &options,
                &client,
                &snapshot,
                None,
                Some(&[]),
                None,
                None,
                None,
                &scope,
                &mut suppressed,
                &mut index,
                None,
                None,
            )
            .unwrap();
            assert!(backend.local_entries.contains_key(content_path));
            assert_eq!(
                journal.status("folder-materialization").unwrap().conflicts,
                1
            );
        }
    }

    #[test]
    fn unchanged_remote_echo_does_not_block_local_kind_changes_or_recreate_old_children() {
        for remote_child_changed in [false, true] {
            let root = crate::test_support::test_root();
            let state = StartupStateStore::new_with_state_root(
                &root,
                &PathScope::new(None),
                "http://127.0.0.1:1",
                &root.join("state"),
            );
            let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
            let file = LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 1,
            };
            let directory = LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 1,
            };
            state
                .upsert_baseline_entry_with_hash("file-to-dir", &file, Some("synced-file"))
                .unwrap();
            state
                .upsert_baseline_entry("dir-to-file", &directory)
                .unwrap();
            state
                .upsert_baseline_entry("deleted-empty", &directory)
                .unwrap();
            state
                .upsert_baseline_entry_with_hash("dir-to-file/old", &file, Some("synced-child"))
                .unwrap();
            let baseline = state.load_local_baseline().unwrap();
            let mut local_state = baseline.clone();
            let mut backend = RecordingBackend::default();
            backend
                .local_entries
                .insert("file-to-dir".into(), directory);
            backend
                .local_entries
                .insert("file-to-dir/new".into(), file.clone());
            backend.local_entries.insert("dir-to-file".into(), file);
            let before = backend.local_entries.clone();
            let snapshot = SyncSnapshot {
                local: vec![],
                remote: vec![
                    sync_core::NamespaceEntry::file("file-to-dir", "r1", "synced-file"),
                    sync_core::NamespaceEntry::directory("dir-to-file"),
                    sync_core::NamespaceEntry::directory("deleted-empty"),
                    sync_core::NamespaceEntry::file(
                        "dir-to-file/old",
                        "r1",
                        if remote_child_changed {
                            "changed-remote-child"
                        } else {
                            "synced-child"
                        },
                    ),
                ],
            };
            let mut index = RemoteTreeIndex::default();
            index
                .files
                .extend(["file-to-dir".into(), "dir-to-file/old".into()]);
            index.directories.insert("dir-to-file".into());
            index.directories.insert("deleted-empty".into());
            let mut options = test_runtime_options();
            options.run_once = false;
            let changed = vec![
                "file-to-dir".into(),
                "dir-to-file".into(),
                "dir-to-file/old".into(),
                "deleted-empty".into(),
            ];
            apply_remote_snapshot_with_journal(
                &journal,
                &mut backend,
                &options,
                &BerryKeepClient::from_direct_base_url("http://127.0.0.1:1"),
                &snapshot,
                Some(&mut local_state),
                Some(&changed),
                None,
                None,
                Some(&state),
                &PathScope::new(None),
                &mut BTreeMap::new(),
                &mut index,
                None,
                None,
            )
            .unwrap();
            assert!(
                backend.operations.is_empty(),
                "stale echo must not touch local paths: {:?}",
                backend.operations
            );
            assert_eq!(backend.local_entries, before);
            assert_eq!(
                state.load_local_baseline().unwrap(),
                baseline,
                "local scan still needs the old baseline to propagate the user's changes"
            );
            assert_eq!(
                journal.status("folder-materialization").unwrap().conflicts,
                u64::from(remote_child_changed)
            );
            let blocked = materialization::blocked_local_paths(&journal).unwrap();
            assert_eq!(blocked.is_empty(), !remote_child_changed);
        }
    }

    fn hold_materialization_resource(
        journal: &crate::sync_work::WorkStore,
        path: &str,
    ) -> crate::sync_work::WorkLease {
        journal
            .enqueue(
                "blocker",
                &[crate::sync_work::PlannedWork::new(
                    "active",
                    path,
                    serde_json::json!({}),
                )],
            )
            .unwrap();
        journal
            .claim_next("blocker", crate::sync_work::now_ms(), 120_000)
            .unwrap()
            .unwrap()
    }

    #[test]
    fn metadata_enrichment_cannot_rearm_an_old_revision_after_a_local_kind_replacement() {
        for (change, has_revision) in [
            ("metadata", true),
            ("metadata", false),
            ("revision", true),
            ("revision", false),
            ("identity", true),
            ("identity", false),
            ("content", false),
        ] {
            let root = crate::test_support::test_root();
            let scope = PathScope::new(None);
            let state = StartupStateStore::new_with_state_root(
                &root,
                &scope,
                "http://127.0.0.1:1",
                &root.join("state"),
            );
            let original = LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 1,
            };
            state
                .upsert_baseline_entry_with_hash("item", &original, Some("synced"))
                .unwrap();
            let mut backend = RecordingBackend::default();
            backend.local_entries.insert("item".into(), original);
            backend.fingerprints.insert("item".into(), "synced".into());
            let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
            let mut remote = sync_core::NamespaceEntry::file("item", "r1", "synced");
            remote.object_id = Some("original-object".into());
            remote.version = has_revision.then(|| "r1".into());
            let mut snapshot = SyncSnapshot {
                local: vec![],
                remote: vec![remote],
            };
            let mut options = test_runtime_options();
            options.run_once = false;
            let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
            let mut index = RemoteTreeIndex::default();
            let mut suppressed = BTreeMap::new();
            apply_remote_snapshot_with_journal(
                &journal,
                &mut backend,
                &options,
                &client,
                &snapshot,
                None,
                None,
                None,
                None,
                Some(&state),
                &scope,
                &mut suppressed,
                &mut index,
                None,
                None,
            )
            .unwrap();
            assert_eq!(
                journal.status("folder-materialization").unwrap().completed,
                1
            );
            let replacement = LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 2,
            };
            backend
                .local_entries
                .insert("item".into(), replacement.clone());
            state.upsert_baseline_entry("item", &replacement).unwrap();
            index.files.remove("item");
            index.directories.insert("item".into());
            let remote = &mut snapshot.remote[0];
            remote.modified_at_unix = Some(123);
            remote.content_fingerprint = Some("synced".into());
            remote.media = Some(sync_core::NamespaceMediaMetadata {
                mime_type: Some("text/plain".into()),
                ..Default::default()
            });
            if change == "revision" {
                remote.version = Some("r2".into());
            }
            if change == "identity" {
                remote.object_id = Some("replacement-object".into());
            }
            if change == "content" {
                remote.content_fingerprint = Some("new-content".into());
            }
            apply_remote_snapshot_with_journal(
                &journal,
                &mut backend,
                &options,
                &client,
                &snapshot,
                None,
                Some(&["item".into()]),
                None,
                None,
                Some(&state),
                &scope,
                &mut suppressed,
                &mut index,
                None,
                None,
            )
            .unwrap();
            let expected = if change == "metadata" {
                LocalEntryKind::Directory
            } else {
                LocalEntryKind::File
            };
            assert_eq!(backend.local_entries["item"].kind, expected, "{change}");
            assert_eq!(
                state.load_local_baseline().unwrap()["item"].kind,
                expected,
                "{change}"
            );
            assert_eq!(backend.operations.is_empty(), change == "metadata");
        }
    }

    #[test]
    fn unchanged_remote_echo_scheduled_before_local_changes_never_blocks_them() {
        for (original_kind, replacement_kind) in [
            (LocalEntryKind::File, Some(LocalEntryKind::Directory)),
            (LocalEntryKind::Directory, Some(LocalEntryKind::File)),
            (LocalEntryKind::File, Some(LocalEntryKind::File)),
            (LocalEntryKind::File, None),
            (LocalEntryKind::Directory, None),
        ] {
            for remote_changed in [false, true] {
                if remote_changed && original_kind == LocalEntryKind::Directory {
                    continue;
                }
                let root = crate::test_support::test_root();
                let scope = PathScope::new(None);
                let state = StartupStateStore::new_with_state_root(
                    &root,
                    &scope,
                    "http://127.0.0.1:1",
                    &root.join("state"),
                );
                let original = LocalEntryState {
                    kind: original_kind.clone(),
                    size_bytes: 7,
                    modified_unix_ms: 1,
                };
                state
                    .upsert_baseline_entry_with_hash("item", &original, Some("synced"))
                    .unwrap();
                let baseline = state.load_local_baseline().unwrap();
                let mut local_state = baseline.clone();
                let mut backend = RecordingBackend {
                    local_entries: baseline.clone(),
                    ..RecordingBackend::default()
                };
                backend.fingerprints.insert("item".into(), "synced".into());
                let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
                let blocker = hold_materialization_resource(&journal, "item");
                let entry = if original_kind == LocalEntryKind::Directory {
                    sync_core::NamespaceEntry::directory("item")
                } else {
                    sync_core::NamespaceEntry::file(
                        "item",
                        "r1",
                        if remote_changed {
                            "new-remote"
                        } else {
                            "synced"
                        },
                    )
                };
                let snapshot = SyncSnapshot {
                    local: vec![],
                    remote: vec![entry],
                };
                let mut options = test_runtime_options();
                options.run_once = false;
                let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
                let mut index = RemoteTreeIndex::default();
                let mut suppressed = BTreeMap::new();
                apply_remote_snapshot_with_journal(
                    &journal,
                    &mut backend,
                    &options,
                    &client,
                    &snapshot,
                    Some(&mut local_state),
                    None,
                    None,
                    None,
                    Some(&state),
                    &scope,
                    &mut suppressed,
                    &mut index,
                    None,
                    None,
                )
                .unwrap();
                assert_eq!(journal.status("folder-materialization").unwrap().pending, 1);
                if let Some(kind) = replacement_kind.as_ref() {
                    backend.local_entries.insert(
                        "item".into(),
                        LocalEntryState {
                            kind: kind.clone(),
                            size_bytes: 11,
                            modified_unix_ms: 2,
                        },
                    );
                    backend.fingerprints.insert("item".into(), "edited".into());
                } else {
                    backend.local_entries.remove("item");
                }
                let before = backend.local_entries.clone();
                journal
                    .finish(
                        &blocker,
                        crate::sync_work::WorkResult::Complete,
                        crate::sync_work::now_ms(),
                    )
                    .unwrap();
                materialization::drain_remote_work(
                    &journal,
                    &mut backend,
                    &options,
                    &client,
                    Some(&mut local_state),
                    Some(&state),
                    &scope,
                    &mut suppressed,
                    &mut index,
                    None,
                    None,
                )
                .unwrap();
                assert!(backend.operations.is_empty());
                assert_eq!(backend.local_entries, before);
                assert_eq!(state.load_local_baseline().unwrap(), baseline);
                assert_eq!(local_state, baseline);
                let status = journal.status("folder-materialization").unwrap();
                assert_eq!(status.conflicts, u64::from(remote_changed));
                assert_eq!(status.completed, u64::from(!remote_changed));
                assert_eq!(
                    materialization::blocked_local_paths(&journal)
                        .unwrap()
                        .is_empty(),
                    !remote_changed,
                );
            }
        }
    }

    #[test]
    fn queued_remote_child_preserves_a_parent_replaced_after_scheduling() {
        for replacement in [None, Some(LocalEntryKind::File)] {
            let root = crate::test_support::test_root();
            let scope = PathScope::new(None);
            let state = StartupStateStore::new_with_state_root(
                &root,
                &scope,
                "http://127.0.0.1:1",
                &root.join("state"),
            );
            let directory = LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 1,
            };
            state.upsert_baseline_entry("parent", &directory).unwrap();
            let mut backend = RecordingBackend::default();
            backend.local_entries.insert("parent".into(), directory);
            let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
            let blocker = hold_materialization_resource(&journal, "parent/new.txt");
            let snapshot = SyncSnapshot {
                local: vec![],
                remote: vec![sync_core::NamespaceEntry::file(
                    "parent/new.txt",
                    "r1",
                    "new-remote",
                )],
            };
            let mut options = test_runtime_options();
            options.run_once = false;
            let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
            let mut index = RemoteTreeIndex::default();
            let mut suppressed = BTreeMap::new();
            apply_remote_snapshot_with_journal(
                &journal,
                &mut backend,
                &options,
                &client,
                &snapshot,
                None,
                None,
                None,
                None,
                Some(&state),
                &scope,
                &mut suppressed,
                &mut index,
                None,
                None,
            )
            .unwrap();
            backend.local_entries.remove("parent");
            if let Some(kind) = replacement {
                backend.local_entries.insert(
                    "parent".into(),
                    LocalEntryState {
                        kind,
                        size_bytes: 17,
                        modified_unix_ms: 2,
                    },
                );
            }
            let before = backend.local_entries.clone();
            journal
                .finish(
                    &blocker,
                    crate::sync_work::WorkResult::Complete,
                    crate::sync_work::now_ms(),
                )
                .unwrap();
            materialization::drain_remote_work(
                &journal,
                &mut backend,
                &options,
                &client,
                None,
                Some(&state),
                &scope,
                &mut suppressed,
                &mut index,
                None,
                None,
            )
            .unwrap();
            assert!(
                backend.operations.is_empty(),
                "a child cannot recreate its deleted parent"
            );
            assert_eq!(backend.local_entries, before);
            assert_eq!(
                journal.status("folder-materialization").unwrap().conflicts,
                1
            );
        }
    }

    #[test]
    fn remote_delete_preserves_content_edited_before_the_job_was_scheduled() {
        let root = crate::test_support::test_root();
        let scope = PathScope::new(None);
        let state = StartupStateStore::new_with_state_root(
            &root,
            &scope,
            "http://127.0.0.1:1",
            &root.join("state"),
        );
        let file = LocalEntryState {
            kind: LocalEntryKind::File,
            size_bytes: 7,
            modified_unix_ms: 1,
        };
        state
            .upsert_baseline_entry_with_hash("a.txt", &file, Some("synced-bytes"))
            .unwrap();
        let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
        let mut backend = RecordingBackend::default();
        backend.local_entries.insert("a.txt".into(), file.clone());
        backend
            .fingerprints
            .insert("a.txt".into(), "edited-before-notification".into());
        let mut options = test_runtime_options();
        options.run_once = false;
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let mut index = RemoteTreeIndex::default();
        index.files.insert("a.txt".into());
        apply_remote_snapshot_with_journal(
            &journal,
            &mut backend,
            &options,
            &client,
            &SyncSnapshot::default(),
            Some(&mut LocalTreeState::from([("a.txt".into(), file)])),
            Some(&["a.txt".into()]),
            None,
            None,
            Some(&state),
            &scope,
            &mut BTreeMap::new(),
            &mut index,
            None,
            None,
        )
        .unwrap();
        assert!(backend.local_entries.contains_key("a.txt"));
        assert_eq!(
            journal.status("folder-materialization").unwrap().conflicts,
            1
        );
    }

    #[test]
    fn one_shot_reports_unfinished_work_held_by_a_live_lease() {
        let root = crate::test_support::test_root();
        let scope = PathScope::new(None);
        let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::file("a.txt", "r1", "hash")],
        };
        let plan =
            folder_materialization_plan(&snapshot, &scope, None, &RemoteTreeIndex::default(), &[])
                .unwrap();
        journal.reconcile("folder-materialization", &plan).unwrap();
        let _active = journal
            .claim_next(
                "folder-materialization",
                crate::sync_work::now_ms(),
                120_000,
            )
            .unwrap()
            .unwrap();
        let result = apply_remote_snapshot_with_journal(
            &journal,
            &mut RecordingBackend::default(),
            &test_runtime_options(),
            &BerryKeepClient::from_direct_base_url("http://127.0.0.1:1"),
            &snapshot,
            None,
            Some(&[]),
            None,
            None,
            None,
            &scope,
            &mut BTreeMap::new(),
            &mut RemoteTreeIndex::default(),
            None,
            None,
        );
        assert!(
            result.is_err(),
            "one-shot sync must not advertise completion while another lease still owns unfinished work"
        );
    }

    #[test]
    fn retry_never_derives_deletion_or_discards_a_locally_uploaded_path() {
        let root = crate::test_support::test_root();
        let scope = PathScope::new(None);
        let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::file(
                "pending.txt",
                "r1",
                "remote",
            )],
        };
        let mut backend = RecordingBackend::with_download_failure("pending.txt");
        let mut options = test_runtime_options();
        options.run_once = false;
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let mut index = RemoteTreeIndex::default();
        let mut suppressed = BTreeMap::new();
        apply_remote_snapshot_with_journal(
            &journal,
            &mut backend,
            &options,
            &client,
            &snapshot,
            None,
            None,
            None,
            None,
            None,
            &scope,
            &mut suppressed,
            &mut index,
            None,
            None,
        )
        .unwrap();
        let uploaded = LocalEntryState {
            kind: LocalEntryKind::File,
            size_bytes: 10,
            modified_unix_ms: 2,
        };
        backend
            .local_entries
            .insert("new.txt".into(), uploaded.clone());
        index.files.insert("new.txt".into());
        let mut local_state = LocalTreeState::from([("new.txt".into(), uploaded.clone())]);
        let outcome = apply_remote_snapshot_with_journal(
            &journal,
            &mut backend,
            &options,
            &client,
            &snapshot,
            Some(&mut local_state),
            Some(&[]),
            None,
            None,
            None,
            &scope,
            &mut suppressed,
            &mut index,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            backend.local_entries.get("new.txt"),
            Some(&uploaded),
            "retry may not reinterpret absence in an older snapshot as remote deletion"
        );
        assert!(
            index.files.contains("new.txt"),
            "upload provenance must remain for a later genuine local delete"
        );
        assert_eq!(
            outcome.changed_path_count, 0,
            "a backed-off retry must not report progress"
        );
        // A later real local deletion must still reach the remote executor.
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        let server = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream
                            .set_read_timeout(Some(Duration::from_secs(5)))
                            .unwrap();
                        let mut bytes = [0; 8192];
                        stream.set_nonblocking(false).unwrap();
                        let count = stream.read(&mut bytes).unwrap();
                        stream.write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                        return String::from_utf8_lossy(&bytes[..count]).into_owned();
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    Err(error) => panic!("test listener failed: {error}"),
                }
            }
            panic!("expected the genuine user delete to reach the server");
        });
        backend.local_entries.remove("new.txt");
        let deleted = sync_local_changes(
            &mut backend,
            &options,
            &BerryKeepClient::from_direct_base_url(&endpoint),
            &mut local_state,
            None,
            &scope,
            &mut index,
            &mut suppressed,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(deleted.deleted_remote_file_count, 1);
        assert!(server.join().unwrap().contains("new.txt"));
    }

    #[test]
    fn unrelated_snapshot_does_not_rearm_completed_remote_creation_after_local_delete() {
        let root = crate::test_support::test_root();
        let scope = PathScope::new(None);
        let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
        let mut snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::file("a.txt", "r1", "remote")],
        };
        let mut backend = RecordingBackend::default();
        let mut options = test_runtime_options();
        options.run_once = false;
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let mut index = RemoteTreeIndex::default();
        let mut suppressed = BTreeMap::new();
        apply_remote_snapshot_with_journal(
            &journal,
            &mut backend,
            &options,
            &client,
            &snapshot,
            None,
            None,
            None,
            None,
            None,
            &scope,
            &mut suppressed,
            &mut index,
            None,
            None,
        )
        .unwrap();
        backend.local_entries.remove("a.txt");
        snapshot.remote.push(sync_core::NamespaceEntry::file(
            "unrelated.txt",
            "r1",
            "remote",
        ));
        apply_remote_snapshot_with_journal(
            &journal,
            &mut backend,
            &options,
            &client,
            &snapshot,
            None,
            Some(&["unrelated.txt".into()]),
            None,
            None,
            None,
            &scope,
            &mut suppressed,
            &mut index,
            None,
            None,
        )
        .unwrap();
        assert!(
            !backend.local_entries.contains_key("a.txt"),
            "unchanged completed desired state cannot recreate a local deletion"
        );
    }

    #[test]
    fn ensuring_an_existing_directory_allows_offline_child_changes() {
        let root = crate::test_support::test_root();
        let scope = PathScope::new(None);
        let state =
            StartupStateStore::new_with_state_root(&root, &scope, "server", &root.join("state"));
        state
            .upsert_baseline_entry(
                "docs",
                &LocalEntryState {
                    kind: LocalEntryKind::Directory,
                    size_bytes: 0,
                    modified_unix_ms: 1,
                },
            )
            .unwrap();
        let mut backend = RecordingBackend::default();
        backend.local_entries.insert(
            "docs".into(),
            LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 99,
            },
        );
        backend.local_entries.insert(
            "docs/local.txt".into(),
            LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 99,
            },
        );
        let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::directory("docs")],
        };
        apply_remote_snapshot_with_journal(
            &journal,
            &mut backend,
            &test_runtime_options(),
            &BerryKeepClient::from_direct_base_url("http://127.0.0.1:1"),
            &snapshot,
            None,
            None,
            None,
            None,
            Some(&state),
            &scope,
            &mut BTreeMap::new(),
            &mut RemoteTreeIndex::default(),
            None,
            None,
        )
        .unwrap();
        assert!(backend.local_entries.contains_key("docs/local.txt"));
        assert_eq!(
            journal.status("folder-materialization").unwrap().conflicts,
            0
        );
    }

    #[test]
    fn deleting_many_directories_captures_each_tree_only_once_per_batch() {
        let root = crate::test_support::test_root();
        let scope = PathScope::new(None);
        let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
        let mut backend = RecordingBackend::default();
        let mut index = RemoteTreeIndex::default();
        let mut changed = Vec::new();
        for number in 0..20 {
            let path = format!("dir-{number:02}");
            changed.push(path.clone());
            index.directories.insert(path.clone());
            backend.local_entries.insert(
                path.clone(),
                LocalEntryState {
                    kind: LocalEntryKind::Directory,
                    size_bytes: 0,
                    modified_unix_ms: 1,
                },
            );
            backend.local_entries.insert(
                format!("{path}/a.txt"),
                LocalEntryState {
                    kind: LocalEntryKind::File,
                    size_bytes: 7,
                    modified_unix_ms: 1,
                },
            );
        }
        apply_remote_snapshot_with_journal(
            &journal,
            &mut backend,
            &test_runtime_options(),
            &BerryKeepClient::from_direct_base_url("http://127.0.0.1:1"),
            &SyncSnapshot::default(),
            None,
            Some(&changed),
            None,
            None,
            None,
            &scope,
            &mut BTreeMap::new(),
            &mut index,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            backend.scan_count, 2,
            "one capture for scheduling and one for execution, independent of directory count"
        );
        assert!(backend.local_entries.is_empty());
    }

    #[test]
    fn completed_resolution_history_does_not_suppress_future_startup_conflicts() {
        let root = crate::test_support::test_root();
        let journal = crate::sync_work::WorkStore::open(root.join("work.sqlite")).unwrap();
        let scope = "folder-materialization";
        let snapshot = SyncSnapshot {
            local: vec![],
            remote: vec![sync_core::NamespaceEntry::file("item", "r1", "remote")],
        };
        let plan = folder_materialization_plan(
            &snapshot,
            &PathScope::new(None),
            None,
            &RemoteTreeIndex::default(),
            &[],
        )
        .unwrap();
        journal.reconcile(scope, &plan).unwrap();
        let lease = journal
            .claim_next(scope, crate::sync_work::now_ms(), 120_000)
            .unwrap()
            .unwrap();
        journal
            .finish(
                &lease,
                crate::sync_work::WorkResult::Conflict("edited locally".into()),
                crate::sync_work::now_ms(),
            )
            .unwrap();
        let reviewed = journal.conflicts(scope).unwrap().remove(0);
        let mut authorized = reviewed.payload.clone();
        authorized["resolution"] =
            serde_json::to_value(crate::ConflictResolutionStrategy::KeepRemote).unwrap();
        assert!(
            journal
                .authorize_conflict(scope, &reviewed, &authorized)
                .unwrap()
        );
        let startup_choices = materialization::resolution_paths(&journal).unwrap();
        assert_eq!(startup_choices, BTreeSet::from(["item".into()]));
        let lease = journal
            .claim_next(scope, crate::sync_work::now_ms(), 120_000)
            .unwrap()
            .unwrap();
        journal
            .finish(
                &lease,
                crate::sync_work::WorkResult::Complete,
                crate::sync_work::now_ms(),
            )
            .unwrap();
        assert_eq!(
            journal.all_work(scope).unwrap().len(),
            1,
            "completed desired work retains its history"
        );
        assert!(
            materialization::resolution_paths(&journal)
                .unwrap()
                .is_empty(),
            "old choices cannot hide a new startup conflict"
        );
        assert!(
            startup_choices.contains("item"),
            "this startup retains its choice even when execution completes"
        );
    }

    #[test]
    fn queued_conflicts_use_explicit_existing_resolution_actions() {
        for strategy in [
            crate::ConflictResolutionStrategy::KeepRemote,
            crate::ConflictResolutionStrategy::KeepLocal,
        ] {
            let root = crate::test_support::test_root();
            let scope = PathScope::new(None);
            let state = StartupStateStore::new_with_state_root(
                &root,
                &scope,
                "http://127.0.0.1:1",
                &root.join("state"),
            );
            let local = LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 1,
            };
            state
                .upsert_baseline_entry_with_hash("a.txt", &local, Some("previous-synced"))
                .unwrap();
            let journal = materialization::open(&state).unwrap();
            let mut backend = RecordingBackend {
                allow_upload: true,
                ..RecordingBackend::default()
            };
            backend.local_entries.insert("a.txt".into(), local.clone());
            backend
                .fingerprints
                .insert("a.txt".into(), "edited-local".into());
            let mut options = test_runtime_options();
            options.run_once = false;
            let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
            let snapshot = SyncSnapshot {
                local: Vec::new(),
                remote: vec![sync_core::NamespaceEntry::file(
                    "a.txt",
                    "r1",
                    "fingerprint-a.txt",
                )],
            };
            let mut index = RemoteTreeIndex::default();
            let mut suppressed = BTreeMap::new();
            apply_remote_snapshot_with_journal(
                &journal,
                &mut backend,
                &options,
                &client,
                &snapshot,
                None,
                None,
                None,
                None,
                Some(&state),
                &scope,
                &mut suppressed,
                &mut index,
                None,
                None,
            )
            .unwrap();
            assert_eq!(
                state
                    .load_conflict("a.txt")
                    .unwrap()
                    .map(|conflict| conflict.reason),
                Some("queued_remote_materialization".into()),
                "queued conflicts must appear in the existing list/UI"
            );
            backend
                .local_entries
                .get_mut("a.txt")
                .unwrap()
                .modified_unix_ms = 2;
            materialization::drain_remote_work(
                &journal,
                &mut backend,
                &options,
                &client,
                None,
                Some(&state),
                &scope,
                &mut suppressed,
                &mut index,
                None,
                None,
            )
            .unwrap();
            assert_eq!(
                journal.status("folder-materialization").unwrap().conflicts,
                1,
                "editing a conflicted path is not permission to overwrite it"
            );
            assert!(backend.operations.is_empty());
            crate::resolve_conflict_action(
                &root,
                Some("http://127.0.0.1:1"),
                None,
                None,
                None,
                &scope,
                &state,
                "a.txt",
                strategy,
                false,
            )
            .unwrap();
            materialization::drain_remote_work(
                &journal,
                &mut backend,
                &options,
                &client,
                None,
                Some(&state),
                &scope,
                &mut suppressed,
                &mut index,
                None,
                None,
            )
            .unwrap();
            assert_eq!(
                journal.status("folder-materialization").unwrap().conflicts,
                0
            );
            assert_eq!(journal.status("folder-materialization").unwrap().pending, 0);
            assert!(state.load_conflict("a.txt").unwrap().is_none());
            if matches!(strategy, crate::ConflictResolutionStrategy::KeepRemote) {
                assert_eq!(
                    backend
                        .backups
                        .get("a.txt")
                        .map(|state| state.modified_unix_ms),
                    Some(2)
                );
            }
            match strategy {
                crate::ConflictResolutionStrategy::KeepRemote=>assert!(backend.operations.iter().any(|operation|matches!(operation,BackendOperation::DownloadFile{local_path,..} if local_path=="a.txt"))),
                crate::ConflictResolutionStrategy::KeepLocal=>assert_eq!(state.load_local_baseline_hashes().unwrap().get("a.txt").map(String::as_str),Some("edited-local")),
            }
        }
    }

    #[test]
    fn local_scans_retain_baselines_for_unresolved_remote_work() {
        for directory in [false, true] {
            let mut backend = RecordingBackend::default();
            let path = if directory { "docs" } else { "a.txt" };
            let baseline = LocalEntryState {
                kind: if directory {
                    LocalEntryKind::Directory
                } else {
                    LocalEntryKind::File
                },
                size_bytes: 7,
                modified_unix_ms: 1,
            };
            if !directory {
                backend.local_entries.insert(
                    path.into(),
                    LocalEntryState {
                        modified_unix_ms: 2,
                        ..baseline.clone()
                    },
                );
            }
            let mut state = LocalTreeState::from([(path.into(), baseline.clone())]);
            let mut index = RemoteTreeIndex::default();
            if directory {
                index.directories.insert(path.into());
            } else {
                index.files.insert(path.into());
            }
            let blocked = BTreeSet::from([if directory {
                "docs/incoming.txt".into()
            } else {
                path.into()
            }]);
            let result = sync_local_changes(
                &mut backend,
                &test_runtime_options(),
                &BerryKeepClient::from_direct_base_url("http://127.0.0.1:1"),
                &mut state,
                None,
                &PathScope::new(None),
                &mut index,
                &mut BTreeMap::new(),
                None,
                None,
                None,
                None,
                Some(&blocked),
            )
            .unwrap();
            assert_eq!(result.changed_path_count, 0);
            assert_eq!(state.get(path), Some(&baseline));
            assert!(backend.operations.is_empty());
        }
    }

    #[test]
    fn apply_remote_snapshot_updates_local_state_for_downloaded_file_parents() {
        let mut backend = RecordingBackend::default();
        let options = test_runtime_options();
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::file(
                "nested/child.txt",
                "v1",
                "remote-hash",
            )],
        };
        let changed_paths = vec!["nested/child.txt".to_string()];
        let scope = PathScope::new(None);
        let mut local_state = LocalTreeState::new();
        let mut suppressed_uploads = BTreeMap::new();
        let mut remote_index = RemoteTreeIndex::default();

        let outcome = apply_remote_snapshot(
            &mut backend,
            &options,
            &client,
            &snapshot,
            Some(&mut local_state),
            Some(&changed_paths),
            None,
            None,
            None,
            &scope,
            &mut suppressed_uploads,
            &mut remote_index,
            None,
            None,
        )
        .expect("remote download should succeed");

        assert_eq!(outcome.downloaded_file_count, 1);
        assert_eq!(
            local_state.get("nested"),
            Some(&LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 0,
            })
        );
        assert_eq!(
            local_state.get("nested/child.txt"),
            Some(&LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 0,
            })
        );
        assert_eq!(
            suppressed_uploads.get("nested/child.txt"),
            local_state.get("nested/child.txt")
        );
        assert!(remote_index.directories.is_empty());
        assert_eq!(
            remote_index.files,
            BTreeSet::from(["nested/child.txt".to_string()])
        );
    }

    #[test]
    fn apply_remote_snapshot_replaces_directory_subtree_with_file_in_local_state() {
        let mut backend = RecordingBackend::default();
        backend.local_entries.insert(
            "switch".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 0,
            },
        );
        backend.local_entries.insert(
            "switch/old.txt".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 5,
                modified_unix_ms: 9,
            },
        );
        let options = test_runtime_options();
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::file(
                "switch",
                "v2",
                "remote-hash",
            )],
        };
        let changed_paths = vec!["switch".to_string()];
        let scope = PathScope::new(None);
        let mut local_state = backend.local_entries.clone();
        let mut suppressed_uploads = BTreeMap::new();
        let mut remote_index = RemoteTreeIndex::default();
        remote_index.directories.insert("switch".to_string());

        let outcome = apply_remote_snapshot(
            &mut backend,
            &options,
            &client,
            &snapshot,
            Some(&mut local_state),
            Some(&changed_paths),
            None,
            None,
            None,
            &scope,
            &mut suppressed_uploads,
            &mut remote_index,
            None,
            None,
        )
        .expect("directory-to-file transition should succeed");

        assert_eq!(outcome.downloaded_file_count, 1);
        assert_eq!(
            local_state.get("switch"),
            Some(&LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 0,
            })
        );
        assert!(!local_state.contains_key("switch/old.txt"));
        assert_eq!(
            backend.operations,
            vec![BackendOperation::DownloadFile {
                local_path: "switch".to_string(),
                remote_key: "switch".to_string(),
            }]
        );
        assert_eq!(remote_index.files, BTreeSet::from(["switch".to_string()]));
        assert!(remote_index.directories.is_empty());
    }

    #[test]
    fn apply_remote_snapshot_removes_deleted_paths_from_local_state_without_rescan() {
        let mut backend = RecordingBackend::default();
        backend.local_entries.insert(
            "nested".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 0,
            },
        );
        backend.local_entries.insert(
            "nested/child.txt".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 11,
            },
        );
        let options = test_runtime_options();
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: Vec::new(),
        };
        let changed_paths = vec!["nested/child.txt".to_string()];
        let scope = PathScope::new(None);
        let mut local_state = backend.local_entries.clone();
        let mut suppressed_uploads = BTreeMap::new();
        let mut remote_index = RemoteTreeIndex::default();
        remote_index.files.insert("nested/child.txt".to_string());

        let outcome = apply_remote_snapshot(
            &mut backend,
            &options,
            &client,
            &snapshot,
            Some(&mut local_state),
            Some(&changed_paths),
            None,
            None,
            None,
            &scope,
            &mut suppressed_uploads,
            &mut remote_index,
            None,
            None,
        )
        .expect("remote delete should succeed");

        assert_eq!(outcome.removed_local_path_count, 1);
        assert_eq!(
            backend.operations,
            vec![BackendOperation::RemoveLocalPath(
                "nested/child.txt".to_string()
            )]
        );
        assert_eq!(
            backend.local_entries.get("nested"),
            Some(&LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 17,
            })
        );
        assert!(!backend.local_entries.contains_key("nested/child.txt"));
        assert_eq!(
            local_state.get("nested"),
            Some(&LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 17,
            })
        );
        assert!(!local_state.contains_key("nested/child.txt"));
        assert!(remote_index.directories.is_empty());
        assert!(remote_index.files.is_empty());
    }
    #[test]
    fn apply_remote_snapshot_skips_recreating_known_directory_after_local_delete() {
        let mut backend = RecordingBackend::default();
        let options = test_runtime_options();
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::directory(
                "empty-lifecycle/marker-only",
            )],
        };
        let changed_paths = vec!["empty-lifecycle/marker-only".to_string()];
        let scope = PathScope::new(None);
        let mut local_state = LocalTreeState::from([(
            "empty-lifecycle/marker-only".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 3,
            },
        )]);
        let mut suppressed_uploads = BTreeMap::new();
        let mut remote_index = RemoteTreeIndex::default();
        remote_index
            .directories
            .insert("empty-lifecycle/marker-only".to_string());

        let outcome = apply_remote_snapshot(
            &mut backend,
            &options,
            &client,
            &snapshot,
            Some(&mut local_state),
            Some(&changed_paths),
            None,
            None,
            None,
            &scope,
            &mut suppressed_uploads,
            &mut remote_index,
            None,
            None,
        )
        .expect("stale directory echo should be skipped");

        assert_eq!(outcome.changed_path_count, 0);
        assert!(backend.operations.is_empty());
        assert!(
            !backend
                .local_entries
                .contains_key("empty-lifecycle/marker-only")
        );
        assert!(local_state.contains_key("empty-lifecycle/marker-only"));
        assert_eq!(
            remote_index.directories,
            BTreeSet::from(["empty-lifecycle/marker-only".to_string()])
        );
    }

    #[test]
    fn apply_remote_snapshot_skips_recreating_directory_before_remote_index_catches_up() {
        let mut backend = RecordingBackend::default();
        let options = test_runtime_options();
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::directory(
                "empty-lifecycle/marker-only",
            )],
        };
        let changed_paths = vec!["empty-lifecycle/marker-only".to_string()];
        let scope = PathScope::new(None);
        let mut local_state = LocalTreeState::from([(
            "empty-lifecycle/marker-only".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 3,
            },
        )]);
        let mut suppressed_uploads = BTreeMap::new();
        let mut remote_index = RemoteTreeIndex::default();

        let outcome = apply_remote_snapshot(
            &mut backend,
            &options,
            &client,
            &snapshot,
            Some(&mut local_state),
            Some(&changed_paths),
            None,
            None,
            None,
            &scope,
            &mut suppressed_uploads,
            &mut remote_index,
            None,
            None,
        )
        .expect("stale directory echo should be skipped even before remote index catches up");

        assert_eq!(outcome.changed_path_count, 0);
        assert!(backend.operations.is_empty());
        assert!(
            !backend
                .local_entries
                .contains_key("empty-lifecycle/marker-only")
        );
        assert!(local_state.contains_key("empty-lifecycle/marker-only"));
        assert_eq!(
            remote_index.directories,
            BTreeSet::from(["empty-lifecycle/marker-only".to_string()])
        );
    }

    #[test]
    fn apply_remote_snapshot_skips_recreating_known_file_after_local_type_flip() {
        let mut backend = RecordingBackend::default();
        backend.local_entries.insert(
            "flip".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 9,
            },
        );
        backend.local_entries.insert(
            "flip/child.txt".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 9,
            },
        );
        let options = test_runtime_options();
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::file("flip", "v1", "remote-hash")],
        };
        let changed_paths = vec!["flip".to_string()];
        let scope = PathScope::new(None);
        let mut local_state = LocalTreeState::from([(
            "flip".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 1,
            },
        )]);
        let mut suppressed_uploads = BTreeMap::new();
        let mut remote_index = RemoteTreeIndex::default();
        remote_index.files.insert("flip".to_string());

        let outcome = apply_remote_snapshot(
            &mut backend,
            &options,
            &client,
            &snapshot,
            Some(&mut local_state),
            Some(&changed_paths),
            None,
            None,
            None,
            &scope,
            &mut suppressed_uploads,
            &mut remote_index,
            None,
            None,
        )
        .expect("stale file echo should be skipped");

        assert_eq!(outcome.changed_path_count, 0);
        assert!(backend.operations.is_empty());
        assert_eq!(
            backend.local_entries.get("flip"),
            Some(&LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 9,
            })
        );
        assert!(backend.local_entries.contains_key("flip/child.txt"));
        assert_eq!(
            local_state.get("flip"),
            Some(&LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 1,
            })
        );
        assert_eq!(remote_index.files, BTreeSet::from(["flip".to_string()]));
    }

    #[test]
    fn apply_remote_snapshot_skips_recreating_file_before_remote_index_catches_up() {
        let mut backend = RecordingBackend::default();
        backend.local_entries.insert(
            "flip".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 9,
            },
        );
        backend.local_entries.insert(
            "flip/child.txt".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 9,
            },
        );
        let options = test_runtime_options();
        let client = BerryKeepClient::from_direct_base_url("http://127.0.0.1:1");
        let snapshot = SyncSnapshot {
            local: Vec::new(),
            remote: vec![sync_core::NamespaceEntry::file("flip", "v1", "remote-hash")],
        };
        let changed_paths = vec!["flip".to_string()];
        let scope = PathScope::new(None);
        let mut local_state = LocalTreeState::from([(
            "flip".to_string(),
            LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 1,
            },
        )]);
        let mut suppressed_uploads = BTreeMap::new();
        let mut remote_index = RemoteTreeIndex::default();

        let outcome = apply_remote_snapshot(
            &mut backend,
            &options,
            &client,
            &snapshot,
            Some(&mut local_state),
            Some(&changed_paths),
            None,
            None,
            None,
            &scope,
            &mut suppressed_uploads,
            &mut remote_index,
            None,
            None,
        )
        .expect("stale file echo should be skipped even before remote index catches up");

        assert_eq!(outcome.changed_path_count, 0);
        assert!(backend.operations.is_empty());
        assert_eq!(
            backend.local_entries.get("flip"),
            Some(&LocalEntryState {
                kind: LocalEntryKind::Directory,
                size_bytes: 0,
                modified_unix_ms: 9,
            })
        );
        assert!(backend.local_entries.contains_key("flip/child.txt"));
        assert_eq!(
            local_state.get("flip"),
            Some(&LocalEntryState {
                kind: LocalEntryKind::File,
                size_bytes: 7,
                modified_unix_ms: 1,
            })
        );
        assert_eq!(remote_index.files, BTreeSet::from(["flip".to_string()]));
    }
}
