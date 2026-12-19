use crate::adapter::{CfapiAction, CfapiActionPlan};
use crate::auth::is_internal_client_identity_relative_path;
use crate::cfapi::{
    cf_ensure_placeholder_identity, cf_get_placeholder_standard_info,
    cf_get_placeholder_standard_info_with_identity, cf_report_provider_progress2, cf_set_in_sync,
    cf_set_not_in_sync, describe_path_state, open_sync_path, path_placeholder_state,
};
use crate::cfapi_safe_wrap::{
    CancelFetchDataCallbackParams, CloseCompletionCallbackParams, ExecuteTransferDataFailureInfo,
    FetchDataCallbackParams, FetchWorkerPool, NotifyDehydrateCallbackParams,
    NotifyDehydrateCompletionCallbackParams, callback_file_identity, callback_process_log_info,
    callback_target_session_id, connect_sync_root as cf_connect_sync_root,
    create_placeholders as cf_create_placeholders, disconnect_sync_root as cf_disconnect_sync_root,
    empty_fs_metadata, execute_ack_dehydrate as cf_execute_ack_dehydrate,
    execute_transfer_data_chunk as cf_execute_transfer_data_chunk,
    execute_transfer_data_failure as cf_execute_transfer_data_failure,
    fetch_worker_max_concurrency_from_env, string_from_pcwstr,
    unregister_sync_root as cf_unregister_sync_root,
};
use crate::close_upload::{
    UploadConcurrencyGate, UploadDebounceState, UploadWorkerContext,
    close_upload_max_concurrency_from_env, schedule_debounced_close_upload,
};
use crate::connection_config::is_internal_connection_bootstrap_relative_path;
use crate::helpers::{
    PlaceholderFileIdentity, decode_path_from_file_identity, decode_placeholder_file_identity,
    normalize_path, path_to_relative, unix_seconds_to_windows_file_time, utf16_path, utf16_string,
};
use crate::hydration_control::{
    clear_active_hydration, clear_hydration_cancel_request, has_hydration_cancel_request,
    mark_active_hydration,
};
use crate::placeholder_metadata::{
    RemotePlaceholderState, initialize_new_remote_placeholder_state,
    local_placeholder_paths_by_object_id, refresh_remote_conflict_identity,
    refresh_remote_placeholder_state,
};
use crate::snapshot_cache::is_internal_remote_snapshot_relative_path;
use crate::sync_root_identity::{
    SyncRootIdentity, load_registered_sync_root_context, normalize_prefix,
};
use anyhow::{Context, Result, anyhow};
use client_sdk::RequestedRange;
use common::range_chunk_cache::RANGE_CHUNK_CACHE_CHUNK_SIZE_BYTES;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ffi::c_void;
use std::io::Write;
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use sync_core::NamespaceMediaMetadata;
use walkdir::WalkDir;
use widestring::U16String;
use wincs::{HydrationPolicy, HydrationType, PopulationType, Registration, SyncRootId};
use windows_sys::Win32::Foundation::{
    ERROR_CLOUD_FILE_NOT_UNDER_SYNC_ROOT, ERROR_FILE_NOT_FOUND, ERROR_INVALID_FUNCTION,
    ERROR_PATH_NOT_FOUND, NTSTATUS, STATUS_CLOUD_FILE_NOT_IN_SYNC,
    STATUS_CLOUD_FILE_NOT_UNDER_SYNC_ROOT, STATUS_CLOUD_FILE_PINNED,
    STATUS_CLOUD_FILE_REQUEST_CANCELED, STATUS_CLOUD_FILE_UNSUCCESSFUL, STATUS_SUCCESS,
};
use windows_sys::Win32::Storage::CloudFilters::*;
use windows_sys::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_NORMAL, FILE_BASIC_INFO};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncRootRegistration {
    pub sync_root_id: String,
    pub display_name: String,
    pub root_path: PathBuf,
    pub cluster_id: uuid::Uuid,
    pub prefix: String,
}

impl SyncRootRegistration {
    pub fn new(
        sync_root_id: impl Into<String>,
        display_name: impl Into<String>,
        root_path: impl Into<PathBuf>,
        cluster_id: uuid::Uuid,
        prefix: Option<&str>,
    ) -> Self {
        Self {
            sync_root_id: sync_root_id.into(),
            display_name: display_name.into(),
            root_path: root_path.into(),
            cluster_id,
            prefix: normalize_prefix(prefix),
        }
    }
}

pub trait Hydrator: Send + Sync + 'static {
    fn hydrate(&self, path: &str, remote_version: &str) -> Result<Vec<u8>>;

    fn hydrate_range_to_writer(
        &self,
        request: HydrationRequest<'_>,
        writer: &mut dyn Write,
        on_progress: &mut dyn FnMut(HydrationProgress),
        should_cancel: &dyn Fn() -> bool,
    ) -> Result<HydrationResult> {
        if should_cancel() {
            return Err(anyhow!("hydration canceled for {}", request.path));
        }

        let payload = self.hydrate(request.path, request.remote_version)?;
        let range_start = request.transfer_range.offset.min(payload.len() as u64);
        let range_end_exclusive = range_start
            .saturating_add(request.transfer_range.length)
            .min(payload.len() as u64);
        let range_length = range_end_exclusive.saturating_sub(range_start);

        on_progress(HydrationProgress {
            object_size_bytes: payload.len() as u64,
            range: RequestedRange {
                offset: range_start,
                length: range_length,
            },
            bytes_transferred: 0,
        });

        let slice = &payload[range_start as usize..range_end_exclusive as usize];
        writer
            .write_all(slice)
            .map_err(|err| anyhow!("failed to write hydrated bytes for {}: {err}", request.path))?;
        writer
            .flush()
            .map_err(|err| anyhow!("failed to flush hydrated bytes for {}: {err}", request.path))?;

        on_progress(HydrationProgress {
            object_size_bytes: payload.len() as u64,
            range: RequestedRange {
                offset: range_start,
                length: range_length,
            },
            bytes_transferred: slice.len() as u64,
        });

        Ok(HydrationResult {
            object_size_bytes: payload.len() as u64,
            range: RequestedRange {
                offset: range_start,
                length: range_length,
            },
            bytes_transferred: slice.len() as u64,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HydrationRequest<'a> {
    pub path: &'a str,
    pub remote_version: &'a str,
    pub required_range: RequestedRange,
    pub transfer_range: RequestedRange,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HydrationProgress {
    pub object_size_bytes: u64,
    pub range: RequestedRange,
    pub bytes_transferred: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HydrationResult {
    pub object_size_bytes: u64,
    pub range: RequestedRange,
    pub bytes_transferred: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UploadReceipt {
    pub object_id: Option<String>,
    pub remote_version: Option<String>,
    pub in_sync_content_fingerprint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRenameReceipt {
    pub object_id: String,
    pub remote_version: String,
}

pub trait Uploader: Send + Sync + 'static {
    fn upload_reader(
        &self,
        path: &str,
        reader: &mut dyn std::io::Read,
        length: u64,
    ) -> Result<UploadReceipt>;

    fn upload_reader_for_object(
        &self,
        path: &str,
        object_id: Option<&str>,
        expected_revision: Option<&str>,
        reader: &mut dyn std::io::Read,
        length: u64,
    ) -> Result<UploadReceipt> {
        if object_id.is_some() || expected_revision.is_some() {
            anyhow::bail!("uploader does not support object-identity guarded uploads for {path}");
        }
        self.upload_reader(path, reader, length)
    }

    fn rename_object(
        &self,
        _object_id: &str,
        _expected_revision: &str,
        _to_path: &str,
    ) -> Result<ObjectRenameReceipt> {
        anyhow::bail!("uploader does not support object-id rename")
    }

    fn delete_object(&self, object_id: &str, _expected_revision: &str) -> Result<()> {
        anyhow::bail!("uploader does not support object-id deletion for {object_id}")
    }
}

pub(crate) fn is_remote_mutation_conflict(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|cause| cause.is::<client_sdk::ObjectMutationConflict>())
}

#[cfg(test)]
#[derive(Debug, Default, Clone)]
pub struct DemoHydrator;

#[cfg(test)]
impl Hydrator for DemoHydrator {
    fn hydrate(&self, path: &str, remote_version: &str) -> Result<Vec<u8>> {
        Ok(
            format!("berrykeep cfapi hydration: path={path} version={remote_version}\n")
                .into_bytes(),
        )
    }
}

#[cfg(test)]
#[derive(Debug, Default, Clone)]
pub struct DemoUploader;

#[cfg(test)]
impl Uploader for DemoUploader {
    fn upload_reader(
        &self,
        path: &str,
        reader: &mut dyn std::io::Read,
        length: u64,
    ) -> Result<UploadReceipt> {
        // Read from the provided reader in chunks to avoid a single large allocation
        let mut read_bytes = 0usize;
        let mut buffer = [0u8; 8192];
        while read_bytes < length as usize {
            let to_read = std::cmp::min(buffer.len(), length as usize - read_bytes);
            let n = reader.read(&mut buffer[..to_read]).unwrap_or(0);
            if n == 0 {
                break;
            }
            read_bytes += n;
        }

        tracing::info!("demo upload: path={} bytes={}", path, read_bytes);
        Ok(UploadReceipt {
            object_id: None,
            remote_version: Some("demo-upload".to_string()),
            in_sync_content_fingerprint: None,
        })
    }

    fn delete_object(&self, object_id: &str, expected_revision: &str) -> Result<()> {
        tracing::info!("demo delete: object_id={object_id} expected_revision={expected_revision}");
        Ok(())
    }

    fn rename_object(
        &self,
        object_id: &str,
        expected_revision: &str,
        to_path: &str,
    ) -> Result<ObjectRenameReceipt> {
        tracing::info!(
            "demo rename: object_id={object_id} expected_revision={expected_revision} to_path={to_path}"
        );
        Ok(ObjectRenameReceipt {
            object_id: object_id.to_string(),
            remote_version: format!("demo-rename-{expected_revision}"),
        })
    }
}

#[derive(Debug, Default)]
pub struct CfapiRuntime {
    remote_versions_by_path: Mutex<BTreeMap<String, String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DesiredSyncState {
    InSync,
    NotInSync,
}

fn placeholder_info_matches_desired_sync_state(
    info: &CF_PLACEHOLDER_STANDARD_INFO,
    desired_state: DesiredSyncState,
) -> bool {
    match desired_state {
        DesiredSyncState::InSync => {
            info.InSyncState == CF_IN_SYNC_STATE_IN_SYNC && info.ModifiedDataSize == 0
        }
        DesiredSyncState::NotInSync => info.InSyncState == CF_IN_SYNC_STATE_NOT_IN_SYNC,
    }
}

fn path_matches_desired_sync_state(path: &Path, desired_state: DesiredSyncState) -> bool {
    let file = match open_sync_path(path, false) {
        Ok(file) => file,
        Err(_) => return false,
    };
    let info = match cf_get_placeholder_standard_info(&file) {
        Ok(info) => info,
        Err(_) => return false,
    };

    placeholder_info_matches_desired_sync_state(&info, desired_state)
}

fn path_is_cold_in_sync_placeholder(path: &Path) -> bool {
    let placeholder_state = path_placeholder_state(path).unwrap_or(CF_PLACEHOLDER_STATE_NO_STATES);
    if (placeholder_state & CF_PLACEHOLDER_STATE_PARTIAL) == 0 {
        return false;
    }

    let file = match open_sync_path(path, false) {
        Ok(file) => file,
        Err(_) => return false,
    };
    let info = match cf_get_placeholder_standard_info(&file) {
        Ok(info) => info,
        Err(_) => return false,
    };

    info.InSyncState == CF_IN_SYNC_STATE_IN_SYNC
        && info.ModifiedDataSize == 0
        && info.OnDiskDataSize == 0
}

fn path_hydrated_frontier(path: &Path) -> Option<u64> {
    let file = open_sync_path(path, false).ok()?;
    let info = cf_get_placeholder_standard_info(&file).ok()?;
    Some(info.OnDiskDataSize.max(info.ValidatedDataSize).max(0) as u64)
}

const MAX_OPTIONAL_FETCH_TRANSFER_LENGTH_BYTES: u64 = RANGE_CHUNK_CACHE_CHUNK_SIZE_BYTES as u64 * 2;

fn requested_range_end(range: RequestedRange) -> u64 {
    range.offset.saturating_add(range.length)
}

fn select_fetch_data_transfer_range(
    required_range: RequestedRange,
    optional_range: RequestedRange,
    fetch_flags: i32,
) -> RequestedRange {
    if required_range.length == 0
        || (fetch_flags & CF_CALLBACK_FETCH_DATA_FLAG_EXPLICIT_HYDRATION) != 0
        || optional_range.length == 0
        || optional_range.length <= required_range.length
        || optional_range.length > MAX_OPTIONAL_FETCH_TRANSFER_LENGTH_BYTES
    {
        return required_range;
    }

    let required_end = requested_range_end(required_range);
    let optional_end = requested_range_end(optional_range);
    if optional_range.offset > required_range.offset || optional_end < required_end {
        return required_range;
    }

    optional_range
}

fn path_placeholder_identity_missing(path: &Path) -> bool {
    let file = match open_sync_path(path, false) {
        Ok(file) => file,
        Err(_) => return false,
    };
    match cf_get_placeholder_standard_info_with_identity(&file) {
        Ok(info) => info.file_identity().is_empty(),
        Err(_) => false,
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SyncStateReconcileStats {
    pub marked_in_sync: usize,
    pub marked_not_in_sync: usize,
    pub marked_directories_in_sync: usize,
    pub marked_directories_not_in_sync: usize,
    pub skipped_missing: usize,
    pub skipped_non_placeholder: usize,
    pub failed: usize,
}

impl CfapiRuntime {
    pub fn from_action_plan(plan: &CfapiActionPlan) -> Self {
        let mut remote_versions_by_path = BTreeMap::new();

        for action in &plan.actions {
            match action {
                CfapiAction::EnsurePlaceholder {
                    path,
                    remote_version,
                    ..
                }
                | CfapiAction::HydrateOnDemand {
                    path,
                    remote_version,
                    ..
                } => {
                    remote_versions_by_path.insert(normalize_path(path), remote_version.clone());
                }
                CfapiAction::EnsureDirectory { .. }
                | CfapiAction::QueueUploadOnClose { .. }
                | CfapiAction::MarkConflict { .. } => {}
            }
        }

        Self {
            remote_versions_by_path: Mutex::new(remote_versions_by_path),
        }
    }

    pub fn known_paths(&self) -> Vec<String> {
        self.remote_versions_by_path
            .lock()
            .expect("remote version map lock poisoned")
            .keys()
            .cloned()
            .collect()
    }

    pub fn handle_fetch_data(
        &self,
        relative_path: &str,
        hydrator: &dyn Hydrator,
    ) -> Result<Vec<u8>> {
        tracing::info!("handle_fetch_data: requested path={relative_path}");
        let normalized = normalize_path(relative_path);
        let remote_version = self.resolve_remote_version(&normalized)?;

        hydrator.hydrate(&normalized, &remote_version)
    }

    pub fn resolve_remote_version(&self, relative_path: &str) -> Result<String> {
        let normalized = normalize_path(relative_path);
        self.remote_versions_by_path
            .lock()
            .expect("remote version map lock poisoned")
            .get(&normalized)
            .cloned()
            .ok_or_else(|| anyhow!("unknown placeholder path: {relative_path}"))
    }

    pub fn set_remote_version(&self, relative_path: &str, remote_version: impl Into<String>) {
        self.remote_versions_by_path
            .lock()
            .expect("remote version map lock poisoned")
            .insert(normalize_path(relative_path), remote_version.into());
    }

    pub fn sync_from_action_plan(&self, plan: &CfapiActionPlan) -> usize {
        let mut next_remote_versions = BTreeMap::new();
        for action in &plan.actions {
            match action {
                CfapiAction::EnsurePlaceholder {
                    path,
                    remote_version,
                    ..
                }
                | CfapiAction::HydrateOnDemand {
                    path,
                    remote_version,
                    ..
                } => {
                    next_remote_versions.insert(normalize_path(path), remote_version.clone());
                }
                CfapiAction::EnsureDirectory { .. }
                | CfapiAction::QueueUploadOnClose { .. }
                | CfapiAction::MarkConflict { .. } => {}
            }
        }
        let mut remote_versions = self
            .remote_versions_by_path
            .lock()
            .expect("remote version map lock poisoned");
        let changed = remote_versions
            .iter()
            .any(|(path, version)| next_remote_versions.get(path) != Some(version))
            || next_remote_versions
                .iter()
                .any(|(path, version)| remote_versions.get(path) != Some(version));
        *remote_versions = next_remote_versions;
        usize::from(changed)
    }
}

// `normalize_path` now lives in `helpers.rs`.

pub fn create_placeholder(
    sync_root: &std::path::Path,
    rel_path: &str,
    provider_instance_id: uuid::Uuid,
) -> anyhow::Result<()> {
    use windows_sys::Win32::Storage::CloudFilters::*;
    let relative_name = rel_path.replace('/', "\\");
    let wide: Vec<u16> = relative_name.encode_utf16().chain(Some(0)).collect();
    let mut identity = PlaceholderFileIdentity::new(rel_path);
    identity.provider_instance_id = Some(provider_instance_id);
    let encoded_identity = identity.encoded();
    let mut create_info = CF_PLACEHOLDER_CREATE_INFO {
        RelativeFileName: wide.as_ptr(),
        Flags: CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC,
        FileIdentity: encoded_identity.as_ptr().cast::<c_void>(),
        FileIdentityLength: encoded_identity.len() as u32,
        FsMetadata: empty_fs_metadata(),
        Result: 0,
        CreateUsn: 0,
    };
    let sync_root_utf16 = sync_root
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect::<Vec<u16>>();
    cf_create_placeholders(
        &sync_root_utf16,
        std::slice::from_mut(&mut create_info),
        CF_CREATE_FLAG_STOP_ON_ERROR,
        None,
        "CfCreatePlaceholders (monitor)",
    )
}

pub struct SyncRootConnection {
    connection_key: CF_CONNECTION_KEY,
    _callback_table: Box<[CF_CALLBACK_REGISTRATION]>,
    _callback_context: Arc<CallbackContext>,
}

impl Drop for SyncRootConnection {
    fn drop(&mut self) {
        // FETCH_DATA work continues after the callback has returned. Drain it
        // while the CFAPI connection keys remain valid, then disconnect.
        self._callback_context.fetch_worker_pool.shutdown();
        cf_disconnect_sync_root(self.connection_key);
        tracing::info!(
            "dropped CFAPI connection with key {}, disconnected from sync root",
            self.connection_key
        )
    }
}

pub(crate) struct CallbackContext {
    sync_root: PathBuf,
    runtime: Arc<CfapiRuntime>,
    hydrator: Box<dyn Hydrator>,
    hydrated_once_paths: Mutex<HashSet<String>>,
    paths_by_file_id: Mutex<HashMap<i64, String>>,
    fetch_cancellations: Mutex<HashMap<FetchCallbackIdentity, Arc<AtomicBool>>>,
    active_hydration_counts: Mutex<HashMap<String, usize>>,
    fetch_execution_gate: Arc<FetchExecutionGate>,
    pub(crate) fetch_worker_pool: Arc<FetchWorkerPool>,
    upload_worker: Arc<UploadWorkerContext>,
    upload_debounce: Arc<UploadDebounceState>,
}

impl CallbackContext {
    /// Register cancellation before a fetch enters the worker queue. A
    /// CANCEL_FETCH_DATA callback can arrive before a worker begins the
    /// transfer, so registration inside the worker would lose that signal.
    pub(crate) fn register_fetch_cancellation(
        &self,
        callback_info: &CF_CALLBACK_INFO,
        fetch_data: FetchDataCallbackParams,
    ) -> Arc<AtomicBool> {
        let identity = fetch_callback_identity(
            callback_info,
            fetch_data.required_file_offset.max(0) as u64,
            fetch_data.required_length.max(0) as u64,
        );
        self.fetch_cancellations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(identity)
            .or_insert_with(|| Arc::new(AtomicBool::new(false)))
            .clone()
    }

    pub(crate) fn unregister_fetch_cancellation(
        &self,
        callback_info: &CF_CALLBACK_INFO,
        fetch_data: FetchDataCallbackParams,
    ) {
        let identity = fetch_callback_identity(
            callback_info,
            fetch_data.required_file_offset.max(0) as u64,
            fetch_data.required_length.max(0) as u64,
        );
        self.fetch_cancellations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&identity);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct FetchCallbackIdentity {
    request_identity: i64,
    range_start: u64,
    range_length: u64,
}

const FETCH_OUT_OF_ORDER_GRACE: Duration = Duration::from_millis(20);

#[derive(Default)]
struct FetchExecutionGate {
    schedulers_by_file_id: Mutex<HashMap<i64, Arc<FetchExecutionScheduler>>>,
}

impl FetchExecutionGate {
    fn scheduler_for_file_id(&self, file_id: i64) -> Arc<FetchExecutionScheduler> {
        let mut schedulers = self
            .schedulers_by_file_id
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        schedulers
            .entry(file_id)
            .or_insert_with(|| Arc::new(FetchExecutionScheduler::default()))
            .clone()
    }

    fn acquire_for_file_range<F>(
        self: &Arc<Self>,
        file_id: i64,
        range_start: u64,
        frontier_provider: F,
    ) -> FetchExecutionPermit
    where
        F: Fn() -> Option<u64>,
    {
        self.scheduler_for_file_id(file_id).acquire(
            self.clone(),
            file_id,
            range_start,
            frontier_provider,
        )
    }
}

#[derive(Default)]
struct FetchExecutionScheduler {
    state: Mutex<FetchExecutionSchedulerState>,
    wake: Condvar,
}

#[derive(Default)]
struct FetchExecutionSchedulerState {
    next_ticket: u64,
    active_ticket: Option<u64>,
    pending: BTreeMap<u64, PendingFetchExecution>,
}

#[derive(Debug, Clone, Copy)]
struct PendingFetchExecution {
    range_start: u64,
    registered_at: Instant,
}

struct FetchExecutionPermit {
    gate: Arc<FetchExecutionGate>,
    file_id: i64,
    ticket: u64,
}

struct ActiveHydrationMarkerGuard<'a> {
    context: &'a CallbackContext,
    relative_path: String,
    active: bool,
}

struct FetchCancellationGuard<'a> {
    context: &'a CallbackContext,
    identity: FetchCallbackIdentity,
}

impl Drop for FetchCancellationGuard<'_> {
    fn drop(&mut self) {
        self.context
            .fetch_cancellations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.identity);
    }
}

impl<'a> ActiveHydrationMarkerGuard<'a> {
    fn begin(context: &'a CallbackContext, relative_path: &str) -> Self {
        let normalized_relative_path = normalize_path(relative_path);
        let first_for_path = context
            .active_hydration_counts
            .lock()
            .map(|mut counts| {
                let count = counts.entry(normalized_relative_path.clone()).or_insert(0);
                let first = *count == 0;
                *count += 1;
                first
            })
            .unwrap_or(false);

        if first_for_path {
            if let Err(err) =
                clear_hydration_cancel_request(&context.sync_root, &normalized_relative_path)
            {
                tracing::info!(
                    "cfapi hydration-control: failed to clear stale cancel marker for {}: {err:#}",
                    normalized_relative_path
                );
            }
            if let Err(err) = mark_active_hydration(&context.sync_root, &normalized_relative_path) {
                tracing::info!(
                    "cfapi hydration-control: failed to mark active hydration for {}: {err:#}",
                    normalized_relative_path
                );
            }
        }

        Self {
            context,
            relative_path: normalized_relative_path,
            active: true,
        }
    }
}

impl Drop for ActiveHydrationMarkerGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }

        let last_for_path = self
            .context
            .active_hydration_counts
            .lock()
            .map(|mut counts| {
                let Some(count) = counts.get_mut(&self.relative_path) else {
                    return false;
                };
                if *count > 1 {
                    *count -= 1;
                    return false;
                }
                counts.remove(&self.relative_path);
                true
            })
            .unwrap_or(true);

        if !last_for_path {
            return;
        }

        if let Err(err) = clear_active_hydration(&self.context.sync_root, &self.relative_path) {
            tracing::info!(
                "cfapi hydration-control: failed to clear active marker for {}: {err:#}",
                self.relative_path
            );
        }
        if let Err(err) =
            clear_hydration_cancel_request(&self.context.sync_root, &self.relative_path)
        {
            tracing::info!(
                "cfapi hydration-control: failed to clear cancel marker for {}: {err:#}",
                self.relative_path
            );
        }
    }
}

impl Drop for FetchExecutionPermit {
    fn drop(&mut self) {
        // Step 1: clone the scheduler Arc without holding the gate lock long
        let scheduler = {
            let schedulers = self
                .gate
                .schedulers_by_file_id
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            schedulers.get(&self.file_id).cloned()
        };
        let Some(scheduler) = scheduler else {
            return;
        };

        // Step 2: release the ticket (locks scheduler state, not gate map)
        scheduler.release(self.ticket);
        drop(scheduler); // drop our clone before the strong_count check

        // Step 3: prune if idle — holding gate lock prevents new scheduler_for_file_id clones
        let mut schedulers = self
            .gate
            .schedulers_by_file_id
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(s) = schedulers.get(&self.file_id) {
            let state = s
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.pending.is_empty()
                && state.active_ticket.is_none()
                && Arc::strong_count(s) == 1
            {
                drop(state);
                schedulers.remove(&self.file_id);
            }
        }
    }
}

impl FetchExecutionScheduler {
    fn acquire<F>(
        self: Arc<Self>,
        gate: Arc<FetchExecutionGate>,
        file_id: i64,
        range_start: u64,
        frontier_provider: F,
    ) -> FetchExecutionPermit
    where
        F: Fn() -> Option<u64>,
    {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let ticket = state.next_ticket;
        state.next_ticket = state.next_ticket.saturating_add(1);
        state.pending.insert(
            ticket,
            PendingFetchExecution {
                range_start,
                registered_at: Instant::now(),
            },
        );
        self.wake.notify_all();

        loop {
            let now = Instant::now();
            let frontier = frontier_provider();
            if state.active_ticket.is_none()
                && Self::next_runnable_ticket(&state, frontier, now) == Some(ticket)
            {
                state.active_ticket = Some(ticket);
                return FetchExecutionPermit {
                    gate: gate.clone(),
                    file_id,
                    ticket,
                };
            }

            if let Some(wait_for) = Self::next_wait_duration(&state, frontier, now) {
                let waited = self
                    .wake
                    .wait_timeout(state, wait_for)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state = waited.0;
            } else {
                state = self
                    .wake
                    .wait(state)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
        }
    }

    fn release(&self, ticket: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.active_ticket == Some(ticket) {
            state.active_ticket = None;
        }
        state.pending.remove(&ticket);
        self.wake.notify_all();
    }

    fn next_runnable_ticket(
        state: &FetchExecutionSchedulerState,
        frontier: Option<u64>,
        now: Instant,
    ) -> Option<u64> {
        if let Some(frontier) = frontier {
            let eligible_at_frontier = state
                .pending
                .iter()
                .filter(|(_, pending)| pending.range_start <= frontier)
                .min_by_key(|(ticket, pending)| (pending.range_start, **ticket))
                .map(|(ticket, _)| *ticket);
            if eligible_at_frontier.is_some() {
                return eligible_at_frontier;
            }

            return state
                .pending
                .iter()
                .filter(|(_, pending)| {
                    now.duration_since(pending.registered_at) >= FETCH_OUT_OF_ORDER_GRACE
                })
                .min_by_key(|(ticket, pending)| (pending.range_start, **ticket))
                .map(|(ticket, _)| *ticket);
        }

        state
            .pending
            .iter()
            .min_by_key(|(ticket, pending)| (pending.range_start, **ticket))
            .map(|(ticket, _)| *ticket)
    }

    fn next_wait_duration(
        state: &FetchExecutionSchedulerState,
        frontier: Option<u64>,
        now: Instant,
    ) -> Option<Duration> {
        frontier?;

        state
            .pending
            .values()
            .filter_map(|pending| {
                let deadline = pending.registered_at + FETCH_OUT_OF_ORDER_GRACE;
                (deadline > now).then_some(deadline.duration_since(now))
            })
            .min()
    }
}

pub fn register_sync_root(registration: &SyncRootRegistration) -> Result<SyncRootIdentity> {
    register_sync_root_with_shell_writer(registration, register_sync_root_with_explorer_shell)
}

fn register_sync_root_with_shell_writer(
    registration: &SyncRootRegistration,
    write_shell_registration: impl FnMut(
        &SyncRootRegistration,
        &SyncRootId,
        &SyncRootIdentity,
    ) -> Result<()>,
) -> Result<SyncRootIdentity> {
    // Retain the actual ID of a registration made by an earlier client,
    // including when its previous directory is gone.
    register_sync_root_with_shell_operations(
        registration,
        || match crate::shell_registration::find_for_registration(
            &registration.sync_root_id,
            &registration.root_path,
        )? {
            Some(id) => Ok(id),
            None => build_shell_sync_root_id(registration),
        },
        write_shell_registration,
    )
}

fn register_sync_root_with_shell_operations(
    registration: &SyncRootRegistration,
    resolve_id: impl FnOnce() -> Result<SyncRootId>,
    mut write_shell_registration: impl FnMut(
        &SyncRootRegistration,
        &SyncRootId,
        &SyncRootIdentity,
    ) -> Result<()>,
) -> Result<SyncRootIdentity> {
    validate_registration(registration)?;
    std::fs::create_dir_all(&registration.root_path).with_context(|| {
        format!(
            "failed to create or access sync root directory {}",
            registration.root_path.display()
        )
    })?;

    // Resolve IDs before writing metadata; a failure to verify ownership must
    // not be treated as a transient shell-write failure.
    let expected_identity = |provider_instance_id| {
        SyncRootIdentity::new(
            provider_instance_id,
            registration.cluster_id,
            registration.sync_root_id.clone(),
            registration.prefix.clone(),
        )
    };

    if let Some(existing) = load_registered_sync_root_context(&registration.root_path)? {
        if existing.identity.sync_root_id != registration.sync_root_id
            || existing.identity.cluster_id != registration.cluster_id
            || existing.identity.prefix != registration.prefix
        {
            return Err(anyhow!(
                "sync root {} at {} is registered to a different BerryKeep root (registered: sync_root_id={} cluster_id={} prefix='{}'; requested: sync_root_id={} cluster_id={} prefix='{}')",
                registration.display_name,
                registration.root_path.display(),
                existing.identity.sync_root_id,
                existing.identity.cluster_id,
                existing.identity.prefix,
                registration.sync_root_id,
                registration.cluster_id,
                registration.prefix
            ));
        }

        let id =
            resolve_id().context("failed to resolve Explorer registration ID for existing root")?;
        if let Err(error) = write_shell_registration(registration, &id, &existing.identity) {
            tracing::warn!(
                "sync-root registration: failed to refresh Explorer metadata for {}: {error:#}",
                registration.root_path.display(),
            );
        }
        return Ok(existing.identity);
    }

    if std::fs::read_dir(&registration.root_path)
        .with_context(|| {
            format!(
                "failed to inspect sync root directory {}",
                registration.root_path.display()
            )
        })?
        .next()
        .transpose()?
        .is_some()
    {
        return Err(anyhow!(
            "refusing to register non-empty folder {} as a new sync root",
            registration.root_path.display()
        ));
    }

    let expected_shell_sync_root_id = resolve_id()?;
    let expected_shell_sync_root_id_string =
        expected_shell_sync_root_id.as_hstring().to_string_lossy();
    let sync_root_identity = expected_identity(uuid::Uuid::now_v7());
    tracing::info!(
        "sync-root registration: path={} hydration_type=Progressive hydration_policy=allow_platform_dehydration population_type=AlwaysFull allow_pinning=true cluster_id={} prefix='{}' provider_instance_id={}",
        registration.root_path.display(),
        registration.cluster_id,
        registration.prefix,
        sync_root_identity.provider_instance_id
    );

    write_shell_registration(
        registration,
        &expected_shell_sync_root_id,
        &sync_root_identity,
    )?;

    match load_registered_sync_root_context(&registration.root_path) {
        Ok(Some(existing)) => {
            tracing::info!(
                "sync-root registration: confirmed Windows registration id={} provider_instance_id={}",
                existing.provider_name,
                existing.identity.provider_instance_id
            );
        }
        Ok(None) => {
            tracing::warn!(
                "sync-root registration: Windows did not report id={} immediately after registration",
                expected_shell_sync_root_id_string
            );
        }
        Err(err) => {
            tracing::warn!(
                "sync-root registration: failed to re-query Windows registration {}: {:#}",
                expected_shell_sync_root_id_string,
                err
            );
        }
    }

    Ok(sync_root_identity)
}

pub fn unregister_sync_root(root_path: &Path) -> Result<()> {
    unregister_sync_root_with_account(root_path, None)
}

pub fn unregister_sync_root_with_account(root_path: &Path, account: Option<&str>) -> Result<()> {
    if root_path.as_os_str().is_empty() {
        return Err(anyhow!("root path cannot be empty"));
    }
    let exists = crate::shell_registration::exists_for_unregister(
        root_path.try_exists(),
        account.is_some(),
    )?;
    let context = if exists {
        load_registered_sync_root_context(root_path)?
    } else {
        None
    };
    let confirmed_cfapi_path = account.is_none() && context.is_some();
    let account = match (account, &context) {
        (Some(requested), Some(context))
            if !requested.eq_ignore_ascii_case(&context.identity.sync_root_id) =>
        {
            return Err(anyhow!(
                "requested sync root ID does not match registered root"
            ));
        }
        (Some(requested), _) => Some(requested),
        (None, Some(context)) => Some(context.identity.sync_root_id.as_str()),
        (None, None) => None,
    };
    // Resolve all verified shell IDs by current-user ownership and exact path,
    // even when the path cannot be opened as a WinRT storage folder.
    if let Some(account) = account {
        let ids = crate::shell_registration::find_for_unregister(
            account,
            root_path,
            confirmed_cfapi_path,
        )?;
        if !ids.is_empty() {
            return crate::shell_registration::unregister_matches_with(
                &ids,
                unregister_shell_sync_root,
            );
        }
        if !exists {
            return Ok(());
        }
    } else if !exists {
        return Err(anyhow!(
            "sync root path {} is missing; supply the original --sync-root-id to explicitly unregister it",
            root_path.display()
        ));
    } else {
        tracing::warn!(
            "sync root path {} has no registered CFAPI identity and no account was supplied; Explorer cleanup cannot be verified. Re-run with the original --sync-root-id and --root-path to remove a stale registration; see cleanup-orphaned-roots --dry-run for abandoned test roots with missing directories",
            root_path.display()
        );
    }
    // Keep the path-based fallback for CFAPI-only roots and confirmed moved
    // roots, without touching unrelated shell IDs or hiding registry errors.
    unregister_cfapi_path(root_path)
}

pub(crate) fn unregister_shell_sync_root(id: &SyncRootId) -> Result<()> {
    let id_text = id.as_hstring().to_string_lossy();
    if !id_text.starts_with("BerryKeep!") {
        return Err(anyhow!(
            "refusing to unregister foreign sync root {id_text}"
        ));
    }
    if crate::shell_registration::is_registered(id)? {
        id.unregister()
            .with_context(|| format!("failed to unregister Explorer sync root {id_text}"))?;
    }
    if crate::shell_registration::is_registered(id)? {
        return Err(anyhow!("Explorer sync root {id_text} is still registered"));
    }
    Ok(())
}

// Retain support for unregistered filesystem paths and older CFAPI-only roots.
fn unregister_cfapi_path(root_path: &Path) -> Result<()> {
    if root_path.as_os_str().is_empty() {
        return Err(anyhow!("root path cannot be empty"));
    }

    let root_path_utf16 = utf16_path(root_path);
    let hr = cf_unregister_sync_root(&root_path_utf16);
    let hr_u32 = hr as u32;
    let file_not_found_hr = 0x8007_0000u32 | ERROR_FILE_NOT_FOUND;
    let invalid_function_hr = 0x8007_0000u32 | ERROR_INVALID_FUNCTION;
    let path_not_found_hr = 0x8007_0000u32 | ERROR_PATH_NOT_FOUND;
    let not_under_sync_root_hr = 0x8007_0000u32 | ERROR_CLOUD_FILE_NOT_UNDER_SYNC_ROOT;
    if hr == 0
        || hr == STATUS_CLOUD_FILE_NOT_UNDER_SYNC_ROOT
        || hr_u32 == not_under_sync_root_hr
        || hr_u32 == file_not_found_hr
        || hr_u32 == invalid_function_hr
        || hr_u32 == path_not_found_hr
    {
        return Ok(());
    }

    Err(anyhow!(
        "failed to unregister sync root {}: HRESULT 0x{:08x}",
        root_path.display(),
        hr
    ))
}

fn parse_size_from_remote_version(remote_version: &str) -> Option<i64> {
    let (_, size_str) = remote_version.rsplit_once(":size=")?;
    size_str.parse::<i64>().ok().filter(|size| *size >= 0)
}

fn placeholder_file_size(remote_version: &str, remote_size: Option<u64>) -> i64 {
    remote_size
        .and_then(|size| i64::try_from(size).ok())
        .filter(|size| *size >= 0)
        .or_else(|| parse_size_from_remote_version(remote_version))
        .unwrap_or(0)
}

pub fn apply_action_plan(
    root_path: &Path,
    plan: &CfapiActionPlan,
    provider_instance_id: uuid::Uuid,
    allow_empty_directories: bool,
) -> Result<()> {
    apply_action_plan_with_observed_placeholder_paths(
        root_path,
        plan,
        provider_instance_id,
        allow_empty_directories,
        None,
    )
}

/// Applies a remote action plan using an inventory captured by the immediately
/// preceding reconciliation pass when one is available. The inventory is used
/// only for collision detection; path existence and identity checks remain in
/// place before any mutation.
pub(crate) fn apply_action_plan_with_observed_placeholder_paths(
    root_path: &Path,
    plan: &CfapiActionPlan,
    provider_instance_id: uuid::Uuid,
    allow_empty_directories: bool,
    observed_placeholder_paths_by_object_id: Option<&BTreeMap<String, BTreeSet<String>>>,
) -> Result<()> {
    std::fs::create_dir_all(root_path)?;
    let existing_placeholder_paths = observed_placeholder_paths_by_object_id
        .cloned()
        .unwrap_or_else(|| local_placeholder_paths_by_object_id(root_path));
    let mut planned_paths_by_object_id = BTreeMap::<String, BTreeSet<String>>::new();
    for action in &plan.actions {
        let (object_id, path) = match action {
            CfapiAction::EnsurePlaceholder {
                object_id: Some(object_id),
                path,
                ..
            }
            | CfapiAction::HydrateOnDemand {
                object_id: Some(object_id),
                path,
                ..
            }
            | CfapiAction::EnsureDirectory {
                object_id: Some(object_id),
                path,
                ..
            } => (object_id.trim(), normalize_path(path)),
            _ => continue,
        };
        if !object_id.is_empty() {
            planned_paths_by_object_id
                .entry(object_id.to_string())
                .or_default()
                .insert(path);
        }
    }

    struct PendingPlaceholder {
        object_id: Option<String>,
        remote_version: String,
        remote_content_hash: String,
        remote_size: Option<u64>,
        remote_content_fingerprint: Option<String>,
        remote_modified_at_unix: Option<u64>,
        remote_media: Option<NamespaceMediaMetadata>,
    }

    let mut placeholders: BTreeMap<String, PendingPlaceholder> = BTreeMap::new();
    let mut created_placeholder_paths = BTreeSet::new();
    for action in &plan.actions {
        match action {
            CfapiAction::EnsureDirectory {
                object_id,
                path,
                remote_version,
            } => {
                let normalized_path = normalize_path(path);
                let stable_object_id = object_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty());
                let stable_revision = remote_version
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty());
                if let Some(stable_object_id) = stable_object_id
                    && existing_placeholder_paths
                        .get(stable_object_id)
                        .is_some_and(|paths| !paths.contains(&normalized_path))
                {
                    tracing::warn!(
                        "apply_action_plan: object_id={} already exists at {:?}; refusing a second directory placeholder at {}",
                        stable_object_id,
                        existing_placeholder_paths.get(stable_object_id),
                        normalized_path
                    );
                    continue;
                }
                // On a remote refresh, a directory without object_id is only
                // a synthesized parent inferred from another path.  It must
                // not independently recreate an old namespace branch from a
                // partial snapshot; planned file placeholders create their
                // own parents as needed.  Startup still materializes those
                // parents for the initial view.
                if allow_empty_directories || stable_object_id.is_some() {
                    let directory_path = root_path.join(normalized_path.replace('/', "\\"));
                    let directory_existed = directory_path.exists();
                    std::fs::create_dir_all(&directory_path)?;
                    if stable_object_id.is_some() != stable_revision.is_some() {
                        tracing::warn!(
                            "apply_action_plan: refusing incomplete directory identity at {}",
                            normalized_path
                        );
                    } else if let (Some(stable_object_id), Some(stable_revision)) =
                        (stable_object_id, stable_revision)
                    {
                        // CFAPI does not create a placeholder when a directory is made with
                        // CreateDirectory.  We may initialize one only when this remote action
                        // created the directory itself: an already existing, non-placeholder
                        // directory can contain unsynchronized local state and must not be
                        // bound to a remote object merely because its path matches.
                        if !directory_existed {
                            let directory = open_sync_path(&directory_path, true)?;
                            cf_ensure_placeholder_identity(&directory, &normalized_path)?;
                        }
                        let remote_state = RemotePlaceholderState {
                            object_id: Some(stable_object_id),
                            remote_version: Some(stable_revision),
                            remote_content_hash: None,
                            remote_size_bytes: None,
                            remote_content_fingerprint: None,
                            remote_modified_at_unix: None,
                            remote_media: None,
                        };
                        let refresh_result = if directory_existed {
                            refresh_remote_placeholder_state(
                                root_path,
                                &normalized_path,
                                provider_instance_id,
                                remote_state,
                            )
                        } else {
                            initialize_new_remote_placeholder_state(
                                root_path,
                                &normalized_path,
                                provider_instance_id,
                                remote_state,
                            )
                        };
                        if let Err(err) = refresh_result {
                            tracing::info!(
                                "apply_action_plan: failed to refresh directory identity for {}: {:#}",
                                normalized_path,
                                err
                            );
                        }
                    }
                }
            }
            CfapiAction::EnsurePlaceholder {
                object_id,
                path,
                remote_version,
                remote_content_hash,
                remote_size,
                remote_content_fingerprint,
                remote_modified_at_unix,
                remote_media,
            }
            | CfapiAction::HydrateOnDemand {
                object_id,
                path,
                remote_version,
                remote_content_hash,
                remote_size,
                remote_content_fingerprint,
                remote_modified_at_unix,
                remote_media,
            } => {
                let normalized = normalize_path(path);
                let Some(stable_object_id) = object_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                else {
                    tracing::warn!(
                        "apply_action_plan: refusing to create object without object_id at {}",
                        normalized
                    );
                    continue;
                };
                let full_path = root_path.join(normalized.replace('/', "\\"));
                if full_path.exists() {
                    continue;
                }
                if planned_paths_by_object_id
                    .get(stable_object_id)
                    .is_some_and(|paths| paths.len() != 1)
                {
                    tracing::warn!(
                        "apply_action_plan: object_id={} has multiple planned paths; refusing ambiguous placeholder creation",
                        stable_object_id
                    );
                    continue;
                }
                if let Some(existing_paths) = existing_placeholder_paths.get(stable_object_id) {
                    tracing::warn!(
                        "apply_action_plan: object_id={} already exists at {:?}; refusing a second placeholder at {}",
                        stable_object_id,
                        existing_paths,
                        normalized
                    );
                    continue;
                }
                if let Some(parent) = Path::new(&normalized).parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(root_path.join(parent))?;
                }
                placeholders.insert(
                    normalized.clone(),
                    PendingPlaceholder {
                        object_id: Some(stable_object_id.to_string()),
                        remote_version: remote_version.clone(),
                        remote_content_hash: remote_content_hash.clone(),
                        remote_size: *remote_size,
                        remote_content_fingerprint: remote_content_fingerprint.clone(),
                        remote_modified_at_unix: *remote_modified_at_unix,
                        remote_media: remote_media.clone(),
                    },
                );
                created_placeholder_paths.insert(normalized);
            }
            CfapiAction::QueueUploadOnClose { .. } | CfapiAction::MarkConflict { .. } => {}
        }
    }

    if !placeholders.is_empty() {
        struct PlaceholderInput {
            base_dir: PathBuf,
            child_name: String,
            relative_name_utf16: Vec<u16>,
            identity: Vec<u8>,
            metadata: CF_FS_METADATA,
        }

        let mut inputs = Vec::with_capacity(placeholders.len());
        for (relative_path, placeholder) in placeholders {
            let PendingPlaceholder {
                object_id,
                remote_version,
                remote_content_hash,
                remote_size,
                remote_content_fingerprint,
                remote_modified_at_unix,
                remote_media,
            } = placeholder;
            let (parent_rel, child_name) = match relative_path.rsplit_once('/') {
                Some((parent, child)) => (parent, child),
                None => ("", relative_path.as_str()),
            };
            if child_name.is_empty() || child_name.contains('\\') || child_name.contains('/') {
                return Err(anyhow!(
                    "invalid placeholder child name derived from path '{}'",
                    relative_path
                ));
            }
            let base_dir = if parent_rel.is_empty() {
                root_path.to_path_buf()
            } else {
                root_path.join(parent_rel.replace('/', "\\"))
            };
            let basic_info = FILE_BASIC_INFO {
                LastWriteTime: remote_modified_at_unix
                    .and_then(unix_seconds_to_windows_file_time)
                    .unwrap_or_default(),
                FileAttributes: FILE_ATTRIBUTE_NORMAL,
                ..Default::default()
            };
            let file_size = placeholder_file_size(&remote_version, remote_size);
            let metadata = CF_FS_METADATA {
                BasicInfo: basic_info,
                FileSize: file_size,
            };
            let mut identity = PlaceholderFileIdentity::new(&relative_path);
            identity.object_id = object_id;
            identity.provider_instance_id = Some(provider_instance_id);
            identity.remote_version = Some(remote_version.clone());
            identity.remote_content_hash = Some(remote_content_hash.clone());
            identity.remote_content_fingerprint = remote_content_fingerprint.clone();
            identity.remote_size_bytes = remote_size;
            identity.remote_modified_at_unix = remote_modified_at_unix;
            identity.set_remote_media(remote_media);
            identity.promote_remote_to_in_sync_content_baseline();

            inputs.push(PlaceholderInput {
                base_dir,
                child_name: child_name.to_string(),
                relative_name_utf16: utf16_string(child_name),
                identity: identity.encoded(),
                metadata,
            });
        }

        let mut by_base_dir: BTreeMap<PathBuf, Vec<usize>> = BTreeMap::new();
        for (idx, input) in inputs.iter().enumerate() {
            by_base_dir
                .entry(input.base_dir.clone())
                .or_default()
                .push(idx);
        }

        for (base_dir, indices) in by_base_dir {
            let mut create_infos = Vec::with_capacity(indices.len());
            for &idx in &indices {
                let input = &inputs[idx];
                create_infos.push(CF_PLACEHOLDER_CREATE_INFO {
                    RelativeFileName: input.relative_name_utf16.as_ptr(),
                    FsMetadata: input.metadata,
                    FileIdentity: input.identity.as_ptr().cast::<c_void>(),
                    FileIdentityLength: input.identity.len() as u32,
                    Flags: CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC,
                    Result: 0,
                    CreateUsn: 0,
                });
            }

            let base_path = utf16_path(&base_dir);
            let mut entries_processed = 0u32;
            let result = cf_create_placeholders(
                &base_path,
                &mut create_infos,
                CF_CREATE_FLAG_STOP_ON_ERROR,
                Some(&mut entries_processed),
                "CfCreatePlaceholders (apply_action_plan)",
            );
            if let Err(err) = &result {
                tracing::info!("apply_action_plan: error creating placeholders: {err}");
                tracing::info!("base_dir={}", base_dir.display());
                for idx in indices {
                    let input = &inputs[idx];
                    tracing::info!(
                        "placeholder: relative_name={} identity={:?} metadata={{attributes={:x} filesize={}}}",
                        input.child_name,
                        input.identity,
                        input.metadata.BasicInfo.FileAttributes,
                        input.metadata.FileSize
                    );
                }
                return result;
            }
        }
    }

    for action in &plan.actions {
        match action {
            CfapiAction::EnsurePlaceholder {
                object_id,
                path,
                remote_version,
                remote_content_hash,
                remote_size,
                remote_content_fingerprint,
                remote_modified_at_unix,
                remote_media,
            }
            | CfapiAction::HydrateOnDemand {
                object_id,
                path,
                remote_version,
                remote_content_hash,
                remote_size,
                remote_content_fingerprint,
                remote_modified_at_unix,
                remote_media,
            } => {
                if created_placeholder_paths.contains(&normalize_path(path)) {
                    continue;
                }
                let Some(stable_object_id) = object_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                else {
                    tracing::warn!(
                        "apply_action_plan: refusing to refresh remote state without object_id at {}",
                        normalize_path(path)
                    );
                    continue;
                };
                if existing_placeholder_paths
                    .get(stable_object_id)
                    .is_some_and(|paths| paths.len() != 1 || !paths.contains(&normalize_path(path)))
                    || planned_paths_by_object_id
                        .get(stable_object_id)
                        .is_some_and(|paths| paths.len() != 1)
                {
                    continue;
                }
                if let Err(err) = refresh_remote_placeholder_state(
                    root_path,
                    path,
                    provider_instance_id,
                    RemotePlaceholderState {
                        object_id: Some(stable_object_id),
                        remote_version: Some(remote_version),
                        remote_content_hash: Some(remote_content_hash),
                        remote_size_bytes: *remote_size,
                        remote_content_fingerprint: remote_content_fingerprint.as_deref(),
                        remote_modified_at_unix: *remote_modified_at_unix,
                        remote_media: remote_media.as_ref(),
                    },
                ) {
                    tracing::info!(
                        "apply_action_plan: failed to refresh placeholder metadata for {}: {:#}",
                        path,
                        err
                    );
                }
            }
            CfapiAction::MarkConflict {
                object_id,
                path,
                remote_version,
                remote_content_hash,
                remote_size,
                remote_content_fingerprint,
                remote_modified_at_unix,
                remote_media,
                ..
            } => {
                let full_path = root_path.join(normalize_path(path).replace('/', "\\"));
                if path_is_cold_in_sync_placeholder(&full_path) {
                    tracing::info!(
                        "apply_action_plan: skipping conflict metadata refresh for cold placeholder {} state={}",
                        path,
                        describe_path_state(&full_path)
                    );
                    continue;
                }
                if let Err(err) = refresh_remote_conflict_identity(
                    root_path,
                    path,
                    provider_instance_id,
                    RemotePlaceholderState {
                        object_id: object_id.as_deref(),
                        remote_version: remote_version.as_deref(),
                        remote_content_hash: remote_content_hash.as_deref(),
                        remote_size_bytes: *remote_size,
                        remote_content_fingerprint: remote_content_fingerprint.as_deref(),
                        remote_modified_at_unix: *remote_modified_at_unix,
                        remote_media: remote_media.as_ref(),
                    },
                ) {
                    tracing::info!(
                        "apply_action_plan: failed to refresh conflict placeholder metadata for {}: {:#}",
                        path,
                        err
                    );
                }
            }
            CfapiAction::EnsureDirectory { .. } | CfapiAction::QueueUploadOnClose { .. } => {}
        }
    }

    Ok(())
}

fn collect_directory_candidates(plan: &CfapiActionPlan) -> BTreeSet<String> {
    let mut directories = BTreeSet::new();

    for action in &plan.actions {
        match action {
            CfapiAction::EnsureDirectory { path, .. } => {
                record_ancestor_directories(&mut directories, path, true);
            }
            CfapiAction::EnsurePlaceholder { path, .. }
            | CfapiAction::HydrateOnDemand { path, .. }
            | CfapiAction::QueueUploadOnClose { path, .. }
            | CfapiAction::MarkConflict { path, .. } => {
                record_ancestor_directories(&mut directories, path, false);
            }
        }
    }

    directories
}

fn record_ancestor_directories(directories: &mut BTreeSet<String>, path: &str, include_self: bool) {
    let normalized = normalize_path(path);
    let segments = normalized
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>();
    if segments.is_empty() {
        return;
    }

    let limit = if include_self {
        segments.len()
    } else {
        segments.len().saturating_sub(1)
    };
    for depth in 1..=limit {
        directories.insert(segments[..depth].join("/"));
    }
}

fn path_has_pending_sync_activity(root_path: &Path, path: &Path) -> bool {
    let relative_path = path_to_relative(root_path, &path.to_string_lossy());
    if relative_path.is_empty()
        || is_internal_client_identity_relative_path(&relative_path)
        || is_internal_connection_bootstrap_relative_path(&relative_path)
        || is_internal_remote_snapshot_relative_path(&relative_path)
    {
        return false;
    }

    let metadata = match std::fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(_) => return true,
    };
    let file = match open_sync_path(path, false) {
        Ok(file) => file,
        Err(_) => return true,
    };
    let info = match cf_get_placeholder_standard_info(&file) {
        Ok(info) => info,
        Err(_) => return !metadata.is_dir(),
    };

    info.InSyncState != CF_IN_SYNC_STATE_IN_SYNC || info.ModifiedDataSize != 0
}

fn directory_should_be_in_sync(root_path: &Path, relative_path: &str) -> bool {
    let full_path = root_path.join(relative_path.replace('/', "\\"));
    if !full_path.exists() {
        return false;
    }

    for entry in WalkDir::new(&full_path).min_depth(1).into_iter().flatten() {
        if path_has_pending_sync_activity(root_path, entry.path()) {
            return false;
        }
    }

    true
}

fn reconcile_directory_sync_states_for_candidates(
    root_path: &Path,
    directory_paths: &BTreeSet<String>,
    stats: &mut SyncStateReconcileStats,
) {
    for relative_path in directory_paths.iter().rev() {
        let full_path = root_path.join(relative_path.replace('/', "\\"));
        if !full_path.exists() {
            stats.skipped_missing += 1;
            tracing::info!(
                "sync-state: skipped missing directory path={} state={}",
                relative_path,
                describe_path_state(&full_path)
            );
            continue;
        }

        let state_before = describe_path_state(&full_path);
        let metadata = match std::fs::metadata(&full_path) {
            Ok(metadata) => metadata,
            Err(err) => {
                stats.failed += 1;
                tracing::info!(
                    "sync-state: failed to read directory metadata for {}: {} state_before={}",
                    full_path.display(),
                    err,
                    state_before
                );
                continue;
            }
        };
        if !metadata.is_dir() {
            continue;
        }

        let desired_state = if directory_should_be_in_sync(root_path, relative_path) {
            DesiredSyncState::InSync
        } else {
            DesiredSyncState::NotInSync
        };

        let placeholder_state =
            path_placeholder_state(&full_path).unwrap_or(CF_PLACEHOLDER_STATE_NO_STATES);
        if matches!(
            placeholder_state,
            CF_PLACEHOLDER_STATE_INVALID | CF_PLACEHOLDER_STATE_NO_STATES
        ) {
            let file = match open_sync_path(&full_path, true) {
                Ok(file) => file,
                Err(err) => {
                    stats.failed += 1;
                    tracing::info!(
                        "sync-state: failed to open directory {} for sync-state update desired={:?}: {} state_before={}",
                        full_path.display(),
                        desired_state,
                        err,
                        state_before
                    );
                    continue;
                }
            };
            if let Err(err) = cf_ensure_placeholder_identity(&file, relative_path) {
                stats.failed += 1;
                tracing::info!(
                    "sync-state: failed to ensure directory placeholder identity for {} before sync-state update desired={:?}: {} state_before={}",
                    full_path.display(),
                    desired_state,
                    err,
                    state_before
                );
                continue;
            }
        } else if path_matches_desired_sync_state(&full_path, desired_state) {
            tracing::info!(
                "sync-state: skipped directory already {:?} path={} state_before={}",
                desired_state,
                relative_path,
                state_before
            );
            continue;
        }

        let file = match open_sync_path(&full_path, true) {
            Ok(file) => file,
            Err(err) => {
                stats.failed += 1;
                tracing::info!(
                    "sync-state: failed to open directory {} for sync-state update desired={:?}: {} state_before={}",
                    full_path.display(),
                    desired_state,
                    err,
                    state_before
                );
                continue;
            }
        };

        let result = match desired_state {
            DesiredSyncState::InSync => cf_set_in_sync(&file).map(|_| {
                stats.marked_directories_in_sync += 1;
            }),
            DesiredSyncState::NotInSync => cf_set_not_in_sync(&file).map(|_| {
                stats.marked_directories_not_in_sync += 1;
            }),
        };

        if let Err(err) = result {
            stats.failed += 1;
            tracing::info!(
                "sync-state: failed to set directory {:?} for {}: {:#} state_before={}",
                desired_state,
                full_path.display(),
                err,
                state_before
            );
        } else {
            tracing::info!(
                "sync-state: applied directory desired={:?} path={} state_before={} state_after={}",
                desired_state,
                relative_path,
                state_before,
                describe_path_state(&full_path)
            );
        }
    }
}

pub(crate) fn reconcile_ancestor_directory_sync_states(root_path: &Path, relative_path: &str) {
    let mut directory_paths = BTreeSet::new();
    record_ancestor_directories(&mut directory_paths, relative_path, false);
    if directory_paths.is_empty() {
        return;
    }

    let mut stats = SyncStateReconcileStats::default();
    reconcile_directory_sync_states_for_candidates(root_path, &directory_paths, &mut stats);
    tracing::info!(
        "sync-state: ancestor directory reconcile for {} => {:?}",
        relative_path,
        stats
    );
}

pub fn reconcile_sync_states(root_path: &Path, plan: &CfapiActionPlan) -> SyncStateReconcileStats {
    let mut desired_states =
        BTreeMap::<String, (DesiredSyncState, Option<String>, Option<String>)>::new();
    for action in &plan.actions {
        match action {
            CfapiAction::EnsurePlaceholder {
                object_id,
                path,
                remote_version,
                ..
            }
            | CfapiAction::HydrateOnDemand {
                object_id,
                path,
                remote_version,
                ..
            } => {
                desired_states.insert(
                    normalize_path(path),
                    (
                        DesiredSyncState::InSync,
                        object_id.clone(),
                        Some(remote_version.clone()),
                    ),
                );
            }
            CfapiAction::QueueUploadOnClose { path, .. }
            | CfapiAction::MarkConflict { path, .. } => {
                desired_states.insert(
                    normalize_path(path),
                    (DesiredSyncState::NotInSync, None, None),
                );
            }
            CfapiAction::EnsureDirectory { .. } => {}
        }
    }
    let directory_candidates = collect_directory_candidates(plan);

    tracing::info!(
        "sync-state: reconciling {} file paths and {} directories under {}",
        desired_states.len(),
        directory_candidates.len(),
        root_path.display()
    );
    let mut stats = SyncStateReconcileStats::default();
    for (relative_path, (desired_state, expected_object_id, expected_revision)) in desired_states {
        let full_path = root_path.join(relative_path.replace('/', "\\"));
        if !full_path.exists() {
            stats.skipped_missing += 1;
            tracing::info!(
                "sync-state: skipped missing path={} desired={:?} state={}",
                relative_path,
                desired_state,
                describe_path_state(&full_path)
            );
            continue;
        }

        let state_before = describe_path_state(&full_path);
        let metadata = match std::fs::metadata(&full_path) {
            Ok(metadata) => metadata,
            Err(err) => {
                stats.failed += 1;
                tracing::info!(
                    "sync-state: failed to read metadata for {} desired={:?}: {} state_before={}",
                    full_path.display(),
                    desired_state,
                    err,
                    state_before
                );
                continue;
            }
        };

        if metadata.is_dir() {
            stats.skipped_non_placeholder += 1;
            tracing::info!(
                "sync-state: skipped non-placeholder path={} desired={:?} state_before={}",
                relative_path,
                desired_state,
                state_before
            );
            continue;
        }

        if matches!(desired_state, DesiredSyncState::InSync) {
            let identity_matches = open_sync_path(&full_path, false)
                .ok()
                .and_then(|file| cf_get_placeholder_standard_info_with_identity(&file).ok())
                .and_then(|info| decode_placeholder_file_identity(info.file_identity()))
                .is_some_and(|identity| {
                    identity.object_id.as_deref() == expected_object_id.as_deref()
                        && identity.remote_version.as_deref() == expected_revision.as_deref()
                        && expected_object_id.is_some()
                });
            if !identity_matches {
                tracing::warn!(
                    "sync-state: preserving {} because remote object identity/revision was not confirmed",
                    relative_path
                );
                continue;
            }
        }

        let placeholder_state =
            path_placeholder_state(&full_path).unwrap_or(CF_PLACEHOLDER_STATE_NO_STATES);
        match placeholder_state {
            CF_PLACEHOLDER_STATE_INVALID | CF_PLACEHOLDER_STATE_NO_STATES => {
                tracing::info!(
                    "sync-state: path is not a placeholder, attempting convert with identity path={} desired={:?} state_before={}",
                    relative_path,
                    desired_state,
                    state_before
                );
                match open_sync_path(&full_path, true) {
                    Ok(file) => {
                        if let Err(err) = cf_ensure_placeholder_identity(&file, &relative_path) {
                            stats.failed += 1;
                            tracing::info!(
                                "sync-state: failed to ensure placeholder identity for {} desired={:?}: {} state_before={}",
                                full_path.display(),
                                desired_state,
                                err,
                                state_before
                            );
                        }
                    }
                    Err(err) => {
                        stats.failed += 1;
                        tracing::info!(
                            "sync-state: failed to open {} for placeholder conversion desired={:?}: {} state_before={}",
                            full_path.display(),
                            desired_state,
                            err,
                            state_before
                        );
                        continue;
                    }
                }
            }
            _ if path_placeholder_identity_missing(&full_path) => {
                tracing::info!(
                    "sync-state: repairing missing placeholder identity path={} desired={:?} state_before={}",
                    relative_path,
                    desired_state,
                    state_before
                );
                match open_sync_path(&full_path, true) {
                    Ok(file) => {
                        if let Err(err) = cf_ensure_placeholder_identity(&file, &relative_path) {
                            stats.failed += 1;
                            tracing::info!(
                                "sync-state: failed to repair placeholder identity for {} desired={:?}: {} state_before={}",
                                full_path.display(),
                                desired_state,
                                err,
                                state_before
                            );
                            continue;
                        }
                    }
                    Err(err) => {
                        stats.failed += 1;
                        tracing::info!(
                            "sync-state: failed to open {} for placeholder identity repair desired={:?}: {} state_before={}",
                            full_path.display(),
                            desired_state,
                            err,
                            state_before
                        );
                        continue;
                    }
                }
            }
            _ if path_matches_desired_sync_state(&full_path, desired_state) => {
                tracing::info!(
                    "sync-state: skipped path already {:?} path={} state_before={}",
                    desired_state,
                    relative_path,
                    state_before
                );
                continue;
            }
            _ => {}
        }

        let file = match open_sync_path(&full_path, true) {
            Ok(file) => file,
            Err(err) => {
                stats.failed += 1;
                tracing::info!(
                    "sync-state: failed to open {} for sync-state update desired={:?}: {} state_before={}",
                    full_path.display(),
                    desired_state,
                    err,
                    state_before
                );
                continue;
            }
        };

        if matches!(desired_state, DesiredSyncState::InSync) {
            match cf_get_placeholder_standard_info(&file) {
                Ok(info) if info.ModifiedDataSize != 0 => {
                    tracing::info!(
                        "sync-state: preserved dirty placeholder path={} desired={:?} modified={} state_before={}",
                        relative_path,
                        desired_state,
                        info.ModifiedDataSize,
                        state_before
                    );
                    continue;
                }
                Ok(_) => {}
                Err(err) => {
                    tracing::info!(
                        "sync-state: could not inspect {} before {:?} update; continuing: {} state_before={}",
                        full_path.display(),
                        desired_state,
                        err,
                        state_before
                    );
                }
            }
        }

        let result = match desired_state {
            DesiredSyncState::InSync => cf_set_in_sync(&file).map(|_| {
                stats.marked_in_sync += 1;
            }),
            DesiredSyncState::NotInSync => cf_set_not_in_sync(&file).map(|_| {
                stats.marked_not_in_sync += 1;
            }),
        };

        if let Err(err) = result {
            stats.failed += 1;
            tracing::info!(
                "sync-state: failed to set {:?} for {}: {:#} state_before={}",
                desired_state,
                full_path.display(),
                err,
                state_before
            );
        } else {
            tracing::info!(
                "sync-state: applied desired={:?} path={} state_before={} state_after={}",
                desired_state,
                relative_path,
                state_before,
                describe_path_state(&full_path)
            );
        }
    }

    reconcile_directory_sync_states_for_candidates(root_path, &directory_candidates, &mut stats);
    stats
}

pub fn connect_sync_root(
    registration: &SyncRootRegistration,
    provider_instance_id: uuid::Uuid,
    runtime: Arc<CfapiRuntime>,
    hydrator: Box<dyn Hydrator>,
    uploader: std::sync::Arc<dyn Uploader>,
) -> Result<SyncRootConnection> {
    let root_path = utf16_path(&registration.root_path);
    let close_upload_max_concurrency = close_upload_max_concurrency_from_env()?;
    let fetch_worker_max_concurrency = fetch_worker_max_concurrency_from_env()?;
    tracing::info!(
        "close-completion: max concurrent uploads set to {}",
        close_upload_max_concurrency
    );
    tracing::info!(
        "fetch-data: max concurrent workers set to {}",
        fetch_worker_max_concurrency
    );
    let upload_worker = Arc::new(UploadWorkerContext {
        sync_root: registration.root_path.clone(),
        provider_instance_id,
        runtime: runtime.clone(),
        uploader: uploader.clone(),
        upload_gate: Arc::new(UploadConcurrencyGate::new(close_upload_max_concurrency)),
    });
    let upload_debounce = Arc::new(UploadDebounceState::default());
    let callback_context = Arc::new(CallbackContext {
        sync_root: registration.root_path.clone(),
        runtime,
        hydrator,
        hydrated_once_paths: Mutex::new(HashSet::new()),
        paths_by_file_id: Mutex::new(HashMap::new()),
        fetch_cancellations: Mutex::new(HashMap::new()),
        active_hydration_counts: Mutex::new(HashMap::new()),
        fetch_execution_gate: Arc::new(FetchExecutionGate::default()),
        fetch_worker_pool: Arc::new(FetchWorkerPool::new(fetch_worker_max_concurrency)?),
        upload_worker,
        upload_debounce,
    });
    let (connection_key, callback_table) = cf_connect_sync_root(&root_path, &callback_context)?;

    tracing::info!(
        "connected to CFAPI callbacks with connection key {}",
        connection_key
    );

    Ok(SyncRootConnection {
        connection_key,
        _callback_table: callback_table,
        _callback_context: callback_context,
    })
}

fn callback_request_identity(callback_info: &CF_CALLBACK_INFO) -> i64 {
    if callback_info.RequestKey != 0 {
        callback_info.RequestKey
    } else if callback_info.TransferKey != 0 {
        callback_info.TransferKey
    } else {
        callback_info.FileId
    }
}

fn fetch_callback_identity(
    callback_info: &CF_CALLBACK_INFO,
    range_start: u64,
    range_length: u64,
) -> FetchCallbackIdentity {
    FetchCallbackIdentity {
        request_identity: callback_request_identity(callback_info),
        range_start,
        range_length,
    }
}

fn describe_fetch_data_request_kind(flags: CF_CALLBACK_FETCH_DATA_FLAGS) -> String {
    let mut labels = Vec::new();

    if flags == CF_CALLBACK_FETCH_DATA_FLAG_NONE {
        labels.push("implicit-hydration".to_string());
    }
    if (flags & CF_CALLBACK_FETCH_DATA_FLAG_RECOVERY) != 0 {
        labels.push("recovery".to_string());
    }
    if (flags & CF_CALLBACK_FETCH_DATA_FLAG_EXPLICIT_HYDRATION) != 0 {
        labels.push("explicit-hydration".to_string());
    }

    let known_flags =
        CF_CALLBACK_FETCH_DATA_FLAG_RECOVERY | CF_CALLBACK_FETCH_DATA_FLAG_EXPLICIT_HYDRATION;
    let unknown_flags = flags & !known_flags;
    if unknown_flags != 0 {
        labels.push(format!("unknown-flags(0x{:x})", unknown_flags as u32));
    }

    if labels.is_empty() {
        "unspecified".to_string()
    } else {
        labels.join("+")
    }
}

fn resolve_relative_path_from_callback(
    callback_info: &CF_CALLBACK_INFO,
    context: &CallbackContext,
) -> Option<String> {
    let normalized_path = string_from_pcwstr(callback_info.NormalizedPath);
    let mut relative_path = if normalized_path.is_empty() {
        String::new()
    } else {
        path_to_relative(&context.sync_root, &normalized_path)
    };
    if relative_path.is_empty()
        && let Ok(paths_by_file_id) = context.paths_by_file_id.lock()
        && let Some(mapped) = paths_by_file_id.get(&callback_info.FileId)
    {
        relative_path = mapped.clone();
    }
    if relative_path.is_empty()
        && !callback_file_identity(callback_info).is_empty()
        && let Some(decoded_path) =
            decode_path_from_file_identity(callback_file_identity(callback_info))
    {
        relative_path = decoded_path;
    }

    if relative_path.is_empty() {
        None
    } else {
        Some(relative_path)
    }
}

fn report_fetch_progress(
    callback_info: &CF_CALLBACK_INFO,
    progress: HydrationProgress,
) -> Result<()> {
    let total = progress
        .object_size_bytes
        .max(progress.range.offset.saturating_add(progress.range.length));
    let completed = progress
        .range
        .offset
        .saturating_add(progress.bytes_transferred)
        .min(total);
    cf_report_provider_progress2(
        callback_info.ConnectionKey,
        callback_info.TransferKey,
        callback_info.RequestKey,
        total as i64,
        completed as i64,
        callback_target_session_id(callback_info),
    )
}

fn dehydrate_completion_status(
    placeholder_info: &CF_PLACEHOLDER_STANDARD_INFO,
    has_in_flight_upload: bool,
) -> NTSTATUS {
    if placeholder_info.PinState == CF_PIN_STATE_PINNED {
        STATUS_CLOUD_FILE_PINNED
    } else if has_in_flight_upload
        || placeholder_info.InSyncState != CF_IN_SYNC_STATE_IN_SYNC
        || placeholder_info.ModifiedDataSize != 0
    {
        STATUS_CLOUD_FILE_NOT_IN_SYNC
    } else {
        STATUS_SUCCESS
    }
}

fn execute_ack_dehydrate(
    callback_info: &CF_CALLBACK_INFO,
    completion_status: NTSTATUS,
) -> Result<()> {
    cf_execute_ack_dehydrate(callback_info, completion_status)
}

struct CfapiTransferWriter<'a> {
    callback_info: &'a CF_CALLBACK_INFO,
    next_offset: u64,
}

impl<'a> CfapiTransferWriter<'a> {
    fn new(callback_info: &'a CF_CALLBACK_INFO, start_offset: u64) -> Self {
        Self {
            callback_info,
            next_offset: start_offset,
        }
    }
}

impl Write for CfapiTransferWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }

        execute_transfer_data_chunk(self.callback_info, self.next_offset, buf)
            .map_err(std::io::Error::other)?;
        self.next_offset = self.next_offset.saturating_add(buf.len() as u64);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) fn handle_callback_fetch_data(
    callback_info_ref: &CF_CALLBACK_INFO,
    context: &CallbackContext,
    fetch_data: FetchDataCallbackParams,
    cancel_flag: Arc<AtomicBool>,
) -> Option<ExecuteTransferDataFailureInfo> {
    let required_range: RequestedRange = RequestedRange {
        offset: fetch_data.required_file_offset.max(0) as u64,
        length: fetch_data.required_length.max(0) as u64,
    };
    let fetch_identity = fetch_callback_identity(
        callback_info_ref,
        required_range.offset,
        required_range.length,
    );
    let _fetch_cancellation_guard = FetchCancellationGuard {
        context,
        identity: fetch_identity,
    };
    let optional_range = RequestedRange {
        offset: fetch_data.optional_file_offset.max(0) as u64,
        length: fetch_data.optional_length.max(0) as u64,
    };
    let transfer_range =
        select_fetch_data_transfer_range(required_range, optional_range, fetch_data.flags);
    let mut failure_info = Some(ExecuteTransferDataFailureInfo {
        range: required_range,
        completion_status: STATUS_CLOUD_FILE_UNSUCCESSFUL,
    });

    let relative_path = match resolve_relative_path_from_callback(callback_info_ref, context) {
        Some(path) => path,
        None => {
            let normalized_path = string_from_pcwstr(callback_info_ref.NormalizedPath);
            tracing::info!(
                "cfapi fetch-data could not resolve relative path: normalized_path='{}' file_id={}",
                normalized_path,
                callback_info_ref.FileId
            );
            return failure_info;
        }
    };

    let remote_version = match context.runtime.resolve_remote_version(&relative_path) {
        Ok(version) => version,
        Err(err) => {
            tracing::info!("cfapi fetch-data missing remote version: {err}");
            if let Err(exec_err) = execute_transfer_data_failure(
                callback_info_ref,
                required_range,
                STATUS_CLOUD_FILE_UNSUCCESSFUL,
            ) {
                tracing::info!(
                    "cfapi fetch-data: failed to report transfer failure for unknown remote version: {exec_err}"
                );
            }
            return failure_info;
        }
    };
    let request_identity = callback_request_identity(callback_info_ref);
    let request_kind = describe_fetch_data_request_kind(fetch_data.flags);
    let process_info = callback_process_log_info(callback_info_ref);
    let full_path = context.sync_root.join(relative_path.replace('/', "\\"));
    let already_hydrated_once = context
        .hydrated_once_paths
        .lock()
        .map(|paths| paths.contains(&relative_path))
        .unwrap_or(false);
    let upload_snapshot = context
        .upload_debounce
        .debug_snapshot_for_path(&relative_path, 8);
    tracing::info!(
        "cfapi hydration-trigger: request={} transfer={} file_id={} session={} process_id={} process_image={} package_name={} application_id={} command_line={} path={} request_kind={} fetch_flags=0x{:x} required_range={} optional_offset={} optional_length={} transfer_range={} last_dehydration_reason={} last_dehydration_time={}",
        request_identity,
        callback_info_ref.TransferKey,
        callback_info_ref.FileId,
        callback_target_session_id(callback_info_ref),
        process_info.process_id,
        process_info.image_path,
        process_info.package_name,
        process_info.application_id,
        process_info.command_line,
        relative_path,
        request_kind,
        fetch_data.flags as u32,
        required_range,
        optional_range.offset,
        optional_range.length,
        transfer_range,
        fetch_data.last_dehydration_reason,
        fetch_data.last_dehydration_time
    );
    tracing::info!(
        "cfapi fetch-data begin: request={} transfer={} file_id={} session={} path={} remote_version={} required_range={} transfer_range={} already_hydrated_once={} upload_debounce={} state={}",
        request_identity,
        callback_info_ref.TransferKey,
        callback_info_ref.FileId,
        callback_target_session_id(callback_info_ref),
        relative_path,
        remote_version,
        required_range,
        transfer_range,
        already_hydrated_once,
        upload_snapshot.to_log_string(),
        describe_path_state(&full_path)
    );
    let _active_hydration_guard = ActiveHydrationMarkerGuard::begin(context, &relative_path);

    let _fetch_execution_guard = context.fetch_execution_gate.acquire_for_file_range(
        callback_info_ref.FileId,
        required_range.offset,
        || path_hydrated_frontier(&full_path),
    );

    let mut writer = CfapiTransferWriter::new(callback_info_ref, transfer_range.offset);
    let mut progress_callback = |progress: HydrationProgress| {
        if let Err(err) = report_fetch_progress(callback_info_ref, progress) {
            tracing::info!("cfapi progress-report error: {err}");
        }
    };
    let should_cancel = || {
        if cancel_flag.load(Ordering::SeqCst) {
            return true;
        }

        if has_hydration_cancel_request(&context.sync_root, &relative_path) {
            let already_canceled = cancel_flag.swap(true, Ordering::SeqCst);
            if !already_canceled {
                tracing::info!(
                    "cfapi hydration-control: manual cancel requested for path={} request={}",
                    relative_path,
                    request_identity
                );
            }
            return true;
        }

        false
    };

    let result = if should_cancel() {
        Err(anyhow!(
            "hydration canceled before transfer start for {}",
            relative_path
        ))
    } else {
        context.hydrator.hydrate_range_to_writer(
            HydrationRequest {
                path: &relative_path,
                remote_version: &remote_version,
                required_range,
                transfer_range,
            },
            &mut writer,
            &mut progress_callback,
            &should_cancel,
        )
    };

    match result {
        Ok(result) => {
            failure_info = None;
            if let Ok(mut hydrated_paths) = context.hydrated_once_paths.lock() {
                hydrated_paths.insert(relative_path.clone());
            }
            tracing::info!(
                "cfapi fetch-data complete: request={} path={} object_size={} range={} bytes_transferred={} state_after={} upload_debounce={}",
                request_identity,
                relative_path,
                result.object_size_bytes,
                result.range,
                result.bytes_transferred,
                describe_path_state(&full_path),
                context
                    .upload_debounce
                    .debug_snapshot_for_path(&relative_path, 8)
                    .to_log_string()
            );
        }
        Err(err) => {
            let required_end = requested_range_end(required_range);
            let failure_offset = writer
                .next_offset
                .max(required_range.offset)
                .min(required_end);
            let failure_length = required_end.saturating_sub(failure_offset);
            let completion_status = if cancel_flag.load(Ordering::SeqCst) {
                STATUS_CLOUD_FILE_REQUEST_CANCELED
            } else {
                STATUS_CLOUD_FILE_UNSUCCESSFUL
            };
            if failure_length > 0 {
                failure_info = Some(ExecuteTransferDataFailureInfo {
                    range: RequestedRange {
                        offset: failure_offset,
                        length: failure_length,
                    },
                    completion_status,
                });
            } else {
                failure_info = None;
                if let Ok(mut hydrated_paths) = context.hydrated_once_paths.lock() {
                    hydrated_paths.insert(relative_path.clone());
                }
            }
            tracing::info!(
                "cfapi fetch-data hydration error: request={} path={} required_range={} transfer_range={} transferred={} error={:#} completion_status=0x{:08x} failure_offset={} failure_length={} state_after={} upload_debounce={}",
                request_identity,
                relative_path,
                required_range,
                transfer_range,
                writer.next_offset.saturating_sub(transfer_range.offset),
                err,
                completion_status as u32,
                failure_offset,
                failure_length,
                describe_path_state(&full_path),
                context
                    .upload_debounce
                    .debug_snapshot_for_path(&relative_path, 8)
                    .to_log_string()
            );
        }
    }

    failure_info
}

pub(crate) fn handle_callback_cancel_fetch_data(
    callback_info_ref: &CF_CALLBACK_INFO,
    context: &CallbackContext,
    cancel: CancelFetchDataCallbackParams,
) {
    let request_identity = callback_request_identity(callback_info_ref);
    let fetch_identity = FetchCallbackIdentity {
        request_identity,
        range_start: cancel.file_offset.max(0) as u64,
        range_length: cancel.length.max(0) as u64,
    };
    if let Ok(fetch_cancellations) = context.fetch_cancellations.lock()
        && let Some(cancel_flag) = fetch_cancellations.get(&fetch_identity)
    {
        cancel_flag.store(true, Ordering::SeqCst);
    }

    let relative_path = resolve_relative_path_from_callback(callback_info_ref, context)
        .unwrap_or_else(|| String::from("<unknown>"));
    tracing::info!(
        "cfapi cancel-fetch-data: request={} path={} offset={} length={}",
        request_identity,
        relative_path,
        cancel.file_offset,
        cancel.length
    );
}

pub(crate) fn handle_callback_notify_dehydrate(
    callback_info_ref: &CF_CALLBACK_INFO,
    context: Option<&CallbackContext>,
    dehydrate: NotifyDehydrateCallbackParams,
) {
    let request_identity = callback_request_identity(callback_info_ref);
    let Some(context) = context else {
        let _ = execute_ack_dehydrate(callback_info_ref, STATUS_CLOUD_FILE_NOT_IN_SYNC);
        return;
    };

    let relative_path = match resolve_relative_path_from_callback(callback_info_ref, context) {
        Some(path) => path,
        None => {
            let normalized_path = string_from_pcwstr(callback_info_ref.NormalizedPath);
            tracing::info!(
                "cfapi notify-dehydrate: request={} could not resolve relative path normalized_path='{}' file_id={} flags=0x{:x} reason={}",
                request_identity,
                normalized_path,
                callback_info_ref.FileId,
                dehydrate.flags,
                dehydrate.reason
            );
            if let Err(err) =
                execute_ack_dehydrate(callback_info_ref, STATUS_CLOUD_FILE_NOT_IN_SYNC)
            {
                tracing::info!("cfapi notify-dehydrate ack error: {err}");
            }
            return;
        }
    };

    let full_path = context.sync_root.join(relative_path.replace('/', "\\"));
    let upload_snapshot = context
        .upload_debounce
        .debug_snapshot_for_path(&relative_path, 8);
    let completion_status = match open_sync_path(&full_path, false) {
        Ok(file) => match cf_get_placeholder_standard_info(&file) {
            Ok(placeholder_info) => dehydrate_completion_status(
                &placeholder_info,
                context
                    .upload_debounce
                    .has_in_flight_upload_for_path(&relative_path),
            ),
            Err(err) => {
                tracing::info!(
                    "cfapi notify-dehydrate: request={} path={} failed to read placeholder info: {} state={} upload_debounce={}",
                    request_identity,
                    relative_path,
                    err,
                    describe_path_state(&full_path),
                    upload_snapshot.to_log_string()
                );
                STATUS_CLOUD_FILE_NOT_IN_SYNC
            }
        },
        Err(err) => {
            tracing::info!(
                "cfapi notify-dehydrate: request={} path={} failed to open target: {} state={} upload_debounce={}",
                request_identity,
                relative_path,
                err,
                describe_path_state(&full_path),
                upload_snapshot.to_log_string()
            );
            STATUS_CLOUD_FILE_NOT_IN_SYNC
        }
    };

    tracing::info!(
        "cfapi notify-dehydrate: request={} transfer={} file_id={} path={} flags=0x{:x} reason={} decision_status=0x{:08x} state={} upload_debounce={}",
        request_identity,
        callback_info_ref.TransferKey,
        callback_info_ref.FileId,
        relative_path,
        dehydrate.flags,
        dehydrate.reason,
        completion_status as u32,
        describe_path_state(&full_path),
        upload_snapshot.to_log_string()
    );

    if let Err(err) = execute_ack_dehydrate(callback_info_ref, completion_status) {
        tracing::info!(
            "cfapi notify-dehydrate ack error: request={} path={} status=0x{:08x} error={:#}",
            request_identity,
            relative_path,
            completion_status as u32,
            err
        );
    }
}

pub(crate) fn handle_callback_notify_dehydrate_completion(
    callback_info_ref: &CF_CALLBACK_INFO,
    context: &CallbackContext,
    dehydrate: NotifyDehydrateCompletionCallbackParams,
) {
    let relative_path = resolve_relative_path_from_callback(callback_info_ref, context)
        .unwrap_or_else(|| String::from("<unknown>"));

    if relative_path != "<unknown>"
        && (dehydrate.flags & CF_CALLBACK_DEHYDRATE_COMPLETION_FLAG_DEHYDRATED) != 0
        && let Ok(mut hydrated_paths) = context.hydrated_once_paths.lock()
    {
        hydrated_paths.remove(&relative_path);
    }

    let full_path = if relative_path == "<unknown>" {
        context.sync_root.clone()
    } else {
        context.sync_root.join(relative_path.replace('/', "\\"))
    };

    tracing::info!(
        "cfapi dehydrate-completion: file_id={} path={} flags=0x{:x} reason={} state={} upload_debounce={}",
        callback_info_ref.FileId,
        relative_path,
        dehydrate.flags,
        dehydrate.reason,
        describe_path_state(&full_path),
        context
            .upload_debounce
            .debug_snapshot_for_path(&relative_path, 8)
            .to_log_string()
    );
}

pub(crate) fn handle_callback_file_open(
    callback_info_ref: &CF_CALLBACK_INFO,
    context: &CallbackContext,
) {
    // Map FileId -> relative path for follow-up callbacks that may not include NormalizedPath.
    let normalized_path = string_from_pcwstr(callback_info_ref.NormalizedPath);
    let relative = path_to_relative(&context.sync_root, &normalized_path);
    if !relative.is_empty()
        && let Ok(mut paths_by_file_id) = context.paths_by_file_id.lock()
    {
        paths_by_file_id.insert(callback_info_ref.FileId, relative.clone());
    }
}

pub(crate) fn handle_callback_file_close_completion(
    callback_info_ref: &CF_CALLBACK_INFO,
    context: &CallbackContext,
    close_completion: CloseCompletionCallbackParams,
) {
    let normalized_path = string_from_pcwstr(callback_info_ref.NormalizedPath);
    let process_info = callback_process_log_info(callback_info_ref);

    if process_info.process_id == std::process::id() {
        tracing::debug!(
            "close-completion: ignoring provider-originated close flags={:x} path={} process_id={} process_image={}",
            close_completion.flags,
            normalized_path,
            process_info.process_id,
            process_info.image_path
        );
        return;
    }

    tracing::debug!(
        "close-completion: flags={:x} path={} process_id={} process_image={}",
        close_completion.flags,
        normalized_path,
        process_info.process_id,
        process_info.image_path
    );
    if (close_completion.flags & CF_CALLBACK_CLOSE_COMPLETION_FLAG_DELETED) != 0 {
        tracing::debug!("close-completion: file deleted, skipping upload");
        if let Ok(mut paths_by_file_id) = context.paths_by_file_id.lock() {
            paths_by_file_id.remove(&callback_info_ref.FileId);
        }
        return;
    }

    if normalized_path.is_empty() {
        tracing::debug!("close-completion: empty normalized path");
        return;
    }

    let relative_path = path_to_relative(&context.sync_root, &normalized_path);
    if is_internal_client_identity_relative_path(&relative_path)
        || is_internal_connection_bootstrap_relative_path(&relative_path)
        || is_internal_remote_snapshot_relative_path(&relative_path)
    {
        tracing::debug!(
            "close-completion: skipping internal config file {}",
            relative_path
        );
        return;
    }
    if let Ok(mut paths_by_file_id) = context.paths_by_file_id.lock() {
        paths_by_file_id.remove(&callback_info_ref.FileId);
    }
    tracing::debug!(
        "close-completion: relative_path={} normalized_path={} sync_root={:?}",
        relative_path,
        normalized_path,
        context.sync_root
    );
    let full_path = context.sync_root.join(relative_path.replace('/', "\\"));
    if full_path.is_dir() {
        tracing::debug!("close-completion: skipping directory {}", relative_path);
        return;
    }
    match open_sync_path(&full_path, false) {
        Ok(file) => match cf_get_placeholder_standard_info_with_identity(&file) {
            Ok(info) if info.info().ModifiedDataSize == 0 => {
                tracing::debug!(
                    "close-completion: clean placeholder {} on_disk={} validated={} in_sync={} pin={}",
                    relative_path,
                    info.info().OnDiskDataSize,
                    info.info().ValidatedDataSize,
                    info.info().InSyncState,
                    info.info().PinState
                );
                return;
            }
            Ok(info) => {
                tracing::info!(
                    "close-completion: scheduling upload for dirty placeholder {} modified={} on_disk={} in_sync={} pin={}",
                    relative_path,
                    info.info().ModifiedDataSize,
                    info.info().OnDiskDataSize,
                    info.info().InSyncState,
                    info.info().PinState
                );
            }
            Err(err) => {
                tracing::info!(
                    "close-completion: placeholder info unavailable for {}; scheduling upload conservatively: {}",
                    relative_path,
                    err
                );
            }
        },
        Err(err) => {
            tracing::info!(
                "close-completion: could not open {} to inspect placeholder state before scheduling upload: {}",
                full_path.display(),
                err
            );
        }
    }
    schedule_debounced_close_upload(
        context.upload_worker.clone(),
        context.upload_debounce.clone(),
        relative_path,
    );
}

fn execute_transfer_data_chunk(
    callback_info: &CF_CALLBACK_INFO,
    offset: u64,
    payload: &[u8],
) -> Result<()> {
    cf_execute_transfer_data_chunk(callback_info, offset, payload)
}

fn execute_transfer_data_failure(
    callback_info: &CF_CALLBACK_INFO,
    range: RequestedRange,
    completion_status: NTSTATUS,
) -> Result<()> {
    cf_execute_transfer_data_failure(
        callback_info,
        ExecuteTransferDataFailureInfo {
            range,
            completion_status,
        },
    )
}

fn validate_registration(registration: &SyncRootRegistration) -> Result<()> {
    if registration.sync_root_id.trim().is_empty() {
        return Err(anyhow!("sync root id cannot be empty"));
    }
    if registration.display_name.trim().is_empty() {
        return Err(anyhow!("display name cannot be empty"));
    }
    if registration.root_path.as_os_str().is_empty() {
        return Err(anyhow!("root path cannot be empty"));
    }
    if registration.prefix.contains('\\') {
        return Err(anyhow!(
            "prefix must use normalized forward-slash separators"
        ));
    }
    Ok(())
}

pub(crate) fn build_shell_sync_root_id(registration: &SyncRootRegistration) -> Result<SyncRootId> {
    crate::shell_registration::new_id(&registration.sync_root_id)
}

fn current_executable_icon_resource() -> Result<U16String> {
    let current_executable = std::env::current_exe()
        .context("failed to resolve current executable path for icon resource")?;
    Ok(U16String::from_os_str(current_executable.as_os_str()))
}

fn register_sync_root_with_explorer_shell(
    registration: &SyncRootRegistration,
    shell_sync_root_id: &SyncRootId,
    sync_root_identity: &SyncRootIdentity,
) -> Result<()> {
    let icon_resource = current_executable_icon_resource()?;
    write_sync_root_shell_registration(
        registration,
        shell_sync_root_id,
        sync_root_identity,
        icon_resource,
    )
}

fn write_sync_root_shell_registration(
    registration: &SyncRootRegistration,
    shell_sync_root_id: &SyncRootId,
    sync_root_identity: &SyncRootIdentity,
    icon_resource: U16String,
) -> Result<()> {
    let display_name = U16String::from_str(&registration.display_name);
    let provider_version = U16String::from_str(env!("CARGO_PKG_VERSION"));
    let sync_root_identity_blob = sync_root_identity.encoded();

    Registration::from_sync_root_id(shell_sync_root_id)
        .display_name(display_name.as_ref())
        .icon(icon_resource, 0)
        .version(provider_version.as_ref())
        .hydration_type(HydrationType::Progressive)
        .hydration_policy(HydrationPolicy::default().allow_platform_dehydration())
        // The current adapter eagerly materializes the full namespace and does not
        // implement on-demand FETCH_PLACEHOLDERS callbacks, so Explorer must treat
        // the sync root as fully populated.
        .population_type(PopulationType::AlwaysFull)
        .allow_pinning()
        .show_siblings_as_group()
        .blob(&sync_root_identity_blob)
        .register(&registration.root_path)
        .map_err(|error| anyhow!("failed to register sync root with Explorer shell: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::helpers::decode_placeholder_file_identity;
    use std::collections::{HashMap, HashSet};
    use std::mem::size_of;
    use std::os::windows::fs::MetadataExt;
    use std::ptr::null;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier, Mutex};
    use std::thread;
    use std::time::Duration;
    use windows_sys::Win32::Storage::CloudFilters::CF_PROCESS_INFO;

    use crate::TestSyncRootGuard;

    #[test]
    fn unregister_removes_explorer_registration() {
        let unique = uuid::Uuid::new_v4();
        let root = std::env::temp_dir().join(format!("berrykeep-registration-refresh-{unique}"));
        let registration = SyncRootRegistration::new(
            format!("registration-refresh-{unique}"),
            "BerryKeep Test",
            &root,
            uuid::Uuid::new_v4(),
            None,
        );
        let _guard = TestSyncRootGuard::new(&registration);
        let id = build_shell_sync_root_id(&registration).unwrap();
        register_sync_root(&registration).unwrap();
        assert!(crate::shell_registration::is_registered(&id).unwrap());
        unregister_sync_root(&root).unwrap();
        assert!(!crate::shell_registration::is_registered(&id).unwrap());
        unregister_sync_root(&root).unwrap();
    }

    #[test]
    fn explicit_unregister_matches_account_case_but_rejects_a_different_account() {
        let unique = uuid::Uuid::new_v4();
        let root = std::env::temp_dir().join(format!("berrykeep-registration-refresh-{unique}"));
        let registration = SyncRootRegistration::new(
            format!("registration-refresh-{unique}"),
            "BerryKeep Test",
            &root,
            uuid::Uuid::new_v4(),
            None,
        );
        let _guard = TestSyncRootGuard::new(&registration);
        let id = build_shell_sync_root_id(&registration).unwrap();
        register_sync_root(&registration).unwrap();
        let different = format!("different-{unique}");
        assert!(unregister_sync_root_with_account(&root, Some(&different)).is_err());
        assert!(crate::shell_registration::is_registered(&id).unwrap());
        let uppercase = registration.sync_root_id.to_ascii_uppercase();
        unregister_sync_root_with_account(&root, Some(&uppercase)).unwrap();
        assert!(!crate::shell_registration::is_registered(&id).unwrap());
    }

    #[test]
    fn test_guard_unregisters_by_id_after_directory_removal() {
        let unique = uuid::Uuid::new_v4();
        let root = std::env::temp_dir().join(format!("berrykeep-registration-refresh-{unique}"));
        let registration = SyncRootRegistration::new(
            format!("registration-refresh-{unique}"),
            "BerryKeep Test",
            &root,
            uuid::Uuid::new_v4(),
            None,
        );
        let guard = TestSyncRootGuard::new(&registration);
        let id = build_shell_sync_root_id(&registration).unwrap();
        register_sync_root(&registration).unwrap();
        assert!(crate::shell_registration::is_registered(&id).unwrap());
        std::fs::remove_dir(&root).unwrap();
        drop(guard);
        assert!(!crate::shell_registration::is_registered(&id).unwrap());
    }

    #[test]
    fn explicit_account_unregisters_missing_root_but_rejects_a_wrong_path() {
        let unique = uuid::Uuid::new_v4();
        let root = std::env::temp_dir().join(format!("berrykeep-registration-refresh-{unique}"));
        let registration = SyncRootRegistration::new(
            format!("registration-refresh-{unique}"),
            "BerryKeep Test",
            &root,
            uuid::Uuid::new_v4(),
            None,
        );
        let _guard = TestSyncRootGuard::new(&registration);
        let id = build_shell_sync_root_id(&registration).unwrap();
        register_sync_root(&registration).unwrap();
        let wrong = root.with_extension("other");
        assert!(
            unregister_sync_root_with_account(&wrong, Some(&registration.sync_root_id)).is_err()
        );
        assert!(crate::shell_registration::is_registered(&id).unwrap());
        std::fs::remove_dir(&root).unwrap();
        let trailing = PathBuf::from(format!("{}\\", root.display()));
        unregister_sync_root_with_account(&trailing, Some(&registration.sync_root_id)).unwrap();
        assert!(!crate::shell_registration::is_registered(&id).unwrap());
    }

    #[test]
    fn registration_reuses_shell_id_after_old_root_directory_is_removed() {
        let unique = uuid::Uuid::new_v4();
        let old_root =
            std::env::temp_dir().join(format!("berrykeep-registration-refresh-{unique}"));
        let new_root =
            std::env::temp_dir().join(format!("berrykeep-registration-failure-{unique}"));
        let account = format!("registration-refresh-{unique}");
        let cluster_id = uuid::Uuid::new_v4();
        let old = SyncRootRegistration::new(
            account.clone(),
            "BerryKeep Test",
            &old_root,
            cluster_id,
            None,
        );
        let mut guard = TestSyncRootGuard::new(&old);
        let id = build_shell_sync_root_id(&old).unwrap();
        register_sync_root(&old).unwrap();
        std::fs::remove_dir(&old_root).unwrap();

        let new = SyncRootRegistration::new(
            account.clone(),
            "BerryKeep Test",
            &new_root,
            cluster_id,
            None,
        );
        guard.root_path = new_root.clone();
        register_sync_root(&new).unwrap();
        let actual =
            crate::shell_registration::find_for_unregister(&account, &new_root, false).unwrap();
        assert_eq!(actual.len(), 1, "new path should have one registered ID");
        assert_eq!(
            actual[0].as_hstring().to_string_lossy(),
            id.as_hstring().to_string_lossy()
        );
        assert!(
            crate::shell_registration::find_for_unregister(&account, &old_root, false).is_err()
        );
    }

    #[test]
    fn registration_validation_rejects_empty_inputs() {
        let cluster_id = uuid::Uuid::nil();
        let registration =
            SyncRootRegistration::new("", "BerryKeep", "C:/berrykeep", cluster_id, None);
        assert!(register_sync_root(&registration).is_err());

        let registration = SyncRootRegistration::new("id", "", "C:/berrykeep", cluster_id, None);
        assert!(register_sync_root(&registration).is_err());
    }

    #[test]
    fn shell_write_failure_is_fatal_only_for_a_new_sync_root() {
        let unique = uuid::Uuid::new_v4();
        let sync_root =
            std::env::temp_dir().join(format!("berrykeep-registration-failure-{unique}"));
        let registration = SyncRootRegistration::new(
            format!("registration-failure-{unique}"),
            "BerryKeep Test",
            &sync_root,
            uuid::Uuid::new_v4(),
            None,
        );
        let _guard = TestSyncRootGuard::new(&registration);
        let failed_initial_registration =
            register_sync_root_with_shell_writer(&registration, |_, _, _| {
                Err(anyhow!("injected shell registration failure"))
            });
        assert!(failed_initial_registration.is_err());

        let registered_identity = register_sync_root(&registration)
            .expect("initial sync root registration should succeed");
        let resolution_error = register_sync_root_with_shell_operations(
            &registration,
            || Err(anyhow!("injected ownership resolution failure")),
            |_, _, _| panic!("must not write shell metadata without a verified ID"),
        )
        .unwrap_err();
        assert!(format!("{resolution_error:#}").contains("injected ownership resolution failure"));

        let mut refresh_attempted = false;
        let refreshed_identity =
            register_sync_root_with_shell_writer(&registration, |_, _, identity| {
                refresh_attempted = true;
                assert_eq!(identity, &registered_identity);
                Err(anyhow!("injected shell refresh failure"))
            })
            .expect("shell refresh failure must not prevent existing root startup");
        assert!(refresh_attempted);
        assert_eq!(refreshed_identity, registered_identity);
        assert_eq!(
            load_registered_sync_root_context(&sync_root)
                .expect("existing root should remain readable")
                .expect("existing root must remain registered")
                .identity,
            registered_identity,
        );
    }

    #[test]
    fn registration_refreshes_an_existing_sync_root() {
        let unique = uuid::Uuid::new_v4();
        let sync_root =
            std::env::temp_dir().join(format!("berrykeep-registration-refresh-{unique}"));
        let registration = SyncRootRegistration::new(
            format!("registration-refresh-{unique}"),
            "BerryKeep Test",
            &sync_root,
            uuid::Uuid::new_v4(),
            None,
        );
        let _guard = TestSyncRootGuard::new(&registration);

        let registered_identity = register_sync_root(&registration)
            .expect("initial sync root registration should succeed");

        let shell_sync_root_id =
            build_shell_sync_root_id(&registration).expect("shell sync root id should build");
        write_sync_root_shell_registration(
            &registration,
            &shell_sync_root_id,
            &registered_identity,
            U16String::from_str("C:\\Windows\\System32\\imageres.dll"),
        )
        .expect("test setup should replace the registered icon");
        assert_eq!(
            registered_shell_icon_resource(&shell_sync_root_id)
                .expect("Explorer shell registration should expose the test icon"),
            "C:\\Windows\\System32\\imageres.dll,0",
        );

        let refreshed_identity = register_sync_root(&registration)
            .expect("existing sync root registration should refresh");

        assert_eq!(refreshed_identity, registered_identity);
        assert_eq!(
            registered_shell_icon_resource(&shell_sync_root_id)
                .expect("Explorer shell registration should expose the refreshed icon"),
            format!(
                "{},0",
                current_executable_icon_resource()
                    .expect("current executable icon")
                    .to_string_lossy()
            ),
        );
    }

    fn registered_shell_icon_resource(shell_sync_root_id: &SyncRootId) -> Result<String> {
        let sync_root_id = shell_sync_root_id.as_hstring().to_string_lossy();
        let registry_key = format!(
            r"HKLM\Software\Microsoft\Windows\CurrentVersion\Explorer\SyncRootManager\{sync_root_id}"
        );
        let output = std::process::Command::new("reg.exe")
            .args(["query", &registry_key, "/v", "IconResource"])
            .output()
            .context("failed to query the Explorer sync root registration")?;
        if !output.status.success() {
            return Err(anyhow!(
                "Explorer sync root registration query failed for {sync_root_id}: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }

        let query_output = String::from_utf8_lossy(&output.stdout).replace('\0', "");
        query_output
            .lines()
            .find_map(|line| {
                line.split_once("REG_")
                    .and_then(|(_, value)| value.split_once(char::is_whitespace))
                    .map(|(_, value)| value.trim().to_string())
            })
            .filter(|value| !value.is_empty())
            .ok_or_else(|| anyhow!("Explorer sync root registration has no IconResource value"))
    }

    #[test]
    fn runtime_fetches_hydration_for_known_file() {
        let plan = CfapiActionPlan {
            actions: vec![CfapiAction::HydrateOnDemand {
                object_id: None,
                path: "docs/readme.md".to_string(),
                remote_version: "v7".to_string(),
                remote_content_hash: "h7".to_string(),
                remote_size: None,
                remote_content_fingerprint: None,
                remote_modified_at_unix: None,
                remote_media: None,
            }],
        };

        let runtime = CfapiRuntime::from_action_plan(&plan);
        let hydrated = runtime
            .handle_fetch_data("docs/readme.md", &DemoHydrator)
            .expect("hydration should succeed for known file");

        let payload = String::from_utf8(hydrated).expect("demo hydrator emits utf8 payload");
        assert!(payload.contains("docs/readme.md"));
        assert!(payload.contains("v7"));
    }

    #[test]
    fn runtime_rejects_unknown_file() {
        let runtime = CfapiRuntime::default();
        assert!(
            runtime
                .handle_fetch_data("missing.txt", &DemoHydrator)
                .is_err()
        );
    }

    #[test]
    fn runtime_normalizes_backslash_paths() {
        let plan = CfapiActionPlan {
            actions: vec![CfapiAction::HydrateOnDemand {
                object_id: None,
                path: "docs\\notes.txt".to_string(),
                remote_version: "v3".to_string(),
                remote_content_hash: "h3".to_string(),
                remote_size: None,
                remote_content_fingerprint: None,
                remote_modified_at_unix: None,
                remote_media: None,
            }],
        };

        let runtime = CfapiRuntime::from_action_plan(&plan);
        let hydrated = runtime
            .handle_fetch_data("docs/notes.txt", &DemoHydrator)
            .expect("path normalization should resolve equivalent separators");

        let payload = String::from_utf8(hydrated).expect("demo hydrator emits utf8 payload");
        assert!(payload.contains("docs/notes.txt"));
    }

    #[test]
    fn dehydrate_request_allows_clean_unpinned_in_sync_placeholder() {
        let info = CF_PLACEHOLDER_STANDARD_INFO {
            InSyncState: CF_IN_SYNC_STATE_IN_SYNC,
            PinState: CF_PIN_STATE_UNSPECIFIED,
            ModifiedDataSize: 0,
            ..Default::default()
        };

        assert_eq!(dehydrate_completion_status(&info, false), STATUS_SUCCESS);
    }

    #[test]
    fn dehydrate_request_rejects_pinned_placeholder() {
        let info = CF_PLACEHOLDER_STANDARD_INFO {
            InSyncState: CF_IN_SYNC_STATE_IN_SYNC,
            PinState: CF_PIN_STATE_PINNED,
            ModifiedDataSize: 0,
            ..Default::default()
        };

        assert_eq!(
            dehydrate_completion_status(&info, false),
            STATUS_CLOUD_FILE_PINNED
        );
    }

    #[test]
    fn dehydrate_request_rejects_dirty_or_pending_placeholder() {
        let mut info = CF_PLACEHOLDER_STANDARD_INFO {
            InSyncState: CF_IN_SYNC_STATE_IN_SYNC,
            PinState: CF_PIN_STATE_UNSPECIFIED,
            ModifiedDataSize: 128,
            ..Default::default()
        };
        assert_eq!(
            dehydrate_completion_status(&info, false),
            STATUS_CLOUD_FILE_NOT_IN_SYNC
        );

        info.ModifiedDataSize = 0;
        info.InSyncState = CF_IN_SYNC_STATE_NOT_IN_SYNC;
        assert_eq!(
            dehydrate_completion_status(&info, false),
            STATUS_CLOUD_FILE_NOT_IN_SYNC
        );

        info.InSyncState = CF_IN_SYNC_STATE_IN_SYNC;
        assert_eq!(
            dehydrate_completion_status(&info, true),
            STATUS_CLOUD_FILE_NOT_IN_SYNC
        );
    }

    #[test]
    fn placeholder_sync_state_match_helper_requires_clean_local_data_for_in_sync() {
        let mut info = CF_PLACEHOLDER_STANDARD_INFO {
            InSyncState: CF_IN_SYNC_STATE_IN_SYNC,
            ModifiedDataSize: 0,
            ..Default::default()
        };
        assert!(placeholder_info_matches_desired_sync_state(
            &info,
            DesiredSyncState::InSync
        ));
        assert!(!placeholder_info_matches_desired_sync_state(
            &info,
            DesiredSyncState::NotInSync
        ));

        info.ModifiedDataSize = 128;
        assert!(!placeholder_info_matches_desired_sync_state(
            &info,
            DesiredSyncState::InSync
        ));

        info.ModifiedDataSize = 0;
        info.InSyncState = CF_IN_SYNC_STATE_NOT_IN_SYNC;
        assert!(placeholder_info_matches_desired_sync_state(
            &info,
            DesiredSyncState::NotInSync
        ));
        assert!(!placeholder_info_matches_desired_sync_state(
            &info,
            DesiredSyncState::InSync
        ));
    }

    #[test]
    fn reconcile_sync_states_maps_plan_actions_to_expected_targets() {
        let plan = CfapiActionPlan {
            actions: vec![
                CfapiAction::EnsureDirectory {
                    object_id: None,
                    path: "docs".to_string(),
                    remote_version: None,
                },
                CfapiAction::EnsurePlaceholder {
                    object_id: None,
                    path: "docs/readme.md".to_string(),
                    remote_version: "v1".to_string(),
                    remote_content_hash: "h1".to_string(),
                    remote_size: None,
                    remote_content_fingerprint: None,
                    remote_modified_at_unix: None,
                    remote_media: None,
                },
                CfapiAction::HydrateOnDemand {
                    object_id: None,
                    path: "docs/photo.jpg".to_string(),
                    remote_version: "v2".to_string(),
                    remote_content_hash: "h2".to_string(),
                    remote_size: None,
                    remote_content_fingerprint: None,
                    remote_modified_at_unix: None,
                    remote_media: None,
                },
                CfapiAction::QueueUploadOnClose {
                    path: "draft.txt".to_string(),
                    local_version: Some("local".to_string()),
                },
                CfapiAction::MarkConflict {
                    object_id: None,
                    path: "conflict.txt".to_string(),
                    local_version: Some("local".to_string()),
                    remote_version: Some("remote".to_string()),
                    remote_content_hash: Some("hr".to_string()),
                    remote_size: None,
                    remote_content_fingerprint: None,
                    remote_modified_at_unix: None,
                    remote_media: None,
                },
            ],
        };

        let temp_root =
            std::env::temp_dir().join(format!("berrykeep-sync-state-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&temp_root).expect("temp root should be created");
        let stats = reconcile_sync_states(&temp_root, &plan);

        assert_eq!(stats.marked_in_sync, 0);
        assert_eq!(stats.marked_not_in_sync, 0);
        assert_eq!(stats.marked_directories_in_sync, 0);
        assert_eq!(stats.marked_directories_not_in_sync, 0);
        assert_eq!(stats.skipped_missing, 5);
        assert_eq!(stats.skipped_non_placeholder, 0);
        assert_eq!(stats.failed, 0);

        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[test]
    fn apply_action_plan_creates_remote_placeholder_with_in_sync_baseline() {
        let unique = uuid::Uuid::new_v4();
        let sync_root =
            std::env::temp_dir().join(format!("berrykeep-apply-action-plan-placeholder-{unique}"));
        let registration = SyncRootRegistration::new(
            format!("test-sync-root-{unique}"),
            "BerryKeep Test",
            &sync_root,
            uuid::Uuid::new_v4(),
            None,
        );
        let _guard = TestSyncRootGuard::new(&registration);
        let registered_identity =
            register_sync_root(&registration).expect("sync root registration should succeed");

        let plan = CfapiActionPlan {
            actions: vec![CfapiAction::EnsurePlaceholder {
                object_id: Some("obj-movie".to_string()),
                path: "videos/movie.mkv".to_string(),
                remote_version: "v1".to_string(),
                remote_content_hash: "h1".to_string(),
                remote_size: Some(10_000),
                remote_content_fingerprint: Some("cfp-remote-movie".to_string()),
                remote_modified_at_unix: Some(1_723_456_789),
                remote_media: Some(NamespaceMediaMetadata {
                    media_type: Some("video".to_string()),
                    mime_type: Some("video/x-matroska".to_string()),
                    width: Some(1_920),
                    height: Some(1_080),
                    duration_millis: Some(42_125),
                    ..Default::default()
                }),
            }],
        };

        apply_action_plan(
            &sync_root,
            &plan,
            registered_identity.provider_instance_id,
            true,
        )
        .expect("apply_action_plan should create placeholder");

        let placeholder_path = sync_root.join("videos\\movie.mkv");
        let file = open_sync_path(&placeholder_path, false)
            .expect("created placeholder should be reopenable");
        let info = cf_get_placeholder_standard_info_with_identity(&file)
            .expect("placeholder identity should be available");
        let decoded = decode_placeholder_file_identity(info.file_identity())
            .expect("created placeholder identity should decode");

        assert_eq!(
            decoded.remote_content_fingerprint.as_deref(),
            Some("cfp-remote-movie")
        );
        assert_eq!(
            decoded.in_sync_content_fingerprint.as_deref(),
            Some("cfp-remote-movie")
        );
        assert_eq!(decoded.remote_modified_at_unix, Some(1_723_456_789));
        assert_eq!(
            decoded.remote_media.as_ref().and_then(|media| media.width),
            Some(1_920)
        );
        assert_eq!(
            std::fs::metadata(&placeholder_path)
                .expect("placeholder metadata should be readable")
                .last_write_time(),
            unix_seconds_to_windows_file_time(1_723_456_789).unwrap() as u64
        );

        let encoded =
            std::str::from_utf8(info.file_identity()).expect("placeholder identity should be utf8");
        assert!(encoded.lines().any(|line| line == "if=cfp-remote-movie"));
        assert!(encoded.lines().any(|line| line == "cf=cfp-remote-movie"));
    }

    #[test]
    fn apply_action_plan_refuses_ambiguous_paths_for_one_object_id() {
        let unique = uuid::Uuid::new_v4();
        let sync_root = std::env::temp_dir().join(format!(
            "berrykeep-apply-action-plan-ambiguous-object-{unique}"
        ));
        let registration = SyncRootRegistration::new(
            format!("test-sync-root-{unique}"),
            "BerryKeep Test",
            &sync_root,
            uuid::Uuid::new_v4(),
            None,
        );
        let _guard = TestSyncRootGuard::new(&registration);
        let registered_identity =
            register_sync_root(&registration).expect("sync root registration should succeed");
        let action = |path: &str| CfapiAction::EnsurePlaceholder {
            object_id: Some("obj-ambiguous".to_string()),
            path: path.to_string(),
            remote_version: "v1".to_string(),
            remote_content_hash: "h1".to_string(),
            remote_size: Some(1),
            remote_content_fingerprint: None,
            remote_modified_at_unix: None,
            remote_media: None,
        };

        apply_action_plan(
            &sync_root,
            &CfapiActionPlan {
                actions: vec![action("first.txt"), action("second.txt")],
            },
            registered_identity.provider_instance_id,
            true,
        )
        .expect("ambiguous plan should be conservatively ignored");

        assert!(!sync_root.join("first.txt").exists());
        assert!(!sync_root.join("second.txt").exists());
    }

    #[test]
    fn apply_action_plan_does_not_duplicate_existing_object_at_new_path() {
        let unique = uuid::Uuid::new_v4();
        let sync_root = std::env::temp_dir().join(format!(
            "berrykeep-apply-action-plan-existing-object-{unique}"
        ));
        let registration = SyncRootRegistration::new(
            format!("test-sync-root-{unique}"),
            "BerryKeep Test",
            &sync_root,
            uuid::Uuid::new_v4(),
            None,
        );
        let _guard = TestSyncRootGuard::new(&registration);
        let registered_identity =
            register_sync_root(&registration).expect("sync root registration should succeed");
        let action = |path: &str| CfapiAction::EnsurePlaceholder {
            object_id: Some("obj-stable".to_string()),
            path: path.to_string(),
            remote_version: "v1".to_string(),
            remote_content_hash: "h1".to_string(),
            remote_size: Some(1),
            remote_content_fingerprint: None,
            remote_modified_at_unix: None,
            remote_media: None,
        };

        apply_action_plan(
            &sync_root,
            &CfapiActionPlan {
                actions: vec![action("old/place.txt")],
            },
            registered_identity.provider_instance_id,
            true,
        )
        .expect("initial placeholder should be created");
        apply_action_plan(
            &sync_root,
            &CfapiActionPlan {
                actions: vec![action("new/place.txt")],
            },
            registered_identity.provider_instance_id,
            true,
        )
        .expect("duplicate object plan should be conservatively ignored");

        assert!(sync_root.join("old/place.txt").exists());
        assert!(!sync_root.join("new/place.txt").exists());
    }

    #[test]
    fn close_completion_ignores_provider_originated_callbacks() {
        let sync_root = std::env::temp_dir().join(format!(
            "berrykeep-close-completion-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&sync_root).expect("sync root should be created");
        let full_path = sync_root.join("notes.txt");
        std::fs::write(&full_path, b"provider callback should be ignored")
            .expect("test file should be written");

        let runtime = Arc::new(CfapiRuntime::default());
        let upload_debounce = Arc::new(UploadDebounceState::default());
        let uploader = Arc::new(DemoUploader);
        let callback_context = CallbackContext {
            sync_root: sync_root.clone(),
            runtime: runtime.clone(),
            hydrator: Box::new(DemoHydrator),
            hydrated_once_paths: Mutex::new(HashSet::new()),
            paths_by_file_id: Mutex::new(HashMap::new()),
            fetch_cancellations: Mutex::new(HashMap::new()),
            active_hydration_counts: Mutex::new(HashMap::new()),
            fetch_execution_gate: Arc::new(FetchExecutionGate::default()),
            fetch_worker_pool: Arc::new(
                FetchWorkerPool::new(1).expect("fetch worker should start"),
            ),
            upload_worker: Arc::new(UploadWorkerContext {
                sync_root: sync_root.clone(),
                provider_instance_id: uuid::Uuid::new_v4(),
                runtime,
                uploader,
                upload_gate: Arc::new(UploadConcurrencyGate::new(1)),
            }),
            upload_debounce: upload_debounce.clone(),
        };

        let normalized_path = full_path
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect::<Vec<u16>>();
        let image_path = std::env::current_exe()
            .expect("current exe should resolve")
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect::<Vec<u16>>();
        let command_line = image_path.clone();

        let mut process_info = CF_PROCESS_INFO {
            StructSize: size_of::<CF_PROCESS_INFO>() as u32,
            ProcessId: std::process::id(),
            ImagePath: image_path.as_ptr(),
            PackageName: null(),
            ApplicationId: null(),
            CommandLine: command_line.as_ptr(),
            SessionId: 0,
        };
        let callback_info = CF_CALLBACK_INFO {
            StructSize: size_of::<CF_CALLBACK_INFO>() as u32,
            FileId: 42,
            NormalizedPath: normalized_path.as_ptr(),
            ProcessInfo: &mut process_info,
            ..Default::default()
        };

        handle_callback_file_close_completion(
            &callback_info,
            &callback_context,
            CloseCompletionCallbackParams { flags: 0 },
        );

        let snapshot = upload_debounce.debug_snapshot_for_path("notes.txt", 8);
        assert_eq!(
            snapshot.pending_count,
            0,
            "provider-originated close callback should not schedule debounce work: {}",
            snapshot.to_log_string()
        );

        let _ = std::fs::remove_dir_all(sync_root);
    }

    #[test]
    fn fetch_callback_identity_distinguishes_subranges_with_same_request() {
        let callback_info = CF_CALLBACK_INFO {
            StructSize: size_of::<CF_CALLBACK_INFO>() as u32,
            RequestKey: 77,
            TransferKey: 77,
            FileId: 11,
            ..Default::default()
        };

        let first = fetch_callback_identity(&callback_info, 65536, 4096);
        let second = fetch_callback_identity(&callback_info, 69632, 61440);

        assert_ne!(first, second);
        assert_eq!(first.request_identity, second.request_identity);
    }

    #[test]
    fn queued_fetch_cancellation_is_registered_before_worker_execution() {
        let sync_root = std::env::temp_dir().join(format!(
            "berrykeep-queued-fetch-cancellation-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&sync_root).expect("sync root should be created");
        let runtime = Arc::new(CfapiRuntime::default());
        let context = CallbackContext {
            sync_root: sync_root.clone(),
            runtime: runtime.clone(),
            hydrator: Box::new(DemoHydrator),
            hydrated_once_paths: Mutex::new(HashSet::new()),
            paths_by_file_id: Mutex::new(HashMap::new()),
            fetch_cancellations: Mutex::new(HashMap::new()),
            active_hydration_counts: Mutex::new(HashMap::new()),
            fetch_execution_gate: Arc::new(FetchExecutionGate::default()),
            fetch_worker_pool: Arc::new(
                FetchWorkerPool::new(1).expect("fetch worker should start"),
            ),
            upload_worker: Arc::new(UploadWorkerContext {
                sync_root: sync_root.clone(),
                provider_instance_id: uuid::Uuid::new_v4(),
                runtime,
                uploader: Arc::new(DemoUploader),
                upload_gate: Arc::new(UploadConcurrencyGate::new(1)),
            }),
            upload_debounce: Arc::new(UploadDebounceState::default()),
        };
        let callback_info = CF_CALLBACK_INFO {
            StructSize: size_of::<CF_CALLBACK_INFO>() as u32,
            RequestKey: 91,
            ..Default::default()
        };
        let fetch_data = FetchDataCallbackParams {
            flags: 0,
            required_file_offset: 4_096,
            required_length: 8_192,
            optional_file_offset: 0,
            optional_length: 0,
            last_dehydration_reason: 0,
            last_dehydration_time: 0,
        };

        let cancel_flag = context.register_fetch_cancellation(&callback_info, fetch_data);
        handle_callback_cancel_fetch_data(
            &callback_info,
            &context,
            CancelFetchDataCallbackParams {
                file_offset: 4_096,
                length: 8_192,
            },
        );

        assert!(
            cancel_flag.load(Ordering::SeqCst),
            "a cancellation received while queued must be visible to the worker"
        );
        context.unregister_fetch_cancellation(&callback_info, fetch_data);
        assert!(
            context
                .fetch_cancellations
                .lock()
                .expect("fetch cancellation lock should not be poisoned")
                .is_empty(),
            "completed or rejected work must release its cancellation entry"
        );

        let _ = std::fs::remove_dir_all(sync_root);
    }

    #[test]
    fn fetch_execution_gate_serializes_same_file_callbacks() {
        let gate = Arc::new(FetchExecutionGate::default());
        let ready = Arc::new(Barrier::new(3));
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..2 {
            let gate = gate.clone();
            let ready = ready.clone();
            let active = active.clone();
            let max_active = max_active.clone();
            handles.push(thread::spawn(move || {
                ready.wait();
                let _guard = gate.acquire_for_file_range(42, 0, || None);
                let now_active = active.fetch_add(1, Ordering::SeqCst) + 1;
                max_active.fetch_max(now_active, Ordering::SeqCst);
                thread::sleep(Duration::from_millis(40));
                active.fetch_sub(1, Ordering::SeqCst);
            }));
        }

        ready.wait();
        for handle in handles {
            handle.join().expect("worker should complete");
        }

        assert_eq!(
            max_active.load(Ordering::SeqCst),
            1,
            "same-file fetch callbacks should not overlap"
        );
    }

    #[test]
    fn fetch_execution_gate_prefers_hydration_frontier_before_later_offset() {
        let gate = Arc::new(FetchExecutionGate::default());
        let frontier = Arc::new(AtomicU64::new(262_144));
        let execution_order = Arc::new(Mutex::new(Vec::new()));

        let later_gate = gate.clone();
        let later_frontier = frontier.clone();
        let later_order = execution_order.clone();
        let later = thread::spawn(move || {
            let _guard = later_gate.acquire_for_file_range(42, 266_240, || {
                Some(later_frontier.load(Ordering::SeqCst))
            });
            later_order
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push("later");
            later_frontier.store(327_680, Ordering::SeqCst);
        });

        thread::sleep(Duration::from_millis(5));

        let earlier_gate = gate.clone();
        let earlier_frontier = frontier.clone();
        let earlier_order = execution_order.clone();
        let earlier = thread::spawn(move || {
            let _guard = earlier_gate.acquire_for_file_range(42, 262_144, || {
                Some(earlier_frontier.load(Ordering::SeqCst))
            });
            earlier_order
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push("earlier");
            earlier_frontier.store(266_240, Ordering::SeqCst);
        });

        earlier.join().expect("earlier worker should complete");
        later.join().expect("later worker should complete");

        assert_eq!(
            execution_order
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .as_slice(),
            ["earlier", "later"],
            "later offset should wait for the current hydration frontier"
        );
    }

    #[test]
    fn fetch_execution_gate_allows_random_access_after_grace_period() {
        let gate = Arc::new(FetchExecutionGate::default());
        let frontier = Arc::new(AtomicU64::new(0));
        let started = Instant::now();
        let _guard =
            gate.acquire_for_file_range(42, 262_144, || Some(frontier.load(Ordering::SeqCst)));
        let waited = started.elapsed();
        assert!(
            waited >= FETCH_OUT_OF_ORDER_GRACE,
            "later offset should wait briefly for a lower frontier request (waited {:?})",
            waited
        );
        assert!(
            waited < Duration::from_secs(1),
            "later offset should not deadlock when no lower frontier request arrives (waited {:?})",
            waited
        );
    }

    #[test]
    fn fetch_data_transfer_range_uses_optional_hint_for_small_implicit_reads() {
        let required = RequestedRange {
            offset: 128 * 1024,
            length: 64 * 1024,
        };
        let optional = RequestedRange {
            offset: 0,
            length: 512 * 1024,
        };

        assert_eq!(
            select_fetch_data_transfer_range(required, optional, 0),
            optional
        );
    }

    #[test]
    fn fetch_data_transfer_range_keeps_required_range_for_explicit_hydration() {
        let required = RequestedRange {
            offset: 128 * 1024,
            length: 64 * 1024,
        };
        let optional = RequestedRange {
            offset: 0,
            length: 512 * 1024,
        };

        assert_eq!(
            select_fetch_data_transfer_range(
                required,
                optional,
                CF_CALLBACK_FETCH_DATA_FLAG_EXPLICIT_HYDRATION,
            ),
            required
        );
    }

    #[test]
    fn fetch_data_transfer_range_ignores_oversized_or_non_covering_optional_hints() {
        let required = RequestedRange {
            offset: 128 * 1024,
            length: 64 * 1024,
        };
        let oversized_optional = RequestedRange {
            offset: 0,
            length: MAX_OPTIONAL_FETCH_TRANSFER_LENGTH_BYTES + 1,
        };
        let non_covering_optional = RequestedRange {
            offset: required.offset + 4 * 1024,
            length: 32 * 1024,
        };

        assert_eq!(
            select_fetch_data_transfer_range(required, oversized_optional, 0),
            required
        );
        assert_eq!(
            select_fetch_data_transfer_range(required, non_covering_optional, 0),
            required
        );
    }
}
