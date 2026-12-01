use std::collections::{HashMap, HashSet};
use std::os::windows::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod root_probe;
mod startup;
pub(crate) use root_probe::RootProbeContext;
mod work;
pub(crate) use work::{CfapiWork, ResolutionStrategy};

use crate::adapter::{CfapiAction, CfapiActionPlan};
use crate::auth::is_internal_client_identity_relative_path;
use crate::cfapi::{
    cf_dehydrate_placeholder_with_oplock, cf_get_placeholder_standard_info_with_identity,
    cf_hydrate_placeholder, cf_set_in_sync_metadata_only, cf_set_in_sync_with_usn,
    cf_set_not_in_sync, cf_set_not_in_sync_metadata_only, describe_path_state, open_sync_path,
    path_is_placeholder, path_placeholder_state, try_convert_materialized_file,
};
use crate::cfapi_safe_wrap::local_file_identity_for_path;
use crate::connection_config::is_internal_connection_bootstrap_relative_path;
use crate::helpers::{
    decode_placeholder_file_identity, error_chain_has_win32_hresult, normalize_path,
    path_to_relative,
};
use crate::hydration_control::is_active_hydration_marked;
use crate::placeholder_metadata::{
    RemoteObjectReconcileReport, promote_remote_to_in_sync_content_baseline,
    record_in_sync_local_file_state, record_uploaded_object_state,
};
#[cfg(test)]
use crate::runtime::UploadReceipt;
use crate::runtime::{ObjectRenameReceipt, Uploader, is_remote_mutation_conflict};
use crate::snapshot_cache::is_internal_remote_snapshot_relative_path;
use windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION;
use windows_sys::Win32::Storage::CloudFilters::{
    CF_IN_SYNC_STATE_IN_SYNC, CF_PIN_STATE_PINNED, CF_PIN_STATE_UNPINNED,
    CF_PLACEHOLDER_STATE_NO_STATES, CF_PLACEHOLDER_STATE_PARTIAL, CF_PLACEHOLDER_STATE_PLACEHOLDER,
};

const DEHYDRATE_SHARING_VIOLATION_MAX_RETRIES: usize = 8;
const DEHYDRATE_SHARING_VIOLATION_RETRY_DELAY_MS: u64 = 250;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct LocalFileIdentity {
    volume_serial_number: u32,
    file_index: u64,
}

impl LocalFileIdentity {
    fn from_path(path: &std::path::Path) -> Option<Self> {
        let (volume_serial_number, file_index) = local_file_identity_for_path(path).ok()?;
        Some(Self {
            volume_serial_number,
            file_index,
        })
    }
}

#[derive(Clone, Debug)]
struct ObservedEntry {
    is_dir: bool,
    is_placeholder: bool,
    placeholder_identity_path: Option<String>,
    placeholder_object_id: Option<String>,
    placeholder_revision: Option<String>,
    placeholder_state: Option<PlaceholderSnapshot>,
    placeholder_inspection_error: Option<String>,
    provider_hydration_active: bool,
    materialized_file: Option<MaterializedFileSnapshot>,
}

impl ObservedEntry {
    fn to_log_string(&self) -> String {
        let placeholder_state = self
            .placeholder_state
            .map(|state| state.to_log_string())
            .unwrap_or_else(|| String::from("none"));
        let placeholder_identity_path = self
            .placeholder_identity_path
            .clone()
            .unwrap_or_else(|| String::from("none"));
        let placeholder_object_id = self.placeholder_object_id.as_deref().unwrap_or("none");
        let placeholder_revision = self.placeholder_revision.as_deref().unwrap_or("none");
        let placeholder_inspection_error = self
            .placeholder_inspection_error
            .as_deref()
            .unwrap_or("none");
        let materialized_file = self
            .materialized_file
            .map(|snapshot| snapshot.to_log_string())
            .unwrap_or_else(|| String::from("none"));
        format!(
            "dir={} placeholder={} placeholder_path={} object_id={} revision={} placeholder_probe={} placeholder_inspection_error={} hydration_active={} materialized={}",
            self.is_dir,
            self.is_placeholder,
            placeholder_identity_path,
            placeholder_object_id,
            placeholder_revision,
            placeholder_state,
            placeholder_inspection_error,
            self.provider_hydration_active,
            materialized_file,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct PriorPath {
    is_dir: bool,
    object_id: Option<String>,
    revision: Option<String>,
}

impl PriorPath {
    fn from_observed(entry: &ObservedEntry) -> Self {
        Self {
            is_dir: entry.is_dir,
            object_id: entry.placeholder_object_id.clone(),
            revision: entry.placeholder_revision.clone(),
        }
    }

    fn advance(
        entry: &ObservedEntry,
        previous: Option<&Self>,
        retain_materialized_upload_identity: bool,
    ) -> Self {
        let mut next = Self::from_observed(entry);
        if next.object_id.is_none()
            && next.revision.is_none()
            && (entry.placeholder_inspection_error.is_some()
                || (retain_materialized_upload_identity && !entry.is_placeholder))
            && let Some(previous) = previous.filter(|previous| previous.is_dir == entry.is_dir)
        {
            next.object_id.clone_from(&previous.object_id);
            next.revision.clone_from(&previous.revision);
        }
        next
    }

    fn to_log_string(&self) -> String {
        format!(
            "dir={} object_id={} revision={}",
            self.is_dir,
            self.object_id.as_deref().unwrap_or("none"),
            self.revision.as_deref().unwrap_or("none"),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MaterializedFileSnapshot {
    local_file_identity: Option<LocalFileIdentity>,
    len: u64,
    last_write_time: u64,
}

impl MaterializedFileSnapshot {
    fn to_log_string(self) -> String {
        let local_file_identity = self
            .local_file_identity
            .map(|identity| {
                format!(
                    "{:08x}:{:016x}",
                    identity.volume_serial_number, identity.file_index
                )
            })
            .unwrap_or_else(|| String::from("none"));
        format!(
            "file_id={} len={} last_write={}",
            local_file_identity, self.len, self.last_write_time
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum UploadObservation {
    Placeholder {
        object_id: Option<String>,
        revision: Option<String>,
        on_disk_data_size: i64,
        modified_data_size: i64,
        in_sync_state: i32,
    },
    Materialized(MaterializedFileSnapshot),
}

impl UploadObservation {
    fn from_observed(entry: &ObservedEntry) -> Option<Self> {
        if entry.placeholder_inspection_error.is_some() {
            return None;
        }
        if entry.is_dir {
            return None;
        }
        if !entry.is_placeholder {
            return entry.materialized_file.map(Self::Materialized);
        }
        let state = entry.placeholder_state?;
        Some(Self::Placeholder {
            object_id: entry.placeholder_object_id.clone(),
            revision: entry.placeholder_revision.clone(),
            on_disk_data_size: state.on_disk_data_size,
            modified_data_size: state.modified_data_size,
            in_sync_state: state.in_sync_state,
        })
    }

    fn advance(entry: &ObservedEntry, previous: Option<&Self>) -> Option<Self> {
        if entry.placeholder_inspection_error.is_some() {
            previous.cloned()
        } else {
            Self::from_observed(entry)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HydrationObservation {
    eligible: bool,
    provider_hydration_active: bool,
    on_disk_data_size: i64,
}

impl HydrationObservation {
    fn from_observed(entry: &ObservedEntry) -> Option<Self> {
        let state = entry.placeholder_state?;
        Some(Self {
            eligible: state.should_hydrate(),
            provider_hydration_active: entry.provider_hydration_active,
            on_disk_data_size: state.on_disk_data_size,
        })
    }

    fn advance(entry: &ObservedEntry, previous: Option<Self>) -> Option<Self> {
        if entry.placeholder_inspection_error.is_some() {
            previous
        } else {
            Self::from_observed(entry)
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct LocalRenamePair {
    from_path: String,
    to_path: String,
    detection: &'static str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PlaceholderSnapshot {
    on_disk_data_size: i64,
    modified_data_size: i64,
    in_sync_state: i32,
    pin_state: i32,
    is_partial: bool,
}

impl PlaceholderSnapshot {
    fn from_info(
        info: &windows_sys::Win32::Storage::CloudFilters::CF_PLACEHOLDER_STANDARD_INFO,
        placeholder_state_bits: u32,
    ) -> Self {
        Self {
            on_disk_data_size: info.OnDiskDataSize,
            modified_data_size: info.ModifiedDataSize,
            in_sync_state: info.InSyncState,
            pin_state: info.PinState,
            is_partial: (placeholder_state_bits & CF_PLACEHOLDER_STATE_PARTIAL) != 0,
        }
    }

    fn should_dehydrate(self) -> bool {
        self.pin_state == CF_PIN_STATE_UNPINNED
            && self.in_sync_state == CF_IN_SYNC_STATE_IN_SYNC
            && self.modified_data_size == 0
            && self.on_disk_data_size > 0
    }

    fn should_hydrate(self) -> bool {
        self.pin_state == CF_PIN_STATE_PINNED
            && self.in_sync_state == CF_IN_SYNC_STATE_IN_SYNC
            && self.modified_data_size == 0
            && self.is_partial
    }

    fn to_log_string(self) -> String {
        format!(
            "on_disk={} modified={} in_sync={} pin={} partial={}",
            self.on_disk_data_size,
            self.modified_data_size,
            self.in_sync_state,
            self.pin_state,
            self.is_partial
        )
    }
}

fn should_schedule_placeholder_hydration(
    previous: Option<HydrationObservation>,
    current: HydrationObservation,
) -> bool {
    if !current.eligible || current.provider_hydration_active {
        return false;
    }

    let Some(previous) = previous else {
        return true;
    };

    !previous.eligible
        || previous.provider_hydration_active
        || previous.on_disk_data_size != current.on_disk_data_size
}

fn placeholder_has_uploadable_local_content(state: PlaceholderSnapshot) -> bool {
    state.modified_data_size != 0
        || (!state.is_partial && state.in_sync_state != CF_IN_SYNC_STATE_IN_SYNC)
}

fn update_cfapi_inspection_failure_state(
    failures: &mut HashSet<String>,
    path: &str,
    failed: bool,
) -> bool {
    if failed {
        failures.insert(path.to_string())
    } else {
        failures.remove(path);
        false
    }
}

pub struct SyncRootMonitor {
    name: String,
    sync_root: PathBuf,
    provider_instance_id: uuid::Uuid,
    uploader: Arc<dyn Uploader>,
    // Historical path/object identity is retained only for create, rename, and
    // delete detection. Current CFAPI state is never inferred from this map.
    prior_paths: HashMap<String, PriorPath>,
    // Upload observations debounce already-handled local changes. Whether a
    // placeholder may be read is decided exclusively from its current CFAPI
    // state before this history is consulted.
    upload_observations: HashMap<String, UploadObservation>,
    // Explicit hydration needs edge/progress detection so a seeded pinned
    // placeholder is not hydrated merely because the provider restarted.
    hydration_observations: HashMap<String, HydrationObservation>,
    // Transient transport failures are workflow state, not fake filesystem
    // history. Keep their retry intent separate from observation baselines.
    pending_uploads: HashSet<String>,
    // Diagnostics for an unavailable current CFAPI inspection are emitted
    // only on the failure edge, not on every monitor walk.
    unavailable_cfapi_inspections: HashSet<String>,
    work: CfapiWork,
    startup_prepared: bool,
    dehydrations_in_flight: Arc<Mutex<HashSet<String>>>,
    hydrations_in_flight: Arc<Mutex<HashSet<String>>>,
    remote_applied_tracker: RemoteAppliedTracker,
    refresh_gate: Arc<Mutex<()>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct DehydrateScanSummary {
    total_entries: usize,
    pinned_count: usize,
    unpinned_count: usize,
    probed_placeholder_count: usize,
    hydrate_eligible_count: usize,
    eligible_count: usize,
}

#[derive(Debug, Default)]
struct SnapshotEntries {
    entries: HashMap<String, ObservedEntry>,
    walk_error_count: usize,
    walk_error_samples: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct RemoteAppliedTracker {
    directories: Arc<Mutex<HashSet<String>>>,
    removed_files: Arc<Mutex<HashSet<String>>>,
    created_files: Arc<Mutex<HashSet<String>>>,
}

impl RemoteAppliedTracker {
    pub fn record_plan(&self, plan: &CfapiActionPlan) {
        let mut directories = self
            .directories
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        for action in &plan.actions {
            match action {
                CfapiAction::EnsureDirectory { path, .. } => {
                    record_remote_applied_directory(path, &mut directories);
                }
                CfapiAction::EnsurePlaceholder { path, .. }
                | CfapiAction::HydrateOnDemand { path, .. } => {
                    for parent in parent_directories_for_path(path) {
                        record_remote_applied_directory(&parent, &mut directories);
                    }
                }
                CfapiAction::QueueUploadOnClose { .. } | CfapiAction::MarkConflict { .. } => {}
            }
        }
    }

    pub fn record_reconcile_report(&self, report: &RemoteObjectReconcileReport) {
        let mut removed_files = self
            .removed_files
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        removed_files.extend(report.deleted_paths.iter().cloned());
        removed_files.extend(report.renamed_paths.keys().cloned());

        let mut created_files = self
            .created_files
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        created_files.extend(report.renamed_paths.values().cloned());
    }

    fn take_directory_suppression(&self, path: &str) -> bool {
        let normalized = normalize_monitor_relative_path(path);
        if normalized.is_empty() {
            return false;
        }

        self.directories
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&normalized)
    }

    fn take_file_removal_suppression(&self, path: &str) -> bool {
        self.removed_files
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&normalize_monitor_relative_path(path))
    }

    fn take_file_creation_suppression(&self, path: &str) -> bool {
        self.created_files
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&normalize_monitor_relative_path(path))
    }
}

pub(crate) fn journal_path(
    sync_root: &std::path::Path,
    identity: &crate::sync_root_identity::SyncRootIdentity,
) -> PathBuf {
    let prefix = crate::sync_root_identity::normalize_prefix(Some(&identity.prefix));
    let profile = blake3::hash(format!("{}:{prefix}", identity.cluster_id).as_bytes()).to_hex();
    crate::local_state::local_appdata_sync_root_state_dir(sync_root).join(format!(
        "sync-work-{}-{profile}.sqlite",
        identity.provider_instance_id
    ))
}

impl SyncRootMonitor {
    #[cfg(test)]
    pub fn new(
        name: &str,
        sync_root: PathBuf,
        provider_instance_id: uuid::Uuid,
        uploader: Arc<dyn Uploader>,
    ) -> Self {
        Self::from_store(
            name,
            sync_root,
            provider_instance_id,
            uploader,
            sync_agent_core::sync_work::WorkStore::open(":memory:").expect("test work journal"),
        )
        .expect("test monitor")
    }

    pub(crate) fn open(
        name: &str,
        sync_root: PathBuf,
        identity: &crate::sync_root_identity::SyncRootIdentity,
        uploader: Arc<dyn Uploader>,
    ) -> anyhow::Result<Self> {
        let path = journal_path(&sync_root, identity);
        let mut monitor = Self::from_store(
            name,
            sync_root,
            identity.provider_instance_id,
            uploader.clone(),
            sync_agent_core::sync_work::WorkStore::open_for_executor(path)?,
        )?;
        monitor.uploader = Arc::new(work::JournaledUploader {
            inner: uploader,
            work: monitor.work.clone(),
        });
        Ok(monitor)
    }

    fn from_store(
        name: &str,
        sync_root: PathBuf,
        provider_instance_id: uuid::Uuid,
        uploader: Arc<dyn Uploader>,
        store: sync_agent_core::sync_work::WorkStore,
    ) -> anyhow::Result<Self> {
        let tracker = RemoteAppliedTracker::default();
        let work = CfapiWork::new(
            sync_root.clone(),
            provider_instance_id,
            store,
            tracker.clone(),
        )?;
        Ok(Self {
            name: name.to_owned(),
            sync_root,
            provider_instance_id,
            uploader,
            prior_paths: work.prior(),
            upload_observations: HashMap::new(),
            hydration_observations: HashMap::new(),
            pending_uploads: work.pending_uploads()?,
            unavailable_cfapi_inspections: HashSet::new(),
            work,
            startup_prepared: false,
            dehydrations_in_flight: Arc::new(Mutex::new(HashSet::new())),
            hydrations_in_flight: Arc::new(Mutex::new(HashSet::new())),
            remote_applied_tracker: tracker,
            refresh_gate: Arc::new(Mutex::new(())),
        })
    }

    pub(crate) fn uploader(&self) -> Arc<dyn Uploader> {
        self.uploader.clone()
    }

    pub(crate) fn work(&self) -> CfapiWork {
        self.work.clone()
    }

    /// Recover local intent from the persisted namespace BEFORE remote reconciliation
    /// can materialize an older snapshot over a deletion or move.
    pub(crate) fn prepare_startup(&mut self) -> anyhow::Result<()> {
        self.work.quarantine_unsupported()?;
        self.work.recover_upload_observations()?;
        self.work.drain_upload_receipts()?;
        self.work.drain_remote_namespace()?;
        if self.work.remote_namespace_protection()?.unknown {
            return Ok(());
        }
        self.work.drain_resolutions(self.uploader.as_ref())?;
        self.merge_durable_prior()?;
        let observation_root = self.sync_root.clone();
        let probes = RootProbeContext::new(&observation_root);
        let snapshot = snapshot_entries_under_with_context(&self.sync_root, &probes);
        let mut current = snapshot.entries;
        let previous = self.prior_paths.clone();
        self.stage_local_uploads(&mut current, snapshot.walk_error_count == 0, &probes)?;
        if snapshot.walk_error_count == 0 {
            self.work.cancel_missing_uploads(&current)?;
            let renamed = self.handle_local_object_renames(&mut current)?;
            self.handle_deleted_entries(&mut current, &renamed)?;
            self.prior_paths = self.observed_prior_paths(&current);
        } else {
            let mut retained = self.prior_paths.clone();
            retained.extend(self.observed_prior_paths(&current));
            self.prior_paths = retained;
        }
        if !self.startup_prepared {
            self.upload_observations = current
                .iter()
                .filter(|(_, entry)| entry.is_placeholder)
                .filter_map(|(path, entry)| {
                    UploadObservation::advance(entry, None).map(|state| (path.clone(), state))
                })
                .collect();
            self.hydration_observations = current
                .iter()
                .filter_map(|(path, entry)| {
                    HydrationObservation::advance(entry, None).map(|state| (path.clone(), state))
                })
                .collect();
            self.startup_prepared = true;
        }
        self.work.persist_prior(&previous, &self.prior_paths)
    }

    pub fn remote_applied_tracker(&self) -> RemoteAppliedTracker {
        self.remote_applied_tracker.clone()
    }

    pub fn refresh_gate(&self) -> Arc<Mutex<()>> {
        self.refresh_gate.clone()
    }

    #[cfg(test)]
    pub fn run(&mut self) {
        loop {
            self.walk();
            std::thread::sleep(Duration::from_secs(5));
        }
    }

    #[cfg(test)]
    pub fn seed_seen(&mut self) {
        let snapshot = self.snapshot_entries();
        if snapshot.walk_error_count != 0 {
            tracing::info!(
                "{}: seed_seen captured partial snapshot due to {} walk errors sample={:?}",
                self.name,
                snapshot.walk_error_count,
                snapshot.walk_error_samples
            );
        }
        self.replace_observation_baseline(&snapshot.entries);
    }

    #[cfg(test)]
    pub fn seed_remote_entries(&mut self, plan: &CfapiActionPlan) {
        self.seed_remote_entries_with_suppressed_paths(plan, &std::collections::BTreeSet::new());
    }

    #[cfg(test)]
    pub fn seed_remote_entries_with_suppressed_paths(
        &mut self,
        plan: &CfapiActionPlan,
        suppressed_paths: &std::collections::BTreeSet<String>,
    ) {
        let mut seeded = HashMap::new();
        for action in &plan.actions {
            match action {
                CfapiAction::EnsureDirectory { path, .. } => {
                    self.seed_existing_entry(&mut seeded, path, true);
                }
                CfapiAction::EnsurePlaceholder { path, .. }
                | CfapiAction::HydrateOnDemand { path, .. } => {
                    self.seed_existing_entry(&mut seeded, path, false);
                    for parent in parent_directories_for_path(path) {
                        self.seed_existing_entry(&mut seeded, &parent, true);
                    }
                }
                CfapiAction::QueueUploadOnClose { .. } | CfapiAction::MarkConflict { .. } => {}
            }
        }
        for path in suppressed_paths {
            self.seed_existing_entry(&mut seeded, path, false);
            for parent in parent_directories_for_path(path) {
                self.seed_existing_entry(&mut seeded, &parent, true);
            }
        }
        self.replace_observation_baseline(&seeded);
    }

    fn replace_observation_baseline(&mut self, entries: &HashMap<String, ObservedEntry>) {
        self.prior_paths = self.observed_prior_paths(entries);
        self.upload_observations = entries
            .iter()
            .filter_map(|(path, entry)| {
                UploadObservation::advance(entry, self.upload_observations.get(path))
                    .map(|observation| (path.clone(), observation))
            })
            .collect();
        self.hydration_observations = entries
            .iter()
            .filter_map(|(path, entry)| {
                HydrationObservation::advance(entry, self.hydration_observations.get(path).copied())
                    .map(|observation| (path.clone(), observation))
            })
            .collect();
    }

    pub fn walk(&mut self) {
        if let Err(error) = self.try_walk() {
            tracing::error!(
                "{}: durable sync walk failed without advancing its baseline: {error:#}",
                self.name
            );
        }
    }

    fn try_walk(&mut self) -> anyhow::Result<()> {
        let refresh_gate = self.refresh_gate.clone();
        let _refresh_gate = refresh_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.work.quarantine_unsupported()?;
        self.work.recover_upload_observations()?;
        self.work.drain_upload_receipts()?;
        self.work.drain_remote_namespace()?;
        if self.work.remote_namespace_protection()?.unknown {
            return Ok(());
        }
        self.work.drain_resolutions(self.uploader.as_ref())?;
        self.merge_durable_prior()?;
        let previous = self.prior_paths.clone();
        let observation_root = self.sync_root.clone();
        let probes = RootProbeContext::new(&observation_root);
        let SnapshotEntries {
            entries: current,
            walk_error_count,
            walk_error_samples,
        } = snapshot_entries_under_with_context(&self.sync_root, &probes);
        let mut current = current;
        let deferred_directories =
            self.stage_local_uploads(&mut current, walk_error_count == 0, &probes)?;
        let handled_renames = if walk_error_count == 0 {
            self.handle_local_object_renames(&mut current)?
        } else {
            self.work.protected_paths()?.into_iter().collect()
        };
        let dehydrate_summary = summarize_dehydrate_scan(&current);
        let paths = current.keys().cloned().collect::<Vec<_>>();
        for rel_path in paths {
            if handled_renames.contains(&rel_path) || deferred_directories.contains(&rel_path) {
                continue;
            }
            let path = self
                .sync_root
                .join(rel_path.replace('/', std::path::MAIN_SEPARATOR.to_string().as_str()));
            self.handle_entry_with_context(&path, rel_path, &mut current, &probes);
        }

        self.log_dehydrate_scan_summary(dehydrate_summary);
        if walk_error_count == 0 {
            self.work.cancel_missing_uploads(&current)?;
            self.handle_deleted_entries(&mut current, &handled_renames)?;
            self.pending_uploads
                .retain(|path| current.contains_key(path));
            self.unavailable_cfapi_inspections.retain(|path| {
                current
                    .get(path)
                    .is_some_and(|entry| entry.placeholder_inspection_error.is_some())
            });
            self.replace_observation_baseline(&current);
        } else {
            let preserved_count =
                self.update_partial_observation_baseline(&current, &handled_renames);
            tracing::info!(
                "{}: snapshot scan encountered {} walk errors; suppressing delete detection for this pass and preserving {} prior entries sample={:?}",
                self.name,
                walk_error_count,
                preserved_count,
                walk_error_samples
            );
        }
        self.work.persist_prior(&previous, &self.prior_paths)
    }

    fn update_partial_observation_baseline(
        &mut self,
        current: &HashMap<String, ObservedEntry>,
        handled_renames: &HashSet<String>,
    ) -> usize {
        let mut prior_paths = self.observed_prior_paths(current);
        let mut upload_observations = current
            .iter()
            .filter_map(|(path, entry)| {
                UploadObservation::advance(entry, self.upload_observations.get(path))
                    .map(|observation| (path.clone(), observation))
            })
            .collect::<HashMap<_, _>>();
        let mut hydration_observations = current
            .iter()
            .filter_map(|(path, entry)| {
                HydrationObservation::advance(entry, self.hydration_observations.get(path).copied())
                    .map(|observation| (path.clone(), observation))
            })
            .collect::<HashMap<_, _>>();

        let mut preserved_count = 0;
        for (path, prior) in &self.prior_paths {
            if prior_paths.contains_key(path) || handled_renames.contains(path) {
                continue;
            }
            prior_paths.insert(path.clone(), prior.clone());
            if let Some(observation) = self.upload_observations.get(path) {
                upload_observations.insert(path.clone(), observation.clone());
            }
            if let Some(observation) = self.hydration_observations.get(path) {
                hydration_observations.insert(path.clone(), *observation);
            }
            preserved_count += 1;
        }

        self.prior_paths = prior_paths;
        self.upload_observations = upload_observations;
        self.hydration_observations = hydration_observations;
        preserved_count
    }

    fn handle_local_object_renames(
        &mut self,
        current: &mut HashMap<String, ObservedEntry>,
    ) -> anyhow::Result<HashSet<String>> {
        let origin = self.work.remote_namespace_protection()?;
        let deferred_paths = self.work.issuance_reserved_paths(
            &current
                .keys()
                .chain(self.prior_paths.keys())
                .cloned()
                .collect::<Vec<_>>(),
        )?;
        let deferred_ids = self.work.issuance_reserved_ids(
            &current
                .values()
                .filter_map(|entry| entry.placeholder_object_id.clone())
                .chain(
                    self.prior_paths
                        .values()
                        .filter_map(|entry| entry.object_id.clone()),
                )
                .collect::<Vec<_>>(),
        )?;
        let origin_ids = origin
            .sources
            .iter()
            .filter_map(|source| source.object_id.as_deref())
            .collect::<HashSet<_>>();
        for (path, entry) in current.iter() {
            if entry
                .placeholder_object_id
                .as_deref()
                .is_some_and(|id| origin_ids.contains(id))
                || deferred_paths.contains(&work::namespace_issuance::index_path(path))
                || entry
                    .placeholder_object_id
                    .as_ref()
                    .is_some_and(|id| deferred_ids.contains(id))
                || origin
                    .sources
                    .iter()
                    .any(|source| source.relative_path == *path)
            {
                continue;
            }
            if self
                .prior_paths
                .get(path)
                .is_some_and(|prior| prior.is_dir != entry.is_dir && prior.object_id.is_some())
            {
                let gate =
                    crate::path_operations::gate(&self.sync_root.join(path.replace('/', "\\")));
                let _path_operation = gate.lock().unwrap_or_else(|e| e.into_inner());
                let length = if entry.is_dir {
                    b"<DIR>".len() as u64
                } else {
                    entry.materialized_file.map_or(0, |file| file.len)
                };
                if self.work.stage_kind_replacement(path, entry.is_dir)?
                    && (entry.placeholder_object_id.is_none()
                        || entry
                            .placeholder_state
                            .is_some_and(placeholder_has_uploadable_local_content))
                {
                    let upload_path = if entry.is_dir {
                        directory_marker_path(path)
                    } else {
                        path.clone()
                    };
                    self.work.enqueue_upload(
                        &upload_path,
                        entry.placeholder_object_id.as_deref(),
                        entry.placeholder_revision.as_deref(),
                        length,
                    )?;
                    self.pending_uploads.insert(path.clone());
                }
            }
        }
        self.work.reconcile_pending_renames(current)?;
        let mut new_intents = Vec::new();
        for rename in detect_local_object_renames(&self.prior_paths, current) {
            if current[&rename.to_path]
                .placeholder_object_id
                .as_deref()
                .is_some_and(|id| origin_ids.contains(id) || deferred_ids.contains(id))
                || deferred_paths.contains(&work::namespace_issuance::index_path(&rename.from_path))
                || deferred_paths.contains(&work::namespace_issuance::index_path(&rename.to_path))
            {
                continue;
            }
            tracing::debug!(
                from = rename.from_path,
                to = rename.to_path,
                detection = rename.detection,
                "queueing local object rename"
            );
            let entry = &current[&rename.to_path];
            let intent = work::LocalMutation::Rename {
                from: rename.from_path,
                to: rename.to_path,
                object_id: entry
                    .placeholder_object_id
                    .clone()
                    .expect("rename identity"),
                revision: entry.placeholder_revision.clone().expect("rename revision"),
                is_dir: entry.is_dir,
                preserve_local_content: false,
            };
            new_intents.push(intent);
        }
        self.work.enqueue_intents(&new_intents)?;
        let intents = self.work.local_intents()?;
        let ids = intents
            .iter()
            .map(|intent| intent.object_id())
            .collect::<HashSet<_>>();
        let mut handled: HashSet<String> = intents
            .iter()
            .flat_map(|intent| intent.paths().into_iter().map(ToOwned::to_owned))
            .collect();
        handled.extend(
            current
                .keys()
                .chain(self.prior_paths.keys())
                .filter(|path| deferred_paths.contains(&work::namespace_issuance::index_path(path)))
                .cloned(),
        );
        let unknown = self.work.journal_protection()?.unknown;
        handled.extend(
            current
                .iter()
                .filter(|(path, entry)| {
                    unknown.blocks(path, entry.placeholder_object_id.as_deref())
                })
                .map(|(path, _)| path.clone()),
        );
        handled.extend(
            self.prior_paths
                .iter()
                .filter(|(path, entry)| unknown.blocks(path, entry.object_id.as_deref()))
                .map(|(path, _)| path.clone()),
        );
        handled.extend(
            origin
                .sources
                .iter()
                .map(|source| source.relative_path.clone()),
        );
        handled.extend(
            current
                .iter()
                .filter(|(_, entry)| {
                    entry
                        .placeholder_object_id
                        .as_deref()
                        .is_some_and(|id| origin_ids.contains(id))
                })
                .map(|(path, _)| path.clone()),
        );
        handled.extend(
            self.prior_paths
                .iter()
                .filter(|(_, prior)| {
                    prior
                        .object_id
                        .as_deref()
                        .is_some_and(|id| ids.contains(id))
                })
                .map(|(path, _)| path.clone()),
        );
        Ok(handled)
    }

    fn log_dehydrate_scan_summary(&self, summary: DehydrateScanSummary) {
        let hydrate_in_flight_count = self
            .hydrations_in_flight
            .lock()
            .expect("hydrations_in_flight lock poisoned")
            .len();
        let in_flight_count = self
            .dehydrations_in_flight
            .lock()
            .expect("dehydrations_in_flight lock poisoned")
            .len();
        if !should_log_dehydrate_scan_summary(summary, hydrate_in_flight_count, in_flight_count) {
            return;
        }

        tracing::info!(
            "{}: dehydrate-scan total_entries={} pinned={} unpinned={} probed_placeholders={} hydrate_eligible={} eligible={} hydrate_in_flight={} in_flight={}",
            self.name,
            summary.total_entries,
            summary.pinned_count,
            summary.unpinned_count,
            summary.probed_placeholder_count,
            summary.hydrate_eligible_count,
            summary.eligible_count,
            hydrate_in_flight_count,
            in_flight_count
        );
    }

    #[cfg(test)]
    fn snapshot_entries(&self) -> SnapshotEntries {
        snapshot_entries_under(&self.sync_root)
    }

    fn seed_existing_entry(
        &self,
        seeded: &mut HashMap<String, ObservedEntry>,
        rel_path: &str,
        is_dir_hint: bool,
    ) {
        let normalized = rel_path.trim_matches(['/', '\\']).replace('\\', "/");
        if normalized.is_empty()
            || is_internal_client_identity_relative_path(&normalized)
            || is_internal_connection_bootstrap_relative_path(&normalized)
            || is_internal_remote_snapshot_relative_path(&normalized)
        {
            return;
        }

        let full_path = self
            .sync_root
            .join(normalized.replace('/', std::path::MAIN_SEPARATOR.to_string().as_str()));
        let metadata = match std::fs::metadata(&full_path) {
            Ok(metadata) => metadata,
            Err(_) => return,
        };
        seeded.insert(
            normalized,
            snapshot_entry(
                &self.sync_root,
                rel_path,
                &full_path,
                metadata.is_dir() || is_dir_hint,
            ),
        );
    }

    #[cfg(test)]
    fn handle_entry(
        &mut self,
        path: &std::path::Path,
        rel_path: String,
        current: &mut HashMap<String, ObservedEntry>,
    ) {
        let root = self.sync_root.clone();
        self.handle_entry_with_context(path, rel_path, current, &RootProbeContext::new(&root));
    }

    fn handle_entry_with_context(
        &mut self,
        path: &std::path::Path,
        rel_path: String,
        current: &mut HashMap<String, ObservedEntry>,
        probes: &RootProbeContext<'_>,
    ) {
        if rel_path.is_empty() {
            return;
        }
        if is_internal_client_identity_relative_path(&rel_path)
            || is_internal_connection_bootstrap_relative_path(&rel_path)
            || is_internal_remote_snapshot_relative_path(&rel_path)
        {
            return;
        }
        let path_gate = crate::path_operations::gate(path);
        let _path_operation = path_gate.lock().unwrap_or_else(|e| e.into_inner());
        let entry = match current.get(&rel_path).cloned() {
            Some(entry) if path.exists() => {
                snapshot_entry_with_context(&self.sync_root, &rel_path, path, entry.is_dir, probes)
            }
            Some(entry) => entry,
            None => return,
        };
        current.insert(rel_path.clone(), entry.clone());
        let previous_path = self.prior_paths.get(&rel_path).cloned();
        if entry.placeholder_inspection_error.is_some() {
            if update_cfapi_inspection_failure_state(
                &mut self.unavailable_cfapi_inspections,
                &rel_path,
                true,
            ) {
                tracing::info!(
                    "{}: deferring placeholder processing for {} because its current CFAPI state is unavailable error={}",
                    self.name,
                    rel_path,
                    entry
                        .placeholder_inspection_error
                        .as_deref()
                        .unwrap_or("unknown")
                );
            }
            return;
        }
        update_cfapi_inspection_failure_state(
            &mut self.unavailable_cfapi_inspections,
            &rel_path,
            false,
        );
        self.maybe_schedule_placeholder_hydrate(path, &rel_path, &entry);
        self.maybe_schedule_placeholder_dehydrate(path, &rel_path, &entry);

        if self
            .remote_applied_tracker
            .take_file_creation_suppression(&rel_path)
        {
            tracing::info!(
                "{}: suppressing local upload for remote-renamed path {}",
                self.name,
                rel_path
            );
            self.pending_uploads.remove(&rel_path);
            return;
        }

        if entry.is_dir {
            let remote_applied = self
                .remote_applied_tracker
                .take_directory_suppression(&rel_path);
            if previous_path
                .as_ref()
                .is_some_and(|previous| previous.is_dir)
                && !self.pending_uploads.contains(&rel_path)
            {
                return;
            }
            if remote_applied {
                tracing::info!(
                    "{}: suppressing local upload for remote-applied directory {}",
                    self.name,
                    rel_path
                );
                self.pending_uploads.remove(&rel_path);
                return;
            }
            tracing::info!("{}: detected new directory {}", self.name, rel_path);
            let mut cursor = std::io::Cursor::new(b"<DIR>".to_vec());
            let remote_path = directory_marker_path(&rel_path);
            let (object_id, revision) = upload_identity(&entry, previous_path.as_ref());
            if object_id.is_some() != revision.is_some() {
                tracing::warn!(
                    "{}: refusing ambiguous directory upload for {}; object_id and expected_revision are incomplete",
                    self.name,
                    rel_path
                );
                self.mark_upload_for_retry(&rel_path);
                return;
            }
            match self.uploader.upload_reader_for_object(
                &remote_path,
                object_id.as_deref(),
                revision.as_deref(),
                &mut cursor,
                b"<DIR>".len() as u64,
            ) {
                Ok(receipt) => {
                    let Some((object_id, revision)) = receipt
                        .object_id
                        .as_deref()
                        .zip(receipt.remote_version.as_deref())
                    else {
                        tracing::warn!(
                            "{}: directory upload returned no stable object identity/revision for {}",
                            self.name,
                            rel_path
                        );
                        self.mark_upload_for_retry(&rel_path);
                        return;
                    };
                    if let Err(err) = record_uploaded_object_state(
                        &self.sync_root,
                        &rel_path,
                        self.provider_instance_id,
                        object_id,
                        revision,
                        None,
                    ) {
                        tracing::info!(
                            "{}: failed to record uploaded directory state for {}: {:#}",
                            self.name,
                            rel_path,
                            err
                        );
                        self.mark_upload_for_retry(&rel_path);
                    } else {
                        self.pending_uploads.remove(&rel_path);
                        self.seed_existing_entry(current, &rel_path, true);
                    }
                }
                Err(err) => {
                    tracing::info!(
                        "{}: failed to upload directory marker {}: {}",
                        self.name,
                        rel_path,
                        err
                    );
                    self.mark_upload_for_retry(&rel_path);
                }
            }
        } else {
            let current_upload_observation = UploadObservation::from_observed(&entry);
            if entry.is_placeholder {
                let placeholder_state = entry
                    .placeholder_state
                    .expect("unavailable CFAPI inspections return before content handling");
                if !placeholder_has_uploadable_local_content(placeholder_state) {
                    self.pending_uploads.remove(&rel_path);
                    return;
                }
            }

            let upload_observation_changed =
                current_upload_observation
                    .as_ref()
                    .is_some_and(|current_observation| {
                        self.upload_observations.get(&rel_path) != Some(current_observation)
                    });
            if !upload_observation_changed && !self.pending_uploads.contains(&rel_path) {
                return;
            }

            let metadata = match std::fs::metadata(path) {
                Ok(m) => m,
                Err(_) => {
                    self.mark_upload_for_retry(&rel_path);
                    return;
                }
            };
            if path.exists() {
                let upload_snapshot = (metadata.len(), metadata.modified().ok());
                if entry.is_placeholder {
                    tracing::info!(
                        "{}: uploading dirty placeholder-backed file {} snapshot={}",
                        self.name,
                        rel_path,
                        entry.to_log_string()
                    );
                }
                let mut file = match std::fs::File::open(path) {
                    Ok(file) => file,
                    Err(err) => {
                        tracing::info!(
                            "{}: failed to reopen file {} for upload: {}",
                            self.name,
                            rel_path,
                            err
                        );
                        self.mark_upload_for_retry(&rel_path);
                        return;
                    }
                };
                let (object_id, revision) = upload_identity(&entry, previous_path.as_ref());
                if object_id.is_some() != revision.is_some() {
                    tracing::warn!(
                        "{}: refusing ambiguous upload for {}; object_id and expected_revision are incomplete",
                        self.name,
                        rel_path
                    );
                    self.mark_upload_for_retry(&rel_path);
                    return;
                }
                match self.uploader.upload_reader_for_object(
                    &rel_path,
                    object_id.as_deref(),
                    revision.as_deref(),
                    &mut file,
                    metadata.len(),
                ) {
                    Ok(receipt) => {
                        let content_unchanged = std::fs::metadata(path)
                            .map(|after| (after.len(), after.modified().ok()) == upload_snapshot)
                            .unwrap_or(false);
                        if !entry.is_placeholder {
                            try_convert_materialized_file(path, &rel_path, &metadata);
                        }
                        let uploaded_identity = receipt
                            .object_id
                            .as_deref()
                            .zip(receipt.remote_version.as_deref());
                        let Some((object_id, revision)) = uploaded_identity else {
                            tracing::warn!(
                                "{}: upload for {} returned no stable object identity/revision; leaving local entry dirty",
                                self.name,
                                rel_path
                            );
                            self.mark_upload_for_retry(&rel_path);
                            return;
                        };
                        if let Err(err) = record_uploaded_object_state(
                            &self.sync_root,
                            &rel_path,
                            self.provider_instance_id,
                            object_id,
                            revision,
                            receipt.in_sync_content_fingerprint.as_deref(),
                        ) {
                            tracing::info!(
                                "{}: failed to record uploaded object state for {}: {:#}",
                                self.name,
                                rel_path,
                                err
                            );
                            self.mark_upload_for_retry(&rel_path);
                            return;
                        }
                        if !content_unchanged {
                            tracing::warn!(
                                "{}: {} changed while its upload was in flight; retained object_id={} revision={} and left it dirty for a guarded retry",
                                self.name,
                                rel_path,
                                object_id,
                                revision
                            );
                            self.mark_upload_for_retry(&rel_path);
                            return;
                        }
                        match open_sync_path(path, true).and_then(|file| {
                            let mut upload_usn = cf_set_not_in_sync(&file)
                                .map_err(std::io::Error::other)?;
                            let final_snapshot = file
                                .metadata()
                                .map(|current| (current.len(), current.modified().ok()));
                            if !matches!(final_snapshot, Ok(snapshot) if snapshot == upload_snapshot)
                            {
                                return Err(std::io::Error::other(
                                    "file changed before the upload could be committed in sync",
                                ));
                            }
                            cf_set_in_sync_with_usn(&file, &mut upload_usn)
                                .map_err(std::io::Error::other)
                        }) {
                            Ok(()) => {}
                            Err(err) => {
                                tracing::info!(
                                    "{}: failed to mark uploaded file {} in sync: {:#}",
                                    self.name,
                                    rel_path,
                                    err
                                );
                                self.mark_upload_for_retry(&rel_path);
                                return;
                            }
                        }
                        self.seed_existing_entry(current, &rel_path, false);
                        self.pending_uploads.remove(&rel_path);
                        tracing::info!("{}: uploaded file {}", self.name, rel_path);
                    }
                    Err(err) => {
                        tracing::info!(
                            "{}: failed to upload file {}: {}",
                            self.name,
                            rel_path,
                            err
                        );
                        if is_remote_mutation_conflict(&err) {
                            self.pending_uploads.remove(&rel_path);
                            tracing::warn!(
                                "{}: preserving unsynchronized local change for {} after object mutation conflict",
                                self.name,
                                rel_path
                            );
                        } else {
                            self.mark_upload_for_retry(&rel_path);
                        }
                    }
                }
            } else {
                // File does not exist, create placeholder
                use crate::runtime::create_placeholder;
                if let Err(e) =
                    create_placeholder(&self.sync_root, &rel_path, self.provider_instance_id)
                {
                    tracing::info!(
                        "{}: failed to create placeholder for {}: {}",
                        self.name,
                        rel_path,
                        e
                    );
                    self.mark_upload_for_retry(&rel_path);
                } else {
                    self.pending_uploads.remove(&rel_path);
                    tracing::info!("{}: created placeholder for {}", self.name, rel_path);
                }
            }
        }
    }

    fn mark_upload_for_retry(&mut self, rel_path: &str) {
        self.pending_uploads.insert(rel_path.to_string());
    }

    fn maybe_schedule_placeholder_dehydrate(
        &self,
        path: &std::path::Path,
        rel_path: &str,
        entry: &ObservedEntry,
    ) {
        if entry.is_dir || !entry.is_placeholder {
            return;
        }

        let Some(placeholder_state) = entry.placeholder_state else {
            return;
        };
        if !placeholder_state.should_dehydrate() {
            return;
        }

        {
            let mut in_flight = self
                .dehydrations_in_flight
                .lock()
                .expect("dehydrations_in_flight lock poisoned");
            if !in_flight.insert(rel_path.to_string()) {
                return;
            }
        }

        tracing::info!(
            "{}: dehydrate candidate accepted path={} snapshot={} raw_state={} action=request-provider-dehydrate",
            self.name,
            rel_path,
            placeholder_state.to_log_string(),
            describe_path_state(path),
        );

        let rel_path = rel_path.to_string();
        let full_path = path.to_path_buf();
        let monitor_name = self.name.clone();
        let in_flight = self.dehydrations_in_flight.clone();
        std::thread::spawn(move || {
            tracing::info!(
                "{}: dehydrating unpinned placeholder {} state_before={} snapshot={}",
                monitor_name,
                rel_path,
                describe_path_state(&full_path),
                placeholder_state.to_log_string()
            );

            let mut attempt = 0usize;
            loop {
                match cf_dehydrate_placeholder_with_oplock(&full_path, &rel_path) {
                    Ok(()) => {
                        tracing::info!(
                            "{}: dehydrated placeholder {} state_after={}",
                            monitor_name,
                            rel_path,
                            describe_path_state(&full_path)
                        );
                        break;
                    }
                    Err(err)
                        if error_chain_has_win32_hresult(&err, ERROR_SHARING_VIOLATION)
                            && attempt < DEHYDRATE_SHARING_VIOLATION_MAX_RETRIES =>
                    {
                        attempt += 1;
                        tracing::info!(
                            "{}: dehydrate placeholder {} hit sharing violation; retrying attempt={}/{} after {} ms error={:#} state_now={}",
                            monitor_name,
                            rel_path,
                            attempt,
                            DEHYDRATE_SHARING_VIOLATION_MAX_RETRIES,
                            DEHYDRATE_SHARING_VIOLATION_RETRY_DELAY_MS,
                            err,
                            describe_path_state(&full_path)
                        );
                        std::thread::sleep(Duration::from_millis(
                            DEHYDRATE_SHARING_VIOLATION_RETRY_DELAY_MS,
                        ));
                    }
                    Err(err) => {
                        tracing::info!(
                            "{}: failed to dehydrate placeholder {}: {:#} state_after={}",
                            monitor_name,
                            rel_path,
                            err,
                            describe_path_state(&full_path)
                        );
                        break;
                    }
                }
            }

            in_flight
                .lock()
                .expect("dehydrations_in_flight lock poisoned")
                .remove(&rel_path);
            tracing::info!(
                "{}: dehydrate worker finished for {} current_state={}",
                monitor_name,
                rel_path,
                describe_path_state(&full_path)
            );
        });
    }

    fn maybe_schedule_placeholder_hydrate(
        &self,
        path: &std::path::Path,
        rel_path: &str,
        entry: &ObservedEntry,
    ) {
        if entry.is_dir || !entry.is_placeholder {
            return;
        }

        let Some(placeholder_state) = entry.placeholder_state else {
            return;
        };
        if !placeholder_state.should_hydrate() {
            return;
        }

        if entry.provider_hydration_active {
            return;
        }

        let Some(current_observation) = HydrationObservation::from_observed(entry) else {
            return;
        };
        if !should_schedule_placeholder_hydration(
            self.hydration_observations.get(rel_path).copied(),
            current_observation,
        ) {
            return;
        }

        {
            let mut in_flight = self
                .hydrations_in_flight
                .lock()
                .expect("hydrations_in_flight lock poisoned");
            if !in_flight.insert(rel_path.to_string()) {
                return;
            }
        }

        tracing::info!(
            "{}: hydrate candidate accepted path={} snapshot={} raw_state={} action=request-provider-hydrate",
            self.name,
            rel_path,
            placeholder_state.to_log_string(),
            describe_path_state(path),
        );

        let rel_path = rel_path.to_string();
        let full_path = path.to_path_buf();
        let sync_root = self.sync_root.clone();
        let monitor_name = self.name.clone();
        let in_flight = self.hydrations_in_flight.clone();
        std::thread::spawn(move || {
            tracing::info!(
                "{}: hydrating pinned placeholder {} state_before={} snapshot={}",
                monitor_name,
                rel_path,
                describe_path_state(&full_path),
                placeholder_state.to_log_string()
            );

            if is_active_hydration_marked(&sync_root, &rel_path) {
                tracing::info!(
                    "{}: deferring pinned placeholder hydrate {} because provider hydration is active state_before={} snapshot={}",
                    monitor_name,
                    rel_path,
                    describe_path_state(&full_path),
                    placeholder_state.to_log_string()
                );
            } else {
                let result = open_sync_path(&full_path, true)
                    .map_err(anyhow::Error::from)
                    .and_then(|file| cf_hydrate_placeholder(&file));

                match result {
                    Ok(()) => {
                        tracing::info!(
                            "{}: hydrated pinned placeholder {} state_after={}",
                            monitor_name,
                            rel_path,
                            describe_path_state(&full_path)
                        );
                    }
                    Err(err) => {
                        tracing::info!(
                            "{}: failed to hydrate pinned placeholder {}: {:#} state_after={}",
                            monitor_name,
                            rel_path,
                            err,
                            describe_path_state(&full_path)
                        );
                    }
                }
            }

            in_flight
                .lock()
                .expect("hydrations_in_flight lock poisoned")
                .remove(&rel_path);
            tracing::info!(
                "{}: hydrate worker finished for {} current_state={}",
                monitor_name,
                rel_path,
                describe_path_state(&full_path)
            );
        });
    }

    fn handle_deleted_entries(
        &self,
        current: &mut HashMap<String, ObservedEntry>,
        handled_renames: &HashSet<String>,
    ) -> anyhow::Result<()> {
        let protected = self.work.protected_paths()?;
        let deferred = self
            .work
            .issuance_reserved_paths(&self.prior_paths.keys().cloned().collect::<Vec<_>>())?;
        let deferred_ids = self.work.issuance_reserved_ids(
            &self
                .prior_paths
                .values()
                .filter_map(|prior| prior.object_id.clone())
                .collect::<Vec<_>>(),
        )?;
        let superseded =
            self.work
                .superseded_namespace_observations(self.prior_paths.iter().filter(
                    |(path, _)| !current.contains_key(*path) && !handled_renames.contains(*path),
                ))?;
        let mut intents = Vec::new();
        for (path, entry) in &self.prior_paths {
            if current.contains_key(path)
                || handled_renames.contains(path)
                || superseded.contains(path)
                || work::is_protected(path, &protected)
                || deferred.contains(&work::namespace_issuance::index_path(path))
                || entry
                    .object_id
                    .as_ref()
                    .is_some_and(|id| deferred_ids.contains(id))
                || is_internal_client_identity_relative_path(path)
                || is_internal_connection_bootstrap_relative_path(path)
                || is_internal_remote_snapshot_relative_path(path)
                || self
                    .remote_applied_tracker
                    .take_file_removal_suppression(path)
            {
                continue;
            }
            let (Some(object_id), Some(revision)) = (&entry.object_id, &entry.revision) else {
                continue;
            };
            tracing::debug!(
                path,
                state = entry.to_log_string(),
                "queueing local object delete"
            );
            intents.push(work::LocalMutation::Delete {
                path: path.clone(),
                renamed_from: None,
                object_id: object_id.clone(),
                revision: revision.clone(),
                is_dir: entry.is_dir,
            });
        }
        self.work.enqueue_deletes(&intents)?;
        let intents = self.work.local_intents()?;
        self.work.drain_mutations(self.uploader.as_ref())?;
        for intent in intents {
            if let work::LocalMutation::Rename { to, is_dir, .. } = intent {
                self.seed_existing_entry(current, &to, is_dir);
            }
        }
        Ok(())
    }

    fn merge_durable_prior(&mut self) -> anyhow::Result<()> {
        let superseded = self
            .work
            .superseded_namespace_observations(self.prior_paths.iter())?;
        self.prior_paths
            .retain(|path, _| !superseded.contains(path));
        self.prior_paths.extend(self.work.prior());
        Ok(())
    }
}

fn snapshot_entries_under(sync_root: &std::path::Path) -> SnapshotEntries {
    snapshot_entries_under_with_context(sync_root, &RootProbeContext::new(sync_root))
}

fn snapshot_entries_under_with_context(
    sync_root: &std::path::Path,
    probes: &RootProbeContext<'_>,
) -> SnapshotEntries {
    let mut snapshot = SnapshotEntries::default();
    let walker = walkdir::WalkDir::new(sync_root).into_iter();
    for entry in walker {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) => {
                snapshot.walk_error_count += 1;
                if snapshot.walk_error_samples.len() < 8 {
                    let location = err
                        .path()
                        .map(|path| {
                            let rel_path = path_to_relative(sync_root, &path.to_string_lossy());
                            if rel_path.is_empty() {
                                path.display().to_string()
                            } else {
                                rel_path
                            }
                        })
                        .unwrap_or_else(|| String::from("<unknown>"));
                    snapshot
                        .walk_error_samples
                        .push(format!("{location}: {err}"));
                }
                continue;
            }
        };

        let path = entry.path();
        let rel_path = path_to_relative(sync_root, &path.to_string_lossy());
        if rel_path.is_empty()
            || is_internal_client_identity_relative_path(&rel_path)
            || is_internal_connection_bootstrap_relative_path(&rel_path)
            || is_internal_remote_snapshot_relative_path(&rel_path)
        {
            continue;
        }

        snapshot.entries.insert(
            rel_path.clone(),
            snapshot_entry_with_context(
                sync_root,
                &rel_path,
                path,
                entry.file_type().is_dir(),
                probes,
            ),
        );
    }

    snapshot
}

fn should_log_dehydrate_scan_summary(
    summary: DehydrateScanSummary,
    hydrate_in_flight_count: usize,
    dehydrate_in_flight_count: usize,
) -> bool {
    summary.pinned_count != 0
        || summary.unpinned_count != 0
        || summary.hydrate_eligible_count != 0
        || summary.eligible_count != 0
        || hydrate_in_flight_count != 0
        || dehydrate_in_flight_count != 0
}

fn upload_identity(
    entry: &ObservedEntry,
    previous: Option<&PriorPath>,
) -> (Option<String>, Option<String>) {
    if entry.placeholder_object_id.is_some() || entry.placeholder_revision.is_some() {
        return (
            entry.placeholder_object_id.clone(),
            entry.placeholder_revision.clone(),
        );
    }
    if entry.is_placeholder {
        return (None, None);
    }
    previous
        .filter(|previous| previous.is_dir == entry.is_dir)
        .map(|previous| (previous.object_id.clone(), previous.revision.clone()))
        .unwrap_or_default()
}

fn normalize_monitor_relative_path(path: &str) -> String {
    path.trim_matches(['/', '\\']).replace('\\', "/")
}

fn directory_marker_path(path: &str) -> String {
    let trimmed = normalize_monitor_relative_path(path);
    if trimmed.is_empty() {
        String::new()
    } else {
        format!("{trimmed}/")
    }
}

fn record_remote_applied_directory(path: &str, directories: &mut HashSet<String>) {
    let normalized = normalize_monitor_relative_path(path);
    if normalized.is_empty() {
        return;
    }

    directories.insert(normalized.clone());
    for parent in parent_directories_for_path(&normalized) {
        directories.insert(parent);
    }
}

fn repair_locally_renamed_object(
    sync_root: &std::path::Path,
    path: &std::path::Path,
    rel_path: &str,
    provider_instance_id: uuid::Uuid,
    is_dir: bool,
    receipt: &ObjectRenameReceipt,
) -> anyhow::Result<()> {
    let is_placeholder = path_is_placeholder(path);
    tracing::info!(
        "monitor: repairing local renamed object {} mode={} entry_snapshot={} state_before={}",
        rel_path,
        if is_placeholder {
            "placeholder-metadata-only"
        } else {
            "materialized-convert-and-fingerprint"
        },
        format!(
            "object_id={} revision={}",
            receipt.object_id, receipt.remote_version
        ),
        describe_path_state(path)
    );

    if is_dir {
        record_uploaded_object_state(
            sync_root,
            rel_path,
            provider_instance_id,
            &receipt.object_id,
            &receipt.remote_version,
            None,
        )?;
        promote_remote_to_in_sync_content_baseline(sync_root, rel_path, provider_instance_id)?;
        cf_set_in_sync_metadata_only(path)?;
        return Ok(());
    }

    if is_placeholder {
        // Renamed placeholders must be repaired without reading file content, or the
        // fingerprinting path will implicitly hydrate them. Repoint the stored
        // FileIdentity metadata to the new relative path and restore the in-sync
        // content baseline as a metadata-only operation.
        record_uploaded_object_state(
            sync_root,
            rel_path,
            provider_instance_id,
            &receipt.object_id,
            &receipt.remote_version,
            None,
        )?;
        promote_remote_to_in_sync_content_baseline(sync_root, rel_path, provider_instance_id)?;
        cf_set_in_sync_metadata_only(path)?;
        tracing::info!(
            "monitor: repaired local renamed object {} mode=placeholder-metadata-only state_after={}",
            rel_path,
            describe_path_state(path)
        );
        return Ok(());
    }

    let metadata = std::fs::metadata(path)?;
    try_convert_materialized_file(path, rel_path, &metadata);

    record_uploaded_object_state(
        sync_root,
        rel_path,
        provider_instance_id,
        &receipt.object_id,
        &receipt.remote_version,
        None,
    )?;
    cf_set_in_sync_metadata_only(path)?;
    record_in_sync_local_file_state(sync_root, rel_path, provider_instance_id)?;
    tracing::info!(
        "monitor: repaired local renamed file {} mode=materialized-convert-and-fingerprint state_after={}",
        rel_path,
        describe_path_state(path)
    );
    Ok(())
}

fn mark_local_rename_conflict(path: &std::path::Path) {
    if let Err(err) = cf_set_not_in_sync_metadata_only(path) {
        tracing::info!(
            "monitor: failed to mark conflicted local rename not-in-sync at {}: {:#}",
            path.display(),
            err
        );
    }
}

fn detect_local_object_renames(
    previous: &HashMap<String, PriorPath>,
    current: &HashMap<String, ObservedEntry>,
) -> Vec<LocalRenamePair> {
    let mut pairs = Vec::new();
    let mut matched_sources = std::collections::HashSet::new();
    let mut matched_destinations = std::collections::HashSet::new();

    for (to_path, entry) in current {
        if previous.contains_key(to_path) {
            continue;
        }
        let Some(from_path) = entry.placeholder_identity_path.as_deref() else {
            continue;
        };
        let (Some(object_id), Some(_revision)) = (
            entry.placeholder_object_id.as_deref(),
            entry.placeholder_revision.as_deref(),
        ) else {
            continue;
        };
        if from_path == to_path
            || matched_sources.contains(from_path)
            || matched_destinations.contains(to_path)
            || current.contains_key(from_path)
        {
            continue;
        }
        if previous.get(from_path).is_some_and(|candidate| {
            candidate.is_dir == entry.is_dir && candidate.object_id.as_deref() == Some(object_id)
        }) {
            matched_sources.insert(from_path.to_string());
            matched_destinations.insert(to_path.clone());
            pairs.push(LocalRenamePair {
                from_path: from_path.to_string(),
                to_path: to_path.clone(),
                detection: "placeholder-identity",
            });
        }
    }

    pairs.sort_by(|left, right| left.from_path.cmp(&right.from_path));
    pairs
}

fn remote_rename_destination(relative_path: &str, is_directory: bool) -> String {
    let normalized = normalize_path(relative_path);
    if is_directory {
        let marker_path = normalized.trim_end_matches('/');
        if marker_path.is_empty() {
            String::new()
        } else {
            format!("{marker_path}/")
        }
    } else {
        normalized
    }
}

fn snapshot_entry(
    sync_root: &std::path::Path,
    rel_path: &str,
    path: &std::path::Path,
    is_dir: bool,
) -> ObservedEntry {
    snapshot_entry_with_context(
        sync_root,
        rel_path,
        path,
        is_dir,
        &RootProbeContext::new(sync_root),
    )
}

fn snapshot_entry_with_context(
    sync_root: &std::path::Path,
    rel_path: &str,
    path: &std::path::Path,
    is_dir: bool,
    probes: &RootProbeContext<'_>,
) -> ObservedEntry {
    snapshot_entry_with_placeholder_state_and_context(
        sync_root,
        rel_path,
        path,
        is_dir,
        path_placeholder_state(path),
        probes,
    )
}

#[cfg(test)]
fn snapshot_entry_with_placeholder_state(
    sync_root: &std::path::Path,
    rel_path: &str,
    path: &std::path::Path,
    is_dir: bool,
    placeholder_state: anyhow::Result<u32>,
) -> ObservedEntry {
    snapshot_entry_with_placeholder_state_and_context(
        sync_root,
        rel_path,
        path,
        is_dir,
        placeholder_state,
        &RootProbeContext::new(sync_root),
    )
}

fn snapshot_entry_with_placeholder_state_and_context(
    sync_root: &std::path::Path,
    rel_path: &str,
    path: &std::path::Path,
    is_dir: bool,
    placeholder_state: anyhow::Result<u32>,
    probes: &RootProbeContext<'_>,
) -> ObservedEntry {
    let metadata = std::fs::metadata(path).ok();
    // A gated re-probe may follow an enumeration that saw the previous kind.
    let is_dir = metadata
        .as_ref()
        .map_or(is_dir, |metadata| metadata.is_dir());
    let (mut placeholder_state_bits, classification_error) = match placeholder_state {
        Ok(state) => (state, None),
        Err(error) => (
            CF_PLACEHOLDER_STATE_NO_STATES,
            Some(format!("failed to classify placeholder state: {error:#}")),
        ),
    };
    let attribute_placeholder = (placeholder_state_bits & CF_PLACEHOLDER_STATE_PLACEHOLDER) != 0;
    // Directory enumeration attributes can lag CFAPI identity. A successful
    // metadata-only CfGetPlaceholderInfo is authoritative; a negative attribute
    // hint must never turn a cold placeholder into an ordinary content upload.
    let placeholder_probe = classification_error.is_none().then(|| {
        open_sync_path(path, false)
            .map_err(anyhow::Error::from)
            .and_then(|file| cf_get_placeholder_standard_info_with_identity(&file))
    });
    let (placeholder_identity, placeholder_state, probe_error) = match placeholder_probe {
        Some(Ok(info)) => {
            placeholder_state_bits |= CF_PLACEHOLDER_STATE_PLACEHOLDER;
            if !attribute_placeholder
                && !is_dir
                && metadata.as_ref().is_none_or(|metadata| {
                    info.info().OnDiskDataSize < i64::try_from(metadata.len()).unwrap_or(i64::MAX)
                })
            {
                placeholder_state_bits |= CF_PLACEHOLDER_STATE_PARTIAL;
            }
            let identity = decode_placeholder_file_identity(info.file_identity());
            let state = (!is_dir)
                .then(|| PlaceholderSnapshot::from_info(info.info(), placeholder_state_bits));
            (identity, state, None)
        }
        Some(Err(error)) if probes.ordinary_failure(&error, attribute_placeholder) => {
            (None, None, None)
        }
        Some(Err(error)) => (None, None, Some(format!("{error:#}"))),
        None => (None, None, None),
    };
    let is_placeholder = (placeholder_state_bits & CF_PLACEHOLDER_STATE_PLACEHOLDER) != 0;
    let placeholder_inspection_error = classification_error.or(probe_error);
    ObservedEntry {
        is_dir,
        is_placeholder,
        placeholder_identity_path: placeholder_identity
            .as_ref()
            .map(|identity| identity.path.clone()),
        placeholder_object_id: placeholder_identity
            .as_ref()
            .and_then(|identity| identity.object_id.clone()),
        placeholder_revision: placeholder_identity
            .as_ref()
            .and_then(|identity| identity.remote_version.clone()),
        placeholder_state,
        placeholder_inspection_error: placeholder_inspection_error.clone(),
        provider_hydration_active: !is_dir
            && is_placeholder
            && is_active_hydration_marked(sync_root, rel_path),
        materialized_file: (!is_dir && !is_placeholder && placeholder_inspection_error.is_none())
            .then(|| {
                metadata.as_ref().map(|metadata| MaterializedFileSnapshot {
                    local_file_identity: LocalFileIdentity::from_path(path),
                    len: metadata.len(),
                    last_write_time: metadata.last_write_time(),
                })
            })
            .flatten(),
    }
}

fn probe_error_is_ordinary(
    error: &anyhow::Error,
    attribute_placeholder: bool,
    root_registered: Option<bool>,
) -> bool {
    if attribute_placeholder {
        return false;
    }
    error_chain_has_win32_hresult(
        error,
        windows_sys::Win32::Foundation::ERROR_NOT_A_CLOUD_FILE,
    ) || error_chain_has_win32_hresult(
        error,
        windows_sys::Win32::Foundation::ERROR_CLOUD_FILE_NOT_UNDER_SYNC_ROOT,
    ) || (root_registered == Some(false)
        && error_chain_has_win32_hresult(
            error,
            windows_sys::Win32::Foundation::ERROR_INVALID_FUNCTION,
        ))
}

fn summarize_dehydrate_scan(entries: &HashMap<String, ObservedEntry>) -> DehydrateScanSummary {
    let mut summary = DehydrateScanSummary {
        total_entries: entries.len(),
        ..Default::default()
    };
    for entry in entries.values() {
        if entry
            .placeholder_state
            .is_some_and(|state| state.pin_state == CF_PIN_STATE_PINNED)
        {
            summary.pinned_count += 1;
        }
        if entry
            .placeholder_state
            .is_some_and(|state| state.pin_state == CF_PIN_STATE_UNPINNED)
        {
            summary.unpinned_count += 1;
        }
        if entry.placeholder_state.is_some() {
            summary.probed_placeholder_count += 1;
        }
        if entry
            .placeholder_state
            .is_some_and(PlaceholderSnapshot::should_hydrate)
        {
            summary.hydrate_eligible_count += 1;
        }
        if entry
            .placeholder_state
            .is_some_and(PlaceholderSnapshot::should_dehydrate)
        {
            summary.eligible_count += 1;
        }
    }
    summary
}

fn parent_directories_for_path(path: &str) -> Vec<String> {
    let normalized = path.trim_matches(['/', '\\']).replace('\\', "/");
    let segments = normalized
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>();
    if segments.len() < 2 {
        return Vec::new();
    }

    let mut parents = Vec::with_capacity(segments.len().saturating_sub(1));
    for index in 1..segments.len() {
        parents.push(segments[..index].join("/"));
    }
    parents
}

#[cfg(test)]
mod tests {
    mod returned_rename;
    mod startup_uploads;
    use super::*;

    #[test]
    fn journal_profile_uses_registered_cluster_and_prefix_instead_of_endpoint_labels() {
        let provider = uuid::Uuid::new_v4();
        let cluster = uuid::Uuid::new_v4();
        let root = Path::new("C:/sync/profile");
        let first = crate::sync_root_identity::SyncRootIdentity::new(
            provider,
            cluster,
            "https://first",
            "docs/",
        );
        let alternate = crate::sync_root_identity::SyncRootIdentity::new(
            provider,
            cluster,
            "https://failover",
            "docs",
        );
        assert_eq!(journal_path(root, &first), journal_path(root, &alternate));
        let other_cluster = crate::sync_root_identity::SyncRootIdentity::new(
            provider,
            uuid::Uuid::new_v4(),
            "https://first",
            "docs",
        );
        let other_prefix = crate::sync_root_identity::SyncRootIdentity::new(
            provider,
            cluster,
            "https://first",
            "other",
        );
        assert_ne!(
            journal_path(root, &first),
            journal_path(root, &other_cluster)
        );
        assert_ne!(
            journal_path(root, &first),
            journal_path(root, &other_prefix)
        );
    }
    use crate::placeholder_metadata::reconcile_existing_placeholders;
    use crate::runtime::{
        SyncRootRegistration, apply_action_plan, register_sync_root, unregister_sync_root,
    };
    use std::io::Read;
    use std::os::windows::fs::OpenOptionsExt;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;
    use sync_core::{NamespaceEntry, SyncSnapshot};
    use windows_sys::Win32::Storage::CloudFilters::{
        CF_IN_SYNC_STATE_NOT_IN_SYNC, CF_PIN_STATE_PINNED, CF_PIN_STATE_UNSPECIFIED,
    };
    use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_DELETE, FILE_SHARE_WRITE};

    #[test]
    fn invalid_function_probe_is_ordinary_only_with_negative_hint_and_unregistered_root() {
        let error =
            crate::helpers::hresult_nonneg(0x80070001_u32 as i32, "injected ordinary file probe")
                .unwrap_err();
        assert!(probe_error_is_ordinary(&error, false, Some(false)));
        assert!(!probe_error_is_ordinary(&error, true, Some(false)));
        assert!(!probe_error_is_ordinary(&error, false, Some(true)));
        assert!(!probe_error_is_ordinary(&error, false, None));
        let sharing =
            crate::helpers::hresult_nonneg(0x80070020_u32 as i32, "injected sharing failure")
                .unwrap_err();
        assert!(!probe_error_is_ordinary(&sharing, false, Some(false)));
    }

    #[derive(Default)]
    struct MockUploader {
        uploads: Mutex<Vec<String>>,
        deletes: Mutex<Vec<String>>,
        delete_revisions: Mutex<Vec<String>>,
    }

    #[derive(Default)]
    struct FailOnceUploader {
        attempts: Mutex<HashMap<String, usize>>,
        uploads: Mutex<Vec<String>>,
    }

    #[derive(Default)]
    struct TransientRenameUploader {
        rename_attempts: Mutex<usize>,
    }

    /// A real Windows CFAPI registration so the monitor observes the same placeholder kind that
    /// remote reconciliation removes in production.
    pub(super) struct RegisteredMonitorTestSyncRoot {
        pub(super) root_path: PathBuf,
        _registration_lock: std::sync::MutexGuard<'static, ()>,
    }

    impl Drop for RegisteredMonitorTestSyncRoot {
        fn drop(&mut self) {
            let _ = unregister_sync_root(&self.root_path);
            let _ = std::fs::remove_dir_all(&self.root_path);
        }
    }

    impl Uploader for MockUploader {
        fn upload_reader(
            &self,
            path: &str,
            reader: &mut dyn Read,
            _length: u64,
        ) -> anyhow::Result<UploadReceipt> {
            let mut sink = Vec::new();
            let _ = reader.read_to_end(&mut sink)?;
            self.uploads
                .lock()
                .expect("uploads lock poisoned")
                .push(path.to_string());
            Ok(UploadReceipt {
                object_id: Some(format!("object:{path}")),
                remote_version: Some("revision-uploaded".to_string()),
                in_sync_content_fingerprint: None,
            })
        }

        fn delete_object(&self, object_id: &str, expected_revision: &str) -> anyhow::Result<()> {
            self.deletes
                .lock()
                .expect("deletes lock poisoned")
                .push(object_id.to_string());
            self.delete_revisions
                .lock()
                .expect("delete_revisions lock poisoned")
                .push(expected_revision.to_string());
            Ok(())
        }
    }

    impl Uploader for FailOnceUploader {
        fn upload_reader(
            &self,
            path: &str,
            reader: &mut dyn Read,
            _length: u64,
        ) -> anyhow::Result<UploadReceipt> {
            let mut sink = Vec::new();
            let _ = reader.read_to_end(&mut sink)?;

            let attempt = {
                let mut attempts = self.attempts.lock().expect("attempts lock poisoned");
                let entry = attempts.entry(path.to_string()).or_insert(0);
                *entry += 1;
                *entry
            };

            if attempt == 1 {
                anyhow::bail!("injected upload failure for {path}");
            }

            self.uploads
                .lock()
                .expect("uploads lock poisoned")
                .push(path.to_string());
            Ok(UploadReceipt {
                object_id: Some(format!("object:{path}")),
                remote_version: Some("revision-uploaded".to_string()),
                in_sync_content_fingerprint: None,
            })
        }
    }

    impl Uploader for TransientRenameUploader {
        fn upload_reader(
            &self,
            _path: &str,
            _reader: &mut dyn Read,
            _length: u64,
        ) -> anyhow::Result<UploadReceipt> {
            anyhow::bail!("unexpected upload while testing rename retry")
        }

        fn rename_object(
            &self,
            _object_id: &str,
            _expected_revision: &str,
            _to_path: &str,
        ) -> anyhow::Result<ObjectRenameReceipt> {
            *self
                .rename_attempts
                .lock()
                .expect("rename_attempts lock poisoned") += 1;
            anyhow::bail!("injected transient rename transport failure")
        }
    }

    fn observed_entry(is_dir: bool) -> ObservedEntry {
        ObservedEntry {
            is_dir,
            is_placeholder: false,
            placeholder_identity_path: None,
            placeholder_object_id: None,
            placeholder_revision: None,
            placeholder_state: None,
            placeholder_inspection_error: None,
            provider_hydration_active: false,
            materialized_file: None,
        }
    }

    #[test]
    fn upload_identity_reuses_prior_cas_only_for_the_same_object_kind() {
        let entry = observed_entry(false);
        let prior_file = PriorPath {
            is_dir: false,
            object_id: Some("obj-file".to_string()),
            revision: Some("revision-file".to_string()),
        };
        assert_eq!(
            upload_identity(&entry, Some(&prior_file)),
            (
                Some("obj-file".to_string()),
                Some("revision-file".to_string())
            )
        );

        let prior_directory = PriorPath {
            is_dir: true,
            object_id: Some("obj-directory".to_string()),
            revision: Some("revision-directory".to_string()),
        };
        assert_eq!(
            upload_identity(&entry, Some(&prior_directory)),
            (None, None),
            "a file replacing a directory must create a new object instead of CAS-writing the directory marker"
        );
    }

    #[test]
    fn identityless_retry_baseline_preserves_same_kind_cas_identity() {
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            std::env::temp_dir().join(format!(
                "berrykeep-monitor-upload-identity-retry-{}",
                uuid::Uuid::new_v4()
            )),
            uuid::Uuid::nil(),
            Arc::new(MockUploader::default()),
        );
        monitor.prior_paths.insert(
            "docs/report.txt".to_string(),
            PriorPath {
                is_dir: false,
                object_id: Some("obj-report".to_string()),
                revision: Some("revision-report".to_string()),
            },
        );
        monitor
            .pending_uploads
            .insert("docs/report.txt".to_string());

        let replacement = observed_entry(false);
        let current = HashMap::from([("docs/report.txt".to_string(), replacement.clone())]);

        // Model the end of a failed upload walk followed by another retry walk.
        // The replacement is materialized and therefore cannot provide CFAPI identity itself.
        monitor.replace_observation_baseline(&current);
        monitor.replace_observation_baseline(&current);

        assert_eq!(
            upload_identity(&replacement, monitor.prior_paths.get("docs/report.txt")),
            (
                Some("obj-report".to_string()),
                Some("revision-report".to_string())
            ),
            "an identityless same-kind replacement must retain the remote CAS identity across retry scans"
        );

        let replacement_directory = observed_entry(true);
        monitor.replace_observation_baseline(&HashMap::from([(
            "docs/report.txt".to_string(),
            replacement_directory,
        )]));
        assert_eq!(
            monitor.prior_paths.get("docs/report.txt"),
            Some(&PriorPath {
                is_dir: true,
                object_id: None,
                revision: None,
            }),
            "a kind change must not inherit the replaced object's CAS identity"
        );
    }

    #[test]
    fn vanished_materialized_replacement_marks_retry_before_advancing_cas_baseline() {
        let sync_root = std::env::temp_dir().join(format!(
            "berrykeep-monitor-vanished-replacement-{}",
            uuid::Uuid::new_v4()
        ));
        let path = "docs/report.txt";
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.clone(),
            uuid::Uuid::nil(),
            Arc::new(MockUploader::default()),
        );
        monitor.prior_paths.insert(
            path.to_string(),
            PriorPath {
                is_dir: false,
                object_id: Some("obj-report".to_string()),
                revision: Some("revision-report".to_string()),
            },
        );
        let mut replacement = observed_entry(false);
        replacement.materialized_file = Some(MaterializedFileSnapshot {
            local_file_identity: None,
            len: 12,
            last_write_time: 34,
        });
        let mut current = HashMap::from([(path.to_string(), replacement.clone())]);

        // Model a save-via-rename replacement captured by snapshot_entries(),
        // followed by the editor's next rename before handle_entry() re-stats it.
        monitor.handle_entry(
            &sync_root.join("docs\\report.txt"),
            path.to_string(),
            &mut current,
        );

        assert!(
            monitor.pending_uploads.contains(path),
            "a vanished replacement must remain pending for the next scan"
        );
        monitor.replace_observation_baseline(&current);
        assert_eq!(
            upload_identity(&replacement, monitor.prior_paths.get(path)),
            (
                Some("obj-report".to_string()),
                Some("revision-report".to_string())
            ),
            "the retry must retain the replaced placeholder's CAS identity"
        );
    }

    #[test]
    fn ambiguous_materialized_upload_marks_retry_instead_of_dropping_cas_intent() {
        let sync_root = std::env::temp_dir().join(format!(
            "berrykeep-monitor-ambiguous-file-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(sync_root.join("docs")).expect("failed to create sync root");
        std::fs::write(sync_root.join("docs\\report.txt"), b"replacement")
            .expect("failed to create replacement");
        let path = "docs/report.txt";
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.clone(),
            uuid::Uuid::nil(),
            Arc::new(MockUploader::default()),
        );
        monitor.prior_paths.insert(
            path.to_string(),
            PriorPath {
                is_dir: false,
                object_id: Some("obj-report".to_string()),
                revision: None,
            },
        );
        let mut replacement = observed_entry(false);
        replacement.materialized_file = Some(MaterializedFileSnapshot {
            local_file_identity: None,
            len: 11,
            last_write_time: 34,
        });
        let mut current = HashMap::from([(path.to_string(), replacement)]);

        monitor.handle_entry(
            &sync_root.join("docs\\report.txt"),
            path.to_string(),
            &mut current,
        );

        assert!(
            monitor.pending_uploads.contains(path),
            "an incomplete CAS pair must remain pending instead of falling back to an unguarded create"
        );
        let _ = std::fs::remove_dir_all(sync_root);
    }

    #[test]
    fn ambiguous_directory_upload_marks_retry() {
        let sync_root = std::env::temp_dir().join(format!(
            "berrykeep-monitor-ambiguous-directory-{}",
            uuid::Uuid::new_v4()
        ));
        let path = "docs";
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root,
            uuid::Uuid::nil(),
            Arc::new(MockUploader::default()),
        );
        let mut directory = observed_entry(true);
        directory.placeholder_object_id = Some("obj-docs".to_string());
        let mut current = HashMap::from([(path.to_string(), directory)]);

        monitor.handle_entry(Path::new(path), path.to_string(), &mut current);

        assert!(
            monitor.pending_uploads.contains(path),
            "an incomplete directory CAS pair must remain pending"
        );
    }

    #[test]
    fn detached_placeholder_identity_does_not_resurrect_prior_cas() {
        let previous = PriorPath {
            is_dir: false,
            object_id: Some("tombstoned-object".to_string()),
            revision: Some("tombstoned-revision".to_string()),
        };
        let mut detached = observed_entry(false);
        detached.is_placeholder = true;
        detached.placeholder_state = Some(PlaceholderSnapshot {
            on_disk_data_size: 16,
            modified_data_size: 16,
            in_sync_state: 0,
            pin_state: 0,
            is_partial: false,
        });

        assert_eq!(
            upload_identity(&detached, Some(&previous)),
            (None, None),
            "an intentionally detached placeholder must upload its dirty bytes as a new object"
        );
        assert_eq!(
            PriorPath::advance(&detached, Some(&previous), true),
            PriorPath::from_observed(&detached),
            "advancing the topology baseline must not restore a detached placeholder identity"
        );
    }

    #[test]
    fn placeholder_classification_failure_never_becomes_a_materialized_upload() {
        let root = std::env::temp_dir().join(format!(
            "berrykeep-monitor-placeholder-classification-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&root).expect("failed to create test root");
        let path = root.join("cold-placeholder.bin");
        std::fs::write(&path, b"metadata-only test file").expect("failed to create test file");

        let entry = snapshot_entry_with_placeholder_state(
            &root,
            "cold-placeholder.bin",
            &path,
            false,
            Err(anyhow::anyhow!(
                "injected placeholder classification failure"
            )),
        );

        assert!(
            entry.placeholder_inspection_error.is_some(),
            "a failed placeholder classification must remain visible as unavailable CFAPI state"
        );
        assert!(
            entry.materialized_file.is_none(),
            "unknown CFAPI state must never produce a materialized-file upload observation"
        );
        assert!(
            UploadObservation::from_observed(&entry).is_none(),
            "unknown CFAPI state must never enter the content upload path"
        );

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn failed_placeholder_inspection_preserves_all_observation_baselines() {
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            std::env::temp_dir().join(format!(
                "berrykeep-monitor-placeholder-inspection-baseline-{}",
                uuid::Uuid::new_v4()
            )),
            uuid::Uuid::nil(),
            Arc::new(MockUploader::default()),
        );
        let mut available = observed_entry(false);
        available.is_placeholder = true;
        available.placeholder_identity_path = Some("docs/report.txt".to_string());
        available.placeholder_object_id = Some("obj-report".to_string());
        available.placeholder_revision = Some("revision-report".to_string());
        available.placeholder_state = Some(PlaceholderSnapshot {
            on_disk_data_size: 0,
            modified_data_size: 0,
            in_sync_state: CF_IN_SYNC_STATE_IN_SYNC,
            pin_state: 0,
            is_partial: true,
        });
        monitor.replace_observation_baseline(&HashMap::from([(
            "docs/report.txt".to_string(),
            available.clone(),
        )]));
        let prior_path = monitor.prior_paths["docs/report.txt"].clone();
        let upload_observation = monitor.upload_observations["docs/report.txt"].clone();
        let hydration_observation = monitor.hydration_observations["docs/report.txt"];

        let mut unavailable = available;
        unavailable.placeholder_object_id = None;
        unavailable.placeholder_revision = None;
        unavailable.placeholder_state = None;
        unavailable.placeholder_inspection_error = Some("injected CFAPI probe failure".to_string());
        let unavailable_snapshot = HashMap::from([("docs/report.txt".to_string(), unavailable)]);

        monitor.update_partial_observation_baseline(&unavailable_snapshot, &HashSet::new());
        assert_eq!(monitor.prior_paths["docs/report.txt"], prior_path);
        assert_eq!(
            monitor.upload_observations["docs/report.txt"], upload_observation,
            "a partial deferred scan must preserve the last successful upload observation"
        );
        assert_eq!(
            monitor.hydration_observations["docs/report.txt"], hydration_observation,
            "a partial deferred scan must preserve the last successful hydration observation"
        );

        monitor.replace_observation_baseline(&unavailable_snapshot);

        assert_eq!(monitor.prior_paths["docs/report.txt"], prior_path);
        assert_eq!(
            monitor.upload_observations["docs/report.txt"], upload_observation,
            "a deferred scan must not erase the last successful upload observation"
        );
        assert_eq!(
            monitor.hydration_observations["docs/report.txt"], hydration_observation,
            "a deferred scan must not erase the last successful hydration observation"
        );
    }

    #[test]
    fn cfapi_inspection_failure_diagnostics_rearm_after_recovery() {
        let mut failures = HashSet::new();
        assert!(update_cfapi_inspection_failure_state(
            &mut failures,
            "docs/report.txt",
            true
        ));
        assert!(!update_cfapi_inspection_failure_state(
            &mut failures,
            "docs/report.txt",
            true
        ));
        assert!(!update_cfapi_inspection_failure_state(
            &mut failures,
            "docs/report.txt",
            false
        ));
        assert!(update_cfapi_inspection_failure_state(
            &mut failures,
            "docs/report.txt",
            true
        ));
    }

    #[test]
    fn idle_unspecified_placeholder_does_not_enable_scan_summary_logging() {
        let summary = DehydrateScanSummary {
            total_entries: 1,
            probed_placeholder_count: 1,
            ..Default::default()
        };

        assert!(
            !should_log_dehydrate_scan_summary(summary, 0, 0),
            "an idle placeholder without a pin state or eligible action must keep the periodic scan quiet"
        );
    }

    pub(super) fn registered_monitor_test_sync_root(
        test_name: &str,
    ) -> (RegisteredMonitorTestSyncRoot, uuid::Uuid) {
        let registration_lock = crate::lock_sync_root_registration_tests();
        let unique = uuid::Uuid::new_v4();
        let root_path =
            std::env::temp_dir().join(format!("berrykeep-monitor-{test_name}-{unique}"));
        let registration = SyncRootRegistration::new(
            format!("test-monitor-{test_name}-{unique}"),
            "BerryKeep Monitor Test",
            &root_path,
            uuid::Uuid::new_v4(),
            None,
        );
        let identity =
            register_sync_root(&registration).expect("test sync root registration should succeed");

        (
            RegisteredMonitorTestSyncRoot {
                root_path,
                _registration_lock: registration_lock,
            },
            identity.provider_instance_id,
        )
    }

    pub(super) fn create_clean_provider_placeholder(
        sync_root: &std::path::Path,
        provider_instance_id: uuid::Uuid,
        path: &str,
    ) {
        apply_action_plan(
            sync_root,
            &CfapiActionPlan {
                actions: vec![CfapiAction::EnsurePlaceholder {
                    object_id: Some("test-object".to_string()),
                    path: path.to_string(),
                    remote_version: "newer-revision".to_string(),
                    remote_content_hash: "newer-content-hash".to_string(),
                    remote_size: Some(1_024),
                    remote_content_fingerprint: Some("newer-fingerprint".to_string()),
                    remote_modified_at_unix: Some(1_725_000_001),
                    remote_media: None,
                }],
            },
            provider_instance_id,
            true,
        )
        .expect("clean provider placeholder should be created");
    }

    fn stale_snapshot_without_removed_path() -> SyncSnapshot {
        SyncSnapshot {
            local: Vec::new(),
            remote: vec![NamespaceEntry::file(
                "small-unrelated-change.txt",
                "unrelated-revision",
                "unrelated-hash",
            )],
        }
    }

    #[test]
    fn seed_seen_makes_startup_walk_passive_for_existing_entries() {
        let unique = uuid::Uuid::new_v4();
        let sync_root = std::env::temp_dir().join(format!("berrykeep-monitor-seed-seen-{unique}"));
        std::fs::create_dir_all(sync_root.join("docs")).expect("failed to create sync root");
        std::fs::write(sync_root.join("docs").join("readme.txt"), b"hello")
            .expect("failed to seed existing file");

        let uploader = Arc::new(MockUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.clone(),
            uuid::Uuid::nil(),
            uploader.clone(),
        );
        monitor.seed_seen();
        monitor.walk();

        assert!(
            uploader
                .uploads
                .lock()
                .expect("uploads lock poisoned")
                .is_empty(),
            "startup walk should not upload pre-existing entries after seed_seen"
        );
        assert!(
            uploader
                .deletes
                .lock()
                .expect("deletes lock poisoned")
                .is_empty(),
            "startup walk should not emit deletes after seed_seen"
        );

        let _ = std::fs::remove_dir_all(sync_root);
    }

    #[test]
    fn seed_remote_entries_keeps_local_only_files_pending_for_upload() {
        let unique = uuid::Uuid::new_v4();
        let sync_root =
            std::env::temp_dir().join(format!("berrykeep-monitor-remote-seed-{unique}"));
        std::fs::create_dir_all(sync_root.join("docs")).expect("failed to create sync root");
        std::fs::write(
            sync_root.join("docs").join("readme.txt"),
            b"remote baseline",
        )
        .expect("failed to seed remote placeholder stand-in");
        std::fs::write(sync_root.join("local-only.txt"), b"local upload")
            .expect("failed to seed local-only file");

        let uploader = Arc::new(MockUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.clone(),
            uuid::Uuid::nil(),
            uploader.clone(),
        );
        monitor.seed_remote_entries(&CfapiActionPlan {
            actions: vec![CfapiAction::EnsurePlaceholder {
                object_id: Some("obj-readme".to_string()),
                path: "docs/readme.txt".to_string(),
                remote_version: "v1".to_string(),
                remote_content_hash: "h1".to_string(),
                remote_size: None,
                remote_content_fingerprint: None,
                remote_modified_at_unix: None,
                remote_media: None,
            }],
        });
        monitor.walk();

        let uploads = uploader
            .uploads
            .lock()
            .expect("uploads lock poisoned")
            .clone();
        assert!(
            uploads.iter().any(|path| path == "local-only.txt"),
            "startup walk should still upload pre-existing local-only files"
        );
        assert!(
            uploads
                .iter()
                .all(|path| path != "docs/" && path != "docs/readme.txt"),
            "startup walk should not re-upload remote-seeded entries"
        );

        let _ = std::fs::remove_dir_all(sync_root);
    }

    #[test]
    fn failed_upload_is_retried_on_next_walk_for_local_file() {
        let unique = uuid::Uuid::new_v4();
        let sync_root =
            std::env::temp_dir().join(format!("berrykeep-monitor-retry-local-file-{unique}"));
        std::fs::create_dir_all(&sync_root).expect("failed to create sync root");

        let uploader = Arc::new(FailOnceUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.clone(),
            uuid::Uuid::nil(),
            uploader.clone(),
        );
        monitor.seed_seen();

        std::fs::write(sync_root.join("retry.txt"), b"retry me")
            .expect("failed to create local retry file");

        monitor.walk();
        monitor.walk();

        let attempts = uploader
            .attempts
            .lock()
            .expect("attempts lock poisoned")
            .get("retry.txt")
            .copied()
            .unwrap_or(0);
        assert_eq!(
            attempts,
            2,
            "local file should be retried after an upload failure; observations={:?}",
            monitor.snapshot_entries()
        );
        assert_eq!(
            uploader
                .uploads
                .lock()
                .expect("uploads lock poisoned")
                .as_slice(),
            ["retry.txt"],
            "second walk should complete the upload"
        );

        let _ = std::fs::remove_dir_all(sync_root);
    }

    #[test]
    fn remote_applied_directory_is_suppressed_but_later_local_directory_uploads() {
        let unique = uuid::Uuid::new_v4();
        let sync_root =
            std::env::temp_dir().join(format!("berrykeep-monitor-remote-apply-{unique}"));
        std::fs::create_dir_all(&sync_root).expect("failed to create sync root");

        let uploader = Arc::new(MockUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.clone(),
            uuid::Uuid::nil(),
            uploader.clone(),
        );
        monitor.seed_seen();
        let remote_applied = monitor.remote_applied_tracker();

        std::fs::create_dir_all(sync_root.join("docs")).expect("failed to create remote directory");
        remote_applied.record_plan(&CfapiActionPlan {
            actions: vec![CfapiAction::EnsureDirectory {
                object_id: None,
                path: "docs".to_string(),
                remote_version: None,
            }],
        });
        monitor.walk();

        assert!(
            uploader
                .uploads
                .lock()
                .expect("uploads lock poisoned")
                .is_empty(),
            "remote-applied directory should not be echoed back as local upload"
        );

        remote_applied.record_plan(&CfapiActionPlan {
            actions: vec![CfapiAction::EnsureDirectory {
                object_id: None,
                path: "docs".to_string(),
                remote_version: None,
            }],
        });
        monitor.walk();
        std::fs::remove_dir(sync_root.join("docs")).expect("failed to remove remote directory");
        monitor.walk();
        std::fs::create_dir(sync_root.join("docs")).expect("failed to recreate directory locally");
        monitor.walk();

        std::fs::create_dir_all(sync_root.join("local")).expect("failed to create local directory");
        monitor.walk();

        let uploads = uploader
            .uploads
            .lock()
            .expect("uploads lock poisoned")
            .clone();
        assert!(
            uploads.iter().any(|path| path == "docs/"),
            "a later local recreation must not consume a stale remote suppression, uploads={uploads:?}"
        );
        assert!(
            uploads.iter().any(|path| path == "local/"),
            "later local directory should still upload normally, uploads={uploads:?}"
        );

        let _ = std::fs::remove_dir_all(sync_root);
    }

    #[test]
    fn directory_replacing_file_is_uploaded_as_a_new_marker() {
        let unique = uuid::Uuid::new_v4();
        let sync_root =
            std::env::temp_dir().join(format!("berrykeep-monitor-file-to-directory-{unique}"));
        std::fs::create_dir_all(sync_root.join("docs")).expect("failed to create sync root");
        let replaced_path = sync_root.join("docs").join("entry");
        std::fs::write(&replaced_path, b"old file").expect("failed to create original file");

        let uploader = Arc::new(MockUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.clone(),
            uuid::Uuid::nil(),
            uploader.clone(),
        );
        monitor.seed_seen();

        std::fs::remove_file(&replaced_path).expect("failed to remove original file");
        std::fs::create_dir(&replaced_path).expect("failed to replace file with directory");
        monitor.walk();

        assert_eq!(
            uploader
                .uploads
                .lock()
                .expect("uploads lock poisoned")
                .as_slice(),
            ["docs/entry/"],
            "a directory replacing a file must not be hidden by the prior file topology; observations={:?}",
            monitor.snapshot_entries()
        );

        let _ = std::fs::remove_dir_all(sync_root);
    }

    #[test]
    fn successful_directory_upload_refreshes_the_topology_revision() {
        let (sync_root, provider_instance_id) =
            registered_monitor_test_sync_root("directory-upload-seen-revision");
        let uploader = Arc::new(MockUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.root_path.clone(),
            provider_instance_id,
            uploader.clone(),
        );
        monitor.seed_seen();
        std::fs::create_dir_all(sync_root.root_path.join("docs"))
            .expect("local directory should be created");

        monitor.walk();
        monitor.walk();

        let uploads = uploader
            .uploads
            .lock()
            .expect("uploads lock poisoned")
            .clone();
        assert_eq!(
            uploads,
            vec!["docs/"],
            "the receipt revision must become the next monitor baseline instead of re-uploading the unchanged directory"
        );
    }

    #[test]
    fn successful_local_placeholder_rename_records_the_post_rename_revision() {
        let (sync_root, provider_instance_id) =
            registered_monitor_test_sync_root("rename-post-mutation-revision");
        let old_path = "docs/before.txt";
        let new_path = "archive/after.txt";
        create_clean_provider_placeholder(&sync_root.root_path, provider_instance_id, old_path);

        let old_full_path = sync_root.root_path.join("docs\\before.txt");
        let new_full_path = sync_root.root_path.join("archive\\after.txt");
        std::fs::create_dir_all(
            new_full_path
                .parent()
                .expect("renamed placeholder should have a parent"),
        )
        .expect("rename target parent should be created");
        std::fs::rename(&old_full_path, &new_full_path)
            .expect("placeholder should be renamed locally");
        let deny_read_handle = std::fs::OpenOptions::new()
            .write(true)
            .share_mode(FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .open(&new_full_path)
            .expect("test should hold a handle that denies shared data reads");

        repair_locally_renamed_object(
            &sync_root.root_path,
            &new_full_path,
            new_path,
            provider_instance_id,
            false,
            &ObjectRenameReceipt {
                object_id: "test-object".to_string(),
                remote_version: "revision-after-rename".to_string(),
            },
        )
        .expect("successful rename should update placeholder metadata");
        drop(deny_read_handle);

        let file = open_sync_path(&new_full_path, false)
            .expect("renamed placeholder should remain accessible");
        let info = cf_get_placeholder_standard_info_with_identity(&file)
            .expect("renamed placeholder identity should be readable");
        assert_eq!(
            info.info().OnDiskDataSize,
            0,
            "repairing a cold renamed placeholder must not hydrate its content"
        );
        assert_eq!(info.info().ModifiedDataSize, 0);
        let identity = decode_placeholder_file_identity(info.file_identity())
            .expect("renamed placeholder identity should decode");
        assert_eq!(identity.object_id.as_deref(), Some("test-object"));
        assert_eq!(
            identity.remote_version.as_deref(),
            Some("revision-after-rename")
        );
        assert_eq!(identity.path, new_path);
    }

    #[test]
    fn conflicted_local_placeholder_rename_does_not_hydrate_content() {
        let (sync_root, provider_instance_id) =
            registered_monitor_test_sync_root("rename-conflict-stays-cold");
        let path = "docs/conflicted.txt";
        create_clean_provider_placeholder(&sync_root.root_path, provider_instance_id, path);
        let full_path = sync_root.root_path.join("docs\\conflicted.txt");
        let deny_read_handle = std::fs::OpenOptions::new()
            .write(true)
            .share_mode(FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .open(&full_path)
            .expect("test should hold a handle that denies shared data reads");

        mark_local_rename_conflict(&full_path);
        drop(deny_read_handle);

        let file = open_sync_path(&full_path, false)
            .expect("conflicted placeholder should remain accessible");
        let info = cf_get_placeholder_standard_info_with_identity(&file)
            .expect("conflicted placeholder state should remain readable");
        assert_eq!(info.info().InSyncState, CF_IN_SYNC_STATE_NOT_IN_SYNC);
        assert_eq!(
            info.info().OnDiskDataSize,
            0,
            "marking a rename conflict must not hydrate a cold placeholder"
        );
        assert_eq!(info.info().ModifiedDataSize, 0);
    }

    #[test]
    fn incomplete_snapshot_preserves_missing_paths_and_skips_delete_emission() {
        let unique = uuid::Uuid::new_v4();
        let sync_root =
            std::env::temp_dir().join(format!("berrykeep-monitor-partial-scan-{unique}"));
        std::fs::create_dir_all(&sync_root).expect("failed to create sync root");

        let uploader = Arc::new(MockUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.clone(),
            uuid::Uuid::nil(),
            uploader.clone(),
        );
        monitor.prior_paths.insert(
            String::from("docs/keep.txt"),
            PriorPath::from_observed(&observed_entry(false)),
        );
        monitor.prior_paths.insert(
            String::from("docs/old-name.txt"),
            PriorPath::from_observed(&observed_entry(false)),
        );

        let mut current =
            HashMap::from([(String::from("docs/new-name.txt"), observed_entry(false))]);
        let handled_renames = HashSet::from([
            String::from("docs/old-name.txt"),
            String::from("docs/new-name.txt"),
        ]);

        let preserved_count =
            monitor.update_partial_observation_baseline(&current, &handled_renames);

        assert_eq!(preserved_count, 1);
        assert!(monitor.prior_paths.contains_key("docs/keep.txt"));
        assert!(!monitor.prior_paths.contains_key("docs/old-name.txt"));

        monitor
            .handle_deleted_entries(&mut current, &handled_renames)
            .unwrap();

        assert!(
            uploader
                .deletes
                .lock()
                .expect("deletes lock poisoned")
                .is_empty(),
            "incomplete snapshots should not emit deletes for omitted entries"
        );

        let _ = std::fs::remove_dir_all(sync_root);
    }

    #[test]
    fn monitor_does_not_turn_snapshot_absence_into_remote_delete() {
        let (sync_root, provider_instance_id) =
            registered_monitor_test_sync_root("reconciler-removal-delete-echo");
        let path = "photos/after-upload.jpg";
        create_clean_provider_placeholder(&sync_root.root_path, provider_instance_id, path);

        let uploader = Arc::new(MockUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.root_path.clone(),
            provider_instance_id,
            uploader.clone(),
        );
        monitor.seed_seen();
        assert!(
            monitor
                .prior_paths
                .get(path)
                .and_then(|entry| entry.object_id.as_deref())
                .is_some_and(|object_id| object_id == "test-object"),
            "the monitor has observed the real provider placeholder before reconciliation"
        );

        let report = reconcile_existing_placeholders(
            &sync_root.root_path,
            &stale_snapshot_without_removed_path(),
            provider_instance_id,
        )
        .expect("current reconciliation should complete");
        assert!(report.deleted_paths.is_empty());
        assert!(report.preserved_paths.contains(path));
        monitor.walk();

        assert!(
            uploader
                .deletes
                .lock()
                .expect("deletes lock poisoned")
                .is_empty()
        );
    }

    #[test]
    fn monitor_user_file_delete_is_propagated_exactly_once() {
        // Control behavior: later origin tracking must preserve propagation of genuine user
        // deletions, while suppressing only adapter-applied removals.
        let (sync_root, provider_instance_id) =
            registered_monitor_test_sync_root("user-delete-count");
        let path = "documents/user-deleted.txt";
        create_clean_provider_placeholder(&sync_root.root_path, provider_instance_id, path);
        let removed_path = sync_root.root_path.join("documents\\user-deleted.txt");

        let uploader = Arc::new(MockUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.root_path.clone(),
            provider_instance_id,
            uploader.clone(),
        );
        monitor.seed_seen();
        std::fs::remove_file(&removed_path).expect("failed to simulate user deletion");
        monitor.walk();
        monitor.walk();

        assert_eq!(
            uploader
                .deletes
                .lock()
                .expect("deletes lock poisoned")
                .as_slice(),
            ["test-object"],
            "a user file deletion is emitted exactly once after the monitor advances its topology baseline"
        );
    }

    #[test]
    fn monitor_directory_marker_delete_uses_object_identity_and_revision() {
        let uploader = Arc::new(MockUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            std::env::temp_dir().join(format!(
                "berrykeep-monitor-directory-delete-{}",
                uuid::Uuid::new_v4()
            )),
            uuid::Uuid::nil(),
            uploader.clone(),
        );
        let directory = PriorPath {
            is_dir: true,
            object_id: Some("directory-marker-object".to_string()),
            revision: Some("directory-marker-revision".to_string()),
        };
        monitor
            .prior_paths
            .insert("documents".to_string(), directory);

        monitor
            .handle_deleted_entries(&mut HashMap::new(), &HashSet::new())
            .unwrap();

        assert_eq!(
            uploader
                .deletes
                .lock()
                .expect("deletes lock poisoned")
                .as_slice(),
            ["directory-marker-object"],
            "an explicit directory marker is deleted by its stable object identity"
        );
        assert_eq!(
            uploader
                .delete_revisions
                .lock()
                .expect("delete_revisions lock poisoned")
                .as_slice(),
            ["directory-marker-revision"],
            "the deletion retains the marker's expected revision as its CAS precondition"
        );
    }

    #[test]
    fn local_rename_detection_requires_same_placeholder_object_id() {
        let mut previous_entry = observed_entry(false);
        previous_entry.placeholder_identity_path = Some("docs/old.txt".to_string());
        previous_entry.placeholder_object_id = Some("obj-document".to_string());
        previous_entry.placeholder_revision = Some("revision-3".to_string());
        let current_entry = previous_entry.clone();

        let pairs = detect_local_object_renames(
            &HashMap::from([(
                "docs/old.txt".to_string(),
                PriorPath::from_observed(&previous_entry),
            )]),
            &HashMap::from([("archive/new.txt".to_string(), current_entry)]),
        );

        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].from_path, "docs/old.txt");
        assert_eq!(pairs[0].to_path, "archive/new.txt");
        assert_eq!(pairs[0].detection, "placeholder-identity");
    }

    #[test]
    fn local_directory_rename_detection_requires_same_placeholder_object_id() {
        let mut previous_entry = observed_entry(true);
        previous_entry.placeholder_identity_path = Some("docs".to_string());
        previous_entry.placeholder_object_id = Some("obj-directory".to_string());
        previous_entry.placeholder_revision = Some("revision-3".to_string());
        let current_entry = previous_entry.clone();

        let pairs = detect_local_object_renames(
            &HashMap::from([(
                "docs".to_string(),
                PriorPath::from_observed(&previous_entry),
            )]),
            &HashMap::from([("archive".to_string(), current_entry)]),
        );

        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].from_path, "docs");
        assert_eq!(pairs[0].to_path, "archive");
    }

    #[test]
    fn pending_rename_tracks_a_second_move_or_delete_across_restart() {
        struct ChainedUploader {
            renames: Mutex<Vec<String>>,
            deletes: Mutex<Vec<(String, String)>>,
        }
        impl Uploader for ChainedUploader {
            fn upload_reader(
                &self,
                _: &str,
                _: &mut dyn Read,
                _: u64,
            ) -> anyhow::Result<UploadReceipt> {
                anyhow::bail!("unexpected content upload")
            }
            fn rename_object(
                &self,
                _: &str,
                _: &str,
                to: &str,
            ) -> anyhow::Result<crate::runtime::ObjectRenameReceipt> {
                self.renames.lock().unwrap().push(to.to_owned());
                anyhow::bail!("temporary transport failure")
            }
            fn delete_object(&self, id: &str, rev: &str) -> anyhow::Result<()> {
                self.deletes.lock().unwrap().push((id.into(), rev.into()));
                Ok(())
            }
        }
        for deleted in [false, true] {
            let (sync_root, provider) = registered_monitor_test_sync_root("chained-local-rename");
            create_clean_provider_placeholder(&sync_root.root_path, provider, "a.txt");
            let state = std::env::temp_dir()
                .join(format!("berrykeep-chain-state-{}", uuid::Uuid::new_v4()))
                .join("work.sqlite");
            let uploader = Arc::new(ChainedUploader {
                renames: Mutex::default(),
                deletes: Mutex::default(),
            });
            let mut monitor = SyncRootMonitor::from_store(
                "test",
                sync_root.root_path.clone(),
                provider,
                uploader.clone(),
                sync_agent_core::sync_work::WorkStore::open(&state).unwrap(),
            )
            .unwrap();
            monitor.prepare_startup().unwrap();
            std::fs::rename(
                sync_root.root_path.join("a.txt"),
                sync_root.root_path.join("b.txt"),
            )
            .unwrap();
            monitor.try_walk().unwrap();
            assert_eq!(*uploader.renames.lock().unwrap(), vec!["b.txt"]);
            drop(monitor);
            if deleted {
                std::fs::remove_file(sync_root.root_path.join("b.txt")).unwrap();
            } else {
                std::fs::rename(
                    sync_root.root_path.join("b.txt"),
                    sync_root.root_path.join("c.txt"),
                )
                .unwrap();
            }
            let mut reopened = SyncRootMonitor::from_store(
                "test",
                sync_root.root_path.clone(),
                provider,
                uploader.clone(),
                sync_agent_core::sync_work::WorkStore::open(&state).unwrap(),
            )
            .unwrap();
            reopened.prepare_startup().unwrap();
            assert_eq!(reopened.work.status().unwrap().conflicts, 0);
            if deleted {
                assert_eq!(
                    *uploader.deletes.lock().unwrap(),
                    vec![("test-object".into(), "newer-revision".into())]
                );
                assert!(reopened.work.local_intents().unwrap().is_empty());
            } else {
                assert_eq!(*uploader.renames.lock().unwrap(), vec!["b.txt", "c.txt"]);
                assert!(
                    matches!(&reopened.work.local_intents().unwrap()[0], work::LocalMutation::Rename { from, to, revision, .. } if from == "a.txt" && to == "c.txt" && revision == "newer-revision")
                );
            }
        }
    }

    #[test]
    fn transient_object_id_rename_failure_is_retried_after_topology_baseline_advances() {
        let (sync_root, provider) = registered_monitor_test_sync_root("durable-rename-retry");
        create_clean_provider_placeholder(&sync_root.root_path, provider, "docs/old.txt");
        let uploader = Arc::new(TransientRenameUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.root_path.clone(),
            provider,
            uploader.clone(),
        );
        monitor.seed_seen();
        std::fs::create_dir_all(sync_root.root_path.join("archive")).unwrap();
        std::fs::rename(
            sync_root.root_path.join("docs/old.txt"),
            sync_root.root_path.join("archive/new.txt"),
        )
        .unwrap();
        let mut current = monitor.snapshot_entries().entries;
        let first_handled = monitor.handle_local_object_renames(&mut current).unwrap();
        monitor
            .handle_deleted_entries(&mut current, &first_handled)
            .unwrap();
        assert!(first_handled.contains("docs/old.txt"));
        assert!(first_handled.contains("archive/new.txt"));
        assert_eq!(monitor.work.local_intents().unwrap().len(), 1);

        // This models the end of a scan: only the destination remains in the
        // baseline, so a retry cannot rely on the removed source path.
        monitor.prior_paths = current
            .iter()
            .map(|(path, entry)| (path.clone(), PriorPath::from_observed(entry)))
            .collect();
        let retry = monitor
            .work
            .store
            .claim_next(
                work::LOCAL_SCOPE,
                sync_agent_core::sync_work::now_ms() + 10_000,
                120_000,
            )
            .unwrap()
            .unwrap();
        monitor
            .work
            .store
            .finish(
                &retry,
                sync_agent_core::sync_work::WorkResult::Retry("ready".into()),
                0,
            )
            .unwrap();
        let second_handled = monitor.handle_local_object_renames(&mut current).unwrap();
        monitor
            .handle_deleted_entries(&mut current, &second_handled)
            .unwrap();

        assert!(second_handled.contains("docs/old.txt"));
        assert!(second_handled.contains("archive/new.txt"));
        assert_eq!(monitor.work.local_intents().unwrap().len(), 1);
        assert_eq!(
            *uploader
                .rename_attempts
                .lock()
                .expect("rename_attempts lock poisoned"),
            2,
            "the pending object-id rename must be retried rather than falling back to path operations"
        );
    }

    #[test]
    fn remote_directory_rename_destination_retains_marker_suffix() {
        assert_eq!(remote_rename_destination("archive", true), "archive/");
        assert_eq!(remote_rename_destination("archive/", true), "archive/");
        assert_eq!(
            remote_rename_destination("archive/readme.txt", false),
            "archive/readme.txt"
        );
    }

    #[test]
    fn local_rename_detection_rejects_path_history_with_different_object_id() {
        let mut previous_entry = observed_entry(false);
        previous_entry.placeholder_identity_path = Some("docs/old.txt".to_string());
        previous_entry.placeholder_object_id = Some("obj-old".to_string());
        previous_entry.placeholder_revision = Some("revision-3".to_string());
        let mut current_entry = previous_entry.clone();
        current_entry.placeholder_object_id = Some("obj-new".to_string());

        let pairs = detect_local_object_renames(
            &HashMap::from([(
                "docs/old.txt".to_string(),
                PriorPath::from_observed(&previous_entry),
            )]),
            &HashMap::from([("archive/new.txt".to_string(), current_entry)]),
        );

        assert!(pairs.is_empty());
    }

    #[test]
    fn desired_behavior_monitor_does_not_echo_provider_applied_file_removal_as_server_delete() {
        // Desired behavior: a reconciler-originated local removal should be observed by the
        // monitor but attributed to the adapter, rather than becoming a new server deletion.
        // This fails today because RemoteAppliedTracker tracks directories only.
        let (sync_root, provider_instance_id) =
            registered_monitor_test_sync_root("reconciler-removal-no-delete-echo");
        let path = "photos/remote-tombstone.jpg";
        create_clean_provider_placeholder(&sync_root.root_path, provider_instance_id, path);

        let uploader = Arc::new(MockUploader::default());
        let mut monitor = SyncRootMonitor::new(
            "monitor-test",
            sync_root.root_path.clone(),
            provider_instance_id,
            uploader.clone(),
        );
        monitor.seed_seen();
        std::fs::remove_file(sync_root.root_path.join("photos\\remote-tombstone.jpg"))
            .expect("remote-applied removal should succeed");
        let mut report = RemoteObjectReconcileReport::default();
        report.deleted_paths.insert(path.to_string());
        monitor
            .remote_applied_tracker()
            .record_reconcile_report(&report);
        monitor.walk();

        assert!(
            uploader
                .deletes
                .lock()
                .expect("deletes lock poisoned")
                .is_empty(),
            "a confirmed remote-applied removal must not be echoed back to the server"
        );
    }

    #[test]
    fn reconcile_rename_suppresses_both_source_removal_and_destination_upload() {
        let tracker = RemoteAppliedTracker::default();
        let mut report = RemoteObjectReconcileReport::default();
        report.renamed_paths.insert(
            "docs/source.txt".to_string(),
            "archive/destination.txt".to_string(),
        );

        tracker.record_reconcile_report(&report);

        assert!(tracker.take_file_removal_suppression("docs/source.txt"));
        assert!(tracker.take_file_creation_suppression("archive/destination.txt"));
        assert!(
            !tracker.take_file_creation_suppression("archive/destination.txt"),
            "the destination suppression must be consumed after the monitor observes it"
        );
    }

    #[test]
    fn placeholder_snapshot_only_dehydrates_clean_unpinned_hydrated_file() {
        let eligible = PlaceholderSnapshot {
            on_disk_data_size: 1024,
            modified_data_size: 0,
            in_sync_state: CF_IN_SYNC_STATE_IN_SYNC,
            pin_state: CF_PIN_STATE_UNPINNED,
            is_partial: false,
        };
        assert!(eligible.should_dehydrate());

        let pinned = PlaceholderSnapshot {
            pin_state: CF_PIN_STATE_PINNED,
            ..eligible
        };
        assert!(!pinned.should_dehydrate());

        let unspecified = PlaceholderSnapshot {
            pin_state: CF_PIN_STATE_UNSPECIFIED,
            ..eligible
        };
        assert!(!unspecified.should_dehydrate());

        let dirty = PlaceholderSnapshot {
            modified_data_size: 1,
            ..eligible
        };
        assert!(!dirty.should_dehydrate());

        let not_in_sync = PlaceholderSnapshot {
            in_sync_state: CF_IN_SYNC_STATE_NOT_IN_SYNC,
            ..eligible
        };
        assert!(!not_in_sync.should_dehydrate());

        let already_dehydrated = PlaceholderSnapshot {
            on_disk_data_size: 0,
            ..eligible
        };
        assert!(!already_dehydrated.should_dehydrate());

        let partial_pinned = PlaceholderSnapshot {
            on_disk_data_size: 1024,
            modified_data_size: 0,
            in_sync_state: CF_IN_SYNC_STATE_IN_SYNC,
            pin_state: CF_PIN_STATE_PINNED,
            is_partial: true,
        };
        assert!(partial_pinned.should_hydrate());

        let fully_hydrated_pinned = PlaceholderSnapshot {
            is_partial: false,
            ..partial_pinned
        };
        assert!(!fully_hydrated_pinned.should_hydrate());
    }

    #[test]
    fn startup_seed_does_not_schedule_hydration_for_unchanged_pinned_placeholder() {
        let observation = HydrationObservation {
            eligible: true,
            provider_hydration_active: false,
            on_disk_data_size: 0,
        };

        assert!(
            !should_schedule_placeholder_hydration(Some(observation), observation),
            "seeded startup snapshot should not auto-hydrate an unchanged pinned placeholder",
        );
    }

    #[test]
    fn monitor_only_schedules_hydration_when_entry_newly_becomes_eligible() {
        let previous = HydrationObservation {
            eligible: false,
            provider_hydration_active: false,
            on_disk_data_size: 0,
        };
        let current = HydrationObservation {
            eligible: true,
            provider_hydration_active: false,
            on_disk_data_size: 0,
        };

        assert!(
            should_schedule_placeholder_hydration(Some(previous), current),
            "a placeholder that newly becomes pinned and partially hydrated should be eligible",
        );
        assert!(
            !should_schedule_placeholder_hydration(Some(current), current),
            "already-eligible placeholders should not reschedule hydration on every walk",
        );
    }

    #[test]
    fn monitor_defers_hydration_while_provider_hydration_is_active() {
        let observation = HydrationObservation {
            eligible: true,
            provider_hydration_active: true,
            on_disk_data_size: 0,
        };

        assert!(
            !should_schedule_placeholder_hydration(None, observation),
            "provider-owned hydration should suppress overlapping explicit hydrates",
        );
    }

    #[test]
    fn monitor_retries_hydration_after_provider_hydration_clears() {
        let previous = HydrationObservation {
            eligible: true,
            provider_hydration_active: true,
            on_disk_data_size: 0,
        };
        let current = HydrationObservation {
            provider_hydration_active: false,
            ..previous
        };

        assert!(
            should_schedule_placeholder_hydration(Some(previous), current),
            "a stuck partial placeholder should retry once provider-owned hydration clears",
        );
    }

    #[test]
    fn monitor_retries_hydration_after_partial_progress_changes() {
        let previous = HydrationObservation {
            eligible: true,
            provider_hydration_active: false,
            on_disk_data_size: 0,
        };
        let current = HydrationObservation {
            on_disk_data_size: 3_883_008,
            ..previous
        };

        assert!(
            should_schedule_placeholder_hydration(Some(previous), current),
            "partial hydration progress should allow one more explicit hydrate pass",
        );
    }

    #[test]
    fn clean_placeholder_state_never_requests_a_content_upload() {
        let clean = PlaceholderSnapshot {
            on_disk_data_size: 0,
            modified_data_size: 0,
            in_sync_state: CF_IN_SYNC_STATE_IN_SYNC,
            pin_state: CF_PIN_STATE_UNPINNED,
            is_partial: true,
        };

        assert!(
            !placeholder_has_uploadable_local_content(clean),
            "a clean cold placeholder has no local content to upload",
        );
    }

    #[test]
    fn dirty_placeholder_state_requests_a_content_upload() {
        let modified = PlaceholderSnapshot {
            on_disk_data_size: 4096,
            modified_data_size: 512,
            in_sync_state: CF_IN_SYNC_STATE_IN_SYNC,
            pin_state: CF_PIN_STATE_UNPINNED,
            is_partial: false,
        };
        let not_in_sync = PlaceholderSnapshot {
            modified_data_size: 0,
            in_sync_state: CF_IN_SYNC_STATE_NOT_IN_SYNC,
            ..modified
        };

        assert!(placeholder_has_uploadable_local_content(modified));
        assert!(placeholder_has_uploadable_local_content(not_in_sync));

        let cold_not_in_sync = PlaceholderSnapshot {
            on_disk_data_size: 0,
            is_partial: true,
            ..not_in_sync
        };
        assert!(
            !placeholder_has_uploadable_local_content(cold_not_in_sync),
            "the monitor must not read a placeholder that has no local data"
        );

        let empty_not_in_sync = PlaceholderSnapshot {
            on_disk_data_size: 0,
            is_partial: false,
            ..not_in_sync
        };
        assert!(
            placeholder_has_uploadable_local_content(empty_not_in_sync),
            "a locally truncated empty placeholder must remain uploadable"
        );

        let partial_not_in_sync = PlaceholderSnapshot {
            is_partial: true,
            ..not_in_sync
        };
        assert!(
            !placeholder_has_uploadable_local_content(partial_not_in_sync),
            "the monitor must not hydrate missing ranges to upload an unmodified partial placeholder"
        );
    }
}
