use crate::membership::MembershipRecord;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

const DEFAULT_CURRENT_OBJECTS_CACHE_CAPACITY: usize = 100_000;
const OBJECT_ID_MIGRATION_VERSION_INDEX_BATCH_SIZE: usize = 128;
const OBJECT_ID_MIGRATION_PROGRESS_LOG_INTERVAL: usize = 1_024;
const STORE_HISTORY_PROJECTION_BACKFILL_BATCH_SIZE: usize = 256;
const STORE_INDEX_VERSION_LOOKUP_CONCURRENCY: usize = 32;
const METADATA_SCHEMA_VERSION_OBJECT_ID: i64 = 2;
const METADATA_SCHEMA_VERSION_HISTORY_HEAD_PROJECTION: i64 = METADATA_SCHEMA_VERSION_OBJECT_ID + 1;
const METADATA_SCHEMA_VERSION_CURRENT: i64 = METADATA_SCHEMA_VERSION_HISTORY_HEAD_PROJECTION;
pub(super) const CONTENT_REPAIR_TASK_LEGACY_FINGERPRINT: &str = "__legacy__";
/// A source-topology change deliberately caps the ordinary exponential
/// backoff at this interval so newly reachable content is retried promptly.
/// This is a rate limit: flapping topology can trigger one attempt per
/// interval instead of preserving the longer ordinary backoff.
pub(super) const CONTENT_REPAIR_SOURCE_CHANGE_MIN_RETRY_INTERVAL_SECS: u64 = 60;
pub(super) const OBJECT_ID_BACKFILL_KEY: &str = "object_id_backfill_v2";
pub(super) const GALLERY_CAPTURE_FALLBACK_BACKFILL_KEY: &str = "gallery_capture_fallback_v1";
pub(super) const GALLERY_SIDECAR_LABEL_BACKFILL_KEY: &str = "gallery_sidecar_labels_v1";
pub(super) const GALLERY_SIDECAR_GPS_BACKFILL_KEY: &str = "gallery_sidecar_gps_v2";
pub(super) const HISTORY_HEAD_PROJECTION_BACKFILL_CURSOR_KEY: &str =
    "history_head_projection_backfill_cursor_v1";
pub(super) const HISTORY_HEAD_PROJECTION_BACKFILL_COMPLETE_KEY: &str =
    "history_head_projection_backfill_complete_v1";

fn object_id_migration_lock_path(metadata_db_path: &Path) -> PathBuf {
    let mut file_name = metadata_db_path
        .file_name()
        .unwrap_or_default()
        .to_os_string();
    file_name.push(".object-id-migration.lock");
    metadata_db_path.with_file_name(file_name)
}

async fn acquire_object_id_migration_lock(metadata_db_path: &Path) -> Result<std::fs::File> {
    let lock_path = object_id_migration_lock_path(metadata_db_path);
    tokio::task::spawn_blocking(move || {
        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .with_context(|| {
                format!(
                    "failed to open object ID migration lock file {}",
                    lock_path.display()
                )
            })?;
        FileExt::lock_exclusive(&lock_file).with_context(|| {
            format!(
                "failed to acquire object ID migration lock {}",
                lock_path.display()
            )
        })?;
        Ok(lock_file)
    })
    .await
    .context("object ID migration lock task failed")?
}

fn current_objects_cache_capacity() -> usize {
    common::legacy_compatibility::var("BERRYKEEP_CURRENT_OBJECTS_CACHE_CAPACITY")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(DEFAULT_CURRENT_OBJECTS_CACHE_CAPACITY)
}

pub(super) fn compress_snapshot_json(data: &[u8]) -> Result<Vec<u8>> {
    zstd::encode_all(data, 3).context("failed to compress snapshot json")
}

pub(super) fn decompress_snapshot_json(data: &[u8]) -> Result<Vec<u8>> {
    const ZSTD_MAGIC: &[u8] = &[0x28, 0xB5, 0x2F, 0xFD];
    if data.starts_with(ZSTD_MAGIC) {
        zstd::decode_all(data).context("failed to decompress snapshot json")
    } else {
        Ok(data.to_vec())
    }
}

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use common::NodeId;
use common::content_fingerprint::content_fingerprint_from_chunk_refs;
use common::range_chunk_cache::RangeChunkCache;
use common::xmp::{
    XmpGeoInference, XmpGeoLocation, XmpSidecar, is_sidecar_key, media_key_for_sidecar,
    sidecar_key_for_media,
};
use fs2::FileExt;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use tokio::time::Instant;
use tracing::{info, warn};
use uuid::Uuid;

pub(crate) mod content_recovery;
pub(super) mod data_scrub;
mod gallery_capture_time;
mod gallery_labels;
mod gallery_summary_cache;
pub(super) mod manifest_reader;
pub(super) mod media_cache;
pub(super) mod media_tools;
pub(crate) mod retained_content;
mod sqlite_impl;
mod systemd_mount_protection;
#[cfg(feature = "turso-metadata")]
mod turso_impl;

use self::content_recovery::ContentRepairTask;
use self::gallery_summary_cache::GallerySummaryCache;
pub(crate) use self::gallery_summary_cache::{
    GalleryCaptureSummaryBusyError, GallerySummaryCacheValue, GallerySummaryMiss,
    GallerySummaryProgress, GallerySummaryRefreshStatus, GallerySummaryScope,
};
use self::sqlite_impl::SqliteMetadataStore;
#[cfg(feature = "turso-metadata")]
use self::turso_impl::TursoMetadataStore;
use super::cluster::NodeDescriptor;
use super::{
    DataScrubRunRecord, ManualRepairActionRunRecord, RepairRunRecord,
    operations::{OperationResultChunk, OperationRun},
};

pub use data_scrub::DataScrubReport;
pub use media_cache::{
    CachedMediaMetadata, MediaCacheLookup, MediaCacheStatus, MediaGpsCoordinates,
    media_cache_retry_due, promote_cached_media_metadata_to_incomplete,
};
pub use media_tools::{
    HostDependencyCheck, HostDependencyReport, HostDependencySeverity, HostDependencyStatus,
};

pub(crate) async fn systemd_mount_protection_checks(
    data_dir: &Path,
    storage_paths: &[StoragePathConfig],
) -> Vec<HostDependencyCheck> {
    systemd_mount_protection::mount_protection_checks(data_dir, storage_paths).await
}

pub(crate) use data_scrub::DataScrubber;
#[cfg(test)]
pub(crate) use data_scrub::{DataScrubIssue, DataScrubIssueKind, DataScrubRunTestHook};
pub(super) use gallery_capture_time::version_created_at_unix_from_payload;
pub(crate) use gallery_capture_time::{effective_gallery_captured_at_unix, filename_capture_time};
pub(super) use gallery_labels::{
    GALLERY_LABELS_COLUMN, GALLERY_LABELS_COLUMN_DEFINITION, GalleryLabelFilter,
    decode_gallery_labels, encode_gallery_labels, gallery_label_filter_matches,
    gallery_label_filter_matches_json, gallery_label_predicates,
};
use media_cache::MediaCacheBuildConfig;
#[cfg(test)]
pub(crate) use media_cache::mobile_viewer_thumbnail_profile;
#[cfg(test)]
use media_cache::{
    MEDIA_CACHE_INCOMPLETE_RETRY_SECS, MEDIA_CACHE_SCHEMA_VERSION, MediaCacheImageLimits,
    exif_gps_coordinate, parse_exif_taken_at, parse_ffprobe_timestamp, parse_frame_rate_millihertz,
    persist_media_cache_record_with_payload, preferred_video_seek_time,
};
pub(crate) use media_cache::{MediaCacheWorker, current_media_cache_metadata};
pub(crate) use media_cache::{grid_thumbnail_profile, thumbnail_profile_from_query};
use media_tools::MediaToolPaths;

pub(super) fn decode_content_repair_task(
    manifest_hash: &str,
    task_json: &[u8],
) -> Option<ContentRepairTask> {
    match serde_json::from_slice::<ContentRepairTask>(task_json) {
        Ok(task) if task.reference.manifest_hash == manifest_hash => Some(task),
        Ok(task) => {
            warn!(
                manifest_hash,
                task_manifest_hash = task.reference.manifest_hash,
                "discarding content repair task with a mismatched manifest hash"
            );
            None
        }
        Err(error) => {
            warn!(
                manifest_hash,
                error = %error,
                "discarding unreadable content repair task"
            );
            None
        }
    }
}

const CHUNK_SIZE: usize = 1024 * 1024;
pub(crate) const TOMBSTONE_MANIFEST_HASH: &str = "__tombstone__";
const SLOW_STORAGE_WRITE_LOG_THRESHOLD_MS: u128 = 100;
// GC deliberately has no global lock while walking a large chunk store. Keep
// atomic-write scratch files for this minimum period so the sweep cannot race a
// slow live write, while still reclaiming leftovers from interrupted installs.
const CHUNK_ATOMIC_TEMP_MIN_RETENTION_SECS: u64 = 10 * 60;
const SLOW_MEDIA_CACHE_LOOKUP_LOG_THRESHOLD_MS: u128 = 250;
const READ_THROUGH_CACHE_CLASS: &str = "read_through";
const LEGACY_RENAME_RECONCILE_UPDATE_SAMPLE_LIMIT: usize = 64;
const DELETE_RECREATE_LOOP_REPAIR_SAMPLE_LIMIT: usize = 64;
const SNAPSHOT_HISTORY_COMPACTION_SAMPLE_LIMIT: usize = 64;
const SNAPSHOT_HISTORY_COMPACTION_CHANGED_PATH_SAMPLE_LIMIT: usize = 8;
/// Bounds how many retained manifests `cleanup_unreferenced` loads into memory at once
/// while computing protected chunks/media fingerprints, so GC peak memory stays flat
/// as total manifest count grows.
const GC_MANIFEST_LOAD_BATCH_SIZE: usize = 500;
/// Rough per-entry cost of a resident `current_objects_cache` slot (key stored once in
/// the lookup map plus once in the LRU order queue, value holds two id/hash strings),
/// used only for the dashboard's memory-attribution estimate.
const CURRENT_OBJECT_CACHE_ENTRY_ESTIMATED_BYTES: u64 = 300;
const SNAPSHOT_HISTORY_MAX_BATCH_WINDOW_SECS: u64 = 2 * 60 * 60;
const STORAGE_POOL_CONFIG_ENV: &str = "BERRYKEEP_STORAGE_CONFIG";
const STORAGE_POOL_CONFIG_FILE: &str = "storage-pool.json";
const STORAGE_POOL_PATH_MARKER_FILE: &str = ".berrykeep-storage-path.json";
const STORAGE_POOL_CONFIG_VERSION: u32 = 1;
/// Largest XMP sidecar the label ingest reads into memory. Sidecars written by
/// cameras and photo tools stay in the kilobyte range; the bound keeps an
/// arbitrary object that merely carries the `.xmp` suffix from being assembled
/// in full just to be parsed.
const MAX_SIDECAR_INGEST_BYTES: usize = 256 * 1024;

/// Returned when changing labels would produce a sidecar that label ingest
/// would later refuse to read.
#[derive(Debug)]
pub(crate) struct SidecarWriteSizeLimitError {
    actual_size_bytes: usize,
}

impl std::fmt::Display for SidecarWriteSizeLimitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "serialized XMP sidecar of {} bytes exceeds the ingest limit of {MAX_SIDECAR_INGEST_BYTES} bytes",
            self.actual_size_bytes
        )
    }
}

impl std::error::Error for SidecarWriteSizeLimitError {}

fn manifest_hash_looks_safe_filename(manifest_hash: &str) -> bool {
    manifest_hash.len() == blake3::OUT_LEN * 2
        && manifest_hash.chars().all(|ch| ch.is_ascii_hexdigit())
}

fn manifest_path_from_hash(
    manifests_dir: &Path,
    manifest_hash: impl AsRef<str>,
) -> Result<PathBuf> {
    let manifest_hash = manifest_hash.as_ref();
    if !manifest_hash_looks_safe_filename(manifest_hash) {
        bail!("invalid manifest hash: {manifest_hash}");
    }
    Ok(manifests_dir.join(format!("{manifest_hash}.json")))
}

/// Node-local configuration for the directories that hold immutable payload data.
///
/// The metadata database, TLS material, and setup state continue to live below the
/// node data directory. Only chunks and manifests are pooled. Keeping this config
/// local is intentional: a node enrollment package must never prescribe host paths.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoragePoolConfig {
    pub version: u32,
    pub paths: Vec<StoragePathConfig>,
}

impl StoragePoolConfig {
    fn legacy(root_dir: &Path) -> Self {
        Self {
            version: STORAGE_POOL_CONFIG_VERSION,
            paths: vec![StoragePathConfig {
                id: "legacy-primary".to_string(),
                path: root_dir.to_path_buf(),
                state: StoragePathState::Active,
                weight: 1,
                reserve_bytes: 0,
            }],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoragePathConfig {
    pub id: String,
    pub path: PathBuf,
    #[serde(default)]
    pub state: StoragePathState,
    #[serde(default = "default_storage_path_weight")]
    pub weight: u32,
    #[serde(default)]
    pub reserve_bytes: u64,
}

fn default_storage_path_weight() -> u32 {
    1
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum StoragePathState {
    #[default]
    Active,
    Draining,
    Disabled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoragePathStats {
    pub id: String,
    pub path: String,
    pub state: StoragePathState,
    pub available: bool,
    pub capacity_bytes: Option<u64>,
    pub free_bytes: Option<u64>,
    pub chunk_store_bytes: u64,
    pub manifest_store_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StoragePoolRebalanceReport {
    pub moved_chunks: usize,
    pub moved_manifests: usize,
    pub skipped_invalid_entries: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StorageContentKind {
    Chunk,
    Manifest,
}

impl StorageContentKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Chunk => "chunk",
            Self::Manifest => "manifest",
        }
    }

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "chunk" => Ok(Self::Chunk),
            "manifest" => Ok(Self::Manifest),
            other => bail!("invalid storage content kind: {other}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StorageLocationState {
    Pending,
    Available,
}

impl StorageLocationState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Available => "available",
        }
    }

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "pending" => Ok(Self::Pending),
            "available" => Ok(Self::Available),
            other => bail!("invalid storage location state: {other}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StorageLocationRecord {
    kind: StorageContentKind,
    hash: String,
    path_id: String,
    size_bytes: u64,
    state: StorageLocationState,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct StoragePathMarker {
    version: u32,
    path_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    node_id: Option<String>,
}

#[derive(Debug, Clone)]
struct StoragePathRuntime {
    config: StoragePathConfig,
    chunks_dir: PathBuf,
    manifests_dir: PathBuf,
    available: bool,
    last_error: Option<String>,
}

#[derive(Clone)]
struct StoragePool {
    config_path: PathBuf,
    paths: Vec<StoragePathRuntime>,
    chunk_locations: Arc<RwLock<HashMap<String, String>>>,
    manifest_locations: Arc<RwLock<HashMap<String, String>>>,
}

impl StoragePool {
    async fn load(root_dir: &Path, node_id: Option<NodeId>) -> Result<Self> {
        fs::create_dir_all(root_dir).await?;
        let config_path = common::legacy_compatibility::var_os(STORAGE_POOL_CONFIG_ENV)
            .map(PathBuf::from)
            .unwrap_or_else(|| root_dir.join("state").join(STORAGE_POOL_CONFIG_FILE));
        let config = match fs::read(&config_path).await {
            Ok(payload) => {
                serde_json::from_slice::<StoragePoolConfig>(&payload).with_context(|| {
                    format!("invalid storage pool config {}", config_path.display())
                })?
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                StoragePoolConfig::legacy(root_dir)
            }
            Err(err) => return Err(err.into()),
        };
        Self::from_config(config_path, config, node_id).await
    }

    #[cfg(test)]
    async fn from_test_config(config_path: PathBuf, config: StoragePoolConfig) -> Result<Self> {
        Self::from_config(config_path, config, None).await
    }

    async fn from_config(
        config_path: PathBuf,
        config: StoragePoolConfig,
        node_id: Option<NodeId>,
    ) -> Result<Self> {
        validate_storage_pool_config(&config).await?;

        let mut paths = Vec::with_capacity(config.paths.len());
        for path_config in config.paths {
            let exists = fs::try_exists(&path_config.path).await?;
            if !exists {
                paths.push(StoragePathRuntime {
                    chunks_dir: path_config.path.join("chunks"),
                    manifests_dir: path_config.path.join("manifests"),
                    config: path_config,
                    available: false,
                    last_error: Some(
                        "configured path does not exist or is not mounted".to_string(),
                    ),
                });
                continue;
            }

            let chunks_dir = path_config.path.join("chunks");
            let manifests_dir = path_config.path.join("manifests");
            fs::create_dir_all(&chunks_dir).await?;
            fs::create_dir_all(&manifests_dir).await?;
            ensure_storage_path_marker(&path_config, node_id).await?;
            paths.push(StoragePathRuntime {
                config: path_config,
                chunks_dir,
                manifests_dir,
                available: true,
                last_error: None,
            });
        }

        if !paths
            .iter()
            .any(|path| path.available && matches!(path.config.state, StoragePathState::Active))
        {
            bail!("storage pool has no available active path");
        }

        Ok(Self {
            config_path,
            paths,
            chunk_locations: Arc::new(RwLock::new(HashMap::new())),
            manifest_locations: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    fn config_path(&self) -> &Path {
        &self.config_path
    }

    fn config(&self) -> StoragePoolConfig {
        StoragePoolConfig {
            version: STORAGE_POOL_CONFIG_VERSION,
            paths: self.paths.iter().map(|path| path.config.clone()).collect(),
        }
    }

    fn load_locations(&self, locations: impl IntoIterator<Item = StorageLocationRecord>) {
        let mut chunks = self
            .chunk_locations
            .write()
            .expect("storage chunk location map lock should not be poisoned");
        let mut manifests = self
            .manifest_locations
            .write()
            .expect("storage manifest location map lock should not be poisoned");
        for location in locations {
            if location.state != StorageLocationState::Available
                || self.path(&location.path_id).is_none()
            {
                continue;
            }
            match location.kind {
                StorageContentKind::Chunk => {
                    chunks.insert(location.hash, location.path_id);
                }
                StorageContentKind::Manifest => {
                    manifests.insert(location.hash, location.path_id);
                }
            }
        }
    }

    fn note_location(&self, location: &StorageLocationRecord) {
        if location.state != StorageLocationState::Available {
            return;
        }
        let locations = match location.kind {
            StorageContentKind::Chunk => &self.chunk_locations,
            StorageContentKind::Manifest => &self.manifest_locations,
        };
        locations
            .write()
            .expect("storage location map lock should not be poisoned")
            .insert(location.hash.clone(), location.path_id.clone());
    }

    /// Removes an in-memory location only when `content_path` is the currently
    /// indexed copy. A rebalancing crash can temporarily leave an old source
    /// copy next to its already indexed target; garbage collection must not
    /// discard the target's location while removing that stale source.
    fn forget_location_at_path(
        &self,
        kind: StorageContentKind,
        hash: &str,
        content_path: &Path,
    ) -> bool {
        let locations = match kind {
            StorageContentKind::Chunk => &self.chunk_locations,
            StorageContentKind::Manifest => &self.manifest_locations,
        };
        let mut locations = locations
            .write()
            .expect("storage location map lock should not be poisoned");
        let Some(path_id) = locations.get(hash) else {
            return false;
        };
        let Some(path) = self.path(path_id) else {
            return false;
        };
        let Ok(indexed_path) = content_path_in_runtime(path, kind, hash) else {
            return false;
        };
        if indexed_path != content_path {
            return false;
        }
        locations.remove(hash);
        true
    }

    fn content_path(&self, kind: StorageContentKind, hash: &str) -> Result<PathBuf> {
        let configured_path_id = match kind {
            StorageContentKind::Chunk => self
                .chunk_locations
                .read()
                .expect("storage chunk location map lock should not be poisoned")
                .get(hash)
                .cloned(),
            StorageContentKind::Manifest => self
                .manifest_locations
                .read()
                .expect("storage manifest location map lock should not be poisoned")
                .get(hash)
                .cloned(),
        };
        let path = configured_path_id
            .as_deref()
            .and_then(|id| self.path(id))
            .or_else(|| self.legacy_read_path())
            .context("storage pool has no readable path")?;
        content_path_in_runtime(path, kind, hash)
    }

    fn content_path_in(
        &self,
        path_id: &str,
        kind: StorageContentKind,
        hash: &str,
    ) -> Result<PathBuf> {
        let path = self
            .path(path_id)
            .with_context(|| format!("unknown storage path id {path_id}"))?;
        content_path_in_runtime(path, kind, hash)
    }

    fn legacy_read_path(&self) -> Option<&StoragePathRuntime> {
        self.paths
            .iter()
            .find(|path| path.available && path.config.id == "legacy-primary")
            .or_else(|| self.paths.iter().find(|path| path.available))
    }

    fn path(&self, id: &str) -> Option<&StoragePathRuntime> {
        self.paths.iter().find(|path| path.config.id == id)
    }

    async fn select_write_path(
        &self,
        hash: &str,
        expected_size_bytes: u64,
    ) -> Result<&StoragePathRuntime> {
        let mut selected: Option<(&StoragePathRuntime, u128)> = None;
        for path in &self.paths {
            if !path.available || !matches!(path.config.state, StoragePathState::Active) {
                continue;
            }
            let free_bytes = match fs2::available_space(&path.config.path) {
                Ok(value) => value,
                Err(err) => {
                    warn!(path_id = %path.config.id, error = %err, "storage path is not writable");
                    continue;
                }
            };
            let usable = free_bytes.saturating_sub(path.config.reserve_bytes);
            if usable < expected_size_bytes {
                continue;
            }
            // A capacity-aware weighted rendezvous score. The hash makes ties stable,
            // while usable bytes and weight guide new chunks towards larger paths.
            let mut score_material = Vec::with_capacity(hash.len() + path.config.id.len() + 1);
            score_material.extend_from_slice(hash.as_bytes());
            score_material.push(0);
            score_material.extend_from_slice(path.config.id.as_bytes());
            let hash_score = u64::from_be_bytes(
                blake3::hash(&score_material).as_bytes()[..8]
                    .try_into()
                    .expect("blake3 prefix has eight bytes"),
            ) as u128;
            let score = usable as u128 * u128::from(path.config.weight) + (hash_score >> 16);
            if selected.is_none_or(|(_, current)| score > current) {
                selected = Some((path, score));
            }
        }
        selected
            .map(|(path, _)| path)
            .context("storage pool has no active path with sufficient free space")
    }

    fn path_stats_roots(&self) -> impl Iterator<Item = &StoragePathRuntime> {
        self.paths.iter()
    }

    async fn stats(&self) -> Vec<StoragePathStats> {
        let mut stats = Vec::with_capacity(self.paths.len());
        for path in &self.paths {
            let (capacity_bytes, free_bytes, last_error) = if path.available {
                match (
                    fs2::total_space(&path.config.path),
                    fs2::available_space(&path.config.path),
                ) {
                    (Ok(capacity), Ok(free)) => (Some(capacity), Some(free.min(capacity)), None),
                    (Err(err), _) | (_, Err(err)) => (None, None, Some(err.to_string())),
                }
            } else {
                (None, None, path.last_error.clone())
            };
            stats.push(StoragePathStats {
                id: path.config.id.clone(),
                path: path.config.path.display().to_string(),
                state: path.config.state,
                available: path.available,
                capacity_bytes,
                free_bytes,
                chunk_store_bytes: if path.available {
                    directory_size_bytes(&path.chunks_dir).await.unwrap_or(0)
                } else {
                    0
                },
                manifest_store_bytes: if path.available {
                    directory_size_bytes(&path.manifests_dir).await.unwrap_or(0)
                } else {
                    0
                },
                last_error: last_error.or_else(|| path.last_error.clone()),
            });
        }
        stats
    }

    fn aggregate_capacity(&self) -> Result<(u64, u64)> {
        let mut capacity = 0u64;
        let mut free = 0u64;
        #[cfg(unix)]
        let mut seen_volumes = HashSet::new();
        for path in &self.paths {
            if !path.available || matches!(path.config.state, StoragePathState::Disabled) {
                continue;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let volume = std::fs::metadata(&path.config.path)?.dev();
                if !seen_volumes.insert(volume) {
                    continue;
                }
            }
            let path_capacity = fs2::total_space(&path.config.path)?;
            let path_free = fs2::available_space(&path.config.path)?.min(path_capacity);
            capacity = capacity.saturating_add(path_capacity);
            free = free.saturating_add(path_free);
        }
        Ok((capacity, free))
    }
}

async fn validate_storage_pool_config(config: &StoragePoolConfig) -> Result<()> {
    if config.version != STORAGE_POOL_CONFIG_VERSION {
        bail!(
            "unsupported storage pool config version: {} (expected {})",
            config.version,
            STORAGE_POOL_CONFIG_VERSION
        );
    }
    if config.paths.is_empty() {
        bail!("storage pool config must contain at least one path");
    }

    let mut ids = HashSet::new();
    let mut comparison_paths = Vec::<PathBuf>::new();
    for path_config in &config.paths {
        validate_storage_path_config(path_config)?;
        if !ids.insert(path_config.id.clone()) {
            bail!(
                "storage pool config contains duplicate path id {}",
                path_config.id
            );
        }

        let exists = fs::try_exists(&path_config.path).await?;
        let comparison_path = if exists {
            let metadata = fs::metadata(&path_config.path).await?;
            if !metadata.is_dir() {
                bail!(
                    "storage path {} must be a directory",
                    path_config.path.display()
                );
            }
            std::fs::canonicalize(&path_config.path).with_context(|| {
                format!(
                    "failed resolving storage path {}",
                    path_config.path.display()
                )
            })?
        } else if path_config.path.is_absolute() {
            path_config.path.clone()
        } else {
            std::env::current_dir()
                .context("failed resolving relative storage path")?
                .join(&path_config.path)
        };
        if comparison_paths.iter().any(|existing| {
            comparison_path.starts_with(existing) || existing.starts_with(&comparison_path)
        }) {
            bail!(
                "storage paths must not overlap: {}",
                comparison_path.display()
            );
        }
        comparison_paths.push(comparison_path);
    }

    Ok(())
}

fn validate_storage_path_config(path: &StoragePathConfig) -> Result<()> {
    if path.id.is_empty()
        || !path
            .id
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
    {
        bail!("storage path id must contain only ASCII letters, digits, '-' and '_'");
    }
    if path.weight == 0 {
        bail!("storage path {} must have a non-zero weight", path.id);
    }
    if path.path.as_os_str().is_empty() {
        bail!("storage path {} has an empty path", path.id);
    }
    Ok(())
}

async fn ensure_storage_path_marker(
    config: &StoragePathConfig,
    node_id: Option<NodeId>,
) -> Result<()> {
    let marker_path = config.path.join(STORAGE_POOL_PATH_MARKER_FILE);
    let expected = StoragePathMarker {
        version: STORAGE_POOL_CONFIG_VERSION,
        path_id: config.id.clone(),
        node_id: node_id.map(|id| id.to_string()),
    };
    match fs::read(&marker_path).await {
        Ok(payload) => {
            let marker =
                serde_json::from_slice::<StoragePathMarker>(&payload).with_context(|| {
                    format!("invalid storage path marker {}", marker_path.display())
                })?;
            if marker != expected {
                bail!(
                    "storage path marker mismatch for {}; keep the configured path id stable and do not share a path between nodes",
                    config.path.display()
                );
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            write_atomic(&marker_path, &serde_json::to_vec_pretty(&expected)?).await?;
        }
        Err(err) => return Err(err.into()),
    }
    Ok(())
}

fn content_path_in_runtime(
    path: &StoragePathRuntime,
    kind: StorageContentKind,
    hash: &str,
) -> Result<PathBuf> {
    match kind {
        StorageContentKind::Chunk => chunk_path_for_hash(&path.chunks_dir, hash),
        StorageContentKind::Manifest => manifest_path_from_hash(&path.manifests_dir, hash),
    }
}

#[derive(Debug, Clone, Copy)]
struct StorageContentPersistOutcome {
    stored: bool,
    replaced_existing_path: bool,
}

async fn persist_storage_content(
    storage_pool: &StoragePool,
    metadata_store: &dyn MetadataStore,
    kind: StorageContentKind,
    hash: &str,
    payload: &[u8],
) -> Result<StorageContentPersistOutcome> {
    let existing_path = storage_pool.content_path(kind, hash)?;
    let mut replaced_existing_path = false;
    match fs::read(&existing_path).await {
        Ok(existing_payload) if hash_hex(&existing_payload) == hash => {
            return Ok(StorageContentPersistOutcome {
                stored: false,
                replaced_existing_path: false,
            });
        }
        Ok(_) => {
            replaced_existing_path = true;
        }
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => {
            replaced_existing_path = true;
        }
        Err(_) => {}
    }

    let target = storage_pool
        .select_write_path(hash, payload.len() as u64)
        .await?;
    let location = StorageLocationRecord {
        kind,
        hash: hash.to_string(),
        path_id: target.config.id.clone(),
        size_bytes: payload.len() as u64,
        state: StorageLocationState::Pending,
    };
    metadata_store.persist_storage_location(&location).await?;
    let target_path = content_path_in_runtime(target, kind, hash)?;
    if let Err(err) = write_atomic_overwrite(&target_path, payload).await {
        let _ = metadata_store.delete_storage_location(kind, hash).await;
        return Err(err);
    }
    let available_location = StorageLocationRecord {
        state: StorageLocationState::Available,
        ..location
    };
    metadata_store
        .persist_storage_location(&available_location)
        .await?;
    storage_pool.note_location(&available_location);
    Ok(StorageContentPersistOutcome {
        stored: true,
        replaced_existing_path,
    })
}

async fn recover_pending_storage_locations(
    storage_pool: &StoragePool,
    metadata_store: &dyn MetadataStore,
    locations: &[StorageLocationRecord],
) -> Result<()> {
    for location in locations {
        if location.state != StorageLocationState::Pending {
            continue;
        }
        let path =
            match storage_pool.content_path_in(&location.path_id, location.kind, &location.hash) {
                Ok(path) => path,
                Err(err) => {
                    warn!(
                        content_kind = location.kind.as_str(),
                        content_hash = %location.hash,
                        path_id = %location.path_id,
                        error = %err,
                        "discarding pending storage location for an unavailable path"
                    );
                    metadata_store
                        .delete_storage_location(location.kind, &location.hash)
                        .await?;
                    continue;
                }
            };
        let valid =
            match kind_payload_hash_matches(&path, &location.hash, location.size_bytes).await {
                Ok(valid) => valid,
                Err(err) => {
                    warn!(
                        content_kind = location.kind.as_str(),
                        content_hash = %location.hash,
                        path = %path.display(),
                        error = %err,
                        "failed validating pending storage location"
                    );
                    false
                }
            };
        if valid {
            let available = StorageLocationRecord {
                state: StorageLocationState::Available,
                ..location.clone()
            };
            metadata_store.persist_storage_location(&available).await?;
            storage_pool.note_location(&available);
        } else {
            metadata_store
                .delete_storage_location(location.kind, &location.hash)
                .await?;
        }
    }
    Ok(())
}

async fn kind_payload_hash_matches(path: &Path, hash: &str, expected_size: u64) -> Result<bool> {
    let payload = match fs::read(path).await {
        Ok(payload) => payload,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    Ok(payload.len() as u64 == expected_size && hash_hex(&payload) == hash)
}

async fn storage_pool_chunk_bytes(storage_pool: &StoragePool) -> Result<u64> {
    let mut total = 0u64;
    for path in storage_pool.path_stats_roots() {
        if path.available {
            total = total.saturating_add(directory_size_bytes(&path.chunks_dir).await?);
        }
    }
    Ok(total)
}

async fn storage_pool_manifest_bytes(storage_pool: &StoragePool) -> Result<u64> {
    let mut total = 0u64;
    for path in storage_pool.path_stats_roots() {
        if path.available {
            total = total.saturating_add(directory_size_bytes(&path.manifests_dir).await?);
        }
    }
    Ok(total)
}

async fn collect_storage_content_files(root: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    let mut directories = vec![root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        let mut entries = match fs::read_dir(&directory).await {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err.into()),
        };
        while let Some(entry) = entries.next_entry().await? {
            let file_type = entry.file_type().await?;
            if file_type.is_dir() {
                directories.push(entry.path());
            } else if file_type.is_file() {
                files.push(entry.path());
            }
        }
    }
    Ok(files)
}

async fn relocate_storage_content(
    storage_pool: &StoragePool,
    metadata_store: &dyn MetadataStore,
    kind: StorageContentKind,
    hash: &str,
    source_path: &Path,
) -> Result<bool> {
    let payload = fs::read(source_path)
        .await
        .with_context(|| format!("failed reading storage content {}", source_path.display()))?;
    if hash_hex(&payload) != hash {
        bail!("storage content hash mismatch while rebalancing {hash}");
    }
    let target = storage_pool
        .select_write_path(hash, payload.len() as u64)
        .await?;
    let target_path = content_path_in_runtime(target, kind, hash)?;
    if target_path == source_path {
        return Ok(false);
    }
    let pending = StorageLocationRecord {
        kind,
        hash: hash.to_string(),
        path_id: target.config.id.clone(),
        size_bytes: payload.len() as u64,
        state: StorageLocationState::Pending,
    };
    metadata_store.persist_storage_location(&pending).await?;
    if let Err(err) = write_atomic_overwrite(&target_path, &payload).await {
        let _ = metadata_store.delete_storage_location(kind, hash).await;
        return Err(err);
    }
    let available = StorageLocationRecord {
        state: StorageLocationState::Available,
        ..pending
    };
    metadata_store.persist_storage_location(&available).await?;
    storage_pool.note_location(&available);
    fs::remove_file(source_path).await.with_context(|| {
        format!(
            "failed removing drained storage content {}",
            source_path.display()
        )
    })?;
    Ok(true)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct ChunkRef {
    pub(super) hash: String,
    pub(super) size_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct ObjectManifest {
    pub(super) key: String,
    pub(super) total_size_bytes: usize,
    pub(super) chunks: Vec<ChunkRef>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ManifestSummary {
    total_size_bytes: u64,
    content_fingerprint: String,
}

impl ManifestSummary {
    fn from_manifest(manifest: &ObjectManifest) -> Self {
        Self {
            total_size_bytes: manifest.total_size_bytes as u64,
            content_fingerprint: content_fingerprint_from_manifest(manifest),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SnapshotManifest {
    id: String,
    created_at_unix: u64,
    objects: HashMap<String, String>,
    #[serde(default)]
    object_ids: HashMap<String, String>,
}

/// Drops identity bindings that predate stable object IDs from a historical snapshot.
///
/// Old snapshot manifests have no trustworthy identity for these paths. Treating an empty value
/// as absent keeps it from being exposed by snapshot reads or persisted as copied-from metadata
/// when a snapshot is restored.
fn normalize_snapshot_manifest_object_ids(snapshot: &mut SnapshotManifest) {
    snapshot.object_ids.retain(|path, object_id| {
        snapshot.objects.contains_key(path) && !object_id.trim().is_empty()
    });
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ActiveSnapshotBatch {
    snapshot_id: String,
    started_at_unix: u64,
    last_changed_at_unix: u64,
    #[serde(default)]
    dirty_paths: BTreeSet<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(super) struct CurrentState {
    pub(super) objects: HashMap<String, String>,
    #[serde(default)]
    pub(super) object_ids: HashMap<String, String>,
}

fn current_state_has_unique_object_id_bindings(current_state: &CurrentState) -> bool {
    let mut object_ids = HashSet::with_capacity(current_state.objects.len());
    current_state.objects.keys().all(|path| {
        current_state
            .object_ids
            .get(path)
            .filter(|object_id| !object_id.trim().is_empty())
            .is_some_and(|object_id| object_ids.insert(object_id))
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CurrentObjectEntry {
    pub(super) manifest_hash: String,
    pub(super) object_id: String,
}

#[derive(Debug, Clone)]
struct LegacyObjectIdCandidate {
    object_id: String,
    priority: u8,
    created_at_unix: u64,
}

#[derive(Debug, Clone)]
struct ObjectIdMigrationAssignment {
    object_id: String,
    needs_version_backfill: bool,
}

/// A persisted, current-state projection used to serve the paginated gallery without
/// first materializing every object in the namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum GalleryIndexMediaFilter {
    All,
    Image,
    Video,
}

impl GalleryIndexMediaFilter {
    pub(crate) fn media_type(self) -> Option<&'static str> {
        match self {
            Self::All => None,
            Self::Image => Some("image"),
            Self::Video => Some("video"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GalleryIndexCapturedSort {
    Asc,
    Desc,
}

#[derive(Debug, Clone)]
pub(crate) struct GalleryIndexQuery {
    pub(crate) prefix: String,
    pub(crate) depth: usize,
    pub(crate) media_filter: GalleryIndexMediaFilter,
    pub(crate) captured_sort: GalleryIndexCapturedSort,
    pub(crate) captured_from_unix: Option<u64>,
    pub(crate) captured_until_unix: Option<u64>,
    pub(crate) offset: usize,
    pub(crate) limit: usize,
    pub(crate) viewport: Option<GalleryViewportBounds>,
    pub(crate) label_filter: GalleryLabelFilter,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct GalleryViewportBounds {
    pub(crate) south: f64,
    pub(crate) west: f64,
    pub(crate) north: f64,
    pub(crate) east: f64,
}

/// Caps the requested map grid resolution to the number of cells the viewport can actually
/// intersect. This keeps a malformed high-zoom, world-sized request from repeatedly executing
/// the expensive cluster aggregation while it halves the resolution to fit the response limit.
pub(crate) fn gallery_map_bounded_resolution(
    requested_resolution: u32,
    viewport: GalleryViewportBounds,
    max_clusters: usize,
) -> u32 {
    let max_clusters = max_clusters.max(1) as f64;
    let mut resolution = requested_resolution.max(1);
    while gallery_map_viewport_cell_upper_bound(viewport, resolution) > max_clusters
        && resolution > 1
    {
        resolution /= 2;
    }
    resolution
}

/// Scales a visible-viewport cluster budget to cover a prefetched query viewport. The multiplier
/// is bounded by the 2× width and height prefetch contract, so a normal request keeps its base
/// budget while a full 2× envelope can return at most four times as many occupied cells.
pub(crate) fn gallery_map_prefetch_max_clusters(
    visible_max_clusters: usize,
    requested_resolution: u32,
    visible_viewport: GalleryViewportBounds,
    prefetch_viewport: GalleryViewportBounds,
) -> usize {
    let visible_cells =
        gallery_map_viewport_cell_upper_bound(visible_viewport, requested_resolution).max(1.0);
    let prefetch_cells =
        gallery_map_viewport_cell_upper_bound(prefetch_viewport, requested_resolution);
    let multiplier = (prefetch_cells / visible_cells).ceil().clamp(1.0, 4.0) as usize;
    visible_max_clusters.max(1).saturating_mul(multiplier)
}

fn gallery_map_viewport_cell_upper_bound(viewport: GalleryViewportBounds, resolution: u32) -> f64 {
    let longitude_span = if viewport.west <= viewport.east {
        viewport.east - viewport.west
    } else {
        180.0 - viewport.west + viewport.east + 180.0
    }
    .clamp(0.0, 360.0)
        / 360.0;
    let mercator_y = |latitude: f64| {
        let latitude = latitude.clamp(-85.051_128_78, 85.051_128_78).to_radians();
        0.5 - ((latitude.tan() + latitude.cos().recip()).ln() / (2.0 * std::f64::consts::PI))
    };
    let latitude_span = (mercator_y(viewport.north) - mercator_y(viewport.south))
        .abs()
        .clamp(0.0, 1.0);
    gallery_map_viewport_cell_count(longitude_span, latitude_span, resolution)
}

fn gallery_map_viewport_cell_count(
    longitude_span: f64,
    latitude_span: f64,
    resolution: u32,
) -> f64 {
    let resolution = f64::from(resolution);
    // Both ends of an interval can occupy their own cell. A wrapped longitude range splits into
    // two intervals, so reserve an additional boundary cell there as well.
    let horizontal_cells = (longitude_span * resolution).ceil() + 2.0;
    let vertical_cells = (latitude_span * resolution).ceil() + 1.0;
    horizontal_cells * vertical_cells
}

#[derive(Debug, Clone, Default)]
pub(crate) struct GalleryIndexMediaSummary {
    pub(crate) ready_count: usize,
    pub(crate) pending_count: usize,
    pub(crate) incomplete_count: usize,
    pub(crate) image_count: usize,
    pub(crate) video_count: usize,
    pub(crate) geotagged_count: usize,
}

#[derive(Debug, Clone)]
pub(crate) struct GalleryIndexEntry {
    pub(crate) key: String,
    pub(crate) object_id: String,
    pub(crate) manifest_hash: String,
    pub(crate) size_bytes: Option<u64>,
    pub(crate) modified_at_unix: Option<u64>,
    pub(crate) content_fingerprint: Option<String>,
    pub(crate) media_metadata: Option<CachedMediaMetadata>,
    /// Path-scoped XMP GPS, retained separately so a location stays visible
    /// while its content-addressed media cache is missing or being rebuilt.
    pub(crate) gps_override: Option<MediaGpsCoordinates>,
    /// User labels of the object, materialized from the projection's label
    /// column. Populated by the sidecar ingest; empty until then.
    pub(crate) labels: Vec<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct GalleryIndexPage {
    pub(crate) history_id: String,
    pub(crate) revision: u64,
    pub(crate) total_entry_count: usize,
    pub(crate) media_summary: GalleryIndexMediaSummary,
    pub(crate) entries: Vec<GalleryIndexEntry>,
}

#[derive(Debug, Clone)]
pub(crate) struct GalleryMapClusterQuery {
    pub(crate) prefix: String,
    pub(crate) depth: usize,
    pub(crate) media_filter: GalleryIndexMediaFilter,
    pub(crate) captured_from_unix: Option<u64>,
    pub(crate) captured_until_unix: Option<u64>,
    pub(crate) viewport: GalleryViewportBounds,
    pub(crate) requested_resolution: u32,
    pub(crate) max_clusters: usize,
    /// Labels used to limit every aggregate and representative entry in this
    /// map query. Keeping the filter with the storage query prevents a
    /// sensitive entry from affecting a cluster count or summary.
    pub(crate) label_filter: GalleryLabelFilter,
}

#[derive(Debug, Clone)]
pub(crate) struct GalleryMapCluster {
    pub(crate) cell_x: u32,
    pub(crate) cell_y: u32,
    pub(crate) count: usize,
    pub(crate) latitude: f64,
    pub(crate) longitude: f64,
    pub(crate) bounds: GalleryViewportBounds,
    pub(crate) entry: Option<GalleryIndexEntry>,
}

#[derive(Debug, Clone)]
pub(crate) struct GalleryMapClusterPage {
    pub(crate) history_id: String,
    pub(crate) revision: u64,
    pub(crate) total_entry_count: usize,
    pub(crate) media_summary: GalleryIndexMediaSummary,
    pub(crate) visible_geotagged_count: usize,
    pub(crate) resolution: u32,
    pub(crate) clusters: Vec<GalleryMapCluster>,
    /// Whether `total_entry_count`/`media_summary` came from a cache that is being refreshed in
    /// the background. Callers may serve these numbers immediately even while stale; an exact
    /// history_id/revision match is not required (see `GallerySummaryCache`).
    pub(crate) summary_status: GallerySummaryRefreshStatus,
}

#[derive(Debug, Clone)]
pub(crate) struct GalleryMapClusterEntriesQuery {
    pub(crate) prefix: String,
    pub(crate) depth: usize,
    pub(crate) media_filter: GalleryIndexMediaFilter,
    pub(crate) captured_from_unix: Option<u64>,
    pub(crate) captured_until_unix: Option<u64>,
    pub(crate) viewport: GalleryViewportBounds,
    pub(crate) resolution: u32,
    pub(crate) cell_x: u32,
    pub(crate) cell_y: u32,
    pub(crate) offset: usize,
    pub(crate) limit: usize,
    /// The filter captured in the query token that selected this cluster.
    pub(crate) label_filter: GalleryLabelFilter,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct GalleryDeltaScope {
    pub(crate) prefix: String,
    pub(crate) depth: usize,
    pub(crate) media_filter: GalleryIndexMediaFilter,
    pub(crate) captured_sort: GalleryIndexCapturedSort,
    pub(crate) viewport: Option<GalleryViewportBounds>,
    pub(crate) label_filter: GalleryLabelFilter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GalleryDeltaKind {
    Upsert,
    Removal,
}

#[derive(Debug, Clone)]
pub(crate) struct GalleryDeltaChange {
    pub(crate) key: String,
    pub(crate) kind: GalleryDeltaKind,
    pub(crate) entry: Option<GalleryIndexEntry>,
}

#[derive(Debug, Clone)]
pub(crate) struct GalleryDeltaPage {
    pub(crate) history_id: String,
    pub(crate) next_revision: u64,
    pub(crate) has_more: bool,
    pub(crate) changes: Vec<GalleryDeltaChange>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum GalleryDeltaCursorError {
    Expired {
        history_id: String,
        current_revision: u64,
    },
    Ahead {
        history_id: String,
        current_revision: u64,
    },
    HistoryMismatch {
        history_id: String,
        current_revision: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VersionConsistencyState {
    Provisional,
    Confirmed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct FileVersionRecord {
    pub(super) version_id: String,
    #[serde(default)]
    pub(super) object_id: String,
    pub(super) manifest_hash: String,
    #[serde(default)]
    pub(super) logical_path: Option<String>,
    pub(super) parent_version_ids: Vec<String>,
    pub(super) state: VersionConsistencyState,
    pub(super) created_at_unix: u64,
    pub(super) copied_from_object_id: Option<String>,
    pub(super) copied_from_version_id: Option<String>,
    pub(super) copied_from_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct FileVersionIndex {
    #[serde(default)]
    pub(super) object_id: String,
    pub(super) versions: HashMap<String, FileVersionRecord>,
    pub(super) head_version_ids: Vec<String>,
    preferred_head_version_id: Option<String>,
    #[serde(skip)]
    identity_was_normalized: bool,
    #[serde(skip)]
    persisted_object_id: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct VersionRecordSummary {
    pub version_id: String,
    #[serde(skip_serializing)]
    pub manifest_hash: String,
    pub logical_path: Option<String>,
    pub parent_version_ids: Vec<String>,
    pub state: VersionConsistencyState,
    pub created_at_unix: u64,
    pub copied_from_object_id: Option<String>,
    pub copied_from_version_id: Option<String>,
    pub copied_from_path: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct VersionGraphSummary {
    pub key: String,
    pub object_id: String,
    pub preferred_head_version_id: Option<String>,
    pub preferred_head_reason: Option<PreferredHeadReason>,
    pub head_version_ids: Vec<String>,
    pub versions: Vec<VersionRecordSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LegacyRenameLogicalPathReconcileUpdate {
    pub object_id: String,
    pub version_id: String,
    pub manifest_hash: String,
    pub old_logical_path: String,
    pub corrected_logical_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct LegacyRenameLogicalPathReconcileReport {
    pub dry_run: bool,
    pub version_indexes_scanned: usize,
    pub version_records_scanned: usize,
    pub skipped_indexes_without_rename_lineage: usize,
    pub skipped_head_records: usize,
    pub skipped_tombstone_records: usize,
    pub skipped_records_without_logical_path: usize,
    pub skipped_missing_manifests: usize,
    pub skipped_unreadable_manifests: usize,
    pub skipped_unrelated_mismatches: usize,
    pub manifest_key_mismatches_seen: usize,
    pub eligible_records: usize,
    pub updated_records: usize,
    pub sampled_updates: Vec<LegacyRenameLogicalPathReconcileUpdate>,
    pub update_sample_truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeleteRecreateLoopCleanupGroup {
    pub key: String,
    pub kept_object_id: String,
    pub removed_object_ids: Vec<String>,
    pub preferred_head_version_id: Option<String>,
    pub version_ids: Vec<String>,
    pub manifest_hashes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct DeleteRecreateLoopCleanupReport {
    pub dry_run: bool,
    pub version_indexes_scanned: usize,
    pub eligible_single_path_indexes: usize,
    pub skipped_indexes_without_resolved_path: usize,
    pub skipped_indexes_with_multiple_paths: usize,
    pub skipped_indexes_without_delete_recreate_loop: usize,
    pub duplicate_groups: usize,
    pub duplicate_indexes: usize,
    pub removable_indexes: usize,
    pub removed_indexes: usize,
    pub sampled_groups: Vec<DeleteRecreateLoopCleanupGroup>,
    pub sampled_groups_truncated: bool,
    pub archive_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotHistoryCompactionRemovalReason {
    BatchedDistinctPaths,
    DuplicateState,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotHistoryCompactionRemovedSnapshot {
    pub snapshot_id: String,
    pub created_at_unix: u64,
    pub changed_path_count: usize,
    pub sampled_changed_paths: Vec<String>,
    pub reason: SnapshotHistoryCompactionRemovalReason,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct SnapshotHistoryCompactionReport {
    pub dry_run: bool,
    pub max_batch_window_secs: u64,
    pub snapshots_scanned: usize,
    pub snapshots_before: usize,
    pub snapshots_retained: usize,
    pub removable_snapshots: usize,
    pub removed_snapshots: usize,
    pub overlap_flush_boundaries: usize,
    pub time_window_flush_boundaries: usize,
    pub duplicate_state_snapshots: usize,
    pub vacuumed_metadata_db: bool,
    pub sampled_removed_snapshots: Vec<SnapshotHistoryCompactionRemovedSnapshot>,
    pub sampled_removed_snapshots_truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CompressSnapshotJsonReport {
    pub dry_run: bool,
    pub snapshots_scanned: usize,
    pub snapshots_eligible: usize,
    pub snapshots_compressed: usize,
    pub snapshots_already_compressed: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ArchivedDeleteRecreateLoopIndexRecord {
    key: String,
    kept_object_id: String,
    removed_object_id: String,
    archived_at_unix: u64,
    index: FileVersionIndex,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathMutationResult {
    Applied,
    SourceMissing,
    TargetExists,
}

/// The outcome of a historical restore batch. A finalization failure can occur
/// after one or more paths have already been restored, so it is retained
/// separately from the per-path mutation results.
#[derive(Debug)]
pub(crate) struct RestoreResolvedVersionPathsBatchResult {
    pub(crate) results: Vec<Result<PathMutationResult>>,
    pub(crate) finalization_error: Option<anyhow::Error>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRestoreReport {
    pub snapshot_id: String,
    pub source_path: String,
    pub target_path: String,
    pub recursive: bool,
    pub restored_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotRestoreMutationResult {
    Applied(SnapshotRestoreReport),
    SourceMissing,
    TargetExists { path: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TombstonePathResult {
    pub path: String,
    pub object_id: String,
    pub version_id: String,
}

/// A removed path whose most recent recoverable version can still be restored.
///
/// Entries are derived from live tombstone indexes. They intentionally exclude
/// paths that currently exist, so callers can safely present them as optional
/// historical items instead of mixing them into the current object tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RecoverableHistoryEntry {
    pub path: String,
    pub restore_source_path: String,
    pub restore_source_object_id: String,
    pub restore_version_id: String,
    pub removed_at_unix: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub moved_to_path: Option<String>,
}

/// The queryable preferred-head projection of one version index.
///
/// Version indexes intentionally retain their complete lineage as JSON. Explorer's
/// recoverable-history view only needs the preferred head plus the resolved
/// restore source, so keeping that small, relational projection avoids parsing
/// every historical JSON payload for each directory request.
#[derive(Debug, Clone)]
pub(super) struct VersionIndexHeadProjection {
    pub(super) object_id: String,
    pub(super) head_version_id: Option<String>,
    pub(super) head_manifest_hash: Option<String>,
    pub(super) logical_path: Option<String>,
    pub(super) removed_at_unix: Option<u64>,
    pub(super) restore_source_path: Option<String>,
    pub(super) restore_source_object_id: Option<String>,
    pub(super) restore_version_id: Option<String>,
    pub(super) moved_source_object_id: Option<String>,
}

impl VersionIndexHeadProjection {
    fn empty(object_id: &str) -> Self {
        Self {
            object_id: object_id.to_string(),
            head_version_id: None,
            head_manifest_hash: None,
            logical_path: None,
            removed_at_unix: None,
            restore_source_path: None,
            restore_source_object_id: None,
            restore_version_id: None,
            moved_source_object_id: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HistoryHeadProjectionBackfillState {
    Pending { after_object_id: Option<String> },
    Complete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HistoryHeadProjectionBackfillProgress {
    pub processed_index_count: usize,
    pub complete: bool,
}

pub(super) fn version_index_head_projection(
    object_id: &str,
    index: &FileVersionIndex,
) -> VersionIndexHeadProjection {
    let mut projection = VersionIndexHeadProjection::empty(object_id);

    let Some(head_version_id) = index
        .preferred_head_version_id
        .clone()
        .or_else(|| choose_preferred_head(index))
    else {
        return projection;
    };
    let Some(head) = index.versions.get(&head_version_id) else {
        return projection;
    };

    projection.head_version_id = Some(head_version_id);
    projection.head_manifest_hash = Some(head.manifest_hash.clone());
    projection.logical_path = head
        .logical_path
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(ToOwned::to_owned);

    if head.manifest_hash != TOMBSTONE_MANIFEST_HASH {
        return projection;
    }
    let Some(path) = projection.logical_path.clone() else {
        return projection;
    };

    projection.removed_at_unix = Some(head.created_at_unix);
    let restore_source = if let (Some(source_object_id), Some(source_version_id)) = (
        head.copied_from_object_id.as_deref(),
        head.copied_from_version_id.as_deref(),
    ) {
        Some((
            head.copied_from_path
                .clone()
                .unwrap_or_else(|| path.clone()),
            source_object_id.to_string(),
            source_version_id.to_string(),
            Some(source_object_id.to_string()),
        ))
    } else {
        recoverable_tombstone_ancestor(index, head).map(|record| {
            (
                record.logical_path.unwrap_or_else(|| path.clone()),
                object_id.to_string(),
                record.version_id,
                None,
            )
        })
    };

    if let Some((source_path, source_object_id, source_version_id, moved_source_object_id)) =
        restore_source
    {
        projection.restore_source_path = Some(source_path);
        projection.restore_source_object_id = Some(source_object_id);
        projection.restore_version_id = Some(source_version_id);
        projection.moved_source_object_id = moved_source_object_id;
    }
    projection
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PreferredHeadReason {
    ConfirmedPreferredOverProvisional,
    ProvisionalFallbackNoConfirmed,
    DeterministicTiebreakVersionId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ObjectReadMode {
    #[default]
    Preferred,
    ConfirmedOnly,
    ProvisionalAllowed,
}

#[derive(Debug, Clone, Serialize)]
pub struct SnapshotInfo {
    pub id: String,
    pub created_at_unix: u64,
    pub object_count: usize,
}

#[derive(Debug, Clone)]
pub struct SnapshotObjectState {
    pub created_at_unix: u64,
    pub objects: HashMap<String, String>,
    pub object_ids: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub(crate) struct SnapshotRestoreSource {
    manifest_hash: String,
    object_id: Option<String>,
    version_id: Option<String>,
    state: VersionConsistencyState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageStatsSample {
    pub collected_at_unix: u64,
    pub latest_snapshot_id: Option<String>,
    pub latest_snapshot_created_at_unix: Option<u64>,
    pub latest_snapshot_object_count: usize,
    pub chunk_store_bytes: u64,
    pub manifest_store_bytes: u64,
    pub metadata_db_bytes: u64,
    pub media_cache_bytes: u64,
    pub latest_snapshot_logical_bytes: u64,
    pub latest_snapshot_unique_chunk_bytes: u64,
    #[serde(default)]
    pub storage_paths: Vec<StoragePathStats>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageStatsState {
    pub chunk_store_bytes: u64,
    pub last_reconciled_unix: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CachedChunkRecord {
    pub(crate) hash: String,
    pub(crate) size_bytes: u64,
    pub(crate) first_cached_unix: u64,
    pub(crate) last_access_unix: u64,
    pub(crate) access_count: u64,
    pub(crate) last_source_node_id: Option<String>,
    pub(crate) cache_class: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct CleanupReport {
    pub retention_secs: u64,
    pub dry_run: bool,
    pub protected_manifests: usize,
    pub protected_chunks: usize,
    pub tracked_cached_chunks: usize,
    pub skipped_recent_manifests: usize,
    pub skipped_recent_chunks: usize,
    pub deleted_manifests: usize,
    pub deleted_chunks: usize,
    pub deleted_cached_chunks: usize,
    pub deleted_cached_chunk_records: usize,
    pub retained_manifests_processed: usize,
    pub peak_manifest_batch_size: usize,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct CurrentObjectsCacheStats {
    pub resident_entries: usize,
    pub capacity: usize,
    pub estimated_resident_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MediaCacheClearReport {
    pub deleted_metadata_records: usize,
    pub deleted_thumbnail_files: usize,
    pub deleted_thumbnail_bytes: u64,
    pub cleared_at_unix: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct TombstoneCompactionReport {
    pub retention_secs: u64,
    pub dry_run: bool,
    pub scanned_indexes: usize,
    pub tombstone_head_indexes: usize,
    pub eligible_indexes: usize,
    pub archived_indexes: usize,
    pub removed_indexes: usize,
    pub archive_path: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TombstoneArchiveFileInfo {
    pub file_name: String,
    pub path: String,
    pub modified_at_unix: u64,
    pub size_bytes: u64,
    pub entries: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct TombstoneRestoreReport {
    pub object_id: String,
    pub source_archive_file: Option<String>,
    pub dry_run: bool,
    pub found: bool,
    pub restored: bool,
    pub skipped_existing: bool,
    pub would_restore: bool,
    pub index_path: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct TombstoneArchivePurgeReport {
    pub retention_secs: u64,
    pub dry_run: bool,
    pub scanned_files: usize,
    pub eligible_files: usize,
    pub deleted_files: usize,
    pub kept_recent_files: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminAuditEvent {
    pub event_id: String,
    pub action: String,
    pub actor: Option<String>,
    pub source_node: Option<String>,
    pub authorized: bool,
    pub dry_run: bool,
    pub approved: bool,
    pub outcome: String,
    pub details_json: String,
    pub created_at_unix: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DataChangeAction {
    Upload,
    Rename,
    Copy,
    Delete,
}

impl DataChangeAction {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Upload => "upload",
            Self::Rename => "rename",
            Self::Copy => "copy",
            Self::Delete => "delete",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DataChangeActorKind {
    Client,
    Admin,
    Unknown,
}

impl DataChangeActorKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Admin => "admin",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DataChangeUploadMode {
    Direct,
    Chunked,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataChangeEvent {
    pub event_id: String,
    pub action: DataChangeAction,
    pub path: String,
    #[serde(default)]
    pub from_path: Option<String>,
    #[serde(default)]
    pub to_path: Option<String>,
    pub recursive: bool,
    pub affected_path_count: usize,
    #[serde(default)]
    pub total_size_bytes: Option<u64>,
    #[serde(default)]
    pub version_id: Option<String>,
    #[serde(default)]
    pub snapshot_id: Option<String>,
    #[serde(default)]
    pub upload_mode: Option<DataChangeUploadMode>,
    pub actor_kind: DataChangeActorKind,
    #[serde(default)]
    pub actor_id: Option<String>,
    #[serde(default)]
    pub actor_label: Option<String>,
    #[serde(default)]
    pub actor_credential_fingerprint: Option<String>,
    #[serde(default)]
    pub actor_source_node: Option<String>,
    pub recorded_by_node_id: NodeId,
    pub created_at_unix: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataChangeEventCursor {
    pub created_at_unix: u64,
    pub event_id: String,
}

#[derive(Debug, Clone, Default)]
pub struct DataChangeEventQuery {
    pub limit: Option<usize>,
    pub action: Option<DataChangeAction>,
    pub path_prefix: Option<String>,
    pub actor_query: Option<String>,
    pub before: Option<DataChangeEventCursor>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ClusterReplicaViews {
    pub(crate) replicas: HashMap<String, Vec<NodeId>>,
    pub(crate) available: HashMap<String, Vec<NodeId>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ClientCredentialState {
    #[serde(default)]
    pub pairing_authorizations: Vec<PairingAuthorizationRecord>,
    #[serde(default)]
    pub credentials: Vec<ClientCredentialRecord>,
    #[serde(default)]
    pub bootstrap_claims: Vec<ClientBootstrapClaimRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PairingAuthorizationRecord {
    pub token_id: String,
    pub pairing_secret_hash: String,
    pub label: Option<String>,
    pub created_at_unix: u64,
    pub expires_at_unix: u64,
    pub used_at_unix: Option<u64>,
    pub consumed_by_device_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientCredentialRecord {
    pub device_id: String,
    pub label: Option<String>,
    #[serde(default)]
    pub public_key_pem: Option<String>,
    #[serde(default)]
    pub public_key_fingerprint: Option<String>,
    #[serde(default)]
    pub issued_credential_pem: Option<String>,
    #[serde(default)]
    pub credential_fingerprint: Option<String>,
    pub created_at_unix: u64,
    #[serde(default)]
    pub revocation_reason: Option<String>,
    #[serde(default)]
    pub revoked_by_actor: Option<String>,
    #[serde(default)]
    pub revoked_by_source_node: Option<String>,
    pub revoked_at_unix: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientBootstrapClaimRecord {
    pub claim_id: String,
    pub claim_secret_hash: String,
    pub label: Option<String>,
    pub target_node_id: NodeId,
    #[serde(default)]
    pub rendezvous_urls: Vec<String>,
    pub created_at_unix: u64,
    pub expires_at_unix: u64,
    #[serde(default)]
    pub used_at_unix: Option<u64>,
    #[serde(default)]
    pub consumed_by_device_id: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum S3BucketVersioningStatus {
    #[default]
    Disabled,
    Enabled,
}

impl S3BucketVersioningStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Enabled => "enabled",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "disabled" => Some(Self::Disabled),
            "enabled" => Some(Self::Enabled),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct S3BucketRecord {
    pub bucket_name: String,
    pub root_prefix: String,
    pub versioning_status: S3BucketVersioningStatus,
    pub read_only: bool,
    pub created_at_unix: u64,
    pub updated_at_unix: u64,
    #[serde(default)]
    pub created_by: Option<String>,
    #[serde(default)]
    pub deleted_at_unix: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct S3AccessKeyRecord {
    pub access_key_id: String,
    pub secret_material: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub bucket_scope: Vec<String>,
    #[serde(default)]
    pub prefix_scope: Vec<String>,
    pub allow_list: bool,
    pub allow_read: bool,
    pub allow_write: bool,
    pub allow_delete: bool,
    #[serde(default)]
    pub allow_manage: bool,
    pub created_at_unix: u64,
    pub updated_at_unix: u64,
    #[serde(default)]
    pub last_used_at_unix: Option<u64>,
    #[serde(default)]
    pub revoked_at_unix: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct S3ControlPlaneState {
    #[serde(default)]
    pub buckets: Vec<S3BucketRecord>,
    #[serde(default)]
    pub access_keys: Vec<S3AccessKeyRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct ObjectVersionMetadataRecord {
    pub version_id: String,
    #[serde(default)]
    pub content_type: Option<String>,
    #[serde(default)]
    pub content_encoding: Option<String>,
    #[serde(default)]
    pub content_language: Option<String>,
    #[serde(default)]
    pub cache_control: Option<String>,
    #[serde(default)]
    pub content_disposition: Option<String>,
    #[serde(default)]
    pub user_metadata: BTreeMap<String, String>,
    #[serde(default)]
    pub checksum_sha256: Option<String>,
    #[serde(default)]
    pub checksum_crc32c: Option<String>,
    pub updated_at_unix: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct S3ObjectVersionRecord {
    pub bucket_name: String,
    pub berrykeep_key: String,
    pub version_id: String,
    pub etag: String,
    #[serde(default)]
    pub multipart_part_count: Option<u32>,
    pub created_at_unix: u64,
}

pub(super) fn sqlite_like_prefix_pattern(prefix: &str) -> String {
    let mut pattern = String::with_capacity(prefix.len() + 1);
    for ch in prefix.chars() {
        if matches!(ch, '%' | '_' | '\\') {
            pattern.push('\\');
        }
        pattern.push(ch);
    }
    pattern.push('%');
    pattern
}

/// Directory markers end in ASCII '/'. Replacing that final byte with its
/// successor bounds precisely their descendants under the key index's binary
/// ordering, including literal SQL wildcard characters and Unicode names.
pub(super) fn directory_descendant_upper_bound(directory_key: &str) -> Result<String> {
    let stem = directory_key
        .strip_suffix('/')
        .ok_or_else(|| anyhow::anyhow!("directory marker key must end in '/': {directory_key}"))?;
    Ok(format!("{stem}0"))
}

pub(crate) fn gallery_media_type_for_path(path: &str) -> Option<&'static str> {
    let extension = path
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    if matches!(
        extension.as_str(),
        "bmp" | "gif" | "jpeg" | "jpg" | "png" | "webp"
    ) {
        return Some("image");
    }
    if matches!(
        extension.as_str(),
        "avi" | "m4v" | "mkv" | "mov" | "mp4" | "mpeg" | "mpg" | "ogv" | "ts" | "webm"
    ) {
        return Some("video");
    }
    None
}

/// Resolves one gallery position while preserving the distinction between a
/// user-authored XMP location and a BerryKeep inference. An inference is an
/// overlay only while the original media lacks a measured position; a real
/// embedded GPS fix always becomes authoritative once metadata is available.
pub(crate) fn effective_gallery_gps<'a>(
    embedded_gps: Option<&'a MediaGpsCoordinates>,
    sidecar_gps: Option<&'a MediaGpsCoordinates>,
    sidecar_inferred_by_berrykeep: bool,
) -> Option<&'a MediaGpsCoordinates> {
    if sidecar_inferred_by_berrykeep {
        embedded_gps.or(sidecar_gps)
    } else {
        sidecar_gps.or(embedded_gps)
    }
}

const WEB_MERCATOR_MAX_LATITUDE: f64 = 85.051_128_779_806_6;

pub(super) fn gallery_web_mercator_position(latitude: f64, longitude: f64) -> Option<(f64, f64)> {
    if !latitude.is_finite()
        || !longitude.is_finite()
        || !(-90.0..=90.0).contains(&latitude)
        || !(-180.0..=180.0).contains(&longitude)
    {
        return None;
    }

    let latitude = latitude.clamp(-WEB_MERCATOR_MAX_LATITUDE, WEB_MERCATOR_MAX_LATITUDE);
    let x = ((longitude + 180.0) / 360.0).clamp(0.0, 1.0 - f64::EPSILON);
    let latitude_radians = latitude.to_radians();
    let y = (0.5
        - ((1.0 + latitude_radians.sin()) / (1.0 - latitude_radians.sin())).ln()
            / (4.0 * std::f64::consts::PI))
        .clamp(0.0, 1.0 - f64::EPSILON);
    Some((x, y))
}

pub(super) fn gallery_index_media_type_from_metadata(
    metadata: Option<&CachedMediaMetadata>,
) -> Option<&str> {
    let metadata = metadata?;
    if metadata
        .mime_type
        .as_deref()
        .is_some_and(|mime_type| mime_type.starts_with("image/"))
    {
        return Some("image");
    }
    if metadata
        .mime_type
        .as_deref()
        .is_some_and(|mime_type| mime_type.starts_with("video/"))
    {
        return Some("video");
    }
    match metadata.media_type.as_deref() {
        Some("image") => Some("image"),
        Some("video") => Some("video"),
        _ => None,
    }
}

pub(super) fn gallery_index_media_status(
    metadata: Option<&CachedMediaMetadata>,
) -> Option<&'static str> {
    metadata.map(|metadata| match metadata.status {
        MediaCacheStatus::Ready => "ready",
        MediaCacheStatus::Incomplete => "incomplete",
        MediaCacheStatus::Unsupported => "unsupported",
        MediaCacheStatus::Failed => "failed",
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ObjectVersionInspection {
    pub version_id: String,
    pub manifest_hash: String,
    pub created_at_unix: u64,
    pub total_size_bytes: Option<u64>,
    pub is_delete_marker: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeleteObjectVersionOutcome {
    pub version_id: String,
    pub was_delete_marker: bool,
    pub current_object_exists: bool,
}

#[derive(Debug)]
pub enum StoreReadError {
    NotFound,
    Corrupt(String),
    Internal(anyhow::Error),
}

impl std::fmt::Display for StoreReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => write!(f, "object not found"),
            Self::Corrupt(msg) => write!(f, "corrupt data: {msg}"),
            Self::Internal(err) => write!(f, "internal store error: {err}"),
        }
    }
}

impl std::error::Error for StoreReadError {}

#[derive(Debug, Clone)]
pub struct PutOptions {
    pub parent_version_ids: Vec<String>,
    pub state: VersionConsistencyState,
    pub inherit_preferred_parent: bool,
    pub create_snapshot: bool,
    pub explicit_version_id: Option<String>,
}

#[derive(Debug)]
enum SidecarPathMutation {
    Absent,
    Ready { from: String, to: String },
    ClearTarget { target: String },
    TargetExists,
}

impl Default for PutOptions {
    fn default() -> Self {
        Self {
            parent_version_ids: Vec::new(),
            state: VersionConsistencyState::Confirmed,
            inherit_preferred_parent: true,
            create_snapshot: true,
            explicit_version_id: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileVersionEntry {
    pub key: String,
    pub version_id: String,
    pub manifest_hash: String,
    pub parent_version_ids: Vec<String>,
    pub state: VersionConsistencyState,
    pub created_at_unix: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationChunkInfo {
    pub hash: String,
    pub size_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadChunkRef {
    pub hash: String,
    pub size_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct ObjectReadDescriptor {
    pub manifest_hash: String,
    pub total_size_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct ObjectStreamChunkPlan {
    pub hash: String,
    pub path: PathBuf,
    pub start: usize,
    pub len: usize,
}

#[derive(Debug, Clone)]
pub struct ObjectStreamPlan {
    pub chunks: Vec<ObjectStreamChunkPlan>,
}

impl ObjectStreamPlan {
    pub fn content_length(&self) -> usize {
        self.chunks.iter().map(|chunk| chunk.len).sum()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationManifestPayload {
    pub key: String,
    pub total_size_bytes: usize,
    pub chunks: Vec<ReplicationChunkInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationExportBundle {
    pub key: String,
    #[serde(default)]
    pub object_id: Option<String>,
    pub version_id: Option<String>,
    #[serde(default)]
    pub logical_path: Option<String>,
    pub parent_version_ids: Vec<String>,
    pub state: VersionConsistencyState,
    #[serde(default)]
    pub created_at_unix: Option<u64>,
    #[serde(default)]
    pub copied_from_object_id: Option<String>,
    #[serde(default)]
    pub copied_from_version_id: Option<String>,
    #[serde(default)]
    pub copied_from_path: Option<String>,
    #[serde(default)]
    pub selected_is_preferred_head: bool,
    pub manifest_hash: String,
    pub manifest_bytes: Vec<u8>,
    pub manifest: ReplicationManifestPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetadataVersionRecord {
    pub version_id: String,
    pub manifest_hash: String,
    #[serde(default)]
    pub logical_path: Option<String>,
    pub parent_version_ids: Vec<String>,
    pub state: VersionConsistencyState,
    pub created_at_unix: u64,
    pub copied_from_object_id: Option<String>,
    pub copied_from_version_id: Option<String>,
    pub copied_from_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetadataManifestRecord {
    pub manifest_hash: String,
    pub manifest_bytes: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetadataExportBundle {
    pub key: String,
    pub object_id: Option<String>,
    pub current_manifest_hash: Option<String>,
    pub versions: Vec<MetadataVersionRecord>,
    pub manifests: Vec<MetadataManifestRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepairAttemptRecord {
    pub attempts: u32,
    pub last_failure_unix: u64,
    pub key_version: u8,
}

#[derive(Debug, Clone)]
pub struct PutResult {
    pub object_id: String,
    pub snapshot_id: String,
    pub version_id: String,
    pub manifest_hash: String,
    pub state: VersionConsistencyState,
    pub new_chunks: usize,
    pub dedup_reused_chunks: usize,
    pub created_new_version: bool,
}

/// Explicit result of a geolocation sidecar mutation. This distinguishes a
/// concurrent/existing GPS write or a changed media object from genuine
/// storage or XMP failures.
#[derive(Debug, Clone)]
pub enum MediaGeolocationWrite {
    Applied(PutResult),
    AlreadyHasGps,
    AlreadyHasCaptureTime,
    MediaChanged,
}

/// Relevant XMP state stored in a media sidecar. GPS and capture-time presence
/// are conservative write guards, so malformed user metadata is never
/// shadowed by inferred properties.
#[derive(Debug, Clone, Default)]
pub(crate) struct MediaSidecarMetadataOverlay {
    pub(crate) location: Option<XmpGeoLocation>,
    pub(crate) has_geo_location_properties: bool,
    pub(crate) has_capture_time_properties: bool,
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MetadataBackendKind {
    Sqlite,
    #[cfg(feature = "turso-metadata")]
    Turso,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataDbTableLogicalBreakdown {
    pub table: String,
    pub row_count: u64,
    pub tracked_value_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub average_tracked_value_bytes: Option<u64>,
    #[serde(default)]
    pub tracked_columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataDbLogicalDistribution {
    pub backend: MetadataBackendKind,
    pub generated_at_unix: u64,
    pub total_row_count: u64,
    pub total_tracked_value_bytes: u64,
    #[serde(default)]
    pub tables: Vec<MetadataDbTableLogicalBreakdown>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MetadataDbLogicalProgress {
    pub total_tables: usize,
    pub completed_tables: usize,
    pub current_table: Option<String>,
}

pub(crate) type MetadataDbLogicalProgressCallback =
    Arc<dyn Fn(MetadataDbLogicalProgress) + Send + Sync>;

#[derive(Debug, Clone, Copy)]
pub(super) struct MetadataDbLogicalTableSpec {
    pub(super) table: &'static str,
    pub(super) tracked_columns: &'static [&'static str],
}

const METADATA_DB_LOGICAL_TABLE_SPECS: &[MetadataDbLogicalTableSpec] = &[
    MetadataDbLogicalTableSpec {
        table: "metadata_meta",
        tracked_columns: &["key", "value"],
    },
    MetadataDbLogicalTableSpec {
        table: "current_objects",
        tracked_columns: &["key", "manifest_hash", "object_id"],
    },
    MetadataDbLogicalTableSpec {
        table: "gallery_objects",
        tracked_columns: &[
            "key",
            "manifest_hash",
            "object_id",
            "inferred_media_type",
            "media_type",
            "captured_at_unix",
            "media_status",
            "geotagged",
            "latitude",
            "longitude",
        ],
    },
    MetadataDbLogicalTableSpec {
        table: "gallery_changes",
        tracked_columns: &[
            "revision",
            "key",
            "change_kind",
            "previous_inferred_media_type",
            "previous_media_type",
            "previous_latitude",
            "previous_longitude",
        ],
    },
    MetadataDbLogicalTableSpec {
        table: "version_indexes",
        tracked_columns: &["object_id", "index_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "version_index_heads",
        tracked_columns: &[
            "object_id",
            "head_version_id",
            "head_manifest_hash",
            "logical_path",
            "removed_at_unix",
            "restore_source_path",
            "restore_source_object_id",
            "restore_version_id",
            "moved_source_object_id",
        ],
    },
    MetadataDbLogicalTableSpec {
        table: "snapshots",
        tracked_columns: &["snapshot_id", "snapshot_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "snapshot_batch_state",
        tracked_columns: &["state_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "storage_stats_current",
        tracked_columns: &["sample_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "storage_stats_state",
        tracked_columns: &["state_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "storage_stats_history",
        tracked_columns: &["sample_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "storage_locations",
        tracked_columns: &["content_kind", "content_hash", "path_id", "state"],
    },
    MetadataDbLogicalTableSpec {
        table: "repair_attempts",
        tracked_columns: &["subject"],
    },
    MetadataDbLogicalTableSpec {
        table: "content_repair_tasks",
        tracked_columns: &["manifest_hash", "task_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "repair_run_history",
        tracked_columns: &["run_id", "record_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "manual_repair_action_run_history",
        tracked_columns: &["run_id", "record_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "operation_runs",
        tracked_columns: &["run_id", "operation_id", "record_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "operation_result_chunks",
        tracked_columns: &["run_id", "chunk_id", "result_type", "payload_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "data_scrub_run_history",
        tracked_columns: &["run_id", "record_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "cluster_replicas",
        tracked_columns: &["subject", "node_id"],
    },
    MetadataDbLogicalTableSpec {
        table: "cluster_available",
        tracked_columns: &["subject", "node_id"],
    },
    MetadataDbLogicalTableSpec {
        table: "client_credential_state",
        tracked_columns: &["state_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "s3_buckets",
        tracked_columns: &[
            "bucket_name",
            "root_prefix",
            "versioning_status",
            "created_by",
            "deleted_at_unix",
        ],
    },
    MetadataDbLogicalTableSpec {
        table: "s3_access_keys",
        tracked_columns: &[
            "access_key_id",
            "secret_material",
            "description",
            "bucket_scope_json",
            "prefix_scope_json",
            "updated_at_unix",
        ],
    },
    MetadataDbLogicalTableSpec {
        table: "object_version_metadata",
        tracked_columns: &[
            "version_id",
            "content_type",
            "content_encoding",
            "content_language",
            "cache_control",
            "content_disposition",
            "user_metadata_json",
            "checksum_sha256",
            "checksum_crc32c",
        ],
    },
    MetadataDbLogicalTableSpec {
        table: "s3_object_versions",
        tracked_columns: &["bucket_name", "berrykeep_key", "version_id", "etag"],
    },
    MetadataDbLogicalTableSpec {
        table: "admin_audit_events",
        tracked_columns: &["event_id", "event_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "data_change_events",
        tracked_columns: &[
            "event_id",
            "action",
            "path",
            "from_path",
            "to_path",
            "actor_kind",
            "actor_id",
            "actor_label",
            "actor_credential_fingerprint",
            "event_json",
        ],
    },
    MetadataDbLogicalTableSpec {
        table: "media_cache",
        tracked_columns: &["content_fingerprint", "metadata_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "cached_chunks",
        tracked_columns: &["hash", "record_json"],
    },
    MetadataDbLogicalTableSpec {
        table: "manifest_summaries",
        tracked_columns: &["manifest_hash", "content_fingerprint"],
    },
    MetadataDbLogicalTableSpec {
        table: "locally_owned_manifests",
        tracked_columns: &["manifest_hash"],
    },
    MetadataDbLogicalTableSpec {
        table: "reconcile_markers",
        tracked_columns: &[
            "source_node_id",
            "key",
            "source_version_id",
            "local_version_id",
        ],
    },
];

pub(super) fn metadata_db_logical_table_specs() -> &'static [MetadataDbLogicalTableSpec] {
    METADATA_DB_LOGICAL_TABLE_SPECS
}

pub(crate) fn metadata_db_logical_table_count() -> usize {
    METADATA_DB_LOGICAL_TABLE_SPECS.len()
}

pub(super) fn metadata_db_logical_summary_query(spec: MetadataDbLogicalTableSpec) -> String {
    let tracked_value_expression = if spec.tracked_columns.is_empty() {
        "0".to_string()
    } else {
        spec.tracked_columns
            .iter()
            .map(|column| format!("COALESCE(LENGTH(CAST(\"{column}\" AS BLOB)), 0)"))
            .collect::<Vec<_>>()
            .join(" + ")
    };

    format!(
        "SELECT COUNT(*) AS row_count, COALESCE(SUM({tracked_value_expression}), 0) AS tracked_value_bytes FROM \"{}\"",
        spec.table
    )
}

pub struct PersistentStore {
    content_gc_gate: Arc<tokio::sync::RwLock<()>>,
    root_dir: PathBuf,
    storage_pool: StoragePool,
    metadata_backend_kind: MetadataBackendKind,
    metadata_db_path: PathBuf,
    media_thumbnails_dir: PathBuf,
    media_cache_build_permits: Arc<Semaphore>,
    media_cache_build_config: MediaCacheBuildConfig,
    current_objects_cache: std::sync::Mutex<RangeChunkCache<String, CurrentObjectEntry>>,
    gc_manifest_load_batch_size: usize,
    snapshot_batch: Option<ActiveSnapshotBatch>,
    metadata_store: Arc<dyn MetadataStore>,
    storage_stats_lock: Arc<AsyncMutex<()>>,
    chunk_ingestor: ChunkIngestor,
    media_tools: MediaToolPaths,
    #[cfg(test)]
    data_scrub_run_test_hook: Option<DataScrubRunTestHook>,
    #[cfg(test)]
    cleanup_unreferenced_test_hook: Option<CleanupUnreferencedTestHook>,
}

/// Content reachability captured atomically before a GC sweep. New repair
/// pins registered after this snapshot are handled by a later sweep; they are
/// never mistaken for part of the snapshot that this sweep protects.
struct CleanupProtectionSnapshot {
    recovery_tasks: Vec<ContentRepairTask>,
    referenced_manifests: HashSet<String>,
    owned_referenced_manifests: HashSet<String>,
    cached_chunk_records: Vec<CachedChunkRecord>,
}

#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct CleanupUnreferencedTestHook {
    started: Arc<Semaphore>,
    release: Arc<Semaphore>,
    block_after_snapshot: bool,
    history_started: Option<Arc<Semaphore>>,
    history_release: Option<Arc<Semaphore>>,
}

#[cfg(test)]
impl CleanupUnreferencedTestHook {
    pub(crate) fn new() -> Self {
        Self {
            started: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(0)),
            block_after_snapshot: true,
            history_started: None,
            history_release: None,
        }
    }

    pub(crate) fn blocking_history_collection() -> Self {
        Self {
            started: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(0)),
            block_after_snapshot: false,
            history_started: Some(Arc::new(Semaphore::new(0))),
            history_release: Some(Arc::new(Semaphore::new(0))),
        }
    }

    async fn block_during_history_collection(&self) {
        let (Some(started), Some(release)) = (&self.history_started, &self.history_release) else {
            return;
        };
        started.add_permits(1);
        let permit = release
            .acquire()
            .await
            .expect("cleanup history test hook should remain open");
        permit.forget();
    }

    async fn block_after_snapshot(&self) {
        if !self.block_after_snapshot {
            return;
        }
        self.started.add_permits(1);
        let permit = self
            .release
            .acquire()
            .await
            .expect("cleanup test hook should remain open");
        permit.forget();
    }

    pub(crate) async fn wait_until_started(&self) {
        let permit = self
            .started
            .acquire()
            .await
            .expect("cleanup test hook should remain open");
        permit.forget();
    }

    pub(crate) async fn wait_until_history_collection_started(&self) {
        let started = self
            .history_started
            .as_ref()
            .expect("history collection hook was not configured");
        let permit = started
            .acquire()
            .await
            .expect("cleanup history test hook should remain open");
        permit.forget();
    }

    pub(crate) fn release_sweep(&self) {
        self.release.add_permits(1);
    }

    pub(crate) fn release_history_collection(&self) {
        self.history_release
            .as_ref()
            .expect("history collection hook was not configured")
            .add_permits(1);
    }
}

#[derive(Clone)]
pub(crate) struct ChunkIngestor {
    storage_pool: StoragePool,
    metadata_store: Arc<dyn MetadataStore>,
    storage_stats_lock: Arc<AsyncMutex<()>>,
}

#[derive(Clone)]
pub(crate) struct StorageStatsCollector {
    root_dir: PathBuf,
    storage_pool: StoragePool,
    metadata_db_path: PathBuf,
    media_thumbnails_dir: PathBuf,
    metadata_store: Arc<dyn MetadataStore>,
    storage_stats_lock: Arc<AsyncMutex<()>>,
}

#[derive(Clone)]
pub(crate) struct MetadataDbDistributionLoader {
    metadata_backend_kind: MetadataBackendKind,
    metadata_store: Arc<dyn MetadataStore>,
}

#[derive(Clone)]
pub(crate) struct StoreIndexInspector {
    current_state: CurrentState,
    storage_pool: StoragePool,
    metadata_store: Arc<dyn MetadataStore>,
}

/// Detached access to the version-index metadata needed by Explorer's
/// recoverable-history listing and restore-source resolution. It intentionally
/// owns only clonable handles, so callers can release the main store lock
/// before a potentially long metadata scan.
#[derive(Clone)]
pub(crate) struct StoreHistoryInspector {
    storage_pool: StoragePool,
    metadata_store: Arc<dyn MetadataStore>,
}

#[derive(Clone)]
pub(crate) struct ClusterReplicasPersister {
    metadata_store: Arc<dyn MetadataStore>,
}

#[derive(Clone)]
pub(crate) struct MembershipPersister {
    metadata_store: Arc<dyn MetadataStore>,
}

impl MembershipPersister {
    pub(crate) async fn persist(&self, records: &[MembershipRecord]) -> Result<()> {
        self.metadata_store
            .persist_membership_records(records)
            .await
    }
}

#[derive(Clone)]
pub(crate) struct ClusterNodesPersister {
    metadata_store: Arc<dyn MetadataStore>,
}

#[derive(Clone)]
pub(crate) struct ReplicationSubjectInspector {
    current_state: CurrentState,
    storage_pool: StoragePool,
    metadata_store: Arc<dyn MetadataStore>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReconcileMarker {
    source_node_id: String,
    key: String,
    source_version_id: String,
    local_version_id: Option<String>,
    imported_at_unix: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ArchivedTombstoneIndexRecord {
    object_id: String,
    preferred_tombstone_version_id: String,
    preferred_tombstone_created_at_unix: u64,
    archived_at_unix: u64,
    index: FileVersionIndex,
}

#[async_trait]
trait MetadataStore: Send + Sync {
    async fn load_content_repair_tasks(&self) -> Result<Vec<ContentRepairTask>>;
    async fn load_content_repair_tasks_for_manifests(
        &self,
        manifest_hashes: &[String],
    ) -> Result<Vec<ContentRepairTask>>;
    async fn content_repair_task_hashes(&self) -> Result<Vec<String>>;
    async fn due_content_repair_task_hashes(
        &self,
        now_unix: u64,
        source_fingerprint: &str,
        limit: usize,
    ) -> Result<Vec<String>>;
    async fn persist_content_repair_task(&self, task: &ContentRepairTask) -> Result<()>;
    async fn delete_content_repair_task(&self, manifest_hash: &str) -> Result<()>;
    async fn content_repair_pending(&self, manifest_hash: &str) -> Result<bool>;
    /// Whether legacy current rows, snapshots, and version payloads still need
    /// their one-time stable object identity backfill.
    async fn object_id_backfill_needed(&self) -> Result<bool>;
    /// Marks the object identity backfill complete after every persisted
    /// lineage has been migrated successfully.
    async fn mark_object_id_backfill_complete(&self) -> Result<()>;
    /// Whether current XMP sidecars still need a one-time label projection
    /// backfill after this feature was introduced.
    async fn gallery_sidecar_labels_backfill_needed(&self) -> Result<bool>;
    /// Marks the sidecar label projection backfill complete only after every
    /// current sidecar has been considered successfully.
    async fn mark_gallery_sidecar_labels_backfill_complete(&self) -> Result<()>;
    /// Whether current XMP sidecars still need a one-time GPS overlay
    /// projection backfill after sidecar geolocation support was introduced.
    async fn gallery_sidecar_gps_backfill_needed(&self) -> Result<bool>;
    /// Marks the sidecar GPS projection backfill complete only after every
    /// current sidecar has been considered successfully.
    async fn mark_gallery_sidecar_gps_backfill_complete(&self) -> Result<()>;
    async fn load_current_state(&self) -> Result<CurrentState>;
    async fn get_current_object(&self, key: &str) -> Result<Option<CurrentObjectEntry>>;
    async fn upsert_current_object(&self, key: &str, entry: &CurrentObjectEntry) -> Result<()>;
    async fn remove_current_object(&self, key: &str) -> Result<()>;
    /// Replaces the user labels of a projected object. This is the entry point
    /// for the sidecar ingest, which resolves the labels of a media key from its
    /// XMP sidecar.
    async fn set_gallery_object_labels(&self, key: &str, labels: &[String]) -> Result<()>;
    /// Replaces a path-scoped XMP GPS overlay on a projected media object. The
    /// underlying media cache remains content-addressed, so duplicate byte
    /// streams at other paths cannot inherit this location.
    async fn set_gallery_object_sidecar_gps(
        &self,
        key: &str,
        location: Option<XmpGeoLocation>,
    ) -> Result<()>;
    /// Returns the current complete label list for each requested key. Generic
    /// store listings use this projection too, so gallery label edits never
    /// replace labels that were omitted from a non-gallery query shape.
    async fn gallery_object_labels_by_key(
        &self,
        keys: &[String],
    ) -> Result<HashMap<String, Vec<String>>>;
    /// Returns the current effective GPS projection for each requested media
    /// key. This stays path-scoped: a sidecar must not change an otherwise
    /// identical object at another logical path.
    async fn gallery_object_gps_by_key(
        &self,
        keys: &[String],
    ) -> Result<HashMap<String, MediaGpsCoordinates>>;
    async fn query_gallery_index(
        &self,
        query: &GalleryIndexQuery,
    ) -> Result<Option<GalleryIndexPage>>;
    async fn query_gallery_map_clusters(
        &self,
        query: &GalleryMapClusterQuery,
    ) -> Result<Option<GalleryMapClusterPage>>;
    async fn query_gallery_map_cluster_entries(
        &self,
        query: &GalleryMapClusterEntriesQuery,
    ) -> Result<Option<GalleryIndexPage>>;
    async fn query_gallery_delta(
        &self,
        history_id: &str,
        since_revision: u64,
        limit: usize,
        scope: &GalleryDeltaScope,
    ) -> Result<Option<std::result::Result<GalleryDeltaPage, GalleryDeltaCursorError>>>;
    async fn count_current_objects(&self) -> Result<usize>;
    async fn list_current_object_keys(&self) -> Result<Vec<String>>;
    async fn has_current_object_descendants(&self, directory_key: &str) -> Result<bool>;
    async fn list_keys_for_object_id(&self, object_id: &str) -> Result<Vec<String>>;
    async fn load_repair_attempts(&self) -> Result<HashMap<String, RepairAttemptRecord>>;
    async fn persist_repair_attempts(
        &self,
        attempts: &HashMap<String, RepairAttemptRecord>,
    ) -> Result<()>;
    async fn list_repair_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<RepairRunRecord>>;
    async fn persist_repair_run_record(&self, record: &RepairRunRecord) -> Result<()>;
    async fn prune_repair_run_history_before(&self, finished_before_unix: u64) -> Result<()>;
    async fn list_manual_repair_action_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<ManualRepairActionRunRecord>>;
    async fn persist_manual_repair_action_run_record(
        &self,
        record: &ManualRepairActionRunRecord,
    ) -> Result<()>;
    async fn prune_manual_repair_action_run_history_before(
        &self,
        finished_before_unix: u64,
    ) -> Result<()>;
    async fn list_operation_runs(
        &self,
        operation_id: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<OperationRun>>;
    async fn load_operation_run(&self, run_id: &str) -> Result<Option<OperationRun>>;
    async fn persist_operation_run(&self, run: &OperationRun) -> Result<()>;
    /// Removes terminal generic operation runs and their result chunks that
    /// predate the retention cutoff. Unfinished work is never pruned here.
    async fn prune_operation_run_history_before(&self, finished_before_unix: u64) -> Result<()>;
    async fn interrupt_unfinished_operation_runs(
        &self,
        finished_at_unix: u64,
        termination_reason: &str,
    ) -> Result<usize>;
    async fn list_operation_result_chunks(
        &self,
        run_id: &str,
        limit: Option<usize>,
        offset: usize,
    ) -> Result<Vec<OperationResultChunk>>;
    async fn persist_operation_result_chunk(&self, chunk: &OperationResultChunk) -> Result<()>;
    async fn list_data_scrub_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<DataScrubRunRecord>>;
    async fn persist_data_scrub_run_record(&self, record: &DataScrubRunRecord) -> Result<()>;
    async fn prune_data_scrub_run_history_before(&self, finished_before_unix: u64) -> Result<()>;
    async fn load_membership_records(&self) -> Result<Vec<MembershipRecord>>;
    async fn persist_membership_records(&self, records: &[MembershipRecord]) -> Result<()>;
    async fn load_cluster_nodes(&self) -> Result<Vec<NodeDescriptor>>;
    async fn persist_cluster_nodes(&self, nodes: &[NodeDescriptor]) -> Result<()>;
    async fn load_cluster_replica_views(&self) -> Result<ClusterReplicaViews>;
    async fn persist_cluster_replica_views(
        &self,
        replicas: &HashMap<String, Vec<NodeId>>,
        available: &HashMap<String, Vec<NodeId>>,
    ) -> Result<()>;
    async fn load_client_credential_state(&self) -> Result<ClientCredentialState>;
    async fn persist_client_credential_state(&self, state: &ClientCredentialState) -> Result<()>;
    async fn load_s3_control_plane_state(&self) -> Result<S3ControlPlaneState>;
    async fn persist_s3_control_plane_state(&self, state: &S3ControlPlaneState) -> Result<()>;
    async fn load_snapshot_manifest(&self, snapshot_id: &str) -> Result<Option<SnapshotManifest>>;
    async fn load_snapshot_batch_state(&self) -> Result<Option<ActiveSnapshotBatch>>;
    async fn persist_snapshot_batch_state(&self, state: Option<&ActiveSnapshotBatch>)
    -> Result<()>;
    async fn load_cached_media_metadata(
        &self,
        content_fingerprint: &str,
    ) -> Result<Option<CachedMediaMetadata>>;
    async fn load_cached_media_metadata_many(
        &self,
        content_fingerprints: &[String],
    ) -> Result<HashMap<String, CachedMediaMetadata>>;
    async fn persist_media_cache_record(&self, metadata: &CachedMediaMetadata) -> Result<()>;
    async fn delete_media_cache_record(&self, content_fingerprint: &str) -> Result<()>;
    async fn list_snapshot_infos(&self) -> Result<Vec<SnapshotInfo>>;
    async fn list_data_change_events(
        &self,
        query: &DataChangeEventQuery,
    ) -> Result<Vec<DataChangeEvent>>;
    async fn append_admin_audit_event(&self, event: &AdminAuditEvent) -> Result<()>;
    async fn append_data_change_event(&self, event: &DataChangeEvent) -> Result<()>;
    async fn load_version_index_by_object_id(
        &self,
        object_id: &str,
    ) -> Result<Option<FileVersionIndex>>;
    async fn load_manifest_summaries(
        &self,
        manifest_hashes: &[String],
    ) -> Result<HashMap<String, ManifestSummary>>;
    async fn load_object_version_metadata(
        &self,
        version_id: &str,
    ) -> Result<Option<ObjectVersionMetadataRecord>>;
    async fn persist_object_version_metadata(
        &self,
        metadata: &ObjectVersionMetadataRecord,
    ) -> Result<()>;
    async fn delete_object_version_metadata(&self, version_id: &str) -> Result<()>;
    async fn load_s3_object_version(
        &self,
        bucket_name: &str,
        version_id: &str,
    ) -> Result<Option<S3ObjectVersionRecord>>;
    #[allow(dead_code)]
    async fn list_s3_object_versions_for_key(
        &self,
        bucket_name: &str,
        berrykeep_key: &str,
    ) -> Result<Vec<S3ObjectVersionRecord>>;
    async fn list_s3_object_versions(
        &self,
        bucket_name: &str,
        berrykeep_key_prefix: Option<&str>,
    ) -> Result<Vec<S3ObjectVersionRecord>>;
    async fn persist_s3_object_version(&self, record: &S3ObjectVersionRecord) -> Result<()>;
    async fn delete_s3_object_version(&self, bucket_name: &str, version_id: &str) -> Result<()>;
    async fn persist_manifest_summary(
        &self,
        manifest_hash: &str,
        summary: &ManifestSummary,
    ) -> Result<()>;
    async fn persist_version_index_by_object_id(
        &self,
        object_id: &str,
        index: &FileVersionIndex,
    ) -> Result<()>;
    async fn load_all_version_indexes(&self) -> Result<Vec<FileVersionIndex>>;
    async fn load_version_indexes_after(
        &self,
        after_object_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<FileVersionIndex>>;
    /// Reads a raw page for the history-head migration. The migration can
    /// advance past one corrupt legacy payload without weakening normal
    /// version-index reads, which must continue to report malformed metadata.
    async fn load_version_index_payloads_after(
        &self,
        after_object_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Vec<u8>)>>;
    /// Reads the indexed, depth-projected Explorer history. The result contains
    /// at most `max_entries + 1` visible paths, rather than materializing every
    /// historical descendant below the requested prefix.
    async fn list_recoverable_history_listing(
        &self,
        prefix: &str,
        depth: usize,
        max_entries: usize,
    ) -> Result<RecoverableHistoryListing>;
    async fn history_head_projection_backfill_state(
        &self,
    ) -> Result<HistoryHeadProjectionBackfillState>;
    async fn persist_history_head_projection_backfill_batch(
        &self,
        projections: &[VersionIndexHeadProjection],
        next_after_object_id: Option<&str>,
        complete: bool,
    ) -> Result<()>;
    #[cfg(test)]
    async fn clear_history_head_projections_for_test(&self) -> Result<()>;
    async fn list_version_index_object_ids(&self) -> Result<Vec<String>>;
    async fn persist_snapshot_manifest(&self, manifest: &SnapshotManifest) -> Result<()>;
    #[cfg(test)]
    async fn load_all_snapshots(&self) -> Result<Vec<SnapshotManifest>>;
    async fn load_snapshot_by_id(&self, snapshot_id: &str) -> Result<Option<SnapshotManifest>>;
    async fn list_uncompressed_snapshot_ids(&self) -> Result<Vec<String>>;
    async fn delete_snapshots_by_id(&self, snapshot_ids: &[String]) -> Result<()>;
    async fn vacuum_metadata_store(&self) -> Result<bool>;
    async fn load_storage_stats_state(&self) -> Result<Option<StorageStatsState>>;
    async fn persist_storage_stats_state(&self, state: &StorageStatsState) -> Result<()>;
    async fn load_storage_locations(&self) -> Result<Vec<StorageLocationRecord>>;
    async fn persist_storage_location(&self, location: &StorageLocationRecord) -> Result<()>;
    async fn delete_storage_location(&self, kind: StorageContentKind, hash: &str) -> Result<()>;
    async fn load_cached_chunk_record(&self, hash: &str) -> Result<Option<CachedChunkRecord>>;
    async fn persist_cached_chunk_record(&self, record: &CachedChunkRecord) -> Result<()>;
    async fn delete_cached_chunk_record(&self, hash: &str) -> Result<()>;
    async fn list_cached_chunk_records(&self) -> Result<Vec<CachedChunkRecord>>;
    #[cfg(test)]
    async fn has_media_cache_record(&self, content_fingerprint: &str) -> Result<bool>;
    async fn mark_manifest_locally_owned(
        &self,
        manifest_hash: &str,
        owned_at_unix: u64,
    ) -> Result<()>;
    async fn delete_locally_owned_manifest(&self, manifest_hash: &str) -> Result<()>;
    async fn list_locally_owned_manifests(&self) -> Result<Vec<String>>;
    async fn filter_locally_owned_manifests(
        &self,
        manifest_hashes: &[String],
    ) -> Result<HashSet<String>> {
        if manifest_hashes.is_empty() {
            return Ok(HashSet::new());
        }

        let locally_owned = self.list_locally_owned_manifests().await?;
        let requested = manifest_hashes
            .iter()
            .map(String::as_str)
            .collect::<HashSet<_>>();
        Ok(locally_owned
            .into_iter()
            .filter(|manifest_hash| requested.contains(manifest_hash.as_str()))
            .collect())
    }
    async fn load_current_storage_stats(&self) -> Result<Option<StorageStatsSample>>;
    async fn list_storage_stats_history(
        &self,
        limit: Option<usize>,
        collected_since_unix: Option<u64>,
    ) -> Result<Vec<StorageStatsSample>>;
    async fn load_metadata_db_logical_breakdown(
        &self,
        progress: Option<MetadataDbLogicalProgressCallback>,
    ) -> Result<Vec<MetadataDbTableLogicalBreakdown>>;
    async fn persist_storage_stats_sample(&self, sample: &StorageStatsSample) -> Result<()>;
    async fn prune_storage_stats_history_before(&self, collected_before_unix: u64) -> Result<()>;
    async fn has_version_index(&self, object_id: &str) -> Result<bool>;
    async fn delete_version_index_by_object_id(&self, object_id: &str) -> Result<()>;
    async fn list_media_cache_fingerprints(&self) -> Result<Vec<String>>;
    async fn has_reconcile_marker(
        &self,
        source_node_id: &str,
        key: &str,
        source_version_id: &str,
    ) -> Result<bool>;
    async fn mark_reconciled(&self, marker: &ReconcileMarker) -> Result<()>;
}

impl ChunkIngestor {
    fn new(
        storage_pool: StoragePool,
        metadata_store: Arc<dyn MetadataStore>,
        storage_stats_lock: Arc<AsyncMutex<()>>,
    ) -> Self {
        Self {
            storage_pool,
            metadata_store,
            storage_stats_lock,
        }
    }

    pub(crate) async fn ingest_chunk(&self, hash: &str, payload: &[u8]) -> Result<bool> {
        let actual_hash = hash_hex(payload);
        if actual_hash != hash {
            bail!("chunk hash mismatch: expected={hash} actual={actual_hash}");
        }

        self.ingest_verified_chunk(hash, payload).await
    }

    /// Stores bytes whose BLAKE3 digest was already checked by the caller.
    /// Keep this private to recovery/transport internals so untrusted input
    /// always continues through `ingest_chunk`.
    pub(crate) async fn ingest_verified_chunk(&self, hash: &str, payload: &[u8]) -> Result<bool> {
        let outcome = persist_storage_content(
            &self.storage_pool,
            self.metadata_store.as_ref(),
            StorageContentKind::Chunk,
            hash,
            payload,
        )
        .await?;
        if outcome.replaced_existing_path {
            self.reconcile_chunk_store_bytes_state().await?;
        } else if outcome.stored {
            self.note_chunk_store_delta(payload.len() as i64).await?;
        }
        Ok(outcome.stored)
    }

    pub(crate) async fn ingest_chunk_auto(&self, payload: &[u8]) -> Result<(String, bool)> {
        let hash = hash_hex(payload);
        let stored = self.ingest_chunk(&hash, payload).await?;
        Ok((hash, stored))
    }

    pub(crate) async fn available_upload_chunk_refs(
        &self,
        chunk_refs: &[UploadChunkRef],
    ) -> Result<Vec<Option<UploadChunkRef>>> {
        let mut available = Vec::with_capacity(chunk_refs.len());
        for chunk_ref in chunk_refs {
            let chunk_path = self
                .storage_pool
                .content_path(StorageContentKind::Chunk, &chunk_ref.hash)?;
            let entry = match validate_chunk_path_integrity(
                &chunk_path,
                &chunk_ref.hash,
                chunk_ref.size_bytes,
            )
            .await?
            {
                LocalChunkIntegrity::Valid => Some(chunk_ref.clone()),
                LocalChunkIntegrity::Missing
                | LocalChunkIntegrity::SizeMismatch { .. }
                | LocalChunkIntegrity::HashMismatch { .. } => None,
            };
            available.push(entry);
        }
        Ok(available)
    }

    async fn reconcile_chunk_store_bytes_state(&self) -> Result<StorageStatsState> {
        let state = StorageStatsState {
            chunk_store_bytes: storage_pool_chunk_bytes(&self.storage_pool).await?,
            last_reconciled_unix: unix_ts(),
        };
        self.metadata_store
            .persist_storage_stats_state(&state)
            .await?;
        Ok(state)
    }

    async fn note_chunk_store_delta(&self, delta_bytes: i64) -> Result<u64> {
        let _guard = self.storage_stats_lock.lock().await;

        let Some(mut state) = self.metadata_store.load_storage_stats_state().await? else {
            return Ok(self
                .reconcile_chunk_store_bytes_state()
                .await?
                .chunk_store_bytes);
        };

        if delta_bytes >= 0 {
            state.chunk_store_bytes = state.chunk_store_bytes.saturating_add(delta_bytes as u64);
        } else {
            state.chunk_store_bytes = state
                .chunk_store_bytes
                .saturating_sub(delta_bytes.unsigned_abs());
        }

        self.metadata_store
            .persist_storage_stats_state(&state)
            .await?;
        Ok(state.chunk_store_bytes)
    }
}

impl StorageStatsCollector {
    fn new(
        root_dir: PathBuf,
        storage_pool: StoragePool,
        metadata_db_path: PathBuf,
        media_thumbnails_dir: PathBuf,
        metadata_store: Arc<dyn MetadataStore>,
        storage_stats_lock: Arc<AsyncMutex<()>>,
    ) -> Self {
        Self {
            root_dir,
            storage_pool,
            metadata_db_path,
            media_thumbnails_dir,
            metadata_store,
            storage_stats_lock,
        }
    }

    async fn load_storage_stats_state(&self) -> Result<Option<StorageStatsState>> {
        self.metadata_store.load_storage_stats_state().await
    }

    async fn persist_storage_stats_state(&self, state: &StorageStatsState) -> Result<()> {
        self.metadata_store.persist_storage_stats_state(state).await
    }

    async fn load_snapshot_manifest(&self, snapshot_id: &str) -> Result<Option<SnapshotManifest>> {
        self.metadata_store
            .load_snapshot_manifest(snapshot_id)
            .await
    }

    async fn snapshot_object_state(
        &self,
        snapshot_id: &str,
    ) -> Result<Option<SnapshotObjectState>> {
        Ok(self
            .load_snapshot_manifest(snapshot_id)
            .await?
            .map(|manifest| SnapshotObjectState {
                created_at_unix: manifest.created_at_unix,
                objects: manifest.objects,
                object_ids: manifest.object_ids,
            }))
    }

    async fn load_manifest_by_hash(&self, manifest_hash: &str) -> Result<Option<ObjectManifest>> {
        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(None);
        }

        let manifest_path = self
            .storage_pool
            .content_path(StorageContentKind::Manifest, manifest_hash)?;
        if !fs::try_exists(&manifest_path).await? {
            return Ok(None);
        }

        let payload = fs::read(&manifest_path).await?;
        let manifest = serde_json::from_slice::<ObjectManifest>(&payload)
            .with_context(|| format!("invalid manifest {}", manifest_path.display()))?;
        Ok(Some(manifest))
    }

    async fn reconcile_chunk_store_bytes_state(&self) -> Result<StorageStatsState> {
        let _guard = self.storage_stats_lock.lock().await;
        let state = StorageStatsState {
            chunk_store_bytes: storage_pool_chunk_bytes(&self.storage_pool).await?,
            last_reconciled_unix: unix_ts(),
        };
        self.persist_storage_stats_state(&state).await?;
        Ok(state)
    }

    pub(crate) async fn current_chunk_store_bytes(
        &self,
        reconcile_max_age_secs: Option<u64>,
    ) -> Result<u64> {
        let now = unix_ts();
        let cached_bytes = {
            let _guard = self.storage_stats_lock.lock().await;
            self.load_storage_stats_state().await?.and_then(|state| {
                let should_reconcile = reconcile_max_age_secs
                    .map(|max_age| now.saturating_sub(state.last_reconciled_unix) > max_age)
                    .unwrap_or(false);
                (!should_reconcile).then_some(state.chunk_store_bytes)
            })
        };

        if let Some(bytes) = cached_bytes {
            return Ok(bytes);
        }

        Ok(self
            .reconcile_chunk_store_bytes_state()
            .await?
            .chunk_store_bytes)
    }

    pub(crate) async fn collect_storage_stats_sample(&self) -> Result<StorageStatsSample> {
        let metadata_db_bytes = file_size_bytes(&self.metadata_db_path).await?;
        let chunk_store_bytes = self.current_chunk_store_bytes(None).await?;
        let manifest_store_bytes = storage_pool_manifest_bytes(&self.storage_pool).await?;
        let media_cache_root = self
            .media_thumbnails_dir
            .parent()
            .map(PathBuf::from)
            .unwrap_or_else(|| self.root_dir.join("state").join("media_cache"));
        let media_cache_bytes = directory_size_bytes(&media_cache_root).await?;

        let latest_snapshot = self
            .metadata_store
            .list_snapshot_infos()
            .await?
            .into_iter()
            .next();
        let mut latest_snapshot_id = None;
        let mut latest_snapshot_created_at_unix = None;
        let mut latest_snapshot_object_count = 0usize;
        let mut latest_snapshot_logical_bytes = 0u64;
        let mut latest_snapshot_unique_chunk_bytes = 0u64;

        if let Some(snapshot) = latest_snapshot {
            latest_snapshot_id = Some(snapshot.id.clone());
            latest_snapshot_created_at_unix = Some(snapshot.created_at_unix);
            latest_snapshot_object_count = snapshot.object_count;

            if let Some(snapshot_state) = self.snapshot_object_state(&snapshot.id).await? {
                let mut seen_chunk_hashes = HashSet::new();
                let mut manifest_cache = HashMap::<String, ObjectManifest>::new();

                for manifest_hash in snapshot_state.objects.values() {
                    let manifest = if let Some(existing) = manifest_cache.get(manifest_hash) {
                        existing.clone()
                    } else {
                        let Some(loaded) = self.load_manifest_by_hash(manifest_hash).await? else {
                            continue;
                        };
                        manifest_cache.insert(manifest_hash.clone(), loaded.clone());
                        loaded
                    };

                    latest_snapshot_logical_bytes = latest_snapshot_logical_bytes
                        .saturating_add(manifest.total_size_bytes as u64);
                    for chunk in manifest.chunks {
                        if seen_chunk_hashes.insert(chunk.hash) {
                            latest_snapshot_unique_chunk_bytes = latest_snapshot_unique_chunk_bytes
                                .saturating_add(chunk.size_bytes as u64);
                        }
                    }
                }
            }
        }

        Ok(StorageStatsSample {
            collected_at_unix: unix_ts(),
            latest_snapshot_id,
            latest_snapshot_created_at_unix,
            latest_snapshot_object_count,
            chunk_store_bytes,
            manifest_store_bytes,
            metadata_db_bytes,
            media_cache_bytes,
            latest_snapshot_logical_bytes,
            latest_snapshot_unique_chunk_bytes,
            storage_paths: self.storage_pool.stats().await,
        })
    }

    pub(crate) async fn persist_storage_stats_sample(
        &self,
        sample: &StorageStatsSample,
    ) -> Result<()> {
        self.metadata_store
            .persist_storage_stats_sample(sample)
            .await
    }

    pub(crate) async fn prune_storage_stats_history_before(
        &self,
        collected_before_unix: u64,
    ) -> Result<()> {
        self.metadata_store
            .prune_storage_stats_history_before(collected_before_unix)
            .await
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RecoverableHistoryListingEntry {
    Prefix { path: String },
    Historical(RecoverableHistoryEntry),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RecoverableHistoryListing {
    pub(crate) entries: Vec<RecoverableHistoryListingEntry>,
    pub(crate) truncated: bool,
}

/// Builds the depth-projected history query without recursive CTEs, which
/// Turso does not support. Segment lengths determine the substring boundary,
/// while the visible path itself remains a substring of the original path.
/// This avoids unordered string aggregation when rolling up a folder.
pub(super) fn recoverable_history_listing_query(restrict_to_prefix: bool) -> String {
    let prefix_filter = if restrict_to_prefix {
        "AND history.logical_path >= ?3\n                           AND history.logical_path < ?4"
    } else {
        ""
    };
    format!(
        r#"WITH latest AS (
             SELECT
                 history.logical_path,
                 history.restore_source_path,
                 history.restore_source_object_id,
                 history.restore_version_id,
                 history.removed_at_unix,
                 history.moved_source_object_id,
                 ROW_NUMBER() OVER (
                     PARTITION BY history.logical_path
                     ORDER BY history.removed_at_unix DESC,
                              history.restore_version_id DESC,
                              history.object_id DESC
                 ) AS path_rank
             FROM version_index_heads AS history
             WHERE history.head_manifest_hash = ?1
               AND history.restore_source_path IS NOT NULL
               AND history.restore_source_object_id IS NOT NULL
               AND history.restore_version_id IS NOT NULL
               {prefix_filter}
               AND NOT EXISTS (
                   SELECT 1 FROM current_objects
                   WHERE current_objects.key = history.logical_path
               )
         ),
         scoped AS (
             SELECT
                 latest.logical_path,
                 latest.restore_source_path,
                 latest.restore_source_object_id,
                 latest.restore_version_id,
                 latest.removed_at_unix,
                 latest.moved_source_object_id,
                 CASE
                     WHEN ?2 = '' THEN latest.logical_path
                     ELSE substr(latest.logical_path, length(?2) + 2)
                 END AS relative_path
             FROM latest
             WHERE latest.path_rank = 1
         ),
         visible AS (
             SELECT
                 scoped.*,
                 length(relative_path) - length(replace(relative_path, '/', '')) + 1 AS segment_count,
                 (
                     SELECT sum(length(value)) + ?5 - 1
                     FROM json_each(
                         '[' || replace(json_quote(scoped.relative_path), '/', char(34) || ',' || char(34)) || ']'
                     )
                     WHERE key < ?5
                 ) AS visible_path_length
             FROM scoped
         ),
         projected AS (
             SELECT
                 CASE
                     WHEN segment_count <= ?5 THEN logical_path
                     WHEN ?2 = '' THEN substr(relative_path, 1, visible_path_length) || '/'
                     ELSE ?2 || '/' || substr(relative_path, 1, visible_path_length) || '/'
                 END AS display_path,
                 CASE WHEN segment_count <= ?5 THEN 1 ELSE 0 END AS is_historical,
                 restore_source_path,
                 restore_source_object_id,
                 restore_version_id,
                 removed_at_unix,
                 moved_source_object_id
             FROM visible
         )
         SELECT
             display_path,
             is_historical,
             CASE WHEN is_historical = 1 THEN restore_source_path END,
             CASE WHEN is_historical = 1 THEN restore_source_object_id END,
             CASE WHEN is_historical = 1 THEN restore_version_id END,
             CASE WHEN is_historical = 1 THEN removed_at_unix END,
             CASE WHEN is_historical = 1 THEN (
                 SELECT MIN(current_objects.key)
                 FROM current_objects
                 WHERE current_objects.object_id = projected.moved_source_object_id
                   AND current_objects.key != projected.display_path
             ) END AS moved_to_path
         FROM projected
         GROUP BY display_path, is_historical
         ORDER BY display_path, is_historical
         LIMIT ?6"#
    )
}

impl StoreHistoryInspector {
    fn new(storage_pool: StoragePool, metadata_store: Arc<dyn MetadataStore>) -> Self {
        Self {
            storage_pool,
            metadata_store,
        }
    }

    async fn load_manifest_by_hash(&self, manifest_hash: &str) -> Result<Option<ObjectManifest>> {
        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(None);
        }

        let manifest_path = self
            .storage_pool
            .content_path(StorageContentKind::Manifest, manifest_hash)?;
        if !fs::try_exists(&manifest_path).await? {
            return Ok(None);
        }

        let payload = fs::read(&manifest_path).await?;
        let manifest = serde_json::from_slice::<ObjectManifest>(&payload)
            .with_context(|| format!("invalid manifest {}", manifest_path.display()))?;
        Ok(Some(manifest))
    }

    async fn resolve_key_for_version_index(
        &self,
        index: &FileVersionIndex,
    ) -> Result<Option<String>> {
        if let Some(preferred_head) = index
            .preferred_head_version_id
            .as_ref()
            .and_then(|version_id| index.versions.get(version_id))
            .and_then(|record| record.logical_path.clone())
        {
            return Ok(Some(preferred_head));
        }

        if let Some(any_logical_path) = index
            .versions
            .values()
            .find_map(|record| record.logical_path.clone())
        {
            return Ok(Some(any_logical_path));
        }

        for record in index.versions.values() {
            if record.manifest_hash == TOMBSTONE_MANIFEST_HASH {
                continue;
            }

            match self.load_manifest_by_hash(&record.manifest_hash).await {
                Ok(Some(manifest)) => return Ok(Some(manifest.key)),
                Ok(None) => continue,
                Err(err) => {
                    warn!(
                        manifest_hash = %record.manifest_hash,
                        object_id = %index.object_id,
                        version_id = %record.version_id,
                        error = %err,
                        "manifest unreadable or invalid while resolving historical restore source key; skipping record"
                    );
                }
            }
        }

        Ok(None)
    }

    async fn resolve_key_for_version_record(
        &self,
        index: &FileVersionIndex,
        record: &FileVersionRecord,
    ) -> Result<Option<String>> {
        if let Some(logical_path) = record.logical_path.clone() {
            return Ok(Some(logical_path));
        }

        if record.manifest_hash != TOMBSTONE_MANIFEST_HASH {
            match self.load_manifest_by_hash(&record.manifest_hash).await {
                Ok(Some(manifest)) => return Ok(Some(manifest.key)),
                Ok(None) => {}
                Err(err) => {
                    warn!(
                        manifest_hash = %record.manifest_hash,
                        object_id = %index.object_id,
                        version_id = %record.version_id,
                        error = %err,
                        "manifest unreadable or invalid while resolving historical restore source key; falling back to index lookup"
                    );
                }
            }
        }

        self.resolve_key_for_version_index(index).await
    }

    async fn version_restore_source_from_indexes(
        &self,
        indexes: &[FileVersionIndex],
        source_path: &str,
        version_id: &str,
    ) -> Result<Option<SnapshotRestoreSource>> {
        for index in indexes {
            let Some(record) = index.versions.get(version_id) else {
                continue;
            };
            let Some(resolved_path) = self.resolve_key_for_version_record(index, record).await?
            else {
                continue;
            };
            if resolved_path != source_path || record.manifest_hash == TOMBSTONE_MANIFEST_HASH {
                continue;
            }

            return Ok(Some(SnapshotRestoreSource {
                manifest_hash: record.manifest_hash.clone(),
                object_id: Some(index.object_id.clone()),
                version_id: Some(record.version_id.clone()),
                state: record.state.clone(),
            }));
        }

        Ok(None)
    }

    async fn version_restore_source_from_object_id(
        &self,
        source_object_id: &str,
        source_path: &str,
        version_id: &str,
    ) -> Result<Option<SnapshotRestoreSource>> {
        let Some(index) = self
            .metadata_store
            .load_version_index_by_object_id(source_object_id)
            .await?
        else {
            return Ok(None);
        };
        self.version_restore_source_from_indexes(&[index], source_path, version_id)
            .await
    }

    pub(crate) async fn history_source_manifest_hash(
        &self,
        source_object_id: &str,
        source_path: &str,
        version_id: &str,
    ) -> Result<Option<String>> {
        Ok(self
            .version_restore_source_from_object_id(source_object_id, source_path, version_id)
            .await?
            .map(|source| source.manifest_hash))
    }

    /// Resolves a historical restore batch without holding the main store lock.
    /// The history listing supplies the immutable source object id, so each
    /// restore resolves exactly one version index instead of scanning metadata.
    pub(crate) async fn resolve_version_restore_sources(
        &self,
        restore_requests: &[(String, String, String, String)],
    ) -> Result<Vec<Option<SnapshotRestoreSource>>> {
        let mut sources = HashMap::<(String, String), SnapshotRestoreSource>::new();
        for (source_path, version_id, source_object_id, _) in restore_requests {
            let source = self
                .version_restore_source_from_object_id(source_object_id, source_path, version_id)
                .await?;
            if let Some(source) = source {
                sources.insert((source_path.clone(), version_id.clone()), source);
            }
        }

        Ok(restore_requests
            .iter()
            .map(|(source_path, version_id, _, _)| {
                sources
                    .get(&(source_path.clone(), version_id.clone()))
                    .cloned()
            })
            .collect())
    }

    pub(crate) async fn list_recoverable_history_listing(
        &self,
        prefix: &str,
        depth: usize,
        max_entries: usize,
    ) -> Result<RecoverableHistoryListing> {
        self.metadata_store
            .list_recoverable_history_listing(prefix, depth, max_entries)
            .await
    }

    pub(crate) async fn history_head_projection_backfill_state(
        &self,
    ) -> Result<HistoryHeadProjectionBackfillState> {
        self.metadata_store
            .history_head_projection_backfill_state()
            .await
    }

    /// Advances the one-time projection migration without running it on an
    /// Explorer request. Replaying a completed page is safe: the backend only
    /// inserts missing projection rows, while normal version-index writes
    /// always win with their current projection.
    pub(crate) async fn backfill_history_head_projection_batch(
        &self,
    ) -> Result<HistoryHeadProjectionBackfillProgress> {
        let HistoryHeadProjectionBackfillState::Pending { after_object_id } = self
            .metadata_store
            .history_head_projection_backfill_state()
            .await?
        else {
            return Ok(HistoryHeadProjectionBackfillProgress {
                processed_index_count: 0,
                complete: true,
            });
        };

        let payloads = self
            .metadata_store
            .load_version_index_payloads_after(
                after_object_id.as_deref(),
                STORE_HISTORY_PROJECTION_BACKFILL_BATCH_SIZE,
            )
            .await?;
        let processed_index_count = payloads.len();
        let next_after_object_id = payloads.last().map(|(object_id, _)| object_id.clone());
        let complete = processed_index_count < STORE_HISTORY_PROJECTION_BACKFILL_BATCH_SIZE;
        let projections = payloads
            .iter()
            .map(|(object_id, payload)| {
                match decode_version_index(object_id, payload, "history head projection backfill") {
                    Ok(index) => version_index_head_projection(object_id, &index),
                    Err(err) => {
                        warn!(
                            error = %err,
                            object_id,
                            "skipping malformed version index during recoverable history backfill"
                        );
                        VersionIndexHeadProjection::empty(object_id)
                    }
                }
            })
            .collect::<Vec<_>>();
        self.metadata_store
            .persist_history_head_projection_backfill_batch(
                &projections,
                next_after_object_id.as_deref(),
                complete,
            )
            .await?;

        Ok(HistoryHeadProjectionBackfillProgress {
            processed_index_count,
            complete,
        })
    }
}

impl StoreIndexInspector {
    fn new(
        current_state: CurrentState,
        storage_pool: StoragePool,
        metadata_store: Arc<dyn MetadataStore>,
    ) -> Self {
        Self {
            current_state,
            storage_pool,
            metadata_store,
        }
    }

    pub(crate) fn current_object_hashes(&self) -> HashMap<String, String> {
        self.current_state.objects.clone()
    }

    pub(crate) fn current_object_ids(&self) -> HashMap<String, String> {
        self.current_state.object_ids.clone()
    }

    /// Iterates the current object bindings without cloning the complete
    /// current-state maps. Consumers that scan a bounded scope can copy only
    /// the entries they actually need.
    pub(crate) fn current_object_entries(
        &self,
    ) -> impl Iterator<Item = (&str, &str, Option<&str>)> {
        self.current_state
            .objects
            .iter()
            .map(|(path, manifest_hash)| {
                (
                    path.as_str(),
                    manifest_hash.as_str(),
                    self.current_state.object_ids.get(path).map(String::as_str),
                )
            })
    }

    async fn load_manifest_by_hash(&self, manifest_hash: &str) -> Result<Option<ObjectManifest>> {
        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(None);
        }

        let manifest_path = self
            .storage_pool
            .content_path(StorageContentKind::Manifest, manifest_hash)?;
        if !fs::try_exists(&manifest_path).await? {
            return Ok(None);
        }

        let payload = fs::read(&manifest_path).await?;
        let manifest = serde_json::from_slice::<ObjectManifest>(&payload)
            .with_context(|| format!("invalid manifest {}", manifest_path.display()))?;
        Ok(Some(manifest))
    }

    async fn load_version_index_by_object_id(
        &self,
        object_id: &str,
    ) -> Result<Option<FileVersionIndex>> {
        self.metadata_store
            .load_version_index_by_object_id(object_id)
            .await
    }

    async fn load_snapshot_manifest(&self, snapshot_id: &str) -> Result<Option<SnapshotManifest>> {
        self.metadata_store
            .load_snapshot_manifest(snapshot_id)
            .await
    }

    pub(crate) async fn snapshot_object_state(
        &self,
        snapshot_id: &str,
    ) -> Result<Option<SnapshotObjectState>> {
        Ok(self
            .load_snapshot_manifest(snapshot_id)
            .await?
            .map(|manifest| SnapshotObjectState {
                created_at_unix: manifest.created_at_unix,
                objects: manifest.objects,
                object_ids: manifest.object_ids,
            }))
    }

    pub(crate) async fn object_sizes_and_content_fingerprints_by_key(
        &self,
        object_hashes: &HashMap<String, String>,
    ) -> Result<(HashMap<String, u64>, HashMap<String, String>)> {
        let mut sizes = HashMap::with_capacity(object_hashes.len());
        let mut content_fingerprints = HashMap::with_capacity(object_hashes.len());
        let requested_manifest_hashes = object_hashes
            .values()
            .filter(|manifest_hash| manifest_hash.as_str() != TOMBSTONE_MANIFEST_HASH)
            .cloned()
            .collect::<Vec<_>>();
        let persisted_summaries = match self
            .metadata_store
            .load_manifest_summaries(&requested_manifest_hashes)
            .await
        {
            Ok(summaries) => summaries,
            Err(err) => {
                warn!(
                    error = %err,
                    manifest_count = requested_manifest_hashes.len(),
                    "failed loading manifest summaries for store index"
                );
                HashMap::new()
            }
        };

        for (key, manifest_hash) in object_hashes {
            if let Some(summary) = persisted_summaries.get(manifest_hash) {
                sizes.insert(key.clone(), summary.total_size_bytes);
                content_fingerprints.insert(key.clone(), summary.content_fingerprint.clone());
                continue;
            }
            if manifest_hash == TOMBSTONE_MANIFEST_HASH {
                continue;
            }

            match self.load_manifest_by_hash(manifest_hash).await {
                Ok(Some(manifest)) => {
                    let summary = ManifestSummary::from_manifest(&manifest);
                    sizes.insert(key.clone(), summary.total_size_bytes);
                    content_fingerprints.insert(key.clone(), summary.content_fingerprint.clone());
                    if let Err(err) = self
                        .metadata_store
                        .persist_manifest_summary(manifest_hash, &summary)
                        .await
                    {
                        warn!(
                            key = %key,
                            manifest_hash = %manifest_hash,
                            error = %err,
                            "failed to backfill manifest summary for store index"
                        );
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    warn!(
                        key = %key,
                        manifest_hash = %manifest_hash,
                        error = %err,
                        "skipping store index metadata for unreadable manifest"
                    );
                }
            }
        }
        Ok((sizes, content_fingerprints))
    }

    /// Returns both the timestamp and concrete preferred revision for each
    /// indexed path.  They are derived from the same version index so store
    /// index listing does not load that per-object metadata twice.
    pub(crate) async fn object_modified_at_and_revisions_by_key(
        &self,
        object_hashes: &HashMap<String, String>,
        object_ids: &HashMap<String, String>,
        max_created_at_unix: Option<u64>,
    ) -> Result<(HashMap<String, u64>, HashMap<String, String>)> {
        let mut modified = HashMap::with_capacity(object_hashes.len());
        let mut revisions = HashMap::with_capacity(object_hashes.len());
        let requested_indexes = object_hashes
            .iter()
            .filter_map(|(key, manifest_hash)| {
                object_ids
                    .get(key)
                    .map(|object_id| (key.clone(), manifest_hash.clone(), object_id.clone()))
            })
            .collect::<Vec<_>>();
        let loaded_indexes = stream::iter(requested_indexes)
            .map(|(key, manifest_hash, object_id)| async move {
                Ok::<_, anyhow::Error>((
                    key,
                    manifest_hash,
                    self.load_version_index_by_object_id(&object_id).await?,
                ))
            })
            .buffer_unordered(STORE_INDEX_VERSION_LOOKUP_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;

        for (key, manifest_hash, index) in loaded_indexes {
            let Some(index) = index else {
                continue;
            };

            let matching_versions = index
                .versions
                .values()
                .filter(|record| record.manifest_hash == *manifest_hash)
                .collect::<Vec<_>>();
            let snapshot_matching_versions = matching_versions
                .iter()
                .copied()
                .filter(|record| {
                    max_created_at_unix
                        .map(|limit| record.created_at_unix <= limit)
                        .unwrap_or(true)
                })
                .collect::<Vec<_>>();
            let versions_for_snapshot =
                if max_created_at_unix.is_some() && !snapshot_matching_versions.is_empty() {
                    &snapshot_matching_versions
                } else {
                    &matching_versions
                };

            if let Some(created_at_unix) = versions_for_snapshot
                .iter()
                .map(|record| record.created_at_unix)
                .max()
            {
                modified.insert(key.clone(), created_at_unix);
            }
            let revision = if max_created_at_unix.is_none() {
                index
                    .preferred_head_version_id
                    .as_deref()
                    .and_then(|version_id| index.versions.get(version_id))
                    .filter(|record| record.manifest_hash == *manifest_hash)
            } else {
                versions_for_snapshot.iter().copied().max_by(|left, right| {
                    left.created_at_unix
                        .cmp(&right.created_at_unix)
                        .then_with(|| left.version_id.cmp(&right.version_id))
                })
            };
            if let Some(revision) = revision {
                revisions.insert(key.clone(), revision.version_id.clone());
            }
        }
        Ok((modified, revisions))
    }

    pub(crate) async fn lookup_media_cache(
        &self,
        manifest_hash: &str,
    ) -> Result<Option<MediaCacheLookup>> {
        let lookup_started_at = Instant::now();
        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(None);
        }

        let Some(manifest) = self.load_manifest_by_hash(manifest_hash).await? else {
            return Ok(None);
        };
        let content_fingerprint = content_fingerprint_from_manifest(&manifest);
        let metadata = current_media_cache_metadata(
            self.metadata_store
                .load_cached_media_metadata(&content_fingerprint)
                .await?,
        );
        let total_ms = lookup_started_at.elapsed().as_millis();
        if total_ms >= SLOW_MEDIA_CACHE_LOOKUP_LOG_THRESHOLD_MS {
            warn!(
                manifest_hash,
                content_fingerprint = %content_fingerprint,
                total_ms,
                metadata_present = metadata.is_some(),
                "slow media cache lookup"
            );
        }

        Ok(Some(MediaCacheLookup {
            content_fingerprint,
            metadata,
            gps_override: None,
        }))
    }

    pub(crate) async fn lookup_media_cache_many_by_content_fingerprint(
        &self,
        content_fingerprints: &[String],
    ) -> Result<HashMap<String, MediaCacheLookup>> {
        let unique_content_fingerprints = content_fingerprints
            .iter()
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        if unique_content_fingerprints.is_empty() {
            return Ok(HashMap::new());
        }

        let lookup_started_at = Instant::now();
        let metadata_by_content_fingerprint = self
            .metadata_store
            .load_cached_media_metadata_many(&unique_content_fingerprints)
            .await?;
        let total_ms = lookup_started_at.elapsed().as_millis();

        let mut lookups = HashMap::with_capacity(unique_content_fingerprints.len());
        let mut metadata_present = 0usize;
        for content_fingerprint in unique_content_fingerprints {
            let metadata = current_media_cache_metadata(
                metadata_by_content_fingerprint
                    .get(&content_fingerprint)
                    .cloned(),
            );
            if metadata.is_some() {
                metadata_present += 1;
            }
            lookups.insert(
                content_fingerprint.clone(),
                MediaCacheLookup {
                    content_fingerprint,
                    metadata,
                    gps_override: None,
                },
            );
        }

        if total_ms >= SLOW_MEDIA_CACHE_LOOKUP_LOG_THRESHOLD_MS {
            warn!(
                requested = lookups.len(),
                metadata_present,
                total_ms,
                "slow batched media cache lookup by content fingerprint"
            );
        }

        Ok(lookups)
    }
}

impl ClusterReplicasPersister {
    fn new(metadata_store: Arc<dyn MetadataStore>) -> Self {
        Self { metadata_store }
    }

    pub(crate) async fn persist_cluster_replica_views(
        &self,
        replicas: &HashMap<String, Vec<NodeId>>,
        available: &HashMap<String, Vec<NodeId>>,
    ) -> Result<()> {
        self.metadata_store
            .persist_cluster_replica_views(replicas, available)
            .await
    }
}

impl ClusterNodesPersister {
    fn new(metadata_store: Arc<dyn MetadataStore>) -> Self {
        Self { metadata_store }
    }

    pub(crate) async fn persist_cluster_nodes(&self, nodes: &[NodeDescriptor]) -> Result<()> {
        self.metadata_store.persist_cluster_nodes(nodes).await
    }
}

impl ReplicationSubjectInspector {
    fn new(
        current_state: CurrentState,
        storage_pool: StoragePool,
        metadata_store: Arc<dyn MetadataStore>,
    ) -> Self {
        Self {
            current_state,
            storage_pool,
            metadata_store,
        }
    }

    pub(crate) async fn list_replication_subjects(&self) -> Result<Vec<String>> {
        // Availability is a bounded, current-state hint. Durable manifest-hash
        // recovery covers retained history by querying online peers directly;
        // advertising every historical reference would make this peer payload
        // and its persisted cluster view grow with history depth.
        let mut candidates = BTreeMap::new();
        for (key, manifest_hash) in &self.current_state.objects {
            candidates.insert(key.clone(), manifest_hash.clone());
        }

        let mut indexed_object_ids = HashSet::new();
        for (path, object_id) in &self.current_state.object_ids {
            if let Some(index) = self
                .metadata_store
                .load_version_index_by_object_id(object_id)
                .await?
            {
                indexed_object_ids.insert(object_id.clone());
                for head_version_id in &index.head_version_ids {
                    let Some(record) = index.versions.get(head_version_id) else {
                        continue;
                    };
                    candidates.insert(
                        format!("{path}@{head_version_id}"),
                        record.manifest_hash.clone(),
                    );
                }
            }
        }

        let history =
            StoreHistoryInspector::new(self.storage_pool.clone(), self.metadata_store.clone());
        for index in self.metadata_store.load_all_version_indexes().await? {
            if indexed_object_ids.contains(&index.object_id) {
                continue;
            }
            for head_version_id in &index.head_version_ids {
                let Some(record) = index.versions.get(head_version_id) else {
                    continue;
                };
                let Some(key) = history
                    .resolve_key_for_version_record(&index, record)
                    .await?
                else {
                    continue;
                };
                candidates.insert(
                    format!("{key}@{head_version_id}"),
                    record.manifest_hash.clone(),
                );
            }
        }

        let hashes = candidates
            .values()
            .filter(|hash| hash.as_str() != TOMBSTONE_MANIFEST_HASH)
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let mut subjects = BTreeSet::new();
        let owned = self
            .metadata_store
            .filter_locally_owned_manifests(&hashes)
            .await?;
        let pending = self
            .metadata_store
            .content_repair_task_hashes()
            .await?
            .into_iter()
            .collect::<HashSet<_>>();
        let mut availability_by_hash = HashMap::new();
        for hash in hashes {
            if pending.contains(&hash) {
                availability_by_hash.insert(hash, false);
                continue;
            }
            let available = if owned.contains(&hash) {
                match content_recovery::manifest_is_fully_local(&self.storage_pool, &hash).await {
                    Ok(available) => available,
                    Err(error) => {
                        // Availability is a per-manifest claim. One obstructed
                        // path must neither abort the other claims nor make the
                        // caller fall back to a fail-open current-key view.
                        warn!(
                            manifest_hash = %hash,
                            error = %error,
                            "unreadable manifest is not locally available"
                        );
                        false
                    }
                }
            } else {
                false
            };
            availability_by_hash.insert(hash, available);
        }
        for (subject, hash) in candidates {
            if hash == TOMBSTONE_MANIFEST_HASH
                || availability_by_hash.get(&hash).copied().unwrap_or(false)
            {
                subjects.insert(subject);
            }
        }
        Ok(subjects.into_iter().collect())
    }
}

impl PersistentStore {
    #[allow(dead_code)]
    pub async fn init_with_sqlite_metadata(root_dir: impl Into<PathBuf>) -> Result<Self> {
        Self::init_with_metadata_backend(root_dir, MetadataBackendKind::Sqlite).await
    }

    #[allow(dead_code)]
    #[cfg(feature = "turso-metadata")]
    pub async fn init_with_turso_metadata(root_dir: impl Into<PathBuf>) -> Result<Self> {
        Self::init_with_metadata_backend(root_dir, MetadataBackendKind::Turso).await
    }

    pub async fn init_with_metadata_backend(
        root_dir: impl Into<PathBuf>,
        backend: MetadataBackendKind,
    ) -> Result<Self> {
        Self::init_with_metadata_backend_for_node(root_dir, backend, None).await
    }

    pub async fn init_with_metadata_backend_for_node(
        root_dir: impl Into<PathBuf>,
        backend: MetadataBackendKind,
        node_id: Option<NodeId>,
    ) -> Result<Self> {
        let root_dir = root_dir.into();
        let state_dir = root_dir.join("state");
        let media_cache_dir = state_dir.join("media_cache");
        let media_thumbnails_dir = media_cache_dir.join("thumbnails");

        fs::create_dir_all(&state_dir).await?;
        fs::create_dir_all(&media_thumbnails_dir).await?;
        let storage_pool = StoragePool::load(&root_dir, node_id).await?;

        let (metadata_db_path, metadata_store): (PathBuf, Arc<dyn MetadataStore>) = match backend {
            MetadataBackendKind::Sqlite => (
                state_dir.join("metadata.sqlite"),
                Arc::new(SqliteMetadataStore::open(&state_dir.join("metadata.sqlite")).await?),
            ),
            #[cfg(feature = "turso-metadata")]
            MetadataBackendKind::Turso => {
                let turso_path = state_dir.join("metadata.turso.db");
                (
                    turso_path.clone(),
                    Arc::new(TursoMetadataStore::open(&turso_path).await?),
                )
            }
        };
        let storage_locations = metadata_store.load_storage_locations().await?;
        storage_pool.load_locations(storage_locations.iter().cloned());
        recover_pending_storage_locations(
            &storage_pool,
            metadata_store.as_ref(),
            &storage_locations,
        )
        .await?;
        let current_objects_cache =
            std::sync::Mutex::new(RangeChunkCache::new(current_objects_cache_capacity()));
        let snapshot_batch = metadata_store.load_snapshot_batch_state().await?;
        let storage_stats_lock = Arc::new(AsyncMutex::new(()));
        let content_gc_gate = Arc::new(tokio::sync::RwLock::new(()));
        let media_cache_build_config = MediaCacheBuildConfig::default();
        let media_cache_build_permits = Arc::new(Semaphore::new(
            media_cache_build_config.total_permits as usize,
        ));
        let chunk_ingestor = ChunkIngestor::new(
            storage_pool.clone(),
            metadata_store.clone(),
            storage_stats_lock.clone(),
        );

        let store = Self {
            content_gc_gate,
            root_dir,
            storage_pool,
            metadata_backend_kind: backend,
            metadata_db_path,
            media_thumbnails_dir,
            media_cache_build_permits,
            media_cache_build_config,
            current_objects_cache,
            gc_manifest_load_batch_size: GC_MANIFEST_LOAD_BATCH_SIZE,
            snapshot_batch,
            metadata_store,
            storage_stats_lock,
            chunk_ingestor,
            media_tools: MediaToolPaths::default(),
            #[cfg(test)]
            data_scrub_run_test_hook: None,
            #[cfg(test)]
            cleanup_unreferenced_test_hook: None,
        };
        let object_id_migration_started = Instant::now();
        let object_id_migration_needed =
            match store.metadata_store.object_id_backfill_needed().await {
                Ok(needed) => needed,
                Err(error) => {
                    warn!(
                        error = %error,
                        elapsed_ms = object_id_migration_started.elapsed().as_millis(),
                        "failed to check whether legacy object ID migration is needed"
                    );
                    return Err(error);
                }
            };
        if object_id_migration_needed {
            info!("starting legacy object ID migration");
            let object_id_migration_lock =
                match acquire_object_id_migration_lock(&store.metadata_db_path).await {
                    Ok(lock) => lock,
                    Err(error) => {
                        warn!(
                            error = %error,
                            elapsed_ms = object_id_migration_started.elapsed().as_millis(),
                            "failed to acquire legacy object ID migration lock"
                        );
                        return Err(error);
                    }
                };
            info!(
                elapsed_ms = object_id_migration_started.elapsed().as_millis(),
                "acquired legacy object ID migration lock"
            );
            if let Err(error) = store.migrate_legacy_object_ids().await {
                warn!(
                    error = %error,
                    elapsed_ms = object_id_migration_started.elapsed().as_millis(),
                    "legacy object ID migration failed; refusing to start with inconsistent identity metadata"
                );
                return Err(error);
            }
            info!(
                elapsed_ms = object_id_migration_started.elapsed().as_millis(),
                "completed legacy object ID migration"
            );
            drop(object_id_migration_lock);
        }
        store
            .backfill_gallery_metadata_from_current_sidecars()
            .await?;
        Ok(store)
    }

    /// Backfills the live namespace written before object identity became mandatory.
    ///
    /// This is a one-time foreground migration. If the live namespace already has one non-empty
    /// identity per current object, it records completion without reading historical version
    /// indexes. Otherwise it scans legacy version indexes before serving requests, so every current
    /// object has a durable identity from the first post-upgrade request. The writes are idempotent;
    /// a restart before the completion marker is recorded repeats the scan safely.
    /// Historical snapshots are normalized when they are read or rewritten instead of
    /// making startup walk every retained snapshot.
    async fn migrate_legacy_object_ids(&self) -> Result<()> {
        if !self.metadata_store.object_id_backfill_needed().await? {
            return Ok(());
        }

        let current_state = self.metadata_store.load_current_state().await?;
        if current_state_has_unique_object_id_bindings(&current_state) {
            return self.metadata_store.mark_object_id_backfill_complete().await;
        }
        let mut current_objects = current_state.objects.iter().collect::<Vec<_>>();
        current_objects.sort_by_key(|(path, _)| *path);
        let current_object_count = current_objects.len();
        info!(
            current_object_count,
            "resolving legacy object ID bindings for current namespace"
        );
        let legacy_candidates = self
            .legacy_object_id_candidates_for_current_state(&current_state)
            .await?;
        let mut assignments = HashMap::with_capacity(current_objects.len());
        let mut claimed_object_ids = HashSet::with_capacity(current_objects.len());
        let mut fallback_object_id_assignment_count = 0;

        let mut paths_by_existing_object_id = BTreeMap::<String, Vec<String>>::new();
        for (path, _) in &current_objects {
            let Some(object_id) = current_state
                .object_ids
                .get(*path)
                .filter(|object_id| !object_id.trim().is_empty())
            else {
                continue;
            };
            paths_by_existing_object_id
                .entry(object_id.clone())
                .or_default()
                .push((**path).clone());
        }

        for (object_id, mut paths) in paths_by_existing_object_id {
            paths.sort();
            let preferred_path = if paths.len() > 1 {
                self.load_version_index_by_object_id(&object_id)
                    .await?
                    .and_then(|index| {
                        index
                            .preferred_head_version_id
                            .as_ref()
                            .and_then(|version_id| index.versions.get(version_id))
                            .and_then(|record| record.logical_path.clone())
                    })
                    .filter(|path| paths.binary_search(path).is_ok())
            } else {
                None
            };
            let path = preferred_path.unwrap_or_else(|| paths[0].clone());
            claimed_object_ids.insert(object_id.clone());
            assignments.insert(
                path,
                ObjectIdMigrationAssignment {
                    object_id,
                    needs_version_backfill: false,
                },
            );
        }

        let mut candidates = legacy_candidates.into_iter().collect::<Vec<_>>();
        candidates.sort_by(|(left_path, left), (right_path, right)| {
            right
                .priority
                .cmp(&left.priority)
                .then_with(|| right.created_at_unix.cmp(&left.created_at_unix))
                .then_with(|| left_path.cmp(right_path))
        });
        for (path, candidate) in candidates {
            if assignments.contains_key(&path)
                || !claimed_object_ids.insert(candidate.object_id.clone())
            {
                continue;
            }
            assignments.insert(
                path,
                ObjectIdMigrationAssignment {
                    object_id: candidate.object_id,
                    needs_version_backfill: true,
                },
            );
        }

        for (current_object_index, (path, manifest_hash)) in current_objects.into_iter().enumerate()
        {
            let assignment = match assignments.remove(path) {
                Some(assignment) => assignment,
                None => {
                    fallback_object_id_assignment_count += 1;
                    let object_id = generate_unclaimed_object_id(&mut claimed_object_ids);
                    warn!(
                        path,
                        manifest_hash,
                        object_id,
                        "legacy object ID migration could not recover prior history; assigning a new object ID"
                    );
                    ObjectIdMigrationAssignment {
                        object_id,
                        needs_version_backfill: true,
                    }
                }
            };

            let existing_index = if assignment.needs_version_backfill {
                None
            } else {
                self.load_version_index_by_object_id(&assignment.object_id)
                    .await?
            };
            let needs_version_backfill = assignment.needs_version_backfill
                || existing_index.is_none()
                || existing_index.is_some_and(|index| index.identity_was_normalized);
            if needs_version_backfill {
                self.ensure_migrated_object_version(
                    &assignment.object_id,
                    path,
                    manifest_hash,
                    unix_ts(),
                )
                .await?;
            }

            if current_state.object_ids.get(path) != Some(&assignment.object_id) {
                self.upsert_current_object(
                    path,
                    CurrentObjectEntry {
                        manifest_hash: manifest_hash.clone(),
                        object_id: assignment.object_id,
                    },
                )
                .await?;
            }

            let current_object_count_processed = current_object_index + 1;
            if current_object_count_processed % OBJECT_ID_MIGRATION_PROGRESS_LOG_INTERVAL == 0
                || current_object_count_processed == current_object_count
            {
                info!(
                    current_object_count,
                    current_object_count_processed, "legacy object ID migration progress"
                );
            }
        }

        info!(
            current_object_count,
            fallback_object_id_assignment_count,
            "completed legacy current-object identity migration"
        );
        self.metadata_store.mark_object_id_backfill_complete().await
    }

    async fn repair_normalized_version_index_identity(
        &self,
        index: &mut FileVersionIndex,
    ) -> Result<()> {
        if !index.identity_was_normalized {
            return Ok(());
        }

        let persisted_object_id = index.persisted_object_id.clone();
        if persisted_object_id != index.object_id
            && self.has_version_index(&index.object_id).await?
        {
            let replacement_object_id = generate_object_id();
            index.object_id = replacement_object_id.clone();
            for record in index.versions.values_mut() {
                record.object_id = replacement_object_id.clone();
            }
        }

        self.persist_version_index_by_object_id(&index.object_id, index)
            .await?;
        if persisted_object_id != index.object_id {
            self.delete_version_index_by_object_id(&persisted_object_id)
                .await?;
        }
        index.persisted_object_id = index.object_id.clone();
        index.identity_was_normalized = false;
        Ok(())
    }

    async fn legacy_object_id_candidates_for_current_state(
        &self,
        current_state: &CurrentState,
    ) -> Result<HashMap<String, LegacyObjectIdCandidate>> {
        let unresolved_bindings = current_state
            .objects
            .iter()
            .filter(|(path, _)| {
                current_state
                    .object_ids
                    .get(*path)
                    .is_none_or(|object_id| object_id.trim().is_empty())
            })
            .map(|(path, manifest_hash)| (path.clone(), manifest_hash.clone()))
            .collect::<HashSet<_>>();
        if unresolved_bindings.is_empty() {
            return Ok(HashMap::new());
        }

        let unresolved_manifest_hashes = unresolved_bindings
            .iter()
            .map(|(_, manifest_hash)| manifest_hash.clone())
            .collect::<HashSet<_>>();
        let mut candidates_by_binding = HashMap::new();
        let mut manifest_paths = HashMap::<String, Option<String>>::new();
        let mut after_object_id = None;
        let scan_started = Instant::now();
        let mut scanned_version_index_count = 0;

        loop {
            let indexes = self
                .metadata_store
                .load_version_indexes_after(
                    after_object_id.as_deref(),
                    OBJECT_ID_MIGRATION_VERSION_INDEX_BATCH_SIZE,
                )
                .await?;
            let Some(last_object_id) = indexes
                .last()
                .map(|index| index.persisted_object_id.clone())
            else {
                break;
            };
            scanned_version_index_count += indexes.len();
            if scanned_version_index_count % OBJECT_ID_MIGRATION_PROGRESS_LOG_INTERVAL
                < indexes.len()
            {
                info!(
                    elapsed_ms = scan_started.elapsed().as_millis(),
                    scanned_version_index_count,
                    "scanning legacy version indexes for object ID migration"
                );
            }

            for mut index in indexes {
                self.repair_normalized_version_index_identity(&mut index)
                    .await?;
                let preferred_head_is_tombstone = index
                    .preferred_head_version_id
                    .as_deref()
                    .and_then(|version_id| index.versions.get(version_id))
                    .is_some_and(|record| record.manifest_hash == TOMBSTONE_MANIFEST_HASH);
                if preferred_head_is_tombstone {
                    // A deleted lineage cannot establish the identity of a live current
                    // object. Its earlier records can share a manifest with a later
                    // recreate, but preserving that ID would make the tombstone win
                    // the preferred-head lookup after migration.
                    continue;
                }
                for record in index.versions.values() {
                    if record.manifest_hash == TOMBSTONE_MANIFEST_HASH {
                        continue;
                    }
                    let is_preferred_head = index.preferred_head_version_id.as_deref()
                        == Some(record.version_id.as_str());
                    let direct_priority = if is_preferred_head { 4 } else { 3 };
                    let direct_match = record.logical_path.as_ref().is_some_and(|path| {
                        unresolved_bindings.contains(&(path.clone(), record.manifest_hash.clone()))
                    });
                    if direct_match && let Some(path) = record.logical_path.as_ref() {
                        update_legacy_object_id_candidate(
                            &mut candidates_by_binding,
                            path,
                            &record.manifest_hash,
                            &index.object_id,
                            direct_priority,
                            record.created_at_unix,
                        );
                    }

                    if direct_match || !unresolved_manifest_hashes.contains(&record.manifest_hash) {
                        continue;
                    }
                    let manifest_path = match manifest_paths.get(&record.manifest_hash) {
                        Some(path) => path.clone(),
                        None => {
                            let path = match self.load_manifest_by_hash(&record.manifest_hash).await
                            {
                                Ok(manifest) => manifest.map(|manifest| manifest.key),
                                Err(err) => {
                                    warn!(
                                        manifest_hash = %record.manifest_hash,
                                        object_id = %index.object_id,
                                        version_id = %record.version_id,
                                        error = %err,
                                        "manifest unreadable while resolving legacy object identity; skipping fallback"
                                    );
                                    None
                                }
                            };
                            manifest_paths.insert(record.manifest_hash.clone(), path.clone());
                            path
                        }
                    };
                    let Some(path) = manifest_path else {
                        continue;
                    };
                    if unresolved_bindings.contains(&(path.clone(), record.manifest_hash.clone())) {
                        update_legacy_object_id_candidate(
                            &mut candidates_by_binding,
                            &path,
                            &record.manifest_hash,
                            &index.object_id,
                            if is_preferred_head { 2 } else { 1 },
                            record.created_at_unix,
                        );
                    }
                }
            }
            after_object_id = Some(last_object_id);
        }

        info!(
            elapsed_ms = scan_started.elapsed().as_millis(),
            scanned_version_index_count,
            "completed legacy version-index scan for object ID migration"
        );

        Ok(candidates_by_binding
            .into_iter()
            .map(|((path, _), candidate)| (path, candidate))
            .collect())
    }

    async fn ensure_migrated_object_version(
        &self,
        object_id: &str,
        path: &str,
        manifest_hash: &str,
        created_at_unix: u64,
    ) -> Result<()> {
        let mut index = self
            .load_version_index_by_object_id(object_id)
            .await?
            .unwrap_or_else(|| empty_version_index(object_id));
        let preferred_head_matches_current_manifest = index
            .preferred_head_version_id
            .as_deref()
            .and_then(|version_id| index.versions.get(version_id))
            .is_some_and(|record| record.manifest_hash == manifest_hash);
        if preferred_head_matches_current_manifest {
            // Loading an older payload normalizes omitted identity fields. Persist the
            // normalized index while it is already part of the bounded current-object
            // migration, so restart safety does not depend on a later write.
            return self
                .persist_version_index_by_object_id(object_id, &index)
                .await;
        }

        let version_id = format!("migration-{}", Uuid::now_v7());
        let parent_version_ids = index
            .preferred_head_version_id
            .clone()
            .into_iter()
            .collect();
        index.versions.insert(
            version_id.clone(),
            FileVersionRecord {
                version_id,
                object_id: object_id.to_string(),
                manifest_hash: manifest_hash.to_string(),
                logical_path: Some(path.to_string()),
                parent_version_ids,
                state: VersionConsistencyState::Confirmed,
                created_at_unix,
                copied_from_object_id: None,
                copied_from_version_id: None,
                copied_from_path: None,
            },
        );
        index.head_version_ids = recompute_head_version_ids(&index);
        index.preferred_head_version_id = choose_preferred_head(&index);
        self.persist_version_index_by_object_id(object_id, &index)
            .await
    }

    /// Replays existing XMP sidecars into gallery projections once per metadata
    /// database. New uploads are handled by the normal ingest hooks; separate
    /// completion markers let a newly introduced projection backfill existing
    /// sidecars even when an older projection was already migrated.
    async fn backfill_gallery_metadata_from_current_sidecars(&self) -> Result<()> {
        let labels_needed = self
            .metadata_store
            .gallery_sidecar_labels_backfill_needed()
            .await?;
        let gps_needed = self
            .metadata_store
            .gallery_sidecar_gps_backfill_needed()
            .await?;
        if !labels_needed && !gps_needed {
            return Ok(());
        }

        let current = self.metadata_store.load_current_state().await?;
        for (sidecar_key, sidecar_manifest_hash) in &current.objects {
            let Some(media_key) = media_key_for_sidecar(sidecar_key) else {
                continue;
            };
            if gallery_media_type_for_path(&media_key).is_none()
                || !current.objects.contains_key(&media_key)
            {
                continue;
            }
            self.apply_sidecar_metadata(&media_key, sidecar_manifest_hash)
                .await?;
        }

        if labels_needed {
            self.metadata_store
                .mark_gallery_sidecar_labels_backfill_complete()
                .await?;
        }
        if gps_needed {
            self.metadata_store
                .mark_gallery_sidecar_gps_backfill_complete()
                .await?;
        }
        Ok(())
    }

    pub(crate) fn chunk_ingestor(&self) -> ChunkIngestor {
        self.chunk_ingestor.clone()
    }

    pub fn storage_pool_config(&self) -> StoragePoolConfig {
        self.storage_pool.config()
    }

    pub fn storage_pool_config_path(&self) -> String {
        self.storage_pool.config_path().display().to_string()
    }

    pub async fn validate_storage_pool_config(&self, config: &StoragePoolConfig) -> Result<()> {
        validate_storage_pool_config(config).await
    }

    pub async fn save_storage_pool_config(&self, config: &StoragePoolConfig) -> Result<()> {
        self.validate_storage_pool_config(config).await?;
        let payload = serde_json::to_vec_pretty(config)
            .context("failed serializing storage pool configuration")?;
        write_atomic(self.storage_pool.config_path(), &payload).await
    }

    pub fn storage_pool_capacity(&self) -> Result<(u64, u64)> {
        self.storage_pool.aggregate_capacity()
    }

    pub async fn storage_pool_paths(&self) -> Vec<StoragePathStats> {
        self.storage_pool.stats().await
    }

    pub async fn rebalance_storage_pool(&self) -> Result<StoragePoolRebalanceReport> {
        let draining_paths = self
            .storage_pool
            .path_stats_roots()
            .filter(|path| {
                path.available && matches!(path.config.state, StoragePathState::Draining)
            })
            .map(|path| (path.chunks_dir.clone(), path.manifests_dir.clone()))
            .collect::<Vec<_>>();
        let mut report = StoragePoolRebalanceReport {
            moved_chunks: 0,
            moved_manifests: 0,
            skipped_invalid_entries: 0,
        };

        for (chunks_dir, manifests_dir) in draining_paths {
            for chunk_path in collect_storage_content_files(&chunks_dir).await? {
                let Some(hash) = chunk_path.file_name().and_then(|name| name.to_str()) else {
                    report.skipped_invalid_entries += 1;
                    continue;
                };
                if chunk_path_for_hash(Path::new("chunks"), hash).is_err() {
                    report.skipped_invalid_entries += 1;
                    continue;
                }
                if relocate_storage_content(
                    &self.storage_pool,
                    self.metadata_store.as_ref(),
                    StorageContentKind::Chunk,
                    hash,
                    &chunk_path,
                )
                .await?
                {
                    report.moved_chunks += 1;
                }
            }
            for manifest_path in collect_storage_content_files(&manifests_dir).await? {
                if manifest_path
                    .extension()
                    .and_then(|extension| extension.to_str())
                    != Some("json")
                {
                    report.skipped_invalid_entries += 1;
                    continue;
                }
                let Some(hash) = manifest_path.file_stem().and_then(|name| name.to_str()) else {
                    report.skipped_invalid_entries += 1;
                    continue;
                };
                if !manifest_hash_looks_safe_filename(hash) {
                    report.skipped_invalid_entries += 1;
                    continue;
                }
                if relocate_storage_content(
                    &self.storage_pool,
                    self.metadata_store.as_ref(),
                    StorageContentKind::Manifest,
                    hash,
                    &manifest_path,
                )
                .await?
                {
                    report.moved_manifests += 1;
                }
            }
        }

        if report.moved_chunks > 0 {
            self.reconcile_chunk_store_bytes_state().await?;
        }
        Ok(report)
    }

    pub(crate) fn media_cache_worker(&self) -> MediaCacheWorker {
        MediaCacheWorker::new(
            self.storage_pool.clone(),
            self.media_thumbnails_dir.clone(),
            self.media_cache_build_permits.clone(),
            self.media_cache_build_config.clone(),
            self.metadata_store.clone(),
            self.media_tools.clone(),
        )
    }

    pub(crate) fn host_dependency_report(&self) -> HostDependencyReport {
        self.media_tools.host_dependency_report()
    }

    pub(crate) fn mount_protection_paths(&self) -> (PathBuf, Vec<StoragePathConfig>) {
        (self.root_dir.clone(), self.storage_pool.config().paths)
    }

    #[cfg(all(test, unix))]
    pub fn set_media_tool_paths_for_test(
        &mut self,
        ffprobe: impl Into<PathBuf>,
        ffmpeg: impl Into<PathBuf>,
    ) {
        self.media_tools = MediaToolPaths {
            ffprobe: ffprobe.into(),
            ffmpeg: ffmpeg.into(),
        };
    }

    #[cfg(test)]
    pub fn set_data_scrub_run_test_hook(&mut self, hook: Option<DataScrubRunTestHook>) {
        self.data_scrub_run_test_hook = hook;
    }

    #[cfg(test)]
    pub fn set_cleanup_unreferenced_test_hook(
        &mut self,
        hook: Option<CleanupUnreferencedTestHook>,
    ) {
        self.cleanup_unreferenced_test_hook = hook;
    }

    #[cfg(test)]
    pub fn set_current_objects_cache_capacity_for_test(&mut self, capacity: usize) {
        self.current_objects_cache = std::sync::Mutex::new(RangeChunkCache::new(capacity));
    }

    #[cfg(test)]
    pub fn set_media_cache_image_limits_for_test(
        &mut self,
        max_dimension: u32,
        max_pixels: u64,
        max_decode_bytes: u64,
    ) {
        self.media_cache_build_config = self
            .media_cache_build_config
            .clone()
            .with_image_limits_for_test(MediaCacheImageLimits {
                max_dimension,
                max_pixels,
                max_decode_bytes,
            });
    }

    #[cfg(test)]
    pub fn set_gc_manifest_load_batch_size_for_test(&mut self, batch_size: usize) {
        self.gc_manifest_load_batch_size = batch_size;
    }

    pub(crate) async fn store_index_inspector(&self) -> Result<StoreIndexInspector> {
        Ok(StoreIndexInspector::new(
            self.metadata_store.load_current_state().await?,
            self.storage_pool.clone(),
            self.metadata_store.clone(),
        ))
    }

    pub(crate) fn store_history_inspector(&self) -> StoreHistoryInspector {
        StoreHistoryInspector::new(self.storage_pool.clone(), self.metadata_store.clone())
    }

    pub(crate) async fn query_gallery_index(
        &self,
        query: &GalleryIndexQuery,
    ) -> Result<Option<GalleryIndexPage>> {
        self.metadata_store.query_gallery_index(query).await
    }

    pub(crate) async fn query_gallery_map_clusters(
        &self,
        query: &GalleryMapClusterQuery,
    ) -> Result<Option<GalleryMapClusterPage>> {
        self.metadata_store.query_gallery_map_clusters(query).await
    }

    pub(crate) async fn query_gallery_map_cluster_entries(
        &self,
        query: &GalleryMapClusterEntriesQuery,
    ) -> Result<Option<GalleryIndexPage>> {
        self.metadata_store
            .query_gallery_map_cluster_entries(query)
            .await
    }

    /// Replaces the user labels the gallery projection holds for `key`.
    ///
    /// The sidecar ingest calls this after resolving the labels of a media key
    /// from its XMP sidecar; the projection itself never parses sidecar files.
    pub(crate) async fn set_gallery_object_labels(
        &self,
        key: &str,
        labels: &[String],
    ) -> Result<()> {
        self.metadata_store
            .set_gallery_object_labels(key, labels)
            .await
    }

    /// Replaces the path-scoped XMP GPS overlay for `key` in the gallery
    /// projection. This deliberately does not mutate the content-addressed
    /// media cache because XMP sidecars belong to one logical path.
    pub(crate) async fn set_gallery_object_sidecar_gps(
        &self,
        key: &str,
        location: Option<XmpGeoLocation>,
    ) -> Result<()> {
        self.metadata_store
            .set_gallery_object_sidecar_gps(key, location)
            .await
    }

    pub(crate) async fn gallery_object_labels_by_key(
        &self,
        keys: &[String],
    ) -> Result<HashMap<String, Vec<String>>> {
        self.metadata_store.gallery_object_labels_by_key(keys).await
    }

    /// Loads the current effective GPS projection for generic current-store
    /// listings. Callers must not use this for snapshots or historic versions:
    /// an XMP sidecar is mutable path metadata, not snapshot metadata.
    pub(crate) async fn gallery_object_gps_by_key(
        &self,
        keys: &[String],
    ) -> Result<HashMap<String, MediaGpsCoordinates>> {
        self.metadata_store.gallery_object_gps_by_key(keys).await
    }

    pub(crate) async fn query_gallery_delta(
        &self,
        history_id: &str,
        since_revision: u64,
        limit: usize,
        scope: &GalleryDeltaScope,
    ) -> Result<Option<std::result::Result<GalleryDeltaPage, GalleryDeltaCursorError>>> {
        self.metadata_store
            .query_gallery_delta(history_id, since_revision, limit, scope)
            .await
    }

    pub(crate) fn storage_stats_collector(&self) -> StorageStatsCollector {
        StorageStatsCollector::new(
            self.root_dir.clone(),
            self.storage_pool.clone(),
            self.metadata_db_path.clone(),
            self.media_thumbnails_dir.clone(),
            self.metadata_store.clone(),
            self.storage_stats_lock.clone(),
        )
    }

    pub(crate) fn metadata_db_distribution_loader(&self) -> MetadataDbDistributionLoader {
        MetadataDbDistributionLoader {
            metadata_backend_kind: self.metadata_backend_kind,
            metadata_store: self.metadata_store.clone(),
        }
    }

    #[cfg(test)]
    pub(crate) async fn load_metadata_db_logical_distribution(
        &self,
    ) -> Result<MetadataDbLogicalDistribution> {
        self.metadata_db_distribution_loader()
            .load_with_progress(None)
            .await
    }

    pub(crate) async fn data_scrubber(&self) -> Result<DataScrubber> {
        let scrubber = DataScrubber::new(
            self.metadata_store.load_current_state().await?,
            self.storage_pool.clone(),
            self.metadata_store.clone(),
        );
        #[cfg(test)]
        let scrubber = scrubber.with_run_test_hook(self.data_scrub_run_test_hook.clone());
        Ok(scrubber)
    }

    pub(crate) fn cluster_replicas_persister(&self) -> ClusterReplicasPersister {
        ClusterReplicasPersister::new(self.metadata_store.clone())
    }

    pub(crate) fn cluster_nodes_persister(&self) -> ClusterNodesPersister {
        ClusterNodesPersister::new(self.metadata_store.clone())
    }

    pub(crate) async fn replication_subject_inspector(
        &self,
    ) -> Result<ReplicationSubjectInspector> {
        Ok(ReplicationSubjectInspector::new(
            self.metadata_store.load_current_state().await?,
            self.storage_pool.clone(),
            self.metadata_store.clone(),
        ))
    }

    pub async fn load_repair_attempts(&self) -> Result<HashMap<String, RepairAttemptRecord>> {
        self.metadata_store.load_repair_attempts().await
    }

    pub async fn persist_repair_attempts(
        &self,
        attempts: &HashMap<String, RepairAttemptRecord>,
    ) -> Result<()> {
        self.metadata_store.persist_repair_attempts(attempts).await
    }

    pub async fn list_repair_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<RepairRunRecord>> {
        self.metadata_store
            .list_repair_run_history(limit, finished_since_unix)
            .await
    }

    pub async fn persist_repair_run_record(&self, record: &RepairRunRecord) -> Result<()> {
        self.metadata_store.persist_repair_run_record(record).await
    }

    pub async fn prune_repair_run_history_before(&self, finished_before_unix: u64) -> Result<()> {
        self.metadata_store
            .prune_repair_run_history_before(finished_before_unix)
            .await
    }

    pub async fn list_manual_repair_action_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<ManualRepairActionRunRecord>> {
        self.metadata_store
            .list_manual_repair_action_run_history(limit, finished_since_unix)
            .await
    }

    pub async fn persist_manual_repair_action_run_record(
        &self,
        record: &ManualRepairActionRunRecord,
    ) -> Result<()> {
        self.metadata_store
            .persist_manual_repair_action_run_record(record)
            .await
    }

    pub async fn prune_manual_repair_action_run_history_before(
        &self,
        finished_before_unix: u64,
    ) -> Result<()> {
        self.metadata_store
            .prune_manual_repair_action_run_history_before(finished_before_unix)
            .await
    }

    pub(crate) async fn list_operation_runs(
        &self,
        operation_id: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<OperationRun>> {
        self.metadata_store
            .list_operation_runs(operation_id, limit)
            .await
    }

    pub(crate) async fn load_operation_run(&self, run_id: &str) -> Result<Option<OperationRun>> {
        self.metadata_store.load_operation_run(run_id).await
    }

    pub(crate) async fn persist_operation_run(&self, run: &OperationRun) -> Result<()> {
        self.metadata_store.persist_operation_run(run).await
    }

    pub(crate) async fn prune_operation_run_history_before(
        &self,
        finished_before_unix: u64,
    ) -> Result<()> {
        self.metadata_store
            .prune_operation_run_history_before(finished_before_unix)
            .await
    }

    pub(crate) async fn interrupt_unfinished_operation_runs(
        &self,
        finished_at_unix: u64,
        termination_reason: &str,
    ) -> Result<usize> {
        self.metadata_store
            .interrupt_unfinished_operation_runs(finished_at_unix, termination_reason)
            .await
    }

    pub(crate) async fn list_operation_result_chunks(
        &self,
        run_id: &str,
        limit: Option<usize>,
        offset: usize,
    ) -> Result<Vec<OperationResultChunk>> {
        self.metadata_store
            .list_operation_result_chunks(run_id, limit, offset)
            .await
    }

    pub(crate) async fn persist_operation_result_chunk(
        &self,
        chunk: &OperationResultChunk,
    ) -> Result<()> {
        self.metadata_store
            .persist_operation_result_chunk(chunk)
            .await
    }

    pub async fn list_data_scrub_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<DataScrubRunRecord>> {
        self.metadata_store
            .list_data_scrub_run_history(limit, finished_since_unix)
            .await
    }

    pub async fn list_data_change_events(
        &self,
        query: &DataChangeEventQuery,
    ) -> Result<Vec<DataChangeEvent>> {
        self.metadata_store.list_data_change_events(query).await
    }

    pub async fn persist_data_scrub_run_record(&self, record: &DataScrubRunRecord) -> Result<()> {
        self.metadata_store
            .persist_data_scrub_run_record(record)
            .await
    }

    pub async fn prune_data_scrub_run_history_before(
        &self,
        finished_before_unix: u64,
    ) -> Result<()> {
        self.metadata_store
            .prune_data_scrub_run_history_before(finished_before_unix)
            .await
    }

    #[cfg(test)]
    pub async fn run_data_scrub(&self) -> Result<DataScrubReport> {
        self.data_scrubber().await?.run().await
    }

    #[cfg(test)]
    pub async fn load_cluster_replicas(&self) -> Result<HashMap<String, Vec<NodeId>>> {
        Ok(self
            .metadata_store
            .load_cluster_replica_views()
            .await?
            .replicas)
    }

    pub(crate) async fn load_cluster_replica_views(&self) -> Result<ClusterReplicaViews> {
        self.metadata_store.load_cluster_replica_views().await
    }

    pub(crate) fn membership_persister(&self) -> MembershipPersister {
        MembershipPersister {
            metadata_store: self.metadata_store.clone(),
        }
    }

    pub(crate) async fn load_membership_records(&self) -> Result<Vec<MembershipRecord>> {
        self.metadata_store.load_membership_records().await
    }

    #[cfg(test)]
    pub(crate) async fn persist_membership_records(
        &self,
        records: &[MembershipRecord],
    ) -> Result<()> {
        self.metadata_store
            .persist_membership_records(records)
            .await
    }

    pub async fn load_cluster_nodes(&self) -> Result<Vec<NodeDescriptor>> {
        self.metadata_store.load_cluster_nodes().await
    }

    #[cfg(test)]
    pub async fn persist_cluster_nodes(&self, nodes: &[NodeDescriptor]) -> Result<()> {
        self.metadata_store.persist_cluster_nodes(nodes).await
    }

    #[cfg(test)]
    pub async fn persist_cluster_replicas(
        &self,
        replicas: &HashMap<String, Vec<NodeId>>,
    ) -> Result<()> {
        self.metadata_store
            .persist_cluster_replica_views(replicas, &HashMap::new())
            .await
    }

    #[cfg(test)]
    pub async fn persist_cluster_replica_views(
        &self,
        replicas: &HashMap<String, Vec<NodeId>>,
        available: &HashMap<String, Vec<NodeId>>,
    ) -> Result<()> {
        self.metadata_store
            .persist_cluster_replica_views(replicas, available)
            .await
    }

    pub async fn load_client_credential_state(&self) -> Result<ClientCredentialState> {
        self.metadata_store.load_client_credential_state().await
    }

    pub async fn persist_client_credential_state(
        &self,
        state: &ClientCredentialState,
    ) -> Result<()> {
        self.metadata_store
            .persist_client_credential_state(state)
            .await
    }

    pub async fn load_s3_control_plane_state(&self) -> Result<S3ControlPlaneState> {
        self.metadata_store.load_s3_control_plane_state().await
    }

    pub async fn persist_s3_control_plane_state(&self, state: &S3ControlPlaneState) -> Result<()> {
        self.metadata_store
            .persist_s3_control_plane_state(state)
            .await
    }

    pub async fn load_object_version_metadata(
        &self,
        version_id: &str,
    ) -> Result<Option<ObjectVersionMetadataRecord>> {
        self.metadata_store
            .load_object_version_metadata(version_id)
            .await
    }

    pub async fn persist_object_version_metadata(
        &self,
        metadata: &ObjectVersionMetadataRecord,
    ) -> Result<()> {
        self.metadata_store
            .persist_object_version_metadata(metadata)
            .await
    }

    pub async fn delete_object_version_metadata(&self, version_id: &str) -> Result<()> {
        self.metadata_store
            .delete_object_version_metadata(version_id)
            .await
    }

    pub async fn load_s3_object_version(
        &self,
        bucket_name: &str,
        version_id: &str,
    ) -> Result<Option<S3ObjectVersionRecord>> {
        self.metadata_store
            .load_s3_object_version(bucket_name, version_id)
            .await
    }

    #[allow(dead_code)]
    pub async fn list_s3_object_versions_for_key(
        &self,
        bucket_name: &str,
        berrykeep_key: &str,
    ) -> Result<Vec<S3ObjectVersionRecord>> {
        self.metadata_store
            .list_s3_object_versions_for_key(bucket_name, berrykeep_key)
            .await
    }

    pub async fn list_s3_object_versions(
        &self,
        bucket_name: &str,
        berrykeep_key_prefix: Option<&str>,
    ) -> Result<Vec<S3ObjectVersionRecord>> {
        self.metadata_store
            .list_s3_object_versions(bucket_name, berrykeep_key_prefix)
            .await
    }

    pub async fn persist_s3_object_version(&self, record: &S3ObjectVersionRecord) -> Result<()> {
        self.metadata_store.persist_s3_object_version(record).await
    }

    pub async fn delete_s3_object_version(
        &self,
        bucket_name: &str,
        version_id: &str,
    ) -> Result<()> {
        self.metadata_store
            .delete_s3_object_version(bucket_name, version_id)
            .await
    }

    pub async fn inspect_object_version(
        &self,
        key: &str,
        version_id: &str,
    ) -> Result<Option<ObjectVersionInspection>> {
        let Some(object_id) = self
            .resolve_object_id_for_key_version(key, version_id)
            .await?
        else {
            return Ok(None);
        };
        let Some(index) = self.load_version_index_by_object_id(&object_id).await? else {
            return Ok(None);
        };
        let Some(record) = index.versions.get(version_id) else {
            return Ok(None);
        };
        if record.manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(Some(ObjectVersionInspection {
                version_id: record.version_id.clone(),
                manifest_hash: record.manifest_hash.clone(),
                created_at_unix: record.created_at_unix,
                total_size_bytes: None,
                is_delete_marker: true,
            }));
        }

        let Some(manifest) = self.load_manifest_by_hash(&record.manifest_hash).await? else {
            bail!(
                "manifest missing for key={key} version_id={} hash={}",
                record.version_id,
                record.manifest_hash
            );
        };

        Ok(Some(ObjectVersionInspection {
            version_id: record.version_id.clone(),
            manifest_hash: record.manifest_hash.clone(),
            created_at_unix: record.created_at_unix,
            total_size_bytes: Some(manifest.total_size_bytes as u64),
            is_delete_marker: false,
        }))
    }

    pub async fn delete_object_version_for_key(
        &mut self,
        key: &str,
        version_id: &str,
    ) -> Result<Option<DeleteObjectVersionOutcome>> {
        let Some(object_id) = self
            .resolve_object_id_for_key_version(key, version_id)
            .await?
        else {
            return Ok(None);
        };
        let Some(mut index) = self.load_version_index_by_object_id(&object_id).await? else {
            return Ok(None);
        };
        let Some(record) = index.versions.get(version_id).cloned() else {
            return Ok(None);
        };

        let touched_paths = self
            .current_state_touched_paths_for_object_id(&object_id, key)
            .await?;
        let before_binding = self.current_state_binding(key).await?;
        self.maybe_rotate_snapshot_batch(&touched_paths).await?;

        index.versions.remove(version_id);
        let mut changed_paths = if index.versions.is_empty() {
            self.delete_version_index_by_object_id(&object_id).await?;
            self.remove_current_state_bindings_for_object_id(&object_id)
                .await?
        } else {
            index.head_version_ids = recompute_head_version_ids(&index);
            index.preferred_head_version_id = choose_preferred_head(&index);
            self.persist_version_index_by_object_id(&object_id, &index)
                .await?;
            self.sync_current_state_for_key_from_index(key, &index)
                .await?
        };

        self.delete_object_version_metadata(version_id).await?;
        if self.current_state_binding(key).await? != before_binding {
            changed_paths.extend(touched_paths);
        }
        self.persist_current_state_with_snapshot_batch(changed_paths, true, unix_ts())
            .await?;

        Ok(Some(DeleteObjectVersionOutcome {
            version_id: version_id.to_string(),
            was_delete_marker: record.manifest_hash == TOMBSTONE_MANIFEST_HASH,
            current_object_exists: self.object_id_for_key(key).await?.is_some(),
        }))
    }

    #[cfg(test)]
    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    #[cfg(test)]
    pub fn manifest_path_for_test(&self, manifest_hash: &str) -> PathBuf {
        self.storage_pool
            .content_path(StorageContentKind::Manifest, manifest_hash)
            .expect("test manifest hash should be a safe filename")
    }

    #[cfg(test)]
    pub fn chunk_path_for_test(&self, chunk_hash: &str) -> PathBuf {
        self.storage_pool
            .content_path(StorageContentKind::Chunk, chunk_hash)
            .unwrap()
    }

    pub async fn object_count(&self) -> Result<usize> {
        self.metadata_store.count_current_objects().await
    }

    pub async fn current_keys(&self) -> Result<Vec<String>> {
        self.metadata_store.list_current_object_keys().await
    }

    pub async fn has_current_object_descendants(&self, directory_key: &str) -> Result<bool> {
        self.metadata_store
            .has_current_object_descendants(directory_key)
            .await
    }

    /// Dashboard attribution for the resident `current_objects_cache`: how many entries
    /// are actually held in memory right now (bounded by its configured capacity)
    /// vs. the total live object count backing it in sqlite.
    pub fn current_objects_cache_stats(&self) -> CurrentObjectsCacheStats {
        let cache = self.current_objects_cache.lock().unwrap();
        CurrentObjectsCacheStats {
            resident_entries: cache.len(),
            capacity: cache.capacity(),
            estimated_resident_bytes: (cache.len() as u64)
                * CURRENT_OBJECT_CACHE_ENTRY_ESTIMATED_BYTES,
        }
    }

    #[cfg(test)]
    pub async fn list_cached_chunk_records_for_test(&self) -> Result<Vec<CachedChunkRecord>> {
        self.metadata_store.list_cached_chunk_records().await
    }

    #[cfg(test)]
    pub async fn list_locally_owned_manifests_for_test(&self) -> Result<Vec<String>> {
        self.metadata_store.list_locally_owned_manifests().await
    }

    #[cfg(test)]
    pub async fn load_manifest_payload_for_subject_for_test(
        &self,
        key: &str,
        version_id: Option<&str>,
    ) -> Result<Option<Vec<u8>>> {
        let manifest_hash = match self
            .resolve_manifest_hash_for_key(key, None, version_id, ObjectReadMode::Preferred)
            .await
        {
            Ok(manifest_hash) => manifest_hash,
            Err(StoreReadError::NotFound) => return Ok(None),
            Err(StoreReadError::Corrupt(detail)) => bail!(detail),
            Err(StoreReadError::Internal(err)) => return Err(err),
        };

        let manifest_path = self.manifest_path_for_test(&manifest_hash);
        if !fs::try_exists(&manifest_path).await? {
            return Ok(None);
        }

        Ok(Some(fs::read(&manifest_path).await?))
    }

    #[cfg(test)]
    pub async fn replace_manifest_bytes_for_subject_for_test(
        &mut self,
        key: &str,
        version_id: Option<&str>,
        payload: &[u8],
    ) -> Result<String> {
        let manifest_hash = hash_hex(payload);
        let manifest_path = self.manifest_path_for_test(&manifest_hash);
        if let Some(parent) = manifest_path.parent() {
            fs::create_dir_all(parent).await?;
        }
        fs::write(&manifest_path, payload).await?;

        if let Some(version_id) = version_id {
            let Some(object_id) = self
                .resolve_object_id_for_key_version(key, version_id)
                .await?
            else {
                bail!("missing object id for key={key} version_id={version_id}");
            };
            let Some(mut index) = self.load_version_index_by_object_id(&object_id).await? else {
                bail!("missing version index for key={key} version_id={version_id}");
            };
            let Some(record) = index.versions.get_mut(version_id) else {
                bail!("missing version record for key={key} version_id={version_id}");
            };
            record.manifest_hash = manifest_hash.clone();
            self.persist_version_index_by_object_id(&object_id, &index)
                .await?;

            if self.object_id_for_key(key).await?.as_deref() == Some(object_id.as_str())
                && index.preferred_head_version_id.as_deref() == Some(version_id)
            {
                self.upsert_current_object(
                    key,
                    CurrentObjectEntry {
                        manifest_hash: manifest_hash.clone(),
                        object_id: object_id.clone(),
                    },
                )
                .await?;
            }

            return Ok(manifest_hash);
        }

        if let Some(object_id) = self.object_id_for_key(key).await?
            && let Some(mut index) = self.load_version_index_by_object_id(&object_id).await?
        {
            let Some(preferred_head_version_id) = index.preferred_head_version_id.clone() else {
                bail!("missing preferred head for key={key}");
            };
            let Some(record) = index.versions.get_mut(&preferred_head_version_id) else {
                bail!("missing preferred head record for key={key}");
            };
            record.manifest_hash = manifest_hash.clone();
            self.persist_version_index_by_object_id(&object_id, &index)
                .await?;
            self.sync_current_state_for_key_from_index(key, &index)
                .await?;
            return Ok(manifest_hash);
        }

        self.upsert_current_object(
            key,
            CurrentObjectEntry {
                manifest_hash: manifest_hash.clone(),
                object_id: self
                    .object_id_for_key(key)
                    .await?
                    .with_context(|| format!("missing object id for current key {key}"))?,
            },
        )
        .await?;
        Ok(manifest_hash)
    }

    async fn load_snapshot_manifest(&self, snapshot_id: &str) -> Result<Option<SnapshotManifest>> {
        self.metadata_store
            .load_snapshot_manifest(snapshot_id)
            .await
    }

    pub async fn resolve_manifest_hash_for_key(
        &self,
        key: &str,
        snapshot_id: Option<&str>,
        version_id: Option<&str>,
        read_mode: ObjectReadMode,
    ) -> std::result::Result<String, StoreReadError> {
        let manifest_hash = if let Some(version_id) = version_id {
            let Some(object_id) = self
                .resolve_object_id_for_key_version(key, version_id)
                .await
                .map_err(StoreReadError::Internal)?
            else {
                return Err(StoreReadError::NotFound);
            };
            let index = self
                .load_version_index_by_object_id(&object_id)
                .await
                .map_err(StoreReadError::Internal)?;
            let Some(index) = index else {
                return Err(StoreReadError::NotFound);
            };

            index
                .versions
                .get(version_id)
                .map(|record| record.manifest_hash.clone())
        } else if let Some(snapshot_id) = snapshot_id {
            let snapshot = self
                .read_snapshot(snapshot_id)
                .await
                .map_err(StoreReadError::Internal)?;

            match snapshot {
                Some(snapshot) => snapshot.objects.get(key).cloned(),
                None => None,
            }
        } else {
            match self
                .object_id_for_key(key)
                .await
                .map_err(StoreReadError::Internal)?
            {
                Some(object_id) => {
                    let index = self
                        .load_version_index_by_object_id(&object_id)
                        .await
                        .map_err(StoreReadError::Internal)?;
                    match index {
                        Some(index) => manifest_hash_for_read_mode(&index, read_mode),
                        None => self
                            .current_object_entry(key)
                            .await
                            .map_err(StoreReadError::Internal)?
                            .map(|entry| entry.manifest_hash),
                    }
                }
                None => self
                    .current_object_entry(key)
                    .await
                    .map_err(StoreReadError::Internal)?
                    .map(|entry| entry.manifest_hash),
            }
        }
        .ok_or(StoreReadError::NotFound)?;

        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Err(StoreReadError::NotFound);
        }

        Ok(manifest_hash)
    }

    #[cfg(test)]
    pub async fn lookup_media_cache(
        &self,
        manifest_hash: &str,
    ) -> Result<Option<MediaCacheLookup>> {
        self.store_index_inspector()
            .await?
            .lookup_media_cache(manifest_hash)
            .await
    }

    #[cfg(test)]
    pub async fn ensure_media_cache(
        &self,
        manifest_hash: &str,
    ) -> Result<Option<CachedMediaMetadata>> {
        self.media_cache_worker()
            .ensure_media_cache(manifest_hash)
            .await
    }

    #[cfg(test)]
    pub async fn ensure_media_metadata(
        &self,
        manifest_hash: &str,
    ) -> Result<Option<CachedMediaMetadata>> {
        self.media_cache_worker()
            .ensure_media_metadata(manifest_hash)
            .await
    }

    pub async fn list_metadata_subjects(&self) -> Result<Vec<String>> {
        let snapshot = self.metadata_store.load_current_state().await?;
        let mut subjects: HashSet<String> = snapshot.objects.keys().cloned().collect();
        let mut indexed_object_ids = HashSet::new();
        for (path, object_id) in &snapshot.object_ids {
            if let Some(index) = self.load_version_index_by_object_id(object_id).await? {
                indexed_object_ids.insert(object_id.clone());
                for head_version_id in &index.head_version_ids {
                    subjects.insert(format!("{path}@{head_version_id}"));
                }
            }
        }

        for index in self.load_all_version_indexes().await? {
            if indexed_object_ids.contains(&index.object_id) {
                continue;
            }

            for head_version_id in &index.head_version_ids {
                let Some(record) = index.versions.get(head_version_id) else {
                    continue;
                };
                let Some(key) = self.resolve_key_for_version_record(&index, record).await? else {
                    continue;
                };
                if record.manifest_hash == TOMBSTONE_MANIFEST_HASH {
                    subjects.insert(format!("{key}@{head_version_id}"));
                }
            }
        }

        let mut output: Vec<String> = subjects.into_iter().collect();
        output.sort();
        Ok(output)
    }

    #[cfg(test)]
    pub async fn list_replication_subjects(&self) -> Result<Vec<String>> {
        self.replication_subject_inspector()
            .await?
            .list_replication_subjects()
            .await
    }

    pub async fn put_object_versioned(
        &mut self,
        key: &str,
        payload: Bytes,
        options: PutOptions,
    ) -> Result<PutResult> {
        let mut chunk_refs = Vec::new();
        let mut new_chunks = 0usize;
        let mut dedup_reused_chunks = 0usize;
        let mut chunk_bytes_delta = 0i64;
        let mut reconcile_chunk_stats = false;

        for chunk in payload.chunks(CHUNK_SIZE) {
            let hash = hash_hex(chunk);
            let outcome = persist_storage_content(
                &self.storage_pool,
                self.metadata_store.as_ref(),
                StorageContentKind::Chunk,
                &hash,
                chunk,
            )
            .await?;
            if outcome.stored {
                new_chunks += 1;
                chunk_bytes_delta = chunk_bytes_delta.saturating_add(chunk.len() as i64);
                reconcile_chunk_stats |= outcome.replaced_existing_path;
            } else {
                dedup_reused_chunks += 1;
            }

            chunk_refs.push(ChunkRef {
                hash,
                size_bytes: chunk.len(),
            });
        }

        let manifest = ObjectManifest {
            key: key.to_string(),
            total_size_bytes: payload.len(),
            chunks: chunk_refs,
        };

        let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
        let manifest_hash = hash_hex(&manifest_bytes);
        persist_storage_content(
            &self.storage_pool,
            self.metadata_store.as_ref(),
            StorageContentKind::Manifest,
            &manifest_hash,
            &manifest_bytes,
        )
        .await?;
        if reconcile_chunk_stats {
            self.reconcile_chunk_store_bytes_state().await?;
        } else if chunk_bytes_delta > 0 {
            self.note_chunk_store_delta(chunk_bytes_delta).await?;
        }

        self.finalize_put_from_manifest_hash(
            key,
            &manifest_hash,
            options,
            new_chunks,
            dedup_reused_chunks,
        )
        .await
    }

    pub async fn put_object_from_chunks(
        &mut self,
        key: &str,
        total_size_bytes: usize,
        chunk_refs: &[UploadChunkRef],
        options: PutOptions,
    ) -> Result<PutResult> {
        let total_started_at = Instant::now();
        let computed_total_size_bytes = chunk_refs.iter().try_fold(0usize, |acc, chunk_ref| {
            acc.checked_add(chunk_ref.size_bytes).ok_or_else(|| {
                anyhow::anyhow!(
                    "chunk size overflow while validating upload for key={key} hash={}",
                    chunk_ref.hash
                )
            })
        })?;

        if computed_total_size_bytes != total_size_bytes {
            bail!(
                "total_size_bytes mismatch for key={key}: expected={total_size_bytes} computed={computed_total_size_bytes}"
            );
        }

        let chunk_validation_started_at = Instant::now();
        for chunk in chunk_refs {
            let chunk_path = self
                .storage_pool
                .content_path(StorageContentKind::Chunk, &chunk.hash)?;
            match validate_chunk_path_integrity(&chunk_path, &chunk.hash, chunk.size_bytes).await? {
                LocalChunkIntegrity::Valid => {}
                LocalChunkIntegrity::Missing => {
                    bail!(
                        "upload manifest references missing chunk hash={}",
                        chunk.hash
                    );
                }
                LocalChunkIntegrity::SizeMismatch { actual_size_bytes } => {
                    bail!(
                        "upload chunk size mismatch hash={} expected={} actual={}",
                        chunk.hash,
                        chunk.size_bytes,
                        actual_size_bytes
                    );
                }
                LocalChunkIntegrity::HashMismatch { actual_hash } => {
                    bail!(
                        "upload chunk hash mismatch hash={} actual={}",
                        chunk.hash,
                        actual_hash
                    );
                }
            }
        }
        let chunk_validation_ms = chunk_validation_started_at.elapsed().as_millis();

        let manifest_build_started_at = Instant::now();
        let manifest = ObjectManifest {
            key: key.to_string(),
            total_size_bytes,
            chunks: chunk_refs
                .iter()
                .map(|chunk| ChunkRef {
                    hash: chunk.hash.clone(),
                    size_bytes: chunk.size_bytes,
                })
                .collect(),
        };

        let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
        let manifest_hash = hash_hex(&manifest_bytes);
        let manifest_build_ms = manifest_build_started_at.elapsed().as_millis();

        let manifest_store_started_at = Instant::now();
        persist_storage_content(
            &self.storage_pool,
            self.metadata_store.as_ref(),
            StorageContentKind::Manifest,
            &manifest_hash,
            &manifest_bytes,
        )
        .await?;
        let manifest_store_ms = manifest_store_started_at.elapsed().as_millis();

        let finalize_started_at = Instant::now();
        let result = self
            .finalize_put_from_manifest_hash(key, &manifest_hash, options, 0, 0)
            .await?;
        let finalize_ms = finalize_started_at.elapsed().as_millis();

        info!(
            key = %key,
            total_size_bytes,
            chunk_count = chunk_refs.len(),
            manifest_hash = %manifest_hash,
            chunk_validation_ms,
            manifest_build_ms,
            manifest_store_ms,
            finalize_ms,
            total_ms = total_started_at.elapsed().as_millis(),
            new_chunks = result.new_chunks,
            dedup_reused_chunks = result.dedup_reused_chunks,
            created_new_version = result.created_new_version,
            "stored object from upload chunks"
        );

        Ok(result)
    }

    async fn finalize_put_from_manifest_hash(
        &mut self,
        key: &str,
        manifest_hash: &str,
        options: PutOptions,
        new_chunks: usize,
        dedup_reused_chunks: usize,
    ) -> Result<PutResult> {
        let PutOptions {
            parent_version_ids: requested_parent_version_ids,
            state: requested_state,
            inherit_preferred_parent,
            create_snapshot,
            explicit_version_id,
        } = options;

        let object_id = self
            .object_id_for_key(key)
            .await?
            .unwrap_or_else(generate_object_id);
        let mut index = self
            .load_version_index_by_object_id(&object_id)
            .await?
            .unwrap_or_else(|| empty_version_index(&object_id));

        let parent_version_ids = if requested_parent_version_ids.is_empty() {
            if inherit_preferred_parent {
                index
                    .preferred_head_version_id
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            }
        } else {
            requested_parent_version_ids.clone()
        };

        for parent in &parent_version_ids {
            if !index.versions.contains_key(parent) {
                bail!("parent version does not exist for key={key}: {parent}");
            }
        }

        self.mark_manifest_locally_owned(manifest_hash).await?;

        let version_id = explicit_version_id
            .clone()
            .unwrap_or_else(|| format!("ver-{}-{}", unix_ts_nanos(), &manifest_hash[..12]));

        if let Some(existing) = index.versions.get(&version_id) {
            if existing.manifest_hash != manifest_hash {
                bail!(
                    "version id collision for key={key} version_id={version_id}: different manifest"
                );
            }

            let touched_paths = self
                .current_state_touched_paths_for_object_id(&object_id, key)
                .await?;
            let before_binding = self.current_state_binding(key).await?;
            if create_snapshot {
                self.maybe_rotate_snapshot_batch(&touched_paths).await?;
            }
            let mut changed_paths = self
                .sync_current_state_for_key_from_index(key, &index)
                .await?;
            if self.current_state_binding(key).await? != before_binding {
                changed_paths.extend(touched_paths);
            }
            let snapshot_id = if let Some(snapshot_id) = self
                .persist_current_state_with_snapshot_batch(
                    changed_paths,
                    create_snapshot,
                    unix_ts(),
                )
                .await?
            {
                snapshot_id
            } else {
                format!("snap-skipped-{version_id}")
            };

            return Ok(PutResult {
                object_id,
                snapshot_id,
                version_id,
                manifest_hash: manifest_hash.to_string(),
                state: existing.state.clone(),
                new_chunks,
                dedup_reused_chunks,
                created_new_version: false,
            });
        }

        if explicit_version_id.is_none()
            && let Some(preferred_head_id) = index.preferred_head_version_id.clone()
            && let Some(preferred_head) = index.versions.get(&preferred_head_id)
        {
            let parent_context_matches =
                if requested_parent_version_ids.is_empty() && inherit_preferred_parent {
                    true
                } else {
                    preferred_head.parent_version_ids == parent_version_ids
                };

            if preferred_head.manifest_hash == manifest_hash
                && preferred_head.state == requested_state
                && parent_context_matches
            {
                return Ok(PutResult {
                    object_id,
                    snapshot_id: format!("snap-skipped-{preferred_head_id}"),
                    version_id: preferred_head_id,
                    manifest_hash: preferred_head.manifest_hash.clone(),
                    state: preferred_head.state.clone(),
                    new_chunks,
                    dedup_reused_chunks,
                    created_new_version: false,
                });
            }
        }

        let record = FileVersionRecord {
            version_id: version_id.clone(),
            object_id: object_id.clone(),
            manifest_hash: manifest_hash.to_string(),
            logical_path: Some(key.to_string()),
            parent_version_ids: parent_version_ids.clone(),
            state: requested_state.clone(),
            created_at_unix: unix_ts(),
            copied_from_object_id: None,
            copied_from_version_id: None,
            copied_from_path: None,
        };
        let touched_paths = self
            .current_state_touched_paths_for_object_id(&object_id, key)
            .await?;
        let before_binding = self.current_state_binding(key).await?;
        if create_snapshot {
            self.maybe_rotate_snapshot_batch(&touched_paths).await?;
        }

        index.versions.insert(version_id.clone(), record);

        let mut heads: HashSet<String> = index.head_version_ids.into_iter().collect();
        for parent in &parent_version_ids {
            heads.remove(parent);
        }
        heads.insert(version_id.clone());

        index.head_version_ids = heads.into_iter().collect();
        index.head_version_ids.sort();
        index.preferred_head_version_id = choose_preferred_head(&index);

        self.persist_version_index_by_object_id(&object_id, &index)
            .await?;
        let mut changed_paths = self
            .sync_current_state_for_key_from_index(key, &index)
            .await?;
        if self.current_state_binding(key).await? != before_binding {
            changed_paths.extend(touched_paths);
        }
        let snapshot_id = if let Some(snapshot_id) = self
            .persist_current_state_with_snapshot_batch(changed_paths, create_snapshot, unix_ts())
            .await?
        {
            snapshot_id
        } else {
            format!("snap-skipped-{version_id}")
        };

        Ok(PutResult {
            object_id,
            snapshot_id,
            version_id,
            manifest_hash: manifest_hash.to_string(),
            state: requested_state,
            new_chunks,
            dedup_reused_chunks,
            created_new_version: true,
        })
    }

    pub async fn commit_version(&mut self, key: &str, version_id: &str) -> Result<bool> {
        let Some(object_id) = self.object_id_for_key(key).await? else {
            return Ok(false);
        };

        let mut index = match self.load_version_index_by_object_id(&object_id).await? {
            Some(index) => index,
            None => return Ok(false),
        };

        let Some(version) = index.versions.get_mut(version_id) else {
            return Ok(false);
        };

        if version.state == VersionConsistencyState::Confirmed {
            return Ok(true);
        }

        let touched_paths = self
            .current_state_touched_paths_for_object_id(&object_id, key)
            .await?;
        let before_binding = self.current_state_binding(key).await?;
        self.maybe_rotate_snapshot_batch(&touched_paths).await?;
        version.state = VersionConsistencyState::Confirmed;
        index.preferred_head_version_id = choose_preferred_head(&index);

        self.persist_version_index_by_object_id(&object_id, &index)
            .await?;
        let mut changed_paths = self
            .sync_current_state_for_key_from_index(key, &index)
            .await?;
        if self.current_state_binding(key).await? != before_binding {
            changed_paths.extend(touched_paths);
        }
        self.persist_current_state_with_snapshot_batch(changed_paths, true, unix_ts())
            .await?;

        Ok(true)
    }

    pub async fn list_versions(&self, key: &str) -> Result<Option<VersionGraphSummary>> {
        let Some(object_id) = self.object_id_for_key(key).await? else {
            return Ok(None);
        };
        self.version_graph_summary_for_object_id(key, &object_id)
            .await
    }

    pub async fn list_versions_with_history(
        &self,
        key: &str,
    ) -> Result<Option<VersionGraphSummary>> {
        let Some(object_id) = self.resolve_object_id_for_key_history(key).await? else {
            return Ok(None);
        };
        self.version_graph_summary_for_object_id(key, &object_id)
            .await
    }

    pub async fn list_versions_by_object_id(
        &self,
        object_id: &str,
    ) -> Result<Option<VersionGraphSummary>> {
        if object_id.trim().is_empty() {
            return Ok(None);
        }
        let Some(index) = self.load_version_index_by_object_id(object_id).await? else {
            return Ok(None);
        };
        let key = match self.current_path_for_object_id(object_id).await? {
            Some(path) => path,
            None => match self.resolve_key_for_version_index(&index).await? {
                Some(path) => path,
                None => return Ok(None),
            },
        };
        self.version_graph_summary_for_object_id(&key, object_id)
            .await
    }

    pub async fn current_path_for_object_id(&self, object_id: &str) -> Result<Option<String>> {
        if object_id.trim().is_empty() {
            return Ok(None);
        }
        let mut paths = self
            .metadata_store
            .list_keys_for_object_id(object_id)
            .await?;
        paths.sort();
        paths.dedup();
        match paths.as_slice() {
            [] => Ok(None),
            [path] => Ok(Some(path.clone())),
            _ => {
                let preferred_path = self
                    .load_version_index_by_object_id(object_id)
                    .await?
                    .and_then(|index| {
                        index
                            .preferred_head_version_id
                            .as_ref()
                            .and_then(|version_id| {
                                index
                                    .versions
                                    .get(version_id)
                                    .and_then(|record| record.logical_path.clone())
                            })
                    })
                    .filter(|path| paths.binary_search(path).is_ok());
                let selected_path = preferred_path.unwrap_or_else(|| paths[0].clone());
                warn!(
                    object_id,
                    selected_path,
                    paths = ?paths,
                    "object identity has duplicate current bindings; selecting a deterministic path"
                );
                Ok(Some(selected_path))
            }
        }
    }

    async fn version_graph_summary_for_object_id(
        &self,
        key: &str,
        object_id: &str,
    ) -> Result<Option<VersionGraphSummary>> {
        let Some(index) = self.load_version_index_by_object_id(object_id).await? else {
            return Ok(None);
        };

        let mut versions: Vec<VersionRecordSummary> = index
            .versions
            .values()
            .map(|record| VersionRecordSummary {
                version_id: record.version_id.clone(),
                manifest_hash: record.manifest_hash.clone(),
                logical_path: record.logical_path.clone(),
                parent_version_ids: record.parent_version_ids.clone(),
                state: record.state.clone(),
                created_at_unix: record.created_at_unix,
                copied_from_object_id: record.copied_from_object_id.clone(),
                copied_from_version_id: record.copied_from_version_id.clone(),
                copied_from_path: record.copied_from_path.clone(),
            })
            .collect();

        versions.sort_by(|a, b| {
            b.created_at_unix
                .cmp(&a.created_at_unix)
                .then_with(|| b.version_id.cmp(&a.version_id))
        });

        let preferred = choose_preferred_head_with_reason(&index);

        Ok(Some(VersionGraphSummary {
            key: key.to_string(),
            object_id: index.object_id.clone(),
            preferred_head_version_id: preferred.as_ref().map(|(id, _)| id.clone()),
            preferred_head_reason: preferred.map(|(_, reason)| reason),
            head_version_ids: index.head_version_ids,
            versions,
        }))
    }

    pub async fn reconcile_legacy_rename_logical_paths(
        &mut self,
        dry_run: bool,
    ) -> Result<LegacyRenameLogicalPathReconcileReport> {
        let mut report = LegacyRenameLogicalPathReconcileReport {
            dry_run,
            ..LegacyRenameLogicalPathReconcileReport::default()
        };

        let object_ids = self.metadata_store.list_version_index_object_ids().await?;

        for object_id in object_ids {
            let Some(mut index) = self.load_version_index_by_object_id(&object_id).await? else {
                continue;
            };
            report.version_indexes_scanned = report.version_indexes_scanned.saturating_add(1);

            if !index
                .versions
                .keys()
                .any(|version_id| version_id.starts_with("ren-"))
            {
                report.skipped_indexes_without_rename_lineage = report
                    .skipped_indexes_without_rename_lineage
                    .saturating_add(1);
                continue;
            }

            let head_version_ids = index
                .head_version_ids
                .iter()
                .cloned()
                .collect::<HashSet<_>>();

            let mut index_changed = false;
            let mut version_ids = index.versions.keys().cloned().collect::<Vec<_>>();
            version_ids.sort();

            for version_id in version_ids {
                report.version_records_scanned = report.version_records_scanned.saturating_add(1);

                if head_version_ids.contains(&version_id) {
                    report.skipped_head_records = report.skipped_head_records.saturating_add(1);
                    continue;
                }

                let Some(record) = index.versions.get(&version_id).cloned() else {
                    continue;
                };

                if record.manifest_hash == TOMBSTONE_MANIFEST_HASH {
                    report.skipped_tombstone_records =
                        report.skipped_tombstone_records.saturating_add(1);
                    continue;
                }

                let Some(logical_path) = record.logical_path.clone() else {
                    report.skipped_records_without_logical_path = report
                        .skipped_records_without_logical_path
                        .saturating_add(1);
                    continue;
                };

                let manifest = match self.load_manifest_by_hash(&record.manifest_hash).await {
                    Ok(Some(manifest)) => manifest,
                    Ok(None) => {
                        report.skipped_missing_manifests =
                            report.skipped_missing_manifests.saturating_add(1);
                        continue;
                    }
                    Err(_) => {
                        report.skipped_unreadable_manifests =
                            report.skipped_unreadable_manifests.saturating_add(1);
                        continue;
                    }
                };

                if manifest.key == logical_path {
                    continue;
                }

                report.manifest_key_mismatches_seen =
                    report.manifest_key_mismatches_seen.saturating_add(1);

                report.eligible_records = report.eligible_records.saturating_add(1);

                if report.sampled_updates.len() < LEGACY_RENAME_RECONCILE_UPDATE_SAMPLE_LIMIT {
                    report
                        .sampled_updates
                        .push(LegacyRenameLogicalPathReconcileUpdate {
                            object_id: index.object_id.clone(),
                            version_id: record.version_id.clone(),
                            manifest_hash: record.manifest_hash.clone(),
                            old_logical_path: logical_path,
                            corrected_logical_path: manifest.key.clone(),
                        });
                } else {
                    report.update_sample_truncated = true;
                }

                if !dry_run && let Some(record) = index.versions.get_mut(&version_id) {
                    record.logical_path = Some(manifest.key);
                    report.updated_records = report.updated_records.saturating_add(1);
                    index_changed = true;
                }
            }

            if index_changed {
                self.persist_version_index_by_object_id(&index.object_id, &index)
                    .await?;
            }
        }

        Ok(report)
    }

    pub async fn cleanup_duplicate_delete_recreate_loop_metadata(
        &mut self,
        dry_run: bool,
    ) -> Result<DeleteRecreateLoopCleanupReport> {
        let mut report = DeleteRecreateLoopCleanupReport {
            dry_run,
            ..DeleteRecreateLoopCleanupReport::default()
        };

        let mut candidate_groups =
            HashMap::<(String, String), Vec<DeleteRecreateLoopCleanupCandidate>>::new();
        let object_ids = self.metadata_store.list_version_index_object_ids().await?;

        for object_id in object_ids {
            let Some(index) = self.load_version_index_by_object_id(&object_id).await? else {
                continue;
            };
            report.version_indexes_scanned = report.version_indexes_scanned.saturating_add(1);

            match self
                .build_delete_recreate_loop_cleanup_candidate(index)
                .await?
            {
                DeleteRecreateLoopCleanupCandidateOutcome::Candidate(candidate) => {
                    report.eligible_single_path_indexes =
                        report.eligible_single_path_indexes.saturating_add(1);
                    let signature_key = serde_json::to_string(&candidate.signature)?;
                    candidate_groups
                        .entry((candidate.key.clone(), signature_key))
                        .or_default()
                        .push(*candidate);
                }
                DeleteRecreateLoopCleanupCandidateOutcome::UnresolvedPath => {
                    report.skipped_indexes_without_resolved_path = report
                        .skipped_indexes_without_resolved_path
                        .saturating_add(1);
                }
                DeleteRecreateLoopCleanupCandidateOutcome::MultiplePaths => {
                    report.skipped_indexes_with_multiple_paths =
                        report.skipped_indexes_with_multiple_paths.saturating_add(1);
                }
                DeleteRecreateLoopCleanupCandidateOutcome::NoDeleteRecreateLoop => {
                    report.skipped_indexes_without_delete_recreate_loop = report
                        .skipped_indexes_without_delete_recreate_loop
                        .saturating_add(1);
                }
            }
        }

        let mut duplicate_groups = candidate_groups
            .into_iter()
            .filter_map(|((key, _signature), mut candidates)| {
                if candidates.len() <= 1 {
                    return None;
                }
                candidates.sort_by(|a, b| a.object_id.cmp(&b.object_id));
                Some((key, candidates))
            })
            .collect::<Vec<_>>();
        duplicate_groups.sort_by(
            |(left_key, left_candidates), (right_key, right_candidates)| {
                left_key.cmp(right_key).then_with(|| {
                    left_candidates[0]
                        .object_id
                        .cmp(&right_candidates[0].object_id)
                })
            },
        );

        report.duplicate_groups = duplicate_groups.len();
        report.duplicate_indexes = duplicate_groups
            .iter()
            .map(|(_, candidates)| candidates.len())
            .sum();
        report.removable_indexes = duplicate_groups
            .iter()
            .map(|(_, candidates)| candidates.len().saturating_sub(1))
            .sum();

        let mut archive_writer = None;
        let archived_at_unix = unix_ts();
        if !dry_run && report.removable_indexes > 0 {
            let archive_dir = self
                .root_dir
                .join("state")
                .join("delete_recreate_loop_archive");
            fs::create_dir_all(&archive_dir).await?;
            let archive_file = archive_dir.join(format!("archive-{}.jsonl", unix_ts_nanos()));
            let writer = fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&archive_file)
                .await
                .with_context(|| format!("failed to create {}", archive_file.display()))?;
            report.archive_path = Some(archive_file.to_string_lossy().to_string());
            archive_writer = Some(writer);
        }

        let mut current_state_changed = false;

        for (key, candidates) in duplicate_groups {
            let canonical_idx = select_delete_recreate_loop_cleanup_canonical(&candidates);
            let canonical = &candidates[canonical_idx];
            let removed = candidates
                .iter()
                .enumerate()
                .filter_map(|(idx, candidate)| {
                    if idx == canonical_idx {
                        None
                    } else {
                        Some(candidate)
                    }
                })
                .collect::<Vec<_>>();

            let mut version_ids = canonical
                .signature
                .versions
                .iter()
                .map(|record| record.version_id.clone())
                .collect::<Vec<_>>();
            version_ids.sort();

            let mut manifest_hashes = canonical
                .signature
                .versions
                .iter()
                .map(|record| record.manifest_hash.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            manifest_hashes.sort();

            if report.sampled_groups.len() < DELETE_RECREATE_LOOP_REPAIR_SAMPLE_LIMIT {
                report.sampled_groups.push(DeleteRecreateLoopCleanupGroup {
                    key: key.clone(),
                    kept_object_id: canonical.object_id.clone(),
                    removed_object_ids: removed
                        .iter()
                        .map(|candidate| candidate.object_id.clone())
                        .collect(),
                    preferred_head_version_id: canonical
                        .signature
                        .preferred_head_version_id
                        .clone(),
                    version_ids,
                    manifest_hashes,
                });
            } else {
                report.sampled_groups_truncated = true;
            }

            if dry_run {
                continue;
            }

            for candidate in removed {
                if let Some(writer) = archive_writer.as_mut() {
                    let mut line = serde_json::to_vec(&ArchivedDeleteRecreateLoopIndexRecord {
                        key: key.clone(),
                        kept_object_id: canonical.object_id.clone(),
                        removed_object_id: candidate.object_id.clone(),
                        archived_at_unix,
                        index: candidate.index.clone(),
                    })?;
                    line.push(b'\n');
                    writer.write_all(&line).await?;
                }

                self.delete_version_index_by_object_id(&candidate.object_id)
                    .await?;
                report.removed_indexes = report.removed_indexes.saturating_add(1);

                let stale_keys = self
                    .metadata_store
                    .list_keys_for_object_id(&candidate.object_id)
                    .await?;
                if !stale_keys.is_empty() {
                    current_state_changed = true;
                }
                for stale_key in stale_keys {
                    self.remove_current_object(&stale_key).await?;
                }
            }

            let before_binding = self.current_state_binding(&key).await?;
            self.sync_current_state_for_key_from_index(&key, &canonical.index)
                .await?;
            let stale_canonical_keys = self
                .metadata_store
                .list_keys_for_object_id(&canonical.object_id)
                .await?
                .into_iter()
                .filter(|current_key| current_key != &key)
                .collect::<Vec<_>>();
            if !stale_canonical_keys.is_empty() {
                current_state_changed = true;
            }
            for stale_key in stale_canonical_keys {
                self.remove_current_object(&stale_key).await?;
            }
            if self.current_state_binding(&key).await? != before_binding {
                current_state_changed = true;
            }
        }

        if let Some(writer) = archive_writer.as_mut() {
            writer.flush().await?;
        }
        if !dry_run && current_state_changed {
            self.create_snapshot().await?;
        }

        Ok(report)
    }

    pub async fn compact_snapshot_history(
        &mut self,
        dry_run: bool,
    ) -> Result<SnapshotHistoryCompactionReport> {
        let mut report = SnapshotHistoryCompactionReport {
            dry_run,
            max_batch_window_secs: SNAPSHOT_HISTORY_MAX_BATCH_WINDOW_SECS,
            ..SnapshotHistoryCompactionReport::default()
        };

        let mut snapshot_infos = self.metadata_store.list_snapshot_infos().await?;
        snapshot_infos.sort_by(|a, b| {
            a.created_at_unix
                .cmp(&b.created_at_unix)
                .then_with(|| a.id.cmp(&b.id))
        });

        report.snapshots_scanned = snapshot_infos.len();
        report.snapshots_before = snapshot_infos.len();
        if snapshot_infos.is_empty() {
            return Ok(report);
        }

        let mut retained_snapshot_ids = HashSet::<String>::new();
        let mut removable_snapshots = Vec::<SnapshotHistoryCompactionRemovedSnapshot>::new();
        let mut dirty_paths = HashSet::<String>::new();
        let mut batch_start_created_at_unix = None;
        let mut previous_snapshot: Option<SnapshotManifest> = None;
        let mut previous_snapshot_changed_paths = BTreeSet::<String>::new();

        for (index, info) in snapshot_infos.iter().enumerate() {
            let snapshot = self
                .metadata_store
                .load_snapshot_by_id(&info.id)
                .await?
                .with_context(|| format!("snapshot {} missing during compaction", info.id))?;

            let changed_paths = snapshot_changed_paths(previous_snapshot.as_ref(), &snapshot);
            if changed_paths.is_empty() {
                report.duplicate_state_snapshots =
                    report.duplicate_state_snapshots.saturating_add(1);
            }

            let has_overlap = !changed_paths.is_empty()
                && changed_paths
                    .iter()
                    .any(|path| dirty_paths.contains(path.as_str()));
            let exceeds_time_window = !changed_paths.is_empty()
                && batch_start_created_at_unix
                    .map(|started_at_unix| {
                        snapshot.created_at_unix.saturating_sub(started_at_unix)
                            > SNAPSHOT_HISTORY_MAX_BATCH_WINDOW_SECS
                    })
                    .unwrap_or(false);

            if index > 0 && (has_overlap || exceeds_time_window) {
                let previous_id = previous_snapshot
                    .as_ref()
                    .expect("previous snapshot known to be set when index > 0")
                    .id
                    .clone();
                retained_snapshot_ids.insert(previous_id);
                if has_overlap {
                    report.overlap_flush_boundaries =
                        report.overlap_flush_boundaries.saturating_add(1);
                }
                if exceeds_time_window {
                    report.time_window_flush_boundaries =
                        report.time_window_flush_boundaries.saturating_add(1);
                }
                dirty_paths.clear();
                batch_start_created_at_unix = None;
            }

            if !changed_paths.is_empty() {
                if batch_start_created_at_unix.is_none() {
                    batch_start_created_at_unix = Some(snapshot.created_at_unix);
                }
                dirty_paths.extend(changed_paths.iter().cloned());
            }

            if let Some(ref previous) = previous_snapshot {
                let reason = if previous_snapshot_changed_paths.is_empty() {
                    Some(SnapshotHistoryCompactionRemovalReason::DuplicateState)
                } else if !retained_snapshot_ids.contains(&previous.id) {
                    Some(SnapshotHistoryCompactionRemovalReason::BatchedDistinctPaths)
                } else {
                    None
                };

                if let Some(reason) = reason
                    && !retained_snapshot_ids.contains(&previous.id)
                {
                    removable_snapshots.push(SnapshotHistoryCompactionRemovedSnapshot {
                        snapshot_id: previous.id.clone(),
                        created_at_unix: previous.created_at_unix,
                        changed_path_count: previous_snapshot_changed_paths.len(),
                        sampled_changed_paths: previous_snapshot_changed_paths
                            .iter()
                            .take(SNAPSHOT_HISTORY_COMPACTION_CHANGED_PATH_SAMPLE_LIMIT)
                            .cloned()
                            .collect(),
                        reason,
                    });
                }
            }

            previous_snapshot = Some(snapshot);
            previous_snapshot_changed_paths = changed_paths;
        }

        let latest_snapshot_id = snapshot_infos
            .last()
            .expect("snapshot list is known to be non-empty")
            .id
            .clone();
        retained_snapshot_ids.insert(latest_snapshot_id);
        report.snapshots_retained = retained_snapshot_ids.len();
        report.removable_snapshots = removable_snapshots.len();
        report.sampled_removed_snapshots = removable_snapshots
            .iter()
            .take(SNAPSHOT_HISTORY_COMPACTION_SAMPLE_LIMIT)
            .cloned()
            .collect();
        report.sampled_removed_snapshots_truncated =
            removable_snapshots.len() > SNAPSHOT_HISTORY_COMPACTION_SAMPLE_LIMIT;

        if !dry_run && !removable_snapshots.is_empty() {
            let removable_ids = removable_snapshots
                .iter()
                .map(|snapshot| snapshot.snapshot_id.clone())
                .collect::<Vec<_>>();
            self.delete_snapshots_by_id(&removable_ids).await?;
            report.vacuumed_metadata_db = self.vacuum_metadata_store().await?;
            report.removed_snapshots = removable_ids.len();
        }

        Ok(report)
    }

    pub async fn compress_snapshot_json_data(
        &mut self,
        dry_run: bool,
    ) -> Result<CompressSnapshotJsonReport> {
        let total = self.metadata_store.list_snapshot_infos().await?.len();
        let uncompressed_ids = self.metadata_store.list_uncompressed_snapshot_ids().await?;
        let eligible = uncompressed_ids.len();
        let mut compressed = 0;

        if !dry_run && eligible > 0 {
            for id in &uncompressed_ids {
                if let Some(snapshot) = self.metadata_store.load_snapshot_by_id(id).await? {
                    self.metadata_store
                        .persist_snapshot_manifest(&snapshot)
                        .await?;
                    compressed += 1;
                }
            }
        }

        Ok(CompressSnapshotJsonReport {
            dry_run,
            snapshots_scanned: total,
            snapshots_eligible: eligible,
            snapshots_compressed: compressed,
            snapshots_already_compressed: total.saturating_sub(eligible),
        })
    }

    pub async fn has_manifest_for_key(&self, key: &str, manifest_hash: &str) -> Result<bool> {
        let Some(object_id) = self.object_id_for_key(key).await? else {
            return Ok(false);
        };

        let Some(index) = self.load_version_index_by_object_id(&object_id).await? else {
            return Ok(false);
        };

        Ok(index
            .versions
            .values()
            .any(|record| record.manifest_hash == manifest_hash))
    }

    pub async fn export_replication_bundle(
        &self,
        key: &str,
        version_id: Option<&str>,
        read_mode: ObjectReadMode,
    ) -> Result<Option<ReplicationExportBundle>> {
        let object_id = if let Some(version_id) = version_id {
            self.resolve_object_id_for_key_version(key, version_id)
                .await?
        } else {
            self.object_id_for_key(key).await?
        };
        let (
            selected_version_id,
            selected_logical_path,
            parent_version_ids,
            state,
            created_at_unix,
            copied_from_object_id,
            copied_from_version_id,
            copied_from_path,
            manifest_hash,
            selected_is_preferred_head,
        ) = if let Some(version_id) = version_id {
            let Some(object_id) = object_id.as_ref() else {
                return Ok(None);
            };

            let Some(index) = self.load_version_index_by_object_id(object_id).await? else {
                return Ok(None);
            };

            let Some(record) = index.versions.get(version_id) else {
                return Ok(None);
            };

            (
                Some(record.version_id.clone()),
                record.logical_path.clone(),
                record.parent_version_ids.clone(),
                record.state.clone(),
                Some(record.created_at_unix),
                record.copied_from_object_id.clone(),
                record.copied_from_version_id.clone(),
                record.copied_from_path.clone(),
                record.manifest_hash.clone(),
                index.preferred_head_version_id.as_deref() == Some(record.version_id.as_str()),
            )
        } else {
            match object_id {
                Some(ref object_id) => {
                    match self.load_version_index_by_object_id(object_id).await? {
                        Some(index) => {
                            let Some(record) = version_record_for_read_mode(&index, read_mode)
                            else {
                                return Ok(None);
                            };

                            (
                                Some(record.version_id.clone()),
                                record.logical_path.clone(),
                                record.parent_version_ids.clone(),
                                record.state.clone(),
                                Some(record.created_at_unix),
                                record.copied_from_object_id.clone(),
                                record.copied_from_version_id.clone(),
                                record.copied_from_path.clone(),
                                record.manifest_hash.clone(),
                                true,
                            )
                        }
                        None => {
                            let Some(manifest_hash) = self
                                .current_object_entry(key)
                                .await?
                                .map(|entry| entry.manifest_hash)
                            else {
                                return Ok(None);
                            };
                            (
                                None,
                                Some(key.to_string()),
                                Vec::new(),
                                VersionConsistencyState::Confirmed,
                                None,
                                None,
                                None,
                                None,
                                manifest_hash,
                                true,
                            )
                        }
                    }
                }
                None => {
                    let Some(manifest_hash) = self
                        .current_object_entry(key)
                        .await?
                        .map(|entry| entry.manifest_hash)
                    else {
                        return Ok(None);
                    };
                    (
                        None,
                        Some(key.to_string()),
                        Vec::new(),
                        VersionConsistencyState::Confirmed,
                        None,
                        None,
                        None,
                        None,
                        manifest_hash,
                        true,
                    )
                }
            }
        };

        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(Some(ReplicationExportBundle {
                key: key.to_string(),
                object_id,
                version_id: selected_version_id,
                logical_path: selected_logical_path,
                parent_version_ids,
                state,
                created_at_unix,
                copied_from_object_id,
                copied_from_version_id,
                copied_from_path,
                selected_is_preferred_head,
                manifest_hash,
                manifest_bytes: Vec::new(),
                manifest: ReplicationManifestPayload {
                    key: key.to_string(),
                    total_size_bytes: 0,
                    chunks: Vec::new(),
                },
            }));
        }

        let manifest_path = self
            .storage_pool
            .content_path(StorageContentKind::Manifest, manifest_hash.as_str())?;
        if !fs::try_exists(&manifest_path).await? {
            return Ok(None);
        }

        let manifest_bytes = fs::read(&manifest_path).await?;
        let manifest = serde_json::from_slice::<ObjectManifest>(&manifest_bytes)
            .with_context(|| format!("invalid manifest {}", manifest_path.display()))?;

        Ok(Some(ReplicationExportBundle {
            key: key.to_string(),
            object_id,
            version_id: selected_version_id,
            logical_path: selected_logical_path,
            parent_version_ids,
            state,
            created_at_unix,
            copied_from_object_id,
            copied_from_version_id,
            copied_from_path,
            selected_is_preferred_head,
            manifest_hash,
            manifest_bytes,
            manifest: ReplicationManifestPayload {
                key: manifest.key,
                total_size_bytes: manifest.total_size_bytes,
                chunks: manifest
                    .chunks
                    .into_iter()
                    .map(|chunk| ReplicationChunkInfo {
                        hash: chunk.hash,
                        size_bytes: chunk.size_bytes,
                    })
                    .collect(),
            },
        }))
    }

    pub async fn export_metadata_bundle(
        &self,
        key: &str,
        version_id: Option<&str>,
        read_mode: ObjectReadMode,
    ) -> Result<Option<MetadataExportBundle>> {
        let object_id = if let Some(version_id) = version_id {
            self.resolve_object_id_for_key_version(key, version_id)
                .await?
        } else {
            self.object_id_for_key(key)
                .await?
                .or(self.resolve_object_id_for_key_history(key).await?)
        };

        let current_manifest_hash = self
            .current_object_entry(key)
            .await?
            .map(|entry| entry.manifest_hash);
        let mut versions = Vec::new();
        let mut manifests = Vec::new();
        let mut seen_manifest_hashes = HashSet::new();

        if let Some(object_id) = object_id.clone()
            && let Some(index) = self.load_version_index_by_object_id(&object_id).await?
        {
            let selected_record = if let Some(version_id) = version_id {
                index.versions.get(version_id)
            } else {
                version_record_for_read_mode(&index, read_mode)
            };

            let Some(record) = selected_record else {
                return Ok(None);
            };

            versions.push(MetadataVersionRecord {
                version_id: record.version_id.clone(),
                manifest_hash: record.manifest_hash.clone(),
                logical_path: record.logical_path.clone(),
                parent_version_ids: record.parent_version_ids.clone(),
                state: record.state.clone(),
                created_at_unix: record.created_at_unix,
                copied_from_object_id: record.copied_from_object_id.clone(),
                copied_from_version_id: record.copied_from_version_id.clone(),
                copied_from_path: record.copied_from_path.clone(),
            });

            if record.manifest_hash != TOMBSTONE_MANIFEST_HASH
                && seen_manifest_hashes.insert(record.manifest_hash.clone())
            {
                let manifest_bytes = self
                    .load_manifest_payload_by_hash(&record.manifest_hash)
                    .await?
                    .with_context(|| {
                        format!(
                            "missing manifest payload for key={key} version_id={:?} manifest_hash={}",
                            version_id,
                            record.manifest_hash
                        )
                    })?;
                manifests.push(MetadataManifestRecord {
                    manifest_hash: record.manifest_hash.clone(),
                    manifest_bytes,
                });
            }
        } else if let Some(manifest_hash) = current_manifest_hash.clone() {
            let manifest_bytes = self
                .load_manifest_payload_by_hash(&manifest_hash)
                .await?
                .with_context(|| {
                    format!("missing manifest payload for key={key} manifest_hash={manifest_hash}")
                })?;
            manifests.push(MetadataManifestRecord {
                manifest_hash,
                manifest_bytes,
            });
        } else {
            return Ok(None);
        }

        Ok(Some(MetadataExportBundle {
            key: key.to_string(),
            object_id,
            current_manifest_hash,
            versions,
            manifests,
        }))
    }

    pub async fn read_chunk_payload(&self, hash: &str) -> Result<Option<Bytes>> {
        let chunk_path = self
            .storage_pool
            .content_path(StorageContentKind::Chunk, hash)?;
        if !fs::try_exists(&chunk_path).await? {
            return Ok(None);
        }

        let payload = fs::read(&chunk_path).await?;
        let actual_hash = hash_hex(&payload);
        if actual_hash != hash {
            bail!("chunk hash mismatch: expected={hash} actual={actual_hash}");
        }
        Ok(Some(Bytes::from(payload)))
    }

    async fn mark_manifest_locally_owned(&self, manifest_hash: &str) -> Result<()> {
        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(());
        }

        self.metadata_store
            .mark_manifest_locally_owned(manifest_hash, unix_ts())
            .await?;

        if let Some(manifest) = self.load_manifest_by_hash(manifest_hash).await? {
            self.persist_manifest_summary(manifest_hash, &manifest)
                .await?;
            for chunk in manifest.chunks {
                self.metadata_store
                    .delete_cached_chunk_record(&chunk.hash)
                    .await?;
            }
        }

        Ok(())
    }

    async fn persist_manifest_summary(
        &self,
        manifest_hash: &str,
        manifest: &ObjectManifest,
    ) -> Result<()> {
        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(());
        }

        self.metadata_store
            .persist_manifest_summary(manifest_hash, &ManifestSummary::from_manifest(manifest))
            .await
    }

    pub(crate) async fn note_cached_chunk_fetch(
        &self,
        hash: &str,
        size_bytes: usize,
        source_node_id: Option<&str>,
    ) -> Result<()> {
        let now = unix_ts();
        let mut record = self
            .metadata_store
            .load_cached_chunk_record(hash)
            .await?
            .unwrap_or(CachedChunkRecord {
                hash: hash.to_string(),
                size_bytes: size_bytes as u64,
                first_cached_unix: now,
                last_access_unix: now,
                access_count: 0,
                last_source_node_id: source_node_id.map(ToString::to_string),
                cache_class: READ_THROUGH_CACHE_CLASS.to_string(),
            });
        record.size_bytes = size_bytes as u64;
        record.last_access_unix = now;
        record.access_count = record.access_count.saturating_add(1);
        if let Some(source_node_id) = source_node_id {
            record.last_source_node_id = Some(source_node_id.to_string());
        }
        if record.cache_class.is_empty() {
            record.cache_class = READ_THROUGH_CACHE_CLASS.to_string();
        }
        self.metadata_store
            .persist_cached_chunk_record(&record)
            .await
    }

    pub(crate) async fn touch_cached_chunk_accesses(&self, hashes: &[String]) -> Result<()> {
        let now = unix_ts();
        for hash in hashes {
            let Some(mut record) = self.metadata_store.load_cached_chunk_record(hash).await? else {
                continue;
            };
            record.last_access_unix = now;
            record.access_count = record.access_count.saturating_add(1);
            self.metadata_store
                .persist_cached_chunk_record(&record)
                .await?;
        }
        Ok(())
    }

    pub async fn ingest_chunk(&self, hash: &str, payload: &[u8]) -> Result<bool> {
        self.chunk_ingestor.ingest_chunk(hash, payload).await
    }

    pub(crate) async fn ingest_verified_chunk(&self, hash: &str, payload: &[u8]) -> Result<bool> {
        self.chunk_ingestor
            .ingest_verified_chunk(hash, payload)
            .await
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub async fn ingest_chunk_auto(&self, payload: &[u8]) -> Result<(String, bool)> {
        self.chunk_ingestor.ingest_chunk_auto(payload).await
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub async fn import_replica_manifest(
        &mut self,
        key: &str,
        version_id: Option<&str>,
        parent_version_ids: &[String],
        state: VersionConsistencyState,
        manifest_hash: &str,
        manifest_payload: &[u8],
    ) -> Result<String> {
        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            let object_id = if let Some(object_id) = self.object_id_for_key(key).await? {
                object_id
            } else if let Some(object_id) = self.resolve_object_id_for_key_history(key).await? {
                object_id
            } else {
                generate_object_id()
            };
            let mut index = self
                .load_version_index_by_object_id(&object_id)
                .await?
                .unwrap_or_else(|| empty_version_index(&object_id));

            let resolved_version_id = version_id
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("rep-{}-tombstone", unix_ts_nanos()));

            if let Some(existing) = index.versions.get(&resolved_version_id) {
                if existing.manifest_hash != TOMBSTONE_MANIFEST_HASH {
                    bail!(
                        "version id collision for key={key} version_id={resolved_version_id}: different manifest"
                    );
                }
                return Ok(resolved_version_id);
            }

            let touched_paths = self
                .current_state_touched_paths_for_object_id(&object_id, key)
                .await?;
            let before_binding = self.current_state_binding(key).await?;
            self.maybe_rotate_snapshot_batch(&touched_paths).await?;

            index.versions.insert(
                resolved_version_id.clone(),
                FileVersionRecord {
                    version_id: resolved_version_id.clone(),
                    object_id: object_id.clone(),
                    manifest_hash: TOMBSTONE_MANIFEST_HASH.to_string(),
                    logical_path: Some(key.to_string()),
                    parent_version_ids: parent_version_ids.to_vec(),
                    state,
                    created_at_unix: unix_ts(),
                    copied_from_object_id: None,
                    copied_from_version_id: None,
                    copied_from_path: None,
                },
            );

            index.head_version_ids = recompute_head_version_ids(&index);
            index.preferred_head_version_id = choose_preferred_head(&index);

            self.persist_version_index_by_object_id(&object_id, &index)
                .await?;
            let mut changed_paths = self
                .sync_current_state_for_key_from_index(key, &index)
                .await?;
            if self.current_state_binding(key).await? != before_binding {
                changed_paths.extend(touched_paths);
            }
            self.persist_current_state_with_snapshot_batch(changed_paths, true, unix_ts())
                .await?;

            return Ok(resolved_version_id);
        }

        let computed_manifest_hash = hash_hex(manifest_payload);
        if computed_manifest_hash != manifest_hash {
            bail!(
                "manifest hash mismatch: expected={manifest_hash} actual={computed_manifest_hash}"
            );
        }

        let manifest = serde_json::from_slice::<ObjectManifest>(manifest_payload)
            .context("invalid replication manifest payload")?;

        if manifest.key != key {
            bail!(
                "replication manifest key mismatch: expected={key} actual={}",
                manifest.key
            );
        }

        for chunk in &manifest.chunks {
            let chunk_path = self
                .storage_pool
                .content_path(StorageContentKind::Chunk, &chunk.hash)?;
            if !fs::try_exists(&chunk_path).await? {
                bail!("manifest references missing chunk hash={}", chunk.hash);
            }

            let metadata = fs::metadata(&chunk_path).await?;
            if metadata.len() != chunk.size_bytes as u64 {
                bail!(
                    "manifest chunk size mismatch hash={} expected={} actual={}",
                    chunk.hash,
                    chunk.size_bytes,
                    metadata.len()
                );
            }
        }

        persist_storage_content(
            &self.storage_pool,
            self.metadata_store.as_ref(),
            StorageContentKind::Manifest,
            manifest_hash,
            manifest_payload,
        )
        .await?;
        self.mark_manifest_locally_owned(manifest_hash).await?;

        let object_id = self
            .object_id_for_key(key)
            .await?
            .unwrap_or_else(generate_object_id);
        let mut index = self
            .load_version_index_by_object_id(&object_id)
            .await?
            .unwrap_or_else(|| empty_version_index(&object_id));

        let resolved_version_id = version_id
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("rep-{}-{}", unix_ts_nanos(), &manifest_hash[..12]));

        if let Some(existing) = index.versions.get(&resolved_version_id) {
            if existing.manifest_hash != manifest_hash {
                bail!(
                    "version id collision for key={key} version_id={resolved_version_id}: different manifest"
                );
            }

            return Ok(resolved_version_id);
        }

        let touched_paths = self
            .current_state_touched_paths_for_object_id(&object_id, key)
            .await?;
        let before_binding = self.current_state_binding(key).await?;
        self.maybe_rotate_snapshot_batch(&touched_paths).await?;

        let record = FileVersionRecord {
            version_id: resolved_version_id.clone(),
            object_id: object_id.clone(),
            manifest_hash: manifest_hash.to_string(),
            logical_path: Some(key.to_string()),
            parent_version_ids: parent_version_ids.to_vec(),
            state,
            created_at_unix: unix_ts(),
            copied_from_object_id: None,
            copied_from_version_id: None,
            copied_from_path: None,
        };

        index.versions.insert(resolved_version_id.clone(), record);

        index.head_version_ids = recompute_head_version_ids(&index);
        index.preferred_head_version_id = choose_preferred_head(&index);

        self.persist_version_index_by_object_id(&object_id, &index)
            .await?;
        let mut changed_paths = self
            .sync_current_state_for_key_from_index(key, &index)
            .await?;
        if self.current_state_binding(key).await? != before_binding {
            changed_paths.extend(touched_paths);
        }
        self.persist_current_state_with_snapshot_batch(changed_paths, true, unix_ts())
            .await?;

        Ok(resolved_version_id)
    }

    pub async fn import_metadata_bundle(&mut self, bundle: &MetadataExportBundle) -> Result<bool> {
        let mut changed = false;
        let mut snapshot_changed_paths = BTreeSet::<String>::new();

        for manifest in &bundle.manifests {
            if manifest.manifest_hash == TOMBSTONE_MANIFEST_HASH {
                continue;
            }

            let computed_manifest_hash = hash_hex(&manifest.manifest_bytes);
            if computed_manifest_hash != manifest.manifest_hash {
                bail!(
                    "metadata manifest hash mismatch: expected={} actual={computed_manifest_hash}",
                    manifest.manifest_hash
                );
            }

            let parsed_manifest: ObjectManifest = serde_json::from_slice(&manifest.manifest_bytes)
                .context("invalid metadata manifest payload")?;

            let manifest_write = persist_storage_content(
                &self.storage_pool,
                self.metadata_store.as_ref(),
                StorageContentKind::Manifest,
                &manifest.manifest_hash,
                &manifest.manifest_bytes,
            )
            .await?;
            changed |= manifest_write.stored;
            self.persist_manifest_summary(&manifest.manifest_hash, &parsed_manifest)
                .await?;
        }

        let mut current_state_changed = false;

        if !bundle.versions.is_empty() {
            let object_id =
                nonempty_object_id(bundle.object_id.clone()).unwrap_or_else(generate_object_id);
            let mut index = self
                .load_version_index_by_object_id(&object_id)
                .await?
                .unwrap_or_else(|| empty_version_index(&object_id));
            let mut index_changed = false;

            for version in &bundle.versions {
                let record = FileVersionRecord {
                    version_id: version.version_id.clone(),
                    object_id: object_id.clone(),
                    manifest_hash: version.manifest_hash.clone(),
                    logical_path: version.logical_path.clone(),
                    parent_version_ids: version.parent_version_ids.clone(),
                    state: version.state.clone(),
                    created_at_unix: version.created_at_unix,
                    copied_from_object_id: version.copied_from_object_id.clone(),
                    copied_from_version_id: version.copied_from_version_id.clone(),
                    copied_from_path: version.copied_from_path.clone(),
                };

                match index.versions.get(&version.version_id) {
                    Some(existing)
                        if existing.manifest_hash == record.manifest_hash
                            && existing.logical_path == record.logical_path
                            && existing.parent_version_ids == record.parent_version_ids
                            && existing.state == record.state
                            && existing.created_at_unix == record.created_at_unix
                            && existing.copied_from_object_id == record.copied_from_object_id
                            && existing.copied_from_version_id == record.copied_from_version_id
                            && existing.copied_from_path == record.copied_from_path => {}
                    Some(_) => {
                        bail!(
                            "metadata version collision for key={} version_id={}",
                            bundle.key,
                            version.version_id
                        );
                    }
                    None => {
                        index.versions.insert(version.version_id.clone(), record);
                        index_changed = true;
                    }
                }
            }

            if index_changed {
                index.head_version_ids = recompute_head_version_ids(&index);
                index.preferred_head_version_id = choose_preferred_head(&index);
                self.persist_version_index_by_object_id(&object_id, &index)
                    .await?;
                changed = true;
            }

            let preferred_logical_path = index
                .preferred_head_version_id
                .as_ref()
                .and_then(|version_id| index.versions.get(version_id))
                .and_then(|record| record.logical_path.as_deref());
            let current_key = preferred_logical_path.unwrap_or(bundle.key.as_str());
            let mut touched_paths = BTreeSet::from([current_key.to_string()]);
            touched_paths.extend(
                self.metadata_store
                    .list_keys_for_object_id(&object_id)
                    .await?
                    .into_iter()
                    .filter(|key| Some(key.as_str()) != preferred_logical_path),
            );
            self.maybe_rotate_snapshot_batch(&touched_paths).await?;
            let before_binding = self.current_state_binding(current_key).await?;
            let mut changed_current_paths = self
                .sync_current_state_for_key_from_index(current_key, &index)
                .await?;
            changed_current_paths.extend(
                self.remove_current_state_bindings_for_object_id_except(
                    &object_id,
                    preferred_logical_path,
                )
                .await?,
            );
            if self.current_state_binding(current_key).await? != before_binding
                || !changed_current_paths.is_empty()
            {
                current_state_changed = true;
                snapshot_changed_paths.extend(touched_paths);
                snapshot_changed_paths.extend(changed_current_paths);
            }
        } else if let Some(manifest_hash) = bundle.current_manifest_hash.as_ref() {
            let object_id =
                nonempty_object_id(bundle.object_id.clone()).unwrap_or_else(generate_object_id);
            let expected_entry = CurrentObjectEntry {
                manifest_hash: manifest_hash.clone(),
                object_id: object_id.clone(),
            };
            if self.current_object_entry(&bundle.key).await? != Some(expected_entry.clone()) {
                let touched_paths = BTreeSet::from([bundle.key.clone()]);
                self.maybe_rotate_snapshot_batch(&touched_paths).await?;
                self.upsert_current_object(&bundle.key, expected_entry)
                    .await?;
                current_state_changed = true;
                snapshot_changed_paths.extend(touched_paths);
            }
        }

        if current_state_changed {
            self.persist_current_state_with_snapshot_batch(snapshot_changed_paths, true, unix_ts())
                .await?;
            changed = true;
        }

        Ok(changed)
    }

    pub async fn import_replication_bundle(
        &mut self,
        bundle: &ReplicationExportBundle,
    ) -> Result<String> {
        let key = bundle
            .logical_path
            .as_deref()
            .unwrap_or(bundle.key.as_str());
        let resolved_version_id = bundle.version_id.clone().unwrap_or_else(|| {
            if bundle.manifest_hash == TOMBSTONE_MANIFEST_HASH {
                format!("rep-{}-tombstone", unix_ts_nanos())
            } else {
                format!("rep-{}-{}", unix_ts_nanos(), &bundle.manifest_hash[..12])
            }
        });
        let source_created_at_unix = bundle.created_at_unix.unwrap_or_else(unix_ts);

        if bundle.manifest_hash != TOMBSTONE_MANIFEST_HASH {
            let computed_manifest_hash = hash_hex(&bundle.manifest_bytes);
            if computed_manifest_hash != bundle.manifest_hash {
                bail!(
                    "manifest hash mismatch: expected={} actual={computed_manifest_hash}",
                    bundle.manifest_hash
                );
            }

            let manifest = serde_json::from_slice::<ObjectManifest>(&bundle.manifest_bytes)
                .context("invalid replication manifest payload")?;

            if manifest.key != key {
                bail!(
                    "replication manifest key mismatch: expected={key} actual={}",
                    manifest.key
                );
            }

            for chunk in &manifest.chunks {
                let chunk_path = self
                    .storage_pool
                    .content_path(StorageContentKind::Chunk, &chunk.hash)?;
                if !fs::try_exists(&chunk_path).await? {
                    bail!("manifest references missing chunk hash={}", chunk.hash);
                }

                let metadata = fs::metadata(&chunk_path).await?;
                if metadata.len() != chunk.size_bytes as u64 {
                    bail!(
                        "manifest chunk size mismatch hash={} expected={} actual={}",
                        chunk.hash,
                        chunk.size_bytes,
                        metadata.len()
                    );
                }
            }

            persist_storage_content(
                &self.storage_pool,
                self.metadata_store.as_ref(),
                StorageContentKind::Manifest,
                &bundle.manifest_hash,
                &bundle.manifest_bytes,
            )
            .await?;
            self.mark_manifest_locally_owned(&bundle.manifest_hash)
                .await?;
        }

        let lineage_choice = self
            .choose_replication_bundle_object_id(
                bundle,
                key,
                &resolved_version_id,
                source_created_at_unix,
            )
            .await?;
        let object_id = lineage_choice.object_id.clone();
        let created_at_unix = if lineage_choice.conflict_recreated
            && bundle.manifest_hash != TOMBSTONE_MANIFEST_HASH
        {
            source_created_at_unix.max(unix_ts()).saturating_add(1)
        } else {
            source_created_at_unix
        };
        let mut index = self
            .load_version_index_by_object_id(&object_id)
            .await?
            .unwrap_or_else(|| empty_version_index(&object_id));

        let record = FileVersionRecord {
            version_id: resolved_version_id.clone(),
            object_id: object_id.clone(),
            manifest_hash: bundle.manifest_hash.clone(),
            logical_path: Some(key.to_string()),
            parent_version_ids: bundle.parent_version_ids.clone(),
            state: bundle.state.clone(),
            created_at_unix,
            copied_from_object_id: bundle.copied_from_object_id.clone(),
            copied_from_version_id: bundle.copied_from_version_id.clone(),
            copied_from_path: bundle.copied_from_path.clone(),
        };

        let pruned_changed_paths = self
            .prune_conflicting_replication_bundle_versions(key, &record)
            .await?;
        let mut touched_paths = self
            .current_state_touched_paths_for_object_id(&object_id, key)
            .await?;
        touched_paths.extend(pruned_changed_paths.iter().cloned());
        let before_binding = self.current_state_binding(key).await?;
        self.maybe_rotate_snapshot_batch(&touched_paths).await?;

        if let Some(existing) = index.versions.get(&resolved_version_id) {
            if !replication_bundle_record_matches(existing, &record) {
                index.versions.insert(resolved_version_id.clone(), record);
                index.head_version_ids = recompute_head_version_ids(&index);
                index.preferred_head_version_id = choose_preferred_head(&index);
                self.persist_version_index_by_object_id(&object_id, &index)
                    .await?;
                let mut changed_paths = pruned_changed_paths.clone();
                changed_paths.extend(
                    self.sync_current_state_for_key_from_index(key, &index)
                        .await?,
                );
                if bundle.selected_is_preferred_head
                    && bundle.manifest_hash == TOMBSTONE_MANIFEST_HASH
                {
                    self.apply_selected_replica_tombstone_current_state(key, bundle)
                        .await?;
                } else if bundle.selected_is_preferred_head {
                    changed_paths.extend(
                        self.promote_current_state_for_key_from_index(key, &index)
                            .await?,
                    );
                }
                if self.current_state_binding(key).await? != before_binding {
                    changed_paths.extend(touched_paths.clone());
                }
                self.persist_current_state_with_snapshot_batch(
                    changed_paths,
                    true,
                    created_at_unix,
                )
                .await?;
                return Ok(resolved_version_id);
            }

            let mut changed_paths = pruned_changed_paths.clone();
            changed_paths.extend(
                self.sync_current_state_for_key_from_index(key, &index)
                    .await?,
            );
            if bundle.selected_is_preferred_head && bundle.manifest_hash == TOMBSTONE_MANIFEST_HASH
            {
                self.apply_selected_replica_tombstone_current_state(key, bundle)
                    .await?;
            } else if bundle.selected_is_preferred_head {
                changed_paths.extend(
                    self.promote_current_state_for_key_from_index(key, &index)
                        .await?,
                );
            }
            if self.current_state_binding(key).await? != before_binding {
                changed_paths.extend(touched_paths.clone());
            }
            self.persist_current_state_with_snapshot_batch(changed_paths, true, created_at_unix)
                .await?;
            return Ok(resolved_version_id);
        }

        index.versions.insert(resolved_version_id.clone(), record);
        index.head_version_ids = recompute_head_version_ids(&index);
        index.preferred_head_version_id = choose_preferred_head(&index);

        self.persist_version_index_by_object_id(&object_id, &index)
            .await?;
        let mut changed_paths = pruned_changed_paths;
        changed_paths.extend(
            self.sync_current_state_for_key_from_index(key, &index)
                .await?,
        );
        if bundle.selected_is_preferred_head && bundle.manifest_hash == TOMBSTONE_MANIFEST_HASH {
            self.apply_selected_replica_tombstone_current_state(key, bundle)
                .await?;
        } else if bundle.selected_is_preferred_head {
            changed_paths.extend(
                self.promote_current_state_for_key_from_index(key, &index)
                    .await?,
            );
        }
        if self.current_state_binding(key).await? != before_binding {
            changed_paths.extend(touched_paths);
        }
        self.persist_current_state_with_snapshot_batch(changed_paths, true, created_at_unix)
            .await?;

        Ok(resolved_version_id)
    }

    pub async fn drop_replica_subject(
        &mut self,
        key: &str,
        version_id: Option<&str>,
    ) -> Result<bool> {
        let Some(version_id) = version_id else {
            return Ok(false);
        };

        let Some(object_id) = self.object_id_for_key(key).await? else {
            return Ok(false);
        };

        let Some(mut index) = self.load_version_index_by_object_id(&object_id).await? else {
            return Ok(false);
        };

        if index.versions.remove(version_id).is_none() {
            return Ok(false);
        }

        let touched_paths = self
            .current_state_touched_paths_for_object_id(&object_id, key)
            .await?;
        let before_binding = self.current_state_binding(key).await?;
        self.maybe_rotate_snapshot_batch(&touched_paths).await?;
        index.head_version_ids = recompute_head_version_ids(&index);
        index.preferred_head_version_id = choose_preferred_head(&index);

        self.persist_version_index_by_object_id(&object_id, &index)
            .await?;
        let mut changed_paths = self
            .sync_current_state_for_key_from_index(key, &index)
            .await?;
        if self.current_state_binding(key).await? != before_binding {
            changed_paths.extend(touched_paths);
        }
        self.persist_current_state_with_snapshot_batch(changed_paths, true, unix_ts())
            .await?;

        Ok(true)
    }

    pub async fn has_reconcile_marker(
        &self,
        source_node_id: &str,
        key: &str,
        source_version_id: &str,
    ) -> Result<bool> {
        self.metadata_store
            .has_reconcile_marker(source_node_id, key, source_version_id)
            .await
    }

    pub async fn mark_reconciled(
        &self,
        source_node_id: &str,
        key: &str,
        source_version_id: &str,
        local_version_id: Option<&str>,
    ) -> Result<()> {
        let marker = ReconcileMarker {
            source_node_id: source_node_id.to_string(),
            key: key.to_string(),
            source_version_id: source_version_id.to_string(),
            local_version_id: local_version_id.map(ToString::to_string),
            imported_at_unix: unix_ts(),
        };
        self.metadata_store.mark_reconciled(&marker).await
    }

    pub async fn list_provisional_versions(&self) -> Result<Vec<ReconcileVersionEntry>> {
        let mut output = Vec::new();
        let mut paths_by_object_id: HashMap<String, Vec<String>> = HashMap::new();
        let snapshot = self.metadata_store.load_current_state().await?;
        for (path, object_id) in &snapshot.object_ids {
            paths_by_object_id
                .entry(object_id.clone())
                .or_default()
                .push(path.clone());
        }

        for index in self.load_all_version_indexes().await? {
            for record in index.versions.values() {
                if record.state != VersionConsistencyState::Provisional {
                    continue;
                }

                if let Some(paths) = paths_by_object_id.get(&record.object_id) {
                    for key in paths {
                        output.push(ReconcileVersionEntry {
                            key: key.clone(),
                            version_id: record.version_id.clone(),
                            manifest_hash: record.manifest_hash.clone(),
                            parent_version_ids: record.parent_version_ids.clone(),
                            state: record.state.clone(),
                            created_at_unix: record.created_at_unix,
                        });
                    }
                }
            }
        }

        output.sort_by(|a, b| {
            a.key
                .cmp(&b.key)
                .then_with(|| a.created_at_unix.cmp(&b.created_at_unix))
                .then_with(|| a.version_id.cmp(&b.version_id))
        });

        Ok(output)
    }

    async fn load_manifest_by_hash(&self, manifest_hash: &str) -> Result<Option<ObjectManifest>> {
        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(None);
        }

        let manifest_path = self
            .storage_pool
            .content_path(StorageContentKind::Manifest, manifest_hash)?;
        if !fs::try_exists(&manifest_path).await? {
            return Ok(None);
        }

        let payload = fs::read(&manifest_path).await?;
        let manifest = serde_json::from_slice::<ObjectManifest>(&payload)
            .with_context(|| format!("invalid manifest {}", manifest_path.display()))?;
        Ok(Some(manifest))
    }

    async fn load_manifest_payload_by_hash(&self, manifest_hash: &str) -> Result<Option<Vec<u8>>> {
        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(None);
        }

        let manifest_path = self
            .storage_pool
            .content_path(StorageContentKind::Manifest, manifest_hash)?;
        if !fs::try_exists(&manifest_path).await? {
            return Ok(None);
        }
        Ok(Some(fs::read(&manifest_path).await?))
    }

    async fn local_chunk_matches_ref(&self, chunk: &ChunkRef) -> Result<bool> {
        Ok(matches!(
            validate_chunk_path_integrity(
                &self
                    .storage_pool
                    .content_path(StorageContentKind::Chunk, &chunk.hash)?,
                &chunk.hash,
                chunk.size_bytes,
            )
            .await?,
            LocalChunkIntegrity::Valid
        ))
    }

    async fn clone_manifest_for_key(&self, manifest_hash: &str, key: &str) -> Result<String> {
        let Some(mut manifest) = self.load_manifest_by_hash(manifest_hash).await? else {
            bail!("missing manifest for hash={manifest_hash}");
        };
        manifest.key = key.to_string();

        let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
        let cloned_manifest_hash = hash_hex(&manifest_bytes);
        persist_storage_content(
            &self.storage_pool,
            self.metadata_store.as_ref(),
            StorageContentKind::Manifest,
            &cloned_manifest_hash,
            &manifest_bytes,
        )
        .await?;
        self.mark_manifest_locally_owned(&cloned_manifest_hash)
            .await?;

        Ok(cloned_manifest_hash)
    }

    async fn read_object_by_manifest_hash(
        &self,
        manifest_hash: &str,
    ) -> std::result::Result<Bytes, StoreReadError> {
        let Some(manifest) = self
            .load_manifest_by_hash(manifest_hash)
            .await
            .map_err(StoreReadError::Internal)?
        else {
            return Err(StoreReadError::Corrupt(format!(
                "manifest missing for hash={manifest_hash}"
            )));
        };

        let mut assembled = BytesMut::with_capacity(manifest.total_size_bytes);

        for chunk in manifest.chunks {
            let chunk_path = self
                .storage_pool
                .content_path(StorageContentKind::Chunk, &chunk.hash)
                .map_err(StoreReadError::Internal)?;
            if !fs::try_exists(&chunk_path)
                .await
                .map_err(|err| StoreReadError::Internal(err.into()))?
            {
                return Err(StoreReadError::Corrupt(format!(
                    "missing chunk hash={}",
                    chunk.hash
                )));
            }

            let payload = fs::read(&chunk_path)
                .await
                .map_err(|err| StoreReadError::Internal(err.into()))?;

            if payload.len() != chunk.size_bytes {
                return Err(StoreReadError::Corrupt(format!(
                    "size mismatch for chunk hash={} expected={} actual={}",
                    chunk.hash,
                    chunk.size_bytes,
                    payload.len()
                )));
            }

            let actual_hash = hash_hex(&payload);
            if actual_hash != chunk.hash {
                return Err(StoreReadError::Corrupt(format!(
                    "hash mismatch for chunk expected={} actual={}",
                    chunk.hash, actual_hash
                )));
            }

            assembled.extend_from_slice(&payload);
        }

        if assembled.len() != manifest.total_size_bytes {
            return Err(StoreReadError::Corrupt(format!(
                "assembled payload size mismatch key={} expected={} actual={}",
                manifest.key,
                manifest.total_size_bytes,
                assembled.len()
            )));
        }

        Ok(assembled.freeze())
    }

    #[cfg(test)]
    pub(crate) async fn persist_media_cache_record(
        &self,
        metadata: &CachedMediaMetadata,
    ) -> Result<()> {
        persist_media_cache_record_with_payload(
            &self.media_thumbnails_dir,
            self.metadata_store.as_ref(),
            metadata,
            None,
        )
        .await
    }

    pub fn media_thumbnail_path(&self, content_fingerprint: &str, profile: &str) -> PathBuf {
        self.media_thumbnails_dir
            .join(content_fingerprint)
            .join(format!("{profile}.jpg"))
    }

    pub async fn describe_object(
        &self,
        key: &str,
        snapshot_id: Option<&str>,
        version_id: Option<&str>,
        read_mode: ObjectReadMode,
    ) -> std::result::Result<ObjectReadDescriptor, StoreReadError> {
        let manifest_hash = self
            .resolve_manifest_hash_for_key(key, snapshot_id, version_id, read_mode)
            .await?;
        let Some(manifest) = self
            .load_manifest_by_hash(&manifest_hash)
            .await
            .map_err(StoreReadError::Internal)?
        else {
            return Err(StoreReadError::Corrupt(format!(
                "manifest missing for hash={manifest_hash}"
            )));
        };

        Ok(ObjectReadDescriptor {
            manifest_hash,
            total_size_bytes: manifest.total_size_bytes,
        })
    }

    pub async fn describe_history_object(
        &self,
        source_object_id: &str,
        source_path: &str,
        version_id: &str,
    ) -> std::result::Result<ObjectReadDescriptor, StoreReadError> {
        let manifest_hash = self
            .store_history_inspector()
            .history_source_manifest_hash(source_object_id, source_path, version_id)
            .await
            .map_err(StoreReadError::Internal)?
            .ok_or(StoreReadError::NotFound)?;
        let Some(manifest) = self
            .load_manifest_by_hash(&manifest_hash)
            .await
            .map_err(StoreReadError::Internal)?
        else {
            return Err(StoreReadError::Corrupt(format!(
                "manifest missing for hash={manifest_hash}"
            )));
        };

        Ok(ObjectReadDescriptor {
            manifest_hash,
            total_size_bytes: manifest.total_size_bytes,
        })
    }

    #[allow(dead_code)]
    pub async fn read_object_range_by_manifest_hash(
        &self,
        manifest_hash: &str,
        start: usize,
        end_exclusive: usize,
    ) -> std::result::Result<Bytes, StoreReadError> {
        if start > end_exclusive {
            return Err(StoreReadError::Internal(anyhow::anyhow!(
                "invalid range start={start} end={end_exclusive}"
            )));
        }

        let Some(manifest) = self
            .load_manifest_by_hash(manifest_hash)
            .await
            .map_err(StoreReadError::Internal)?
        else {
            return Err(StoreReadError::Corrupt(format!(
                "manifest missing for hash={manifest_hash}"
            )));
        };

        if end_exclusive > manifest.total_size_bytes {
            return Err(StoreReadError::Internal(anyhow::anyhow!(
                "range end_exclusive={end_exclusive} exceeds object size={}",
                manifest.total_size_bytes
            )));
        }
        if start == end_exclusive {
            return Ok(Bytes::new());
        }

        let mut assembled = BytesMut::with_capacity(end_exclusive.saturating_sub(start));
        let mut offset = 0usize;

        for chunk in manifest.chunks {
            let chunk_end = offset.saturating_add(chunk.size_bytes);
            if chunk_end <= start {
                offset = chunk_end;
                continue;
            }
            if offset >= end_exclusive {
                break;
            }

            let chunk_path = self
                .storage_pool
                .content_path(StorageContentKind::Chunk, &chunk.hash)
                .map_err(StoreReadError::Internal)?;
            if !fs::try_exists(&chunk_path)
                .await
                .map_err(|err| StoreReadError::Internal(err.into()))?
            {
                return Err(StoreReadError::Corrupt(format!(
                    "missing chunk hash={}",
                    chunk.hash
                )));
            }

            let payload = fs::read(&chunk_path)
                .await
                .map_err(|err| StoreReadError::Internal(err.into()))?;
            if payload.len() != chunk.size_bytes {
                return Err(StoreReadError::Corrupt(format!(
                    "size mismatch for chunk hash={} expected={} actual={}",
                    chunk.hash,
                    chunk.size_bytes,
                    payload.len()
                )));
            }

            let actual_hash = hash_hex(&payload);
            if actual_hash != chunk.hash {
                return Err(StoreReadError::Corrupt(format!(
                    "hash mismatch for chunk expected={} actual={}",
                    chunk.hash, actual_hash
                )));
            }

            let slice_start = start.saturating_sub(offset);
            let slice_end = std::cmp::min(payload.len(), end_exclusive.saturating_sub(offset));
            if slice_start < slice_end {
                assembled.extend_from_slice(&payload[slice_start..slice_end]);
            }
            offset = chunk_end;
        }

        if assembled.len() != end_exclusive.saturating_sub(start) {
            return Err(StoreReadError::Corrupt(format!(
                "assembled range size mismatch expected={} actual={}",
                end_exclusive.saturating_sub(start),
                assembled.len()
            )));
        }

        Ok(assembled.freeze())
    }

    pub async fn plan_object_range_by_manifest_hash(
        &self,
        manifest_hash: &str,
        start: usize,
        end_exclusive: usize,
    ) -> std::result::Result<ObjectStreamPlan, StoreReadError> {
        if start > end_exclusive {
            return Err(StoreReadError::Internal(anyhow::anyhow!(
                "invalid range start={start} end={end_exclusive}"
            )));
        }

        let Some(manifest) = self
            .load_manifest_by_hash(manifest_hash)
            .await
            .map_err(StoreReadError::Internal)?
        else {
            return Err(StoreReadError::Corrupt(format!(
                "manifest missing for hash={manifest_hash}"
            )));
        };

        if end_exclusive > manifest.total_size_bytes {
            return Err(StoreReadError::Internal(anyhow::anyhow!(
                "range end_exclusive={end_exclusive} exceeds object size={}",
                manifest.total_size_bytes
            )));
        }

        let mut planned = Vec::new();
        let mut planned_size = 0usize;
        let mut offset = 0usize;

        for chunk in manifest.chunks {
            let chunk_end = offset.saturating_add(chunk.size_bytes);
            if chunk_end <= start {
                offset = chunk_end;
                continue;
            }
            if offset >= end_exclusive {
                break;
            }

            let chunk_path = self
                .storage_pool
                .content_path(StorageContentKind::Chunk, &chunk.hash)
                .map_err(StoreReadError::Internal)?;
            let metadata = fs::metadata(&chunk_path).await.map_err(|err| {
                if err.kind() == std::io::ErrorKind::NotFound {
                    StoreReadError::Corrupt(format!("missing chunk hash={}", chunk.hash))
                } else {
                    StoreReadError::Internal(err.into())
                }
            })?;
            if metadata.len() != chunk.size_bytes as u64 {
                return Err(StoreReadError::Corrupt(format!(
                    "size mismatch for chunk hash={} expected={} actual={}",
                    chunk.hash,
                    chunk.size_bytes,
                    metadata.len()
                )));
            }
            let is_valid = self
                .local_chunk_matches_ref(&chunk)
                .await
                .map_err(StoreReadError::Internal)?;
            if !is_valid {
                return Err(StoreReadError::Corrupt(format!(
                    "hash mismatch for chunk expected={}",
                    chunk.hash
                )));
            }

            let slice_start = start.saturating_sub(offset);
            let slice_end = std::cmp::min(chunk.size_bytes, end_exclusive.saturating_sub(offset));
            if slice_start < slice_end {
                let len = slice_end - slice_start;
                planned_size = planned_size.saturating_add(len);
                planned.push(ObjectStreamChunkPlan {
                    hash: chunk.hash,
                    path: chunk_path,
                    start: slice_start,
                    len,
                });
            }

            offset = chunk_end;
        }

        if planned_size != end_exclusive.saturating_sub(start) {
            return Err(StoreReadError::Corrupt(format!(
                "planned range size mismatch expected={} actual={planned_size}",
                end_exclusive.saturating_sub(start)
            )));
        }

        Ok(ObjectStreamPlan { chunks: planned })
    }

    pub async fn missing_chunks_for_manifest_range(
        &self,
        manifest_hash: &str,
        start: usize,
        end_exclusive: usize,
    ) -> std::result::Result<Vec<ReplicationChunkInfo>, StoreReadError> {
        if start > end_exclusive {
            return Err(StoreReadError::Internal(anyhow::anyhow!(
                "invalid range start={start} end={end_exclusive}"
            )));
        }

        let Some(manifest) = self
            .load_manifest_by_hash(manifest_hash)
            .await
            .map_err(StoreReadError::Internal)?
        else {
            return Err(StoreReadError::Corrupt(format!(
                "manifest missing for hash={manifest_hash}"
            )));
        };

        if end_exclusive > manifest.total_size_bytes {
            return Err(StoreReadError::Internal(anyhow::anyhow!(
                "range end_exclusive={end_exclusive} exceeds object size={}",
                manifest.total_size_bytes
            )));
        }

        let mut missing = Vec::new();
        let mut offset = 0usize;

        for chunk in manifest.chunks {
            let chunk_end = offset.saturating_add(chunk.size_bytes);
            if chunk_end <= start {
                offset = chunk_end;
                continue;
            }
            if offset >= end_exclusive {
                break;
            }

            let chunk_path = self
                .storage_pool
                .content_path(StorageContentKind::Chunk, &chunk.hash)
                .map_err(StoreReadError::Internal)?;
            let is_missing = match fs::metadata(&chunk_path).await {
                Ok(metadata) if metadata.len() == chunk.size_bytes as u64 => !self
                    .local_chunk_matches_ref(&chunk)
                    .await
                    .map_err(StoreReadError::Internal)?,
                Ok(_) => true,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => true,
                Err(err) => return Err(StoreReadError::Internal(err.into())),
            };

            if is_missing {
                missing.push(ReplicationChunkInfo {
                    hash: chunk.hash,
                    size_bytes: chunk.size_bytes,
                });
            }

            offset = chunk_end;
        }

        Ok(missing)
    }

    pub async fn chunk_hashes_for_manifest_range(
        &self,
        manifest_hash: &str,
        start: usize,
        end_exclusive: usize,
    ) -> std::result::Result<Vec<String>, StoreReadError> {
        if start > end_exclusive {
            return Err(StoreReadError::Internal(anyhow::anyhow!(
                "invalid range start={start} end={end_exclusive}"
            )));
        }

        let Some(manifest) = self
            .load_manifest_by_hash(manifest_hash)
            .await
            .map_err(StoreReadError::Internal)?
        else {
            return Err(StoreReadError::Corrupt(format!(
                "manifest missing for hash={manifest_hash}"
            )));
        };

        if end_exclusive > manifest.total_size_bytes {
            return Err(StoreReadError::Internal(anyhow::anyhow!(
                "range end_exclusive={end_exclusive} exceeds object size={}",
                manifest.total_size_bytes
            )));
        }

        let mut hashes = Vec::new();
        let mut offset = 0usize;

        for chunk in manifest.chunks {
            let chunk_end = offset.saturating_add(chunk.size_bytes);
            if chunk_end <= start {
                offset = chunk_end;
                continue;
            }
            if offset >= end_exclusive {
                break;
            }
            hashes.push(chunk.hash);
            offset = chunk_end;
        }

        Ok(hashes)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub async fn get_object(
        &self,
        key: &str,
        snapshot_id: Option<&str>,
        version_id: Option<&str>,
        read_mode: ObjectReadMode,
    ) -> std::result::Result<Bytes, StoreReadError> {
        let manifest_hash = self
            .resolve_manifest_hash_for_key(key, snapshot_id, version_id, read_mode)
            .await?;
        self.read_object_by_manifest_hash(&manifest_hash).await
    }

    pub async fn tombstone_subtree(
        &mut self,
        key: &str,
        options: PutOptions,
    ) -> Result<Vec<TombstonePathResult>> {
        if key.trim().is_empty() {
            bail!("recursive delete key must not be empty");
        }
        if !options.parent_version_ids.is_empty() {
            bail!("recursive delete does not support explicit parent versions");
        }
        if options.explicit_version_id.is_some() {
            bail!("recursive delete does not support explicit version ids");
        }

        let normalized_root = key.trim_end_matches('/');
        let marker_root = format!("{normalized_root}/");
        let mut targets = BTreeSet::new();

        let snapshot = self.metadata_store.load_current_state().await?;
        for existing_key in snapshot.objects.keys() {
            if existing_key == normalized_root
                || existing_key == &marker_root
                || existing_key.starts_with(&marker_root)
            {
                targets.insert(existing_key.clone());
            }
        }

        // Preserve tombstone semantics even when the subtree is already absent.
        if targets.is_empty() {
            targets.insert(key.to_string());
        } else {
            targets.insert(marker_root);
        }

        let touched_paths = targets.clone();
        let mut before_bindings = HashMap::with_capacity(touched_paths.len());
        for path in &touched_paths {
            before_bindings.insert(path.clone(), self.current_state_binding(path).await?);
        }
        if options.create_snapshot {
            self.maybe_rotate_snapshot_batch(&touched_paths).await?;
        }
        let mut results = Vec::with_capacity(targets.len());
        let mut per_path_options = options.clone();
        per_path_options.create_snapshot = false;
        for target in targets {
            results.push(
                self.tombstone_object_single(&target, per_path_options.clone())
                    .await?,
            );
        }

        if options.create_snapshot && !results.is_empty() {
            let changed_paths = self.changed_paths_after_bindings(&before_bindings).await?;
            if !changed_paths.is_empty() {
                self.record_snapshot_batch(changed_paths, unix_ts()).await?;
            }
        }

        Ok(results)
    }

    pub async fn tombstone_object(&mut self, key: &str, options: PutOptions) -> Result<String> {
        Ok(self
            .tombstone_object_with_identity(key, options)
            .await?
            .version_id)
    }

    pub async fn tombstone_object_with_identity(
        &mut self,
        key: &str,
        options: PutOptions,
    ) -> Result<TombstonePathResult> {
        self.tombstone_object_single(key, options).await
    }

    /// Tombstones an object and its XMP sidecar, returning every affected path.
    ///
    /// The additional result lets callers publish replication and data-change
    /// events for the sidecar rather than hiding a namespace mutation behind a
    /// media-only API result.
    pub async fn tombstone_object_with_companions(
        &mut self,
        key: &str,
        options: PutOptions,
    ) -> Result<Vec<TombstonePathResult>> {
        let mut deleted = vec![self.tombstone_object_single(key, options.clone()).await?];

        if is_sidecar_key(key) {
            return Ok(deleted);
        }

        let sidecar_key = sidecar_key_for_media(key);
        if self.current_object_entry(&sidecar_key).await?.is_none() {
            return Ok(deleted);
        }

        let mut sidecar_options = options;
        sidecar_options.parent_version_ids.clear();
        sidecar_options.explicit_version_id = None;
        deleted.push(Box::pin(self.tombstone_object_single(&sidecar_key, sidecar_options)).await?);
        Ok(deleted)
    }

    async fn tombstone_object_single(
        &mut self,
        key: &str,
        options: PutOptions,
    ) -> Result<TombstonePathResult> {
        let object_id = self
            .object_id_for_key(key)
            .await?
            .unwrap_or_else(generate_object_id);
        let mut index = self
            .load_version_index_by_object_id(&object_id)
            .await?
            .unwrap_or_else(|| empty_version_index(&object_id));

        let parent_version_ids = if options.parent_version_ids.is_empty() {
            if options.inherit_preferred_parent {
                index
                    .preferred_head_version_id
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            }
        } else {
            options.parent_version_ids.clone()
        };

        for parent in &parent_version_ids {
            if !index.versions.contains_key(parent) {
                bail!("parent version does not exist for key={key}: {parent}");
            }
        }

        let version_id = options
            .explicit_version_id
            .clone()
            .unwrap_or_else(|| format!("tomb-{}", unix_ts_nanos()));

        if let Some(existing) = index.versions.get(&version_id) {
            if existing.manifest_hash != TOMBSTONE_MANIFEST_HASH {
                bail!(
                    "version id collision for key={key} version_id={version_id}: different manifest"
                );
            }

            let touched_paths = self
                .current_state_touched_paths_for_object_id(&object_id, key)
                .await?;
            let before_binding = self.current_state_binding(key).await?;
            if options.create_snapshot {
                self.maybe_rotate_snapshot_batch(&touched_paths).await?;
            }
            let mut changed_paths = self
                .sync_current_state_for_key_from_index(key, &index)
                .await?;
            if self.current_state_binding(key).await? != before_binding {
                changed_paths.extend(touched_paths);
            }
            let _snapshot_id = if self
                .persist_current_state_with_snapshot_batch(
                    changed_paths,
                    options.create_snapshot,
                    unix_ts(),
                )
                .await?
                .is_some()
            {
                version_id.clone()
            } else {
                format!("snap-skipped-{version_id}")
            };

            return Ok(TombstonePathResult {
                path: key.to_string(),
                object_id,
                version_id: existing.version_id.clone(),
            });
        }

        let record = FileVersionRecord {
            version_id: version_id.clone(),
            object_id: object_id.clone(),
            manifest_hash: TOMBSTONE_MANIFEST_HASH.to_string(),
            logical_path: Some(key.to_string()),
            parent_version_ids: parent_version_ids.clone(),
            state: options.state.clone(),
            created_at_unix: unix_ts(),
            copied_from_object_id: None,
            copied_from_version_id: None,
            copied_from_path: None,
        };
        let touched_paths = self
            .current_state_touched_paths_for_object_id(&object_id, key)
            .await?;
        let before_binding = self.current_state_binding(key).await?;
        if options.create_snapshot {
            self.maybe_rotate_snapshot_batch(&touched_paths).await?;
        }

        index.versions.insert(version_id.clone(), record);

        let mut heads: HashSet<String> = index.head_version_ids.into_iter().collect();
        for parent in &parent_version_ids {
            heads.remove(parent);
        }
        heads.insert(version_id.clone());

        index.head_version_ids = heads.into_iter().collect();
        index.head_version_ids.sort();
        index.preferred_head_version_id = choose_preferred_head(&index);

        self.persist_version_index_by_object_id(&object_id, &index)
            .await?;
        let mut changed_paths = self
            .sync_current_state_for_key_from_index(key, &index)
            .await?;
        if self.current_state_binding(key).await? != before_binding {
            changed_paths.extend(touched_paths);
        }
        self.persist_current_state_with_snapshot_batch(
            changed_paths,
            options.create_snapshot,
            unix_ts(),
        )
        .await?;

        Ok(TombstonePathResult {
            path: key.to_string(),
            object_id,
            version_id,
        })
    }

    pub async fn rename_object_path(
        &mut self,
        from_path: &str,
        to_path: &str,
        overwrite: bool,
    ) -> Result<PathMutationResult> {
        if from_path == to_path {
            return Ok(PathMutationResult::Applied);
        }

        let Some(source_entry) = self.current_object_entry(from_path).await? else {
            return Ok(PathMutationResult::SourceMissing);
        };
        let object_id = source_entry.object_id;

        if self.current_object_entry(to_path).await?.is_some() {
            if !overwrite {
                return Ok(PathMutationResult::TargetExists);
            }
            return Ok(PathMutationResult::TargetExists);
        }

        let sidecar_mutation = self
            .prepare_sidecar_path_mutation(from_path, to_path, overwrite)
            .await?;
        if matches!(sidecar_mutation, SidecarPathMutation::TargetExists) {
            return Ok(PathMutationResult::TargetExists);
        }

        let Some(mut index) = self.load_version_index_by_object_id(&object_id).await? else {
            return Ok(PathMutationResult::SourceMissing);
        };
        let Some(source_head_version_id) = index.preferred_head_version_id.clone() else {
            return Ok(PathMutationResult::SourceMissing);
        };
        let Some(source_head) = index.versions.get(&source_head_version_id).cloned() else {
            return Ok(PathMutationResult::SourceMissing);
        };

        if source_head.manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(PathMutationResult::SourceMissing);
        }

        let touched_paths = BTreeSet::from([from_path.to_string(), to_path.to_string()]);
        self.maybe_rotate_snapshot_batch(&touched_paths).await?;

        let renamed_manifest_hash = self
            .clone_manifest_for_key(&source_head.manifest_hash, to_path)
            .await?;
        let renamed_version_id =
            format!("ren-{}-{}", unix_ts_nanos(), &renamed_manifest_hash[..12]);
        let source_head_version_id = source_head.version_id.clone();

        index.versions.insert(
            renamed_version_id.clone(),
            FileVersionRecord {
                version_id: renamed_version_id.clone(),
                object_id: object_id.clone(),
                manifest_hash: renamed_manifest_hash.clone(),
                logical_path: Some(to_path.to_string()),
                parent_version_ids: vec![source_head_version_id.clone()],
                state: source_head.state.clone(),
                created_at_unix: unix_ts(),
                copied_from_object_id: None,
                copied_from_version_id: None,
                copied_from_path: None,
            },
        );
        let mut heads: HashSet<String> = index.head_version_ids.into_iter().collect();
        heads.remove(&source_head.version_id);
        heads.insert(renamed_version_id);
        index.head_version_ids = heads.into_iter().collect();
        index.head_version_ids.sort();
        index.preferred_head_version_id = choose_preferred_head(&index);
        self.persist_version_index_by_object_id(&object_id, &index)
            .await?;

        self.remove_current_object(from_path).await?;
        self.upsert_current_object(
            to_path,
            CurrentObjectEntry {
                manifest_hash: renamed_manifest_hash,
                object_id,
            },
        )
        .await?;

        let tombstone_object_id = generate_object_id();
        let tombstone_version_id = format!("rename-tomb-{}", unix_ts_nanos());
        let tombstone_record = FileVersionRecord {
            version_id: tombstone_version_id.clone(),
            object_id: tombstone_object_id.clone(),
            manifest_hash: TOMBSTONE_MANIFEST_HASH.to_string(),
            logical_path: Some(from_path.to_string()),
            parent_version_ids: vec![source_head_version_id.clone()],
            state: source_head.state,
            created_at_unix: unix_ts(),
            copied_from_object_id: Some(index.object_id.clone()),
            copied_from_version_id: Some(source_head_version_id),
            copied_from_path: Some(from_path.to_string()),
        };
        let mut tombstone_index = empty_version_index(&tombstone_object_id);
        tombstone_index
            .versions
            .insert(tombstone_version_id.clone(), tombstone_record);
        tombstone_index.head_version_ids = vec![tombstone_version_id];
        tombstone_index.preferred_head_version_id = choose_preferred_head(&tombstone_index);
        self.persist_version_index_by_object_id(&tombstone_object_id, &tombstone_index)
            .await?;

        self.persist_current_state_with_snapshot_batch(touched_paths, true, unix_ts())
            .await?;

        // Labels live outside the media bytes in a sidecar keyed by path
        // (`storage/gallery_labels.rs`), so renaming the media alone would
        // silently drop them and leave the sidecar orphaned at the old path.
        // The media object already landed at `to_path` above, so the sidecar's
        // own ingest hook has a projection row to write into rather than
        // no-op'ing against one that does not exist yet.
        match sidecar_mutation {
            SidecarPathMutation::Ready {
                from: sidecar_from,
                to: sidecar_to,
            } => {
                let result =
                    Box::pin(self.rename_object_path(&sidecar_from, &sidecar_to, overwrite))
                        .await?;
                if result != PathMutationResult::Applied {
                    bail!(
                        "sidecar rename {sidecar_from} -> {sidecar_to} did not apply after its media moved: {result:?}"
                    );
                }
            }
            SidecarPathMutation::ClearTarget { target } => {
                self.tombstone_object(&target, PutOptions::default())
                    .await
                    .with_context(|| {
                        format!(
                            "failed clearing the stale destination sidecar {target} after renaming {from_path} -> {to_path}"
                        )
                    })?;
            }
            SidecarPathMutation::Absent | SidecarPathMutation::TargetExists => {}
        }

        Ok(PathMutationResult::Applied)
    }

    pub async fn copy_object_path(
        &mut self,
        from_path: &str,
        to_path: &str,
        overwrite: bool,
    ) -> Result<PathMutationResult> {
        if from_path == to_path {
            return Ok(PathMutationResult::Applied);
        }

        let Some(source_object_id) = self.object_id_for_key(from_path).await? else {
            return Ok(PathMutationResult::SourceMissing);
        };

        if self.current_object_entry(to_path).await?.is_some() && !overwrite {
            return Ok(PathMutationResult::TargetExists);
        }

        let sidecar_mutation = self
            .prepare_sidecar_path_mutation(from_path, to_path, overwrite)
            .await?;
        if matches!(sidecar_mutation, SidecarPathMutation::TargetExists) {
            return Ok(PathMutationResult::TargetExists);
        }

        let Some(source_index) = self
            .load_version_index_by_object_id(&source_object_id)
            .await?
        else {
            return Ok(PathMutationResult::SourceMissing);
        };
        let Some(source_head_version_id) = source_index.preferred_head_version_id.clone() else {
            return Ok(PathMutationResult::SourceMissing);
        };
        let Some(source_head) = source_index.versions.get(&source_head_version_id) else {
            return Ok(PathMutationResult::SourceMissing);
        };

        if source_head.manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(PathMutationResult::SourceMissing);
        }

        let touched_paths = BTreeSet::from([to_path.to_string()]);
        self.maybe_rotate_snapshot_batch(&touched_paths).await?;

        let copied_manifest_hash = self
            .clone_manifest_for_key(&source_head.manifest_hash, to_path)
            .await?;
        let result = self
            .persist_copied_version_to_target(
                from_path,
                to_path,
                copied_manifest_hash,
                Some(source_object_id),
                Some(source_head.version_id.clone()),
                source_head.state.clone(),
                "copy",
                true,
            )
            .await?;
        if !matches!(result, PathMutationResult::Applied) {
            return Ok(result);
        }

        // See the matching comment in `rename_object_path`: the sidecar has to
        // be copied alongside the media so the label survives, and it has to
        // happen after the media landed at `to_path` so the ingest hook has a
        // projection row to write into.
        match sidecar_mutation {
            SidecarPathMutation::Ready {
                from: sidecar_from,
                to: sidecar_to,
            } => {
                let result =
                    Box::pin(self.copy_object_path(&sidecar_from, &sidecar_to, overwrite)).await?;
                if result != PathMutationResult::Applied {
                    bail!(
                        "sidecar copy {sidecar_from} -> {sidecar_to} did not apply after its media copied: {result:?}"
                    );
                }
            }
            SidecarPathMutation::ClearTarget { target } => {
                self.tombstone_object(&target, PutOptions::default())
                    .await
                    .with_context(|| {
                        format!(
                            "failed clearing the stale destination sidecar {target} after copying {from_path} -> {to_path}"
                        )
                    })?;
            }
            SidecarPathMutation::Absent | SidecarPathMutation::TargetExists => {}
        }

        Ok(PathMutationResult::Applied)
    }

    /// Checks whether an existing XMP companion can follow a media path mutation.
    ///
    /// A predictable conflict must be found before the media mutation is
    /// committed. An unexpected companion error after that point is still
    /// returned so callers can reconcile the partial mutation rather than being
    /// told a labelled media operation succeeded without its sidecar.
    async fn prepare_sidecar_path_mutation(
        &self,
        from_path: &str,
        to_path: &str,
        overwrite: bool,
    ) -> Result<SidecarPathMutation> {
        let from = sidecar_key_for_media(from_path);
        let to = sidecar_key_for_media(to_path);
        let source_exists = self.current_object_entry(&from).await?.is_some();
        let target_exists = self.current_object_entry(&to).await?.is_some();

        match (source_exists, target_exists, overwrite) {
            (false, true, true) => Ok(SidecarPathMutation::ClearTarget { target: to }),
            (false, _, _) => Ok(SidecarPathMutation::Absent),
            (true, true, false) => Ok(SidecarPathMutation::TargetExists),
            (true, _, _) => Ok(SidecarPathMutation::Ready { from, to }),
        }
    }

    pub async fn restore_snapshot_path(
        &mut self,
        snapshot_id: &str,
        from_path: &str,
        to_path: &str,
        recursive: bool,
        overwrite: bool,
    ) -> Result<SnapshotRestoreMutationResult> {
        let Some(snapshot_manifest) = self
            .metadata_store
            .load_snapshot_manifest(snapshot_id)
            .await?
        else {
            return Ok(SnapshotRestoreMutationResult::SourceMissing);
        };
        let snapshot_state = SnapshotObjectState {
            created_at_unix: snapshot_manifest.created_at_unix,
            objects: snapshot_manifest.objects,
            object_ids: snapshot_manifest.object_ids,
        };

        if recursive {
            let mut source_paths: Vec<String> = snapshot_state
                .objects
                .keys()
                .filter(|candidate| *candidate == from_path || candidate.starts_with(from_path))
                .cloned()
                .collect();
            source_paths.sort();
            if source_paths.is_empty() {
                return Ok(SnapshotRestoreMutationResult::SourceMissing);
            }

            if from_path != to_path
                && let Some(conflict_path) = self
                    .metadata_store
                    .load_current_state()
                    .await?
                    .object_ids
                    .into_keys()
                    .find(|candidate| candidate == to_path || candidate.starts_with(to_path))
            {
                if !overwrite {
                    return Ok(SnapshotRestoreMutationResult::TargetExists {
                        path: conflict_path,
                    });
                }
                return Ok(SnapshotRestoreMutationResult::TargetExists {
                    path: conflict_path,
                });
            }

            let changed_paths = source_paths
                .iter()
                .filter_map(|source_candidate| {
                    source_candidate
                        .strip_prefix(from_path)
                        .map(|suffix| format!("{to_path}{suffix}"))
                })
                .collect::<BTreeSet<_>>();
            let mut before_bindings = HashMap::with_capacity(changed_paths.len());
            for path in &changed_paths {
                before_bindings.insert(path.clone(), self.current_state_binding(path).await?);
            }
            if !changed_paths.is_empty() {
                self.maybe_rotate_snapshot_batch(&changed_paths).await?;
            }
            for source_candidate in &source_paths {
                let Some(suffix) = source_candidate.as_str().strip_prefix(from_path) else {
                    continue;
                };
                let target_candidate = format!("{to_path}{suffix}");
                match self
                    .restore_snapshot_object_path_inner(
                        &snapshot_state,
                        source_candidate,
                        &target_candidate,
                        false,
                        overwrite,
                    )
                    .await?
                {
                    PathMutationResult::Applied => {}
                    PathMutationResult::SourceMissing => {
                        return Ok(SnapshotRestoreMutationResult::SourceMissing);
                    }
                    PathMutationResult::TargetExists => {
                        return Ok(SnapshotRestoreMutationResult::TargetExists {
                            path: target_candidate,
                        });
                    }
                }
            }

            let changed_paths = self.changed_paths_after_bindings(&before_bindings).await?;
            if !changed_paths.is_empty() {
                self.record_snapshot_batch(changed_paths, unix_ts()).await?;
            }
            return Ok(SnapshotRestoreMutationResult::Applied(
                SnapshotRestoreReport {
                    snapshot_id: snapshot_id.to_string(),
                    source_path: from_path.to_string(),
                    target_path: to_path.to_string(),
                    recursive: true,
                    restored_count: source_paths.len(),
                },
            ));
        }

        match self
            .restore_snapshot_object_path_inner(
                &snapshot_state,
                from_path,
                to_path,
                true,
                overwrite,
            )
            .await?
        {
            PathMutationResult::Applied => Ok(SnapshotRestoreMutationResult::Applied(
                SnapshotRestoreReport {
                    snapshot_id: snapshot_id.to_string(),
                    source_path: from_path.to_string(),
                    target_path: to_path.to_string(),
                    recursive: false,
                    restored_count: 1,
                },
            )),
            PathMutationResult::SourceMissing => Ok(SnapshotRestoreMutationResult::SourceMissing),
            PathMutationResult::TargetExists => Ok(SnapshotRestoreMutationResult::TargetExists {
                path: to_path.to_string(),
            }),
        }
    }

    pub async fn list_snapshots(&self) -> Result<Vec<SnapshotInfo>> {
        self.metadata_store.list_snapshot_infos().await
    }

    pub async fn load_current_storage_stats(&self) -> Result<Option<StorageStatsSample>> {
        self.metadata_store.load_current_storage_stats().await
    }

    async fn load_storage_stats_state(&self) -> Result<Option<StorageStatsState>> {
        self.metadata_store.load_storage_stats_state().await
    }

    async fn persist_storage_stats_state(&self, state: &StorageStatsState) -> Result<()> {
        self.metadata_store.persist_storage_stats_state(state).await
    }

    pub async fn list_storage_stats_history(
        &self,
        limit: Option<usize>,
        collected_since_unix: Option<u64>,
    ) -> Result<Vec<StorageStatsSample>> {
        self.metadata_store
            .list_storage_stats_history(limit, collected_since_unix)
            .await
    }

    #[cfg(test)]
    pub async fn persist_storage_stats_sample(&self, sample: &StorageStatsSample) -> Result<()> {
        self.storage_stats_collector()
            .persist_storage_stats_sample(sample)
            .await
    }

    #[cfg(test)]
    pub async fn persist_repair_run_record_for_test(&self, record: &RepairRunRecord) -> Result<()> {
        self.metadata_store.persist_repair_run_record(record).await
    }

    #[cfg(test)]
    pub async fn persist_manual_repair_action_run_record_for_test(
        &self,
        record: &ManualRepairActionRunRecord,
    ) -> Result<()> {
        self.metadata_store
            .persist_manual_repair_action_run_record(record)
            .await
    }

    #[cfg(test)]
    pub async fn persist_data_scrub_run_record_for_test(
        &self,
        record: &DataScrubRunRecord,
    ) -> Result<()> {
        self.metadata_store
            .persist_data_scrub_run_record(record)
            .await
    }

    #[cfg(test)]
    pub async fn prune_storage_stats_history_before(
        &self,
        collected_before_unix: u64,
    ) -> Result<()> {
        self.storage_stats_collector()
            .prune_storage_stats_history_before(collected_before_unix)
            .await
    }

    #[cfg(test)]
    pub async fn prune_repair_run_history_before_for_test(
        &self,
        finished_before_unix: u64,
    ) -> Result<()> {
        self.metadata_store
            .prune_repair_run_history_before(finished_before_unix)
            .await
    }

    #[cfg(test)]
    pub async fn prune_manual_repair_action_run_history_before_for_test(
        &self,
        finished_before_unix: u64,
    ) -> Result<()> {
        self.metadata_store
            .prune_manual_repair_action_run_history_before(finished_before_unix)
            .await
    }

    #[cfg(test)]
    pub async fn prune_data_scrub_run_history_before_for_test(
        &self,
        finished_before_unix: u64,
    ) -> Result<()> {
        self.metadata_store
            .prune_data_scrub_run_history_before(finished_before_unix)
            .await
    }

    async fn reconcile_chunk_store_bytes_state(&self) -> Result<StorageStatsState> {
        let state = StorageStatsState {
            chunk_store_bytes: storage_pool_chunk_bytes(&self.storage_pool).await?,
            last_reconciled_unix: unix_ts(),
        };
        self.persist_storage_stats_state(&state).await?;
        Ok(state)
    }

    #[cfg(test)]
    pub async fn current_chunk_store_bytes(
        &self,
        reconcile_max_age_secs: Option<u64>,
    ) -> Result<u64> {
        self.storage_stats_collector()
            .current_chunk_store_bytes(reconcile_max_age_secs)
            .await
    }

    async fn note_chunk_store_delta(&self, delta_bytes: i64) -> Result<u64> {
        let _guard = self.storage_stats_lock.lock().await;

        let Some(mut state) = self.load_storage_stats_state().await? else {
            return Ok(self
                .reconcile_chunk_store_bytes_state()
                .await?
                .chunk_store_bytes);
        };

        if delta_bytes >= 0 {
            state.chunk_store_bytes = state.chunk_store_bytes.saturating_add(delta_bytes as u64);
        } else {
            state.chunk_store_bytes = state
                .chunk_store_bytes
                .saturating_sub(delta_bytes.unsigned_abs());
        }

        self.persist_storage_stats_state(&state).await?;
        Ok(state.chunk_store_bytes)
    }

    #[cfg(test)]
    pub async fn collect_storage_stats_sample(&self) -> Result<StorageStatsSample> {
        self.storage_stats_collector()
            .collect_storage_stats_sample()
            .await
    }

    pub async fn cleanup_unreferenced(
        &self,
        retention_secs: u64,
        dry_run: bool,
    ) -> Result<CleanupReport> {
        // Decoding retained history is proportional to every version and
        // snapshot, and does not mutate the temporary pin set. Do it before
        // taking the gate that snapshots mutable cleanup protection records.
        let referenced_manifests = self.collect_referenced_manifest_hashes().await?;

        // The gate makes the protection snapshot independent of the caller's
        // store lock. It need not cover the later directory walks and file
        // deletion, because those consume an immutable snapshot.
        let protection = {
            let _gc_guard = self.content_gc_gate.write().await;
            self.cleanup_protection_snapshot(referenced_manifests)
                .await?
        };
        let CleanupProtectionSnapshot {
            recovery_tasks,
            referenced_manifests,
            owned_referenced_manifests,
            cached_chunk_records,
        } = protection;
        #[cfg(test)]
        if let Some(hook) = &self.cleanup_unreferenced_test_hook {
            hook.block_after_snapshot().await;
        }
        let now = unix_ts();
        let manifest_paths = self.list_manifest_paths().await?;
        let tracked_cached_chunks = cached_chunk_records.len();
        let cached_chunk_hashes = cached_chunk_records
            .iter()
            .map(|record| record.hash.clone())
            .collect::<HashSet<_>>();

        let recovery_manifests: HashSet<_> = recovery_tasks
            .iter()
            .map(|task| task.reference.manifest_hash.clone())
            .collect();
        let mut retained_manifests = referenced_manifests
            .union(&recovery_manifests)
            .cloned()
            .collect::<HashSet<_>>();
        let mut skipped_recent_manifests = 0usize;
        let mut deleted_manifests = 0usize;

        for manifest_path in &manifest_paths {
            let Some(manifest_hash) = manifest_path.file_stem().and_then(|name| name.to_str())
            else {
                continue;
            };
            if referenced_manifests.contains(manifest_hash)
                || recovery_manifests.contains(manifest_hash)
            {
                continue;
            }

            let metadata = match fs::metadata(manifest_path).await {
                Ok(metadata) => metadata,
                Err(_) => continue,
            };
            let modified = metadata.modified().unwrap_or(UNIX_EPOCH);
            let age_secs = modified
                .duration_since(UNIX_EPOCH)
                .map(|d| now.saturating_sub(d.as_secs()))
                .unwrap_or(0);
            if age_secs < retention_secs {
                retained_manifests.insert(manifest_hash.to_string());
                skipped_recent_manifests += 1;
                continue;
            }

            if dry_run {
                continue;
            }

            if fs::try_exists(manifest_path).await? {
                fs::remove_file(manifest_path).await?;
                let removed_indexed_location = self.storage_pool.forget_location_at_path(
                    StorageContentKind::Manifest,
                    manifest_hash,
                    manifest_path,
                );
                if removed_indexed_location {
                    self.metadata_store
                        .delete_storage_location(StorageContentKind::Manifest, manifest_hash)
                        .await?;
                    self.metadata_store
                        .delete_locally_owned_manifest(manifest_hash)
                        .await?;
                }
                deleted_manifests += 1;
            }
        }

        // Only the retained set (referenced, or too-recent-to-reap) ever needs its
        // content inspected, and even that is read one bounded batch at a time so peak
        // resident manifest data stays flat as the store grows instead of scaling with
        // total manifest count (see docs/node-memory-footprint-reduction-plan.md Slice 3).
        // A repair task pins its current work set so a sweep cannot remove
        // bytes while verification is in progress. Cache records remain cache
        // records until an owned referenced manifest protects the same chunk.
        let mut protected_chunks: HashSet<String> = recovery_tasks
            .iter()
            .flat_map(|task| task.chunks.iter().map(|chunk| chunk.hash.clone()))
            .collect();
        let mut owned_referenced_chunks = HashSet::<String>::new();
        let mut protected_media_fingerprints = HashSet::<String>::new();
        let mut peak_manifest_batch_size = 0usize;
        let retained_manifest_hashes: Vec<&String> = retained_manifests.iter().collect();
        for batch in retained_manifest_hashes.chunks(self.gc_manifest_load_batch_size.max(1)) {
            peak_manifest_batch_size = peak_manifest_batch_size.max(batch.len());
            for manifest_hash in batch {
                let Some(manifest) = self.load_manifest_by_hash(manifest_hash).await? else {
                    continue;
                };
                protected_media_fingerprints.insert(content_fingerprint_from_manifest(&manifest));
                if owned_referenced_manifests.contains(*manifest_hash) {
                    for chunk in &manifest.chunks {
                        owned_referenced_chunks.insert(chunk.hash.clone());
                    }
                }
            }
        }
        protected_chunks.extend(owned_referenced_chunks.iter().cloned());

        let mut skipped_recent_chunks = 0usize;
        let mut deleted_chunks = 0usize;
        let mut deleted_cached_chunks = 0usize;
        let mut deleted_cached_chunk_records = 0usize;

        let chunk_files = self.collect_chunk_file_paths().await?;
        for (chunk_path, chunk_hash) in chunk_files {
            if chunk_hash
                .as_ref()
                .is_some_and(|hash| protected_chunks.contains(hash))
            {
                continue;
            }

            // A live atomic install can finish its rename after this sweep
            // enumerates the temporary file. In that case there is no longer
            // anything here to reap.
            let metadata = match fs::metadata(&chunk_path).await {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            let modified = metadata.modified().unwrap_or(UNIX_EPOCH);
            let age_secs = modified
                .duration_since(UNIX_EPOCH)
                .map(|d| now.saturating_sub(d.as_secs()))
                .unwrap_or(0);

            let required_retention_secs = if chunk_hash.is_some() {
                retention_secs
            } else {
                retention_secs.max(CHUNK_ATOMIC_TEMP_MIN_RETENTION_SECS)
            };
            if age_secs < required_retention_secs {
                skipped_recent_chunks += 1;
                continue;
            }

            if dry_run {
                continue;
            }

            let chunk_size_bytes = metadata.len();
            match fs::remove_file(&chunk_path).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            }
            if let Some(chunk_hash) = chunk_hash {
                let removed_indexed_location = self.storage_pool.forget_location_at_path(
                    StorageContentKind::Chunk,
                    &chunk_hash,
                    &chunk_path,
                );
                if removed_indexed_location {
                    self.metadata_store
                        .delete_storage_location(StorageContentKind::Chunk, &chunk_hash)
                        .await?;
                }
                self.note_chunk_store_delta(-(chunk_size_bytes as i64))
                    .await?;
                if removed_indexed_location && cached_chunk_hashes.contains(&chunk_hash) {
                    self.metadata_store
                        .delete_cached_chunk_record(&chunk_hash)
                        .await?;
                    deleted_cached_chunks += 1;
                    deleted_cached_chunk_records += 1;
                }
            }
            deleted_chunks += 1;
        }

        if !dry_run {
            for record in cached_chunk_records {
                if owned_referenced_chunks.contains(&record.hash) {
                    self.metadata_store
                        .delete_cached_chunk_record(&record.hash)
                        .await?;
                    deleted_cached_chunk_records += 1;
                    continue;
                }

                let chunk_path = self
                    .storage_pool
                    .content_path(StorageContentKind::Chunk, &record.hash)?;
                if !fs::try_exists(&chunk_path).await? {
                    self.metadata_store
                        .delete_cached_chunk_record(&record.hash)
                        .await?;
                    deleted_cached_chunk_records += 1;
                }
            }
        }

        for content_fingerprint in self.list_media_cache_fingerprints().await? {
            if protected_media_fingerprints.contains(&content_fingerprint) {
                continue;
            }

            if dry_run {
                continue;
            }

            self.metadata_store
                .delete_media_cache_record(&content_fingerprint)
                .await?;

            let thumb_dir = self.media_thumbnails_dir.join(&content_fingerprint);
            if fs::try_exists(&thumb_dir).await? {
                let _ = fs::remove_dir_all(&thumb_dir).await;
            }
        }

        Ok(CleanupReport {
            retention_secs,
            dry_run,
            protected_manifests: referenced_manifests.len(),
            protected_chunks: protected_chunks.len(),
            tracked_cached_chunks,
            skipped_recent_manifests,
            skipped_recent_chunks,
            deleted_manifests,
            deleted_chunks,
            deleted_cached_chunks,
            deleted_cached_chunk_records,
            retained_manifests_processed: retained_manifest_hashes.len(),
            peak_manifest_batch_size,
        })
    }

    async fn cleanup_protection_snapshot(
        &self,
        referenced_manifests: HashSet<String>,
    ) -> Result<CleanupProtectionSnapshot> {
        let owned_referenced_manifests = if referenced_manifests.is_empty() {
            HashSet::new()
        } else {
            self.metadata_store
                .filter_locally_owned_manifests(
                    &referenced_manifests.iter().cloned().collect::<Vec<_>>(),
                )
                .await?
        };
        Ok(CleanupProtectionSnapshot {
            recovery_tasks: self.metadata_store.load_content_repair_tasks().await?,
            referenced_manifests,
            owned_referenced_manifests,
            cached_chunk_records: self.metadata_store.list_cached_chunk_records().await?,
        })
    }

    pub async fn clear_media_cache(&self) -> Result<MediaCacheClearReport> {
        let mut fingerprints = self.list_media_cache_fingerprints().await?;
        fingerprints.sort_unstable();
        fingerprints.dedup();

        for content_fingerprint in &fingerprints {
            self.metadata_store
                .delete_media_cache_record(content_fingerprint)
                .await?;
        }

        let (deleted_thumbnail_files, deleted_thumbnail_bytes) =
            directory_file_stats(&self.media_thumbnails_dir).await?;
        if fs::try_exists(&self.media_thumbnails_dir).await? {
            fs::remove_dir_all(&self.media_thumbnails_dir).await?;
        }
        fs::create_dir_all(&self.media_thumbnails_dir).await?;

        Ok(MediaCacheClearReport {
            deleted_metadata_records: fingerprints.len(),
            deleted_thumbnail_files,
            deleted_thumbnail_bytes,
            cleared_at_unix: unix_ts(),
        })
    }

    pub async fn clear_media_cache_for_manifest(&self, manifest_hash: &str) -> Result<String> {
        if manifest_hash == TOMBSTONE_MANIFEST_HASH {
            bail!("cannot clear media cache for tombstone manifest");
        }

        let Some(manifest) = self.load_manifest_by_hash(manifest_hash).await? else {
            bail!("missing manifest for hash={manifest_hash}");
        };

        let content_fingerprint = content_fingerprint_from_manifest(&manifest);
        self.metadata_store
            .delete_media_cache_record(&content_fingerprint)
            .await?;

        let thumb_dir = self.media_thumbnails_dir.join(&content_fingerprint);
        if fs::try_exists(&thumb_dir).await? {
            fs::remove_dir_all(&thumb_dir).await?;
        }

        Ok(content_fingerprint)
    }

    pub async fn compact_tombstone_indexes(
        &self,
        retention_secs: u64,
        dry_run: bool,
    ) -> Result<TombstoneCompactionReport> {
        let now = unix_ts();
        let bound_object_ids: HashSet<String> = self
            .metadata_store
            .load_current_state()
            .await?
            .object_ids
            .into_values()
            .collect();

        let mut scanned_indexes = 0usize;
        let mut tombstone_head_indexes = 0usize;
        let mut eligible = Vec::<(String, String, u64, FileVersionIndex)>::new();

        for index in self.load_all_version_indexes().await? {
            scanned_indexes += 1;

            let Some(preferred_head_id) = index
                .preferred_head_version_id
                .clone()
                .or_else(|| choose_preferred_head(&index))
            else {
                continue;
            };
            let Some(preferred_head) = index.versions.get(&preferred_head_id) else {
                continue;
            };
            if preferred_head.manifest_hash != TOMBSTONE_MANIFEST_HASH {
                continue;
            }
            tombstone_head_indexes += 1;
            if bound_object_ids.contains(&index.object_id) {
                continue;
            }

            let age_secs = now.saturating_sub(preferred_head.created_at_unix);
            if age_secs < retention_secs {
                continue;
            }

            eligible.push((
                index.object_id.clone(),
                preferred_head.version_id.clone(),
                preferred_head.created_at_unix,
                index,
            ));
        }

        let eligible_indexes = eligible.len();
        if dry_run || eligible.is_empty() {
            return Ok(TombstoneCompactionReport {
                retention_secs,
                dry_run,
                scanned_indexes,
                tombstone_head_indexes,
                eligible_indexes,
                archived_indexes: 0,
                removed_indexes: 0,
                archive_path: None,
            });
        }

        let archive_dir = self.root_dir.join("state").join("tombstone_archive");
        fs::create_dir_all(&archive_dir).await?;
        let archive_file = archive_dir.join(format!("archive-{}.jsonl", unix_ts_nanos()));
        let mut archive_writer = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&archive_file)
            .await
            .with_context(|| format!("failed to create {}", archive_file.display()))?;

        let mut archived_indexes = 0usize;
        let mut removed_indexes = 0usize;
        for (object_id, preferred_tombstone_version_id, tombstone_created_at_unix, index) in
            eligible
        {
            let record = ArchivedTombstoneIndexRecord {
                object_id: object_id.clone(),
                preferred_tombstone_version_id,
                preferred_tombstone_created_at_unix: tombstone_created_at_unix,
                archived_at_unix: now,
                index,
            };
            let mut line = serde_json::to_vec(&record)?;
            line.push(b'\n');
            archive_writer.write_all(&line).await?;
            archived_indexes += 1;

            self.delete_version_index_by_object_id(&object_id).await?;
            removed_indexes += 1;
        }
        archive_writer.flush().await?;

        Ok(TombstoneCompactionReport {
            retention_secs,
            dry_run,
            scanned_indexes,
            tombstone_head_indexes,
            eligible_indexes,
            archived_indexes,
            removed_indexes,
            archive_path: Some(archive_file.to_string_lossy().to_string()),
        })
    }

    pub async fn list_tombstone_archives(&self) -> Result<Vec<TombstoneArchiveFileInfo>> {
        let archive_dir = self.tombstone_archive_dir();
        if !fs::try_exists(&archive_dir).await? {
            return Ok(Vec::new());
        }

        let mut entries = fs::read_dir(&archive_dir).await?;
        let mut files = Vec::<TombstoneArchiveFileInfo>::new();

        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if path.extension().and_then(|value| value.to_str()) != Some("jsonl") {
                continue;
            }

            let metadata = fs::metadata(&path).await?;
            let modified_at_unix = metadata
                .modified()
                .ok()
                .and_then(|value| value.duration_since(UNIX_EPOCH).ok())
                .map(|value| value.as_secs())
                .unwrap_or(0);

            let payload = fs::read(&path).await?;
            let entries = payload
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .count();

            let Some(file_name) = path.file_name().and_then(|value| value.to_str()) else {
                continue;
            };
            files.push(TombstoneArchiveFileInfo {
                file_name: file_name.to_string(),
                path: path.to_string_lossy().to_string(),
                modified_at_unix,
                size_bytes: metadata.len(),
                entries,
            });
        }

        files.sort_by(|left, right| {
            right
                .modified_at_unix
                .cmp(&left.modified_at_unix)
                .then_with(|| left.file_name.cmp(&right.file_name))
        });
        Ok(files)
    }

    pub async fn restore_tombstone_index_from_archive(
        &self,
        object_id: &str,
        archive_file: Option<&str>,
        overwrite: bool,
        dry_run: bool,
    ) -> Result<TombstoneRestoreReport> {
        let archive_candidates = if let Some(file_name) = archive_file {
            vec![self.validate_archive_file(file_name).await?]
        } else {
            self.list_archive_paths().await?
        };

        let mut selected: Option<(String, ArchivedTombstoneIndexRecord)> = None;
        for path in archive_candidates {
            let file_name = path
                .file_name()
                .and_then(|value| value.to_str())
                .unwrap_or_default()
                .to_string();

            let payload = fs::read(&path).await?;
            for line in payload
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
            {
                let record = serde_json::from_slice::<ArchivedTombstoneIndexRecord>(line)
                    .with_context(|| {
                        format!("invalid tombstone archive record in {}", path.display())
                    })?;
                if record.object_id != object_id {
                    continue;
                }

                let replace = selected
                    .as_ref()
                    .map(|(_, current)| {
                        (
                            record.archived_at_unix,
                            record.preferred_tombstone_created_at_unix,
                        ) > (
                            current.archived_at_unix,
                            current.preferred_tombstone_created_at_unix,
                        )
                    })
                    .unwrap_or(true);
                if replace {
                    selected = Some((file_name.clone(), record));
                }
            }
        }

        let index_path_string = self.version_index_locator(object_id);
        let index_exists = self.has_version_index(object_id).await?;
        if selected.is_none() {
            return Ok(TombstoneRestoreReport {
                object_id: object_id.to_string(),
                source_archive_file: archive_file.map(ToString::to_string),
                dry_run,
                found: false,
                restored: false,
                skipped_existing: index_exists,
                would_restore: false,
                index_path: index_path_string,
            });
        }

        let (source_archive_file, mut record) = selected.expect("checked above");
        if index_exists && !overwrite {
            return Ok(TombstoneRestoreReport {
                object_id: object_id.to_string(),
                source_archive_file: Some(source_archive_file),
                dry_run,
                found: true,
                restored: false,
                skipped_existing: true,
                would_restore: false,
                index_path: index_path_string,
            });
        }

        if dry_run {
            return Ok(TombstoneRestoreReport {
                object_id: object_id.to_string(),
                source_archive_file: Some(source_archive_file),
                dry_run,
                found: true,
                restored: false,
                skipped_existing: false,
                would_restore: true,
                index_path: index_path_string,
            });
        }

        normalize_version_index_identity(object_id, &mut record.index, "tombstone archive", None);
        self.persist_version_index_by_object_id(object_id, &record.index)
            .await?;
        Ok(TombstoneRestoreReport {
            object_id: object_id.to_string(),
            source_archive_file: Some(source_archive_file),
            dry_run,
            found: true,
            restored: true,
            skipped_existing: false,
            would_restore: false,
            index_path: index_path_string,
        })
    }

    pub async fn purge_tombstone_archives(
        &self,
        retention_secs: u64,
        dry_run: bool,
    ) -> Result<TombstoneArchivePurgeReport> {
        let now = unix_ts();
        let paths = self.list_archive_paths().await?;

        let mut scanned_files = 0usize;
        let mut eligible_files = 0usize;
        let mut deleted_files = 0usize;
        let mut kept_recent_files = 0usize;

        for path in paths {
            scanned_files += 1;
            let metadata = fs::metadata(&path).await?;
            let modified_at = metadata
                .modified()
                .ok()
                .and_then(|value| value.duration_since(UNIX_EPOCH).ok())
                .map(|value| value.as_secs())
                .unwrap_or(0);
            let age_secs = now.saturating_sub(modified_at);

            if age_secs < retention_secs {
                kept_recent_files += 1;
                continue;
            }

            eligible_files += 1;
            if dry_run {
                continue;
            }

            fs::remove_file(&path).await?;
            deleted_files += 1;
        }

        Ok(TombstoneArchivePurgeReport {
            retention_secs,
            dry_run,
            scanned_files,
            eligible_files,
            deleted_files,
            kept_recent_files,
        })
    }

    pub async fn append_admin_audit_event(&self, event: &AdminAuditEvent) -> Result<()> {
        self.metadata_store.append_admin_audit_event(event).await
    }

    pub async fn append_data_change_event(&self, event: &DataChangeEvent) -> Result<()> {
        self.metadata_store.append_data_change_event(event).await
    }

    async fn current_object_entry(&self, key: &str) -> Result<Option<CurrentObjectEntry>> {
        if let Some(entry) = self
            .current_objects_cache
            .lock()
            .unwrap()
            .get(&key.to_string())
        {
            return Ok(Some((*entry).clone()));
        }

        let fetched = self.metadata_store.get_current_object(key).await?;
        if let Some(entry) = &fetched {
            self.current_objects_cache
                .lock()
                .unwrap()
                .insert(key.to_string(), entry.clone());
        }
        Ok(fetched)
    }

    /// Returns the current manifest and stable object identity for one path.
    /// This intentionally uses the path cache/single-key metadata lookup rather
    /// than materializing the full namespace state for a point revalidation.
    pub(crate) async fn current_object_identity(
        &self,
        key: &str,
    ) -> Result<Option<(String, String)>> {
        Ok(self
            .current_object_entry(key)
            .await?
            .map(|entry| (entry.manifest_hash, entry.object_id)))
    }

    async fn upsert_current_object(&self, key: &str, entry: CurrentObjectEntry) -> Result<()> {
        self.metadata_store
            .upsert_current_object(key, &entry)
            .await?;
        let manifest_hash = entry.manifest_hash.clone();
        self.current_objects_cache
            .lock()
            .unwrap()
            .insert(key.to_string(), entry);
        self.sync_sidecar_metadata_after_upsert(key, &manifest_hash)
            .await
    }

    async fn remove_current_object(&self, key: &str) -> Result<()> {
        self.metadata_store.remove_current_object(key).await?;
        self.current_objects_cache
            .lock()
            .unwrap()
            .remove(&key.to_string());
        self.sync_sidecar_metadata_after_removal(key).await
    }

    /// Makes the XMP sidecar of `media_key` carry exactly `labels`.
    ///
    /// The sidecar object is the source of truth for user labels, so labelling
    /// is an ordinary versioned write of `<media_key>.xmp`. Going through
    /// [`PersistentStore::put_object_versioned`] keeps labels replicated,
    /// snapshotted and undoable like any other object, and lets the ingest hook
    /// refresh the gallery projection instead of duplicating that logic here.
    ///
    /// Returns `None` when the stored sidecar already carries these labels and
    /// no write was necessary.
    pub async fn set_media_labels(
        &mut self,
        media_key: &str,
        labels: Vec<String>,
    ) -> Result<Option<PutResult>> {
        if is_sidecar_key(media_key) {
            bail!("labels belong to a media object, not to the sidecar {media_key}");
        }

        let sidecar_key = sidecar_key_for_media(media_key);
        let stored = self.load_stored_sidecar(&sidecar_key).await?;
        if !Self::sidecar_write_required(stored.as_ref(), &labels) {
            return Ok(None);
        }

        let mut sidecar = stored.unwrap_or_else(XmpSidecar::new_empty);
        sidecar.set_keywords(labels);
        self.write_media_sidecar(media_key, sidecar).await.map(Some)
    }

    /// Applies GPS and BerryKeep provenance through the same lossless XMP
    /// read/modify/write path as label edits. Original media bytes are never
    /// touched.
    pub async fn set_media_geolocation(
        &mut self,
        media_key: &str,
        inference: XmpGeoInference,
    ) -> Result<MediaGeolocationWrite> {
        if is_sidecar_key(media_key) {
            bail!("GPS belongs to a media object, not to the sidecar {media_key}");
        }
        let sidecar_key = sidecar_key_for_media(media_key);
        let mut sidecar = self
            .load_stored_sidecar(&sidecar_key)
            .await?
            .unwrap_or_else(XmpSidecar::new_empty);
        if sidecar.has_geo_location_properties() {
            return Ok(MediaGeolocationWrite::AlreadyHasGps);
        }
        if inference.approved_capture_time.is_some() && sidecar.has_capture_time_properties() {
            return Ok(MediaGeolocationWrite::AlreadyHasCaptureTime);
        }
        sidecar.set_geo_inference(inference)?;
        self.write_media_sidecar(media_key, sidecar)
            .await
            .map(MediaGeolocationWrite::Applied)
    }

    /// Applies inferred GPS only while `media_key` still identifies the exact
    /// media version reviewed by an operation. Callers hold the server store
    /// write lock for this check and the following sidecar write, so a normal
    /// object mutation cannot replace the media between revalidation and the
    /// write.
    pub async fn set_media_geolocation_if_current(
        &mut self,
        media_key: &str,
        expected_manifest_hash: &str,
        expected_object_id: &str,
        inference: XmpGeoInference,
    ) -> Result<MediaGeolocationWrite> {
        let identity = self.current_object_identity(media_key).await?;
        if !matches!(
            identity,
            Some((manifest_hash, object_id))
                if manifest_hash == expected_manifest_hash && object_id == expected_object_id
        ) {
            return Ok(MediaGeolocationWrite::MediaChanged);
        }
        self.set_media_geolocation(media_key, inference).await
    }

    /// Reads the gallery GPS overlay and conservative mutation guards in one
    /// sidecar load. A valid location is suitable for gallery projection;
    /// present coordinate or capture-time properties block conflicting writes.
    pub(crate) async fn media_sidecar_metadata_overlay(
        &self,
        media_key: &str,
    ) -> Result<MediaSidecarMetadataOverlay> {
        let sidecar_key = sidecar_key_for_media(media_key);
        Ok(self
            .load_stored_sidecar(&sidecar_key)
            .await?
            .map(|sidecar| MediaSidecarMetadataOverlay {
                location: sidecar.geo_location(),
                has_geo_location_properties: sidecar.has_geo_location_properties(),
                has_capture_time_properties: sidecar.has_capture_time_properties(),
            })
            .unwrap_or_default())
    }

    async fn write_media_sidecar(
        &mut self,
        media_key: &str,
        sidecar: XmpSidecar,
    ) -> Result<PutResult> {
        let sidecar_key = sidecar_key_for_media(media_key);
        let bytes = sidecar
            .to_bytes()
            .with_context(|| format!("failed to serialize the XMP sidecar {sidecar_key}"))?;
        if bytes.len() > MAX_SIDECAR_INGEST_BYTES {
            return Err(SidecarWriteSizeLimitError {
                actual_size_bytes: bytes.len(),
            }
            .into());
        }
        self.put_object_versioned(&sidecar_key, Bytes::from(bytes), PutOptions::default())
            .await
    }

    /// Whether `labels` differ from what the stored sidecar already holds.
    ///
    /// Rewriting an unchanged sidecar would spend an object version, new chunks
    /// and replication work on a no-op, and media without a sidecar needs none
    /// created just to record that it carries no labels.
    fn sidecar_write_required(stored: Option<&XmpSidecar>, labels: &[String]) -> bool {
        match stored {
            Some(sidecar) => sidecar.keywords() != labels,
            None => !labels.is_empty(),
        }
    }

    /// Loads the sidecar currently stored at `sidecar_key`, or `None` when the
    /// media object has none yet.
    ///
    /// A stored packet that cannot be parsed is reported rather than replaced:
    /// it may hold third-party properties BerryKeep neither models nor can
    /// reconstruct, so overwriting it would destroy user data. Ingest tolerates
    /// such packets on purpose, because rejecting them there would fail an
    /// upload whose bytes the client owns; refusing to write over them here
    /// protects those same bytes.
    async fn load_stored_sidecar(&self, sidecar_key: &str) -> Result<Option<XmpSidecar>> {
        let Some(entry) = self.current_object_entry(sidecar_key).await? else {
            return Ok(None);
        };

        let bytes = self
            .read_sidecar_bytes(&entry.manifest_hash)
            .await
            .with_context(|| format!("failed to read the XMP sidecar {sidecar_key}"))?;
        let sidecar = XmpSidecar::parse(&bytes).with_context(|| {
            format!("refusing to overwrite the malformed XMP sidecar {sidecar_key}")
        })?;
        Ok(Some(sidecar))
    }

    /// Applies the label side effects of `key` becoming the current object.
    ///
    /// The XMP sidecar object is the source of truth for user labels; the
    /// projection column only caches them. Both orders in which the two objects
    /// can arrive are handled: a sidecar landing next to a media object updates
    /// that object's labels, and a media object landing after its sidecar picks
    /// the labels up from the sidecar that is already stored. Without the second
    /// direction a sidecar uploaded ahead of its image would be dropped
    /// silently, because the projection row it targets does not exist yet.
    async fn sync_sidecar_metadata_after_upsert(
        &self,
        key: &str,
        manifest_hash: &str,
    ) -> Result<()> {
        match media_key_for_sidecar(key) {
            Some(media_key) => self.apply_sidecar_metadata(&media_key, manifest_hash).await,
            None => self.apply_stored_sidecar_metadata(key).await,
        }
    }

    /// Clears the metadata a removed sidecar contributed to its media object.
    ///
    /// Removing a media object needs no counterpart: its projection row, and
    /// with it the label column, is deleted along with the object.
    async fn sync_sidecar_metadata_after_removal(&self, key: &str) -> Result<()> {
        let Some(media_key) = media_key_for_sidecar(key) else {
            return Ok(());
        };
        if gallery_media_type_for_path(&media_key).is_none() {
            return Ok(());
        }
        self.set_gallery_object_labels(&media_key, &[]).await?;
        self.set_gallery_object_sidecar_gps(&media_key, None).await
    }

    /// Applies the labels of the sidecar already stored for `media_key`, if any.
    ///
    /// Only objects the gallery projects can surface labels, and the current
    /// object cache does not retain misses. Gating on the media type therefore
    /// keeps the common ingest of non-media files from paying a sidecar lookup
    /// that can never resolve to a visible label.
    async fn apply_stored_sidecar_metadata(&self, media_key: &str) -> Result<()> {
        if gallery_media_type_for_path(media_key).is_none() {
            return Ok(());
        }
        let sidecar_key = sidecar_key_for_media(media_key);
        let Some(sidecar) = self.current_object_entry(&sidecar_key).await? else {
            return Ok(());
        };
        self.apply_sidecar_metadata(media_key, &sidecar.manifest_hash)
            .await
    }

    /// Stores the keywords of the given sidecar object on the projection row of
    /// `media_key`.
    async fn apply_sidecar_metadata(&self, media_key: &str, manifest_hash: &str) -> Result<()> {
        if gallery_media_type_for_path(media_key).is_none() {
            return Ok(());
        }
        let Some(sidecar) = self.read_sidecar(media_key, manifest_hash).await else {
            return Ok(());
        };
        self.set_gallery_object_labels(media_key, sidecar.keywords())
            .await?;
        self.apply_sidecar_gps(media_key, sidecar.geo_location())
            .await
    }

    /// Reads the keywords of a sidecar object, or `None` when the sidecar cannot
    /// be read or parsed.
    ///
    /// Sidecars are authored by third-party tools, so an unreadable packet is an
    /// expected input rather than a storage fault: it is reported and the
    /// projection is left untouched. Aborting here would fail the upload of a
    /// file whose own bytes are perfectly fine.
    async fn read_sidecar(&self, media_key: &str, manifest_hash: &str) -> Option<XmpSidecar> {
        let bytes = match self.read_sidecar_bytes(manifest_hash).await {
            Ok(bytes) => bytes,
            Err(err) => {
                warn!(
                    media_key,
                    manifest_hash,
                    error = %err,
                    "unreadable XMP sidecar, keeping the gallery labels unchanged"
                );
                return None;
            }
        };

        match XmpSidecar::parse(&bytes) {
            Ok(sidecar) => Some(sidecar),
            Err(err) => {
                warn!(
                    media_key,
                    manifest_hash,
                    error = %err,
                    "malformed XMP sidecar, keeping the gallery labels unchanged"
                );
                None
            }
        }
    }

    /// Applies an XMP GPS overlay to exactly one gallery projection row. Sidecars
    /// are path-scoped while the media cache is content-addressed, so storing the
    /// overlay in the cache would leak it to byte-identical copies elsewhere.
    async fn apply_sidecar_gps(
        &self,
        media_key: &str,
        location: Option<XmpGeoLocation>,
    ) -> Result<()> {
        self.set_gallery_object_sidecar_gps(media_key, location)
            .await
    }

    /// Reads a whole sidecar object, refusing packets that are too large to be
    /// one.
    ///
    /// Real sidecars are a few kilobytes, so the size bound keeps an object that
    /// merely carries the sidecar suffix from being assembled into memory.
    async fn read_sidecar_bytes(&self, manifest_hash: &str) -> Result<Bytes> {
        let manifest = self
            .load_manifest_by_hash(manifest_hash)
            .await?
            .with_context(|| format!("manifest missing for hash={manifest_hash}"))?;
        if manifest.total_size_bytes > MAX_SIDECAR_INGEST_BYTES {
            bail!(
                "sidecar of {} bytes exceeds the ingest limit of {MAX_SIDECAR_INGEST_BYTES} bytes",
                manifest.total_size_bytes
            );
        }

        Ok(self.read_object_by_manifest_hash(manifest_hash).await?)
    }

    async fn object_id_for_key(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .current_object_entry(key)
            .await?
            .map(|entry| entry.object_id))
    }

    async fn current_state_binding(&self, key: &str) -> Result<(Option<String>, Option<String>)> {
        Ok(match self.current_object_entry(key).await? {
            Some(entry) => (Some(entry.manifest_hash), Some(entry.object_id)),
            None => (None, None),
        })
    }

    async fn current_state_touched_paths_for_object_id(
        &self,
        object_id: &str,
        key: &str,
    ) -> Result<BTreeSet<String>> {
        let mut paths: BTreeSet<String> = self
            .metadata_store
            .list_keys_for_object_id(object_id)
            .await?
            .into_iter()
            .collect();
        paths.insert(key.to_string());
        Ok(paths)
    }

    async fn changed_paths_after_bindings(
        &self,
        before: &HashMap<String, (Option<String>, Option<String>)>,
    ) -> Result<BTreeSet<String>> {
        let mut changed = BTreeSet::new();
        for (path, binding) in before {
            if self.current_state_binding(path).await? != *binding {
                changed.insert(path.clone());
            }
        }
        Ok(changed)
    }

    async fn load_version_index_by_object_id(
        &self,
        object_id: &str,
    ) -> Result<Option<FileVersionIndex>> {
        self.metadata_store
            .load_version_index_by_object_id(object_id)
            .await
    }

    async fn persist_version_index_by_object_id(
        &self,
        object_id: &str,
        index: &FileVersionIndex,
    ) -> Result<()> {
        validate_version_index_identity(object_id, index)?;
        self.metadata_store
            .persist_version_index_by_object_id(object_id, index)
            .await
    }

    async fn sync_current_state_for_key_from_index(
        &self,
        key: &str,
        index: &FileVersionIndex,
    ) -> Result<BTreeSet<String>> {
        let Some(preferred_head) = &index.preferred_head_version_id else {
            return self
                .remove_current_state_bindings_for_object_id(&index.object_id)
                .await;
        };

        let preferred_record = index.versions.get(preferred_head).with_context(|| {
            format!("preferred head {preferred_head} missing in index for key={key}")
        })?;

        if preferred_record.manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return self
                .remove_current_state_bindings_for_object_id(&index.object_id)
                .await;
        }

        let current_object_id = self.object_id_for_key(key).await?;
        if current_object_id.is_none()
            || current_object_id.as_deref() == Some(index.object_id.as_str())
        {
            return self
                .bind_current_state_to_preferred_index_record(key, index, preferred_record)
                .await;
        }
        Ok(BTreeSet::new())
    }

    async fn promote_current_state_for_key_from_index(
        &self,
        key: &str,
        index: &FileVersionIndex,
    ) -> Result<BTreeSet<String>> {
        let Some(preferred_head) = &index.preferred_head_version_id else {
            return self
                .remove_current_state_bindings_for_object_id(&index.object_id)
                .await;
        };
        let preferred_record = index.versions.get(preferred_head).with_context(|| {
            format!("preferred head {preferred_head} missing in index for key={key}")
        })?;
        if preferred_record.manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return self
                .remove_current_state_bindings_for_object_id(&index.object_id)
                .await;
        }

        self.bind_current_state_to_preferred_index_record(key, index, preferred_record)
            .await
    }

    async fn bind_current_state_to_preferred_index_record(
        &self,
        key: &str,
        index: &FileVersionIndex,
        preferred_record: &FileVersionRecord,
    ) -> Result<BTreeSet<String>> {
        let preferred_logical_path = preferred_record.logical_path.as_deref().unwrap_or(key);
        let expected_entry = CurrentObjectEntry {
            manifest_hash: preferred_record.manifest_hash.clone(),
            object_id: index.object_id.clone(),
        };
        let mut changed_paths = BTreeSet::new();
        let mut bound_paths = self
            .metadata_store
            .list_keys_for_object_id(&index.object_id)
            .await?;
        bound_paths.sort();
        bound_paths.dedup();
        bound_paths.retain(|path| path != key);

        if !bound_paths.is_empty() {
            if preferred_logical_path != key {
                warn!(
                    key,
                    object_id = %index.object_id,
                    preferred_logical_path,
                    bound_paths = ?bound_paths,
                    "skipping stale current-state binding for an already-bound object identity"
                );
                return Ok(changed_paths);
            }

            for bound_path in bound_paths {
                self.remove_current_object(&bound_path).await?;
                changed_paths.insert(bound_path);
            }
        }

        if self.current_object_entry(key).await? != Some(expected_entry.clone()) {
            self.upsert_current_object(key, expected_entry).await?;
            changed_paths.insert(key.to_string());
        }
        Ok(changed_paths)
    }

    async fn remove_current_state_bindings_for_object_id(
        &self,
        object_id: &str,
    ) -> Result<BTreeSet<String>> {
        self.remove_current_state_bindings_for_object_id_except(object_id, None)
            .await
    }

    async fn remove_current_state_bindings_for_object_id_except(
        &self,
        object_id: &str,
        preserved_path: Option<&str>,
    ) -> Result<BTreeSet<String>> {
        let mut bound_paths = self
            .metadata_store
            .list_keys_for_object_id(object_id)
            .await?;
        bound_paths.sort();
        bound_paths.dedup();
        bound_paths.retain(|path| Some(path.as_str()) != preserved_path);

        let mut changed_paths = BTreeSet::new();
        for bound_path in bound_paths {
            self.remove_current_object(&bound_path).await?;
            changed_paths.insert(bound_path);
        }
        Ok(changed_paths)
    }

    async fn apply_selected_replica_tombstone_current_state(
        &self,
        key: &str,
        bundle: &ReplicationExportBundle,
    ) -> Result<()> {
        let Some(current_object_id) = self.object_id_for_key(key).await? else {
            return Ok(());
        };

        let same_lineage = bundle.object_id.as_deref() == Some(current_object_id.as_str());
        let copied_from_current = bundle.copied_from_object_id.as_deref()
            == Some(current_object_id.as_str())
            && bundle.copied_from_path.as_deref() == Some(key);
        let tombstone_supersedes_current = self
            .replica_tombstone_supersedes_current_key(key, &current_object_id, bundle)
            .await?;

        if same_lineage || copied_from_current || tombstone_supersedes_current {
            self.remove_current_object(key).await?;
        }
        Ok(())
    }

    async fn restore_object_path_from_source(
        &mut self,
        source: SnapshotRestoreSource,
        source_path: &str,
        target_path: &str,
        create_snapshot: bool,
        overwrite: bool,
    ) -> Result<PathMutationResult> {
        if source_path != target_path
            && self.current_object_entry(target_path).await?.is_some()
            && !overwrite
        {
            return Ok(PathMutationResult::TargetExists);
        }

        let touched_paths = BTreeSet::from([target_path.to_string()]);
        if create_snapshot {
            self.maybe_rotate_snapshot_batch(&touched_paths).await?;
        }
        let restored_manifest_hash = self
            .clone_manifest_for_key(&source.manifest_hash, target_path)
            .await?;

        self.persist_copied_version_to_target(
            source_path,
            target_path,
            restored_manifest_hash,
            source.object_id,
            source.version_id,
            source.state,
            "restore",
            create_snapshot,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn persist_copied_version_to_target(
        &mut self,
        source_path: &str,
        target_path: &str,
        manifest_hash: String,
        copied_from_object_id: Option<String>,
        copied_from_version_id: Option<String>,
        state: VersionConsistencyState,
        version_prefix: &str,
        create_snapshot: bool,
    ) -> Result<PathMutationResult> {
        let target_object_id = self
            .object_id_for_key(target_path)
            .await?
            .unwrap_or_else(generate_object_id);
        let touched_paths = self
            .current_state_touched_paths_for_object_id(&target_object_id, target_path)
            .await?;
        let before_binding = self.current_state_binding(target_path).await?;
        let mut target_index = self
            .load_version_index_by_object_id(&target_object_id)
            .await?
            .unwrap_or_else(|| empty_version_index(&target_object_id));
        let copied_version_id = format!(
            "{version_prefix}-{}-{}",
            unix_ts_nanos(),
            &manifest_hash[..12]
        );
        let parent_version_ids = target_index
            .preferred_head_version_id
            .iter()
            .cloned()
            .collect();

        target_index.versions.insert(
            copied_version_id.clone(),
            FileVersionRecord {
                version_id: copied_version_id,
                object_id: target_object_id.clone(),
                manifest_hash,
                logical_path: Some(target_path.to_string()),
                parent_version_ids,
                state,
                created_at_unix: unix_ts(),
                copied_from_object_id,
                copied_from_version_id,
                copied_from_path: Some(source_path.to_string()),
            },
        );
        target_index.head_version_ids = recompute_head_version_ids(&target_index);
        target_index.preferred_head_version_id = choose_preferred_head(&target_index);
        self.persist_version_index_by_object_id(&target_object_id, &target_index)
            .await?;
        let mut changed_paths = self
            .sync_current_state_for_key_from_index(target_path, &target_index)
            .await?;
        if self.current_state_binding(target_path).await? != before_binding {
            changed_paths.extend(touched_paths);
        }
        self.persist_current_state_with_snapshot_batch(changed_paths, create_snapshot, unix_ts())
            .await?;

        Ok(PathMutationResult::Applied)
    }

    async fn restore_snapshot_object_path_inner(
        &mut self,
        snapshot_state: &SnapshotObjectState,
        source_path: &str,
        target_path: &str,
        create_snapshot: bool,
        overwrite: bool,
    ) -> Result<PathMutationResult> {
        let Some(source) = self
            .snapshot_restore_source(snapshot_state, source_path)
            .await?
        else {
            return Ok(PathMutationResult::SourceMissing);
        };

        self.restore_object_path_from_source(
            source,
            source_path,
            target_path,
            create_snapshot,
            overwrite,
        )
        .await
    }

    async fn snapshot_restore_source(
        &self,
        snapshot_state: &SnapshotObjectState,
        source_path: &str,
    ) -> Result<Option<SnapshotRestoreSource>> {
        let Some(manifest_hash) = snapshot_state.objects.get(source_path).cloned() else {
            return Ok(None);
        };

        let Some(source_object_id) = snapshot_state.object_ids.get(source_path).cloned() else {
            return Ok(Some(SnapshotRestoreSource {
                manifest_hash,
                object_id: None,
                version_id: None,
                state: VersionConsistencyState::Confirmed,
            }));
        };

        let Some(index) = self
            .load_version_index_by_object_id(&source_object_id)
            .await?
        else {
            return Ok(Some(SnapshotRestoreSource {
                manifest_hash,
                object_id: Some(source_object_id),
                version_id: None,
                state: VersionConsistencyState::Confirmed,
            }));
        };

        let matching_record = snapshot_version_record_for_manifest(
            &index,
            &manifest_hash,
            snapshot_state.created_at_unix,
        )
        .or_else(|| {
            index
                .versions
                .values()
                .filter(|record| record.manifest_hash == manifest_hash)
                .max_by(|left, right| {
                    left.created_at_unix
                        .cmp(&right.created_at_unix)
                        .then_with(|| left.version_id.cmp(&right.version_id))
                })
        });

        Ok(Some(SnapshotRestoreSource {
            manifest_hash,
            object_id: Some(source_object_id),
            version_id: matching_record.map(|record| record.version_id.clone()),
            state: matching_record
                .map(|record| record.state.clone())
                .unwrap_or(VersionConsistencyState::Confirmed),
        }))
    }

    async fn version_restore_source(
        &self,
        source_path: &str,
        version_id: &str,
    ) -> Result<Option<SnapshotRestoreSource>> {
        let Some(source_object_id) = self
            .resolve_object_id_for_key_version(source_path, version_id)
            .await?
        else {
            return Ok(None);
        };

        let Some(index) = self
            .load_version_index_by_object_id(&source_object_id)
            .await?
        else {
            return Ok(None);
        };

        let Some(record) = index.versions.get(version_id) else {
            return Ok(None);
        };

        if record.manifest_hash == TOMBSTONE_MANIFEST_HASH {
            return Ok(None);
        }

        Ok(Some(SnapshotRestoreSource {
            manifest_hash: record.manifest_hash.clone(),
            object_id: Some(source_object_id),
            version_id: Some(record.version_id.clone()),
            state: record.state.clone(),
        }))
    }

    pub async fn restore_version_path(
        &mut self,
        source_path: &str,
        version_id: &str,
        target_path: &str,
        overwrite: bool,
    ) -> Result<PathMutationResult> {
        let Some(source) = self.version_restore_source(source_path, version_id).await? else {
            return Ok(PathMutationResult::SourceMissing);
        };

        self.restore_object_path_from_source(source, source_path, target_path, true, overwrite)
            .await
    }

    /// Applies an already-resolved historical restore batch. Target existence
    /// is deliberately checked here, immediately before each mutation.
    pub(crate) async fn restore_resolved_version_paths_batch(
        &mut self,
        restore_requests: &[(String, String, String, String)],
        sources: &[Option<SnapshotRestoreSource>],
    ) -> Result<RestoreResolvedVersionPathsBatchResult> {
        if restore_requests.len() != sources.len() {
            bail!(
                "historical restore request/source count mismatch: {} requests, {} sources",
                restore_requests.len(),
                sources.len()
            );
        }
        let touched_paths = restore_requests
            .iter()
            .map(|(_, _, _, target_path)| target_path.clone())
            .collect::<BTreeSet<_>>();
        let mut before_bindings = HashMap::with_capacity(touched_paths.len());
        for path in &touched_paths {
            before_bindings.insert(path.clone(), self.current_state_binding(path).await?);
        }
        if !touched_paths.is_empty() {
            self.maybe_rotate_snapshot_batch(&touched_paths).await?;
        }
        let mut results = Vec::with_capacity(restore_requests.len());

        for ((source_path, _version_id, _source_object_id, target_path), source) in
            restore_requests.iter().zip(sources)
        {
            let target_exists = match self.current_object_entry(target_path).await {
                Ok(entry) => entry.is_some(),
                Err(err) => {
                    results.push(Err(err));
                    continue;
                }
            };
            if target_exists {
                results.push(Ok(PathMutationResult::TargetExists));
                continue;
            }
            let result = match source {
                Some(source) => {
                    self.restore_object_path_from_source(
                        source.clone(),
                        source_path,
                        target_path,
                        false,
                        false,
                    )
                    .await
                }
                None => Ok(PathMutationResult::SourceMissing),
            };
            results.push(result);
        }

        let finalization_error = match self.changed_paths_after_bindings(&before_bindings).await {
            Ok(changed_paths) if !changed_paths.is_empty() => self
                .record_snapshot_batch(changed_paths, unix_ts())
                .await
                .err(),
            Ok(_) => None,
            Err(err) => Some(err),
        };

        Ok(RestoreResolvedVersionPathsBatchResult {
            results,
            finalization_error,
        })
    }

    async fn resolve_object_id_for_key_history(&self, key: &str) -> Result<Option<String>> {
        if let Some(object_id) = self.object_id_for_key(key).await? {
            return Ok(Some(object_id));
        }

        for index in self.load_all_version_indexes().await? {
            if self.resolve_key_for_version_index(&index).await?.as_deref() == Some(key) {
                return Ok(Some(index.object_id));
            }
        }

        Ok(None)
    }

    async fn resolve_object_id_for_key_version(
        &self,
        key: &str,
        version_id: &str,
    ) -> Result<Option<String>> {
        if let Some(object_id) = self.object_id_for_key(key).await?
            && let Some(index) = self.load_version_index_by_object_id(&object_id).await?
            && index.versions.contains_key(version_id)
        {
            return Ok(Some(object_id));
        }

        for index in self.load_all_version_indexes().await? {
            let Some(record) = index.versions.get(version_id) else {
                continue;
            };

            if record.logical_path.as_deref() == Some(key)
                || self
                    .resolve_key_for_version_record(&index, record)
                    .await?
                    .as_deref()
                    == Some(key)
            {
                return Ok(Some(index.object_id));
            }
        }

        Ok(None)
    }

    async fn build_delete_recreate_loop_cleanup_candidate(
        &self,
        index: FileVersionIndex,
    ) -> Result<DeleteRecreateLoopCleanupCandidateOutcome> {
        if index.versions.is_empty() {
            return Ok(DeleteRecreateLoopCleanupCandidateOutcome::NoDeleteRecreateLoop);
        }

        let mut normalized_versions = Vec::with_capacity(index.versions.len());
        let mut distinct_paths = BTreeSet::<String>::new();
        let mut has_live_version = false;
        let mut has_tombstone_version = false;

        let mut version_ids = index.versions.keys().cloned().collect::<Vec<_>>();
        version_ids.sort();

        for version_id in version_ids {
            let Some(record) = index.versions.get(&version_id) else {
                continue;
            };
            let Some(resolved_path) = self.resolve_key_for_version_record(&index, record).await?
            else {
                return Ok(DeleteRecreateLoopCleanupCandidateOutcome::UnresolvedPath);
            };
            distinct_paths.insert(resolved_path.clone());
            if distinct_paths.len() > 1 {
                return Ok(DeleteRecreateLoopCleanupCandidateOutcome::MultiplePaths);
            }

            if record.manifest_hash == TOMBSTONE_MANIFEST_HASH {
                has_tombstone_version = true;
            } else {
                has_live_version = true;
            }

            normalized_versions.push(DeleteRecreateLoopNormalizedVersionRecord {
                version_id: record.version_id.clone(),
                manifest_hash: record.manifest_hash.clone(),
                logical_path: resolved_path,
                parent_version_ids: record.parent_version_ids.clone(),
                state: record.state.clone(),
                copied_from_object_id: record.copied_from_object_id.clone(),
                copied_from_version_id: record.copied_from_version_id.clone(),
                copied_from_path: record.copied_from_path.clone(),
            });
        }

        if !has_live_version || !has_tombstone_version {
            return Ok(DeleteRecreateLoopCleanupCandidateOutcome::NoDeleteRecreateLoop);
        }

        let Some(key) = distinct_paths.into_iter().next() else {
            return Ok(DeleteRecreateLoopCleanupCandidateOutcome::UnresolvedPath);
        };
        let mut head_version_ids = index.head_version_ids.clone();
        head_version_ids.sort();

        Ok(DeleteRecreateLoopCleanupCandidateOutcome::Candidate(
            Box::new(DeleteRecreateLoopCleanupCandidate {
                key: key.clone(),
                object_id: index.object_id.clone(),
                bound_current: self.object_id_for_key(&key).await?.as_deref()
                    == Some(index.object_id.as_str()),
                signature: DeleteRecreateLoopNormalizedIndexSignature {
                    preferred_head_version_id: index.preferred_head_version_id.clone(),
                    head_version_ids,
                    versions: normalized_versions,
                },
                index,
            }),
        ))
    }

    async fn choose_replication_bundle_object_id(
        &self,
        bundle: &ReplicationExportBundle,
        key: &str,
        resolved_version_id: &str,
        created_at_unix: u64,
    ) -> Result<ReplicationImportLineageChoice> {
        if bundle.manifest_hash == TOMBSTONE_MANIFEST_HASH {
            if let Some(object_id) = nonempty_object_id(bundle.object_id.clone()) {
                return Ok(ReplicationImportLineageChoice::existing(object_id));
            }
            if let Some(version_id) = bundle.version_id.as_deref()
                && let Some(object_id) = self
                    .resolve_object_id_for_key_version(key, version_id)
                    .await?
            {
                return Ok(ReplicationImportLineageChoice::existing(object_id));
            }
            if let Some(object_id) = self.resolve_object_id_for_key_history(key).await? {
                return Ok(ReplicationImportLineageChoice::existing(object_id));
            }
            return Ok(ReplicationImportLineageChoice::existing(
                generate_object_id(),
            ));
        }

        if let Some(source_object_id) = nonempty_object_id(bundle.object_id.clone()) {
            if !bundle.selected_is_preferred_head {
                if let Some(version_id) = bundle.version_id.as_deref()
                    && let Some(object_id) = self
                        .resolve_object_id_for_key_version(key, version_id)
                        .await?
                {
                    return Ok(ReplicationImportLineageChoice::existing(object_id));
                }

                if let Some(object_id) = self.object_id_for_key(key).await? {
                    return Ok(ReplicationImportLineageChoice::existing(object_id));
                }

                if let Some(object_id) = self.resolve_object_id_for_key_history(key).await? {
                    return Ok(ReplicationImportLineageChoice::existing(object_id));
                }

                return Ok(ReplicationImportLineageChoice::existing(source_object_id));
            }

            if let Some(index) = self
                .load_version_index_by_object_id(&source_object_id)
                .await?
            {
                let preferred_head = index
                    .preferred_head_version_id
                    .as_ref()
                    .and_then(|version_id| index.versions.get(version_id));
                let preferred_is_tombstone = preferred_head
                    .map(|record| record.manifest_hash == TOMBSTONE_MANIFEST_HASH)
                    .unwrap_or(false);
                if preferred_is_tombstone
                    && index.preferred_head_version_id.as_deref() != Some(resolved_version_id)
                {
                    return Ok(ReplicationImportLineageChoice::conflict_recreated(
                        generate_object_id(),
                    ));
                }
            }

            return Ok(ReplicationImportLineageChoice::existing(source_object_id));
        }

        if let Some(current_object_id) = self.object_id_for_key(key).await?
            && let Some(index) = self
                .load_version_index_by_object_id(&current_object_id)
                .await?
            && let Some(existing) = index.versions.get(resolved_version_id)
        {
            let expected = FileVersionRecord {
                version_id: resolved_version_id.to_string(),
                object_id: current_object_id.clone(),
                manifest_hash: bundle.manifest_hash.clone(),
                logical_path: Some(key.to_string()),
                parent_version_ids: bundle.parent_version_ids.clone(),
                state: bundle.state.clone(),
                created_at_unix,
                copied_from_object_id: bundle.copied_from_object_id.clone(),
                copied_from_version_id: bundle.copied_from_version_id.clone(),
                copied_from_path: bundle.copied_from_path.clone(),
            };
            if replication_bundle_record_matches(existing, &expected) {
                return Ok(ReplicationImportLineageChoice::existing(current_object_id));
            }
        }

        if let Some(version_id) = bundle.version_id.as_deref()
            && let Some(object_id) = self
                .resolve_object_id_for_key_version(key, version_id)
                .await?
        {
            return Ok(ReplicationImportLineageChoice::existing(object_id));
        }

        if let Some(object_id) = self.object_id_for_key(key).await? {
            return Ok(ReplicationImportLineageChoice::existing(object_id));
        }

        if !bundle.selected_is_preferred_head
            && let Some(object_id) = self.resolve_object_id_for_key_history(key).await?
        {
            return Ok(ReplicationImportLineageChoice::existing(object_id));
        }

        Ok(ReplicationImportLineageChoice::existing(
            generate_object_id(),
        ))
    }

    async fn prune_conflicting_replication_bundle_versions(
        &mut self,
        key: &str,
        keep_record: &FileVersionRecord,
    ) -> Result<BTreeSet<String>> {
        let mut indexes = self.load_all_version_indexes().await?;
        let mut changed_paths = BTreeSet::new();

        for mut index in indexes.drain(..) {
            let Some(existing) = index.versions.get(&keep_record.version_id).cloned() else {
                continue;
            };
            if existing.logical_path.as_deref() != Some(key) {
                continue;
            }
            if index.object_id == keep_record.object_id
                && replication_bundle_record_matches(&existing, keep_record)
            {
                continue;
            }

            index.versions.remove(&keep_record.version_id);
            index.head_version_ids = recompute_head_version_ids(&index);
            index.preferred_head_version_id = choose_preferred_head(&index);

            if index.versions.is_empty() {
                self.delete_version_index_by_object_id(&index.object_id)
                    .await?;
                changed_paths.extend(
                    self.remove_current_state_bindings_for_object_id(&index.object_id)
                        .await?,
                );
                continue;
            }

            self.persist_version_index_by_object_id(&index.object_id, &index)
                .await?;
            changed_paths.extend(
                self.sync_current_state_for_key_from_index(key, &index)
                    .await?,
            );
        }

        Ok(changed_paths)
    }

    async fn replica_tombstone_supersedes_current_key(
        &self,
        key: &str,
        current_object_id: &str,
        bundle: &ReplicationExportBundle,
    ) -> Result<bool> {
        let Some(index) = self
            .load_version_index_by_object_id(current_object_id)
            .await?
        else {
            return Ok(false);
        };
        let Some(current_head_id) = index.preferred_head_version_id.as_ref() else {
            return Ok(false);
        };
        let Some(current_record) = index.versions.get(current_head_id) else {
            return Ok(false);
        };
        if current_record.logical_path.as_deref() != Some(key)
            || current_record.manifest_hash == TOMBSTONE_MANIFEST_HASH
        {
            return Ok(false);
        }

        let tombstone_order = replica_version_order_key(
            bundle.version_id.as_deref(),
            bundle.created_at_unix.unwrap_or_default(),
        );
        let current_order = replica_version_order_key(
            Some(current_record.version_id.as_str()),
            current_record.created_at_unix,
        );

        Ok(tombstone_order > current_order)
    }

    async fn resolve_key_for_version_index(
        &self,
        index: &FileVersionIndex,
    ) -> Result<Option<String>> {
        if let Some(preferred_head) = index
            .preferred_head_version_id
            .as_ref()
            .and_then(|version_id| index.versions.get(version_id))
            .and_then(|record| record.logical_path.clone())
        {
            return Ok(Some(preferred_head));
        }

        if let Some(any_logical_path) = index
            .versions
            .values()
            .find_map(|record| record.logical_path.clone())
        {
            return Ok(Some(any_logical_path));
        }

        for record in index.versions.values() {
            if record.manifest_hash == TOMBSTONE_MANIFEST_HASH {
                continue;
            }

            match self.load_manifest_by_hash(&record.manifest_hash).await {
                Ok(Some(manifest)) => return Ok(Some(manifest.key)),
                Ok(None) => continue,
                Err(err) => {
                    warn!(
                        manifest_hash = %record.manifest_hash,
                        object_id = %index.object_id,
                        version_id = %record.version_id,
                        error = %err,
                        "manifest unreadable or invalid while resolving version key; skipping record"
                    );
                }
            }
        }

        Ok(None)
    }

    async fn resolve_key_for_version_record(
        &self,
        index: &FileVersionIndex,
        record: &FileVersionRecord,
    ) -> Result<Option<String>> {
        if let Some(logical_path) = record.logical_path.clone() {
            return Ok(Some(logical_path));
        }

        if record.manifest_hash != TOMBSTONE_MANIFEST_HASH {
            match self.load_manifest_by_hash(&record.manifest_hash).await {
                Ok(Some(manifest)) => return Ok(Some(manifest.key)),
                Ok(None) => {}
                Err(err) => {
                    warn!(
                        manifest_hash = %record.manifest_hash,
                        object_id = %index.object_id,
                        version_id = %record.version_id,
                        error = %err,
                        "manifest unreadable or invalid while resolving version key; falling back to index lookup"
                    );
                }
            }
        }

        self.resolve_key_for_version_index(index).await
    }

    async fn maybe_rotate_snapshot_batch(
        &mut self,
        touched_paths: &BTreeSet<String>,
    ) -> Result<()> {
        if touched_paths.is_empty() {
            return Ok(());
        }

        let Some(batch) = self.snapshot_batch.as_ref() else {
            return Ok(());
        };

        let has_overlap = touched_paths
            .iter()
            .any(|path| batch.dirty_paths.contains(path.as_str()));
        let exceeds_time_window = unix_ts().saturating_sub(batch.started_at_unix)
            > SNAPSHOT_HISTORY_MAX_BATCH_WINDOW_SECS;

        if has_overlap || exceeds_time_window {
            self.snapshot_batch = None;
            self.metadata_store
                .persist_snapshot_batch_state(None)
                .await?;
        }

        Ok(())
    }

    async fn record_snapshot_batch(
        &mut self,
        changed_paths: BTreeSet<String>,
        changed_at_unix: u64,
    ) -> Result<String> {
        if changed_paths.is_empty() {
            bail!("snapshot batch requires at least one changed path");
        }

        let (snapshot_id, last_changed_at_unix) = {
            let batch = self
                .snapshot_batch
                .get_or_insert_with(|| ActiveSnapshotBatch {
                    snapshot_id: format!("snap-batch-{}", Uuid::now_v7()),
                    started_at_unix: changed_at_unix,
                    last_changed_at_unix: changed_at_unix,
                    dirty_paths: BTreeSet::new(),
                });
            batch.last_changed_at_unix = changed_at_unix;
            batch.dirty_paths.extend(changed_paths);
            (batch.snapshot_id.clone(), batch.last_changed_at_unix)
        };

        let current_state = self.metadata_store.load_current_state().await?;
        let manifest = SnapshotManifest {
            id: snapshot_id.clone(),
            created_at_unix: last_changed_at_unix,
            objects: current_state.objects,
            object_ids: current_state.object_ids,
        };

        self.metadata_store
            .persist_snapshot_manifest(&manifest)
            .await?;
        self.metadata_store
            .persist_snapshot_batch_state(self.snapshot_batch.as_ref())
            .await?;

        Ok(snapshot_id)
    }

    async fn persist_current_state_with_snapshot_batch(
        &mut self,
        changed_paths: BTreeSet<String>,
        create_snapshot: bool,
        changed_at_unix: u64,
    ) -> Result<Option<String>> {
        if !create_snapshot || changed_paths.is_empty() {
            return Ok(None);
        }

        Ok(Some(
            self.record_snapshot_batch(changed_paths, changed_at_unix)
                .await?,
        ))
    }

    async fn create_snapshot(&mut self) -> Result<String> {
        let created_at_unix = unix_ts();
        let current_state = self.metadata_store.load_current_state().await?;
        let object_map_payload = serde_json::to_vec(&(
            current_state.objects.clone(),
            current_state.object_ids.clone(),
        ))?;
        let state_hash = hash_hex(&object_map_payload);
        let snapshot_id = format!("snap-{}-{}", unix_ts_nanos(), &state_hash[..12]);

        let manifest = SnapshotManifest {
            id: snapshot_id.clone(),
            created_at_unix,
            objects: current_state.objects,
            object_ids: current_state.object_ids,
        };

        self.metadata_store
            .persist_snapshot_manifest(&manifest)
            .await?;
        if self.snapshot_batch.is_some() {
            self.snapshot_batch = None;
            self.metadata_store
                .persist_snapshot_batch_state(None)
                .await?;
        }

        Ok(snapshot_id)
    }

    #[cfg(test)]
    fn active_snapshot_batch_id_for_test(&self) -> Option<String> {
        self.snapshot_batch
            .as_ref()
            .map(|batch| batch.snapshot_id.clone())
    }

    #[cfg(test)]
    async fn set_snapshot_batch_started_at_unix_for_test(
        &mut self,
        started_at_unix: u64,
    ) -> Result<()> {
        if let Some(batch) = self.snapshot_batch.as_mut() {
            batch.started_at_unix = started_at_unix;
            self.metadata_store
                .persist_snapshot_batch_state(self.snapshot_batch.as_ref())
                .await?;
        }
        Ok(())
    }

    async fn read_snapshot(&self, snapshot_id: &str) -> Result<Option<SnapshotManifest>> {
        self.load_snapshot_manifest(snapshot_id).await
    }

    async fn collect_referenced_manifest_hashes(&self) -> Result<HashSet<String>> {
        #[cfg(test)]
        if let Some(hook) = &self.cleanup_unreferenced_test_hook {
            hook.block_during_history_collection().await;
        }
        Ok(self
            .retained_content()
            .await?
            .manifests
            .into_keys()
            .collect())
    }

    /// Lists manifest files present in the manifest store without parsing their
    /// content, so GC's orphan scan doesn't have to hold every manifest's bytes in
    /// memory just to enumerate hashes.
    async fn list_manifest_paths(&self) -> Result<Vec<PathBuf>> {
        let mut paths = Vec::<PathBuf>::new();
        for storage_path in self.storage_pool.path_stats_roots() {
            if !storage_path.available {
                continue;
            }
            let mut entries = match fs::read_dir(&storage_path.manifests_dir).await {
                Ok(entries) => entries,
                Err(_) => continue,
            };
            while let Some(entry) = entries.next_entry().await? {
                let path = entry.path();
                if path.extension().and_then(|s| s.to_str()) != Some("json") {
                    continue;
                }

                let Some(file_stem) = path.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                if manifest_hash_looks_safe_filename(file_stem) {
                    paths.push(path);
                }
            }
        }

        Ok(paths)
    }

    async fn collect_chunk_file_paths(&self) -> Result<Vec<(PathBuf, Option<String>)>> {
        let mut files = Vec::<(PathBuf, Option<String>)>::new();
        let mut dirs = self
            .storage_pool
            .path_stats_roots()
            .filter(|path| path.available)
            .map(|path| path.chunks_dir.clone())
            .collect::<Vec<_>>();

        while let Some(dir) = dirs.pop() {
            let mut entries = match fs::read_dir(&dir).await {
                Ok(entries) => entries,
                Err(_) => continue,
            };

            while let Some(entry) = entries.next_entry().await? {
                let path = entry.path();
                let ftype = entry.file_type().await?;
                if ftype.is_dir() {
                    dirs.push(path);
                } else if ftype.is_file() {
                    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                        continue;
                    };
                    let hash = manifest_hash_looks_safe_filename(name).then(|| name.to_string());
                    if hash.is_none() && !is_atomic_chunk_temp_file_name(name) {
                        continue;
                    }
                    // Temp files are unindexed and absent from store-byte
                    // accounting. Keep only the atomic-write form so a
                    // crashed install is reaped without treating arbitrary
                    // files in the chunk tree as content.
                    files.push((path, hash));
                }
            }
        }

        Ok(files)
    }

    fn version_index_locator(&self, object_id: &str) -> String {
        format!(
            "{}#version_indexes/{}",
            self.metadata_db_path.display(),
            object_id
        )
    }

    fn tombstone_archive_dir(&self) -> PathBuf {
        self.root_dir.join("state").join("tombstone_archive")
    }

    async fn load_all_version_indexes(&self) -> Result<Vec<FileVersionIndex>> {
        self.metadata_store.load_all_version_indexes().await
    }

    async fn delete_snapshots_by_id(&self, snapshot_ids: &[String]) -> Result<()> {
        self.metadata_store
            .delete_snapshots_by_id(snapshot_ids)
            .await
    }

    async fn vacuum_metadata_store(&self) -> Result<bool> {
        self.metadata_store.vacuum_metadata_store().await
    }

    async fn has_version_index(&self, object_id: &str) -> Result<bool> {
        self.metadata_store.has_version_index(object_id).await
    }

    async fn delete_version_index_by_object_id(&self, object_id: &str) -> Result<()> {
        self.metadata_store
            .delete_version_index_by_object_id(object_id)
            .await
    }

    async fn list_media_cache_fingerprints(&self) -> Result<Vec<String>> {
        self.metadata_store.list_media_cache_fingerprints().await
    }

    async fn list_archive_paths(&self) -> Result<Vec<PathBuf>> {
        let archive_dir = self.tombstone_archive_dir();
        if !fs::try_exists(&archive_dir).await? {
            return Ok(Vec::new());
        }

        let mut entries = fs::read_dir(&archive_dir).await?;
        let mut paths = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if path.extension().and_then(|value| value.to_str()) == Some("jsonl") {
                paths.push(path);
            }
        }
        Ok(paths)
    }

    async fn validate_archive_file(&self, file_name: &str) -> Result<PathBuf> {
        if file_name.contains('/') || file_name.contains('\\') {
            bail!("archive file name must not include path separators");
        }
        if Path::new(file_name)
            .extension()
            .and_then(|value| value.to_str())
            != Some("jsonl")
        {
            bail!("archive file must end with .jsonl");
        }

        let path = self.tombstone_archive_dir().join(file_name);
        if !fs::try_exists(&path).await? {
            bail!("archive file not found: {}", path.display());
        }
        Ok(path)
    }
}

fn is_atomic_chunk_temp_file_name(name: &str) -> bool {
    let Some((hash, suffix)) = name.split_once(".tmp-") else {
        return false;
    };
    manifest_hash_looks_safe_filename(hash) && !suffix.is_empty()
}

impl MetadataDbDistributionLoader {
    pub(crate) async fn load_with_progress(
        &self,
        progress: Option<MetadataDbLogicalProgressCallback>,
    ) -> Result<MetadataDbLogicalDistribution> {
        let mut tables = self
            .metadata_store
            .load_metadata_db_logical_breakdown(progress)
            .await?;
        tables.sort_by(|left, right| {
            right
                .tracked_value_bytes
                .cmp(&left.tracked_value_bytes)
                .then_with(|| right.row_count.cmp(&left.row_count))
                .then_with(|| left.table.cmp(&right.table))
        });

        Ok(MetadataDbLogicalDistribution {
            backend: self.metadata_backend_kind,
            generated_at_unix: unix_ts(),
            total_row_count: tables.iter().map(|table| table.row_count).sum(),
            total_tracked_value_bytes: tables.iter().map(|table| table.tracked_value_bytes).sum(),
            tables,
        })
    }
}

fn empty_version_index(object_id: &str) -> FileVersionIndex {
    FileVersionIndex {
        object_id: object_id.to_string(),
        versions: HashMap::new(),
        head_version_ids: Vec::new(),
        preferred_head_version_id: None,
        identity_was_normalized: false,
        persisted_object_id: String::new(),
    }
}

fn decode_version_index(
    persisted_object_id: &str,
    payload: &[u8],
    backend: &str,
) -> Result<FileVersionIndex> {
    let mut index = serde_json::from_slice::<FileVersionIndex>(payload)
        .with_context(|| format!("invalid version index in {backend}"))?;
    index.persisted_object_id = persisted_object_id.to_string();
    index.identity_was_normalized =
        normalize_version_index_identity(persisted_object_id, &mut index, backend, Some(payload));
    Ok(index)
}

fn normalize_version_index_identity(
    persisted_object_id: &str,
    index: &mut FileVersionIndex,
    source: &str,
    payload: Option<&[u8]>,
) -> bool {
    let canonical_object_id = if persisted_object_id.trim().is_empty() {
        if index.object_id.trim().is_empty() {
            let payload_hash = payload.map(hash_hex).unwrap_or_else(generate_object_id);
            format!("legacy-empty-index-{payload_hash}")
        } else {
            index.object_id.clone()
        }
    } else {
        persisted_object_id.to_string()
    };
    let mut normalized = persisted_object_id.trim().is_empty();
    if index.object_id != canonical_object_id {
        warn!(
            row_object_id = persisted_object_id,
            payload_object_id = %index.object_id,
            source,
            "normalizing mismatched version index identity to the persisted row identity"
        );
        index.object_id = canonical_object_id;
        normalized = true;
    }
    for record in index.versions.values_mut() {
        if record.object_id.trim().is_empty() {
            record.object_id = index.object_id.clone();
            normalized = true;
        } else if record.object_id != index.object_id {
            warn!(
                index_object_id = %index.object_id,
                version_id = %record.version_id,
                record_object_id = %record.object_id,
                source,
                "normalizing mismatched version record identity to the persisted row identity"
            );
            record.object_id = index.object_id.clone();
            normalized = true;
        }
    }
    normalized
}

fn validate_version_index_identity(object_id: &str, index: &FileVersionIndex) -> Result<()> {
    if object_id.trim().is_empty() {
        bail!("object_id must not be empty");
    }
    if index.object_id != object_id {
        bail!(
            "refusing to change object identity: expected={object_id} actual={}",
            index.object_id
        );
    }
    if let Some(record) = index
        .versions
        .values()
        .find(|record| record.object_id != object_id)
    {
        bail!(
            "refusing to persist version with a different object identity: object_id={object_id} version_id={} version_object_id={}",
            record.version_id,
            record.object_id
        );
    }
    Ok(())
}

enum DeleteRecreateLoopCleanupCandidateOutcome {
    Candidate(Box<DeleteRecreateLoopCleanupCandidate>),
    UnresolvedPath,
    MultiplePaths,
    NoDeleteRecreateLoop,
}

struct DeleteRecreateLoopCleanupCandidate {
    key: String,
    object_id: String,
    bound_current: bool,
    signature: DeleteRecreateLoopNormalizedIndexSignature,
    index: FileVersionIndex,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct DeleteRecreateLoopNormalizedIndexSignature {
    preferred_head_version_id: Option<String>,
    head_version_ids: Vec<String>,
    versions: Vec<DeleteRecreateLoopNormalizedVersionRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct DeleteRecreateLoopNormalizedVersionRecord {
    version_id: String,
    manifest_hash: String,
    logical_path: String,
    parent_version_ids: Vec<String>,
    state: VersionConsistencyState,
    copied_from_object_id: Option<String>,
    copied_from_version_id: Option<String>,
    copied_from_path: Option<String>,
}

fn select_delete_recreate_loop_cleanup_canonical(
    candidates: &[DeleteRecreateLoopCleanupCandidate],
) -> usize {
    candidates
        .iter()
        .enumerate()
        .max_by(|(left_idx, left), (right_idx, right)| {
            left.bound_current
                .cmp(&right.bound_current)
                .then_with(|| left.index.versions.len().cmp(&right.index.versions.len()))
                .then_with(|| right.object_id.cmp(&left.object_id))
                .then_with(|| right_idx.cmp(left_idx))
        })
        .map(|(idx, _)| idx)
        .unwrap_or(0)
}

fn replication_bundle_record_matches(
    existing: &FileVersionRecord,
    expected: &FileVersionRecord,
) -> bool {
    existing.version_id == expected.version_id
        && existing.object_id == expected.object_id
        && existing.manifest_hash == expected.manifest_hash
        && existing.logical_path == expected.logical_path
        && existing.parent_version_ids == expected.parent_version_ids
        && existing.state == expected.state
        && existing.created_at_unix == expected.created_at_unix
        && existing.copied_from_object_id == expected.copied_from_object_id
        && existing.copied_from_version_id == expected.copied_from_version_id
        && existing.copied_from_path == expected.copied_from_path
}

struct ReplicationImportLineageChoice {
    object_id: String,
    conflict_recreated: bool,
}

impl ReplicationImportLineageChoice {
    fn existing(object_id: String) -> Self {
        Self {
            object_id,
            conflict_recreated: false,
        }
    }

    fn conflict_recreated(object_id: String) -> Self {
        Self {
            object_id,
            conflict_recreated: true,
        }
    }
}

fn replica_version_order_key(version_id: Option<&str>, created_at_unix: u64) -> (u64, u128) {
    let version_nanos = version_id
        .and_then(parse_replica_version_nanos)
        .unwrap_or_else(|| u128::from(created_at_unix).saturating_mul(1_000_000_000));
    (created_at_unix, version_nanos)
}

fn parse_replica_version_nanos(version_id: &str) -> Option<u128> {
    let (_, suffix) = version_id.split_once('-')?;
    let timestamp = suffix.split('-').next()?;
    timestamp.parse::<u128>().ok()
}

pub(super) fn content_fingerprint_from_manifest(manifest: &ObjectManifest) -> String {
    content_fingerprint_from_chunk_refs(
        manifest.total_size_bytes as u64,
        manifest
            .chunks
            .iter()
            .map(|chunk| (chunk.hash.as_str(), chunk.size_bytes as u64)),
    )
}

async fn file_size_bytes(path: &Path) -> Result<u64> {
    match fs::metadata(path).await {
        Ok(metadata) => Ok(metadata.len()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(err) => Err(err).with_context(|| format!("failed to stat {}", path.display())),
    }
}

async fn directory_size_bytes(root: &Path) -> Result<u64> {
    Ok(directory_file_stats(root).await?.1)
}

async fn directory_file_stats(root: &Path) -> Result<(usize, u64)> {
    match fs::metadata(root).await {
        Ok(metadata) if metadata.is_file() => return Ok((1, metadata.len())),
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok((0, 0)),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to stat {}", root.display()));
        }
    }

    let mut files = 0usize;
    let mut total = 0u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let mut entries = match fs::read_dir(&dir).await {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("failed to read {}", dir.display()));
            }
        };

        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            let metadata = entry
                .metadata()
                .await
                .with_context(|| format!("failed to stat {}", path.display()))?;
            if metadata.is_dir() {
                stack.push(path);
            } else if metadata.is_file() {
                files += 1;
                total = total.saturating_add(metadata.len());
            }
        }
    }

    Ok((files, total))
}

fn generate_object_id() -> String {
    format!("obj-{}", Uuid::now_v7())
}

fn nonempty_object_id(object_id: Option<String>) -> Option<String> {
    object_id.filter(|object_id| !object_id.trim().is_empty())
}

fn generate_unclaimed_object_id(claimed_object_ids: &mut HashSet<String>) -> String {
    loop {
        let object_id = generate_object_id();
        if claimed_object_ids.insert(object_id.clone()) {
            return object_id;
        }
    }
}

fn update_legacy_object_id_candidate(
    candidates_by_binding: &mut HashMap<(String, String), LegacyObjectIdCandidate>,
    path: &str,
    manifest_hash: &str,
    object_id: &str,
    priority: u8,
    created_at_unix: u64,
) {
    let key = (path.to_string(), manifest_hash.to_string());
    let candidate = LegacyObjectIdCandidate {
        object_id: object_id.to_string(),
        priority,
        created_at_unix,
    };
    let replace = candidates_by_binding.get(&key).is_none_or(|existing| {
        (
            candidate.priority,
            candidate.created_at_unix,
            candidate.object_id.as_str(),
        ) > (
            existing.priority,
            existing.created_at_unix,
            existing.object_id.as_str(),
        )
    });
    if replace {
        candidates_by_binding.insert(key, candidate);
    }
}

fn recompute_head_version_ids(index: &FileVersionIndex) -> Vec<String> {
    let mut all_ids: HashSet<String> = index.versions.keys().cloned().collect();
    for record in index.versions.values() {
        for parent in &record.parent_version_ids {
            all_ids.remove(parent);
        }
    }

    let mut heads: Vec<String> = all_ids.into_iter().collect();
    heads.sort();
    heads
}

fn recoverable_tombstone_ancestor(
    index: &FileVersionIndex,
    tombstone: &FileVersionRecord,
) -> Option<FileVersionRecord> {
    let mut pending = tombstone.parent_version_ids.clone();
    let mut visited = HashSet::new();

    while let Some(version_id) = pending.pop() {
        if !visited.insert(version_id.clone()) {
            continue;
        }
        let Some(record) = index.versions.get(&version_id) else {
            continue;
        };
        if record.manifest_hash != TOMBSTONE_MANIFEST_HASH {
            return Some(record.clone());
        }
        pending.extend(record.parent_version_ids.iter().cloned());
    }

    None
}

fn choose_preferred_head(index: &FileVersionIndex) -> Option<String> {
    choose_preferred_head_with_reason(index).map(|(id, _)| id)
}

fn choose_preferred_head_with_reason(
    index: &FileVersionIndex,
) -> Option<(String, PreferredHeadReason)> {
    let mut heads: Vec<&FileVersionRecord> = index
        .head_version_ids
        .iter()
        .filter_map(|head| index.versions.get(head))
        .collect();

    if heads.is_empty() {
        return None;
    }

    heads.sort_by(|a, b| {
        rank_state(&b.state)
            .cmp(&rank_state(&a.state))
            .then_with(|| b.created_at_unix.cmp(&a.created_at_unix))
            .then_with(|| b.version_id.cmp(&a.version_id))
    });

    let top = heads.first()?;

    let tied_on_rank_and_time = heads.iter().skip(1).any(|entry| {
        rank_state(&entry.state) == rank_state(&top.state)
            && entry.created_at_unix == top.created_at_unix
    });

    let reason = if tied_on_rank_and_time {
        PreferredHeadReason::DeterministicTiebreakVersionId
    } else if top.state == VersionConsistencyState::Confirmed {
        PreferredHeadReason::ConfirmedPreferredOverProvisional
    } else {
        PreferredHeadReason::ProvisionalFallbackNoConfirmed
    };

    Some((top.version_id.clone(), reason))
}

fn manifest_hash_for_read_mode(
    index: &FileVersionIndex,
    read_mode: ObjectReadMode,
) -> Option<String> {
    version_record_for_read_mode(index, read_mode).map(|record| record.manifest_hash.clone())
}

fn version_record_for_read_mode(
    index: &FileVersionIndex,
    read_mode: ObjectReadMode,
) -> Option<&FileVersionRecord> {
    let mut heads: Vec<&FileVersionRecord> = index
        .head_version_ids
        .iter()
        .filter_map(|head| index.versions.get(head))
        .collect();

    if heads.is_empty() {
        return None;
    }

    match read_mode {
        ObjectReadMode::Preferred => {
            let preferred = choose_preferred_head(index)?;
            index.versions.get(&preferred)
        }
        ObjectReadMode::ConfirmedOnly => {
            heads.retain(|record| record.state == VersionConsistencyState::Confirmed);

            heads.sort_by(|a, b| {
                b.created_at_unix
                    .cmp(&a.created_at_unix)
                    .then_with(|| b.version_id.cmp(&a.version_id))
            });

            heads.first().copied()
        }
        ObjectReadMode::ProvisionalAllowed => {
            heads.sort_by(|a, b| {
                b.created_at_unix
                    .cmp(&a.created_at_unix)
                    .then_with(|| b.version_id.cmp(&a.version_id))
            });

            heads.first().copied()
        }
    }
}

fn snapshot_version_record_for_manifest<'a>(
    index: &'a FileVersionIndex,
    manifest_hash: &str,
    max_created_at_unix: u64,
) -> Option<&'a FileVersionRecord> {
    index
        .versions
        .values()
        .filter(|record| record.manifest_hash == manifest_hash)
        .filter(|record| record.created_at_unix <= max_created_at_unix)
        .max_by(|left, right| {
            left.created_at_unix
                .cmp(&right.created_at_unix)
                .then_with(|| left.version_id.cmp(&right.version_id))
        })
}

fn snapshot_changed_paths(
    previous: Option<&SnapshotManifest>,
    current: &SnapshotManifest,
) -> BTreeSet<String> {
    let mut candidate_paths = BTreeSet::new();

    if let Some(previous) = previous {
        candidate_paths.extend(previous.objects.keys().cloned());
        candidate_paths.extend(previous.object_ids.keys().cloned());
    }
    candidate_paths.extend(current.objects.keys().cloned());
    candidate_paths.extend(current.object_ids.keys().cloned());

    candidate_paths
        .into_iter()
        .filter(|path| {
            snapshot_path_binding(previous, path) != snapshot_path_binding(Some(current), path)
        })
        .collect()
}

fn snapshot_path_binding<'a>(
    snapshot: Option<&'a SnapshotManifest>,
    path: &str,
) -> (Option<&'a str>, Option<&'a str>) {
    let manifest_hash = snapshot
        .and_then(|snapshot| snapshot.objects.get(path))
        .map(String::as_str);
    let object_id = snapshot
        .and_then(|snapshot| snapshot.object_ids.get(path))
        .map(String::as_str);
    (manifest_hash, object_id)
}

fn rank_state(state: &VersionConsistencyState) -> u8 {
    match state {
        VersionConsistencyState::Confirmed => 2,
        VersionConsistencyState::Provisional => 1,
    }
}

enum LocalChunkIntegrity {
    Valid,
    Missing,
    SizeMismatch { actual_size_bytes: u64 },
    HashMismatch { actual_hash: String },
}

async fn validate_chunk_path_integrity(
    chunk_path: &Path,
    hash: &str,
    expected_size_bytes: usize,
) -> Result<LocalChunkIntegrity> {
    let payload = match fs::read(&chunk_path).await {
        Ok(payload) => payload,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(LocalChunkIntegrity::Missing);
        }
        Err(err) => return Err(err.into()),
    };

    if payload.len() != expected_size_bytes {
        return Ok(LocalChunkIntegrity::SizeMismatch {
            actual_size_bytes: payload.len() as u64,
        });
    }

    let actual_hash = hash_hex(&payload);
    if actual_hash != hash {
        return Ok(LocalChunkIntegrity::HashMismatch { actual_hash });
    }

    Ok(LocalChunkIntegrity::Valid)
}

pub(super) fn chunk_path_for_hash(chunks_dir: &Path, hash: &str) -> anyhow::Result<PathBuf> {
    if hash.len() != blake3::OUT_LEN * 2 || !hash.chars().all(|c| c.is_ascii_hexdigit()) {
        anyhow::bail!("invalid chunk hash: {hash}");
    }
    let prefix = &hash[..2];
    Ok(chunks_dir.join(prefix).join(hash))
}

pub(super) fn hash_hex(data: &[u8]) -> String {
    blake3::hash(data).to_hex().to_string()
}

pub(super) fn unix_ts() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn unix_ts_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

pub(super) async fn write_atomic(path: &Path, payload: &[u8]) -> Result<()> {
    write_atomic_impl(path, payload, false).await
}

async fn write_atomic_overwrite(path: &Path, payload: &[u8]) -> Result<()> {
    write_atomic_impl(path, payload, true).await
}

async fn write_atomic_impl(path: &Path, payload: &[u8], overwrite_existing: bool) -> Result<()> {
    let total_started_at = Instant::now();
    let parent = path
        .parent()
        .with_context(|| format!("path has no parent: {}", path.display()))?;
    fs::create_dir_all(parent).await?;

    let tmp = path.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));

    let write_started_at = Instant::now();
    fs::write(&tmp, payload).await?;
    let write_ms = write_started_at.elapsed().as_millis();
    let rename_started_at = Instant::now();
    if overwrite_existing {
        match fs::metadata(path).await {
            Ok(metadata) if metadata.is_dir() => {
                fs::remove_dir_all(path).await?;
            }
            Ok(_) => {
                fs::remove_file(path).await?;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    fs::rename(&tmp, path)
        .await
        .with_context(|| format!("failed to move {} -> {}", tmp.display(), path.display()))?;
    let rename_ms = rename_started_at.elapsed().as_millis();

    let total_ms = total_started_at.elapsed().as_millis();
    if total_ms >= SLOW_STORAGE_WRITE_LOG_THRESHOLD_MS {
        info!(
            path = %path.display(),
            size_bytes = payload.len(),
            write_ms,
            rename_ms,
            total_ms,
            "slow atomic file write"
        );
    }

    Ok(())
}

#[cfg(test)]
#[path = "../storage_tests.rs"]
mod tests;
