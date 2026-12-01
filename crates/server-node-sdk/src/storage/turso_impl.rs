use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use common::NodeId;
use common::xmp::XmpGeoLocation;
use tracing::warn;
use turso::params_from_iter;
use turso::transaction::{DropBehavior, Transaction, TransactionBehavior};

use super::content_recovery::ContentRepairTask;
use crate::cluster::NodeDescriptor;
use crate::membership::MembershipRecord;
#[cfg(test)]
use crate::operations::{OperationPriority, OperationProgress};
use crate::operations::{OperationResultChunk, OperationRun, OperationRunStatus};

mod gallery;

const DEFAULT_TURSO_GALLERY_READ_CONNECTION_COUNT: usize = 4;
const DEFAULT_TURSO_GALLERY_SUMMARY_READ_CONNECTION_COUNT: usize = 1;
const DEFAULT_TURSO_SCAN_READ_CONNECTION_COUNT: usize = 4;
const DEFAULT_TURSO_LOOKUP_READ_CONNECTION_COUNT: usize = 4;

use super::{
    ActiveSnapshotBatch, AdminAuditEvent, CONTENT_REPAIR_SOURCE_CHANGE_MIN_RETRY_INTERVAL_SECS,
    CONTENT_REPAIR_TASK_LEGACY_FINGERPRINT, CachedChunkRecord, CachedMediaMetadata,
    ClientCredentialState, ClusterReplicaViews, CurrentObjectEntry, CurrentState, DataChangeEvent,
    DataChangeEventQuery, DataScrubRunRecord, FileVersionIndex, GALLERY_SIDECAR_GPS_BACKFILL_KEY,
    GALLERY_SIDECAR_LABEL_BACKFILL_KEY, GalleryDeltaCursorError, GalleryDeltaPage,
    GalleryDeltaScope, GalleryIndexPage, GalleryIndexQuery, GalleryMapClusterEntriesQuery,
    GalleryMapClusterPage, GalleryMapClusterQuery, GallerySummaryCache,
    HISTORY_HEAD_PROJECTION_BACKFILL_COMPLETE_KEY, HISTORY_HEAD_PROJECTION_BACKFILL_CURSOR_KEY,
    HistoryHeadProjectionBackfillState, METADATA_SCHEMA_VERSION_CURRENT, ManifestSummary,
    ManualRepairActionRunRecord, MediaGpsCoordinates, MetadataDbLogicalProgress,
    MetadataDbLogicalProgressCallback, MetadataDbTableLogicalBreakdown, MetadataStore,
    OBJECT_ID_BACKFILL_KEY, ObjectVersionMetadataRecord, ReconcileMarker, RecoverableHistoryEntry,
    RecoverableHistoryListing, RecoverableHistoryListingEntry, RepairAttemptRecord,
    RepairRunRecord, S3AccessKeyRecord, S3BucketRecord, S3BucketVersioningStatus,
    S3ControlPlaneState, S3ObjectVersionRecord, SnapshotInfo, SnapshotManifest, StorageContentKind,
    StorageLocationRecord, StorageLocationState, StorageStatsSample, StorageStatsState,
    TOMBSTONE_MANIFEST_HASH, VersionIndexHeadProjection, compress_snapshot_json,
    decode_content_repair_task, decode_gallery_labels, decode_version_index,
    decompress_snapshot_json, metadata_db_logical_summary_query, metadata_db_logical_table_specs,
    normalize_snapshot_manifest_object_ids, recoverable_history_listing_query,
};

pub(super) struct TursoMetadataStore {
    database: turso::Database,
    connection: turso::Connection,
    /// Turso rejects concurrent statements on one connection. Hold this guard until every row
    /// produced by the primary connection has been consumed, not just until `query` returns.
    connection_lock: tokio::sync::Mutex<()>,
    scan_read_permits: Arc<tokio::sync::Semaphore>,
    lookup_read_permits: Arc<tokio::sync::Semaphore>,
    gallery_read_permits: Arc<tokio::sync::Semaphore>,
    gallery_summary_read_permits: Arc<tokio::sync::Semaphore>,
    metadata_path: PathBuf,
    gallery_map_summary_cache: Arc<GallerySummaryCache>,
}

/// A bounded read connection, valid for exactly one operation or transaction.
///
/// Turso 0.6 connections do not survive being reused across `BEGIN`/`COMMIT` cycles: after a
/// handful of transactions on the same connection, the next commit fails with "cannot commit - no
/// transaction is active". So instead of pooling long-lived connections, each read opens a fresh
/// connection and drops it when done; the semaphore is what actually bounds concurrency.
pub(super) struct TursoReadConnection {
    connection: turso::Connection,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl std::ops::Deref for TursoReadConnection {
    type Target = turso::Connection;

    fn deref(&self) -> &turso::Connection {
        &self.connection
    }
}

async fn finish_read_transaction<T>(
    mut transaction: Transaction<'_>,
    result: Result<T>,
) -> Result<T> {
    match result {
        Ok(value) => {
            transaction.set_drop_behavior(DropBehavior::Commit);
            transaction.finish().await?;
            Ok(value)
        }
        Err(error) => {
            let _ = transaction.rollback().await;
            Err(error)
        }
    }
}

#[derive(Clone)]
pub(super) struct GalleryReadConnectionFactory {
    database: turso::Database,
    metadata_path: PathBuf,
    permits: Arc<tokio::sync::Semaphore>,
}

impl GalleryReadConnectionFactory {
    pub(super) async fn open(&self) -> Result<TursoReadConnection> {
        open_bounded_read_connection(
            &self.database,
            &self.metadata_path,
            self.permits.clone(),
            "gallery",
        )
        .await
    }
}

async fn open_bounded_read_connection(
    database: &turso::Database,
    metadata_path: &Path,
    permits: Arc<tokio::sync::Semaphore>,
    operation: &str,
) -> Result<TursoReadConnection> {
    let permit = permits
        .acquire_owned()
        .await
        .with_context(|| format!("{operation} read semaphore should not be closed"))?;
    let connection = database.connect().with_context(|| {
        format!(
            "failed to open a Turso read connection for {operation} from {}",
            metadata_path.display()
        )
    })?;
    Ok(TursoReadConnection {
        connection,
        _permit: permit,
    })
}

impl TursoMetadataStore {
    pub(super) async fn open(metadata_path: &Path) -> Result<Self> {
        let db = turso::Builder::new_local(&metadata_path.to_string_lossy())
            .build()
            .await
            .with_context(|| {
                format!(
                    "failed to open Turso metadata database at {}",
                    metadata_path.display()
                )
            })?;
        let conn = db.connect().with_context(|| {
            format!(
                "failed to connect to Turso metadata database at {}",
                metadata_path.display()
            )
        })?;
        init_metadata_db(&conn).await.with_context(|| {
            format!(
                "failed to initialize Turso metadata database at {}",
                metadata_path.display()
            )
        })?;

        let store = Self {
            database: db,
            connection: conn,
            connection_lock: tokio::sync::Mutex::new(()),
            scan_read_permits: Arc::new(tokio::sync::Semaphore::new(
                DEFAULT_TURSO_SCAN_READ_CONNECTION_COUNT,
            )),
            lookup_read_permits: Arc::new(tokio::sync::Semaphore::new(
                DEFAULT_TURSO_LOOKUP_READ_CONNECTION_COUNT,
            )),
            gallery_read_permits: Arc::new(tokio::sync::Semaphore::new(
                DEFAULT_TURSO_GALLERY_READ_CONNECTION_COUNT,
            )),
            gallery_summary_read_permits: Arc::new(tokio::sync::Semaphore::new(
                DEFAULT_TURSO_GALLERY_SUMMARY_READ_CONNECTION_COUNT,
            )),
            metadata_path: metadata_path.to_path_buf(),
            gallery_map_summary_cache: Arc::new(GallerySummaryCache::new()),
        };
        store.backfill_gallery_objects().await?;
        Ok(store)
    }

    /// Keep unbounded reads off the primary connection so decoding a large result set cannot
    /// block unrelated metadata traffic behind `connection_lock`.
    async fn open_scan_connection(&self, operation: &str) -> Result<TursoReadConnection> {
        open_bounded_read_connection(
            &self.database,
            &self.metadata_path,
            self.scan_read_permits.clone(),
            operation,
        )
        .await
    }

    /// Keep request- and key-bounded reads responsive when background full-table scans saturate
    /// their separate connection budget.
    async fn open_lookup_connection(&self, operation: &str) -> Result<TursoReadConnection> {
        open_bounded_read_connection(
            &self.database,
            &self.metadata_path,
            self.lookup_read_permits.clone(),
            operation,
        )
        .await
    }

    async fn discard_invalid_content_repair_tasks(
        &self,
        invalid_tasks: Vec<(String, Option<Vec<u8>>)>,
    ) -> Result<()> {
        if invalid_tasks.is_empty() {
            return Ok(());
        }
        let _connection_guard = self.connection_lock.lock().await;
        for (manifest_hash, task_json) in invalid_tasks {
            match task_json {
                Some(task_json) => {
                    self.connection
                        .execute(
                            "DELETE FROM content_repair_tasks
                             WHERE manifest_hash = ?1 AND CAST(task_json AS BLOB) = ?2",
                            (manifest_hash, task_json),
                        )
                        .await?;
                }
                None => {
                    // The database value itself could not be read, so there is no
                    // byte sequence with which to perform a conditional delete.
                    self.connection
                        .execute(
                            "DELETE FROM content_repair_tasks WHERE manifest_hash = ?1",
                            [manifest_hash],
                        )
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn rollback(&self) {
        let _ = self.connection.execute_batch("ROLLBACK").await;
    }

    async fn gallery_read_connection(&self) -> Result<TursoReadConnection> {
        open_bounded_read_connection(
            &self.database,
            &self.metadata_path,
            self.gallery_read_permits.clone(),
            "gallery",
        )
        .await
    }

    /// Everything a `tokio::spawn`ed background gallery summary refresh needs to open its own
    /// connection without borrowing `&self`. Its one-permit semaphore is intentionally separate
    /// from foreground gallery reads, so a large refresh cannot exhaust their connection budget.
    fn gallery_summary_read_connection_factory(&self) -> GalleryReadConnectionFactory {
        GalleryReadConnectionFactory {
            database: self.database.clone(),
            metadata_path: self.metadata_path.clone(),
            permits: self.gallery_summary_read_permits.clone(),
        }
    }

    fn decode_json<T: serde::de::DeserializeOwned>(
        &self,
        payload: Vec<u8>,
        label: &str,
    ) -> Result<T> {
        serde_json::from_slice(&payload).with_context(|| {
            format!(
                "invalid {label} in Turso metadata database {}",
                self.metadata_path.display()
            )
        })
    }
}

#[async_trait]
impl MetadataStore for TursoMetadataStore {
    async fn object_id_backfill_needed(&self) -> Result<bool> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT 1 FROM metadata_meta WHERE key = ?1",
                (OBJECT_ID_BACKFILL_KEY,),
            )
            .await?;
        Ok(rows.next().await?.is_none())
    }

    async fn mark_object_id_backfill_complete(&self) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "INSERT INTO metadata_meta(key, value) VALUES(?1, 'complete')
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (OBJECT_ID_BACKFILL_KEY,),
            )
            .await?;
        Ok(())
    }

    async fn gallery_sidecar_labels_backfill_needed(&self) -> Result<bool> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT 1 FROM metadata_meta WHERE key = ?1",
                (GALLERY_SIDECAR_LABEL_BACKFILL_KEY,),
            )
            .await?;
        Ok(rows.next().await?.is_none())
    }

    async fn mark_gallery_sidecar_labels_backfill_complete(&self) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "INSERT INTO metadata_meta(key, value) VALUES(?1, 'complete')
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (GALLERY_SIDECAR_LABEL_BACKFILL_KEY,),
            )
            .await?;
        Ok(())
    }

    async fn gallery_sidecar_gps_backfill_needed(&self) -> Result<bool> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT 1 FROM metadata_meta WHERE key = ?1",
                (GALLERY_SIDECAR_GPS_BACKFILL_KEY,),
            )
            .await?;
        Ok(rows.next().await?.is_none())
    }

    async fn mark_gallery_sidecar_gps_backfill_complete(&self) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "INSERT INTO metadata_meta(key, value) VALUES(?1, 'complete')
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (GALLERY_SIDECAR_GPS_BACKFILL_KEY,),
            )
            .await?;
        Ok(())
    }

    async fn load_current_state(&self) -> Result<CurrentState> {
        let connection = self.open_scan_connection("current state").await?;
        let mut rows = connection
            .query(
                "SELECT key, manifest_hash, object_id
                 FROM current_objects",
                (),
            )
            .await
            .with_context(|| {
                format!(
                    "failed to load current state from {}",
                    self.metadata_path.display()
                )
            })?;

        let mut state = CurrentState::default();
        while let Some(row) = rows.next().await? {
            let key = row_string(&row, 0, "current_objects.key")?;
            let manifest_hash = row_string(&row, 1, "current_objects.manifest_hash")?;
            let object_id = row_string(&row, 2, "current_objects.object_id")?;
            state.objects.insert(key.clone(), manifest_hash);
            state.object_ids.insert(key, object_id);
        }

        Ok(state)
    }

    async fn get_current_object(&self, key: &str) -> Result<Option<CurrentObjectEntry>> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT manifest_hash, object_id FROM current_objects WHERE key = ?1",
                (key,),
            )
            .await?;

        let Some(row) = rows.next().await? else {
            return Ok(None);
        };

        Ok(Some(CurrentObjectEntry {
            manifest_hash: row_string(&row, 0, "current_objects.manifest_hash")?,
            object_id: row_string(&row, 1, "current_objects.object_id")?,
        }))
    }

    async fn upsert_current_object(&self, key: &str, entry: &CurrentObjectEntry) -> Result<()> {
        self.upsert_current_object_with_gallery(key, entry).await
    }

    async fn remove_current_object(&self, key: &str) -> Result<()> {
        self.remove_current_object_with_gallery(key).await
    }

    async fn set_gallery_object_labels(&self, key: &str, labels: &[String]) -> Result<()> {
        self.store_gallery_object_labels(key, labels).await
    }

    async fn set_gallery_object_sidecar_gps(
        &self,
        key: &str,
        location: Option<XmpGeoLocation>,
    ) -> Result<()> {
        self.store_gallery_object_sidecar_gps(key, location).await
    }

    async fn gallery_object_labels_by_key(
        &self,
        keys: &[String],
    ) -> Result<HashMap<String, Vec<String>>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        let connection = self.open_lookup_connection("gallery object labels").await?;
        const LABEL_LOOKUP_CHUNK_SIZE: usize = 500;
        let mut labels_by_key = HashMap::new();
        for keys in keys.chunks(LABEL_LOOKUP_CHUNK_SIZE) {
            let placeholders = (1..=keys.len())
                .map(|index| format!("?{index}"))
                .collect::<Vec<_>>()
                .join(", ");
            let mut rows = connection
                .query(
                    format!(
                        "SELECT key, labels_json FROM gallery_objects WHERE key IN ({placeholders})"
                    ),
                    params_from_iter(keys.iter().cloned()),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let key = row_string(&row, 0, "gallery_objects.key")?;
                let labels_json = row_string(&row, 1, "gallery_objects.labels_json")?;
                labels_by_key.insert(key, decode_gallery_labels(&labels_json)?);
            }
        }
        Ok(labels_by_key)
    }

    async fn gallery_object_gps_by_key(
        &self,
        keys: &[String],
    ) -> Result<HashMap<String, MediaGpsCoordinates>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        let connection = self.open_lookup_connection("gallery object GPS").await?;
        const GPS_LOOKUP_CHUNK_SIZE: usize = 500;
        let mut gps_by_key = HashMap::new();
        for keys in keys.chunks(GPS_LOOKUP_CHUNK_SIZE) {
            let placeholders = (1..=keys.len())
                .map(|index| format!("?{index}"))
                .collect::<Vec<_>>()
                .join(", ");
            let mut rows = connection
                .query(
                    format!(
                        "SELECT key, latitude, longitude FROM gallery_objects WHERE key IN ({placeholders})"
                    ),
                    params_from_iter(keys.iter().cloned()),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let key = row_string(&row, 0, "gallery_objects.key")?;
                let latitude = gallery::row_opt_f64(&row, 1, "gallery_objects.latitude")?;
                let longitude = gallery::row_opt_f64(&row, 2, "gallery_objects.longitude")?;
                if let (Some(latitude), Some(longitude)) = (latitude, longitude)
                    && latitude.is_finite()
                    && (-90.0..=90.0).contains(&latitude)
                    && longitude.is_finite()
                    && (-180.0..=180.0).contains(&longitude)
                {
                    gps_by_key.insert(
                        key,
                        MediaGpsCoordinates {
                            latitude,
                            longitude,
                        },
                    );
                }
            }
        }
        Ok(gps_by_key)
    }

    async fn query_gallery_index(
        &self,
        query: &GalleryIndexQuery,
    ) -> Result<Option<GalleryIndexPage>> {
        self.query_turso_gallery_index(query).await.map(Some)
    }

    async fn query_gallery_map_clusters(
        &self,
        query: &GalleryMapClusterQuery,
    ) -> Result<Option<GalleryMapClusterPage>> {
        self.query_turso_gallery_map_clusters(query).await.map(Some)
    }

    async fn query_gallery_map_cluster_entries(
        &self,
        query: &GalleryMapClusterEntriesQuery,
    ) -> Result<Option<GalleryIndexPage>> {
        self.query_turso_gallery_map_cluster_entries(query)
            .await
            .map(Some)
    }

    async fn query_gallery_delta(
        &self,
        history_id: &str,
        since_revision: u64,
        limit: usize,
        scope: &GalleryDeltaScope,
    ) -> Result<Option<std::result::Result<GalleryDeltaPage, GalleryDeltaCursorError>>> {
        self.query_turso_gallery_delta(history_id, since_revision, limit, scope)
            .await
            .map(Some)
    }

    async fn count_current_objects(&self) -> Result<usize> {
        let connection = self.open_scan_connection("current object count").await?;
        let mut rows = connection
            .query("SELECT COUNT(*) FROM current_objects", ())
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(0);
        };
        Ok(usize::try_from(row_u64(&row, 0, "current_objects.count")?).unwrap_or(0))
    }

    async fn list_current_object_keys(&self) -> Result<Vec<String>> {
        let connection = self.open_scan_connection("current object keys").await?;
        let mut rows = connection
            .query("SELECT key FROM current_objects", ())
            .await?;
        let mut keys = Vec::new();
        while let Some(row) = rows.next().await? {
            keys.push(row_string(&row, 0, "current_objects.key")?);
        }
        Ok(keys)
    }

    async fn has_current_object_descendants(&self, directory_key: &str) -> Result<bool> {
        let upper = super::directory_descendant_upper_bound(directory_key)?;
        let connection = self
            .open_lookup_connection("directory live descendants")
            .await?;
        let mut rows = connection
            .query(
                "SELECT EXISTS(SELECT 1 FROM current_objects WHERE key > ?1 AND key < ?2)",
                (directory_key, upper.as_str()),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .ok_or_else(|| anyhow::anyhow!("directory descendant query returned no result"))?;
        Ok(row_u64(&row, 0, "current_objects.has_descendants")? != 0)
    }

    async fn list_keys_for_object_id(&self, object_id: &str) -> Result<Vec<String>> {
        let connection = self.open_lookup_connection("object keys by ID").await?;
        let mut rows = connection
            .query(
                "SELECT key FROM current_objects WHERE object_id = ?1",
                (object_id,),
            )
            .await?;
        let mut keys = Vec::new();
        while let Some(row) = rows.next().await? {
            keys.push(row_string(&row, 0, "current_objects.key")?);
        }
        Ok(keys)
    }

    async fn content_repair_pending(&self, manifest_hash: &str) -> Result<bool> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT 1 FROM content_repair_tasks WHERE manifest_hash=?1",
                [manifest_hash],
            )
            .await?;
        Ok(rows.next().await?.is_some())
    }

    async fn load_content_repair_tasks(&self) -> Result<Vec<ContentRepairTask>> {
        let connection = self.open_scan_connection("content repair tasks").await?;
        let mut rows = connection
            .query(
                "SELECT manifest_hash, CAST(task_json AS BLOB) FROM content_repair_tasks
                 ORDER BY manifest_hash",
                (),
            )
            .await?;
        let mut tasks = Vec::<ContentRepairTask>::new();
        let mut invalid_tasks = Vec::new();
        while let Some(row) = rows.next().await? {
            let manifest_hash = row_string(&row, 0, "content_repair_tasks.manifest_hash")?;
            let task_json = match row_blob(&row, 1, "content_repair_tasks.task_json") {
                Ok(task_json) => task_json,
                Err(error) => {
                    warn!(manifest_hash, error = %error, "discarding unreadable content repair task");
                    invalid_tasks.push((manifest_hash, None));
                    continue;
                }
            };
            if let Some(task) = decode_content_repair_task(&manifest_hash, &task_json) {
                tasks.push(task);
            } else {
                invalid_tasks.push((manifest_hash, Some(task_json)));
            }
        }
        drop(rows);
        drop(connection);
        self.discard_invalid_content_repair_tasks(invalid_tasks)
            .await?;
        Ok(tasks)
    }

    async fn load_content_repair_tasks_for_manifests(
        &self,
        manifest_hashes: &[String],
    ) -> Result<Vec<ContentRepairTask>> {
        const CONTENT_REPAIR_TASK_QUERY_BATCH_SIZE: usize = 500;

        if manifest_hashes.is_empty() {
            return Ok(Vec::new());
        }
        let connection = self
            .open_lookup_connection("selected content repair tasks")
            .await?;
        let mut tasks = Vec::<ContentRepairTask>::new();
        let mut invalid_tasks = Vec::new();
        for batch in manifest_hashes.chunks(CONTENT_REPAIR_TASK_QUERY_BATCH_SIZE) {
            let placeholders = (0..batch.len()).map(|_| "?").collect::<Vec<_>>().join(", ");
            let mut rows = connection
                .query(
                    &format!(
                        "SELECT manifest_hash, CAST(task_json AS BLOB) FROM content_repair_tasks \
                         WHERE manifest_hash IN ({placeholders}) ORDER BY manifest_hash"
                    ),
                    params_from_iter(batch.iter().cloned()),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let manifest_hash = row_string(&row, 0, "content_repair_tasks.manifest_hash")?;
                let task_json = match row_blob(&row, 1, "content_repair_tasks.task_json") {
                    Ok(task_json) => task_json,
                    Err(error) => {
                        warn!(manifest_hash, error = %error, "discarding unreadable content repair task");
                        invalid_tasks.push((manifest_hash, None));
                        continue;
                    }
                };
                if let Some(task) = decode_content_repair_task(&manifest_hash, &task_json) {
                    tasks.push(task);
                } else {
                    invalid_tasks.push((manifest_hash, Some(task_json)));
                }
            }
        }
        tasks.sort_by(|left, right| {
            left.reference
                .manifest_hash
                .cmp(&right.reference.manifest_hash)
        });
        drop(connection);
        self.discard_invalid_content_repair_tasks(invalid_tasks)
            .await?;
        Ok(tasks)
    }

    async fn content_repair_task_hashes(&self) -> Result<Vec<String>> {
        let connection = self
            .open_scan_connection("content repair task hashes")
            .await?;
        let mut rows = connection
            .query(
                "SELECT manifest_hash FROM content_repair_tasks ORDER BY manifest_hash",
                (),
            )
            .await?;
        let mut hashes = Vec::new();
        while let Some(row) = rows.next().await? {
            hashes.push(row_string(&row, 0, "content_repair_tasks.manifest_hash")?);
        }
        Ok(hashes)
    }

    async fn due_content_repair_task_hashes(
        &self,
        now_unix: u64,
        source_fingerprint: &str,
        limit: usize,
    ) -> Result<Vec<String>> {
        let _connection_guard = self.connection_lock.lock().await;
        let source_change_retry_before_unix = i64::try_from(
            now_unix.saturating_sub(CONTENT_REPAIR_SOURCE_CHANGE_MIN_RETRY_INTERVAL_SECS),
        )
        .expect("source retry timestamp cannot exceed the current timestamp");
        let now_unix = i64::try_from(now_unix).context("repair task due timestamp overflow")?;
        let limit = limit.max(1);
        let mut rows = self
            .connection
            .query(
                "SELECT manifest_hash FROM content_repair_tasks
                 WHERE next_attempt_unix <= ?1
                 ORDER BY next_attempt_unix ASC, manifest_hash ASC
                 LIMIT ?2",
                (
                    now_unix,
                    i64::try_from(limit).context("repair task query limit overflow")?,
                ),
            )
            .await?;
        let mut hashes = Vec::new();
        let mut seen = HashSet::new();
        while let Some(row) = rows.next().await? {
            let hash = row_string(&row, 0, "content_repair_tasks.manifest_hash")?;
            seen.insert(hash.clone());
            hashes.push(hash);
        }
        drop(rows);
        // A source topology change deliberately caps ordinary backoff at the
        // minimum interval. Flapping peers can therefore trigger one attempt
        // per interval; the last-attempt range keeps that rate limit indexed.
        if hashes.len() < limit {
            let remaining = i64::try_from(limit.saturating_sub(hashes.len()))
                .context("repair task query limit overflow")?;
            let mut rows = self
                .connection
                .query(
                    "SELECT manifest_hash FROM content_repair_tasks
                     WHERE source_fingerprint <> ?1 AND last_attempt_unix <= ?2
                     ORDER BY last_attempt_unix ASC, manifest_hash ASC LIMIT ?3",
                    (
                        source_fingerprint,
                        source_change_retry_before_unix,
                        remaining,
                    ),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let hash = row_string(&row, 0, "content_repair_tasks.manifest_hash")?;
                if seen.insert(hash.clone()) {
                    hashes.push(hash);
                }
            }
        }
        Ok(hashes)
    }

    async fn persist_content_repair_task(&self, task: &ContentRepairTask) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "INSERT INTO content_repair_tasks (
                 manifest_hash, next_attempt_unix, last_attempt_unix, source_fingerprint, task_json
             ) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(manifest_hash) DO UPDATE SET
                 next_attempt_unix=excluded.next_attempt_unix,
                 last_attempt_unix=excluded.last_attempt_unix,
                 source_fingerprint=excluded.source_fingerprint,
                 task_json=excluded.task_json",
                (
                    task.reference.manifest_hash.as_str(),
                    i64::try_from(task.next_attempt_unix)
                        .context("repair task timestamp overflow")?,
                    i64::try_from(task.last_attempt_unix)
                        .context("repair task timestamp overflow")?,
                    task.source_fingerprint.as_str(),
                    serde_json::to_vec(task)?,
                ),
            )
            .await?;
        Ok(())
    }

    async fn delete_content_repair_task(&self, manifest_hash: &str) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "DELETE FROM content_repair_tasks WHERE manifest_hash=?1",
                [manifest_hash],
            )
            .await?;
        Ok(())
    }

    async fn load_repair_attempts(&self) -> Result<HashMap<String, RepairAttemptRecord>> {
        let connection = self.open_scan_connection("repair attempts").await?;
        let mut rows = connection
            .query(
                "SELECT subject, attempts, last_failure_unix, key_version
                 FROM repair_attempts",
                (),
            )
            .await?;
        let mut attempts = HashMap::new();
        while let Some(row) = rows.next().await? {
            let subject = row_string(&row, 0, "repair_attempts.subject")?;
            let attempts_count = u32::try_from(row_u64(&row, 1, "repair_attempts.attempts")?)
                .context("repair attempt count overflow")?;
            let last_failure_unix = row_u64(&row, 2, "repair_attempts.last_failure_unix")?;
            let key_version = u8::try_from(row_u64(&row, 3, "repair_attempts.key_version")?)
                .context("repair attempt key version overflow")?;
            attempts.insert(
                subject,
                RepairAttemptRecord {
                    attempts: attempts_count,
                    last_failure_unix,
                    key_version,
                },
            );
        }
        Ok(attempts)
    }

    async fn persist_repair_attempts(
        &self,
        attempts: &HashMap<String, RepairAttemptRecord>,
    ) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection.execute_batch("BEGIN IMMEDIATE").await?;
        let result: Result<()> = async {
            self.connection
                .execute("DELETE FROM repair_attempts", ())
                .await?;
            for (subject, record) in attempts {
                self.connection
                    .execute(
                        "INSERT INTO repair_attempts (subject, attempts, last_failure_unix, key_version)
                         VALUES (?1, ?2, ?3, ?4)",
                        (
                            subject.as_str(),
                            i64::from(record.attempts),
                            i64::try_from(record.last_failure_unix)
                                .context("repair failure timestamp overflow")?,
                            i64::from(record.key_version),
                        ),
                    )
                    .await?;
            }
            self.connection.execute_batch("COMMIT").await?;
            Ok(())
        }
        .await;
        if result.is_err() {
            self.rollback().await;
        }
        result
    }

    async fn list_repair_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<RepairRunRecord>> {
        let connection = self.open_scan_connection("repair run history").await?;
        let mut rows = match (finished_since_unix, limit) {
            (Some(finished_since_unix), Some(limit)) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM repair_run_history\n                         WHERE finished_at_unix >= ?1\n                         ORDER BY finished_at_unix DESC, run_id DESC\n                         LIMIT ?2",
                        (
                            i64::try_from(finished_since_unix)
                                .context("repair run history timestamp overflow")?,
                            i64::try_from(limit).context("repair run history limit overflow")?,
                        ),
                    )
                    .await?
            }
            (Some(finished_since_unix), None) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM repair_run_history\n                         WHERE finished_at_unix >= ?1\n                         ORDER BY finished_at_unix DESC, run_id DESC",
                        (i64::try_from(finished_since_unix)
                            .context("repair run history timestamp overflow")?,),
                    )
                    .await?
            }
            (None, Some(limit)) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM repair_run_history\n                         ORDER BY finished_at_unix DESC, run_id DESC\n                         LIMIT ?1",
                        (i64::try_from(limit).context("repair run history limit overflow")?,),
                    )
                    .await?
            }
            (None, None) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM repair_run_history\n                         ORDER BY finished_at_unix DESC, run_id DESC",
                        (),
                    )
                    .await?
            }
        };

        let mut records = Vec::new();
        while let Some(row) = rows.next().await? {
            let payload = row_blob(&row, 0, "repair_run_history.record_json")?;
            records.push(
                serde_json::from_slice::<RepairRunRecord>(&payload)
                    .context("invalid repair run history record in turso")?,
            );
        }

        Ok(records)
    }

    async fn persist_repair_run_record(&self, record: &RepairRunRecord) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        let payload = serde_json::to_vec_pretty(record)?;
        self.connection
            .execute(
                "INSERT INTO repair_run_history (run_id, finished_at_unix, record_json)\n                 VALUES (?1, ?2, ?3)\n                 ON CONFLICT(run_id) DO UPDATE SET\n                     finished_at_unix = excluded.finished_at_unix,\n                     record_json = excluded.record_json",
                (
                    record.run_id.as_str(),
                    i64::try_from(record.finished_at_unix)
                        .context("repair run history timestamp overflow")?,
                    payload,
                ),
            )
            .await?;
        Ok(())
    }

    async fn prune_repair_run_history_before(&self, finished_before_unix: u64) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "DELETE FROM repair_run_history\n                 WHERE finished_at_unix < ?1",
                (i64::try_from(finished_before_unix)
                    .context("repair run history prune timestamp overflow")?,),
            )
            .await?;
        Ok(())
    }

    async fn list_manual_repair_action_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<ManualRepairActionRunRecord>> {
        let connection = self
            .open_scan_connection("manual repair action run history")
            .await?;
        let mut rows = match (finished_since_unix, limit) {
            (Some(finished_since_unix), Some(limit)) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM manual_repair_action_run_history\n                         WHERE finished_at_unix >= ?1\n                         ORDER BY finished_at_unix DESC, run_id DESC\n                         LIMIT ?2",
                        (
                            i64::try_from(finished_since_unix)
                                .context("manual repair action history timestamp overflow")?,
                            i64::try_from(limit)
                                .context("manual repair action history limit overflow")?,
                        ),
                    )
                    .await?
            }
            (Some(finished_since_unix), None) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM manual_repair_action_run_history\n                         WHERE finished_at_unix >= ?1\n                         ORDER BY finished_at_unix DESC, run_id DESC",
                        (i64::try_from(finished_since_unix)
                            .context("manual repair action history timestamp overflow")?,),
                    )
                    .await?
            }
            (None, Some(limit)) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM manual_repair_action_run_history\n                         ORDER BY finished_at_unix DESC, run_id DESC\n                         LIMIT ?1",
                        (i64::try_from(limit)
                            .context("manual repair action history limit overflow")?,),
                    )
                    .await?
            }
            (None, None) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM manual_repair_action_run_history\n                         ORDER BY finished_at_unix DESC, run_id DESC",
                        (),
                    )
                    .await?
            }
        };

        let mut records = Vec::new();
        while let Some(row) = rows.next().await? {
            let payload = row_blob(&row, 0, "manual_repair_action_run_history.record_json")?;
            records.push(
                serde_json::from_slice::<ManualRepairActionRunRecord>(&payload)
                    .context("invalid manual repair action history record in turso")?,
            );
        }

        Ok(records)
    }

    async fn persist_manual_repair_action_run_record(
        &self,
        record: &ManualRepairActionRunRecord,
    ) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        let payload = serde_json::to_vec_pretty(record)?;
        self.connection
            .execute(
                "INSERT INTO manual_repair_action_run_history (run_id, finished_at_unix, record_json)\n                 VALUES (?1, ?2, ?3)\n                 ON CONFLICT(run_id) DO UPDATE SET\n                     finished_at_unix = excluded.finished_at_unix,\n                     record_json = excluded.record_json",
                (
                    record.run_id.as_str(),
                    i64::try_from(record.finished_at_unix)
                        .context("manual repair action history timestamp overflow")?,
                    payload,
                ),
            )
            .await?;
        Ok(())
    }

    async fn prune_manual_repair_action_run_history_before(
        &self,
        finished_before_unix: u64,
    ) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "DELETE FROM manual_repair_action_run_history\n                 WHERE finished_at_unix < ?1",
                (i64::try_from(finished_before_unix)
                    .context("manual repair action history prune timestamp overflow")?,),
            )
            .await?;
        Ok(())
    }

    async fn list_operation_runs(
        &self,
        operation_id: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<OperationRun>> {
        let connection = self.open_scan_connection("operation runs").await?;
        let mut rows = match (operation_id, limit) {
            (Some(operation_id), Some(limit)) => {
                connection
                    .query(
                        "SELECT record_json FROM operation_runs WHERE operation_id = ?1
                     ORDER BY created_at_unix DESC, run_id DESC LIMIT ?2",
                        (
                            operation_id,
                            i64::try_from(limit).context("operation run limit overflow")?,
                        ),
                    )
                    .await?
            }
            (Some(operation_id), None) => {
                connection
                    .query(
                        "SELECT record_json FROM operation_runs WHERE operation_id = ?1
                     ORDER BY created_at_unix DESC, run_id DESC",
                        (operation_id,),
                    )
                    .await?
            }
            (None, Some(limit)) => {
                connection
                    .query(
                        "SELECT record_json FROM operation_runs
                     ORDER BY created_at_unix DESC, run_id DESC LIMIT ?1",
                        (i64::try_from(limit).context("operation run limit overflow")?,),
                    )
                    .await?
            }
            (None, None) => {
                connection
                    .query(
                        "SELECT record_json FROM operation_runs
                     ORDER BY created_at_unix DESC, run_id DESC",
                        (),
                    )
                    .await?
            }
        };
        let mut records = Vec::new();
        while let Some(row) = rows.next().await? {
            let payload = row_blob(&row, 0, "operation_runs.record_json")?;
            records.push(
                serde_json::from_slice(&payload)
                    .context("invalid operation run record in turso")?,
            );
        }
        Ok(records)
    }

    async fn load_operation_run(&self, run_id: &str) -> Result<Option<OperationRun>> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT record_json FROM operation_runs WHERE run_id = ?1",
                (run_id,),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let payload = row_blob(&row, 0, "operation_runs.record_json")?;
        Ok(Some(
            serde_json::from_slice(&payload).context("invalid operation run record in turso")?,
        ))
    }

    async fn persist_operation_run(&self, run: &OperationRun) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        let payload = serde_json::to_vec_pretty(run)?;
        let status = serde_json::to_value(run.status)?
            .as_str()
            .context("operation status did not serialize as a string")?
            .to_string();
        let finished_at_unix = run
            .finished_at_unix
            .map(i64::try_from)
            .transpose()
            .context("operation run timestamp overflow")?;
        self.connection
            .execute(
                "INSERT INTO operation_runs (run_id, operation_id, status, created_at_unix, finished_at_unix, record_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(run_id) DO UPDATE SET
                     operation_id = excluded.operation_id,
                     status = excluded.status,
                     created_at_unix = excluded.created_at_unix,
                     finished_at_unix = excluded.finished_at_unix,
                     record_json = excluded.record_json",
                (
                    run.run_id.as_str(),
                    run.operation_id.as_str(),
                    status,
                    i64::try_from(run.created_at_unix)
                        .context("operation run timestamp overflow")?,
                    finished_at_unix,
                    payload,
                ),
            )
            .await?;
        Ok(())
    }

    async fn prune_operation_run_history_before(&self, finished_before_unix: u64) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        let finished_before_unix = i64::try_from(finished_before_unix)
            .context("operation run history prune timestamp overflow")?;
        let result = async {
            self.connection.execute_batch("BEGIN IMMEDIATE").await?;
            // Result chunks deliberately have no foreign key: older database
            // versions already contain this table, and the explicit delete
            // keeps the retention path compatible with them.
            self.connection
                .execute(
                    "DELETE FROM operation_result_chunks
                     WHERE run_id IN (
                         SELECT run_id FROM operation_runs
                         WHERE finished_at_unix < ?1
                           AND status NOT IN ('queued', 'running')
                     )",
                    (finished_before_unix,),
                )
                .await?;
            self.connection
                .execute(
                    "DELETE FROM operation_runs
                     WHERE finished_at_unix < ?1
                       AND status NOT IN ('queued', 'running')",
                    (finished_before_unix,),
                )
                .await?;
            self.connection.execute_batch("COMMIT").await?;
            Ok(())
        }
        .await;
        if result.is_err() {
            self.rollback().await;
        }
        result
    }

    async fn interrupt_unfinished_operation_runs(
        &self,
        finished_at_unix: u64,
        termination_reason: &str,
    ) -> Result<usize> {
        let _connection_guard = self.connection_lock.lock().await;
        let result = async {
            self.connection.execute_batch("BEGIN IMMEDIATE").await?;
            let mut rows = self
                .connection
                .query(
                    "SELECT run_id, record_json FROM operation_runs
                     WHERE status IN ('queued', 'running')",
                    (),
                )
                .await?;
            let mut interrupted = Vec::new();
            while let Some(row) = rows.next().await? {
                let run_id = row_string(&row, 0, "operation_runs.run_id")?;
                let payload = row_blob(&row, 1, "operation_runs.record_json")?;
                let mut run: OperationRun = serde_json::from_slice(&payload)
                    .context("invalid operation run record in turso")?;
                if !run.status.is_unfinished() {
                    continue;
                }
                run.status = OperationRunStatus::Interrupted;
                run.finished_at_unix = Some(finished_at_unix);
                run.termination_reason = Some(termination_reason.to_string());
                run.progress.message = Some("Interrupted after server restart.".to_string());
                interrupted.push((run_id, serde_json::to_vec_pretty(&run)?));
            }
            drop(rows);
            for (run_id, payload) in &interrupted {
                self.connection
                    .execute(
                        "UPDATE operation_runs
                         SET status = 'interrupted', finished_at_unix = ?2, record_json = ?3
                         WHERE run_id = ?1",
                        (
                            run_id.as_str(),
                            i64::try_from(finished_at_unix)
                                .context("operation run timestamp overflow")?,
                            payload.as_slice(),
                        ),
                    )
                    .await?;
            }
            self.connection.execute_batch("COMMIT").await?;
            Ok(interrupted.len())
        }
        .await;
        if result.is_err() {
            self.rollback().await;
        }
        result
    }

    async fn list_operation_result_chunks(
        &self,
        run_id: &str,
        limit: Option<usize>,
        offset: usize,
    ) -> Result<Vec<OperationResultChunk>> {
        let connection = self
            .open_lookup_connection("operation result chunks")
            .await?;
        let mut rows = match limit {
            Some(limit) => {
                connection
                    .query(
                        "SELECT payload_json FROM operation_result_chunks WHERE run_id = ?1
                     ORDER BY created_at_unix ASC, chunk_id ASC LIMIT ?2 OFFSET ?3",
                        (
                            run_id,
                            i64::try_from(limit)
                                .context("operation result chunk limit overflow")?,
                            i64::try_from(offset)
                                .context("operation result chunk offset overflow")?,
                        ),
                    )
                    .await?
            }
            None => {
                connection
                    .query(
                        "SELECT payload_json FROM operation_result_chunks WHERE run_id = ?1
                     ORDER BY created_at_unix ASC, chunk_id ASC LIMIT -1 OFFSET ?2",
                        (
                            run_id,
                            i64::try_from(offset)
                                .context("operation result chunk offset overflow")?,
                        ),
                    )
                    .await?
            }
        };
        let mut chunks = Vec::new();
        while let Some(row) = rows.next().await? {
            let payload = row_blob(&row, 0, "operation_result_chunks.payload_json")?;
            chunks.push(
                serde_json::from_slice(&payload)
                    .context("invalid operation result chunk in turso")?,
            );
        }
        Ok(chunks)
    }

    async fn persist_operation_result_chunk(&self, chunk: &OperationResultChunk) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        let payload = serde_json::to_vec_pretty(chunk)?;
        self.connection
            .execute(
                "INSERT INTO operation_result_chunks (run_id, chunk_id, result_type, created_at_unix, payload_json)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(run_id, chunk_id) DO UPDATE SET
                     result_type = excluded.result_type,
                     created_at_unix = excluded.created_at_unix,
                     payload_json = excluded.payload_json",
                (
                    chunk.run_id.as_str(),
                    chunk.chunk_id.as_str(),
                    chunk.result_type.as_str(),
                    i64::try_from(chunk.created_at_unix)
                        .context("operation result chunk timestamp overflow")?,
                    payload,
                ),
            )
            .await?;
        Ok(())
    }

    async fn list_data_scrub_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<DataScrubRunRecord>> {
        let connection = self.open_scan_connection("data scrub run history").await?;
        let mut rows = match (finished_since_unix, limit) {
            (Some(finished_since_unix), Some(limit)) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM data_scrub_run_history\n                         WHERE finished_at_unix >= ?1\n                         ORDER BY finished_at_unix DESC, run_id DESC\n                         LIMIT ?2",
                        (
                            i64::try_from(finished_since_unix)
                                .context("data scrub run history timestamp overflow")?,
                            i64::try_from(limit)
                                .context("data scrub run history limit overflow")?,
                        ),
                    )
                    .await?
            }
            (Some(finished_since_unix), None) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM data_scrub_run_history\n                         WHERE finished_at_unix >= ?1\n                         ORDER BY finished_at_unix DESC, run_id DESC",
                        (i64::try_from(finished_since_unix)
                            .context("data scrub run history timestamp overflow")?,),
                    )
                    .await?
            }
            (None, Some(limit)) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM data_scrub_run_history\n                         ORDER BY finished_at_unix DESC, run_id DESC\n                         LIMIT ?1",
                        (i64::try_from(limit)
                            .context("data scrub run history limit overflow")?,),
                    )
                    .await?
            }
            (None, None) => {
                connection
                    .query(
                        "SELECT record_json\n                         FROM data_scrub_run_history\n                         ORDER BY finished_at_unix DESC, run_id DESC",
                        (),
                    )
                    .await?
            }
        };

        let mut records = Vec::new();
        while let Some(row) = rows.next().await? {
            let payload = row_blob(&row, 0, "data_scrub_run_history.record_json")?;
            records.push(
                serde_json::from_slice::<DataScrubRunRecord>(&payload)
                    .context("invalid data scrub run history record in turso")?,
            );
        }

        Ok(records)
    }

    async fn persist_data_scrub_run_record(&self, record: &DataScrubRunRecord) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        let payload = serde_json::to_vec_pretty(record)?;
        self.connection
            .execute(
                "INSERT INTO data_scrub_run_history (run_id, finished_at_unix, record_json)\n                 VALUES (?1, ?2, ?3)\n                 ON CONFLICT(run_id) DO UPDATE SET\n                     finished_at_unix = excluded.finished_at_unix,\n                     record_json = excluded.record_json",
                (
                    record.run_id.as_str(),
                    i64::try_from(record.finished_at_unix)
                        .context("data scrub run history timestamp overflow")?,
                    payload,
                ),
            )
            .await?;
        Ok(())
    }

    async fn prune_data_scrub_run_history_before(&self, finished_before_unix: u64) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "DELETE FROM data_scrub_run_history\n                 WHERE finished_at_unix < ?1",
                (i64::try_from(finished_before_unix)
                    .context("data scrub run history prune timestamp overflow")?,),
            )
            .await?;
        Ok(())
    }

    async fn load_membership_records(&self) -> Result<Vec<MembershipRecord>> {
        let connection = self.open_scan_connection("cluster membership").await?;
        let mut rows = connection
            .query(
                "SELECT record_id, record_json FROM cluster_membership_records ORDER BY record_id",
                (),
            )
            .await?;
        let mut records = Vec::new();
        while let Some(row) = rows.next().await? {
            let key = row_string(&row, 0, "membership.record_id")?;
            let bytes = row_blob(&row, 1, "membership.record_json")?;
            let record: MembershipRecord = self.decode_json(bytes, "membership record")?;
            anyhow::ensure!(record.key() == key, "membership record key mismatch");
            records.push(record);
        }
        Ok(records)
    }

    async fn persist_membership_records(&self, records: &[MembershipRecord]) -> Result<()> {
        let _guard = self.connection_lock.lock().await;
        self.connection.execute_batch("BEGIN IMMEDIATE").await?;
        let result: Result<()> = async {
            for record in records {
                let key = record.key();
                let mut rows = self.connection.query(
                    "SELECT record_json FROM cluster_membership_records WHERE record_id = ?1", [key.clone()]
                ).await?;
                if let Some(row) = rows.next().await? {
                    let existing: MembershipRecord = self.decode_json(row_blob(&row, 0, "membership.record_json")?, "membership record")?;
                    anyhow::ensure!(&existing == record, "conflicting membership record {key}");
                } else {
                    self.connection.execute("INSERT INTO cluster_membership_records (record_id, record_json) VALUES (?1, ?2)",
                        (key, serde_json::to_vec(record)?)).await?;
                }
            }
            self.connection.execute_batch("COMMIT").await?;
            Ok(())
        }.await;
        if result.is_err() {
            self.rollback().await;
        }
        result
    }

    async fn load_cluster_nodes(&self) -> Result<Vec<NodeDescriptor>> {
        let connection = self.open_scan_connection("cluster nodes").await?;
        let mut rows = connection
            .query(
                "SELECT node_id, descriptor_json
                 FROM cluster_nodes
                 ORDER BY node_id",
                (),
            )
            .await?;
        let mut nodes = Vec::new();
        while let Some(row) = rows.next().await? {
            let node_id = row_string(&row, 0, "cluster_nodes.node_id")?;
            let payload = row_blob(&row, 1, "cluster_nodes.descriptor_json")?;
            let descriptor = self
                .decode_json::<NodeDescriptor>(payload, "cluster node descriptor")
                .with_context(|| format!("while reading cluster node {node_id}"))?;
            if descriptor.node_id.to_string() != node_id {
                bail!(
                    "cluster node descriptor id mismatch in turso: row={node_id} payload={}",
                    descriptor.node_id
                );
            }
            nodes.push(descriptor);
        }
        Ok(nodes)
    }

    async fn persist_cluster_nodes(&self, nodes: &[NodeDescriptor]) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection.execute_batch("BEGIN IMMEDIATE").await?;
        let result: Result<()> = async {
            self.connection
                .execute("DELETE FROM cluster_nodes", ())
                .await?;
            for node in nodes {
                self.connection
                    .execute(
                        "INSERT INTO cluster_nodes (node_id, descriptor_json)
                         VALUES (?1, ?2)",
                        (node.node_id.to_string(), serde_json::to_vec_pretty(node)?),
                    )
                    .await?;
            }
            self.connection.execute_batch("COMMIT").await?;
            Ok(())
        }
        .await;
        if result.is_err() {
            self.rollback().await;
        }
        result
    }

    async fn load_cluster_replica_views(&self) -> Result<ClusterReplicaViews> {
        let connection = self.open_scan_connection("cluster replica views").await?;
        let transaction =
            Transaction::new_unchecked(&connection, TransactionBehavior::Deferred).await?;
        let result = async {
            let mut rows = transaction
                .query(
                    "SELECT subject, node_id
                     FROM cluster_replicas
                     ORDER BY subject, node_id",
                    (),
                )
                .await?;
            let mut replicas = HashMap::<String, Vec<NodeId>>::new();
            while let Some(row) = rows.next().await? {
                let subject = row_string(&row, 0, "cluster_replicas.subject")?;
                let node_id = row_string(&row, 1, "cluster_replicas.node_id")?
                    .parse::<NodeId>()
                    .with_context(|| {
                        format!("invalid node id in cluster replicas for {subject}")
                    })?;
                replicas.entry(subject).or_default().push(node_id);
            }
            drop(rows);

            let mut rows = transaction
                .query(
                    "SELECT subject, node_id
                     FROM cluster_available
                     ORDER BY subject, node_id",
                    (),
                )
                .await?;
            let mut available = HashMap::<String, Vec<NodeId>>::new();
            while let Some(row) = rows.next().await? {
                let subject = row_string(&row, 0, "cluster_available.subject")?;
                let node_id = row_string(&row, 1, "cluster_available.node_id")?
                    .parse::<NodeId>()
                    .with_context(|| {
                        format!("invalid node id in cluster availability for {subject}")
                    })?;
                available.entry(subject).or_default().push(node_id);
            }
            Ok(ClusterReplicaViews {
                replicas,
                available,
            })
        }
        .await;
        finish_read_transaction(transaction, result).await
    }

    async fn persist_cluster_replica_views(
        &self,
        replicas: &HashMap<String, Vec<NodeId>>,
        available: &HashMap<String, Vec<NodeId>>,
    ) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection.execute_batch("BEGIN IMMEDIATE").await?;
        let result: Result<()> = async {
            self.connection
                .execute("DELETE FROM cluster_replicas", ())
                .await?;
            self.connection
                .execute("DELETE FROM cluster_available", ())
                .await?;
            for (subject, nodes) in replicas {
                for node_id in nodes {
                    self.connection
                        .execute(
                            "INSERT INTO cluster_replicas (subject, node_id)
                             VALUES (?1, ?2)",
                            (subject.as_str(), node_id.to_string()),
                        )
                        .await?;
                }
            }
            for (subject, nodes) in available {
                for node_id in nodes {
                    self.connection
                        .execute(
                            "INSERT INTO cluster_available (subject, node_id)
                             VALUES (?1, ?2)",
                            (subject.as_str(), node_id.to_string()),
                        )
                        .await?;
                }
            }
            self.connection.execute_batch("COMMIT").await?;
            Ok(())
        }
        .await;
        if result.is_err() {
            self.rollback().await;
        }
        result
    }

    async fn load_client_credential_state(&self) -> Result<ClientCredentialState> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT state_json FROM client_credential_state WHERE singleton = 1",
                (),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(ClientCredentialState::default());
        };
        let payload = row_blob(&row, 0, "client_credential_state.state_json")?;
        self.decode_json::<ClientCredentialState>(payload, "client credential state")
    }

    async fn persist_client_credential_state(&self, state: &ClientCredentialState) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        let payload = serde_json::to_vec_pretty(state)?;
        self.connection
            .execute(
                "INSERT INTO client_credential_state (singleton, state_json)
                 VALUES (1, ?1)
                 ON CONFLICT(singleton) DO UPDATE SET state_json = excluded.state_json",
                (payload,),
            )
            .await?;
        Ok(())
    }

    async fn load_s3_control_plane_state(&self) -> Result<S3ControlPlaneState> {
        let connection = self.open_scan_connection("S3 control plane state").await?;
        let transaction =
            Transaction::new_unchecked(&connection, TransactionBehavior::Deferred).await?;
        let result = async {
            let mut bucket_rows = transaction
                .query(
                    "SELECT bucket_name, root_prefix, versioning_status, read_only,
                            created_at_unix, updated_at_unix, created_by, deleted_at_unix
                     FROM s3_buckets
                     ORDER BY bucket_name",
                    (),
                )
                .await?;
            let mut buckets = Vec::new();
            while let Some(row) = bucket_rows.next().await? {
                let versioning_status = row_string(&row, 2, "s3_buckets.versioning_status")?;
                buckets.push(S3BucketRecord {
                    bucket_name: row_string(&row, 0, "s3_buckets.bucket_name")?,
                    root_prefix: row_string(&row, 1, "s3_buckets.root_prefix")?,
                    versioning_status: S3BucketVersioningStatus::parse(&versioning_status)
                        .with_context(|| {
                            format!(
                                "invalid s3 bucket versioning status in Turso metadata database {}: {versioning_status}",
                                self.metadata_path.display()
                            )
                        })?,
                    read_only: row_bool(&row, 3, "s3_buckets.read_only")?,
                    created_at_unix: row_u64(&row, 4, "s3_buckets.created_at_unix")?,
                    updated_at_unix: row_u64(&row, 5, "s3_buckets.updated_at_unix")?,
                    created_by: row_opt_string(&row, 6, "s3_buckets.created_by")?,
                    deleted_at_unix: row_opt_u64(&row, 7, "s3_buckets.deleted_at_unix")?,
                });
            }
            drop(bucket_rows);

            let mut access_key_rows = transaction
                .query(
                    "SELECT access_key_id, secret_material, description, bucket_scope_json,
                            prefix_scope_json, allow_list, allow_read, allow_write,
                            allow_delete, allow_manage, created_at_unix, updated_at_unix,
                            last_used_at_unix, revoked_at_unix
                     FROM s3_access_keys
                     ORDER BY access_key_id",
                    (),
                )
                .await?;
            let mut access_keys = Vec::new();
            while let Some(row) = access_key_rows.next().await? {
                let bucket_scope_json = row_blob(&row, 3, "s3_access_keys.bucket_scope_json")?;
                let prefix_scope_json = row_blob(&row, 4, "s3_access_keys.prefix_scope_json")?;
                access_keys.push(S3AccessKeyRecord {
                    access_key_id: row_string(&row, 0, "s3_access_keys.access_key_id")?,
                    secret_material: row_string(&row, 1, "s3_access_keys.secret_material")?,
                    description: row_opt_string(&row, 2, "s3_access_keys.description")?,
                    bucket_scope: self
                        .decode_json(bucket_scope_json, "s3 access key bucket scope")?,
                    prefix_scope: self
                        .decode_json(prefix_scope_json, "s3 access key prefix scope")?,
                    allow_list: row_bool(&row, 5, "s3_access_keys.allow_list")?,
                    allow_read: row_bool(&row, 6, "s3_access_keys.allow_read")?,
                    allow_write: row_bool(&row, 7, "s3_access_keys.allow_write")?,
                    allow_delete: row_bool(&row, 8, "s3_access_keys.allow_delete")?,
                    allow_manage: row_bool(&row, 9, "s3_access_keys.allow_manage")?,
                    created_at_unix: row_u64(&row, 10, "s3_access_keys.created_at_unix")?,
                    updated_at_unix: row_u64(&row, 11, "s3_access_keys.updated_at_unix")?,
                    last_used_at_unix: row_opt_u64(&row, 12, "s3_access_keys.last_used_at_unix")?,
                    revoked_at_unix: row_opt_u64(&row, 13, "s3_access_keys.revoked_at_unix")?,
                });
            }

            Ok(S3ControlPlaneState {
                buckets,
                access_keys,
            })
        }
        .await;
        finish_read_transaction(transaction, result).await
    }

    async fn persist_s3_control_plane_state(&self, state: &S3ControlPlaneState) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection.execute_batch("BEGIN IMMEDIATE").await?;
        let result: Result<()> = async {
            self.connection
                .execute("DELETE FROM s3_buckets", ())
                .await?;
            self.connection
                .execute("DELETE FROM s3_access_keys", ())
                .await?;

            for bucket in &state.buckets {
                self.connection
                    .execute(
                        "INSERT INTO s3_buckets (
                             bucket_name,
                             root_prefix,
                             versioning_status,
                             read_only,
                             created_at_unix,
                             updated_at_unix,
                             created_by,
                             deleted_at_unix
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                        (
                            bucket.bucket_name.as_str(),
                            bucket.root_prefix.as_str(),
                            bucket.versioning_status.as_str(),
                            if bucket.read_only { 1_i64 } else { 0_i64 },
                            i64::try_from(bucket.created_at_unix)
                                .context("s3 bucket created_at_unix overflow")?,
                            i64::try_from(bucket.updated_at_unix)
                                .context("s3 bucket updated_at_unix overflow")?,
                            bucket.created_by.clone(),
                            bucket
                                .deleted_at_unix
                                .map(i64::try_from)
                                .transpose()
                                .context("s3 bucket deleted_at_unix overflow")?,
                        ),
                    )
                    .await?;
            }

            for access_key in &state.access_keys {
                self.connection
                    .execute(
                        "INSERT INTO s3_access_keys (
                             access_key_id,
                             secret_material,
                             description,
                             bucket_scope_json,
                             prefix_scope_json,
                             allow_list,
                             allow_read,
                             allow_write,
                             allow_delete,
                             allow_manage,
                             created_at_unix,
                             updated_at_unix,
                             last_used_at_unix,
                             revoked_at_unix
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                        (
                            access_key.access_key_id.as_str(),
                            access_key.secret_material.as_str(),
                            access_key.description.clone(),
                            serde_json::to_vec(&access_key.bucket_scope)?,
                            serde_json::to_vec(&access_key.prefix_scope)?,
                            if access_key.allow_list { 1_i64 } else { 0_i64 },
                            if access_key.allow_read { 1_i64 } else { 0_i64 },
                            if access_key.allow_write { 1_i64 } else { 0_i64 },
                            if access_key.allow_delete {
                                1_i64
                            } else {
                                0_i64
                            },
                            if access_key.allow_manage {
                                1_i64
                            } else {
                                0_i64
                            },
                            i64::try_from(access_key.created_at_unix)
                                .context("s3 access key created_at_unix overflow")?,
                            i64::try_from(access_key.updated_at_unix)
                                .context("s3 access key updated_at_unix overflow")?,
                            access_key
                                .last_used_at_unix
                                .map(i64::try_from)
                                .transpose()
                                .context("s3 access key last_used_at_unix overflow")?,
                            access_key
                                .revoked_at_unix
                                .map(i64::try_from)
                                .transpose()
                                .context("s3 access key revoked_at_unix overflow")?,
                        ),
                    )
                    .await?;
            }

            self.connection.execute_batch("COMMIT").await?;
            Ok(())
        }
        .await;
        if result.is_err() {
            self.rollback().await;
        }
        result
    }

    async fn load_snapshot_manifest(&self, snapshot_id: &str) -> Result<Option<SnapshotManifest>> {
        let connection = self.open_scan_connection("snapshot manifest by ID").await?;
        let mut rows = connection
            .query(
                "SELECT snapshot_json FROM snapshots WHERE snapshot_id = ?1",
                (snapshot_id,),
            )
            .await?;

        let Some(row) = rows.next().await? else {
            return Ok(None);
        };

        let payload = row_blob(&row, 0, "snapshots.snapshot_json")?;
        let payload = decompress_snapshot_json(&payload)?;
        let mut snapshot = self.decode_json::<SnapshotManifest>(payload, "snapshot manifest")?;
        normalize_snapshot_manifest_object_ids(&mut snapshot);
        Ok(Some(snapshot))
    }

    async fn load_snapshot_batch_state(&self) -> Result<Option<ActiveSnapshotBatch>> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT state_json
                 FROM snapshot_batch_state
                 WHERE singleton = 1",
                (),
            )
            .await?;

        let Some(row) = rows.next().await? else {
            return Ok(None);
        };

        let payload = row_blob(&row, 0, "snapshot_batch_state.state_json")?;
        let state = self.decode_json::<ActiveSnapshotBatch>(payload, "snapshot batch state")?;
        Ok(Some(state))
    }

    async fn persist_snapshot_batch_state(
        &self,
        state: Option<&ActiveSnapshotBatch>,
    ) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        match state {
            Some(state) => {
                let payload = serde_json::to_vec_pretty(state)?;
                self.connection
                    .execute(
                        "INSERT INTO snapshot_batch_state (singleton, state_json)
                         VALUES (1, ?1)
                         ON CONFLICT(singleton) DO UPDATE SET state_json = excluded.state_json",
                        (payload,),
                    )
                    .await?;
            }
            None => {
                self.connection
                    .execute("DELETE FROM snapshot_batch_state WHERE singleton = 1", ())
                    .await?;
            }
        }
        Ok(())
    }

    async fn load_cached_media_metadata(
        &self,
        content_fingerprint: &str,
    ) -> Result<Option<CachedMediaMetadata>> {
        let payload = {
            let _connection_guard = self.connection_lock.lock().await;
            let mut rows = self
                .connection
                .query(
                    "SELECT metadata_json FROM media_cache WHERE content_fingerprint = ?1",
                    (content_fingerprint,),
                )
                .await?;

            let Some(row) = rows.next().await? else {
                return Ok(None);
            };

            row_blob(&row, 0, "media_cache.metadata_json")?
        };
        match self.decode_json::<CachedMediaMetadata>(payload.clone(), "media metadata") {
            Ok(metadata) => Ok(Some(metadata)),
            Err(err) => {
                let deleted = self
                    .delete_invalid_media_cache_record_if_payload_matches(
                        content_fingerprint,
                        &payload,
                    )
                    .await
                    .with_context(|| {
                        format!(
                            "failed to delete invalid media metadata row for {content_fingerprint}"
                        )
                    })?;
                if deleted {
                    warn!(
                        content_fingerprint = %content_fingerprint,
                        error = %err,
                        "deleted invalid cached media metadata row from Turso"
                    );
                }
                Ok(None)
            }
        }
    }

    async fn load_cached_media_metadata_many(
        &self,
        content_fingerprints: &[String],
    ) -> Result<HashMap<String, CachedMediaMetadata>> {
        const TURSO_MEDIA_CACHE_QUERY_BATCH_SIZE: usize = 500;

        if content_fingerprints.is_empty() {
            return Ok(HashMap::new());
        }
        let mut metadata_by_content_fingerprint =
            HashMap::with_capacity(content_fingerprints.len());
        let connection = self.open_lookup_connection("cached media metadata").await?;
        let mut invalid_rows = Vec::new();

        for chunk in content_fingerprints.chunks(TURSO_MEDIA_CACHE_QUERY_BATCH_SIZE) {
            if chunk.is_empty() {
                continue;
            }

            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let mut rows = connection
                .query(
                    format!(
                        "SELECT content_fingerprint, metadata_json
                         FROM media_cache
                         WHERE content_fingerprint IN ({placeholders})"
                    ),
                    params_from_iter(chunk.iter().cloned()),
                )
                .await?;

            while let Some(row) = rows.next().await? {
                let content_fingerprint = row_string(&row, 0, "media_cache.content_fingerprint")?;
                let payload = row_blob(&row, 1, "media_cache.metadata_json")?;
                match self.decode_json::<CachedMediaMetadata>(payload.clone(), "media metadata") {
                    Ok(metadata) => {
                        metadata_by_content_fingerprint.insert(content_fingerprint, metadata);
                    }
                    Err(err) => invalid_rows.push((content_fingerprint, payload, err.to_string())),
                }
            }
            drop(rows);
        }
        drop(connection);

        for (content_fingerprint, payload, error) in invalid_rows {
            let deleted = self
                .delete_invalid_media_cache_record_if_payload_matches(
                    &content_fingerprint,
                    &payload,
                )
                .await
                .with_context(|| {
                    format!("failed to delete invalid media metadata row for {content_fingerprint}")
                })?;
            if deleted {
                warn!(
                    content_fingerprint = %content_fingerprint,
                    error,
                    "deleted invalid cached media metadata row from Turso"
                );
            }
        }

        Ok(metadata_by_content_fingerprint)
    }

    async fn persist_media_cache_record(&self, metadata: &CachedMediaMetadata) -> Result<()> {
        self.persist_media_cache_record_with_gallery(metadata).await
    }

    #[cfg(test)]
    async fn has_media_cache_record(&self, content_fingerprint: &str) -> Result<bool> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT COUNT(*) FROM media_cache WHERE content_fingerprint = ?1",
                (content_fingerprint,),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(false);
        };
        match row.get_value(0)? {
            turso::Value::Integer(value) => Ok(value != 0),
            other => bail!("unexpected count type: {other:?}"),
        }
    }

    async fn delete_media_cache_record(&self, content_fingerprint: &str) -> Result<()> {
        self.delete_media_cache_record_with_gallery(content_fingerprint)
            .await
    }

    async fn list_snapshot_infos(&self) -> Result<Vec<SnapshotInfo>> {
        let connection = self.open_scan_connection("snapshot metadata").await?;
        let mut rows = connection
            .query(
                "SELECT snapshot_id, created_at_unix, object_count
                 FROM snapshots
                 ORDER BY created_at_unix DESC, snapshot_id DESC",
                (),
            )
            .await?;

        let mut snapshots = Vec::new();
        while let Some(row) = rows.next().await? {
            snapshots.push(SnapshotInfo {
                id: row_string(&row, 0, "snapshots.snapshot_id")?,
                created_at_unix: row_u64(&row, 1, "snapshots.created_at_unix")?,
                object_count: row_usize(&row, 2, "snapshots.object_count")?,
            });
        }
        Ok(snapshots)
    }

    async fn list_data_change_events(
        &self,
        query: &DataChangeEventQuery,
    ) -> Result<Vec<DataChangeEvent>> {
        let connection = self.open_lookup_connection("data change events").await?;
        let limit = match query.limit {
            Some(limit) => i64::try_from(limit).context("data change event limit overflow")?,
            None => i64::MAX,
        };
        let action_filter = query.action.map(|action| action.as_str().to_string());
        let path_filter = query
            .path_prefix
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| format!("{value}%"));
        let actor_filter = query
            .actor_query
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| format!("%{value}%"));
        let before_created_at_unix = query
            .before
            .as_ref()
            .map(|cursor| i64::try_from(cursor.created_at_unix))
            .transpose()
            .context("data change event cursor timestamp overflow")?;
        let before_event_id = query.before.as_ref().map(|cursor| cursor.event_id.as_str());

        let mut rows = connection
            .query(
                "SELECT event_json
                 FROM data_change_events
                 WHERE (?1 IS NULL OR action = ?1)
                   AND (?2 IS NULL OR path LIKE ?2 OR COALESCE(from_path, '') LIKE ?2 OR COALESCE(to_path, '') LIKE ?2)
                   AND (?3 IS NULL OR COALESCE(actor_id, '') LIKE ?3 OR COALESCE(actor_label, '') LIKE ?3 OR COALESCE(actor_credential_fingerprint, '') LIKE ?3)
                   AND (?4 IS NULL OR created_at_unix < ?4 OR (created_at_unix = ?4 AND event_id < ?5))
                 ORDER BY created_at_unix DESC, event_id DESC
                 LIMIT ?6",
                (
                    action_filter,
                    path_filter,
                    actor_filter,
                    before_created_at_unix,
                    before_event_id,
                    limit,
                ),
            )
            .await?;

        let mut events = Vec::new();
        while let Some(row) = rows.next().await? {
            let payload = row_blob(&row, 0, "data_change_events.event_json")?;
            events.push(
                serde_json::from_slice::<DataChangeEvent>(&payload)
                    .context("invalid data change event in turso")?,
            );
        }

        Ok(events)
    }

    async fn append_admin_audit_event(&self, event: &AdminAuditEvent) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        let payload = serde_json::to_vec(event)?;
        self.connection
            .execute(
                "INSERT INTO admin_audit_events (event_id, created_at_unix, event_json)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(event_id) DO UPDATE
                 SET created_at_unix = excluded.created_at_unix,
                     event_json = excluded.event_json",
                (
                    event.event_id.as_str(),
                    i64::try_from(event.created_at_unix)
                        .context("audit event timestamp overflow")?,
                    payload,
                ),
            )
            .await?;
        Ok(())
    }

    async fn append_data_change_event(&self, event: &DataChangeEvent) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        let payload = serde_json::to_vec(event)?;
        self.connection
            .execute(
                "INSERT INTO data_change_events (
                     event_id,
                     created_at_unix,
                     action,
                     path,
                     from_path,
                     to_path,
                     actor_kind,
                     actor_id,
                     actor_label,
                     actor_credential_fingerprint,
                     event_json
                 )
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT(event_id) DO UPDATE SET
                     created_at_unix = excluded.created_at_unix,
                     action = excluded.action,
                     path = excluded.path,
                     from_path = excluded.from_path,
                     to_path = excluded.to_path,
                     actor_kind = excluded.actor_kind,
                     actor_id = excluded.actor_id,
                     actor_label = excluded.actor_label,
                     actor_credential_fingerprint = excluded.actor_credential_fingerprint,
                     event_json = excluded.event_json",
                (
                    event.event_id.as_str(),
                    i64::try_from(event.created_at_unix)
                        .context("data change event timestamp overflow")?,
                    event.action.as_str(),
                    event.path.as_str(),
                    event.from_path.as_deref(),
                    event.to_path.as_deref(),
                    event.actor_kind.as_str(),
                    event.actor_id.as_deref(),
                    event.actor_label.as_deref(),
                    event.actor_credential_fingerprint.as_deref(),
                    payload,
                ),
            )
            .await?;
        Ok(())
    }

    async fn load_version_index_by_object_id(
        &self,
        object_id: &str,
    ) -> Result<Option<FileVersionIndex>> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT index_json FROM version_indexes WHERE object_id = ?1",
                (object_id,),
            )
            .await?;

        let Some(row) = rows.next().await? else {
            return Ok(None);
        };

        let payload = row_blob(&row, 0, "version_indexes.index_json")?;
        let index = decode_version_index(object_id, &payload, "Turso")?;
        Ok(Some(index))
    }

    async fn load_manifest_summaries(
        &self,
        manifest_hashes: &[String],
    ) -> Result<HashMap<String, ManifestSummary>> {
        const TURSO_SUMMARY_QUERY_BATCH_SIZE: usize = 500;

        if manifest_hashes.is_empty() {
            return Ok(HashMap::new());
        }
        let connection = self.open_lookup_connection("manifest summaries").await?;
        let mut summaries = HashMap::with_capacity(manifest_hashes.len());
        for chunk in manifest_hashes.chunks(TURSO_SUMMARY_QUERY_BATCH_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let mut rows = connection
                .query(
                    format!(
                        "SELECT manifest_hash, total_size_bytes, content_fingerprint
                         FROM manifest_summaries
                         WHERE manifest_hash IN ({placeholders})"
                    ),
                    params_from_iter(chunk.iter().cloned()),
                )
                .await?;

            while let Some(row) = rows.next().await? {
                let manifest_hash = row_string(&row, 0, "manifest_summaries.manifest_hash")?;
                let total_size_bytes = row_u64(&row, 1, "manifest_summaries.total_size_bytes")?;
                let content_fingerprint =
                    row_string(&row, 2, "manifest_summaries.content_fingerprint")?;
                summaries.insert(
                    manifest_hash,
                    ManifestSummary {
                        total_size_bytes,
                        content_fingerprint,
                    },
                );
            }
        }

        Ok(summaries)
    }

    async fn load_object_version_metadata(
        &self,
        version_id: &str,
    ) -> Result<Option<ObjectVersionMetadataRecord>> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT content_type, content_encoding, content_language,
                        cache_control, content_disposition, user_metadata_json,
                        checksum_sha256, checksum_crc32c, updated_at_unix
                 FROM object_version_metadata
                 WHERE version_id = ?1",
                (version_id,),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };

        let user_metadata_json = row_blob(&row, 5, "object_version_metadata.user_metadata_json")?;
        Ok(Some(ObjectVersionMetadataRecord {
            version_id: version_id.to_string(),
            content_type: row_opt_string(&row, 0, "object_version_metadata.content_type")?,
            content_encoding: row_opt_string(&row, 1, "object_version_metadata.content_encoding")?,
            content_language: row_opt_string(&row, 2, "object_version_metadata.content_language")?,
            cache_control: row_opt_string(&row, 3, "object_version_metadata.cache_control")?,
            content_disposition: row_opt_string(
                &row,
                4,
                "object_version_metadata.content_disposition",
            )?,
            user_metadata: self.decode_json(user_metadata_json, "object version user metadata")?,
            checksum_sha256: row_opt_string(&row, 6, "object_version_metadata.checksum_sha256")?,
            checksum_crc32c: row_opt_string(&row, 7, "object_version_metadata.checksum_crc32c")?,
            updated_at_unix: row_u64(&row, 8, "object_version_metadata.updated_at_unix")?,
        }))
    }

    async fn persist_object_version_metadata(
        &self,
        metadata: &ObjectVersionMetadataRecord,
    ) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "INSERT INTO object_version_metadata (
                     version_id,
                     content_type,
                     content_encoding,
                     content_language,
                     cache_control,
                     content_disposition,
                     user_metadata_json,
                     checksum_sha256,
                     checksum_crc32c,
                     updated_at_unix
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                 ON CONFLICT(version_id) DO UPDATE
                 SET content_type = excluded.content_type,
                     content_encoding = excluded.content_encoding,
                     content_language = excluded.content_language,
                     cache_control = excluded.cache_control,
                     content_disposition = excluded.content_disposition,
                     user_metadata_json = excluded.user_metadata_json,
                     checksum_sha256 = excluded.checksum_sha256,
                     checksum_crc32c = excluded.checksum_crc32c,
                     updated_at_unix = excluded.updated_at_unix",
                (
                    metadata.version_id.as_str(),
                    metadata.content_type.clone(),
                    metadata.content_encoding.clone(),
                    metadata.content_language.clone(),
                    metadata.cache_control.clone(),
                    metadata.content_disposition.clone(),
                    serde_json::to_vec(&metadata.user_metadata)?,
                    metadata.checksum_sha256.clone(),
                    metadata.checksum_crc32c.clone(),
                    i64::try_from(metadata.updated_at_unix)
                        .context("object version updated_at_unix overflow")?,
                ),
            )
            .await?;
        Ok(())
    }

    async fn delete_object_version_metadata(&self, version_id: &str) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "DELETE FROM object_version_metadata WHERE version_id = ?1",
                (version_id,),
            )
            .await?;
        Ok(())
    }

    async fn load_s3_object_version(
        &self,
        bucket_name: &str,
        version_id: &str,
    ) -> Result<Option<S3ObjectVersionRecord>> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT berrykeep_key, etag, multipart_part_count, created_at_unix
                 FROM s3_object_versions
                 WHERE bucket_name = ?1 AND version_id = ?2",
                (bucket_name, version_id),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };

        Ok(Some(S3ObjectVersionRecord {
            bucket_name: bucket_name.to_string(),
            berrykeep_key: row_string(&row, 0, "s3_object_versions.berrykeep_key")?,
            version_id: version_id.to_string(),
            etag: row_string(&row, 1, "s3_object_versions.etag")?,
            multipart_part_count: row_opt_u32(&row, 2, "s3_object_versions.multipart_part_count")?,
            created_at_unix: row_u64(&row, 3, "s3_object_versions.created_at_unix")?,
        }))
    }

    async fn list_s3_object_versions_for_key(
        &self,
        bucket_name: &str,
        berrykeep_key: &str,
    ) -> Result<Vec<S3ObjectVersionRecord>> {
        let connection = self
            .open_lookup_connection("S3 object versions for key")
            .await?;
        let mut rows = connection
            .query(
                "SELECT version_id, etag, multipart_part_count, created_at_unix
                 FROM s3_object_versions
                 WHERE bucket_name = ?1 AND berrykeep_key = ?2
                 ORDER BY created_at_unix DESC, version_id DESC",
                (bucket_name, berrykeep_key),
            )
            .await?;
        let mut records = Vec::new();
        while let Some(row) = rows.next().await? {
            records.push(S3ObjectVersionRecord {
                bucket_name: bucket_name.to_string(),
                berrykeep_key: berrykeep_key.to_string(),
                version_id: row_string(&row, 0, "s3_object_versions.version_id")?,
                etag: row_string(&row, 1, "s3_object_versions.etag")?,
                multipart_part_count: row_opt_u32(
                    &row,
                    2,
                    "s3_object_versions.multipart_part_count",
                )?,
                created_at_unix: row_u64(&row, 3, "s3_object_versions.created_at_unix")?,
            });
        }
        Ok(records)
    }

    async fn list_s3_object_versions(
        &self,
        bucket_name: &str,
        berrykeep_key_prefix: Option<&str>,
    ) -> Result<Vec<S3ObjectVersionRecord>> {
        let connection = self.open_scan_connection("S3 object versions").await?;
        let mut records = Vec::new();
        let mut rows = if let Some(prefix) = berrykeep_key_prefix {
            let like_pattern = super::sqlite_like_prefix_pattern(prefix);
            connection
                .query(
                    "SELECT berrykeep_key, version_id, etag, multipart_part_count, created_at_unix
                     FROM s3_object_versions
                     WHERE bucket_name = ?1 AND berrykeep_key LIKE ?2 ESCAPE '\\'
                     ORDER BY berrykeep_key ASC, created_at_unix DESC, version_id DESC",
                    (bucket_name, like_pattern.as_str()),
                )
                .await?
        } else {
            connection
                .query(
                    "SELECT berrykeep_key, version_id, etag, multipart_part_count, created_at_unix
                     FROM s3_object_versions
                     WHERE bucket_name = ?1
                     ORDER BY berrykeep_key ASC, created_at_unix DESC, version_id DESC",
                    (bucket_name,),
                )
                .await?
        };

        while let Some(row) = rows.next().await? {
            records.push(S3ObjectVersionRecord {
                bucket_name: bucket_name.to_string(),
                berrykeep_key: row_string(&row, 0, "s3_object_versions.berrykeep_key")?,
                version_id: row_string(&row, 1, "s3_object_versions.version_id")?,
                etag: row_string(&row, 2, "s3_object_versions.etag")?,
                multipart_part_count: row_opt_u32(
                    &row,
                    3,
                    "s3_object_versions.multipart_part_count",
                )?,
                created_at_unix: row_u64(&row, 4, "s3_object_versions.created_at_unix")?,
            });
        }
        Ok(records)
    }

    async fn persist_s3_object_version(&self, record: &S3ObjectVersionRecord) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "INSERT INTO s3_object_versions (
                     bucket_name,
                     berrykeep_key,
                     version_id,
                     etag,
                     multipart_part_count,
                     created_at_unix
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(bucket_name, version_id) DO UPDATE
                 SET berrykeep_key = excluded.berrykeep_key,
                     etag = excluded.etag,
                     multipart_part_count = excluded.multipart_part_count,
                     created_at_unix = excluded.created_at_unix",
                (
                    record.bucket_name.as_str(),
                    record.berrykeep_key.as_str(),
                    record.version_id.as_str(),
                    record.etag.as_str(),
                    record.multipart_part_count.map(i64::from),
                    i64::try_from(record.created_at_unix)
                        .context("s3 object version created_at_unix overflow")?,
                ),
            )
            .await?;
        Ok(())
    }

    async fn delete_s3_object_version(&self, bucket_name: &str, version_id: &str) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "DELETE FROM s3_object_versions
                 WHERE bucket_name = ?1 AND version_id = ?2",
                (bucket_name, version_id),
            )
            .await?;
        Ok(())
    }

    async fn persist_manifest_summary(
        &self,
        manifest_hash: &str,
        summary: &ManifestSummary,
    ) -> Result<()> {
        self.persist_manifest_summary_with_gallery(manifest_hash, summary)
            .await
    }

    async fn persist_version_index_by_object_id(
        &self,
        object_id: &str,
        index: &FileVersionIndex,
    ) -> Result<()> {
        self.persist_version_index_with_gallery(object_id, index)
            .await
    }

    async fn load_all_version_indexes(&self) -> Result<Vec<FileVersionIndex>> {
        let connection = self.open_scan_connection("version indexes").await?;
        let mut rows = connection
            .query(
                "SELECT object_id, index_json
                 FROM version_indexes
                 ORDER BY object_id",
                (),
            )
            .await?;

        let mut indexes = Vec::new();
        while let Some(row) = rows.next().await? {
            let object_id = row_string(&row, 0, "version_indexes.object_id")?;
            let payload = row_blob(&row, 1, "version_indexes.index_json")?;
            indexes.push(decode_version_index(&object_id, &payload, "Turso")?);
        }
        Ok(indexes)
    }

    async fn load_version_indexes_after(
        &self,
        after_object_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<FileVersionIndex>> {
        let _connection_guard = self.connection_lock.lock().await;
        let limit = i64::try_from(limit.max(1)).context("version index page limit overflow")?;
        let mut rows = if let Some(after_object_id) = after_object_id {
            self.connection
                .query(
                    "SELECT object_id, index_json
                     FROM version_indexes
                     WHERE object_id > ?1
                     ORDER BY object_id
                     LIMIT ?2",
                    (after_object_id, limit),
                )
                .await?
        } else {
            self.connection
                .query(
                    "SELECT object_id, index_json
                     FROM version_indexes
                     ORDER BY object_id
                     LIMIT ?1",
                    (limit,),
                )
                .await?
        };

        let mut indexes = Vec::new();
        while let Some(row) = rows.next().await? {
            let object_id = row_string(&row, 0, "version_indexes.object_id")?;
            let payload = row_blob(&row, 1, "version_indexes.index_json")?;
            indexes.push(decode_version_index(&object_id, &payload, "Turso")?);
        }
        Ok(indexes)
    }

    async fn load_version_index_payloads_after(
        &self,
        after_object_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let _connection_guard = self.connection_lock.lock().await;
        let limit = i64::try_from(limit.max(1)).context("version index page limit overflow")?;
        let mut rows = if let Some(after_object_id) = after_object_id {
            self.connection
                .query(
                    "SELECT object_id, index_json
                     FROM version_indexes
                     WHERE object_id > ?1
                     ORDER BY object_id
                     LIMIT ?2",
                    (after_object_id, limit),
                )
                .await?
        } else {
            self.connection
                .query(
                    "SELECT object_id, index_json
                     FROM version_indexes
                     ORDER BY object_id
                     LIMIT ?1",
                    (limit,),
                )
                .await?
        };

        let mut payloads = Vec::new();
        while let Some(row) = rows.next().await? {
            payloads.push((
                row_string(&row, 0, "version_indexes.object_id")?,
                row_blob(&row, 1, "version_indexes.index_json")?,
            ));
        }
        Ok(payloads)
    }

    async fn list_recoverable_history_listing(
        &self,
        prefix: &str,
        depth: usize,
        max_entries: usize,
    ) -> Result<RecoverableHistoryListing> {
        let connection = self
            .open_scan_connection("recoverable history listing")
            .await?;
        let prefix = prefix.trim().trim_matches('/').to_string();
        let path_lower_bound = (!prefix.is_empty()).then(|| format!("{prefix}/"));
        let path_upper_bound = (!prefix.is_empty()).then(|| format!("{prefix}0"));
        let depth = depth.clamp(1, 64);
        let depth = i64::try_from(depth).context("history listing depth overflow")?;
        let max_entries = max_entries.max(1);
        let limit = max_entries
            .checked_add(1)
            .and_then(|value| i64::try_from(value).ok())
            .unwrap_or(i64::MAX);
        let query = recoverable_history_listing_query(!prefix.is_empty());
        let mut rows = connection
            .query(
                &query,
                (
                    TOMBSTONE_MANIFEST_HASH,
                    prefix,
                    path_lower_bound.unwrap_or_default(),
                    path_upper_bound.unwrap_or_default(),
                    depth,
                    limit,
                ),
            )
            .await?;
        let mut entries = Vec::new();
        while let Some(row) = rows.next().await? {
            let path = row_string(&row, 0, "recoverable_history_listing.path")?;
            if row_u64(&row, 1, "recoverable_history_listing.is_historical")? != 0 {
                entries.push(RecoverableHistoryListingEntry::Historical(
                    RecoverableHistoryEntry {
                        path,
                        restore_source_path: row_string(
                            &row,
                            2,
                            "recoverable_history_listing.restore_source_path",
                        )?,
                        restore_source_object_id: row_string(
                            &row,
                            3,
                            "recoverable_history_listing.restore_source_object_id",
                        )?,
                        restore_version_id: row_string(
                            &row,
                            4,
                            "recoverable_history_listing.restore_version_id",
                        )?,
                        removed_at_unix: row_u64(
                            &row,
                            5,
                            "recoverable_history_listing.removed_at_unix",
                        )?,
                        moved_to_path: row_opt_string(
                            &row,
                            6,
                            "recoverable_history_listing.moved_to_path",
                        )?,
                    },
                ));
            } else {
                entries.push(RecoverableHistoryListingEntry::Prefix { path });
            }
        }
        let truncated = entries.len() > max_entries;
        entries.truncate(max_entries);
        Ok(RecoverableHistoryListing { entries, truncated })
    }

    async fn history_head_projection_backfill_state(
        &self,
    ) -> Result<HistoryHeadProjectionBackfillState> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT 1 FROM metadata_meta WHERE key = ?1",
                (HISTORY_HEAD_PROJECTION_BACKFILL_COMPLETE_KEY,),
            )
            .await?;
        if rows.next().await?.is_some() {
            return Ok(HistoryHeadProjectionBackfillState::Complete);
        }
        drop(rows);
        let mut rows = self
            .connection
            .query(
                "SELECT value FROM metadata_meta WHERE key = ?1",
                (HISTORY_HEAD_PROJECTION_BACKFILL_CURSOR_KEY,),
            )
            .await?;
        let after_object_id = match rows.next().await? {
            Some(row) => Some(row_string(
                &row,
                0,
                "metadata_meta.history_head_projection_backfill_cursor",
            )?),
            None => None,
        };
        Ok(HistoryHeadProjectionBackfillState::Pending { after_object_id })
    }

    async fn persist_history_head_projection_backfill_batch(
        &self,
        projections: &[VersionIndexHeadProjection],
        next_after_object_id: Option<&str>,
        complete: bool,
    ) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        for projection in projections {
            insert_version_index_head_projection_if_missing(&self.connection, projection).await?;
        }
        if complete {
            self.connection
                .execute(
                    "INSERT INTO metadata_meta(key, value) VALUES(?1, 'complete')
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (HISTORY_HEAD_PROJECTION_BACKFILL_COMPLETE_KEY,),
                )
                .await?;
            self.connection
                .execute(
                    "DELETE FROM metadata_meta WHERE key = ?1",
                    (HISTORY_HEAD_PROJECTION_BACKFILL_CURSOR_KEY,),
                )
                .await?;
        } else {
            let after_object_id = next_after_object_id
                .context("history head projection backfill has no next cursor")?;
            self.connection
                .execute(
                    "INSERT INTO metadata_meta(key, value) VALUES(?1, ?2)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (HISTORY_HEAD_PROJECTION_BACKFILL_CURSOR_KEY, after_object_id),
                )
                .await?;
        }
        Ok(())
    }

    #[cfg(test)]
    async fn clear_history_head_projections_for_test(&self) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute("DELETE FROM version_index_heads", ())
            .await?;
        self.connection
            .execute(
                "DELETE FROM metadata_meta WHERE key IN (?1, ?2)",
                (
                    HISTORY_HEAD_PROJECTION_BACKFILL_CURSOR_KEY,
                    HISTORY_HEAD_PROJECTION_BACKFILL_COMPLETE_KEY,
                ),
            )
            .await?;
        Ok(())
    }

    async fn list_version_index_object_ids(&self) -> Result<Vec<String>> {
        let connection = self
            .open_scan_connection("version index object IDs")
            .await?;
        let mut rows = connection
            .query(
                "SELECT object_id FROM version_indexes ORDER BY object_id",
                (),
            )
            .await?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await? {
            ids.push(row_string(&row, 0, "version_indexes.object_id")?);
        }
        Ok(ids)
    }

    async fn persist_snapshot_manifest(&self, manifest: &SnapshotManifest) -> Result<()> {
        let payload = compress_snapshot_json(&serde_json::to_vec_pretty(manifest)?)?;
        let created_at_unix =
            i64::try_from(manifest.created_at_unix).context("snapshot timestamp overflow")?;
        let object_count =
            i64::try_from(manifest.objects.len()).context("snapshot object count overflow")?;
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "INSERT INTO snapshots (snapshot_id, created_at_unix, object_count, snapshot_json)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(snapshot_id) DO UPDATE SET
                     created_at_unix = excluded.created_at_unix,
                     object_count = excluded.object_count,
                     snapshot_json = excluded.snapshot_json",
                (manifest.id.as_str(), created_at_unix, object_count, payload),
            )
            .await?;
        Ok(())
    }

    #[cfg(test)]
    async fn load_all_snapshots(&self) -> Result<Vec<SnapshotManifest>> {
        let connection = self.open_scan_connection("snapshot manifests").await?;
        let mut rows = connection
            .query(
                "SELECT snapshot_json
                 FROM snapshots
                 ORDER BY created_at_unix DESC, snapshot_id DESC",
                (),
            )
            .await?;

        let mut snapshots = Vec::new();
        while let Some(row) = rows.next().await? {
            let payload = row_blob(&row, 0, "snapshots.snapshot_json")?;
            let payload = decompress_snapshot_json(&payload)?;
            let mut snapshot =
                self.decode_json::<SnapshotManifest>(payload, "snapshot manifest")?;
            normalize_snapshot_manifest_object_ids(&mut snapshot);
            snapshots.push(snapshot);
        }
        Ok(snapshots)
    }

    async fn load_snapshot_by_id(&self, snapshot_id: &str) -> Result<Option<SnapshotManifest>> {
        self.load_snapshot_manifest(snapshot_id).await
    }

    async fn list_uncompressed_snapshot_ids(&self) -> Result<Vec<String>> {
        let connection = self.open_scan_connection("uncompressed snapshots").await?;
        const ZSTD_MAGIC: &[u8] = &[0x28, 0xB5, 0x2F, 0xFD];
        let mut rows = connection
            .query("SELECT snapshot_id, snapshot_json FROM snapshots", ())
            .await?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await? {
            let id = row_string(&row, 0, "snapshots.snapshot_id")?;
            let payload = row_blob(&row, 1, "snapshots.snapshot_json")?;
            if !payload.starts_with(ZSTD_MAGIC) {
                ids.push(id);
            }
        }
        Ok(ids)
    }

    async fn delete_snapshots_by_id(&self, snapshot_ids: &[String]) -> Result<()> {
        const TURSO_SNAPSHOT_DELETE_BATCH_SIZE: usize = 500;

        if snapshot_ids.is_empty() {
            return Ok(());
        }

        let _connection_guard = self.connection_lock.lock().await;
        self.connection.execute_batch("BEGIN IMMEDIATE").await?;
        let result: Result<()> = async {
            for chunk in snapshot_ids.chunks(TURSO_SNAPSHOT_DELETE_BATCH_SIZE) {
                let placeholders = std::iter::repeat_n("?", chunk.len())
                    .collect::<Vec<_>>()
                    .join(", ");
                self.connection
                    .execute(
                        format!("DELETE FROM snapshots WHERE snapshot_id IN ({placeholders})"),
                        params_from_iter(chunk.iter().cloned()),
                    )
                    .await?;
            }
            self.connection.execute_batch("COMMIT").await?;
            Ok(())
        }
        .await;

        if result.is_err() {
            self.rollback().await;
        }
        result
    }

    async fn vacuum_metadata_store(&self) -> Result<bool> {
        let _connection_guard = self.connection_lock.lock().await;
        match self.connection.execute("VACUUM", ()).await {
            Ok(_) => Ok(true),
            Err(err) => {
                let message = err.to_string();
                if message.contains("VACUUM is an experimental feature")
                    || message.contains("--experimental-vacuum")
                {
                    warn!(
                        metadata_db = %self.metadata_path.display(),
                        "skipping metadata VACUUM because this Turso build does not support it"
                    );
                    Ok(false)
                } else {
                    Err(err.into())
                }
            }
        }
    }

    async fn load_storage_stats_state(&self) -> Result<Option<StorageStatsState>> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT state_json
                 FROM storage_stats_state
                 WHERE singleton = 1",
                (),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let payload = row_blob(&row, 0, "storage_stats_state.state_json")?;
        let state = self.decode_json::<StorageStatsState>(payload, "storage stats state")?;
        Ok(Some(state))
    }

    async fn persist_storage_stats_state(&self, state: &StorageStatsState) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        let payload = serde_json::to_vec_pretty(state)?;
        self.connection
            .execute(
                "INSERT INTO storage_stats_state (singleton, state_json)
                 VALUES (1, ?1)
                 ON CONFLICT(singleton) DO UPDATE SET state_json = excluded.state_json",
                (payload,),
            )
            .await?;
        Ok(())
    }

    async fn load_storage_locations(&self) -> Result<Vec<StorageLocationRecord>> {
        let connection = self.open_scan_connection("storage locations").await?;
        let mut rows = connection
            .query(
                "SELECT content_kind, content_hash, path_id, size_bytes, state
                 FROM storage_locations",
                (),
            )
            .await?;
        let mut locations = Vec::new();
        while let Some(row) = rows.next().await? {
            let kind = row_string(&row, 0, "storage_locations.content_kind")?;
            let state = row_string(&row, 4, "storage_locations.state")?;
            locations.push(StorageLocationRecord {
                kind: StorageContentKind::from_str(&kind)?,
                hash: row_string(&row, 1, "storage_locations.content_hash")?,
                path_id: row_string(&row, 2, "storage_locations.path_id")?,
                size_bytes: row_u64(&row, 3, "storage_locations.size_bytes")?,
                state: StorageLocationState::from_str(&state)?,
            });
        }
        Ok(locations)
    }

    async fn persist_storage_location(&self, location: &StorageLocationRecord) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "INSERT INTO storage_locations
                     (content_kind, content_hash, path_id, size_bytes, state)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(content_kind, content_hash) DO UPDATE SET
                     path_id = excluded.path_id,
                     size_bytes = excluded.size_bytes,
                     state = excluded.state",
                (
                    location.kind.as_str(),
                    location.hash.as_str(),
                    location.path_id.as_str(),
                    i64::try_from(location.size_bytes).context("storage location size overflow")?,
                    location.state.as_str(),
                ),
            )
            .await?;
        Ok(())
    }

    async fn delete_storage_location(&self, kind: StorageContentKind, hash: &str) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "DELETE FROM storage_locations WHERE content_kind = ?1 AND content_hash = ?2",
                (kind.as_str(), hash),
            )
            .await?;
        Ok(())
    }

    async fn load_cached_chunk_record(&self, hash: &str) -> Result<Option<CachedChunkRecord>> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT record_json
                 FROM cached_chunks
                 WHERE hash = ?1",
                (hash,),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let payload = row_blob(&row, 0, "cached_chunks.record_json")?;
        let record = self.decode_json::<CachedChunkRecord>(payload, "cached chunk record")?;
        Ok(Some(record))
    }

    async fn persist_cached_chunk_record(&self, record: &CachedChunkRecord) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        let payload = serde_json::to_vec_pretty(record)?;
        self.connection
            .execute(
                "INSERT INTO cached_chunks (hash, record_json)
                 VALUES (?1, ?2)
                 ON CONFLICT(hash) DO UPDATE SET record_json = excluded.record_json",
                (record.hash.as_str(), payload),
            )
            .await?;
        Ok(())
    }

    async fn delete_cached_chunk_record(&self, hash: &str) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute("DELETE FROM cached_chunks WHERE hash = ?1", (hash,))
            .await?;
        Ok(())
    }

    async fn list_cached_chunk_records(&self) -> Result<Vec<CachedChunkRecord>> {
        let connection = self.open_scan_connection("cached chunk records").await?;
        let mut rows = connection
            .query(
                "SELECT record_json
                 FROM cached_chunks
                 ORDER BY hash ASC",
                (),
            )
            .await?;
        let mut records = Vec::new();
        while let Some(row) = rows.next().await? {
            let payload = row_blob(&row, 0, "cached_chunks.record_json")?;
            records.push(self.decode_json::<CachedChunkRecord>(payload, "cached chunk record")?);
        }
        Ok(records)
    }

    async fn mark_manifest_locally_owned(
        &self,
        manifest_hash: &str,
        owned_at_unix: u64,
    ) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "INSERT INTO locally_owned_manifests (manifest_hash, owned_at_unix)
                 VALUES (?1, ?2)
                 ON CONFLICT(manifest_hash) DO UPDATE SET owned_at_unix = excluded.owned_at_unix",
                (
                    manifest_hash,
                    i64::try_from(owned_at_unix).context("owned manifest timestamp overflow")?,
                ),
            )
            .await?;
        Ok(())
    }

    async fn delete_locally_owned_manifest(&self, manifest_hash: &str) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "DELETE FROM locally_owned_manifests WHERE manifest_hash = ?1",
                (manifest_hash,),
            )
            .await?;
        Ok(())
    }

    async fn list_locally_owned_manifests(&self) -> Result<Vec<String>> {
        let connection = self.open_scan_connection("locally owned manifests").await?;
        let mut rows = connection
            .query(
                "SELECT manifest_hash
                 FROM locally_owned_manifests
                 ORDER BY manifest_hash ASC",
                (),
            )
            .await?;
        let mut manifests = Vec::new();
        while let Some(row) = rows.next().await? {
            manifests.push(row_string(
                &row,
                0,
                "locally_owned_manifests.manifest_hash",
            )?);
        }
        Ok(manifests)
    }

    async fn filter_locally_owned_manifests(
        &self,
        manifest_hashes: &[String],
    ) -> Result<std::collections::HashSet<String>> {
        const TURSO_LOCALLY_OWNED_QUERY_BATCH_SIZE: usize = 500;

        if manifest_hashes.is_empty() {
            return Ok(std::collections::HashSet::new());
        }
        let connection = self
            .open_scan_connection("locally owned manifest filter")
            .await?;
        let mut owned = std::collections::HashSet::with_capacity(manifest_hashes.len());
        for chunk in manifest_hashes.chunks(TURSO_LOCALLY_OWNED_QUERY_BATCH_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let mut rows = connection
                .query(
                    format!(
                        "SELECT manifest_hash
                         FROM locally_owned_manifests
                         WHERE manifest_hash IN ({placeholders})"
                    ),
                    params_from_iter(chunk.iter().cloned()),
                )
                .await?;

            while let Some(row) = rows.next().await? {
                owned.insert(row_string(
                    &row,
                    0,
                    "locally_owned_manifests.manifest_hash",
                )?);
            }
        }

        Ok(owned)
    }

    async fn load_current_storage_stats(&self) -> Result<Option<StorageStatsSample>> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT sample_json
                 FROM storage_stats_current
                 WHERE singleton = 1",
                (),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let payload = row_blob(&row, 0, "storage_stats_current.sample_json")?;
        let sample = self.decode_json::<StorageStatsSample>(payload, "current storage stats")?;
        Ok(Some(sample))
    }

    async fn list_storage_stats_history(
        &self,
        limit: Option<usize>,
        collected_since_unix: Option<u64>,
    ) -> Result<Vec<StorageStatsSample>> {
        let connection = self.open_scan_connection("storage stats history").await?;
        let mut rows = match (collected_since_unix, limit) {
            (Some(collected_since_unix), Some(limit)) => {
                connection
                    .query(
                        "SELECT sample_json
                         FROM storage_stats_history
                         WHERE collected_at_unix >= ?1
                         ORDER BY collected_at_unix DESC, rowid DESC
                         LIMIT ?2",
                        (
                            i64::try_from(collected_since_unix)
                                .context("storage stats since timestamp overflow")?,
                            i64::try_from(limit).context("storage stats history limit overflow")?,
                        ),
                    )
                    .await?
            }
            (Some(collected_since_unix), None) => {
                connection
                    .query(
                        "SELECT sample_json
                         FROM storage_stats_history
                         WHERE collected_at_unix >= ?1
                         ORDER BY collected_at_unix DESC, rowid DESC",
                        (i64::try_from(collected_since_unix)
                            .context("storage stats since timestamp overflow")?,),
                    )
                    .await?
            }
            (None, Some(limit)) => {
                connection
                    .query(
                        "SELECT sample_json
                         FROM storage_stats_history
                         ORDER BY collected_at_unix DESC, rowid DESC
                         LIMIT ?1",
                        (i64::try_from(limit).context("storage stats history limit overflow")?,),
                    )
                    .await?
            }
            (None, None) => {
                connection
                    .query(
                        "SELECT sample_json
                         FROM storage_stats_history
                         ORDER BY collected_at_unix DESC, rowid DESC",
                        (),
                    )
                    .await?
            }
        };
        let mut samples = Vec::new();
        while let Some(row) = rows.next().await? {
            let payload = row_blob(&row, 0, "storage_stats_history.sample_json")?;
            samples.push(
                self.decode_json::<StorageStatsSample>(payload, "storage stats history sample")?,
            );
        }
        Ok(samples)
    }

    async fn load_metadata_db_logical_breakdown(
        &self,
        progress: Option<MetadataDbLogicalProgressCallback>,
    ) -> Result<Vec<MetadataDbTableLogicalBreakdown>> {
        // This report scans every metadata table. Keep it off the latency-sensitive primary
        // connection, just as the SQLite backend opens a dedicated analysis connection.
        let connection = self.open_scan_connection("logical distribution").await?;
        let specs = metadata_db_logical_table_specs();
        let mut tables = Vec::with_capacity(specs.len());
        for (index, spec) in specs.iter().enumerate() {
            if let Some(progress) = progress.as_ref() {
                progress(MetadataDbLogicalProgress {
                    total_tables: specs.len(),
                    completed_tables: index,
                    current_table: Some(spec.table.to_string()),
                });
            }
            let mut rows = connection
                .query(&metadata_db_logical_summary_query(*spec), ())
                .await
                .with_context(|| {
                    format!(
                        "failed to load metadata db logical distribution for {} from {}",
                        spec.table,
                        self.metadata_path.display()
                    )
                })?;
            let Some(row) = rows.next().await? else {
                bail!(
                    "missing metadata db logical distribution row for {}",
                    spec.table
                );
            };
            let row_count = row_u64(&row, 0, "metadata_db_distribution.row_count")?;
            let tracked_value_bytes =
                row_u64(&row, 1, "metadata_db_distribution.tracked_value_bytes")?;
            tables.push(MetadataDbTableLogicalBreakdown {
                table: spec.table.to_string(),
                row_count,
                tracked_value_bytes,
                average_tracked_value_bytes: tracked_value_bytes.checked_div(row_count),
                tracked_columns: spec
                    .tracked_columns
                    .iter()
                    .map(|column| (*column).to_string())
                    .collect(),
            });
        }

        if let Some(progress) = progress.as_ref() {
            progress(MetadataDbLogicalProgress {
                total_tables: specs.len(),
                completed_tables: specs.len(),
                current_table: None,
            });
        }

        Ok(tables)
    }

    async fn persist_storage_stats_sample(&self, sample: &StorageStatsSample) -> Result<()> {
        let payload = serde_json::to_vec_pretty(sample)?;
        let _connection_guard = self.connection_lock.lock().await;
        self.connection.execute_batch("BEGIN IMMEDIATE").await?;
        let result: Result<()> = async {
            self.connection
                .execute(
                    "INSERT INTO storage_stats_current (singleton, sample_json)
                     VALUES (1, ?1)
                     ON CONFLICT(singleton) DO UPDATE SET sample_json = excluded.sample_json",
                    (payload.clone(),),
                )
                .await?;
            self.connection
                .execute(
                    "INSERT INTO storage_stats_history (collected_at_unix, sample_json)
                     VALUES (?1, ?2)",
                    (
                        i64::try_from(sample.collected_at_unix)
                            .context("storage stats collected timestamp overflow")?,
                        payload,
                    ),
                )
                .await?;
            self.connection.execute_batch("COMMIT").await?;
            Ok(())
        }
        .await;
        if result.is_err() {
            self.rollback().await;
        }
        result
    }

    async fn prune_storage_stats_history_before(&self, collected_before_unix: u64) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "DELETE FROM storage_stats_history
                 WHERE collected_at_unix < ?1",
                (i64::try_from(collected_before_unix)
                    .context("storage stats prune timestamp overflow")?,),
            )
            .await?;
        Ok(())
    }

    async fn has_version_index(&self, object_id: &str) -> Result<bool> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT 1 FROM version_indexes WHERE object_id = ?1",
                (object_id,),
            )
            .await?;
        Ok(rows.next().await?.is_some())
    }

    async fn delete_version_index_by_object_id(&self, object_id: &str) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "DELETE FROM version_indexes WHERE object_id = ?1",
                (object_id,),
            )
            .await?;
        self.connection
            .execute(
                "DELETE FROM version_index_heads WHERE object_id = ?1",
                (object_id,),
            )
            .await?;
        Ok(())
    }

    async fn list_media_cache_fingerprints(&self) -> Result<Vec<String>> {
        let connection = self
            .open_scan_connection("media cache fingerprints")
            .await?;
        let mut rows = connection
            .query(
                "SELECT content_fingerprint
                 FROM media_cache
                 ORDER BY content_fingerprint",
                (),
            )
            .await?;

        let mut fingerprints = Vec::new();
        while let Some(row) = rows.next().await? {
            fingerprints.push(row_string(&row, 0, "media_cache.content_fingerprint")?);
        }
        Ok(fingerprints)
    }

    async fn has_reconcile_marker(
        &self,
        source_node_id: &str,
        key: &str,
        source_version_id: &str,
    ) -> Result<bool> {
        let _connection_guard = self.connection_lock.lock().await;
        let mut rows = self
            .connection
            .query(
                "SELECT 1
                 FROM reconcile_markers
                 WHERE source_node_id = ?1 AND key = ?2 AND source_version_id = ?3",
                (source_node_id, key, source_version_id),
            )
            .await?;
        Ok(rows.next().await?.is_some())
    }

    async fn mark_reconciled(&self, marker: &ReconcileMarker) -> Result<()> {
        let _connection_guard = self.connection_lock.lock().await;
        self.connection
            .execute(
                "INSERT INTO reconcile_markers (
                     source_node_id,
                     key,
                     source_version_id,
                     local_version_id,
                     imported_at_unix
                 ) VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(source_node_id, key, source_version_id) DO UPDATE
                 SET local_version_id = excluded.local_version_id,
                     imported_at_unix = excluded.imported_at_unix",
                (
                    marker.source_node_id.as_str(),
                    marker.key.as_str(),
                    marker.source_version_id.as_str(),
                    marker.local_version_id.as_deref(),
                    i64::try_from(marker.imported_at_unix)
                        .context("reconcile marker timestamp overflow")?,
                ),
            )
            .await?;
        Ok(())
    }
}

/// Adds a column to an existing table, tolerating databases that already have it.
///
/// Turso has no `ADD COLUMN IF NOT EXISTS`, so the duplicate-column error is the
/// only reliable signal that the migration already ran on this database.
pub(super) async fn add_column_if_missing(
    connection: &turso::Connection,
    table: &str,
    column: &str,
    definition: &str,
) -> Result<()> {
    let statement = format!("ALTER TABLE {table} ADD COLUMN {column} {definition}");
    if let Err(err) = connection.execute(&statement, ()).await {
        let duplicate_column = err
            .to_string()
            .contains(&format!("duplicate column name: {column}"));
        if !duplicate_column {
            return Err(err).with_context(|| format!("failed to migrate turso {table}.{column}"));
        }
    }
    Ok(())
}

async fn backfill_content_repair_task_schedule(connection: &turso::Connection) -> Result<()> {
    let mut rows = connection
        .query(
            "SELECT manifest_hash, CAST(task_json AS BLOB) FROM content_repair_tasks
             WHERE source_fingerprint = ?1",
            (CONTENT_REPAIR_TASK_LEGACY_FINGERPRINT,),
        )
        .await?;
    let mut tasks = Vec::new();
    let mut invalid_hashes = Vec::new();
    while let Some(row) = rows.next().await? {
        let manifest_hash = row_string(&row, 0, "content_repair_tasks.manifest_hash")?;
        let task_json = match row_blob(&row, 1, "content_repair_tasks.task_json") {
            Ok(task_json) => task_json,
            Err(error) => {
                warn!(manifest_hash, error = %error, "discarding unreadable content repair task");
                invalid_hashes.push(manifest_hash);
                continue;
            }
        };
        if let Some(task) = decode_content_repair_task(&manifest_hash, &task_json) {
            tasks.push((manifest_hash, task));
        } else {
            invalid_hashes.push(manifest_hash);
        }
    }
    drop(rows);
    for manifest_hash in invalid_hashes {
        connection
            .execute(
                "DELETE FROM content_repair_tasks WHERE manifest_hash = ?1",
                (manifest_hash,),
            )
            .await?;
    }
    for (manifest_hash, task) in tasks {
        connection
            .execute(
                "UPDATE content_repair_tasks
                 SET next_attempt_unix = ?1, last_attempt_unix = ?2, source_fingerprint = ?3
                 WHERE manifest_hash = ?4",
                (
                    i64::try_from(task.next_attempt_unix)
                        .context("repair task backfill timestamp overflow")?,
                    i64::try_from(task.last_attempt_unix)
                        .context("repair task backfill timestamp overflow")?,
                    task.source_fingerprint.as_str(),
                    manifest_hash.as_str(),
                ),
            )
            .await?;
    }
    Ok(())
}

pub(super) async fn upsert_version_index_head_projection(
    connection: &turso::Connection,
    projection: &VersionIndexHeadProjection,
) -> Result<()> {
    connection
        .execute(
            "INSERT INTO version_index_heads (
                 object_id,
                 head_version_id,
                 head_manifest_hash,
                 logical_path,
                 removed_at_unix,
                 restore_source_path,
                 restore_source_object_id,
                 restore_version_id,
                 moved_source_object_id
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(object_id) DO UPDATE SET
                 head_version_id = excluded.head_version_id,
                 head_manifest_hash = excluded.head_manifest_hash,
                 logical_path = excluded.logical_path,
                 removed_at_unix = excluded.removed_at_unix,
                 restore_source_path = excluded.restore_source_path,
                 restore_source_object_id = excluded.restore_source_object_id,
                 restore_version_id = excluded.restore_version_id,
                 moved_source_object_id = excluded.moved_source_object_id",
            (
                projection.object_id.as_str(),
                projection.head_version_id.as_deref(),
                projection.head_manifest_hash.as_deref(),
                projection.logical_path.as_deref(),
                projection
                    .removed_at_unix
                    .map(i64::try_from)
                    .transpose()
                    .context("history head removal timestamp overflow")?,
                projection.restore_source_path.as_deref(),
                projection.restore_source_object_id.as_deref(),
                projection.restore_version_id.as_deref(),
                projection.moved_source_object_id.as_deref(),
            ),
        )
        .await?;
    Ok(())
}

async fn insert_version_index_head_projection_if_missing(
    connection: &turso::Connection,
    projection: &VersionIndexHeadProjection,
) -> Result<()> {
    // A normal write is authoritative. This migration-only insert deliberately
    // cannot resurrect an index that was deleted while a backfill page was
    // being decoded, nor can it overwrite a concurrent write.
    connection
        .execute(
            "INSERT INTO version_index_heads (
                 object_id,
                 head_version_id,
                 head_manifest_hash,
                 logical_path,
                 removed_at_unix,
                 restore_source_path,
                 restore_source_object_id,
                 restore_version_id,
                 moved_source_object_id
             )
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9
             WHERE EXISTS (
                 SELECT 1 FROM version_indexes WHERE object_id = ?1
             )
             ON CONFLICT(object_id) DO NOTHING",
            (
                projection.object_id.as_str(),
                projection.head_version_id.as_deref(),
                projection.head_manifest_hash.as_deref(),
                projection.logical_path.as_deref(),
                projection
                    .removed_at_unix
                    .map(i64::try_from)
                    .transpose()
                    .context("history head removal timestamp overflow")?,
                projection.restore_source_path.as_deref(),
                projection.restore_source_object_id.as_deref(),
                projection.restore_version_id.as_deref(),
                projection.moved_source_object_id.as_deref(),
            ),
        )
        .await?;
    Ok(())
}

async fn init_metadata_db(connection: &turso::Connection) -> Result<()> {
    connection
        .execute_batch(
            "
            CREATE TABLE IF NOT EXISTS metadata_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS current_objects (
                key TEXT PRIMARY KEY,
                manifest_hash TEXT NOT NULL,
                object_id TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS version_indexes (
                object_id TEXT PRIMARY KEY,
                index_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS version_index_heads (
                object_id TEXT PRIMARY KEY,
                head_version_id TEXT,
                head_manifest_hash TEXT,
                logical_path TEXT,
                removed_at_unix INTEGER,
                restore_source_path TEXT,
                restore_source_object_id TEXT,
                restore_version_id TEXT,
                moved_source_object_id TEXT
            );

            CREATE TABLE IF NOT EXISTS snapshots (
                snapshot_id TEXT PRIMARY KEY,
                created_at_unix INTEGER NOT NULL,
                object_count INTEGER NOT NULL,
                snapshot_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS snapshot_batch_state (
                singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                state_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS storage_stats_current (
                singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                sample_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS storage_stats_state (
                singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                state_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS storage_stats_history (
                collected_at_unix INTEGER NOT NULL,
                sample_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS storage_locations (
                content_kind TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                path_id TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                state TEXT NOT NULL,
                PRIMARY KEY (content_kind, content_hash)
            );

            CREATE TABLE IF NOT EXISTS repair_attempts (
                subject TEXT PRIMARY KEY,
                attempts INTEGER NOT NULL,
                last_failure_unix INTEGER NOT NULL,
                key_version INTEGER NOT NULL DEFAULT 2
            );

            CREATE TABLE IF NOT EXISTS content_repair_tasks (
                manifest_hash TEXT PRIMARY KEY,
                next_attempt_unix INTEGER NOT NULL DEFAULT 0,
                last_attempt_unix INTEGER NOT NULL DEFAULT 0,
                source_fingerprint TEXT NOT NULL DEFAULT '__legacy__',
                task_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS repair_run_history (
                run_id TEXT PRIMARY KEY,
                finished_at_unix INTEGER NOT NULL,
                record_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS manual_repair_action_run_history (
                run_id TEXT PRIMARY KEY,
                finished_at_unix INTEGER NOT NULL,
                record_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS operation_runs (
                run_id TEXT PRIMARY KEY,
                operation_id TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at_unix INTEGER NOT NULL,
                finished_at_unix INTEGER,
                record_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS operation_result_chunks (
                run_id TEXT NOT NULL,
                chunk_id TEXT NOT NULL,
                result_type TEXT NOT NULL,
                created_at_unix INTEGER NOT NULL,
                payload_json BLOB NOT NULL,
                PRIMARY KEY(run_id, chunk_id)
            );

            CREATE TABLE IF NOT EXISTS data_scrub_run_history (
                run_id TEXT PRIMARY KEY,
                finished_at_unix INTEGER NOT NULL,
                record_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cluster_membership_records (
                record_id TEXT PRIMARY KEY,
                record_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cluster_nodes (
                node_id TEXT PRIMARY KEY,
                descriptor_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cluster_replicas (
                subject TEXT NOT NULL,
                node_id TEXT NOT NULL,
                PRIMARY KEY(subject, node_id)
            );
            CREATE TABLE IF NOT EXISTS cluster_available (
                subject TEXT NOT NULL,
                node_id TEXT NOT NULL,
                PRIMARY KEY(subject, node_id)
            );

            CREATE TABLE IF NOT EXISTS client_credential_state (
                singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                state_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS s3_buckets (
                bucket_name TEXT PRIMARY KEY,
                root_prefix TEXT NOT NULL,
                versioning_status TEXT NOT NULL,
                read_only INTEGER NOT NULL,
                created_at_unix INTEGER NOT NULL,
                updated_at_unix INTEGER NOT NULL,
                created_by TEXT,
                deleted_at_unix INTEGER
            );

            CREATE TABLE IF NOT EXISTS s3_access_keys (
                access_key_id TEXT PRIMARY KEY,
                secret_material TEXT NOT NULL,
                description TEXT,
                bucket_scope_json BLOB NOT NULL,
                prefix_scope_json BLOB NOT NULL,
                allow_list INTEGER NOT NULL,
                allow_read INTEGER NOT NULL,
                allow_write INTEGER NOT NULL,
                allow_delete INTEGER NOT NULL,
                allow_manage INTEGER NOT NULL DEFAULT 0,
                created_at_unix INTEGER NOT NULL,
                updated_at_unix INTEGER NOT NULL,
                last_used_at_unix INTEGER,
                revoked_at_unix INTEGER
            );

            CREATE TABLE IF NOT EXISTS object_version_metadata (
                version_id TEXT PRIMARY KEY,
                content_type TEXT,
                content_encoding TEXT,
                content_language TEXT,
                cache_control TEXT,
                content_disposition TEXT,
                user_metadata_json BLOB NOT NULL,
                checksum_sha256 TEXT,
                checksum_crc32c TEXT,
                updated_at_unix INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS s3_object_versions (
                bucket_name TEXT NOT NULL,
                berrykeep_key TEXT NOT NULL,
                version_id TEXT NOT NULL,
                etag TEXT NOT NULL,
                multipart_part_count INTEGER,
                created_at_unix INTEGER NOT NULL,
                PRIMARY KEY(bucket_name, version_id)
            );

            CREATE TABLE IF NOT EXISTS admin_audit_events (
                event_id TEXT PRIMARY KEY,
                created_at_unix INTEGER NOT NULL,
                event_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS data_change_events (
                event_id TEXT PRIMARY KEY,
                created_at_unix INTEGER NOT NULL,
                action TEXT NOT NULL,
                path TEXT NOT NULL,
                from_path TEXT,
                to_path TEXT,
                actor_kind TEXT NOT NULL,
                actor_id TEXT,
                actor_label TEXT,
                actor_credential_fingerprint TEXT,
                event_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS media_cache (
                content_fingerprint TEXT PRIMARY KEY,
                metadata_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cached_chunks (
                hash TEXT PRIMARY KEY,
                record_json BLOB NOT NULL
            );

            CREATE TABLE IF NOT EXISTS manifest_summaries (
                manifest_hash TEXT PRIMARY KEY,
                total_size_bytes INTEGER NOT NULL,
                content_fingerprint TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS locally_owned_manifests (
                manifest_hash TEXT PRIMARY KEY,
                owned_at_unix INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS reconcile_markers (
                source_node_id TEXT NOT NULL,
                key TEXT NOT NULL,
                source_version_id TEXT NOT NULL,
                local_version_id TEXT,
                imported_at_unix INTEGER NOT NULL,
                PRIMARY KEY(source_node_id, key, source_version_id)
            );

            CREATE INDEX IF NOT EXISTS idx_snapshots_created
                ON snapshots(created_at_unix DESC, snapshot_id DESC);
            CREATE INDEX IF NOT EXISTS idx_storage_stats_history_collected
                ON storage_stats_history(collected_at_unix DESC);
            CREATE INDEX IF NOT EXISTS idx_version_index_heads_history_path
                ON version_index_heads(
                    head_manifest_hash,
                    logical_path,
                    removed_at_unix DESC,
                    restore_version_id DESC,
                    object_id DESC
                );
            CREATE INDEX IF NOT EXISTS idx_repair_run_history_finished
                ON repair_run_history(finished_at_unix DESC, run_id DESC);
            CREATE INDEX IF NOT EXISTS idx_manual_repair_action_run_history_finished
                ON manual_repair_action_run_history(finished_at_unix DESC, run_id DESC);

            CREATE INDEX IF NOT EXISTS idx_operation_runs_operation_created
                ON operation_runs(operation_id, created_at_unix DESC, run_id DESC);

            CREATE INDEX IF NOT EXISTS idx_operation_runs_status
                ON operation_runs(status, created_at_unix DESC, run_id DESC);

            CREATE INDEX IF NOT EXISTS idx_operation_result_chunks_run_created
                ON operation_result_chunks(run_id, created_at_unix ASC, chunk_id ASC);
            CREATE INDEX IF NOT EXISTS idx_data_scrub_run_history_finished
                ON data_scrub_run_history(finished_at_unix DESC, run_id DESC);
            CREATE INDEX IF NOT EXISTS idx_admin_audit_created
                ON admin_audit_events(created_at_unix DESC, event_id DESC);
            CREATE INDEX IF NOT EXISTS idx_data_change_events_created
                ON data_change_events(created_at_unix DESC, event_id DESC);
            CREATE INDEX IF NOT EXISTS idx_data_change_events_action
                ON data_change_events(action, created_at_unix DESC, event_id DESC);
            CREATE INDEX IF NOT EXISTS idx_data_change_events_path
                ON data_change_events(path);
            CREATE INDEX IF NOT EXISTS idx_data_change_events_actor_id
                ON data_change_events(actor_id);
            CREATE INDEX IF NOT EXISTS idx_cluster_replicas_subject
                ON cluster_replicas(subject);
            CREATE INDEX IF NOT EXISTS idx_cluster_available_subject
                ON cluster_available(subject);
            CREATE INDEX IF NOT EXISTS idx_s3_object_versions_key
                ON s3_object_versions(bucket_name, berrykeep_key, created_at_unix DESC, version_id DESC);
            ",
        )
        .await?;
    add_column_if_missing(
        connection,
        "current_objects",
        "object_id",
        "TEXT NOT NULL DEFAULT ''",
    )
    .await?;
    connection
        .execute(
            "CREATE INDEX IF NOT EXISTS idx_current_objects_object_id
             ON current_objects(object_id)",
            (),
        )
        .await?;
    add_column_if_missing(
        connection,
        "s3_access_keys",
        "allow_manage",
        "INTEGER NOT NULL DEFAULT 0",
    )
    .await?;
    add_column_if_missing(connection, "operation_runs", "finished_at_unix", "INTEGER").await?;
    connection
        .execute(
            "UPDATE operation_runs
             SET finished_at_unix = created_at_unix
             WHERE finished_at_unix IS NULL
               AND status NOT IN ('queued', 'running')",
            (),
        )
        .await?;
    connection
        .execute(
            "CREATE INDEX IF NOT EXISTS idx_operation_runs_status_finished
             ON operation_runs(status, finished_at_unix DESC, run_id DESC)",
            (),
        )
        .await?;
    add_column_if_missing(
        connection,
        "repair_attempts",
        "key_version",
        "INTEGER NOT NULL DEFAULT 1",
    )
    .await?;
    add_column_if_missing(
        connection,
        "content_repair_tasks",
        "next_attempt_unix",
        "INTEGER NOT NULL DEFAULT 0",
    )
    .await?;
    add_column_if_missing(
        connection,
        "content_repair_tasks",
        "last_attempt_unix",
        "INTEGER NOT NULL DEFAULT 0",
    )
    .await?;
    add_column_if_missing(
        connection,
        "content_repair_tasks",
        "source_fingerprint",
        "TEXT NOT NULL DEFAULT '__legacy__'",
    )
    .await?;
    backfill_content_repair_task_schedule(connection).await?;
    connection
        .execute(
            "CREATE INDEX IF NOT EXISTS idx_content_repair_tasks_due_v2
             ON content_repair_tasks(next_attempt_unix, manifest_hash)",
            (),
        )
        .await?;
    connection
        .execute(
            "CREATE INDEX IF NOT EXISTS idx_content_repair_tasks_last_attempt
             ON content_repair_tasks(last_attempt_unix, manifest_hash)",
            (),
        )
        .await?;
    gallery::init_gallery_projection(connection).await?;

    let mut rows = connection
        .query(
            "SELECT value FROM metadata_meta WHERE key = ?1",
            ("schema_version",),
        )
        .await
        .context("failed to read Turso metadata schema version")?;
    let stored_version = match rows.next().await? {
        Some(row) => Some(row_string(&row, 0, "metadata_meta.schema_version")?),
        None => None,
    };
    drop(rows);

    let schema_version = match stored_version {
        Some(raw) => raw
            .parse::<i64>()
            .with_context(|| format!("invalid Turso metadata schema version: {raw}"))?,
        None => METADATA_SCHEMA_VERSION_CURRENT,
    };
    if !(1..=METADATA_SCHEMA_VERSION_CURRENT).contains(&schema_version) {
        bail!(
            "unsupported Turso metadata schema version: {} (current={})",
            schema_version,
            METADATA_SCHEMA_VERSION_CURRENT
        );
    }

    connection
        .execute(
            "INSERT INTO metadata_meta(key, value) VALUES(?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (
                "schema_version",
                METADATA_SCHEMA_VERSION_CURRENT.to_string(),
            ),
        )
        .await
        .context("failed to persist Turso metadata schema version")?;
    Ok(())
}

fn row_string(row: &turso::Row, idx: usize, label: &str) -> Result<String> {
    match row.get_value(idx)? {
        turso::Value::Text(value) => Ok(value),
        turso::Value::Blob(value) => {
            String::from_utf8(value).with_context(|| format!("invalid utf-8 in {label}"))
        }
        other => bail!("expected text value for {label}, got {other:?}"),
    }
}

fn row_blob(row: &turso::Row, idx: usize, label: &str) -> Result<Vec<u8>> {
    match row.get_value(idx)? {
        turso::Value::Blob(value) => Ok(value),
        turso::Value::Text(value) => Ok(value.into_bytes()),
        other => bail!("expected blob value for {label}, got {other:?}"),
    }
}

fn row_u64(row: &turso::Row, idx: usize, label: &str) -> Result<u64> {
    match row.get_value(idx)? {
        turso::Value::Integer(value) => {
            u64::try_from(value).with_context(|| format!("negative integer for {label}: {value}"))
        }
        other => bail!("expected integer value for {label}, got {other:?}"),
    }
}

fn row_usize(row: &turso::Row, idx: usize, label: &str) -> Result<usize> {
    let value = row_u64(row, idx, label)?;
    usize::try_from(value).with_context(|| format!("integer overflow for {label}: {value}"))
}

fn row_bool(row: &turso::Row, idx: usize, label: &str) -> Result<bool> {
    match row.get_value(idx)? {
        turso::Value::Integer(value) => Ok(value != 0),
        other => bail!("expected integer value for {label}, got {other:?}"),
    }
}

fn row_opt_string(row: &turso::Row, idx: usize, label: &str) -> Result<Option<String>> {
    match row.get_value(idx)? {
        turso::Value::Null => Ok(None),
        turso::Value::Text(value) => Ok(Some(value)),
        turso::Value::Blob(value) => Ok(Some(
            String::from_utf8(value).with_context(|| format!("invalid utf-8 in {label}"))?,
        )),
        other => bail!("expected optional text value for {label}, got {other:?}"),
    }
}

fn row_opt_u64(row: &turso::Row, idx: usize, label: &str) -> Result<Option<u64>> {
    match row.get_value(idx)? {
        turso::Value::Null => Ok(None),
        turso::Value::Integer(value) => {
            Ok(Some(u64::try_from(value).with_context(|| {
                format!("negative integer for {label}: {value}")
            })?))
        }
        other => bail!("expected optional integer value for {label}, got {other:?}"),
    }
}

fn row_opt_u32(row: &turso::Row, idx: usize, label: &str) -> Result<Option<u32>> {
    row_opt_u64(row, idx, label)?
        .map(|value| {
            u32::try_from(value).with_context(|| format!("integer overflow for {label}: {value}"))
        })
        .transpose()
}

#[cfg(test)]
fn turso_test_db_path(name: &str) -> PathBuf {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock should be after epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "berrykeep-{name}-{}-{stamp}.turso.db",
        std::process::id()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn open_test_database(name: &str) -> (PathBuf, turso::Database, turso::Connection) {
        let metadata_db_path = turso_test_db_path(name);
        let database = turso::Builder::new_local(&metadata_db_path.to_string_lossy())
            .build()
            .await
            .expect("Turso test database should open");
        let connection = database
            .connect()
            .expect("Turso test database should connect");
        (metadata_db_path, database, connection)
    }

    async fn stored_schema_version(connection: &turso::Connection) -> String {
        let mut rows = connection
            .query(
                "SELECT value FROM metadata_meta WHERE key = ?1",
                ("schema_version",),
            )
            .await
            .expect("schema version should query");
        let row = rows
            .next()
            .await
            .expect("schema version row should load")
            .expect("schema version should exist");
        row_string(&row, 0, "metadata_meta.schema_version").expect("schema version should be text")
    }

    #[tokio::test]
    async fn init_metadata_db_persists_schema_version() {
        let (metadata_db_path, database, connection) =
            open_test_database("turso-schema-version").await;

        init_metadata_db(&connection)
            .await
            .expect("metadata schema should initialize");

        assert_eq!(
            stored_schema_version(&connection).await,
            METADATA_SCHEMA_VERSION_CURRENT.to_string()
        );

        drop(connection);
        drop(database);
        let _ = std::fs::remove_file(metadata_db_path);
    }

    #[tokio::test]
    async fn init_metadata_db_accepts_missing_legacy_schema_version() {
        let (metadata_db_path, database, connection) =
            open_test_database("turso-legacy-schema-version").await;
        init_metadata_db(&connection)
            .await
            .expect("metadata schema should initialize");
        connection
            .execute(
                "DELETE FROM metadata_meta WHERE key = ?1",
                ("schema_version",),
            )
            .await
            .expect("schema version row should delete");

        init_metadata_db(&connection)
            .await
            .expect("legacy metadata schema should be accepted");

        assert_eq!(
            stored_schema_version(&connection).await,
            METADATA_SCHEMA_VERSION_CURRENT.to_string()
        );

        drop(connection);
        drop(database);
        let _ = std::fs::remove_file(metadata_db_path);
    }

    #[tokio::test]
    async fn init_metadata_db_discards_unreadable_legacy_content_repair_tasks() {
        let (metadata_db_path, database, connection) =
            open_test_database("turso-unreadable-legacy-content-repair-task").await;
        init_metadata_db(&connection)
            .await
            .expect("metadata schema should initialize");
        connection
            .execute(
                "INSERT INTO content_repair_tasks (
                     manifest_hash, next_attempt_unix, source_fingerprint, task_json
                 ) VALUES (?1, ?2, ?3, ?4)",
                (
                    "broken-repair-task",
                    0,
                    CONTENT_REPAIR_TASK_LEGACY_FINGERPRINT,
                    b"{not valid json".to_vec(),
                ),
            )
            .await
            .expect("broken legacy task should insert");

        init_metadata_db(&connection)
            .await
            .expect("a broken legacy task must not block startup");

        let mut rows = connection
            .query("SELECT COUNT(*) FROM content_repair_tasks", ())
            .await
            .expect("repair task count should query");
        let row = rows
            .next()
            .await
            .expect("repair task count should load")
            .expect("repair task count should exist");
        assert_eq!(
            row_u64(&row, 0, "content_repair_tasks.count").expect("count should be an integer"),
            0,
            "the regenerable corrupt task must be discarded"
        );

        drop(connection);
        drop(database);
        let _ = std::fs::remove_file(metadata_db_path);
    }

    #[tokio::test]
    async fn unreadable_content_repair_tasks_do_not_block_queue_reads() {
        let metadata_db_path = turso_test_db_path("turso-unreadable-content-repair-task");
        let store = TursoMetadataStore::open(&metadata_db_path)
            .await
            .expect("turso metadata store should open");

        for manifest_hash in ["broken-selected-task", "broken-all-task"] {
            store
                .connection
                .execute(
                    "INSERT INTO content_repair_tasks (
                         manifest_hash, next_attempt_unix, source_fingerprint, task_json
                     ) VALUES (?1, ?2, ?3, ?4)",
                    (manifest_hash, 0, "current", b"{not valid json".to_vec()),
                )
                .await
                .expect("broken current task should insert");
        }

        assert!(
            store
                .load_content_repair_tasks_for_manifests(&["broken-selected-task".to_string()])
                .await
                .expect("a broken selected task must be skipped")
                .is_empty()
        );
        assert_eq!(
            store
                .content_repair_task_hashes()
                .await
                .expect("remaining queue hashes should load"),
            vec!["broken-all-task".to_string()],
            "the selected-task reader must discard only the row it decoded"
        );
        assert!(
            store
                .load_content_repair_tasks()
                .await
                .expect("a broken queue task must be skipped")
                .is_empty()
        );
        assert!(
            store
                .content_repair_task_hashes()
                .await
                .expect("corrupt queue rows should be removed")
                .is_empty()
        );

        drop(store);
        let _ = std::fs::remove_file(metadata_db_path);
    }

    #[tokio::test]
    async fn unbounded_reads_use_dedicated_connections() {
        let metadata_db_path = turso_test_db_path("turso-unbounded-read-connections");
        let store = TursoMetadataStore::open(&metadata_db_path)
            .await
            .expect("turso metadata store should open");
        let snapshot = SnapshotManifest {
            id: "scan-read-snapshot".to_string(),
            created_at_unix: 1,
            objects: HashMap::from([("snapshot/key".to_string(), "snapshot-manifest".to_string())]),
            object_ids: HashMap::from([(
                "snapshot/key".to_string(),
                "snapshot-object".to_string(),
            )]),
        };
        store
            .persist_snapshot_manifest(&snapshot)
            .await
            .expect("snapshot fixture should persist");
        let primary_connection_guard = store.connection_lock.lock().await;
        store
            .connection
            .execute_batch("BEGIN IMMEDIATE")
            .await
            .expect("primary write transaction should begin");
        store
            .connection
            .execute(
                "INSERT INTO metadata_meta(key, value) VALUES(?1, ?2)",
                ("scan-read-concurrency-test", "uncommitted"),
            )
            .await
            .expect("primary write transaction should remain active");

        let scan_result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let missing_keys = vec!["missing".to_string()];
            let current_state = store.load_current_state().await?;
            assert!(current_state.objects.is_empty());
            assert!(current_state.object_ids.is_empty());
            assert_eq!(store.count_current_objects().await?, 0);
            assert!(store.list_current_object_keys().await?.is_empty());
            assert!(store.list_keys_for_object_id("missing").await?.is_empty());
            assert!(
                store
                    .gallery_object_labels_by_key(&missing_keys)
                    .await?
                    .is_empty()
            );
            assert!(
                store
                    .gallery_object_gps_by_key(&missing_keys)
                    .await?
                    .is_empty()
            );
            assert!(store.load_content_repair_tasks().await?.is_empty());
            assert!(
                store
                    .load_content_repair_tasks_for_manifests(&missing_keys)
                    .await?
                    .is_empty()
            );
            assert!(store.content_repair_task_hashes().await?.is_empty());
            assert!(store.load_repair_attempts().await?.is_empty());
            assert!(store.list_repair_run_history(None, None).await?.is_empty());
            assert!(
                store
                    .list_manual_repair_action_run_history(None, None)
                    .await?
                    .is_empty()
            );
            assert!(store.list_operation_runs(None, None).await?.is_empty());
            assert!(
                store
                    .list_operation_result_chunks("missing", None, 0)
                    .await?
                    .is_empty()
            );
            assert!(
                store
                    .list_data_scrub_run_history(None, None)
                    .await?
                    .is_empty()
            );
            assert!(store.load_cluster_nodes().await?.is_empty());
            let cluster_replica_views = store.load_cluster_replica_views().await?;
            assert!(cluster_replica_views.replicas.is_empty());
            assert!(cluster_replica_views.available.is_empty());
            let s3_state = store.load_s3_control_plane_state().await?;
            assert!(s3_state.buckets.is_empty());
            assert!(s3_state.access_keys.is_empty());
            assert_eq!(store.list_snapshot_infos().await?.len(), 1);
            assert!(
                store
                    .list_data_change_events(&DataChangeEventQuery::default())
                    .await?
                    .is_empty()
            );
            assert!(
                store
                    .list_s3_object_versions_for_key("missing", "missing")
                    .await?
                    .is_empty()
            );
            assert!(
                store
                    .list_s3_object_versions("missing", None)
                    .await?
                    .is_empty()
            );
            assert!(
                store
                    .load_manifest_summaries(&missing_keys)
                    .await?
                    .is_empty()
            );
            assert!(
                store
                    .load_cached_media_metadata_many(&missing_keys)
                    .await?
                    .is_empty()
            );
            assert!(store.load_all_version_indexes().await?.is_empty());
            assert!(store.list_version_index_object_ids().await?.is_empty());
            assert_eq!(store.load_all_snapshots().await?.len(), 1);
            let snapshot_manifest = store
                .load_snapshot_manifest("scan-read-snapshot")
                .await?
                .expect("snapshot manifest should load through a scan connection");
            assert_eq!(snapshot_manifest.id, "scan-read-snapshot");
            assert_eq!(snapshot_manifest.objects.len(), 1);
            let snapshot_by_id = store
                .load_snapshot_by_id("scan-read-snapshot")
                .await?
                .expect("snapshot by ID should load through a scan connection");
            assert_eq!(snapshot_by_id.id, "scan-read-snapshot");
            assert_eq!(snapshot_by_id.object_ids.len(), 1);
            let history_listing = store.list_recoverable_history_listing("", 1, 1).await?;
            assert!(history_listing.entries.is_empty());
            assert!(!history_listing.truncated);
            assert!(store.list_media_cache_fingerprints().await?.is_empty());
            assert!(store.list_uncompressed_snapshot_ids().await?.is_empty());
            assert!(store.load_storage_locations().await?.is_empty());
            assert!(store.list_cached_chunk_records().await?.is_empty());
            assert!(store.list_locally_owned_manifests().await?.is_empty());
            assert!(
                store
                    .filter_locally_owned_manifests(&missing_keys)
                    .await?
                    .is_empty()
            );
            assert!(
                store
                    .list_storage_stats_history(None, None)
                    .await?
                    .is_empty()
            );
            assert!(
                !store
                    .load_metadata_db_logical_breakdown(None)
                    .await?
                    .is_empty()
            );
            Ok::<(), anyhow::Error>(())
        })
        .await;

        store
            .connection
            .execute_batch("ROLLBACK")
            .await
            .expect("primary write transaction should roll back");
        scan_result
            .expect("unbounded reads must not wait for the primary write transaction")
            .expect("unbounded reads should complete");

        drop(primary_connection_guard);
        drop(store);
        let _ = std::fs::remove_file(metadata_db_path);
    }

    #[tokio::test]
    async fn scan_read_connections_are_bounded() {
        let metadata_db_path = turso_test_db_path("turso-bounded-scan-read-connections");
        let store = TursoMetadataStore::open(&metadata_db_path)
            .await
            .expect("turso metadata store should open");

        let mut connections = Vec::new();
        for _ in 0..DEFAULT_TURSO_SCAN_READ_CONNECTION_COUNT {
            connections.push(
                store
                    .open_scan_connection("semaphore test")
                    .await
                    .expect("scan connection within the limit should open"),
            );
        }
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(100),
                store.open_scan_connection("blocked semaphore test"),
            )
            .await
            .is_err(),
            "a scan connection beyond the configured limit must wait for a permit"
        );

        drop(connections.pop());
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            store.open_scan_connection("released semaphore test"),
        )
        .await
        .expect("a released scan permit should unblock the next connection")
        .expect("scan connection should open after a permit is released");

        drop(connections);
        drop(store);
        let _ = std::fs::remove_file(metadata_db_path);
    }

    #[tokio::test]
    async fn unreadable_raw_content_repair_task_is_discarded_by_hash() {
        let metadata_db_path = turso_test_db_path("turso-unreadable-raw-content-repair-task");
        let store = TursoMetadataStore::open(&metadata_db_path)
            .await
            .expect("turso metadata store should open");
        let manifest_hash = "unreadable-raw-task";
        store
            .connection
            .execute(
                "INSERT INTO content_repair_tasks (
                     manifest_hash, next_attempt_unix, source_fingerprint, task_json
                 ) VALUES (?1, ?2, ?3, ?4)",
                (manifest_hash, 0, "current", b"{not valid json".to_vec()),
            )
            .await
            .expect("broken current task should insert");

        // A failed raw-value conversion has no bytes for the conditional
        // delete used after a JSON decoding failure. It must still clear the
        // regenerable task instead of leaving it permanently due.
        store
            .discard_invalid_content_repair_tasks(vec![(manifest_hash.to_string(), None)])
            .await
            .expect("raw-unreadable task should be discarded by manifest hash");
        assert!(
            store
                .content_repair_task_hashes()
                .await
                .expect("remaining queue hashes should load")
                .is_empty(),
            "a task with unreadable raw bytes must not remain queued forever"
        );

        drop(store);
        let _ = std::fs::remove_file(metadata_db_path);
    }

    #[tokio::test]
    async fn init_metadata_db_rejects_future_schema_version() {
        let (metadata_db_path, database, connection) =
            open_test_database("turso-future-schema-version").await;
        init_metadata_db(&connection)
            .await
            .expect("metadata schema should initialize");
        connection
            .execute(
                "UPDATE metadata_meta SET value = ?2 WHERE key = ?1",
                ("schema_version", "99"),
            )
            .await
            .expect("future schema version should write");

        let err = init_metadata_db(&connection)
            .await
            .expect_err("future metadata schema should fail");
        assert!(
            err.to_string()
                .contains("unsupported Turso metadata schema version: 99")
        );

        drop(connection);
        drop(database);
        let _ = std::fs::remove_file(metadata_db_path);
    }

    #[tokio::test]
    async fn terminal_operation_retention_removes_result_chunks_but_keeps_active_runs() {
        let metadata_db_path = turso_test_db_path("turso-operation-retention");
        let store = TursoMetadataStore::open(&metadata_db_path)
            .await
            .expect("Turso metadata store should open");
        let terminal = OperationRun {
            run_id: "terminal-run".to_string(),
            operation_id: "multimedia.geolocation.propose".to_string(),
            status: OperationRunStatus::Completed,
            priority: OperationPriority::Background,
            created_at_unix: 10,
            started_at_unix: Some(10),
            finished_at_unix: Some(11),
            progress: OperationProgress::default(),
            input: serde_json::json!({}),
            summary: None,
            error: None,
            termination_reason: None,
        };
        let active = OperationRun {
            run_id: "active-run".to_string(),
            status: OperationRunStatus::Running,
            finished_at_unix: None,
            ..terminal.clone()
        };
        store
            .persist_operation_run(&terminal)
            .await
            .expect("terminal operation should persist");
        store
            .persist_operation_run(&active)
            .await
            .expect("active operation should persist");
        store
            .persist_operation_result_chunk(&OperationResultChunk {
                run_id: terminal.run_id.clone(),
                chunk_id: "proposal-chunk".to_string(),
                result_type: "multimedia.geolocation.proposal_chunk".to_string(),
                created_at_unix: 11,
                payload: serde_json::json!({ "proposals": [] }),
            })
            .await
            .expect("terminal operation result should persist");
        store
            .persist_operation_result_chunk(&OperationResultChunk {
                run_id: terminal.run_id.clone(),
                chunk_id: "proposal-chunk-second".to_string(),
                result_type: "multimedia.geolocation.proposal_chunk".to_string(),
                created_at_unix: 12,
                payload: serde_json::json!({ "proposals": [] }),
            })
            .await
            .expect("second terminal operation result should persist");
        let result_page = store
            .list_operation_result_chunks(&terminal.run_id, Some(1), 1)
            .await
            .expect("paged result lookup should succeed");
        assert_eq!(result_page.len(), 1);
        assert_eq!(result_page[0].chunk_id, "proposal-chunk-second");

        store
            .prune_operation_run_history_before(11)
            .await
            .expect("operation retention should succeed");
        assert!(
            store
                .load_operation_run(&terminal.run_id)
                .await
                .expect("retained run lookup should succeed")
                .is_some(),
            "retention must be measured from completion, not queue time"
        );

        store
            .prune_operation_run_history_before(12)
            .await
            .expect("expired operation retention should succeed");
        assert!(
            store
                .load_operation_run(&terminal.run_id)
                .await
                .expect("pruned run lookup should succeed")
                .is_none()
        );
        assert!(
            store
                .list_operation_result_chunks(&terminal.run_id, None, 0)
                .await
                .expect("pruned result lookup should succeed")
                .is_empty()
        );
        assert!(
            store
                .load_operation_run(&active.run_id)
                .await
                .expect("active run lookup should succeed")
                .is_some(),
            "unfinished operations are never removed by retention"
        );

        drop(store);
        let _ = std::fs::remove_file(metadata_db_path);
    }

    #[tokio::test]
    async fn lookup_read_connections_are_isolated_and_bounded() {
        let metadata_db_path = turso_test_db_path("turso-bounded-lookup-read-connections");
        let store = TursoMetadataStore::open(&metadata_db_path)
            .await
            .expect("turso metadata store should open");

        let mut scan_connections = Vec::new();
        for _ in 0..DEFAULT_TURSO_SCAN_READ_CONNECTION_COUNT {
            scan_connections.push(
                store
                    .open_scan_connection("occupied scan slot")
                    .await
                    .expect("scan connection should open within its budget"),
            );
        }

        let mut lookup_connections = Vec::new();
        for _ in 0..DEFAULT_TURSO_LOOKUP_READ_CONNECTION_COUNT {
            lookup_connections.push(
                tokio::time::timeout(
                    std::time::Duration::from_secs(1),
                    store.open_lookup_connection("lookup isolation test"),
                )
                .await
                .expect("scan saturation must not block lookup reads")
                .expect("lookup connection should open within its budget"),
            );
        }

        let blocked = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            store.open_lookup_connection("blocked lookup test"),
        )
        .await;
        assert!(blocked.is_err(), "lookup connection budget must be bounded");

        drop(lookup_connections.pop());
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            store.open_lookup_connection("released lookup test"),
        )
        .await
        .expect("a released lookup permit should unblock the next reader")
        .expect("lookup connection should open after a permit is released");

        drop(lookup_connections);
        drop(scan_connections);
        drop(store);
        let _ = std::fs::remove_file(metadata_db_path);
    }

    #[tokio::test]
    async fn scan_reads_do_not_consume_lookup_capacity() {
        let metadata_db_path = turso_test_db_path("turso-scan-read-lookup-isolation");
        let store = TursoMetadataStore::open(&metadata_db_path)
            .await
            .expect("turso metadata store should open");
        let snapshot = SnapshotManifest {
            id: "scan-budget-snapshot".to_string(),
            created_at_unix: 1,
            objects: HashMap::from([("snapshot/key".to_string(), "manifest".to_string())]),
            object_ids: HashMap::from([("snapshot/key".to_string(), "object".to_string())]),
        };
        store
            .persist_snapshot_manifest(&snapshot)
            .await
            .expect("snapshot fixture should persist");

        let mut lookup_connections = Vec::new();
        for _ in 0..DEFAULT_TURSO_LOOKUP_READ_CONNECTION_COUNT {
            lookup_connections.push(
                store
                    .open_lookup_connection("occupied lookup slot")
                    .await
                    .expect("lookup connection should open within its budget"),
            );
        }

        let loaded = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            store.load_snapshot_manifest("scan-budget-snapshot"),
        )
        .await
        .expect("lookup saturation must not block snapshot scan reads")
        .expect("snapshot manifest should load")
        .expect("snapshot manifest should exist");
        assert_eq!(loaded.id, snapshot.id);
        assert_eq!(loaded.created_at_unix, snapshot.created_at_unix);
        assert_eq!(loaded.objects, snapshot.objects);
        assert_eq!(loaded.object_ids, snapshot.object_ids);
        let s3_versions = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            store.list_s3_object_versions("missing", None),
        )
        .await
        .expect("lookup saturation must not block S3 version scans")
        .expect("S3 object versions should load");
        assert!(s3_versions.is_empty());
        let owned_manifests = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            store.filter_locally_owned_manifests(&["missing".to_string()]),
        )
        .await
        .expect("lookup saturation must not block locally owned manifest scans")
        .expect("locally owned manifests should load");
        assert!(owned_manifests.is_empty());

        drop(lookup_connections);
        drop(store);
        let _ = std::fs::remove_file(metadata_db_path);
    }
}
