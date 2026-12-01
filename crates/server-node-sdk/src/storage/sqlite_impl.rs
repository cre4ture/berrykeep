use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use common::NodeId;
use common::xmp::XmpGeoLocation;
use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension, params, params_from_iter};
use tokio_rusqlite::Connection as TokioConnection;
use tracing::warn;
use uuid::Uuid;

use super::content_recovery::ContentRepairTask;
use crate::cluster::NodeDescriptor;
use crate::membership::MembershipRecord;
#[cfg(test)]
use crate::operations::{OperationPriority, OperationProgress};
use crate::operations::{OperationResultChunk, OperationRun, OperationRunStatus};

use super::{
    ActiveSnapshotBatch, AdminAuditEvent, CONTENT_REPAIR_SOURCE_CHANGE_MIN_RETRY_INTERVAL_SECS,
    CONTENT_REPAIR_TASK_LEGACY_FINGERPRINT, CachedChunkRecord, CachedMediaMetadata,
    ClientCredentialState, ClusterReplicaViews, CurrentObjectEntry, CurrentState, DataChangeEvent,
    DataChangeEventQuery, DataScrubRunRecord, FileVersionIndex,
    GALLERY_CAPTURE_FALLBACK_BACKFILL_KEY, GALLERY_LABELS_COLUMN, GALLERY_LABELS_COLUMN_DEFINITION,
    GALLERY_SIDECAR_GPS_BACKFILL_KEY, GALLERY_SIDECAR_LABEL_BACKFILL_KEY, GalleryDeltaChange,
    GalleryDeltaCursorError, GalleryDeltaKind, GalleryDeltaPage, GalleryDeltaScope,
    GalleryIndexCapturedSort, GalleryIndexEntry, GalleryIndexMediaSummary, GalleryIndexPage,
    GalleryIndexQuery, GalleryMapCluster, GalleryMapClusterEntriesQuery, GalleryMapClusterPage,
    GalleryMapClusterQuery, GallerySummaryCache, GallerySummaryCacheValue, GallerySummaryMiss,
    GallerySummaryProgress, GallerySummaryRefreshStatus, GallerySummaryScope,
    GalleryViewportBounds, HISTORY_HEAD_PROJECTION_BACKFILL_COMPLETE_KEY,
    HISTORY_HEAD_PROJECTION_BACKFILL_CURSOR_KEY, HistoryHeadProjectionBackfillState,
    METADATA_SCHEMA_VERSION_CURRENT, ManifestSummary, ManualRepairActionRunRecord,
    MediaGpsCoordinates, MetadataDbLogicalProgress, MetadataDbLogicalProgressCallback,
    MetadataDbTableLogicalBreakdown, MetadataStore, OBJECT_ID_BACKFILL_KEY,
    ObjectVersionMetadataRecord, ReconcileMarker, RecoverableHistoryEntry,
    RecoverableHistoryListing, RecoverableHistoryListingEntry, RepairAttemptRecord,
    RepairRunRecord, S3AccessKeyRecord, S3BucketRecord, S3BucketVersioningStatus,
    S3ControlPlaneState, S3ObjectVersionRecord, SnapshotInfo, SnapshotManifest, StorageContentKind,
    StorageLocationRecord, StorageLocationState, StorageStatsSample, StorageStatsState,
    TOMBSTONE_MANIFEST_HASH, VersionIndexHeadProjection, compress_snapshot_json,
    current_media_cache_metadata, decode_content_repair_task, decode_gallery_labels,
    decode_version_index, decompress_snapshot_json, effective_gallery_captured_at_unix,
    effective_gallery_gps, encode_gallery_labels, gallery_index_media_status,
    gallery_index_media_type_from_metadata, gallery_label_filter_matches_json,
    gallery_label_predicates, gallery_map_bounded_resolution, gallery_media_type_for_path,
    gallery_web_mercator_position, metadata_db_logical_summary_query,
    metadata_db_logical_table_specs, normalize_snapshot_manifest_object_ids,
    recoverable_history_listing_query, sqlite_like_prefix_pattern,
    version_created_at_unix_from_payload, version_index_head_projection,
};

const SQLITE_METADATA_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_SQLITE_READ_CONNECTION_COUNT: usize = 4;
const GALLERY_CHANGE_LOG_RETENTION: u64 = 100_000;
const GALLERY_SPATIAL_BACKFILL_CHUNK_ROWS: i64 = 1_000;

#[derive(Debug, PartialEq)]
struct GalleryProjectionState {
    key: String,
    media_type: Option<String>,
    captured_at_unix: u64,
    media_status: Option<String>,
    geotagged: u64,
    latitude: Option<f64>,
    longitude: Option<f64>,
}

pub(super) struct SqliteMetadataStore {
    metadata_db_path: PathBuf,
    writer: TokioConnection,
    readers: Vec<TokioConnection>,
    gallery_summary_reader: TokioConnection,
    next_reader: AtomicUsize,
    gallery_map_summary_cache: Arc<GallerySummaryCache>,
}

impl SqliteMetadataStore {
    pub(super) async fn open(metadata_db_path: &Path) -> Result<Self> {
        let metadata_db_path = metadata_db_path.to_path_buf();
        let writer = open_sqlite_writer_connection(&metadata_db_path).await?;
        let mut readers = Vec::with_capacity(sqlite_read_connection_count());
        for _ in 0..sqlite_read_connection_count() {
            readers.push(open_sqlite_reader_connection(&metadata_db_path).await?);
        }
        let gallery_summary_reader = open_sqlite_reader_connection(&metadata_db_path).await?;
        let store = Self {
            metadata_db_path,
            writer,
            readers,
            gallery_summary_reader,
            next_reader: AtomicUsize::new(0),
            gallery_map_summary_cache: Arc::new(GallerySummaryCache::new()),
        };
        store.backfill_gallery_objects().await?;
        Ok(store)
    }

    fn read_connection(&self) -> TokioConnection {
        let index = self.next_reader.fetch_add(1, Ordering::Relaxed) % self.readers.len();
        self.readers[index].clone()
    }

    async fn read<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        self.read_connection()
            .call(f)
            .await
            .map_err(map_tokio_rusqlite_error)
    }

    /// Returns the whole-scope gallery map summary for `scope`, serving a cached (possibly
    /// stale) value immediately rather than blocking the caller on the underlying aggregate
    /// query. `history_id`/`revision` come from the viewport-bounded cluster read that always
    /// runs alongside this call; they are only used here to detect that the cache is stale
    /// relative to *this* request, not to guarantee the returned summary matches it exactly.
    ///
    /// - Cache hit, fresh: returned as-is, nothing scheduled.
    /// - Cache hit, stale: returned as-is; a background refresh is scheduled unless one is
    ///   already running for this scope.
    /// - Cache miss: computed synchronously by one leader so the first caller still gets a real
    ///   answer; simultaneous callers for the same scope wait for its cached result.
    async fn gallery_map_summary(
        &self,
        scope: GallerySummaryScope,
        history_id: &str,
        revision: u64,
        cached: Option<GallerySummaryCacheValue>,
    ) -> Result<(usize, GalleryIndexMediaSummary, GallerySummaryRefreshStatus)> {
        let mut cached_snapshot = cached;
        let mut summary_miss = None;
        loop {
            // Prefer a value populated while the viewport query was running, but retain the
            // preflight snapshot in case that scope was evicted in the meantime.
            let cached = self
                .gallery_map_summary_cache
                .cached(&scope)
                .or(cached_snapshot.take());
            if let Some(cached) = cached {
                if cached.history_id == history_id && cached.revision == revision {
                    return Ok((
                        cached.total_entry_count,
                        cached.media_summary,
                        GallerySummaryRefreshStatus::default(),
                    ));
                }
                if let Some(progress) = self.gallery_map_summary_cache.try_start_refresh(&scope) {
                    let reader = self.gallery_summary_reader.clone();
                    let cache = self.gallery_map_summary_cache.clone();
                    let refresh_scope = scope.clone();
                    let estimate = Some(cached.total_entry_count);
                    tokio::spawn(async move {
                        let query_scope = refresh_scope.clone();
                        let result = reader
                            .call(move |db| {
                                query_gallery_map_summary_from_db(
                                    db,
                                    &query_scope,
                                    estimate,
                                    Some(&progress),
                                )
                            })
                            .await
                            .map_err(map_tokio_rusqlite_error);
                        match result {
                            Ok(value) => cache.store(refresh_scope.clone(), value),
                            Err(error) => {
                                warn!(error = %error, "failed to refresh gallery map summary in background")
                            }
                        }
                        cache.finish_refresh(&refresh_scope);
                    });
                }
                let status = self.gallery_map_summary_cache.status(&scope);
                return Ok((cached.total_entry_count, cached.media_summary, status));
            }

            match summary_miss.take() {
                Some(GallerySummaryMiss::Follower(completion)) => {
                    self.gallery_map_summary_cache
                        .wait_for_summary_miss(&scope, &completion)
                        .await;
                }
                Some(GallerySummaryMiss::Leader(_computation)) => {
                    let compute_scope = scope.clone();
                    let value = self
                        .read(move |db| {
                            query_gallery_map_summary_from_db(db, &compute_scope, None, None)
                        })
                        .await?;
                    self.gallery_map_summary_cache.store(scope, value.clone());
                    return Ok((
                        value.total_entry_count,
                        value.media_summary,
                        GallerySummaryRefreshStatus::default(),
                    ));
                }
                None => {
                    summary_miss = Some(
                        self.gallery_map_summary_cache
                            .try_start_summary_miss(&scope)?,
                    );
                }
            }
        }
    }

    async fn write<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        self.writer.call(f).await.map_err(map_tokio_rusqlite_error)
    }

    async fn write_tx<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        self.write(move |db| {
            db.execute_batch("BEGIN IMMEDIATE")?;
            match f(db) {
                Ok(value) => {
                    db.execute_batch("COMMIT")?;
                    Ok(value)
                }
                Err(err) => {
                    let _ = db.execute_batch("ROLLBACK");
                    Err(err)
                }
            }
        })
        .await
    }

    fn metadata_conn(&self) -> Result<Connection> {
        let db = Connection::open(&self.metadata_db_path)
            .with_context(|| format!("failed to open {}", self.metadata_db_path.display()))?;
        db.busy_timeout(SQLITE_METADATA_BUSY_TIMEOUT)
            .with_context(|| {
                format!(
                    "failed to configure sqlite busy timeout for {}",
                    self.metadata_db_path.display()
                )
            })?;
        Ok(db)
    }

    async fn discard_invalid_content_repair_tasks(
        &self,
        invalid_tasks: Vec<(String, Vec<u8>)>,
    ) -> Result<()> {
        if invalid_tasks.is_empty() {
            return Ok(());
        }
        self.write_tx(move |db| {
            let mut delete = db.prepare(
                "DELETE FROM content_repair_tasks
                 WHERE manifest_hash = ?1 AND CAST(task_json AS BLOB) = ?2",
            )?;
            for (manifest_hash, task_json) in invalid_tasks {
                delete.execute(params![manifest_hash, task_json])?;
            }
            Ok(())
        })
        .await
    }

    async fn in_metadata_tx<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&Connection) -> Result<T>,
    {
        let db = self.metadata_conn()?;
        db.execute_batch("BEGIN IMMEDIATE")?;
        match f(&db) {
            Ok(value) => {
                db.execute_batch("COMMIT")?;
                Ok(value)
            }
            Err(err) => {
                let _ = db.execute_batch("ROLLBACK");
                Err(err)
            }
        }
    }

    async fn delete_invalid_media_cache_row_if_payload_matches(
        &self,
        content_fingerprint: String,
        payload: Vec<u8>,
    ) -> Result<bool> {
        self.write_tx(move |db| {
            let deleted = db.execute(
                "DELETE FROM media_cache
                 WHERE content_fingerprint = ?1
                   AND metadata_json = ?2",
                params![content_fingerprint, payload],
            )?;
            if deleted > 0 {
                let unchanged_projection_keys =
                    refresh_gallery_objects_for_content_fingerprint_and_collect_unchanged_keys(
                        db,
                        &content_fingerprint,
                    )?;
                record_gallery_upserts_for_keys(db, &unchanged_projection_keys)?;
            }
            Ok(deleted > 0)
        })
        .await
    }

    async fn backfill_gallery_objects(&self) -> Result<()> {
        self.write_tx(|db| {
            let capture_fallback_backfill_needed = db
                .query_row(
                    "SELECT 1 FROM metadata_meta WHERE key = ?1",
                    params![GALLERY_CAPTURE_FALLBACK_BACKFILL_KEY],
                    |_row| Ok(()),
                )
                .optional()?
                .is_none();
            let mut statement = db.prepare(
                "SELECT current_objects.key, current_objects.manifest_hash, current_objects.object_id
                 FROM current_objects
                 LEFT JOIN gallery_objects ON gallery_objects.key = current_objects.key
                 WHERE gallery_objects.key IS NULL
                    OR gallery_objects.manifest_hash != current_objects.manifest_hash
                    OR gallery_objects.object_id != current_objects.object_id
                    OR (
                        gallery_objects.geotagged != 0
                        AND (gallery_objects.latitude IS NULL OR gallery_objects.longitude IS NULL)
                    )
                    OR (?1 != 0 AND gallery_objects.captured_at_unix = 0)",
            )?;
            let rows = statement.query_map(
                params![i64::from(capture_fallback_backfill_needed)],
                |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    CurrentObjectEntry {
                        manifest_hash: row.get(1)?,
                        object_id: row.get(2)?,
                    },
                ))
                },
            )?;
            let stale = rows.collect::<std::result::Result<Vec<_>, _>>()?;
            drop(statement);
            for (key, entry) in stale {
                upsert_gallery_object(db, &key, &entry)?;
            }
            if capture_fallback_backfill_needed {
                db.execute(
                    "INSERT INTO metadata_meta(key, value) VALUES(?1, 'complete')
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![GALLERY_CAPTURE_FALLBACK_BACKFILL_KEY],
                )?;
            }
            Ok(())
        })
        .await
    }
}

fn upsert_gallery_object(db: &Connection, key: &str, entry: &CurrentObjectEntry) -> Result<()> {
    let inferred_media_type = gallery_media_type_for_path(key);
    db.execute(
        "INSERT INTO gallery_objects (
             key,
             manifest_hash,
             object_id,
             inferred_media_type,
             media_type,
             captured_at_unix,
             media_status,
             geotagged,
             latitude,
             longitude,
             sidecar_latitude,
             sidecar_longitude,
             sidecar_inferred_by_berrykeep,
             spatial_x,
             spatial_y
         ) VALUES (?1, ?2, ?3, ?4, ?4, 0, NULL, 0, NULL, NULL, NULL, NULL, 0, NULL, NULL)
         ON CONFLICT(key) DO UPDATE SET
             manifest_hash = excluded.manifest_hash,
             object_id = excluded.object_id,
             inferred_media_type = excluded.inferred_media_type,
             media_type = excluded.inferred_media_type,
             captured_at_unix = 0,
             media_status = NULL,
             geotagged = 0,
             latitude = NULL,
             longitude = NULL,
             sidecar_latitude = NULL,
             sidecar_longitude = NULL,
             sidecar_inferred_by_berrykeep = 0,
             spatial_x = NULL,
             spatial_y = NULL
         WHERE gallery_objects.manifest_hash != excluded.manifest_hash
            OR gallery_objects.object_id != excluded.object_id
            OR gallery_objects.inferred_media_type IS NOT excluded.inferred_media_type",
        params![
            key,
            entry.manifest_hash,
            entry.object_id,
            inferred_media_type,
        ],
    )?;
    refresh_gallery_objects_for_manifest(db, &entry.manifest_hash)
}

fn refresh_gallery_objects_for_manifest(db: &Connection, manifest_hash: &str) -> Result<()> {
    let metadata = db
        .query_row(
            "SELECT media_cache.metadata_json
             FROM manifest_summaries
             LEFT JOIN media_cache
                ON media_cache.content_fingerprint = manifest_summaries.content_fingerprint
             WHERE manifest_summaries.manifest_hash = ?1",
            params![manifest_hash],
            |row| row.get::<_, Option<Vec<u8>>>(0),
        )
        .optional()?
        .flatten()
        .and_then(|payload| serde_json::from_slice::<CachedMediaMetadata>(&payload).ok())
        .and_then(|metadata| current_media_cache_metadata(Some(metadata)));
    let media_type = gallery_index_media_type_from_metadata(metadata.as_ref());
    let media_status = gallery_index_media_status(metadata.as_ref());
    let gps = metadata
        .as_ref()
        .and_then(|metadata| metadata.gps.as_ref())
        .filter(|gps| {
            gps.latitude.is_finite()
                && (-90.0..=90.0).contains(&gps.latitude)
                && gps.longitude.is_finite()
                && (-180.0..=180.0).contains(&gps.longitude)
        });
    let mut statement = db.prepare(
        "SELECT
             gallery_objects.key,
             version_indexes.index_json,
             gallery_objects.sidecar_latitude,
             gallery_objects.sidecar_longitude,
             gallery_objects.sidecar_inferred_by_berrykeep
         FROM gallery_objects
         LEFT JOIN version_indexes
           ON version_indexes.object_id = gallery_objects.object_id
         WHERE gallery_objects.manifest_hash = ?1",
    )?;
    let entries = statement
        .query_map(params![manifest_hash], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<Vec<u8>>>(1)?,
                row.get::<_, Option<f64>>(2)?,
                row.get::<_, Option<f64>>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    drop(statement);

    for (
        key,
        version_index_payload,
        sidecar_latitude,
        sidecar_longitude,
        sidecar_inferred_by_berrykeep,
    ) in entries
    {
        let version_created_at_unix =
            version_created_at_unix_from_payload(version_index_payload.as_deref(), manifest_hash)?;
        let captured_at_unix = effective_gallery_captured_at_unix(
            &key,
            media_status,
            metadata
                .as_ref()
                .and_then(|metadata| metadata.taken_at_unix),
            version_created_at_unix,
        );
        let sidecar_gps = match (sidecar_latitude, sidecar_longitude) {
            (Some(latitude), Some(longitude))
                if latitude.is_finite()
                    && (-90.0..=90.0).contains(&latitude)
                    && longitude.is_finite()
                    && (-180.0..=180.0).contains(&longitude) =>
            {
                Some(MediaGpsCoordinates {
                    latitude,
                    longitude,
                })
            }
            _ => None,
        };
        let effective_gps = effective_gallery_gps(
            gps,
            sidecar_gps.as_ref(),
            sidecar_inferred_by_berrykeep != 0,
        );
        let spatial_position = effective_gps
            .and_then(|gps| gallery_web_mercator_position(gps.latitude, gps.longitude));
        db.execute(
            "UPDATE gallery_objects
             SET media_type = COALESCE(?1, inferred_media_type),
                 captured_at_unix = ?2,
                 media_status = ?3,
                 geotagged = ?4,
                 latitude = ?5,
                 longitude = ?6,
                 spatial_x = ?7,
                 spatial_y = ?8
             WHERE key = ?9",
            params![
                media_type,
                u64_to_i64(captured_at_unix)?,
                media_status,
                if effective_gps.is_some() { 1i64 } else { 0i64 },
                effective_gps.map(|gps| gps.latitude),
                effective_gps.map(|gps| gps.longitude),
                spatial_position.map(|position| position.0),
                spatial_position.map(|position| position.1),
                key,
            ],
        )?;
    }
    Ok(())
}

fn refresh_gallery_objects_for_content_fingerprint(
    db: &Connection,
    content_fingerprint: &str,
) -> Result<()> {
    let mut statement = db.prepare(
        "SELECT manifest_hash
         FROM manifest_summaries
         WHERE content_fingerprint = ?1",
    )?;
    let manifest_hashes = statement
        .query_map(params![content_fingerprint], |row| row.get::<_, String>(0))?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    for manifest_hash in manifest_hashes {
        refresh_gallery_objects_for_manifest(db, &manifest_hash)?;
    }
    Ok(())
}

fn refresh_gallery_objects_for_content_fingerprint_and_collect_unchanged_keys(
    db: &Connection,
    content_fingerprint: &str,
) -> Result<Vec<String>> {
    let before = gallery_projection_states_for_content_fingerprint(db, content_fingerprint)?;
    refresh_gallery_objects_for_content_fingerprint(db, content_fingerprint)?;
    let after = gallery_projection_states_for_content_fingerprint(db, content_fingerprint)?;
    Ok(unchanged_gallery_projection_keys(before, after))
}

fn refresh_gallery_objects_for_manifest_and_collect_unchanged_keys(
    db: &Connection,
    manifest_hash: &str,
) -> Result<Vec<String>> {
    let before = gallery_projection_states_for_manifest(db, manifest_hash)?;
    refresh_gallery_objects_for_manifest(db, manifest_hash)?;
    let after = gallery_projection_states_for_manifest(db, manifest_hash)?;
    Ok(unchanged_gallery_projection_keys(before, after))
}

fn refresh_gallery_objects_for_object_id_and_collect_unchanged_keys(
    db: &Connection,
    object_id: &str,
) -> Result<Vec<String>> {
    let before = gallery_projection_states_for_object_id(db, object_id)?;
    let mut statement =
        db.prepare("SELECT DISTINCT manifest_hash FROM gallery_objects WHERE object_id = ?1")?;
    let manifest_hashes = statement
        .query_map(params![object_id], |row| row.get::<_, String>(0))?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    drop(statement);
    for manifest_hash in manifest_hashes {
        refresh_gallery_objects_for_manifest(db, &manifest_hash)?;
    }
    let after = gallery_projection_states_for_object_id(db, object_id)?;
    Ok(unchanged_gallery_projection_keys(before, after))
}

fn gallery_projection_states_for_content_fingerprint(
    db: &Connection,
    content_fingerprint: &str,
) -> Result<Vec<GalleryProjectionState>> {
    gallery_projection_states_for_query(
        db,
        "SELECT
             gallery_objects.key,
             gallery_objects.media_type,
             gallery_objects.captured_at_unix,
             gallery_objects.media_status,
             gallery_objects.geotagged,
             gallery_objects.latitude,
             gallery_objects.longitude
         FROM gallery_objects
         JOIN manifest_summaries
           ON manifest_summaries.manifest_hash = gallery_objects.manifest_hash
         WHERE manifest_summaries.content_fingerprint = ?1",
        content_fingerprint,
    )
}

fn gallery_projection_states_for_manifest(
    db: &Connection,
    manifest_hash: &str,
) -> Result<Vec<GalleryProjectionState>> {
    gallery_projection_states_for_query(
        db,
        "SELECT
             key,
             media_type,
             captured_at_unix,
             media_status,
             geotagged,
             latitude,
             longitude
         FROM gallery_objects
         WHERE manifest_hash = ?1",
        manifest_hash,
    )
}

fn gallery_projection_states_for_object_id(
    db: &Connection,
    object_id: &str,
) -> Result<Vec<GalleryProjectionState>> {
    gallery_projection_states_for_query(
        db,
        "SELECT
             key,
             media_type,
             captured_at_unix,
             media_status,
             geotagged,
             latitude,
             longitude
         FROM gallery_objects
         WHERE object_id = ?1",
        object_id,
    )
}

fn gallery_projection_states_for_query(
    db: &Connection,
    sql: &str,
    parameter: &str,
) -> Result<Vec<GalleryProjectionState>> {
    let mut statement = db.prepare(sql)?;
    let states = statement
        .query_map(params![parameter], |row| {
            Ok(GalleryProjectionState {
                key: row.get(0)?,
                media_type: row.get(1)?,
                captured_at_unix: row.get(2)?,
                media_status: row.get(3)?,
                geotagged: row.get(4)?,
                latitude: row.get(5)?,
                longitude: row.get(6)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(states)
}

fn unchanged_gallery_projection_keys(
    before: Vec<GalleryProjectionState>,
    after: Vec<GalleryProjectionState>,
) -> Vec<String> {
    let after_by_key = after
        .into_iter()
        .map(|state| (state.key.clone(), state))
        .collect::<HashMap<_, _>>();
    before
        .into_iter()
        .filter_map(|state| (after_by_key.get(&state.key) == Some(&state)).then_some(state.key))
        .collect()
}

fn record_gallery_upserts_for_keys(db: &Connection, keys: &[String]) -> Result<()> {
    for key in keys {
        record_gallery_change(db, key, "upsert")?;
    }
    Ok(())
}

fn record_gallery_change(db: &Connection, key: &str, change_kind: &str) -> Result<()> {
    db.execute(
        "UPDATE metadata_meta
         SET value = CAST(value AS INTEGER) + 1
         WHERE key = 'gallery_revision'",
        [],
    )?;
    let revision = current_gallery_revision_from_db(db)?;
    db.execute(
        "INSERT INTO gallery_changes(revision, key, change_kind) VALUES (?1, ?2, ?3)",
        params![revision, key, change_kind],
    )?;
    db.execute(
        "DELETE FROM gallery_changes WHERE revision <= ?1",
        params![revision.saturating_sub(GALLERY_CHANGE_LOG_RETENTION)],
    )?;
    Ok(())
}

fn query_gallery_index_from_db(
    db: &Connection,
    query: &GalleryIndexQuery,
) -> Result<GalleryIndexPage> {
    let transaction = db.unchecked_transaction()?;
    // Reading the revision first establishes the SQLite snapshot. Any write that
    // commits afterwards is therefore guaranteed to be available from the delta
    // feed rather than being hidden behind a newer token paired with stale rows.
    let history_id = current_gallery_history_id_from_db(&transaction)?;
    let revision = current_gallery_revision_from_db(&transaction)?;
    let page = query_gallery_index_in_transaction(&transaction, query, history_id, revision)?;
    transaction.commit()?;
    Ok(page)
}

/// Computes viewport clusters and the whole-scope summary together in one shot. Production code
/// no longer calls this directly (see `SqliteMetadataStore::query_gallery_map_clusters`, which
/// serves the summary from `GallerySummaryCache` instead); it is kept as the ground-truth
/// reference implementation exercised by the gallery map tests.
#[cfg(test)]
fn query_gallery_map_clusters_from_db(
    db: &Connection,
    query: &GalleryMapClusterQuery,
) -> Result<GalleryMapClusterPage> {
    let transaction = db.unchecked_transaction()?;
    let history_id = current_gallery_history_id_from_db(&transaction)?;
    let revision = current_gallery_revision_from_db(&transaction)?;
    let page =
        query_gallery_map_clusters_in_transaction(&transaction, query, history_id, revision)?;
    transaction.commit()?;
    Ok(page)
}

/// Like [`query_gallery_map_clusters_from_db`], but skips the whole-scope summary aggregation
/// entirely. Used on the hot request path, where the summary is served from
/// [`GallerySummaryCache`] instead so a map pan/zoom never pays for an unbounded aggregate query.
fn query_gallery_map_cluster_cells_from_db(
    db: &Connection,
    query: &GalleryMapClusterQuery,
) -> Result<(String, u64, u64, u32, usize, Vec<GalleryMapCluster>)> {
    let transaction = db.unchecked_transaction()?;
    let history_id = current_gallery_history_id_from_db(&transaction)?;
    let cache_revision = current_gallery_revision_from_db(&transaction)?;
    let prefix = query.prefix.trim().trim_matches('/').to_string();
    let revision = current_gallery_scope_revision_from_db(&transaction, &prefix, query.depth)?;
    let prefix_pattern = if prefix.is_empty() {
        "%".to_string()
    } else {
        sqlite_like_prefix_pattern(&format!("{prefix}/"))
    };
    let base_values = sqlite_gallery_map_scope_values(
        &prefix,
        &prefix_pattern,
        query.depth,
        query.media_filter,
        query.captured_from_unix,
        query.captured_until_unix,
        query.viewport,
    )?;
    let (resolution, clusters) = gallery_map_cluster_cells_from_db(
        &transaction,
        &base_values,
        gallery_map_bounded_resolution(
            query.requested_resolution,
            query.viewport,
            query.max_clusters,
        ),
        query.max_clusters,
        &query.label_filter,
    )?;
    transaction.commit()?;
    let visible_geotagged_count = clusters.iter().map(|cluster| cluster.count).sum();
    Ok((
        history_id,
        cache_revision,
        revision,
        resolution,
        visible_geotagged_count,
        clusters,
    ))
}

/// Computes the whole-scope summary for `scope`, either exactly (for the first, synchronous
/// computation of a never-before-seen scope) or in progress-reporting chunks (for a background
/// refresh of a scope that is already cached but stale). Both variants read `history_id`/
/// `revision` alongside the summary so the cached value can be compared for staleness later.
fn query_gallery_map_summary_from_db(
    db: &Connection,
    scope: &GallerySummaryScope,
    total_estimate: Option<usize>,
    progress: Option<&GallerySummaryProgress>,
) -> Result<GallerySummaryCacheValue> {
    let transaction = db.unchecked_transaction()?;
    let history_id = current_gallery_history_id_from_db(&transaction)?;
    let revision = current_gallery_revision_from_db(&transaction)?;
    let prefix_pattern = if scope.prefix.is_empty() {
        "%".to_string()
    } else {
        sqlite_like_prefix_pattern(&format!("{}/", scope.prefix))
    };
    let depth = i64::try_from(scope.depth).context("gallery map summary depth overflow")?;
    let capture_sql = gallery_map_summary_capture_sql(
        scope.captured_from_unix.is_some(),
        scope.captured_until_unix.is_some(),
    );
    let scope_values = vec![
        Value::Text(scope.prefix.clone()),
        Value::Text(prefix_pattern),
        Value::Integer(depth),
        scope
            .media_filter
            .media_type()
            .map(|value| Value::Text(value.to_string()))
            .unwrap_or(Value::Null),
        optional_gallery_map_timestamp(scope.captured_from_unix, "lower")?,
        optional_gallery_map_timestamp(scope.captured_until_unix, "upper")?,
    ];
    let (total_entry_count, media_summary) = match progress {
        Some(progress) => gallery_map_summary_chunked_from_db(
            &transaction,
            &scope_values,
            capture_sql,
            &scope.label_filter,
            total_estimate,
            progress,
        )?,
        None => gallery_map_summary_from_db(
            &transaction,
            &scope_values,
            capture_sql,
            &scope.label_filter,
        )?,
    };
    transaction.commit()?;
    Ok(GallerySummaryCacheValue {
        history_id,
        revision,
        total_entry_count,
        media_summary,
    })
}

fn query_gallery_map_cluster_entries_from_db(
    db: &Connection,
    query: &GalleryMapClusterEntriesQuery,
) -> Result<GalleryIndexPage> {
    let transaction = db.unchecked_transaction()?;
    let history_id = current_gallery_history_id_from_db(&transaction)?;
    let prefix = query.prefix.trim().trim_matches('/');
    let revision = current_gallery_scope_revision_from_db(&transaction, prefix, query.depth)?;
    let page = query_gallery_map_cluster_entries_in_transaction(
        &transaction,
        query,
        history_id,
        revision,
    )?;
    transaction.commit()?;
    Ok(page)
}

/// Binds the shared gallery scope parameters in the order `scope` expects them,
/// so that label predicates can be appended with the placeholders that follow.
fn gallery_scope_values(
    prefix: &str,
    prefix_pattern: &str,
    depth: i64,
    media_type: Option<&str>,
    viewport: (Option<f64>, Option<f64>, Option<f64>, Option<f64>),
    captured_from_unix: Option<i64>,
    captured_until_unix: Option<i64>,
) -> Vec<Value> {
    let (south, north, west, east) = viewport;
    let real = |value: Option<f64>| value.map_or(Value::Null, Value::Real);
    vec![
        Value::Text(prefix.to_string()),
        Value::Text(prefix_pattern.to_string()),
        Value::Integer(depth),
        media_type.map_or(Value::Null, |value| Value::Text(value.to_string())),
        real(south),
        real(north),
        real(west),
        real(east),
        captured_from_unix.map_or(Value::Null, Value::Integer),
        captured_until_unix.map_or(Value::Null, Value::Integer),
    ]
}

fn query_gallery_index_in_transaction(
    db: &Connection,
    query: &GalleryIndexQuery,
    history_id: String,
    revision: u64,
) -> Result<GalleryIndexPage> {
    let prefix = query.prefix.trim().trim_matches('/').to_string();
    let prefix_pattern = if prefix.is_empty() {
        "%".to_string()
    } else {
        sqlite_like_prefix_pattern(&format!("{prefix}/"))
    };
    let depth = i64::try_from(query.depth).context("gallery index depth overflow")?;
    let media_type = query.media_filter.media_type();
    let scope = "
        (?1 = '' OR gallery_objects.key = ?1 OR gallery_objects.key LIKE ?2 ESCAPE '\\')
        AND CASE
            WHEN ?1 = '' THEN CASE
                WHEN trim(gallery_objects.key, '/') = '' THEN 0
                ELSE length(trim(gallery_objects.key, '/'))
                     - length(replace(trim(gallery_objects.key, '/'), '/', '')) + 1
            END
            WHEN gallery_objects.key = ?1 THEN 0
            ELSE length(substr(gallery_objects.key, length(?1) + 2))
                 - length(replace(substr(gallery_objects.key, length(?1) + 2), '/', '')) + 1
        END <= ?3
        AND gallery_objects.inferred_media_type IS NOT NULL
        AND (?4 IS NULL OR gallery_objects.media_type = ?4)
        AND (
            ?5 IS NULL
            OR (
                gallery_objects.latitude BETWEEN ?5 AND ?6
                AND (
                    (?7 <= ?8 AND gallery_objects.longitude BETWEEN ?7 AND ?8)
                    OR (?7 > ?8 AND (gallery_objects.longitude >= ?7 OR gallery_objects.longitude <= ?8))
                )
            )
        )
        AND (?9 IS NULL OR gallery_objects.captured_at_unix >= ?9)
        AND (?10 IS NULL OR gallery_objects.captured_at_unix < ?10)";
    let (south, north, west, east) = query
        .viewport
        .map(|bounds| {
            (
                Some(bounds.south),
                Some(bounds.north),
                Some(bounds.west),
                Some(bounds.east),
            )
        })
        .unwrap_or((None, None, None, None));
    let scope_values = gallery_scope_values(
        &prefix,
        &prefix_pattern,
        depth,
        media_type,
        (south, north, west, east),
        query
            .captured_from_unix
            .map(i64::try_from)
            .transpose()
            .context("gallery capture-time lower bound overflow")?,
        query
            .captured_until_unix
            .map(i64::try_from)
            .transpose()
            .context("gallery capture-time upper bound overflow")?,
    );
    let (summary_label_sql, summary_label_values) =
        gallery_label_predicates(&query.label_filter, scope_values.len() + 1)?;
    let summary_sql = format!(
        "SELECT
             COUNT(*),
             COALESCE(SUM(CASE WHEN media_status = 'ready' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_status IS NULL THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_status = 'incomplete' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_type = 'image' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_type = 'video' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(geotagged), 0)
         FROM gallery_objects
         WHERE {scope}{summary_label_sql}"
    );
    let mut summary_values = scope_values.clone();
    summary_values.extend(summary_label_values.into_iter().map(Value::Text));
    let (total_entry_count, media_summary) =
        db.query_row(&summary_sql, params_from_iter(summary_values), |row| {
            let count = |index| {
                row.get::<_, i64>(index).and_then(|value| {
                    usize::try_from(value).map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            index,
                            rusqlite::types::Type::Integer,
                            Box::new(error),
                        )
                    })
                })
            };
            Ok((
                count(0)?,
                GalleryIndexMediaSummary {
                    ready_count: count(1)?,
                    pending_count: count(2)?,
                    incomplete_count: count(3)?,
                    image_count: count(4)?,
                    video_count: count(5)?,
                    geotagged_count: count(6)?,
                },
            ))
        })?;
    let sort_direction = match query.captured_sort {
        GalleryIndexCapturedSort::Asc => "ASC",
        GalleryIndexCapturedSort::Desc => "DESC",
    };
    let limit = i64::try_from(query.limit).context("gallery index limit overflow")?;
    let offset = i64::try_from(query.offset).context("gallery index offset overflow")?;
    // The page statement binds the scope, then LIMIT/OFFSET, so its label
    // placeholders continue after those two.
    let (page_label_sql, page_label_values) =
        gallery_label_predicates(&query.label_filter, scope_values.len() + 3)?;
    let limit_parameter = scope_values.len() + 1;
    let offset_parameter = limit_parameter + 1;
    let page_sql = format!(
        "SELECT
             gallery_objects.key,
             gallery_objects.object_id,
             gallery_objects.manifest_hash,
             manifest_summaries.total_size_bytes,
             manifest_summaries.content_fingerprint,
             media_cache.metadata_json,
             version_indexes.index_json,
             gallery_objects.labels_json,
             gallery_objects.latitude,
             gallery_objects.longitude
         FROM gallery_objects
         LEFT JOIN manifest_summaries
           ON manifest_summaries.manifest_hash = gallery_objects.manifest_hash
         LEFT JOIN media_cache
           ON media_cache.content_fingerprint = manifest_summaries.content_fingerprint
         LEFT JOIN version_indexes
           ON version_indexes.object_id = gallery_objects.object_id
         WHERE {scope}{page_label_sql}
         ORDER BY gallery_objects.captured_at_unix {sort_direction}, gallery_objects.key ASC
         LIMIT ?{limit_parameter} OFFSET ?{offset_parameter}"
    );
    let mut statement = db.prepare(&page_sql)?;
    let mut page_values = scope_values;
    page_values.push(Value::Integer(limit));
    page_values.push(Value::Integer(offset));
    page_values.extend(page_label_values.into_iter().map(Value::Text));
    let rows = statement.query_map(params_from_iter(page_values), |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<i64>>(3)?,
            row.get::<_, Option<String>>(4)?,
            row.get::<_, Option<Vec<u8>>>(5)?,
            row.get::<_, Option<Vec<u8>>>(6)?,
            row.get::<_, String>(7)?,
            row.get::<_, Option<f64>>(8)?,
            row.get::<_, Option<f64>>(9)?,
        ))
    })?;
    let mut entries = Vec::new();
    for row in rows {
        let (
            key,
            object_id,
            manifest_hash,
            size_bytes,
            content_fingerprint,
            metadata_payload,
            version_index_payload,
            labels_json,
            gallery_latitude,
            gallery_longitude,
        ) = row?;
        entries.push(materialize_gallery_index_entry(GalleryIndexEntrySource {
            key,
            object_id,
            manifest_hash,
            size_bytes,
            content_fingerprint,
            metadata_payload,
            version_index_payload,
            labels_json,
            gallery_latitude,
            gallery_longitude,
        })?);
    }
    Ok(GalleryIndexPage {
        history_id,
        revision,
        total_entry_count,
        media_summary,
        entries,
    })
}

const GALLERY_MAP_SCOPE_SQL: &str = "
    (?1 = '' OR gallery_objects.key = ?1 OR gallery_objects.key LIKE ?2 ESCAPE '\\')
    AND CASE
        WHEN ?1 = '' THEN CASE
            WHEN trim(gallery_objects.key, '/') = '' THEN 0
            ELSE length(trim(gallery_objects.key, '/'))
                 - length(replace(trim(gallery_objects.key, '/'), '/', '')) + 1
        END
        WHEN gallery_objects.key = ?1 THEN 0
        ELSE length(substr(gallery_objects.key, length(?1) + 2))
             - length(replace(substr(gallery_objects.key, length(?1) + 2), '/', '')) + 1
    END <= ?3
    AND gallery_objects.inferred_media_type IS NOT NULL
    AND (?4 IS NULL OR gallery_objects.media_type = ?4)";

const GALLERY_MAP_OPTIONAL_CAPTURE_SQL: &str = "
    AND (?5 IS NULL OR gallery_objects.captured_at_unix >= ?5)
    AND (?6 IS NULL OR gallery_objects.captured_at_unix < ?6)";

const GALLERY_MAP_CAPTURE_NONE_SQL: &str = "
    AND ?5 IS NULL
    AND ?6 IS NULL";
const GALLERY_MAP_CAPTURE_FROM_SQL: &str = "
    AND gallery_objects.captured_at_unix >= ?5
    AND ?6 IS NULL";
const GALLERY_MAP_CAPTURE_UNTIL_SQL: &str = "
    AND ?5 IS NULL
    AND gallery_objects.captured_at_unix < ?6";
const GALLERY_MAP_CAPTURE_RANGE_SQL: &str = "
    AND gallery_objects.captured_at_unix >= ?5
    AND gallery_objects.captured_at_unix < ?6";

fn gallery_map_summary_capture_sql(has_from: bool, has_until: bool) -> &'static str {
    match (has_from, has_until) {
        (false, false) => GALLERY_MAP_CAPTURE_NONE_SQL,
        (true, false) => GALLERY_MAP_CAPTURE_FROM_SQL,
        (false, true) => GALLERY_MAP_CAPTURE_UNTIL_SQL,
        (true, true) => GALLERY_MAP_CAPTURE_RANGE_SQL,
    }
}

const GALLERY_MAP_VIEWPORT_SQL: &str = "
    gallery_objects.latitude BETWEEN ?7 AND ?8
    AND (
        (?9 <= ?10 AND gallery_objects.longitude BETWEEN ?9 AND ?10)
        OR (?9 > ?10 AND (gallery_objects.longitude >= ?9 OR gallery_objects.longitude <= ?10))
    )
    AND gallery_objects.spatial_y BETWEEN ?11 AND ?12
    AND (
        (?13 <= ?14 AND gallery_objects.spatial_x BETWEEN ?13 AND ?14)
        OR (?13 > ?14 AND (gallery_objects.spatial_x >= ?13 OR gallery_objects.spatial_x <= ?14))
    )";

fn sqlite_gallery_map_scope_values(
    prefix: &str,
    prefix_pattern: &str,
    depth: usize,
    media_filter: super::GalleryIndexMediaFilter,
    captured_from_unix: Option<u64>,
    captured_until_unix: Option<u64>,
    viewport: GalleryViewportBounds,
) -> Result<Vec<Value>> {
    let (spatial_west, spatial_south) =
        gallery_web_mercator_position(viewport.south, viewport.west)
            .context("validated gallery map southwest bound should project")?;
    let (spatial_east, spatial_north) =
        gallery_web_mercator_position(viewport.north, viewport.east)
            .context("validated gallery map northeast bound should project")?;
    Ok(vec![
        Value::Text(prefix.to_string()),
        Value::Text(prefix_pattern.to_string()),
        Value::Integer(i64::try_from(depth).context("gallery map depth overflow")?),
        media_filter
            .media_type()
            .map(|value| Value::Text(value.to_string()))
            .unwrap_or(Value::Null),
        optional_gallery_map_timestamp(captured_from_unix, "lower")?,
        optional_gallery_map_timestamp(captured_until_unix, "upper")?,
        Value::Real(viewport.south),
        Value::Real(viewport.north),
        Value::Real(viewport.west),
        Value::Real(viewport.east),
        Value::Real(spatial_north),
        Value::Real(spatial_south),
        Value::Real(spatial_west),
        Value::Real(spatial_east),
    ])
}

fn optional_gallery_map_timestamp(value: Option<u64>, bound: &str) -> Result<Value> {
    value
        .map(i64::try_from)
        .transpose()
        .with_context(|| format!("gallery map capture-time {bound} bound overflow"))
        .map(|value| value.map_or(Value::Null, Value::Integer))
}

fn gallery_map_summary_from_db(
    db: &Connection,
    scope_values: &[Value],
    capture_sql: &str,
    label_filter: &super::GalleryLabelFilter,
) -> Result<(usize, GalleryIndexMediaSummary)> {
    let (label_sql, label_values) = gallery_label_predicates(label_filter, scope_values.len() + 1)?;
    let summary_sql = format!(
        "SELECT
             COUNT(*),
             COALESCE(SUM(CASE WHEN media_status = 'ready' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_status IS NULL THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_status = 'incomplete' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_type = 'image' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_type = 'video' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(geotagged), 0)
         FROM gallery_objects
         WHERE {GALLERY_MAP_SCOPE_SQL}{capture_sql}{label_sql}"
    );
    let mut values = scope_values.to_vec();
    values.extend(label_values.into_iter().map(Value::Text));
    Ok(db.query_row(&summary_sql, params_from_iter(values), |row| {
        let count = |index| {
            row.get::<_, i64>(index).and_then(|value| {
                usize::try_from(value).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        index,
                        rusqlite::types::Type::Integer,
                        Box::new(error),
                    )
                })
            })
        };
        Ok((
            count(0)?,
            GalleryIndexMediaSummary {
                ready_count: count(1)?,
                pending_count: count(2)?,
                incomplete_count: count(3)?,
                image_count: count(4)?,
                video_count: count(5)?,
                geotagged_count: count(6)?,
            },
        ))
    })?)
}

const GALLERY_MAP_SUMMARY_CHUNK_ROWS: i64 = 5_000;

/// Same result as [`gallery_map_summary_from_db`], but computed in small ordered chunks so a
/// caller can report coarse progress on a long-running background refresh instead of blocking on
/// one unbounded aggregate query. `total_estimate` (typically the previous cached count for this
/// scope) is only used to turn "rows scanned so far" into a percentage; it does not affect the
/// exact result.
fn gallery_map_summary_chunked_from_db(
    db: &Connection,
    scope_values: &[Value],
    capture_sql: &str,
    label_filter: &super::GalleryLabelFilter,
    total_estimate: Option<usize>,
    progress: &GallerySummaryProgress,
) -> Result<(usize, GalleryIndexMediaSummary)> {
    let (label_sql, label_values) = gallery_label_predicates(label_filter, scope_values.len() + 1)?;
    let cursor_parameter = scope_values.len() + label_values.len() + 1;
    let limit_parameter = cursor_parameter + 1;
    let sql = format!(
        "SELECT gallery_objects.key, gallery_objects.media_status, gallery_objects.media_type,
                gallery_objects.geotagged
           FROM gallery_objects
          WHERE {GALLERY_MAP_SCOPE_SQL}{capture_sql}{label_sql}
            AND (?{cursor_parameter} IS NULL OR gallery_objects.key > ?{cursor_parameter})
          ORDER BY gallery_objects.key
          LIMIT ?{limit_parameter}"
    );
    let mut statement = db.prepare_cached(&sql)?;
    let mut cursor: Option<String> = None;
    let mut total = 0usize;
    let mut summary = GalleryIndexMediaSummary::default();
    loop {
        let cursor_value = cursor.clone().map(Value::Text).unwrap_or(Value::Null);
        let mut values = scope_values.to_vec();
        values.extend(label_values.iter().cloned().map(Value::Text));
        values.push(cursor_value);
        values.push(Value::Integer(GALLERY_MAP_SUMMARY_CHUNK_ROWS));
        let mut rows = statement.query(params_from_iter(values))?;
        let mut chunk_len = 0usize;
        let mut last_key = None;
        while let Some(row) = rows.next()? {
            let key = row.get::<_, String>(0)?;
            let media_status = row.get::<_, Option<String>>(1)?;
            let media_type = row.get::<_, Option<String>>(2)?;
            let geotagged = row.get::<_, i64>(3)?;
            chunk_len += 1;
            total += 1;
            match media_status.as_deref() {
                Some("ready") => summary.ready_count += 1,
                None => summary.pending_count += 1,
                Some("incomplete") => summary.incomplete_count += 1,
                _ => {}
            }
            match media_type.as_deref() {
                Some("image") => summary.image_count += 1,
                Some("video") => summary.video_count += 1,
                _ => {}
            }
            if geotagged != 0 {
                summary.geotagged_count += 1;
            }
            last_key = Some(key);
        }
        if let Some(estimate) = total_estimate.filter(|value| *value > 0) {
            let percent = ((total as f64 / estimate as f64) * 100.0).min(99.0) as u8;
            progress.report(percent);
        }
        if chunk_len < GALLERY_MAP_SUMMARY_CHUNK_ROWS as usize {
            break;
        }
        cursor = last_key;
    }
    Ok((total, summary))
}

fn gallery_map_cluster_cells_from_db(
    db: &Connection,
    base_values: &[Value],
    requested_resolution: u32,
    max_clusters: usize,
    label_filter: &super::GalleryLabelFilter,
) -> Result<(u32, Vec<GalleryMapCluster>)> {
    let max_clusters = max_clusters.max(1);
    let mut resolution = requested_resolution.max(1);
    let clusters = loop {
        let resolution_parameter = base_values.len() + 1;
        let (label_sql, label_values) =
            gallery_label_predicates(label_filter, base_values.len() + 2)?;
        let limit_parameter = base_values.len() + 2 + label_values.len();
        let sql = format!(
            "SELECT
                 CAST(gallery_objects.spatial_x * ?{resolution_parameter} AS INTEGER),
                 CAST(gallery_objects.spatial_y * ?{resolution_parameter} AS INTEGER),
                 COUNT(*),
                 AVG(gallery_objects.latitude),
                 AVG(gallery_objects.longitude),
                 MIN(gallery_objects.latitude),
                 MAX(gallery_objects.latitude),
                 MIN(gallery_objects.longitude),
                 MAX(gallery_objects.longitude),
                 MIN(gallery_objects.key),
                 MIN(gallery_objects.object_id),
                 MIN(gallery_objects.manifest_hash),
                 MIN(manifest_summaries.total_size_bytes),
                 MIN(manifest_summaries.content_fingerprint),
                 MIN(media_cache.metadata_json),
                 MIN(version_indexes.index_json),
                 MIN(gallery_objects.labels_json),
                 MIN(gallery_objects.latitude),
                 MIN(gallery_objects.longitude)
             FROM gallery_objects
             LEFT JOIN manifest_summaries
               ON manifest_summaries.manifest_hash = gallery_objects.manifest_hash
             LEFT JOIN media_cache
               ON media_cache.content_fingerprint = manifest_summaries.content_fingerprint
             LEFT JOIN version_indexes
               ON version_indexes.object_id = gallery_objects.object_id
             WHERE {GALLERY_MAP_SCOPE_SQL}{GALLERY_MAP_OPTIONAL_CAPTURE_SQL}
               AND {GALLERY_MAP_VIEWPORT_SQL}{label_sql}
             GROUP BY 1, 2
             ORDER BY 2 ASC, 1 ASC
             LIMIT ?{limit_parameter}"
        );
        let mut values = base_values.to_vec();
        values.push(Value::Integer(i64::from(resolution)));
        values.extend(label_values.into_iter().map(Value::Text));
        values.push(Value::Integer(
            i64::try_from(max_clusters.saturating_add(1))
                .context("gallery map cluster limit overflow")?,
        ));
        let mut statement = db.prepare(&sql)?;
        let mut rows = statement.query(params_from_iter(values))?;
        let mut clusters = Vec::new();
        while let Some(row) = rows.next()? {
            let cell_x =
                u32::try_from(row.get::<_, i64>(0)?).context("negative gallery map cell x")?;
            let cell_y =
                u32::try_from(row.get::<_, i64>(1)?).context("negative gallery map cell y")?;
            let count = usize::try_from(row.get::<_, i64>(2)?)
                .context("gallery map cluster count overflow")?;
            let entry = if count == 1 {
                Some(materialize_gallery_index_entry(GalleryIndexEntrySource {
                    key: row.get(9)?,
                    object_id: row.get(10)?,
                    manifest_hash: row.get(11)?,
                    size_bytes: row.get(12)?,
                    content_fingerprint: row.get(13)?,
                    metadata_payload: row.get(14)?,
                    version_index_payload: row.get(15)?,
                    labels_json: row.get(16)?,
                    gallery_latitude: row.get(17)?,
                    gallery_longitude: row.get(18)?,
                })?)
            } else {
                None
            };
            clusters.push(GalleryMapCluster {
                cell_x,
                cell_y,
                count,
                latitude: row.get(3)?,
                longitude: row.get(4)?,
                bounds: GalleryViewportBounds {
                    south: row.get(5)?,
                    north: row.get(6)?,
                    west: row.get(7)?,
                    east: row.get(8)?,
                },
                entry,
            });
        }
        if clusters.len() <= max_clusters || resolution == 1 {
            break clusters;
        }
        resolution = (resolution / 2).max(1);
    };
    Ok((resolution, clusters))
}

#[cfg(test)]
fn query_gallery_map_clusters_in_transaction(
    db: &Connection,
    query: &GalleryMapClusterQuery,
    history_id: String,
    revision: u64,
) -> Result<GalleryMapClusterPage> {
    let prefix = query.prefix.trim().trim_matches('/').to_string();
    let prefix_pattern = if prefix.is_empty() {
        "%".to_string()
    } else {
        sqlite_like_prefix_pattern(&format!("{prefix}/"))
    };
    let base_values = sqlite_gallery_map_scope_values(
        &prefix,
        &prefix_pattern,
        query.depth,
        query.media_filter,
        query.captured_from_unix,
        query.captured_until_unix,
        query.viewport,
    )?;
    let (total_entry_count, media_summary) = gallery_map_summary_from_db(
        db,
        &base_values[..6],
        gallery_map_summary_capture_sql(
            query.captured_from_unix.is_some(),
            query.captured_until_unix.is_some(),
        ),
        &query.label_filter,
    )?;
    let (resolution, clusters) = gallery_map_cluster_cells_from_db(
        db,
        &base_values,
        gallery_map_bounded_resolution(
            query.requested_resolution,
            query.viewport,
            query.max_clusters,
        ),
        query.max_clusters,
        &query.label_filter,
    )?;
    let visible_geotagged_count = clusters.iter().map(|cluster| cluster.count).sum();
    Ok(GalleryMapClusterPage {
        history_id,
        revision,
        total_entry_count,
        media_summary,
        visible_geotagged_count,
        resolution,
        clusters,
        summary_status: GallerySummaryRefreshStatus::default(),
    })
}

fn query_gallery_map_cluster_entries_in_transaction(
    db: &Connection,
    query: &GalleryMapClusterEntriesQuery,
    history_id: String,
    revision: u64,
) -> Result<GalleryIndexPage> {
    let prefix = query.prefix.trim().trim_matches('/').to_string();
    let prefix_pattern = if prefix.is_empty() {
        "%".to_string()
    } else {
        sqlite_like_prefix_pattern(&format!("{prefix}/"))
    };
    let mut values = sqlite_gallery_map_scope_values(
        &prefix,
        &prefix_pattern,
        query.depth,
        query.media_filter,
        query.captured_from_unix,
        query.captured_until_unix,
        query.viewport,
    )?;
    let resolution_parameter = values.len() + 1;
    let cell_x_parameter = resolution_parameter + 1;
    let cell_y_parameter = resolution_parameter + 2;
    values.push(Value::Integer(i64::from(query.resolution.max(1))));
    values.push(Value::Integer(i64::from(query.cell_x)));
    values.push(Value::Integer(i64::from(query.cell_y)));
    let (label_sql, label_values) =
        gallery_label_predicates(&query.label_filter, values.len() + 1)?;
    values.extend(label_values.into_iter().map(Value::Text));
    let limit_parameter = values.len() + 1;
    let offset_parameter = limit_parameter + 1;
    let cell_scope = format!(
        "{GALLERY_MAP_SCOPE_SQL}{GALLERY_MAP_OPTIONAL_CAPTURE_SQL}
         AND {GALLERY_MAP_VIEWPORT_SQL}
         AND CAST(gallery_objects.spatial_x * ?{resolution_parameter} AS INTEGER) = ?{cell_x_parameter}
         AND CAST(gallery_objects.spatial_y * ?{resolution_parameter} AS INTEGER) = ?{cell_y_parameter}{label_sql}"
    );
    let summary_sql = format!(
        "SELECT
             COUNT(*),
             COALESCE(SUM(CASE WHEN media_status = 'ready' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_status IS NULL THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_status = 'incomplete' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_type = 'image' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN media_type = 'video' THEN 1 ELSE 0 END), 0),
             COUNT(*)
         FROM gallery_objects
         WHERE {cell_scope}"
    );
    let (total_entry_count, media_summary) =
        db.query_row(&summary_sql, params_from_iter(values.iter()), |row| {
            let count = |index| {
                row.get::<_, i64>(index).and_then(|value| {
                    usize::try_from(value).map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            index,
                            rusqlite::types::Type::Integer,
                            Box::new(error),
                        )
                    })
                })
            };
            Ok((
                count(0)?,
                GalleryIndexMediaSummary {
                    ready_count: count(1)?,
                    pending_count: count(2)?,
                    incomplete_count: count(3)?,
                    image_count: count(4)?,
                    video_count: count(5)?,
                    geotagged_count: count(6)?,
                },
            ))
        })?;
    let page_sql = format!(
        "SELECT
             gallery_objects.key,
             gallery_objects.object_id,
             gallery_objects.manifest_hash,
             manifest_summaries.total_size_bytes,
             manifest_summaries.content_fingerprint,
             media_cache.metadata_json,
             version_indexes.index_json,
             gallery_objects.labels_json,
             gallery_objects.latitude,
             gallery_objects.longitude
         FROM gallery_objects
         LEFT JOIN manifest_summaries
           ON manifest_summaries.manifest_hash = gallery_objects.manifest_hash
         LEFT JOIN media_cache
           ON media_cache.content_fingerprint = manifest_summaries.content_fingerprint
         LEFT JOIN version_indexes
           ON version_indexes.object_id = gallery_objects.object_id
         WHERE {cell_scope}
         ORDER BY gallery_objects.captured_at_unix DESC, gallery_objects.key ASC
         LIMIT ?{limit_parameter} OFFSET ?{offset_parameter}"
    );
    values.push(Value::Integer(
        i64::try_from(query.limit.max(1)).context("gallery map entry limit overflow")?,
    ));
    values.push(Value::Integer(
        i64::try_from(query.offset).context("gallery map entry offset overflow")?,
    ));
    let mut statement = db.prepare(&page_sql)?;
    let rows = statement.query_map(params_from_iter(values), |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<i64>>(3)?,
            row.get::<_, Option<String>>(4)?,
            row.get::<_, Option<Vec<u8>>>(5)?,
            row.get::<_, Option<Vec<u8>>>(6)?,
            row.get::<_, String>(7)?,
            row.get::<_, Option<f64>>(8)?,
            row.get::<_, Option<f64>>(9)?,
        ))
    })?;
    let mut entries = Vec::new();
    for row in rows {
        let (
            key,
            object_id,
            manifest_hash,
            size,
            fingerprint,
            metadata,
            version_index,
            labels_json,
            gallery_latitude,
            gallery_longitude,
        ) = row?;
        entries.push(materialize_gallery_index_entry(GalleryIndexEntrySource {
            key,
            object_id,
            manifest_hash,
            size_bytes: size,
            content_fingerprint: fingerprint,
            metadata_payload: metadata,
            version_index_payload: version_index,
            labels_json,
            gallery_latitude,
            gallery_longitude,
        })?);
    }
    Ok(GalleryIndexPage {
        history_id,
        revision,
        total_entry_count,
        media_summary,
        entries,
    })
}

struct GalleryIndexEntrySource {
    key: String,
    object_id: String,
    manifest_hash: String,
    size_bytes: Option<i64>,
    content_fingerprint: Option<String>,
    metadata_payload: Option<Vec<u8>>,
    version_index_payload: Option<Vec<u8>>,
    labels_json: String,
    gallery_latitude: Option<f64>,
    gallery_longitude: Option<f64>,
}

fn materialize_gallery_index_entry(
    GalleryIndexEntrySource {
        key,
        object_id,
        manifest_hash,
        size_bytes,
        content_fingerprint,
        metadata_payload,
        version_index_payload,
        labels_json,
        gallery_latitude,
        gallery_longitude,
    }: GalleryIndexEntrySource,
) -> Result<GalleryIndexEntry> {
    let size_bytes = size_bytes
        .map(|value| u64::try_from(value).context("negative gallery entry size in sqlite"))
        .transpose()?;
    let gallery_gps = match (gallery_latitude, gallery_longitude) {
        (Some(latitude), Some(longitude))
            if latitude.is_finite()
                && (-90.0..=90.0).contains(&latitude)
                && longitude.is_finite()
                && (-180.0..=180.0).contains(&longitude) =>
        {
            Some(MediaGpsCoordinates {
                latitude,
                longitude,
            })
        }
        _ => None,
    };
    let mut media_metadata = metadata_payload
        .and_then(|payload| serde_json::from_slice::<CachedMediaMetadata>(&payload).ok())
        .and_then(|metadata| current_media_cache_metadata(Some(metadata)));
    if let (Some(gallery_gps), Some(metadata)) = (&gallery_gps, media_metadata.as_mut()) {
        metadata.gps = Some(gallery_gps.clone());
    }
    let modified_at_unix =
        version_created_at_unix_from_payload(version_index_payload.as_deref(), &manifest_hash)?;
    let labels = decode_gallery_labels(&labels_json)?;
    Ok(GalleryIndexEntry {
        key,
        object_id,
        manifest_hash,
        size_bytes,
        modified_at_unix,
        content_fingerprint,
        media_metadata,
        gps_override: gallery_gps,
        labels,
    })
}

fn query_gallery_entry_from_db(
    db: &Connection,
    key: &str,
    scope: &GalleryDeltaScope,
) -> Result<Option<GalleryIndexEntry>> {
    // Filtering here rather than against the change log is what makes labelling
    // a photo `private` reach the client as a removal: the entry stops
    // resolving, and the caller falls through to its removal branch.
    let (label_sql, label_values) = gallery_label_predicates(&scope.label_filter, 2)?;
    let mut values = vec![Value::Text(key.to_string())];
    values.extend(label_values.into_iter().map(Value::Text));
    let row = db
        .query_row(
            &format!(
                "SELECT
                 gallery_objects.key,
                 gallery_objects.object_id,
                 gallery_objects.manifest_hash,
                 manifest_summaries.total_size_bytes,
                 manifest_summaries.content_fingerprint,
                 media_cache.metadata_json,
                 version_indexes.index_json,
                 gallery_objects.media_type,
                 gallery_objects.latitude,
                 gallery_objects.longitude,
                 gallery_objects.labels_json
             FROM gallery_objects
             LEFT JOIN manifest_summaries
               ON manifest_summaries.manifest_hash = gallery_objects.manifest_hash
             LEFT JOIN media_cache
               ON media_cache.content_fingerprint = manifest_summaries.content_fingerprint
             LEFT JOIN version_indexes
               ON version_indexes.object_id = gallery_objects.object_id
             WHERE gallery_objects.key = ?1
               AND gallery_objects.inferred_media_type IS NOT NULL{label_sql}"
            ),
            params_from_iter(values),
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<Vec<u8>>>(5)?,
                    row.get::<_, Option<Vec<u8>>>(6)?,
                    row.get::<_, Option<String>>(7)?,
                    row.get::<_, Option<f64>>(8)?,
                    row.get::<_, Option<f64>>(9)?,
                    row.get::<_, String>(10)?,
                ))
            },
        )
        .optional()?;
    row.filter(
        |(key, _, _, _, _, _, _, media_type, latitude, longitude, _)| {
            gallery_entry_matches_delta_scope(
                key,
                media_type.as_deref(),
                *latitude,
                *longitude,
                scope,
            )
        },
    )
    .map(
        |(
            key,
            object_id,
            manifest_hash,
            size,
            fingerprint,
            metadata,
            versions,
            _,
            latitude,
            longitude,
            labels_json,
        )| {
            materialize_gallery_index_entry(GalleryIndexEntrySource {
                key,
                object_id,
                manifest_hash,
                size_bytes: size,
                content_fingerprint: fingerprint,
                metadata_payload: metadata,
                version_index_payload: versions,
                labels_json,
                gallery_latitude: latitude,
                gallery_longitude: longitude,
            })
        },
    )
    .transpose()
}

fn gallery_entry_matches_delta_scope(
    key: &str,
    media_type: Option<&str>,
    latitude: Option<f64>,
    longitude: Option<f64>,
    scope: &GalleryDeltaScope,
) -> bool {
    let prefix = scope.prefix.trim().trim_matches('/');
    let relative_key = if prefix.is_empty() {
        Some(key)
    } else if key == prefix {
        Some("")
    } else {
        key.strip_prefix(prefix)
            .and_then(|suffix| suffix.strip_prefix('/'))
    };
    let Some(relative_key) = relative_key else {
        return false;
    };
    let relative_depth = if relative_key.is_empty() {
        0
    } else {
        relative_key.bytes().filter(|byte| *byte == b'/').count() + 1
    };
    if relative_depth > scope.depth {
        return false;
    }
    let media_matches = match scope.media_filter {
        super::GalleryIndexMediaFilter::All => true,
        super::GalleryIndexMediaFilter::Image => media_type == Some("image"),
        super::GalleryIndexMediaFilter::Video => media_type == Some("video"),
    };
    if !media_matches {
        return false;
    }
    let Some(viewport) = scope.viewport else {
        return true;
    };
    let (Some(latitude), Some(longitude)) = (latitude, longitude) else {
        return false;
    };
    let longitude_matches = if viewport.west <= viewport.east {
        (viewport.west..=viewport.east).contains(&longitude)
    } else {
        longitude >= viewport.west || longitude <= viewport.east
    };
    (viewport.south..=viewport.north).contains(&latitude) && longitude_matches
}

fn current_gallery_revision_from_db(db: &Connection) -> Result<u64> {
    let raw = db.query_row(
        "SELECT value FROM metadata_meta WHERE key = 'gallery_revision'",
        [],
        |row| row.get::<_, String>(0),
    )?;
    raw.parse::<u64>()
        .with_context(|| format!("invalid persisted gallery revision: {raw}"))
}

/// Returns the most recent retained mutation that can affect a gallery map scope. Query tokens
/// use this scoped revision rather than the library-wide revision so media ingestion elsewhere in
/// a library does not repeatedly invalidate an open cluster or its pagination.
fn current_gallery_scope_revision_from_db(
    db: &Connection,
    prefix: &str,
    depth: usize,
) -> Result<u64> {
    let prefix_pattern = if prefix.is_empty() {
        "%".to_string()
    } else {
        sqlite_like_prefix_pattern(&format!("{prefix}/"))
    };
    let depth = i64::try_from(depth).context("gallery map scope depth overflow")?;
    let revision = db.query_row(
        "SELECT COALESCE(MAX(revision), 0)
         FROM gallery_changes
         WHERE (?1 = '' OR gallery_changes.key = ?1 OR gallery_changes.key LIKE ?2 ESCAPE '\\')
           AND CASE
               WHEN ?1 = '' THEN CASE
                   WHEN trim(gallery_changes.key, '/') = '' THEN 0
                   ELSE length(trim(gallery_changes.key, '/'))
                        - length(replace(trim(gallery_changes.key, '/'), '/', '')) + 1
               END
               WHEN gallery_changes.key = ?1 THEN 0
               ELSE length(substr(gallery_changes.key, length(?1) + 2))
                    - length(replace(substr(gallery_changes.key, length(?1) + 2), '/', '')) + 1
           END <= ?3",
        params![prefix, prefix_pattern, depth],
        |row| row.get::<_, i64>(0),
    )?;
    u64::try_from(revision).context("gallery map scope revision was negative")
}

fn current_gallery_history_id_from_db(db: &Connection) -> Result<String> {
    let history_id = db.query_row(
        "SELECT value FROM metadata_meta WHERE key = 'gallery_history_id'",
        [],
        |row| row.get::<_, String>(0),
    )?;
    Uuid::parse_str(&history_id)
        .with_context(|| format!("invalid persisted gallery history id: {history_id}"))?;
    Ok(history_id)
}

fn query_gallery_delta_from_db(
    db: &Connection,
    history_id: &str,
    since_revision: u64,
    limit: usize,
    scope: &GalleryDeltaScope,
) -> Result<std::result::Result<GalleryDeltaPage, GalleryDeltaCursorError>> {
    let transaction = db.unchecked_transaction()?;
    let page =
        query_gallery_delta_in_transaction(&transaction, history_id, since_revision, limit, scope)?;
    transaction.commit()?;
    Ok(page)
}

fn query_gallery_delta_in_transaction(
    db: &Connection,
    history_id: &str,
    since_revision: u64,
    limit: usize,
    scope: &GalleryDeltaScope,
) -> Result<std::result::Result<GalleryDeltaPage, GalleryDeltaCursorError>> {
    let current_history_id = current_gallery_history_id_from_db(db)?;
    let current_revision = current_gallery_revision_from_db(db)?;
    if history_id != current_history_id {
        return Ok(Err(GalleryDeltaCursorError::HistoryMismatch {
            history_id: current_history_id,
            current_revision,
        }));
    }
    if since_revision > current_revision {
        return Ok(Err(GalleryDeltaCursorError::Ahead {
            history_id: current_history_id,
            current_revision,
        }));
    }
    let oldest_revision = db
        .query_row("SELECT MIN(revision) FROM gallery_changes", [], |row| {
            row.get::<_, Option<u64>>(0)
        })?
        .unwrap_or(current_revision.saturating_add(1));
    if since_revision.saturating_add(1) < oldest_revision {
        return Ok(Err(GalleryDeltaCursorError::Expired {
            history_id: current_history_id,
            current_revision,
        }));
    }

    let sql_limit =
        i64::try_from(limit.saturating_add(1)).context("gallery delta limit overflow")?;
    let mut statement = db.prepare(
        "SELECT
             revision,
             key,
             previous_inferred_media_type,
             previous_media_type,
             previous_latitude,
             previous_longitude,
             previous_labels_json
         FROM gallery_changes
         WHERE revision > ?1
         ORDER BY revision ASC
         LIMIT ?2",
    )?;
    let rows = statement.query_map(params![since_revision, sql_limit], |row| {
        Ok((
            row.get::<_, u64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, Option<f64>>(4)?,
            row.get::<_, Option<f64>>(5)?,
            row.get::<_, String>(6)?,
        ))
    })?;
    let mut raw_changes = rows.collect::<std::result::Result<Vec<_>, _>>()?;
    let has_more = raw_changes.len() > limit;
    raw_changes.truncate(limit);
    let next_revision = raw_changes
        .last()
        .map(|(revision, ..)| *revision)
        .unwrap_or(current_revision);
    let mut changes = Vec::with_capacity(raw_changes.len());
    for (
        _revision,
        key,
        previous_inferred_media_type,
        previous_media_type,
        previous_latitude,
        previous_longitude,
        previous_labels_json,
    ) in raw_changes
    {
        let entry = query_gallery_entry_from_db(db, &key, scope)?;
        if entry.is_some() {
            changes.push(GalleryDeltaChange {
                key,
                kind: GalleryDeltaKind::Upsert,
                entry,
            });
        } else if previous_inferred_media_type.is_some()
            && gallery_entry_matches_delta_scope(
                &key,
                previous_media_type.as_deref(),
                previous_latitude,
                previous_longitude,
                scope,
            )
            && gallery_label_filter_matches_json(&previous_labels_json, &scope.label_filter)?
        {
            changes.push(GalleryDeltaChange {
                key,
                kind: GalleryDeltaKind::Removal,
                entry: None,
            });
        }
    }
    Ok(Ok(GalleryDeltaPage {
        history_id: current_history_id,
        next_revision,
        has_more,
        changes,
    }))
}

async fn open_sqlite_writer_connection(metadata_db_path: &Path) -> Result<TokioConnection> {
    let connection = TokioConnection::open(metadata_db_path)
        .await
        .with_context(|| format!("failed to open {}", metadata_db_path.display()))?;
    connection
        .call(|db| init_metadata_db(db))
        .await
        .map_err(map_tokio_rusqlite_error)
        .with_context(|| format!("failed to initialize {}", metadata_db_path.display()))?;
    Ok(connection)
}

async fn open_sqlite_reader_connection(metadata_db_path: &Path) -> Result<TokioConnection> {
    let connection = TokioConnection::open(metadata_db_path)
        .await
        .with_context(|| format!("failed to open {}", metadata_db_path.display()))?;
    connection
        .call(configure_read_only_metadata_db_connection)
        .await
        .map_err(map_tokio_rusqlite_error)
        .with_context(|| {
            format!(
                "failed to configure sqlite read connection for {}",
                metadata_db_path.display()
            )
        })?;
    Ok(connection)
}

fn sqlite_read_connection_count() -> usize {
    common::legacy_compatibility::var("BERRYKEEP_SQLITE_READ_CONNECTIONS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .map(|value| value.max(1))
        .unwrap_or(DEFAULT_SQLITE_READ_CONNECTION_COUNT)
}

fn map_tokio_rusqlite_error<E: Into<anyhow::Error>>(
    error: tokio_rusqlite::Error<E>,
) -> anyhow::Error {
    match error {
        tokio_rusqlite::Error::ConnectionClosed => {
            anyhow!("sqlite metadata connection closed unexpectedly")
        }
        tokio_rusqlite::Error::Close((_, err)) => err.into(),
        tokio_rusqlite::Error::Error(err) => err.into(),
        _ => anyhow!("sqlite metadata worker returned an unsupported error variant"),
    }
}

fn upsert_version_index_head_projection(
    db: &Connection,
    projection: &VersionIndexHeadProjection,
) -> Result<()> {
    db.execute(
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
        params![
            projection.object_id.as_str(),
            projection.head_version_id.as_deref(),
            projection.head_manifest_hash.as_deref(),
            projection.logical_path.as_deref(),
            projection.removed_at_unix.map(u64_to_i64).transpose()?,
            projection.restore_source_path.as_deref(),
            projection.restore_source_object_id.as_deref(),
            projection.restore_version_id.as_deref(),
            projection.moved_source_object_id.as_deref(),
        ],
    )?;
    Ok(())
}

fn insert_version_index_head_projection_if_missing(
    db: &Connection,
    projection: &VersionIndexHeadProjection,
) -> Result<()> {
    // The backfill may race a normal version-index write or a deletion. Only
    // insert while the source index still exists and never replace a row a
    // normal write has already brought up to date.
    db.execute(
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
        params![
            projection.object_id.as_str(),
            projection.head_version_id.as_deref(),
            projection.head_manifest_hash.as_deref(),
            projection.logical_path.as_deref(),
            projection.removed_at_unix.map(u64_to_i64).transpose()?,
            projection.restore_source_path.as_deref(),
            projection.restore_source_object_id.as_deref(),
            projection.restore_version_id.as_deref(),
            projection.moved_source_object_id.as_deref(),
        ],
    )?;
    Ok(())
}

#[async_trait]
impl MetadataStore for SqliteMetadataStore {
    async fn object_id_backfill_needed(&self) -> Result<bool> {
        self.read(|db| {
            Ok(db
                .query_row(
                    "SELECT 1 FROM metadata_meta WHERE key = ?1",
                    params![OBJECT_ID_BACKFILL_KEY],
                    |_row| Ok(()),
                )
                .optional()?
                .is_none())
        })
        .await
    }

    async fn mark_object_id_backfill_complete(&self) -> Result<()> {
        self.write_tx(|db| {
            db.execute(
                "INSERT INTO metadata_meta(key, value) VALUES(?1, 'complete')
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![OBJECT_ID_BACKFILL_KEY],
            )?;
            Ok(())
        })
        .await
    }

    async fn gallery_sidecar_labels_backfill_needed(&self) -> Result<bool> {
        self.read(|db| {
            Ok(db
                .query_row(
                    "SELECT 1 FROM metadata_meta WHERE key = ?1",
                    params![GALLERY_SIDECAR_LABEL_BACKFILL_KEY],
                    |_row| Ok(()),
                )
                .optional()?
                .is_none())
        })
        .await
    }

    async fn mark_gallery_sidecar_labels_backfill_complete(&self) -> Result<()> {
        self.write_tx(|db| {
            db.execute(
                "INSERT INTO metadata_meta(key, value) VALUES(?1, 'complete')
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![GALLERY_SIDECAR_LABEL_BACKFILL_KEY],
            )?;
            Ok(())
        })
        .await
    }

    async fn gallery_sidecar_gps_backfill_needed(&self) -> Result<bool> {
        self.read(|db| {
            Ok(db
                .query_row(
                    "SELECT 1 FROM metadata_meta WHERE key = ?1",
                    params![GALLERY_SIDECAR_GPS_BACKFILL_KEY],
                    |_row| Ok(()),
                )
                .optional()?
                .is_none())
        })
        .await
    }

    async fn mark_gallery_sidecar_gps_backfill_complete(&self) -> Result<()> {
        self.write_tx(|db| {
            db.execute(
                "INSERT INTO metadata_meta(key, value) VALUES(?1, 'complete')
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![GALLERY_SIDECAR_GPS_BACKFILL_KEY],
            )?;
            Ok(())
        })
        .await
    }

    async fn load_current_state(&self) -> Result<CurrentState> {
        self.read(|db| load_current_state_from_db(db)).await
    }

    async fn get_current_object(&self, key: &str) -> Result<Option<CurrentObjectEntry>> {
        let key = key.to_string();
        self.read(move |db| {
            db.query_row(
                "SELECT manifest_hash, object_id FROM current_objects WHERE key = ?1",
                params![key],
                |row| {
                    Ok(CurrentObjectEntry {
                        manifest_hash: row.get(0)?,
                        object_id: row.get(1)?,
                    })
                },
            )
            .optional()
            .context("failed to query current object")
        })
        .await
    }

    async fn upsert_current_object(&self, key: &str, entry: &CurrentObjectEntry) -> Result<()> {
        let key = key.to_string();
        let entry = entry.clone();
        self.write_tx(move |db| {
            db.execute(
                "INSERT INTO current_objects (key, manifest_hash, object_id)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(key) DO UPDATE SET
                    manifest_hash = excluded.manifest_hash,
                    object_id = excluded.object_id",
                params![key, entry.manifest_hash, entry.object_id],
            )?;
            upsert_gallery_object(db, &key, &entry)
        })
        .await
    }

    async fn remove_current_object(&self, key: &str) -> Result<()> {
        let key = key.to_string();
        self.write_tx(move |db| {
            db.execute("DELETE FROM current_objects WHERE key = ?1", params![key])?;
            db.execute("DELETE FROM gallery_objects WHERE key = ?1", params![key])?;
            Ok(())
        })
        .await
    }

    async fn set_gallery_object_labels(&self, key: &str, labels: &[String]) -> Result<()> {
        let key = key.to_string();
        let labels_json = encode_gallery_labels(labels)?;
        self.write_tx(move |db| {
            db.execute(
                "UPDATE gallery_objects SET labels_json = ?2 WHERE key = ?1",
                params![key, labels_json],
            )?;
            Ok(())
        })
        .await
    }

    async fn set_gallery_object_sidecar_gps(
        &self,
        key: &str,
        location: Option<XmpGeoLocation>,
    ) -> Result<()> {
        let key = key.to_string();
        self.write_tx(move |db| {
            let Some((
                manifest_hash,
                existing_latitude,
                existing_longitude,
                existing_inferred_by_berrykeep,
            )) = db
                .query_row(
                    "SELECT manifest_hash, sidecar_latitude, sidecar_longitude,
                            sidecar_inferred_by_berrykeep
                     FROM gallery_objects WHERE key = ?1",
                    params![key],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<f64>>(1)?,
                            row.get::<_, Option<f64>>(2)?,
                            row.get::<_, i64>(3)?,
                        ))
                    },
                )
                .optional()?
            else {
                return Ok(());
            };
            let latitude = location.as_ref().map(|location| location.latitude);
            let longitude = location.as_ref().map(|location| location.longitude);
            let inferred_by_berrykeep = i64::from(
                location
                    .as_ref()
                    .is_some_and(|location| location.inferred_by_berrykeep),
            );
            if existing_latitude == latitude
                && existing_longitude == longitude
                && existing_inferred_by_berrykeep == inferred_by_berrykeep
            {
                return Ok(());
            }
            db.execute(
                "UPDATE gallery_objects
                 SET sidecar_latitude = ?2, sidecar_longitude = ?3,
                     sidecar_inferred_by_berrykeep = ?4
                 WHERE key = ?1",
                params![key, latitude, longitude, inferred_by_berrykeep],
            )?;
            refresh_gallery_objects_for_manifest(db, &manifest_hash)
        })
        .await
    }

    async fn gallery_object_labels_by_key(
        &self,
        keys: &[String],
    ) -> Result<HashMap<String, Vec<String>>> {
        const LABEL_LOOKUP_CHUNK_SIZE: usize = 500;
        let keys = keys.to_vec();
        self.read(move |db| {
            let mut labels_by_key = HashMap::new();
            for keys in keys.chunks(LABEL_LOOKUP_CHUNK_SIZE) {
                if keys.is_empty() {
                    continue;
                }
                let placeholders = (1..=keys.len())
                    .map(|index| format!("?{index}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!(
                    "SELECT key, labels_json FROM gallery_objects WHERE key IN ({placeholders})"
                );
                let mut statement = db.prepare(&sql)?;
                let rows = statement.query_map(params_from_iter(keys.iter()), |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?;
                for row in rows {
                    let (key, labels_json) = row?;
                    labels_by_key.insert(key, decode_gallery_labels(&labels_json)?);
                }
            }
            Ok(labels_by_key)
        })
        .await
    }

    async fn gallery_object_gps_by_key(
        &self,
        keys: &[String],
    ) -> Result<HashMap<String, MediaGpsCoordinates>> {
        const GPS_LOOKUP_CHUNK_SIZE: usize = 500;
        let keys = keys.to_vec();
        self.read(move |db| {
            let mut gps_by_key = HashMap::new();
            for keys in keys.chunks(GPS_LOOKUP_CHUNK_SIZE) {
                if keys.is_empty() {
                    continue;
                }
                let placeholders = (1..=keys.len())
                    .map(|index| format!("?{index}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!(
                    "SELECT key, latitude, longitude FROM gallery_objects WHERE key IN ({placeholders})"
                );
                let mut statement = db.prepare(&sql)?;
                let rows = statement.query_map(params_from_iter(keys.iter()), |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<f64>>(1)?,
                        row.get::<_, Option<f64>>(2)?,
                    ))
                })?;
                for row in rows {
                    let (key, latitude, longitude) = row?;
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
        })
        .await
    }

    async fn query_gallery_index(
        &self,
        query: &GalleryIndexQuery,
    ) -> Result<Option<GalleryIndexPage>> {
        let query = query.clone();
        self.read(move |db| query_gallery_index_from_db(db, &query).map(Some))
            .await
    }

    async fn query_gallery_map_clusters(
        &self,
        query: &GalleryMapClusterQuery,
    ) -> Result<Option<GalleryMapClusterPage>> {
        let scope = GallerySummaryScope {
            prefix: query.prefix.trim().trim_matches('/').to_string(),
            depth: query.depth,
            media_filter: query.media_filter,
            captured_from_unix: query.captured_from_unix,
            captured_until_unix: query.captured_until_unix,
            label_filter: query.label_filter.clone(),
        };
        let cached_summary = self.gallery_map_summary_cache.cached(&scope);
        let cluster_query = query.clone();
        let (history_id, cache_revision, revision, resolution, visible_geotagged_count, clusters) =
            self.read(move |db| query_gallery_map_cluster_cells_from_db(db, &cluster_query))
                .await?;

        let (total_entry_count, media_summary, summary_status) = self
            .gallery_map_summary(scope, &history_id, cache_revision, cached_summary)
            .await?;

        Ok(Some(GalleryMapClusterPage {
            history_id,
            revision,
            total_entry_count,
            media_summary,
            visible_geotagged_count,
            resolution,
            clusters,
            summary_status,
        }))
    }

    async fn query_gallery_map_cluster_entries(
        &self,
        query: &GalleryMapClusterEntriesQuery,
    ) -> Result<Option<GalleryIndexPage>> {
        let query = query.clone();
        self.read(move |db| query_gallery_map_cluster_entries_from_db(db, &query).map(Some))
            .await
    }

    async fn query_gallery_delta(
        &self,
        history_id: &str,
        since_revision: u64,
        limit: usize,
        scope: &GalleryDeltaScope,
    ) -> Result<Option<std::result::Result<GalleryDeltaPage, GalleryDeltaCursorError>>> {
        let history_id = history_id.to_string();
        let scope = scope.clone();
        self.read(move |db| {
            query_gallery_delta_from_db(db, &history_id, since_revision, limit, &scope).map(Some)
        })
        .await
    }

    async fn count_current_objects(&self) -> Result<usize> {
        self.read(|db| {
            let count: i64 =
                db.query_row("SELECT COUNT(*) FROM current_objects", [], |row| row.get(0))?;
            Ok(usize::try_from(count).unwrap_or(0))
        })
        .await
    }

    async fn list_current_object_keys(&self) -> Result<Vec<String>> {
        self.read(|db| {
            let mut stmt = db.prepare("SELECT key FROM current_objects")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            let mut keys = Vec::new();
            for row in rows {
                keys.push(row?);
            }
            Ok(keys)
        })
        .await
    }

    async fn has_current_object_descendants(&self, directory_key: &str) -> Result<bool> {
        let upper = super::directory_descendant_upper_bound(directory_key)?;
        let lower = directory_key.to_owned();
        self.read(move |db| {
            Ok(db.query_row(
                "SELECT EXISTS(SELECT 1 FROM current_objects WHERE key > ?1 AND key < ?2)",
                params![lower, upper],
                |row| row.get::<_, bool>(0),
            )?)
        })
        .await
    }

    async fn list_keys_for_object_id(&self, object_id: &str) -> Result<Vec<String>> {
        let object_id = object_id.to_string();
        self.read(move |db| {
            let mut stmt = db.prepare("SELECT key FROM current_objects WHERE object_id = ?1")?;
            let rows = stmt.query_map(params![object_id], |row| row.get::<_, String>(0))?;
            let mut keys = Vec::new();
            for row in rows {
                keys.push(row?);
            }
            Ok(keys)
        })
        .await
    }

    async fn content_repair_pending(&self, manifest_hash: &str) -> Result<bool> {
        let hash = manifest_hash.to_string();
        self.read(move |db| {
            Ok(db.query_row(
                "SELECT EXISTS(SELECT 1 FROM content_repair_tasks WHERE manifest_hash=?1)",
                params![hash],
                |row| row.get(0),
            )?)
        })
        .await
    }

    async fn load_content_repair_tasks(&self) -> Result<Vec<ContentRepairTask>> {
        let (tasks, invalid_tasks) = self
            .read(|db| {
                let mut statement = db.prepare(
                    "SELECT manifest_hash, CAST(task_json AS BLOB) FROM content_repair_tasks
                     ORDER BY manifest_hash",
                )?;
                let mut rows = statement.query([])?;
                let mut tasks = Vec::new();
                let mut invalid_tasks = Vec::new();
                while let Some(row) = rows.next()? {
                    let manifest_hash = row.get::<_, String>(0)?;
                    let task_json = row.get::<_, Vec<u8>>(1)?;
                    if let Some(task) = decode_content_repair_task(&manifest_hash, &task_json) {
                        tasks.push(task);
                    } else {
                        invalid_tasks.push((manifest_hash, task_json));
                    }
                }
                Ok((tasks, invalid_tasks))
            })
            .await?;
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
        let hashes = manifest_hashes.to_vec();
        let (tasks, invalid_tasks) = self
            .read(move |db| {
                let mut tasks = Vec::<ContentRepairTask>::new();
                let mut invalid_tasks = Vec::new();
                for batch in hashes.chunks(CONTENT_REPAIR_TASK_QUERY_BATCH_SIZE) {
                    let placeholders = std::iter::repeat_n("?", batch.len())
                        .collect::<Vec<_>>()
                        .join(", ");
                    let statement = format!(
                        "SELECT manifest_hash, CAST(task_json AS BLOB) FROM content_repair_tasks \
                     WHERE manifest_hash IN ({placeholders}) ORDER BY manifest_hash"
                    );
                    let mut statement = db.prepare(&statement)?;
                    let mut rows = statement.query(params_from_iter(batch.iter()))?;
                    while let Some(row) = rows.next()? {
                        let manifest_hash = row.get::<_, String>(0)?;
                        let task_json = row.get::<_, Vec<u8>>(1)?;
                        if let Some(task) = decode_content_repair_task(&manifest_hash, &task_json) {
                            tasks.push(task);
                        } else {
                            invalid_tasks.push((manifest_hash, task_json));
                        }
                    }
                }
                tasks.sort_by(|left, right| {
                    left.reference
                        .manifest_hash
                        .cmp(&right.reference.manifest_hash)
                });
                Ok((tasks, invalid_tasks))
            })
            .await?;
        self.discard_invalid_content_repair_tasks(invalid_tasks)
            .await?;
        Ok(tasks)
    }

    async fn content_repair_task_hashes(&self) -> Result<Vec<String>> {
        self.read(|db| {
            let mut statement = db
                .prepare("SELECT manifest_hash FROM content_repair_tasks ORDER BY manifest_hash")?;
            let mut rows = statement.query([])?;
            let mut hashes = Vec::new();
            while let Some(row) = rows.next()? {
                hashes.push(row.get(0)?);
            }
            Ok(hashes)
        })
        .await
    }

    async fn due_content_repair_task_hashes(
        &self,
        now_unix: u64,
        source_fingerprint: &str,
        limit: usize,
    ) -> Result<Vec<String>> {
        let source_change_retry_before_unix = i64::try_from(
            now_unix.saturating_sub(CONTENT_REPAIR_SOURCE_CHANGE_MIN_RETRY_INTERVAL_SECS),
        )
        .expect("source retry timestamp cannot exceed the current timestamp");
        let now_unix = i64::try_from(now_unix).context("repair task due timestamp overflow")?;
        let source_fingerprint = source_fingerprint.to_string();
        let limit = limit.max(1);
        self.read(move |db| {
            let mut statement = db.prepare(
                "SELECT manifest_hash FROM content_repair_tasks
                 WHERE next_attempt_unix <= ?1
                 ORDER BY next_attempt_unix ASC, manifest_hash ASC
                 LIMIT ?2",
            )?;
            let mut rows = statement.query(params![
                now_unix,
                i64::try_from(limit).context("repair task query limit overflow")?
            ])?;
            let mut hashes = Vec::new();
            let mut seen = HashSet::new();
            while let Some(row) = rows.next()? {
                let hash = row.get::<_, String>(0)?;
                seen.insert(hash.clone());
                hashes.push(hash);
            }
            drop(rows);
            drop(statement);

            // A source topology change deliberately caps ordinary backoff at
            // the minimum interval. Flapping peers can therefore trigger one
            // attempt per interval; the last-attempt range keeps that rate
            // limit indexed.
            if hashes.len() < limit {
                let remaining = i64::try_from(limit.saturating_sub(hashes.len()))
                    .context("repair task query limit overflow")?;
                let mut statement = db.prepare(
                    "SELECT manifest_hash FROM content_repair_tasks
                     WHERE source_fingerprint <> ?1 AND last_attempt_unix <= ?2
                     ORDER BY last_attempt_unix ASC, manifest_hash ASC LIMIT ?3",
                )?;
                let mut rows = statement.query(params![
                    source_fingerprint,
                    source_change_retry_before_unix,
                    remaining
                ])?;
                while let Some(row) = rows.next()? {
                    let hash = row.get::<_, String>(0)?;
                    if seen.insert(hash.clone()) {
                        hashes.push(hash);
                    }
                }
            }
            Ok(hashes)
        })
        .await
    }

    async fn persist_content_repair_task(&self, task: &ContentRepairTask) -> Result<()> {
        let hash = task.reference.manifest_hash.clone();
        let next_attempt_unix =
            i64::try_from(task.next_attempt_unix).context("repair task timestamp overflow")?;
        let last_attempt_unix =
            i64::try_from(task.last_attempt_unix).context("repair task timestamp overflow")?;
        let source_fingerprint = task.source_fingerprint.clone();
        let payload = serde_json::to_vec(task)?;
        self.write_tx(move |db| {
            db.execute(
                "INSERT INTO content_repair_tasks (
                     manifest_hash, next_attempt_unix, last_attempt_unix, source_fingerprint, task_json
                 ) VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(manifest_hash) DO UPDATE SET
                     next_attempt_unix=excluded.next_attempt_unix,
                     last_attempt_unix=excluded.last_attempt_unix,
                     source_fingerprint=excluded.source_fingerprint,
                     task_json=excluded.task_json",
                params![
                    hash,
                    next_attempt_unix,
                    last_attempt_unix,
                    source_fingerprint,
                    payload
                ],
            )?;
            Ok(())
        })
        .await
    }

    async fn delete_content_repair_task(&self, manifest_hash: &str) -> Result<()> {
        let hash = manifest_hash.to_string();
        self.write_tx(move |db| {
            db.execute(
                "DELETE FROM content_repair_tasks WHERE manifest_hash=?1",
                params![hash],
            )?;
            Ok(())
        })
        .await
    }

    async fn load_repair_attempts(
        &self,
    ) -> Result<std::collections::HashMap<String, RepairAttemptRecord>> {
        self.read(|db| {
            let mut stmt = db.prepare(
                "SELECT subject, attempts, last_failure_unix, key_version
                 FROM repair_attempts",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    RepairAttemptRecord {
                        attempts: row.get::<_, u32>(1)?,
                        last_failure_unix: row.get::<_, u64>(2)?,
                        key_version: row.get::<_, u8>(3)?,
                    },
                ))
            })?;

            let mut attempts = std::collections::HashMap::new();
            for row in rows {
                let (subject, record) = row?;
                attempts.insert(subject, record);
            }
            Ok(attempts)
        })
        .await
    }

    async fn persist_repair_attempts(
        &self,
        attempts: &std::collections::HashMap<String, RepairAttemptRecord>,
    ) -> Result<()> {
        let attempts = attempts.clone();
        self.write_tx(move |db| {
            db.execute("DELETE FROM repair_attempts", [])?;
            let mut stmt = db.prepare(
                "INSERT INTO repair_attempts (subject, attempts, last_failure_unix, key_version)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for (subject, record) in attempts {
                stmt.execute(params![
                    subject,
                    record.attempts,
                    u64_to_i64(record.last_failure_unix)?,
                    record.key_version,
                ])?;
            }
            Ok(())
        })
        .await
    }

    async fn list_repair_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<RepairRunRecord>> {
        self.read(move |db| {
            let mut query =
                String::from("SELECT record_json\n             FROM repair_run_history");
            let mut conditions = Vec::new();
            if finished_since_unix.is_some() {
                conditions.push("finished_at_unix >= ?1");
            }
            if !conditions.is_empty() {
                query.push_str(" WHERE ");
                query.push_str(&conditions.join(" AND "));
            }
            query.push_str(" ORDER BY finished_at_unix DESC, run_id DESC");
            if limit.is_some() {
                query.push_str(" LIMIT ?");
                query.push_str(if finished_since_unix.is_some() {
                    "2"
                } else {
                    "1"
                });
            }

            let mut stmt = db.prepare(&query)?;
            let mut records = Vec::new();
            match (finished_since_unix, limit) {
                (Some(finished_since_unix), Some(limit)) => {
                    let rows = stmt.query_map(
                        params![u64_to_i64(finished_since_unix)?, usize_to_i64(limit)?],
                        |row| row.get::<_, Vec<u8>>(0),
                    )?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<RepairRunRecord>(&payload)
                                .context("invalid repair run history record in sqlite")?,
                        );
                    }
                }
                (Some(finished_since_unix), None) => {
                    let rows = stmt
                        .query_map(params![u64_to_i64(finished_since_unix)?], |row| {
                            row.get::<_, Vec<u8>>(0)
                        })?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<RepairRunRecord>(&payload)
                                .context("invalid repair run history record in sqlite")?,
                        );
                    }
                }
                (None, Some(limit)) => {
                    let rows = stmt.query_map(params![usize_to_i64(limit)?], |row| {
                        row.get::<_, Vec<u8>>(0)
                    })?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<RepairRunRecord>(&payload)
                                .context("invalid repair run history record in sqlite")?,
                        );
                    }
                }
                (None, None) => {
                    let rows = stmt.query_map([], |row| row.get::<_, Vec<u8>>(0))?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<RepairRunRecord>(&payload)
                                .context("invalid repair run history record in sqlite")?,
                        );
                    }
                }
            }

            Ok(records)
        })
        .await
    }

    async fn persist_repair_run_record(&self, record: &RepairRunRecord) -> Result<()> {
        let payload = serde_json::to_vec_pretty(record)?;
        let run_id = record.run_id.clone();
        let finished_at_unix = record.finished_at_unix;
        self.write(move |db| {
            db.execute(
                "INSERT INTO repair_run_history (run_id, finished_at_unix, record_json)\n             VALUES (?1, ?2, ?3)\n             ON CONFLICT(run_id) DO UPDATE SET\n                 finished_at_unix = excluded.finished_at_unix,\n                 record_json = excluded.record_json",
                params![run_id, u64_to_i64(finished_at_unix)?, payload],
            )?;
            Ok(())
        })
        .await
    }

    async fn prune_repair_run_history_before(&self, finished_before_unix: u64) -> Result<()> {
        self.write(move |db| {
            db.execute(
                "DELETE FROM repair_run_history\n             WHERE finished_at_unix < ?1",
                params![u64_to_i64(finished_before_unix)?],
            )?;
            Ok(())
        })
        .await
    }

    async fn list_manual_repair_action_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<ManualRepairActionRunRecord>> {
        self.read(move |db| {
            let mut query = String::from(
                "SELECT record_json\n             FROM manual_repair_action_run_history",
            );
            let mut conditions = Vec::new();
            if finished_since_unix.is_some() {
                conditions.push("finished_at_unix >= ?1");
            }
            if !conditions.is_empty() {
                query.push_str(" WHERE ");
                query.push_str(&conditions.join(" AND "));
            }
            query.push_str(" ORDER BY finished_at_unix DESC, run_id DESC");
            if limit.is_some() {
                query.push_str(" LIMIT ?");
                query.push_str(if finished_since_unix.is_some() {
                    "2"
                } else {
                    "1"
                });
            }

            let mut stmt = db.prepare(&query)?;
            let mut records = Vec::new();
            match (finished_since_unix, limit) {
                (Some(finished_since_unix), Some(limit)) => {
                    let rows = stmt.query_map(
                        params![u64_to_i64(finished_since_unix)?, usize_to_i64(limit)?],
                        |row| row.get::<_, Vec<u8>>(0),
                    )?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<ManualRepairActionRunRecord>(&payload)
                                .context("invalid manual repair action history record in sqlite")?,
                        );
                    }
                }
                (Some(finished_since_unix), None) => {
                    let rows = stmt
                        .query_map(params![u64_to_i64(finished_since_unix)?], |row| {
                            row.get::<_, Vec<u8>>(0)
                        })?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<ManualRepairActionRunRecord>(&payload)
                                .context("invalid manual repair action history record in sqlite")?,
                        );
                    }
                }
                (None, Some(limit)) => {
                    let rows = stmt.query_map(params![usize_to_i64(limit)?], |row| {
                        row.get::<_, Vec<u8>>(0)
                    })?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<ManualRepairActionRunRecord>(&payload)
                                .context("invalid manual repair action history record in sqlite")?,
                        );
                    }
                }
                (None, None) => {
                    let rows = stmt.query_map([], |row| row.get::<_, Vec<u8>>(0))?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<ManualRepairActionRunRecord>(&payload)
                                .context("invalid manual repair action history record in sqlite")?,
                        );
                    }
                }
            }

            Ok(records)
        })
        .await
    }

    async fn persist_manual_repair_action_run_record(
        &self,
        record: &ManualRepairActionRunRecord,
    ) -> Result<()> {
        let payload = serde_json::to_vec_pretty(record)?;
        let run_id = record.run_id.clone();
        let finished_at_unix = record.finished_at_unix;
        self.write(move |db| {
            db.execute(
                "INSERT INTO manual_repair_action_run_history (run_id, finished_at_unix, record_json)\n             VALUES (?1, ?2, ?3)\n             ON CONFLICT(run_id) DO UPDATE SET\n                 finished_at_unix = excluded.finished_at_unix,\n                 record_json = excluded.record_json",
                params![run_id, u64_to_i64(finished_at_unix)?, payload],
            )?;
            Ok(())
        })
        .await
    }

    async fn prune_manual_repair_action_run_history_before(
        &self,
        finished_before_unix: u64,
    ) -> Result<()> {
        self.write(move |db| {
            db.execute(
                "DELETE FROM manual_repair_action_run_history\n             WHERE finished_at_unix < ?1",
                params![u64_to_i64(finished_before_unix)?],
            )?;
            Ok(())
        })
        .await
    }

    async fn list_operation_runs(
        &self,
        operation_id: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<OperationRun>> {
        let operation_id = operation_id.map(str::to_string);
        self.read(move |db| {
            let mut query = String::from("SELECT record_json FROM operation_runs");
            if operation_id.is_some() {
                query.push_str(" WHERE operation_id = ?1");
            }
            query.push_str(" ORDER BY created_at_unix DESC, run_id DESC");
            if limit.is_some() {
                query.push_str(if operation_id.is_some() {
                    " LIMIT ?2"
                } else {
                    " LIMIT ?1"
                });
            }
            let mut statement = db.prepare(&query)?;
            let mut records = Vec::new();
            let mut append = |payload: Vec<u8>| -> Result<()> {
                records.push(
                    serde_json::from_slice::<OperationRun>(&payload)
                        .context("invalid operation run record in sqlite")?,
                );
                Ok(())
            };
            match (operation_id, limit) {
                (Some(operation_id), Some(limit)) => {
                    for row in statement
                        .query_map(params![operation_id, usize_to_i64(limit)?], |row| {
                            row.get::<_, Vec<u8>>(0)
                        })?
                    {
                        append(row?)?;
                    }
                }
                (Some(operation_id), None) => {
                    for row in statement
                        .query_map(params![operation_id], |row| row.get::<_, Vec<u8>>(0))?
                    {
                        append(row?)?;
                    }
                }
                (None, Some(limit)) => {
                    for row in statement.query_map(params![usize_to_i64(limit)?], |row| {
                        row.get::<_, Vec<u8>>(0)
                    })? {
                        append(row?)?;
                    }
                }
                (None, None) => {
                    for row in statement.query_map([], |row| row.get::<_, Vec<u8>>(0))? {
                        append(row?)?;
                    }
                }
            }
            Ok(records)
        })
        .await
    }

    async fn load_operation_run(&self, run_id: &str) -> Result<Option<OperationRun>> {
        let run_id = run_id.to_string();
        self.read(move |db| {
            let payload = db
                .query_row(
                    "SELECT record_json FROM operation_runs WHERE run_id = ?1",
                    params![run_id],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()?;
            payload
                .map(|payload| {
                    serde_json::from_slice(&payload)
                        .context("invalid operation run record in sqlite")
                })
                .transpose()
        })
        .await
    }

    async fn persist_operation_run(&self, run: &OperationRun) -> Result<()> {
        let run_id = run.run_id.clone();
        let operation_id = run.operation_id.clone();
        let status = serde_json::to_value(run.status)?
            .as_str()
            .context("operation status did not serialize as a string")?
            .to_string();
        let created_at_unix = run.created_at_unix;
        let finished_at_unix = run.finished_at_unix.map(u64_to_i64).transpose()?;
        let payload = serde_json::to_vec_pretty(run)?;
        self.write(move |db| {
            db.execute(
                "INSERT INTO operation_runs (run_id, operation_id, status, created_at_unix, finished_at_unix, record_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(run_id) DO UPDATE SET
                     operation_id = excluded.operation_id,
                     status = excluded.status,
                     created_at_unix = excluded.created_at_unix,
                     finished_at_unix = excluded.finished_at_unix,
                     record_json = excluded.record_json",
                params![
                    run_id,
                    operation_id,
                    status,
                    u64_to_i64(created_at_unix)?,
                    finished_at_unix,
                    payload
                ],
            )?;
            Ok(())
        })
        .await
    }

    async fn prune_operation_run_history_before(&self, finished_before_unix: u64) -> Result<()> {
        self.write_tx(move |db| {
            let finished_before_unix = u64_to_i64(finished_before_unix)?;
            // Result chunks deliberately have no foreign key: older database
            // versions already contain this table, and the explicit delete
            // keeps the retention path compatible with them.
            db.execute(
                "DELETE FROM operation_result_chunks
                 WHERE run_id IN (
                     SELECT run_id FROM operation_runs
                     WHERE finished_at_unix < ?1
                       AND status NOT IN ('queued', 'running')
                 )",
                params![finished_before_unix],
            )?;
            db.execute(
                "DELETE FROM operation_runs
                 WHERE finished_at_unix < ?1
                   AND status NOT IN ('queued', 'running')",
                params![finished_before_unix],
            )?;
            Ok(())
        })
        .await
    }

    async fn interrupt_unfinished_operation_runs(
        &self,
        finished_at_unix: u64,
        termination_reason: &str,
    ) -> Result<usize> {
        let termination_reason = termination_reason.to_string();
        self.write_tx(move |db| {
            let mut statement = db.prepare(
                "SELECT run_id, record_json FROM operation_runs
                 WHERE status IN ('queued', 'running')",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?;
            let mut interrupted = Vec::new();
            for row in rows {
                let (run_id, payload) = row?;
                let mut run: OperationRun = serde_json::from_slice(&payload)
                    .context("invalid operation run record in sqlite")?;
                if !run.status.is_unfinished() {
                    continue;
                }
                run.status = OperationRunStatus::Interrupted;
                run.finished_at_unix = Some(finished_at_unix);
                run.termination_reason = Some(termination_reason.clone());
                run.progress.message = Some("Interrupted after server restart.".to_string());
                interrupted.push((run_id, serde_json::to_vec_pretty(&run)?));
            }
            for (run_id, payload) in &interrupted {
                db.execute(
                    "UPDATE operation_runs
                     SET status = 'interrupted', finished_at_unix = ?2, record_json = ?3
                     WHERE run_id = ?1",
                    params![run_id, u64_to_i64(finished_at_unix)?, payload],
                )?;
            }
            Ok(interrupted.len())
        })
        .await
    }

    async fn list_operation_result_chunks(
        &self,
        run_id: &str,
        limit: Option<usize>,
        offset: usize,
    ) -> Result<Vec<OperationResultChunk>> {
        let run_id = run_id.to_string();
        self.read(move |db| {
            let query = if limit.is_some() {
                "SELECT payload_json FROM operation_result_chunks WHERE run_id = ?1
                 ORDER BY created_at_unix ASC, chunk_id ASC LIMIT ?2 OFFSET ?3"
            } else {
                "SELECT payload_json FROM operation_result_chunks WHERE run_id = ?1
                 ORDER BY created_at_unix ASC, chunk_id ASC LIMIT -1 OFFSET ?2"
            };
            let mut statement = db.prepare(query)?;
            let mut chunks = Vec::new();
            let mut append = |payload: Vec<u8>| -> Result<()> {
                chunks.push(
                    serde_json::from_slice::<OperationResultChunk>(&payload)
                        .context("invalid operation result chunk in sqlite")?,
                );
                Ok(())
            };
            if let Some(limit) = limit {
                for row in statement.query_map(
                    params![run_id, usize_to_i64(limit)?, usize_to_i64(offset)?],
                    |row| row.get::<_, Vec<u8>>(0),
                )? {
                    append(row?)?;
                }
            } else {
                for row in statement.query_map(params![run_id, usize_to_i64(offset)?], |row| {
                    row.get::<_, Vec<u8>>(0)
                })? {
                    append(row?)?;
                }
            }
            Ok(chunks)
        })
        .await
    }

    async fn persist_operation_result_chunk(&self, chunk: &OperationResultChunk) -> Result<()> {
        let run_id = chunk.run_id.clone();
        let chunk_id = chunk.chunk_id.clone();
        let result_type = chunk.result_type.clone();
        let created_at_unix = chunk.created_at_unix;
        let payload = serde_json::to_vec_pretty(chunk)?;
        self.write(move |db| {
            db.execute(
                "INSERT INTO operation_result_chunks (run_id, chunk_id, result_type, created_at_unix, payload_json)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(run_id, chunk_id) DO UPDATE SET
                     result_type = excluded.result_type,
                     created_at_unix = excluded.created_at_unix,
                     payload_json = excluded.payload_json",
                params![
                    run_id,
                    chunk_id,
                    result_type,
                    u64_to_i64(created_at_unix)?,
                    payload
                ],
            )?;
            Ok(())
        })
        .await
    }

    async fn list_data_scrub_run_history(
        &self,
        limit: Option<usize>,
        finished_since_unix: Option<u64>,
    ) -> Result<Vec<DataScrubRunRecord>> {
        self.read(move |db| {
            let mut query =
                String::from("SELECT record_json\n             FROM data_scrub_run_history");
            let mut conditions = Vec::new();
            if finished_since_unix.is_some() {
                conditions.push("finished_at_unix >= ?1");
            }
            if !conditions.is_empty() {
                query.push_str(" WHERE ");
                query.push_str(&conditions.join(" AND "));
            }
            query.push_str(" ORDER BY finished_at_unix DESC, run_id DESC");
            if limit.is_some() {
                query.push_str(" LIMIT ?");
                query.push_str(if finished_since_unix.is_some() {
                    "2"
                } else {
                    "1"
                });
            }

            let mut stmt = db.prepare(&query)?;
            let mut records = Vec::new();
            match (finished_since_unix, limit) {
                (Some(finished_since_unix), Some(limit)) => {
                    let rows = stmt.query_map(
                        params![u64_to_i64(finished_since_unix)?, usize_to_i64(limit)?],
                        |row| row.get::<_, Vec<u8>>(0),
                    )?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<DataScrubRunRecord>(&payload)
                                .context("invalid data scrub run history record in sqlite")?,
                        );
                    }
                }
                (Some(finished_since_unix), None) => {
                    let rows = stmt
                        .query_map(params![u64_to_i64(finished_since_unix)?], |row| {
                            row.get::<_, Vec<u8>>(0)
                        })?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<DataScrubRunRecord>(&payload)
                                .context("invalid data scrub run history record in sqlite")?,
                        );
                    }
                }
                (None, Some(limit)) => {
                    let rows = stmt.query_map(params![usize_to_i64(limit)?], |row| {
                        row.get::<_, Vec<u8>>(0)
                    })?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<DataScrubRunRecord>(&payload)
                                .context("invalid data scrub run history record in sqlite")?,
                        );
                    }
                }
                (None, None) => {
                    let rows = stmt.query_map([], |row| row.get::<_, Vec<u8>>(0))?;
                    for row in rows {
                        let payload = row?;
                        records.push(
                            serde_json::from_slice::<DataScrubRunRecord>(&payload)
                                .context("invalid data scrub run history record in sqlite")?,
                        );
                    }
                }
            }

            Ok(records)
        })
        .await
    }

    async fn persist_data_scrub_run_record(&self, record: &DataScrubRunRecord) -> Result<()> {
        let payload = serde_json::to_vec_pretty(record)?;
        let run_id = record.run_id.clone();
        let finished_at_unix = record.finished_at_unix;
        self.write(move |db| {
            db.execute(
                "INSERT INTO data_scrub_run_history (run_id, finished_at_unix, record_json)\n             VALUES (?1, ?2, ?3)\n             ON CONFLICT(run_id) DO UPDATE SET\n                 finished_at_unix = excluded.finished_at_unix,\n                 record_json = excluded.record_json",
                params![run_id, u64_to_i64(finished_at_unix)?, payload],
            )?;
            Ok(())
        })
        .await
    }

    async fn prune_data_scrub_run_history_before(&self, finished_before_unix: u64) -> Result<()> {
        self.write(move |db| {
            db.execute(
                "DELETE FROM data_scrub_run_history\n             WHERE finished_at_unix < ?1",
                params![u64_to_i64(finished_before_unix)?],
            )?;
            Ok(())
        })
        .await
    }

    async fn load_membership_records(&self) -> Result<Vec<MembershipRecord>> {
        self.read(|db| {
            let mut stmt = db.prepare(
                "SELECT record_id, record_json FROM cluster_membership_records ORDER BY record_id",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?;
            rows.map(|row| {
                let (key, bytes) = row?;
                let record: MembershipRecord = serde_json::from_slice(&bytes)?;
                anyhow::ensure!(record.key() == key, "membership record key mismatch");
                Ok(record)
            })
            .collect()
        })
        .await
    }

    async fn persist_membership_records(&self, records: &[MembershipRecord]) -> Result<()> {
        let records = records.to_vec();
        self.write_tx(move |db| {
            for record in records {
                let key = record.key();
                let existing: Option<Vec<u8>> = db.query_row(
                    "SELECT record_json FROM cluster_membership_records WHERE record_id = ?1",
                    [&key], |row| row.get(0),
                ).optional()?;
                if let Some(bytes) = existing {
                    let existing: MembershipRecord = serde_json::from_slice(&bytes)?;
                    anyhow::ensure!(existing == record, "conflicting membership record {key}");
                } else {
                    db.execute("INSERT INTO cluster_membership_records (record_id, record_json) VALUES (?1, ?2)",
                        params![key, serde_json::to_vec(&record)?])?;
                }
            }
            Ok(())
        }).await
    }

    async fn load_cluster_nodes(&self) -> Result<Vec<NodeDescriptor>> {
        self.read(|db| {
            let mut stmt = db.prepare(
                "SELECT node_id, descriptor_json
                 FROM cluster_nodes
                 ORDER BY node_id",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?;

            let mut nodes = Vec::new();
            for row in rows {
                let (node_id, payload) = row?;
                let descriptor =
                    serde_json::from_slice::<NodeDescriptor>(&payload).with_context(|| {
                        format!("invalid cluster node descriptor in sqlite for {node_id}")
                    })?;
                if descriptor.node_id.to_string() != node_id {
                    anyhow::bail!(
                        "cluster node descriptor id mismatch in sqlite: row={node_id} payload={}",
                        descriptor.node_id
                    );
                }
                nodes.push(descriptor);
            }
            Ok(nodes)
        })
        .await
    }

    async fn persist_cluster_nodes(&self, nodes: &[NodeDescriptor]) -> Result<()> {
        let nodes = nodes.to_vec();
        self.write_tx(move |db| {
            db.execute("DELETE FROM cluster_nodes", [])?;
            let mut stmt = db.prepare(
                "INSERT INTO cluster_nodes (node_id, descriptor_json)
                 VALUES (?1, ?2)",
            )?;
            for node in nodes {
                stmt.execute(params![
                    node.node_id.to_string(),
                    serde_json::to_vec_pretty(&node)?
                ])?;
            }
            Ok(())
        })
        .await
    }

    async fn load_cluster_replica_views(&self) -> Result<ClusterReplicaViews> {
        self.read(|db| {
            let transaction = db.transaction()?;
            let mut replicas = HashMap::<String, Vec<NodeId>>::new();
            {
                let mut stmt = transaction.prepare(
                    "SELECT subject, node_id
                     FROM cluster_replicas
                     ORDER BY subject, node_id",
                )?;
                let rows = stmt.query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?;
                for row in rows {
                    let (subject, node_id) = row?;
                    let node_id = node_id.parse::<NodeId>().with_context(|| {
                        format!("invalid node id in cluster replicas: {node_id}")
                    })?;
                    replicas.entry(subject).or_default().push(node_id);
                }
            }

            let mut available = HashMap::<String, Vec<NodeId>>::new();
            {
                let mut stmt = transaction.prepare(
                    "SELECT subject, node_id
                     FROM cluster_available
                     ORDER BY subject, node_id",
                )?;
                let rows = stmt.query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?;
                for row in rows {
                    let (subject, node_id) = row?;
                    let node_id = node_id.parse::<NodeId>().with_context(|| {
                        format!("invalid node id in cluster availability: {node_id}")
                    })?;
                    available.entry(subject).or_default().push(node_id);
                }
            }
            transaction.commit()?;
            Ok(ClusterReplicaViews {
                replicas,
                available,
            })
        })
        .await
    }

    async fn persist_cluster_replica_views(
        &self,
        replicas: &std::collections::HashMap<String, Vec<NodeId>>,
        available: &std::collections::HashMap<String, Vec<NodeId>>,
    ) -> Result<()> {
        let replicas = replicas.clone();
        let available = available.clone();
        self.write_tx(move |db| {
            db.execute("DELETE FROM cluster_replicas", [])?;
            db.execute("DELETE FROM cluster_available", [])?;
            let mut replica_stmt = db.prepare(
                "INSERT INTO cluster_replicas (subject, node_id)
                 VALUES (?1, ?2)",
            )?;
            for (subject, nodes) in replicas {
                for node_id in nodes {
                    replica_stmt.execute(params![subject, node_id.to_string()])?;
                }
            }
            let mut available_stmt = db.prepare(
                "INSERT INTO cluster_available (subject, node_id)
                 VALUES (?1, ?2)",
            )?;
            for (subject, nodes) in available {
                for node_id in nodes {
                    available_stmt.execute(params![subject, node_id.to_string()])?;
                }
            }
            Ok(())
        })
        .await
    }

    async fn load_client_credential_state(&self) -> Result<ClientCredentialState> {
        let payload = self
            .read(|db| {
                db.query_row(
                    "SELECT state_json FROM client_credential_state WHERE singleton = 1",
                    [],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()
                .map_err(Into::into)
            })
            .await?;

        match payload {
            Some(payload) => serde_json::from_slice::<ClientCredentialState>(&payload)
                .context("invalid client credential state in sqlite"),
            None => Ok(ClientCredentialState::default()),
        }
    }

    async fn persist_client_credential_state(&self, state: &ClientCredentialState) -> Result<()> {
        let payload = serde_json::to_vec_pretty(state)?;
        self.write(move |db| {
            db.execute(
                "INSERT INTO client_credential_state (singleton, state_json)
                 VALUES (1, ?1)
                 ON CONFLICT(singleton) DO UPDATE SET state_json = excluded.state_json",
                params![payload],
            )?;
            Ok(())
        })
        .await
    }

    async fn load_s3_control_plane_state(&self) -> Result<S3ControlPlaneState> {
        let db = self.metadata_conn()?;

        let mut bucket_stmt = db.prepare(
            "SELECT bucket_name, root_prefix, versioning_status, read_only,
                    created_at_unix, updated_at_unix, created_by, deleted_at_unix
             FROM s3_buckets
             ORDER BY bucket_name",
        )?;
        let bucket_rows = bucket_stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, bool>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, Option<i64>>(7)?,
            ))
        })?;

        let mut buckets = Vec::new();
        for row in bucket_rows {
            let (
                bucket_name,
                root_prefix,
                versioning_status,
                read_only,
                created_at_unix,
                updated_at_unix,
                created_by,
                deleted_at_unix,
            ) = row?;
            buckets.push(S3BucketRecord {
                bucket_name,
                root_prefix,
                versioning_status: S3BucketVersioningStatus::parse(&versioning_status)
                    .with_context(|| {
                        format!(
                            "invalid S3 bucket versioning status in sqlite: {versioning_status}"
                        )
                    })?,
                read_only,
                created_at_unix: u64::try_from(created_at_unix)
                    .context("negative s3 bucket created_at_unix in sqlite")?,
                updated_at_unix: u64::try_from(updated_at_unix)
                    .context("negative s3 bucket updated_at_unix in sqlite")?,
                created_by,
                deleted_at_unix: deleted_at_unix
                    .map(|value| {
                        u64::try_from(value).context("negative s3 bucket deleted_at_unix in sqlite")
                    })
                    .transpose()?,
            });
        }

        let mut access_key_stmt = db.prepare(
            "SELECT access_key_id, secret_material, description, bucket_scope_json,
                    prefix_scope_json, allow_list, allow_read, allow_write,
                    allow_delete, allow_manage, created_at_unix, updated_at_unix,
                    last_used_at_unix, revoked_at_unix
                 FROM s3_access_keys
                 ORDER BY access_key_id",
        )?;
        let access_key_rows = access_key_stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Vec<u8>>(3)?,
                row.get::<_, Vec<u8>>(4)?,
                row.get::<_, bool>(5)?,
                row.get::<_, bool>(6)?,
                row.get::<_, bool>(7)?,
                row.get::<_, bool>(8)?,
                row.get::<_, bool>(9)?,
                row.get::<_, i64>(10)?,
                row.get::<_, i64>(11)?,
                row.get::<_, Option<i64>>(12)?,
                row.get::<_, Option<i64>>(13)?,
            ))
        })?;

        let mut access_keys = Vec::new();
        for row in access_key_rows {
            let (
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
                revoked_at_unix,
            ) = row?;
            access_keys.push(S3AccessKeyRecord {
                access_key_id,
                secret_material,
                description,
                bucket_scope: serde_json::from_slice(&bucket_scope_json)
                    .context("invalid s3 access key bucket_scope_json in sqlite")?,
                prefix_scope: serde_json::from_slice(&prefix_scope_json)
                    .context("invalid s3 access key prefix_scope_json in sqlite")?,
                allow_list,
                allow_read,
                allow_write,
                allow_delete,
                allow_manage,
                created_at_unix: u64::try_from(created_at_unix)
                    .context("negative s3 access key created_at_unix in sqlite")?,
                updated_at_unix: u64::try_from(updated_at_unix)
                    .context("negative s3 access key updated_at_unix in sqlite")?,
                last_used_at_unix: last_used_at_unix
                    .map(|value| {
                        u64::try_from(value)
                            .context("negative s3 access key last_used_at_unix in sqlite")
                    })
                    .transpose()?,
                revoked_at_unix: revoked_at_unix
                    .map(|value| {
                        u64::try_from(value)
                            .context("negative s3 access key revoked_at_unix in sqlite")
                    })
                    .transpose()?,
            });
        }

        Ok(S3ControlPlaneState {
            buckets,
            access_keys,
        })
    }

    async fn persist_s3_control_plane_state(&self, state: &S3ControlPlaneState) -> Result<()> {
        self.in_metadata_tx(|db| {
            db.execute("DELETE FROM s3_buckets", [])?;
            db.execute("DELETE FROM s3_access_keys", [])?;

            let mut bucket_stmt = db.prepare(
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
            )?;
            for bucket in &state.buckets {
                bucket_stmt.execute(params![
                    bucket.bucket_name.as_str(),
                    bucket.root_prefix.as_str(),
                    bucket.versioning_status.as_str(),
                    bucket.read_only,
                    u64_to_i64(bucket.created_at_unix)?,
                    u64_to_i64(bucket.updated_at_unix)?,
                    bucket.created_by.clone(),
                    bucket.deleted_at_unix.map(u64_to_i64).transpose()?,
                ])?;
            }

            let mut access_key_stmt = db.prepare(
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
            )?;
            for access_key in &state.access_keys {
                access_key_stmt.execute(params![
                    access_key.access_key_id.as_str(),
                    access_key.secret_material.as_str(),
                    access_key.description.clone(),
                    serde_json::to_vec(&access_key.bucket_scope)?,
                    serde_json::to_vec(&access_key.prefix_scope)?,
                    access_key.allow_list,
                    access_key.allow_read,
                    access_key.allow_write,
                    access_key.allow_delete,
                    access_key.allow_manage,
                    u64_to_i64(access_key.created_at_unix)?,
                    u64_to_i64(access_key.updated_at_unix)?,
                    access_key.last_used_at_unix.map(u64_to_i64).transpose()?,
                    access_key.revoked_at_unix.map(u64_to_i64).transpose()?,
                ])?;
            }

            Ok(())
        })
        .await
    }

    async fn load_snapshot_manifest(&self, snapshot_id: &str) -> Result<Option<SnapshotManifest>> {
        let snapshot_id = snapshot_id.to_string();
        let payload = self
            .read(move |db| {
                db.query_row(
                    "SELECT snapshot_json FROM snapshots WHERE snapshot_id = ?1",
                    params![snapshot_id],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()
                .map_err(Into::into)
            })
            .await?;
        match payload {
            Some(payload) => {
                let payload = decompress_snapshot_json(&payload)?;
                let mut snapshot = serde_json::from_slice::<SnapshotManifest>(&payload)
                    .context("invalid snapshot manifest in sqlite")?;
                normalize_snapshot_manifest_object_ids(&mut snapshot);
                Ok(Some(snapshot))
            }
            None => Ok(None),
        }
    }

    async fn load_snapshot_batch_state(&self) -> Result<Option<ActiveSnapshotBatch>> {
        let payload = self
            .read(|db| {
                db.query_row(
                    "SELECT state_json
                     FROM snapshot_batch_state
                     WHERE singleton = 1",
                    [],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()
                .map_err(Into::into)
            })
            .await?;
        match payload {
            Some(payload) => serde_json::from_slice::<ActiveSnapshotBatch>(&payload)
                .map(Some)
                .context("invalid snapshot batch state in sqlite"),
            None => Ok(None),
        }
    }

    async fn persist_snapshot_batch_state(
        &self,
        state: Option<&ActiveSnapshotBatch>,
    ) -> Result<()> {
        let state = state.cloned();
        self.write(move |db| {
            match state {
                Some(state) => {
                    let payload = serde_json::to_vec_pretty(&state)?;
                    db.execute(
                        "INSERT INTO snapshot_batch_state (singleton, state_json)
                         VALUES (1, ?1)
                         ON CONFLICT(singleton) DO UPDATE SET state_json = excluded.state_json",
                        params![payload],
                    )?;
                }
                None => {
                    db.execute("DELETE FROM snapshot_batch_state WHERE singleton = 1", [])?;
                }
            }
            Ok(())
        })
        .await
    }

    async fn load_cached_media_metadata(
        &self,
        content_fingerprint: &str,
    ) -> Result<Option<CachedMediaMetadata>> {
        let content_fingerprint_owned = content_fingerprint.to_string();
        let payload = self
            .read({
                let content_fingerprint = content_fingerprint_owned.clone();
                move |db| {
                    db.query_row(
                        "SELECT metadata_json FROM media_cache WHERE content_fingerprint = ?1",
                        params![content_fingerprint],
                        |row| row.get::<_, Vec<u8>>(0),
                    )
                    .optional()
                    .map_err(Into::into)
                }
            })
            .await?;
        match payload {
            Some(payload) => match serde_json::from_slice::<CachedMediaMetadata>(&payload) {
                Ok(metadata) => Ok(Some(metadata)),
                Err(err) => {
                    let deleted = self
                        .delete_invalid_media_cache_row_if_payload_matches(
                            content_fingerprint_owned.clone(),
                            payload,
                        )
                        .await
                        .with_context(|| {
                            format!(
                                "failed to delete invalid media metadata row for {content_fingerprint_owned}"
                            )
                        })?;
                    if deleted {
                        warn!(
                            content_fingerprint = %content_fingerprint,
                            error = %err,
                            "deleted invalid cached media metadata row from sqlite"
                        );
                    }
                    Ok(None)
                }
            },
            None => Ok(None),
        }
    }

    async fn load_cached_media_metadata_many(
        &self,
        content_fingerprints: &[String],
    ) -> Result<std::collections::HashMap<String, CachedMediaMetadata>> {
        const SQLITE_MEDIA_CACHE_QUERY_BATCH_SIZE: usize = 500;
        let content_fingerprints = content_fingerprints.to_vec();
        let (metadata_by_content_fingerprint, invalid_rows) = self
            .read(move |db| {
                let mut metadata_by_content_fingerprint =
                    std::collections::HashMap::with_capacity(content_fingerprints.len());
                let mut invalid_rows = Vec::new();

                for chunk in content_fingerprints.chunks(SQLITE_MEDIA_CACHE_QUERY_BATCH_SIZE) {
                    if chunk.is_empty() {
                        continue;
                    }

                    let placeholders = std::iter::repeat_n("?", chunk.len())
                        .collect::<Vec<_>>()
                        .join(", ");
                    let query = format!(
                        "SELECT content_fingerprint, metadata_json
                         FROM media_cache
                         WHERE content_fingerprint IN ({placeholders})"
                    );
                    let mut stmt = db.prepare(&query)?;
                    let rows = stmt.query_map(params_from_iter(chunk.iter()), |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
                    })?;

                    for row in rows {
                        let (content_fingerprint, payload) = row?;
                        match serde_json::from_slice::<CachedMediaMetadata>(&payload) {
                            Ok(metadata) => {
                                metadata_by_content_fingerprint
                                    .insert(content_fingerprint, metadata);
                            }
                            Err(err) => {
                                invalid_rows.push((content_fingerprint, payload, err.to_string()));
                            }
                        }
                    }
                }

                Ok((metadata_by_content_fingerprint, invalid_rows))
            })
            .await?;

        for (content_fingerprint, payload, error) in invalid_rows {
            let deleted = self
                .delete_invalid_media_cache_row_if_payload_matches(
                    content_fingerprint.clone(),
                    payload,
                )
                .await
                .with_context(|| {
                    format!("failed to delete invalid media metadata row for {content_fingerprint}")
                })?;
            if deleted {
                warn!(
                    content_fingerprint = %content_fingerprint,
                    error,
                    "deleted invalid cached media metadata row from sqlite"
                );
            }
        }

        Ok(metadata_by_content_fingerprint)
    }

    async fn persist_media_cache_record(&self, metadata: &CachedMediaMetadata) -> Result<()> {
        let payload = serde_json::to_vec_pretty(metadata)?;
        let content_fingerprint = metadata.content_fingerprint.clone();
        self.write_tx(move |db| {
            let changed = db.execute(
                "INSERT INTO media_cache (content_fingerprint, metadata_json)
                 VALUES (?1, ?2)
                 ON CONFLICT(content_fingerprint) DO UPDATE
                 SET metadata_json = excluded.metadata_json
                 WHERE media_cache.metadata_json != excluded.metadata_json",
                params![content_fingerprint, payload],
            )?;
            if changed > 0 {
                let unchanged_projection_keys =
                    refresh_gallery_objects_for_content_fingerprint_and_collect_unchanged_keys(
                        db,
                        &content_fingerprint,
                    )?;
                record_gallery_upserts_for_keys(db, &unchanged_projection_keys)?;
            }
            Ok(())
        })
        .await
    }

    #[cfg(test)]
    async fn has_media_cache_record(&self, content_fingerprint: &str) -> Result<bool> {
        let content_fingerprint = content_fingerprint.to_string();
        self.read(move |db| {
            let exists = db.query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM media_cache WHERE content_fingerprint = ?1
                 )",
                params![content_fingerprint],
                |row| row.get::<_, i64>(0),
            )?;
            Ok(exists != 0)
        })
        .await
    }

    async fn delete_media_cache_record(&self, content_fingerprint: &str) -> Result<()> {
        let content_fingerprint = content_fingerprint.to_string();
        self.write_tx(move |db| {
            let deleted = db.execute(
                "DELETE FROM media_cache WHERE content_fingerprint = ?1",
                params![content_fingerprint],
            )?;
            if deleted > 0 {
                let unchanged_projection_keys =
                    refresh_gallery_objects_for_content_fingerprint_and_collect_unchanged_keys(
                        db,
                        &content_fingerprint,
                    )?;
                record_gallery_upserts_for_keys(db, &unchanged_projection_keys)?;
            }
            Ok(())
        })
        .await
    }

    async fn list_snapshot_infos(&self) -> Result<Vec<SnapshotInfo>> {
        self.read(|db| {
            let mut snapshots = Vec::new();
            let mut stmt = db.prepare(
                "SELECT snapshot_id, created_at_unix, object_count
                 FROM snapshots
                 ORDER BY created_at_unix DESC, snapshot_id DESC",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok(SnapshotInfo {
                    id: row.get(0)?,
                    created_at_unix: row.get::<_, u64>(1)?,
                    object_count: row.get::<_, i64>(2)? as usize,
                })
            })?;
            for row in rows {
                snapshots.push(row?);
            }
            Ok(snapshots)
        })
        .await
    }

    async fn list_data_change_events(
        &self,
        query: &DataChangeEventQuery,
    ) -> Result<Vec<DataChangeEvent>> {
        let limit = query
            .limit
            .map(usize_to_i64)
            .transpose()?
            .unwrap_or(i64::MAX);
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
            .map(|cursor| u64_to_i64(cursor.created_at_unix))
            .transpose()?;
        let before_event_id = query.before.as_ref().map(|cursor| cursor.event_id.clone());

        self.read(move |db| {
            let mut stmt = db.prepare(
                "SELECT event_json
                 FROM data_change_events
                 WHERE (?1 IS NULL OR action = ?1)
                   AND (?2 IS NULL OR path LIKE ?2 OR COALESCE(from_path, '') LIKE ?2 OR COALESCE(to_path, '') LIKE ?2)
                   AND (?3 IS NULL OR COALESCE(actor_id, '') LIKE ?3 OR COALESCE(actor_label, '') LIKE ?3 OR COALESCE(actor_credential_fingerprint, '') LIKE ?3)
                                 AND (?4 IS NULL OR created_at_unix < ?4 OR (created_at_unix = ?4 AND event_id < ?5))
                             ORDER BY created_at_unix DESC, event_id DESC
                             LIMIT ?6",
            )?;
            let rows = stmt.query_map(
                params![
                    action_filter,
                    path_filter,
                    actor_filter,
                    before_created_at_unix,
                    before_event_id,
                    limit
                ],
                |row| row.get::<_, Vec<u8>>(0),
            )?;

            let mut events = Vec::new();
            for row in rows {
                let payload = row?;
                events.push(
                    serde_json::from_slice::<DataChangeEvent>(&payload)
                        .context("invalid data change event in sqlite")?,
                );
            }

            Ok(events)
        })
        .await
    }

    async fn append_admin_audit_event(&self, event: &AdminAuditEvent) -> Result<()> {
        let payload = serde_json::to_vec(event)?;
        let event_id = event.event_id.clone();
        let created_at_unix = event.created_at_unix;
        self.write(move |db| {
            db.execute(
                "INSERT INTO admin_audit_events (event_id, created_at_unix, event_json)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(event_id) DO UPDATE
                 SET created_at_unix = excluded.created_at_unix,
                     event_json = excluded.event_json",
                params![event_id, u64_to_i64(created_at_unix)?, payload],
            )?;
            Ok(())
        })
        .await
    }

    async fn append_data_change_event(&self, event: &DataChangeEvent) -> Result<()> {
        let payload = serde_json::to_vec(event)?;
        let event_id = event.event_id.clone();
        let created_at_unix = event.created_at_unix;
        let action = event.action.as_str().to_string();
        let path = event.path.clone();
        let from_path = event.from_path.clone();
        let to_path = event.to_path.clone();
        let actor_kind = event.actor_kind.as_str().to_string();
        let actor_id = event.actor_id.clone();
        let actor_label = event.actor_label.clone();
        let actor_credential_fingerprint = event.actor_credential_fingerprint.clone();
        self.write(move |db| {
            db.execute(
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
                 ON CONFLICT(event_id) DO UPDATE
                 SET created_at_unix = excluded.created_at_unix,
                     action = excluded.action,
                     path = excluded.path,
                     from_path = excluded.from_path,
                     to_path = excluded.to_path,
                     actor_kind = excluded.actor_kind,
                     actor_id = excluded.actor_id,
                     actor_label = excluded.actor_label,
                     actor_credential_fingerprint = excluded.actor_credential_fingerprint,
                     event_json = excluded.event_json",
                params![
                    event_id,
                    u64_to_i64(created_at_unix)?,
                    action,
                    path,
                    from_path,
                    to_path,
                    actor_kind,
                    actor_id,
                    actor_label,
                    actor_credential_fingerprint,
                    payload,
                ],
            )?;
            Ok(())
        })
        .await
    }

    async fn load_version_index_by_object_id(
        &self,
        object_id: &str,
    ) -> Result<Option<FileVersionIndex>> {
        let object_id = object_id.to_string();
        let query_object_id = object_id.clone();
        let payload = self
            .read(move |db| {
                db.query_row(
                    "SELECT index_json FROM version_indexes WHERE object_id = ?1",
                    params![query_object_id],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()
                .map_err(Into::into)
            })
            .await?;

        match payload {
            Some(payload) => decode_version_index(&object_id, &payload, "sqlite").map(Some),
            None => Ok(None),
        }
    }

    async fn load_manifest_summaries(
        &self,
        manifest_hashes: &[String],
    ) -> Result<std::collections::HashMap<String, ManifestSummary>> {
        const SQLITE_SUMMARY_QUERY_BATCH_SIZE: usize = 500;
        let manifest_hashes = manifest_hashes.to_vec();
        self.read(move |db| {
            let mut summaries = std::collections::HashMap::with_capacity(manifest_hashes.len());
            for chunk in manifest_hashes.chunks(SQLITE_SUMMARY_QUERY_BATCH_SIZE) {
                if chunk.is_empty() {
                    continue;
                }

                let placeholders = std::iter::repeat_n("?", chunk.len())
                    .collect::<Vec<_>>()
                    .join(", ");
                let query = format!(
                    "SELECT manifest_hash, total_size_bytes, content_fingerprint
                     FROM manifest_summaries
                     WHERE manifest_hash IN ({placeholders})"
                );
                let mut stmt = db.prepare(&query)?;
                let rows = stmt.query_map(params_from_iter(chunk.iter()), |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?;

                for row in rows {
                    let (manifest_hash, total_size_bytes, content_fingerprint) = row?;
                    summaries.insert(
                        manifest_hash,
                        ManifestSummary {
                            total_size_bytes: u64::try_from(total_size_bytes)
                                .context("negative manifest summary size in sqlite")?,
                            content_fingerprint,
                        },
                    );
                }
            }

            Ok(summaries)
        })
        .await
    }

    async fn load_object_version_metadata(
        &self,
        version_id: &str,
    ) -> Result<Option<ObjectVersionMetadataRecord>> {
        let db = self.metadata_conn()?;
        let row = db
            .query_row(
                "SELECT content_type, content_encoding, content_language,
                        cache_control, content_disposition, user_metadata_json,
                        checksum_sha256, checksum_crc32c, updated_at_unix
                 FROM object_version_metadata
                 WHERE version_id = ?1",
                params![version_id],
                |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, Option<String>>(4)?,
                        row.get::<_, Vec<u8>>(5)?,
                        row.get::<_, Option<String>>(6)?,
                        row.get::<_, Option<String>>(7)?,
                        row.get::<_, i64>(8)?,
                    ))
                },
            )
            .optional()?;

        match row {
            Some((
                content_type,
                content_encoding,
                content_language,
                cache_control,
                content_disposition,
                user_metadata_json,
                checksum_sha256,
                checksum_crc32c,
                updated_at_unix,
            )) => Ok(Some(ObjectVersionMetadataRecord {
                version_id: version_id.to_string(),
                content_type,
                content_encoding,
                content_language,
                cache_control,
                content_disposition,
                user_metadata: serde_json::from_slice(&user_metadata_json)
                    .context("invalid object version user_metadata_json in sqlite")?,
                checksum_sha256,
                checksum_crc32c,
                updated_at_unix: u64::try_from(updated_at_unix)
                    .context("negative object version updated_at_unix in sqlite")?,
            })),
            None => Ok(None),
        }
    }

    async fn persist_object_version_metadata(
        &self,
        metadata: &ObjectVersionMetadataRecord,
    ) -> Result<()> {
        let db = self.metadata_conn()?;
        db.execute(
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
            params![
                metadata.version_id,
                metadata.content_type,
                metadata.content_encoding,
                metadata.content_language,
                metadata.cache_control,
                metadata.content_disposition,
                serde_json::to_vec(&metadata.user_metadata)?,
                metadata.checksum_sha256,
                metadata.checksum_crc32c,
                u64_to_i64(metadata.updated_at_unix)?,
            ],
        )?;
        Ok(())
    }

    async fn delete_object_version_metadata(&self, version_id: &str) -> Result<()> {
        let db = self.metadata_conn()?;
        db.execute(
            "DELETE FROM object_version_metadata WHERE version_id = ?1",
            params![version_id],
        )?;
        Ok(())
    }

    async fn load_s3_object_version(
        &self,
        bucket_name: &str,
        version_id: &str,
    ) -> Result<Option<S3ObjectVersionRecord>> {
        let db = self.metadata_conn()?;
        let row = db
            .query_row(
                "SELECT berrykeep_key, etag, multipart_part_count, created_at_unix
                 FROM s3_object_versions
                 WHERE bucket_name = ?1 AND version_id = ?2",
                params![bucket_name, version_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<i64>>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                },
            )
            .optional()?;

        match row {
            Some((berrykeep_key, etag, multipart_part_count, created_at_unix)) => {
                Ok(Some(S3ObjectVersionRecord {
                    bucket_name: bucket_name.to_string(),
                    berrykeep_key,
                    version_id: version_id.to_string(),
                    etag,
                    multipart_part_count: multipart_part_count
                        .map(|value| {
                            u32::try_from(value)
                                .context("negative or overflowing multipart_part_count in sqlite")
                        })
                        .transpose()?,
                    created_at_unix: u64::try_from(created_at_unix)
                        .context("negative s3 object version created_at_unix in sqlite")?,
                }))
            }
            None => Ok(None),
        }
    }

    async fn list_s3_object_versions_for_key(
        &self,
        bucket_name: &str,
        berrykeep_key: &str,
    ) -> Result<Vec<S3ObjectVersionRecord>> {
        let db = self.metadata_conn()?;
        let mut stmt = db.prepare(
            "SELECT version_id, etag, multipart_part_count, created_at_unix
             FROM s3_object_versions
             WHERE bucket_name = ?1 AND berrykeep_key = ?2
             ORDER BY created_at_unix DESC, version_id DESC",
        )?;
        let rows = stmt.query_map(params![bucket_name, berrykeep_key], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })?;

        let mut records = Vec::new();
        for row in rows {
            let (version_id, etag, multipart_part_count, created_at_unix) = row?;
            records.push(S3ObjectVersionRecord {
                bucket_name: bucket_name.to_string(),
                berrykeep_key: berrykeep_key.to_string(),
                version_id,
                etag,
                multipart_part_count: multipart_part_count
                    .map(|value| {
                        u32::try_from(value)
                            .context("negative or overflowing multipart_part_count in sqlite")
                    })
                    .transpose()?,
                created_at_unix: u64::try_from(created_at_unix)
                    .context("negative s3 object version created_at_unix in sqlite")?,
            });
        }
        Ok(records)
    }

    async fn list_s3_object_versions(
        &self,
        bucket_name: &str,
        berrykeep_key_prefix: Option<&str>,
    ) -> Result<Vec<S3ObjectVersionRecord>> {
        let db = self.metadata_conn()?;
        let mut records = Vec::new();
        if let Some(prefix) = berrykeep_key_prefix {
            let like_pattern = super::sqlite_like_prefix_pattern(prefix);
            let mut stmt = db.prepare(
                "SELECT berrykeep_key, version_id, etag, multipart_part_count, created_at_unix
                 FROM s3_object_versions
                 WHERE bucket_name = ?1 AND berrykeep_key LIKE ?2 ESCAPE '\\'
                 ORDER BY berrykeep_key ASC, created_at_unix DESC, version_id DESC",
            )?;
            let rows = stmt.query_map(params![bucket_name, like_pattern], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })?;

            for row in rows {
                let (berrykeep_key, version_id, etag, multipart_part_count, created_at_unix) = row?;
                records.push(S3ObjectVersionRecord {
                    bucket_name: bucket_name.to_string(),
                    berrykeep_key,
                    version_id,
                    etag,
                    multipart_part_count: multipart_part_count
                        .map(|value| {
                            u32::try_from(value)
                                .context("negative or overflowing multipart_part_count in sqlite")
                        })
                        .transpose()?,
                    created_at_unix: u64::try_from(created_at_unix)
                        .context("negative s3 object version created_at_unix in sqlite")?,
                });
            }
        } else {
            let mut stmt = db.prepare(
                "SELECT berrykeep_key, version_id, etag, multipart_part_count, created_at_unix
                 FROM s3_object_versions
                 WHERE bucket_name = ?1
                 ORDER BY berrykeep_key ASC, created_at_unix DESC, version_id DESC",
            )?;
            let rows = stmt.query_map(params![bucket_name], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })?;

            for row in rows {
                let (berrykeep_key, version_id, etag, multipart_part_count, created_at_unix) = row?;
                records.push(S3ObjectVersionRecord {
                    bucket_name: bucket_name.to_string(),
                    berrykeep_key,
                    version_id,
                    etag,
                    multipart_part_count: multipart_part_count
                        .map(|value| {
                            u32::try_from(value)
                                .context("negative or overflowing multipart_part_count in sqlite")
                        })
                        .transpose()?,
                    created_at_unix: u64::try_from(created_at_unix)
                        .context("negative s3 object version created_at_unix in sqlite")?,
                });
            }
        }
        Ok(records)
    }

    async fn persist_s3_object_version(&self, record: &S3ObjectVersionRecord) -> Result<()> {
        let db = self.metadata_conn()?;
        db.execute(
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
            params![
                record.bucket_name,
                record.berrykeep_key,
                record.version_id,
                record.etag,
                record.multipart_part_count.map(i64::from),
                u64_to_i64(record.created_at_unix)?,
            ],
        )?;
        Ok(())
    }

    async fn delete_s3_object_version(&self, bucket_name: &str, version_id: &str) -> Result<()> {
        let db = self.metadata_conn()?;
        db.execute(
            "DELETE FROM s3_object_versions
             WHERE bucket_name = ?1 AND version_id = ?2",
            params![bucket_name, version_id],
        )?;
        Ok(())
    }

    async fn persist_manifest_summary(
        &self,
        manifest_hash: &str,
        summary: &ManifestSummary,
    ) -> Result<()> {
        let manifest_hash = manifest_hash.to_string();
        let total_size_bytes = summary.total_size_bytes;
        let content_fingerprint = summary.content_fingerprint.clone();
        self.write_tx(move |db| {
            let changed = db.execute(
                "INSERT INTO manifest_summaries (manifest_hash, total_size_bytes, content_fingerprint)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(manifest_hash) DO UPDATE
                 SET total_size_bytes = excluded.total_size_bytes,
                     content_fingerprint = excluded.content_fingerprint
                 WHERE manifest_summaries.total_size_bytes != excluded.total_size_bytes
                    OR manifest_summaries.content_fingerprint != excluded.content_fingerprint",
                params![
                    manifest_hash,
                    u64_to_i64(total_size_bytes)?,
                    content_fingerprint
                ],
            )?;
            if changed > 0 {
                let unchanged_projection_keys =
                    refresh_gallery_objects_for_manifest_and_collect_unchanged_keys(
                        db,
                        &manifest_hash,
                    )?;
                record_gallery_upserts_for_keys(db, &unchanged_projection_keys)?;
            }
            Ok(())
        })
        .await
    }

    async fn persist_version_index_by_object_id(
        &self,
        object_id: &str,
        index: &FileVersionIndex,
    ) -> Result<()> {
        let payload = serde_json::to_vec_pretty(index)?;
        let object_id = object_id.to_string();
        let head_projection = version_index_head_projection(&object_id, index);
        self.write_tx(move |db| {
            let changed = db.execute(
                "INSERT INTO version_indexes (object_id, index_json)
                 VALUES (?1, ?2)
                 ON CONFLICT(object_id) DO UPDATE SET index_json = excluded.index_json
                 WHERE version_indexes.index_json != excluded.index_json",
                params![object_id, payload],
            )?;
            upsert_version_index_head_projection(db, &head_projection)?;
            if changed > 0 {
                let unchanged_projection_keys =
                    refresh_gallery_objects_for_object_id_and_collect_unchanged_keys(
                        db, &object_id,
                    )?;
                record_gallery_upserts_for_keys(db, &unchanged_projection_keys)?;
            }
            Ok(())
        })
        .await
    }

    async fn load_all_version_indexes(&self) -> Result<Vec<FileVersionIndex>> {
        self.read(|db| {
            let mut stmt = db.prepare(
                "SELECT object_id, index_json
                 FROM version_indexes
                 ORDER BY object_id",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?;
            let mut indexes = Vec::new();
            for row in rows {
                let (object_id, payload) = row?;
                indexes.push(decode_version_index(&object_id, &payload, "sqlite")?);
            }
            Ok(indexes)
        })
        .await
    }

    async fn load_version_indexes_after(
        &self,
        after_object_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<FileVersionIndex>> {
        let after_object_id = after_object_id.map(str::to_owned);
        let limit = i64::try_from(limit.max(1)).context("version index page limit overflow")?;
        self.read(move |db| {
            let mut statement = db.prepare(
                "SELECT object_id, index_json
                 FROM version_indexes
                 WHERE ?1 IS NULL OR object_id > ?1
                 ORDER BY object_id
                 LIMIT ?2",
            )?;
            let rows = statement.query_map(params![after_object_id, limit], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?;
            let mut indexes = Vec::new();
            for row in rows {
                let (object_id, payload) = row?;
                indexes.push(decode_version_index(&object_id, &payload, "sqlite")?);
            }
            Ok(indexes)
        })
        .await
    }

    async fn load_version_index_payloads_after(
        &self,
        after_object_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let after_object_id = after_object_id.map(str::to_owned);
        let limit = i64::try_from(limit.max(1)).context("version index page limit overflow")?;
        self.read(move |db| {
            let mut statement = db.prepare(
                "SELECT object_id, index_json
                 FROM version_indexes
                 WHERE ?1 IS NULL OR object_id > ?1
                 ORDER BY object_id
                 LIMIT ?2",
            )?;
            let rows = statement.query_map(params![after_object_id, limit], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(Into::into)
        })
        .await
    }

    async fn list_recoverable_history_listing(
        &self,
        prefix: &str,
        depth: usize,
        max_entries: usize,
    ) -> Result<RecoverableHistoryListing> {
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
        self.read(move |db| {
            let mut statement = db.prepare(&query)?;
            let mut rows = statement.query(params![
                TOMBSTONE_MANIFEST_HASH,
                prefix,
                path_lower_bound.unwrap_or_default(),
                path_upper_bound.unwrap_or_default(),
                depth,
                limit,
            ])?;
            let mut entries = Vec::new();
            while let Some(row) = rows.next()? {
                let path = row.get::<_, String>(0)?;
                if row.get::<_, i64>(1)? != 0 {
                    entries.push(RecoverableHistoryListingEntry::Historical(
                        RecoverableHistoryEntry {
                            path,
                            restore_source_path: row.get(2)?,
                            restore_source_object_id: row.get(3)?,
                            restore_version_id: row.get(4)?,
                            removed_at_unix: row.get(5)?,
                            moved_to_path: row.get(6)?,
                        },
                    ));
                } else {
                    entries.push(RecoverableHistoryListingEntry::Prefix { path });
                }
            }
            let truncated = entries.len() > max_entries;
            entries.truncate(max_entries);
            Ok(RecoverableHistoryListing { entries, truncated })
        })
        .await
    }

    async fn history_head_projection_backfill_state(
        &self,
    ) -> Result<HistoryHeadProjectionBackfillState> {
        self.read(|db| {
            let complete = db
                .query_row(
                    "SELECT 1 FROM metadata_meta WHERE key = ?1",
                    params![HISTORY_HEAD_PROJECTION_BACKFILL_COMPLETE_KEY],
                    |_row| Ok(()),
                )
                .optional()?
                .is_some();
            if complete {
                return Ok(HistoryHeadProjectionBackfillState::Complete);
            }
            let after_object_id = db
                .query_row(
                    "SELECT value FROM metadata_meta WHERE key = ?1",
                    params![HISTORY_HEAD_PROJECTION_BACKFILL_CURSOR_KEY],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(HistoryHeadProjectionBackfillState::Pending { after_object_id })
        })
        .await
    }

    async fn persist_history_head_projection_backfill_batch(
        &self,
        projections: &[VersionIndexHeadProjection],
        next_after_object_id: Option<&str>,
        complete: bool,
    ) -> Result<()> {
        let projections = projections.to_vec();
        let next_after_object_id = next_after_object_id.map(str::to_owned);
        self.write_tx(move |db| {
            for projection in &projections {
                insert_version_index_head_projection_if_missing(db, projection)?;
            }
            if complete {
                db.execute(
                    "INSERT INTO metadata_meta(key, value) VALUES(?1, 'complete')
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![HISTORY_HEAD_PROJECTION_BACKFILL_COMPLETE_KEY],
                )?;
                db.execute(
                    "DELETE FROM metadata_meta WHERE key = ?1",
                    params![HISTORY_HEAD_PROJECTION_BACKFILL_CURSOR_KEY],
                )?;
            } else {
                let after_object_id = next_after_object_id.as_deref().ok_or_else(|| {
                    anyhow!("history head projection backfill has no next cursor")
                })?;
                db.execute(
                    "INSERT INTO metadata_meta(key, value) VALUES(?1, ?2)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![HISTORY_HEAD_PROJECTION_BACKFILL_CURSOR_KEY, after_object_id],
                )?;
            }
            Ok(())
        })
        .await
    }

    #[cfg(test)]
    async fn clear_history_head_projections_for_test(&self) -> Result<()> {
        self.write_tx(|db| {
            db.execute("DELETE FROM version_index_heads", [])?;
            db.execute(
                "DELETE FROM metadata_meta WHERE key IN (?1, ?2)",
                params![
                    HISTORY_HEAD_PROJECTION_BACKFILL_CURSOR_KEY,
                    HISTORY_HEAD_PROJECTION_BACKFILL_COMPLETE_KEY,
                ],
            )?;
            Ok(())
        })
        .await
    }

    async fn list_version_index_object_ids(&self) -> Result<Vec<String>> {
        self.read(|db| {
            let mut stmt =
                db.prepare("SELECT object_id FROM version_indexes ORDER BY object_id")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            let mut ids = Vec::new();
            for row in rows {
                ids.push(row?);
            }
            Ok(ids)
        })
        .await
    }

    async fn persist_snapshot_manifest(&self, manifest: &SnapshotManifest) -> Result<()> {
        let payload = compress_snapshot_json(&serde_json::to_vec_pretty(manifest)?)?;
        let manifest_id = manifest.id.clone();
        let created_at_unix = manifest.created_at_unix;
        let object_count = manifest.objects.len();
        self.write(move |db| {
            db.execute(
                "INSERT INTO snapshots (snapshot_id, created_at_unix, object_count, snapshot_json)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(snapshot_id) DO UPDATE SET
                     created_at_unix = excluded.created_at_unix,
                     object_count = excluded.object_count,
                     snapshot_json = excluded.snapshot_json",
                params![
                    manifest_id,
                    u64_to_i64(created_at_unix)?,
                    i64::try_from(object_count).context("snapshot object count overflow")?,
                    payload
                ],
            )?;
            Ok(())
        })
        .await
    }

    #[cfg(test)]
    async fn load_all_snapshots(&self) -> Result<Vec<SnapshotManifest>> {
        self.read(|db| {
            let mut stmt = db.prepare(
                "SELECT snapshot_json
                 FROM snapshots
                 ORDER BY created_at_unix DESC, snapshot_id DESC",
            )?;
            let rows = stmt.query_map([], |row| row.get::<_, Vec<u8>>(0))?;
            let mut snapshots = Vec::new();
            for row in rows {
                let payload = row?;
                let payload = decompress_snapshot_json(&payload)?;
                let mut snapshot = serde_json::from_slice::<SnapshotManifest>(&payload)
                    .context("invalid snapshot manifest in sqlite")?;
                normalize_snapshot_manifest_object_ids(&mut snapshot);
                snapshots.push(snapshot);
            }
            Ok(snapshots)
        })
        .await
    }

    async fn load_snapshot_by_id(&self, snapshot_id: &str) -> Result<Option<SnapshotManifest>> {
        let snapshot_id = snapshot_id.to_string();
        let payload = self
            .read(move |db| {
                db.query_row(
                    "SELECT snapshot_json FROM snapshots WHERE snapshot_id = ?1",
                    params![snapshot_id],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()
                .map_err(Into::into)
            })
            .await?;
        match payload {
            Some(payload) => {
                let payload = decompress_snapshot_json(&payload)?;
                let mut snapshot = serde_json::from_slice::<SnapshotManifest>(&payload)
                    .context("invalid snapshot manifest in sqlite")?;
                normalize_snapshot_manifest_object_ids(&mut snapshot);
                Ok(Some(snapshot))
            }
            None => Ok(None),
        }
    }

    async fn list_uncompressed_snapshot_ids(&self) -> Result<Vec<String>> {
        const ZSTD_MAGIC: &[u8] = &[0x28, 0xB5, 0x2F, 0xFD];
        self.read(|db| {
            let mut stmt = db.prepare("SELECT snapshot_id, snapshot_json FROM snapshots")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?;
            let mut ids = Vec::new();
            for row in rows {
                let (id, payload) = row?;
                if !payload.starts_with(ZSTD_MAGIC) {
                    ids.push(id);
                }
            }
            Ok(ids)
        })
        .await
    }

    async fn delete_snapshots_by_id(&self, snapshot_ids: &[String]) -> Result<()> {
        const SQLITE_SNAPSHOT_DELETE_BATCH_SIZE: usize = 500;

        if snapshot_ids.is_empty() {
            return Ok(());
        }

        let snapshot_ids = snapshot_ids.to_vec();
        self.write_tx(move |db| {
            for chunk in snapshot_ids.chunks(SQLITE_SNAPSHOT_DELETE_BATCH_SIZE) {
                let placeholders = std::iter::repeat_n("?", chunk.len())
                    .collect::<Vec<_>>()
                    .join(", ");
                let query = format!("DELETE FROM snapshots WHERE snapshot_id IN ({placeholders})");
                db.execute(&query, params_from_iter(chunk.iter()))?;
            }
            Ok(())
        })
        .await
    }

    async fn vacuum_metadata_store(&self) -> Result<bool> {
        self.write(|db| {
            db.execute_batch("VACUUM")?;
            Ok(true)
        })
        .await
    }

    async fn load_storage_stats_state(&self) -> Result<Option<StorageStatsState>> {
        let payload = self
            .read(|db| {
                db.query_row(
                    "SELECT state_json
                     FROM storage_stats_state
                     WHERE singleton = 1",
                    [],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()
                .map_err(Into::into)
            })
            .await?;
        match payload {
            Some(payload) => serde_json::from_slice::<StorageStatsState>(&payload)
                .map(Some)
                .context("invalid storage stats state in sqlite"),
            None => Ok(None),
        }
    }

    async fn persist_storage_stats_state(&self, state: &StorageStatsState) -> Result<()> {
        let payload = serde_json::to_vec_pretty(state)?;
        self.write_tx(move |db| {
            db.execute(
                "INSERT INTO storage_stats_state (singleton, state_json)
                 VALUES (1, ?1)
                 ON CONFLICT(singleton) DO UPDATE SET state_json = excluded.state_json",
                params![payload],
            )?;
            Ok(())
        })
        .await
    }

    async fn load_storage_locations(&self) -> Result<Vec<StorageLocationRecord>> {
        self.read(|db| {
            let mut statement = db.prepare(
                "SELECT content_kind, content_hash, path_id, size_bytes, state
                 FROM storage_locations",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, u64>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })?;
            let mut locations = Vec::new();
            for row in rows {
                let (kind, hash, path_id, size_bytes, state) = row?;
                locations.push(StorageLocationRecord {
                    kind: StorageContentKind::from_str(&kind)?,
                    hash,
                    path_id,
                    size_bytes,
                    state: StorageLocationState::from_str(&state)?,
                });
            }
            Ok(locations)
        })
        .await
    }

    async fn persist_storage_location(&self, location: &StorageLocationRecord) -> Result<()> {
        let location = location.clone();
        self.write(move |db| {
            db.execute(
                "INSERT INTO storage_locations
                     (content_kind, content_hash, path_id, size_bytes, state)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(content_kind, content_hash) DO UPDATE SET
                     path_id = excluded.path_id,
                     size_bytes = excluded.size_bytes,
                     state = excluded.state",
                params![
                    location.kind.as_str(),
                    location.hash,
                    location.path_id,
                    location.size_bytes,
                    location.state.as_str(),
                ],
            )?;
            Ok(())
        })
        .await
    }

    async fn delete_storage_location(&self, kind: StorageContentKind, hash: &str) -> Result<()> {
        let hash = hash.to_string();
        self.write(move |db| {
            db.execute(
                "DELETE FROM storage_locations WHERE content_kind = ?1 AND content_hash = ?2",
                params![kind.as_str(), hash],
            )?;
            Ok(())
        })
        .await
    }

    async fn load_cached_chunk_record(&self, hash: &str) -> Result<Option<CachedChunkRecord>> {
        let hash = hash.to_string();
        let payload = self
            .read(move |db| {
                db.query_row(
                    "SELECT record_json
                     FROM cached_chunks
                     WHERE hash = ?1",
                    params![hash],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()
                .map_err(Into::into)
            })
            .await?;
        match payload {
            Some(payload) => serde_json::from_slice::<CachedChunkRecord>(&payload)
                .map(Some)
                .context("invalid cached chunk record in sqlite"),
            None => Ok(None),
        }
    }

    async fn persist_cached_chunk_record(&self, record: &CachedChunkRecord) -> Result<()> {
        let payload = serde_json::to_vec_pretty(record)?;
        let hash = record.hash.clone();
        self.write(move |db| {
            db.execute(
                "INSERT INTO cached_chunks (hash, record_json)
                 VALUES (?1, ?2)
                 ON CONFLICT(hash) DO UPDATE SET record_json = excluded.record_json",
                params![hash, payload],
            )?;
            Ok(())
        })
        .await
    }

    async fn delete_cached_chunk_record(&self, hash: &str) -> Result<()> {
        let hash = hash.to_string();
        self.write(move |db| {
            db.execute("DELETE FROM cached_chunks WHERE hash = ?1", params![hash])?;
            Ok(())
        })
        .await
    }

    async fn list_cached_chunk_records(&self) -> Result<Vec<CachedChunkRecord>> {
        self.read(|db| {
            let mut stmt = db.prepare(
                "SELECT record_json
                 FROM cached_chunks
                 ORDER BY hash ASC",
            )?;
            let rows = stmt.query_map([], |row| row.get::<_, Vec<u8>>(0))?;
            let mut records = Vec::new();
            for row in rows {
                let payload = row?;
                records.push(
                    serde_json::from_slice::<CachedChunkRecord>(&payload)
                        .context("invalid cached chunk record in sqlite")?,
                );
            }
            Ok(records)
        })
        .await
    }

    async fn mark_manifest_locally_owned(
        &self,
        manifest_hash: &str,
        owned_at_unix: u64,
    ) -> Result<()> {
        let manifest_hash = manifest_hash.to_string();
        self.write(move |db| {
            db.execute(
                "INSERT INTO locally_owned_manifests (manifest_hash, owned_at_unix)
                 VALUES (?1, ?2)
                 ON CONFLICT(manifest_hash) DO UPDATE SET owned_at_unix = excluded.owned_at_unix",
                params![manifest_hash, u64_to_i64(owned_at_unix)?],
            )?;
            Ok(())
        })
        .await
    }

    async fn delete_locally_owned_manifest(&self, manifest_hash: &str) -> Result<()> {
        let manifest_hash = manifest_hash.to_string();
        self.write(move |db| {
            db.execute(
                "DELETE FROM locally_owned_manifests WHERE manifest_hash = ?1",
                params![manifest_hash],
            )?;
            Ok(())
        })
        .await
    }

    async fn list_locally_owned_manifests(&self) -> Result<Vec<String>> {
        self.read(|db| {
            let mut stmt = db.prepare(
                "SELECT manifest_hash
                 FROM locally_owned_manifests
                 ORDER BY manifest_hash ASC",
            )?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            let mut manifests = Vec::new();
            for row in rows {
                manifests.push(row?);
            }
            Ok(manifests)
        })
        .await
    }

    async fn filter_locally_owned_manifests(
        &self,
        manifest_hashes: &[String],
    ) -> Result<std::collections::HashSet<String>> {
        const SQLITE_LOCALLY_OWNED_QUERY_BATCH_SIZE: usize = 500;

        if manifest_hashes.is_empty() {
            return Ok(std::collections::HashSet::new());
        }

        let manifest_hashes = manifest_hashes.to_vec();
        self.read(move |db| {
            let mut owned = std::collections::HashSet::with_capacity(manifest_hashes.len());
            for chunk in manifest_hashes.chunks(SQLITE_LOCALLY_OWNED_QUERY_BATCH_SIZE) {
                if chunk.is_empty() {
                    continue;
                }

                let placeholders = std::iter::repeat_n("?", chunk.len())
                    .collect::<Vec<_>>()
                    .join(", ");
                let query = format!(
                    "SELECT manifest_hash
                     FROM locally_owned_manifests
                     WHERE manifest_hash IN ({placeholders})"
                );
                let mut stmt = db.prepare(&query)?;
                let rows = stmt.query_map(params_from_iter(chunk.iter()), |row| {
                    row.get::<_, String>(0)
                })?;

                for row in rows {
                    owned.insert(row?);
                }
            }

            Ok(owned)
        })
        .await
    }

    async fn load_current_storage_stats(&self) -> Result<Option<StorageStatsSample>> {
        let payload = self
            .read(|db| {
                db.query_row(
                    "SELECT sample_json
                     FROM storage_stats_current
                     WHERE singleton = 1",
                    [],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()
                .map_err(Into::into)
            })
            .await?;
        match payload {
            Some(payload) => serde_json::from_slice::<StorageStatsSample>(&payload)
                .map(Some)
                .context("invalid current storage stats in sqlite"),
            None => Ok(None),
        }
    }

    async fn list_storage_stats_history(
        &self,
        limit: Option<usize>,
        collected_since_unix: Option<u64>,
    ) -> Result<Vec<StorageStatsSample>> {
        let mut query = String::from(
            "SELECT sample_json
             FROM storage_stats_history",
        );
        let mut query_params = Vec::<Value>::new();
        if let Some(collected_since_unix) = collected_since_unix {
            query.push_str("\n             WHERE collected_at_unix >= ?1");
            query_params.push(Value::Integer(
                u64_to_i64(collected_since_unix)
                    .context("storage stats since timestamp overflow")?,
            ));
        }
        query.push_str("\n             ORDER BY collected_at_unix DESC, rowid DESC");
        if let Some(limit) = limit {
            let placeholder_index = query_params.len() + 1;
            query.push_str(&format!("\n             LIMIT ?{placeholder_index}"));
            query_params.push(Value::Integer(
                i64::try_from(limit).context("storage stats history limit overflow")?,
            ));
        }

        self.read(move |db| {
            let mut stmt = db.prepare(&query)?;
            let rows = stmt.query_map(params_from_iter(query_params), |row| {
                row.get::<_, Vec<u8>>(0)
            })?;
            let mut samples = Vec::new();
            for row in rows {
                let payload = row?;
                samples.push(
                    serde_json::from_slice::<StorageStatsSample>(&payload)
                        .context("invalid storage stats history sample in sqlite")?,
                );
            }
            Ok(samples)
        })
        .await
    }

    async fn load_metadata_db_logical_breakdown(
        &self,
        progress: Option<MetadataDbLogicalProgressCallback>,
    ) -> Result<Vec<MetadataDbTableLogicalBreakdown>> {
        let metadata_db_path = self.metadata_db_path.clone();
        tokio::task::spawn_blocking(move || -> Result<Vec<MetadataDbTableLogicalBreakdown>> {
            let db = Connection::open(&metadata_db_path).with_context(|| {
                format!(
                    "failed to open logical distribution sqlite connection for {}",
                    metadata_db_path.display()
                )
            })?;
            db.busy_timeout(SQLITE_METADATA_BUSY_TIMEOUT)
                .with_context(|| {
                    format!(
                        "failed to configure logical distribution sqlite busy timeout for {}",
                        metadata_db_path.display()
                    )
                })?;
            load_metadata_db_logical_breakdown_from_db(&db, progress)
        })
        .await
        .context("logical distribution sqlite worker join failure")?
    }

    async fn persist_storage_stats_sample(&self, sample: &StorageStatsSample) -> Result<()> {
        let payload = serde_json::to_vec_pretty(sample)?;
        let collected_at_unix = sample.collected_at_unix;
        self.write_tx(move |db| {
            db.execute(
                "INSERT INTO storage_stats_current (singleton, sample_json)
                 VALUES (1, ?1)
                 ON CONFLICT(singleton) DO UPDATE SET sample_json = excluded.sample_json",
                params![payload.clone()],
            )?;
            db.execute(
                "INSERT INTO storage_stats_history (collected_at_unix, sample_json)
                 VALUES (?1, ?2)",
                params![u64_to_i64(collected_at_unix)?, payload],
            )?;
            Ok(())
        })
        .await
    }

    async fn prune_storage_stats_history_before(&self, collected_before_unix: u64) -> Result<()> {
        self.write_tx(move |db| {
            db.execute(
                "DELETE FROM storage_stats_history
                 WHERE collected_at_unix < ?1",
                params![u64_to_i64(collected_before_unix)?],
            )?;
            Ok(())
        })
        .await
    }

    async fn has_version_index(&self, object_id: &str) -> Result<bool> {
        let object_id = object_id.to_string();
        self.read(move |db| {
            Ok(db
                .query_row(
                    "SELECT 1 FROM version_indexes WHERE object_id = ?1",
                    params![object_id],
                    |_row| Ok(()),
                )
                .optional()?
                .is_some())
        })
        .await
    }

    async fn delete_version_index_by_object_id(&self, object_id: &str) -> Result<()> {
        let object_id = object_id.to_string();
        self.write_tx(move |db| {
            db.execute(
                "DELETE FROM version_indexes WHERE object_id = ?1",
                params![object_id],
            )?;
            db.execute(
                "DELETE FROM version_index_heads WHERE object_id = ?1",
                params![object_id],
            )?;
            Ok(())
        })
        .await
    }

    async fn list_media_cache_fingerprints(&self) -> Result<Vec<String>> {
        self.read(|db| {
            let mut stmt = db.prepare(
                "SELECT content_fingerprint
                 FROM media_cache
                 ORDER BY content_fingerprint",
            )?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            let mut fingerprints = Vec::new();
            for row in rows {
                fingerprints.push(row?);
            }
            Ok(fingerprints)
        })
        .await
    }

    async fn has_reconcile_marker(
        &self,
        source_node_id: &str,
        key: &str,
        source_version_id: &str,
    ) -> Result<bool> {
        let source_node_id = source_node_id.to_string();
        let key = key.to_string();
        let source_version_id = source_version_id.to_string();
        self.read(move |db| {
            Ok(db
                .query_row(
                    "SELECT 1
                     FROM reconcile_markers
                     WHERE source_node_id = ?1 AND key = ?2 AND source_version_id = ?3",
                    params![source_node_id, key, source_version_id],
                    |_row| Ok(()),
                )
                .optional()?
                .is_some())
        })
        .await
    }

    async fn mark_reconciled(&self, marker: &ReconcileMarker) -> Result<()> {
        let source_node_id = marker.source_node_id.clone();
        let key = marker.key.clone();
        let source_version_id = marker.source_version_id.clone();
        let local_version_id = marker.local_version_id.clone();
        let imported_at_unix = marker.imported_at_unix;
        self.write(move |db| {
            db.execute(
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
                params![
                    source_node_id,
                    key,
                    source_version_id,
                    local_version_id,
                    u64_to_i64(imported_at_unix)?
                ],
            )?;
            Ok(())
        })
        .await
    }
}

fn configure_metadata_db_connection(db: &Connection) -> Result<()> {
    db.busy_timeout(SQLITE_METADATA_BUSY_TIMEOUT)
        .context("failed to configure sqlite metadata busy timeout")?;
    db.execute_batch(
        "
        PRAGMA synchronous = NORMAL;
        PRAGMA foreign_keys = ON;
        ",
    )?;
    Ok(())
}

fn configure_read_only_metadata_db_connection(db: &mut Connection) -> Result<()> {
    configure_metadata_db_connection(db)?;
    db.execute_batch("PRAGMA query_only = ON;")?;
    Ok(())
}

fn init_metadata_db(db: &Connection) -> Result<()> {
    configure_metadata_db_connection(db)?;
    db.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA query_only = OFF;

        CREATE TABLE IF NOT EXISTS metadata_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS current_objects (
            key TEXT PRIMARY KEY,
            manifest_hash TEXT NOT NULL,
            object_id TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS gallery_objects (
            key TEXT PRIMARY KEY,
            manifest_hash TEXT NOT NULL,
            object_id TEXT NOT NULL,
            inferred_media_type TEXT,
            media_type TEXT,
            captured_at_unix INTEGER NOT NULL DEFAULT 0,
            media_status TEXT,
            geotagged INTEGER NOT NULL DEFAULT 0,
            latitude REAL,
            longitude REAL,
            sidecar_latitude REAL,
            sidecar_longitude REAL,
            sidecar_inferred_by_berrykeep INTEGER NOT NULL DEFAULT 0,
            spatial_x REAL,
            spatial_y REAL,
            labels_json TEXT NOT NULL DEFAULT '[]'
        );

        CREATE TABLE IF NOT EXISTS gallery_changes (
            revision INTEGER PRIMARY KEY,
            key TEXT NOT NULL,
            change_kind TEXT NOT NULL CHECK(change_kind IN ('upsert', 'removal')),
            previous_inferred_media_type TEXT,
            previous_media_type TEXT,
            previous_latitude REAL,
            previous_longitude REAL,
            previous_labels_json TEXT NOT NULL DEFAULT '[]'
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

        CREATE INDEX IF NOT EXISTS idx_gallery_objects_media_order
            ON gallery_objects(media_type, captured_at_unix DESC, key ASC);
        CREATE INDEX IF NOT EXISTS idx_gallery_objects_manifest_hash
            ON gallery_objects(manifest_hash);
        CREATE INDEX IF NOT EXISTS idx_manifest_summaries_content_fingerprint
            ON manifest_summaries(content_fingerprint);
        CREATE INDEX IF NOT EXISTS idx_version_index_heads_history_path
            ON version_index_heads(
                head_manifest_hash,
                logical_path,
                removed_at_unix DESC,
                restore_version_id DESC,
                object_id DESC
            );
        CREATE INDEX IF NOT EXISTS idx_snapshots_created
            ON snapshots(created_at_unix DESC, snapshot_id DESC);
        CREATE INDEX IF NOT EXISTS idx_storage_stats_history_collected
            ON storage_stats_history(collected_at_unix DESC);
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
    )?;
    add_sqlite_column_if_missing(
        db,
        "current_objects",
        "object_id",
        "TEXT NOT NULL DEFAULT ''",
    )?;
    add_sqlite_column_if_missing(
        db,
        "gallery_objects",
        "object_id",
        "TEXT NOT NULL DEFAULT ''",
    )?;
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_current_objects_object_id
         ON current_objects(object_id)",
        [],
    )?;
    add_sqlite_column_if_missing(db, "gallery_objects", "latitude", "REAL")?;
    add_sqlite_column_if_missing(db, "gallery_objects", "longitude", "REAL")?;
    add_sqlite_column_if_missing(db, "gallery_objects", "sidecar_latitude", "REAL")?;
    add_sqlite_column_if_missing(db, "gallery_objects", "sidecar_longitude", "REAL")?;
    add_sqlite_column_if_missing(
        db,
        "gallery_objects",
        "sidecar_inferred_by_berrykeep",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    add_sqlite_column_if_missing(db, "gallery_objects", "spatial_x", "REAL")?;
    add_sqlite_column_if_missing(db, "gallery_objects", "spatial_y", "REAL")?;
    add_sqlite_column_if_missing(
        db,
        "gallery_objects",
        GALLERY_LABELS_COLUMN,
        GALLERY_LABELS_COLUMN_DEFINITION,
    )?;
    // Chunked summary refreshes need `key` for stable pagination. Keep large label JSON out of
    // this otherwise covering index: label-filtered summaries can fetch it from the table.
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_gallery_objects_capture_summary
         ON gallery_objects(
             captured_at_unix,
             inferred_media_type,
             media_type,
             media_status,
             geotagged,
             key
         )",
        [],
    )?;
    add_sqlite_column_if_missing(
        db,
        "gallery_changes",
        "previous_inferred_media_type",
        "TEXT",
    )?;
    add_sqlite_column_if_missing(db, "gallery_changes", "previous_media_type", "TEXT")?;
    add_sqlite_column_if_missing(db, "operation_runs", "finished_at_unix", "INTEGER")?;
    db.execute(
        "UPDATE operation_runs
         SET finished_at_unix = created_at_unix
         WHERE finished_at_unix IS NULL
           AND status NOT IN ('queued', 'running')",
        [],
    )?;
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_operation_runs_status_finished
         ON operation_runs(status, finished_at_unix DESC, run_id DESC)",
        [],
    )?;
    add_sqlite_column_if_missing(db, "gallery_changes", "previous_latitude", "REAL")?;
    add_sqlite_column_if_missing(db, "gallery_changes", "previous_longitude", "REAL")?;
    add_sqlite_column_if_missing(
        db,
        "gallery_changes",
        "previous_labels_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_gallery_objects_viewport
         ON gallery_objects(latitude, longitude, media_type, captured_at_unix DESC, key ASC)",
        [],
    )?;
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_gallery_objects_spatial
         ON gallery_objects(spatial_y, spatial_x, media_type, key)",
        [],
    )?;
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_gallery_objects_spatial_backfill
         ON gallery_objects(key)
         WHERE geotagged != 0
           AND latitude IS NOT NULL
           AND longitude IS NOT NULL
           AND (spatial_x IS NULL OR spatial_y IS NULL)",
        [],
    )?;
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_gallery_changes_key_revision
         ON gallery_changes(key, revision DESC)",
        [],
    )?;
    backfill_gallery_spatial_positions(db)?;
    init_gallery_change_log(db)?;
    if let Err(err) = db.execute(
        "ALTER TABLE s3_access_keys ADD COLUMN allow_manage INTEGER NOT NULL DEFAULT 0",
        [],
    ) {
        let duplicate_column = err
            .to_string()
            .contains("duplicate column name: allow_manage");
        if !duplicate_column {
            return Err(err).context("failed to migrate sqlite s3_access_keys.allow_manage");
        }
    }
    add_sqlite_column_if_missing(
        db,
        "repair_attempts",
        "key_version",
        "INTEGER NOT NULL DEFAULT 1",
    )?;
    add_sqlite_column_if_missing(
        db,
        "content_repair_tasks",
        "next_attempt_unix",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    add_sqlite_column_if_missing(
        db,
        "content_repair_tasks",
        "last_attempt_unix",
        "INTEGER NOT NULL DEFAULT 0",
    )?;
    add_sqlite_column_if_missing(
        db,
        "content_repair_tasks",
        "source_fingerprint",
        "TEXT NOT NULL DEFAULT '__legacy__'",
    )?;
    backfill_content_repair_task_schedule(db)?;
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_content_repair_tasks_due_v2
         ON content_repair_tasks(next_attempt_unix, manifest_hash)",
        [],
    )?;
    db.execute(
        "CREATE INDEX IF NOT EXISTS idx_content_repair_tasks_last_attempt
         ON content_repair_tasks(last_attempt_unix, manifest_hash)",
        [],
    )?;
    let stored_version = db
        .query_row(
            "SELECT value FROM metadata_meta WHERE key = ?1",
            ["schema_version"],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .context("failed to read sqlite metadata schema version")?;

    let schema_version = match stored_version {
        Some(raw) => raw
            .parse::<i64>()
            .with_context(|| format!("invalid sqlite metadata schema version: {raw}"))?,
        None => METADATA_SCHEMA_VERSION_CURRENT,
    };

    if !(1..=METADATA_SCHEMA_VERSION_CURRENT).contains(&schema_version) {
        anyhow::bail!(
            "unsupported sqlite metadata schema version: {} (current={})",
            schema_version,
            METADATA_SCHEMA_VERSION_CURRENT
        );
    }

    db.execute(
        "INSERT INTO metadata_meta(key, value) VALUES(?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![
            "schema_version",
            METADATA_SCHEMA_VERSION_CURRENT.to_string()
        ],
    )
    .context("failed to persist sqlite metadata schema version")?;

    Ok(())
}

fn add_sqlite_column_if_missing(
    db: &Connection,
    table: &str,
    column: &str,
    definition: &str,
) -> Result<()> {
    let sql = format!("ALTER TABLE {table} ADD COLUMN {column} {definition}");
    if let Err(err) = db.execute(&sql, [])
        && !err.to_string().contains("duplicate column name")
    {
        return Err(err).with_context(|| format!("failed to add {table}.{column}"));
    }
    Ok(())
}

fn backfill_content_repair_task_schedule(db: &Connection) -> Result<()> {
    let (tasks, invalid_hashes) = {
        let mut statement = db.prepare(
            "SELECT manifest_hash, CAST(task_json AS BLOB) FROM content_repair_tasks
             WHERE source_fingerprint = ?1",
        )?;
        let mut rows = statement.query([CONTENT_REPAIR_TASK_LEGACY_FINGERPRINT])?;
        let mut tasks = Vec::new();
        let mut invalid_hashes = Vec::new();
        while let Some(row) = rows.next()? {
            let manifest_hash = row.get::<_, String>(0)?;
            let task_json = row.get::<_, Vec<u8>>(1)?;
            if let Some(task) = decode_content_repair_task(&manifest_hash, &task_json) {
                tasks.push((manifest_hash, task));
            } else {
                invalid_hashes.push(manifest_hash);
            }
        }
        (tasks, invalid_hashes)
    };
    for manifest_hash in invalid_hashes {
        db.execute(
            "DELETE FROM content_repair_tasks WHERE manifest_hash = ?1",
            [manifest_hash],
        )?;
    }
    for (manifest_hash, task) in tasks {
        db.execute(
            "UPDATE content_repair_tasks
             SET next_attempt_unix = ?1, last_attempt_unix = ?2, source_fingerprint = ?3
             WHERE manifest_hash = ?4",
            params![
                i64::try_from(task.next_attempt_unix)
                    .context("repair task backfill timestamp overflow")?,
                i64::try_from(task.last_attempt_unix)
                    .context("repair task backfill timestamp overflow")?,
                task.source_fingerprint,
                manifest_hash,
            ],
        )?;
    }
    Ok(())
}

fn backfill_gallery_spatial_positions(db: &Connection) -> Result<()> {
    let transaction = db.unchecked_transaction()?;
    let mut select = transaction.prepare_cached(
        "SELECT key, latitude, longitude
         FROM gallery_objects
         WHERE geotagged != 0
           AND latitude IS NOT NULL
           AND longitude IS NOT NULL
           AND (spatial_x IS NULL OR spatial_y IS NULL)
           AND (?1 IS NULL OR key > ?1)
         ORDER BY key
         LIMIT ?2",
    )?;
    let mut update = transaction.prepare_cached(
        "UPDATE gallery_objects SET spatial_x = ?1, spatial_y = ?2 WHERE key = ?3",
    )?;
    let mut cursor: Option<String> = None;
    loop {
        let positions = select
            .query_map(
                params![cursor.as_deref(), GALLERY_SPATIAL_BACKFILL_CHUNK_ROWS],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, f64>(1)?,
                        row.get::<_, f64>(2)?,
                    ))
                },
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if positions.is_empty() {
            break;
        }
        let next_cursor = positions.last().map(|(key, _, _)| key.clone());
        let completed = positions.len() < GALLERY_SPATIAL_BACKFILL_CHUNK_ROWS as usize;
        for (key, latitude, longitude) in positions {
            let Some((spatial_x, spatial_y)) = gallery_web_mercator_position(latitude, longitude)
            else {
                continue;
            };
            update.execute(params![spatial_x, spatial_y, key])?;
        }
        cursor = next_cursor;
        if completed {
            break;
        }
    }
    drop(update);
    drop(select);
    transaction.commit()?;
    Ok(())
}

fn init_gallery_change_log(db: &Connection) -> Result<()> {
    db.execute(
        "INSERT INTO metadata_meta(key, value) VALUES('gallery_history_id', ?1)
         ON CONFLICT(key) DO NOTHING",
        params![Uuid::new_v4().to_string()],
    )?;
    db.execute(
        "INSERT INTO metadata_meta(key, value) VALUES('gallery_revision', '0')
         ON CONFLICT(key) DO NOTHING",
        [],
    )?;
    db.execute_batch(
        "DROP TRIGGER IF EXISTS gallery_objects_change_insert;
         DROP TRIGGER IF EXISTS gallery_objects_change_update;
         DROP TRIGGER IF EXISTS gallery_objects_change_delete;",
    )?;
    let trigger_sql = format!(
        "
        CREATE TRIGGER gallery_objects_change_insert
        AFTER INSERT ON gallery_objects
        BEGIN
            UPDATE metadata_meta
               SET value = CAST(value AS INTEGER) + 1
             WHERE key = 'gallery_revision';
            INSERT INTO gallery_changes(revision, key, change_kind)
            SELECT CAST(value AS INTEGER), NEW.key, 'upsert'
              FROM metadata_meta WHERE key = 'gallery_revision';
            DELETE FROM gallery_changes
             WHERE revision <= CAST((SELECT value FROM metadata_meta WHERE key = 'gallery_revision') AS INTEGER) - {GALLERY_CHANGE_LOG_RETENTION};
        END;

        CREATE TRIGGER gallery_objects_change_update
        AFTER UPDATE ON gallery_objects
        WHEN OLD.manifest_hash IS NOT NEW.manifest_hash
          OR OLD.object_id IS NOT NEW.object_id
          OR OLD.inferred_media_type IS NOT NEW.inferred_media_type
          OR OLD.media_type IS NOT NEW.media_type
          OR OLD.captured_at_unix IS NOT NEW.captured_at_unix
          OR OLD.media_status IS NOT NEW.media_status
          OR OLD.geotagged IS NOT NEW.geotagged
          OR OLD.latitude IS NOT NEW.latitude
          OR OLD.longitude IS NOT NEW.longitude
          OR OLD.labels_json IS NOT NEW.labels_json
        BEGIN
            UPDATE metadata_meta
               SET value = CAST(value AS INTEGER) + 1
             WHERE key = 'gallery_revision';
            INSERT INTO gallery_changes(
                revision,
                key,
                change_kind,
                previous_inferred_media_type,
                previous_media_type,
                previous_latitude,
                previous_longitude,
                previous_labels_json
            )
            SELECT
                CAST(value AS INTEGER),
                NEW.key,
                'upsert',
                OLD.inferred_media_type,
                OLD.media_type,
                OLD.latitude,
                OLD.longitude,
                OLD.labels_json
              FROM metadata_meta WHERE key = 'gallery_revision';
            DELETE FROM gallery_changes
             WHERE revision <= CAST((SELECT value FROM metadata_meta WHERE key = 'gallery_revision') AS INTEGER) - {GALLERY_CHANGE_LOG_RETENTION};
        END;

        CREATE TRIGGER gallery_objects_change_delete
        AFTER DELETE ON gallery_objects
        BEGIN
            UPDATE metadata_meta
               SET value = CAST(value AS INTEGER) + 1
             WHERE key = 'gallery_revision';
            INSERT INTO gallery_changes(
                revision,
                key,
                change_kind,
                previous_inferred_media_type,
                previous_media_type,
                previous_latitude,
                previous_longitude,
                previous_labels_json
            )
            SELECT
                CAST(value AS INTEGER),
                OLD.key,
                'removal',
                OLD.inferred_media_type,
                OLD.media_type,
                OLD.latitude,
                OLD.longitude,
                OLD.labels_json
              FROM metadata_meta WHERE key = 'gallery_revision';
            DELETE FROM gallery_changes
             WHERE revision <= CAST((SELECT value FROM metadata_meta WHERE key = 'gallery_revision') AS INTEGER) - {GALLERY_CHANGE_LOG_RETENTION};
        END;
        "
    );
    db.execute_batch(&trigger_sql)
        .context("failed to initialize sqlite gallery change log")
}

fn load_current_state_from_db(db: &Connection) -> Result<CurrentState> {
    let mut stmt = db.prepare(
        "SELECT key, manifest_hash, object_id
         FROM current_objects",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;

    let mut state = CurrentState::default();
    for row in rows {
        let (key, manifest_hash, object_id) = row?;
        state.objects.insert(key.clone(), manifest_hash);
        state.object_ids.insert(key, object_id);
    }
    Ok(state)
}

fn load_metadata_db_logical_breakdown_from_db(
    db: &Connection,
    progress: Option<MetadataDbLogicalProgressCallback>,
) -> Result<Vec<MetadataDbTableLogicalBreakdown>> {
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
        let query = metadata_db_logical_summary_query(*spec);
        let (row_count, tracked_value_bytes) = db.query_row(&query, [], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
        })?;
        let row_count = u64::try_from(row_count)
            .with_context(|| format!("negative row count reported for {}", spec.table))?;
        let tracked_value_bytes = u64::try_from(tracked_value_bytes)
            .with_context(|| format!("negative tracked value bytes reported for {}", spec.table))?;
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

fn u64_to_i64(value: u64) -> Result<i64> {
    i64::try_from(value).context("integer overflow converting u64 to i64")
}

fn usize_to_i64(value: usize) -> Result<i64> {
    i64::try_from(value).context("integer overflow converting usize to i64")
}

#[cfg(test)]
#[path = "sqlite_impl/gallery_tests.rs"]
mod gallery_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MediaCacheStatus;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn sqlite_test_db_path(name: &str) -> PathBuf {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock should be after epoch")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "berrykeep-{name}-{}-{stamp}.sqlite",
            std::process::id()
        ))
    }

    #[tokio::test]
    async fn sqlite_worker_preserves_database_errors() {
        let connection = TokioConnection::open_in_memory().await.unwrap();
        let error = connection
            .call(|db| db.execute("SELECT * FROM missing_table", []))
            .await
            .map_err(map_tokio_rusqlite_error)
            .unwrap_err();

        assert!(error.downcast_ref::<rusqlite::Error>().is_some());
        assert!(error.to_string().contains("no such table: missing_table"));
    }

    #[tokio::test]
    async fn sqlite_worker_preserves_application_error_context() {
        let connection = TokioConnection::open_in_memory().await.unwrap();
        let error = connection
            .call(|_| -> Result<()> {
                Err(std::io::Error::other("storage unavailable"))
                    .context("failed to initialize metadata")
            })
            .await
            .map_err(map_tokio_rusqlite_error)
            .unwrap_err();

        assert!(error.downcast_ref::<std::io::Error>().is_some());
        assert_eq!(
            format!("{error:#}"),
            "failed to initialize metadata: storage unavailable"
        );
    }

    #[tokio::test]
    async fn sqlite_worker_reports_closed_connections() {
        let connection = TokioConnection::open_in_memory().await.unwrap();
        connection.clone().close().await.unwrap();
        let error = connection
            .call(|_| Ok::<_, rusqlite::Error>(()))
            .await
            .map_err(map_tokio_rusqlite_error)
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "sqlite metadata connection closed unexpectedly"
        );
    }

    #[test]
    fn init_metadata_db_persists_schema_version() {
        let db = Connection::open_in_memory().expect("in-memory sqlite should open");

        init_metadata_db(&db).expect("metadata schema should initialize");

        let schema_version: String = db
            .query_row(
                "SELECT value FROM metadata_meta WHERE key = ?1",
                ["schema_version"],
                |row| row.get(0),
            )
            .expect("schema version should persist");
        assert_eq!(schema_version, METADATA_SCHEMA_VERSION_CURRENT.to_string());
    }

    #[tokio::test]
    async fn interrupted_operation_runs_keep_their_persisted_result_chunks() {
        let metadata_db_path = sqlite_test_db_path("operation-restart");
        let store = SqliteMetadataStore::open(&metadata_db_path)
            .await
            .expect("sqlite metadata store should open");
        let run = OperationRun {
            run_id: "analysis-run".to_string(),
            operation_id: "multimedia.geolocation.propose".to_string(),
            status: OperationRunStatus::Running,
            priority: OperationPriority::Background,
            created_at_unix: 10,
            started_at_unix: Some(11),
            finished_at_unix: None,
            progress: OperationProgress {
                phase: Some("persisting_results".to_string()),
                completed: Some(1),
                total: Some(2),
                message: None,
            },
            input: serde_json::json!({ "prefix": "photos/" }),
            summary: None,
            error: None,
            termination_reason: None,
        };
        store
            .persist_operation_run(&run)
            .await
            .expect("running operation should persist");
        store
            .persist_operation_result_chunk(&OperationResultChunk {
                run_id: run.run_id.clone(),
                chunk_id: "folder-segment-a".to_string(),
                result_type: "multimedia.geolocation.proposal_chunk".to_string(),
                created_at_unix: 12,
                payload: serde_json::json!({ "id": "folder-segment-a", "proposals": [] }),
            })
            .await
            .expect("proposal chunk should persist before completion");
        store
            .persist_operation_result_chunk(&OperationResultChunk {
                run_id: run.run_id.clone(),
                chunk_id: "folder-segment-b".to_string(),
                result_type: "multimedia.geolocation.proposal_chunk".to_string(),
                created_at_unix: 13,
                payload: serde_json::json!({ "id": "folder-segment-b", "proposals": [] }),
            })
            .await
            .expect("a second proposal chunk should persist before completion");

        assert_eq!(
            store
                .interrupt_unfinished_operation_runs(20, "server_restart")
                .await
                .expect("restart cleanup should succeed"),
            1
        );
        let interrupted = store
            .load_operation_run(&run.run_id)
            .await
            .expect("operation should load")
            .expect("operation should remain recorded");
        assert_eq!(interrupted.status, OperationRunStatus::Interrupted);
        assert_eq!(
            interrupted.termination_reason.as_deref(),
            Some("server_restart")
        );
        assert_eq!(interrupted.finished_at_unix, Some(20));
        assert_eq!(
            store
                .list_operation_result_chunks(&run.run_id, None, 0)
                .await
                .expect("results should load")
                .len(),
            2,
            "a restart must never discard reviewable proposal chunks"
        );
        let page = store
            .list_operation_result_chunks(&run.run_id, Some(1), 1)
            .await
            .expect("result chunk page should load");
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].chunk_id, "folder-segment-b");

        store
            .prune_operation_run_history_before(11)
            .await
            .expect("terminal operation retention should succeed");
        assert!(
            store
                .load_operation_run(&run.run_id)
                .await
                .expect("retained operation lookup should succeed")
                .is_some(),
            "retention must be measured from interruption, not the original queue time"
        );

        store
            .prune_operation_run_history_before(21)
            .await
            .expect("expired operation retention should succeed");
        assert!(
            store
                .load_operation_run(&run.run_id)
                .await
                .expect("pruned operation lookup should succeed")
                .is_none(),
            "expired terminal operations must be removed"
        );
        assert!(
            store
                .list_operation_result_chunks(&run.run_id, None, 0)
                .await
                .expect("pruned result lookup should succeed")
                .is_empty(),
            "result chunks must be removed with their expired run"
        );

        drop(store);
        let _ = std::fs::remove_file(metadata_db_path);
    }

    #[test]
    fn init_metadata_db_accepts_missing_legacy_schema_version() {
        let db = Connection::open_in_memory().expect("in-memory sqlite should open");

        init_metadata_db(&db).expect("metadata schema should initialize");
        db.execute(
            "DELETE FROM metadata_meta WHERE key = ?1",
            ["schema_version"],
        )
        .expect("schema version row should delete");

        init_metadata_db(&db).expect("legacy metadata schema should be accepted");

        let schema_version: String = db
            .query_row(
                "SELECT value FROM metadata_meta WHERE key = ?1",
                ["schema_version"],
                |row| row.get(0),
            )
            .expect("schema version should be restored");
        assert_eq!(schema_version, METADATA_SCHEMA_VERSION_CURRENT.to_string());
    }

    #[test]
    fn init_metadata_db_marks_legacy_repair_attempt_keys_for_migration() {
        let db = Connection::open_in_memory().expect("in-memory sqlite should open");
        db.execute_batch(
            "CREATE TABLE repair_attempts (
                 subject TEXT PRIMARY KEY,
                 attempts INTEGER NOT NULL,
                 last_failure_unix INTEGER NOT NULL
             );
             INSERT INTO repair_attempts (subject, attempts, last_failure_unix)
             VALUES ('legacy|node', 3, 17);",
        )
        .expect("legacy repair attempt table should initialize");

        init_metadata_db(&db).expect("metadata schema should migrate");

        let key_version: u8 = db
            .query_row(
                "SELECT key_version FROM repair_attempts WHERE subject = 'legacy|node'",
                [],
                |row| row.get(0),
            )
            .expect("legacy repair attempt should remain readable");
        assert_eq!(key_version, 1);
    }

    #[test]
    fn init_metadata_db_discards_unreadable_legacy_content_repair_tasks() {
        let db = Connection::open_in_memory().expect("in-memory sqlite should open");
        init_metadata_db(&db).expect("metadata schema should initialize");
        db.execute(
            "INSERT INTO content_repair_tasks (
                 manifest_hash, next_attempt_unix, source_fingerprint, task_json
             ) VALUES (?1, ?2, ?3, ?4)",
            params![
                "broken-repair-task",
                0,
                CONTENT_REPAIR_TASK_LEGACY_FINGERPRINT,
                b"{not valid json".to_vec(),
            ],
        )
        .expect("broken legacy task should insert");

        init_metadata_db(&db).expect("a broken legacy task must not block startup");

        let remaining: usize = db
            .query_row("SELECT COUNT(*) FROM content_repair_tasks", [], |row| {
                row.get(0)
            })
            .expect("repair task count should load");
        assert_eq!(
            remaining, 0,
            "the regenerable corrupt task must be discarded"
        );
    }

    #[tokio::test]
    async fn unreadable_content_repair_tasks_do_not_block_queue_reads() {
        let metadata_db_path = sqlite_test_db_path("unreadable-content-repair-task");
        let store = SqliteMetadataStore::open(&metadata_db_path)
            .await
            .expect("sqlite metadata store should open");

        for manifest_hash in ["broken-selected-task", "broken-all-task"] {
            let db = store
                .metadata_conn()
                .expect("metadata connection should open");
            db.execute(
                "INSERT INTO content_repair_tasks (
                     manifest_hash, next_attempt_unix, source_fingerprint, task_json
                 ) VALUES (?1, ?2, ?3, ?4)",
                params![manifest_hash, 0, "current", b"{not valid json".to_vec()],
            )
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

    #[test]
    fn init_metadata_db_rejects_future_schema_version() {
        let db = Connection::open_in_memory().expect("in-memory sqlite should open");

        init_metadata_db(&db).expect("metadata schema should initialize");
        db.execute(
            "UPDATE metadata_meta SET value = ?2 WHERE key = ?1",
            params!["schema_version", "99"],
        )
        .expect("future schema version should write");

        let err = init_metadata_db(&db).expect_err("future schema version should fail");
        assert!(
            err.to_string()
                .contains("unsupported sqlite metadata schema version: 99")
        );
    }

    #[tokio::test]
    async fn conditional_invalid_media_cleanup_preserves_rewritten_row() {
        let metadata_db_path = sqlite_test_db_path("conditional-invalid-media-cleanup");
        let store = SqliteMetadataStore::open(&metadata_db_path)
            .await
            .expect("sqlite metadata store should open");
        let content_fingerprint = "fingerprint-1".to_string();
        let invalid_payload = br#"{"broken":true}"#.to_vec();
        let valid_payload = serde_json::to_vec_pretty(&CachedMediaMetadata {
            schema_version: crate::storage::media_cache::MEDIA_CACHE_SCHEMA_VERSION,
            content_fingerprint: content_fingerprint.clone(),
            source_manifest_hash: "manifest-1".to_string(),
            status: MediaCacheStatus::Ready,
            media_type: Some("image".to_string()),
            mime_type: Some("image/jpeg".to_string()),
            width: Some(64),
            height: Some(48),
            orientation: Some(1),
            taken_at_unix: Some(1),
            taken_at_timezone_known: None,
            date_encoded_unix: None,
            date_encoded_timezone_known: None,
            duration_millis: None,
            frame_rate_millihertz: None,
            total_bitrate_bps: None,
            codec_name: None,
            codec_fourcc: None,
            gps: None,
            has_embedded_gps_properties: false,
            photo: None,
            thumbnail: None,
            source_size_bytes: 1024,
            generated_at_unix: 2,
            retry_after_unix: None,
            error: None,
        })
        .expect("valid media metadata should serialize");

        store
            .write({
                let content_fingerprint = content_fingerprint.clone();
                let invalid_payload = invalid_payload.clone();
                move |db| {
                    db.execute(
                        "INSERT INTO media_cache (content_fingerprint, metadata_json)
                         VALUES (?1, ?2)",
                        params![content_fingerprint, invalid_payload],
                    )?;
                    Ok(())
                }
            })
            .await
            .expect("invalid row should persist");

        let observed_payload = store
            .read({
                let content_fingerprint = content_fingerprint.clone();
                move |db| {
                    db.query_row(
                        "SELECT metadata_json FROM media_cache WHERE content_fingerprint = ?1",
                        params![content_fingerprint],
                        |row| row.get::<_, Vec<u8>>(0),
                    )
                    .map_err(Into::into)
                }
            })
            .await
            .expect("invalid row should load");
        assert!(
            serde_json::from_slice::<CachedMediaMetadata>(&observed_payload).is_err(),
            "fixture payload should remain invalid"
        );

        store
            .write({
                let content_fingerprint = content_fingerprint.clone();
                let valid_payload = valid_payload.clone();
                move |db| {
                    db.execute(
                        "INSERT INTO media_cache (content_fingerprint, metadata_json)
                         VALUES (?1, ?2)
                         ON CONFLICT(content_fingerprint) DO UPDATE SET metadata_json = excluded.metadata_json",
                        params![content_fingerprint, valid_payload],
                    )?;
                    Ok(())
                }
            })
            .await
            .expect("valid row should replace invalid row");

        let deleted = store
            .delete_invalid_media_cache_row_if_payload_matches(
                content_fingerprint.clone(),
                observed_payload,
            )
            .await
            .expect("conditional cleanup should succeed");
        assert!(!deleted, "cleanup should not delete rewritten row");

        let remaining_payload = store
            .read(move |db| {
                db.query_row(
                    "SELECT metadata_json FROM media_cache WHERE content_fingerprint = ?1",
                    params![content_fingerprint],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .map_err(Into::into)
            })
            .await
            .expect("rewritten row should remain present");
        assert_eq!(remaining_payload, valid_payload);

        let _ = std::fs::remove_file(metadata_db_path);
    }
}
