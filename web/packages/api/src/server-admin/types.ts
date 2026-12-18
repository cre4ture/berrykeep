import type {
  StoreHistoryRestoreEntry,
  StoreHistoryRestoreResponse,
  StoreHistoryResponse,
  VersionGraphResponse
} from "../client-ui/types";
import type { LogsResponse, ServerLogEntry } from "../shared/logs";
import type {
  GalleryMapConfiguration,
  GalleryMapConfigurationResponse,
  GalleryMapVariantAsset
} from "../shared/map-config";
import type {
  StoreIndexEntry,
  StoreIndexDeltaResponse,
  StoreIndexMediaSummary,
  StoreIndexResponse,
  StoreListMediaFilter,
  StoreListRequestOptions,
  StoreListSortOrder,
  StoreListView
} from "../shared/store-index";

export type AdminSessionStatus = {
  login_required: boolean;
  authenticated: boolean;
  session_expires_at_unix: number | null;
  token_override_enabled: boolean;
};

export type AdminWebService = {
  id: string;
  name: string;
  description?: string | null;
  upstream_url: string;
  allowed_device_ids: string[];
  enabled: boolean;
  tls_ca_pem?: string | null;
  tls_certificate_sha256?: string | null;
  tls_server_name?: string | null;
};

export type AdminWebServiceUpsertRequest = AdminWebService;

export type AdminSnapshotSummary = {
  id: string;
} & Record<string, unknown>;

export type AdminStoreEntry = StoreIndexEntry;

export type AdminStoreListResponse = StoreIndexResponse;

export type AdminStoreHistoryResponse = StoreHistoryResponse;

export type AdminStoreHistoryRestoreEntry = StoreHistoryRestoreEntry;

export type AdminStoreHistoryRestoreResponse = StoreHistoryRestoreResponse;

export type AdminStoreGetResponse = {
  key: string;
  snapshot?: string | null;
  version?: string | null;
  value: string;
  truncated?: boolean;
  total_size_bytes?: number;
  preview_size_bytes?: number | null;
};

export type AdminVersionGraphResponse = VersionGraphResponse;

export type {
  StoreIndexDeltaResponse,
  StoreIndexMediaSummary,
  StoreListMediaFilter,
  StoreListRequestOptions,
  StoreListSortOrder,
  StoreListView
};

export type AdminMapDatasetImportState = "running" | "failed" | "completed";

export type AdminMapDatasetImportJobView = {
  job_id: string;
  state: AdminMapDatasetImportState;
  dataset_filename: string;
  source_display: string;
  variant_id?: string | null;
  asset?: GalleryMapVariantAsset | null;
  logical_key: string;
  manifest_key: string;
  part_size_bytes: number;
  total_size_bytes: number;
  total_parts: number;
  completed_parts: number;
  completed_bytes: number;
  current_part_index?: number | null;
  current_part_id?: string | null;
  current_part_key?: string | null;
  current_part_size_bytes?: number | null;
  current_part_completed_bytes: number;
  manifest_uploaded: boolean;
  retry_count: number;
  next_retry_at_unix?: number | null;
  last_error?: string | null;
  started_at_unix: number;
  updated_at_unix: number;
  finished_at_unix?: number | null;
  progress_percent: number;
};

export type AdminMapDatasetImportStatusResponse = {
  active_job?: AdminMapDatasetImportJobView | null;
  can_start_new: boolean;
};

export type StartAdminMapDatasetImportResponse = {
  started: boolean;
  status: AdminMapDatasetImportStatusResponse;
};

export type NaturalEarthImportState = "running" | "ready" | "failed";

export type NaturalEarthImportProfile =
  | "physical"
  | "physical_with_labels"
  | "physical_vector"
  | "cross_blended_hypso"
  | "natural_earth_one";

export type NaturalEarthImportLogEntry = {
  timestamp_unix: number;
  message: string;
};

export type NaturalEarthImportArtifactView = {
  variant_id: string;
  asset: GalleryMapVariantAsset;
  logical_key: string;
  manifest_key: string;
  logical_size_bytes: number;
};

export type NaturalEarthImportJobView = {
  id: string;
  state: NaturalEarthImportState;
  profile: NaturalEarthImportProfile;
  phase: string;
  source_url: string;
  logical_key: string;
  manifest_key: string;
  logical_size_bytes: number;
  artifacts: NaturalEarthImportArtifactView[];
  error?: string | null;
  log_entries: NaturalEarthImportLogEntry[];
  started_at_unix: number;
  updated_at_unix: number;
};

export type NaturalEarthImportStatusResponse = {
  active_job?: NaturalEarthImportJobView | null;
  can_start_new: boolean;
};

export type AdminGalleryMapConfiguration = GalleryMapConfiguration;
export type AdminGalleryMapConfigurationResponse = GalleryMapConfigurationResponse;

export type DataChangeAction = "upload" | "rename" | "copy" | "delete";

export type DataChangeActorKind = "client" | "admin" | "unknown";

export type DataChangeUploadMode = "direct" | "chunked";

export type DataChangeEvent = {
  event_id: string;
  action: DataChangeAction;
  path: string;
  from_path?: string | null;
  to_path?: string | null;
  recursive: boolean;
  affected_path_count: number;
  total_size_bytes?: number | null;
  version_id?: string | null;
  snapshot_id?: string | null;
  upload_mode?: DataChangeUploadMode | null;
  actor_kind: DataChangeActorKind;
  actor_id?: string | null;
  actor_label?: string | null;
  actor_credential_fingerprint?: string | null;
  actor_source_node?: string | null;
  recorded_by_node_id: string;
  created_at_unix: number;
};

export type DataChangeEventsCursor = {
  created_at_unix: number;
  event_id: string;
};

export type DataChangeEventsResponse = {
  entries: DataChangeEvent[];
  next_cursor?: DataChangeEventsCursor | null;
};

export type ClientConnectionTransport =
  | "http_request"
  | "direct_transport"
  | "relay_transport";

export type ClientConnectionCursor = {
  connected_at_unix: number;
  connection_id: string;
};

export type ClientConnectionSummary = {
  total: number;
  http_requests: number;
  direct_transport: number;
  relay_transport: number;
};

export type ClientConnectionEntry = {
  connection_id: string;
  device_id: string;
  label: string | null;
  credential_fingerprint: string | null;
  connection_name: string | null;
  transport: ClientConnectionTransport;
  connected_at_unix: number;
  last_activity_at_unix: number;
  method: string | null;
  path: string | null;
  session_id: string | null;
  rendezvous_url: string | null;
};

export type ClientConnectionsResponse = {
  summary: ClientConnectionSummary;
  entries: ClientConnectionEntry[];
  next_cursor?: ClientConnectionCursor | null;
};

export type ClusterSummary = {
  local_node_id: string;
  local_node_retired?: boolean;
  membership_ready?: boolean;
  pending_membership_nodes?: string[];
  total_nodes: number;
  online_nodes: number;
  offline_nodes: number;
  policy: {
    replication_factor: number;
    min_distinct_labels: Record<string, number>;
    accepted_over_replication_items: number;
  };
};

export type NodeRetirement = {
  schema_version: number;
  retirement_id: string;
  cluster_id: string;
  target_node_id: string;
  initiated_by_node_id: string;
  request_id: string;
  hostname?: string | null;
  quic_endpoint_ids?: string[];
  actor: string;
  reason: string;
  created_at_unix: number;
};

export type NodeRetirementStatus = {
  retirement: NodeRetirement;
  applied_locally: boolean;
  applied_nodes: string[];
  pending_nodes: string[];
  replication_factor: number;
  eligible_nodes: number;
  policy_capacity_sufficient: boolean;
  policy_warnings: string[];
};

export type NodeRetirementPreflight = {
  blockers?: string[];
  compatibility_warnings?: string[];
  node: NodeDescriptor;
  known_subjects: number;
  subjects_without_another_online_source: number;
  remaining_online_nodes: number;
  replication_factor: number;
  policy_warnings: string[];
};

export type RetireNodeRequest = {
  reason: string;
  confirm_node_id: string;
  idempotency_key: string;
};

export type NodeDescriptor = {
  node_id: string;
  hostname?: string | null;
  software_version?: string | null;
  reachability: {
    public_api_url?: string | null;
    public_direct_urls?: string[];
    peer_api_url?: string | null;
    peer_direct_urls?: string[];
    relay_required: boolean;
  };
  capabilities: {
    public_api: boolean;
    peer_api: boolean;
    relay_tunnel: boolean;
  };
  labels: Record<string, string>;
  capacity_bytes: number;
  free_bytes: number;
  storage_stats?: StorageStatsSample | null;
  last_heartbeat_unix: number;
  status: "online" | "offline";
};

export type ReplicationPlan = {
  generated_at_unix: number;
  under_replicated: number;
  over_replicated: number;
  cleanup_deferred_items: number;
  cleanup_deferred_extra_nodes: number;
  items: Array<{
    key: string;
    desired_nodes: string[];
    current_nodes: string[];
    missing_nodes: string[];
    extra_nodes: string[];
    cleanup_option: "none" | "deferred_within_tolerance" | "recommended";
    deferred_extra_nodes: number;
  }>;
};

export type ReplicationRepairScope = "local" | "cluster";

export type RepairRunTrigger =
  | "manual_request"
  | "startup_repair"
  | "background_audit"
  | "data_scrub_auto_repair"
  | "autonomous_post_write"
  | "peer_cluster_request";

export type RepairRunStatus =
  | "completed"
  | "skipped_no_gaps"
  | "partially_repaired"
  | "waiting_for_source"
  | "unresolved"
  | "timed_out";

export type RepairActivityState = "idle" | "scheduled" | "running";
export type RepairActiveRunPhase = "preparing" | "queued" | "running";

export type StartupRepairStatus =
  | "disabled"
  | "scheduled"
  | "running"
  | "skipped_no_gaps"
  | "completed"
  | "timed_out";

export type RepairPlanSummary = {
  generated_at_unix: number;
  under_replicated: number;
  over_replicated: number;
  cleanup_deferred_items: number;
  cleanup_deferred_extra_nodes: number;
  item_count: number;
};

export type RepairRunSummary = {
  attempted_transfers: number;
  successful_transfers: number;
  failed_transfers: number;
  skipped_items: number;
  skipped_backoff: number;
  skipped_max_retries: number;
  skipped_detail_count: number;
  last_error?: string | null;
  nodes_contacted?: number | null;
  failed_nodes?: number | null;
};

export type RepairRunRecord = {
  run_id: string;
  reporting_node_id: string;
  scope: ReplicationRepairScope;
  trigger: RepairRunTrigger;
  status: RepairRunStatus;
  started_at_unix: number;
  finished_at_unix: number;
  duration_ms: number;
  plan_summary: RepairPlanSummary;
  summary?: RepairRunSummary | null;
  report?: Record<string, unknown> | null;
};

export type RepairLogEntry = {
  captured_at_unix: number;
  report_node_id: string;
  event: string;
  detail: string;
  subject?: string | null;
  key?: string | null;
  version_id?: string | null;
  source_node_id?: string | null;
  target_node_id?: string | null;
  context?: Record<string, unknown> | null;
};

export type RepairActiveRun = {
  run_id: string;
  scope: ReplicationRepairScope;
  trigger: RepairRunTrigger;
  started_at_unix: number;
  phase: RepairActiveRunPhase;
  last_log_at_unix?: number | null;
  live_log: RepairLogEntry[];
  live_log_truncated?: boolean;
};

export type RepairHistoryResponse = {
  retention_secs: number;
  runs: RepairRunRecord[];
};

export type RepairActivityStatusResponse = {
  state: RepairActivityState;
  startup_status: StartupRepairStatus;
  queued_manual_repairs: number;
  queued_automatic_repairs: number;
  active_runs: RepairActiveRun[];
  latest_run?: RepairRunRecord | null;
};

export type ManualRepairActionDescriptor = {
  id: string;
  label: string;
  description: string;
  dry_run_supported: boolean;
  destructive: boolean;
};

export type ManualRepairActionListResponse = {
  actions: ManualRepairActionDescriptor[];
};

export type ManualRepairActionRunRequest = {
  dry_run?: boolean;
};

export type ManualRepairActionActivityState = "idle" | "running";

export type ManualRepairActionRunStatus = "completed" | "failed";

export type ManualRepairActionActiveRun = {
  run_id: string;
  action_id: string;
  dry_run: boolean;
  started_at_unix: number;
};

export type ManualRepairActionRunRecord = {
  run_id: string;
  action_id: string;
  dry_run: boolean;
  status: ManualRepairActionRunStatus;
  started_at_unix: number;
  finished_at_unix: number;
  duration_ms: number;
  changed: boolean;
  summary: string;
  report?: Record<string, unknown> | null;
  last_error?: string | null;
};

export type ManualRepairActionActivityStatusResponse = {
  state: ManualRepairActionActivityState;
  active_runs: ManualRepairActionActiveRun[];
};

export type ManualRepairActionHistoryResponse = {
  retention_secs: number;
  runs: ManualRepairActionRunRecord[];
};

export type ManualRepairActionTriggerResponse = {
  started: boolean;
  active_run?: ManualRepairActionActiveRun | null;
};

export type DataScrubScope = "local" | "cluster";

export type DataScrubRunTrigger =
  | "manual_request"
  | "scheduled"
  | "peer_cluster_request";

export type DataScrubRunStatus = "clean" | "issues_detected" | "failed";

export type DataScrubActivityState = "idle" | "running";

export type DataScrubIssueKind =
  | "manifest_missing"
  | "manifest_unreadable"
  | "manifest_invalid"
  | "manifest_hash_mismatch"
  | "manifest_key_mismatch"
  | "manifest_size_mismatch"
  /** Serialized by historical scrub records; new scrubs no longer emit it. */
  | "replica_incomplete"
  | "chunk_missing"
  | "chunk_unreadable"
  | "chunk_size_mismatch"
  | "chunk_hash_mismatch";

export type DataScrubIssue = {
  kind: DataScrubIssueKind;
  key?: string | null;
  object_id?: string | null;
  version_id?: string | null;
  manifest_hash?: string | null;
  chunk_hash?: string | null;
  detail: string;
};

export type DataScrubReport = {
  current_keys_scanned: number;
  version_indexes_scanned: number;
  version_records_scanned: number;
  manifests_scanned: number;
  chunks_scanned: number;
  chunks_not_required_locally?: number;
  manifests_not_required_locally?: number;
  bytes_scanned: number;
  issue_count: number;
  sampled_issue_count: number;
  issue_sample_truncated: boolean;
  issues: DataScrubIssue[];
};

export type DataScrubActiveRun = {
  run_id: string;
  trigger: DataScrubRunTrigger;
  started_at_unix: number;
};

export type DataScrubRunRecord = {
  run_id: string;
  reporting_node_id: string;
  trigger: DataScrubRunTrigger;
  status: DataScrubRunStatus;
  started_at_unix: number;
  finished_at_unix: number;
  duration_ms: number;
  summary: DataScrubReport;
  last_error?: string | null;
};

export type DataScrubHistoryResponse = {
  retention_secs: number;
  runs: DataScrubRunRecord[];
};

export type DataScrubActivityStatusResponse = {
  state: DataScrubActivityState;
  enabled: boolean;
  interval_secs: number;
  retention_secs: number;
  active_runs: DataScrubActiveRun[];
  latest_run?: DataScrubRunRecord | null;
};

export type DataScrubClusterNodeStatus = {
  node_id: string;
  state: DataScrubActivityState;
  enabled: boolean;
  interval_secs: number;
  retention_secs: number;
  active_runs: DataScrubActiveRun[];
  latest_run?: DataScrubRunRecord | null;
};

export type DataScrubClusterSkippedNode = {
  node_id: string;
  error: string;
};

export type DataScrubClusterStatusResponse = {
  nodes: DataScrubClusterNodeStatus[];
  skipped_nodes: DataScrubClusterSkippedNode[];
  runs: DataScrubRunRecord[];
};

export type DataScrubTriggerNodeResult = {
  node_id: string;
  started: boolean;
  active_run?: DataScrubActiveRun | null;
  error?: string | null;
};

export type DataScrubTriggerResponse = {
  scope: DataScrubScope;
  nodes_contacted: number;
  failed_nodes: number;
  node_results: DataScrubTriggerNodeResult[];
};

export type HostDependencyStatus = "ready" | "missing" | "builtin" | "optional" | "not_applicable";

export type HostDependencySeverity = "info" | "warning" | "critical";

export type HostDependencyCheck = {
  id: string;
  feature: string;
  status: HostDependencyStatus;
  severity?: HostDependencySeverity | null;
  summary: string;
  detail: string;
  configured_path?: string | null;
  resolved_path?: string | null;
  install_hint?: string | null;
};

export type HostDependencyReport = {
  host_os: string;
  generated_at_unix: number;
  checks: HostDependencyCheck[];
};

export type { LogsResponse, ServerLogEntry };

export type ServerHealthResponse = {
  node_id?: string;
  role?: string;
  online?: boolean;
  mode?: string;
  state?: string;
  data_dir?: string;
  version?: string;
  revision?: string;
};

export type HardwareHealthCollectorState = "ready" | "degraded" | "unavailable";

export type HardwareHealthSeverity = "info" | "warn" | "critical";

export type HardwareHealthCollectorStatus = {
  collector_id: string;
  label: string;
  state: HardwareHealthCollectorState;
  available: boolean;
  last_collected_at_unix?: number | null;
  last_error_code?: string | null;
  detail: string;
};

export type HardwareComponentLifecycle = {
  first_seen_at_unix: number;
  last_seen_at_unix: number;
  sighting_count: number;
};

export type HardwareSystemInfo = {
  vendor?: string | null;
  product_name?: string | null;
  product_version?: string | null;
  board_vendor?: string | null;
  board_name?: string | null;
  board_version?: string | null;
  bios_vendor?: string | null;
  bios_version?: string | null;
  bios_date?: string | null;
};

export type HardwareCpuPackage = {
  component_ref: string;
  component_instance_id: string;
  lifecycle: HardwareComponentLifecycle;
  vendor_id?: string | null;
  model_name?: string | null;
  family?: string | null;
  model?: string | null;
  stepping?: string | null;
  microcode?: string | null;
  nominal_frequency_mhz?: number | null;
  logical_cpu_count: number;
  physical_core_count?: number | null;
};

export type HardwareMemoryInfo = {
  installed_bytes: number;
  page_size_bytes?: number | null;
  details_complete: boolean;
};

export type HardwareStorageSmartInfo = {
  smart_available: boolean;
  smart_passed?: boolean | null;
  temperature_celsius?: number | null;
  power_on_hours?: number | null;
  power_cycle_count?: number | null;
  unsafe_shutdown_count?: number | null;
  percentage_used?: number | null;
  available_spare_percent?: number | null;
  available_spare_threshold_percent?: number | null;
  data_units_read?: number | null;
  data_units_written?: number | null;
  media_errors?: number | null;
  error_log_entries?: number | null;
  reallocated_sector_count?: number | null;
  pending_sector_count?: number | null;
  offline_uncorrectable_sector_count?: number | null;
  crc_error_count?: number | null;
};

export type HardwareStorageDevice = {
  component_ref: string;
  component_instance_id: string;
  lifecycle: HardwareComponentLifecycle;
  block_device_name: string;
  vendor?: string | null;
  model?: string | null;
  firmware_version?: string | null;
  capacity_bytes?: number | null;
  interface_type: string;
  bus_type?: string | null;
  is_rotational?: boolean | null;
  logical_sector_size_bytes?: number | null;
  physical_sector_size_bytes?: number | null;
  pci_slot?: string | null;
  driver?: string | null;
  smart?: HardwareStorageSmartInfo | null;
};

export type HardwareNetworkInterface = {
  component_ref: string;
  component_instance_id: string;
  lifecycle: HardwareComponentLifecycle;
  interface_name: string;
  oper_state?: string | null;
  carrier?: boolean | null;
  speed_mbps?: number | null;
  driver?: string | null;
  pci_slot?: string | null;
  vendor_id?: string | null;
  device_id?: string | null;
};

export type HardwareInventory = {
  host_os: string;
  architecture: string;
  kernel_version?: string | null;
  system: HardwareSystemInfo;
  cpu_packages: HardwareCpuPackage[];
  memory: HardwareMemoryInfo;
  storage_devices: HardwareStorageDevice[];
  network_interfaces: HardwareNetworkInterface[];
};

export type HardwareNodeLifecycle = {
  node_first_seen_at_unix: number;
  inventory_last_changed_at_unix: number;
  boot_id?: string | null;
  booted_at_unix?: number | null;
  uptime_seconds?: number | null;
  cumulative_observed_uptime_seconds: number;
};

export type HardwareHealthFinding = {
  source: string;
  category: string;
  finding_code: string;
  severity: HardwareHealthSeverity;
  component_ref?: string | null;
  component_instance_id?: string | null;
  first_seen_at_unix: number;
  last_seen_at_unix: number;
  occurrence_count: number;
  summary: string;
  evidence: Record<string, unknown>;
};

export type HardwareHealthReport = {
  reporting_node_id: string;
  generated_at_unix: number;
  berrykeep_version: string;
  berrykeep_revision: string;
  hardware_profile_id: string;
  inventory: HardwareInventory;
  node_lifecycle: HardwareNodeLifecycle;
  collectors: HardwareHealthCollectorStatus[];
  findings: HardwareHealthFinding[];
  health_notes: string[];
};

export type HardwareHealthCurrentResponse = {
  report?: HardwareHealthReport | null;
  collecting: boolean;
  last_attempt_unix?: number | null;
  last_success_unix?: number | null;
  last_error?: string | null;
};

export type TelemetryEnabledSource = "env" | "admin_override";

export type TelemetrySentHistoryEntry = {
  sent_at_unix: number;
  payload: Record<string, unknown>;
};

export type TelemetrySettingsResponse = {
  enabled: boolean;
  enabled_source: TelemetryEnabledSource;
  env_default_enabled: boolean;
  telemetry_subject_id?: string | null;
  collector_url: string;
  send_interval_secs: number;
  last_sent_at_unix?: number | null;
  last_send_error?: string | null;
  sent_history: TelemetrySentHistoryEntry[];
};

export type TelemetrySettingsUpdateRequest = {
  enabled: boolean;
};

export type TelemetryPreviewResponse = {
  payload?: Record<string, unknown> | null;
  unavailable_reason?: string | null;
};

export type StorageStatsSample = {
  collected_at_unix: number;
  latest_snapshot_id?: string | null;
  latest_snapshot_created_at_unix?: number | null;
  latest_snapshot_object_count: number;
  chunk_store_bytes: number;
  manifest_store_bytes: number;
  metadata_db_bytes: number;
  media_cache_bytes: number;
  latest_snapshot_logical_bytes: number;
  latest_snapshot_unique_chunk_bytes: number;
  storage_paths?: StoragePathStats[];
};

export type StoragePathState = "active" | "draining" | "disabled";

export type StoragePathConfig = {
  id: string;
  path: string;
  state: StoragePathState;
  weight: number;
  reserve_bytes: number;
};

export type StoragePoolConfig = {
  version: number;
  paths: StoragePathConfig[];
};

export type StoragePathStats = {
  id: string;
  path: string;
  state: StoragePathState;
  available: boolean;
  capacity_bytes?: number | null;
  free_bytes?: number | null;
  chunk_store_bytes: number;
  manifest_store_bytes: number;
  last_error?: string | null;
};

export type StoragePoolStatusResponse = {
  config_path: string;
  config: StoragePoolConfig;
  paths: StoragePathStats[];
};

export type StoragePoolConfigMutationResponse = {
  config_path: string;
  restart_required: boolean;
};

export type StoragePoolRebalanceReport = {
  moved_chunks: number;
  moved_manifests: number;
  skipped_invalid_entries: number;
};

export type HostStorageVolume = {
  name: string;
  mount_path: string;
  file_system: string;
  total_bytes: number;
  available_bytes: number;
  removable: boolean;
  read_only: boolean;
};

export type HostStorageInventoryResponse = {
  platform: string;
  volumes: HostStorageVolume[];
};

export type PrepareHostStorageDirectoryRequest = {
  mount_path: string;
  directory_name: string;
};

export type PrepareHostStorageDirectoryResponse = {
  mount_path: string;
  path: string;
  directory_created: boolean;
  write_check: "passed";
};

export type StorageStatsCurrentResponse = {
  sample?: StorageStatsSample | null;
  collecting: boolean;
  last_attempt_unix?: number | null;
  last_success_unix?: number | null;
  last_error?: string | null;
};

export type ChildProcessStat = {
  pid: number;
  name: string;
  cpu_percent: number;
  memory_bytes: number;
  disk_read_bytes_per_sec: number;
  disk_write_bytes_per_sec: number;
};

export type TemperatureComponentStat = {
  label: string;
  temperature_celsius?: number | null;
  max_celsius?: number | null;
  critical_celsius?: number | null;
};

export type ProcessStatsSample = {
  collected_at_unix: number;
  main_cpu_percent: number;
  main_memory_bytes: number;
  main_disk_read_bytes_per_sec: number;
  main_disk_write_bytes_per_sec: number;
  children_cpu_percent: number;
  children_memory_bytes: number;
  children_disk_read_bytes_per_sec: number;
  children_disk_write_bytes_per_sec: number;
  children_count: number;
  temperature_component_count: number;
  temperature_reporting_component_count: number;
  hottest_temperature_celsius?: number | null;
  average_temperature_celsius?: number | null;
};

export type ProcessStatsCurrentResponse = {
  sample?: ProcessStatsSample | null;
  children: ChildProcessStat[];
  temperature_components: TemperatureComponentStat[];
  logical_cpu_count: number;
};

export type CurrentObjectsCacheStats = {
  resident_entries: number;
  capacity: number;
  estimated_resident_bytes: number;
};

export type GcPassSummary = {
  collected_at_unix: number;
  dry_run: boolean;
  retained_manifests_processed: number;
  peak_manifest_batch_size: number;
  deleted_manifests: number;
  deleted_chunks: number;
};

export type MemoryAttributionSample = {
  collected_at_unix: number;
  current_objects_cache: CurrentObjectsCacheStats;
  current_objects_total_count: number;
  in_flight_upload_session_count: number;
  in_flight_upload_bytes: number;
  last_gc_pass?: GcPassSummary | null;
};

export type MetadataDbBackendKind = "sqlite" | "turso";

export type MetadataDbTableLogicalBreakdown = {
  table: string;
  row_count: number;
  tracked_value_bytes: number;
  average_tracked_value_bytes?: number | null;
  tracked_columns: string[];
};

export type MetadataDbLogicalDistribution = {
  backend: MetadataDbBackendKind;
  generated_at_unix: number;
  total_row_count: number;
  total_tracked_value_bytes: number;
  tables: MetadataDbTableLogicalBreakdown[];
};

export type MetadataDbLogicalDistributionActivityState = "idle" | "running";

export type MetadataDbLogicalDistributionProgress = {
  completed_tables: number;
  total_tables: number;
  current_table?: string | null;
};

export type MetadataDbLogicalDistributionStatusResponse = {
  state: MetadataDbLogicalDistributionActivityState;
  backend: MetadataDbBackendKind;
  started_at_unix?: number | null;
  finished_at_unix?: number | null;
  last_error?: string | null;
  progress?: MetadataDbLogicalDistributionProgress | null;
  distribution?: MetadataDbLogicalDistribution | null;
};

export type MetadataDbLogicalDistributionTriggerResponse = {
  started: boolean;
  status: MetadataDbLogicalDistributionStatusResponse;
};

export type AdminMediaCacheClearResponse = {
  deleted_metadata_records: number;
  deleted_thumbnail_files: number;
  deleted_thumbnail_bytes: number;
  cleared_at_unix: number;
};

export type SetupStatus = {
  state: "uninitialized" | "pending_join" | "recovery" | "online";
  data_dir: string;
  bind_addr: string;
  bootstrap_tls_cert_path: string;
  bootstrap_tls_fingerprint: string | null;
  cluster_id: string | null;
  node_id: string | null;
  recovery_reason?: Record<string, unknown> | null;
  metadata_backend: MetadataDbBackendKind;
  available_metadata_backends: MetadataDbBackendKind[];
  pending_join_request: Record<string, unknown> | null;
};

export type SetupTransitionResponse = {
  status: string;
  cluster_id: string;
  node_id: string;
  public_url: string | null;
  metadata_backend: MetadataDbBackendKind;
  restart_required: boolean;
};

export type BootstrapBundle = Record<string, unknown> & {
  cluster_id?: string;
  relay_mode?: string;
  rendezvous_mtls_required?: boolean;
  rendezvous_urls?: string[];
  direct_endpoints?: Array<{
    url: string;
    usage?: string | null;
    node_id?: string | null;
  }>;
  trust_roots?: {
    cluster_ca_pem?: string | null;
    public_api_ca_pem?: string | null;
    rendezvous_ca_pem?: string | null;
  };
};

export type BootstrapClaimTrust = {
  ca_der_b64u?: string | null;
  ca_pem?: string | null;
  mode?: "rendezvous_ca_der_b64u" | "rendezvous_ca_pem";
};

export type BootstrapClaim = Record<string, unknown> & {
  v?: number;
  c?: string;
  n?: string;
  r?: string[];
  t?: string;
  k?: string;
  version?: number;
  kind?: string;
  cluster_id?: string;
  target_node_id?: string;
  rendezvous_url?: string;
  rendezvous_urls?: string[];
  trust?: BootstrapClaimTrust;
  claim_token?: string;
  expires_at_unix?: number;
};

export type BootstrapClaimIssueResponse = {
  bootstrap_bundle: BootstrapBundle;
  bootstrap_claim: BootstrapClaim;
};

export type NodeEnrollmentPackage = Record<string, unknown> & {
  bootstrap?: Record<string, unknown>;
  public_tls_material?: Record<string, unknown> | null;
  internal_tls_material?: Record<string, unknown> | null;
};

export type ClientCredentialView = {
  device_id: string;
  label: string | null;
  public_key_fingerprint: string | null;
  credential_fingerprint: string | null;
  created_at_unix: number;
  revocation_reason: string | null;
  revoked_by_actor: string | null;
  revoked_by_source_node: string | null;
  revoked_at_unix: number | null;
};

export type ClientBootstrapClaimStatus = "pending" | "redeemed" | "expired";

export type ClientBootstrapClaimView = {
  claim_id: string;
  claim_fingerprint: string;
  label: string | null;
  target_node_id: string;
  rendezvous_urls: string[];
  created_at_unix: number;
  expires_at_unix: number;
  used_at_unix: number | null;
  consumed_by_device_id: string | null;
  status: ClientBootstrapClaimStatus;
};

export type S3BucketVersioningStatus = "disabled" | "enabled";

export type S3BucketView = {
  bucket_name: string;
  root_prefix: string;
  versioning_status: S3BucketVersioningStatus;
  read_only: boolean;
  created_at_unix: number;
  updated_at_unix: number;
  created_by: string | null;
  deleted_at_unix: number | null;
};

export type S3AccessKeyView = {
  access_key_id: string;
  description: string | null;
  bucket_scope: string[];
  prefix_scope: string[];
  allow_list: boolean;
  allow_read: boolean;
  allow_write: boolean;
  allow_delete: boolean;
  allow_manage: boolean;
  created_at_unix: number;
  updated_at_unix: number;
  last_used_at_unix: number | null;
  revoked_at_unix: number | null;
  secret_fingerprint: string;
};

export type S3ControlPlaneStatusResponse = {
  listener_enabled: boolean;
  public_url: string | null;
  tls_enabled: boolean;
  gateway_command_hint: string;
  local_generation: number;
  last_applied_at_unix: number | null;
  last_source_node_id: string | null;
  last_error: string | null;
  bucket_count: number;
  access_key_count: number;
};

export type CreateS3BucketRequest = {
  bucket_name: string;
  root_prefix?: string | null;
  versioning_status?: S3BucketVersioningStatus | null;
  read_only?: boolean;
};

export type CreateS3AccessKeyRequest = {
  description?: string | null;
  bucket_scope?: string[];
  prefix_scope?: string[];
  allow_list?: boolean;
  allow_read?: boolean;
  allow_write?: boolean;
  allow_delete?: boolean;
  allow_manage?: boolean;
};

export type CreateS3AccessKeyResponse = {
  access_key_id: string;
  secret_access_key: string;
  view: S3AccessKeyView;
};

export type NodeCertificateStatus = {
  name: string;
  configured: boolean;
  cert_path: string | null;
  metadata_path: string | null;
  issued_at_unix: number | null;
  renew_after_unix: number | null;
  expires_at_unix: number | null;
  seconds_until_expiry: number | null;
  certificate_fingerprint: string | null;
  metadata_matches_certificate: boolean | null;
  state: string;
};

export type NodeCertificateStatusResponse = {
  public_tls: NodeCertificateStatus;
  internal_tls: NodeCertificateStatus;
  auto_renew: {
    enabled: boolean;
    enrollment_path: string | null;
    issuer_url: string | null;
    check_interval_secs: number | null;
    last_attempt_unix: number | null;
    last_success_unix: number | null;
    last_error: string | null;
    restart_required: boolean;
  };
};

export type RendezvousConfigView = {
  effective_urls: string[];
  editable_urls: string[];
  managed_embedded_url: string | null;
  registration_enabled: boolean;
  registration_interval_secs: number;
  disconnected_retry_interval_secs: number;
  endpoint_registrations: {
    url: string;
    status: "pending" | "connected" | "disconnected";
    last_attempt_unix: number | null;
    last_success_unix: number | null;
    consecutive_failures: number;
    last_error: string | null;
    software_version: string | null;
  }[];
  mtls_required: boolean;
  persistence_source: "node_enrollment" | "runtime_only";
  persisted: boolean;
};

export type RendezvousContactConfiguration = {
  schema_version: number;
  rendezvous_urls: string[];
};

export type RendezvousContactConfigurationResponse = {
  configuration: RendezvousContactConfiguration;
  stored: boolean;
  version_id?: string | null;
};

export type DirectEndpointsConfigView = {
  effective_public_urls: string[];
  editable_public_urls: string[];
  primary_public_url: string | null;
  effective_peer_urls: string[];
  editable_peer_urls: string[];
  primary_peer_url: string | null;
  persistence_source: "node_enrollment" | "runtime_only";
  persisted: boolean;
};

export type NodeConnectionPriorityView = {
  priority: number;
  min_priority: number;
  max_priority: number;
  persistence_source: "node_enrollment" | "runtime_only";
  persisted: boolean;
};

export type ManagedControlPlanePromotionPackage = {
  signer_backup: Record<string, unknown>;
  rendezvous_failover: Record<string, unknown>;
};

export type ManagedRendezvousFailoverDeploymentTarget =
  | "embedded_node"
  | "standalone_service";

export type ManagedRendezvousFailoverPackage = {
  version: number;
  cluster_id: string;
  source_node_id: string;
  target_node_id?: string;
  exported_at_unix: number;
  public_url: string;
  deployment_target?: ManagedRendezvousFailoverDeploymentTarget;
  includes_cluster_ca_cert?: boolean;
  pbkdf2_rounds: number;
  salt_b64: string;
  nonce_b64: string;
  ciphertext_b64: string;
};

export type ManagedRendezvousFailoverImportResponse = {
  status: string;
  cluster_id: string;
  source_node_id: string;
  target_node_id: string;
  public_url: string;
  restart_required: boolean;
  cert_path: string;
  key_path: string;
};

export type ControlPlanePromotionImportResponse = {
  status: string;
  cluster_id: string;
  source_node_id: string;
  target_node_id: string;
  public_url: string;
  restart_required: boolean;
  signer_ca_cert_path: string;
  rendezvous_cert_path: string;
  rendezvous_key_path: string;
};

// Persistent server operations deliberately use a small common envelope.  The
// `input`, `summary`, and result payload are operation-specific, while the
// lifecycle and progress fields stay uniform for maintenance and multimedia
// work alike.
export type OperationCategory = "repair" | "multimedia";

export type OperationPriority = "background" | "maintenance" | "repair";

export type OperationRunStatus =
  | "queued"
  | "running"
  | "completed"
  | "failed"
  | "interrupted";

export type OperationProgress = {
  phase?: string | null;
  completed?: number | null;
  total?: number | null;
  message?: string | null;
};

export type OperationDescriptor = {
  id: string;
  label: string;
  description: string;
  category: OperationCategory;
  requires_prefix: boolean;
  supports_review: boolean;
  priority: OperationPriority;
};

export type OperationRun = {
  run_id: string;
  operation_id: string;
  status: OperationRunStatus;
  priority: OperationPriority;
  created_at_unix: number;
  started_at_unix?: number | null;
  finished_at_unix?: number | null;
  progress: OperationProgress;
  input: Record<string, unknown>;
  summary?: Record<string, unknown> | null;
  error?: string | null;
  termination_reason?: string | null;
};

export type OperationResultChunk = {
  run_id: string;
  chunk_id: string;
  result_type: string;
  created_at_unix: number;
  payload: Record<string, unknown>;
};

export type OperationCatalogResponse = {
  operations: OperationDescriptor[];
};

export type OperationRunStartRequest = {
  approve?: boolean;
  prefix?: string;
  max_anchor_time_delta_seconds?: number;
  segment_gap_seconds?: number;
  max_anchor_speed_kmh?: number;
  analysis_run_id?: string;
  proposal_chunk_ids?: string[];
  proposal_ids?: string[];
};

export type OperationRunStartResponse = {
  run: OperationRun;
};

export type OperationRunHistoryResponse = {
  runs: OperationRun[];
};

export type OperationRunResultsResponse = {
  run_id: string;
  chunks: OperationResultChunk[];
  next_offset?: number | null;
};

export type GeoCaptureTimeBasis = "utc_normalized" | "floating_local";

export type GeoCaptureTimeSource = "embedded_metadata" | "filename" | "date_encoded";

export type GeoCaptureTime = {
  unix: number;
  source: GeoCaptureTimeSource;
  basis: GeoCaptureTimeBasis;
};

export type GeoCoordinate = {
  latitude: number;
  longitude: number;
};

export type GeoProposalAnchor = {
  path: string;
  object_id: string;
  capture_time: GeoCaptureTime;
  coordinate: GeoCoordinate;
  distance_seconds: number;
};

export type GeoProposal = {
  id: string;
  media_path: string;
  object_id: string;
  manifest_hash: string;
  content_fingerprint: string;
  capture_time: GeoCaptureTime;
  proposed: GeoCoordinate;
  method: "interpolation" | "nearest_anchor";
  previous_anchor?: GeoProposalAnchor | null;
  next_anchor?: GeoProposalAnchor | null;
  estimated_anchor_speed_kmh?: number | null;
  warnings: string[];
};

export type GeoProposalChunk = {
  id: string;
  analysis_run_id: string;
  folder: string;
  time_range_start: GeoCaptureTime;
  time_range_end: GeoCaptureTime;
  item_count: number;
  /** Total proposals in the logical semantic chunk, across technical pages. */
  proposal_count?: number;
  /** Zero-based technical page within the logical semantic chunk. */
  proposal_page?: number;
  proposal_page_count?: number;
  status: "ready";
  proposals: GeoProposal[];
};

export type GeoApplyItemOutcome =
  | "applied"
  | "already-has-gps"
  | "already-has-capture-time"
  | "skipped-stale"
  | "failed";

export type GeoApplyItemResult = {
  proposal_id: string;
  media_path: string;
  status: GeoApplyItemOutcome;
  detail?: string | null;
};
