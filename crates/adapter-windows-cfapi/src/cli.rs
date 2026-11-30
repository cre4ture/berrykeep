#![cfg(windows)]

use clap::{Parser, Subcommand};
use client_sdk::{RemoteSnapshotFetcher, RemoteSnapshotPoller, RemoteSnapshotScope};
use desktop_status::default_remote_status_poll_interval_ms;
use std::fs::OpenOptions;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use crate::adapter::{CfapiAction, CfapiActionPlan, WindowsCfapiAdapter};
use crate::auth::{
    ClientEnrollmentOptions, persist_local_appdata_client_identity,
    resolve_or_enroll_client_identity,
};
use crate::cfapi::{cf_get_placeholder_standard_info, cf_hydrate_placeholder, cf_set_pin_state};
use crate::connection_config::{
    persist_connection_config, persist_local_appdata_connection_config, resolve_connection_config,
};
use crate::helpers::{normalize_path, path_to_relative};
use crate::hydration_control::{is_active_hydration_marked, request_hydration_cancel};
use crate::live::ServerNodeHydrator;
use crate::local_state::local_appdata_desktop_status_path;
use crate::monitor::SyncRootMonitor;
use crate::placeholder_metadata::{
    RemoteObjectReconcileReport, reconcile_remote_object_state_with_protected_ids,
};
use crate::runtime::{
    CfapiRuntime, SyncRootRegistration, connect_sync_root, reconcile_sync_states,
    register_sync_root, unregister_sync_root,
};
use crate::windows_status::{
    WindowsStatusOptions, WindowsStatusPublisher, WindowsTrayIconHandle, spawn_remote_status_thread,
};
use sync_core::SyncPolicy;

const PACKAGE_VERSION: &str = env!("CARGO_PKG_VERSION");
const BUILD_INFO: &str = git_version::git_version!(
    prefix = "Build revision: ",
    fallback = "Build revision: unknown",
    args = ["--tags", "--always", "--dirty=-dirty", "--abbrev=12"]
);
const LONG_VERSION: &str = git_version::git_version!(
    prefix = concat!(env!("CARGO_PKG_VERSION"), "\nBuild revision: "),
    fallback = concat!(env!("CARGO_PKG_VERSION"), "\nBuild revision: unknown"),
    args = ["--tags", "--always", "--dirty=-dirty", "--abbrev=12"]
);

fn windows_connection_name(role: &str, display_name: &str) -> String {
    format!("windows-cfapi/{role}/{display_name}")
}

fn publish_work_status(
    publisher: Option<&WindowsStatusPublisher>,
    work: &crate::monitor::CfapiWork,
) -> anyhow::Result<()> {
    let status = work.status()?;
    if let Some(publisher) = publisher {
        let remaining = status.pending + status.running;
        let state = if remaining > 0 || status.conflicts > 0 {
            "syncing"
        } else {
            "running"
        };
        let headline = if remaining > 0 {
            "Syncing files"
        } else if status.conflicts > 0 {
            "Sync needs attention"
        } else {
            "Watching for local changes"
        };
        let detail = if status.conflicts > 0 {
            format!(
                "{} item(s) remaining; {} conflict(s)",
                remaining, status.conflicts
            )
        } else if remaining > 0 {
            format!("{remaining} item(s) remaining")
        } else {
            "Local and remote state are aligned".to_owned()
        };
        if let Err(error) =
            publisher.update_sync_state(state, headline, detail, "folder-saved-search-symbolic")
        {
            tracing::warn!("windows-status: failed to persist sync work status: {error:#}");
        }
    }
    Ok(())
}

fn log_action_plan_summary(label: &str, plan: &CfapiActionPlan) {
    let mut ensure_directories = 0usize;
    let mut ensure_placeholders = 0usize;
    let mut hydrate_on_demand = 0usize;
    let mut queue_uploads = 0usize;
    let mut conflicts = 0usize;
    let mut deferred_remote_objects = 0usize;
    let mut hydrate_sample = Vec::new();
    let mut dirty_sample = Vec::new();
    let mut conflict_sample = Vec::new();
    let mut deferred_remote_sample = Vec::new();

    for action in &plan.actions {
        match action {
            CfapiAction::EnsureDirectory { .. } => {
                ensure_directories += 1;
            }
            CfapiAction::EnsurePlaceholder {
                object_id,
                path,
                remote_version,
                ..
            } => {
                ensure_placeholders += 1;
                if object_id
                    .as_deref()
                    .is_none_or(|value| value.trim().is_empty())
                    || remote_version.trim().is_empty()
                {
                    deferred_remote_objects += 1;
                    if deferred_remote_sample.len() < 8 {
                        deferred_remote_sample.push(path.clone());
                    }
                }
            }
            CfapiAction::HydrateOnDemand {
                object_id,
                path,
                remote_version,
                ..
            } => {
                hydrate_on_demand += 1;
                if hydrate_sample.len() < 8 {
                    hydrate_sample.push(path.clone());
                }
                if object_id
                    .as_deref()
                    .is_none_or(|value| value.trim().is_empty())
                    || remote_version.trim().is_empty()
                {
                    deferred_remote_objects += 1;
                    if deferred_remote_sample.len() < 8 {
                        deferred_remote_sample.push(path.clone());
                    }
                }
            }
            CfapiAction::QueueUploadOnClose { path, .. } => {
                queue_uploads += 1;
                if dirty_sample.len() < 8 {
                    dirty_sample.push(path.clone());
                }
            }
            CfapiAction::MarkConflict { path, .. } => {
                conflicts += 1;
                if conflict_sample.len() < 8 {
                    conflict_sample.push(path.clone());
                }
            }
        }
    }

    tracing::info!(
        "plan-summary: {} total={} directories={} placeholders={} hydrate_on_demand={} queue_uploads={} conflicts={} deferred_unbound_remote_objects={}",
        label,
        plan.actions.len(),
        ensure_directories,
        ensure_placeholders,
        hydrate_on_demand,
        queue_uploads,
        conflicts,
        deferred_remote_objects
    );
    if !hydrate_sample.is_empty()
        || !dirty_sample.is_empty()
        || !conflict_sample.is_empty()
        || !deferred_remote_sample.is_empty()
    {
        tracing::info!(
            "plan-summary: {} hydrate_sample={:?} dirty_sample={:?} conflict_sample={:?} deferred_unbound_remote_sample={:?}",
            label,
            hydrate_sample,
            dirty_sample,
            conflict_sample,
            deferred_remote_sample
        );
    }
}

fn log_remote_object_reconcile_summary(label: &str, report: &RemoteObjectReconcileReport) {
    if report.deleted_paths.is_empty()
        && report.renamed_paths.is_empty()
        && report.migrated_paths.is_empty()
        && report.conflicted_paths.is_empty()
        && report.preserved_paths.is_empty()
        && report.suppressed_startup_paths.is_empty()
        && report.unresolved_remote_object_ids.is_empty()
    {
        return;
    }

    tracing::info!(
        "remote-object-reconcile: {} deleted={} renamed={} migrated={} conflicted={} preserved={} suppressed={} unresolved={}",
        label,
        report.deleted_paths.len(),
        report.renamed_paths.len(),
        report.migrated_paths.len(),
        report.conflicted_paths.len(),
        report.preserved_paths.len(),
        report.suppressed_startup_paths.len(),
        report.unresolved_remote_object_ids.len()
    );
    tracing::info!(
        "remote-object-reconcile: {} deleted_sample={:?} renamed_sample={:?} migrated_sample={:?} conflict_sample={:?} preserved_sample={:?} suppressed_sample={:?} unresolved_sample={:?}",
        label,
        report
            .deleted_paths
            .iter()
            .take(8)
            .cloned()
            .collect::<Vec<_>>(),
        report.renamed_paths.iter().take(8).collect::<Vec<_>>(),
        report
            .migrated_paths
            .iter()
            .take(8)
            .cloned()
            .collect::<Vec<_>>(),
        report
            .conflicted_paths
            .iter()
            .take(8)
            .cloned()
            .collect::<Vec<_>>(),
        report
            .preserved_paths
            .iter()
            .take(8)
            .cloned()
            .collect::<Vec<_>>(),
        report
            .suppressed_startup_paths
            .iter()
            .take(8)
            .cloned()
            .collect::<Vec<_>>(),
        report
            .unresolved_remote_object_ids
            .iter()
            .take(8)
            .cloned()
            .collect::<Vec<_>>(),
    );
}

#[derive(Debug, Parser)]
#[command(name = "berrykeep-os-integration")]
#[command(about = "Combined CLI for register, unregister, serve, and pin")]
#[command(version = PACKAGE_VERSION)]
#[command(long_version = LONG_VERSION)]
#[command(after_help = BUILD_INFO)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
enum Commands {
    Serve(ServeArgs),
    Register(RegisterArgs),
    Unregister(UnregisterArgs),
    Pin(PinArgs),
    CancelHydration(CancelHydrationArgs),
    Conflicts(ConflictsArgs),
}

#[derive(Debug, Parser)]
struct ConflictsArgs {
    #[command(subcommand)]
    command: ConflictCommands,
}

#[derive(Debug, Subcommand)]
enum ConflictCommands {
    /// List unresolved sync operations with their persisted reasons.
    List {
        #[arg(long)]
        root_path: PathBuf,
    },
    /// Authorize a reviewed sync conflict using the token from `conflicts list`.
    Resolve {
        #[arg(long)]
        root_path: PathBuf,
        #[arg(long)]
        path: String,
        #[arg(long, value_enum)]
        strategy: crate::monitor::ResolutionStrategy,
        #[arg(long)]
        review_token: String,
    },
}

fn conflicts_command(args: ConflictsArgs) -> anyhow::Result<()> {
    match args.command {
        ConflictCommands::List { root_path } => {
            let context = crate::sync_root_identity::load_registered_sync_root_context(&root_path)?
                .ok_or_else(|| {
                    anyhow::anyhow!("the supplied root is not a registered BerryKeep sync root")
                })?;
            let path = crate::monitor::journal_path(&root_path, &context.identity);
            if !path.exists() {
                println!("[]");
                return Ok(());
            }
            let store = sync_agent_core::sync_work::WorkStore::open(path)?;
            let conflicts = crate::monitor::CfapiWork::conflicts_in(&store)?;
            println!("{}", serde_json::to_string_pretty(&conflicts)?);
            Ok(())
        }
        ConflictCommands::Resolve {
            root_path,
            path,
            strategy,
            review_token,
        } => {
            let context = crate::sync_root_identity::load_registered_sync_root_context(&root_path)?
                .ok_or_else(|| {
                    anyhow::anyhow!("the supplied root is not a registered BerryKeep sync root")
                })?;
            let journal = crate::monitor::journal_path(&root_path, &context.identity);
            anyhow::ensure!(
                journal.exists(),
                "no persisted sync conflicts for this root"
            );
            let store = sync_agent_core::sync_work::WorkStore::open(journal)?;
            crate::monitor::CfapiWork::request_reviewed_resolution(
                &store,
                &path,
                strategy,
                &review_token,
            )?;
            println!(
                "Queued explicit resolution for {path}; the provider will verify local availability before applying it."
            );
            Ok(())
        }
    }
}

#[derive(Debug, Parser)]
struct ServeArgs {
    #[arg(long)]
    sync_root_id: String,
    #[arg(long)]
    display_name: String,
    #[arg(long)]
    root_path: String,
    #[arg(long)]
    server_base_url: Option<String>,
    #[arg(long)]
    prefix: Option<String>,
    #[arg(long, default_value_t = 64)]
    depth: usize,
    #[arg(long, default_value_t = 3000)]
    remote_refresh_interval_ms: u64,
    #[arg(long)]
    pairing_token: Option<String>,
    #[arg(long)]
    device_id: Option<String>,
    #[arg(long)]
    device_label: Option<String>,
    #[arg(long)]
    client_identity_file: Option<PathBuf>,
    #[arg(long = "server-ca-pem-file", alias = "server-ca-cert")]
    server_ca_pem_file: Option<PathBuf>,
    #[arg(long)]
    bootstrap_file: Option<PathBuf>,
    #[arg(long, default_value_t = false)]
    tray_status: bool,
    #[arg(long)]
    tray_status_file: Option<PathBuf>,
    #[arg(long, default_value_t = default_remote_status_poll_interval_ms())]
    tray_status_poll_interval_ms: u64,
}

#[derive(Debug, Parser)]
struct RegisterArgs {
    #[arg(long)]
    sync_root_id: String,
    #[arg(long)]
    display_name: String,
    #[arg(long)]
    root_path: String,
    #[arg(long)]
    cluster_id: uuid::Uuid,
    #[arg(long)]
    prefix: Option<String>,
}

#[derive(Debug, Parser)]
struct UnregisterArgs {
    #[arg(long)]
    root_path: String,
}

#[derive(Debug, Parser)]
struct PinArgs {
    #[arg(long)]
    root_path: String,
    #[arg(long)]
    path: String,
    #[arg(long, default_value_t = false)]
    wait: bool,
    #[arg(long, default_value_t = 30_000)]
    timeout_ms: u64,
    #[arg(long, default_value_t = 250)]
    poll_interval_ms: u64,
}

#[derive(Debug, Parser)]
struct CancelHydrationArgs {
    #[arg(long)]
    root_path: String,
    #[arg(long)]
    path: String,
}

pub fn cli_main() -> anyhow::Result<()> {
    common::logging::init_compact_tracing_default("info");
    let cli = Cli::parse();

    match cli.command {
        Commands::Register(args) => {
            let registration = SyncRootRegistration::new(
                args.sync_root_id,
                args.display_name,
                args.root_path,
                args.cluster_id,
                args.prefix.as_deref(),
            );
            register_sync_root(&registration).map(|_| ())
        }
        Commands::Unregister(args) => unregister_sync_root(&PathBuf::from(args.root_path)),
        Commands::Pin(args) => pin_placeholder_locally(args),
        Commands::CancelHydration(args) => cancel_placeholder_hydration(args),
        Commands::Conflicts(args) => conflicts_command(args),

        Commands::Serve(args) => serve_sync_root(args),
    }
}

fn serve_sync_root(args: ServeArgs) -> anyhow::Result<()> {
    let ServeArgs {
        sync_root_id,
        display_name,
        root_path: root_path_arg,
        server_base_url,
        prefix,
        depth,
        remote_refresh_interval_ms,
        pairing_token,
        device_id,
        device_label,
        client_identity_file,
        server_ca_pem_file,
        bootstrap_file,
        tray_status,
        tray_status_file,
        tray_status_poll_interval_ms,
    } = args;

    let root_path = PathBuf::from(&root_path_arg);
    let connection = resolve_connection_config(
        &root_path,
        server_base_url.as_deref(),
        server_ca_pem_file.as_deref(),
        bootstrap_file.as_deref(),
        pairing_token.as_deref(),
        device_id.as_deref(),
        device_label.as_deref(),
    )?;
    let registration = SyncRootRegistration::new(
        sync_root_id,
        display_name,
        root_path,
        connection.cluster_id,
        prefix.as_deref(),
    );
    let running = Arc::new(AtomicBool::new(true));
    let status_publisher = if tray_status {
        let status_file = tray_status_file
            .clone()
            .unwrap_or_else(|| local_appdata_desktop_status_path(&registration.root_path));
        Some(Arc::new(WindowsStatusPublisher::new(
            &WindowsStatusOptions {
                profile_label: registration.display_name.clone(),
                root_dir: registration.root_path.clone(),
                connection_target: connection.connection_target.clone(),
                status_file,
            },
        )?))
    } else {
        None
    };
    let mut tray_handle = match status_publisher.as_ref() {
        Some(publisher) => Some(WindowsTrayIconHandle::spawn(
            running.clone(),
            registration.root_path.clone(),
            publisher.clone(),
        )?),
        None => None,
    };

    if let Some(publisher) = status_publisher.as_ref() {
        let _ = publisher.update_sync_state(
            "starting",
            "Preparing Windows sync root",
            format!("Connecting {}", registration.root_path.display()),
            "view-refresh-symbolic",
        );
    }

    let mut remote_status_thread = None;
    let result = (|| -> anyhow::Result<()> {
        let sync_root_identity = register_sync_root(&registration)?;
        tracing::info!("using connection target {}", connection.connection_target);
        let refresh_interval = Duration::from_millis(remote_refresh_interval_ms.max(250));
        let refresh_poller =
            RemoteSnapshotPoller::server_notifications(Duration::from_secs(25), refresh_interval);
        let mut client_identity = resolve_or_enroll_client_identity(
            connection.enrollment_base_url.as_ref(),
            &registration.root_path,
            bootstrap_file.as_deref(),
            &ClientEnrollmentOptions {
                cluster_id: connection.cluster_id,
                pairing_token: connection.pairing_token.clone(),
                force_reenroll: connection.force_reenroll,
                device_id: connection.device_id.clone(),
                device_label: connection.device_label.clone(),
                client_identity_file: client_identity_file.clone(),
                server_ca_pem: connection.server_ca_pem.clone(),
            },
        )?;
        if let Some(identity) = client_identity.as_ref() {
            tracing::info!("using enrolled client identity for {}", identity.device_id);
        }
        let managed_client = connection.build_managed_client(client_identity.as_ref())?;
        if let Some(updated_identity) = managed_client.take_identity_update() {
            client_identity = Some(updated_identity);
        }
        let client = managed_client.client();
        if let Some(publisher) = status_publisher.as_ref() {
            remote_status_thread = Some(spawn_remote_status_thread(
                running.clone(),
                publisher.clone(),
                client.clone().with_connection_name(windows_connection_name(
                    "status",
                    &registration.display_name,
                )),
                tray_status_poll_interval_ms,
            )?);
        }

        let persisted_device_id = client_identity
            .as_ref()
            .map(|identity| identity.device_id.to_string());
        persist_connection_config(
            &connection.bootstrap_path,
            &connection.bootstrap,
            connection.server_ca_pem.as_deref(),
            persisted_device_id.as_deref(),
            client_identity
                .as_ref()
                .and_then(|identity| identity.label.as_deref())
                .or(connection.device_label.as_deref()),
        )?;
        if let Err(err) = persist_local_appdata_connection_config(
            &registration.root_path,
            &connection.bootstrap,
            connection.server_ca_pem.as_deref(),
            persisted_device_id.as_deref(),
            client_identity
                .as_ref()
                .and_then(|identity| identity.label.as_deref())
                .or(connection.device_label.as_deref()),
        ) {
            tracing::warn!(
                "failed to persist connection bootstrap into local app data for {}: {err:#}",
                registration.root_path.display()
            );
        }
        if let Some(identity) = client_identity.as_ref()
            && let Err(err) =
                persist_local_appdata_client_identity(&registration.root_path, identity)
        {
            tracing::warn!(
                "failed to persist client identity into local app data for {}: {err:#}",
                registration.root_path.display()
            );
        }

        let adapter = WindowsCfapiAdapter::new(registration.display_name.clone());
        let fetcher = RemoteSnapshotFetcher::new(
            client.clone().with_connection_name(windows_connection_name(
                "snapshot",
                &registration.display_name,
            )),
            RemoteSnapshotScope::new(prefix.clone(), depth, None),
        );
        let initial_snapshot = fetcher.fetch_snapshot_blocking()?;
        let download_stage_root =
            crate::live::windows_download_stage_root_for_sync_root(&registration.root_path)?;
        let startup_resolver = ServerNodeHydrator::with_client(
            client.clone().with_connection_name(windows_connection_name(
                "startup-resolver",
                &registration.display_name,
            )),
            download_stage_root.clone(),
        );
        let uploader = Arc::new(ServerNodeHydrator::with_client(
            client.clone().with_connection_name(windows_connection_name(
                "uploader",
                &registration.display_name,
            )),
            download_stage_root.clone(),
        ));
        let mut monitor = SyncRootMonitor::open(
            "monitor",
            registration.root_path.clone(),
            &sync_root_identity,
            uploader.clone(),
        )?;
        monitor.prepare_startup()?;
        let work = monitor.work();
        let startup_reconcile_report = reconcile_remote_object_state_with_protected_ids(
            &registration.root_path,
            &initial_snapshot,
            &[],
            sync_root_identity.provider_instance_id,
            Some(&startup_resolver),
            &work.protected_snapshot_ids(&initial_snapshot)?,
        );
        log_remote_object_reconcile_summary("startup", &startup_reconcile_report);
        let has_unresolved_remote_objects = Arc::new(AtomicBool::new(
            !startup_reconcile_report
                .unresolved_remote_object_ids
                .is_empty(),
        ));
        let action_plan = adapter.plan_actions(&initial_snapshot, &SyncPolicy::default());
        log_action_plan_summary("startup", &action_plan);

        if let Some(publisher) = status_publisher.as_ref() {
            let _ = publisher.update_sync_state(
                "starting",
                "Applying initial sync root snapshot",
                format!(
                    "Materializing {} planned entries",
                    action_plan.actions.len()
                ),
                "view-refresh-symbolic",
            );
        }

        let runtime = Arc::new(CfapiRuntime::from_action_plan(&action_plan));
        let hydrator = Box::new(ServerNodeHydrator::with_client(
            client.clone().with_connection_name(windows_connection_name(
                "hydrator",
                &registration.display_name,
            )),
            download_stage_root.clone(),
        ));
        let connection_guard = connect_sync_root(
            &registration,
            sync_root_identity.provider_instance_id,
            runtime.clone(),
            hydrator,
            monitor.uploader(),
        )?;

        work.schedule(
            &action_plan,
            &startup_reconcile_report.observed_placeholder_paths_by_object_id,
        )?;
        work.drain_materialization()?;
        let _ = runtime.sync_from_action_plan(&action_plan);
        let sync_state_stats = reconcile_sync_states(&registration.root_path, &action_plan);
        tracing::info!(
            "sync-state: startup reconcile stats: {:?}",
            sync_state_stats
        );
        tracing::info!(
            "scheduled {} planned entries under sync root",
            action_plan.actions.len()
        );

        tracing::info!(
            "startup-scan: scanning {} for pre-existing files",
            registration.root_path.display()
        );
        let remote_applied_tracker = monitor.remote_applied_tracker();
        remote_applied_tracker.record_reconcile_report(&startup_reconcile_report);
        let refresh_gate = monitor.refresh_gate();
        let monitor = Arc::new(std::sync::Mutex::new(monitor));
        let monitor_thread = monitor.clone();
        let monitor_running = running.clone();
        let monitor_gate = refresh_gate.clone();
        let monitor_work = work.clone();
        let worker_status = status_publisher.clone();
        let resolution_uploader = uploader.clone();
        let work_thread = std::thread::spawn(move || {
            let mut previous_status = None;
            let mut next_scan = std::time::Instant::now();
            while monitor_running.load(Ordering::SeqCst) {
                let epoch = monitor_work.wake_epoch();
                if std::time::Instant::now() >= next_scan {
                    monitor_thread
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .walk();
                    next_scan = std::time::Instant::now() + Duration::from_secs(5);
                }
                {
                    let _gate = monitor_gate.lock().unwrap_or_else(|err| err.into_inner());
                    if let Err(error) = monitor_work.drain_upload_receipts() {
                        tracing::error!("CFAPI accepted upload receipt worker: {error:#}");
                    }
                    if let Err(error) = monitor_work.drain_remote_namespace() {
                        tracing::error!("CFAPI provider namespace worker: {error:#}");
                    }
                    if let Err(error) = monitor_work.drain_resolutions(resolution_uploader.as_ref())
                    {
                        tracing::error!("CFAPI explicit conflict resolution worker: {error:#}");
                    }
                    if let Err(error) = monitor_work.drain_materialization() {
                        tracing::error!("CFAPI materialization worker: {error:#}");
                    }
                }
                match monitor_work.status() {
                    Ok(status) if previous_status != Some(status) => {
                        let _ = publish_work_status(worker_status.as_deref(), &monitor_work);
                        previous_status = Some(status);
                    }
                    Err(error) => tracing::error!("CFAPI work status: {error:#}"),
                    _ => {}
                }
                let until_scan = next_scan.saturating_duration_since(std::time::Instant::now());
                let wait = match monitor_work.next_execution_at() {
                    Ok(Some(deadline)) => until_scan.min(Duration::from_millis(
                        deadline
                            .saturating_sub(sync_agent_core::sync_work::now_ms())
                            .max(0) as u64,
                    )),
                    Ok(None) => until_scan,
                    Err(error) => {
                        tracing::error!("CFAPI work deadline: {error:#}");
                        until_scan
                    }
                };
                if monitor_running.load(Ordering::SeqCst) {
                    monitor_work.wait_for_work(epoch, wait);
                }
            }
        });

        tracing::info!("connected to CFAPI callbacks; serving hydration requests");
        publish_work_status(status_publisher.as_deref(), &work)?;

        {
            let r = running.clone();
            let wake = work.clone();
            ctrlc::set_handler(move || {
                tracing::info!("received Ctrl+C, shutting down");
                r.store(false, Ordering::SeqCst);
                wake.notify();
            })?;
        }

        let refresh_registration = registration.clone();
        let refresh_adapter = adapter.clone();
        let refresh_runtime = runtime.clone();
        let refresh_running = running.clone();
        let refresh_provider_instance_id = sync_root_identity.provider_instance_id;
        let refresh_remote_applied_tracker = remote_applied_tracker.clone();
        let refresh_monitor_gate = refresh_gate.clone();
        let refresh_monitor = monitor.clone();
        let refresh_work = work.clone();
        let refresh_status_publisher = status_publisher.clone();
        let refresh_has_unresolved_remote_objects = has_unresolved_remote_objects.clone();
        let refresh_needs_unchanged_snapshot = has_unresolved_remote_objects.clone();
        refresh_poller.spawn_fetcher_loop_with_unchanged_snapshot_refresh(
            refresh_running,
            Some(initial_snapshot),
            fetcher,
            move |update| {
                if let Some(publisher) = refresh_status_publisher.as_ref() {
                    let _ = publisher.update_sync_state(
                        "syncing",
                        "Applying remote updates",
                        format!("Refreshing {} changed remote path(s)", update.changed_paths.len()),
                        "view-refresh-symbolic",
                    );
                }

                let plan = refresh_adapter.plan_actions(&update.snapshot, &SyncPolicy::default());
                let summary_label = format!("remote-refresh changed_paths={}", update.changed_paths.len());
                log_action_plan_summary(&summary_label, &plan);
                let remote_object_report = {
                    let mut monitor=refresh_monitor.lock().unwrap_or_else(|err|err.into_inner());
                    let _monitor_gate = refresh_monitor_gate
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if let Err(error)=monitor.prepare_startup() {tracing::error!("remote-refresh: local intent reconciliation failed: {error:#}");return;}
                    let protected=match refresh_work.protected_snapshot_ids(&update.snapshot) {Ok(ids)=>ids,Err(error)=>{tracing::error!("remote-refresh: reading protected IDs failed: {error:#}");return;}};
                    let report = reconcile_remote_object_state_with_protected_ids(
                        &refresh_registration.root_path,
                        &update.snapshot,
                        &update.object_changes,
                        refresh_provider_instance_id,
                        Some(uploader.as_ref()),
                        &protected,
                    );
                    refresh_has_unresolved_remote_objects.store(
                        !report.unresolved_remote_object_ids.is_empty(),
                        Ordering::SeqCst,
                    );
                    if let Err(error)=refresh_work.schedule(&plan,&report.observed_placeholder_paths_by_object_id) {
                        tracing::error!("remote-refresh: scheduling materialization failed: {error:#}");return;
                    }
                    refresh_remote_applied_tracker.record_reconcile_report(&report);
                    report
                };
                log_remote_object_reconcile_summary(&summary_label, &remote_object_report);
                let reconciled_paths = refresh_runtime.sync_from_action_plan(&plan);
                let sync_state_stats =
                    reconcile_sync_states(&refresh_registration.root_path, &plan);
                if reconciled_paths > 0 {
                    tracing::info!(
                        "remote-refresh: reconciled {} changed paths; sync-state={:?}",
                        reconciled_paths, sync_state_stats
                    );
                } else {
                    tracing::info!(
                        "remote-refresh: detected {} changed remote paths; no local plan delta; sync-state={:?}",
                        update.changed_paths.len(),
                        sync_state_stats
                    );
                }
                if !remote_object_report.suppressed_startup_paths.is_empty() {
                    tracing::info!(
                        "remote-refresh: preserved {} stale local path(s) after delete because local bytes could not be removed",
                        remote_object_report.suppressed_startup_paths.len()
                    );
                }
                let _=publish_work_status(refresh_status_publisher.as_deref(),&refresh_work);
            },
            move || refresh_needs_unchanged_snapshot.load(Ordering::SeqCst),
        );

        while running.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_secs(1));
        }

        tracing::info!("shutting down; dropping connection and exiting");
        work.notify();
        if let Err(error) = work_thread.join() {
            tracing::error!(?error, "CFAPI work thread panicked while shutting down");
        }
        drop(connection_guard);
        Ok(())
    })();

    running.store(false, Ordering::SeqCst);
    if let Some(thread) = remote_status_thread.take() {
        let _ = thread.join();
    }
    if let Some(publisher) = status_publisher.as_ref() {
        match &result {
            Ok(()) => {
                let _ = publisher.update_sync_state(
                    "stopped",
                    "Windows sync root stopped",
                    format!("Stopped serving {}", registration.root_path.display()),
                    "media-playback-stop-symbolic",
                );
            }
            Err(error) => {
                let _ = publisher.update_sync_state(
                    "error",
                    "Windows sync root error",
                    format!("{error:#}"),
                    "network-error-symbolic",
                );
            }
        }
        let _ = publisher.persist();
    }
    if let Some(handle) = tray_handle.take() {
        handle.shutdown();
    }

    result
}

fn pin_placeholder_locally(args: PinArgs) -> anyhow::Result<()> {
    use windows_sys::Win32::Storage::CloudFilters::{
        CF_IN_SYNC_STATE_IN_SYNC, CF_PIN_STATE_PINNED, CF_SET_PIN_FLAG_NONE,
    };

    let root_path = PathBuf::from(&args.root_path);
    let target_path = if PathBuf::from(&args.path).is_absolute() {
        PathBuf::from(&args.path)
    } else {
        root_path.join(args.path.replace('/', "\\"))
    };

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&target_path)?;
    cf_set_pin_state(&file, CF_PIN_STATE_PINNED, CF_SET_PIN_FLAG_NONE)?;
    tracing::info!("requested pin for {}", target_path.display());

    if !args.wait {
        return Ok(());
    }

    let timeout = Duration::from_millis(args.timeout_ms.max(1));
    let poll_interval = Duration::from_millis(args.poll_interval_ms.max(50));
    let started = std::time::Instant::now();
    let total_size = file.metadata()?.len() as i64;
    let normalized_relative_path = resolve_cli_relative_path(&root_path, &args.path);
    let mut previous_snapshot = None;
    let mut last_hydrate_error = None;

    loop {
        // Reopen the file for each poll so CFAPI progress reflects the latest placeholder state.
        let poll_file = OpenOptions::new().read(true).open(&target_path)?;
        let info = cf_get_placeholder_standard_info(&poll_file)?;
        let snapshot = PinHydrationSnapshot {
            on_disk_data_size: info.OnDiskDataSize,
            validated_data_size: info.ValidatedDataSize,
            modified_data_size: info.ModifiedDataSize,
            in_sync_state: info.InSyncState,
            pin_state: info.PinState,
            provider_hydration_active: !normalized_relative_path.is_empty()
                && is_active_hydration_marked(&root_path, &normalized_relative_path),
        };
        tracing::info!(
            "pin progress: on_disk={} validated={} modified={} total={} pin_state={} in_sync={} provider_hydration_active={}",
            snapshot.on_disk_data_size,
            snapshot.validated_data_size,
            snapshot.modified_data_size,
            total_size,
            snapshot.pin_state,
            snapshot.in_sync_state,
            snapshot.provider_hydration_active,
        );

        if snapshot.on_disk_data_size >= total_size && snapshot.modified_data_size == 0 {
            return Ok(());
        }

        let can_still_hydrate = snapshot.pin_state == CF_PIN_STATE_PINNED
            && snapshot.in_sync_state == CF_IN_SYNC_STATE_IN_SYNC
            && snapshot.modified_data_size == 0;
        let should_retry_explicit_hydrate = should_request_pin_hydration(
            previous_snapshot,
            snapshot,
            total_size,
            last_hydrate_error.is_some(),
        );
        if should_retry_explicit_hydrate && can_still_hydrate {
            let hydrate_file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&target_path)?;
            match cf_hydrate_placeholder(&hydrate_file) {
                Ok(()) => {
                    tracing::info!(
                        "requested local hydration for {} snapshot={} ",
                        target_path.display(),
                        snapshot.to_log_string()
                    );
                    last_hydrate_error = None;
                }
                Err(err) => {
                    tracing::info!(
                        "pin hydration request for {} failed: {:#} snapshot={}",
                        target_path.display(),
                        err,
                        snapshot.to_log_string()
                    );
                    last_hydrate_error = Some(err);
                }
            }
        }

        previous_snapshot = Some(snapshot);

        if started.elapsed() >= timeout {
            let last_hydrate_error = last_hydrate_error
                .as_ref()
                .map(|err| format!(" last_hydrate_error={err:#}"))
                .unwrap_or_default();
            anyhow::bail!(
                "timed out waiting for local pin hydration at {} ({}) total={}{}",
                target_path.display(),
                snapshot.to_log_string(),
                total_size,
                last_hydrate_error
            );
        }

        thread::sleep(poll_interval);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PinHydrationSnapshot {
    on_disk_data_size: i64,
    validated_data_size: i64,
    modified_data_size: i64,
    in_sync_state: i32,
    pin_state: i32,
    provider_hydration_active: bool,
}

impl PinHydrationSnapshot {
    fn to_log_string(self) -> String {
        format!(
            "on_disk={} validated={} modified={} in_sync={} pin={} provider_hydration_active={}",
            self.on_disk_data_size,
            self.validated_data_size,
            self.modified_data_size,
            self.in_sync_state,
            self.pin_state,
            self.provider_hydration_active
        )
    }
}

fn should_request_pin_hydration(
    previous_snapshot: Option<PinHydrationSnapshot>,
    current_snapshot: PinHydrationSnapshot,
    total_size: i64,
    last_request_failed: bool,
) -> bool {
    if current_snapshot.provider_hydration_active
        || current_snapshot.modified_data_size != 0
        || current_snapshot.on_disk_data_size >= total_size
    {
        return false;
    }

    let Some(previous_snapshot) = previous_snapshot else {
        return true;
    };

    if last_request_failed {
        return true;
    }

    previous_snapshot.provider_hydration_active
        || previous_snapshot.on_disk_data_size != current_snapshot.on_disk_data_size
        || previous_snapshot.validated_data_size != current_snapshot.validated_data_size
        || previous_snapshot.modified_data_size != current_snapshot.modified_data_size
        || previous_snapshot.in_sync_state != current_snapshot.in_sync_state
        || previous_snapshot.pin_state != current_snapshot.pin_state
}

fn cancel_placeholder_hydration(args: CancelHydrationArgs) -> anyhow::Result<()> {
    let root_path = PathBuf::from(&args.root_path);
    let normalized_relative_path = resolve_cli_relative_path(&root_path, &args.path);
    if normalized_relative_path.is_empty() {
        anyhow::bail!(
            "failed to resolve a relative path from {} under {}",
            args.path,
            root_path.display()
        );
    }

    if request_hydration_cancel(&root_path, &normalized_relative_path)? {
        tracing::info!(
            "requested hydration cancel for {} under {}",
            normalized_relative_path,
            root_path.display()
        );
        return Ok(());
    }

    anyhow::bail!(
        "no active hydration found for {} under {}",
        normalized_relative_path,
        root_path.display()
    )
}

fn resolve_cli_relative_path(root_path: &std::path::Path, requested_path: &str) -> String {
    let candidate = PathBuf::from(requested_path);
    if candidate.is_absolute() {
        return path_to_relative(root_path, requested_path);
    }
    normalize_path(requested_path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflicts_list_is_scoped_to_a_root_without_journal_identifiers() {
        assert!(
            Cli::try_parse_from([
                "berrykeep-os-integration",
                "conflicts",
                "list",
                "--root-path",
                "C:/sync"
            ])
            .is_ok()
        );
        assert!(Cli::try_parse_from(["berrykeep-os-integration", "conflicts", "list"]).is_err());
    }

    #[test]
    fn conflict_resolution_requires_the_review_token() {
        let arguments = [
            "berrykeep-os-integration",
            "conflicts",
            "resolve",
            "--root-path",
            "C:/sync",
            "--path",
            "a.txt",
            "--strategy",
            "keep-local",
        ];
        assert!(Cli::try_parse_from(arguments).is_err());
        assert!(
            Cli::try_parse_from(
                arguments
                    .into_iter()
                    .chain(["--review-token", "reviewed-conflict"])
            )
            .is_ok()
        );
    }

    #[test]
    fn failed_status_file_write_does_not_fail_journal_status_publication() {
        let root =
            std::env::temp_dir().join(format!("berrykeep-status-failure-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let status_file = root.join("status.json");
        let publisher = WindowsStatusPublisher::new(&WindowsStatusOptions {
            profile_label: "test".into(),
            root_dir: root.clone(),
            connection_target: "test".into(),
            status_file: status_file.clone(),
        })
        .unwrap();
        std::fs::remove_file(&status_file).unwrap();
        std::fs::create_dir(&status_file).unwrap();
        let monitor = SyncRootMonitor::new(
            "test",
            root.clone(),
            uuid::Uuid::nil(),
            Arc::new(crate::runtime::DemoUploader),
        );
        assert!(
            publish_work_status(Some(&publisher), &monitor.work()).is_ok(),
            "a cosmetic publisher write failure must not stop the connected provider"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn pin_hydration_requests_initial_explicit_hydrate() {
        let snapshot = PinHydrationSnapshot {
            on_disk_data_size: 0,
            validated_data_size: 0,
            modified_data_size: 0,
            in_sync_state: 1,
            pin_state: 1,
            provider_hydration_active: false,
        };

        assert!(should_request_pin_hydration(None, snapshot, 4096, false));
    }

    #[test]
    fn pin_hydration_defers_while_provider_hydration_is_active() {
        let snapshot = PinHydrationSnapshot {
            on_disk_data_size: 0,
            validated_data_size: 0,
            modified_data_size: 0,
            in_sync_state: 1,
            pin_state: 1,
            provider_hydration_active: true,
        };

        assert!(!should_request_pin_hydration(None, snapshot, 4096, false));
    }

    #[test]
    fn pin_hydration_retries_after_provider_hydration_clears() {
        let previous = PinHydrationSnapshot {
            on_disk_data_size: 1024,
            validated_data_size: 1024,
            modified_data_size: 0,
            in_sync_state: 1,
            pin_state: 1,
            provider_hydration_active: true,
        };
        let current = PinHydrationSnapshot {
            provider_hydration_active: false,
            ..previous
        };

        assert!(should_request_pin_hydration(
            Some(previous),
            current,
            4096,
            false
        ));
    }

    #[test]
    fn pin_hydration_retries_after_progress_changes() {
        let previous = PinHydrationSnapshot {
            on_disk_data_size: 0,
            validated_data_size: 0,
            modified_data_size: 0,
            in_sync_state: 1,
            pin_state: 1,
            provider_hydration_active: false,
        };
        let current = PinHydrationSnapshot {
            on_disk_data_size: 2048,
            validated_data_size: 2048,
            ..previous
        };

        assert!(should_request_pin_hydration(
            Some(previous),
            current,
            4096,
            false
        ));
    }

    #[test]
    fn pin_hydration_retries_after_request_failure() {
        let snapshot = PinHydrationSnapshot {
            on_disk_data_size: 0,
            validated_data_size: 0,
            modified_data_size: 0,
            in_sync_state: 1,
            pin_state: 1,
            provider_hydration_active: false,
        };

        assert!(should_request_pin_hydration(
            Some(snapshot),
            snapshot,
            4096,
            true
        ));
    }
}

#[test]
fn serve_accepts_server_ca_pem_file_flag() {
    let cli = Cli::try_parse_from([
        "berrykeep-os-integration",
        "serve",
        "--sync-root-id",
        "demo-root",
        "--display-name",
        "Demo",
        "--root-path",
        r"C:\\demo",
        "--server-ca-pem-file",
        r"C:\\demo\\server-ca.pem",
    ])
    .expect("canonical CA flag should parse");

    let Commands::Serve(args) = cli.command else {
        panic!("serve command should parse");
    };

    assert_eq!(
        args.server_ca_pem_file,
        Some(PathBuf::from(r"C:\demo\server-ca.pem"))
    );
}

#[test]
fn serve_accepts_legacy_server_ca_cert_alias() {
    let cli = Cli::try_parse_from([
        "berrykeep-os-integration",
        "serve",
        "--sync-root-id",
        "demo-root",
        "--display-name",
        "Demo",
        "--root-path",
        r"C:\\demo",
        "--server-ca-cert",
        r"C:\\demo\\server-ca.pem",
    ])
    .expect("legacy CA flag alias should parse");

    let Commands::Serve(args) = cli.command else {
        panic!("serve command should parse");
    };

    assert_eq!(
        args.server_ca_pem_file,
        Some(PathBuf::from(r"C:\demo\server-ca.pem"))
    );
}
