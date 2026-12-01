#[cfg(target_os = "android")]
mod android_context;
mod android_saf_backend;
#[cfg(debug_assertions)]
mod android_test_bridge;
mod java_exception_boundary;

use anyhow::{Context, Result};
use bytes::Bytes;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{PoisonError, mpsc};
    use std::time::Duration;

    #[test]
    fn embedded_web_ui_diagnostic_is_normalized_before_native_log_export() {
        let buffer = common::logging::LogBuffer::new(2);
        record_embedded_web_ui_diagnostic_into(
            &buffer,
            "event=http_error\n request_path=/api/v1/maps/config\tstatus=503",
        );
        assert!(buffer.render_text().contains(
            "WARN berrykeep_android_webview event=embedded_web_ui_diagnostic event=http_error request_path=/api/v1/maps/config status=503"
        ));
    }

    #[test]
    fn embedded_web_ui_diagnostic_has_a_bounded_native_log_size() {
        let normalized = normalize_embedded_web_ui_diagnostic(
            &"x".repeat(MAX_EMBEDDED_WEB_UI_DIAGNOSTIC_LENGTH + 32),
        )
        .expect("non-empty diagnostic should be retained");

        assert_eq!(
            normalized.chars().count(),
            MAX_EMBEDDED_WEB_UI_DIAGNOSTIC_LENGTH
        );
        assert_eq!(normalize_embedded_web_ui_diagnostic("\n\t "), None);
    }

    fn sample_profile(
        profile_id: &str,
        label: &str,
        state: &str,
        message: &str,
        last_success_unix_ms: Option<u64>,
    ) -> AndroidFolderSyncProfileStatus {
        AndroidFolderSyncProfileStatus {
            profile_id: profile_id.to_string(),
            label: label.to_string(),
            state: state.to_string(),
            message: message.to_string(),
            last_success_unix_ms,
            ..AndroidFolderSyncProfileStatus::default()
        }
    }

    #[test]
    fn connection_diagnostics_track_functional_success_separately_from_probe() {
        let update = summarize_android_connection_diagnostics(ClientConnectionDiagnosticsEvent {
            connection_name: Some("android-foreground".to_string()),
            impact: ClientConnectionDiagnosticImpact::UserFacing,
            completed_operation: None,
            diagnostics: ClientConnectionDiagnostics {
                generated_at_unix_ms: 3_000,
                endpoints: vec![client_sdk::ClientEndpointDiagnostics {
                    locator: "https://example.test".to_string(),
                    last_success_unix_ms: Some(3_000),
                    recent_attempts: vec![
                        client_sdk::ClientConnectionAttempt {
                            started_unix_ms: 900,
                            finished_unix_ms: Some(1_000),
                            method: "GET".to_string(),
                            url: "https://example.test/api/v1/store/index".to_string(),
                            outcome: "failure".to_string(),
                            ..client_sdk::ClientConnectionAttempt::default()
                        },
                        client_sdk::ClientConnectionAttempt {
                            started_unix_ms: 1_900,
                            finished_unix_ms: Some(2_000),
                            method: "GET".to_string(),
                            url: "https://example.test/api/v1/store/index".to_string(),
                            outcome: "success".to_string(),
                            ..client_sdk::ClientConnectionAttempt::default()
                        },
                        client_sdk::ClientConnectionAttempt {
                            started_unix_ms: 2_900,
                            finished_unix_ms: Some(3_000),
                            method: "GET".to_string(),
                            url: "https://example.test/api/v1/diagnostics/latency?response_bytes=0"
                                .to_string(),
                            outcome: "success".to_string(),
                            ..client_sdk::ClientConnectionAttempt::default()
                        },
                    ],
                    ..client_sdk::ClientEndpointDiagnostics::default()
                }],
                last_success_unix_ms: Some(3_000),
            },
        });

        assert_eq!(update.last_successful_connection_unix_ms, Some(3_000));
        assert!(
            update
                .last_successful_connection_url
                .as_deref()
                .is_some_and(|url| url.contains("/diagnostics/latency"))
        );
        assert_eq!(
            update.last_successful_functional_request_unix_ms,
            Some(2_000)
        );
        assert_eq!(
            update.last_successful_functional_request_url.as_deref(),
            Some("https://example.test/api/v1/store/index")
        );

        let json = serde_json::to_value(update).expect("diagnostics update should serialize");
        assert_eq!(
            json["lastSuccessfulFunctionalRequestUnixMs"],
            serde_json::json!(2_000)
        );
        assert_eq!(
            json["lastSuccessfulFunctionalRequestUrl"],
            serde_json::json!("https://example.test/api/v1/store/index")
        );
        assert_eq!(json["impact"], serde_json::json!("user_facing"));
        assert_eq!(
            json["failedAttempts"][0]["impact"],
            serde_json::json!("user_facing")
        );
    }

    #[test]
    fn connection_diagnostics_only_mark_completed_operation_failure_as_terminal() {
        let intermediate_attempt = client_sdk::ClientConnectionAttempt {
            started_unix_ms: 900,
            finished_unix_ms: Some(1_000),
            method: "GET".to_string(),
            url: "iroh://first/api/v1/store/index".to_string(),
            outcome: "failure".to_string(),
            error: Some("first route timed out".to_string()),
            ..client_sdk::ClientConnectionAttempt::default()
        };
        let terminal_attempt = client_sdk::ClientConnectionAttempt {
            started_unix_ms: 1_900,
            finished_unix_ms: Some(2_000),
            method: "GET".to_string(),
            url: "iroh://second/api/v1/store/index".to_string(),
            outcome: "failure".to_string(),
            error: Some("fallback route timed out".to_string()),
            ..client_sdk::ClientConnectionAttempt::default()
        };
        let update = summarize_android_connection_diagnostics(ClientConnectionDiagnosticsEvent {
            connection_name: Some("android-foreground".to_string()),
            impact: ClientConnectionDiagnosticImpact::UserFacing,
            completed_operation: Some(client_sdk::ClientConnectionOperationResult {
                endpoint_locator: "iroh://second".to_string(),
                path_kind: "direct".to_string(),
                attempt: terminal_attempt.clone(),
            }),
            diagnostics: ClientConnectionDiagnostics {
                endpoints: vec![
                    client_sdk::ClientEndpointDiagnostics {
                        locator: "iroh://first".to_string(),
                        path_kind: "direct".to_string(),
                        recent_attempts: vec![intermediate_attempt],
                        ..client_sdk::ClientEndpointDiagnostics::default()
                    },
                    client_sdk::ClientEndpointDiagnostics {
                        locator: "iroh://second".to_string(),
                        path_kind: "direct".to_string(),
                        recent_attempts: vec![terminal_attempt],
                        ..client_sdk::ClientEndpointDiagnostics::default()
                    },
                ],
                ..ClientConnectionDiagnostics::default()
            },
        });

        assert_eq!(update.failed_attempts.len(), 2);
        assert_eq!(
            update
                .failed_attempts
                .iter()
                .filter(|attempt| attempt.operation_terminal)
                .count(),
            1
        );
        assert_eq!(
            update
                .failed_attempts
                .iter()
                .find(|attempt| attempt.operation_terminal)
                .map(|attempt| attempt.endpoint_locator.as_str()),
            Some("iroh://second")
        );
        let json = serde_json::to_value(update).expect("diagnostics update should serialize");
        assert_eq!(
            json["failedAttempts"][0]["operationTerminal"],
            serde_json::json!(true)
        );
    }

    #[test]
    fn connection_diagnostics_retention_never_evicts_terminal_failure() {
        let terminal_failure = AndroidAppFailedConnectionAttempt {
            operation_terminal: true,
            finished_unix_ms: Some(10),
            ..AndroidAppFailedConnectionAttempt::default()
        };
        let mut failures = (100..110)
            .map(|finished_unix_ms| AndroidAppFailedConnectionAttempt {
                finished_unix_ms: Some(finished_unix_ms),
                ..AndroidAppFailedConnectionAttempt::default()
            })
            .collect::<Vec<_>>();
        failures.push(terminal_failure);

        let retained = retain_android_failed_attempts_by_impact(failures);

        assert_eq!(retained.len(), MAX_ANDROID_USER_FACING_FAILED_ATTEMPTS);
        assert!(retained.iter().any(|attempt| attempt.operation_terminal));
    }

    #[test]
    fn connection_diagnostics_preserve_background_maintenance_impact() {
        let update = summarize_android_connection_diagnostics(ClientConnectionDiagnosticsEvent {
            connection_name: None,
            impact: ClientConnectionDiagnosticImpact::BackgroundMaintenance,
            completed_operation: None,
            diagnostics: ClientConnectionDiagnostics {
                endpoints: vec![client_sdk::ClientEndpointDiagnostics {
                    locator: "iroh://candidate".to_string(),
                    path_kind: "direct".to_string(),
                    recent_attempts: vec![client_sdk::ClientConnectionAttempt {
                        started_unix_ms: 900,
                        finished_unix_ms: Some(1_000),
                        method: "GET".to_string(),
                        url: "iroh://candidate/api/v1/cluster/status".to_string(),
                        impact: ClientConnectionDiagnosticImpact::BackgroundMaintenance,
                        outcome: "failure".to_string(),
                        error: Some("candidate timed out".to_string()),
                        ..client_sdk::ClientConnectionAttempt::default()
                    }],
                    ..client_sdk::ClientEndpointDiagnostics::default()
                }],
                ..ClientConnectionDiagnostics::default()
            },
        });

        assert_eq!(
            update.impact,
            ClientConnectionDiagnosticImpact::BackgroundMaintenance
        );
        assert_eq!(update.failed_attempts.len(), 1);
        assert_eq!(
            update.failed_attempts[0].impact,
            ClientConnectionDiagnosticImpact::BackgroundMaintenance
        );
        assert_eq!(
            android_connection_log_failure(&update).map(|attempt| attempt.url.as_str()),
            Some("iroh://candidate/api/v1/cluster/status")
        );
        let json = serde_json::to_value(update).expect("diagnostics update should serialize");
        assert_eq!(json["impact"], serde_json::json!("background_maintenance"));
        assert_eq!(
            json["failedAttempts"][0]["impact"],
            serde_json::json!("background_maintenance")
        );
    }

    #[test]
    fn connection_diagnostics_retain_attempt_scope_in_background_published_snapshot() {
        let update = summarize_android_connection_diagnostics(ClientConnectionDiagnosticsEvent {
            connection_name: None,
            impact: ClientConnectionDiagnosticImpact::BackgroundMaintenance,
            completed_operation: None,
            diagnostics: ClientConnectionDiagnostics {
                endpoints: vec![client_sdk::ClientEndpointDiagnostics {
                    locator: "iroh://candidate".to_string(),
                    path_kind: "direct".to_string(),
                    last_user_facing_success_unix_ms: Some(3_000),
                    last_user_facing_success_url: Some(
                        "iroh://candidate/api/v1/diagnostics/latency?response_bytes=0".to_string(),
                    ),
                    recent_attempts: vec![
                        client_sdk::ClientConnectionAttempt {
                            started_unix_ms: 900,
                            finished_unix_ms: Some(1_000),
                            method: "PROBE".to_string(),
                            url: "iroh://candidate/api/v1/cluster/status".to_string(),
                            impact: ClientConnectionDiagnosticImpact::BackgroundMaintenance,
                            outcome: "failure".to_string(),
                            error: Some("candidate timed out".to_string()),
                            ..client_sdk::ClientConnectionAttempt::default()
                        },
                        client_sdk::ClientConnectionAttempt {
                            started_unix_ms: 1_900,
                            finished_unix_ms: Some(2_000),
                            method: "GET".to_string(),
                            url: "iroh://candidate/api/v1/store/index".to_string(),
                            impact: ClientConnectionDiagnosticImpact::UserFacing,
                            outcome: "success".to_string(),
                            ..client_sdk::ClientConnectionAttempt::default()
                        },
                    ],
                    ..client_sdk::ClientEndpointDiagnostics::default()
                }],
                ..ClientConnectionDiagnostics::default()
            },
        });

        assert_eq!(update.last_successful_connection_unix_ms, Some(3_000));
        assert_eq!(
            update.last_successful_connection_url.as_deref(),
            Some("iroh://candidate/api/v1/diagnostics/latency?response_bytes=0")
        );
        assert_eq!(update.failed_attempts.len(), 1);
        assert_eq!(
            update.failed_attempts[0].impact,
            ClientConnectionDiagnosticImpact::BackgroundMaintenance
        );
    }

    #[test]
    fn connection_diagnostics_retain_user_facing_failures_alongside_background_failures() {
        let mut recent_attempts = vec![client_sdk::ClientConnectionAttempt {
            started_unix_ms: 9,
            finished_unix_ms: Some(10),
            method: "GET".to_string(),
            url: "https://example.test/api/v1/store/index".to_string(),
            impact: ClientConnectionDiagnosticImpact::UserFacing,
            outcome: "failure".to_string(),
            error: Some("request timed out".to_string()),
            ..client_sdk::ClientConnectionAttempt::default()
        }];
        recent_attempts.extend((100_u64..109).map(|timestamp| {
            client_sdk::ClientConnectionAttempt {
                started_unix_ms: timestamp - 1,
                finished_unix_ms: Some(timestamp),
                method: "PROBE".to_string(),
                url: "iroh://candidate/api/v1/cluster/status".to_string(),
                impact: ClientConnectionDiagnosticImpact::BackgroundMaintenance,
                outcome: "failure".to_string(),
                error: Some("candidate timed out".to_string()),
                ..client_sdk::ClientConnectionAttempt::default()
            }
        }));

        let update = summarize_android_connection_diagnostics(ClientConnectionDiagnosticsEvent {
            connection_name: None,
            impact: ClientConnectionDiagnosticImpact::BackgroundMaintenance,
            completed_operation: None,
            diagnostics: ClientConnectionDiagnostics {
                endpoints: vec![client_sdk::ClientEndpointDiagnostics {
                    locator: "iroh://candidate".to_string(),
                    path_kind: "direct".to_string(),
                    recent_attempts,
                    ..client_sdk::ClientEndpointDiagnostics::default()
                }],
                ..ClientConnectionDiagnostics::default()
            },
        });

        assert_eq!(update.failed_attempts.len(), 9);
        assert_eq!(
            update
                .failed_attempts
                .iter()
                .filter(|attempt| { attempt.impact.affects_user_facing_connection_status() })
                .count(),
            1
        );
        assert_eq!(
            update
                .failed_attempts
                .iter()
                .filter(|attempt| { !attempt.impact.affects_user_facing_connection_status() })
                .count(),
            8
        );
    }

    #[test]
    fn rebuild_service_summary_reports_stopped_when_no_profiles_are_active() {
        let mut status = AndroidFolderSyncServiceStatus::default();

        rebuild_service_summary(&mut status);

        assert_eq!(status.service_state, "stopped");
        assert_eq!(status.service_message, "Continuous sync is stopped");
        assert_eq!(status.active_profile_count, 0);
        assert!(status.current_activity.is_empty());
        assert!(status.active_summary.is_empty());
        assert_eq!(status.last_success_unix_ms, None);
    }

    #[test]
    fn rebuild_service_summary_prioritizes_errors_and_tracks_latest_success() {
        let mut status = AndroidFolderSyncServiceStatus {
            profiles: vec![
                sample_profile(
                    "profile-a",
                    "Photos",
                    "running",
                    "Watching for changes",
                    Some(100),
                ),
                sample_profile(
                    "profile-b",
                    "Docs",
                    "error",
                    "Folder sync runtime failed: boom",
                    Some(250),
                ),
                sample_profile(
                    "profile-c",
                    "Media",
                    "syncing",
                    "Applying 4 remote change(s)",
                    Some(200),
                ),
            ],
            ..AndroidFolderSyncServiceStatus::default()
        };

        rebuild_service_summary(&mut status);

        assert_eq!(status.service_state, "error");
        assert_eq!(status.active_profile_count, 3);
        assert_eq!(status.error_profile_count, 1);
        assert_eq!(status.syncing_profile_count, 1);
        assert_eq!(status.running_profile_count, 1);
        assert_eq!(status.last_success_unix_ms, Some(250));
        assert_eq!(
            status.current_activity,
            "Docs: Folder sync runtime failed: boom"
        );
        assert!(status.service_message.contains("1 with errors"));
        assert!(status.active_summary.contains("Photos: running"));
    }

    #[test]
    fn folder_sync_status_and_other_lifecycle_calls_remain_available_while_stopping_worker_joins() {
        let lifecycle = Arc::new(AndroidFolderSyncLifecycle::new());
        let running = Arc::new(AtomicBool::new(true));
        let (cancellation_observed_tx, cancellation_observed_rx) = mpsc::channel();
        let (release_worker_tx, release_worker_rx) = mpsc::channel();
        let worker_running = running.clone();
        let worker = thread::spawn(move || {
            while worker_running.load(Ordering::SeqCst) {
                thread::yield_now();
            }
            cancellation_observed_tx
                .send(())
                .expect("test must wait for cancellation");
            release_worker_rx
                .recv()
                .expect("test must release the worker before joining");
        });
        lifecycle
            .manager
            .lock()
            .expect("manager lock must be available")
            .runs
            .insert(
                "photos".to_string(),
                AndroidFolderSyncRun {
                    running,
                    thread: worker,
                },
            );

        let lifecycle_to_stop = lifecycle.clone();
        let stopping = thread::spawn(move || lifecycle_to_stop.stop_profile("photos"));
        cancellation_observed_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("stop must signal the worker before waiting for it");
        assert!(
            lifecycle.has_active_profiles(),
            "a stopping worker must remain visible to one-shot admission"
        );

        let (status_tx, status_rx) = mpsc::channel();
        let lifecycle_for_status = lifecycle.clone();
        thread::spawn(move || {
            status_tx
                .send(lifecycle_for_status.status_json())
                .expect("test must wait for the status result");
        });
        assert!(
            status_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("status lookup must not wait for worker termination")
                .is_ok()
        );

        let (lifecycle_tx, lifecycle_rx) = mpsc::channel();
        let lifecycle_for_other_profile = lifecycle.clone();
        thread::spawn(move || {
            lifecycle_tx
                .send(lifecycle_for_other_profile.stop_profile("documents"))
                .expect("test must wait for the other lifecycle result");
        });
        assert!(
            lifecycle_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("other profile lifecycle call must not wait for worker termination")
                .is_ok()
        );

        release_worker_tx
            .send(())
            .expect("worker must still be waiting for release");
        stopping
            .join()
            .expect("stop thread must not panic")
            .expect("stop must not fail");
        assert!(!lifecycle.has_active_profiles());
    }

    #[test]
    fn stop_all_signals_every_worker_before_waiting_for_any_worker() {
        let lifecycle = Arc::new(AndroidFolderSyncLifecycle::new());
        let (stopped_tx, stopped_rx) = mpsc::channel();
        let mut releases = Vec::new();
        let mut runs = BTreeMap::new();
        for profile_id in ["photos", "documents"] {
            let running = Arc::new(AtomicBool::new(true));
            let worker_running = running.clone();
            let worker_stopped_tx = stopped_tx.clone();
            let (release_tx, release_rx) = mpsc::channel();
            releases.push(release_tx);
            let profile_id = profile_id.to_string();
            let worker_profile_id = profile_id.clone();
            let worker = thread::spawn(move || {
                while worker_running.load(Ordering::SeqCst) {
                    thread::yield_now();
                }
                worker_stopped_tx
                    .send(worker_profile_id)
                    .expect("test must observe worker cancellation");
                release_rx.recv().expect("test must release worker");
            });
            runs.insert(
                profile_id.clone(),
                AndroidFolderSyncRun {
                    running,
                    thread: worker,
                },
            );
        }
        lifecycle
            .manager
            .lock()
            .expect("manager lock must be available")
            .runs = runs;

        let lifecycle_to_stop = lifecycle.clone();
        let stopping = thread::spawn(move || lifecycle_to_stop.stop_all());
        let first = stopped_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("first worker must be cancelled");
        let second = stopped_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("all workers must be cancelled before joining");
        assert_ne!(first, second);
        for release in releases {
            release.send(()).expect("worker must await release");
        }
        stopping
            .join()
            .expect("stop-all thread must not panic")
            .expect("stop-all must not fail");
    }

    #[test]
    fn folder_sync_registration_stops_an_unregistered_worker_when_manager_is_poisoned() {
        let lifecycle = Arc::new(AndroidFolderSyncLifecycle::new());
        lifecycle
            .manager
            .lock()
            .expect("manager lock must be available")
            .stopping_profiles
            .insert("photos".to_string());
        let lifecycle_to_poison = lifecycle.clone();
        assert!(
            thread::spawn(move || {
                let _manager = lifecycle_to_poison
                    .manager
                    .lock()
                    .expect("manager must be lockable before poisoning");
                panic!("poison manager lock");
            })
            .join()
            .is_err()
        );

        let running = Arc::new(AtomicBool::new(true));
        let (stopped_tx, stopped_rx) = mpsc::channel();
        let worker_running = running.clone();
        let worker = thread::spawn(move || {
            while worker_running.load(Ordering::SeqCst) {
                thread::yield_now();
            }
            stopped_tx
                .send(())
                .expect("test must observe worker cancellation");
        });

        let error = register_folder_sync_run(
            &lifecycle.manager,
            "photos".to_string(),
            AndroidFolderSyncRun {
                running,
                thread: worker,
            },
        )
        .expect_err("poisoned manager must reject run registration");

        assert!(
            error
                .to_string()
                .contains("folder sync manager lock poisoned")
        );
        stopped_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("registration failure must stop the unregistered worker");
        let manager = lifecycle
            .manager
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        assert!(manager.runs.is_empty());
        assert!(manager.stopping_profiles.is_empty());
    }

    #[test]
    fn replacement_registration_keeps_a_stopping_profile_active_without_a_visibility_gap() {
        let lifecycle = AndroidFolderSyncLifecycle::new();
        lifecycle
            .manager
            .lock()
            .expect("manager lock must be available")
            .stopping_profiles
            .insert("photos".to_string());
        assert!(lifecycle.has_active_profiles());

        let running = Arc::new(AtomicBool::new(true));
        let worker_running = running.clone();
        let worker = thread::spawn(move || {
            while worker_running.load(Ordering::SeqCst) {
                thread::yield_now();
            }
        });
        register_folder_sync_run(
            &lifecycle.manager,
            "photos".to_string(),
            AndroidFolderSyncRun {
                running,
                thread: worker,
            },
        )
        .expect("replacement run must register");
        assert!(lifecycle.has_active_profiles());

        lifecycle
            .manager
            .lock()
            .expect("manager lock must be available")
            .finished_stopping("photos");
        assert!(lifecycle.has_active_profiles());

        lifecycle
            .stop_profile("photos")
            .expect("replacement run must stop");
        assert!(!lifecycle.has_active_profiles());
    }

    #[test]
    fn android_client_rejects_legacy_direct_server_url() {
        let error = normalized_bootstrap_json("https://storage.example.test")
            .expect_err("a direct server URL must not be accepted as app configuration");

        assert!(
            error
                .to_string()
                .contains("failed to parse mobile connection bootstrap JSON")
        );
    }
}
use client_sdk::berrykeep_client::DownloadRangeRequest;
use client_sdk::{
    BerryKeepClient, ClientConnectionDiagnosticImpact, ClientConnectionDiagnostics,
    ClientConnectionDiagnosticsEvent, ClientIdentityMaterial, ClientNode, ConnectionBootstrap,
    EnrolledClientConnection, ManagedBootstrapPersistence, ManagedClientOptions, RequestedRange,
    StoreIndexMediaFilter, StoreIndexRequestOptions, StoreIndexSortOrder, StoreIndexView,
    TitleLatencyProbeConfig, enroll_client_connection_blocking,
    set_connection_diagnostics_observer,
};
use jni::JNIEnv;
use jni::JavaVM;
use jni::objects::{GlobalRef, JByteArray, JClass, JObject, JString, JValue};
use jni::sys::{jboolean, jbyte, jbyteArray, jint, jlong, jstring};
use mobile_client_core::{
    MobileClient, MobileClientConfiguration, MobileClientOptions, MobileClientSession,
    MobileIdentityPersistence, MobileWebUiSession, MobileWebUiSurface,
};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::thread;
use sync_agent_core::{
    FolderAgentRuntimeMetrics, FolderAgentRuntimeOptions, FolderAgentRuntimeStatus,
    FolderAgentSharedClient, FolderAgentStatusCallback, ModificationHistoryPage,
    ModificationLogStore, ModificationOperation, PathScope, describe_connection_target,
    run_folder_agent, run_folder_agent_with_control,
};
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

const ANDROID_CONNECTION_LOG_TARGET: &str = "berrykeep_android_connection";
const ANDROID_WEBVIEW_LOG_TARGET: &str = "berrykeep_android_webview";
const ANDROID_FOLDER_SYNC_REMOTE_FALLBACK_INTERVAL_MS: u64 = 60_000;
const ANDROID_FOLDER_SYNC_REMOTE_NOTIFICATION_WAIT_MS: u64 = 55_000;
const ANDROID_FOLDER_SYNC_LOCAL_SCAN_INTERVAL_MS: u64 = 2_000;
const ANDROID_FOLDER_SYNC_LOCAL_WATCH_FALLBACK_INTERVAL_MS: u64 = 30 * 60 * 1_000;
const MAX_EMBEDDED_WEB_UI_DIAGNOSTIC_LENGTH: usize = 1_024;

/// # Safety
/// This function is intended to be called from Java via JNI during application startup.
#[cfg(target_os = "android")]
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_initializeAndroidContext(
    mut env: JNIEnv,
    _class: JClass,
    application_context: JObject,
) {
    if let Err(err) = android_context::initialize(&mut env, application_context) {
        throw_java_error(
            &mut env,
            format!("rust initializeAndroidContext failed: {err:#}"),
        );
    }
}

fn runtime() -> Result<Arc<tokio::runtime::Runtime>> {
    static RUNTIME: OnceLock<Arc<tokio::runtime::Runtime>> = OnceLock::new();
    if let Some(rt) = RUNTIME.get() {
        return Ok(Arc::clone(rt));
    }

    init_android_tracing();

    let rt = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .context("failed to initialize android rust runtime")?,
    );

    if RUNTIME.set(rt).is_ok() {
        tracing::info!(
            target: ANDROID_CONNECTION_LOG_TARGET,
            event = "foreground_runtime_started",
            platform = "android",
            runtime_kind = "rust_tokio",
            "foreground_runtime_started"
        );
    }
    RUNTIME
        .get()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("runtime initialization race"))
}

fn init_android_tracing() {
    static TRACING_INIT: std::sync::Once = std::sync::Once::new();
    TRACING_INIT.call_once(|| {
        let env_filter = common::logging::env_filter_from_default_env(
            "info,berrykeep_android_connection=debug,berrykeep_title_latency=debug",
        );
        let _ = tracing_subscriber::registry()
            .with(env_filter)
            .with(common::logging::compact_fmt_layer())
            .with(common::logging::LogCaptureLayer::new(
                android_web_log_buffer(),
            ))
            .try_init();
    });
}

fn android_web_log_buffer() -> Arc<common::logging::LogBuffer> {
    static LOG_BUFFER: OnceLock<Arc<common::logging::LogBuffer>> = OnceLock::new();
    Arc::clone(LOG_BUFFER.get_or_init(|| {
        Arc::new(common::logging::LogBuffer::new(
            common::logging::LogBuffer::MOBILE_DIAGNOSTIC_CAPACITY,
        ))
    }))
}

fn record_embedded_web_ui_diagnostic(message: &str) {
    record_embedded_web_ui_diagnostic_into(android_web_log_buffer().as_ref(), message);
}

fn record_embedded_web_ui_diagnostic_into(log_buffer: &common::logging::LogBuffer, message: &str) {
    let Some(message) = normalize_embedded_web_ui_diagnostic(message) else {
        return;
    };
    log_buffer.push(format!(
        "WARN {ANDROID_WEBVIEW_LOG_TARGET} event=embedded_web_ui_diagnostic {message}"
    ));
}

fn normalize_embedded_web_ui_diagnostic(message: &str) -> Option<String> {
    let normalized = message.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.is_empty() {
        return None;
    }

    let mut truncated = String::new();
    for character in normalized
        .chars()
        .take(MAX_EMBEDDED_WEB_UI_DIAGNOSTIC_LENGTH)
    {
        truncated.push(character);
    }
    Some(truncated)
}

struct AndroidPreferencesBridgeState {
    vm: JavaVM,
    class: GlobalRef,
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
struct AndroidAppConnectionDiagnosticsUpdate {
    source_label: Option<String>,
    impact: ClientConnectionDiagnosticImpact,
    last_successful_connection_unix_ms: Option<u64>,
    last_successful_connection_url: Option<String>,
    last_successful_functional_request_unix_ms: Option<u64>,
    last_successful_functional_request_url: Option<String>,
    failed_attempts: Vec<AndroidAppFailedConnectionAttempt>,
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
struct AndroidAppFailedConnectionAttempt {
    source_label: Option<String>,
    impact: ClientConnectionDiagnosticImpact,
    operation_terminal: bool,
    endpoint_locator: String,
    path_kind: String,
    started_unix_ms: u64,
    finished_unix_ms: Option<u64>,
    method: String,
    url: String,
    timeout_ms: Option<u64>,
    error: Option<String>,
}

fn android_preferences_bridge_state() -> &'static OnceLock<AndroidPreferencesBridgeState> {
    static STATE: OnceLock<AndroidPreferencesBridgeState> = OnceLock::new();
    &STATE
}

fn initialize_android_preferences_bridge(env: &mut JNIEnv) -> Result<()> {
    if android_preferences_bridge_state().get().is_some() {
        install_android_connection_diagnostics_bridge();
        return Ok(());
    }

    let vm = env
        .get_java_vm()
        .context("failed to capture Java VM for preferences bridge")?;
    let class = env
        .find_class("io/berrykeep/android/data/RustPreferencesBridge")
        .context("failed to find RustPreferencesBridge class")?;
    let global = env
        .new_global_ref(class)
        .context("failed to globalize RustPreferencesBridge class")?;
    let _ =
        android_preferences_bridge_state().set(AndroidPreferencesBridgeState { vm, class: global });
    install_android_connection_diagnostics_bridge();
    Ok(())
}

fn with_android_preferences_env<T>(
    f: impl for<'local> FnOnce(&mut JNIEnv<'local>, JClass<'local>) -> Result<T>,
) -> Result<T> {
    let state = android_preferences_bridge_state()
        .get()
        .ok_or_else(|| anyhow::anyhow!("android preferences bridge has not been initialized"))?;
    let mut env = state
        .vm
        .attach_current_thread()
        .context("failed to attach web UI thread to JVM")?;
    java_exception_boundary::with_java_exception_boundary(&mut env, |env| {
        let class_ref = env
            .new_local_ref(state.class.as_obj())
            .context("failed to create local RustPreferencesBridge class ref")?;
        f(env, JClass::from(class_ref))
    })
}

fn persist_android_connection_bootstrap(bootstrap: &ConnectionBootstrap) -> Result<()> {
    let json = bootstrap
        .to_json_pretty()
        .context("failed to serialize android bootstrap for persistence")?;
    with_android_preferences_env(|env, class| {
        let bootstrap_json = env
            .new_string(&json)
            .context("failed to allocate bootstrap JSON string")?;
        env.call_static_method(
            &class,
            "updateDeviceAuthBootstrapJson",
            "(Ljava/lang/String;)V",
            &[JValue::Object(bootstrap_json.as_ref())],
        )
        .context("failed to persist updated bootstrap JSON to Android preferences")?;
        Ok(())
    })
}

fn persist_android_client_identity(identity: &ClientIdentityMaterial) -> Result<()> {
    if android_preferences_bridge_state().get().is_none() {
        return Ok(());
    }

    let json = identity
        .to_json_pretty()
        .context("failed to serialize android client identity for persistence")?;
    with_android_preferences_env(|env, class| {
        let client_identity_json = env
            .new_string(&json)
            .context("failed to allocate client identity JSON string")?;
        env.call_static_method(
            &class,
            "updateDeviceAuthClientIdentityJson",
            "(Ljava/lang/String;)V",
            &[JValue::Object(client_identity_json.as_ref())],
        )
        .context("failed to persist updated client identity to Android preferences")?;
        Ok(())
    })
}

fn persist_android_connection_diagnostics(
    update: &AndroidAppConnectionDiagnosticsUpdate,
) -> Result<()> {
    if android_preferences_bridge_state().get().is_none() {
        return Ok(());
    }

    let json = serde_json::to_string(update)
        .context("failed to serialize android connection diagnostics update")?;
    with_android_preferences_env(|env, class| {
        let diagnostics_json = env
            .new_string(&json)
            .context("failed to allocate connection diagnostics JSON string")?;
        env.call_static_method(
            &class,
            "updateAppConnectionDiagnosticsJson",
            "(Ljava/lang/String;)V",
            &[JValue::Object(diagnostics_json.as_ref())],
        )
        .context("failed to persist updated Android connection diagnostics")?;
        Ok(())
    })
}

fn install_android_connection_diagnostics_bridge() {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    INSTALL.call_once(|| {
        set_connection_diagnostics_observer(Some(Arc::new(|event| {
            let update = summarize_android_connection_diagnostics(event);
            log_android_connection_diagnostics(&update);
            if update.last_successful_connection_unix_ms.is_none()
                && update.failed_attempts.is_empty()
            {
                return;
            }
            if let Err(error) = persist_android_connection_diagnostics(&update) {
                tracing::warn!(
                    target: ANDROID_CONNECTION_LOG_TARGET,
                    error = %error,
                    "failed to persist app connection diagnostics"
                );
            }
        })));
    });
}

const MAX_ANDROID_USER_FACING_FAILED_ATTEMPTS: usize = 8;
const MAX_ANDROID_BACKGROUND_FAILED_ATTEMPTS: usize = 8;

fn summarize_android_connection_diagnostics(
    event: ClientConnectionDiagnosticsEvent,
) -> AndroidAppConnectionDiagnosticsUpdate {
    let ClientConnectionDiagnosticsEvent {
        connection_name,
        impact,
        completed_operation,
        diagnostics,
    } = event;
    let source_label = connection_name
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let mut last_successful_connection_unix_ms = None;
    let mut last_successful_connection_url = None;
    let mut last_successful_functional_request_unix_ms = None;
    let mut last_successful_functional_request_url = None;
    let mut failed_attempts = Vec::new();

    for endpoint in diagnostics.endpoints {
        if let Some(last_success) = endpoint.last_user_facing_success_unix_ms
            && last_successful_connection_unix_ms.is_none_or(|current| last_success >= current)
        {
            last_successful_connection_unix_ms = Some(last_success);
            last_successful_connection_url = endpoint
                .last_user_facing_success_url
                .clone()
                .or_else(|| {
                    endpoint
                        .recent_attempts
                        .iter()
                        .rev()
                        .find(|attempt| {
                            attempt.outcome == "success"
                                && attempt.impact.affects_user_facing_connection_status()
                        })
                        .map(|attempt| attempt.url.clone())
                })
                .or_else(|| Some(endpoint.locator.clone()));
        }

        for attempt in &endpoint.recent_attempts {
            if attempt.outcome != "success"
                || !attempt.impact.affects_user_facing_connection_status()
            {
                continue;
            }
            let finished_unix_ms = attempt.finished_unix_ms.unwrap_or(attempt.started_unix_ms);
            if last_successful_connection_unix_ms.is_none_or(|current| finished_unix_ms >= current)
            {
                last_successful_connection_unix_ms = Some(finished_unix_ms);
                last_successful_connection_url = Some(attempt.url.clone());
            }
            if is_android_connectivity_probe_url(&attempt.url) {
                continue;
            }
            if last_successful_functional_request_unix_ms
                .is_none_or(|current| finished_unix_ms >= current)
            {
                last_successful_functional_request_unix_ms = Some(finished_unix_ms);
                last_successful_functional_request_url = Some(attempt.url.clone());
            }
        }

        failed_attempts.extend(
            endpoint
                .recent_attempts
                .into_iter()
                .filter(|attempt| attempt.outcome == "failure")
                .map(|attempt| {
                    let operation_terminal =
                        completed_operation.as_ref().is_some_and(|completed| {
                            completed.endpoint_locator == endpoint.locator
                                && completed.path_kind == endpoint.path_kind
                                && completed.attempt == attempt
                        });
                    AndroidAppFailedConnectionAttempt {
                        source_label: source_label.clone(),
                        impact: attempt.impact,
                        operation_terminal,
                        endpoint_locator: endpoint.locator.clone(),
                        path_kind: endpoint.path_kind.clone(),
                        started_unix_ms: attempt.started_unix_ms,
                        finished_unix_ms: attempt.finished_unix_ms,
                        method: attempt.method,
                        url: attempt.url,
                        timeout_ms: attempt.timeout_ms,
                        error: attempt.error.map(|error| summarize_android_error(&error)),
                    }
                }),
        );
    }

    if let Some(completed) = completed_operation
        && completed
            .attempt
            .impact
            .affects_user_facing_connection_status()
    {
        let finished_unix_ms = completed
            .attempt
            .finished_unix_ms
            .unwrap_or(completed.attempt.started_unix_ms);
        if completed.attempt.outcome == "success" {
            if last_successful_connection_unix_ms.is_none_or(|current| finished_unix_ms >= current)
            {
                last_successful_connection_unix_ms = Some(finished_unix_ms);
                last_successful_connection_url = Some(completed.attempt.url.clone());
            }
            if !is_android_connectivity_probe_url(&completed.attempt.url)
                && last_successful_functional_request_unix_ms
                    .is_none_or(|current| finished_unix_ms >= current)
            {
                last_successful_functional_request_unix_ms = Some(finished_unix_ms);
                last_successful_functional_request_url = Some(completed.attempt.url.clone());
            }
        } else if completed.attempt.outcome == "failure"
            && !failed_attempts
                .iter()
                .any(|attempt| attempt.operation_terminal)
        {
            failed_attempts.push(AndroidAppFailedConnectionAttempt {
                source_label: source_label.clone(),
                impact: completed.attempt.impact,
                operation_terminal: true,
                endpoint_locator: completed.endpoint_locator,
                path_kind: completed.path_kind,
                started_unix_ms: completed.attempt.started_unix_ms,
                finished_unix_ms: completed.attempt.finished_unix_ms,
                method: completed.attempt.method,
                url: completed.attempt.url,
                timeout_ms: completed.attempt.timeout_ms,
                error: completed
                    .attempt
                    .error
                    .map(|error| summarize_android_error(&error)),
            });
        }
    }

    failed_attempts = retain_android_failed_attempts_by_impact(failed_attempts);

    AndroidAppConnectionDiagnosticsUpdate {
        source_label,
        impact,
        last_successful_connection_unix_ms,
        last_successful_connection_url,
        last_successful_functional_request_unix_ms,
        last_successful_functional_request_url,
        failed_attempts,
    }
}

fn retain_android_failed_attempts_by_impact(
    failed_attempts: Vec<AndroidAppFailedConnectionAttempt>,
) -> Vec<AndroidAppFailedConnectionAttempt> {
    let mut terminal_user_facing = Vec::new();
    let mut non_terminal_user_facing = Vec::new();
    let mut background_maintenance = Vec::new();

    for attempt in failed_attempts {
        if attempt.impact.affects_user_facing_connection_status() {
            if attempt.operation_terminal {
                terminal_user_facing.push(attempt);
            } else {
                non_terminal_user_facing.push(attempt);
            }
        } else {
            background_maintenance.push(attempt);
        }
    }

    retain_recent_android_failed_attempts(
        &mut terminal_user_facing,
        MAX_ANDROID_USER_FACING_FAILED_ATTEMPTS,
    );
    retain_recent_android_failed_attempts(
        &mut non_terminal_user_facing,
        MAX_ANDROID_USER_FACING_FAILED_ATTEMPTS.saturating_sub(terminal_user_facing.len()),
    );
    retain_recent_android_failed_attempts(
        &mut background_maintenance,
        MAX_ANDROID_BACKGROUND_FAILED_ATTEMPTS,
    );
    terminal_user_facing.extend(non_terminal_user_facing);
    terminal_user_facing.extend(background_maintenance);
    sort_android_failed_attempts(&mut terminal_user_facing);
    terminal_user_facing
}

fn retain_recent_android_failed_attempts(
    failed_attempts: &mut Vec<AndroidAppFailedConnectionAttempt>,
    limit: usize,
) {
    sort_android_failed_attempts(failed_attempts);
    failed_attempts.truncate(limit);
}

fn sort_android_failed_attempts(failed_attempts: &mut [AndroidAppFailedConnectionAttempt]) {
    failed_attempts.sort_by(|left, right| {
        let left_ts = left.finished_unix_ms.unwrap_or(left.started_unix_ms);
        let right_ts = right.finished_unix_ms.unwrap_or(right.started_unix_ms);
        right_ts.cmp(&left_ts)
    });
}

fn is_android_connectivity_probe_url(url: &str) -> bool {
    url.split_once('?')
        .map_or(url, |(path, _)| path)
        .trim_end_matches('/')
        .ends_with("/api/v1/diagnostics/latency")
}

fn summarize_android_error(error: &str) -> String {
    let normalized = error
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or(error);
    let trimmed = normalized.trim();
    if trimmed.len() <= 180 {
        trimmed.to_string()
    } else {
        format!("{}...", &trimmed[..177])
    }
}

fn android_connection_log_state() -> &'static Mutex<HashMap<String, String>> {
    static STATE: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn android_connection_log_failure(
    update: &AndroidAppConnectionDiagnosticsUpdate,
) -> Option<&AndroidAppFailedConnectionAttempt> {
    if update.impact == ClientConnectionDiagnosticImpact::BackgroundMaintenance {
        update.failed_attempts.iter().find(|attempt| {
            attempt.impact == ClientConnectionDiagnosticImpact::BackgroundMaintenance
        })
    } else {
        update
            .failed_attempts
            .iter()
            .find(|attempt| attempt.operation_terminal)
    }
}

fn log_android_connection_diagnostics(update: &AndroidAppConnectionDiagnosticsUpdate) {
    let source_label = update
        .source_label
        .as_deref()
        .unwrap_or("android client")
        .to_string();
    let last_failure = android_connection_log_failure(update);
    let last_failure_unix_ms =
        last_failure.map(|attempt| attempt.finished_unix_ms.unwrap_or(attempt.started_unix_ms));
    let latest_event_is_failure = match (
        last_failure_unix_ms,
        update.last_successful_connection_unix_ms,
    ) {
        (Some(failure_unix_ms), Some(success_unix_ms)) => failure_unix_ms > success_unix_ms,
        (Some(_), None) => true,
        _ => false,
    };
    let current_key = if latest_event_is_failure {
        let Some(attempt) = last_failure else {
            return;
        };
        format!(
            "failure|{}|{}|{}|{}|{}|{}",
            attempt.finished_unix_ms.unwrap_or(attempt.started_unix_ms),
            attempt.method,
            attempt.url,
            attempt.timeout_ms.unwrap_or_default(),
            attempt.endpoint_locator,
            attempt.error.as_deref().unwrap_or_default()
        )
    } else if let Some(last_success_unix_ms) = update.last_successful_connection_unix_ms {
        format!(
            "success|{}|{}",
            last_success_unix_ms,
            update
                .last_successful_connection_url
                .as_deref()
                .unwrap_or_default()
        )
    } else {
        return;
    };

    let mut state = android_connection_log_state()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if state
        .get(source_label.as_str())
        .is_some_and(|previous| previous == &current_key)
    {
        return;
    }
    state.insert(source_label.clone(), current_key);
    drop(state);

    if latest_event_is_failure {
        let Some(attempt) = last_failure else {
            return;
        };
        tracing::debug!(
            target: ANDROID_CONNECTION_LOG_TARGET,
            source_label = %source_label,
            impact = ?update.impact,
            outcome = "failure",
            endpoint_locator = %attempt.endpoint_locator,
            path_kind = %attempt.path_kind,
            method = %attempt.method,
            url = %attempt.url,
            timeout_ms = ?attempt.timeout_ms,
            finished_unix_ms = ?attempt.finished_unix_ms,
            last_successful_connection_unix_ms = ?update.last_successful_connection_unix_ms,
            last_successful_connection_url = ?update.last_successful_connection_url,
            last_successful_functional_request_unix_ms =
                ?update.last_successful_functional_request_unix_ms,
            last_successful_functional_request_url =
                ?update.last_successful_functional_request_url,
            failed_attempt_count = update.failed_attempts.len(),
            error = ?attempt.error,
            "app connection attempt"
        );
        return;
    }

    tracing::debug!(
        target: ANDROID_CONNECTION_LOG_TARGET,
        source_label = %source_label,
        impact = ?update.impact,
        outcome = "success",
        last_successful_connection_unix_ms = ?update.last_successful_connection_unix_ms,
        last_successful_connection_url = ?update.last_successful_connection_url,
        last_successful_functional_request_unix_ms =
            ?update.last_successful_functional_request_unix_ms,
        last_successful_functional_request_url =
            ?update.last_successful_functional_request_url,
        failed_attempt_count = update.failed_attempts.len(),
        "app connection attempt"
    );
}

fn android_no_backup_files_dir() -> Result<PathBuf> {
    with_android_preferences_env(|env, class| {
        let value = env
            .call_static_method(&class, "noBackupFilesDirPath", "()Ljava/lang/String;", &[])
            .context("failed to query Android no-backup files dir path")?
            .l()
            .context("Android no-backup files dir path returned invalid value")?;
        let value = JString::from(value);
        let value: String = env
            .get_string(&value)
            .context("failed to decode Android no-backup files dir path")?
            .into();
        Ok(PathBuf::from(value))
    })
}

fn clear_android_cached_data() -> Result<()> {
    let _ = android_mobile_client()?.abort_web_ui();
    with_android_preferences_env(|env, class| {
        env.call_static_method(&class, "clearCacheDirectory", "()V", &[])
            .context("failed to clear Android cache directory")?;
        Ok(())
    })
}

fn android_download_stage_root(category: &str, scope: &str) -> Result<PathBuf> {
    let state_dir = android_no_backup_files_dir()?;
    let scope = scope.trim();
    if scope.is_empty() {
        anyhow::bail!("android download staging scope cannot be empty");
    }
    let scope_hash = blake3::hash(scope.as_bytes()).to_hex().to_string();
    let canonical_path = state_dir
        .join("berrykeep-downloads")
        .join(category)
        .join(&scope_hash);
    Ok(canonical_path)
}

fn android_folder_sync_state_root() -> Result<PathBuf> {
    let state_dir = android_no_backup_files_dir()?;
    let canonical_path = state_dir.join("berrykeep-folder-sync-state");
    Ok(canonical_path)
}

fn folder_sync_modification_history_json(
    bootstrap_json: String,
    local_folder: String,
    local_tree_uri: Option<String>,
    prefix: Option<String>,
    limit: Option<usize>,
    before_id: Option<i64>,
    operation: Option<ModificationOperation>,
) -> Result<String> {
    let bootstrap_json = normalized_bootstrap_json(bootstrap_json)?;
    let normalized_local_tree_uri = normalize_optional_string(local_tree_uri);
    let normalized_prefix = normalize_optional_string(prefix);
    let connection_target = describe_connection_target(None, Some(&bootstrap_json))
        .context("failed to derive connection target for folder sync modification history")?;
    let scope = PathScope::new(normalized_prefix);
    let local_folder_path = PathBuf::from(local_folder);
    let identity_root = normalized_local_tree_uri
        .as_deref()
        .map(android_saf_backend::backend_identity_root)
        .unwrap_or_else(|| local_folder_path.clone());
    let store = ModificationLogStore::new_with_state_root(
        &identity_root,
        &local_folder_path,
        &scope,
        &connection_target,
        &android_folder_sync_state_root()?,
    );
    let history: ModificationHistoryPage = store.list(limit, before_id, operation)?;
    serde_json::to_string(&history).context("failed to serialize folder sync modification history")
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
struct AndroidFolderSyncServiceStatus {
    service_state: String,
    service_message: String,
    profiles: Vec<AndroidFolderSyncProfileStatus>,
    updated_unix_ms: u64,
    profile_count: u64,
    active_profile_count: u64,
    syncing_profile_count: u64,
    error_profile_count: u64,
    starting_profile_count: u64,
    running_profile_count: u64,
    current_activity: String,
    active_summary: String,
    last_success_unix_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
struct AndroidFolderSyncProfileStatus {
    profile_id: String,
    label: String,
    state: String,
    message: String,
    updated_unix_ms: u64,
    phase: String,
    activity: String,
    scope_label: String,
    root_dir: String,
    local_tree_uri: Option<String>,
    connection_target: Option<String>,
    storage_mode: String,
    watch_mode: String,
    run_mode: String,
    last_success_unix_ms: Option<u64>,
    last_error: Option<String>,
    connection_diagnostics: Option<ClientConnectionDiagnostics>,
    metrics: FolderAgentRuntimeMetrics,
}

fn android_storage_mode_label(options: &FolderAgentRuntimeOptions) -> &'static str {
    if options
        .local_tree_uri
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty())
    {
        "android-saf"
    } else {
        "filesystem"
    }
}

fn android_watch_mode_label(options: &FolderAgentRuntimeOptions) -> &'static str {
    if options.run_once {
        "not-watching"
    } else if options
        .local_tree_uri
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty())
    {
        "saf-observer+polling"
    } else if options.no_watch_local {
        "polling-only"
    } else {
        "fs-notify+polling"
    }
}

fn profile_status_from_runtime(
    profile_id: impl Into<String>,
    label: impl Into<String>,
    status: FolderAgentRuntimeStatus,
) -> AndroidFolderSyncProfileStatus {
    AndroidFolderSyncProfileStatus {
        profile_id: profile_id.into(),
        label: label.into(),
        state: status.state,
        message: status.message,
        updated_unix_ms: status.updated_unix_ms,
        phase: status.phase,
        activity: status.activity,
        scope_label: status.scope_label,
        root_dir: status.root_dir,
        local_tree_uri: status.local_tree_uri,
        connection_target: status.connection_target,
        storage_mode: status.storage_mode,
        watch_mode: status.watch_mode,
        run_mode: status.run_mode,
        last_success_unix_ms: status.last_success_unix_ms,
        last_error: status.last_error,
        connection_diagnostics: status.connection_diagnostics,
        metrics: status.metrics,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_profile_status(
    profile_id: impl Into<String>,
    label: impl Into<String>,
    options: &FolderAgentRuntimeOptions,
    connection_target: Option<&str>,
    state: &str,
    phase: &str,
    activity: &str,
    message: impl Into<String>,
    last_success_unix_ms: Option<u64>,
    last_error: Option<String>,
) -> AndroidFolderSyncProfileStatus {
    profile_status_from_runtime(
        profile_id,
        label,
        FolderAgentRuntimeStatus::new(
            options,
            connection_target,
            android_storage_mode_label(options),
            android_watch_mode_label(options),
            state,
            phase,
            activity,
            message,
            FolderAgentRuntimeMetrics::default(),
            last_success_unix_ms,
            last_error,
        ),
    )
}

struct AndroidFolderSyncRun {
    running: Arc<AtomicBool>,
    thread: thread::JoinHandle<()>,
}

struct AndroidFolderSyncManager {
    runs: BTreeMap<String, AndroidFolderSyncRun>,
    stopping_profiles: BTreeSet<String>,
    profile_operations: BTreeMap<String, Weak<Mutex<()>>>,
}

impl AndroidFolderSyncManager {
    fn new() -> Self {
        Self {
            runs: BTreeMap::new(),
            stopping_profiles: BTreeSet::new(),
            profile_operations: BTreeMap::new(),
        }
    }

    fn take_run_for_stop(&mut self, profile_id: &str) -> Option<AndroidFolderSyncRun> {
        let run = self.runs.remove(profile_id);
        if run.is_some() {
            self.stopping_profiles.insert(profile_id.to_string());
        }
        run
    }

    fn finished_stopping(&mut self, profile_id: &str) {
        self.stopping_profiles.remove(profile_id);
    }

    fn profile_operation_lock(&mut self, profile_id: &str) -> Arc<Mutex<()>> {
        self.profile_operations
            .retain(|_, operation| operation.strong_count() > 0);
        if let Some(operation) = self
            .profile_operations
            .get(profile_id)
            .and_then(Weak::upgrade)
        {
            return operation;
        }

        let operation = Arc::new(Mutex::new(()));
        self.profile_operations
            .insert(profile_id.to_string(), Arc::downgrade(&operation));
        operation
    }
}

struct AndroidFolderSyncLifecycle {
    manager: Mutex<AndroidFolderSyncManager>,
    status: Arc<Mutex<AndroidFolderSyncServiceStatus>>,
    operation_gate: RwLock<()>,
}

impl AndroidFolderSyncLifecycle {
    fn new() -> Self {
        Self {
            manager: Mutex::new(AndroidFolderSyncManager::new()),
            status: Arc::new(Mutex::new(AndroidFolderSyncServiceStatus {
                service_state: "stopped".to_string(),
                service_message: "Continuous sync is stopped".to_string(),
                updated_unix_ms: now_unix_ms(),
                ..AndroidFolderSyncServiceStatus::default()
            })),
            operation_gate: RwLock::new(()),
        }
    }

    fn start_profile(
        &self,
        profile_id: String,
        label: String,
        options: FolderAgentRuntimeOptions,
    ) -> Result<()> {
        init_android_tracing();

        let _operation_gate = self
            .operation_gate
            .read()
            .map_err(|_| anyhow::anyhow!("folder sync lifecycle gate poisoned"))?;
        let profile_operation = self
            .manager
            .lock()
            .map_err(|_| anyhow::anyhow!("folder sync manager lock poisoned"))?
            .profile_operation_lock(&profile_id);
        let _profile_operation = profile_operation
            .lock()
            .map_err(|_| anyhow::anyhow!("folder sync profile operation lock poisoned"))?;
        let previous = self
            .manager
            .lock()
            .map_err(|_| anyhow::anyhow!("folder sync manager lock poisoned"))?
            .take_run_for_stop(&profile_id);
        if let Some(previous) = previous {
            stop_folder_sync_run(previous);
        }
        self.manager
            .lock()
            .map_err(|_| anyhow::anyhow!("folder sync manager lock poisoned"))?
            .stopping_profiles
            .insert(profile_id.clone());

        let run = match start_folder_sync_run(&self.status, profile_id.clone(), label, options) {
            Ok(run) => run,
            Err(error) => {
                self.manager
                    .lock()
                    .map_err(|_| anyhow::anyhow!("folder sync manager lock poisoned"))?
                    .finished_stopping(&profile_id);
                return Err(error);
            }
        };
        register_folder_sync_run(&self.manager, profile_id.clone(), run)?;
        self.manager
            .lock()
            .map_err(|_| anyhow::anyhow!("folder sync manager lock poisoned"))?
            .finished_stopping(&profile_id);
        Ok(())
    }

    fn stop_profile(&self, profile_id: &str) -> Result<()> {
        let _operation_gate = self
            .operation_gate
            .read()
            .map_err(|_| anyhow::anyhow!("folder sync lifecycle gate poisoned"))?;
        let profile_operation = self
            .manager
            .lock()
            .map_err(|_| anyhow::anyhow!("folder sync manager lock poisoned"))?
            .profile_operation_lock(profile_id);
        let _profile_operation = profile_operation
            .lock()
            .map_err(|_| anyhow::anyhow!("folder sync profile operation lock poisoned"))?;
        let previous = self
            .manager
            .lock()
            .map_err(|_| anyhow::anyhow!("folder sync manager lock poisoned"))?
            .take_run_for_stop(profile_id);
        if let Some(previous) = previous {
            stop_folder_sync_run(previous);
            self.manager
                .lock()
                .map_err(|_| anyhow::anyhow!("folder sync manager lock poisoned"))?
                .finished_stopping(profile_id);
        }
        if let Ok(mut status) = self.status.lock() {
            status
                .profiles
                .retain(|profile| profile.profile_id != profile_id);
            status.updated_unix_ms = now_unix_ms();
        }
        refresh_service_summary(&self.status);
        Ok(())
    }

    fn stop_all(&self) -> Result<()> {
        let _operation_gate = self
            .operation_gate
            .write()
            .map_err(|_| anyhow::anyhow!("folder sync lifecycle gate poisoned"))?;
        let runs = {
            let mut manager = self
                .manager
                .lock()
                .map_err(|_| anyhow::anyhow!("folder sync manager lock poisoned"))?;
            let runs = std::mem::take(&mut manager.runs);
            manager.stopping_profiles.extend(runs.keys().cloned());
            runs
        };
        for run in runs.values() {
            request_folder_sync_stop(run);
        }
        for (_, run) in runs {
            stop_folder_sync_run(run);
        }
        self.manager
            .lock()
            .map_err(|_| anyhow::anyhow!("folder sync manager lock poisoned"))?
            .stopping_profiles
            .clear();
        if let Ok(mut status) = self.status.lock() {
            *status = AndroidFolderSyncServiceStatus {
                service_state: "stopped".to_string(),
                service_message: "Continuous sync is stopped".to_string(),
                updated_unix_ms: now_unix_ms(),
                ..AndroidFolderSyncServiceStatus::default()
            };
        }
        Ok(())
    }

    fn status_json(&self) -> Result<String> {
        let status = self
            .status
            .lock()
            .map_err(|_| anyhow::anyhow!("folder sync status lock poisoned"))?
            .clone();
        serde_json::to_string(&status).context("failed to serialize continuous folder sync status")
    }

    fn has_active_profiles(&self) -> bool {
        self.manager
            .lock()
            .map(|manager| !manager.runs.is_empty() || !manager.stopping_profiles.is_empty())
            .unwrap_or(false)
    }
}

fn start_folder_sync_run(
    status_store: &Arc<Mutex<AndroidFolderSyncServiceStatus>>,
    profile_id: String,
    label: String,
    options: FolderAgentRuntimeOptions,
) -> Result<AndroidFolderSyncRun> {
    let connection_target = describe_connection_target(
        options.server_base_url.as_deref(),
        options.client_bootstrap_json.as_deref(),
    )
    .ok();

    update_profile_status(
        status_store,
        build_profile_status(
            profile_id.clone(),
            label.clone(),
            &options,
            connection_target.as_deref(),
            "starting",
            "startup",
            "initializing",
            "Starting continuous sync",
            None,
            None,
        ),
    );
    refresh_service_summary(status_store);

    let running = Arc::new(AtomicBool::new(true));
    let callback_status_store = status_store.clone();
    let callback_profile_id = profile_id.clone();
    let callback_label = label.clone();
    let status_callback: FolderAgentStatusCallback =
        Arc::new(move |status: FolderAgentRuntimeStatus| {
            update_profile_status(
                &callback_status_store,
                profile_status_from_runtime(
                    callback_profile_id.clone(),
                    callback_label.clone(),
                    status,
                ),
            );
            refresh_service_summary(&callback_status_store);
        });

    let thread_profile_id = profile_id.clone();
    let thread_label = label.clone();
    let thread_connection_target = connection_target.clone();
    let thread_running = running.clone();
    let status_store = status_store.clone();
    let thread = thread::Builder::new()
        .name(format!("berrykeep-folder-sync-{profile_id}"))
        .spawn(move || {
            let result = if options.local_tree_uri.is_some() {
                android_saf_backend::run_backend_with_control(
                    &options,
                    thread_running,
                    Some(status_callback),
                )
            } else {
                run_folder_agent_with_control(
                    &options,
                    thread_running,
                    false,
                    Some(status_callback),
                )
            };
            if let Err(error) = result {
                let needs_fallback_error = status_store
                    .lock()
                    .ok()
                    .and_then(|status| {
                        status
                            .profiles
                            .iter()
                            .find(|profile| profile.profile_id == thread_profile_id)
                            .cloned()
                    })
                    .is_none_or(|profile| profile.state != "error");
                if needs_fallback_error {
                    update_profile_status(
                        &status_store,
                        build_profile_status(
                            thread_profile_id,
                            thread_label,
                            &options,
                            thread_connection_target.as_deref(),
                            "error",
                            "error",
                            "failed",
                            format!("{error:#}"),
                            None,
                            Some(format!("{error:#}")),
                        ),
                    );
                }
                refresh_service_summary(&status_store);
            }
        })
        .context("failed to spawn continuous folder sync thread")?;

    Ok(AndroidFolderSyncRun { running, thread })
}

fn register_folder_sync_run(
    manager: &Mutex<AndroidFolderSyncManager>,
    profile_id: String,
    run: AndroidFolderSyncRun,
) -> Result<()> {
    match manager.lock() {
        Ok(mut manager) => {
            let displaced = manager.runs.insert(profile_id, run);
            drop(manager);
            if let Some(displaced) = displaced {
                stop_folder_sync_run(displaced);
            }
            Ok(())
        }
        Err(poisoned) => {
            // An unregistered run cannot be reached by stop_profile or stop_all.
            poisoned.into_inner().finished_stopping(&profile_id);
            stop_folder_sync_run(run);
            Err(anyhow::anyhow!("folder sync manager lock poisoned"))
        }
    }
}

fn folder_sync_lifecycle() -> &'static AndroidFolderSyncLifecycle {
    static LIFECYCLE: OnceLock<AndroidFolderSyncLifecycle> = OnceLock::new();
    LIFECYCLE.get_or_init(AndroidFolderSyncLifecycle::new)
}

fn stop_folder_sync_run(run: AndroidFolderSyncRun) {
    request_folder_sync_stop(&run);
    let _ = run.thread.join();
}

fn request_folder_sync_stop(run: &AndroidFolderSyncRun) {
    run.running.store(false, Ordering::SeqCst);
}

fn update_profile_status(
    status_store: &Arc<Mutex<AndroidFolderSyncServiceStatus>>,
    profile_status: AndroidFolderSyncProfileStatus,
) {
    if let Ok(mut status) = status_store.lock() {
        if let Some(existing) = status
            .profiles
            .iter_mut()
            .find(|existing| existing.profile_id == profile_status.profile_id)
        {
            *existing = profile_status;
        } else {
            status.profiles.push(profile_status);
            status.profiles.sort_by(|left, right| {
                left.label
                    .cmp(&right.label)
                    .then_with(|| left.profile_id.cmp(&right.profile_id))
            });
        }
        status.updated_unix_ms = now_unix_ms();
    }
}

fn refresh_service_summary(status_store: &Arc<Mutex<AndroidFolderSyncServiceStatus>>) {
    if let Ok(mut status) = status_store.lock() {
        rebuild_service_summary(&mut status);
    }
}

fn rebuild_service_summary(status: &mut AndroidFolderSyncServiceStatus) {
    let active_profiles = status
        .profiles
        .iter()
        .filter(|profile| profile.state != "stopped")
        .collect::<Vec<_>>();
    let syncing_profiles = active_profiles
        .iter()
        .filter(|profile| profile.state == "syncing")
        .count();
    let error_profiles = active_profiles
        .iter()
        .filter(|profile| profile.state == "error")
        .count();
    let starting_profiles = active_profiles
        .iter()
        .filter(|profile| profile.state == "starting")
        .count();
    let running_profiles = active_profiles
        .iter()
        .filter(|profile| profile.state == "running")
        .count();

    status.profile_count = usize_to_u64(status.profiles.len());
    status.active_profile_count = usize_to_u64(active_profiles.len());
    status.syncing_profile_count = usize_to_u64(syncing_profiles);
    status.error_profile_count = usize_to_u64(error_profiles);
    status.starting_profile_count = usize_to_u64(starting_profiles);
    status.running_profile_count = usize_to_u64(running_profiles);
    status.last_success_unix_ms = active_profiles
        .iter()
        .filter_map(|profile| profile.last_success_unix_ms)
        .max();

    let primary_profile =
        active_profiles
            .iter()
            .copied()
            .min_by_key(|profile| match profile.state.as_str() {
                "error" => 0,
                "syncing" => 1,
                "starting" => 2,
                "running" => 3,
                _ => 4,
            });

    status.current_activity = primary_profile
        .map(|profile| {
            let detail = if !profile.message.trim().is_empty() {
                profile.message.as_str()
            } else if !profile.activity.trim().is_empty() {
                profile.activity.as_str()
            } else {
                profile.state.as_str()
            };
            format!("{}: {detail}", profile.label)
        })
        .unwrap_or_default();

    let mut summary_parts = active_profiles
        .iter()
        .take(3)
        .map(|profile| format!("{}: {}", profile.label, profile.state))
        .collect::<Vec<_>>();
    if active_profiles.len() > 3 {
        summary_parts.push(format!("+{} more", active_profiles.len() - 3));
    }
    status.active_summary = summary_parts.join(" | ");

    status.service_state = if active_profiles.is_empty() {
        "stopped".to_string()
    } else if error_profiles > 0 {
        "error".to_string()
    } else if syncing_profiles > 0 {
        "syncing".to_string()
    } else {
        "running".to_string()
    };

    status.service_message = if active_profiles.is_empty() {
        "Continuous sync is stopped".to_string()
    } else if error_profiles > 0 {
        format!(
            "{} active profile(s), {} with errors",
            active_profiles.len(),
            error_profiles
        )
    } else if syncing_profiles > 0 {
        format!(
            "Syncing {} of {} active profile(s)",
            syncing_profiles,
            active_profiles.len()
        )
    } else if starting_profiles > 0 {
        format!(
            "Starting {} profile(s); {} already watching",
            starting_profiles, running_profiles
        )
    } else {
        format!("Watching {} profile(s)", running_profiles)
    };

    status.updated_unix_ms = now_unix_ms();
}

fn usize_to_u64(value: usize) -> u64 {
    value.try_into().unwrap_or(u64::MAX)
}

fn current_folder_sync_status_json() -> Result<String> {
    folder_sync_lifecycle().status_json()
}

fn start_embedded_web_ui(
    bootstrap_json: String,
    server_ca_pem: Option<String>,
    client_identity_json: Option<String>,
) -> Result<MobileWebUiSession> {
    let configuration =
        mobile_client_configuration(bootstrap_json, server_ca_pem, client_identity_json)?;
    android_mobile_client()?
        .start_web_ui(configuration, MobileWebUiSurface::WebUi)
        .into_started_session(MobileWebUiSurface::WebUi)
}

fn stop_embedded_web_ui() -> Result<()> {
    let _ = android_mobile_client()?.stop_web_ui(MobileWebUiSurface::WebUi);
    Ok(())
}

fn throw_java_error(env: &mut JNIEnv, message: impl AsRef<str>) {
    if env.exception_check().unwrap_or(false) {
        return;
    }
    let _ = env.throw_new("java/lang/RuntimeException", message.as_ref());
}

#[allow(unsafe_code)]
fn optional_jstring(env: &mut JNIEnv, value: jstring) -> Result<Option<String>> {
    if value.is_null() {
        return Ok(None);
    }

    let value = unsafe { JString::from_raw(value) };
    let value: String = env.get_string(&value)?.into();
    Ok(Some(value))
}

#[allow(unsafe_code)]
fn as_jbyte_slice(bytes: &[u8]) -> &[jbyte] {
    unsafe { std::slice::from_raw_parts(bytes.as_ptr() as *const jbyte, bytes.len()) }
}

#[allow(unsafe_code)]
fn as_mut_jbyte_slice(bytes: &mut [u8]) -> &mut [jbyte] {
    unsafe { std::slice::from_raw_parts_mut(bytes.as_mut_ptr() as *mut jbyte, bytes.len()) }
}

struct JavaInputStreamReader<'env, 'local> {
    env: &'env mut JNIEnv<'local>,
    input_stream: JObject<'local>,
    java_buffer: JByteArray<'local>,
}

impl<'env, 'local> JavaInputStreamReader<'env, 'local> {
    const BUFFER_SIZE: usize = 64 * 1024;

    fn new(env: &'env mut JNIEnv<'local>, input_stream: JObject<'local>) -> Result<Self> {
        let java_buffer = env.new_byte_array(Self::BUFFER_SIZE as i32)?;
        Ok(Self {
            env,
            input_stream,
            java_buffer,
        })
    }
}

impl Read for JavaInputStreamReader<'_, '_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }

        let requested = out.len().min(Self::BUFFER_SIZE);
        let read = self
            .env
            .call_method(
                &self.input_stream,
                "read",
                "([BII)I",
                &[
                    JValue::Object(self.java_buffer.as_ref()),
                    JValue::Int(0),
                    JValue::Int(requested as i32),
                ],
            )
            .and_then(|value| value.i())
            .map_err(|err| std::io::Error::other(err.to_string()))?;

        if read < 0 {
            return Ok(0);
        }

        let read = read as usize;
        self.env
            .get_byte_array_region(&self.java_buffer, 0, as_mut_jbyte_slice(&mut out[..read]))
            .map_err(|err| std::io::Error::other(err.to_string()))?;
        Ok(read)
    }
}

struct JavaOutputStreamWriter<'env, 'local> {
    env: &'env mut JNIEnv<'local>,
    output_stream: JObject<'local>,
    java_buffer: JByteArray<'local>,
}

impl<'env, 'local> JavaOutputStreamWriter<'env, 'local> {
    const BUFFER_SIZE: usize = 64 * 1024;

    fn new(env: &'env mut JNIEnv<'local>, output_stream: JObject<'local>) -> Result<Self> {
        let java_buffer = env.new_byte_array(Self::BUFFER_SIZE as i32)?;
        Ok(Self {
            env,
            output_stream,
            java_buffer,
        })
    }
}

impl Write for JavaOutputStreamWriter<'_, '_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut written = 0usize;

        while written < buf.len() {
            let chunk_len = (buf.len() - written).min(Self::BUFFER_SIZE);
            let chunk = &buf[written..written + chunk_len];
            self.env
                .set_byte_array_region(&self.java_buffer, 0, as_jbyte_slice(chunk))
                .map_err(|err| std::io::Error::other(err.to_string()))?;
            self.env
                .call_method(
                    &self.output_stream,
                    "write",
                    "([BII)V",
                    &[
                        JValue::Object(self.java_buffer.as_ref()),
                        JValue::Int(0),
                        JValue::Int(chunk_len as i32),
                    ],
                )
                .map_err(|err| std::io::Error::other(err.to_string()))?;
            written += chunk_len;
        }

        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.env
            .call_method(&self.output_stream, "flush", "()V", &[])
            .map_err(|err| std::io::Error::other(err.to_string()))?;
        Ok(())
    }
}

pub struct AndroidStorageApp {
    client: ClientNode,
}

impl AndroidStorageApp {
    pub fn new(bootstrap_json: impl Into<String>) -> Result<Self> {
        Self::configured(bootstrap_json, None, None)
    }

    pub fn configured(
        bootstrap_json: impl Into<String>,
        server_ca_pem: Option<String>,
        client_identity_json: Option<String>,
    ) -> Result<Self> {
        Ok(Self::with_client(cached_configured_client_node(
            bootstrap_json,
            server_ca_pem,
            client_identity_json,
        )?))
    }

    pub fn configured_from_bootstrap(
        bootstrap_json: impl Into<String>,
        client_identity_json: Option<String>,
    ) -> Result<Self> {
        Self::configured(bootstrap_json, None, client_identity_json)
    }

    pub fn with_client(client: ClientNode) -> Self {
        Self { client }
    }

    pub async fn store(&self, key: impl Into<String>, data: Vec<u8>) -> Result<()> {
        self.client.put(key, Bytes::from(data)).await?;
        Ok(())
    }

    pub async fn fetch(&self, key: impl AsRef<str>) -> Result<Vec<u8>> {
        let bytes = self.client.get_cached_or_fetch(key).await?;
        Ok(bytes.to_vec())
    }

    pub fn web_gui_html(&self) -> String {
        web_ui_backend::assets::app_html()
    }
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

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn normalized_bootstrap_json(bootstrap_json: impl Into<String>) -> Result<String> {
    Ok(
        MobileClientConfiguration::new(bootstrap_json.into(), None::<String>, None::<String>)?
            .normalized_connection_input()
            .to_string(),
    )
}

fn android_mobile_client() -> Result<&'static MobileClient> {
    static CLIENT: OnceLock<std::result::Result<MobileClient, String>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            let mut options = MobileClientOptions::new("android");
            options.managed_client = ManagedClientOptions::mobile_background();
            options.managed_client.connection_bootstrap_persistence =
                Some(ManagedBootstrapPersistence::new(
                    "android_preferences",
                    persist_android_connection_bootstrap,
                ));
            options.identity_persistence = Some(MobileIdentityPersistence::new(
                "android_preferences",
                persist_android_client_identity,
            ));
            options.web_ui_bootstrap_persistence =
                Some(web_ui_backend::WebUiBootstrapPersistence::new(
                    "android_preferences",
                    persist_android_connection_bootstrap,
                ));
            options.web_ui_log_buffer = Some(android_web_log_buffer());
            runtime()
                .map(|runtime| MobileClient::with_runtime(runtime, options))
                .map_err(|error| format!("{error:#}"))
        })
        .as_ref()
        .map_err(|message| anyhow::anyhow!(message.clone()))
}

fn mobile_client_configuration(
    connection_input: impl Into<String>,
    server_ca_pem: Option<String>,
    client_identity_json: Option<String>,
) -> Result<MobileClientConfiguration> {
    MobileClientConfiguration::new(connection_input.into(), server_ca_pem, client_identity_json)
}

fn cached_configured_sdk_build(
    connection_input: impl Into<String>,
    server_ca_pem: Option<String>,
    client_identity_json: Option<String>,
) -> Result<MobileClientSession> {
    android_mobile_client()?.connect_input(
        connection_input.into(),
        server_ca_pem,
        client_identity_json,
    )
}

fn cached_configured_sdk(
    connection_input: impl Into<String>,
    server_ca_pem: Option<String>,
    client_identity_json: Option<String>,
) -> Result<BerryKeepClient> {
    Ok(
        cached_configured_sdk_build(connection_input, server_ca_pem, client_identity_json)?
            .client("android foreground"),
    )
}

fn cached_configured_client_node(
    connection_input: impl Into<String>,
    server_ca_pem: Option<String>,
    client_identity_json: Option<String>,
) -> Result<ClientNode> {
    Ok(
        cached_configured_sdk_build(connection_input, server_ca_pem, client_identity_json)?
            .client_node("android foreground"),
    )
}

fn folder_agent_shared_client(session: &MobileClientSession) -> FolderAgentSharedClient {
    match session.managed_client() {
        Some(managed_client) => FolderAgentSharedClient::from_managed_client(managed_client),
        None => FolderAgentSharedClient::from_client(session.client("android folder sync")),
    }
}

fn configure_android_title_latency_monitor(
    connection_input: String,
    server_ca_pem: Option<String>,
    client_identity_json: Option<String>,
    enabled: bool,
    period_seconds: u64,
) -> Result<String> {
    let config = TitleLatencyProbeConfig {
        enabled,
        period_seconds,
    };
    let configuration =
        mobile_client_configuration(connection_input, server_ca_pem, client_identity_json)?;
    let status = android_mobile_client()?.configure_title_latency_monitor(configuration, config)?;

    serde_json::to_string(&status).context("failed to serialize Android title latency status")
}

fn android_title_latency_status_json() -> Result<String> {
    let status = android_mobile_client()?.title_latency_status();
    serde_json::to_string(&status).context("failed to serialize Android title latency status")
}

fn stop_android_title_latency_monitor() {
    if let Ok(client) = android_mobile_client() {
        let _ = client.stop_title_latency_monitor();
    }
}

fn parse_store_index_view(value: Option<&str>) -> Result<Option<StoreIndexView>> {
    match value.map(str::trim).filter(|value| !value.is_empty()) {
        Some("raw") => Ok(Some(StoreIndexView::Raw)),
        Some("tree") => Ok(Some(StoreIndexView::Tree)),
        Some("children") => Ok(Some(StoreIndexView::Children)),
        Some(other) => anyhow::bail!("unsupported store index view: {other}"),
        None => Ok(None),
    }
}

fn parse_store_index_sort_order(value: Option<&str>) -> Result<Option<StoreIndexSortOrder>> {
    match value.map(str::trim).filter(|value| !value.is_empty()) {
        Some("path_asc") => Ok(Some(StoreIndexSortOrder::PathAsc)),
        Some("path_desc") => Ok(Some(StoreIndexSortOrder::PathDesc)),
        Some("captured_asc") => Ok(Some(StoreIndexSortOrder::CapturedAsc)),
        Some("captured_desc") => Ok(Some(StoreIndexSortOrder::CapturedDesc)),
        Some(other) => anyhow::bail!("unsupported store index sort order: {other}"),
        None => Ok(None),
    }
}

fn parse_store_index_media_filter(value: Option<&str>) -> Result<Option<StoreIndexMediaFilter>> {
    match value.map(str::trim).filter(|value| !value.is_empty()) {
        Some("all") => Ok(Some(StoreIndexMediaFilter::All)),
        Some("image") => Ok(Some(StoreIndexMediaFilter::Image)),
        Some("video") => Ok(Some(StoreIndexMediaFilter::Video)),
        Some(other) => anyhow::bail!("unsupported store index media filter: {other}"),
        None => Ok(None),
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_startWebUi(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jstring {
    let result = (|| -> Result<String> {
        let bootstrap_json: String = env.get_string(&connection_input)?.into();
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        serde_json::to_string(&start_embedded_web_ui(
            bootstrap_json,
            server_ca_pem,
            client_identity_json,
        )?)
        .context("failed to serialize embedded web ui launch")
    })();

    match result {
        Ok(url) => match env.new_string(url) {
            Ok(value) => value.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!("rust startWebUi failed to create java string: {err:#}"),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(&mut env, format!("rust startWebUi failed: {err:#}"));
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_stopWebUi(
    mut env: JNIEnv,
    _class: JClass,
) {
    if let Err(err) = stop_embedded_web_ui() {
        throw_java_error(&mut env, format!("rust stopWebUi failed: {err:#}"));
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_clearCachedData(
    mut env: JNIEnv,
    _class: JClass,
) {
    let result = (|| {
        initialize_android_preferences_bridge(&mut env)?;
        clear_android_cached_data()
    })();
    if let Err(err) = result {
        throw_java_error(&mut env, format!("rust clearCachedData failed: {err:#}"));
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_configureTitleLatencyMonitor(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    server_ca_pem: jstring,
    client_identity_json: jstring,
    enabled: jboolean,
    period_seconds: jlong,
) -> jstring {
    let result = (|| -> Result<String> {
        let bootstrap_json: String = env.get_string(&connection_input)?.into();
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        let period_seconds = u64::try_from(period_seconds)
            .context("title latency monitor period must be non-negative")?;
        initialize_android_preferences_bridge(&mut env)?;
        configure_android_title_latency_monitor(
            bootstrap_json,
            server_ca_pem,
            client_identity_json,
            enabled != 0,
            period_seconds,
        )
    })();

    match result {
        Ok(json) => match env.new_string(json) {
            Ok(value) => value.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!(
                        "rust configureTitleLatencyMonitor failed to create java string: {err:#}"
                    ),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(
                &mut env,
                format!("rust configureTitleLatencyMonitor failed: {err:#}"),
            );
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_stopTitleLatencyMonitor(
    _env: JNIEnv,
    _class: JClass,
) {
    stop_android_title_latency_monitor();
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_getTitleLatencyStatus(
    mut env: JNIEnv,
    _class: JClass,
) -> jstring {
    match android_title_latency_status_json() {
        Ok(json) => match env.new_string(json) {
            Ok(value) => value.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!("rust getTitleLatencyStatus failed to create java string: {err:#}"),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(
                &mut env,
                format!("rust getTitleLatencyStatus failed: {err:#}"),
            );
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_getDiagnosticLog(
    mut env: JNIEnv,
    _class: JClass,
) -> jstring {
    init_android_tracing();
    match env.new_string(android_web_log_buffer().render_text()) {
        Ok(value) => value.into_raw(),
        Err(err) => {
            throw_java_error(
                &mut env,
                format!("rust getDiagnosticLog failed to create java string: {err:#}"),
            );
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_recordEmbeddedWebUiDiagnostic(
    mut env: JNIEnv,
    _class: JClass,
    message: JString,
) {
    let result = (|| -> Result<()> {
        let message: String = env.get_string(&message)?.into();
        record_embedded_web_ui_diagnostic(&message);
        Ok(())
    })();

    if let Err(err) = result {
        throw_java_error(
            &mut env,
            format!("rust recordEmbeddedWebUiDiagnostic failed: {err:#}"),
        );
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_getConnectionRouteSnapshot(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    server_ca_pem: jstring,
    client_identity_json: jstring,
    refresh: jboolean,
) -> jstring {
    let result = (|| -> Result<String> {
        let bootstrap_json: String = env.get_string(&connection_input)?.into();
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let sdk = cached_configured_sdk(bootstrap_json, server_ca_pem, client_identity_json)?;
        let snapshot = if refresh != 0 {
            runtime()?.block_on(sdk.refresh_connection_route_snapshot())
        } else {
            runtime()?.block_on(sdk.refresh_due_connection_route_snapshot())
        };
        serde_json::to_string(&snapshot).context("failed to serialize connection route snapshot")
    })();

    match result {
        Ok(json) => match env.new_string(json) {
            Ok(value) => value.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!(
                        "rust getConnectionRouteSnapshot failed to create java string: {err:#}"
                    ),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(
                &mut env,
                format!("rust getConnectionRouteSnapshot failed: {err:#}"),
            );
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_notifyNetworkChanged(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) {
    let result = (|| -> Result<()> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let configured =
            cached_configured_sdk_build(connection_input, server_ca_pem, client_identity_json)?;
        let Some(managed_client) = configured.managed_client() else {
            return Ok(());
        };
        runtime()?.spawn(async move {
            let _ = Box::pin(managed_client.notify_network_changed_async()).await;
            if let Some(identity) = managed_client.take_identity_update()
                && let Err(error) = persist_android_client_identity(&identity)
            {
                tracing::warn!(error = %error, "failed to persist rendezvous identity after Android network hint");
            }
        });
        Ok(())
    })();

    if let Err(err) = result {
        throw_java_error(
            &mut env,
            format!("rust notifyNetworkChanged failed: {err:#}"),
        );
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_notifyForegrounded(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) {
    let result = (|| -> Result<()> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let configured =
            cached_configured_sdk_build(connection_input, server_ca_pem, client_identity_json)?;
        let Some(managed_client) = configured.managed_client() else {
            return Ok(());
        };
        runtime()?.spawn(async move {
            let _ = Box::pin(managed_client.notify_foregrounded()).await;
            if let Some(identity) = managed_client.take_identity_update()
                && let Err(error) = persist_android_client_identity(&identity)
            {
                tracing::warn!(error = %error, "failed to persist rendezvous identity after Android foreground hint");
            }
        });
        Ok(())
    })();

    if let Err(err) = result {
        throw_java_error(&mut env, format!("rust notifyForegrounded failed: {err:#}"));
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_resetConnectionTimingMeasurement(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jstring {
    let result = (|| -> Result<String> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let snapshot =
            cached_configured_sdk(connection_input, server_ca_pem, client_identity_json)?
                .reset_connection_timing_measurement();
        serde_json::to_string(&snapshot).context("failed to serialize connection timing snapshot")
    })();

    match result {
        Ok(json) => match env.new_string(json) {
            Ok(value) => value.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!(
                        "rust resetConnectionTimingMeasurement failed to create java string: {err:#}"
                    ),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(
                &mut env,
                format!("rust resetConnectionTimingMeasurement failed: {err:#}"),
            );
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_runConnectionTimingStoreIndexTest(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jstring {
    let result = (|| -> Result<String> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let sdk = cached_configured_sdk(connection_input, server_ca_pem, client_identity_json)?;
        runtime()?.block_on(sdk.store_index(None, 1, None))?;
        serde_json::to_string(&sdk.connection_route_snapshot())
            .context("failed to serialize connection timing snapshot")
    })();

    match result {
        Ok(json) => match env.new_string(json) {
            Ok(value) => value.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!(
                        "rust runConnectionTimingStoreIndexTest failed to create java string: {err:#}"
                    ),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(
                &mut env,
                format!("rust runConnectionTimingStoreIndexTest failed: {err:#}"),
            );
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_enrollWithBootstrap(
    mut env: JNIEnv,
    _class: JClass,
    bootstrap_json: JString,
    device_id: jstring,
    label: jstring,
) -> jstring {
    init_android_tracing();
    let result = (|| -> Result<String> {
        let bootstrap_json: String = env.get_string(&bootstrap_json)?.into();
        let device_id = normalize_optional_string(optional_jstring(&mut env, device_id)?);
        let label = normalize_optional_string(optional_jstring(&mut env, label)?);
        let connection: EnrolledClientConnection = enroll_client_connection_blocking(
            &bootstrap_json,
            device_id.as_deref(),
            label.as_deref(),
        )?;
        serde_json::to_string(&connection)
            .context("failed to serialize enrolled client connection response")
    })();

    match result {
        Ok(json) => match env.new_string(json) {
            Ok(value) => value.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!("rust enrollWithBootstrap failed to create java string: {err:#}"),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(
                &mut env,
                format!("rust enrollWithBootstrap failed: {err:#}"),
            );
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_putObject(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    key: JString,
    payload: jbyteArray,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jint {
    let result = (|| -> Result<jint> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let key: String = env.get_string(&key)?.into();
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let payload_ref = unsafe { JByteArray::from_raw(payload) };
        let payload = env.convert_byte_array(&payload_ref)?;

        let rt = runtime()?;
        let client =
            cached_configured_client_node(connection_input, server_ca_pem, client_identity_json)?;
        let report = rt.block_on(client.put_large_aware(key, Bytes::from(payload)))?;
        Ok(report.meta.size_bytes as jint)
    })();

    match result {
        Ok(size) => size,
        Err(err) => {
            throw_java_error(&mut env, format!("rust putObject failed: {err:#}"));
            0
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_getObject(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    key: JString,
    snapshot: jstring,
    version: jstring,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jbyteArray {
    let result = (|| -> Result<Vec<u8>> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let key: String = env.get_string(&key)?.into();
        let snapshot = optional_jstring(&mut env, snapshot)?;
        let version = optional_jstring(&mut env, version)?;
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let stage_root = android_download_stage_root("jni-downloads", &connection_input)?;
        let client =
            cached_configured_client_node(connection_input, server_ca_pem, client_identity_json)?;
        let mut bytes = Vec::new();
        client.download_to_writer_resumable_staged(
            key,
            snapshot.as_deref(),
            version.as_deref(),
            &mut bytes,
            &stage_root,
        )?;
        Ok(bytes)
    })();

    match result {
        Ok(bytes) => match env.byte_array_from_slice(&bytes) {
            Ok(arr) => arr.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!("rust getObject failed to create byte[]: {err:#}"),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(&mut env, format!("rust getObject failed: {err:#}"));
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_storeIndex(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    prefix: jstring,
    depth: jint,
    snapshot: jstring,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jstring {
    let result = (|| -> Result<String> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let prefix = optional_jstring(&mut env, prefix)?;
        let snapshot = optional_jstring(&mut env, snapshot)?;
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let sdk = cached_configured_sdk(connection_input, server_ca_pem, client_identity_json)?;
        let response = sdk.store_index_blocking(
            prefix.as_deref(),
            usize::try_from(depth).unwrap_or(1).max(1),
            snapshot.as_deref(),
        )?;

        serde_json::to_string(&response).context("failed to serialize store index response")
    })();

    match result {
        Ok(json) => match env.new_string(json) {
            Ok(value) => value.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!("rust storeIndex failed to create java string: {err:#}"),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(&mut env, format!("rust storeIndex failed: {err:#}"));
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_storeIndexWithOptions(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    prefix: jstring,
    depth: jint,
    snapshot: jstring,
    view: jstring,
    offset: jint,
    limit: jint,
    sort: jstring,
    media_filter: jstring,
    captured_from_unix_present: jboolean,
    captured_from_unix: jlong,
    captured_until_unix_present: jboolean,
    captured_until_unix: jlong,
    exclude_labels: jstring,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jstring {
    let result = (|| -> Result<String> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let prefix = optional_jstring(&mut env, prefix)?;
        let snapshot = optional_jstring(&mut env, snapshot)?;
        let view = optional_jstring(&mut env, view)?;
        let sort = optional_jstring(&mut env, sort)?;
        let media_filter = optional_jstring(&mut env, media_filter)?;
        let exclude_labels = optional_jstring(&mut env, exclude_labels)?
            .map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|label| !label.is_empty())
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        let captured_from_unix = if captured_from_unix_present == 0 {
            None
        } else {
            Some(
                u64::try_from(captured_from_unix)
                    .context("capturedFromUnix must be non-negative")?,
            )
        };
        let captured_until_unix = if captured_until_unix_present == 0 {
            None
        } else {
            Some(
                u64::try_from(captured_until_unix)
                    .context("capturedUntilUnix must be non-negative")?,
            )
        };
        initialize_android_preferences_bridge(&mut env)?;
        let sdk = cached_configured_sdk(connection_input, server_ca_pem, client_identity_json)?;
        let options = StoreIndexRequestOptions {
            view: parse_store_index_view(view.as_deref())?,
            offset: usize::try_from(offset).ok(),
            limit: usize::try_from(limit).ok(),
            sort: parse_store_index_sort_order(sort.as_deref())?,
            media_filter: parse_store_index_media_filter(media_filter.as_deref())?,
            captured_from_unix,
            captured_until_unix,
            exclude_labels,
            ..StoreIndexRequestOptions::default()
        };
        let response = sdk.store_index_with_options_blocking(
            prefix.as_deref(),
            usize::try_from(depth).unwrap_or(1).max(1),
            snapshot.as_deref(),
            options,
        )?;

        serde_json::to_string(&response).context("failed to serialize paged store index response")
    })();

    match result {
        Ok(json) => match env.new_string(json) {
            Ok(value) => value.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!("rust storeIndexWithOptions failed to create java string: {err:#}"),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(
                &mut env,
                format!("rust storeIndexWithOptions failed: {err:#}"),
            );
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_setMediaLabels(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    key: JString,
    labels_json: JString,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jint {
    let result = (|| -> Result<jint> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let key: String = env.get_string(&key)?.into();
        let labels_json: String = env.get_string(&labels_json)?.into();
        let labels = serde_json::from_str::<Vec<String>>(&labels_json)
            .context("failed to parse media label JSON")?;
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let sdk = cached_configured_sdk(connection_input, server_ca_pem, client_identity_json)?;
        sdk.set_media_labels_blocking(key, labels)?;
        Ok(204)
    })();

    match result {
        Ok(status) => status,
        Err(err) => {
            throw_java_error(&mut env, format!("rust setMediaLabels failed: {err:#}"));
            0
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_streamPutObject<
    'local,
>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    connection_input: JString<'local>,
    key: JString<'local>,
    input_stream: JObject<'local>,
    size_bytes: jlong,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jint {
    let result = (|| -> Result<jint> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let key: String = env.get_string(&key)?.into();
        let size_bytes =
            u64::try_from(size_bytes).context("streamPutObject requires non-negative sizeBytes")?;
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let mut reader = JavaInputStreamReader::new(&mut env, input_stream)?;
        let client =
            cached_configured_client_node(connection_input, server_ca_pem, client_identity_json)?;
        let report = client.put_large_aware_reader(key, &mut reader, size_bytes)?;
        Ok(report.meta.size_bytes as jint)
    })();

    match result {
        Ok(size) => size,
        Err(err) => {
            throw_java_error(&mut env, format!("rust streamPutObject failed: {err:#}"));
            0
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_deleteObject(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    key: JString,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jint {
    let result = (|| -> Result<jint> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let key: String = env.get_string(&key)?.into();
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let rt = runtime()?;
        let client =
            cached_configured_client_node(connection_input, server_ca_pem, client_identity_json)?;
        rt.block_on(client.delete_path(key))?;
        Ok(204)
    })();

    match result {
        Ok(code) => code,
        Err(err) => {
            throw_java_error(&mut env, format!("rust deleteObject failed: {err:#}"));
            0
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_streamObjectTo<
    'local,
>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    connection_input: JString<'local>,
    key: JString<'local>,
    output_stream: JObject<'local>,
    snapshot: jstring,
    version: jstring,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) {
    let result = (|| -> Result<()> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let key: String = env.get_string(&key)?.into();
        let snapshot = optional_jstring(&mut env, snapshot)?;
        let version = optional_jstring(&mut env, version)?;
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let stage_root = android_download_stage_root("jni-downloads", &connection_input)?;
        let mut writer = JavaOutputStreamWriter::new(&mut env, output_stream)?;
        let client =
            cached_configured_client_node(connection_input, server_ca_pem, client_identity_json)?;
        client.download_to_writer_resumable_staged(
            key,
            snapshot.as_deref(),
            version.as_deref(),
            &mut writer,
            &stage_root,
        )
    })();

    if let Err(err) = result {
        throw_java_error(&mut env, format!("rust streamObjectTo failed: {err:#}"));
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_getObjectSize(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    key: JString,
    snapshot: jstring,
    version: jstring,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jlong {
    let result = (|| -> Result<jlong> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let key: String = env.get_string(&key)?.into();
        let snapshot = optional_jstring(&mut env, snapshot)?;
        let version = optional_jstring(&mut env, version)?;
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let client = cached_configured_sdk(connection_input, server_ca_pem, client_identity_json)?;
        client
            .get_object_size_blocking(key, snapshot.as_deref(), version.as_deref())?
            .try_into()
            .context("object size exceeds Android's signed 64-bit file size")
    })();

    match result {
        Ok(size) => size,
        Err(err) => {
            throw_java_error(&mut env, format!("rust getObjectSize failed: {err:#}"));
            0
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_readObjectRange(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    key: JString,
    offset: jlong,
    length: jint,
    snapshot: jstring,
    version: jstring,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) -> jbyteArray {
    const MAX_ANDROID_SAF_RANGE_BYTES: usize = 4 * 1024 * 1024;

    let result = (|| -> Result<Vec<u8>> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let key: String = env.get_string(&key)?.into();
        let offset = u64::try_from(offset).context("range offset must not be negative")?;
        let length = usize::try_from(length).context("range length must not be negative")?;
        anyhow::ensure!(
            length <= MAX_ANDROID_SAF_RANGE_BYTES,
            "range length exceeds the Android SAF limit"
        );
        let snapshot = optional_jstring(&mut env, snapshot)?;
        let version = optional_jstring(&mut env, version)?;
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let client = cached_configured_sdk(connection_input, server_ca_pem, client_identity_json)?;
        let mut bytes = Vec::with_capacity(length);
        let mut on_progress = |_progress| {};
        let should_cancel = || false;
        let report = client.download_range_to_writer_with_progress_blocking(
            DownloadRangeRequest {
                key: key.as_str(),
                snapshot: snapshot.as_deref(),
                version: version.as_deref(),
                object_id: None,
                range: RequestedRange {
                    offset,
                    length: length as u64,
                },
            },
            &mut bytes,
            &mut on_progress,
            &should_cancel,
        )?;
        anyhow::ensure!(
            report.bytes_downloaded == length as u64 && bytes.len() == length,
            "range response size mismatch: requested={length} reported={} actual={}",
            report.bytes_downloaded,
            bytes.len()
        );
        Ok(bytes)
    })();

    match result {
        Ok(bytes) => match env.byte_array_from_slice(&bytes) {
            Ok(array) => array.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!("rust readObjectRange failed to create byte[]: {err:#}"),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(&mut env, format!("rust readObjectRange failed: {err:#}"));
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_streamRelativeUrlTo<
    'local,
>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    connection_input: JString<'local>,
    relative_url: JString<'local>,
    output_stream: JObject<'local>,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) {
    let result = (|| -> Result<()> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let relative_url: String = env.get_string(&relative_url)?.into();
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        initialize_android_preferences_bridge(&mut env)?;
        let mut writer = JavaOutputStreamWriter::new(&mut env, output_stream)?;
        let rt = runtime()?;
        let client = cached_configured_sdk(connection_input, server_ca_pem, client_identity_json)?;
        let response = rt.block_on(client.get_relative_path(&relative_url))?;
        if !response.status.is_success() {
            anyhow::bail!(
                "relative URL request returned non-success status: {}",
                response.status
            );
        }
        writer
            .write_all(&response.body)
            .context("failed streaming relative URL response body")?;
        writer
            .flush()
            .context("failed flushing relative URL output")?;
        Ok(())
    })();

    if let Err(err) = result {
        throw_java_error(
            &mut env,
            format!("rust streamRelativeUrlTo failed: {err:#}"),
        );
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_runFolderSyncOnce(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    local_folder: JString,
    local_tree_uri: jstring,
    prefix: jstring,
    depth: jint,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) {
    let result = (|| -> Result<()> {
        init_android_tracing();

        let bootstrap_json: String = env.get_string(&connection_input)?.into();
        let local_folder: String = env.get_string(&local_folder)?.into();
        let local_tree_uri = optional_jstring(&mut env, local_tree_uri)?;
        let prefix = optional_jstring(&mut env, prefix)?;
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        let bootstrap_json = normalized_bootstrap_json(bootstrap_json)?;
        initialize_android_preferences_bridge(&mut env)?;

        if local_tree_uri.is_some() {
            android_saf_backend::initialize_backend_bridge(&mut env)?;
        }

        let session = cached_configured_sdk_build(
            bootstrap_json.clone(),
            server_ca_pem.clone(),
            client_identity_json.clone(),
        )?;
        let shared_client = folder_agent_shared_client(&session);

        let options = FolderAgentRuntimeOptions {
            root_dir: PathBuf::from(local_folder),
            state_root_dir: Some(android_folder_sync_state_root()?),
            connection_name: Some("android sync run once".to_string()),
            local_tree_uri,
            server_base_url: None,
            client_bootstrap_json: Some(bootstrap_json),
            server_ca_pem,
            client_identity_json,
            persist_client_identity: Some(persist_android_client_identity),
            managed_client_options: ManagedClientOptions::mobile_background(),
            shared_client: Some(shared_client),
            prefix,
            depth: usize::try_from(depth).unwrap_or(1).max(1),
            remote_refresh_interval_ms: ANDROID_FOLDER_SYNC_REMOTE_FALLBACK_INTERVAL_MS,
            remote_notification_wait_timeout_ms: ANDROID_FOLDER_SYNC_REMOTE_NOTIFICATION_WAIT_MS,
            local_scan_interval_ms: ANDROID_FOLDER_SYNC_LOCAL_SCAN_INTERVAL_MS,
            local_watch_fallback_scan_interval_ms:
                ANDROID_FOLDER_SYNC_LOCAL_WATCH_FALLBACK_INTERVAL_MS,
            no_watch_local: true,
            run_once: true,
            ui_bind: None,
        };

        if options.local_tree_uri.is_some() {
            android_saf_backend::run_backend_with_control(
                &options,
                Arc::new(AtomicBool::new(true)),
                None,
            )
        } else {
            run_folder_agent(&options)
        }
    })();

    if let Err(err) = result {
        throw_java_error(&mut env, format!("rust runFolderSyncOnce failed: {err:#}"));
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_startContinuousFolderSync(
    mut env: JNIEnv,
    _class: JClass,
    profile_id: JString,
    label: JString,
    connection_input: JString,
    local_folder: JString,
    local_tree_uri: jstring,
    prefix: jstring,
    depth: jint,
    server_ca_pem: jstring,
    client_identity_json: jstring,
) {
    let result = (|| -> Result<()> {
        init_android_tracing();

        let profile_id: String = env.get_string(&profile_id)?.into();
        let label: String = env.get_string(&label)?.into();
        let bootstrap_json: String = env.get_string(&connection_input)?.into();
        let local_folder: String = env.get_string(&local_folder)?.into();
        let local_tree_uri = optional_jstring(&mut env, local_tree_uri)?;
        let prefix = optional_jstring(&mut env, prefix)?;
        let server_ca_pem = optional_jstring(&mut env, server_ca_pem)?;
        let client_identity_json = optional_jstring(&mut env, client_identity_json)?;
        let bootstrap_json = normalized_bootstrap_json(bootstrap_json)?;
        initialize_android_preferences_bridge(&mut env)?;

        if local_tree_uri.is_some() {
            android_saf_backend::initialize_backend_bridge(&mut env)?;
        }

        let session = cached_configured_sdk_build(
            bootstrap_json.clone(),
            server_ca_pem.clone(),
            client_identity_json.clone(),
        )?;
        let shared_client = folder_agent_shared_client(&session);

        let options = FolderAgentRuntimeOptions {
            root_dir: PathBuf::from(local_folder),
            state_root_dir: Some(android_folder_sync_state_root()?),
            connection_name: Some(format!("android sync {}", label)),
            local_tree_uri,
            server_base_url: None,
            client_bootstrap_json: Some(bootstrap_json),
            server_ca_pem,
            client_identity_json,
            persist_client_identity: Some(persist_android_client_identity),
            managed_client_options: ManagedClientOptions::mobile_background(),
            shared_client: Some(shared_client),
            prefix,
            depth: usize::try_from(depth).unwrap_or(1).max(1),
            remote_refresh_interval_ms: ANDROID_FOLDER_SYNC_REMOTE_FALLBACK_INTERVAL_MS,
            remote_notification_wait_timeout_ms: ANDROID_FOLDER_SYNC_REMOTE_NOTIFICATION_WAIT_MS,
            local_scan_interval_ms: ANDROID_FOLDER_SYNC_LOCAL_SCAN_INTERVAL_MS,
            local_watch_fallback_scan_interval_ms:
                ANDROID_FOLDER_SYNC_LOCAL_WATCH_FALLBACK_INTERVAL_MS,
            no_watch_local: false,
            run_once: false,
            ui_bind: None,
        };

        folder_sync_lifecycle().start_profile(profile_id, label, options)
    })();

    if let Err(err) = result {
        throw_java_error(
            &mut env,
            format!("rust startContinuousFolderSync failed: {err:#}"),
        );
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_stopContinuousFolderSync(
    mut env: JNIEnv,
    _class: JClass,
    profile_id: JString,
) {
    let result = (|| -> Result<()> {
        let profile_id: String = env.get_string(&profile_id)?.into();
        folder_sync_lifecycle().stop_profile(&profile_id)
    })();

    if let Err(err) = result {
        throw_java_error(
            &mut env,
            format!("rust stopContinuousFolderSync failed: {err:#}"),
        );
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_stopAllContinuousFolderSync(
    mut env: JNIEnv,
    _class: JClass,
) {
    let result = folder_sync_lifecycle().stop_all();

    if let Err(err) = result {
        throw_java_error(
            &mut env,
            format!("rust stopAllContinuousFolderSync failed: {err:#}"),
        );
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_getContinuousFolderSyncStatus(
    mut env: JNIEnv,
    _class: JClass,
) -> jstring {
    match current_folder_sync_status_json() {
        Ok(json) => match env.new_string(json) {
            Ok(value) => value.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!(
                        "rust getContinuousFolderSyncStatus failed to create java string: {err:#}"
                    ),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(
                &mut env,
                format!("rust getContinuousFolderSyncStatus failed: {err:#}"),
            );
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_getFolderSyncModificationHistory(
    mut env: JNIEnv,
    _class: JClass,
    connection_input: JString,
    local_folder: JString,
    local_tree_uri: jstring,
    prefix: jstring,
    limit: jint,
    before_id: jlong,
    operation: jstring,
) -> jstring {
    let result = (|| -> Result<String> {
        let connection_input: String = env.get_string(&connection_input)?.into();
        let local_folder: String = env.get_string(&local_folder)?.into();
        let local_tree_uri = optional_jstring(&mut env, local_tree_uri)?;
        let prefix = optional_jstring(&mut env, prefix)?;
        let operation = normalize_optional_string(optional_jstring(&mut env, operation)?);
        let operation = match operation.as_deref() {
            Some("upload") => Some(ModificationOperation::Upload),
            Some("download") => Some(ModificationOperation::Download),
            Some("delete-local") => Some(ModificationOperation::DeleteLocal),
            Some("delete-remote") => Some(ModificationOperation::DeleteRemote),
            Some(other) => {
                anyhow::bail!("unsupported modification history operation filter {other}")
            }
            None => None,
        };
        folder_sync_modification_history_json(
            connection_input,
            local_folder,
            local_tree_uri,
            prefix,
            Some(usize::try_from(limit).unwrap_or(1).max(1)),
            if before_id > 0 { Some(before_id) } else { None },
            operation,
        )
    })();

    match result {
        Ok(json) => match env.new_string(json) {
            Ok(value) => value.into_raw(),
            Err(err) => {
                throw_java_error(
                    &mut env,
                    format!(
                        "rust getFolderSyncModificationHistory failed to create java string: {err:#}"
                    ),
                );
                std::ptr::null_mut()
            }
        },
        Err(err) => {
            throw_java_error(
                &mut env,
                format!("rust getFolderSyncModificationHistory failed: {err:#}"),
            );
            std::ptr::null_mut()
        }
    }
}

/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustClientBridge_hasContinuousFolderSyncActive(
    _env: JNIEnv,
    _class: JClass,
) -> jboolean {
    let active = folder_sync_lifecycle().has_active_profiles();
    if active { 1 } else { 0 }
}
