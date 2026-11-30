#![allow(unsafe_code)]

use crate::java_exception_boundary::{java_io_error, with_java_cleanup};
use anyhow::{Context, Result};
use client_sdk::BerryKeepClient;
use common::content_fingerprint::FingerprintingReader;
use jni::objects::{GlobalRef, JClass, JObject, JString, JValue};
use jni::{JNIEnv, JavaVM};
use serde::Deserialize;
use std::collections::{HashMap, hash_map::DefaultHasher};
use std::hash::{Hash, Hasher};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};
use sync_agent_core::{
    FolderAgentLocalBackend, FolderAgentRuntimeOptions, FolderAgentStatusCallback,
    FolderAgentWakeCallback, LocalEntryKind, LocalEntryState, LocalTreeScanProgress,
    LocalTreeState, PathScope, run_folder_agent_with_backend_control,
};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AndroidSafSnapshotEntry {
    path: String,
    kind: String,
    size_bytes: u64,
    modified_unix_ms: u128,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AndroidSafTreeScanProgress {
    scanned_entry_count: u64,
    scanned_directory_count: u64,
    pending_directory_count: u64,
    current_path: Option<String>,
}

struct AndroidSafBridgeState {
    vm: JavaVM,
    class: GlobalRef,
}

static ANDROID_SAF_BRIDGE_STATE: OnceLock<AndroidSafBridgeState> = OnceLock::new();

const SAF_SCAN_PROGRESS_INTERVAL: Duration = Duration::from_millis(750);
const SAF_SCAN_PROGRESS_ENTRY_STRIDE: u64 = 256;
const SAF_SCAN_PROGRESS_POLL_INTERVAL: Duration = Duration::from_millis(150);
type AndroidSafChangeCallback = Arc<dyn Fn() + Send + Sync + 'static>;
type AndroidSafChangeCallbacks = HashMap<u64, AndroidSafChangeCallback>;

fn android_saf_change_callbacks() -> &'static Mutex<HashMap<String, AndroidSafChangeCallbacks>> {
    static CALLBACKS: OnceLock<Mutex<HashMap<String, AndroidSafChangeCallbacks>>> = OnceLock::new();
    CALLBACKS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn next_android_saf_change_subscription_id() -> u64 {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

struct AndroidSafChangeSubscription {
    tree_uri: String,
    id: u64,
}

impl AndroidSafChangeSubscription {
    fn new(tree_uri: String, callback: AndroidSafChangeCallback) -> Self {
        let id = next_android_saf_change_subscription_id();
        android_saf_change_callbacks()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(tree_uri.clone())
            .or_default()
            .insert(id, callback);
        Self { tree_uri, id }
    }
}

impl Drop for AndroidSafChangeSubscription {
    fn drop(&mut self) {
        let mut callbacks = android_saf_change_callbacks()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(tree_callbacks) = callbacks.get_mut(&self.tree_uri) {
            tree_callbacks.remove(&self.id);
            if tree_callbacks.is_empty() {
                callbacks.remove(&self.tree_uri);
            }
        }
    }
}

fn notify_android_saf_tree_changed(tree_uri: &str) {
    let callbacks = android_saf_change_callbacks()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(tree_uri)
        .map(|callbacks| callbacks.values().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    for callback in callbacks {
        callback();
    }
}

/// Receives an event from the Kotlin `ContentObserver` registered for a SAF tree.
///
/// # Safety
/// This function is intended to be called from Java via JNI.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_io_berrykeep_android_data_RustSafBridge_notifyTreeChanged(
    mut env: JNIEnv,
    _class: JClass,
    tree_uri: JString,
) {
    match env.get_string(&tree_uri) {
        Ok(tree_uri) => {
            let tree_uri: String = tree_uri.into();
            notify_android_saf_tree_changed(&tree_uri);
        }
        Err(error) => tracing::warn!(
            error = %error,
            "failed decoding SAF tree change notification"
        ),
    }
}

fn bridge_state() -> Result<&'static AndroidSafBridgeState> {
    ANDROID_SAF_BRIDGE_STATE
        .get()
        .ok_or_else(|| anyhow::anyhow!("android SAF bridge has not been initialized"))
}

pub(crate) fn initialize_backend_bridge(env: &mut JNIEnv) -> Result<()> {
    if ANDROID_SAF_BRIDGE_STATE.get().is_some() {
        return Ok(());
    }

    let vm = env
        .get_java_vm()
        .context("failed to capture Java VM for SAF bridge")?;
    let class = env
        .find_class("io/berrykeep/android/data/RustSafBridge")
        .context("failed to find RustSafBridge class")?;
    let global = env
        .new_global_ref(class)
        .context("failed to globalize RustSafBridge class")?;
    let _ = ANDROID_SAF_BRIDGE_STATE.set(AndroidSafBridgeState { vm, class: global });
    Ok(())
}

pub(crate) fn backend_identity_root(tree_uri: &str) -> PathBuf {
    let mut hasher = DefaultHasher::new();
    tree_uri.hash(&mut hasher);
    PathBuf::from(format!("/android-saf/{:016x}", hasher.finish()))
}

pub(crate) fn run_backend_with_control(
    options: &FolderAgentRuntimeOptions,
    running: Arc<AtomicBool>,
    status_callback: Option<FolderAgentStatusCallback>,
) -> Result<()> {
    let mut backend = AndroidSafBackend::default();
    run_folder_agent_with_backend_control(options, running, false, status_callback, &mut backend)
}

fn with_bridge_env<T>(
    f: impl for<'local> FnOnce(&mut JNIEnv<'local>, JClass<'local>) -> Result<T>,
) -> Result<T> {
    let state = bridge_state()?;
    let mut env = state
        .vm
        .attach_current_thread()
        .context("failed to attach SAF sync thread to JVM")?;
    crate::java_exception_boundary::with_java_exception_boundary(&mut env, |env| {
        let class_ref = env
            .new_local_ref(state.class.as_obj())
            .context("failed to create local SAF bridge class ref")?;
        f(env, JClass::from(class_ref))
    })
}

fn optional_tree_uri(options: &FolderAgentRuntimeOptions) -> Result<&str> {
    options
        .local_tree_uri
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow::anyhow!("SAF runtime requires a non-empty local_tree_uri"))
}

pub(super) fn list_tree_snapshot_json(tree_uri: &str) -> Result<String> {
    with_bridge_env(|env, class| {
        let j_tree_uri = env
            .new_string(tree_uri)
            .context("failed to allocate tree URI string")?;
        let value = env
            .call_static_method(
                &class,
                "listTreeSnapshot",
                "(Ljava/lang/String;)Ljava/lang/String;",
                &[JValue::Object(j_tree_uri.as_ref())],
            )
            .context("RustSafBridge.listTreeSnapshot failed")?
            .l()
            .context("RustSafBridge.listTreeSnapshot returned invalid value")?;
        let value = JString::from(value);
        let value: String = env
            .get_string(&value)
            .context("failed to decode SAF snapshot JSON")?
            .into();
        Ok(value)
    })
}

fn prepare_tree_observer(tree_uri: &str) -> Result<()> {
    with_bridge_env(|env, class| {
        let j_tree_uri = env
            .new_string(tree_uri)
            .context("failed to allocate tree URI string")?;
        env.call_static_method(
            &class,
            "prepareTreeObserver",
            "(Ljava/lang/String;)V",
            &[JValue::Object(j_tree_uri.as_ref())],
        )
        .context("RustSafBridge.prepareTreeObserver failed")?;
        Ok(())
    })
}

fn release_tree_observer(tree_uri: &str) -> Result<()> {
    with_bridge_env(|env, class| {
        let j_tree_uri = env
            .new_string(tree_uri)
            .context("failed to allocate tree URI string")?;
        env.call_static_method(
            &class,
            "releaseTreeObserver",
            "(Ljava/lang/String;)V",
            &[JValue::Object(j_tree_uri.as_ref())],
        )
        .context("RustSafBridge.releaseTreeObserver failed")?;
        Ok(())
    })
}

fn tree_scan_progress(tree_uri: &str) -> Result<Option<AndroidSafTreeScanProgress>> {
    with_bridge_env(|env, class| {
        let j_tree_uri = env
            .new_string(tree_uri)
            .context("failed to allocate tree URI string")?;
        let value = env
            .call_static_method(
                &class,
                "getTreeScanProgress",
                "(Ljava/lang/String;)Ljava/lang/String;",
                &[JValue::Object(j_tree_uri.as_ref())],
            )
            .context("RustSafBridge.getTreeScanProgress failed")?
            .l()
            .context("RustSafBridge.getTreeScanProgress returned invalid value")?;
        if value.is_null() {
            return Ok(None);
        }

        let value = JString::from(value);
        let value: String = env
            .get_string(&value)
            .context("failed to decode SAF scan progress JSON")?
            .into();
        let progress: AndroidSafTreeScanProgress =
            serde_json::from_str(&value).context("failed to parse SAF scan progress JSON")?;
        Ok(Some(progress))
    })
}

fn scan_saf_tree(tree_uri: &str) -> Result<LocalTreeState> {
    let snapshot_json = list_tree_snapshot_json(tree_uri)?;
    let entries: Vec<AndroidSafSnapshotEntry> =
        serde_json::from_str(&snapshot_json).context("failed to decode SAF snapshot JSON")?;
    let mut state = LocalTreeState::new();
    for entry in entries {
        let kind = match entry.kind.as_str() {
            "directory" => LocalEntryKind::Directory,
            _ => LocalEntryKind::File,
        };
        state.insert(
            entry.path,
            LocalEntryState {
                kind,
                size_bytes: entry.size_bytes,
                modified_unix_ms: entry.modified_unix_ms,
            },
        );
    }
    Ok(state)
}

struct AndroidSafObserverGuard {
    tree_uri: String,
}

impl AndroidSafObserverGuard {
    fn new(tree_uri: &str) -> Result<Self> {
        prepare_tree_observer(tree_uri)?;
        Ok(Self {
            tree_uri: tree_uri.to_string(),
        })
    }
}

impl Drop for AndroidSafObserverGuard {
    fn drop(&mut self) {
        let _ = release_tree_observer(&self.tree_uri);
    }
}

#[derive(Default)]
struct AndroidSafBackend {
    tree_uri: Option<String>,
    observer_guard: Option<AndroidSafObserverGuard>,
    cached_tree_state: Option<LocalTreeState>,
    local_change_subscription: Option<AndroidSafChangeSubscription>,
}

impl AndroidSafBackend {
    fn tree_uri(&self) -> Result<&str> {
        self.tree_uri
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("SAF backend has not been prepared"))
    }

    fn cached_entry_state(&self, relative_path: &str) -> Option<LocalEntryState> {
        self.cached_tree_state
            .as_ref()
            .and_then(|state| state.get(relative_path))
            .cloned()
    }

    fn replace_cached_tree_state(&mut self, tree_state: LocalTreeState) {
        self.cached_tree_state = Some(tree_state);
    }

    fn clear_cached_tree_state(&mut self) {
        self.cached_tree_state = None;
    }

    fn forget_cached_path(&mut self, relative_path: &str) {
        let Some(state) = self.cached_tree_state.as_mut() else {
            return;
        };
        if relative_path.is_empty() {
            state.clear();
            return;
        }

        let prefix = format!("{relative_path}/");
        state.retain(|path, _| path != relative_path && !path.starts_with(&prefix));
    }

    fn remember_cached_entry_state(&mut self, relative_path: &str, entry_state: &LocalEntryState) {
        if let Some(state) = self.cached_tree_state.as_mut() {
            state.insert(relative_path.to_string(), entry_state.clone());
        }
    }

    fn stop_local_change_monitor(&mut self) {
        self.local_change_subscription = None;
    }
}

impl Drop for AndroidSafBackend {
    fn drop(&mut self) {
        self.stop_local_change_monitor();
    }
}

impl FolderAgentLocalBackend for AndroidSafBackend {
    fn storage_mode_label(&self, _options: &FolderAgentRuntimeOptions) -> &'static str {
        "android-saf"
    }

    fn watch_mode_label(&self, options: &FolderAgentRuntimeOptions) -> &'static str {
        if options.run_once {
            "not-watching"
        } else {
            "saf-observer+fallback-scan"
        }
    }

    fn local_tree_label(&self, _options: &FolderAgentRuntimeOptions) -> &'static str {
        "SAF tree"
    }

    fn file_hash_label(&self, _options: &FolderAgentRuntimeOptions) -> &'static str {
        "SAF file"
    }

    fn watch_idle_message(&self, _options: &FolderAgentRuntimeOptions) -> String {
        "Watching SAF tree for changes; local and remote state are aligned".to_string()
    }

    fn watch_after_local_sync_message(
        &self,
        _options: &FolderAgentRuntimeOptions,
        summary: &str,
    ) -> String {
        format!("Watching SAF tree for changes after local sync: {summary}")
    }

    fn state_identity_root(&self, options: &FolderAgentRuntimeOptions) -> Result<PathBuf> {
        Ok(backend_identity_root(optional_tree_uri(options)?))
    }

    fn prepare(&mut self, options: &FolderAgentRuntimeOptions) -> Result<()> {
        self.stop_local_change_monitor();
        let tree_uri = optional_tree_uri(options)?.to_string();
        self.observer_guard = Some(AndroidSafObserverGuard::new(&tree_uri)?);
        self.tree_uri = Some(tree_uri);
        self.clear_cached_tree_state();
        Ok(())
    }

    fn scan_local_tree_with_progress(
        &mut self,
        _options: &FolderAgentRuntimeOptions,
        on_progress: &mut dyn FnMut(&LocalTreeScanProgress),
    ) -> Result<LocalTreeState> {
        self.clear_cached_tree_state();
        let poll_tree_uri = self.tree_uri()?.to_string();
        let operation_tree_uri = poll_tree_uri.clone();
        let (result_tx, result_rx) = mpsc::sync_channel::<Result<LocalTreeState>>(1);
        let worker = thread::Builder::new()
            .name("berrykeep-saf-tree-scan".to_string())
            .spawn(move || {
                let _ = result_tx.send(scan_saf_tree(operation_tree_uri.as_str()));
            })
            .context("failed to spawn SAF tree scan worker")?;

        let mut last_reported_at = Instant::now() - SAF_SCAN_PROGRESS_INTERVAL;
        let mut last_reported_entry_count = 0u64;

        loop {
            match result_rx.recv_timeout(SAF_SCAN_PROGRESS_POLL_INTERVAL) {
                Ok(result) => {
                    let _ = worker.join();
                    let tree_state = result?;
                    self.replace_cached_tree_state(tree_state.clone());
                    return Ok(tree_state);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let Ok(Some(progress)) = tree_scan_progress(&poll_tree_uri) else {
                        continue;
                    };

                    let enough_entries = progress.scanned_entry_count
                        >= last_reported_entry_count.saturating_add(SAF_SCAN_PROGRESS_ENTRY_STRIDE);
                    let enough_time = last_reported_at.elapsed() >= SAF_SCAN_PROGRESS_INTERVAL;
                    if !enough_entries && !enough_time && progress.pending_directory_count != 0 {
                        continue;
                    }

                    last_reported_at = Instant::now();
                    last_reported_entry_count = progress.scanned_entry_count;
                    on_progress(&LocalTreeScanProgress {
                        scanned_entry_count: progress.scanned_entry_count,
                        scanned_directory_count: progress.scanned_directory_count,
                        pending_directory_count: progress.pending_directory_count,
                        current_path: progress.current_path.clone(),
                    });
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    let _ = worker.join();
                    return Err(anyhow::anyhow!("SAF tree scan worker disconnected"));
                }
            }
        }
    }

    fn local_entry_state(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<Option<LocalEntryState>> {
        let _ = options;
        if let Some(entry_state) = self.cached_entry_state(relative_path) {
            return Ok(Some(entry_state));
        }

        let entry_state = stat_tree_entry(self.tree_uri()?, relative_path)?;
        if let Some(entry_state_ref) = entry_state.as_ref() {
            self.remember_cached_entry_state(relative_path, entry_state_ref);
        }
        Ok(entry_state)
    }

    fn file_content_fingerprint(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<String> {
        let entry_state = match self.cached_entry_state(relative_path) {
            Some(entry_state) => entry_state,
            None => self
                .local_entry_state(options, relative_path)?
                .ok_or_else(|| anyhow::anyhow!("missing SAF file {relative_path}"))?,
        };
        anyhow::ensure!(
            entry_state.kind == LocalEntryKind::File,
            "refusing to fingerprint non-file SAF path {relative_path}"
        );

        saf_file_content_fingerprint(self.tree_uri()?, relative_path, entry_state.size_bytes)
    }

    fn ensure_local_directory(
        &mut self,
        _options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<()> {
        self.forget_cached_path(relative_path);
        ensure_tree_directory(self.tree_uri()?, relative_path)
    }

    fn upload_local_file(
        &mut self,
        _options: &FolderAgentRuntimeOptions,
        client: &BerryKeepClient,
        scope: &PathScope,
        relative_path: &str,
        size_bytes: u64,
    ) -> Result<String> {
        upload_saf_file(self.tree_uri()?, client, scope, relative_path, size_bytes)
    }

    fn download_remote_file(
        &mut self,
        _options: &FolderAgentRuntimeOptions,
        client: &BerryKeepClient,
        local_relative_path: &str,
        remote_key: &str,
    ) -> Result<()> {
        self.forget_cached_path(local_relative_path);
        download_remote_file_to_saf(self.tree_uri()?, client, local_relative_path, remote_key)
    }

    fn remove_local_path(
        &mut self,
        _options: &FolderAgentRuntimeOptions,
        relative_path: &str,
    ) -> Result<()> {
        self.forget_cached_path(relative_path);
        delete_tree_path(self.tree_uri()?, relative_path).map(|_| ())
    }

    fn start_local_change_monitor(
        &mut self,
        options: &FolderAgentRuntimeOptions,
        on_local_change: FolderAgentWakeCallback,
    ) -> Result<()> {
        self.stop_local_change_monitor();
        if options.run_once {
            self.clear_cached_tree_state();
            return Ok(());
        }

        let tree_uri = self.tree_uri()?.to_string();
        self.local_change_subscription =
            Some(AndroidSafChangeSubscription::new(tree_uri, on_local_change));
        Ok(())
    }

    fn local_watch_hints_available(&self, _options: &FolderAgentRuntimeOptions) -> bool {
        self.local_change_subscription.is_some()
    }
}

fn open_tree_input_stream<'local>(
    env: &mut JNIEnv<'local>,
    class: &JClass<'local>,
    tree_uri: &str,
    relative_path: &str,
) -> Result<JObject<'local>> {
    let j_tree_uri = env
        .new_string(tree_uri)
        .context("failed to allocate tree URI string")?;
    let j_relative_path = env
        .new_string(relative_path)
        .context("failed to allocate relative path string")?;
    env.call_static_method(
        class,
        "openTreeFileInput",
        "(Ljava/lang/String;Ljava/lang/String;)Ljava/io/InputStream;",
        &[
            JValue::Object(j_tree_uri.as_ref()),
            JValue::Object(j_relative_path.as_ref()),
        ],
    )
    .context("RustSafBridge.openTreeFileInput failed")?
    .l()
    .context("RustSafBridge.openTreeFileInput returned invalid value")
}

fn open_tree_output_stream<'local>(
    env: &mut JNIEnv<'local>,
    class: &JClass<'local>,
    tree_uri: &str,
    relative_path: &str,
) -> Result<JObject<'local>> {
    let j_tree_uri = env
        .new_string(tree_uri)
        .context("failed to allocate tree URI string")?;
    let j_relative_path = env
        .new_string(relative_path)
        .context("failed to allocate relative path string")?;
    env.call_static_method(
        class,
        "openTreeFileOutput",
        "(Ljava/lang/String;Ljava/lang/String;)Ljava/io/OutputStream;",
        &[
            JValue::Object(j_tree_uri.as_ref()),
            JValue::Object(j_relative_path.as_ref()),
        ],
    )
    .context("RustSafBridge.openTreeFileOutput failed")?
    .l()
    .context("RustSafBridge.openTreeFileOutput returned invalid value")
}

fn stat_tree_path_json(tree_uri: &str, relative_path: &str) -> Result<Option<String>> {
    with_bridge_env(|env, class| {
        let j_tree_uri = env
            .new_string(tree_uri)
            .context("failed to allocate tree URI string")?;
        let j_relative_path = env
            .new_string(relative_path)
            .context("failed to allocate relative path string")?;
        let value = env
            .call_static_method(
                &class,
                "statTreePath",
                "(Ljava/lang/String;Ljava/lang/String;)Ljava/lang/String;",
                &[
                    JValue::Object(j_tree_uri.as_ref()),
                    JValue::Object(j_relative_path.as_ref()),
                ],
            )
            .context("RustSafBridge.statTreePath failed")?
            .l()
            .context("RustSafBridge.statTreePath returned invalid value")?;
        if value.is_null() {
            return Ok(None);
        }

        let value = JString::from(value);
        let value: String = env
            .get_string(&value)
            .context("failed to decode SAF stat JSON")?
            .into();
        Ok(Some(value))
    })
}

fn stat_tree_entry(tree_uri: &str, relative_path: &str) -> Result<Option<LocalEntryState>> {
    let Some(stat_json) = stat_tree_path_json(tree_uri, relative_path)? else {
        return Ok(None);
    };

    let entry: AndroidSafSnapshotEntry =
        serde_json::from_str(&stat_json).context("failed to decode SAF stat JSON")?;
    let kind = match entry.kind.as_str() {
        "directory" => LocalEntryKind::Directory,
        _ => LocalEntryKind::File,
    };

    Ok(Some(LocalEntryState {
        kind,
        size_bytes: entry.size_bytes,
        modified_unix_ms: entry.modified_unix_ms,
    }))
}

fn ensure_tree_directory(tree_uri: &str, relative_path: &str) -> Result<()> {
    if relative_path.trim().is_empty() {
        return Ok(());
    }

    with_bridge_env(|env, class| {
        let j_tree_uri = env
            .new_string(tree_uri)
            .context("failed to allocate tree URI string")?;
        let j_relative_path = env
            .new_string(relative_path)
            .context("failed to allocate relative path string")?;
        env.call_static_method(
            &class,
            "ensureTreeDirectory",
            "(Ljava/lang/String;Ljava/lang/String;)V",
            &[
                JValue::Object(j_tree_uri.as_ref()),
                JValue::Object(j_relative_path.as_ref()),
            ],
        )
        .context("RustSafBridge.ensureTreeDirectory failed")?;
        Ok(())
    })
}

fn delete_tree_path(tree_uri: &str, relative_path: &str) -> Result<bool> {
    with_bridge_env(|env, class| {
        let j_tree_uri = env
            .new_string(tree_uri)
            .context("failed to allocate tree URI string")?;
        let j_relative_path = env
            .new_string(relative_path)
            .context("failed to allocate relative path string")?;
        env.call_static_method(
            &class,
            "deleteTreePath",
            "(Ljava/lang/String;Ljava/lang/String;)Z",
            &[
                JValue::Object(j_tree_uri.as_ref()),
                JValue::Object(j_relative_path.as_ref()),
            ],
        )
        .context("RustSafBridge.deleteTreePath failed")?
        .z()
        .context("RustSafBridge.deleteTreePath returned invalid value")
    })
}

struct JavaInputStreamReader<'env, 'local> {
    env: &'env mut JNIEnv<'local>,
    input_stream: JObject<'local>,
    java_buffer: jni::objects::JByteArray<'local>,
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
            .map_err(|err| java_io_error(self.env, err))?;

        if read < 0 {
            return Ok(0);
        }

        let read = read as usize;
        let byte_slice = unsafe {
            std::slice::from_raw_parts_mut(out.as_mut_ptr() as *mut jni::sys::jbyte, read)
        };
        self.env
            .get_byte_array_region(&self.java_buffer, 0, byte_slice)
            .map_err(|err| java_io_error(self.env, err))?;
        Ok(read)
    }
}

impl Drop for JavaInputStreamReader<'_, '_> {
    fn drop(&mut self) {
        let input_stream = &self.input_stream;
        let _ = with_java_cleanup(self.env, |env| {
            env.call_method(input_stream, "close", "()V", &[])?;
            Ok(())
        });
    }
}

struct JavaOutputStreamWriter<'env, 'local> {
    env: &'env mut JNIEnv<'local>,
    output_stream: JObject<'local>,
    java_buffer: jni::objects::JByteArray<'local>,
    finalized: bool,
}

impl<'env, 'local> JavaOutputStreamWriter<'env, 'local> {
    const BUFFER_SIZE: usize = 64 * 1024;

    fn new(env: &'env mut JNIEnv<'local>, output_stream: JObject<'local>) -> Result<Self> {
        let java_buffer = match env.new_byte_array(Self::BUFFER_SIZE as i32) {
            Ok(buffer) => buffer,
            Err(error) => {
                let _ = with_java_cleanup(env, |env| {
                    env.call_method(&output_stream, "abort", "()V", &[])?;
                    Ok(())
                });
                return Err(error.into());
            }
        };
        Ok(Self {
            env,
            output_stream,
            java_buffer,
            finalized: false,
        })
    }

    fn finish(&mut self) -> std::io::Result<()> {
        self.flush()?;
        // Kotlin close performs the commit and its own rollback on failure. Mark this writer as
        // finalized first so Drop never turns a reported commit error into a second JNI call.
        self.finalized = true;
        let result = self
            .env
            .call_method(&self.output_stream, "close", "()V", &[]);
        match result {
            Ok(_) => Ok(()),
            Err(error) => Err(java_io_error(self.env, error)),
        }
    }

    fn abort(&mut self) -> std::io::Result<()> {
        if self.finalized {
            return Ok(());
        }
        self.finalized = true;
        let output_stream = &self.output_stream;
        with_java_cleanup(self.env, |env| {
            env.call_method(output_stream, "abort", "()V", &[])?;
            Ok(())
        })
        .map_err(|error| std::io::Error::other(format!("{error:#}")))
    }
}

impl Write for JavaOutputStreamWriter<'_, '_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut written = 0usize;

        while written < buf.len() {
            let chunk_len = (buf.len() - written).min(Self::BUFFER_SIZE);
            let chunk = &buf[written..written + chunk_len];
            let byte_slice = unsafe {
                std::slice::from_raw_parts(chunk.as_ptr() as *const jni::sys::jbyte, chunk.len())
            };
            if let Err(error) = self
                .env
                .set_byte_array_region(&self.java_buffer, 0, byte_slice)
            {
                return Err(java_io_error(self.env, error));
            }
            let result = self.env.call_method(
                &self.output_stream,
                "write",
                "([BII)V",
                &[
                    JValue::Object(self.java_buffer.as_ref()),
                    JValue::Int(0),
                    JValue::Int(chunk_len as i32),
                ],
            );
            if let Err(error) = result {
                return Err(java_io_error(self.env, error));
            }
            written += chunk_len;
        }

        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let result = self
            .env
            .call_method(&self.output_stream, "flush", "()V", &[]);
        match result {
            Ok(_) => Ok(()),
            Err(error) => Err(java_io_error(self.env, error)),
        }
    }
}

impl Drop for JavaOutputStreamWriter<'_, '_> {
    fn drop(&mut self) {
        let _ = self.abort();
    }
}

fn upload_saf_file(
    tree_uri: &str,
    client: &BerryKeepClient,
    scope: &PathScope,
    relative_path: &str,
    size_bytes: u64,
) -> Result<String> {
    let remote_key = scope.local_to_remote(relative_path).ok_or_else(|| {
        anyhow::anyhow!("refusing to upload local root without concrete scoped path")
    })?;

    with_bridge_env(|env, class| {
        let input_stream = open_tree_input_stream(env, &class, tree_uri, relative_path)?;
        let mut reader = JavaInputStreamReader::new(env, input_stream)?;
        let mut fingerprinting_reader = FingerprintingReader::new(&mut reader, size_bytes);
        client
            .put_large_aware_reader(remote_key.clone(), &mut fingerprinting_reader, size_bytes)
            .with_context(|| {
                format!("failed to upload local file {relative_path} to {remote_key}")
            })?;
        fingerprinting_reader.finish()
    })
}

fn saf_file_content_fingerprint(
    tree_uri: &str,
    relative_path: &str,
    size_bytes: u64,
) -> Result<String> {
    with_bridge_env(|env, class| {
        let input_stream = open_tree_input_stream(env, &class, tree_uri, relative_path)?;
        fingerprint_java_input_stream(env, input_stream, size_bytes)
            .with_context(|| format!("failed to fingerprint SAF file {relative_path}"))
    })
}

fn fingerprint_java_input_stream<'local>(
    env: &mut JNIEnv<'local>,
    input_stream: JObject<'local>,
    size_bytes: u64,
) -> Result<String> {
    let mut reader = JavaInputStreamReader::new(env, input_stream)?;
    let mut fingerprinting_reader = FingerprintingReader::new(&mut reader, size_bytes);
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = fingerprinting_reader
            .read(&mut buffer)
            .context("failed to read SAF input stream for fingerprinting")?;
        if read == 0 {
            break;
        }
    }
    fingerprinting_reader.finish()
}

#[cfg(debug_assertions)]
pub(super) fn test_output_stream(stream: GlobalRef, operation: String) -> Result<()> {
    with_bridge_env(|env, _class| {
        let output_stream = env.new_local_ref(stream.as_obj())?;
        let mut writer = JavaOutputStreamWriter::new(env, output_stream)?;
        match operation.as_str() {
            "write" => writer.write_all(b"x"),
            "flush" => writer.flush(),
            "finish" => writer.finish(),
            "abort" => writer.abort(),
            _ => anyhow::bail!("unknown output stream test operation: {operation}"),
        }
        .context("SAF output stream operation failed")
    })
}

#[cfg(debug_assertions)]
pub(super) fn test_read_input_stream(stream: GlobalRef) -> Result<()> {
    with_bridge_env(|env, _class| {
        let input_stream = env.new_local_ref(stream.as_obj())?;
        let mut reader = JavaInputStreamReader::new(env, input_stream)?;
        let result = reader.read(&mut [0_u8; 1]);
        anyhow::ensure!(
            !reader.env.exception_check()?,
            "SAF read left a pending Java exception before reader cleanup"
        );
        // A caller may need JNI again while unwinding a failed upload.
        reader.env.new_string("JNI remains usable after read")?;
        result.context("SAF input stream read failed")?;
        Ok(())
    })
}

#[cfg(debug_assertions)]
pub(super) fn test_fingerprint_input_stream(stream: GlobalRef, size_bytes: u64) -> Result<String> {
    with_bridge_env(|env, _class| {
        let input_stream = env.new_local_ref(stream.as_obj())?;
        fingerprint_java_input_stream(env, input_stream, size_bytes)
    })
}

fn download_remote_file_to_saf(
    tree_uri: &str,
    client: &BerryKeepClient,
    local_relative_path: &str,
    remote_key: &str,
) -> Result<()> {
    let staging_root = crate::android_download_stage_root("saf-sync-downloads", tree_uri)?;
    with_bridge_env(|env, class| {
        let output_stream = open_tree_output_stream(env, &class, tree_uri, local_relative_path)?;
        let mut writer = JavaOutputStreamWriter::new(env, output_stream)?;
        client
            .download_to_writer_resumable_staged(remote_key, None, None, &mut writer, &staging_root)
            .with_context(|| format!("failed to download remote file {remote_key}"))?;
        writer.finish().with_context(|| {
            format!("failed to close and commit downloaded SAF file {local_relative_path}")
        })?;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn file_entry(size_bytes: u64) -> LocalEntryState {
        LocalEntryState {
            kind: LocalEntryKind::File,
            size_bytes,
            modified_unix_ms: 42,
        }
    }

    #[test]
    fn forget_cached_path_removes_target_and_descendants_only() {
        let mut state = LocalTreeState::new();
        state.insert("albums".to_string(), file_entry(1));
        state.insert("albums/cover.jpg".to_string(), file_entry(2));
        state.insert("albums/live/set.txt".to_string(), file_entry(3));
        state.insert("docs/readme.txt".to_string(), file_entry(4));

        let mut backend = AndroidSafBackend::default();
        backend.cached_tree_state = Some(state);

        backend.forget_cached_path("albums");

        assert_eq!(backend.cached_entry_state("albums"), None);
        assert_eq!(backend.cached_entry_state("albums/cover.jpg"), None);
        assert_eq!(backend.cached_entry_state("albums/live/set.txt"), None);
        assert_eq!(
            backend.cached_entry_state("docs/readme.txt"),
            Some(file_entry(4))
        );
    }

    #[test]
    fn remember_cached_entry_state_updates_existing_snapshot_cache() {
        let mut backend = AndroidSafBackend::default();
        backend.cached_tree_state = Some(LocalTreeState::new());
        let entry = file_entry(9);

        backend.remember_cached_entry_state("notes/todo.txt", &entry);

        assert_eq!(backend.cached_entry_state("notes/todo.txt"), Some(entry));
    }

    #[test]
    fn saf_change_subscriptions_fan_out_and_unregister() {
        let tree_uri = "content://berrykeep.test/tree/callbacks".to_string();
        let first_count = Arc::new(AtomicUsize::new(0));
        let second_count = Arc::new(AtomicUsize::new(0));
        let first_subscription = AndroidSafChangeSubscription::new(tree_uri.clone(), {
            let first_count = Arc::clone(&first_count);
            Arc::new(move || {
                first_count.fetch_add(1, Ordering::Relaxed);
            })
        });
        let second_subscription = AndroidSafChangeSubscription::new(tree_uri.clone(), {
            let second_count = Arc::clone(&second_count);
            Arc::new(move || {
                second_count.fetch_add(1, Ordering::Relaxed);
            })
        });

        notify_android_saf_tree_changed(&tree_uri);
        assert_eq!(first_count.load(Ordering::Relaxed), 1);
        assert_eq!(second_count.load(Ordering::Relaxed), 1);

        drop(first_subscription);
        notify_android_saf_tree_changed(&tree_uri);
        assert_eq!(first_count.load(Ordering::Relaxed), 1);
        assert_eq!(second_count.load(Ordering::Relaxed), 2);

        drop(second_subscription);
        assert!(
            !android_saf_change_callbacks()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .contains_key(&tree_uri)
        );
    }
}
