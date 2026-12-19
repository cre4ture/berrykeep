#![cfg(windows)]

pub mod adapter;
pub mod auth;
pub mod cfapi;
pub(crate) mod cfapi_safe_wrap;
pub mod cli;
pub(crate) mod close_upload;
pub mod connection_config;
pub(crate) mod content_fingerprint;
pub mod helpers;
pub mod hydration_control;
pub mod live;
pub(crate) mod local_state;
pub mod monitor;
pub mod placeholder_metadata;
pub mod register;
pub mod runtime;
pub(crate) mod shell_registration;
pub mod snapshot_cache;
pub mod sync_root_identity;
pub(crate) mod windows_status;

#[cfg(test)]
static SYNC_ROOT_REGISTRATION_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
pub(crate) fn lock_sync_root_registration_tests() -> std::sync::MutexGuard<'static, ()> {
    SYNC_ROOT_REGISTRATION_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Keeps the exact Explorer ID even when a test renames or removes its directory.
#[cfg(test)]
pub(crate) struct TestSyncRootGuard {
    pub root_path: std::path::PathBuf,
    id: wincs::SyncRootId,
    _registration_lock: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl TestSyncRootGuard {
    pub fn new(registration: &runtime::SyncRootRegistration) -> Self {
        let lock = lock_sync_root_registration_tests();
        let id = runtime::build_shell_sync_root_id(registration)
            .expect("test sync root ID should build");
        Self {
            root_path: registration.root_path.clone(),
            id,
            _registration_lock: lock,
        }
    }
}

#[cfg(test)]
impl Drop for TestSyncRootGuard {
    fn drop(&mut self) {
        let failures = cleanup_test_sync_root(&self.root_path, || {
            runtime::unregister_shell_sync_root(&self.id)
        });
        if !failures.is_empty() {
            let message = failures.join("; ");
            if std::thread::panicking() {
                eprintln!("test sync root cleanup failed: {message}");
            } else {
                panic!("test sync root cleanup failed: {message}");
            }
        }
    }
}

#[cfg(test)]
fn cleanup_test_sync_root(
    root_path: &std::path::Path,
    unregister: impl FnOnce() -> anyhow::Result<()>,
) -> Vec<String> {
    let mut failures = Vec::new();
    if let Err(error) = unregister() {
        failures.push(format!(
            "failed to unregister test sync root {}: {error:#}",
            root_path.display()
        ));
    }
    if let Err(error) = std::fs::remove_dir_all(root_path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        failures.push(format!(
            "failed to remove test sync root {}: {error}",
            root_path.display()
        ));
    }
    failures
}

#[cfg(test)]
mod test_sync_root_cleanup_tests {
    use super::cleanup_test_sync_root;

    #[test]
    fn failed_unregister_does_not_skip_directory_removal() {
        let path =
            std::env::temp_dir().join(format!("berrykeep-cleanup-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        let failures =
            cleanup_test_sync_root(&path, || Err(anyhow::anyhow!("injected unregister")));
        let removed = !path.exists();
        if !removed {
            std::fs::remove_dir(&path).unwrap();
        }
        assert!(removed);
        assert_eq!(failures.len(), 1);
        assert!(failures[0].contains("injected unregister"));
    }

    #[test]
    fn cleanup_reports_both_failures() {
        let path =
            std::env::temp_dir().join(format!("berrykeep-cleanup-test-{}", uuid::Uuid::new_v4()));
        std::fs::write(&path, b"not a directory").unwrap();
        let failures =
            cleanup_test_sync_root(&path, || Err(anyhow::anyhow!("injected unregister")));
        std::fs::remove_file(&path).unwrap();
        assert_eq!(failures.len(), 2);
        assert!(failures[0].contains("injected unregister"));
        assert!(failures[1].contains("failed to remove test sync root"));
    }
}
