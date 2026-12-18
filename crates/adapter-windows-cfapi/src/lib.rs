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
        if let Err(error) = runtime::unregister_shell_sync_root(&self.id) {
            eprintln!(
                "failed to unregister test sync root {}: {error:#}",
                self.root_path.display()
            );
            if !std::thread::panicking() {
                panic!("test sync root cleanup failed: {error:#}");
            }
            return;
        }
        if let Err(error) = std::fs::remove_dir_all(&self.root_path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            let message = format!(
                "failed to remove test sync root {}: {error}",
                self.root_path.display()
            );
            if std::thread::panicking() {
                eprintln!("{message}");
            } else {
                panic!("{message}");
            }
        }
    }
}
