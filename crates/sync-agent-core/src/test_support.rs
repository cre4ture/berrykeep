use std::fs;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Owns a reserved test directory until all later-declared test resources are dropped.
#[derive(Debug)]
pub(crate) struct TestRoot(PathBuf);

impl Deref for TestRoot {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            // Never abort by panicking a second time during unwinding.
            let message = format!(
                "failed to remove test directory {}: {error}",
                self.0.display()
            );
            if std::thread::panicking() {
                eprintln!("{message}");
            } else {
                panic!("{message}");
            }
        }
    }
}

/// Reserve a distinct directory even when clocks repeat or an earlier run left files.
pub(crate) fn test_root() -> TestRoot {
    static NEXT_ID: AtomicU64 = AtomicU64::new(0);
    loop {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "berrykeep-sync-agent-test-{}-{id}",
            std::process::id()
        ));
        match fs::create_dir(&root) {
            Ok(()) => return TestRoot(root),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => panic!(
                "failed to reserve test directory {}: {error}",
                root.display()
            ),
        }
    }
}

#[test]
fn test_roots_are_reserved_and_independent() {
    let first = test_root();
    let second = test_root();
    assert_ne!(first.0, second.0);
    assert!(first.is_dir());
    assert!(second.is_dir());
    let first_path = first.to_path_buf();
    drop(first);
    assert!(!first_path.exists());
    assert!(second.is_dir());
}

#[test]
fn test_root_removes_nested_files_on_drop() {
    let path;
    {
        let root = test_root();
        path = root.to_path_buf();
        fs::create_dir(root.join("nested")).unwrap();
        fs::write(root.join("nested/file"), b"temporary test state").unwrap();
    }
    assert!(!path.exists(), "test directory survived scope exit");
}

#[test]
fn test_root_removes_files_during_unwind() {
    let root = test_root();
    let path = root.to_path_buf();
    let result = std::panic::catch_unwind(move || {
        let root = root;
        fs::write(root.join("state"), b"temporary test state").unwrap();
        panic!("intentional test panic");
    });
    assert!(result.is_err());
    assert!(!path.exists(), "test directory survived panic");
}
