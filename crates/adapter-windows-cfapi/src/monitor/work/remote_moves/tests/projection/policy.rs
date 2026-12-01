use super::*;

#[test]
fn durable_projection_empty_source_and_target_remain_metadata_only() {
    let (root, work) = fixture_sizes(0, 0);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1,
        "{:?}",
        work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
    );
    let proof = PhysicalSourceProof::capture(&work.root, "target/B")
        .unwrap()
        .unwrap();
    assert_eq!(proof.logical_size, 0);
    assert_eq!(proof.on_disk_data_size, 0);
    assert!(proof.in_sync);
    assert!(!root.root_path.join("source/A").exists());
}

#[test]
fn durable_projection_preexisting_destination_and_nonempty_owned_stage_preserve_bytes() {
    for owned_stage in [false, true] {
        let (root, work) = fixture();
        let path = if owned_stage {
            stop_at(&work, 3).0
        } else {
            "target/B".into()
        };
        std::fs::write(root.root_path.join(&path), b"user content").unwrap();
        let work = reopen(work);
        work.drain_remote_namespace().unwrap();
        assert_eq!(
            work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().conflicts,
            1
        );
        assert_eq!(
            std::fs::read(root.root_path.join(path)).unwrap(),
            b"user content"
        );
        assert!(root.root_path.join("source/A").exists());
    }
}

#[test]
fn durable_projection_parent_sharing_failure_retries_creation_without_another_snapshot() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::*;
    let (root, work) = fixture();
    let blocker = std::fs::OpenOptions::new()
        .access_mode(FILE_LIST_DIRECTORY)
        .share_mode(0)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(root.root_path.join("target"))
        .unwrap();
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().pending,
        1
    );
    drop(blocker);
    assert_eq!(
        std::fs::read_dir(root.root_path.join("target"))
            .unwrap()
            .count(),
        0
    );
    super::super::make_retry_due(&work);
    work.drain_remote_namespace().unwrap();
    assert_eq!(
        work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap().completed,
        1,
        "{:?}",
        work.store.conflict_details(REMOTE_NAMESPACE_SCOPE).unwrap()
    );
}

#[test]
fn durable_projection_redirected_target_ancestry_never_receives_effects() {
    let (root, work) = fixture();
    std::fs::create_dir(root.root_path.join("outside")).unwrap();
    std::fs::write(root.root_path.join("outside/sentinel"), b"user").unwrap();
    std::fs::rename(
        root.root_path.join("target"),
        root.root_path.join("saved-target"),
    )
    .unwrap();
    let link = std::process::Command::new("cmd.exe")
        .args(["/c", "mklink", "/J"])
        .arg(root.root_path.join("target"))
        .arg(root.root_path.join("outside"))
        .output()
        .unwrap();
    assert!(
        link.status.success(),
        "{}",
        String::from_utf8_lossy(&link.stderr)
    );
    work.drain_remote_namespace().unwrap();
    let status = work.store.status(REMOTE_NAMESPACE_SCOPE).unwrap();
    std::fs::remove_dir(root.root_path.join("target")).unwrap();
    std::fs::rename(
        root.root_path.join("saved-target"),
        root.root_path.join("target"),
    )
    .unwrap();
    assert_eq!(status.conflicts, 1);
    assert_eq!(
        std::fs::read_dir(root.root_path.join("outside"))
            .unwrap()
            .count(),
        1
    );
    assert_eq!(
        std::fs::read(root.root_path.join("outside/sentinel")).unwrap(),
        b"user"
    );
    assert!(root.root_path.join("source/A").exists());
}
