use super::*;
use crate::placeholder_metadata::tests::{
    create_clean_provider_placeholder, registered_test_sync_root,
};
pub(crate) mod anchor_probe;
pub(crate) mod parent_transitions;

struct RestoreDirectory {
    link: std::path::PathBuf,
    moved: std::path::PathBuf,
}
impl Drop for RestoreDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir(&self.link);
        let _ = std::fs::rename(&self.moved, &self.link);
    }
}

struct RemoveJunction(std::path::PathBuf);
impl Drop for RemoveJunction {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir(&self.0);
    }
}

fn proof(root: &Path, path: &str) -> PhysicalSourceProof {
    PhysicalSourceProof::capture(root, path).unwrap().unwrap()
}

#[test]
fn exclusive_cold_delete_closes_source_before_reporting_absence() {
    use std::os::windows::fs::OpenOptionsExt;
    let (root, provider) = registered_test_sync_root("namespace-delete-cold");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    let source = proof(&root.root_path, "cold");
    let reader = std::fs::OpenOptions::new()
        .access_mode(FILE_READ_DATA)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(root.root_path.join("cold"))
        .unwrap();
    assert!(matches!(
        NamespacePathGuard::open_for_delete(&root.root_path, &source),
        Err(NamespacePathError::Retry(_))
    ));
    drop(reader);
    let guard = NamespacePathGuard::open_for_delete(&root.root_path, &source).unwrap();
    assert_eq!(guard.source_proof().on_disk_data_size, 0);
    assert!(std::fs::File::open(root.root_path.join("cold")).is_err());
    guard
        .delete_file_observing(|| assert!(!root.root_path.join("cold").exists()))
        .unwrap();
    assert!(!root.root_path.join("cold").exists());
}

#[test]
fn exclusive_directory_listing_and_final_disposition_preserve_children() {
    let (root, provider) = registered_test_sync_root("namespace-empty-directory-capability");
    crate::runtime::apply_action_plan(
        &root.root_path,
        &crate::adapter::CfapiActionPlan {
            actions: vec![crate::adapter::CfapiAction::EnsureDirectory {
                path: "directory".into(),
                object_id: Some("directory-id".into()),
                remote_version: Some("r1".into()),
            }],
        },
        provider,
        true,
    )
    .unwrap();
    let source = proof(&root.root_path, "directory");
    // A file-delete/read-only capability cannot be used to remove a directory.
    assert!(matches!(
        NamespacePathGuard::open_for_delete(&root.root_path, &source)
            .unwrap()
            .delete_file(),
        Err(NamespacePathError::Conflict(_))
    ));
    create_clean_provider_placeholder(&root.root_path, provider, "directory/cold", "r1", "hash", 1);
    let child = proof(&root.root_path, "directory/cold");
    let guard =
        NamespacePathGuard::open_for_empty_directory_delete(&root.root_path, &source).unwrap();
    assert!(!directory_is_empty(&guard._source_handle).unwrap());
    assert!(matches!(
        guard.delete_empty_directory(),
        Err(NamespacePathError::Conflict(_))
    ));
    assert_eq!(
        proof(&root.root_path, "directory/cold").on_disk_data_size,
        0
    );
    assert_eq!(
        proof(&root.root_path, "directory/cold").physical_identity,
        child.physical_identity
    );
    std::fs::remove_file(root.root_path.join("directory/cold")).unwrap();
    std::fs::write(root.root_path.join("directory/.hidden"), b"retain").unwrap();
    assert!(matches!(
        NamespacePathGuard::open_for_empty_directory_delete(&root.root_path, &source)
            .unwrap()
            .delete_empty_directory(),
        Err(NamespacePathError::Conflict(_))
    ));
    assert_eq!(
        std::fs::read(root.root_path.join("directory/.hidden")).unwrap(),
        b"retain"
    );
    std::fs::remove_file(root.root_path.join("directory/.hidden")).unwrap();
    let guard =
        NamespacePathGuard::open_for_empty_directory_delete(&root.root_path, &source).unwrap();
    assert!(directory_is_empty(&guard._source_handle).unwrap());
    let late_child = std::fs::write(root.root_path.join("directory/late"), b"late");
    // Reproduce insertion AFTER the last successful empty enumeration. Some
    // Windows paths permit insertion without opening a conflicting parent
    // handle, so native nonrecursive disposition must be the final guard.
    let disposition = guard.unlink_retaining_parents();
    if late_child.is_ok() {
        assert!(matches!(disposition, Err(NamespacePathError::Conflict(_))));
        assert_eq!(
            std::fs::read(root.root_path.join("directory/late")).unwrap(),
            b"late"
        );
    } else {
        assert!(disposition.is_ok());
        assert!(!root.root_path.join("directory").exists());
    }
}

#[test]
fn physical_id_recovery_finds_moved_sources_without_reading_content() {
    let (root, provider) = registered_test_sync_root("namespace-recover-file-id");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    let source = proof(&root.root_path, "cold");
    std::fs::rename(root.root_path.join("cold"), root.root_path.join("moved")).unwrap();
    assert!(
        NamespacePathGuard::physical_identity_exists(&root.root_path, source.physical_identity)
            .unwrap()
    );
    assert_eq!(proof(&root.root_path, "moved").on_disk_data_size, 0);
    std::fs::remove_file(root.root_path.join("moved")).unwrap();
    assert!(
        NamespacePathGuard::physical_identity_exists(&root.root_path, source.physical_identity)
            .is_err(),
        "deleted NTFS IDs return ambiguous STATUS_INVALID_PARAMETER, never positive absence proof"
    );
}

#[test]
fn exclusive_delete_checks_actual_ancestor_spelling_but_accepts_configured_root_alias() {
    let (root, provider) = registered_test_sync_root("namespace-delete-ancestor-case");
    create_clean_provider_placeholder(&root.root_path, provider, "Parent/cold", "r1", "hash", 1);
    let source = proof(&root.root_path, "Parent/cold");
    let alias = PathBuf::from(root.root_path.to_string_lossy().to_uppercase());
    drop(NamespacePathGuard::open_for_delete(&alias, &source).unwrap());
    std::fs::rename(root.root_path.join("Parent"), root.root_path.join("parent")).unwrap();
    assert!(matches!(
        NamespacePathGuard::open_for_delete(&root.root_path, &source),
        Err(NamespacePathError::Conflict(_))
    ));
    assert!(root.root_path.join("parent/cold").exists());
}

#[test]
fn cold_source_and_bound_directory_ancestors_are_held_without_hydration() {
    let (root, provider) = registered_test_sync_root("namespace-held-cold");
    crate::runtime::apply_action_plan(
        &root.root_path,
        &crate::adapter::CfapiActionPlan {
            actions: vec![crate::adapter::CfapiAction::EnsureDirectory {
                path: "nested".into(),
                object_id: Some("parent-id".into()),
                remote_version: Some("r1".into()),
            }],
        },
        provider,
        true,
    )
    .unwrap();
    create_clean_provider_placeholder(&root.root_path, provider, "nested/cold", "r1", "hash", 1);
    let bound_parent = proof(&root.root_path, "nested");
    assert!(bound_parent.is_dir);
    assert_eq!(bound_parent.provider_instance_id, Some(provider));
    let original = proof(&root.root_path, "nested/cold");
    let guard = NamespacePathGuard::open(&root.root_path, &original, Some("nested/COLD")).unwrap();
    assert_eq!(guard.source_proof().on_disk_data_size, 0);
    assert!(guard.target_aliases_source());
    assert!(
        std::fs::OpenOptions::new()
            .write(true)
            .open(root.root_path.join("nested/cold"))
            .is_err()
    );
    assert!(std::fs::remove_file(root.root_path.join("nested/cold")).is_err());
    assert!(
        std::fs::rename(
            root.root_path.join("nested/cold"),
            root.root_path.join("nested/other")
        )
        .is_err()
    );
    assert!(
        std::fs::rename(root.root_path.join("nested"), root.root_path.join("moved")).is_err(),
        "held ancestry must prevent replacement"
    );
    drop(guard);
    assert_eq!(proof(&root.root_path, "nested/cold").on_disk_data_size, 0);
    std::fs::rename(root.root_path.join("nested"), root.root_path.join("moved")).unwrap();
}

#[test]
fn source_replacement_and_unrelated_destination_are_preserved() {
    let (root, provider) = registered_test_sync_root("namespace-held-collisions");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    let original = proof(&root.root_path, "cold");
    std::fs::write(root.root_path.join("target"), b"user target").unwrap();
    assert!(matches!(
        NamespacePathGuard::open(&root.root_path, &original, Some("target")),
        Err(NamespacePathError::Conflict(_))
    ));
    std::fs::rename(root.root_path.join("cold"), root.root_path.join("retired")).unwrap();
    std::fs::write(root.root_path.join("cold"), b"replacement").unwrap();
    assert!(matches!(
        NamespacePathGuard::open(&root.root_path, &original, None),
        Err(NamespacePathError::Conflict(_))
    ));
    assert_eq!(
        std::fs::read(root.root_path.join("cold")).unwrap(),
        b"replacement"
    );
    assert_eq!(
        std::fs::read(root.root_path.join("target")).unwrap(),
        b"user target"
    );
    assert_eq!(proof(&root.root_path, "retired").on_disk_data_size, 0);
}

#[test]
fn delete_denying_handle_defers_acquisition_then_retry_succeeds() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        DELETE, FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES, FILE_SHARE_READ,
        FILE_SHARE_WRITE,
    };
    let (root, provider) = registered_test_sync_root("namespace-held-sharing");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    let original = proof(&root.root_path, "cold");
    let blocker = std::fs::OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES | DELETE)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(root.root_path.join("cold"))
        .unwrap();
    assert!(matches!(
        NamespacePathGuard::open(&root.root_path, &original, None),
        Err(NamespacePathError::Retry(_))
    ));
    drop(blocker);
    let guard = NamespacePathGuard::open(&root.root_path, &original, None).unwrap();
    assert_eq!(guard.source_proof().on_disk_data_size, 0);
}

#[test]
fn empty_target_parent_cannot_be_replaced_while_held() {
    let (root, provider) = registered_test_sync_root("namespace-held-empty-target");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    let original = proof(&root.root_path, "cold");
    std::fs::create_dir(root.root_path.join("target")).unwrap();
    let guard = NamespacePathGuard::open(&root.root_path, &original, Some("target/new")).unwrap();
    let replaced = std::fs::rename(
        root.root_path.join("target"),
        root.root_path.join("renamed"),
    );
    if replaced.is_ok() {
        std::fs::rename(
            root.root_path.join("renamed"),
            root.root_path.join("target"),
        )
        .unwrap();
    }
    assert!(
        replaced.is_err(),
        "target ancestor must be pinned even without an open descendant"
    );
    drop(guard);
    std::fs::rename(
        root.root_path.join("target"),
        root.root_path.join("renamed"),
    )
    .unwrap();
}

#[test]
fn ordinary_file_ancestor_is_a_conflict_rather_than_a_transient_retry() {
    let (root, provider) = registered_test_sync_root("namespace-held-file-ancestor");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    std::fs::write(root.root_path.join("parent"), b"user file").unwrap();
    let result = NamespacePathGuard::open(
        &root.root_path,
        &proof(&root.root_path, "cold"),
        Some("parent/new"),
    );
    assert!(
        matches!(result, Err(NamespacePathError::Conflict(_))),
        "{result:?}"
    );
    assert_eq!(
        std::fs::read(root.root_path.join("parent")).unwrap(),
        b"user file"
    );
}

fn reparse_ioctl(
    file: &File,
    code: u32,
    input: &[u8],
    output: &mut [u8],
) -> std::io::Result<usize> {
    let mut returned = 0;
    let result = unsafe {
        windows_sys::Win32::System::IO::DeviceIoControl(
            file.as_raw_handle().cast(),
            code,
            if input.is_empty() {
                std::ptr::null()
            } else {
                input.as_ptr().cast()
            },
            input.len() as u32,
            if output.is_empty() {
                std::ptr::null_mut()
            } else {
                output.as_mut_ptr().cast()
            },
            output.len() as u32,
            &mut returned,
            std::ptr::null_mut(),
        )
    };
    if result == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(returned as usize)
}

struct OutsideProbe(std::path::PathBuf);
impl Drop for OutsideProbe {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.0.join("only-outside"));
        let _ = std::fs::remove_dir(&self.0);
    }
}

#[test]
fn ancestor_reparse_mutation_is_denied_until_read_only_guard_drops() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::System::Ioctl::{
        FSCTL_DELETE_REPARSE_POINT, FSCTL_GET_REPARSE_POINT, FSCTL_SET_REPARSE_POINT,
    };
    let (root, provider) = registered_test_sync_root("namespace-held-tag-change");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    let outside = OutsideProbe(
        root.root_path
            .with_file_name(format!("namespace-outside-probe-{}", uuid::Uuid::new_v4())),
    );
    std::fs::create_dir(&outside.0).unwrap();
    std::fs::write(outside.0.join("only-outside"), b"user data").unwrap();
    let prototype = root.root_path.join("prototype-junction");
    let output = std::process::Command::new("cmd.exe")
        .args(["/c", "mklink", "/J"])
        .arg(&prototype)
        .arg(&outside.0)
        .output()
        .unwrap();
    assert!(output.status.success());
    let remove_prototype = RemoveJunction(prototype.clone());
    let prototype_handle = super::super::open_read_attributes_file(&prototype).unwrap();
    let mut reparse = vec![0u8; 16 * 1024];
    let len = reparse_ioctl(
        &prototype_handle,
        FSCTL_GET_REPARSE_POINT,
        &[],
        &mut reparse,
    )
    .unwrap();
    reparse.truncate(len);
    drop(prototype_handle);
    drop(remove_prototype);
    std::fs::create_dir(root.root_path.join("target")).unwrap();
    let guard = NamespacePathGuard::open(
        &root.root_path,
        &proof(&root.root_path, "cold"),
        Some("target/new"),
    )
    .unwrap();
    let open_writer = || {
        std::fs::OpenOptions::new()
            .access_mode(FILE_WRITE_DATA | FILE_READ_ATTRIBUTES)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(root.root_path.join("target"))
    };
    let during = open_writer();
    assert!(
        during.is_err(),
        "read-only guard must deny writable ancestor opens"
    );
    let mut delete_header = [0u8; 8];
    delete_header[..4].copy_from_slice(&reparse[..4]);
    let metadata_only =
        super::super::open_read_attributes_file(&root.root_path.join("target")).unwrap();
    let metadata_bypass = reparse_ioctl(&metadata_only, FSCTL_SET_REPARSE_POINT, &reparse, &mut []);
    if metadata_bypass.is_ok() {
        drop(metadata_only);
        drop(guard);
        let cleanup = open_writer().unwrap();
        reparse_ioctl(
            &cleanup,
            FSCTL_DELETE_REPARSE_POINT,
            &delete_header,
            &mut [],
        )
        .unwrap();
        panic!("metadata-only handle must not bypass reparse-write exclusion");
    }
    drop(metadata_only);
    guard.revalidate_ancestry().unwrap();
    drop(guard);
    let writer = open_writer().unwrap();
    reparse_ioctl(&writer, FSCTL_SET_REPARSE_POINT, &reparse, &mut []).unwrap();
    drop(writer);
    let redirected = NamespacePathGuard::open(
        &root.root_path,
        &proof(&root.root_path, "cold"),
        Some("target/new"),
    );
    let cleanup = open_writer().unwrap();
    reparse_ioctl(
        &cleanup,
        FSCTL_DELETE_REPARSE_POINT,
        &delete_header,
        &mut [],
    )
    .unwrap();
    drop(cleanup);
    assert!(matches!(redirected, Err(NamespacePathError::Conflict(_))));
    assert_eq!(
        std::fs::read(outside.0.join("only-outside")).unwrap(),
        b"user data"
    );
    assert_eq!(proof(&root.root_path, "cold").on_disk_data_size, 0);
}

#[test]
fn cloud_tag_policy_accepts_all_cloud_variants_but_no_redirecting_or_unknown_tags() {
    for variant in 0..16 {
        assert!(cloud_tag(IO_REPARSE_TAG_CLOUD | (variant << 12)));
    }
    for tag in [
        0,
        0xa000_0003,
        0xa000_000c,
        0xa000_001d,
        0x8000_001b,
        0xffff_ffff,
    ] {
        assert!(!cloud_tag(tag));
    }
}

#[test]
fn same_physical_case_alias_is_reported_without_becoming_removal_authority() {
    let (root, provider) = registered_test_sync_root("namespace-held-case");
    create_clean_provider_placeholder(&root.root_path, provider, "cold", "r1", "hash", 1);
    let original = proof(&root.root_path, "cold");
    let guard = NamespacePathGuard::open(&root.root_path, &original, Some("COLD")).unwrap();
    assert!(guard.target_aliases_source());
    assert_eq!(
        guard.source_proof().physical_identity,
        original.physical_identity
    );
    drop(guard);
    assert_eq!(proof(&root.root_path, "cold").on_disk_data_size, 0);
}

#[test]
fn source_and_target_junctions_cannot_redirect_held_root_resolution() {
    let (root, provider) = registered_test_sync_root("namespace-held-junctions");
    create_clean_provider_placeholder(&root.root_path, provider, "nested/cold", "r1", "hash", 1);
    let original = proof(&root.root_path, "nested/cold");
    let moved = root
        .root_path
        .with_file_name(format!("namespace-outside-{}", uuid::Uuid::new_v4()));
    std::fs::rename(root.root_path.join("nested"), &moved).unwrap();
    let restore = RestoreDirectory {
        link: root.root_path.join("nested"),
        moved: moved.clone(),
    };
    let output = std::process::Command::new("cmd.exe")
        .args(["/c", "mklink", "/J"])
        .arg(root.root_path.join("nested"))
        .arg(&moved)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "junction fixture: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let redirected = NamespacePathGuard::open(&root.root_path, &original, None);
    assert!(matches!(redirected, Err(NamespacePathError::Conflict(_))));
    drop(restore);
    let output = std::process::Command::new("cmd.exe")
        .args(["/c", "mklink", "/J"])
        .arg(root.root_path.join("target-link"))
        .arg(root.root_path.join("nested"))
        .output()
        .unwrap();
    assert!(output.status.success());
    let remove = RemoveJunction(root.root_path.join("target-link"));
    let redirected_target =
        NamespacePathGuard::open(&root.root_path, &original, Some("target-link/new-name"));
    assert!(matches!(
        redirected_target,
        Err(NamespacePathError::Conflict(_))
    ));
    drop(remove);
    assert_eq!(proof(&root.root_path, "nested/cold").on_disk_data_size, 0);
}
