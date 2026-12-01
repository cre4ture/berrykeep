//! Counterprobes execute inside both real overlapping capability transitions.
use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use windows_sys::Win32::System::Ioctl::*;

struct Controls {
    root: PathBuf,
    b: PathBuf,
    above: PathBuf,
    _outside: OutsideProbe,
    reparse: Vec<u8>,
    extended: Vec<u8>,
    relative: Option<String>,
}
pub(crate) fn install(root: &Path, relative: Option<&str>) -> Arc<AtomicUsize> {
    let outside = OutsideProbe(root.with_file_name(format!(
        "parent-transition-outside-{}",
        uuid::Uuid::new_v4()
    )));
    std::fs::create_dir(&outside.0).unwrap();
    std::fs::write(outside.0.join("only-outside"), b"outside sentinel").unwrap();
    let prototype = root.join("transition-prototype");
    assert!(
        std::process::Command::new("cmd.exe")
            .args(["/c", "mklink", "/J"])
            .arg(&prototype)
            .arg(&outside.0)
            .output()
            .unwrap()
            .status
            .success()
    );
    let remove = RemoveJunction(prototype.clone());
    let handle = super::super::super::open_read_attributes_file(&prototype).unwrap();
    let mut reparse = vec![0; 16 * 1024];
    let length = reparse_ioctl(&handle, FSCTL_GET_REPARSE_POINT, &[], &mut reparse).unwrap();
    reparse.truncate(length);
    drop(handle);
    drop(remove);
    let mut extended = vec![0; 32];
    extended.extend_from_slice(&reparse);
    let control = root.join("transition-empty-control");
    std::fs::create_dir(&control).unwrap();
    let writer = super::super::super::open_cf_metadata_update_file(&control).unwrap();
    let mut header = [0; 8];
    header[..4].copy_from_slice(&reparse[..4]);
    for (code, data) in [
        (FSCTL_SET_REPARSE_POINT, reparse.as_slice()),
        (FSCTL_SET_REPARSE_POINT_EX, extended.as_slice()),
    ] {
        reparse_ioctl(&writer, code, data, &mut []).unwrap();
        reparse_ioctl(&writer, FSCTL_DELETE_REPARSE_POINT, &header, &mut []).unwrap();
    }
    drop(writer);
    std::fs::remove_dir(&control).unwrap();
    let b = relative.map_or_else(|| root.to_owned(), |path| root.join(path));
    let above = root.parent().unwrap().to_owned();
    // The fixture owns this above-root directory; never mutate the shared Temp parent.
    assert!(
        above
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("berrykeep-placeholder-metadata-warm-ancestor-topology-")
    );
    for path in [&b, &above] {
        drop(open_directory(path, DELETE).unwrap());
        drop(open_directory(path, FILE_WRITE_ATTRIBUTES | FILE_WRITE_DATA).unwrap());
    }
    let controls = Arc::new(Controls {
        root: root.into(),
        b,
        above,
        _outside: outside,
        reparse,
        extended,
        relative: relative.map(ToOwned::to_owned),
    });
    let count = Arc::new(AtomicUsize::new(0));
    for stage in [
        ParentTransition::BeforeWeak,
        ParentTransition::AfterWeak,
        ParentTransition::BeforeStrong,
        ParentTransition::AfterStrong,
    ] {
        let controls = controls.clone();
        let count = count.clone();
        NamespacePathGuard::parent_transition_once(root, stage, move || {
            for path in [&controls.b, &controls.above] {
                assert_eq!(
                    open_directory(path, DELETE).unwrap_err().raw_os_error(),
                    Some(32)
                );
            }
            assert_eq!(
                open_directory(&controls.above, FILE_WRITE_ATTRIBUTES | FILE_WRITE_DATA)
                    .unwrap_err()
                    .raw_os_error(),
                Some(32)
            );
            if stage == ParentTransition::BeforeStrong {
                let writer =
                    open_directory(&controls.b, FILE_WRITE_ATTRIBUTES | FILE_WRITE_DATA).unwrap();
                if let Some(relative) = &controls.relative {
                    assert!(
                        PhysicalSourceProof::capture(&controls.root, relative)
                            .unwrap()
                            .is_some(),
                        "the nonroot counterfixture must be a bound Cloud directory"
                    );
                    assert!(
                        unsafe {
                            windows_sys::Win32::Storage::CloudFilters::CfRevertPlaceholder(
                                writer.as_raw_handle().cast(),
                                0,
                                std::ptr::null_mut(),
                            )
                        } >= 0
                    );
                    assert!(
                        PhysicalSourceProof::capture(&controls.root, relative)
                            .unwrap()
                            .is_none(),
                        "successful revert must produce an ordinary directory"
                    );
                }
                for (code, data) in [
                    (FSCTL_SET_REPARSE_POINT, controls.reparse.as_slice()),
                    (FSCTL_SET_REPARSE_POINT_EX, controls.extended.as_slice()),
                ] {
                    let error = reparse_ioctl(&writer, code, data, &mut []).unwrap_err();
                    eprintln!(
                        "parent transition B={} code={code:x} rejection={:?}",
                        controls.b.display(),
                        error.raw_os_error()
                    );
                    // A registered sync root has an independent Cloud Files
                    // access-denied redirect gate. The nonroot fixture proves
                    // anchor nonemptiness (145) after successful CfRevert;
                    // root coverage asserts its distinct native policy (395).
                    assert_eq!(
                        error.raw_os_error(),
                        Some(if controls.relative.is_some() {
                            windows_sys::Win32::Foundation::ERROR_DIR_NOT_EMPTY as i32
                        } else {
                            windows_sys::Win32::Foundation::ERROR_CLOUD_FILE_ACCESS_DENIED as i32
                        })
                    );
                }
            } else {
                assert_eq!(
                    open_directory(&controls.b, FILE_WRITE_ATTRIBUTES | FILE_WRITE_DATA)
                        .unwrap_err()
                        .raw_os_error(),
                    Some(32)
                );
            }
            assert_eq!(
                std::fs::read(controls._outside.0.join("only-outside")).unwrap(),
                b"outside sentinel"
            );
            count.fetch_add(1, Ordering::SeqCst);
        });
    }
    count
}
fn open_directory(path: &Path, access: u32) -> std::io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES | access)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
}
