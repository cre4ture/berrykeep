//! Bounded native feasibility probe; no production authorization surface.
use super::*;
use windows_sys::Wdk::Storage::FileSystem::{
    FILE_RENAME_SUPPRESS_PIN_STATE_INHERITANCE, FileLinkInformation, FileLinkInformationEx,
    FileRenameInformationEx,
};
use windows_sys::Win32::System::Ioctl::{
    FSCTL_DELETE_REPARSE_POINT, FSCTL_GET_REPARSE_POINT, FSCTL_SET_REPARSE_POINT,
    FSCTL_SET_REPARSE_POINT_EX,
};

fn set_name(file: &File, parent: &File, leaf: &str, class: i32, flags: u32) -> i32 {
    let units: Vec<u16> = leaf.encode_utf16().collect();
    let length = (std::mem::offset_of!(FILE_RENAME_INFORMATION, FileName) + units.len() * 2)
        .max(std::mem::size_of::<FILE_RENAME_INFORMATION>());
    let mut storage = vec![0u64; length.div_ceil(8)];
    let info = storage.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();
    unsafe {
        (*info).Anonymous.Flags = flags;
        (*info).RootDirectory = parent.as_raw_handle().cast();
        (*info).FileNameLength = (units.len() * 2) as u32;
        std::ptr::copy_nonoverlapping(units.as_ptr(), (*info).FileName.as_mut_ptr(), units.len());
    }
    let mut io = IO_STATUS_BLOCK::default();
    unsafe {
        NtSetInformationFile(
            file.as_raw_handle().cast(),
            &mut io,
            info.cast(),
            length as u32,
            class,
        )
    }
}

pub(crate) fn run(
    root: &Path,
    source: &PhysicalSourceProof,
    identity: &crate::helpers::PlaceholderFileIdentity,
    fingerprint: &str,
) {
    let target_parent = "destination";
    let anchor_leaf = "owned-anchor";
    let outside =
        OutsideProbe(root.with_file_name(format!("anchor-outside-{}", uuid::Uuid::new_v4())));
    std::fs::create_dir(&outside.0).unwrap();
    std::fs::write(outside.0.join("only-outside"), b"outside sentinel").unwrap();
    let prototype = root.join("prototype-junction");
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
    let remove_prototype = RemoveJunction(prototype.clone());
    let prototype_handle = super::super::super::open_read_attributes_file(&prototype).unwrap();
    let mut reparse = vec![0u8; 16 * 1024];
    let length = reparse_ioctl(
        &prototype_handle,
        FSCTL_GET_REPARSE_POINT,
        &[],
        &mut reparse,
    )
    .unwrap();
    reparse.truncate(length);
    drop(prototype_handle);
    drop(remove_prototype);
    // Establish both input forms on an owned empty control, so a failure on B
    // cannot be attributed to malformed payloads or unsupported EX semantics.
    let control = root.join("empty-reparse-control");
    std::fs::create_dir(&control).unwrap();
    let control_handle = super::super::super::open_cf_metadata_update_file(&control).unwrap();
    let mut extended = vec![0u8; 32];
    extended.extend_from_slice(&reparse);
    let mut delete_header = [0u8; 8];
    delete_header[..4].copy_from_slice(&reparse[..4]);
    for (code, input) in [
        (FSCTL_SET_REPARSE_POINT, reparse.as_slice()),
        (FSCTL_SET_REPARSE_POINT_EX, extended.as_slice()),
    ] {
        reparse_ioctl(&control_handle, code, input, &mut []).unwrap();
        reparse_ioctl(
            &control_handle,
            FSCTL_DELETE_REPARSE_POINT,
            &delete_header,
            &mut [],
        )
        .unwrap();
    }
    drop(control_handle);
    std::fs::remove_dir(&control).unwrap();
    std::fs::write(root.join("attacker-file"), b"attacker bytes").unwrap();
    std::fs::create_dir(root.join("attacker-directory")).unwrap();

    let source_guard = NamespacePathGuard::open_for_move(root, source, None)
        .unwrap()
        .verify_warm_file(root, fingerprint)
        .unwrap();
    let nonce = uuid::Uuid::new_v4();
    let relative = format!("{target_parent}/{anchor_leaf}");
    let mut guard =
        AnchoredMoveGuard::prepare(root, source_guard, &relative, nonce, "anchor-probe", None)
            .unwrap();
    let created = std::cell::Cell::new(false);
    guard.open(StageOpen::Create(&created)).unwrap();
    let b_identity = guard.parent_identity();
    let anchor_identity = guard.anchor_identity().unwrap();
    let owner = OwnedStage::owner_at(&root.join(&relative))
        .unwrap()
        .unwrap();
    assert_eq!(owner.key, "anchor-probe");
    assert_eq!(owner.nonce, nonce);
    guard.allow_rename().unwrap();
    for (is_dir, attacker) in [(false, "attacker-file"), (true, "attacker-directory")] {
        let attacker = open_relative(
            &guard.source()._held[guard.source().root_index],
            attacker,
            FILE_READ_ATTRIBUTES | DELETE,
            0,
            is_dir,
        )
        .unwrap();
        for (class, flags) in [
            (FileRenameInformation, 1),
            (FileRenameInformationEx, 3),
            (FileLinkInformation, 1),
            (FileLinkInformationEx, 3),
        ] {
            let status = set_name(&attacker, guard.parent_handle(), anchor_leaf, class, flags);
            eprintln!(
                "anchor replacement directory={is_dir} class={class} flags={flags} NT={status:08x} Win32={}",
                unsafe { RtlNtStatusToDosError(status) }
            );
            assert!(status < 0, "held directory anchor must remain named");
            let named = open_relative(
                guard.parent_handle(),
                anchor_leaf,
                FILE_READ_ATTRIBUTES,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                false,
            )
            .unwrap();
            assert_eq!(local_file_identity(&named).unwrap(), anchor_identity);
        }
    }
    assert!(
        std::fs::rename(
            root.join(target_parent).join(anchor_leaf),
            root.join(target_parent).join("stolen-anchor")
        )
        .is_err()
    );
    assert!(std::fs::remove_dir(root.join(target_parent).join(anchor_leaf)).is_err());
    assert!(
        open_relative(
            guard.parent_handle(),
            anchor_leaf,
            DELETE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            true
        )
        .is_err()
    );
    assert!(std::fs::rename(root.join(target_parent), root.join("DESTINATION")).is_err());
    let writer = open_relative(
        &guard.source()._held[guard.source().root_index],
        target_parent,
        FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES | FILE_WRITE_DATA,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        true,
    )
    .unwrap();
    if PhysicalSourceProof::capture(root, target_parent)
        .unwrap()
        .is_some()
    {
        let result = unsafe {
            windows_sys::Win32::Storage::CloudFilters::CfRevertPlaceholder(
                writer.as_raw_handle().cast(),
                windows_sys::Win32::Storage::CloudFilters::CF_REVERT_FLAG_NONE,
                std::ptr::null_mut(),
            )
        };
        eprintln!("bound Cloud B revert while anchor remains NT-independent HRESULT={result:08x}");
        assert!(result >= 0);
        assert!(
            PhysicalSourceProof::capture(root, target_parent)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            local_file_identity(guard.parent_handle()).unwrap(),
            b_identity
        );
    }
    for code in [FSCTL_SET_REPARSE_POINT, FSCTL_SET_REPARSE_POINT_EX] {
        let input = if code == FSCTL_SET_REPARSE_POINT_EX {
            let mut extended = vec![0u8; 32];
            extended.extend_from_slice(&reparse);
            extended
        } else {
            reparse.clone()
        };
        let error = reparse_ioctl(&writer, code, &input, &mut []).unwrap_err();
        eprintln!("B reparse code={code:x} error={error}");
        assert_eq!(error.raw_os_error(), Some(145));
        check_reparse(guard.parent_handle(), true).unwrap();
    }
    let basic = FILE_BASIC_INFO {
        LastWriteTime: 132537600000000000,
        ..Default::default()
    };
    assert_ne!(
        unsafe {
            SetFileInformationByHandle(
                writer.as_raw_handle().cast(),
                FileBasicInfo,
                (&basic as *const FILE_BASIC_INFO).cast(),
                std::mem::size_of_val(&basic) as u32,
            )
        },
        0
    );
    drop(writer);
    std::fs::write(root.join("destination/sentinel"), b"collision sentinel").unwrap();
    let collision = set_name(
        &guard.source()._source_handle,
        guard.parent_handle(),
        "sentinel",
        FileRenameInformationEx,
        FILE_RENAME_SUPPRESS_PIN_STATE_INHERITANCE,
    );
    assert!(collision < 0);
    assert_eq!(unsafe { RtlNtStatusToDosError(collision) }, 183);
    assert_eq!(
        std::fs::read(root.join("destination/sentinel")).unwrap(),
        b"collision sentinel"
    );
    guard.rename(&identity.path).unwrap();
    guard
        .source_mut()
        .bind_same_content_moved_file(identity, source.logical_size)
        .unwrap();
    assert_eq!(
        local_file_identity(&guard.source()._source_handle).unwrap(),
        source.physical_identity
    );
    guard.source_mut()._held.strengthen().unwrap();
    assert_eq!(guard.parent_identity(), b_identity);
    assert!(directory_is_empty(guard.anchor_handle()).unwrap());
    std::fs::write(
        root.join(target_parent)
            .join(anchor_leaf)
            .join("late-child"),
        b"preserved child",
    )
    .unwrap();
    assert!(!directory_is_empty(guard.anchor_handle()).unwrap());
    let disposition = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
    };
    assert_eq!(
        unsafe {
            SetFileInformationByHandle(
                guard.anchor_handle().as_raw_handle().cast(),
                FileDispositionInfoEx,
                (&disposition as *const FILE_DISPOSITION_INFO_EX).cast(),
                std::mem::size_of_val(&disposition) as u32,
            )
        },
        0
    );
    assert_eq!(std::io::Error::last_os_error().raw_os_error(), Some(145));
    assert_eq!(
        std::fs::read(
            root.join(target_parent)
                .join(anchor_leaf)
                .join("late-child")
        )
        .unwrap(),
        b"preserved child"
    );
    // Remove only this known test fixture child after proving refusal.
    std::fs::remove_file(
        root.join(target_parent)
            .join(anchor_leaf)
            .join("late-child"),
    )
    .unwrap();
    guard.cleanup().unwrap();
    assert!(!root.join(target_parent).join(anchor_leaf).exists());

    drop(guard);
    assert_eq!(
        std::fs::read(root.join("destination/B")).unwrap(),
        vec![0x5a; source.logical_size as usize]
    );
}
