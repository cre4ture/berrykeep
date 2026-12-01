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

    let guard =
        NamespacePathGuard::acquire(root, source, Some(&identity.path), true, true, false).unwrap();
    let mut guard = guard.verify_warm_file(root, fingerprint).unwrap();
    let (strong, _) = open_parent(&mut guard._held, guard.root_index, &identity.path).unwrap();
    let b_identity = local_file_identity(&guard._held[strong]).unwrap();
    let b_name = final_handle_name(&guard._held[strong]).unwrap();
    let nonce = uuid::Uuid::new_v4();
    let key = b"anchor-probe";
    let name = b"BERRYKEEP.ORIGIN";
    let mut ea = vec![0u8; 8 + name.len() + 1 + 20 + key.len()];
    ea[5] = name.len() as u8;
    ea[6..8].copy_from_slice(&((20 + key.len()) as u16).to_le_bytes());
    ea[8..8 + name.len()].copy_from_slice(name);
    let value = &mut ea[9 + name.len()..];
    value[..4].copy_from_slice(b"BKO1");
    value[4..20].copy_from_slice(nonce.as_bytes());
    value[20..].copy_from_slice(key);
    let anchor = open_relative_with_ea(
        &guard._held[strong],
        anchor_leaf,
        FILE_READ_ATTRIBUTES | FILE_READ_EA | DELETE | FILE_LIST_DIRECTORY,
        0,
        true,
        Some(&ea),
    )
    .unwrap();
    let anchor_identity = local_file_identity(&anchor).unwrap();
    let owner = OwnedStage::owner_at(&root.join(target_parent).join(anchor_leaf))
        .unwrap()
        .unwrap();
    assert_eq!(owner.key, "anchor-probe");
    assert_eq!(owner.nonce, nonce);
    assert!(anchor.metadata().unwrap().is_dir());
    let weak = open_relative(
        &guard._held[guard.root_index],
        target_parent,
        FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ | FILE_SHARE_WRITE,
        true,
    )
    .unwrap();
    assert_eq!(local_file_identity(&weak).unwrap(), b_identity);
    assert_eq!(final_handle_name(&weak).unwrap(), b_name);
    // The exact named directory anchor is live before the last strong B closes.
    guard
        ._held
        .retain(|held| local_file_identity(held).unwrap() != b_identity);
    for (is_dir, attacker) in [(false, "attacker-file"), (true, "attacker-directory")] {
        let attacker = open_relative(
            &guard._held[guard.root_index],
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
            let status = set_name(&attacker, &weak, anchor_leaf, class, flags);
            eprintln!(
                "anchor replacement directory={is_dir} class={class} flags={flags} NT={status:08x} Win32={}",
                unsafe { RtlNtStatusToDosError(status) }
            );
            assert!(status < 0, "held directory anchor must remain named");
            let named = open_relative(
                &weak,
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
            &weak,
            anchor_leaf,
            DELETE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            true
        )
        .is_err()
    );
    assert!(std::fs::rename(root.join(target_parent), root.join("DESTINATION")).is_err());
    let writer = open_relative(
        &guard._held[guard.root_index],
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
        assert_eq!(local_file_identity(&weak).unwrap(), b_identity);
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
        check_reparse(&weak, true).unwrap();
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
        &guard._source_handle,
        &weak,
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
    let status = set_name(
        &guard._source_handle,
        &weak,
        "B",
        FileRenameInformationEx,
        FILE_RENAME_SUPPRESS_PIN_STATE_INHERITANCE,
    );
    eprintln!("anchored rename NT={status:08x} Win32={}", unsafe {
        RtlNtStatusToDosError(status)
    });
    assert!(status >= 0);
    guard.source.relative_path = identity.path.clone();
    guard
        .bind_same_content_moved_file(identity, source.logical_size)
        .unwrap();
    assert_eq!(
        local_file_identity(&guard._source_handle).unwrap(),
        source.physical_identity
    );
    // Re-strengthen B with overlap before releasing/deleting the anchor.
    let strong = open_relative(
        &guard._held[guard.root_index],
        target_parent,
        FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ,
        true,
    )
    .unwrap();
    assert_eq!(local_file_identity(&strong).unwrap(), b_identity);
    drop(weak);
    assert!(directory_is_empty(&anchor).unwrap());
    std::fs::write(
        root.join(target_parent)
            .join(anchor_leaf)
            .join("late-child"),
        b"preserved child",
    )
    .unwrap();
    assert!(!directory_is_empty(&anchor).unwrap());
    let disposition = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
    };
    assert_eq!(
        unsafe {
            SetFileInformationByHandle(
                anchor.as_raw_handle().cast(),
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
    assert_ne!(
        unsafe {
            SetFileInformationByHandle(
                anchor.as_raw_handle().cast(),
                FileDispositionInfoEx,
                (&disposition as *const FILE_DISPOSITION_INFO_EX).cast(),
                std::mem::size_of_val(&disposition) as u32,
            )
        },
        0
    );
    drop(anchor);
    assert!(!root.join(target_parent).join(anchor_leaf).exists());
    drop(strong);
    drop(guard);
    assert_eq!(
        std::fs::read(root.join("destination/B")).unwrap(),
        vec![0x5a; source.logical_size as usize]
    );
}
