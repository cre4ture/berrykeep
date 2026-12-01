use super::*;
use crate::cfapi::cf_get_placeholder_standard_info_with_identity;
use crate::helpers::{PlaceholderFileIdentity, decode_placeholder_file_identity};
use std::io::Seek;

impl NamespacePathGuard {
    /// Read only the held source's exact revision baseline. This does not hash
    /// data or infer an R1 baseline from an unrelated remote hash/revision.
    pub(crate) fn source_in_sync_fingerprint(&self) -> GuardResult<Option<String>> {
        let identity = bound_identity(&self._source_handle, &self.source)?;
        Ok(identity.in_sync_content_fingerprint.filter(|fingerprint| {
            !fingerprint.trim().is_empty()
                && identity.remote_content_fingerprint.as_ref() == Some(fingerprint)
        }))
    }

    pub(crate) fn verify_warm_file(self, root: &Path, expected: &str) -> GuardResult<Self> {
        self.verify_warm_file_handoff(root, expected, || {}, || {})
    }

    // Test hook models an actual user rename/write during the deliberate gap;
    // production never claims uninterrupted source exclusivity across it.
    #[cfg(test)]
    pub(crate) fn verify_warm_file_after_handoff(
        self,
        root: &Path,
        expected: &str,
        handoff: impl FnOnce(),
        before_read: impl FnOnce(),
    ) -> GuardResult<Self> {
        self.verify_warm_file_handoff(root, expected, handoff, before_read)
    }

    fn verify_warm_file_handoff(
        mut self,
        root: &Path,
        expected: &str,
        handoff: impl FnOnce(),
        before_read: impl FnOnce(),
    ) -> GuardResult<Self> {
        if !self.exclusive || self.source.is_dir || expected.trim().is_empty() {
            return Err(NamespacePathError::Conflict(
                "warm verification requires an exclusive file and frozen R1 fingerprint".into(),
            ));
        }
        if self.source.availability != sync_agent_core::sync_work::ContentAvailability::Complete
            || !self.source.in_sync
            || self.source.modified_data_size != 0
            || self.source.on_disk_data_size < self.source.logical_size
        {
            return Err(NamespacePathError::Conflict(
                "source is not clean and fully resident before readable handoff; no bytes read"
                    .into(),
            ));
        }
        self.revalidate_ancestry()?;
        let pin = open_by_id(
            &self._held[self.root_index],
            self.source.physical_identity.1,
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        )?;
        if local_file_identity(&pin).map_err(NamespacePathError::Retry)?
            != self.source.physical_identity
        {
            return Err(NamespacePathError::Conflict(
                "metadata pin no longer identifies original source".into(),
            ));
        }
        // CreateFile pin satisfies ReOpenFile's documented original-handle
        // contract. This metadata-only lookup happens while old source+all
        // ancestors are still exclusively protected, followed by identity proof.
        let named_pin =
            super::super::open_read_attributes_file(&root.join(&self.source.relative_path))
                .map_err(|error| NamespacePathError::Retry(error.into()))?;
        if local_file_identity(&named_pin).map_err(NamespacePathError::Retry)?
            != self.source.physical_identity
        {
            return Err(NamespacePathError::Conflict(
                "named metadata pin changed before handoff".into(),
            ));
        }
        validate_warm_handle(
            root,
            &self._held[self.root_index],
            &named_pin,
            &self.source,
            expected,
        )?;
        drop(self._source_handle);
        handoff();
        validate_warm_handle(
            root,
            &self._held[self.root_index],
            &named_pin,
            &self.source,
            expected,
        )?;
        self._source_handle = reopen_readable_pin(&named_pin)?;
        drop(named_pin);
        drop(pin);
        self.revalidate_ancestry()?;
        let fresh = validate_warm_handle(
            root,
            &self._held[self.root_index],
            &self._source_handle,
            &self.source,
            expected,
        )?;
        // All readiness checks precede the first ReadFile. The borrowed source
        // remains exclusive and cannot be replaced by a pathname reopen.
        before_read();
        let mut borrowed = &self._source_handle;
        borrowed
            .rewind()
            .map_err(|error| NamespacePathError::Retry(error.into()))?;
        let mut reader =
            crate::content_fingerprint::FingerprintingReader::new(borrowed, fresh.logical_size);
        std::io::copy(&mut reader, &mut std::io::sink())
            .map_err(|error| NamespacePathError::Retry(error.into()))?;
        let actual = reader.finish().map_err(NamespacePathError::Retry)?;
        if actual != expected {
            return Err(NamespacePathError::Conflict(
                "resident bytes differ from frozen R1 fingerprint; source retained".into(),
            ));
        }
        self.source = fresh;
        Ok(self)
    }
}

fn bound_identity(
    file: &File,
    source: &PhysicalSourceProof,
) -> GuardResult<PlaceholderFileIdentity> {
    let info =
        cf_get_placeholder_standard_info_with_identity(file).map_err(NamespacePathError::Retry)?;
    let identity = decode_placeholder_file_identity(info.file_identity())
        .ok_or_else(|| NamespacePathError::Conflict("invalid held source identity".into()))?;
    if identity.object_id != source.object_id
        || identity.remote_version != source.revision
        || identity.provider_instance_id != source.provider_instance_id
        || identity.path != source.identity_path
    {
        return Err(NamespacePathError::Conflict(
            "held source namespace changed while capturing R1 baseline".into(),
        ));
    }
    Ok(identity)
}

fn open_by_id(root: &File, id: u64, access: u32, sharing: u32) -> GuardResult<File> {
    use windows_sys::Wdk::Storage::FileSystem::{FILE_NON_DIRECTORY_FILE, FILE_OPEN_BY_FILE_ID};
    let mut id = id;
    let name = UNICODE_STRING {
        Length: 8,
        MaximumLength: 8,
        Buffer: (&mut id as *mut u64).cast(),
    };
    let attrs = OBJECT_ATTRIBUTES {
        Length: std::mem::size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: root.as_raw_handle().cast(),
        ObjectName: &name,
        ..Default::default()
    };
    let mut raw = std::ptr::null_mut();
    let mut io = IO_STATUS_BLOCK::default();
    let status = unsafe {
        NtCreateFile(
            &mut raw,
            access | SYNCHRONIZE,
            &attrs,
            &mut io,
            std::ptr::null(),
            0,
            sharing,
            FILE_OPEN,
            FILE_OPEN_BY_FILE_ID
                | FILE_NON_DIRECTORY_FILE
                | FILE_OPEN_REPARSE_POINT
                | FILE_OPEN_FOR_BACKUP_INTENT
                | FILE_SYNCHRONOUS_IO_NONALERT,
            std::ptr::null(),
            0,
        )
    };
    if status < 0 {
        return Err(NamespacePathError::Retry(
            std::io::Error::from_raw_os_error(unsafe { RtlNtStatusToDosError(status) } as i32)
                .into(),
        ));
    }
    Ok(unsafe { File::from_raw_handle(raw.cast()) })
}

fn reopen_readable_pin(pin: &File) -> GuardResult<File> {
    // ReOpenFile refers to the pinned original object, not a pathname that a
    // user may have replaced. The attrs-only pin permits the new share0 open.
    let raw = unsafe {
        ReOpenFile(
            pin.as_raw_handle().cast(),
            FILE_READ_ATTRIBUTES | FILE_READ_DATA | DELETE,
            0,
            FILE_FLAG_OPEN_REPARSE_POINT,
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(NamespacePathError::Retry(
            std::io::Error::last_os_error().into(),
        ));
    }
    Ok(unsafe { File::from_raw_handle(raw.cast()) })
}

fn validate_warm_handle(
    root: &Path,
    held_root: &File,
    file: &File,
    source: &PhysicalSourceProof,
    expected: &str,
) -> GuardResult<PhysicalSourceProof> {
    let root_name = final_handle_name(held_root)?;
    let source_name = final_handle_name(file)?;
    if source_name
        != format!(
            "{}\\{}",
            root_name.trim_end_matches('\\'),
            source.relative_path.replace('/', "\\")
        )
    {
        return Err(NamespacePathError::Conflict(
            "source moved during readable-capability handoff; original not read".into(),
        ));
    }
    let fresh = PhysicalSourceProof::capture_from_handle(root, &source.relative_path, file)
        .map_err(NamespacePathError::Retry)?
        .ok_or_else(|| {
            NamespacePathError::Conflict("source lost placeholder binding during handoff".into())
        })?;
    if !source.same_binding(&fresh)
        || fresh.logical_size != source.logical_size
        || fresh.availability != sync_agent_core::sync_work::ContentAvailability::Complete
        || !fresh.in_sync
        || fresh.modified_data_size != 0
        || fresh.on_disk_data_size < fresh.logical_size
    {
        return Err(NamespacePathError::Conflict("source binding, clean state or complete residency changed during handoff; no bytes read".into()));
    }
    let identity = bound_identity(file, &fresh)?;
    if identity.in_sync_content_fingerprint.as_deref() != Some(expected)
        || identity.remote_content_fingerprint.as_deref() != Some(expected)
    {
        return Err(NamespacePathError::Conflict(
            "source R1 content baseline changed during handoff; no bytes read".into(),
        ));
    }
    if !super::super::complete_on_disk_ranges(file, fresh.logical_size).unwrap_or(false)
        || !super::super::complete_validated_ranges(file, fresh.logical_size).unwrap_or(false)
    {
        return Err(NamespacePathError::Conflict(
            "complete resident and validated ranges are not proven; no bytes read".into(),
        ));
    }
    Ok(fresh)
}
