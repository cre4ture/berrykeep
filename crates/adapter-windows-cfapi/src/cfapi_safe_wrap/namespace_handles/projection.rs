//! A private staged file is owned by an EA written atomically with FILE_CREATE,
//! never by its filename. No acquisition or conversion requests FILE_READ_DATA.
use super::*;
use windows_sys::Wdk::Storage::FileSystem::NtQueryEaFile;

const EA_NAME: &[u8] = b"BERRYKEEP.ORIGIN";
const EA_VERSION: &[u8] = b"BKO1";

pub(crate) struct StageOwner {
    pub key: String,
    pub nonce: uuid::Uuid,
}

#[derive(Clone, Copy)]
pub(crate) enum StageOpen<'a> {
    Create(&'a std::cell::Cell<bool>),
    Existing(Option<(u32, u64)>),
}

pub(crate) struct OwnedStage {
    file: File,
    held: Vec<File>,
    root: usize,
    relative: String,
    physical: (u32, u64),
}

impl OwnedStage {
    pub(crate) fn acquire(
        root: &Path,
        path: &str,
        nonce: uuid::Uuid,
        key: &str,
        mode: StageOpen<'_>,
    ) -> GuardResult<Self> {
        let create = matches!(mode, StageOpen::Create(_));
        let expected = match mode {
            StageOpen::Existing(id) => id,
            StageOpen::Create(_) => None,
        };
        let relative =
            checked_relative_path(path).map_err(|e| NamespacePathError::Conflict(e.to_string()))?;
        let (mut held, root_index) = open_root(root)?;
        let (parent, leaf) = open_parent(&mut held, root_index, &relative)?;
        let actual_parent = final_handle_name(&held[parent])?;
        let root_name = final_handle_name(&held[root_index])?;
        let parent_relative = relative.rsplit_once('/').map_or("", |(parent, _)| parent);
        let expected_parent = if parent_relative.is_empty() {
            root_name
        } else {
            format!(
                "{}\\{}",
                root_name.trim_end_matches('\\'),
                parent_relative.replace('/', "\\")
            )
        };
        if actual_parent != expected_parent {
            return Err(NamespacePathError::Conflict(
                "projection parent spelling/ancestry changed".into(),
            ));
        }
        let ea = origin_ea(nonce, key)?;
        let file = open_relative_with_ea(
            &held[parent],
            &leaf,
            FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES | FILE_WRITE_DATA | FILE_READ_EA | DELETE,
            0,
            false,
            create.then_some(ea.as_slice()),
        )?;
        if let StageOpen::Create(created) = mode {
            created.set(true);
        }
        check_reparse(&file, false)?;
        if !file
            .metadata()
            .map_err(|e| NamespacePathError::Retry(e.into()))?
            .is_file()
        {
            return Err(NamespacePathError::Conflict(
                "staging path is not a file".into(),
            ));
        }
        let owner = read_owner(&file)?.ok_or_else(|| {
            NamespacePathError::Conflict(
                "staging origin EA missing; unrelated file retained".into(),
            )
        })?;
        if owner.nonce != nonce || owner.key != key {
            return Err(NamespacePathError::Conflict(
                "staging nonce/key belongs to another origin".into(),
            ));
        }
        let physical = local_file_identity(&file).map_err(NamespacePathError::Retry)?;
        if expected.is_some_and(|expected| expected != physical) {
            return Err(NamespacePathError::Conflict(
                "staged physical identity changed".into(),
            ));
        }
        let result = Self {
            file,
            held,
            root: root_index,
            relative,
            physical,
        };
        result.validate_name()?;
        Ok(result)
    }

    pub(crate) fn physical_identity(&self) -> (u32, u64) {
        self.physical
    }
    fn validate_name(&self) -> GuardResult<()> {
        for parent in &self.held {
            check_reparse(parent, true)?;
        }
        let actual = final_handle_name(&self.file)?;
        let expected = format!(
            "{}\\{}",
            final_handle_name(&self.held[self.root])?.trim_end_matches('\\'),
            self.relative.replace('/', "\\")
        );
        if actual != expected {
            return Err(NamespacePathError::Conflict(
                "staged file moved or changed exact spelling".into(),
            ));
        }
        Ok(())
    }
    pub(crate) fn proof(&self, root: &Path) -> GuardResult<Option<PhysicalSourceProof>> {
        self.validate_name()?;
        PhysicalSourceProof::capture_from_handle(root, &self.relative, &self.file)
            .map_err(NamespacePathError::Retry)
    }
    pub(crate) fn prepare(
        &self,
        root: &Path,
        identity: &crate::helpers::PlaceholderFileIdentity,
        size: u64,
    ) -> GuardResult<()> {
        if let Some(proof) = self.proof(root)? {
            validate_binding(
                &proof,
                identity,
                if proof.logical_size == 0 { 0 } else { size },
            )?;
            if proof.on_disk_data_size != 0 || proof.modified_data_size != 0 {
                return Err(NamespacePathError::Conflict(
                    "owned stage contains local/resident content; retained".into(),
                ));
            }
        } else {
            if self
                .file
                .metadata()
                .map_err(|e| NamespacePathError::Retry(e.into()))?
                .len()
                != 0
            {
                return Err(NamespacePathError::Conflict(
                    "ordinary owned stage contains bytes; retained".into(),
                ));
            }
            super::super::convert_to_placeholder(
                self.file.as_raw_handle().cast(),
                Some(&identity.encoded()),
            )
            .map_err(NamespacePathError::Retry)?;
        }
        bind_cold_file(&self.file, identity, size)?;
        let proof = self.proof(root)?.ok_or_else(|| {
            NamespacePathError::Conflict("stage conversion did not publish identity".into())
        })?;
        validate_binding(&proof, identity, size)?;
        if !proof.in_sync || proof.modified_data_size != 0 || proof.on_disk_data_size != 0 {
            return Err(NamespacePathError::Conflict(
                "stage did not remain clean and cold".into(),
            ));
        }
        Ok(())
    }
    pub(crate) fn publish(&mut self, target: &str) -> GuardResult<()> {
        let target = checked_relative_path(target)
            .map_err(|e| NamespacePathError::Conflict(e.to_string()))?;
        if self.relative.rsplit_once('/').map(|(p, _)| p) != target.rsplit_once('/').map(|(p, _)| p)
            || self.relative == target
        {
            return Err(NamespacePathError::Conflict(
                "projection publication requires a distinct same-parent destination".into(),
            ));
        }
        self.validate_name()?;
        rename_file_handle(&self.file, &target)?;
        self.relative = target;
        self.validate_name()
    }
    pub(crate) fn validate_ready(
        &self,
        root: &Path,
        identity: &crate::helpers::PlaceholderFileIdentity,
        size: u64,
    ) -> GuardResult<()> {
        let proof = self
            .proof(root)?
            .ok_or_else(|| NamespacePathError::Conflict("ready stage lost binding".into()))?;
        validate_binding(&proof, identity, size)?;
        if !proof.in_sync || proof.modified_data_size != 0 || proof.on_disk_data_size != 0 {
            return Err(NamespacePathError::Conflict(
                "ready stage acquired local/resident content or dirty state".into(),
            ));
        }
        Ok(())
    }
    pub(crate) fn restore_published(
        &self,
        root: &Path,
        identity: &crate::helpers::PlaceholderFileIdentity,
        size: u64,
        allow_rename_transition: bool,
    ) -> GuardResult<()> {
        use windows_sys::Win32::Storage::CloudFilters::CF_UPDATE_FLAG_MARK_IN_SYNC;
        let proof = self
            .proof(root)?
            .ok_or_else(|| NamespacePathError::Conflict("published target lost binding".into()))?;
        validate_binding(&proof, identity, size)?;
        if proof.modified_data_size != 0 {
            return Err(NamespacePathError::Conflict(
                "published target contains local edits; retained".into(),
            ));
        }
        if !proof.in_sync {
            if !allow_rename_transition || proof.on_disk_data_size != 0 {
                return Err(NamespacePathError::Conflict(
                    "published target acquired dirty/resident state after receipt".into(),
                ));
            }
            super::super::update_placeholder(
                self.file.as_raw_handle().cast(),
                None,
                &identity.encoded(),
                None,
                CF_UPDATE_FLAG_MARK_IN_SYNC,
            )
            .map_err(NamespacePathError::Retry)?;
        }
        Ok(())
    }

    /// Protection-only lookup for an ordinary stage moved to another name. A
    /// matching active immutable journal key/nonce is still required by caller.
    pub(crate) fn owner_at(path: &Path) -> GuardResult<Option<StageOwner>> {
        let wide = crate::helpers::utf16_verbatim_path(path);
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                FILE_READ_ATTRIBUTES | FILE_READ_EA,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                std::ptr::null(),
                OPEN_EXISTING,
                FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS,
                std::ptr::null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            let error = std::io::Error::last_os_error();
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) {
                return Ok(None);
            }
            return Err(NamespacePathError::Retry(error.into()));
        }
        let file = unsafe { File::from_raw_handle(handle.cast()) };
        read_owner(&file)
    }
}

fn validate_binding(
    proof: &PhysicalSourceProof,
    identity: &crate::helpers::PlaceholderFileIdentity,
    size: u64,
) -> GuardResult<()> {
    if proof.is_dir
        || proof.object_id != identity.object_id
        || proof.revision != identity.remote_version
        || proof.provider_instance_id != identity.provider_instance_id
        || proof.identity_path != identity.path
        || proof.logical_size != size
    {
        return Err(NamespacePathError::Conflict(
            "staged/target exact namespace or size changed".into(),
        ));
    }
    Ok(())
}

pub(super) fn origin_ea(nonce: uuid::Uuid, key: &str) -> GuardResult<Vec<u8>> {
    if key.is_empty() || key.len() > 512 || nonce.is_nil() {
        return Err(NamespacePathError::Conflict(
            "invalid filesystem origin key/nonce".into(),
        ));
    }
    let value_len = EA_VERSION.len() + 16 + key.len();
    let mut ea = vec![0u8; 8 + EA_NAME.len() + 1 + value_len];
    ea[5] = EA_NAME.len() as u8;
    ea[6..8].copy_from_slice(&(value_len as u16).to_le_bytes());
    ea[8..8 + EA_NAME.len()].copy_from_slice(EA_NAME);
    let value = &mut ea[9 + EA_NAME.len()..];
    value[..4].copy_from_slice(EA_VERSION);
    value[4..20].copy_from_slice(nonce.as_bytes());
    value[20..].copy_from_slice(key.as_bytes());
    Ok(ea)
}

pub(super) fn read_owner(file: &File) -> GuardResult<Option<StageOwner>> {
    let mut list = vec![0u8; 5 + EA_NAME.len() + 1];
    list[4] = EA_NAME.len() as u8;
    list[5..5 + EA_NAME.len()].copy_from_slice(EA_NAME);
    let mut bytes = [0u8; 1024];
    let mut io = IO_STATUS_BLOCK::default();
    let status = unsafe {
        NtQueryEaFile(
            file.as_raw_handle().cast(),
            &mut io,
            bytes.as_mut_ptr().cast(),
            bytes.len() as u32,
            true,
            list.as_ptr().cast(),
            list.len() as u32,
            std::ptr::null(),
            true,
        )
    };
    if status < 0 {
        if matches!(status as u32, 0xc0000051 | 0xc0000052) {
            return Ok(None);
        }
        return Err(NamespacePathError::Retry(
            std::io::Error::from_raw_os_error(unsafe { RtlNtStatusToDosError(status) } as i32)
                .into(),
        ));
    }
    let name_len = bytes[5] as usize;
    let value_len = u16::from_le_bytes([bytes[6], bytes[7]]) as usize;
    // A selected absent EA can be returned successfully as a zero-value entry.
    // Zero-length EA values also represent deletion, never ownership.
    if value_len == 0 {
        return Ok(None);
    }
    if name_len != EA_NAME.len()
        || !(21..=532).contains(&value_len)
        || &bytes[8..8 + name_len] != EA_NAME
    {
        return Err(NamespacePathError::Conflict(
            "staging nonce does not belong to this immutable origin".into(),
        ));
    }
    let value = &bytes[9 + name_len..9 + name_len + value_len];
    if &value[..4] != EA_VERSION {
        return Err(NamespacePathError::Conflict(
            "unsupported staging origin EA version".into(),
        ));
    }
    let nonce = uuid::Uuid::from_slice(&value[4..20])
        .map_err(|e| NamespacePathError::Conflict(e.to_string()))?;
    let key = std::str::from_utf8(&value[20..])
        .map_err(|e| NamespacePathError::Conflict(e.to_string()))?
        .to_owned();
    Ok(Some(StageOwner { nonce, key }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ea_owned_convert_before_resize_reopens_and_prepares_without_hydration() {
        let (root, provider) =
            crate::placeholder_metadata::tests::registered_test_sync_root("ea-convert-before-bind");
        std::fs::create_dir(root.root_path.join("target")).unwrap();
        let nonce = uuid::Uuid::new_v4();
        let created = std::cell::Cell::new(false);
        let stage = OwnedStage::acquire(
            &root.root_path,
            "target/stage",
            nonce,
            "job",
            StageOpen::Create(&created),
        )
        .unwrap();
        let physical = stage.physical_identity();
        let mut identity = crate::helpers::PlaceholderFileIdentity::new("target/final");
        identity.object_id = Some("object-stage".into());
        identity.remote_version = Some("R2".into());
        identity.provider_instance_id = Some(provider);
        identity.remote_size_bytes = Some(8192);
        super::super::super::convert_to_placeholder(
            stage.file.as_raw_handle().cast(),
            Some(&identity.encoded()),
        )
        .unwrap();
        assert_eq!(
            stage.proof(&root.root_path).unwrap().unwrap().logical_size,
            0
        );
        drop(stage);
        let mut stage = OwnedStage::acquire(
            &root.root_path,
            "target/stage",
            nonce,
            "job",
            StageOpen::Existing(Some(physical)),
        )
        .unwrap();
        stage.prepare(&root.root_path, &identity, 8192).unwrap();
        assert_eq!(
            stage
                .proof(&root.root_path)
                .unwrap()
                .unwrap()
                .on_disk_data_size,
            0
        );
        let reader = std::fs::File::open(root.root_path.join("target/stage")).unwrap_err();
        assert_eq!(reader.raw_os_error(), Some(32));
        stage.publish("target/final").unwrap();
        stage
            .restore_published(&root.root_path, &identity, 8192, true)
            .unwrap();
        drop(stage);
        let owner = OwnedStage::owner_at(&root.root_path.join("target/final"))
            .unwrap()
            .unwrap();
        assert_eq!(owner.nonce, nonce);
        assert_eq!(owner.key, "job");
    }
}
