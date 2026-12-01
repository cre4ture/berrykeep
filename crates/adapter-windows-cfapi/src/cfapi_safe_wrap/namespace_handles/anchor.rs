//! A named, exclusively held directory keeps its parent nonempty during the
//! narrowly scoped write-sharing window required by a native cross-parent move.
use super::*;
use windows_sys::Wdk::Storage::FileSystem::{
    FILE_RENAME_SUPPRESS_PIN_STATE_INHERITANCE, FileRenameInformationEx,
};

pub(crate) struct DirectoryAnchor {
    held: Vec<File>,
    root: PathBuf,
    parent_of_b: usize,
    parent: File,
    parent_path: String,
    relative: String,
    nonce: uuid::Uuid,
    key: String,
    weak: bool,
    anchor: Option<File>,
    parent_identity: (u32, u64),
    anchor_identity: Option<(u32, u64)>,
}

impl DirectoryAnchor {
    pub(crate) fn parent(
        root: &Path,
        relative: &str,
        nonce: uuid::Uuid,
        key: &str,
        expected_parent: Option<(u32, u64)>,
        source: Option<&NamespacePathGuard>,
    ) -> GuardResult<Self> {
        let relative = checked_relative_path(relative).map_err(|e| conflict(e.to_string()))?;
        let parent_path = relative
            .rsplit_once('/')
            .map(|(parent, _)| parent)
            .filter(|p| !p.is_empty())
            .ok_or_else(|| conflict("anchor requires a non-root target parent"))?
            .to_owned();
        if nonce.is_nil() || key.is_empty() || key.len() > 512 {
            return Err(conflict("invalid directory origin ownership"));
        }
        let (mut held, root_index) = open_root(root)?;
        let (parent_of_b, leaf) = open_parent(&mut held, root_index, &parent_path)?;
        let parent = open_relative(
            &held[parent_of_b],
            &leaf,
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ,
            true,
        )?;
        check_reparse(&parent, true)?;
        let parent_identity = local_file_identity(&parent).map_err(NamespacePathError::Retry)?;
        if expected_parent.is_some_and(|id| id != parent_identity) {
            return Err(conflict("frozen target parent physical identity changed"));
        }
        if let Some(source) = source {
            for ancestor in &source._held {
                if local_file_identity(ancestor).map_err(NamespacePathError::Retry)?
                    == parent_identity
                {
                    return Err(conflict(
                        "target parent is root/source ancestor; overlapping capability is not supported yet",
                    ));
                }
            }
        }
        let actual = final_handle_name(&parent)?;
        let expected = format!(
            "{}\\{}",
            final_handle_name(&held[root_index])?.trim_end_matches('\\'),
            parent_path.replace('/', "\\")
        );
        if actual != expected {
            return Err(conflict("target parent exact spelling changed"));
        }
        Ok(Self {
            held,
            root: root.to_owned(),
            parent_of_b,
            parent,
            parent_path,
            relative,
            nonce,
            key: key.to_owned(),
            weak: false,
            anchor: None,
            parent_identity,
            anchor_identity: None,
        })
    }
    pub(crate) fn parent_identity(&self) -> (u32, u64) {
        self.parent_identity
    }
    pub(crate) fn anchor_identity(&self) -> Option<(u32, u64)> {
        self.anchor_identity
    }
    pub(crate) fn open(&mut self, mode: StageOpen<'_>) -> GuardResult<()> {
        let create = matches!(mode, StageOpen::Create(_));
        let ea = super::projection::origin_ea(self.nonce, &self.key)?;
        let leaf = self.relative.rsplit('/').next().expect("checked path");
        let anchor = open_relative_with_ea(
            &self.parent,
            leaf,
            FILE_READ_ATTRIBUTES | FILE_READ_EA | FILE_LIST_DIRECTORY | DELETE,
            0,
            true,
            create.then_some(ea.as_slice()),
        )?;
        if let StageOpen::Create(created) = mode {
            created.set(true);
        }
        let physical = local_file_identity(&anchor).map_err(NamespacePathError::Retry)?;
        if let StageOpen::Existing(Some(expected)) = mode
            && expected != physical
        {
            return Err(conflict("directory anchor physical identity changed"));
        }
        self.anchor_identity = Some(physical);
        self.anchor = Some(anchor);
        self.validate()?;
        if !directory_is_empty(self.anchor.as_ref().expect("opened"))? {
            return Err(conflict("directory origin contains a user child; retained"));
        }
        Ok(())
    }
    fn validate(&self) -> GuardResult<()> {
        for held in &self.held {
            check_reparse(held, true)?;
        }
        check_reparse(&self.parent, true)?;
        if local_file_identity(&self.parent).map_err(NamespacePathError::Retry)?
            != self.parent_identity
        {
            return Err(conflict("target directory binding changed"));
        }
        if let Some(anchor) = &self.anchor {
            check_reparse(anchor, true)?;
            let owner = super::projection::read_owner(anchor)?
                .ok_or_else(|| conflict("directory origin EA missing"))?;
            if owner.nonce != self.nonce
                || owner.key != self.key
                || Some(local_file_identity(anchor).map_err(NamespacePathError::Retry)?)
                    != self.anchor_identity
            {
                return Err(conflict("directory origin ownership changed"));
            }
            let expected = format!(
                "{}\\{}",
                final_handle_name(&self.parent)?.trim_end_matches('\\'),
                self.relative.rsplit('/').next().unwrap()
            );
            if final_handle_name(anchor)? != expected {
                return Err(conflict("directory origin moved or changed spelling"));
            }
            if PhysicalSourceProof::capture_from_handle(&self.root, &self.relative, anchor)
                .map_err(NamespacePathError::Retry)?
                .is_some()
            {
                return Err(conflict(
                    "directory origin unexpectedly became a cloud placeholder",
                ));
            }
        }
        Ok(())
    }
    pub(crate) fn allow_rename(&mut self) -> GuardResult<()> {
        self.validate()?;
        if self.anchor.is_none() {
            return Err(conflict(
                "write-sharing requires a live named directory origin",
            ));
        }
        let leaf = self.parent_path.rsplit('/').next().unwrap();
        let weak = open_relative(
            &self.held[self.parent_of_b],
            leaf,
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            true,
        )?;
        if local_file_identity(&weak).map_err(NamespacePathError::Retry)? != self.parent_identity
            || final_handle_name(&weak)? != final_handle_name(&self.parent)?
        {
            return Err(conflict("target parent changed during capability handoff"));
        }
        self.parent = weak;
        self.weak = true;
        self.validate()
    }
    pub(crate) fn rename(&self, source: &mut NamespacePathGuard, target: &str) -> GuardResult<()> {
        if !self.weak
            || !source.exclusive
            || !source.metadata_write
            || source.source.is_dir
            || target.rsplit_once('/').map(|(p, _)| p) != Some(self.parent_path.as_str())
        {
            return Err(conflict("invalid anchored rename capability"));
        }
        self.validate()?;
        source.revalidate_ancestry()?;
        let leaf = target.rsplit('/').next().unwrap();
        let units: Vec<u16> = leaf.encode_utf16().collect();
        let length = (std::mem::offset_of!(FILE_RENAME_INFORMATION, FileName) + units.len() * 2)
            .max(std::mem::size_of::<FILE_RENAME_INFORMATION>());
        let mut storage = vec![0u64; length.div_ceil(8)];
        let info = storage.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();
        unsafe {
            (*info).Anonymous.Flags = FILE_RENAME_SUPPRESS_PIN_STATE_INHERITANCE;
            (*info).RootDirectory = self.parent.as_raw_handle().cast();
            (*info).FileNameLength = (units.len() * 2) as u32;
            std::ptr::copy_nonoverlapping(
                units.as_ptr(),
                (*info).FileName.as_mut_ptr(),
                units.len(),
            );
        }
        let mut io = IO_STATUS_BLOCK::default();
        let status = unsafe {
            NtSetInformationFile(
                source._source_handle.as_raw_handle().cast(),
                &mut io,
                info.cast(),
                length as u32,
                FileRenameInformationEx,
            )
        };
        if status < 0 {
            let error =
                std::io::Error::from_raw_os_error(unsafe { RtlNtStatusToDosError(status) } as i32);
            return Err(if error.kind() == std::io::ErrorKind::AlreadyExists {
                conflict("anchored destination occupied; both objects retained")
            } else {
                NamespacePathError::Retry(error.into())
            });
        }
        source.source.relative_path = target.to_owned();
        Ok(())
    }
    pub(crate) fn cleanup(&mut self) -> GuardResult<()> {
        self.validate()?;
        if self.weak {
            let leaf = self.parent_path.rsplit('/').next().unwrap();
            let strong = open_relative(
                &self.held[self.parent_of_b],
                leaf,
                FILE_READ_ATTRIBUTES,
                FILE_SHARE_READ,
                true,
            )?;
            if local_file_identity(&strong).map_err(NamespacePathError::Retry)?
                != self.parent_identity
                || final_handle_name(&strong)? != final_handle_name(&self.parent)?
            {
                return Err(conflict("target parent changed before strengthening"));
            }
            self.parent = strong;
            self.weak = false;
        }
        self.validate()?;
        let anchor = self
            .anchor
            .as_ref()
            .ok_or_else(|| conflict("no positive directory origin cleanup capability"))?;
        if !directory_is_empty(anchor)? {
            return Err(conflict(
                "directory origin contains a user child; nonrecursive cleanup refused",
            ));
        }
        let disposition = FILE_DISPOSITION_INFO_EX {
            Flags: FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
        };
        let ok = unsafe {
            SetFileInformationByHandle(
                anchor.as_raw_handle().cast(),
                FileDispositionInfoEx,
                (&disposition as *const FILE_DISPOSITION_INFO_EX).cast(),
                std::mem::size_of_val(&disposition) as u32,
            )
        };
        if ok == 0 {
            let error = std::io::Error::last_os_error();
            return Err(if error.raw_os_error() == Some(145) {
                conflict("late user child prevents directory origin cleanup")
            } else {
                NamespacePathError::Retry(error.into())
            });
        }
        drop(self.anchor.take());
        Ok(())
    }
    pub(crate) fn confirm_cleaned(&self) -> GuardResult<()> {
        self.validate()?;
        let leaf = self.relative.rsplit('/').next().unwrap();
        match open_relative(
            &self.parent,
            leaf,
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            false,
        ) {
            Ok(_) => Err(conflict(
                "directory origin name reappeared after positive cleanup receipt",
            )),
            Err(NamespacePathError::Retry(error))
                if error
                    .chain()
                    .filter_map(|e| e.downcast_ref::<std::io::Error>())
                    .any(|e| e.kind() == std::io::ErrorKind::NotFound) =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}
fn conflict(reason: impl Into<String>) -> NamespacePathError {
    NamespacePathError::Conflict(reason.into())
}
