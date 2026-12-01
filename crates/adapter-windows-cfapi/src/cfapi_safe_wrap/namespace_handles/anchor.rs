//! A named, exclusively held directory keeps its parent nonempty during the
//! narrowly scoped write-sharing window required by a native cross-parent move.
use super::*;
use windows_sys::Wdk::Storage::FileSystem::{
    FILE_RENAME_SUPPRESS_PIN_STATE_INHERITANCE, FileRenameInformationEx,
};

#[derive(Debug)]
pub(super) struct DirectoryOrigin {
    root: PathBuf,
    pub(super) parent: usize,
    pub(super) selector: ParentSelector,
    relative: String,
    nonce: uuid::Uuid,
    key: String,
    anchor: Option<File>,
    parent_identity: (u32, u64),
    anchor_identity: Option<(u32, u64)>,
}

#[derive(Debug)]
pub(super) enum ParentSelector {
    Root,
    Relative(String),
}
impl DirectoryOrigin {
    fn prepare(
        root: &Path,
        relative: &str,
        nonce: uuid::Uuid,
        key: &str,
        expected_parent: Option<(u32, u64)>,
        parents: &mut ParentSet,
    ) -> GuardResult<Self> {
        let relative = checked_relative_path(relative).map_err(|e| conflict(e.to_string()))?;
        if nonce.is_nil() || key.is_empty() || key.len() > 512 {
            return Err(conflict("invalid directory origin ownership"));
        }
        let (parent, _) = parents.open_parent(&relative)?;
        let selector = match relative.rsplit_once('/') {
            Some((path, _)) => ParentSelector::Relative(path.into()),
            None => ParentSelector::Root,
        };
        let parent_identity = parents.identity(parent);
        if expected_parent.is_some_and(|expected| expected != parent_identity) {
            return Err(conflict("frozen target parent physical identity changed"));
        }
        Ok(Self {
            root: root.into(),
            parent,
            selector,
            relative,
            nonce,
            key: key.into(),
            anchor: None,
            parent_identity,
            anchor_identity: None,
        })
    }
    pub(super) fn is_live(&self) -> bool {
        self.anchor.is_some()
    }
    pub(crate) fn anchor_identity(&self) -> Option<(u32, u64)> {
        self.anchor_identity
    }
    fn open(&mut self, parents: &ParentSet, mode: StageOpen<'_>) -> GuardResult<()> {
        let create = matches!(mode, StageOpen::Create(_));
        let ea = super::projection::origin_ea(self.nonce, &self.key)?;
        let leaf = self.relative.rsplit('/').next().expect("checked path");
        let anchor = open_relative_with_ea(
            &parents[self.parent],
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
        self.validate(parents)?;
        if !directory_is_empty(self.anchor.as_ref().expect("opened"))? {
            return Err(conflict("directory origin contains a user child; retained"));
        }
        Ok(())
    }
    pub(super) fn validate(&self, parents: &ParentSet) -> GuardResult<()> {
        check_reparse(&parents[self.parent], true)?;
        if local_file_identity(&parents[self.parent]).map_err(NamespacePathError::Retry)?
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
                final_handle_name(&parents[self.parent])?.trim_end_matches('\\'),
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
    fn rename(&self, parents: &ParentSet, source: &File, target: &str) -> GuardResult<()> {
        self.validate(parents)?;
        let leaf = target.rsplit('/').next().unwrap();
        let units: Vec<u16> = leaf.encode_utf16().collect();
        let length = (std::mem::offset_of!(FILE_RENAME_INFORMATION, FileName) + units.len() * 2)
            .max(std::mem::size_of::<FILE_RENAME_INFORMATION>());
        let mut storage = vec![0u64; length.div_ceil(8)];
        let info = storage.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();
        unsafe {
            (*info).Anonymous.Flags = FILE_RENAME_SUPPRESS_PIN_STATE_INHERITANCE;
            (*info).RootDirectory = parents[self.parent].as_raw_handle().cast();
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
                source.as_raw_handle().cast(),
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
        Ok(())
    }
    fn cleanup(&mut self, parents: &ParentSet) -> GuardResult<()> {
        self.validate(parents)?;
        if parents.is_weak(self.parent) {
            return Err(conflict("anchor cleanup requires restored strong parent"));
        }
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
    fn confirm_cleaned(&self, parents: &ParentSet) -> GuardResult<()> {
        self.validate(parents)?;
        let leaf = self.relative.rsplit('/').next().unwrap();
        match open_relative(
            &parents[self.parent],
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
/// Owns the verified file, complete deduplicated ancestry and directory origin.
/// Every source method sees the same anchor-aware ParentSet during weak sharing.
pub(crate) struct AnchoredMoveGuard {
    source: NamespacePathGuard,
    parent: usize,
}
impl AnchoredMoveGuard {
    pub(crate) fn prepare(
        root: &Path,
        mut source: NamespacePathGuard,
        path: &str,
        nonce: uuid::Uuid,
        key: &str,
        expected: Option<(u32, u64)>,
    ) -> GuardResult<Self> {
        source.revalidate_ancestry()?;
        let origin = DirectoryOrigin::prepare(root, path, nonce, key, expected, &mut source._held)?;
        let parent = origin.parent;
        source._held.origin = Some(origin);
        source.revalidate_ancestry()?;
        Ok(Self { source, parent })
    }
    pub(crate) fn source(&self) -> &NamespacePathGuard {
        &self.source
    }
    pub(crate) fn source_mut(&mut self) -> &mut NamespacePathGuard {
        &mut self.source
    }
    pub(crate) fn parent_identity(&self) -> (u32, u64) {
        self.source._held.identity(self.parent)
    }
    pub(crate) fn anchor_identity(&self) -> Option<(u32, u64)> {
        self.source
            ._held
            .origin
            .as_ref()
            .and_then(|origin| origin.anchor_identity())
    }
    pub(crate) fn open(&mut self, mode: StageOpen<'_>) -> GuardResult<()> {
        self.source
            ._held
            .with_origin(|origin, parents| origin.open(parents, mode))
    }
    pub(crate) fn allow_rename(&mut self) -> GuardResult<()> {
        self.source._held.allow_rename()
    }
    pub(crate) fn rename(&mut self, target: &str) -> GuardResult<()> {
        self.source.revalidate_ancestry()?;
        let target = checked_relative_path(target).map_err(|e| conflict(e.to_string()))?;
        let origin = self.source._held.origin.as_ref().expect("prepared");
        let target_selector = target.rsplit_once('/').map(|(parent, _)| parent);
        let matches = match &origin.selector {
            ParentSelector::Root => target_selector.is_none(),
            ParentSelector::Relative(path) => target_selector == Some(path.as_str()),
        };
        if !matches
            || !self.source._held.is_weak(self.parent)
            || !self.source.exclusive
            || !self.source.metadata_write
            || self.source.source.is_dir
        {
            return Err(conflict("invalid anchored rename capability"));
        }
        origin.rename(&self.source._held, &self.source._source_handle, &target)?;
        self.source.source.relative_path = target;
        self.source.parent_index = self.parent;
        Ok(())
    }
    pub(crate) fn cleanup(&mut self) -> GuardResult<()> {
        self.source._held.strengthen()?;
        self.source
            ._held
            .with_origin(|origin, parents| origin.cleanup(parents))
    }
    pub(crate) fn confirm_cleaned(&self) -> GuardResult<()> {
        self.source.revalidate_ancestry()?;
        self.source
            ._held
            .origin
            .as_ref()
            .expect("prepared")
            .confirm_cleaned(&self.source._held)
    }
    #[cfg(test)]
    pub(super) fn parent_handle(&self) -> &File {
        &self.source._held[self.parent]
    }
    #[cfg(test)]
    pub(super) fn anchor_handle(&self) -> &File {
        self.source
            ._held
            .origin
            .as_ref()
            .unwrap()
            .anchor
            .as_ref()
            .unwrap()
    }
}

fn conflict(reason: impl Into<String>) -> NamespacePathError {
    NamespacePathError::Conflict(reason.into())
}
