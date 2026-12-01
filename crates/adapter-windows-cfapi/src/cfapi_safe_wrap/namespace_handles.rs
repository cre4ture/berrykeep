//! Held namespace capabilities; metadata acquisition precedes authorized data access.
//! Acquisition performs no namespace mutation and is not content authorization.
use super::{file_attribute_tag_info, local_file_identity};
use crate::placeholder_metadata::source_proof::PhysicalSourceProof;
use crate::placeholder_metadata::source_proof::checked_relative_path;
use std::fs::File;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::path::{Component, Path, PathBuf, Prefix};
use windows_sys::Wdk::Foundation::OBJECT_ATTRIBUTES;
use windows_sys::Wdk::Storage::FileSystem::{
    FILE_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_FOR_BACKUP_INTENT, FILE_OPEN_REPARSE_POINT,
    FILE_RENAME_INFORMATION, FILE_SYNCHRONOUS_IO_NONALERT, FileRenameInformation, NtCreateFile,
    NtSetInformationFile,
};
use windows_sys::Win32::Foundation::{
    HANDLE, INVALID_HANDLE_VALUE, OBJ_CASE_INSENSITIVE, RtlNtStatusToDosError, UNICODE_STRING,
};
use windows_sys::Win32::Storage::FileSystem::*;
use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;
use windows_sys::Win32::System::SystemServices::IO_REPARSE_TAG_CLOUD;
mod anchor;
mod parents;
use parents::ParentSet;
#[cfg(test)]
pub(crate) use parents::ParentTransition;
mod projection;
mod warm;
pub(crate) use anchor::AnchoredMoveGuard;
pub(crate) use projection::{OwnedStage, StageOpen};

pub(crate) struct HeldNamespaceParents {
    _held: ParentSet,
}

#[derive(Debug)]
pub enum NamespacePathError {
    Conflict(String),
    Retry(anyhow::Error),
}

impl std::fmt::Display for NamespacePathError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Conflict(reason) => write!(formatter, "namespace path conflict: {reason}"),
            Self::Retry(error) => {
                write!(formatter, "namespace path inspection deferred: {error:#}")
            }
        }
    }
}
impl std::error::Error for NamespacePathError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Retry(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

type GuardResult<T> = Result<T, NamespacePathError>;

#[derive(Debug)]
/// Metadata-only acquisition keeps physical ancestry/source stable against
/// ordinary write/delete opens. Exclusive effect methods additionally require
/// the caller's durable intent/progress, fresh content policy and FETCH exclusion.
/// Destination parents must already exist.
pub struct NamespacePathGuard {
    source: PhysicalSourceProof,
    target_alias: bool,
    exclusive: bool,
    metadata_write: bool,
    directory_listing: bool,
    root_index: usize,
    parent_index: usize,
    warm_verified: Option<String>,
    // Close the source before releasing its containing directories.
    _source_handle: File,
    _held: ParentSet,
}

impl NamespacePathGuard {
    pub fn open(
        root: &Path,
        source: &PhysicalSourceProof,
        target: Option<&str>,
    ) -> GuardResult<Self> {
        Self::acquire(root, source, target, false, false, false)
    }

    pub(crate) fn open_for_delete(root: &Path, source: &PhysicalSourceProof) -> GuardResult<Self> {
        Self::acquire(root, source, None, true, false, false)
    }

    pub(crate) fn open_for_empty_directory_delete(
        root: &Path,
        source: &PhysicalSourceProof,
    ) -> GuardResult<Self> {
        if !source.is_dir {
            return Err(NamespacePathError::Conflict(
                "empty-directory deletion requires a directory source".into(),
            ));
        }
        Self::acquire(root, source, None, true, false, true)
    }

    pub(crate) fn open_for_move(
        root: &Path,
        source: &PhysicalSourceProof,
        target: Option<&str>,
    ) -> GuardResult<Self> {
        if let Some(target) = target
            && source
                .relative_path
                .rsplit_once('/')
                .map(|(parent, _)| parent)
                != target.rsplit_once('/').map(|(parent, _)| parent)
        {
            return Err(NamespacePathError::Conflict(
                "cross-directory move needs a separate staged projection capability".into(),
            ));
        }
        Self::acquire(root, source, target, true, true, false)
    }

    fn acquire(
        root: &Path,
        source: &PhysicalSourceProof,
        target: Option<&str>,
        exclusive: bool,
        metadata_write: bool,
        directory_listing: bool,
    ) -> GuardResult<Self> {
        let source_path = checked_relative_path(&source.relative_path)
            .map_err(|error| NamespacePathError::Conflict(error.to_string()))?;
        let target_path = target
            .map(checked_relative_path)
            .transpose()
            .map_err(|error| NamespacePathError::Conflict(error.to_string()))?;
        let mut held = ParentSet::acquire(root)?;
        let root_index = held.root;
        let (parent, leaf) = held.open_parent(&source_path)?;
        let source_handle = open_relative(
            &held[parent],
            &leaf,
            FILE_READ_ATTRIBUTES
                | DELETE
                | if directory_listing {
                    FILE_LIST_DIRECTORY
                } else {
                    0
                }
                | if metadata_write {
                    WRITE_DAC | FILE_WRITE_ATTRIBUTES
                } else {
                    0
                },
            if exclusive { 0 } else { FILE_SHARE_READ },
            directory_listing,
        )?;
        check_reparse(&source_handle, directory_listing)?;
        let fresh = PhysicalSourceProof::capture_from_handle(root, &source_path, &source_handle)
            .map_err(NamespacePathError::Retry)?
            .ok_or_else(|| {
                NamespacePathError::Conflict("source is no longer a bound placeholder".into())
            })?;
        if !source.same_binding(&fresh) {
            return Err(NamespacePathError::Conflict(
                "source physical or namespace identity changed".into(),
            ));
        }
        if exclusive {
            let root_name = final_handle_name(&held[root_index])?;
            let source_name = final_handle_name(&source_handle)?;
            let expected = format!(
                "{}\\{}",
                root_name.trim_end_matches('\\'),
                source_path.replace('/', "\\")
            );
            if source_name != expected {
                return Err(NamespacePathError::Conflict(
                    "actual source spelling/ancestry changed since provider intent was frozen"
                        .into(),
                ));
            }
        }
        let mut target_alias = false;
        if let Some(target) = target_path {
            // The exclusive source cannot be reopened even for attributes. A
            // case alias is proven by the exact parent and case-insensitive leaf;
            // it is never removed or replaced by the executor.
            let case_alias = source_path.eq_ignore_ascii_case(&target);
            if case_alias {
                target_alias = true;
            } else {
                let (parent, leaf) = held.open_parent(&target)?;
                match open_relative(
                    &held[parent],
                    &leaf,
                    FILE_READ_ATTRIBUTES,
                    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                    false,
                ) {
                    Ok(target_handle) => {
                        check_reparse(&target_handle, false)?;
                        let target_id = local_file_identity(&target_handle)
                            .map_err(NamespacePathError::Retry)?;
                        if target_id != fresh.physical_identity {
                            return Err(NamespacePathError::Conflict(
                                "target already belongs to another local object".into(),
                            ));
                        }
                        target_alias = true;
                    }
                    Err(NamespacePathError::Retry(error))
                        if error.chain().any(|cause| {
                            cause
                                .downcast_ref::<std::io::Error>()
                                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                        }) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(Self {
            source: fresh,
            target_alias,
            exclusive,
            metadata_write,
            directory_listing,
            root_index,
            parent_index: parent,
            warm_verified: None,
            _source_handle: source_handle,
            _held: held,
        })
    }

    /// Metadata observed at acquisition, not a continuously quiesced cache:
    /// readers/FETCH_DATA can still hydrate while this read-only guard is held.
    pub fn source_proof(&self) -> &PhysicalSourceProof {
        &self.source
    }
    /// Physical identity equality is never authority to remove the destination.
    pub fn target_aliases_source(&self) -> bool {
        self.target_alias
    }

    pub fn revalidate_ancestry(&self) -> GuardResult<()> {
        self._held.validate()?;
        if self.exclusive {
            let expected = format!(
                "{}\\{}",
                self._held.name(self.parent_index).trim_end_matches('\\'),
                self.source
                    .relative_path
                    .rsplit('/')
                    .next()
                    .expect("checked source path")
            );
            if final_handle_name(&self._source_handle)? != expected {
                return Err(NamespacePathError::Conflict(
                    "held source no longer has its exact parent/name binding".into(),
                ));
            }
        }
        Ok(())
    }

    /// Native simple-leaf rename is relative to the held source's parent. No
    /// destination root handle, replacing flag, or path-based final lookup.
    pub(crate) fn rename_same_parent(&mut self, target: &str) -> GuardResult<()> {
        let target = checked_relative_path(target)
            .map_err(|e| NamespacePathError::Conflict(e.to_string()))?;
        if !self.exclusive
            || self.source.is_dir
            || self.source.relative_path.rsplit_once('/').map(|(p, _)| p)
                != target.rsplit_once('/').map(|(p, _)| p)
        {
            return Err(NamespacePathError::Conflict(
                "rename requires exclusive same-parent file capability".into(),
            ));
        }
        self.revalidate_ancestry()?;
        rename_file_handle(&self._source_handle, &target)?;
        self.source.relative_path = target;
        Ok(())
    }

    pub(crate) fn refresh_proof(&self, root: &Path) -> GuardResult<PhysicalSourceProof> {
        PhysicalSourceProof::capture_from_handle(
            root,
            &self.source.relative_path,
            &self._source_handle,
        )
        .map_err(NamespacePathError::Retry)?
        .ok_or_else(|| {
            NamespacePathError::Conflict("moved source lost its placeholder binding".into())
        })
    }

    /// Caller owns the immutable origin, FETCH exclusion and exclusive source.
    /// WRITE_DAC supplies metadata capability without requesting file data.
    pub(crate) fn bind_moved_file(
        &self,
        identity: &crate::helpers::PlaceholderFileIdentity,
        size: u64,
    ) -> GuardResult<()> {
        if !self.exclusive || !self.metadata_write || self.source.is_dir {
            return Err(NamespacePathError::Conflict(
                "metadata rebinding requires exclusive file move capability".into(),
            ));
        }
        self.revalidate_ancestry()?;
        bind_cold_file(&self._source_handle, identity, size)
    }

    /// Retain both source ancestry and target capabilities until journal/RAM publication.
    pub(crate) fn delete_retaining_parents(self) -> GuardResult<HeldNamespaceParents> {
        if !self.exclusive || self.source.is_dir {
            return Err(NamespacePathError::Conflict(
                "file deletion requires exclusive file capability".into(),
            ));
        }
        self.unlink_retaining_parents()
    }

    /// Enumerate the exclusive directory handle, then issue a native empty-only
    /// disposition. The kernel emptiness check is final even if a child races
    /// the enumeration. No child is opened, hydrated, or recursively removed.
    #[cfg(test)]
    pub(crate) fn delete_empty_directory(self) -> GuardResult<()> {
        drop(self.delete_empty_directory_retaining_parents()?);
        Ok(())
    }

    pub(crate) fn delete_empty_directory_retaining_parents(
        self,
    ) -> GuardResult<HeldNamespaceParents> {
        if !self.exclusive || !self.directory_listing || !self.source.is_dir {
            return Err(NamespacePathError::Conflict(
                "directory deletion requires exclusive listing capability".into(),
            ));
        }
        self.revalidate_ancestry()?;
        if !directory_is_empty(&self._source_handle)? {
            return Err(NamespacePathError::Conflict(
                "directory has local children; nonrecursive deletion refused".into(),
            ));
        }
        self.unlink_retaining_parents()
    }

    fn unlink_retaining_parents(self) -> GuardResult<HeldNamespaceParents> {
        self.revalidate_ancestry()?;
        let info = FILE_DISPOSITION_INFO_EX {
            Flags: FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
        };
        let ok = unsafe {
            SetFileInformationByHandle(
                self._source_handle.as_raw_handle().cast(),
                FileDispositionInfoEx,
                &info as *const _ as *const _,
                std::mem::size_of_val(&info) as u32,
            )
        };
        if ok == 0 {
            let error = std::io::Error::last_os_error();
            return Err(
                if error.raw_os_error()
                    == Some(windows_sys::Win32::Foundation::ERROR_DIR_NOT_EMPTY as i32)
                {
                    NamespacePathError::Conflict(
                        "directory acquired a child before deletion; contents retained".into(),
                    )
                } else {
                    NamespacePathError::Retry(error.into())
                },
            );
        }
        drop(self._source_handle);
        Ok(HeldNamespaceParents { _held: self._held })
    }
    /// Consumes the exclusive source handle, retaining its protected ancestry
    /// until the delete disposition has been committed by closing that handle.
    /// The caller must checkpoint durable origin and exclude queued FETCH_DATA first.
    #[cfg(test)]
    pub(crate) fn delete_file(self) -> GuardResult<()> {
        self.delete_file_observing(|| {})
    }

    #[cfg(test)]
    fn delete_file_observing(self, source_closed: impl FnOnce()) -> GuardResult<()> {
        let parents = self.delete_retaining_parents()?;
        source_closed();
        drop(parents);
        Ok(())
    }

    /// A missing pathname is not a delete receipt. A by-ID metadata probe also
    /// finds a source moved outside this walk, or moved concurrently with it.
    pub(crate) fn physical_identity_exists(root: &Path, identity: (u32, u64)) -> GuardResult<bool> {
        let (held, root_index) = open_root(root)?;
        if local_file_identity(&held[root_index])
            .map_err(NamespacePathError::Retry)?
            .0
            != identity.0
        {
            return Err(NamespacePathError::Conflict(
                "source volume identity changed".into(),
            ));
        }
        let mut file_id = identity.1;
        let name = UNICODE_STRING {
            Length: 8,
            MaximumLength: 8,
            Buffer: (&mut file_id as *mut u64).cast(),
        };
        let attributes = OBJECT_ATTRIBUTES {
            Length: std::mem::size_of::<OBJECT_ATTRIBUTES>() as u32,
            RootDirectory: held[root_index].as_raw_handle().cast(),
            ObjectName: &name,
            ..Default::default()
        };
        let mut raw: HANDLE = std::ptr::null_mut();
        let mut io = IO_STATUS_BLOCK::default();
        let status = unsafe {
            NtCreateFile(
                &mut raw,
                FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                &attributes,
                &mut io,
                std::ptr::null(),
                0,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                FILE_OPEN,
                windows_sys::Wdk::Storage::FileSystem::FILE_OPEN_BY_FILE_ID
                    | FILE_OPEN_REPARSE_POINT
                    | FILE_OPEN_FOR_BACKUP_INTENT
                    | FILE_SYNCHRONOUS_IO_NONALERT,
                std::ptr::null(),
                0,
            )
        };
        if status < 0 {
            let error =
                std::io::Error::from_raw_os_error(unsafe { RtlNtStatusToDosError(status) } as i32);
            if error.kind() == std::io::ErrorKind::NotFound {
                return Ok(false);
            }
            return Err(NamespacePathError::Retry(anyhow::anyhow!(
                "physical source probe status=0x{:08x}: {error}",
                status as u32
            )));
        }
        drop(unsafe { File::from_raw_handle(raw.cast()) });
        Ok(true)
    }
}

fn directory_is_empty(directory: &File) -> GuardResult<bool> {
    // Aligned native records. Querying a directory never reads its children's
    // content. Errors or malformed records cannot establish absence authority.
    let mut buffer = vec![0u64; 8192];
    let mut restart = true;
    loop {
        let ok = unsafe {
            GetFileInformationByHandleEx(
                directory.as_raw_handle().cast(),
                if restart {
                    FileIdBothDirectoryRestartInfo
                } else {
                    FileIdBothDirectoryInfo
                },
                buffer.as_mut_ptr().cast(),
                (buffer.len() * 8) as u32,
            )
        };
        restart = false;
        if ok == 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error()
                == Some(windows_sys::Win32::Foundation::ERROR_NO_MORE_FILES as i32)
            {
                return Ok(true);
            }
            return Err(NamespacePathError::Retry(error.into()));
        }
        let bytes = buffer.len() * 8;
        let name_offset = std::mem::offset_of!(FILE_ID_BOTH_DIR_INFO, FileName);
        let mut offset = 0usize;
        loop {
            if offset + std::mem::size_of::<FILE_ID_BOTH_DIR_INFO>() > bytes {
                return Err(NamespacePathError::Retry(anyhow::anyhow!(
                    "invalid directory enumeration record"
                )));
            }
            let record = unsafe {
                &*buffer
                    .as_ptr()
                    .cast::<u8>()
                    .add(offset)
                    .cast::<FILE_ID_BOTH_DIR_INFO>()
            };
            let length = record.FileNameLength as usize;
            if length == 0 || !length.is_multiple_of(2) || offset + name_offset + length > bytes {
                return Err(NamespacePathError::Retry(anyhow::anyhow!(
                    "invalid directory enumeration name"
                )));
            }
            let name = unsafe { std::slice::from_raw_parts(record.FileName.as_ptr(), length / 2) };
            if name != [b'.' as u16] && name != [b'.' as u16, b'.' as u16] {
                return Ok(false);
            }
            let next = record.NextEntryOffset as usize;
            if next == 0 {
                break;
            }
            if next < name_offset + length || !next.is_multiple_of(8) || next > bytes - offset {
                return Err(NamespacePathError::Retry(anyhow::anyhow!(
                    "invalid directory enumeration offset"
                )));
            }
            offset += next;
        }
    }
}

fn open_root(root: &Path) -> GuardResult<(Vec<File>, usize)> {
    let mut components = root.components();
    let volume = match components.next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => {
                PathBuf::from(format!("{}:\\", char::from(drive)))
            }
            Prefix::UNC(server, share) | Prefix::VerbatimUNC(server, share) => {
                PathBuf::from(format!(
                    "\\\\{}\\{}\\",
                    server.to_string_lossy(),
                    share.to_string_lossy()
                ))
            }
            _ => {
                return Err(NamespacePathError::Conflict(
                    "unsupported root namespace".into(),
                ));
            }
        },
        _ => {
            return Err(NamespacePathError::Conflict(
                "namespace root must be absolute".into(),
            ));
        }
    };
    if components.next() != Some(Component::RootDir) {
        return Err(NamespacePathError::Conflict(
            "namespace root must be absolute".into(),
        ));
    }
    let path = crate::helpers::utf16_verbatim_path(&volume);
    let raw = unsafe {
        CreateFileW(
            path.as_ptr(),
            FILE_READ_ATTRIBUTES | FILE_TRAVERSE | SYNCHRONIZE,
            FILE_SHARE_READ,
            std::ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            std::ptr::null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(NamespacePathError::Retry(
            std::io::Error::last_os_error().into(),
        ));
    }
    let mut held = vec![unsafe { File::from_raw_handle(raw.cast()) }];
    check_reparse(&held[0], true)?;
    for component in components {
        let Component::Normal(component) = component else {
            return Err(NamespacePathError::Conflict(
                "invalid namespace root component".into(),
            ));
        };
        let name = component
            .to_str()
            .ok_or_else(|| NamespacePathError::Conflict("non-Unicode root component".into()))?;
        checked_relative_path(name)
            .map_err(|error| NamespacePathError::Conflict(error.to_string()))?;
        let file = open_relative(
            held.last().expect("volume is held"),
            name,
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ,
            true,
        )?;
        check_reparse(&file, true)?;
        held.push(file);
    }
    let root_index = held.len() - 1;
    Ok((held, root_index))
}

pub(crate) fn final_handle_name(file: &File) -> GuardResult<String> {
    final_handle_name_with_flags(file, 0)
}

pub(crate) fn nt_handle_name(file: &File) -> GuardResult<String> {
    final_handle_name_with_flags(file, VOLUME_NAME_NT)
}

fn final_handle_name_with_flags(file: &File, flags: u32) -> GuardResult<String> {
    let mut buffer = vec![0u16; 512];
    loop {
        let length = unsafe {
            GetFinalPathNameByHandleW(
                file.as_raw_handle().cast(),
                buffer.as_mut_ptr(),
                buffer.len() as u32,
                flags,
            )
        };
        if length == 0 {
            return Err(NamespacePathError::Retry(
                std::io::Error::last_os_error().into(),
            ));
        }
        if length as usize >= buffer.len() {
            buffer.resize(length as usize + 1, 0);
            continue;
        }
        return String::from_utf16(&buffer[..length as usize]).map_err(|error| {
            NamespacePathError::Conflict(format!("non-Unicode source handle name: {error}"))
        });
    }
}

fn open_parent(held: &mut Vec<File>, root: usize, path: &str) -> GuardResult<(usize, String)> {
    let mut components = path.split('/').peekable();
    let mut parent = root;
    while let Some(component) = components.next() {
        if components.peek().is_none() {
            return Ok((parent, component.into()));
        }
        let file = open_relative(
            &held[parent],
            component,
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ,
            true,
        )?;
        check_reparse(&file, true)?;
        held.push(file);
        parent = held.len() - 1;
    }
    Err(NamespacePathError::Conflict("empty namespace path".into()))
}

fn open_relative(
    parent: &File,
    component: &str,
    access: u32,
    sharing: u32,
    directory: bool,
) -> GuardResult<File> {
    open_relative_with_ea(parent, component, access, sharing, directory, None)
}

fn open_relative_with_ea(
    parent: &File,
    component: &str,
    access: u32,
    sharing: u32,
    directory: bool,
    creation_ea: Option<&[u8]>,
) -> GuardResult<File> {
    // A single component plus OPEN_REPARSE_POINT prevents unchecked intermediate resolution.
    if component.contains(['/', '\\', ':', '\0']) {
        return Err(NamespacePathError::Conflict(
            "invalid relative component".into(),
        ));
    }
    let mut name_units: Vec<u16> = std::ffi::OsStr::new(component).encode_wide().collect();
    let bytes = name_units
        .len()
        .checked_mul(2)
        .and_then(|bytes| u16::try_from(bytes).ok())
        .ok_or_else(|| NamespacePathError::Conflict("namespace component too long".into()))?;
    let name = UNICODE_STRING {
        Length: bytes,
        MaximumLength: bytes,
        Buffer: name_units.as_mut_ptr(),
    };
    let attributes = OBJECT_ATTRIBUTES {
        Length: std::mem::size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: parent.as_raw_handle().cast(),
        ObjectName: &name,
        Attributes: OBJ_CASE_INSENSITIVE,
        ..Default::default()
    };
    let mut status = IO_STATUS_BLOCK::default();
    let mut raw: HANDLE = std::ptr::null_mut();
    // Attributes-only handles do not enforce directory sharing exclusions.
    // TRAVERSE activates that accounting without FILE_READ_DATA/listing rights.
    // This read-only capability excludes ancestor WRITE as well as DELETE;
    // a later mutation capability must prove its own compatible native semantics.
    let result = unsafe {
        NtCreateFile(
            &mut raw,
            access | SYNCHRONIZE | if directory { FILE_TRAVERSE } else { 0 },
            &attributes,
            &mut status,
            std::ptr::null(),
            0,
            sharing,
            if creation_ea.is_some() {
                windows_sys::Wdk::Storage::FileSystem::FILE_CREATE
            } else {
                FILE_OPEN
            },
            FILE_OPEN_REPARSE_POINT
                | FILE_OPEN_FOR_BACKUP_INTENT
                | FILE_SYNCHRONOUS_IO_NONALERT
                | if directory { FILE_DIRECTORY_FILE } else { 0 },
            creation_ea.map_or(std::ptr::null(), |ea| ea.as_ptr().cast()),
            creation_ea.map_or(0, |ea| ea.len() as u32),
        )
    };
    if result < 0 {
        let error =
            std::io::Error::from_raw_os_error(unsafe { RtlNtStatusToDosError(result) } as i32);
        if directory
            && error.raw_os_error() == Some(windows_sys::Win32::Foundation::ERROR_DIRECTORY as i32)
        {
            return Err(NamespacePathError::Conflict(
                "required ancestor was replaced by an ordinary file".into(),
            ));
        }
        return Err(NamespacePathError::Retry(error.into()));
    }
    Ok(unsafe { File::from_raw_handle(raw.cast()) })
}

fn check_reparse(file: &File, directory: bool) -> GuardResult<()> {
    let info = file_attribute_tag_info(file).map_err(NamespacePathError::Retry)?;
    if directory && info.FileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0 {
        return Err(NamespacePathError::Conflict(
            "ancestor is no longer a directory".into(),
        ));
    }
    if info.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 && !cloud_tag(info.ReparseTag) {
        return Err(NamespacePathError::Conflict(format!(
            "redirecting or unknown reparse tag 0x{:08x}",
            info.ReparseTag
        )));
    }
    Ok(())
}

fn cloud_tag(tag: u32) -> bool {
    tag & !0x0000_f000 == IO_REPARSE_TAG_CLOUD
}

#[cfg(test)]
pub(crate) mod tests;

fn rename_file_handle(file: &File, target: &str) -> GuardResult<()> {
    let leaf = target.rsplit('/').next().expect("checked target path");
    let units: Vec<u16> = leaf.encode_utf16().collect();
    let offset = std::mem::offset_of!(FILE_RENAME_INFORMATION, FileName);
    let length = (offset + units.len() * 2).max(std::mem::size_of::<FILE_RENAME_INFORMATION>());
    // Aligned storage for the variable-length native structure.
    let mut storage = vec![0u64; length.div_ceil(8)];
    let info = storage.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();
    unsafe {
        (*info).FileNameLength = (units.len() * 2) as u32;
        std::ptr::copy_nonoverlapping(units.as_ptr(), (*info).FileName.as_mut_ptr(), units.len());
    }
    let mut io = IO_STATUS_BLOCK::default();
    let status = unsafe {
        NtSetInformationFile(
            file.as_raw_handle().cast(),
            &mut io,
            info.cast(),
            length as u32,
            FileRenameInformation,
        )
    };
    if status < 0 {
        let error =
            std::io::Error::from_raw_os_error(unsafe { RtlNtStatusToDosError(status) } as i32);
        return Err(if error.kind() == std::io::ErrorKind::AlreadyExists {
            NamespacePathError::Conflict(
                "move destination already exists; both objects retained".into(),
            )
        } else {
            NamespacePathError::Retry(error.into())
        });
    }
    Ok(())
}

fn bind_cold_file(
    file: &File,
    identity: &crate::helpers::PlaceholderFileIdentity,
    size: u64,
) -> GuardResult<()> {
    use windows_sys::Win32::Storage::CloudFilters::*;
    let size = i64::try_from(size)
        .map_err(|_| NamespacePathError::Conflict("target size exceeds filesystem limit".into()))?;

    let raw = file.as_raw_handle().cast();
    // The only dirty transition permitted here is our receipt-proven rename.
    super::set_in_sync_state(raw, CF_IN_SYNC_STATE_IN_SYNC, None)
        .map_err(NamespacePathError::Retry)?;
    let metadata = CF_FS_METADATA {
        FileSize: size,
        BasicInfo: FILE_BASIC_INFO {
            LastWriteTime: identity
                .remote_modified_at_unix
                .and_then(crate::helpers::unix_seconds_to_windows_file_time)
                .unwrap_or(0),
            ..Default::default()
        },
    };
    super::update_placeholder(
        raw,
        Some(&metadata),
        &identity.encoded(),
        None,
        CF_UPDATE_FLAG_MARK_IN_SYNC | CF_UPDATE_FLAG_ALLOW_PARTIAL | CF_UPDATE_FLAG_DEHYDRATE,
    )
    .map_err(NamespacePathError::Retry)
}
