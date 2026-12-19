//! Read Explorer registration metadata and preserve IDs used by older clients.
//! Windows may return ERROR_NOT_FOUND from WinRT for a legacy ID even while
//! SyncRootManager still contains its registration. Never modify registry keys.
#![allow(unsafe_code)]

use anyhow::{Context, Result, bail, ensure};
use std::ffi::{OsStr, OsString};
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::path::{Component, Path, PathBuf, Prefix};
use std::ptr::{null, null_mut};
use widestring::{U16CStr, U16String};
use wincs::{SecurityId, SyncRootId, SyncRootIdBuilder};
use windows_sys::Win32::Foundation::{
    ERROR_BAD_NET_NAME, ERROR_BAD_NETPATH, ERROR_CONNECTION_UNAVAIL, ERROR_DEV_NOT_EXIST,
    ERROR_DEVICE_NOT_CONNECTED, ERROR_FILE_NOT_FOUND, ERROR_INSUFFICIENT_BUFFER,
    ERROR_INVALID_DRIVE, ERROR_NETWORK_UNREACHABLE, ERROR_NO_MORE_ITEMS, ERROR_NO_NETWORK,
    ERROR_NOT_READY, ERROR_PATH_NOT_FOUND, ERROR_SUCCESS, LocalFree,
};
use windows_sys::Win32::Globalization::{CSTR_EQUAL, CompareStringOrdinal};
use windows_sys::Win32::Security::{
    Authorization::ConvertSidToStringSidW, GetTokenInformation, TOKEN_USER, TokenUser,
};
use windows_sys::Win32::System::Registry::{
    HKEY, HKEY_LOCAL_MACHINE, KEY_READ, KEY_WOW64_64KEY, RRF_RT_REG_SZ, RegCloseKey, RegEnumKeyExW,
    RegGetValueW, RegOpenKeyExW, RegQueryInfoKeyW,
};

const SYNC_ROOT_MANAGER: &str =
    r"SOFTWARE\Microsoft\Windows\CurrentVersion\Explorer\SyncRootManager";

fn wide(value: impl AsRef<OsStr>) -> Vec<u16> {
    value.as_ref().encode_wide().chain([0]).collect()
}

/// TokenUser includes a variable-length SID after TOKEN_USER. Allocate the
/// entire requested buffer (with suitable alignment) rather than a TOKEN_USER alone.
pub(crate) fn current_user_sid() -> Result<U16String> {
    let token = -6isize as *mut std::ffi::c_void; // GetCurrentThreadEffectiveToken pseudo-handle
    let mut bytes = 0u32;
    let result = unsafe { GetTokenInformation(token, TokenUser, null_mut(), 0, &mut bytes) };
    let error = std::io::Error::last_os_error();
    ensure!(
        result == 0 && error.raw_os_error() == Some(ERROR_INSUFFICIENT_BUFFER as i32),
        "failed to size Windows token user buffer: {error}"
    );
    ensure!(
        bytes as usize >= std::mem::size_of::<TOKEN_USER>(),
        "short Windows token user buffer"
    );
    let mut buffer = vec![0usize; (bytes as usize).div_ceil(std::mem::size_of::<usize>())];
    let result = unsafe {
        GetTokenInformation(
            token,
            TokenUser,
            buffer.as_mut_ptr().cast(),
            bytes,
            &mut bytes,
        )
    };
    if result == 0 {
        return Err(std::io::Error::last_os_error()).context("failed to read Windows token user");
    }
    let user = unsafe { &*buffer.as_ptr().cast::<TOKEN_USER>() };
    let mut string_sid = null_mut();
    if unsafe { ConvertSidToStringSidW(user.User.Sid, &mut string_sid) } == 0 {
        return Err(std::io::Error::last_os_error()).context("failed to convert Windows user SID");
    }
    let sid = unsafe { U16CStr::from_ptr_str(string_sid).to_ustring() };
    unsafe {
        LocalFree(string_sid.cast());
    }
    Ok(sid)
}

fn build_id(sid: U16String, account: &str) -> Result<SyncRootId> {
    ensure!(
        !account.trim().is_empty() && !account.contains(['!', '\\', '\0']),
        "invalid sync root account ID"
    );
    Ok(SyncRootIdBuilder::new(U16String::from_str("BerryKeep"))
        .user_security_id(SecurityId::new_unchecked(sid))
        .account_name(U16String::from_str(account))
        .build()?)
}

pub(crate) fn new_id(account: &str) -> Result<SyncRootId> {
    build_id(current_user_sid()?, account)
}

struct RegistryKey(HKEY);
impl Drop for RegistryKey {
    fn drop(&mut self) {
        unsafe {
            RegCloseKey(self.0);
        }
    }
}

fn not_found(status: u32) -> bool {
    status == ERROR_FILE_NOT_FOUND || status == ERROR_PATH_NOT_FOUND
}

fn check(status: u32) -> Result<()> {
    if status == ERROR_SUCCESS {
        Ok(())
    } else {
        Err(std::io::Error::from_raw_os_error(status as i32).into())
    }
}

fn open(parent: HKEY, path: &str) -> Result<Option<RegistryKey>> {
    let mut key = null_mut();
    let status = unsafe {
        RegOpenKeyExW(
            parent,
            wide(path).as_ptr(),
            0,
            KEY_READ | KEY_WOW64_64KEY,
            &mut key,
        )
    };
    if not_found(status) {
        return Ok(None);
    }
    check(status).with_context(|| format!("failed to open registry key {path}"))?;
    Ok(Some(RegistryKey(key)))
}

pub(crate) fn is_registered(id: &SyncRootId) -> Result<bool> {
    let name = format!("{SYNC_ROOT_MANAGER}\\{}", id.as_hstring().to_string_lossy());
    Ok(open(HKEY_LOCAL_MACHINE, &name)?.is_some())
}

enum RegistryPath {
    Unverifiable,
    Shared,
    Owned(PathBuf),
}

fn user_path(key: &RegistryKey, sid: &U16String) -> Result<RegistryPath> {
    let Some(users) = open(key.0, "UserSyncRoots")? else {
        return Ok(RegistryPath::Unverifiable);
    };
    let sid = wide(OsString::from_wide(sid.as_slice()));
    let mut bytes = 0u32;
    let status = unsafe {
        RegGetValueW(
            users.0,
            null(),
            sid.as_ptr(),
            RRF_RT_REG_SZ,
            null_mut(),
            null_mut(),
            &mut bytes,
        )
    };
    if not_found(status) {
        return Ok(RegistryPath::Unverifiable);
    }
    check(status)?;
    let mut values = 0u32;
    check(unsafe {
        RegQueryInfoKeyW(
            users.0,
            null_mut(),
            null_mut(),
            null(),
            null_mut(),
            null_mut(),
            null_mut(),
            &mut values,
            null_mut(),
            null_mut(),
            null_mut(),
            null_mut(),
        )
    })?;
    if values > 1 {
        return Ok(RegistryPath::Shared);
    }
    ensure!(
        values == 1,
        "sync-root ownership changed during registry inspection"
    );
    let mut buffer = vec![0u16; (bytes as usize).div_ceil(2)];
    check(unsafe {
        RegGetValueW(
            users.0,
            null(),
            sid.as_ptr(),
            RRF_RT_REG_SZ,
            null_mut(),
            buffer.as_mut_ptr().cast(),
            &mut bytes,
        )
    })?;
    let end = buffer
        .iter()
        .position(|&ch| ch == 0)
        .unwrap_or(buffer.len());
    ensure!(end > 0, "empty sync-root registry path");
    Ok(RegistryPath::Owned(PathBuf::from(OsString::from_wide(
        &buffer[..end],
    ))))
}

/// Only known storage/network availability errors permit explicit shell-ID
/// recovery. In particular, access-denied and unrelated I/O errors are fatal.
fn is_unavailable_path(error: &std::io::Error) -> bool {
    matches!(
        error.raw_os_error().map(|code| code as u32),
        Some(
            ERROR_NOT_READY
                | ERROR_BAD_NETPATH
                | ERROR_BAD_NET_NAME
                | ERROR_DEV_NOT_EXIST
                | ERROR_DEVICE_NOT_CONNECTED
                | ERROR_INVALID_DRIVE
                | ERROR_CONNECTION_UNAVAIL
                | ERROR_NETWORK_UNREACHABLE
                | ERROR_NO_NETWORK
        )
    )
}

pub(crate) fn exists_for_unregister(
    result: std::io::Result<bool>,
    explicit_account: bool,
) -> Result<bool> {
    match result {
        Ok(exists) => Ok(exists),
        Err(error) if explicit_account && is_unavailable_path(&error) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Canonicalize the deepest existing ancestor, then append the missing suffix.
/// This expands 8.3 names even when the sync-root directory was already removed.
pub(crate) fn normalize_path(path: &Path) -> Result<PathBuf> {
    normalize_path_with(path, false, |ancestor| std::fs::canonicalize(ancestor))
}

fn normalize_path_with(
    path: &Path,
    allow_unavailable: bool,
    mut canonicalize: impl FnMut(&Path) -> std::io::Result<PathBuf>,
) -> Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let mut missing = Vec::new();
    let mut ancestor = absolute.as_path();
    loop {
        match canonicalize(ancestor) {
            Ok(mut canonical) => {
                for component in missing.into_iter().rev() {
                    canonical.push(component);
                }
                return Ok(canonical);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let (Some(name), Some(parent)) = (ancestor.file_name(), ancestor.parent()) else {
                    // An explicitly named absent volume may have no existing ancestor.
                    return Ok(absolute);
                };
                missing.push(name);
                ancestor = parent;
            }
            Err(error) if allow_unavailable && is_unavailable_path(&error) => {
                // No canonical path can be obtained on a detached volume.
                // Compare the absolute spelling only; never infer an alias.
                return Ok(absolute);
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("failed to normalize {}", ancestor.display()));
            }
        }
    }
}

/// Ordinary and verbatim drive/UNC spellings may describe the same offline
/// directory. Do not equate namespace forms with ambiguous dot/space suffixes
/// or relative components: those can have different Win32 semantics.
fn comparison_units(path: &Path) -> Vec<u16> {
    let mut units: Vec<_> = path.as_os_str().encode_wide().collect();
    let ordinary_components = path.components().all(|component| match component {
        Component::Normal(name) => !matches!(name.encode_wide().last(), Some(0x20 | 0x2e)),
        Component::CurDir | Component::ParentDir => false,
        _ => true,
    });
    if ordinary_components && let Some(Component::Prefix(prefix)) = path.components().next() {
        match prefix.kind() {
            Prefix::VerbatimDisk(_) => {
                drop(units.drain(..4));
            }
            Prefix::VerbatimUNC(_, _) => {
                drop(units.splice(..8, [b'\\' as u16, b'\\' as u16]));
            }
            _ => {}
        }
    }
    // A trailing separator does not identify a different directory.
    while units.last() == Some(&(b'\\' as u16)) {
        units.pop();
    }
    units
}

fn same_path(left: &Path, right: &Path, allow_unavailable: bool) -> Result<bool> {
    same_path_with(left, right, allow_unavailable, |ancestor| {
        std::fs::canonicalize(ancestor)
    })
}

fn same_path_with(
    left: &Path,
    right: &Path,
    allow_unavailable: bool,
    mut canonicalize: impl FnMut(&Path) -> std::io::Result<PathBuf>,
) -> Result<bool> {
    let left = normalize_path_with(left, allow_unavailable, &mut canonicalize)?;
    let right = normalize_path_with(right, allow_unavailable, &mut canonicalize)?;
    let left = comparison_units(&left);
    let right = comparison_units(&right);
    let result = unsafe {
        CompareStringOrdinal(
            left.as_ptr(),
            left.len().try_into()?,
            right.as_ptr(),
            right.len().try_into()?,
            1,
        )
    };
    if result == 0 {
        return Err(std::io::Error::last_os_error())
            .context("failed to compare Windows sync-root paths");
    }
    Ok(result == CSTR_EQUAL)
}

#[derive(Default)]
struct RegistrationMatches {
    exact: Vec<SyncRootId>,
    different: Vec<(SyncRootId, PathBuf)>,
    allow_unavailable: bool,
    unverifiable_current_user: bool,
    shared_current_user: bool,
}

impl RegistrationMatches {
    fn record_registry_entry(
        &mut self,
        registered_sid: &str,
        current_sid: &str,
        account: &str,
        registered_path: RegistryPath,
        requested_path: &Path,
    ) -> Result<()> {
        let registered_path = match registered_path {
            RegistryPath::Owned(path) => path,
            RegistryPath::Shared => {
                // This entry contains the current user's path but cannot be
                // modified without affecting other users. Defer selection
                // until all independently owned registrations are known.
                self.shared_current_user = true;
                return Ok(());
            }
            RegistryPath::Unverifiable => {
                // Never infer ownership from the embedded SID: legacy IDs
                // sometimes contain another user's SID.
                self.unverifiable_current_user |= registered_sid.eq_ignore_ascii_case(current_sid);
                return Ok(());
            }
        };
        self.record(
            build_id(U16String::from_str(registered_sid), account)?,
            registered_path,
            requested_path,
        )
    }

    fn record(
        &mut self,
        id: SyncRootId,
        registered_path: PathBuf,
        requested_path: &Path,
    ) -> Result<()> {
        if same_path(requested_path, &registered_path, self.allow_unavailable)? {
            self.exact.push(id);
        } else {
            self.different.push((id, registered_path));
        }
        Ok(())
    }

    fn ensure_verifiable_or_absent(&self, account: &str) -> Result<()> {
        if !self.exact.is_empty() || !self.different.is_empty() {
            return Ok(());
        }
        self.ensure_no_ambiguous_ownership(account)
    }

    fn ensure_no_ambiguous_ownership(&self, account: &str) -> Result<()> {
        ensure!(
            !self.shared_current_user,
            "sync-root account {account} has a registration shared by multiple users; see the CFAPI adapter README for manual recovery"
        );
        ensure!(
            !self.unverifiable_current_user,
            "sync-root account {account} has no verifiable current-user registration path; see the CFAPI adapter README for manual recovery"
        );
        Ok(())
    }

    fn for_unregister(self, account: &str, confirmed_cfapi_path: bool) -> Result<Vec<SyncRootId>> {
        self.ensure_verifiable_or_absent(account)?;
        if self.exact.is_empty() && !self.different.is_empty() {
            let paths = self
                .different
                .iter()
                .map(|(_, path)| path.display().to_string())
                .collect::<Vec<_>>()
                .join(", ");
            if confirmed_cfapi_path && !self.shared_current_user && !self.unverifiable_current_user
            {
                // CFAPI independently identifies this directory as the root.
                // Detach only that directory, not any mismatching shell ID.
                tracing::warn!(
                    "sync-root account {account} has Explorer registrations at different paths: {paths}; detaching the confirmed CFAPI path only; explicitly unregister the old paths if needed"
                );
                return Ok(Vec::new());
            }
            bail!(
                "sync-root account {account} is registered for different paths: {paths}; explicitly unregister using the registered --root-path and --sync-root-id"
            );
        }
        Ok(self.exact)
    }

    fn for_registration(mut self, account: &str) -> Result<Option<SyncRootId>> {
        ensure!(
            self.exact.len() <= 1,
            "multiple Explorer registrations match account {account} and path; explicitly unregister them using --sync-root-id and --root-path first"
        );
        if let Some(id) = self.exact.pop() {
            return Ok(Some(id));
        }
        // An exact owned ID needs no relocation. Otherwise, a shared or
        // unverifiable registration may already claim the requested path.
        // Do not create or relocate an ID until that ambiguity is resolved.
        self.ensure_no_ambiguous_ownership(account)?;
        let mut different = self.different;
        ensure!(
            different.len() <= 1,
            "multiple Explorer registrations for account {account}; explicitly unregister the old roots first"
        );
        let Some((id, old_path)) = different.pop() else {
            return Ok(None);
        };
        // Reuse the sole owned ID after its directory was removed.
        // Do not silently move a registration away from an existing root.
        ensure!(
            !old_path.try_exists()?,
            "sync-root account {account} is registered for an existing different path {}; explicitly unregister it first",
            old_path.display()
        );
        Ok(Some(id))
    }
}

/// Find all exact Explorer IDs by account AND the owning user's registered path.
/// Legacy clients sometimes encoded an incorrect SID in the ID, so use the
/// UserSyncRoots ownership value, not the embedded ID's SID, as authority.
/// A mismatching path permits CFAPI-only fallback solely for an implicit
/// unregister with independently verified CFAPI identity at the requested path.
pub(crate) fn find_for_unregister(
    account: &str,
    path: &Path,
    confirmed_cfapi_path: bool,
) -> Result<Vec<SyncRootId>> {
    find_owned(account, path, !confirmed_cfapi_path)?.for_unregister(account, confirmed_cfapi_path)
}

/// Attempt every verified exact match, even if Windows rejects one of them.
pub(crate) fn unregister_matches_with(
    ids: &[SyncRootId],
    mut unregister: impl FnMut(&SyncRootId) -> Result<()>,
) -> Result<()> {
    let mut failures = Vec::new();
    for id in ids {
        if let Err(error) = unregister(id) {
            failures.push(format!("{}: {error:#}", id.as_hstring().to_string_lossy()));
        }
    }
    ensure!(
        failures.is_empty(),
        "failed to unregister verified Explorer sync roots: {}",
        failures.join("; ")
    );
    Ok(())
}

/// Registration may deliberately reuse a unique ID whose previous path is gone;
/// explicit unregister must still require an exact path match.
pub(crate) fn find_for_registration(account: &str, path: &Path) -> Result<Option<SyncRootId>> {
    find_owned(account, path, false)?.for_registration(account)
}

fn find_owned(account: &str, path: &Path, allow_unavailable: bool) -> Result<RegistrationMatches> {
    ensure!(
        !account.trim().is_empty() && !account.contains(['!', '\\', '\0']),
        "invalid sync root account ID"
    );
    let sid = current_user_sid()?;
    let sid_text = sid.to_string_lossy();
    let Some(manager) = open(HKEY_LOCAL_MACHINE, SYNC_ROOT_MANAGER)? else {
        return Ok(RegistrationMatches::default());
    };
    let mut matches = RegistrationMatches {
        allow_unavailable,
        ..Default::default()
    };
    for index in 0.. {
        let mut name = [0u16; 512];
        let mut len = name.len() as u32;
        let status = unsafe {
            RegEnumKeyExW(
                manager.0,
                index,
                name.as_mut_ptr(),
                &mut len,
                null(),
                null_mut(),
                null_mut(),
                null_mut(),
            )
        };
        if status == ERROR_NO_MORE_ITEMS {
            break;
        }
        check(status)?;
        let Ok(name) = String::from_utf16(&name[..len as usize]) else {
            continue;
        };
        let mut parts = name.splitn(3, '!');
        let (Some(provider), Some(registered_sid), Some(registered_account)) =
            (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if !provider.eq_ignore_ascii_case("BerryKeep")
            || !registered_account.eq_ignore_ascii_case(account)
        {
            continue;
        }
        let Some(key) = open(manager.0, &name)? else {
            continue;
        };
        matches.record_registry_entry(
            registered_sid,
            &sid_text,
            registered_account,
            user_path(&key, &sid)?,
            path,
        )?;
    }
    Ok(matches)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_id(sid: &str) -> SyncRootId {
        build_id(U16String::from_str(sid), "test-selection").unwrap()
    }

    #[test]
    fn verified_legacy_match_wins_over_unverifiable_current_sid_in_either_order() {
        let wanted = std::env::temp_dir().join("berrykeep-selection-wanted");
        let current_sid = "S-1-5-21-100-200-300-1001";
        let legacy_sid = "S-1-5-21-100-200-300-1002";
        let expected = test_id(legacy_sid).as_hstring().to_string_lossy();
        for reverse in [false, true] {
            for registering in [false, true] {
                let mut entries = [
                    (legacy_sid, RegistryPath::Owned(wanted.clone())),
                    (current_sid, RegistryPath::Unverifiable),
                ];
                if reverse {
                    entries.reverse();
                }
                let mut matches = RegistrationMatches::default();
                for (sid, path) in entries {
                    matches
                        .record_registry_entry(sid, current_sid, "test-selection", path, &wanted)
                        .unwrap();
                }
                let selected = if registering {
                    matches
                        .for_registration("test-selection")
                        .unwrap()
                        .into_iter()
                        .collect::<Vec<_>>()
                } else {
                    matches.for_unregister("test-selection", false).unwrap()
                };
                assert_eq!(selected.len(), 1);
                assert_eq!(selected[0].as_hstring().to_string_lossy(), expected);
            }
        }
    }

    #[test]
    fn verified_owned_match_wins_over_shared_registration_in_either_order() {
        let wanted = std::env::temp_dir().join("berrykeep-selection-wanted");
        let current_sid = "S-1-5-21-100-200-300-1001";
        let legacy_sid = "S-1-5-21-100-200-300-1002";
        for (shared_sid, owned_sid) in [(current_sid, legacy_sid), (legacy_sid, current_sid)] {
            for reverse in [false, true] {
                for registering in [false, true] {
                    let mut entries = [
                        (shared_sid, RegistryPath::Shared),
                        (owned_sid, RegistryPath::Owned(wanted.clone())),
                    ];
                    if reverse {
                        entries.reverse();
                    }
                    let mut matches = RegistrationMatches::default();
                    for (sid, state) in entries {
                        matches
                            .record_registry_entry(
                                sid,
                                current_sid,
                                "test-selection",
                                state,
                                &wanted,
                            )
                            .unwrap();
                    }
                    let selected = if registering {
                        matches
                            .for_registration("test-selection")
                            .unwrap()
                            .into_iter()
                            .collect::<Vec<_>>()
                    } else {
                        matches.for_unregister("test-selection", false).unwrap()
                    };
                    assert_eq!(selected.len(), 1);
                    assert_eq!(selected[0].as_hstring(), test_id(owned_sid).as_hstring());
                }
            }
        }
    }

    #[test]
    fn shared_registration_without_verified_matches_fails_closed() {
        let wanted = std::env::temp_dir().join("berrykeep-selection-wanted");
        let current_sid = "S-1-5-21-100-200-300-1001";
        for sid in [current_sid, "S-1-5-21-100-200-300-1002"] {
            for registering in [false, true] {
                let mut matches = RegistrationMatches::default();
                matches
                    .record_registry_entry(
                        sid,
                        current_sid,
                        "test-selection",
                        RegistryPath::Shared,
                        &wanted,
                    )
                    .unwrap();
                let error = if registering {
                    matches.for_registration("test-selection").err().unwrap()
                } else {
                    matches
                        .for_unregister("test-selection", false)
                        .err()
                        .unwrap()
                };
                assert!(error.to_string().contains("shared by multiple users"));
                assert!(error.to_string().contains("README"));
            }
        }
    }

    #[test]
    fn unverifiable_current_sid_without_owned_matches_fails_closed() {
        let wanted = std::env::temp_dir().join("berrykeep-selection-wanted");
        let current_sid = "S-1-5-21-100-200-300-1001";
        for registering in [false, true] {
            let mut matches = RegistrationMatches::default();
            matches
                .record_registry_entry(
                    current_sid,
                    current_sid,
                    "test-selection",
                    RegistryPath::Unverifiable,
                    &wanted,
                )
                .unwrap();
            let error = if registering {
                matches.for_registration("test-selection").err().unwrap()
            } else {
                matches
                    .for_unregister("test-selection", false)
                    .err()
                    .unwrap()
            };
            assert!(
                error
                    .to_string()
                    .contains("no verifiable current-user registration path")
            );
            assert!(error.to_string().contains("README"));
        }
    }

    #[test]
    fn missing_legacy_path_is_not_reusable_with_ambiguous_ownership() {
        let parent = std::env::temp_dir();
        let wanted = parent.join("berrykeep-selection-wanted");
        let missing = parent.join(format!("berrykeep-missing-{}", uuid::Uuid::new_v4()));
        let current_sid = "S-1-5-21-100-200-300-1001";
        let legacy_sid = "S-1-5-21-100-200-300-1002";
        for shared in [false, true] {
            for reverse in [false, true] {
                let ambiguous = if shared {
                    RegistryPath::Shared
                } else {
                    RegistryPath::Unverifiable
                };
                let mut entries = [
                    (current_sid, ambiguous),
                    (legacy_sid, RegistryPath::Owned(missing.clone())),
                ];
                if reverse {
                    entries.reverse();
                }
                let mut matches = RegistrationMatches::default();
                for (sid, state) in entries {
                    matches
                        .record_registry_entry(sid, current_sid, "test-selection", state, &wanted)
                        .unwrap();
                }
                let Err(error) = matches.for_registration("test-selection") else {
                    panic!("ambiguous ownership must prevent relocation");
                };
                let expected = if shared {
                    "shared by multiple users"
                } else {
                    "no verifiable current-user registration path"
                };
                assert!(error.to_string().contains(expected));
                assert!(error.to_string().contains("README"));
            }
        }
    }

    #[test]
    fn missing_path_for_foreign_sid_does_not_block_new_registration() {
        let wanted = std::env::temp_dir().join("berrykeep-selection-wanted");
        let mut matches = RegistrationMatches::default();
        matches
            .record_registry_entry(
                "S-1-5-21-100-200-300-1002",
                "S-1-5-21-100-200-300-1001",
                "test-selection",
                RegistryPath::Unverifiable,
                &wanted,
            )
            .unwrap();
        assert!(
            matches
                .for_registration("test-selection")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn exact_registration_wins_over_different_path_regardless_of_order() {
        let parent = std::env::temp_dir();
        let wanted = parent.join("berrykeep-selection-wanted");
        let other = parent.join("berrykeep-selection-other");
        for reverse in [false, true] {
            for registering in [false, true] {
                let exact = test_id("S-1-5-21-100-200-300-1001");
                let expected = exact.as_hstring().to_string_lossy();
                let stale = test_id("S-1-5-21-100-200-300-1002");
                let mut entries = [(exact, wanted.clone()), (stale, other.clone())];
                if reverse {
                    entries.reverse();
                }
                let mut matches = RegistrationMatches::default();
                for (id, path) in entries {
                    matches.record(id, path, &wanted).unwrap();
                }
                let selected = if registering {
                    matches
                        .for_registration("test-selection")
                        .unwrap()
                        .into_iter()
                        .collect::<Vec<_>>()
                } else {
                    matches.for_unregister("test-selection", false).unwrap()
                };
                assert_eq!(selected.len(), 1);
                assert_eq!(selected[0].as_hstring().to_string_lossy(), expected);
            }
        }
    }

    #[test]
    fn unregister_rejects_different_path_but_registration_reuses_unique_missing_root() {
        let parent = std::env::temp_dir();
        let missing = parent.join(format!(
            "berrykeep-selection-missing-{}",
            uuid::Uuid::new_v4()
        ));
        let wanted = parent.join("berrykeep-selection-wanted");
        let mut matches = RegistrationMatches::default();
        matches
            .record(
                test_id("S-1-5-21-100-200-300-1001"),
                missing.clone(),
                &wanted,
            )
            .unwrap();
        assert!(matches.for_unregister("test-selection", false).is_err());

        let mut matches = RegistrationMatches::default();
        let id = test_id("S-1-5-21-100-200-300-1001");
        let expected = id.as_hstring().to_string_lossy();
        matches.record(id, missing, &wanted).unwrap();
        assert_eq!(
            matches
                .for_registration("test-selection")
                .unwrap()
                .unwrap()
                .as_hstring()
                .to_string_lossy(),
            expected
        );
    }

    #[test]
    fn confirmed_cfapi_path_can_detach_without_selecting_other_shell_paths() {
        let wanted = std::env::temp_dir().join("berrykeep-selection-wanted");
        let other = std::env::temp_dir().join("berrykeep-selection-other");
        for confirmed in [false, true] {
            for (shared, incomplete) in [(false, false), (true, false), (false, true)] {
                let mut matches = RegistrationMatches {
                    shared_current_user: shared,
                    unverifiable_current_user: incomplete,
                    ..Default::default()
                };
                matches
                    .record(test_id("S-1-5-21-100-200-300-1001"), other.clone(), &wanted)
                    .unwrap();
                let result = matches.for_unregister("test-selection", confirmed);
                if confirmed && !shared && !incomplete {
                    assert!(result.unwrap().is_empty());
                } else {
                    let message = result.err().unwrap().to_string();
                    assert!(message.contains(&other.display().to_string()));
                }
            }
        }
    }

    #[test]
    fn registration_refuses_existing_or_ambiguous_different_roots() {
        let parent = std::env::temp_dir();
        let wanted = parent.join("berrykeep-selection-wanted");
        let mut matches = RegistrationMatches::default();
        matches
            .record(
                test_id("S-1-5-21-100-200-300-1001"),
                parent.clone(),
                &wanted,
            )
            .unwrap();
        assert!(matches.for_registration("test-selection").is_err());

        let mut matches = RegistrationMatches::default();
        for sid in ["S-1-5-21-100-200-300-1001", "S-1-5-21-100-200-300-1002"] {
            let missing = parent.join(format!(
                "berrykeep-selection-missing-{}",
                uuid::Uuid::new_v4()
            ));
            matches.record(test_id(sid), missing, &wanted).unwrap();
        }
        assert!(matches.for_registration("test-selection").is_err());
    }

    #[test]
    fn unregister_collects_duplicate_exact_matches_but_registration_requires_cleanup() {
        let parent = std::env::temp_dir();
        let wanted = parent.join("berrykeep-selection-wanted");
        let other = parent.join("berrykeep-selection-other");
        for registering in [false, true] {
            let mut matches = RegistrationMatches::default();
            for sid in ["S-1-5-21-100-200-300-1001", "S-1-5-21-100-200-300-1002"] {
                matches
                    .record(test_id(sid), wanted.clone(), &wanted)
                    .unwrap();
            }
            matches
                .record(test_id("S-1-5-21-100-200-300-1003"), other.clone(), &wanted)
                .unwrap();
            if registering {
                let Err(error) = matches.for_registration("test-selection") else {
                    panic!("ambiguous registration must fail");
                };
                assert!(error.to_string().contains("explicitly unregister"));
            } else {
                let selected = matches.for_unregister("test-selection", false).unwrap();
                assert_eq!(selected.len(), 2);
                for (id, sid) in selected
                    .iter()
                    .zip(["S-1-5-21-100-200-300-1001", "S-1-5-21-100-200-300-1002"])
                {
                    assert_eq!(
                        id.as_hstring().to_string_lossy(),
                        test_id(sid).as_hstring().to_string_lossy()
                    );
                }
            }
        }
    }

    #[test]
    fn unregister_attempts_each_verified_id_after_an_individual_failure() {
        let ids = [
            test_id("S-1-5-21-100-200-300-1001"),
            test_id("S-1-5-21-100-200-300-1002"),
        ];
        let mut attempted = Vec::new();
        let error = unregister_matches_with(&ids, |id| {
            let name = id.as_hstring().to_string_lossy();
            attempted.push(name);
            if attempted.len() == 1 {
                bail!("injected unregister failure");
            }
            Ok(())
        })
        .unwrap_err();
        assert_eq!(attempted.len(), 2);
        assert!(error.to_string().contains(&attempted[0]));
        assert!(error.to_string().contains("injected unregister failure"));
    }

    #[test]
    fn unavailable_volume_can_be_normalized_for_explicit_unregister() {
        let path = Path::new(r"D:\berrykeep\offline");
        let error = || std::io::Error::from_raw_os_error(ERROR_NOT_READY as i32);
        assert!(normalize_path_with(path, false, |_| Err(error())).is_err());
        assert!(normalize_path_with(path, true, |_| Err(error())).is_ok());
        assert!(!exists_for_unregister(Err(error()), true).unwrap());
        assert!(exists_for_unregister(Err(error()), false).is_err());
    }

    #[test]
    fn offline_drive_and_unc_paths_require_an_exact_unambiguous_spelling() {
        for (ordinary, verbatim, different, code) in [
            (
                r"D:\berrykeep\offline",
                r"\\?\D:\berrykeep\offline\",
                r"D:\berrykeep\other",
                ERROR_NOT_READY,
            ),
            (
                r"\\server\share\offline",
                r"\\?\UNC\server\share\offline",
                r"\\server\share\other",
                ERROR_BAD_NETPATH,
            ),
        ] {
            let compare = |left: &str, right: &str| {
                same_path_with(Path::new(left), Path::new(right), true, |_| {
                    Err(std::io::Error::from_raw_os_error(code as i32))
                })
            };
            assert!(compare(ordinary, verbatim).unwrap());
            assert!(!compare(ordinary, different).unwrap());
        }
        assert!(
            !same_path_with(
                Path::new(r"D:\berrykeep\offline."),
                Path::new(r"\\?\D:\berrykeep\offline."),
                true,
                |_| Err(std::io::Error::from_raw_os_error(ERROR_NOT_READY as i32)),
            )
            .unwrap()
        );
    }

    #[test]
    fn access_denied_is_not_an_unavailable_volume() {
        let denied = || std::io::Error::from_raw_os_error(5);
        let path = Path::new(r"D:\berrykeep\offline");
        assert!(exists_for_unregister(Err(denied()), true).is_err());
        assert!(normalize_path_with(path, true, |_| Err(denied())).is_err());
    }

    #[test]
    fn missing_path_normalizes_existing_parent_and_trailing_separator() {
        let parent = std::env::temp_dir();
        let missing = parent.join(format!("berrykeep-missing-{}", uuid::Uuid::new_v4()));
        let trailing = PathBuf::from(format!("{}\\", missing.display()));
        assert!(same_path(&missing, &trailing, false).unwrap());
        assert_eq!(
            normalize_path(&missing).unwrap().parent().unwrap(),
            std::fs::canonicalize(&parent).unwrap()
        );
        assert!(!same_path(&missing, &parent.join("different"), false).unwrap());
    }

    #[test]
    fn missing_path_expands_short_existing_ancestor_when_available() {
        use windows_sys::Win32::Storage::FileSystem::GetShortPathNameW;
        let parent = std::fs::canonicalize(std::env::temp_dir()).unwrap();
        let parent_wide = wide(parent.as_os_str());
        let needed = unsafe { GetShortPathNameW(parent_wide.as_ptr(), null_mut(), 0) };
        if needed == 0 {
            return;
        } // The volume may have 8.3 names disabled.
        let mut short = vec![0u16; needed as usize];
        let len = unsafe { GetShortPathNameW(parent_wide.as_ptr(), short.as_mut_ptr(), needed) };
        assert!(len > 0 && len < needed);
        let short = PathBuf::from(OsString::from_wide(&short[..len as usize]));
        let leaf = format!("berrykeep-missing-{}", uuid::Uuid::new_v4());
        assert!(same_path(&short.join(&leaf), &parent.join(&leaf), false).unwrap());
    }

    #[test]
    fn user_sid_is_the_actual_effective_user_sid() {
        let output = std::process::Command::new("whoami.exe")
            .args(["/user", "/fo", "csv", "/nh"])
            .output()
            .unwrap();
        assert!(output.status.success());
        let output = String::from_utf8_lossy(&output.stdout);
        let sid = current_user_sid().unwrap().to_string_lossy();
        assert!(
            output.contains(&format!("\"{sid}\"")),
            "token SID {sid} was not reported by whoami"
        );
    }

    #[test]
    fn unregister_falls_back_to_cfapi_when_explorer_registration_is_absent() {
        use crate::runtime::unregister_sync_root_with_account;
        use crate::sync_root_identity::{SyncRootIdentity, load_registered_sync_root_context};
        use windows_sys::Win32::Storage::CloudFilters::*;

        let _lock = crate::lock_sync_root_registration_tests();
        let unique = uuid::Uuid::new_v4();
        let account = format!("registration-refresh-{unique}");
        let path = std::env::temp_dir().join(format!("berrykeep-registration-refresh-{unique}"));
        std::fs::create_dir(&path).unwrap();
        // This fixture deliberately bypasses the shell API. Keep a path-based
        // cleanup guard even on assertion failure so it cannot leak state.
        struct Guard(PathBuf);
        impl Drop for Guard {
            fn drop(&mut self) {
                let _ = unsafe { CfUnregisterSyncRoot(wide(self.0.as_os_str()).as_ptr()) };
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _guard = Guard(path.clone());
        let identity =
            SyncRootIdentity::new(unique, uuid::Uuid::new_v4(), account.clone(), "").encoded();
        let name = wide("BerryKeep test CFAPI-only root");
        let version = wide("1.0");
        let registration = CF_SYNC_REGISTRATION {
            StructSize: std::mem::size_of::<CF_SYNC_REGISTRATION>() as u32,
            ProviderName: name.as_ptr(),
            ProviderVersion: version.as_ptr(),
            SyncRootIdentity: identity.as_ptr().cast(),
            SyncRootIdentityLength: identity.len() as u32,
            ..Default::default()
        };
        let policies = CF_SYNC_POLICIES {
            StructSize: std::mem::size_of::<CF_SYNC_POLICIES>() as u32,
            Hydration: CF_HYDRATION_POLICY {
                Primary: CF_HYDRATION_POLICY_PROGRESSIVE,
                Modifier: CF_HYDRATION_POLICY_MODIFIER_NONE,
            },
            Population: CF_POPULATION_POLICY {
                Primary: CF_POPULATION_POLICY_ALWAYS_FULL,
                Modifier: CF_POPULATION_POLICY_MODIFIER_NONE,
            },
            InSync: CF_INSYNC_POLICY_NONE,
            HardLink: CF_HARDLINK_POLICY_NONE,
            PlaceholderManagement: CF_PLACEHOLDER_MANAGEMENT_POLICY_DEFAULT,
        };
        let hr = unsafe {
            CfRegisterSyncRoot(
                wide(path.as_os_str()).as_ptr(),
                &registration,
                &policies,
                CF_REGISTER_FLAG_NONE,
            )
        };
        assert!(
            hr >= 0,
            "CFAPI-only registration failed: 0x{:08x}",
            hr as u32
        );
        assert!(load_registered_sync_root_context(&path).unwrap().is_some());
        assert!(
            find_for_unregister(&account, &path, false)
                .unwrap()
                .is_empty()
        );
        unregister_sync_root_with_account(&path, Some(&account)).unwrap();
        assert!(load_registered_sync_root_context(&path).unwrap().is_none());
    }
}
