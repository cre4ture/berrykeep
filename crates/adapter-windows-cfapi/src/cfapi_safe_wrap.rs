#![allow(unsafe_code)]

pub(crate) mod namespace_handles;

use crate::helpers::{hresult_nonneg, utf16_verbatim_path};
use crate::runtime::{
    CallbackContext, handle_callback_cancel_fetch_data, handle_callback_fetch_data,
    handle_callback_file_close_completion, handle_callback_file_open,
    handle_callback_notify_dehydrate, handle_callback_notify_dehydrate_completion,
};
use anyhow::{Context, Result};
use client_sdk::RequestedRange;
use core::ffi::c_void;
use std::collections::{HashMap, HashSet, VecDeque};
use std::mem::size_of;
use std::os::windows::io::AsRawHandle;
use std::os::windows::io::FromRawHandle;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, SyncSender, TrySendError, channel, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;
use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION, HANDLE, INVALID_HANDLE_VALUE, NTSTATUS,
    STATUS_CLOUD_FILE_UNSUCCESSFUL,
};
use windows_sys::Win32::Storage::CloudFilters::*;
use windows_sys::Win32::Storage::FileSystem::*;

#[derive(Debug, Clone)]
pub(crate) struct CallbackProcessLogInfo {
    pub(crate) process_id: u32,
    pub(crate) image_path: String,
    pub(crate) package_name: String,
    pub(crate) application_id: String,
    pub(crate) command_line: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FetchDataCallbackParams {
    pub(crate) flags: CF_CALLBACK_FETCH_DATA_FLAGS,
    pub(crate) required_file_offset: i64,
    pub(crate) required_length: i64,
    pub(crate) optional_file_offset: i64,
    pub(crate) optional_length: i64,
    pub(crate) last_dehydration_reason: i32,
    pub(crate) last_dehydration_time: i64,
}

const FETCH_WORKER_MAX_CONCURRENCY_ENV: &str = "BERRYKEEP_CFAPI_FETCH_MAX_CONCURRENCY";

pub(crate) fn fetch_worker_max_concurrency_from_env() -> Result<usize> {
    match common::legacy_compatibility::var(FETCH_WORKER_MAX_CONCURRENCY_ENV) {
        Ok(value) => {
            let parsed = value.parse::<usize>().with_context(|| {
                format!("failed parsing {FETCH_WORKER_MAX_CONCURRENCY_ENV}={value} as usize")
            })?;
            if parsed == 0 {
                anyhow::bail!("{FETCH_WORKER_MAX_CONCURRENCY_ENV} must be greater than zero");
            }
            Ok(parsed)
        }
        Err(std::env::VarError::NotPresent) => Ok(default_fetch_worker_max_concurrency()),
        Err(err) => {
            Err(err).with_context(|| format!("failed reading {FETCH_WORKER_MAX_CONCURRENCY_ENV}"))
        }
    }
}

fn default_fetch_worker_max_concurrency() -> usize {
    std::thread::available_parallelism()
        .map(|parallelism| parallelism.get().clamp(4, 8))
        .unwrap_or(8)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CancelFetchDataCallbackParams {
    pub(crate) file_offset: i64,
    pub(crate) length: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NotifyDehydrateCallbackParams {
    pub(crate) flags: i32,
    pub(crate) reason: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NotifyDehydrateCompletionCallbackParams {
    pub(crate) flags: i32,
    pub(crate) reason: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CloseCompletionCallbackParams {
    pub(crate) flags: i32,
}

struct ProtectedCfHandle(HANDLE);

impl ProtectedCfHandle {
    fn raw(&self) -> HANDLE {
        self.0
    }
}

impl Drop for ProtectedCfHandle {
    fn drop(&mut self) {
        unsafe {
            CfCloseHandle(self.0);
        }
    }
}

pub(crate) fn empty_fs_metadata() -> CF_FS_METADATA {
    unsafe { std::mem::zeroed() }
}

pub(crate) fn create_placeholders(
    sync_root: &[u16],
    create_infos: &mut [CF_PLACEHOLDER_CREATE_INFO],
    flags: CF_CREATE_FLAGS,
    entries_processed: Option<&mut u32>,
    operation: &str,
) -> Result<()> {
    if create_infos.is_empty() {
        return Ok(());
    }

    let hr = unsafe {
        CfCreatePlaceholders(
            sync_root.as_ptr(),
            create_infos.as_mut_ptr(),
            create_infos.len() as u32,
            flags,
            entries_processed
                .map(|value| value as *mut u32)
                .unwrap_or(null_mut()),
        )
    };
    hresult_nonneg(hr, operation)
}

pub(crate) fn connect_sync_root(
    root_path: &[u16],
    callback_context: &Arc<CallbackContext>,
) -> Result<(CF_CONNECTION_KEY, Box<[CF_CALLBACK_REGISTRATION]>)> {
    let callback_table = vec![
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_NOTIFY_FILE_OPEN_COMPLETION,
            Callback: Some(callback_file_open),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_FETCH_DATA,
            Callback: Some(callback_fetch_data),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_CANCEL_FETCH_DATA,
            Callback: Some(callback_cancel_fetch_data),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_NOTIFY_DEHYDRATE,
            Callback: Some(callback_notify_dehydrate),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_NOTIFY_DEHYDRATE_COMPLETION,
            Callback: Some(callback_notify_dehydrate_completion),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_NOTIFY_FILE_CLOSE_COMPLETION,
            Callback: Some(callback_file_close_completion),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_NONE,
            Callback: None,
        },
    ]
    .into_boxed_slice();

    let mut connection_key: CF_CONNECTION_KEY = 0;
    let hr = unsafe {
        CfConnectSyncRoot(
            root_path.as_ptr(),
            callback_table.as_ptr(),
            Arc::as_ptr(callback_context).cast_mut().cast::<c_void>(),
            CF_CONNECT_FLAG_REQUIRE_PROCESS_INFO | CF_CONNECT_FLAG_REQUIRE_FULL_FILE_PATH,
            &mut connection_key,
        )
    };
    hresult_nonneg(hr, "CfConnectSyncRoot")?;

    Ok((connection_key, callback_table))
}

pub(crate) fn disconnect_sync_root(connection_key: CF_CONNECTION_KEY) {
    unsafe {
        let _ = CfDisconnectSyncRoot(connection_key);
    }
}

pub(crate) fn unregister_sync_root(root_path: &[u16]) -> i32 {
    unsafe { CfUnregisterSyncRoot(root_path.as_ptr()) }
}

pub(crate) fn execute_ack_dehydrate(
    callback_info: &CF_CALLBACK_INFO,
    completion_status: NTSTATUS,
) -> Result<()> {
    let mut op_params = CF_OPERATION_PARAMETERS {
        ParamSize: size_of::<CF_OPERATION_PARAMETERS>() as u32,
        Anonymous: CF_OPERATION_PARAMETERS_0 {
            AckDehydrate: CF_OPERATION_PARAMETERS_0_5 {
                Flags: CF_OPERATION_ACK_DEHYDRATE_FLAG_NONE,
                CompletionStatus: completion_status,
                FileIdentity: callback_info.FileIdentity,
                FileIdentityLength: callback_info.FileIdentityLength,
            },
        },
    };

    let op_info = CF_OPERATION_INFO {
        StructSize: size_of::<CF_OPERATION_INFO>() as u32,
        Type: CF_OPERATION_TYPE_ACK_DEHYDRATE,
        ConnectionKey: callback_info.ConnectionKey,
        TransferKey: callback_info.TransferKey,
        CorrelationVector: callback_info.CorrelationVector,
        SyncStatus: null(),
        RequestKey: callback_info.RequestKey,
    };

    let hr = unsafe { CfExecute(&op_info, &mut op_params) };
    hresult_nonneg(hr, "CfExecute(AckDehydrate)")
}

pub(crate) fn execute_transfer_data_chunk(
    callback_info: &CF_CALLBACK_INFO,
    offset: u64,
    payload: &[u8],
) -> Result<()> {
    if payload.is_empty() {
        return Ok(());
    }

    let transfer_data = CF_OPERATION_PARAMETERS_0_0 {
        Flags: CF_OPERATION_TRANSFER_DATA_FLAG_NONE,
        CompletionStatus: 0,
        Buffer: payload.as_ptr().cast::<c_void>(),
        Offset: offset as i64,
        Length: payload.len() as i64,
    };

    let mut op_params = CF_OPERATION_PARAMETERS {
        ParamSize: size_of::<CF_OPERATION_PARAMETERS>() as u32,
        Anonymous: CF_OPERATION_PARAMETERS_0 {
            TransferData: transfer_data,
        },
    };

    let op_info = CF_OPERATION_INFO {
        StructSize: size_of::<CF_OPERATION_INFO>() as u32,
        Type: CF_OPERATION_TYPE_TRANSFER_DATA,
        ConnectionKey: callback_info.ConnectionKey,
        TransferKey: callback_info.TransferKey,
        CorrelationVector: callback_info.CorrelationVector,
        SyncStatus: null(),
        RequestKey: callback_info.RequestKey,
    };

    let hr = unsafe { CfExecute(&op_info, &mut op_params) };
    hresult_nonneg(hr, "CfExecute")
}

pub(crate) struct ExecuteTransferDataFailureInfo {
    pub(crate) range: RequestedRange,
    pub(crate) completion_status: NTSTATUS,
}

pub(crate) fn execute_transfer_data_failure(
    callback_info: &CF_CALLBACK_INFO,
    info: ExecuteTransferDataFailureInfo,
) -> Result<()> {
    let transfer_data = CF_OPERATION_PARAMETERS_0_0 {
        Flags: CF_OPERATION_TRANSFER_DATA_FLAG_NONE,
        CompletionStatus: info.completion_status,
        Buffer: null(),
        Offset: info.range.offset as i64,
        Length: info.range.length as i64,
    };

    let mut op_params = CF_OPERATION_PARAMETERS {
        ParamSize: size_of::<CF_OPERATION_PARAMETERS>() as u32,
        Anonymous: CF_OPERATION_PARAMETERS_0 {
            TransferData: transfer_data,
        },
    };

    let op_info = CF_OPERATION_INFO {
        StructSize: size_of::<CF_OPERATION_INFO>() as u32,
        Type: CF_OPERATION_TYPE_TRANSFER_DATA,
        ConnectionKey: callback_info.ConnectionKey,
        TransferKey: callback_info.TransferKey,
        CorrelationVector: callback_info.CorrelationVector,
        SyncStatus: null(),
        RequestKey: callback_info.RequestKey,
    };

    let hr = unsafe { CfExecute(&op_info, &mut op_params) };
    hresult_nonneg(hr, "CfExecute(TransferDataFailure)")
}

pub(crate) fn string_from_pcwstr(value: windows_sys::core::PCWSTR) -> String {
    if value.is_null() {
        return String::new();
    }

    let mut len = 0usize;
    unsafe {
        while *value.add(len) != 0 {
            len += 1;
        }
        let raw = std::slice::from_raw_parts(value, len);
        String::from_utf16_lossy(raw)
    }
}

pub(crate) fn callback_target_session_id(callback_info: &CF_CALLBACK_INFO) -> u32 {
    if callback_info.ProcessInfo.is_null() {
        0
    } else {
        unsafe { (*callback_info.ProcessInfo).SessionId }
    }
}

pub(crate) fn callback_process_log_info(
    callback_info: &CF_CALLBACK_INFO,
) -> CallbackProcessLogInfo {
    if callback_info.ProcessInfo.is_null() {
        return CallbackProcessLogInfo {
            process_id: 0,
            image_path: "<unknown>".to_string(),
            package_name: "<unknown>".to_string(),
            application_id: "<unknown>".to_string(),
            command_line: "<unknown>".to_string(),
        };
    }

    let process_info = unsafe { &*callback_info.ProcessInfo };
    let image_path = string_from_pcwstr(process_info.ImagePath);
    let package_name = string_from_pcwstr(process_info.PackageName);
    let application_id = string_from_pcwstr(process_info.ApplicationId);
    let command_line = string_from_pcwstr(process_info.CommandLine);

    CallbackProcessLogInfo {
        process_id: process_info.ProcessId,
        image_path: if image_path.is_empty() {
            "<unknown>".to_string()
        } else {
            image_path
        },
        package_name: if package_name.is_empty() {
            "<unknown>".to_string()
        } else {
            package_name
        },
        application_id: if application_id.is_empty() {
            "<unknown>".to_string()
        } else {
            application_id
        },
        command_line: if command_line.is_empty() {
            "<unknown>".to_string()
        } else {
            command_line
        },
    }
}

pub(crate) fn callback_file_identity(callback_info: &CF_CALLBACK_INFO) -> &[u8] {
    if callback_info.FileIdentity.is_null() || callback_info.FileIdentityLength == 0 {
        &[]
    } else {
        unsafe {
            std::slice::from_raw_parts(
                callback_info.FileIdentity.cast::<u8>(),
                callback_info.FileIdentityLength as usize,
            )
        }
    }
}

pub(crate) fn convert_to_placeholder(handle: HANDLE, file_identity: Option<&[u8]>) -> Result<()> {
    let file_identity = file_identity.unwrap_or(&[]);
    let hr = unsafe {
        CfConvertToPlaceholder(
            handle,
            if file_identity.is_empty() {
                null()
            } else {
                file_identity.as_ptr().cast::<c_void>()
            },
            file_identity.len() as u32,
            0,
            null_mut(),
            null_mut(),
        )
    };
    hresult_nonneg(hr, "CfConvertToPlaceholder")
}

pub(crate) fn update_placeholder(
    handle: HANDLE,
    fs_metadata: Option<&CF_FS_METADATA>,
    file_identity: &[u8],
    dehydrate_ranges: Option<&[CF_FILE_RANGE]>,
    update_flags: CF_UPDATE_FLAGS,
) -> Result<()> {
    let hr = update_placeholder_hresult(
        handle,
        fs_metadata,
        file_identity,
        dehydrate_ranges,
        update_flags,
    );
    hresult_nonneg(hr, "CfUpdatePlaceholder")
}

pub(crate) fn update_placeholder_hresult(
    handle: HANDLE,
    fs_metadata: Option<&CF_FS_METADATA>,
    file_identity: &[u8],
    dehydrate_ranges: Option<&[CF_FILE_RANGE]>,
    update_flags: CF_UPDATE_FLAGS,
) -> i32 {
    unsafe {
        CfUpdatePlaceholder(
            handle,
            fs_metadata.map_or(null(), |metadata| metadata as *const CF_FS_METADATA),
            if file_identity.is_empty() {
                null()
            } else {
                file_identity.as_ptr().cast::<c_void>()
            },
            file_identity.len() as u32,
            dehydrate_ranges
                .map(|ranges| ranges.as_ptr())
                .unwrap_or(null()),
            dehydrate_ranges
                .map(|ranges| ranges.len() as u32)
                .unwrap_or(0),
            update_flags,
            null_mut(),
            null_mut(),
        )
    }
}

pub(crate) fn set_in_sync_state(
    handle: HANDLE,
    in_sync_state: CF_IN_SYNC_STATE,
    in_sync_usn: Option<&mut i64>,
) -> Result<()> {
    let hr = unsafe {
        CfSetInSyncState(
            handle,
            in_sync_state,
            CF_SET_IN_SYNC_FLAG_NONE,
            in_sync_usn
                .map(|value| value as *mut i64)
                .unwrap_or(null_mut()),
        )
    };
    hresult_nonneg(hr, "CfSetInSyncState")
}

pub(crate) fn set_pin_state(
    handle: HANDLE,
    pin_state: CF_PIN_STATE,
    pin_flags: CF_SET_PIN_FLAGS,
) -> Result<()> {
    let hr = unsafe { CfSetPinState(handle, pin_state, pin_flags, null_mut()) };
    hresult_nonneg(hr, "CfSetPinState")
}

pub(crate) fn hydrate_placeholder_hresult(handle: HANDLE) -> i32 {
    unsafe { CfHydratePlaceholder(handle, 0, -1, CF_HYDRATE_FLAG_NONE, null_mut()) }
}

pub(crate) fn with_cf_oplock_handle<T, F>(
    path: &Path,
    flags: CF_OPEN_FILE_FLAGS,
    callback: F,
) -> Result<T>
where
    F: FnOnce(HANDLE) -> Result<T>,
{
    let wide_path = utf16_verbatim_path(path);
    let mut protected_handle = INVALID_HANDLE_VALUE;
    let hr = unsafe { CfOpenFileWithOplock(wide_path.as_ptr(), flags, &mut protected_handle) };
    hresult_nonneg(hr, "CfOpenFileWithOplock")?;
    let protected_handle = ProtectedCfHandle(protected_handle);
    callback(protected_handle.raw())
}

fn try_metadata_update_accesses<T, E>(
    mut open: impl FnMut(u32) -> std::result::Result<T, E>,
    should_fallback: impl Fn(&E) -> bool,
) -> std::result::Result<T, (E, Option<E>)> {
    match open(FILE_WRITE_DATA) {
        Ok(value) => Ok(value),
        Err(write_data_error) if should_fallback(&write_data_error) => match open(WRITE_DAC) {
            Ok(value) => Ok(value),
            Err(write_dac_error) => Err((write_data_error, Some(write_dac_error))),
        },
        Err(write_data_error) => Err((write_data_error, None)),
    }
}

pub(crate) fn with_cf_metadata_update_handle<T, F>(path: &Path, callback: F) -> Result<T>
where
    F: FnOnce(HANDLE) -> Result<T>,
{
    let file = open_cf_metadata_update_file(path)?;
    callback(file.as_raw_handle() as HANDLE)
}

fn open_cf_metadata_update_file(path: &Path) -> Result<std::fs::File> {
    let wide_path = utf16_verbatim_path(path);
    // CfUpdatePlaceholder accepts FILE_WRITE_DATA or WRITE_DAC. Prefer the
    // ordinary Modify permission and retain WRITE_DAC as an owner-compatible
    // fallback for ACLs that do not grant FILE_WRITE_DATA or applications that
    // temporarily deny shared data writes.
    // Avoid CfOpenFileWithOplock(CF_OPEN_FILE_FLAG_WRITE_ACCESS) here because
    // that flag also requests FILE_READ_DATA and can hydrate a cold placeholder
    // before a metadata-only update.
    // Retain full sharing so metadata-only refreshes can coexist with user
    // applications. Updates that mark a placeholder in sync use
    // CF_UPDATE_FLAG_VERIFY_IN_SYNC, while identity-only conflict bookkeeping
    // never clears the local dirty state.
    let open = |desired_access| {
        let handle = unsafe {
            CreateFileW(
                wide_path.as_ptr(),
                desired_access,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(unsafe { std::fs::File::from_raw_handle(handle as _) })
        }
    };

    try_metadata_update_accesses(open, |error| {
        matches!(
            error.raw_os_error(),
            Some(code)
                if code == ERROR_ACCESS_DENIED as i32 || code == ERROR_SHARING_VIOLATION as i32
        )
    })
    .map_err(|(write_data_error, write_dac_error)| match write_dac_error {
        Some(write_dac_error) => anyhow::Error::new(write_dac_error).context(format!(
            "CreateFileW failed to open metadata update handle for {} with FILE_WRITE_DATA ({write_data_error}) or WRITE_DAC",
            path.display()
        )),
        None => anyhow::Error::new(write_data_error).context(format!(
            "CreateFileW failed to open metadata update handle for {}",
            path.display()
        )),
    })
}

pub(crate) fn report_provider_progress2(
    connection_key: CF_CONNECTION_KEY,
    transfer_key: i64,
    request_key: i64,
    provider_progress_total: i64,
    provider_progress_completed: i64,
    target_session_id: u32,
) -> Result<()> {
    let hr = unsafe {
        CfReportProviderProgress2(
            connection_key,
            transfer_key,
            request_key,
            provider_progress_total,
            provider_progress_completed,
            target_session_id,
        )
    };
    hresult_nonneg(hr, "CfReportProviderProgress2")
}

pub(crate) fn read_placeholder_standard_info(
    handle: HANDLE,
) -> Result<(CF_PLACEHOLDER_STANDARD_INFO, Vec<u8>)> {
    const HRESULT_MORE_DATA: i32 = 0x800700EAu32 as i32;

    let mut buffer_len = 4096usize.max(size_of::<CF_PLACEHOLDER_STANDARD_INFO>());
    loop {
        let mut info_buf = vec![0u8; buffer_len];
        let mut returned = 0u32;
        let hr_info = unsafe {
            CfGetPlaceholderInfo(
                handle,
                CF_PLACEHOLDER_INFO_STANDARD,
                info_buf.as_mut_ptr().cast::<c_void>(),
                info_buf.len() as u32,
                &mut returned,
            )
        };

        if hr_info == HRESULT_MORE_DATA && returned as usize > info_buf.len() {
            buffer_len = returned as usize;
            continue;
        }

        hresult_nonneg(hr_info, "CfGetPlaceholderInfo")?;
        info_buf.truncate((returned as usize).max(size_of::<CF_PLACEHOLDER_STANDARD_INFO>()));
        let info = unsafe {
            std::ptr::read_unaligned(info_buf.as_ptr().cast::<CF_PLACEHOLDER_STANDARD_INFO>())
        };
        return Ok((info, info_buf));
    }
}

pub(crate) fn path_placeholder_state_from_find(path: &Path) -> Result<CF_PLACEHOLDER_STATE> {
    let wide_path = utf16_verbatim_path(path);
    let mut find_data = WIN32_FIND_DATAW::default();
    let handle = unsafe { FindFirstFileW(wide_path.as_ptr(), &mut find_data) };
    if handle == INVALID_HANDLE_VALUE {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("FindFirstFileW failed for {}", path.display()));
    }

    let state = unsafe {
        CfGetPlaceholderStateFromAttributeTag(find_data.dwFileAttributes, find_data.dwReserved0)
    };
    unsafe {
        FindClose(handle);
    }
    Ok(state)
}

pub(crate) fn open_read_attributes_file(path: &Path) -> std::io::Result<std::fs::File> {
    let wide_path = utf16_verbatim_path(path);
    let handle = unsafe {
        CreateFileW(
            wide_path.as_ptr(),
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(std::io::Error::last_os_error());
    }

    Ok(unsafe { std::fs::File::from_raw_handle(handle as _) })
}

pub(crate) fn local_file_identity_for_path(path: &Path) -> Result<(u32, u64)> {
    let file = open_read_attributes_file(path)
        .with_context(|| format!("failed to open {} for local file identity", path.display()))?;
    local_file_identity(&file).with_context(|| format!("failed to identify {}", path.display()))
}

pub(crate) fn local_file_identity(file: &std::fs::File) -> Result<(u32, u64)> {
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    let ok = unsafe { GetFileInformationByHandle(file.as_raw_handle() as HANDLE, &mut info) };
    if ok == 0 {
        return Err(std::io::Error::last_os_error()).context("GetFileInformationByHandle failed");
    }

    let file_index = ((info.nFileIndexHigh as u64) << 32) | info.nFileIndexLow as u64;
    Ok((info.dwVolumeSerialNumber, file_index))
}

/// Metadata-only residency evidence. No file data is requested or read.
pub(crate) fn complete_on_disk_ranges(file: &std::fs::File, size: u64) -> Result<bool> {
    complete_cached_ranges(file, size, CF_PLACEHOLDER_RANGE_INFO_ONDISK)
}

pub(crate) fn complete_validated_ranges(file: &std::fs::File, size: u64) -> Result<bool> {
    complete_cached_ranges(file, size, CF_PLACEHOLDER_RANGE_INFO_VALIDATED)
}

#[cfg(test)]
pub(crate) fn hydrate_fixture_range(path: &Path, offset: i64, length: i64) -> Result<()> {
    with_cf_metadata_update_handle(path, |handle| {
        let status = unsafe {
            CfHydratePlaceholder(
                handle,
                offset,
                length,
                CF_HYDRATE_FLAG_NONE,
                std::ptr::null_mut(),
            )
        };
        hresult_nonneg(status, "hydrate owned fixture range")
    })
}

fn complete_cached_ranges(
    file: &std::fs::File,
    size: u64,
    info_class: CF_PLACEHOLDER_RANGE_INFO_CLASS,
) -> Result<bool> {
    if size == 0 {
        return Ok(true);
    }
    let length = i64::try_from(size).context("range size exceeds CFAPI limit")?;
    let mut ranges = vec![CF_FILE_RANGE::default(); 4096];
    let mut returned = 0;
    let status = unsafe {
        CfGetPlaceholderRangeInfo(
            file.as_raw_handle().cast(),
            info_class,
            0,
            length,
            ranges.as_mut_ptr().cast(),
            std::mem::size_of_val(ranges.as_slice()) as u32,
            &mut returned,
        )
    };
    anyhow::ensure!(
        status == 0,
        "CFAPI on-disk range proof unavailable: status=0x{:08x}",
        status as u32
    );
    let returned = returned as usize;
    anyhow::ensure!(
        returned <= std::mem::size_of_val(ranges.as_slice())
            && returned.is_multiple_of(std::mem::size_of::<CF_FILE_RANGE>()),
        "invalid CFAPI on-disk range response"
    );
    ranges_cover(
        &ranges[..returned / std::mem::size_of::<CF_FILE_RANGE>()],
        length,
    )
}

fn ranges_cover(ranges: &[CF_FILE_RANGE], length: i64) -> Result<bool> {
    anyhow::ensure!(length >= 0, "invalid CFAPI range query length");
    let mut covered = 0i64;
    for range in ranges {
        anyhow::ensure!(
            range.StartingOffset >= 0 && range.Length > 0,
            "invalid CFAPI on-disk range"
        );
        let end = range
            .StartingOffset
            .checked_add(range.Length)
            .context("CFAPI on-disk range overflow")?;
        anyhow::ensure!(
            range.StartingOffset >= covered,
            "overlapping or unordered CFAPI on-disk ranges"
        );
        if range.StartingOffset > covered {
            return Ok(false);
        }
        covered = end;
    }
    Ok(covered >= length)
}

pub(crate) fn placeholder_state_for_file(file: &std::fs::File) -> Result<CF_PLACEHOLDER_STATE> {
    let info = file_attribute_tag_info(file)?;
    Ok(unsafe { CfGetPlaceholderStateFromAttributeTag(info.FileAttributes, info.ReparseTag) })
}

pub(crate) fn file_attribute_tag_info(file: &std::fs::File) -> Result<FILE_ATTRIBUTE_TAG_INFO> {
    let mut info = FILE_ATTRIBUTE_TAG_INFO::default();
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle() as HANDLE,
            FileAttributeTagInfo,
            (&raw mut info).cast(),
            size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
        )
    };
    if ok == 0 {
        return Err(std::io::Error::last_os_error()).context("read source attribute tag by handle");
    }
    Ok(info)
}

fn callback_context(callback_info: &CF_CALLBACK_INFO) -> Option<&CallbackContext> {
    unsafe { (callback_info.CallbackContext as *const CallbackContext).as_ref() }
}

fn clone_callback_context(callback_info: &CF_CALLBACK_INFO) -> Option<Arc<CallbackContext>> {
    let context = callback_info.CallbackContext as *const CallbackContext;
    if context.is_null() {
        return None;
    }
    unsafe {
        Arc::increment_strong_count(context);
        Some(Arc::from_raw(context))
    }
}

struct OwnedFetchCallbackInfo {
    connection_key: CF_CONNECTION_KEY,
    volume_serial_number: u32,
    sync_root_file_id: i64,
    file_id: i64,
    file_size: i64,
    file_identity: Vec<u8>,
    normalized_path: Vec<u16>,
    transfer_key: i64,
    priority_hint: u8,
    correlation_vector: Option<windows_sys::Win32::System::CorrelationVector::CORRELATION_VECTOR>,
    process_id: u32,
    session_id: u32,
    request_key: i64,
}

struct FetchWorkItem {
    // Retained through failure/success publication, not only the network body.
    _namespace_admission: crate::namespace_fetches::FetchAdmission,
    context: Arc<CallbackContext>,
    callback_info: OwnedFetchCallbackInfo,
    fetch_data: FetchDataCallbackParams,
    cancel_flag: Arc<AtomicBool>,
}

struct FetchWorkCompletion {
    worker_index: usize,
    file_id: i64,
}

pub(crate) struct FetchWorkerPool {
    ingress: Mutex<Option<Sender<FetchWorkItem>>>,
    dispatcher: Mutex<Option<JoinHandle<()>>>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    shutting_down: Arc<AtomicBool>,
}

impl FetchWorkerPool {
    pub(crate) fn new(max_concurrency: usize) -> Result<Self> {
        if max_concurrency == 0 {
            anyhow::bail!("CFAPI fetch worker concurrency must be greater than zero");
        }
        let shutting_down = Arc::new(AtomicBool::new(false));
        let mut worker_senders = Vec::with_capacity(max_concurrency);
        let mut worker_handles = Vec::with_capacity(max_concurrency);
        let (completion_sender, completion_receiver) = channel();
        for worker_index in 0..max_concurrency {
            // The dispatcher owns the backlog. A rendezvous channel prevents
            // one worker from accumulating same-file work that would block
            // unrelated files behind FetchExecutionGate.
            let (sender, receiver) = sync_channel::<FetchWorkItem>(0);
            let completion_sender = completion_sender.clone();
            let worker_shutting_down = shutting_down.clone();
            let handle = std::thread::Builder::new()
                .name(format!("berrykeep-cfapi-fetch-{worker_index}"))
                .spawn(move || {
                    while let Ok(work) = receiver.recv() {
                        let file_id = work.callback_info.file_id;
                        if worker_shutting_down.load(Ordering::Acquire) {
                            fail_fetch_work(work);
                        } else {
                            execute_fetch_work(work);
                        }
                        if completion_sender
                            .send(FetchWorkCompletion {
                                worker_index,
                                file_id,
                            })
                            .is_err()
                        {
                            return;
                        }
                    }
                })
                .with_context(|| format!("failed starting CFAPI fetch worker {worker_index}"))?;
            worker_senders.push(sender);
            worker_handles.push(handle);
        }
        drop(completion_sender);
        let (ingress, receiver) = channel();
        let dispatcher_shutting_down = shutting_down.clone();
        let dispatcher = std::thread::Builder::new()
            .name("berrykeep-cfapi-fetch-dispatch".to_string())
            .spawn(move || {
                dispatch_fetch_work(
                    receiver,
                    worker_senders,
                    completion_receiver,
                    dispatcher_shutting_down,
                )
            })
            .context("failed starting CFAPI fetch dispatcher")?;
        Ok(Self {
            ingress: Mutex::new(Some(ingress)),
            dispatcher: Mutex::new(Some(dispatcher)),
            workers: Mutex::new(worker_handles),
            shutting_down,
        })
    }

    /// Callback threads only enqueue work here. The dispatcher applies
    /// backpressure to the bounded worker queues without turning a temporary
    /// burst into a failed hydration request.
    fn submit(&self, work: FetchWorkItem) -> Option<FetchWorkItem> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Some(work);
        }
        let ingress = self
            .ingress
            .lock()
            .expect("fetch worker ingress lock poisoned")
            .clone();
        if self.shutting_down.load(Ordering::Acquire) {
            return Some(work);
        }
        submit_fetch_or_retain(ingress, work)
    }

    /// Stops accepting callbacks, fails queued work while its connection keys
    /// are still valid, and waits for active workers before CFAPI disconnects.
    pub(crate) fn shutdown(&self) {
        if self.shutting_down.swap(true, Ordering::AcqRel) {
            return;
        }
        self.ingress
            .lock()
            .expect("fetch worker ingress lock poisoned")
            .take();

        let dispatcher = self
            .dispatcher
            .lock()
            .expect("fetch worker dispatcher lock poisoned")
            .take();
        if let Some(dispatcher) = dispatcher
            && dispatcher.join().is_err()
        {
            tracing::error!("cfapi fetch dispatcher panicked while shutting down");
        }

        let workers = std::mem::take(
            &mut *self
                .workers
                .lock()
                .expect("fetch worker handles lock poisoned"),
        );
        for worker in workers {
            if worker.join().is_err() {
                tracing::error!("cfapi fetch worker panicked while shutting down");
            }
        }
    }
}

impl Drop for FetchWorkerPool {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn dispatch_fetch_work(
    receiver: Receiver<FetchWorkItem>,
    workers: Vec<SyncSender<FetchWorkItem>>,
    completion_receiver: Receiver<FetchWorkCompletion>,
    shutting_down: Arc<AtomicBool>,
) {
    let mut next_worker = 0usize;
    let mut active_file_ids = HashSet::new();
    let mut pending_by_file_id: HashMap<i64, VecDeque<FetchWorkItem>> = HashMap::new();
    let mut ready_file_ids = VecDeque::new();
    let mut ingress_open = true;

    loop {
        if shutting_down.load(Ordering::Acquire) {
            for pending in pending_by_file_id.into_values() {
                for work in pending {
                    fail_fetch_work(work);
                }
            }
            for work in receiver.try_iter() {
                fail_fetch_work(work);
            }
            return;
        }
        while let Ok(completion) = completion_receiver.try_recv() {
            active_file_ids.remove(&completion.file_id);
            if pending_by_file_id
                .get(&completion.file_id)
                .is_some_and(|pending| !pending.is_empty())
            {
                ready_file_ids.push_back(completion.file_id);
            }
            next_worker = (completion.worker_index + 1) % workers.len();
        }

        while let Some(file_id) = ready_file_ids.pop_front() {
            if active_file_ids.contains(&file_id) {
                continue;
            }
            let work = pending_by_file_id
                .get_mut(&file_id)
                .and_then(VecDeque::pop_front);
            if pending_by_file_id
                .get(&file_id)
                .is_some_and(VecDeque::is_empty)
            {
                pending_by_file_id.remove(&file_id);
            }
            let Some(work) = work else {
                continue;
            };

            let mut pending_work = Some(work);
            let mut dispatched = false;
            let mut any_worker_connected = false;
            for offset in 0..workers.len() {
                let worker_index = (next_worker + offset) % workers.len();
                let work = pending_work
                    .take()
                    .expect("dispatcher must retain work between worker attempts");
                match workers[worker_index].try_send(work) {
                    Ok(()) => {
                        active_file_ids.insert(file_id);
                        next_worker = (worker_index + 1) % workers.len();
                        dispatched = true;
                        break;
                    }
                    Err(TrySendError::Full(returned)) => {
                        any_worker_connected = true;
                        pending_work = Some(returned);
                    }
                    Err(TrySendError::Disconnected(returned)) => pending_work = Some(returned),
                }
            }

            if dispatched {
                continue;
            }
            let work = pending_work.expect("dispatcher must retain unsent work");
            if !any_worker_connected {
                tracing::warn!("cfapi fetch dispatcher stopped because all workers disconnected");
                fail_fetch_work(work);
                for pending in pending_by_file_id.into_values() {
                    for work in pending {
                        fail_fetch_work(work);
                    }
                }
                return;
            }

            // Every worker is busy. Keep the work in the central per-file
            // queue and wait for a completion instead of spinning or parking
            // a worker behind another range for the same file.
            pending_by_file_id
                .entry(file_id)
                .or_default()
                .push_front(work);
            ready_file_ids.push_front(file_id);
            break;
        }

        if !ingress_open && ready_file_ids.is_empty() && active_file_ids.is_empty() {
            return;
        }

        if ingress_open {
            match receiver.recv_timeout(Duration::from_millis(25)) {
                Ok(work) => {
                    let file_id = work.callback_info.file_id;
                    let pending = pending_by_file_id.entry(file_id).or_default();
                    let should_schedule = pending.is_empty() && !active_file_ids.contains(&file_id);
                    pending.push_back(work);
                    if should_schedule {
                        ready_file_ids.push_back(file_id);
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    ingress_open = false;
                }
            }
        } else if let Ok(completion) = completion_receiver.recv_timeout(Duration::from_millis(25)) {
            active_file_ids.remove(&completion.file_id);
            if pending_by_file_id
                .get(&completion.file_id)
                .is_some_and(|pending| !pending.is_empty())
            {
                ready_file_ids.push_back(completion.file_id);
            }
            next_worker = (completion.worker_index + 1) % workers.len();
        }
    }
}

impl OwnedFetchCallbackInfo {
    fn capture(callback_info: &CF_CALLBACK_INFO) -> Self {
        let normalized_path = string_from_pcwstr(callback_info.NormalizedPath)
            .encode_utf16()
            .chain(std::iter::once(0))
            .collect();
        let file_identity = callback_file_identity(callback_info).to_vec();
        let correlation_vector = if callback_info.CorrelationVector.is_null() {
            None
        } else {
            Some(unsafe { *callback_info.CorrelationVector })
        };
        let (process_id, session_id) = if callback_info.ProcessInfo.is_null() {
            (0, 0)
        } else {
            let process_info = unsafe { &*callback_info.ProcessInfo };
            (process_info.ProcessId, process_info.SessionId)
        };
        Self {
            connection_key: callback_info.ConnectionKey,
            volume_serial_number: callback_info.VolumeSerialNumber,
            sync_root_file_id: callback_info.SyncRootFileId,
            file_id: callback_info.FileId,
            file_size: callback_info.FileSize,
            file_identity,
            normalized_path,
            transfer_key: callback_info.TransferKey,
            priority_hint: callback_info.PriorityHint,
            correlation_vector,
            process_id,
            session_id,
            request_key: callback_info.RequestKey,
        }
    }

    fn as_callback_info(&mut self) -> (CF_CALLBACK_INFO, Box<CF_PROCESS_INFO>) {
        let mut process_info = Box::new(CF_PROCESS_INFO {
            StructSize: size_of::<CF_PROCESS_INFO>() as u32,
            ProcessId: self.process_id,
            SessionId: self.session_id,
            ..Default::default()
        });
        let callback_info = CF_CALLBACK_INFO {
            StructSize: size_of::<CF_CALLBACK_INFO>() as u32,
            ConnectionKey: self.connection_key,
            VolumeSerialNumber: self.volume_serial_number,
            SyncRootFileId: self.sync_root_file_id,
            FileId: self.file_id,
            FileSize: self.file_size,
            FileIdentity: if self.file_identity.is_empty() {
                null()
            } else {
                self.file_identity.as_ptr().cast::<c_void>()
            },
            FileIdentityLength: self.file_identity.len() as u32,
            NormalizedPath: if self.normalized_path.is_empty() {
                null()
            } else {
                self.normalized_path.as_ptr()
            },
            TransferKey: self.transfer_key,
            PriorityHint: self.priority_hint,
            CorrelationVector: self
                .correlation_vector
                .as_mut()
                .map(|value| value as *mut _)
                .unwrap_or(null_mut()),
            ProcessInfo: process_info.as_mut(),
            RequestKey: self.request_key,
            ..Default::default()
        };
        (callback_info, process_info)
    }
}

fn fetch_failure_info(fetch_data: FetchDataCallbackParams) -> ExecuteTransferDataFailureInfo {
    ExecuteTransferDataFailureInfo {
        range: RequestedRange {
            offset: fetch_data.required_file_offset.max(0) as u64,
            length: fetch_data.required_length.max(0) as u64,
        },
        completion_status: STATUS_CLOUD_FILE_UNSUCCESSFUL,
    }
}

fn execute_fetch_work(mut work: FetchWorkItem) {
    let (callback_info, _process_info) = work.callback_info.as_callback_info();
    let failure_response = match catch_unwind(AssertUnwindSafe(|| {
        handle_callback_fetch_data(
            &callback_info,
            work.context.as_ref(),
            work.fetch_data,
            work.cancel_flag.clone(),
            &work._namespace_admission,
        )
    })) {
        Ok(failure_response) => failure_response,
        Err(_) => {
            tracing::error!("cfapi fetch-data worker panicked while processing a request");
            Some(fetch_failure_info(work.fetch_data))
        }
    };
    if let Some(failure_response) = failure_response
        && let Err(err) = execute_transfer_data_failure(&callback_info, failure_response)
    {
        tracing::info!(
            "cfapi fetch-data: failed to report transfer failure for unresolved path: {err}"
        );
    }
}

fn fail_fetch_work(mut work: FetchWorkItem) {
    let (callback_info, _process_info) = work.callback_info.as_callback_info();
    work.context
        .unregister_fetch_cancellation(&callback_info, work.fetch_data);
    if let Err(err) =
        execute_transfer_data_failure(&callback_info, fetch_failure_info(work.fetch_data))
    {
        tracing::info!("cfapi fetch-data: failed to report dispatcher failure: {err}");
    }
}

fn fetch_data_callback_params(
    callback_parameters: *const CF_CALLBACK_PARAMETERS,
) -> Option<FetchDataCallbackParams> {
    let callback_parameters = unsafe { callback_parameters.as_ref()? };
    let fetch_data = unsafe { callback_parameters.Anonymous.FetchData };
    Some(FetchDataCallbackParams {
        flags: fetch_data.Flags,
        required_file_offset: fetch_data.RequiredFileOffset,
        required_length: fetch_data.RequiredLength,
        optional_file_offset: fetch_data.OptionalFileOffset,
        optional_length: fetch_data.OptionalLength,
        last_dehydration_reason: fetch_data.LastDehydrationReason,
        last_dehydration_time: fetch_data.LastDehydrationTime,
    })
}

fn cancel_fetch_data_callback_params(
    callback_parameters: *const CF_CALLBACK_PARAMETERS,
) -> Option<CancelFetchDataCallbackParams> {
    let callback_parameters = unsafe { callback_parameters.as_ref()? };
    let cancel = unsafe { callback_parameters.Anonymous.Cancel };
    let fetch = unsafe { cancel.Anonymous.FetchData };
    Some(CancelFetchDataCallbackParams {
        file_offset: fetch.FileOffset,
        length: fetch.Length,
    })
}

fn notify_dehydrate_callback_params(
    callback_parameters: *const CF_CALLBACK_PARAMETERS,
) -> Option<NotifyDehydrateCallbackParams> {
    let callback_parameters = unsafe { callback_parameters.as_ref()? };
    let dehydrate = unsafe { callback_parameters.Anonymous.Dehydrate };
    Some(NotifyDehydrateCallbackParams {
        flags: dehydrate.Flags,
        reason: dehydrate.Reason,
    })
}

fn notify_dehydrate_completion_callback_params(
    callback_parameters: *const CF_CALLBACK_PARAMETERS,
) -> Option<NotifyDehydrateCompletionCallbackParams> {
    let callback_parameters = unsafe { callback_parameters.as_ref()? };
    let dehydrate = unsafe { callback_parameters.Anonymous.DehydrateCompletion };
    Some(NotifyDehydrateCompletionCallbackParams {
        flags: dehydrate.Flags,
        reason: dehydrate.Reason,
    })
}

fn close_completion_callback_params(
    callback_parameters: *const CF_CALLBACK_PARAMETERS,
) -> Option<CloseCompletionCallbackParams> {
    let callback_parameters = unsafe { callback_parameters.as_ref()? };
    let close_completion = unsafe { callback_parameters.Anonymous.CloseCompletion };
    Some(CloseCompletionCallbackParams {
        flags: close_completion.Flags,
    })
}

unsafe extern "system" fn callback_fetch_data(
    callback_info: *const CF_CALLBACK_INFO,
    callback_parameters: *const CF_CALLBACK_PARAMETERS,
) {
    let Some(callback_info_ref) = (unsafe { callback_info.as_ref() }) else {
        return;
    };
    let Some(fetch_data) = fetch_data_callback_params(callback_parameters) else {
        return;
    };
    let Some(context) = clone_callback_context(callback_info_ref) else {
        if let Err(err) =
            execute_transfer_data_failure(callback_info_ref, fetch_failure_info(fetch_data))
        {
            tracing::info!("cfapi fetch-data: failed to send null-context failure: {err}");
        }
        return;
    };

    let Some(namespace_admission) = context
        .namespace_fetches
        .admit(callback_info_ref.FileId as u64)
    else {
        if let Err(error) =
            execute_transfer_data_failure(callback_info_ref, fetch_failure_info(fetch_data))
        {
            tracing::debug!("cfapi fetch-data excluded by namespace operation: {error}");
        }
        return;
    };
    let fetch_worker_pool = context.fetch_worker_pool.clone();
    let cancel_flag = context.register_fetch_cancellation(callback_info_ref, fetch_data);
    let work = FetchWorkItem {
        _namespace_admission: namespace_admission,
        context: context.clone(),
        callback_info: OwnedFetchCallbackInfo::capture(callback_info_ref),
        fetch_data,
        cancel_flag,
    };
    if let Some(work) = fetch_worker_pool.submit(work) {
        fail_fetch_work(work);
    }
}

fn submit_fetch_or_retain<T>(ingress: Option<Sender<T>>, work: T) -> Option<T> {
    match ingress {
        Some(ingress) => ingress.send(work).err().map(|error| error.0),
        None => Some(work),
    }
}

unsafe extern "system" fn callback_cancel_fetch_data(
    callback_info: *const CF_CALLBACK_INFO,
    callback_parameters: *const CF_CALLBACK_PARAMETERS,
) {
    let Some(callback_info_ref) = (unsafe { callback_info.as_ref() }) else {
        return;
    };
    let Some(context) = callback_context(callback_info_ref) else {
        return;
    };
    let Some(cancel) = cancel_fetch_data_callback_params(callback_parameters) else {
        return;
    };

    handle_callback_cancel_fetch_data(callback_info_ref, context, cancel);
}

unsafe extern "system" fn callback_notify_dehydrate(
    callback_info: *const CF_CALLBACK_INFO,
    callback_parameters: *const CF_CALLBACK_PARAMETERS,
) {
    let Some(callback_info_ref) = (unsafe { callback_info.as_ref() }) else {
        return;
    };
    let Some(dehydrate) = notify_dehydrate_callback_params(callback_parameters) else {
        return;
    };

    handle_callback_notify_dehydrate(
        callback_info_ref,
        callback_context(callback_info_ref),
        dehydrate,
    );
}

unsafe extern "system" fn callback_notify_dehydrate_completion(
    callback_info: *const CF_CALLBACK_INFO,
    callback_parameters: *const CF_CALLBACK_PARAMETERS,
) {
    let Some(callback_info_ref) = (unsafe { callback_info.as_ref() }) else {
        return;
    };
    let Some(context) = callback_context(callback_info_ref) else {
        return;
    };
    let Some(dehydrate) = notify_dehydrate_completion_callback_params(callback_parameters) else {
        return;
    };

    handle_callback_notify_dehydrate_completion(callback_info_ref, context, dehydrate);
}

unsafe extern "system" fn callback_file_open(
    callback_info: *const CF_CALLBACK_INFO,
    callback_parameters: *const CF_CALLBACK_PARAMETERS,
) {
    if callback_parameters.is_null() {
        return;
    }
    let Some(callback_info_ref) = (unsafe { callback_info.as_ref() }) else {
        return;
    };
    let Some(context) = callback_context(callback_info_ref) else {
        return;
    };

    handle_callback_file_open(callback_info_ref, context);
}

unsafe extern "system" fn callback_file_close_completion(
    callback_info: *const CF_CALLBACK_INFO,
    callback_parameters: *const CF_CALLBACK_PARAMETERS,
) {
    let Some(callback_info_ref) = (unsafe { callback_info.as_ref() }) else {
        tracing::info!("close-completion: null callback_info or callback_parameters");
        return;
    };
    let Some(close_completion) = close_completion_callback_params(callback_parameters) else {
        tracing::info!("close-completion: null callback_info or callback_parameters");
        return;
    };
    let Some(context) = callback_context(callback_info_ref) else {
        tracing::info!("close-completion: null context ptr");
        return;
    };

    handle_callback_file_close_completion(callback_info_ref, context, close_completion);
}

#[cfg(test)]
mod tests {
    #[test]
    fn resident_range_proof_rejects_gaps_invalid_offsets_overlap_and_overflow() {
        let range = |offset, length| super::CF_FILE_RANGE {
            StartingOffset: offset,
            Length: length,
        };
        assert!(super::ranges_cover(&[range(0, 4096), range(4096, 4097)], 8193).unwrap());
        assert!(!super::ranges_cover(&[], 8193).unwrap());
        assert!(!super::ranges_cover(&[range(0, 4096), range(8192, 4096)], 8193).unwrap());
        for ranges in [
            vec![range(-1, 8193)],
            vec![range(0, 0)],
            vec![range(0, 4096), range(4095, 4098)],
            vec![range(0, i64::MAX), range(i64::MAX, 1)],
        ] {
            assert!(super::ranges_cover(&ranges, 8193).is_err());
        }
    }
    #[test]
    fn owned_fetch_retains_physical_root_and_volume_authority() {
        let original = super::CF_CALLBACK_INFO {
            VolumeSerialNumber: 123,
            SyncRootFileId: 456,
            FileId: 789,
            ..Default::default()
        };
        let mut owned = super::OwnedFetchCallbackInfo::capture(&original);
        let (restored, _) = owned.as_callback_info();
        assert_eq!(restored.VolumeSerialNumber, 123);
        assert_eq!(restored.SyncRootFileId, 456);
        assert_eq!(restored.FileId, 789);
    }
    #[test]
    fn rejected_fetch_retains_admission_through_failure_publication() {
        let registry = crate::namespace_fetches::NamespaceFetches::for_root(std::path::Path::new(
            r"C:\rejected-fetch-admission",
        ));
        let (sender, receiver) = std::sync::mpsc::channel();
        drop(receiver);
        let rejected =
            super::submit_fetch_or_retain(Some(sender), registry.admit(99).unwrap()).unwrap();
        assert!(
            registry.exclude(99).is_none(),
            "rejected work still owns admission while failure is published"
        );
        drop(rejected);
        assert!(registry.exclude(99).is_some());
        let rejected = super::submit_fetch_or_retain(None, registry.admit(99).unwrap()).unwrap();
        assert!(registry.exclude(99).is_none());
        drop(rejected);
        assert!(registry.exclude(99).is_some());
    }
    use super::*;
    use std::os::windows::fs::OpenOptionsExt;

    #[test]
    fn metadata_update_access_falls_back_without_requesting_read_access() {
        let mut attempts = Vec::new();
        let opened = try_metadata_update_accesses(
            |access| {
                attempts.push(access);
                if access == FILE_WRITE_DATA {
                    Err("modify permission denied")
                } else {
                    Ok("opened with owner permission")
                }
            },
            |error| *error == "modify permission denied",
        )
        .expect("WRITE_DAC fallback should succeed");

        assert_eq!(opened, "opened with owner permission");
        assert_eq!(attempts, [FILE_WRITE_DATA, WRITE_DAC]);
        assert!(attempts.iter().all(|access| access & FILE_READ_DATA == 0));
    }

    #[test]
    fn metadata_update_access_does_not_fallback_after_an_unrelated_error() {
        let mut attempts = Vec::new();
        let result = try_metadata_update_accesses(
            |access| {
                attempts.push(access);
                Err::<(), _>("file not found")
            },
            |_| false,
        );

        assert!(result.is_err());
        assert_eq!(attempts, [FILE_WRITE_DATA]);
    }

    #[test]
    fn metadata_update_handle_allows_a_concurrent_writer() {
        let root = std::env::temp_dir().join(format!(
            "berrykeep-cfapi-metadata-writer-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&root).expect("failed to create metadata handle test root");
        let path = root.join("placeholder.bin");
        std::fs::write(&path, b"local content")
            .expect("failed to create metadata handle test file");
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .open(&path)
            .expect("failed to hold a concurrent writer");

        let metadata_open = open_cf_metadata_update_file(&path);
        drop(writer);
        let metadata_open_succeeded = metadata_open.is_ok();
        drop(metadata_open);
        let _ = std::fs::remove_dir_all(root);

        assert!(
            metadata_open_succeeded,
            "metadata-only refreshes must coexist with applications that already have the file open for writing"
        );
    }

    #[test]
    fn metadata_update_handle_coexists_with_a_writer_that_denies_data_writes() {
        let root = std::env::temp_dir().join(format!(
            "berrykeep-cfapi-metadata-deny-write-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&root).expect("failed to create metadata handle test root");
        let path = root.join("placeholder.bin");
        std::fs::write(&path, b"local content")
            .expect("failed to create metadata handle test file");
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE)
            .open(&path)
            .expect("failed to hold a deny-write handle");

        let metadata_open = open_cf_metadata_update_file(&path);
        drop(writer);
        let metadata_open_succeeded = metadata_open.is_ok();
        drop(metadata_open);
        let _ = std::fs::remove_dir_all(root);

        assert!(
            metadata_open_succeeded,
            "metadata-only refreshes must fall back to non-data WRITE_DAC access when an application denies shared data writes"
        );
    }

    #[test]
    fn placeholder_state_query_supports_long_verbatim_paths() {
        let root = std::env::temp_dir().join(format!(
            "berrykeep-cfapi-long-path-{}",
            uuid::Uuid::new_v4()
        ));
        let mut directory = root.clone();
        let mut segment_index = 0;
        while directory.to_string_lossy().encode_utf16().count() <= 280 {
            directory.push(format!("segment-{segment_index:03}-abcdefghijklmnop"));
            segment_index += 1;
        }
        std::fs::create_dir_all(&directory).expect("failed to create long-path test directory");
        let path = directory.join("local-file.txt");
        std::fs::write(&path, b"local content").expect("failed to create long-path test file");
        assert!(path.to_string_lossy().encode_utf16().count() > 260);

        let state = path_placeholder_state_from_find(&path);
        let _ = std::fs::remove_dir_all(&root);

        state.expect("FindFirstFileW must classify paths longer than MAX_PATH");
    }

    #[test]
    fn fetch_worker_pool_shutdown_is_idempotent_and_closes_ingress() {
        let pool = FetchWorkerPool::new(1).expect("fetch worker pool should start");
        pool.shutdown();
        pool.shutdown();

        assert!(pool.shutting_down.load(Ordering::Acquire));
        assert!(
            pool.ingress
                .lock()
                .expect("fetch worker ingress lock poisoned")
                .is_none()
        );
    }
}
