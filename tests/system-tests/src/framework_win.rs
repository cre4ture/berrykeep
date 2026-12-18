#![cfg(windows)]

use crate::framework::{ChildGuard, binary_path, lock_test_resources, path_resource_key};
use anyhow::Context;
use anyhow::{Result, bail};
use std::collections::hash_map::DefaultHasher;
use std::ffi::OsString;
use std::hash::{Hash, Hasher};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::sleep;

#[allow(dead_code)]
pub async fn start_cfapi_adapter(
    sync_root_id: &str,
    display_name: &str,
    root_path: &Path,
    server_base_url: &str,
) -> Result<ChildGuard> {
    start_cfapi_adapter_with_refresh_and_pairing(
        sync_root_id,
        display_name,
        root_path,
        server_base_url,
        500,
        None,
    )
    .await
}

#[allow(dead_code)]
pub async fn start_cfapi_adapter_with_refresh(
    sync_root_id: &str,
    display_name: &str,
    root_path: &Path,
    server_base_url: &str,
    remote_refresh_interval_ms: u64,
) -> Result<ChildGuard> {
    start_cfapi_adapter_with_refresh_and_pairing(
        sync_root_id,
        display_name,
        root_path,
        server_base_url,
        remote_refresh_interval_ms,
        None,
    )
    .await
}

#[allow(dead_code)]
pub async fn start_cfapi_adapter_with_refresh_and_pairing(
    sync_root_id: &str,
    display_name: &str,
    root_path: &Path,
    server_base_url: &str,
    remote_refresh_interval_ms: u64,
    pairing_token: Option<&str>,
) -> Result<ChildGuard> {
    start_cfapi_adapter_with_refresh_pairing_and_ca(
        sync_root_id,
        display_name,
        root_path,
        server_base_url,
        remote_refresh_interval_ms,
        pairing_token,
        None,
    )
    .await
}

#[allow(dead_code)]
pub async fn start_cfapi_adapter_with_refresh_pairing_and_ca(
    sync_root_id: &str,
    display_name: &str,
    root_path: &Path,
    server_base_url: &str,
    remote_refresh_interval_ms: u64,
    pairing_token: Option<&str>,
    server_ca_cert: Option<&Path>,
) -> Result<ChildGuard> {
    start_cfapi_adapter_with_resolved_inputs(
        sync_root_id,
        display_name,
        root_path,
        Some(server_base_url),
        remote_refresh_interval_ms,
        pairing_token,
        server_ca_cert,
        None,
        None,
    )
    .await
}

pub async fn start_cfapi_adapter_with_bootstrap(
    sync_root_id: &str,
    display_name: &str,
    root_path: &Path,
    remote_refresh_interval_ms: u64,
    bootstrap_file: &Path,
) -> Result<ChildGuard> {
    start_cfapi_adapter_with_resolved_inputs(
        sync_root_id,
        display_name,
        root_path,
        None,
        remote_refresh_interval_ms,
        None,
        None,
        Some(bootstrap_file),
        None,
    )
    .await
}

pub async fn start_cfapi_adapter_with_bootstrap_and_local_appdata(
    sync_root_id: &str,
    display_name: &str,
    root_path: &Path,
    remote_refresh_interval_ms: u64,
    bootstrap_file: &Path,
    local_appdata_dir: &Path,
) -> Result<ChildGuard> {
    start_cfapi_adapter_with_resolved_inputs(
        sync_root_id,
        display_name,
        root_path,
        None,
        remote_refresh_interval_ms,
        None,
        None,
        Some(bootstrap_file),
        Some(local_appdata_dir),
    )
    .await
}

pub async fn start_cfapi_adapter_with_local_appdata(
    sync_root_id: &str,
    display_name: &str,
    root_path: &Path,
    remote_refresh_interval_ms: u64,
    local_appdata_dir: &Path,
) -> Result<ChildGuard> {
    start_cfapi_adapter_with_resolved_inputs(
        sync_root_id,
        display_name,
        root_path,
        None,
        remote_refresh_interval_ms,
        None,
        None,
        None,
        Some(local_appdata_dir),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn start_cfapi_adapter_with_resolved_inputs(
    sync_root_id: &str,
    display_name: &str,
    root_path: &Path,
    server_base_url: Option<&str>,
    remote_refresh_interval_ms: u64,
    pairing_token: Option<&str>,
    server_ca_cert: Option<&Path>,
    bootstrap_file: Option<&Path>,
    local_appdata_dir: Option<&Path>,
) -> Result<ChildGuard> {
    let os_integration_bin = binary_path("os-integration")?;
    let root_path_arg = root_path.to_string_lossy().to_string();
    let resource_guards = lock_test_resources([
        "windows-cfapi-adapter".to_string(),
        path_resource_key(root_path),
    ])
    .await;
    let unique_sync_root_id = {
        let mut hasher = DefaultHasher::new();
        root_path_arg.hash(&mut hasher);
        // Keep long descriptive test IDs compact, preserving the unique suffix
        // and the exact ID saved for cleanup.
        let label: String = sync_root_id.chars().take(47).collect();
        format!("{label}.{:016x}", hasher.finish())
    };

    let unregister_args = cfapi_unregister_args(root_path, &unique_sync_root_id);

    let mut command = Command::new(&os_integration_bin);
    command
        .arg("serve")
        .arg("--sync-root-id")
        .arg(&unique_sync_root_id)
        .arg("--display-name")
        .arg(display_name)
        .arg("--root-path")
        .arg(&root_path_arg)
        .arg("--remote-refresh-interval-ms")
        .arg(remote_refresh_interval_ms.to_string());

    if let Some(server_base_url) = server_base_url {
        command.arg("--server-base-url").arg(server_base_url);
    }

    if let Some(pairing_token) = pairing_token {
        command.arg("--pairing-token").arg(pairing_token);
    }
    if let Some(server_ca_cert) = server_ca_cert {
        command.arg("--server-ca-pem-file").arg(server_ca_cert);
    }
    if let Some(bootstrap_file) = bootstrap_file {
        command.arg("--bootstrap-file").arg(bootstrap_file);
    }
    if let Some(local_appdata_dir) = local_appdata_dir {
        command.env("LOCALAPPDATA", local_appdata_dir);
        command.env(
            "BERRYKEEP_CFAPI_CLOSE_UPLOAD_TRACE_FILE",
            local_appdata_dir.join("close-upload.debug.log"),
        );
    }

    let (stdout_stdio, stderr_stdio) = if let Some(local_appdata_dir) = local_appdata_dir {
        std::fs::create_dir_all(local_appdata_dir).with_context(|| {
            format!(
                "failed creating os-integration log directory {}",
                local_appdata_dir.display()
            )
        })?;
        let stdout_log = local_appdata_dir.join("os-integration.stdout.log");
        let stderr_log = local_appdata_dir.join("os-integration.stderr.log");
        let stdout_file = std::fs::File::create(&stdout_log).with_context(|| {
            format!(
                "failed creating os-integration stdout log {}",
                stdout_log.display()
            )
        })?;
        let stderr_file = std::fs::File::create(&stderr_log).with_context(|| {
            format!(
                "failed creating os-integration stderr log {}",
                stderr_log.display()
            )
        })?;
        (Stdio::from(stdout_file), Stdio::from(stderr_file))
    } else {
        (Stdio::inherit(), Stdio::inherit())
    };

    let child = match command.stdout(stdout_stdio).stderr(stderr_stdio).spawn() {
        Ok(child) => child,
        Err(error) => {
            unregister_cfapi_sync_root(&os_integration_bin, root_path, &unique_sync_root_id)
                .await
                .ok();
            return Err(error).context("failed to spawn os-integration serve");
        }
    };

    sleep(Duration::from_secs(2)).await;
    Ok(
        ChildGuard::with_resources(child, resource_guards).with_cleanup_command(
            os_integration_bin,
            unregister_args,
            format!("os-integration unregister {}", root_path.display()),
        ),
    )
}

fn cfapi_unregister_args(root_path: &Path, sync_root_id: &str) -> Vec<OsString> {
    vec![
        OsString::from("unregister"),
        OsString::from("--root-path"),
        root_path.as_os_str().to_os_string(),
        OsString::from("--sync-root-id"),
        OsString::from(sync_root_id),
    ]
}

async fn unregister_cfapi_sync_root(
    os_integration_bin: &Path,
    root_path: &Path,
    sync_root_id: &str,
) -> Result<()> {
    let output = Command::new(os_integration_bin)
        .args(cfapi_unregister_args(root_path, sync_root_id))
        .output()
        .await
        .context("failed to execute os-integration unregister")?;
    if !output.status.success() {
        bail!(
            "os-integration unregister failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

pub async fn pin_cfapi_placeholder(
    root_path: &Path,
    relative_path: &str,
    wait: bool,
) -> Result<()> {
    let os_integration_bin = binary_path("os-integration")?;
    let mut command = Command::new(os_integration_bin);
    command
        .arg("pin")
        .arg("--root-path")
        .arg(root_path)
        .arg("--path")
        .arg(relative_path)
        .arg("--timeout-ms")
        .arg("180000")
        .arg("--poll-interval-ms")
        .arg("200");
    if wait {
        command.arg("--wait");
    }

    let output = command
        .output()
        .await
        .context("failed to execute os-integration pin")?;
    if !output.status.success() {
        bail!(
            "os-integration pin failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    Ok(())
}

pub async fn cancel_cfapi_placeholder_hydration(
    root_path: &Path,
    relative_path: &str,
) -> Result<()> {
    let os_integration_bin = binary_path("os-integration")?;
    let output = Command::new(os_integration_bin)
        .arg("cancel-hydration")
        .arg("--root-path")
        .arg(root_path)
        .arg("--path")
        .arg(relative_path)
        .output()
        .await
        .context("failed to execute os-integration cancel-hydration")?;
    if !output.status.success() {
        bail!(
            "os-integration cancel-hydration failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    Ok(())
}
