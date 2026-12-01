//! Hydration authority comes from the callback's still-current physical binding.
//! Attribute-only handles permit application reads/writes. Namespace admission
//! prevents provider effects until transfer/failure publication has finished.
use super::*;
use crate::cfapi_safe_wrap::namespace_handles::{final_handle_name, nt_handle_name};
use crate::cfapi_safe_wrap::{local_file_identity, open_read_attributes_file};
use crate::namespace_fetches::FetchAdmission;
use crate::placeholder_metadata::source_proof::{PhysicalSourceProof, checked_relative_path};

pub(super) struct FetchAuthority<'a> {
    pub path: String,
    pub object_id: String,
    pub revision: String,
    _source: std::fs::File,
    _root: std::fs::File,
    _admission: &'a FetchAdmission,
}

pub(super) fn validate<'a>(
    root: &Path,
    provider: uuid::Uuid,
    callback: &CF_CALLBACK_INFO,
    registry: &Arc<crate::namespace_fetches::NamespaceFetches>,
    admission: &'a FetchAdmission,
) -> Result<FetchAuthority<'a>> {
    anyhow::ensure!(
        admission.covers_fetch(registry, callback.FileId as u64),
        "fetch admission does not protect this root/file"
    );
    let identity = decode_placeholder_file_identity(callback_file_identity(callback))
        .context("fetch callback has no interpretable bound identity")?;
    let path = checked_relative_path(&identity.path)?;
    anyhow::ensure!(
        path == identity.path,
        "fetch identity path is not canonical"
    );
    let object_id = identity
        .object_id
        .filter(|id| !id.is_empty())
        .context("fetch callback lacks stable object identity")?;
    let revision = identity
        .remote_version
        .filter(|revision| !revision.is_empty())
        .context("fetch callback lacks exact remote revision")?;
    anyhow::ensure!(
        identity.provider_instance_id == Some(provider),
        "fetch callback provider changed"
    );

    let root_handle = open_read_attributes_file(root).context("open fetch root metadata")?;
    let (volume, root_id) = local_file_identity(&root_handle)?;
    anyhow::ensure!(
        volume == callback.VolumeSerialNumber && root_id == callback.SyncRootFileId as u64,
        "fetch callback root/volume identity changed"
    );
    let source = open_read_attributes_file(&root.join(path.replace('/', "\\")))
        .context("open fetch source metadata")?;
    let fresh = PhysicalSourceProof::capture_from_handle(root, &path, &source)?
        .context("fetch source is no longer a bound placeholder")?;
    anyhow::ensure!(
        !fresh.is_dir
            && fresh.physical_identity == (volume, callback.FileId as u64)
            && fresh.object_id.as_deref() == Some(object_id.as_str())
            && fresh.revision.as_deref() == Some(revision.as_str())
            && fresh.provider_instance_id == Some(provider)
            && fresh.identity_path == path,
        "fetch callback physical or namespace binding changed"
    );
    let root_name = final_handle_name(&root_handle)?;
    let source_name = final_handle_name(&source)?;
    let expected = format!(
        "{}\\{}",
        root_name.trim_end_matches('\\'),
        path.replace('/', "\\")
    );
    anyhow::ensure!(
        source_name == expected,
        "fetch source actual spelling/containment changed"
    );
    let callback_path = string_from_pcwstr(callback.NormalizedPath).replace('/', "\\");
    let matches = if callback_path.starts_with("\\Device\\") {
        callback_path == nt_handle_name(&source)?
    } else {
        let dos = source_name.strip_prefix(r"\\?\").unwrap_or(&source_name);
        let callback_dos = callback_path
            .strip_prefix(r"\\?\")
            .unwrap_or(&callback_path);
        callback_path == source_name
            || (dos.as_bytes().get(1) == Some(&b':')
                && callback_dos.as_bytes().get(1) == Some(&b':')
                && dos[..2].eq_ignore_ascii_case(&callback_dos[..2])
                && dos[2..] == callback_dos[2..])
            || (dos.as_bytes().get(1) == Some(&b':') && callback_path == dos[2..])
    };
    anyhow::ensure!(
        matches,
        "fetch callback actual path does not match the held source"
    );
    Ok(FetchAuthority {
        path,
        object_id,
        revision,
        _source: source,
        _root: root_handle,
        _admission: admission,
    })
}

#[cfg(test)]
mod tests;
