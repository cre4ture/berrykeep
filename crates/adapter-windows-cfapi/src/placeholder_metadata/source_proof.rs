//! Metadata-only namespace evidence; neither capture nor revalidation proves clean content.
//! Inventory errors invalidate the entire observation. A successful walk is not an
//! atomic filesystem snapshot: executors must revalidate under their effect handle.
use crate::cfapi::cf_get_placeholder_standard_info_with_identity;
use crate::cfapi_safe_wrap::{
    local_file_identity, open_read_attributes_file, placeholder_state_for_file,
};
use crate::helpers::decode_placeholder_file_identity;
use crate::monitor::RootProbeContext;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use sync_agent_core::sync_work::ContentAvailability;
use uuid::Uuid;
use walkdir::WalkDir;
use windows_sys::Win32::Storage::CloudFilters::{
    CF_PLACEHOLDER_STATE_PARTIAL, CF_PLACEHOLDER_STATE_PLACEHOLDER,
};

/// Frozen physical and namespace identity, alongside independently observed cache facts.
/// Even `Complete` availability says nothing about whether bytes match the remote revision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhysicalSourceProof {
    pub relative_path: String,
    pub physical_identity: (u32, u64),
    pub object_id: Option<String>,
    pub revision: Option<String>,
    pub provider_instance_id: Option<Uuid>,
    pub identity_path: String,
    pub is_dir: bool,
    pub logical_size: u64,
    pub availability: ContentAvailability,
    pub on_disk_data_size: u64,
    pub modified_data_size: u64,
    pub in_sync: bool,
}

impl PhysicalSourceProof {
    /// Opens only attributes/reparse metadata. Ordinary or known-absent paths return None;
    /// unknown classification, unreadable metadata and malformed identity fail closed.
    pub fn capture(root: &Path, relative_path: &str) -> Result<Option<Self>> {
        let relative_path = checked_relative_path(relative_path)?;
        let path = root.join(&relative_path);
        let file = match open_read_attributes_file(&path) {
            Ok(file) => file,
            Err(error) if known_absence(&error) => return Ok(None),
            Err(error) => return Err(error).with_context(|| format!("open {}", path.display())),
        };
        Self::capture_from_handle(root, &relative_path, &file)
    }

    /// Reuses an executor's held handle: no proof fact is read through the pathname.
    pub(crate) fn capture_from_handle(
        root: &Path,
        relative_path: &str,
        file: &std::fs::File,
    ) -> Result<Option<Self>> {
        Self::capture_from_handle_with_context(relative_path, file, &RootProbeContext::new(root))
    }

    fn capture_from_handle_with_context(
        relative_path: &str,
        file: &std::fs::File,
        probes: &RootProbeContext<'_>,
    ) -> Result<Option<Self>> {
        let relative_path = checked_relative_path(relative_path)?;
        let metadata = file.metadata().context("read source handle metadata")?;
        let state = placeholder_state_for_file(file).context("classify source placeholder")?;
        let info = match cf_get_placeholder_standard_info_with_identity(file) {
            Ok(info) => info,
            Err(error)
                if probes
                    .ordinary_failure(&error, state & CF_PLACEHOLDER_STATE_PLACEHOLDER != 0) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error).context("inspect source placeholder"),
        };
        let identity = decode_placeholder_file_identity(info.file_identity())
            .context("malformed source placeholder identity")?;
        let on_disk_data_size = u64::try_from(info.info().OnDiskDataSize)
            .context("negative source on-disk data size")?;
        let modified_data_size = u64::try_from(info.info().ModifiedDataSize)
            .context("negative source modified data size")?;
        Ok(Some(Self {
            relative_path,
            physical_identity: local_file_identity(file)?,
            object_id: identity.object_id,
            revision: identity.remote_version,
            provider_instance_id: identity.provider_instance_id,
            identity_path: identity.path,
            is_dir: metadata.is_dir(),
            logical_size: metadata.len(),
            availability: content_availability_with_readiness(
                metadata.is_dir(),
                metadata.len(),
                on_disk_data_size,
                state,
                || {
                    info.info().ValidatedDataSize >= 0
                        && info.info().ValidatedDataSize as u64 >= metadata.len()
                        && crate::cfapi_safe_wrap::complete_on_disk_ranges(file, metadata.len())
                            .unwrap_or(false)
                        && crate::cfapi_safe_wrap::complete_validated_ranges(file, metadata.len())
                            .unwrap_or(false)
                },
            ),
            on_disk_data_size,
            modified_data_size,
            in_sync: info.info().InSyncState
                == windows_sys::Win32::Storage::CloudFilters::CF_IN_SYNC_STATE_IN_SYNC,
        }))
    }

    /// Checks physical/namespace binding only. Hydration, optional identity enrichment,
    /// dirty state and size changes require a fresh execution-policy inspection, not
    /// permanent rejection of this identity. This does not lock out user writes or
    /// prove ancestry containment: an intermediate junction can point outside root.
    /// Effect execution must separately prove containment and exclude replacement.
    pub fn revalidate(&self, root: &Path) -> Result<bool> {
        Ok(Self::capture(root, &self.relative_path)?
            .is_some_and(|current| self.same_binding(&current)))
    }

    pub(crate) fn same_binding(&self, current: &Self) -> bool {
        self.physical_identity == current.physical_identity
            && self.object_id == current.object_id
            && self.revision == current.revision
            && self.provider_instance_id == current.provider_instance_id
            && self.identity_path == current.identity_path
            && self.is_dir == current.is_dir
    }
}

/// Complete error-aware inventory; duplicate stable IDs remain explicitly ambiguous.
pub struct SourceInventory {
    sources: Vec<PhysicalSourceProof>,
    object_sources: BTreeMap<String, Vec<usize>>,
    pub ordinary_paths: BTreeSet<String>,
    physical_paths: BTreeMap<(u32, u64), BTreeSet<String>>,
}

impl SourceInventory {
    #[cfg(test)]
    pub(super) fn fixture(
        sources: Vec<PhysicalSourceProof>,
        ordinary_paths: BTreeSet<String>,
    ) -> Self {
        let mut object_sources: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (index, source) in sources.iter().enumerate() {
            if let Some(id) = &source.object_id {
                object_sources.entry(id.clone()).or_default().push(index);
            }
        }
        Self {
            physical_paths: sources.iter().fold(BTreeMap::new(), |mut paths, source| {
                paths
                    .entry(source.physical_identity)
                    .or_insert_with(BTreeSet::new)
                    .insert(source.relative_path.clone());
                paths
            }),
            sources,
            object_sources,
            ordinary_paths,
        }
    }
    pub fn scan(root: &Path) -> Result<Self> {
        if !std::fs::metadata(root)
            .context("inspect inventory root")?
            .is_dir()
        {
            bail!("source inventory root is not a directory");
        }
        let mut inventory = Self {
            sources: Vec::new(),
            object_sources: BTreeMap::new(),
            ordinary_paths: BTreeSet::new(),
            physical_paths: BTreeMap::new(),
        };
        let mut entries = WalkDir::new(root).follow_links(false).into_iter();
        let probes = RootProbeContext::new(root);
        while let Some(entry) = entries.next() {
            let entry = entry.context("incomplete source inventory traversal")?;
            if entry.depth() == 0 {
                continue;
            }
            let relative_path = entry
                .path()
                .strip_prefix(root)?
                .to_str()
                .context("non-Unicode source inventory path")?
                .replace('\\', "/");
            if super::is_internal_sync_root_relative_path(&relative_path) {
                if entry.file_type().is_dir() {
                    entries.skip_current_dir();
                }
                continue;
            }
            // Enumeration alone cannot establish that a path remained inspectable.
            // Keep this handle for classification, identity and ordinary-path evidence.
            let file = open_read_attributes_file(entry.path())
                .with_context(|| format!("open inventory path {relative_path}"))?;
            inventory
                .physical_paths
                .entry(local_file_identity(&file)?)
                .or_default()
                .insert(relative_path.clone());
            match PhysicalSourceProof::capture_from_handle_with_context(
                &relative_path,
                &file,
                &probes,
            )
            .with_context(|| format!("inspect inventory path {relative_path}"))?
            {
                Some(proof) => {
                    if let Some(object_id) = &proof.object_id {
                        inventory
                            .object_sources
                            .entry(object_id.clone())
                            .or_default()
                            .push(inventory.sources.len());
                    }
                    inventory.sources.push(proof);
                }
                None => {
                    inventory.ordinary_paths.insert(relative_path);
                }
            }
        }
        Ok(inventory)
    }

    pub fn sources(&self) -> &[PhysicalSourceProof] {
        &self.sources
    }

    /// Includes ordinary files: moving and deconverting a placeholder must not
    /// make its physical identity disappear from recovery counterevidence.
    pub fn paths_for_physical_identity(&self, identity: (u32, u64)) -> impl Iterator<Item = &str> {
        self.physical_paths
            .get(&identity)
            .into_iter()
            .flatten()
            .map(String::as_str)
    }

    pub fn unique_source(&self, object_id: &str) -> Result<Option<&PhysicalSourceProof>> {
        match self.object_sources.get(object_id).map(Vec::as_slice) {
            None => Ok(None),
            Some([index]) => Ok(Some(&self.sources[*index])),
            Some(_) => bail!("ambiguous source object ID {object_id}"),
        }
    }
}

fn known_absence(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

pub(crate) fn checked_relative_path(path: &str) -> Result<String> {
    let path = path.replace('\\', "/");
    if path.is_empty()
        || path.contains([':', '\0'])
        || path.split('/').any(|component| {
            component.is_empty() || component.trim_end_matches([' ', '.']) != component
        })
    {
        bail!("invalid source relative path");
    }
    Ok(path)
}

fn content_availability(
    is_dir: bool,
    logical_size: u64,
    on_disk: u64,
    state: u32,
) -> ContentAvailability {
    if is_dir || (logical_size != 0 && on_disk == 0) {
        ContentAvailability::MetadataOnly
    } else if logical_size == 0
        || (state & CF_PLACEHOLDER_STATE_PLACEHOLDER != 0
            && state & CF_PLACEHOLDER_STATE_PARTIAL == 0
            && on_disk >= logical_size)
    {
        ContentAvailability::Complete
    } else {
        ContentAvailability::Partial
    }
}

fn content_availability_with_readiness(
    is_dir: bool,
    logical_size: u64,
    on_disk: u64,
    state: u32,
    complete_readiness: impl FnOnce() -> bool,
) -> ContentAvailability {
    let availability = content_availability(is_dir, logical_size, on_disk, state);
    if !is_dir
        && logical_size > 0
        && on_disk >= logical_size
        && state == windows_sys::Win32::Storage::CloudFilters::CF_PLACEHOLDER_STATE_NO_STATES
        && complete_readiness()
    {
        ContentAvailability::Complete
    } else {
        availability
    }
}

#[cfg(test)]
mod tests;
