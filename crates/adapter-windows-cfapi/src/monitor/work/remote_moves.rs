//! Immutable file placements. A completion occurrence is distinct
//! from object revision: replication may restore a path without changing either
//! the object, inode or revision.
use super::*;
#[cfg(test)]
use crate::placeholder_metadata::namespace_plan::NamespacePlan;
use crate::placeholder_metadata::namespace_plan::{NamespaceEffect, NamespaceEffectKind};
use crate::placeholder_metadata::source_proof::PhysicalSourceProof;
use crate::placeholder_metadata::{NamespacePathError, NamespacePathGuard};
use sync_agent_core::sync_work::{ObservationChange, PublicationOutcome, WorkLease};

mod anchored;
mod execution;
mod projection;
pub(super) use execution::RecoveryInventory;
pub(super) const PLACEMENT_SCOPE: &str = "cfapi-accepted-placement";
pub(super) const MOVE_FENCE_SCOPE: &str = "cfapi-remote-move-sources";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Placement {
    pub(super) occurrence: uuid::Uuid,
    pub(super) object_id: String,
    pub(super) path: String,
    pub(super) revision: String,
    pub(super) present: bool,
    pub(super) accepted_work_key: String,
}

impl Placement {
    pub(super) fn accepts(&self, id: &str, revision: &str, path: &str) -> bool {
        self.present && self.object_id == id && self.revision == revision && self.path == path
    }
    pub(super) fn validate_key(&self, key: &str) -> Result<()> {
        anyhow::ensure!(
            self.object_id == key
                && !self.occurrence.is_nil()
                && !self.accepted_work_key.is_empty()
                && !self.revision.is_empty()
                && journal::path(&self.path).as_deref() == Some(self.path.as_str()),
            "invalid accepted placement proof"
        );
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct FileMove {
    pub(super) effect: NamespaceEffect,
    pub(super) before: PriorPath,
    target_before: Option<PriorPath>,
    pub(super) previous_placement: Option<Placement>,
    pub(super) target_placement: Placement,
    pub(super) target: sync_core::NamespaceEntry,
    source_fence: Option<RevisionFence>,
    pub(super) route: MoveRoute,
    warm_fingerprint: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub(super) enum MoveRoute {
    SameParent,
    Projection { path: String, nonce: uuid::Uuid },
    Anchored { path: String, nonce: uuid::Uuid },
}

impl journal::JournalPayload for FileMove {
    fn validate(&self, job: &PlannedWork) -> Result<()> {
        let NamespaceEffectKind::MoveFile {
            target_path,
            target_revision,
        } = &self.effect.kind
        else {
            anyhow::bail!("unsupported file move kind")
        };
        let source = &self.effect.source;
        let id = source.object_id.as_deref().filter(|id| !id.is_empty());
        self.target_placement.validate_key(id.unwrap_or_default())?;
        anyhow::ensure!(
            !source.is_dir
                && id.is_some()
                && source
                    .revision
                    .as_deref()
                    .is_some_and(|revision| !revision.is_empty() && revision.trim() == revision)
                && !target_revision.is_empty()
                && target_revision.trim() == target_revision
                && self.before.object_id == source.object_id
                && self.before.revision == source.revision
                && !self.before.is_dir
                && source.identity_path == source.relative_path
                && journal::path(&source.relative_path).as_deref()
                    == Some(source.relative_path.as_str())
                && journal::path(target_path).as_deref() == Some(target_path.as_str())
                && source.relative_path != *target_path
                && self.target.kind == sync_core::EntryKind::File
                && self.target.path == *target_path
                && self.target.object_id == source.object_id
                && self.target.version.as_deref() == Some(target_revision)
                && self
                    .target
                    .size_bytes
                    .is_some_and(|size| size <= i64::MAX as u64)
                && self.target_placement.path == *target_path
                && self.target_placement.object_id.as_str() == id.unwrap_or_default()
                && self.target_placement.revision == *target_revision
                && self.target_placement.present
                && self.target_placement.accepted_work_key == job.key
                && job.key == operation_key(&self.effect, self.previous_placement.as_ref())?
                && job.resource == format!("remote-namespace:{}", id.unwrap_or_default()),
            "unsupported or inconsistent immutable file placement"
        );
        self.target_identity()?;
        if let Some(fingerprint) = &self.warm_fingerprint {
            anyhow::ensure!(
                !fingerprint.trim().is_empty()
                    && matches!(
                        self.route,
                        MoveRoute::SameParent | MoveRoute::Anchored { .. }
                    )
                    && self.target.content_fingerprint.as_ref() == Some(fingerprint)
                    && self.target.size_bytes == Some(source.logical_size),
                "warm move requires same exact source/target fingerprint and size"
            );
        }
        match &self.route {
            MoveRoute::SameParent => anyhow::ensure!(
                parent(&source.relative_path) == parent(target_path),
                "same-parent route differs"
            ),
            MoveRoute::Projection { path, nonce } => {
                anyhow::ensure!(
                    parent(&source.relative_path) != parent(target_path)
                        && journal::path(path).as_deref() == Some(path.as_str())
                        && parent(path) == parent(target_path)
                        && path.rsplit('/').next()
                            == Some(format!(".berrykeep-stage-{nonce}").as_str())
                        && path != target_path
                        && !nonce.is_nil(),
                    "invalid issued projection stage"
                );
            }
            MoveRoute::Anchored { path, nonce } => {
                anyhow::ensure!(
                    self.warm_fingerprint.is_some()
                        && parent(&source.relative_path) != parent(target_path)
                        && parent(target_path).is_some()
                        && journal::path(path).as_deref() == Some(path.as_str())
                        && parent(path) == parent(target_path)
                        && path != target_path
                        && path.rsplit('/').next()
                            == Some(format!(".berrykeep-anchor-{nonce}").as_str())
                        && !nonce.is_nil(),
                    "invalid immutable directory anchor"
                );
            }
        }
        if let Some(previous) = &self.previous_placement {
            previous.validate_key(id.expect("validated ID"))?;
        }
        if let Some(fence) = &self.source_fence {
            anyhow::ensure!(
                Some(fence.object_id.as_str()) == id
                    && Some(&fence.revision) == source.revision.as_ref(),
                "source fence proof differs from source binding"
            );
        }
        Ok(())
    }
}

impl FileMove {
    fn target_identity(&self) -> Result<crate::helpers::PlaceholderFileIdentity> {
        let target = &self.target;
        anyhow::ensure!(
            target.modified_at_unix.is_none_or(|timestamp| {
                crate::helpers::unix_seconds_to_windows_file_time(timestamp).is_some()
            }),
            "target timestamp exceeds filesystem range"
        );
        let mut identity = crate::helpers::PlaceholderFileIdentity::new(&target.path);
        identity.object_id = target.object_id.clone();
        identity.provider_instance_id = self.effect.source.provider_instance_id;
        identity.remote_version = target.version.clone();
        identity.remote_content_hash = target.content_hash.clone();
        identity.remote_content_fingerprint = target.content_fingerprint.clone();
        identity.remote_size_bytes = target.size_bytes;
        identity.remote_modified_at_unix = target.modified_at_unix;
        identity.set_remote_media(target.media.clone());
        identity.promote_remote_to_in_sync_content_baseline();
        let encoded = identity.encoded();
        let decoded = crate::helpers::decode_placeholder_file_identity(&encoded);
        anyhow::ensure!(
            encoded.len() <= 4096
                && decoded
                    .as_ref()
                    .is_some_and(|decoded| decoded.object_id == identity.object_id
                        && decoded.path == identity.path
                        && decoded.remote_version == identity.remote_version
                        && decoded.provider_instance_id == identity.provider_instance_id),
            "target binding cannot be represented exactly within CFAPI identity limit"
        );
        if let Some(fingerprint) = self.warm_fingerprint.as_ref() {
            anyhow::ensure!(
                decoded
                    .as_ref()
                    .is_some_and(|decoded| decoded.remote_content_fingerprint.as_ref()
                        == Some(fingerprint)
                        && decoded.in_sync_content_fingerprint.as_ref() == Some(fingerprint)
                        && decoded.remote_size_bytes == target.size_bytes
                        && decoded.remote_modified_at_unix == target.modified_at_unix),
                "required warm target metadata cannot be represented exactly"
            );
        }
        Ok(identity)
    }
}

#[cfg(test)]
pub(super) fn validate_payload(job: &PlannedWork) -> Result<()> {
    namespace_issuance::validate_payload(job)
}

pub(super) fn operation_key(
    effect: &NamespaceEffect,
    previous: Option<&Placement>,
) -> Result<String> {
    Ok(format!(
        "{}:{}",
        effect.key,
        blake3::hash(&serde_json::to_vec(&previous)?).to_hex()
    ))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum MovePhase {
    Prepared,
    Renamed,
    Bound,
}
#[derive(Serialize, Deserialize)]
struct MoveProgress {
    phase: MovePhase,
    source: PhysicalSourceProof,
}

impl CfapiWork {
    #[cfg(test)]
    pub(crate) fn enqueue_remote_file_moves(
        &self,
        plan: &NamespacePlan,
        snapshot: &sync_core::SyncSnapshot,
    ) -> Result<Vec<String>> {
        Ok(self.issue_namespace(plan, snapshot)?.inserted)
    }
    pub(super) fn prepare_file_move(
        &self,
        input: namespace_issuance::Preparation<'_>,
    ) -> Result<FileMove> {
        let namespace_issuance::Preparation {
            effect,
            before,
            target_before,
            target,
            previous,
            source_fence,
            key,
        } = input;
        let NamespaceEffectKind::MoveFile {
            target_path,
            target_revision,
        } = &effect.kind
        else {
            anyhow::bail!("unsupported move effect")
        };
        let target = target.ok_or_else(|| {
            anyhow::anyhow!("move requires one exact object/revision metadata entry")
        })?;
        let id = effect
            .source
            .object_id
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("unbound move source"))?;
        let warm_fingerprint = if effect.source.on_disk_data_size > 0
            || (target.content_fingerprint.is_some()
                && target.size_bytes == Some(effect.source.logical_size))
        {
            let certificate = self.capture_namespace_fingerprint(effect)?;
            if effect.source.on_disk_data_size > 0 {
                Some(
                    certificate
                        .ok_or_else(|| anyhow::anyhow!("warm move has no exact R1 fingerprint"))?,
                )
            } else {
                certificate.filter(|fp| target.content_fingerprint.as_ref() == Some(fp))
            }
        } else {
            None
        };
        let route = if parent(&effect.source.relative_path) == parent(target_path) {
            MoveRoute::SameParent
        } else if warm_fingerprint.is_some() {
            let nonce = uuid::Uuid::new_v4();
            let parent = parent(target_path).ok_or_else(|| {
                anyhow::anyhow!("same-content cross-directory target parent cannot be root yet")
            })?;
            MoveRoute::Anchored {
                path: format!("{parent}/.berrykeep-anchor-{nonce}"),
                nonce,
            }
        } else {
            let nonce = uuid::Uuid::new_v4();
            MoveRoute::Projection {
                path: parent(target_path).map_or_else(
                    || format!(".berrykeep-stage-{nonce}"),
                    |parent| format!("{parent}/.berrykeep-stage-{nonce}"),
                ),
                nonce,
            }
        };
        Ok(FileMove {
            effect: effect.clone(),
            before,
            target_before,
            previous_placement: previous,
            target_placement: Placement {
                occurrence: uuid::Uuid::new_v4(),
                object_id: id.into(),
                path: target_path.clone(),
                revision: target_revision.clone(),
                present: true,
                accepted_work_key: key,
            },
            target: target.clone(),
            source_fence,
            route,
            warm_fingerprint,
        })
    }
}

#[cfg(test)]
mod tests;

fn parent(path: &str) -> Option<&str> {
    path.rsplit_once('/').map(|(parent, _)| parent)
}
