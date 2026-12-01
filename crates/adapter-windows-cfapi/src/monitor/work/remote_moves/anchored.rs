//! Same-inode cross-directory moves with durable, independently owned parent
//! housekeeping. A missing source or missing anchor is never a positive receipt.
use super::execution::MoveHolds;
use super::*;
use crate::cfapi_safe_wrap::namespace_handles::{AnchoredMoveGuard, StageOpen};
type EffectResult<T> = std::result::Result<T, NamespacePathError>;
fn conflict(reason: impl Into<String>) -> NamespacePathError {
    NamespacePathError::Conflict(reason.into())
}
fn retry(error: anyhow::Error) -> NamespacePathError {
    NamespacePathError::Retry(error)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(super) enum AnchorPhase {
    Reserved,
    Creating,
    Created,
    Prepared,
    Renamed,
    Bound,
    Deleted,
}
#[derive(Serialize, Deserialize)]
pub(super) struct AnchorProgress {
    pub phase: AnchorPhase,
    pub parent_identity: (u32, u64),
    pub anchor_identity: Option<(u32, u64)>,
    pub source: PhysicalSourceProof,
}

impl CfapiWork {
    pub(super) fn apply_anchored_move(
        &self,
        lease: &WorkLease,
        job: &FileMove,
        held: &std::cell::RefCell<MoveHolds>,
    ) -> EffectResult<()> {
        let MoveRoute::Anchored { path, nonce } = &job.route else {
            return Err(conflict("not an anchored file route"));
        };
        let source = &job.effect.source;
        let target = &job.target;
        let fingerprint = job
            .warm_fingerprint
            .as_deref()
            .ok_or_else(|| conflict("same-content move has no frozen fingerprint"))?;
        let identity = job
            .target_identity()
            .map_err(|e| conflict(format!("invalid target binding: {e:#}")))?;
        let progress: Option<AnchorProgress> = lease
            .progress
            .clone()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| conflict(format!("invalid anchored progress: {e}")))?;
        if progress.as_ref().is_some_and(|p| {
            !source.same_binding(&p.source)
                || p.source.logical_size != source.logical_size
                || (p.phase >= AnchorPhase::Created && p.anchor_identity.is_none())
                || p.anchor_identity == Some(source.physical_identity)
                || p.anchor_identity == Some(p.parent_identity)
        }) {
            return Err(conflict(
                "anchored receipt differs from immutable source/parent proof",
            ));
        }
        let phase = progress.as_ref().map(|p| p.phase);
        let receipted = phase.is_some_and(|phase| phase >= AnchorPhase::Renamed);
        let mut guard = if receipted {
            match std::fs::symlink_metadata(self.root.join(&source.relative_path)) {
                Ok(_) => {
                    return Err(conflict(
                        "original source name reappeared after positive move receipt",
                    ));
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                    ) => {}
                Err(error) => return Err(retry(error.into())),
            }
            let fresh = PhysicalSourceProof::capture(&self.root, &target.path)
                .map_err(retry)?
                .ok_or_else(|| conflict("receipted anchored target missing or unbound"))?;
            if fresh.physical_identity != source.physical_identity
                || fresh.object_id != source.object_id
                || fresh.provider_instance_id != source.provider_instance_id
                || fresh.is_dir
                || !((fresh.identity_path == source.identity_path
                    && fresh.revision == source.revision)
                    || (fresh.identity_path == target.path && fresh.revision == target.version))
            {
                return Err(conflict(
                    "anchored target replaced or independently rebound",
                ));
            }
            NamespacePathGuard::open_for_move(&self.root, &fresh, None)?
        } else {
            NamespacePathGuard::open_for_move(&self.root,source,None).map_err(|error|match error {
                NamespacePathError::Retry(ref error) if super::super::remote_namespace::known_missing(error)=>conflict("source missing without positive rename receipt; namespace ambiguity retained"),
                other=>other,
            })?
        };
        if guard.source_proof().logical_size != source.logical_size
            || guard.source_in_sync_fingerprint()?.as_deref() != Some(fingerprint)
        {
            return Err(conflict(
                "frozen same-content source size/certificate changed",
            ));
        }
        if guard.source_proof().on_disk_data_size > 0 {
            guard = if receipted {
                guard.verify_warm_move_receipt(&self.root, fingerprint, source)?
            } else {
                guard.verify_warm_file(&self.root, fingerprint)?
            };
        } else if guard.source_proof().modified_data_size != 0
            || (!receipted
                && !super::super::remote_namespace::clean_nonresident_or_empty(
                    guard.source_proof(),
                ))
        {
            return Err(conflict("anchored source cache/dirty policy changed"));
        }
        let mut anchor = AnchoredMoveGuard::prepare(
            &self.root,
            guard,
            path,
            *nonce,
            &lease.work.key,
            progress.as_ref().map(|p| p.parent_identity),
        )?;
        let parent_identity = anchor.parent_identity();
        let checkpoint = |phase, anchor_identity| -> EffectResult<()> {
            let progress = AnchorProgress {
                phase,
                parent_identity,
                anchor_identity,
                source: source.clone(),
            };
            let value = serde_json::to_value(progress).map_err(|e| conflict(e.to_string()))?;
            if !self.store.checkpoint(lease, &value).map_err(retry)? {
                return Err(conflict("anchored ownership superseded"));
            }
            Ok(())
        };
        if phase == Some(AnchorPhase::Deleted) {
            anchor.confirm_cleaned()?;
        } else if phase.is_none() || phase == Some(AnchorPhase::Reserved) {
            checkpoint(AnchorPhase::Creating, None)?;
            let created = std::cell::Cell::new(false);
            match anchor.open(StageOpen::Create(&created)) {
                Ok(()) => {}
                Err(error) => {
                    if !created.get() {
                        // Direct native failure proves no new inode was created;
                        // retain an independently retryable pre-effect phase.
                        checkpoint(AnchorPhase::Reserved, None)?;
                    }
                    return Err(match error {
                        NamespacePathError::Retry(ref error)
                            if error
                                .chain()
                                .filter_map(|cause| cause.downcast_ref::<std::io::Error>())
                                .any(|error| error.kind() == std::io::ErrorKind::AlreadyExists) =>
                        {
                            conflict(
                                "issued directory origin name already belongs to another object",
                            )
                        }
                        other => other,
                    });
                }
            }
            checkpoint(AnchorPhase::Created, anchor.anchor_identity())?;
        } else {
            anchor
                .open(StageOpen::Existing(
                    progress.as_ref().and_then(|p| p.anchor_identity),
                ))
                .map_err(|error| match error {
                    NamespacePathError::Retry(ref error)
                        if super::super::remote_namespace::known_missing(error) =>
                    {
                        conflict("directory origin missing without positive cleanup receipt")
                    }
                    other => other,
                })?;
            if phase == Some(AnchorPhase::Creating) {
                checkpoint(AnchorPhase::Created, anchor.anchor_identity())?;
            }
        }
        if !receipted {
            anchor.allow_rename()?;
            checkpoint(AnchorPhase::Prepared, anchor.anchor_identity())?;
            anchor.rename(&target.path)?;
            checkpoint(AnchorPhase::Renamed, anchor.anchor_identity())?;
        }
        let fresh = anchor.source_mut().refresh_proof(&self.root)?;
        let already_bound = fresh.identity_path == target.path
            && fresh.revision == target.version
            && fresh.in_sync
            && fresh.modified_data_size == 0
            && fresh.logical_size == source.logical_size
            && anchor.source().matches_encoded_identity(&identity)?;
        if !already_bound {
            if phase.is_some_and(|phase| phase >= AnchorPhase::Bound) {
                return Err(conflict("bound anchored target changed after receipt"));
            }
            anchor
                .source_mut()
                .bind_same_content_moved_file(&identity, source.logical_size)?;
        }
        if phase != Some(AnchorPhase::Deleted) {
            checkpoint(AnchorPhase::Bound, anchor.anchor_identity())?;
            anchor.cleanup()?;
            checkpoint(AnchorPhase::Deleted, anchor.anchor_identity())?;
        }
        // Strong B, source's same inode capability and FETCH admission survive
        // atomic observation publication and infallible RAM/inventory update.
        let mut holds = held.borrow_mut();
        holds.anchored = Some(anchor);
        Ok(())
    }
}
