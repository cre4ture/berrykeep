use super::execution::MoveHolds;
use super::*;
use crate::cfapi_safe_wrap::namespace_handles::{HeldNamespaceParents, OwnedStage, StageOpen};
use crate::namespace_fetches::{FetchAdmission, NamespaceFetches};
use crate::placeholder_metadata::source_proof::SourceInventory;

type EffectResult<T> = std::result::Result<T, NamespacePathError>;
fn conflict(reason: impl Into<String>) -> NamespacePathError {
    NamespacePathError::Conflict(reason.into())
}
fn retry(error: anyhow::Error) -> NamespacePathError {
    NamespacePathError::Retry(error)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum ProjectionPhase {
    Reserved,
    Creating,
    Created,
    Ready,
    Published,
    SourceDeleted,
}
#[derive(Serialize, Deserialize)]
pub(super) struct ProjectionProgress {
    pub phase: ProjectionPhase,
    pub stage_identity: Option<(u32, u64)>,
    pub source: PhysicalSourceProof,
}

pub(super) struct ProjectionHold {
    _stage: OwnedStage,
    _source_parents: Option<HeldNamespaceParents>,
    _fetch: FetchAdmission,
}

impl CfapiWork {
    pub(super) fn apply_projection(
        &self,
        lease: &WorkLease,
        job: &FileMove,
        held: &std::cell::RefCell<MoveHolds>,
    ) -> EffectResult<()> {
        let MoveRoute::Projection { path, nonce } = &job.route else {
            return Err(conflict("not a projection route"));
        };
        let progress: Option<ProjectionProgress> = lease
            .progress
            .clone()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| conflict(format!("invalid projection progress: {e}")))?;
        if progress.as_ref().is_some_and(|progress| {
            !job.effect.source.same_binding(&progress.source)
                || progress.stage_identity == Some(job.effect.source.physical_identity)
                || (matches!(
                    progress.phase,
                    ProjectionPhase::Created
                        | ProjectionPhase::Ready
                        | ProjectionPhase::Published
                        | ProjectionPhase::SourceDeleted
                ) && progress.stage_identity.is_none())
        }) {
            return Err(conflict(
                "projection receipt differs from frozen source/physical proof",
            ));
        }
        let phase = progress
            .as_ref()
            .map_or(ProjectionPhase::Reserved, |p| p.phase);
        let expected = progress.as_ref().and_then(|p| p.stage_identity);
        let checkpoint = |phase, stage_identity| -> EffectResult<()> {
            let value = serde_json::to_value(ProjectionProgress {
                phase,
                stage_identity,
                source: job.effect.source.clone(),
            })
            .map_err(|e| conflict(e.to_string()))?;
            if !self.store.checkpoint(lease, &value).map_err(retry)? {
                return Err(conflict("projection ownership superseded"));
            }
            Ok(())
        };
        // Original source never receives a new binding. Its exclusive handle is
        // retained while creating/publishing the new target and until unlink.
        let source_guard = if phase == ProjectionPhase::SourceDeleted {
            ensure_absent(&self.root, &job.effect.source.relative_path)?;
            None
        } else {
            let source = NamespacePathGuard::open_for_delete(&self.root,&job.effect.source).map_err(|error|match error {
                NamespacePathError::Retry(ref error) if super::remote_namespace::known_missing(error) => conflict("original source missing without positive cleanup receipt; provenance retained"),
                other=>other,
            })?;
            if !super::remote_namespace::clean_nonresident_or_empty(source.source_proof())
                || source.source_proof().logical_size != job.effect.source.logical_size
            {
                return Err(conflict(
                    "original projection source is no longer clean cold/empty",
                ));
            }
            Some(source)
        };
        let mut published = matches!(
            phase,
            ProjectionPhase::Published | ProjectionPhase::SourceDeleted
        );
        let acquire_target = || {
            OwnedStage::acquire(
                &self.root,
                &job.target.path,
                *nonce,
                &lease.work.key,
                StageOpen::Existing(expected),
            )
            .map_err(|error| match error {
                NamespacePathError::Retry(ref error)
                    if super::remote_namespace::known_missing(error) =>
                {
                    conflict("owned published target missing/moved; source provenance retained")
                }
                other => other,
            })
        };
        let mut stage = if published {
            ensure_absent(&self.root, path)?;
            acquire_target()?
        } else if phase == ProjectionPhase::Reserved {
            checkpoint(ProjectionPhase::Creating, None)?;
            let created = std::cell::Cell::new(false);
            match OwnedStage::acquire(
                &self.root,
                path,
                *nonce,
                &lease.work.key,
                StageOpen::Create(&created),
            ) {
                Ok(stage) => stage,
                Err(error) => {
                    if !created.get() {
                        // NtCreateFile did not succeed: no provider-created
                        // inode exists. Retry pre-effect sharing failures safely.
                        checkpoint(ProjectionPhase::Reserved, None)?;
                    }
                    return Err(match error {
                        NamespacePathError::Retry(ref error) if is_collision(error) => {
                            conflict("issued staging name already belongs to another object")
                        }
                        other => other,
                    });
                }
            }
        } else {
            match OwnedStage::acquire(
                &self.root,
                path,
                *nonce,
                &lease.work.key,
                StageOpen::Existing(expected),
            ) {
                Ok(stage) => stage,
                Err(NamespacePathError::Retry(ref error))
                    if super::remote_namespace::known_missing(error) =>
                {
                    if phase != ProjectionPhase::Ready {
                        return Err(conflict(
                            "stage disappeared without a publication receipt; no second stage created",
                        ));
                    }
                    // Ready is a durable positive physical+EA creation/binding
                    // receipt. Exact owned target is an equivalent publication,
                    // unlike mere absence of the original source.
                    published = true;
                    acquire_target()?
                }
                Err(error) => return Err(error),
            }
        };
        let physical = stage.physical_identity();
        if matches!(phase, ProjectionPhase::Reserved | ProjectionPhase::Creating) {
            checkpoint(ProjectionPhase::Created, Some(physical))?;
        }
        let registry = NamespaceFetches::for_root(&self.root);
        let target_fetch = registry.exclude(physical.1).ok_or_else(|| {
            retry(anyhow::anyhow!(
                "queued or active FETCH_DATA owns projection target"
            ))
        })?;
        // No conversion/binding can run until BOTH original and new inode FETCH
        // admissions are excluded. The creating handle already excludes readers.
        let identity = job
            .target_identity()
            .map_err(|e| conflict(format!("invalid projection identity: {e:#}")))?;
        let size = job
            .target
            .size_bytes
            .expect("validated exact target metadata");
        if !published {
            if phase == ProjectionPhase::Ready {
                stage.validate_ready(&self.root, &identity, size)?;
            } else {
                stage.prepare(&self.root, &identity, size)?;
                checkpoint(ProjectionPhase::Ready, Some(physical))?;
            }
            stage.publish(&job.target.path)?;
        }
        stage.restore_published(
            &self.root,
            &identity,
            size,
            !matches!(
                phase,
                ProjectionPhase::Published | ProjectionPhase::SourceDeleted
            ),
        )?;
        if phase != ProjectionPhase::SourceDeleted {
            checkpoint(ProjectionPhase::Published, Some(physical))?;
        }
        let source_parents = if let Some(source) = source_guard {
            let parents = source.delete_retaining_parents()?;
            checkpoint(ProjectionPhase::SourceDeleted, Some(physical))?;
            Some(parents)
        } else {
            let recovery = held.borrow().recovery.clone();
            let inventory = recovery
                .get_or_init(|| SourceInventory::scan(&self.root).map_err(|e| format!("{e:#}")))
                .as_ref()
                .map_err(|e| {
                    retry(anyhow::anyhow!(
                        "incomplete projection cleanup recovery inventory: {e}"
                    ))
                })?;
            if inventory
                .paths_for_physical_identity(job.effect.source.physical_identity)
                .next()
                .is_some()
                || inventory.sources().iter().any(|source| {
                    source.object_id == job.effect.source.object_id
                        && !(source.relative_path == job.target.path
                            && source.physical_identity == physical)
                })
            {
                return Err(conflict(
                    "original identity exists elsewhere after cleanup receipt; local provenance retained",
                ));
            }
            None
        };
        held.borrow_mut().projection = Some(ProjectionHold {
            _stage: stage,
            _source_parents: source_parents,
            _fetch: target_fetch,
        });
        Ok(())
    }

    pub(in crate::monitor::work) fn projection_reserves_upload(&self, path: &str) -> Result<bool> {
        // An owned directory can be moved while the provider is stopped. Its
        // exact active EA also reserves descendants, never a name prefix.
        let relative = crate::placeholder_metadata::source_proof::checked_relative_path(
            path.trim_end_matches('/'),
        )?;
        let mut candidate = Some(relative.as_str());
        while let Some(path) = candidate {
            let Some(owner) =
                OwnedStage::owner_at(&self.root.join(path)).map_err(anyhow::Error::new)?
            else {
                candidate = path.rsplit_once('/').map(|(parent, _)| parent);
                continue;
            };
            let Some(row) = self
                .store
                .active_work_for_keys(REMOTE_NAMESPACE_SCOPE, std::slice::from_ref(&owner.key))?
                .into_iter()
                .next()
            else {
                candidate = path.rsplit_once('/').map(|(parent, _)| parent);
                continue;
            };
            if match journal::decode::<namespace_issuance::NamespaceJob>(&row) {
                Ok(namespace_issuance::NamespaceJob {
                    operation: namespace_issuance::Operation::Move(job),
                    ..
                }) => {
                    matches!(job.route,MoveRoute::Projection {nonce,..} | MoveRoute::Anchored {nonce,..} if nonce==owner.nonce)
                }
                Ok(_) => false,
                Err(_) => true, // Unknown active authority is reserved, never erased.
            } {
                return Ok(true);
            }
            candidate = path.rsplit_once('/').map(|(parent, _)| parent);
        }
        Ok(false)
    }
}

fn ensure_absent(root: &std::path::Path, path: &str) -> EffectResult<()> {
    match std::fs::symlink_metadata(root.join(path)) {
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(())
        }
        Err(error) => Err(retry(error.into())),
        Ok(_) => Err(conflict(format!(
            "projection path reappeared or remains occupied: {path}"
        ))),
    }
}
fn is_collision(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|e| e.downcast_ref::<std::io::Error>())
        .any(|e| e.kind() == std::io::ErrorKind::AlreadyExists)
}
