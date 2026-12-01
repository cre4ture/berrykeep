use super::*;
#[cfg(test)]
use crate::placeholder_metadata::namespace_plan::NamespacePlan;
use crate::placeholder_metadata::namespace_plan::{
    ContentRequirement, NamespaceEffect, NamespaceEffectKind,
};
use crate::placeholder_metadata::source_proof::{PhysicalSourceProof, SourceInventory};
use crate::placeholder_metadata::{NamespacePathError, NamespacePathGuard};
use sync_agent_core::sync_work::{ObservationChange, PublicationOutcome, WorkLease};

pub(super) const REMOTE_NAMESPACE_SCOPE: &str = "cfapi-remote-namespace";

#[derive(Serialize, Deserialize)]
pub(super) struct NamespaceDelete {
    pub(super) effect: NamespaceEffect,
    pub(super) before: PriorPath,
    source_fingerprint: Option<String>,
    pub(super) previous_placement: Option<remote_moves::Placement>,
    pub(super) result: remote_moves::Placement,
}

pub(super) fn validate_payload(job: &PlannedWork) -> Result<()> {
    namespace_issuance::validate_payload(job)
}

impl journal::JournalPayload for NamespaceDelete {
    fn validate(&self, job: &PlannedWork) -> Result<()> {
        self.result
            .validate_key(self.effect.source.object_id.as_deref().unwrap_or_default())?;
        anyhow::ensure!(
            binding_matches(&self.effect.source, &self.before)
                && supported_delete(&self.effect)
                && job.key
                    == remote_moves::operation_key(&self.effect, self.previous_placement.as_ref())?
                && job.resource
                    == format!(
                        "remote-namespace:{}",
                        self.effect.source.object_id.as_deref().unwrap_or_default()
                    )
                && !self.result.present
                && self.result.path == self.effect.source.relative_path
                && Some(&self.result.object_id) == self.effect.source.object_id.as_ref()
                && Some(&self.result.revision) == self.effect.source.revision.as_ref()
                && self.result.accepted_work_key == job.key
                && (!self.effect.source.is_dir || job.depends_on.is_empty())
                && journal::path(&self.effect.source.relative_path).as_deref()
                    == Some(self.effect.source.relative_path.as_str()),
            "unsupported remote namespace-delete source"
        );
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct PreparedDelete {
    source: PhysicalSourceProof,
    #[serde(default)]
    deleted: bool,
}

#[derive(Default)]
pub(in crate::monitor) struct RemoteNamespaceProtection {
    pub sources: Vec<PhysicalSourceProof>,
    pub paths: BTreeSet<String>,
    /// A malformed origin is quarantined, but its reservation is not erased.
    /// No path is proven disjoint until the damaged intent is reviewed/repaired.
    pub unknown: bool,
}

impl CfapiWork {
    #[cfg(test)]
    pub(crate) fn enqueue_remote_deletes(&self, plan: &NamespacePlan) -> Result<Vec<String>> {
        Ok(self
            .issue_namespace(
                plan,
                &sync_core::SyncSnapshot {
                    local: vec![],
                    remote: vec![],
                },
            )?
            .inserted)
    }
    pub(super) fn prepare_namespace_delete(
        &self,
        input: namespace_issuance::Preparation<'_>,
    ) -> Result<NamespaceDelete> {
        let namespace_issuance::Preparation {
            effect,
            before,
            previous,
            key,
            ..
        } = input;
        anyhow::ensure!(
            supported_delete(effect),
            "directory deletion requires an empty dependency contract; child-origin directory cleanup is not supported yet"
        );
        anyhow::ensure!(
            binding_matches(&effect.source, &before),
            "remote deletion source observation changed"
        );
        let source_fingerprint = if effect.source.is_dir {
            None
        } else {
            self.capture_namespace_fingerprint(effect)?
        };
        Ok(NamespaceDelete {
            effect: effect.clone(),
            before,
            source_fingerprint,
            previous_placement: previous,
            result: remote_moves::Placement {
                occurrence: uuid::Uuid::new_v4(),
                object_id: effect.source.object_id.clone().unwrap_or_default(),
                path: effect.source.relative_path.clone(),
                revision: effect.source.revision.clone().unwrap_or_default(),
                present: false,
                accepted_work_key: key,
            },
        })
    }

    /// Called under the profile refresh gate, BEFORE local absence/rename inference.
    /// A recovery inventory is shared by the bounded pass and only needed for a
    /// missing, previously checkpointed source; idle polls do not scan the tree.
    pub(crate) fn drain_remote_namespace(&self) -> Result<()> {
        let move_recovery = remote_moves::RecoveryInventory::default();
        let recovery = std::cell::OnceCell::<std::result::Result<SourceInventory, String>>::new();
        for _ in 0..64 {
            let Some(lease) = self
                .store
                .claim_next(REMOTE_NAMESPACE_SCOPE, now_ms(), 120_000)?
            else {
                break;
            };
            if lease.work.payload["operation"].as_str() == Some("Move") {
                self.execute_remote_file_move_lease(lease, move_recovery.clone())?;
                continue;
            }
            // A routing hint only. All payload/progress decoding and validation
            // occurs inside execute, so a poison row becomes a visible conflict.
            let path = lease.work.payload["effect"]["source"]["relative_path"]
                .as_str()
                .unwrap_or("");
            let gate = crate::path_operations::gate(&self.root.join(path));
            let _path = gate.lock().unwrap_or_else(|e| e.into_inner());
            let protection = self.journal_protection()?;
            let fetches = crate::namespace_fetches::NamespaceFetches::for_root(&self.root);
            let file_id = lease.work.payload["effect"]["source"]["physical_identity"][1].as_u64();
            let fetch_exclusion = file_id.and_then(|id| fetches.exclude(id));
            let mut held_parents = None;
            let baseline = self
                .baseline
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(path)
                .cloned()
                .map(|prior| (path.to_owned(), prior))
                .into_iter()
                .collect::<HashMap<_, _>>();
            let (result, publication) =
                self.store.execute_with_observations(&lease, || {
                    match self.apply_remote_delete(
                        &lease,
                        &baseline,
                        &recovery,
                        fetch_exclusion.is_some(),
                        &protection,
                        &mut held_parents,
                    ) {
                        Ok(changes) => (WorkResult::Complete, changes),
                        Err(NamespacePathError::Conflict(reason)) => {
                            (WorkResult::Conflict(reason), vec![])
                        }
                        Err(NamespacePathError::Retry(error)) => {
                            (WorkResult::Retry(format!("{error:#}")), vec![])
                        }
                    }
                })?;
            match publication {
                PublicationOutcome::Applied if matches!(result, WorkResult::Complete) => {
                    // No fallible work follows commit. Refresh the in-memory
                    // namespace before another callback/monitor pass sees it.
                    {
                        let mut current = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
                        if current.get(path) == baseline.get(path) {
                            current.remove(path);
                        }
                    }
                    if let Some(id) = lease.work.payload["effect"]["source"]["object_id"].as_str()
                        && let Some(paths) = self
                            .inventory
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .get_mut(id)
                    {
                        paths.remove(path);
                    }
                }
                PublicationOutcome::ObservationChanged { .. } => {
                    self.store.finish(&lease, WorkResult::Conflict("independent namespace observation changed during provider deletion; retained for review".into()), now_ms())?;
                    let current = self
                        .store
                        .path_observations_for_keys::<PriorPath>(
                            BASELINE_SCOPE,
                            &[path.to_owned()],
                        )?
                        .remove(path);
                    let mut latest = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
                    if latest.get(path) == baseline.get(path) {
                        if let Some(current) = current {
                            latest.insert(path.to_owned(), current);
                        } else {
                            latest.remove(path);
                        }
                    }
                }
                PublicationOutcome::Applied if matches!(result, WorkResult::Conflict(_)) => {
                    if crate::placeholder_metadata::source_proof::checked_relative_path(path)
                        .is_ok()
                    {
                        let current = self
                            .store
                            .path_observations_for_keys::<PriorPath>(
                                BASELINE_SCOPE,
                                &[path.to_owned()],
                            )?
                            .remove(path);
                        let mut latest = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
                        if latest.get(path) == baseline.get(path) {
                            if let Some(current) = current {
                                latest.insert(path.to_owned(), current);
                            } else {
                                latest.remove(path);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn apply_remote_delete(
        &self,
        lease: &WorkLease,
        baseline: &HashMap<String, PriorPath>,
        recovery: &std::cell::OnceCell<std::result::Result<SourceInventory, String>>,
        fetch_excluded: bool,
        protection: &journal::JournalProtection,
        held_parents: &mut Option<crate::cfapi_safe_wrap::namespace_handles::HeldNamespaceParents>,
    ) -> std::result::Result<Vec<ObservationChange>, NamespacePathError> {
        let conflict = |error: serde_json::Error| {
            NamespacePathError::Conflict(format!(
                "invalid durable namespace-delete schema: {error}"
            ))
        };
        let envelope =
            journal::decode::<namespace_issuance::NamespaceJob>(&lease.work).map_err(|error| {
                NamespacePathError::Conflict(format!(
                    "invalid durable namespace payload: {error:#}"
                ))
            })?;
        let namespace_issuance::Operation::Delete(job) = envelope.operation else {
            return Err(NamespacePathError::Conflict(
                "namespace operation is not deletion".into(),
            ));
        };
        let prepared: Option<PreparedDelete> = lease
            .progress
            .clone()
            .map(serde_json::from_value)
            .transpose()
            .map_err(conflict)?;
        let source = &job.effect.source;
        let cursor = self
            .store
            .path_observations_for_keys::<remote_moves::Placement>(
                remote_moves::PLACEMENT_SCOPE,
                &[source.object_id.clone().unwrap_or_default()],
            )
            .map_err(NamespacePathError::Retry)?
            .remove(source.object_id.as_deref().unwrap_or_default());
        if cursor != job.previous_placement {
            return Err(NamespacePathError::Conflict(
                "provider completion cursor changed before delete".into(),
            ));
        }
        if protection.blocks(&source.relative_path, source.object_id.as_deref()) {
            return Err(NamespacePathError::Retry(anyhow::anyhow!(
                "unknown durable provider-origin reservation; effect not proven disjoint"
            )));
        }
        if !supported_delete(&job.effect)
            || lease.work.resource
                != format!(
                    "remote-namespace:{}",
                    source.object_id.as_deref().unwrap_or_default()
                )
            || source.provider_instance_id != Some(self.provider)
            || !binding_matches(source, &job.before)
            || baseline.get(&source.relative_path) != Some(&job.before)
            || prepared
                .as_ref()
                .is_some_and(|prepared| !source.same_binding(&prepared.source))
        {
            return Err(NamespacePathError::Conflict(
                "frozen provider delete no longer matches its source observation".into(),
            ));
        }
        let persisted = self
            .store
            .path_observations_for_keys::<PriorPath>(
                BASELINE_SCOPE,
                std::slice::from_ref(&source.relative_path),
            )
            .map_err(NamespacePathError::Retry)?;
        if persisted.get(&source.relative_path) != Some(&job.before) {
            return Err(NamespacePathError::Conflict(
                "independent durable source observation changed before provider deletion".into(),
            ));
        }
        if self
            .local_intents()
            .map_err(NamespacePathError::Retry)?
            .iter()
            .any(|intent| {
                intent.object_id() == source.object_id.as_deref().unwrap_or_default()
                    || intent.paths().iter().any(|path| {
                        is_protected(&source.relative_path, &BTreeSet::from([(*path).to_owned()]))
                    })
            })
        {
            return Err(NamespacePathError::Conflict(
                "local namespace intent protects this provider deletion source".into(),
            ));
        }
        let id = source.object_id.as_deref().expect("validated binding");
        let revision = source.revision.as_deref().expect("validated binding");
        let key = fence_lookup_key(Some(id), Some(revision)).expect("validated binding");
        if !self
            .store
            .path_observations_for_keys::<RevisionFence>(FENCE_SCOPE, std::slice::from_ref(&key))
            .map_err(NamespacePathError::Retry)?
            .is_empty()
        {
            return Err(NamespacePathError::Conflict(
                "source revision was superseded by an accepted local mutation".into(),
            ));
        }
        if !fetch_excluded {
            return Err(NamespacePathError::Retry(anyhow::anyhow!(
                "queued or active FETCH_DATA still owns source"
            )));
        }
        let opened = if source.is_dir {
            NamespacePathGuard::open_for_empty_directory_delete(&self.root, source)
        } else {
            NamespacePathGuard::open_for_delete(&self.root, source)
        };
        match opened {
            Ok(mut guard) => {
                if prepared.as_ref().is_some_and(|prepared| prepared.deleted) {
                    return Err(NamespacePathError::Conflict("source path reappeared after positive deletion receipt; replacement retained".into()));
                }
                let fresh = guard.source_proof();
                if source.is_dir && (!fresh.in_sync || fresh.modified_data_size != 0) {
                    return Err(NamespacePathError::Conflict(
                        "directory source is not clean; unproven child-origin changes retained"
                            .into(),
                    ));
                }
                if !source.is_dir && !clean_nonresident_or_empty(fresh) {
                    let fingerprint=job.source_fingerprint.as_deref().filter(|value|!value.trim().is_empty())
                        .ok_or_else(||NamespacePathError::Conflict("resident deletion has no frozen R1 content baseline; bytes retained".into()))?;
                    if fresh.logical_size != source.logical_size {
                        return Err(NamespacePathError::Conflict(
                            "source size changed before warm verification; no bytes read".into(),
                        ));
                    }
                    guard = guard.verify_warm_file(&self.root, fingerprint)?;
                }
                let fresh = guard.source_proof();
                let receipt = PreparedDelete {
                    source: fresh.clone(),
                    deleted: true,
                };
                if !self
                    .store
                    .checkpoint(
                        lease,
                        &serde_json::to_value(PreparedDelete {
                            source: fresh.clone(),
                            deleted: false,
                        })
                        .map_err(conflict)?,
                    )
                    .map_err(NamespacePathError::Retry)?
                {
                    return Err(NamespacePathError::Conflict(
                        "provider delete ownership superseded before effect".into(),
                    ));
                }
                if source.is_dir {
                    *held_parents = Some(guard.delete_empty_directory_retaining_parents()?);
                } else {
                    *held_parents = Some(guard.delete_retaining_parents()?);
                }
                if !self
                    .store
                    .checkpoint(lease, &serde_json::to_value(receipt).map_err(conflict)?)
                    .map_err(NamespacePathError::Retry)?
                {
                    return Err(NamespacePathError::Conflict(
                        "provider deletion completed but its receipt ownership was superseded"
                            .into(),
                    ));
                }
            }
            Err(NamespacePathError::Retry(error))
                if known_missing(&error) && prepared.is_some() =>
            {
                let inventory = recovery
                    .get_or_init(|| {
                        SourceInventory::scan(&self.root).map_err(|error| format!("{error:#}"))
                    })
                    .as_ref()
                    .map_err(|error| {
                        NamespacePathError::Retry(anyhow::anyhow!(
                            "incomplete provider-origin recovery inventory: {error}"
                        ))
                    })?;
                if inventory
                    .paths_for_physical_identity(source.physical_identity)
                    .next()
                    .is_some()
                    || inventory.sources().iter().any(|candidate| {
                        candidate.object_id == source.object_id
                            || candidate.relative_path == source.relative_path
                    })
                    || inventory.ordinary_paths.contains(&source.relative_path)
                {
                    return Err(NamespacePathError::Conflict("checkpointed source moved or was replaced before provider-delete recovery; local identity retained".into()));
                }
                if !prepared.as_ref().is_some_and(|prepared| prepared.deleted) {
                    match NamespacePathGuard::physical_identity_exists(&self.root, source.physical_identity) {
                        Ok(false) => {},
                        _ => return Err(NamespacePathError::Conflict("prepared delete has no positive effect receipt and physical absence is ambiguous; local provenance retained for review".into())),
                    }
                }
            }
            Err(NamespacePathError::Retry(error)) if known_missing(&error) => {
                return Err(NamespacePathError::Conflict("source disappeared before provider delete checkpoint; local absence is not provider-origin proof".into()));
            }
            Err(error) => return Err(error),
        }
        Ok(vec![
            ObservationChange {
                scope: BASELINE_SCOPE.into(),
                key: source.relative_path.clone(),
                expected: Some(serde_json::to_value(&job.before).map_err(conflict)?),
                value: None,
            },
            ObservationChange {
                scope: FENCE_SCOPE.into(),
                key,
                expected: None,
                value: Some(
                    serde_json::to_value(RevisionFence {
                        object_id: id.into(),
                        revision: revision.into(),
                    })
                    .map_err(conflict)?,
                ),
            },
            ObservationChange {
                scope: remote_moves::PLACEMENT_SCOPE.into(),
                key: job.result.object_id.clone(),
                expected: job
                    .previous_placement
                    .as_ref()
                    .map(serde_json::to_value)
                    .transpose()
                    .map_err(conflict)?,
                value: Some(serde_json::to_value(&job.result).map_err(conflict)?),
            },
        ])
    }

    pub(in crate::monitor) fn remote_namespace_protection(
        &self,
    ) -> Result<RemoteNamespaceProtection> {
        let mut sources = Vec::new();
        let mut paths = BTreeSet::new();
        for (_, intent) in self
            .retained::<namespace_issuance::NamespaceJob>(REMOTE_NAMESPACE_SCOPE)?
            .known
        {
            sources.push(intent.effect().source.clone());
            paths.insert(intent.effect().source.relative_path.clone());
            if let namespace_issuance::Operation::Move(intent) = intent.operation {
                paths.insert(intent.target.path);
                if let remote_moves::MoveRoute::Projection { path, .. }
                | remote_moves::MoveRoute::Anchored { path, .. } = intent.route
                {
                    paths.insert(path);
                }
            }
        }
        Ok(RemoteNamespaceProtection {
            sources,
            paths,
            unknown: self.journal_protection()?.unknown.global,
        })
    }

    pub(super) fn remote_namespace_unknown_rows(&self) -> Result<Vec<journal::UnknownRow>> {
        self.unknown_rows::<namespace_issuance::NamespaceJob>(REMOTE_NAMESPACE_SCOPE)
    }
}

fn binding_matches(source: &PhysicalSourceProof, before: &PriorPath) -> bool {
    source.is_dir == before.is_dir
        && source.object_id.is_some()
        && source.revision.is_some()
        && source.object_id == before.object_id
        && source.revision == before.revision
}

fn supported_delete(effect: &NamespaceEffect) -> bool {
    match effect.kind {
        NamespaceEffectKind::RemoveFile => !effect.source.is_dir,
        NamespaceEffectKind::RemoveEmptyDirectory => {
            effect.source.is_dir
                && effect.depends_on.is_empty()
                && effect.content_requirement == ContentRequirement::DirectoryEmptyAfterDependencies
        }
        _ => false,
    }
}

pub(super) fn clean_nonresident_or_empty(source: &PhysicalSourceProof) -> bool {
    !source.is_dir
        && source.in_sync
        && source.modified_data_size == 0
        && if source.logical_size == 0 {
            source.availability == ContentAvailability::Complete
        } else {
            source.availability == ContentAvailability::MetadataOnly
                && source.on_disk_data_size == 0
        }
}

pub(super) fn known_missing(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<std::io::Error>())
        .any(|error| {
            matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            )
        })
}

#[cfg(test)]
pub(in crate::monitor::work) mod tests;
