use super::*;
use crate::placeholder_metadata::source_proof::SourceInventory;

type RecoveryInventory =
    std::rc::Rc<std::cell::OnceCell<std::result::Result<SourceInventory, String>>>;
#[derive(Default)]
pub(super) struct MoveHolds {
    pub(super) same_parent: Option<NamespacePathGuard>,
    pub(super) projection: Option<super::projection::ProjectionHold>,
    pub(super) anchor: Option<crate::cfapi_safe_wrap::namespace_handles::DirectoryAnchor>,
    pub(super) recovery: RecoveryInventory,
}

type EffectResult<T> = std::result::Result<T, NamespacePathError>;
pub(super) struct AcceptedMove {
    source: String,
    target: String,
    object_id: String,
    prior: PriorPath,
}
fn conflict(reason: impl Into<String>) -> NamespacePathError {
    NamespacePathError::Conflict(reason.into())
}
fn retry(error: anyhow::Error) -> NamespacePathError {
    NamespacePathError::Retry(error)
}
fn value<T: Serialize>(v: T) -> EffectResult<serde_json::Value> {
    serde_json::to_value(v).map_err(|e| conflict(format!("invalid move proof: {e}")))
}

impl CfapiWork {
    pub(in crate::monitor::work) fn drain_remote_file_moves(&self) -> Result<()> {
        let recovery = RecoveryInventory::default();
        for _ in 0..64 {
            let Some(lease) = self
                .store
                .claim_next(REMOTE_MOVE_SCOPE, now_ms(), 120_000)?
            else {
                break;
            };
            // Hints route locks only; all authority is decoded under execute.
            let source_path = lease.work.payload["effect"]["source"]["relative_path"]
                .as_str()
                .unwrap_or("");
            let target_path = lease.work.payload["target"]["path"].as_str().unwrap_or("");
            let mut paths = vec![self.root.join(source_path), self.root.join(target_path)];
            if let Some(stage) = lease.work.payload["route"]["Projection"]["path"].as_str() {
                paths.push(self.root.join(stage));
            }
            if let Some(anchor) = lease.work.payload["route"]["Anchored"]["path"].as_str() {
                paths.push(self.root.join(anchor));
            }
            let gates = crate::path_operations::gates(paths);
            let _paths = gates
                .iter()
                .map(|gate| gate.lock().unwrap_or_else(|e| e.into_inner()))
                .collect::<Vec<_>>();
            let protection = self.journal_protection()?;
            let fetches = crate::namespace_fetches::NamespaceFetches::for_root(&self.root);
            let exclusion = lease.work.payload["effect"]["source"]["physical_identity"][1]
                .as_u64()
                .and_then(|id| fetches.exclude(id));
            // Retain source capability AND FETCH exclusion until observations
            // and both RAM views have been published. Never overlap RAM locks.
            let held = std::cell::RefCell::new(MoveHolds {
                same_parent: None,
                projection: None,
                anchor: None,
                recovery: recovery.clone(),
            });
            let accepted = std::cell::RefCell::new(None);
            let (result, publication) =
                self.store.execute_with_observations(&lease, || {
                    match self.apply_remote_file_move(
                        &lease,
                        &protection,
                        exclusion.is_some(),
                        &held,
                    ) {
                        Ok((changes, placement)) => {
                            *accepted.borrow_mut() = Some(placement);
                            (WorkResult::Complete, changes)
                        }
                        Err(NamespacePathError::Conflict(reason)) => {
                            (WorkResult::Conflict(reason), vec![])
                        }
                        Err(NamespacePathError::Retry(error)) => {
                            (WorkResult::Retry(format!("{error:#}")), vec![])
                        }
                    }
                })?;
            if matches!(publication, PublicationOutcome::ObservationChanged { .. }) {
                self.store.finish(
                    &lease,
                    WorkResult::Conflict(
                        "independent placement observation changed; moved file retained for review"
                            .into(),
                    ),
                    now_ms(),
                )?;
            }
            if publication == PublicationOutcome::Applied && matches!(result, WorkResult::Complete)
            {
                let accepted = accepted
                    .into_inner()
                    .expect("successful effect supplies RAM publication");
                {
                    let mut baseline = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
                    baseline.remove(&accepted.source);
                    baseline.insert(accepted.target.clone(), accepted.prior);
                }
                let mut inventory = self.inventory.lock().unwrap_or_else(|e| e.into_inner());
                let paths = inventory.entry(accepted.object_id).or_default();
                paths.remove(&accepted.source);
                paths.insert(accepted.target);
            } else if (publication == PublicationOutcome::Applied
                && matches!(result, WorkResult::Conflict(_)))
                || matches!(publication, PublicationOutcome::ObservationChanged { .. })
            {
                // The DB remains authority even when another observation won CAS.
                let keys = [source_path.to_owned(), target_path.to_owned()];
                let current = self
                    .store
                    .path_observations_for_keys::<PriorPath>(BASELINE_SCOPE, &keys)?;
                {
                    let mut baseline = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
                    for key in &keys {
                        baseline.remove(key);
                    }
                    baseline.extend(current);
                }
            }
            drop(held);
            drop(exclusion);
        }
        Ok(())
    }

    pub(super) fn apply_remote_file_move(
        &self,
        lease: &WorkLease,
        protection: &journal::JournalProtection,
        fetch_excluded: bool,
        held: &std::cell::RefCell<MoveHolds>,
    ) -> EffectResult<(Vec<ObservationChange>, AcceptedMove)> {
        let job: FileMove = journal::decode(&lease.work)
            .map_err(|e| conflict(format!("invalid durable move payload: {e:#}")))?;
        let source = &job.effect.source;
        let id = source.object_id.as_deref().expect("validated ID");
        let target = &job.target;
        let target_revision = target.version.as_deref().expect("validated revision");
        if source.provider_instance_id != Some(self.provider) {
            return Err(conflict("provider/source proof changed"));
        }
        for path in [&source.relative_path, &target.path] {
            if protection.blocks(path, Some(id)) {
                return Err(NamespacePathError::Retry(anyhow::anyhow!(
                    "unknown journal reservation protects move"
                )));
            }
        }
        if self.local_intents().map_err(retry)?.iter().any(|intent| {
            intent.object_id() == id
                || intent.paths().iter().any(|path| {
                    journal::paths_related(path, &source.relative_path)
                        || journal::paths_related(path, &target.path)
                })
        }) {
            return Err(conflict(
                "local mutation protects move source or destination",
            ));
        }
        let source_key = fence_lookup_key(Some(id), source.revision.as_deref())
            .expect("validated source revision");
        if !self
            .store
            .path_observations_for_keys::<RevisionFence>(
                FENCE_SCOPE,
                std::slice::from_ref(&source_key),
            )
            .map_err(retry)?
            .is_empty()
        {
            return Err(conflict("source revision superseded by local mutation"));
        }
        let current = self
            .store
            .path_observations_for_keys::<PriorPath>(
                BASELINE_SCOPE,
                &[source.relative_path.clone(), target.path.clone()],
            )
            .map_err(retry)?;
        if current.get(&source.relative_path) != Some(&job.before)
            || current.get(&target.path) != job.target_before.as_ref()
        {
            return Err(conflict(
                "frozen namespace observations changed before move",
            ));
        }
        let placement = self
            .store
            .path_observations_for_keys::<Placement>(PLACEMENT_SCOPE, &[id.to_owned()])
            .map_err(retry)?
            .remove(id);
        if placement != job.previous_placement {
            return Err(conflict("accepted placement occurrence changed"));
        }
        if !fetch_excluded {
            return Err(NamespacePathError::Retry(anyhow::anyhow!(
                "queued or active FETCH_DATA owns move source"
            )));
        }
        if let MoveRoute::Projection { .. } = &job.route {
            self.apply_projection(lease, &job, held)?;
        } else if let MoveRoute::Anchored { .. } = &job.route {
            self.apply_anchored_move(lease, &job, held)?;
        } else {
            let progress: Option<MoveProgress> = lease
                .progress
                .clone()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| conflict(format!("invalid durable move progress: {e}")))?;
            if progress
                .as_ref()
                .is_some_and(|p| !source.same_binding(&p.source))
            {
                return Err(conflict("move checkpoint source changed"));
            }
            let checkpoint = |phase| -> EffectResult<()> {
                if !self
                    .store
                    .checkpoint(
                        lease,
                        &value(MoveProgress {
                            phase,
                            source: source.clone(),
                        })?,
                    )
                    .map_err(retry)?
                {
                    return Err(conflict("move ownership superseded"));
                }
                Ok(())
            };
            let phase = progress
                .as_ref()
                .map(|p| p.phase)
                .unwrap_or(MovePhase::Prepared);
            let guard = if phase == MovePhase::Prepared {
                let mut guard = NamespacePathGuard::open_for_move(
                &self.root,
                source,
                Some(&target.path),
            )
            .map_err(|error| match error {
                NamespacePathError::Retry(ref cause)
                    if super::super::remote_namespace::known_missing(cause) =>
                {
                    conflict(
                        "source missing before positive move receipt; local provenance retained",
                    )
                }
                other => other,
            })?;
                if guard.source_proof().logical_size != source.logical_size {
                    return Err(conflict("move source size changed before effect"));
                }
                if let Some(fingerprint) = job.warm_fingerprint.as_ref()
                    && guard.source_in_sync_fingerprint()?.as_ref() != Some(fingerprint)
                {
                    return Err(conflict(
                        "frozen same-content source certificate changed before move",
                    ));
                }
                if !super::super::remote_namespace::clean_nonresident_or_empty(guard.source_proof())
                {
                    let fingerprint = job.warm_fingerprint.as_deref().ok_or_else(|| {
                        conflict("move has no frozen matching warm content proof; source retained")
                    })?;
                    guard = guard.verify_warm_file(&self.root, fingerprint)?;
                }
                checkpoint(MovePhase::Prepared)?;
                guard.rename_same_parent(&target.path)?;
                // A crash before this positive receipt remains an explicit conflict;
                // missing source or matching target by itself is not effect authority.
                checkpoint(MovePhase::Renamed)?;
                guard
            } else {
                if !crate::path_operations::canonical_key(std::path::Path::new(
                    &source.relative_path,
                ))
                .eq(&crate::path_operations::canonical_key(
                    std::path::Path::new(&target.path),
                )) {
                    match std::fs::symlink_metadata(self.root.join(&source.relative_path)) {
                        Ok(_) => {
                            return Err(conflict(
                                "source path reappeared after move receipt; replacement retained",
                            ));
                        }
                        Err(error)
                            if matches!(
                                error.kind(),
                                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                            ) => {}
                        Err(error) => return Err(retry(error.into())),
                    }
                }
                let fresh = PhysicalSourceProof::capture(&self.root, &target.path)
                    .map_err(retry)?
                    .ok_or_else(|| {
                        conflict("receipt target missing or unbound; user placement retained")
                    })?;
                if fresh.physical_identity != source.physical_identity
                    || fresh.object_id != source.object_id
                    || fresh.provider_instance_id != source.provider_instance_id
                    || fresh.is_dir
                    || !((fresh.identity_path == source.identity_path
                        && fresh.revision == source.revision)
                        || (fresh.identity_path == target.path
                            && fresh.revision.as_deref() == Some(target_revision)))
                {
                    return Err(conflict(
                        "receipt target physical or namespace binding changed",
                    ));
                }
                NamespacePathGuard::open_for_move(&self.root, &fresh, None)?
            };
            let mut guard = guard;
            if let Some(fingerprint) = job.warm_fingerprint.as_ref()
                && guard.source_in_sync_fingerprint()?.as_ref() != Some(fingerprint)
            {
                return Err(conflict(
                    "same-content move receipt source certificate changed",
                ));
            }
            if phase != MovePhase::Prepared
                && guard.source_proof().on_disk_data_size > 0
                && let Some(fingerprint) = job.warm_fingerprint.as_deref()
            {
                guard = guard.verify_warm_move_receipt(&self.root, fingerprint, source)?;
            }
            let fresh = guard.refresh_proof(&self.root)?;
            let already_bound = fresh.identity_path == target.path
                && fresh.revision.as_deref() == Some(target_revision)
                && fresh.logical_size == target.size_bytes.expect("validated size")
                && fresh.modified_data_size == 0
                && fresh.in_sync
                && (job.warm_fingerprint.is_none()
                    || guard.matches_encoded_identity(
                        &job.target_identity()
                            .map_err(|e| conflict(format!("invalid target identity: {e:#}")))?,
                    )?);
            if !already_bound {
                if phase == MovePhase::Bound
                    || fresh.modified_data_size != 0
                    || (fresh.on_disk_data_size != 0 && job.warm_fingerprint.is_none())
                    || fresh.logical_size != source.logical_size
                {
                    return Err(conflict(
                        "moved receipt acquired local or unexpected content; no metadata rebase",
                    ));
                }
                let identity = job
                    .target_identity()
                    .map_err(|e| conflict(format!("invalid target binding: {e:#}")))?;
                if job.warm_fingerprint.is_some() {
                    guard.bind_same_content_moved_file(
                        &identity,
                        target.size_bytes.expect("validated size"),
                    )?;
                } else {
                    guard.bind_moved_file(&identity, target.size_bytes.expect("validated size"))?;
                }
            }
            checkpoint(MovePhase::Bound)?;
            held.borrow_mut().same_parent = Some(guard);
        }
        Ok((
            vec![
                ObservationChange {
                    scope: BASELINE_SCOPE.into(),
                    key: source.relative_path.clone(),
                    expected: Some(value(&job.before)?),
                    value: None,
                },
                ObservationChange {
                    scope: BASELINE_SCOPE.into(),
                    key: target.path.clone(),
                    expected: job.target_before.as_ref().map(value).transpose()?,
                    value: Some(value(PriorPath {
                        is_dir: false,
                        object_id: Some(id.to_owned()),
                        revision: target.version.clone(),
                    })?),
                },
                ObservationChange {
                    scope: PLACEMENT_SCOPE.into(),
                    key: id.to_owned(),
                    expected: job.previous_placement.as_ref().map(value).transpose()?,
                    value: Some(value(&job.target_placement)?),
                },
                ObservationChange {
                    scope: MOVE_FENCE_SCOPE.into(),
                    key: source_key,
                    expected: job.source_fence.as_ref().map(value).transpose()?,
                    value: Some(value(RevisionFence {
                        object_id: id.to_owned(),
                        revision: source.revision.clone().expect("validated revision"),
                    })?),
                },
            ],
            AcceptedMove {
                source: source.relative_path.clone(),
                target: target.path.clone(),
                object_id: id.to_owned(),
                prior: PriorPath {
                    is_dir: false,
                    object_id: Some(id.to_owned()),
                    revision: target.version.clone(),
                },
            },
        ))
    }
}
