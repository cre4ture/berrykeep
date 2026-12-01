use super::*;
use sync_agent_core::sync_work::WorkConflict;
mod namespace;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum ResolutionStrategy {
    KeepLocal,
    KeepRemote,
}

#[derive(Serialize, Deserialize)]
struct ResolutionRequest {
    decision_id: uuid::Uuid,
    path: String,
    strategy: ResolutionStrategy,
    scope: String,
    reviewed: WorkConflict,
}

fn payload_error(scope: &str, job: &PlannedWork) -> Option<String> {
    let decoded = match scope {
        LOCAL_SCOPE => journal::decode::<LocalMutation>(job).map(|_| ()),
        UPLOAD_SCOPE => journal::decode::<journal::UploadWork>(job).map(|_| ()),
        RECEIPT_SCOPE => journal::decode::<ReceiptWork>(job).map(|_| ()),
        MATERIALIZATION_SCOPE => journal::decode::<Materialization>(job).map(|_| ()),
        REMOTE_NAMESPACE_SCOPE => remote_namespace::validate_payload(job),
        RESOLUTION_SCOPE => serde_json::from_value::<ResolutionRequest>(job.payload.clone())
            .map(|_| ())
            .map_err(Into::into),
        _ => Ok(()),
    };
    decoded
        .err()
        .map(|error| format!("unsupported {scope} journal payload: {error:#}"))
}

fn unsupported_description(scope: &str, job: &PlannedWork, reason: String) -> ConflictDescription {
    ConflictDescription {
        path: journal::diagnostic_path(scope, job),
        operation: "unsupported journal operation".into(),
        reason,
        review_token: None,
    }
}

#[derive(Serialize, Deserialize)]
struct FrozenUploadHead {
    object_id: String,
    path: String,
    revision: String,
}

fn upload_binding(work: &PlannedWork) -> Result<(&str, &str)> {
    let id = work.payload["object_id"]
        .as_str()
        .filter(|id| !id.is_empty());
    let revision = work.payload["revision"]
        .as_str()
        .filter(|rev| !rev.is_empty());
    id.zip(revision)
        .ok_or_else(|| anyhow::anyhow!("resolution requires a bound object identity and revision"))
}

fn validated_resolution_path(path: &str) -> Result<String> {
    anyhow::ensure!(
        !path.trim().starts_with(['/', '\\']),
        "resolution requires a relative file path inside the sync root"
    );
    let path = normalize_path(path);
    anyhow::ensure!(
        !path.is_empty()
            && !path.starts_with('/')
            && !path.contains(':')
            && path
                .split('/')
                .all(|part| !part.is_empty() && part.trim_end_matches([' ', '.']) == part)
            && !is_internal_client_identity_relative_path(&path)
            && !is_internal_connection_bootstrap_relative_path(&path)
            && !is_internal_remote_snapshot_relative_path(&path),
        "resolution requires a relative file path inside the sync root"
    );
    Ok(path)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ConflictDescription {
    pub path: String,
    pub operation: String,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub review_token: Option<String>,
}

impl ConflictDescription {
    pub(super) fn materialization(path: &str, reason: String) -> Self {
        Self {
            path: path.to_owned(),
            operation: "materialize".into(),
            reason,
            review_token: None,
        }
    }
}

impl CfapiWork {
    fn is_current_review(&self, scope: &str, reviewed: &WorkConflict) -> Result<bool> {
        Ok(self
            .store
            .conflict_detail(scope, &reviewed.work.key)?
            .is_some_and(|current| current.same_review(reviewed)))
    }

    /// Enqueue the caller's exact reviewed intent. A newer conflict must be
    /// reviewed again; a path alone never authorizes whatever happens to be current.
    pub(crate) fn request_resolution(
        store: &WorkStore,
        path: &str,
        strategy: ResolutionStrategy,
        scope: &str,
        reviewed: &WorkConflict,
    ) -> Result<()> {
        let work = &reviewed.work;
        let path = validated_resolution_path(path)?;
        anyhow::ensure!(
            matches!(strategy, ResolutionStrategy::KeepLocal),
            "keep-remote resolution is not supported for this operation yet; conflict retained"
        );
        match scope {
            UPLOAD_SCOPE => {
                journal::decode::<journal::UploadWork>(work)?;
                anyhow::ensure!(
                    work.key == path && work.payload["path"].as_str() == Some(path.as_str()),
                    "reviewed upload does not match the requested file"
                );
                upload_binding(work)?;
            }
            LOCAL_SCOPE => {
                let intent = journal::decode::<LocalMutation>(work)?;
                anyhow::ensure!(
                    intent.object_id() == work.key && namespace::mutation_path(&intent) == path,
                    "reviewed namespace intent does not match the requested path"
                );
            }
            _ => anyhow::bail!(
                "resolution is not supported for this operation yet; conflict retained"
            ),
        }
        anyhow::ensure!(
            store
                .conflict_detail(scope, &work.key)?
                .is_some_and(|current| current.same_review(reviewed)),
            "conflict changed since review; list and review it again"
        );
        let request = ResolutionRequest {
            decision_id: uuid::Uuid::new_v4(),
            path: path.clone(),
            strategy,
            scope: scope.into(),
            reviewed: reviewed.clone(),
        };
        store.enqueue(
            RESOLUTION_SCOPE,
            &[PlannedWork::new(
                &path,
                format!("resolution:{path}"),
                serde_json::to_value(request)?,
            )],
        )?;
        Ok(())
    }

    pub(crate) fn request_reviewed_resolution(
        store: &WorkStore,
        path: &str,
        strategy: ResolutionStrategy,
        token: &str,
    ) -> Result<()> {
        let path = validated_resolution_path(path)?;
        for scope in [UPLOAD_SCOPE, LOCAL_SCOPE] {
            for conflict in store.conflict_details(scope)? {
                if payload_error(scope, &conflict.work).is_some() {
                    continue;
                }
                if conflict.review_token(scope)? == token {
                    return Self::request_resolution(store, &path, strategy, scope, &conflict);
                }
            }
        }
        anyhow::bail!("conflict changed since review; list and review it again")
    }

    pub(crate) fn drain_resolutions(&self, uploader: &dyn Uploader) -> Result<()> {
        for _ in 0..16 {
            let Some(lease) = self.store.claim_next(RESOLUTION_SCOPE, now_ms(), 120_000)? else {
                break;
            };
            self.store.execute(&lease, || {
                let request: ResolutionRequest =
                    match serde_json::from_value(lease.work.payload.clone()) {
                        Ok(request) => request,
                        Err(error) => {
                            return WorkResult::Conflict(format!(
                                "invalid conflict decision: {error}"
                            ));
                        }
                    };
                let result = match request.scope.as_str() {
                    UPLOAD_SCOPE => self.apply_upload_resolution(&lease, &request, uploader),
                    LOCAL_SCOPE => self.apply_namespace_resolution(&lease, &request, uploader),
                    _ => Ok(WorkResult::Conflict(
                        "unsupported conflict operation; original retained".into(),
                    )),
                };
                match result {
                    Ok(result) => result,
                    Err(error) => {
                        if is_remote_mutation_conflict(&error) {
                            WorkResult::Conflict(format!("{error:#}"))
                        } else {
                            WorkResult::Retry(format!("applying explicit resolution: {error:#}"))
                        }
                    }
                }
            })?;
        }
        Ok(())
    }

    fn apply_upload_resolution(
        &self,
        lease: &sync_agent_core::sync_work::WorkLease,
        request: &ResolutionRequest,
        uploader: &dyn Uploader,
    ) -> Result<WorkResult> {
        let path = validated_resolution_path(&request.path)?;
        if !matches!(request.strategy, ResolutionStrategy::KeepLocal)
            || request.reviewed.work.key != path
        {
            return Ok(WorkResult::Conflict(
                "unsupported conflict decision; original conflict retained".into(),
            ));
        }
        let (id, reviewed_revision) = upload_binding(&request.reviewed.work)?;
        let full = self.root.join(path.replace('/', "\\"));
        let gate = crate::path_operations::gate(&full);
        let _operation = gate.lock().unwrap_or_else(|e| e.into_inner());
        if self.journal_protection()?.unknown.blocks(&path, Some(id))
            || self.issuance_blocks(&path, Some(id))?
        {
            return Ok(WorkResult::Retry(
                "unsupported journal reservation protects this reviewed upload choice".into(),
            ));
        }
        if !self.is_current_review(UPLOAD_SCOPE, &request.reviewed)? {
            // Includes replay after authorization succeeded before this job's ack.
            return Ok(WorkResult::Complete);
        }
        let metadata = match std::fs::metadata(&full) {
            Ok(metadata) if metadata.is_file() => metadata,
            Ok(_) | Err(_) => {
                return Ok(WorkResult::Conflict(
                    "reviewed file is missing or changed kind; original conflict retained".into(),
                ));
            }
        };
        let entry = snapshot_entry(&self.root, &path, &full, false);
        if entry.placeholder_inspection_error.is_some() {
            return Ok(WorkResult::Retry(
                "current placeholder identity unavailable".into(),
            ));
        }
        if !entry.is_placeholder || entry.placeholder_object_id.as_deref() != Some(id) {
            return Ok(WorkResult::Conflict(
                "reviewed object no longer owns this local file".into(),
            ));
        }
        if entry.placeholder_state.is_none_or(|state| state.is_partial)
            || entry.provider_hydration_active
        {
            return Ok(WorkResult::Conflict(
                "keep-local requires fully available local bytes; no hydration was requested"
                    .into(),
            ));
        }
        let head: FrozenUploadHead = if let Some(progress) = &lease.progress {
            match serde_json::from_value(progress.clone()) {
                Ok(head) => head,
                Err(error) => {
                    return Ok(WorkResult::Conflict(format!(
                        "invalid frozen resolution checkpoint: {error}"
                    )));
                }
            }
        } else {
            use crate::placeholder_metadata::RemoteObjectResolution;
            let head = match uploader.resolve_remote_object(id)? {
                RemoteObjectResolution::Present(head) if head.object_id == id && head.path == path => FrozenUploadHead {
                    object_id: head.object_id, path: head.path,
                    revision: match head.revision.filter(|rev| !rev.is_empty()) {
                        Some(rev) => rev,
                        None => return Ok(WorkResult::Conflict("remote object lacks a guarded revision".into())),
                    },
                },
                RemoteObjectResolution::NotFound | RemoteObjectResolution::Unavailable(_) => return Ok(WorkResult::Retry("remote object unavailable for explicit resolution".into())),
                _ => return Ok(WorkResult::Conflict("remote object moved or was deleted; review its current namespace before resolving".into())),
            };
            if !self.store.checkpoint(lease, &head)? {
                return Ok(WorkResult::Complete);
            }
            head
        };
        if head.object_id != id
            || head.path != path
            || head.revision.is_empty()
            || ![Some(reviewed_revision), Some(head.revision.as_str())]
                .contains(&entry.placeholder_revision.as_deref())
        {
            return Ok(WorkResult::Conflict(
                "local identity changed after review; frozen decision was not rebased".into(),
            ));
        }
        if !self.store.checkpoint(lease, &head)? {
            return Ok(WorkResult::Complete);
        }
        if !self.is_current_review(UPLOAD_SCOPE, &request.reviewed)? {
            return Ok(WorkResult::Complete);
        }
        self.record_fence(
            fence_lookup_key(Some(id), Some(reviewed_revision)).expect("bound review"),
            RevisionFence {
                object_id: id.into(),
                revision: reviewed_revision.into(),
            },
        )?;
        self.rebind_resolution_identity(&path, id, reviewed_revision, &head.revision, false)?;
        // Identity repair precedes authorization: a crash can replay the frozen
        // decision, and cannot leave a pending upload bound to the old identity.
        let payload = serde_json::json!({"path":path,"object_id":id,"revision":head.revision,"length":metadata.len()});
        self.store
            .authorize_conflict(UPLOAD_SCOPE, &request.reviewed, &payload)?;
        self.notify();
        Ok(WorkResult::Complete)
    }

    pub(super) fn rebind_resolution_identity(
        &self,
        path: &str,
        id: &str,
        source_revision: &str,
        revision: &str,
        is_dir: bool,
    ) -> Result<()> {
        self.check_resolution_observation(path, id, source_revision, revision)?;
        crate::placeholder_metadata::refresh_remote_conflict_identity(
            &self.root,
            path,
            self.provider,
            crate::placeholder_metadata::RemotePlaceholderState {
                object_id: Some(id),
                remote_version: Some(revision),
                remote_content_hash: None,
                remote_size_bytes: None,
                remote_content_fingerprint: None,
                remote_modified_at_unix: None,
                remote_media: None,
            },
        )?;
        if !is_dir {
            cf_set_not_in_sync_metadata_only(&self.root.join(path.replace('/', "\\")))?;
        }
        let prior = PriorPath {
            is_dir,
            object_id: Some(id.into()),
            revision: Some(revision.into()),
        };
        {
            let mut baseline = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
            self.store
                .observe_paths(BASELINE_SCOPE, &[(path.to_owned(), prior.clone())], &[])?;
            baseline.insert(path.into(), prior);
        }
        Ok(())
    }

    pub(super) fn check_resolution_observation(
        &self,
        path: &str,
        id: &str,
        source_revision: &str,
        revision: &str,
    ) -> Result<()> {
        let baseline = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
        if baseline.get(path).is_some_and(|prior| {
            prior
                .object_id
                .as_deref()
                .is_some_and(|prior_id| prior_id != id)
                || (prior.object_id.as_deref() == Some(id)
                    && ![Some(source_revision), Some(revision)]
                        .contains(&prior.revision.as_deref()))
        }) {
            return Err(client_sdk::ObjectMutationConflict::new(
                "conflict-resolution",
                format!(
                    "independent namespace observation at {path}; current identity must be reviewed"
                ),
            )
            .into());
        }
        Ok(())
    }

    /// Control connections read persisted reasons without opening an executor
    /// or probing the whole sync root's placeholder inventory.
    pub(crate) fn conflicts_in(store: &WorkStore) -> Result<Vec<ConflictDescription>> {
        let mut entries = Vec::new();
        for scope in [
            UPLOAD_SCOPE,
            LOCAL_SCOPE,
            MATERIALIZATION_SCOPE,
            RECEIPT_SCOPE,
            RESOLUTION_SCOPE,
            REMOTE_NAMESPACE_SCOPE,
        ] {
            // A malformed dependency-blocked Pending or live Running row can
            // reserve a branch before it is eligible for quarantine. List it
            // read-only, without stealing ownership or offering authorization.
            let mut unsupported = store
                .work(scope)?
                .into_iter()
                .filter_map(|job| {
                    payload_error(scope, &job).map(|reason| (job.key.clone(), (job, reason)))
                })
                .collect::<HashMap<_, _>>();
            for conflict in store.conflict_details(scope)? {
                unsupported.remove(&conflict.work.key);
                if let Some(reason) = payload_error(scope, &conflict.work) {
                    entries.push(unsupported_description(
                        scope,
                        &conflict.work,
                        format!("{reason}; {}", conflict.reason),
                    ));
                    continue;
                }
                if scope == REMOTE_NAMESPACE_SCOPE {
                    entries.push(ConflictDescription {
                        path: conflict.work.payload["effect"]["source"]["relative_path"]
                            .as_str()
                            .unwrap_or(&conflict.work.key)
                            .to_owned(),
                        operation: if conflict.work.payload["operation"].as_str() == Some("Move") {
                            "apply remote move"
                        } else {
                            "apply remote delete"
                        }
                        .into(),
                        reason: conflict.reason,
                        review_token: None,
                    });
                    continue;
                }
                let token = if scope == UPLOAD_SCOPE || scope == LOCAL_SCOPE {
                    Some(conflict.review_token(scope)?)
                } else {
                    None
                };
                if scope == MATERIALIZATION_SCOPE {
                    if let Ok(details) =
                        serde_json::from_str::<Vec<ConflictDescription>>(&conflict.reason)
                    {
                        entries.extend(details);
                        continue;
                    }
                    let work: Materialization = serde_json::from_value(conflict.work.payload)?;
                    entries.extend(work.actions.iter().map(|action| {
                        ConflictDescription::materialization(
                            action_path(action),
                            conflict.reason.clone(),
                        )
                    }));
                    continue;
                }
                let (path, operation) = if scope == LOCAL_SCOPE {
                    match serde_json::from_value::<LocalMutation>(conflict.work.payload)? {
                        LocalMutation::Delete { path, .. } => (path, "delete"),
                        LocalMutation::Rename { to, .. } => (to, "rename"),
                    }
                } else {
                    (
                        conflict.work.key.trim_end_matches('/').to_owned(),
                        if scope == RESOLUTION_SCOPE {
                            "resolve conflict"
                        } else if scope == UPLOAD_SCOPE {
                            "upload"
                        } else {
                            "repair accepted upload"
                        },
                    )
                };
                entries.push(ConflictDescription {
                    path,
                    operation: operation.into(),
                    reason: conflict.reason,
                    review_token: token,
                });
            }
            entries.extend(
                unsupported
                    .into_values()
                    .map(|(job, reason)| unsupported_description(scope, &job, reason)),
            );
        }
        entries.extend(Self::namespace_issuance_diagnostics(store)?);
        entries.sort_by(|a, b| (&a.path, &a.operation).cmp(&(&b.path, &b.operation)));
        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn resolution_path_validation_rejects_absolute_and_windows_parent_aliases() {
        for path in [
            "/outside.txt",
            "\\outside.txt",
            "C:/outside.txt",
            "../outside.txt",
            ".. /outside.txt",
            "nested/../outside.txt",
        ] {
            assert!(
                super::validated_resolution_path(path).is_err(),
                "{path} must not become a root-relative resolution"
            );
        }
        assert_eq!(
            super::validated_resolution_path("nested\\a.txt").unwrap(),
            "nested/a.txt"
        );
    }
}
