use super::*;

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
    reviewed: PlannedWork,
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

fn review_token(work: &PlannedWork) -> Result<String> {
    Ok(blake3::hash(&serde_json::to_vec(work)?)
        .to_hex()
        .to_string())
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
    /// Enqueue the caller's exact reviewed intent. A newer conflict must be
    /// reviewed again; a path alone never authorizes whatever happens to be current.
    pub(crate) fn request_resolution(
        store: &WorkStore,
        path: &str,
        strategy: ResolutionStrategy,
        reviewed: &PlannedWork,
    ) -> Result<()> {
        let path = validated_resolution_path(path)?;
        anyhow::ensure!(
            matches!(strategy, ResolutionStrategy::KeepLocal),
            "keep-remote resolution is not supported for this operation yet; conflict retained"
        );
        anyhow::ensure!(
            reviewed.key == path && reviewed.payload["path"].as_str() == Some(path.as_str()),
            "reviewed upload does not match the requested file"
        );
        upload_binding(reviewed)?;
        anyhow::ensure!(
            store
                .conflict_detail(UPLOAD_SCOPE, &path)?
                .is_some_and(|current| current.work == *reviewed),
            "conflict changed since review; list and review it again"
        );
        let request = ResolutionRequest {
            decision_id: uuid::Uuid::new_v4(),
            path: path.clone(),
            strategy,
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

    pub(crate) fn request_reviewed_upload_resolution(
        store: &WorkStore,
        path: &str,
        strategy: ResolutionStrategy,
        token: &str,
    ) -> Result<()> {
        let path = validated_resolution_path(path)?;
        let reviewed = store
            .conflict_detail(UPLOAD_SCOPE, &path)?
            .ok_or_else(|| anyhow::anyhow!("no unresolved upload conflict at {path}"))?
            .work;
        anyhow::ensure!(
            review_token(&reviewed)? == token,
            "conflict changed since review; list and review it again"
        );
        Self::request_resolution(store, &path, strategy, &reviewed)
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
                match self.apply_upload_resolution(&lease, &request, uploader) {
                    Ok(result) => result,
                    Err(error) => {
                        WorkResult::Retry(format!("applying explicit resolution: {error:#}"))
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
            || request.reviewed.key != path
        {
            return Ok(WorkResult::Conflict(
                "unsupported conflict decision; original conflict retained".into(),
            ));
        }
        let (id, reviewed_revision) = upload_binding(&request.reviewed)?;
        let full = self.root.join(path.replace('/', "\\"));
        let gate = crate::path_operations::gate(&full);
        let _operation = gate.lock().unwrap_or_else(|e| e.into_inner());
        if !self
            .store
            .conflict_detail(UPLOAD_SCOPE, &path)?
            .is_some_and(|current| current.work == request.reviewed)
        {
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
        self.record_fence(
            fence_lookup_key(Some(id), Some(reviewed_revision)).expect("bound review"),
            RevisionFence {
                object_id: id.into(),
                revision: reviewed_revision.into(),
            },
        )?;
        crate::placeholder_metadata::refresh_remote_conflict_identity(
            &self.root,
            &path,
            self.provider,
            crate::placeholder_metadata::RemotePlaceholderState {
                object_id: Some(id),
                remote_version: Some(&head.revision),
                remote_content_hash: None,
                remote_size_bytes: None,
                remote_content_fingerprint: None,
                remote_modified_at_unix: None,
                remote_media: None,
            },
        )?;
        cf_set_not_in_sync_metadata_only(&full)?;
        let prior = PriorPath {
            is_dir: false,
            object_id: Some(id.into()),
            revision: Some(head.revision.clone()),
        };
        {
            let mut baseline = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
            self.store
                .observe_paths(BASELINE_SCOPE, &[(path.clone(), prior.clone())], &[])?;
            baseline.insert(path.clone(), prior);
        }
        // Identity repair precedes authorization: a crash can replay the frozen
        // decision, and cannot leave a pending upload bound to the old identity.
        let payload = serde_json::json!({"path":path,"object_id":id,"revision":head.revision,"length":metadata.len()});
        self.store
            .authorize_conflict(UPLOAD_SCOPE, &request.reviewed, &payload)?;
        self.notify();
        Ok(WorkResult::Complete)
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
        ] {
            for conflict in store.conflict_details(scope)? {
                let token = if scope == UPLOAD_SCOPE {
                    Some(review_token(&conflict.work)?)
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
        }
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
