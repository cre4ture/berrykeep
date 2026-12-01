use super::*;

pub(super) fn mutation_path(intent: &LocalMutation) -> &str {
    match intent {
        LocalMutation::Delete { path, .. } => path,
        LocalMutation::Rename { to, .. } => to,
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
enum FrozenNamespaceHead {
    Present(FrozenUploadHead),
    Tombstone {
        predecessor_revision: Option<String>,
    },
}

impl CfapiWork {
    pub(super) fn apply_namespace_resolution(
        &self,
        lease: &sync_agent_core::sync_work::WorkLease,
        request: &ResolutionRequest,
        uploader: &dyn Uploader,
    ) -> Result<WorkResult> {
        let intent = match journal::decode::<LocalMutation>(&request.reviewed.work) {
            Ok(intent) => intent,
            Err(error) => {
                return Ok(WorkResult::Conflict(format!(
                    "unsupported reviewed namespace payload: {error:#}"
                )));
            }
        };
        if !matches!(request.strategy, ResolutionStrategy::KeepLocal)
            || mutation_path(&intent) != validated_resolution_path(&request.path)?
            || intent.object_id() != request.reviewed.work.key
        {
            return Ok(WorkResult::Conflict(
                "unsupported namespace choice; original conflict retained".into(),
            ));
        }
        let gates = crate::path_operations::gates(
            intent
                .paths()
                .into_iter()
                .map(|path| self.root.join(path.replace('/', "\\"))),
        );
        let _operations = gates
            .iter()
            .map(|gate| gate.lock().unwrap_or_else(|e| e.into_inner()))
            .collect::<Vec<_>>();
        let unknown = self.journal_protection()?.unknown;
        if intent
            .paths()
            .iter()
            .any(|path| unknown.blocks(path, Some(intent.object_id())))
        {
            return Ok(WorkResult::Retry(
                "unsupported journal reservation protects this reviewed namespace choice".into(),
            ));
        }
        for path in intent.paths() {
            if self.issuance_blocks(path, Some(intent.object_id()))? {
                return Ok(WorkResult::Retry(
                    "deferred remote namespace reservation protects this choice".into(),
                ));
            }
        }
        if !self.is_current_review(LOCAL_SCOPE, &request.reviewed)? {
            return Ok(WorkResult::Complete);
        }
        let id = intent.object_id();
        let revision = match &intent {
            LocalMutation::Delete { revision, .. } | LocalMutation::Rename { revision, .. } => {
                revision
            }
        };
        let head = if let Some(progress) = &lease.progress {
            match serde_json::from_value::<FrozenNamespaceHead>(progress.clone()) {
                Ok(head) => head,
                Err(error) => {
                    return Ok(WorkResult::Conflict(format!(
                        "invalid frozen namespace head: {error}"
                    )));
                }
            }
        } else {
            use crate::placeholder_metadata::RemoteObjectResolution;
            let head = match uploader.resolve_remote_object(id)? {
                RemoteObjectResolution::Present(head) if head.object_id == id => {
                    let Some(revision) = head.revision.filter(|revision| !revision.is_empty())
                    else {
                        return Ok(WorkResult::Conflict(
                            "remote namespace head lacks a guarded revision".into(),
                        ));
                    };
                    FrozenNamespaceHead::Present(FrozenUploadHead {
                        object_id: head.object_id,
                        path: validated_resolution_path(head.path.trim_end_matches('/'))?,
                        revision,
                    })
                }
                RemoteObjectResolution::Tombstone(head) => FrozenNamespaceHead::Tombstone {
                    predecessor_revision: head.predecessor_revision,
                },
                RemoteObjectResolution::NotFound | RemoteObjectResolution::Unavailable(_) => {
                    return Ok(WorkResult::Retry(
                        "remote object unavailable for namespace choice".into(),
                    ));
                }
                _ => {
                    return Ok(WorkResult::Conflict(
                        "resolved namespace identity changed".into(),
                    ));
                }
            };
            if !self.store.checkpoint(lease, &head)? {
                return Ok(WorkResult::Complete);
            }
            head
        };
        if let FrozenNamespaceHead::Present(head) = &head
            && unknown.blocks(&head.path, Some(&head.object_id))
        {
            return Ok(WorkResult::Retry(
                "unsupported journal reservation protects the frozen namespace head".into(),
            ));
        }
        // A complete metadata-only walk proves absence/uniqueness without
        // touching file content. Partial topology never authorizes deletion.
        let topology = snapshot_entries_under(&self.root);
        if topology.walk_error_count > 0
            || topology
                .entries
                .values()
                .any(|entry| entry.placeholder_inspection_error.is_some())
        {
            return Ok(WorkResult::Retry(
                "namespace choice needs a complete local identity scan".into(),
            ));
        }
        let owned = topology
            .entries
            .iter()
            .filter(|(_, entry)| entry.placeholder_object_id.as_deref() == Some(id))
            .collect::<Vec<_>>();
        match &intent {
            LocalMutation::Delete { .. } if !owned.is_empty() => {
                return Ok(WorkResult::Conflict(
                    "deleted object was restored locally; review its current namespace".into(),
                ));
            }
            LocalMutation::Rename { to, is_dir, .. } => {
                let [(path, entry)] = owned.as_slice() else {
                    return Ok(WorkResult::Conflict(
                        "renamed object is missing or ambiguous locally".into(),
                    ));
                };
                if path.as_str() != to || entry.is_dir != *is_dir {
                    return Ok(WorkResult::Conflict(
                        "rename destination changed since review".into(),
                    ));
                }
                if *is_dir {
                    let descendant_prefix = format!("{to}/");
                    if topology
                        .entries
                        .keys()
                        .any(|path| path.starts_with(&descendant_prefix))
                    {
                        return Ok(WorkResult::Conflict("nonempty directory choice needs scoped descendant metadata and choices; resolve descendants before reviewing this marker again".into()));
                    }
                }
                if !is_dir
                    && (entry.provider_hydration_active
                        || entry.placeholder_state.is_none_or(|state| state.is_partial))
                {
                    return Ok(WorkResult::Conflict("keep-local rename requires fully available local bytes; cold/partial content was not rebound".into()));
                }
                if !is_dir && self.store.conflict_detail(UPLOAD_SCOPE, to)?.is_some() {
                    return Ok(WorkResult::Conflict(
                        "a separate upload conflict must be reviewed before this namespace choice"
                            .into(),
                    ));
                }
            }
            _ => {}
        }
        let fence = |revision: &str| {
            self.record_fence(
                fence_lookup_key(Some(id), Some(revision)).expect("namespace identity"),
                RevisionFence {
                    object_id: id.into(),
                    revision: revision.into(),
                },
            )
        };
        if !self.store.checkpoint(lease, &head)? {
            return Ok(WorkResult::Complete);
        }
        if !self.is_current_review(LOCAL_SCOPE, &request.reviewed)? {
            return Ok(WorkResult::Complete);
        }
        match head {
            FrozenNamespaceHead::Tombstone {
                predecessor_revision,
            } => {
                if !matches!(intent, LocalMutation::Delete { .. }) {
                    return Ok(WorkResult::Conflict(
                        "remote object was deleted; this rename cannot recreate its content".into(),
                    ));
                }
                fence(revision)?;
                if let Some(predecessor) = predecessor_revision.as_deref() {
                    fence(predecessor)?;
                }
                self.forget_resolution_observations(
                    id,
                    &[Some(revision.as_str()), predecessor_revision.as_deref()],
                    None,
                )?;
                self.store
                    .complete_conflict(LOCAL_SCOPE, &request.reviewed)?;
            }
            FrozenNamespaceHead::Present(head) => {
                if head.object_id != id || head.revision.is_empty() {
                    return Ok(WorkResult::Conflict(
                        "frozen namespace identity is invalid".into(),
                    ));
                }
                fence(revision)?;
                let mut replacement = intent.clone();
                match &mut replacement {
                    LocalMutation::Delete {
                        revision: expected, ..
                    } => {
                        self.forget_resolution_observations(
                            id,
                            &[Some(revision.as_str()), Some(head.revision.as_str())],
                            None,
                        )?;
                        *expected = head.revision;
                    }
                    LocalMutation::Rename {
                        from,
                        to,
                        revision,
                        is_dir,
                        preserve_local_content,
                        ..
                    } => {
                        let entry = &topology.entries[to];
                        if ![Some(revision.as_str()), Some(head.revision.as_str())]
                            .contains(&entry.placeholder_revision.as_deref())
                        {
                            return Ok(WorkResult::Conflict(
                                "local rename identity advanced after review".into(),
                            ));
                        }
                        self.rebind_resolution_identity(to, id, revision, &head.revision, *is_dir)?;
                        if let LocalMutation::Rename {
                            from: old_source,
                            revision: old_revision,
                            ..
                        } = &intent
                            && old_source != to
                        {
                            self.forget_resolution_observations(
                                id,
                                &[Some(old_revision)],
                                Some(&[old_source.as_str()]),
                            )?;
                        }
                        if head.path == *to {
                            // A new explicit review can resolve an ambiguous
                            // previous rename without guessing which RPC won.
                            if !*is_dir {
                                self.enqueue_upload(
                                    to,
                                    Some(id),
                                    Some(&head.revision),
                                    std::fs::metadata(self.root.join(to.replace('/', "\\")))?.len(),
                                )?;
                            }
                            self.store
                                .complete_conflict(LOCAL_SCOPE, &request.reviewed)?;
                            self.notify();
                            return Ok(WorkResult::Complete);
                        }
                        *from = head.path;
                        *revision = head.revision;
                        *preserve_local_content = true;
                    }
                }
                self.store.authorize_conflict(
                    LOCAL_SCOPE,
                    &request.reviewed,
                    &serde_json::to_value(replacement)?,
                )?;
            }
        }
        self.notify();
        Ok(WorkResult::Complete)
    }

    pub(in crate::monitor::work) fn forget_resolution_observations(
        &self,
        id: &str,
        revisions: &[Option<&str>],
        paths: Option<&[&str]>,
    ) -> Result<()> {
        let mut baseline = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
        let removed = baseline
            .iter()
            .filter(|(path, prior)| {
                prior.object_id.as_deref() == Some(id)
                    && prior
                        .revision
                        .as_deref()
                        .is_some_and(|revision| revisions.contains(&Some(revision)))
                    && paths.is_none_or(|paths| paths.contains(&path.as_str()))
            })
            .map(|(path, _)| path.clone())
            .collect::<Vec<_>>();
        self.store
            .observe_paths::<PriorPath>(BASELINE_SCOPE, &[], &removed)?;
        for path in removed {
            baseline.remove(&path);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
