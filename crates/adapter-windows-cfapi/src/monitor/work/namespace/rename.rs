use super::*;

#[derive(Serialize, Deserialize)]
struct ContentRenameProgress {
    accepted_rename: ObjectRenameReceipt,
}

impl CfapiWork {
    /// The explicit choice authorized namespace CAS, while local contents remain
    /// unconfirmed. Only a proven accepted receipt can authorize the next upload.
    pub(super) fn apply_content_preserving_rename(
        &self,
        uploader: &dyn Uploader,
        intent: &LocalMutation,
        lease: &sync_agent_core::sync_work::WorkLease,
        entry: &ObservedEntry,
    ) -> WorkResult {
        let LocalMutation::Rename {
            from,
            to,
            object_id,
            revision,
            is_dir,
            ..
        } = intent
        else {
            unreachable!("rename executor")
        };
        if *is_dir && lease.progress.is_none() {
            match std::fs::read_dir(self.root.join(to.replace('/', "\\"))).and_then(|mut entries| entries.next().transpose()) {
                Ok(Some(_)) => return WorkResult::Conflict("directory gained descendants after review; scoped descendant choices are required".into()),
                Err(error) => return WorkResult::Retry(format!("checking directory descendants before rename: {error}")),
                Ok(None) => {}
            }
        }
        if !is_dir
            && (entry.provider_hydration_active
                || entry.placeholder_state.is_none_or(|state| state.is_partial))
        {
            return WorkResult::Conflict(
                "keep-local rename no longer has complete local bytes".into(),
            );
        }
        let receipt = if let Some(progress) = &lease.progress {
            match serde_json::from_value::<ContentRenameProgress>(progress.clone()) {
                Ok(progress) => progress.accepted_rename,
                Err(error) => {
                    return WorkResult::Conflict(format!(
                        "invalid accepted rename checkpoint: {error}"
                    ));
                }
            }
        } else {
            if entry.placeholder_revision.as_deref() != Some(revision) {
                return WorkResult::Conflict(
                    "rename local revision changed after authorization".into(),
                );
            }
            let receipt = match uploader.rename_object(
                object_id,
                revision,
                &remote_rename_destination(to, *is_dir),
            ) {
                Ok(receipt) => receipt,
                Err(error) => {
                    use crate::placeholder_metadata::RemoteObjectResolution;
                    return match uploader.resolve_remote_object(object_id) {
                        Ok(RemoteObjectResolution::Present(head)) if normalize_path(&head.path).trim_end_matches('/') == to => WorkResult::Conflict("rename target exists but its content receipt is unconfirmed; review the current head before uploading local bytes".into()),
                        Ok(RemoteObjectResolution::Present(head)) if normalize_path(&head.path).trim_end_matches('/') != from || head.revision.as_deref() != Some(revision) => WorkResult::Conflict(format!("rename object changed after explicit authorization: {head:?}")),
                        _ if is_remote_mutation_conflict(&error) => WorkResult::Conflict(format!("{error:#}")),
                        _ => WorkResult::Retry(format!("{error:#}")),
                    };
                }
            };
            if receipt.object_id != *object_id || receipt.remote_version.is_empty() {
                return WorkResult::Conflict("invalid accepted rename identity".into());
            }
            match self.store.checkpoint(
                lease,
                &ContentRenameProgress {
                    accepted_rename: receipt.clone(),
                },
            ) {
                Ok(true) => {}
                Ok(false) => return WorkResult::Complete,
                Err(error) => {
                    return WorkResult::Retry(format!(
                        "persisting accepted rename receipt: {error:#}"
                    ));
                }
            }
            receipt
        };
        if receipt.object_id != *object_id
            || receipt.remote_version.is_empty()
            || ![
                Some(revision.as_str()),
                Some(receipt.remote_version.as_str()),
            ]
            .contains(&entry.placeholder_revision.as_deref())
        {
            return WorkResult::Conflict(
                "accepted rename no longer matches the local object".into(),
            );
        }
        let repaired = (|| -> Result<()> {
            self.check_resolution_observation(to, object_id, revision, &receipt.remote_version)?;
            let path = if *is_dir {
                directory_marker_path(to)
            } else {
                to.clone()
            };
            self.record_accepted_receipt(
                &path,
                Some(object_id),
                Some(revision),
                &crate::runtime::UploadReceipt {
                    object_id: Some(receipt.object_id.clone()),
                    remote_version: Some(receipt.remote_version.clone()),
                    in_sync_content_fingerprint: None,
                },
            )?;
            if from != to {
                self.forget_resolution_observations(
                    object_id,
                    &[Some(revision.as_str())],
                    Some(&[from.as_str()]),
                )?;
            }
            self.rebind_resolution_identity(
                to,
                object_id,
                revision,
                &receipt.remote_version,
                *is_dir,
            )?;
            let full = self.root.join(to.replace('/', "\\"));
            if *is_dir {
                repair_locally_renamed_object(
                    &self.root,
                    &full,
                    to,
                    self.provider,
                    true,
                    &receipt,
                )?;
            } else {
                anyhow::ensure!(
                    self.store.conflict_detail(UPLOAD_SCOPE, to)?.is_none(),
                    "a separate upload conflict requires review"
                );
                self.enqueue_upload(
                    to,
                    Some(object_id),
                    Some(&receipt.remote_version),
                    std::fs::metadata(&full)?.len(),
                )?;
            }
            Ok(())
        })();
        match repaired {
            Ok(()) => self.completed_mutation(intent),
            Err(error) if is_remote_mutation_conflict(&error) => {
                WorkResult::Conflict(format!("{error:#}"))
            }
            Err(error) => {
                WorkResult::Retry(format!("repairing content-preserving rename: {error:#}"))
            }
        }
    }
}
