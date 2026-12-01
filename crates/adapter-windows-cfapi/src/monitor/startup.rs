use super::*;

impl SyncRootMonitor {
    pub(super) fn observed_prior_paths(
        &self,
        entries: &HashMap<String, ObservedEntry>,
    ) -> HashMap<String, PriorPath> {
        entries
            .iter()
            // Preserve known evidence on a failed probe, but do not acknowledge
            // an unknown new directory as if its upload already happened.
            .filter_map(|(path, entry)| {
                let previous = self.prior_paths.get(path);
                let prior = if entry.placeholder_inspection_error.is_some() {
                    previous.cloned()?
                } else {
                    PriorPath::advance(entry, previous, self.pending_uploads.contains(path))
                };
                Some((path.clone(), prior))
            })
            .collect()
    }

    /// Observation must not acknowledge a local directory before its upload is
    /// durable. Otherwise the first walk mistakes it for an already handled path.
    pub(super) fn stage_local_uploads(
        &mut self,
        current: &mut HashMap<String, ObservedEntry>,
        namespace_complete: bool,
        probes: &RootProbeContext<'_>,
    ) -> anyhow::Result<HashSet<String>> {
        // Existing roots may have provider files inside ordinary implicit
        // parents, before any journal exists. Those parents are namespace
        // context, not locally created directory-marker objects.
        let implicit_parents = current
            .iter()
            .filter(|(path, entry)| {
                entry.is_placeholder
                    && entry.placeholder_inspection_error.is_none()
                    && entry.placeholder_object_id.is_some()
                    && entry.placeholder_revision.is_some()
                    && entry
                        .placeholder_identity_path
                        .as_deref()
                        .is_some_and(|identity| {
                            normalize_path(identity).trim_end_matches('/') == path.as_str()
                        })
            })
            .flat_map(|(path, _)| parent_directories_for_path(path))
            .collect::<HashSet<_>>();
        let uncertain_parents = current
            .iter()
            .filter(|(_, entry)| entry.placeholder_inspection_error.is_some())
            .flat_map(|(path, _)| parent_directories_for_path(path))
            .collect::<HashSet<_>>();
        let mut deferred = HashSet::new();
        let unknown = self.work.journal_protection()?.unknown;
        for path in current.keys().cloned().collect::<Vec<_>>() {
            if unknown.blocks(&path, current[&path].placeholder_object_id.as_deref()) {
                deferred.insert(path.clone());
                current
                    .get_mut(&path)
                    .expect("observed reserved path")
                    .placeholder_inspection_error =
                    Some("namespace reserved by unsupported journal operation".into());
                continue;
            }
            let entry = &current[&path];
            if entry.placeholder_inspection_error.is_some() {
                if entry.is_dir {
                    deferred.insert(path);
                }
                continue;
            }
            if entry.is_placeholder {
                continue;
            }
            let previous = self.prior_paths.get(&path).cloned();
            let replaced_bound = previous
                .as_ref()
                .is_some_and(|prior| prior.object_id.is_some());
            if !entry.is_dir {
                if replaced_bound {
                    self.pending_uploads.insert(path);
                }
                continue;
            }
            if previous.is_none()
                && !self.pending_uploads.contains(&path)
                && (implicit_parents.contains(&path)
                    || self
                        .remote_applied_tracker
                        .take_directory_suppression(&path))
            {
                self.prior_paths
                    .insert(path, PriorPath::from_observed(entry));
                continue;
            }
            if !namespace_complete || uncertain_parents.contains(&path) {
                current
                    .get_mut(&path)
                    .expect("observed directory")
                    .placeholder_inspection_error =
                    Some("directory upload awaits complete descendant inspection".into());
                deferred.insert(path);
                continue;
            }
            if !self.pending_uploads.contains(&path)
                && previous.as_ref().is_some_and(|prior| prior.is_dir)
            {
                continue;
            }
            let full = self.sync_root.join(path.replace('/', "\\"));
            let gate = crate::path_operations::gate(&full);
            let _operation = gate.lock().unwrap_or_else(|error| error.into_inner());
            let metadata = match std::fs::metadata(&full) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    current.remove(&path);
                    continue;
                }
                Err(error) => {
                    current
                        .get_mut(&path)
                        .expect("observed path")
                        .placeholder_inspection_error =
                        Some(format!("startup metadata unavailable at {path}: {error}"));
                    deferred.insert(path);
                    continue;
                }
            };
            let fresh = snapshot_entry_with_context(
                &self.sync_root,
                &path,
                &full,
                metadata.is_dir(),
                probes,
            );
            if fresh.is_dir && !fresh.is_placeholder && fresh.placeholder_inspection_error.is_none()
            {
                let (id, revision) = upload_identity(&fresh, previous.as_ref());
                self.work.enqueue_upload(
                    &directory_marker_path(&path),
                    id.as_deref(),
                    revision.as_deref(),
                    b"<DIR>".len() as u64,
                )?;
                self.pending_uploads.insert(path.clone());
            }
            if fresh.is_dir && fresh.placeholder_inspection_error.is_some() {
                deferred.insert(path.clone());
            }
            current.insert(path, fresh);
        }
        Ok(deferred)
    }
}
