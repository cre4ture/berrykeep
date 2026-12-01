use super::*;

const MAX_FENCE_READ_KEYS: usize = 512;

/// Short-lived selection for one current input chunk. Historical proofs stay
/// on disk and are never copied into an executor-lifetime cache.
#[derive(Default)]
struct SelectedFences {
    local: HashSet<String>,
    moved: HashSet<String>,
    accepted: HashMap<String, remote_moves::Placement>,
}

impl SelectedFences {
    fn suppresses(&self, id: Option<&str>, revision: Option<&str>, path: &str) -> bool {
        fence_lookup_key(id, revision).is_some_and(|key| {
            self.local.contains(&key)
                || (self.moved.contains(&key)
                    && !id.zip(revision).is_some_and(|(id, revision)| {
                        self.accepted
                            .get(id)
                            .is_some_and(|placement| placement.accepts(id, revision, path))
                    }))
        })
    }
}

impl CfapiWork {
    fn read_fence_batch(&self, keys: Vec<String>) -> Result<SelectedFences> {
        anyhow::ensure!(
            keys.len() <= MAX_FENCE_READ_KEYS,
            "causal fence selection exceeds the bounded read size"
        );
        if keys.is_empty() {
            return Ok(SelectedFences::default());
        }
        let proofs = self
            .store
            .path_observations_for_keys::<RevisionFence>(FENCE_SCOPE, &keys)?;
        let moved = self
            .store
            .path_observations_for_keys::<RevisionFence>(remote_moves::MOVE_FENCE_SCOPE, &keys)?;
        for (key, proof) in proofs.iter().chain(moved.iter()) {
            anyhow::ensure!(
                fence_lookup_key(Some(&proof.object_id), Some(&proof.revision)).as_deref()
                    == Some(key.as_str()),
                "causal fence identity/revision does not match its selected key: {key}"
            );
        }
        let accepted = self
            .store
            .path_observations_for_keys::<remote_moves::Placement>(
                remote_moves::PLACEMENT_SCOPE,
                &moved
                    .values()
                    .map(|proof| proof.object_id.clone())
                    .collect::<Vec<_>>(),
            )?;
        for (key, placement) in &accepted {
            placement.validate_key(key)?;
        }
        Ok(SelectedFences {
            local: proofs.into_keys().collect(),
            moved: moved.into_keys().collect(),
            accepted,
        })
    }

    pub(super) fn unfenced_actions<'a>(
        &self,
        actions: &'a [CfapiAction],
    ) -> Result<Vec<&'a CfapiAction>> {
        let mut eligible = Vec::new();
        for batch in actions.chunks(MAX_FENCE_READ_KEYS) {
            let selected = self.read_fence_batch(
                batch
                    .iter()
                    .filter_map(|action| {
                        fence_lookup_key(action_object_id(action), action_revision(action))
                    })
                    .collect(),
            )?;
            eligible.extend(batch.iter().filter(|action| {
                !selected.suppresses(
                    action_object_id(action),
                    action_revision(action),
                    action_path(action),
                )
            }));
        }
        Ok(eligible)
    }

    pub(crate) fn protected_snapshot_ids(
        &self,
        snapshot: &sync_core::SyncSnapshot,
    ) -> Result<BTreeSet<String>> {
        let mut ids = self.protected_object_ids()?;
        ids.extend(
            self.issuance_reserved_ids(
                &snapshot
                    .remote
                    .iter()
                    .filter_map(|entry| entry.object_id.clone())
                    .collect::<Vec<_>>(),
            )?,
        );
        if self.remote_namespace_protection()?.unknown {
            ids.extend(
                snapshot
                    .remote
                    .iter()
                    .filter_map(|entry| entry.object_id.clone()),
            );
        }
        for batch in snapshot.remote.chunks(MAX_FENCE_READ_KEYS) {
            let selected = self.read_fence_batch(
                batch
                    .iter()
                    .filter_map(|entry| {
                        fence_lookup_key(entry.object_id.as_deref(), entry.version.as_deref())
                    })
                    .collect(),
            )?;
            ids.extend(
                batch
                    .iter()
                    .filter(|entry| {
                        selected.suppresses(
                            entry.object_id.as_deref(),
                            entry.version.as_deref(),
                            &entry.path,
                        )
                    })
                    .filter_map(|entry| entry.object_id.clone()),
            );
        }
        Ok(ids)
    }

    /// Only potentially obsolete observations need proof lookups. A current
    /// durable baseline is fresh authority even when the same revision was fenced
    /// by an older choice. Read all candidate proofs in bounded groups.
    pub(in crate::monitor) fn superseded_namespace_observations<'a>(
        &self,
        priors: impl IntoIterator<Item = (&'a String, &'a PriorPath)>,
    ) -> Result<HashSet<String>> {
        let baseline = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
        let mut candidates = priors
            .into_iter()
            .filter(|(path, prior)| baseline.get(*path) != Some(*prior));
        let mut superseded = HashSet::new();
        loop {
            let batch = candidates
                .by_ref()
                .take(MAX_FENCE_READ_KEYS)
                .collect::<Vec<_>>();
            if batch.is_empty() {
                break;
            }
            let selected = self.read_fence_batch(
                batch
                    .iter()
                    .filter_map(|(_, prior)| {
                        fence_lookup_key(prior.object_id.as_deref(), prior.revision.as_deref())
                    })
                    .collect(),
            )?;
            superseded.extend(
                batch
                    .into_iter()
                    .filter(|(path, prior)| {
                        selected.suppresses(
                            prior.object_id.as_deref(),
                            prior.revision.as_deref(),
                            path,
                        )
                    })
                    .map(|(path, _)| path.clone()),
            );
        }
        Ok(superseded)
    }

    pub(super) fn record_fence(&self, key: String, fence: RevisionFence) -> Result<()> {
        self.store.observe_paths(FENCE_SCOPE, &[(key, fence)], &[])
    }

    #[cfg(test)]
    pub(super) fn suppressed_by_fence(&self, action: &CfapiAction) -> bool {
        self.unfenced_actions(std::slice::from_ref(action))
            .expect("valid selected test proof")
            .is_empty()
    }
}

#[cfg(test)]
mod tests;
