//! Durable refusal context and its atomically published derived path index.
use super::*;
const DIAGNOSTIC_SCOPE: &str = "cfapi-namespace-issuance";
pub(super) const PATH_INDEX_SCOPE: &str = "cfapi-namespace-issuance-paths";

pub(in crate::monitor::work) struct PreparedDiagnostics {
    grouped: BTreeMap<String, Vec<DeferredNamespaceEffect>>,
    selected: BTreeSet<String>,
    old: HashMap<String, serde_json::Value>,
}
impl CfapiWork {
    pub(super) fn pin_issuance_context(
        &self,
        plan: &NamespacePlan,
    ) -> Result<HashMap<String, serde_json::Value>> {
        let selected = plan
            .observed_object_ids
            .iter()
            .map(|id| diagnostic_key(id))
            .chain(plan.effects.iter().map(|effect| {
                effect
                    .source
                    .object_id
                    .as_deref()
                    .map(diagnostic_key)
                    .unwrap_or_else(|| format!("effect:{}", effect.key))
            }))
            .collect::<BTreeSet<_>>();
        self.store
            .path_observations_for_keys(DIAGNOSTIC_SCOPE, &selected.into_iter().collect::<Vec<_>>())
    }
    #[cfg(test)]
    pub(in crate::monitor::work) fn prepare_issuance_report(
        &self,
        report: &NamespaceIssuanceReport,
    ) -> Result<PreparedDiagnostics> {
        let mut selected = report
            .authoritative_objects
            .iter()
            .map(|id| diagnostic_key(id))
            .collect::<BTreeSet<_>>();
        selected.extend(report.deferred.iter().map(|entry| {
            entry
                .effect
                .source
                .object_id
                .as_deref()
                .map(diagnostic_key)
                .unwrap_or_else(|| format!("effect:{}", entry.effect.key))
        }));
        let old = self.store.path_observations_for_keys(
            DIAGNOSTIC_SCOPE,
            &selected.into_iter().collect::<Vec<_>>(),
        )?;
        self.prepare_issuance_report_from(report, old)
    }
    pub(super) fn prepare_issuance_report_from(
        &self,
        report: &NamespaceIssuanceReport,
        old: HashMap<String, serde_json::Value>,
    ) -> Result<PreparedDiagnostics> {
        let mut grouped = BTreeMap::<String, Vec<DeferredNamespaceEffect>>::new();
        for deferred in &report.deferred {
            let key = deferred
                .effect
                .source
                .object_id
                .as_deref()
                .map(diagnostic_key)
                .unwrap_or_else(|| format!("effect:{}", deferred.effect.key));
            grouped.entry(key).or_default().push(deferred.clone());
        }
        let selected = report
            .authoritative_objects
            .iter()
            .map(|id| diagnostic_key(id))
            .chain(grouped.keys().cloned())
            .collect::<BTreeSet<_>>();
        let old = old
            .into_iter()
            .filter(|(key, _)| selected.contains(key))
            .collect();
        Ok(PreparedDiagnostics {
            grouped,
            selected,
            old,
        })
    }
    pub(in crate::monitor::work) fn publish_prepared_issuance(
        &self,
        prepared: PreparedDiagnostics,
    ) -> Result<()> {
        let PreparedDiagnostics {
            grouped,
            selected,
            old,
        } = prepared;
        for _ in 0..8 {
            let mut affected = BTreeSet::new();
            let mut new_paths = BTreeMap::<String, BTreeSet<String>>::new();
            for (key, entries) in &grouped {
                for entry in entries {
                    for path in &entry.paths {
                        new_paths
                            .entry(index_path(path))
                            .or_default()
                            .insert(key.clone());
                    }
                }
            }
            for value in old.values() {
                match serde_json::from_value::<Vec<DeferredNamespaceEffect>>(value.clone()) {
                    Ok(entries) => {
                        affected.extend(entries.into_iter().flat_map(|entry| {
                            entry.paths.into_iter().map(|path| index_path(&path))
                        }))
                    }
                    Err(_) => {
                        affected.insert(String::new());
                    }
                }
            }
            affected.extend(new_paths.keys().cloned());
            let previous_index = self.store.path_observations_for_keys::<serde_json::Value>(
                PATH_INDEX_SCOPE,
                &affected.iter().cloned().collect::<Vec<_>>(),
            )?;
            let mut changes = selected
                .iter()
                .map(|key| sync_agent_core::sync_work::ObservationChange {
                    scope: DIAGNOSTIC_SCOPE.into(),
                    key: key.clone(),
                    expected: old.get(key).cloned(),
                    value: grouped
                        .get(key)
                        .map(serde_json::to_value)
                        .transpose()
                        .expect("diagnostic values serialize"),
                })
                .collect::<Vec<_>>();
            for path in affected {
                let mut owners = match previous_index.get(&path) {
                    Some(value) => serde_json::from_value::<BTreeSet<String>>(value.clone())?,
                    None => BTreeSet::new(),
                };
                owners.retain(|owner| !selected.contains(owner));
                if let Some(new) = new_paths.get(&path) {
                    owners.extend(new.iter().cloned());
                }
                changes.push(sync_agent_core::sync_work::ObservationChange {
                    scope: PATH_INDEX_SCOPE.into(),
                    expected: previous_index.get(&path).cloned(),
                    key: path,
                    value: if owners.is_empty() {
                        None
                    } else {
                        Some(serde_json::to_value(owners)?)
                    },
                });
            }
            if self.store.publish_observations(&changes)? {
                return Ok(());
            }
            anyhow::ensure!(
                self.store.path_observations_for_keys::<serde_json::Value>(
                    DIAGNOSTIC_SCOPE,
                    &selected.iter().cloned().collect::<Vec<_>>()
                )? == old,
                "namespace diagnostic changed after selection; fresh reconciliation required"
            );
        }
        anyhow::bail!("namespace diagnostic context changed repeatedly during publication")
    }
    pub(in crate::monitor::work) fn rebuild_issuance_index(&self) -> Result<()> {
        for _ in 0..8 {
            if self
                .store
                .publish_observations(&self.prepare_issuance_index()?)?
            {
                return Ok(());
            }
        }
        anyhow::bail!("namespace diagnostic index changed repeatedly during initialization")
    }
    pub(in crate::monitor::work) fn prepare_issuance_index(
        &self,
    ) -> Result<Vec<sync_agent_core::sync_work::ObservationChange>> {
        use sync_agent_core::sync_work::ObservationChange;
        let records = self
            .store
            .path_observations::<serde_json::Value>(DIAGNOSTIC_SCOPE)?;
        let existing = self
            .store
            .path_observations::<serde_json::Value>(PATH_INDEX_SCOPE)?;
        let mut paths = BTreeMap::<String, BTreeSet<String>>::new();
        let mut owners = BTreeSet::new();
        for (key, value) in &records {
            match serde_json::from_value::<Vec<DeferredNamespaceEffect>>(value.clone()) {
                Ok(entries) => {
                    for entry in entries {
                        for path in entry.paths {
                            paths
                                .entry(index_path(&path))
                                .or_default()
                                .insert(key.clone());
                        }
                    }
                }
                Err(_) => {
                    paths.entry(String::new()).or_default().insert(key.clone());
                }
            }
        }
        for value in existing.values() {
            owners.extend(serde_json::from_value::<BTreeSet<String>>(value.clone())?);
        }
        owners.extend(records.keys().cloned());
        let mut changes = owners
            .into_iter()
            .map(|key| ObservationChange {
                scope: DIAGNOSTIC_SCOPE.into(),
                expected: records.get(&key).cloned(),
                value: records.get(&key).cloned(),
                key,
            })
            .collect::<Vec<_>>();
        let keys = paths
            .keys()
            .chain(existing.keys())
            .cloned()
            .collect::<BTreeSet<_>>();
        for key in keys {
            changes.push(ObservationChange {
                scope: PATH_INDEX_SCOPE.into(),
                expected: existing.get(&key).cloned(),
                value: paths.get(&key).map(serde_json::to_value).transpose()?,
                key,
            });
        }
        Ok(changes)
    }
    pub(in crate::monitor) fn issuance_reserved_paths(
        &self,
        paths: &[String],
    ) -> Result<BTreeSet<String>> {
        self.store.related_observation_paths(
            PATH_INDEX_SCOPE,
            &paths
                .iter()
                .map(|path| index_path(path))
                .collect::<Vec<_>>(),
        )
    }
    pub(in crate::monitor) fn issuance_reserved_ids(
        &self,
        ids: &[String],
    ) -> Result<BTreeSet<String>> {
        let selected = self.store.path_observations_for_keys::<serde_json::Value>(
            DIAGNOSTIC_SCOPE,
            &ids.iter().map(|id| diagnostic_key(id)).collect::<Vec<_>>(),
        )?;
        Ok(ids
            .iter()
            .filter(|id| selected.contains_key(&diagnostic_key(id)))
            .cloned()
            .collect())
    }
    pub(in crate::monitor) fn issuance_blocks(&self, path: &str, id: Option<&str>) -> Result<bool> {
        let blocked_path = !self
            .issuance_reserved_paths(&[path.trim_end_matches('/').to_owned()])?
            .is_empty();
        let blocked_id = if let Some(id) = id {
            self.issuance_reserved_ids(&[id.to_owned()])?.contains(id)
        } else {
            false
        };
        Ok(blocked_path || blocked_id)
    }
    pub(crate) fn namespace_issuance_diagnostics(
        store: &WorkStore,
    ) -> Result<Vec<controls::ConflictDescription>> {
        let mut descriptions = Vec::new();
        for value in store
            .path_observations::<serde_json::Value>(DIAGNOSTIC_SCOPE)?
            .into_values()
        {
            match serde_json::from_value::<Vec<DeferredNamespaceEffect>>(value) {
                Ok(entries) => descriptions.extend(entries.into_iter().map(|entry| {
                    controls::ConflictDescription {
                        path: entry.effect.source.relative_path,
                        operation: "reconcile remote namespace".into(),
                        reason: entry.reason,
                        review_token: None,
                    }
                })),
                Err(_) => descriptions.push(controls::ConflictDescription {
                    path: String::new(),
                    operation: "reconcile remote namespace".into(),
                    reason:
                        "unsupported persisted planning context; fresh reconciliation is required"
                            .into(),
                    review_token: None,
                }),
            }
        }
        Ok(descriptions)
    }
    pub(in crate::monitor::work) fn namespace_issuance_count(&self) -> Result<u64> {
        self.store.path_observation_count(DIAGNOSTIC_SCOPE)
    }
}

fn diagnostic_key(id: &str) -> String {
    serde_json::to_string(&["object", id]).expect("strings serialize")
}
