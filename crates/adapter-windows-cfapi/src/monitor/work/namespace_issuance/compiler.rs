//! Freeze first contracts and translate one semantic graph to exact issued keys.
use super::*;
impl CfapiWork {
    pub(super) fn compile_namespace(
        &self,
        plan: &NamespacePlan,
        snapshot: &sync_core::SyncSnapshot,
    ) -> Result<NamespaceIssuanceReport> {
        let context = self.pin_issuance_context(plan)?;
        #[cfg(test)]
        super::after_selection_once(&self.root);
        let mut report = NamespaceIssuanceReport {
            authoritative_objects: plan
                .observed_object_ids
                .iter()
                .filter(|id| !plan.deferred.contains_key(*id) && !plan.conflicts.contains_key(*id))
                .cloned()
                .collect(),
            ..Default::default()
        };
        let ids = plan
            .effects
            .iter()
            .filter_map(|effect| effect.source.object_id.clone())
            .collect::<BTreeSet<_>>();
        report.authoritative_objects.extend(ids.iter().cloned());
        let cursor_values = self.store.path_observations_for_keys::<serde_json::Value>(
            remote_moves::PLACEMENT_SCOPE,
            &ids.into_iter().collect::<Vec<_>>(),
        )?;
        let cursors = cursor_values
            .into_iter()
            .map(|(id, value)| {
                let proof = serde_json::from_value::<Placement>(value)
                    .map_err(|e| e.to_string())
                    .and_then(|cursor| {
                        cursor
                            .validate_key(&id)
                            .map(|_| cursor)
                            .map_err(|e| e.to_string())
                    });
                (id, proof)
            })
            .collect::<HashMap<_, _>>();
        let mut keys = BTreeSet::new();
        for effect in &plan.effects {
            let cursor = effect
                .source
                .object_id
                .as_ref()
                .and_then(|id| cursors.get(id))
                .and_then(|value| value.as_ref().ok());
            keys.insert(remote_moves::operation_key(effect, cursor)?);
            if let Some(cursor) = cursor {
                keys.insert(cursor.accepted_work_key.clone());
            }
        }
        let keys = keys.into_iter().collect::<Vec<_>>();
        let retained = self
            .store
            .work_for_keys(REMOTE_NAMESPACE_SCOPE, &keys)?
            .into_iter()
            .map(|row| (row.key.clone(), row))
            .collect::<HashMap<_, _>>();
        let active = self
            .store
            .active_work_for_keys(REMOTE_NAMESPACE_SCOPE, &keys)?
            .into_iter()
            .map(|row| (row.key.clone(), row))
            .collect::<HashMap<_, _>>();
        let baseline = {
            let baseline = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
            let mut paths = plan
                .effects
                .iter()
                .flat_map(|effect| {
                    std::iter::once(effect.source.relative_path.as_str()).chain(target_path(effect))
                })
                .collect::<BTreeSet<_>>();
            paths.extend(
                cursors
                    .values()
                    .filter_map(|cursor| cursor.as_ref().ok())
                    .map(|cursor| cursor.path.as_str()),
            );
            paths
                .into_iter()
                .filter_map(|path| {
                    baseline
                        .get(path)
                        .map(|prior| (path.to_owned(), prior.clone()))
                })
                .collect::<HashMap<_, _>>()
        };
        let fence_keys = plan
            .effects
            .iter()
            .filter_map(|effect| {
                fence_lookup_key(
                    effect.source.object_id.as_deref(),
                    effect.source.revision.as_deref(),
                )
            })
            .collect::<Vec<_>>();
        let local_fences = self
            .store
            .path_observations_for_keys::<serde_json::Value>(FENCE_SCOPE, &fence_keys)?;
        let move_fences = self.store.path_observations_for_keys::<serde_json::Value>(
            remote_moves::MOVE_FENCE_SCOPE,
            &fence_keys,
        )?;
        let mut metadata: HashMap<(&str, &str, &str), Vec<&sync_core::NamespaceEntry>> =
            HashMap::new();
        for entry in &snapshot.remote {
            if let Some((id, rev)) = entry.object_id.as_deref().zip(entry.version.as_deref()) {
                metadata
                    .entry((id, entry.path.as_str(), rev))
                    .or_default()
                    .push(entry);
            }
        }
        let mut duplicate_counts = HashMap::new();
        for effect in &plan.effects {
            *duplicate_counts
                .entry(effect.key.as_str())
                .or_insert(0usize) += 1;
        }
        let mut accepted = BTreeMap::<String, PlannedWork>::new();
        let mut prepared = BTreeMap::<String, (NamespaceJob, PlannedWork)>::new();
        let mut declined = BTreeSet::new();
        for effect in &plan.effects {
            let prepare = (|| -> Result<Option<(NamespaceJob, PlannedWork)>> {
                anyhow::ensure!(
                    duplicate_counts[effect.key.as_str()] == 1,
                    "duplicate/ambiguous candidate namespace key"
                );
                let id = effect
                    .source
                    .object_id
                    .as_deref()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| anyhow::anyhow!("unbound namespace source"))?;
                anyhow::ensure!(
                    effect.source.provider_instance_id == Some(self.provider),
                    "namespace provider changed"
                );
                anyhow::ensure!(
                    journal::path(&effect.source.relative_path).as_deref()
                        == Some(effect.source.relative_path.as_str()),
                    "invalid namespace source path"
                );
                let cursor = cursors
                    .get(id)
                    .map(|value| {
                        value.as_ref().map_err(|reason| {
                            anyhow::anyhow!("unsupported completion cursor: {reason}")
                        })
                    })
                    .transpose()?
                    .cloned();
                let key = remote_moves::operation_key(effect, cursor.as_ref())?;
                // Preserve the exact live first contract before source metadata,
                // target snapshot fields or changed dependencies are recaptured.
                if let Some(row) = retained.get(&key) {
                    let body = journal::decode::<NamespaceJob>(row)?;
                    anyhow::ensure!(
                        same_effect(body.effect(), effect),
                        "retained namespace key has a different source contract"
                    );
                    if active.get(&key) == Some(row) {
                        accepted.insert(effect.key.clone(), row.clone());
                        report.accepted.push(AcceptedNamespaceEffect {
                            effect: body.effect().clone(),
                            key: row.key.clone(),
                            already_retained: true,
                        });
                        return Ok(None);
                    }
                }
                let fence_key = fence_lookup_key(Some(id), effect.source.revision.as_deref())
                    .ok_or_else(|| anyhow::anyhow!("unversioned namespace source"))?;
                anyhow::ensure!(
                    !local_fences.contains_key(&fence_key),
                    "source revision protected by an absolute mutation fence"
                );
                if let Some(cursor) = &cursor
                    && let Some(row) = retained.get(&cursor.accepted_work_key)
                {
                    let body = journal::decode::<NamespaceJob>(row)?;
                    if same_effect(body.effect(), effect)
                        && body.result() == cursor
                        && result_matches_baseline(body.effect(), cursor, &baseline)
                    {
                        accepted.insert(effect.key.clone(), row.clone());
                        report.accepted.push(AcceptedNamespaceEffect {
                            effect: body.effect().clone(),
                            key: row.key.clone(),
                            already_retained: true,
                        });
                        return Ok(None);
                    }
                }
                anyhow::ensure!(
                    !retained.contains_key(&key),
                    "completed namespace contract lacks its current accepted result"
                );
                let before = baseline
                    .get(&effect.source.relative_path)
                    .filter(|prior| {
                        prior.is_dir == effect.source.is_dir
                            && prior.object_id == effect.source.object_id
                            && prior.revision == effect.source.revision
                    })
                    .cloned()
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "source baseline missing or changed; reconcile observations first"
                        )
                    })?;
                let target = if let NamespaceEffectKind::MoveFile {
                    target_path,
                    target_revision,
                } = &effect.kind
                {
                    let entries = metadata
                        .get(&(id, target_path.as_str(), target_revision.as_str()))
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    anyhow::ensure!(
                        entries.len() == 1,
                        "move requires one exact object/revision metadata entry"
                    );
                    Some(entries[0])
                } else {
                    None
                };
                let source_fence = move_fences
                    .get(&fence_key)
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()?;
                let input = Preparation {
                    effect,
                    before,
                    target_before: target_path(effect)
                        .and_then(|path| baseline.get(path))
                        .cloned(),
                    target,
                    previous: cursor,
                    source_fence,
                    key: key.clone(),
                };
                let operation = match effect.kind {
                    NamespaceEffectKind::RemoveFile | NamespaceEffectKind::RemoveEmptyDirectory => {
                        Operation::Delete(Box::new(self.prepare_namespace_delete(input)?))
                    }
                    NamespaceEffectKind::MoveFile { .. } => {
                        Operation::Move(Box::new(self.prepare_file_move(input)?))
                    }
                    _ => {
                        anyhow::bail!("directory placement/cleanup execution is not supported yet")
                    }
                };
                let body = NamespaceJob {
                    operation,
                    prerequisites: BTreeMap::new(),
                };
                let row = PlannedWork::new(
                    key,
                    format!("remote-namespace:{id}"),
                    serde_json::Value::Null,
                );
                Ok(Some((body, row)))
            })();
            match prepare {
                Ok(Some(node)) => {
                    prepared.insert(effect.key.clone(), node);
                }
                Ok(None) => {}
                Err(error) => {
                    let retryable = error.chain().any(|error| {
                        matches!(
                            error.downcast_ref::<crate::placeholder_metadata::NamespacePathError>(),
                            Some(crate::placeholder_metadata::NamespacePathError::Retry(_))
                        )
                    });
                    report.deferred.push(DeferredNamespaceEffect::new(
                        effect,
                        format!("{error:#}"),
                        retryable,
                    ));
                    declined.insert(effect.key.clone());
                }
            }
        }
        let mut jobs = Vec::new();
        while !prepared.is_empty() {
            let ready = prepared
                .iter()
                .filter(|(_, (body, _))| {
                    body.effect()
                        .depends_on
                        .iter()
                        .all(|dependency| accepted.contains_key(dependency))
                })
                .map(|(key, _)| key.clone())
                .collect::<Vec<_>>();
            let blocked = prepared
                .iter()
                .filter(|(_, (body, _))| {
                    body.effect().depends_on.iter().any(|dependency| {
                        declined.contains(dependency)
                            || (!prepared.contains_key(dependency)
                                && !accepted.contains_key(dependency))
                    })
                })
                .map(|(key, _)| key.clone())
                .collect::<Vec<_>>();
            let made_progress = !blocked.is_empty();
            for key in blocked {
                let (body, _) = prepared.remove(&key).unwrap();
                report.deferred.push(DeferredNamespaceEffect::new(
                    body.effect(),
                    "current prerequisite cannot be issued; original edges retained",
                    true,
                ));
                declined.insert(key);
            }
            if ready.is_empty() {
                if prepared.is_empty() {
                    break;
                }
                if !made_progress {
                    for (key, (body, _)) in std::mem::take(&mut prepared) {
                        report.deferred.push(DeferredNamespaceEffect::new(
                            body.effect(),
                            "cyclic namespace prerequisites cannot be issued",
                            false,
                        ));
                        declined.insert(key);
                    }
                    break;
                }
                continue;
            }
            for key in ready {
                let Some((mut body, mut row)) = prepared.remove(&key) else {
                    continue;
                };
                body.prerequisites = body
                    .effect()
                    .depends_on
                    .iter()
                    .map(|dep| (dep.clone(), accepted[dep].key.clone()))
                    .collect();
                row.depends_on = body.prerequisites.values().cloned().collect();
                row.payload = serde_json::to_value(&body)?;
                match body.validate(&row) {
                    Ok(()) => {
                        report.accepted.push(AcceptedNamespaceEffect {
                            effect: body.effect().clone(),
                            key: row.key.clone(),
                            already_retained: false,
                        });
                        accepted.insert(key, row.clone());
                        jobs.push(row);
                    }
                    Err(error) => {
                        report.deferred.push(DeferredNamespaceEffect::new(
                            body.effect(),
                            format!("{error:#}"),
                            false,
                        ));
                        declined.insert(key);
                    }
                }
            }
        }
        report.inserted = self.store.enqueue_once(REMOTE_NAMESPACE_SCOPE, &jobs)?;
        self.publish_prepared_issuance(self.prepare_issuance_report_from(&report, context)?)?;
        report.replan_pending = !plan.deferred.is_empty()
            || !plan.conflicts.is_empty()
            || !self
                .store
                .related_observation_paths(PATH_INDEX_SCOPE, &[String::new()])?
                .is_empty();
        self.notify();
        Ok(report)
    }
}
