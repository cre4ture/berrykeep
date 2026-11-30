use super::*;

/// Permanent refusals survive a partial application failure. Callers may retry
/// independent actions without turning an ambiguous batch into separate creates.
#[derive(Default)]
pub(crate) struct ActionPlanReport {
    pub(crate) refusals: BTreeMap<String, String>,
    pub(crate) retry_paths: BTreeMap<String, String>,
    pub(crate) retry_error: Option<anyhow::Error>,
}

impl ActionPlanReport {
    pub(super) fn into_result(self) -> Result<()> {
        match self.retry_error {
            Some(error) => Err(error),
            None if !self.retry_paths.is_empty() => {
                anyhow::bail!("metadata application failed: {:?}", self.retry_paths)
            }
            None => Ok(()),
        }
    }
}

pub(super) fn action_path(action: &CfapiAction) -> &str {
    match action {
        CfapiAction::EnsureDirectory { path, .. }
        | CfapiAction::EnsurePlaceholder { path, .. }
        | CfapiAction::HydrateOnDemand { path, .. }
        | CfapiAction::MarkConflict { path, .. }
        | CfapiAction::QueueUploadOnClose { path, .. } => path,
    }
}

fn stable(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

pub(super) fn inspect_action_plan(
    root: &Path,
    plan: &CfapiActionPlan,
    observed: &BTreeMap<String, BTreeSet<String>>,
) -> ActionPlanReport {
    let mut planned = BTreeMap::<&str, BTreeSet<String>>::new();
    for action in &plan.actions {
        let id = match action {
            CfapiAction::EnsureDirectory { object_id, .. }
            | CfapiAction::EnsurePlaceholder { object_id, .. }
            | CfapiAction::HydrateOnDemand { object_id, .. } => stable(object_id.as_deref()),
            _ => None,
        };
        if let Some(id) = id {
            planned
                .entry(id)
                .or_default()
                .insert(normalize_path(action_path(action)));
        }
    }
    let mut report = ActionPlanReport::default();
    for action in &plan.actions {
        let path = normalize_path(action_path(action));
        let (id, revision, identity_required) = match action {
            CfapiAction::EnsureDirectory {
                object_id,
                remote_version,
                ..
            } => (
                stable(object_id.as_deref()),
                stable(remote_version.as_deref()),
                object_id.is_some() || remote_version.is_some(),
            ),
            CfapiAction::EnsurePlaceholder {
                object_id,
                remote_version,
                ..
            }
            | CfapiAction::HydrateOnDemand {
                object_id,
                remote_version,
                ..
            } => (
                stable(object_id.as_deref()),
                stable(Some(remote_version)),
                true,
            ),
            CfapiAction::MarkConflict { .. } => {
                if path_is_cold_in_sync_placeholder(&root.join(path.replace('/', "\\"))) {
                    report.refusals.insert(
                        path,
                        "conflict metadata cannot replace a cold in-sync placeholder".into(),
                    );
                }
                continue;
            }
            CfapiAction::QueueUploadOnClose { .. } => continue,
        };
        let reason = if identity_required && (id.is_none() || revision.is_none()) {
            Some("remote action requires a complete object identity and revision".into())
        } else if let Some(id) = id {
            if planned.get(id).is_some_and(|paths| paths.len() != 1) {
                Some(format!("object {id} has multiple planned paths"))
            } else {
                match observed_collision(root, &path, id, observed.get(id)) {
                    Ok(true) => Some(format!(
                        "object {id} already has a different or ambiguous local path"
                    )),
                    Ok(false) => None,
                    Err(error) => {
                        report
                            .retry_paths
                            .insert(path.clone(), format!("{error:#}"));
                        None
                    }
                }
            }
        } else {
            None
        };
        if let Some(reason) = reason {
            report.refusals.insert(path, reason);
        }
    }
    report
}

// Reconciliation supplies a pre-effect inventory. Inspect its current binding
// before asserting a collision: user replacements are not the old object.
fn observed_collision(
    root: &Path,
    target: &str,
    id: &str,
    observed: Option<&BTreeSet<String>>,
) -> Result<bool> {
    use crate::placeholder_metadata::source_proof::PhysicalSourceProof;
    let Some(paths) = observed else {
        return Ok(false);
    };
    if paths.len() == 1 && paths.contains(target) {
        return Ok(false);
    }
    let target = PhysicalSourceProof::capture(root, target)?;
    for path in paths {
        if let Some(current) = PhysicalSourceProof::capture(root, path)?
            && current.object_id.as_deref() == Some(id)
            && target
                .as_ref()
                .is_none_or(|target| target.physical_identity != current.physical_identity)
        {
            return Ok(true);
        }
    }
    Ok(false)
}
