//! One immutable namespace graph. Preparation refusals are diagnostics and
//! reservations, never fabricated executable work or completion authority.
use super::*;
use crate::placeholder_metadata::namespace_plan::{
    NamespaceEffect, NamespaceEffectKind, NamespacePlan,
};
use journal::JournalPayload;
use remote_moves::{FileMove, Placement};
use remote_namespace::NamespaceDelete;

mod compiler;
mod diagnostics;
use diagnostics::PATH_INDEX_SCOPE;

#[derive(Serialize, Deserialize)]
#[serde(tag = "operation")]
pub(super) enum Operation {
    Delete(Box<NamespaceDelete>),
    Move(Box<FileMove>),
}
#[derive(Serialize, Deserialize)]
pub(super) struct NamespaceJob {
    #[serde(flatten)]
    pub operation: Operation,
    pub prerequisites: BTreeMap<String, String>,
}
impl NamespaceJob {
    pub fn effect(&self) -> &NamespaceEffect {
        match &self.operation {
            Operation::Delete(job) => &job.effect,
            Operation::Move(job) => &job.effect,
        }
    }
    pub fn result(&self) -> &Placement {
        match &self.operation {
            Operation::Delete(job) => &job.result,
            Operation::Move(job) => &job.target_placement,
        }
    }
}
impl JournalPayload for NamespaceJob {
    fn validate(&self, job: &PlannedWork) -> Result<()> {
        match &self.operation {
            Operation::Delete(body) => body.validate(job)?,
            Operation::Move(body) => body.validate(job)?,
        }
        let semantic = self.effect().depends_on.iter().collect::<BTreeSet<_>>();
        anyhow::ensure!(
            semantic.len() == self.effect().depends_on.len()
                && self.prerequisites.keys().collect::<BTreeSet<_>>() == semantic
                && self.prerequisites.values().collect::<BTreeSet<_>>()
                    == job.depends_on.iter().collect::<BTreeSet<_>>()
                && job.depends_on.iter().all(|key| key != &job.key),
            "invalid exact issued prerequisite contract"
        );
        Ok(())
    }
}
pub(super) fn validate_payload(row: &PlannedWork) -> Result<()> {
    journal::decode::<NamespaceJob>(row).map(|_| ())
}

pub(super) struct Preparation<'a> {
    pub effect: &'a NamespaceEffect,
    pub before: PriorPath,
    pub target_before: Option<PriorPath>,
    pub target: Option<&'a sync_core::NamespaceEntry>,
    pub previous: Option<Placement>,
    pub source_fence: Option<RevisionFence>,
    pub key: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct DeferredNamespaceEffect {
    pub effect: NamespaceEffect,
    pub reason: String,
    pub retryable: bool,
    pub paths: BTreeSet<String>,
    pub object_ids: BTreeSet<String>,
}
impl DeferredNamespaceEffect {
    fn new(effect: &NamespaceEffect, reason: impl Into<String>, retryable: bool) -> Self {
        let mut paths = BTreeSet::from([effect.source.relative_path.clone()]);
        if let Some(path) = target_path(effect) {
            paths.insert(path.to_owned());
        }
        Self {
            effect: effect.clone(),
            reason: reason.into(),
            retryable,
            paths,
            object_ids: effect.source.object_id.iter().cloned().collect(),
        }
    }
}
#[derive(Clone, Debug)]
pub(crate) struct AcceptedNamespaceEffect {
    pub effect: NamespaceEffect,
    pub key: String,
    pub already_retained: bool,
}
#[derive(Default, Debug)]
pub(crate) struct NamespaceIssuanceReport {
    pub accepted: Vec<AcceptedNamespaceEffect>,
    pub deferred: Vec<DeferredNamespaceEffect>,
    pub inserted: Vec<String>,
    pub authoritative_objects: BTreeSet<String>,
    replan_pending: bool,
}
impl NamespaceIssuanceReport {
    pub fn needs_replan(&self) -> bool {
        self.replan_pending
    }
}

fn target_path(effect: &NamespaceEffect) -> Option<&str> {
    match &effect.kind {
        NamespaceEffectKind::MoveFile { target_path, .. }
        | NamespaceEffectKind::PlaceDirectoryMarker { target_path, .. }
        | NamespaceEffectKind::RemoveEmptySourceDirectory { target_path, .. } => Some(target_path),
        _ => None,
    }
}

impl CfapiWork {
    pub(super) fn capture_namespace_fingerprint(
        &self,
        effect: &NamespaceEffect,
    ) -> Result<Option<String>> {
        let gate = crate::path_operations::gate(&self.root.join(&effect.source.relative_path));
        let _path = gate.lock().unwrap_or_else(|e| e.into_inner());
        crate::placeholder_metadata::NamespacePathGuard::open(&self.root, &effect.source, None)?
            .source_in_sync_fingerprint()
            .map_err(anyhow::Error::new)
    }
    /// Called under the profile refresh gate. Refusals are published before any
    /// worker notification; callers retain needs_replan until a fresh pass succeeds.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "namespace planner cutover follows shared issuance"
        )
    )]
    pub(crate) fn issue_namespace(
        &self,
        plan: &NamespacePlan,
        snapshot: &sync_core::SyncSnapshot,
    ) -> Result<NamespaceIssuanceReport> {
        let report = self.compile_namespace(plan, snapshot)?;
        for accepted in &report.accepted {
            tracing::debug!(
                key = accepted.key,
                source = accepted.effect.source.relative_path,
                retained = accepted.already_retained,
                "namespace contract issued"
            );
        }
        tracing::debug!(
            needs_replan = report.needs_replan(),
            deferred = report.deferred.len(),
            "namespace issuance complete"
        );
        Ok(report)
    }
}

pub(in crate::monitor) fn index_path(path: &str) -> String {
    crate::path_operations::canonical_key(std::path::Path::new(path)).replace('\\', "/")
}

fn same_effect(left: &NamespaceEffect, right: &NamespaceEffect) -> bool {
    left.key == right.key
        && left.kind == right.kind
        && left.source.relative_path == right.source.relative_path
        && left.source.same_binding(&right.source)
}
fn result_matches_baseline(
    effect: &NamespaceEffect,
    result: &Placement,
    baseline: &HashMap<String, PriorPath>,
) -> bool {
    if baseline.contains_key(&effect.source.relative_path) {
        return false;
    }
    !result.present
        || baseline.get(&result.path).is_some_and(|prior| {
            !prior.is_dir
                && prior.object_id.as_deref() == Some(result.object_id.as_str())
                && prior.revision.as_deref() == Some(result.revision.as_str())
        })
}

#[cfg(test)]
type SelectionHooks = std::collections::HashMap<std::path::PathBuf, Box<dyn FnOnce() + Send>>;
#[cfg(test)]
static SELECTION_HOOKS: std::sync::LazyLock<std::sync::Mutex<SelectionHooks>> =
    std::sync::LazyLock::new(Default::default);
#[cfg(test)]
fn after_selection_once(root: &std::path::Path) {
    let hook = SELECTION_HOOKS.lock().unwrap().remove(root);
    if let Some(hook) = hook {
        hook();
    }
}
#[cfg(test)]
impl CfapiWork {
    pub(in crate::monitor::work) fn after_issuance_selection_once(
        &self,
        hook: impl FnOnce() + Send + 'static,
    ) {
        assert!(
            SELECTION_HOOKS
                .lock()
                .unwrap()
                .insert(self.root.clone(), Box::new(hook))
                .is_none()
        );
    }
}
