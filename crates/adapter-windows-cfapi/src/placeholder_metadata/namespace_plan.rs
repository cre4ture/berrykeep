//! Pure candidate planning. A plan never authorizes a filesystem effect without
//! exclusive-handle containment, binding and fresh content-policy checks.
use super::RemoteObjectResolution;
use super::source_proof::checked_relative_path;
use super::source_proof::{PhysicalSourceProof, SourceInventory};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use sync_agent_core::sync_work::ContentAvailability;
use uuid::Uuid;

pub struct NamespaceRequest {
    pub object_id: String,
    pub source_revision: String,
    pub resolution: RemoteObjectResolution,
}

#[derive(Default)]
pub struct NamespaceProtection {
    pub object_ids: BTreeSet<String>,
    pub paths: BTreeSet<String>,
    pub revisions: BTreeSet<(String, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NamespaceEffectKind {
    RemoveFile,
    RemoveEmptyDirectory,
    MoveFile {
        target_path: String,
        target_revision: String,
    },
    PlaceDirectoryMarker {
        target_path: String,
        target_revision: String,
    },
    RemoveEmptySourceDirectory {
        target_path: String,
        target_revision: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentRequirement {
    /// No bytes were resident when planned. Fresh residency must still be inspected;
    /// clean hydration may strengthen this to complete-byte verification.
    ColdMetadataOnly,
    /// Availability is not a content match: verify bytes against the bound source revision.
    VerifyCompleteBytes,
    /// Receipts for the prerequisite child effects do not replace a fresh empty check.
    DirectoryEmptyAfterDependencies,
}

/// Candidate intent, not effect authorization. Source-byte verification does not
/// prove that cached source-revision bytes belong to the target revision. The
/// executor must fetch exact target metadata and apply a safe cache policy too.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceEffect {
    pub key: String,
    pub source: PhysicalSourceProof,
    pub kind: NamespaceEffectKind,
    pub content_requirement: ContentRequirement,
    pub depends_on: Vec<String>,
}

#[derive(Default, Debug)]
pub struct NamespacePlan {
    pub effects: Vec<NamespaceEffect>,
    /// Positive remote observations covered by this complete inventory pass.
    /// Absence from a partial/unavailable request set grants no retirement authority.
    pub observed_object_ids: BTreeSet<String>,
    pub deferred: BTreeMap<String, String>,
    pub conflicts: BTreeMap<String, String>,
}

pub fn plan_namespace(
    inventory: &SourceInventory,
    requests: &[NamespaceRequest],
    provider: Uuid,
    protection: &NamespaceProtection,
) -> NamespacePlan {
    let mut plan = NamespacePlan::default();
    let mut by_id: BTreeMap<&str, Vec<&NamespaceRequest>> = BTreeMap::new();
    for request in requests {
        by_id.entry(&request.object_id).or_default().push(request);
    }
    // Validate lookup authority even when no source remains in this inventory.
    // Only a unique, positive identity lookup may retire an older refusal.
    for (id, candidates) in &by_id {
        let valid = match candidates.as_slice() {
            [request] if !id.trim().is_empty() && !request.source_revision.trim().is_empty() => {
                match &request.resolution {
                    RemoteObjectResolution::Present(head) => {
                        head.object_id == *id
                            && head
                                .revision
                                .as_deref()
                                .is_some_and(|revision| !revision.trim().is_empty())
                            && checked_relative_path(head.path.trim_end_matches('/')).is_ok()
                    }
                    RemoteObjectResolution::Tombstone(head) => {
                        head.predecessor_revision.as_deref()
                            == Some(request.source_revision.as_str())
                    }
                    _ => {
                        plan.deferred.insert(
                            (*id).into(),
                            "authoritative identity lookup required".into(),
                        );
                        false
                    }
                }
            }
            _ => false,
        };
        if valid {
            if protection.object_ids.contains(*id) {
                plan.deferred
                    .insert((*id).into(), "local mutation protects object".into());
            } else {
                plan.observed_object_ids.insert((*id).into());
            }
        } else if !plan.deferred.contains_key(*id) {
            plan.conflicts.insert(
                (*id).into(),
                "ambiguous, protected or invalid remote lookup authority".into(),
            );
        }
    }
    let index = PathIndex::new(inventory, requests, protection);
    let mut sources = inventory.sources().iter().collect::<Vec<_>>();
    sources.sort_by_key(|source| {
        (
            std::cmp::Reverse(source.relative_path.matches('/').count()),
            &source.relative_path,
        )
    });
    let mut finished: BTreeMap<String, (String, Option<String>)> = BTreeMap::new();
    for source in sources {
        let Some(id) = source.object_id.as_deref() else {
            continue;
        };
        let Some(candidates) = by_id.get(id) else {
            continue;
        };
        if plan.conflicts.contains_key(id) {
            continue;
        }
        if protection.object_ids.contains(id) {
            plan.deferred
                .insert(id.into(), "local mutation protects object".into());
            continue;
        }
        let [request] = candidates.as_slice() else {
            plan.conflicts
                .insert(id.into(), "ambiguous remote requests".into());
            continue;
        };
        if inventory.unique_source(id).is_err() {
            plan.conflicts
                .insert(id.into(), "ambiguous local object identity".into());
            continue;
        }
        match candidate(
            source,
            request,
            provider,
            protection,
            &index,
            &finished,
            &plan.deferred,
        ) {
            Ok(Some((kind, requirement, dependencies))) => {
                let mut effect = effect(source, kind, requirement, dependencies);
                let destination = target(&effect.kind).map(|(path, _)| path.to_owned());
                if let NamespaceEffectKind::PlaceDirectoryMarker {
                    target_path,
                    target_revision,
                } = &effect.kind
                {
                    let cleanup =
                        effect_for_cleanup(source, target_path, target_revision, &effect.key);
                    finished.insert(
                        path_key(&source.relative_path),
                        (cleanup.key.clone(), destination),
                    );
                    plan.effects.push(effect);
                    plan.effects.push(cleanup);
                } else {
                    effect.depends_on.sort();
                    finished.insert(
                        path_key(&source.relative_path),
                        (effect.key.clone(), destination),
                    );
                    plan.effects.push(effect);
                }
            }
            Ok(None) => {}
            Err(Decision::Deferred(reason)) => {
                plan.deferred.insert(id.into(), reason);
            }
            Err(Decision::Conflict(reason)) => {
                plan.conflicts.insert(id.into(), reason);
            }
        }
    }
    plan
}

enum Decision {
    Deferred(String),
    Conflict(String),
}
type Candidate = (NamespaceEffectKind, ContentRequirement, Vec<String>);

fn candidate(
    source: &PhysicalSourceProof,
    request: &NamespaceRequest,
    provider: Uuid,
    protection: &NamespaceProtection,
    index: &PathIndex<'_>,
    finished: &BTreeMap<String, (String, Option<String>)>,
    deferred_children: &BTreeMap<String, String>,
) -> Result<Option<Candidate>, Decision> {
    let conflict = |reason: &str| Decision::Conflict(reason.into());
    let deferred = |reason: &str| Decision::Deferred(reason.into());
    let id = &request.object_id;
    let identity_path = if source.is_dir {
        source
            .identity_path
            .strip_suffix('/')
            .unwrap_or(&source.identity_path)
    } else {
        &source.identity_path
    };
    if id.trim().is_empty()
        || source.provider_instance_id != Some(provider)
        || index.source_ambiguous(source)
        || checked_relative_path(&source.relative_path).is_err()
        || identity_path != source.relative_path
        || request.source_revision.trim().is_empty()
        || source.revision.as_deref() != Some(&request.source_revision)
    {
        return Err(conflict(
            "source provider/path/revision changed or is unbound",
        ));
    }
    let (kind, head_revision) = match &request.resolution {
        RemoteObjectResolution::NotFound | RemoteObjectResolution::Unavailable(_) => {
            return Err(deferred(
                "authoritative identity lookup required; absence is not a tombstone",
            ));
        }
        RemoteObjectResolution::Tombstone(tombstone) => {
            let revision = tombstone
                .predecessor_revision
                .as_deref()
                .filter(|revision| *revision == request.source_revision)
                .ok_or_else(|| conflict("tombstone predecessor differs from source revision"))?;
            (
                if source.is_dir {
                    NamespaceEffectKind::RemoveEmptyDirectory
                } else {
                    NamespaceEffectKind::RemoveFile
                },
                revision,
            )
        }
        RemoteObjectResolution::Present(head) => {
            if &head.object_id != id {
                return Err(conflict("resolved object identity differs"));
            }
            let path = if source.is_dir {
                head.path.strip_suffix('/').unwrap_or(&head.path)
            } else {
                &head.path
            };
            let path =
                checked_relative_path(path).map_err(|_| conflict("invalid remote target path"))?;
            let revision = head
                .revision
                .as_deref()
                .filter(|revision| !revision.trim().is_empty())
                .ok_or_else(|| conflict("remote target has no concrete revision"))?;
            if path == source.relative_path {
                return Ok(None);
            }
            let kind = if source.is_dir {
                NamespaceEffectKind::PlaceDirectoryMarker {
                    target_path: path,
                    target_revision: revision.into(),
                }
            } else {
                NamespaceEffectKind::MoveFile {
                    target_path: path,
                    target_revision: revision.into(),
                }
            };
            (kind, revision)
        }
    };
    let destination = target(&kind).map(|(path, _)| path);
    if protection
        .revisions
        .contains(&(id.clone(), head_revision.into()))
        || index.protects(&source.relative_path)
        || destination.is_some_and(|path| index.protects(path))
    {
        return Err(deferred(
            "local intent or causal revision fence protects namespace",
        ));
    }
    if let Some(destination) = destination {
        if source.is_dir && path_key(destination) == path_key(&source.relative_path) {
            return Err(conflict(
                "case-only directory rename requires scoped descendant identity repair",
            ));
        }
        if source.is_dir && descendant(destination, &source.relative_path) {
            return Err(conflict("directory target lies inside source"));
        }
        if index.target_occupied(destination, source) {
            return Err(conflict(
                "remote target collides with an existing local path",
            ));
        }
    }
    if source.modified_data_size != 0 {
        return Err(conflict("source has locally modified data"));
    }
    let mut dependencies = Vec::new();
    if source.is_dir {
        if let Some(children) = index.children.get(&path_key(&source.relative_path)) {
            for child in children {
                let (key, new_path) = match finished.get(child) {
                    Some(finished) => finished,
                    None if index.child_deferred(child, deferred_children) => {
                        return Err(deferred(
                            "source child awaits local intent or causal protection",
                        ));
                    }
                    None => {
                        return Err(conflict(
                            "source directory contains an unhandled local child",
                        ));
                    }
                };
                if new_path
                    .as_deref()
                    .is_some_and(|path| descendant(path, &source.relative_path))
                {
                    return Err(conflict("child remains below source directory"));
                }
                dependencies.push(key.clone());
            }
        }
        if !source.in_sync && dependencies.is_empty() {
            return Err(conflict(
                "directory has no clean or provider-child origin proof",
            ));
        }
        dependencies.sort();
        Ok(Some((
            kind,
            ContentRequirement::DirectoryEmptyAfterDependencies,
            dependencies,
        )))
    } else {
        if !source.in_sync {
            return Err(conflict("file is not in sync"));
        }
        let requirement = match source.availability {
            ContentAvailability::MetadataOnly if source.on_disk_data_size == 0 => {
                ContentRequirement::ColdMetadataOnly
            }
            ContentAvailability::Complete if source.on_disk_data_size >= source.logical_size => {
                ContentRequirement::VerifyCompleteBytes
            }
            _ => {
                return Err(conflict(
                    "partial or inconsistent resident bytes require explicit preservation",
                ));
            }
        };
        Ok(Some((kind, requirement, dependencies)))
    }
}

fn effect(
    source: &PhysicalSourceProof,
    kind: NamespaceEffectKind,
    content_requirement: ContentRequirement,
    depends_on: Vec<String>,
) -> NamespaceEffect {
    // Availability/counters and optional enrichment cannot change causal operation identity.
    let identity = serde_json::to_vec(&(
        &source.relative_path,
        source.physical_identity,
        &source.object_id,
        &source.revision,
        source.provider_instance_id,
        &source.identity_path,
        source.is_dir,
        &kind,
    ))
    .expect("primitive namespace operation identity is serializable");
    NamespaceEffect {
        key: blake3::hash(&identity).to_hex().to_string(),
        source: source.clone(),
        kind,
        content_requirement,
        depends_on,
    }
}

fn effect_for_cleanup(
    source: &PhysicalSourceProof,
    path: &str,
    revision: &str,
    placement: &str,
) -> NamespaceEffect {
    effect(
        source,
        NamespaceEffectKind::RemoveEmptySourceDirectory {
            target_path: path.into(),
            target_revision: revision.into(),
        },
        ContentRequirement::DirectoryEmptyAfterDependencies,
        vec![placement.into()],
    )
}

fn target(kind: &NamespaceEffectKind) -> Option<(&str, &str)> {
    match kind {
        NamespaceEffectKind::MoveFile {
            target_path,
            target_revision,
        }
        | NamespaceEffectKind::PlaceDirectoryMarker {
            target_path,
            target_revision,
        }
        | NamespaceEffectKind::RemoveEmptySourceDirectory {
            target_path,
            target_revision,
        } => Some((target_path, target_revision)),
        _ => None,
    }
}

fn path_key(path: &str) -> String {
    path.replace('\\', "/").trim_end_matches('/').to_lowercase()
}
fn descendant(path: &str, parent: &str) -> bool {
    path_key(path)
        .strip_prefix(&path_key(parent))
        .is_some_and(|suffix| suffix.starts_with('/'))
}
struct PathIndex<'a> {
    sources: BTreeMap<String, Vec<&'a PhysicalSourceProof>>,
    ordinary: BTreeSet<String>,
    children: BTreeMap<String, BTreeSet<String>>,
    claims: BTreeMap<String, BTreeSet<String>>,
    protected_paths: BTreeSet<String>,
}
impl<'a> PathIndex<'a> {
    fn source_ambiguous(&self, source: &PhysicalSourceProof) -> bool {
        let key = path_key(&source.relative_path);
        self.ordinary.contains(&key)
            || self
                .sources
                .get(&key)
                .is_some_and(|sources| sources.len() != 1)
    }

    fn child_deferred(&self, child: &str, deferred: &BTreeMap<String, String>) -> bool {
        self.sources.get(child).is_some_and(|sources| {
            sources.iter().any(|source| {
                source
                    .object_id
                    .as_ref()
                    .is_some_and(|id| deferred.contains_key(id))
            })
        })
    }

    fn new(
        inventory: &'a SourceInventory,
        requests: &[NamespaceRequest],
        protection: &NamespaceProtection,
    ) -> Self {
        let mut index = Self {
            sources: BTreeMap::new(),
            ordinary: inventory
                .ordinary_paths
                .iter()
                .map(|path| path_key(path))
                .collect(),
            children: BTreeMap::new(),
            claims: BTreeMap::new(),
            protected_paths: protection.paths.iter().map(|path| path_key(path)).collect(),
        };
        for request in requests {
            if let RemoteObjectResolution::Present(head) = &request.resolution {
                index
                    .claims
                    .entry(path_key(&head.path))
                    .or_default()
                    .insert(request.object_id.clone());
            }
        }
        for source in inventory.sources() {
            index
                .sources
                .entry(path_key(&source.relative_path))
                .or_default()
                .push(source);
        }
        for path in index.sources.keys().chain(index.ordinary.iter()) {
            let mut child = path.as_str();
            while let Some((parent, _)) = child.rsplit_once('/') {
                index
                    .children
                    .entry(parent.into())
                    .or_default()
                    .insert(child.into());
                child = parent;
            }
        }
        index
    }
    fn target_occupied(&self, path: &str, source: &PhysicalSourceProof) -> bool {
        let key = path_key(path);
        self.ordinary.contains(&key)
            || self
                .claims
                .get(&key)
                .is_some_and(|ids| ids.iter().any(|id| Some(id) != source.object_id.as_ref()))
            || self.sources.get(&key).is_some_and(|sources| {
                sources.iter().any(|other| {
                    other.relative_path != source.relative_path
                        || other.physical_identity != source.physical_identity
                })
            })
    }

    fn protects(&self, path: &str) -> bool {
        if self.protected_paths.contains("") {
            return true;
        }
        let key = path_key(path);
        let mut ancestor = key.as_str();
        loop {
            if self.protected_paths.contains(ancestor) {
                return true;
            }
            let Some((parent, _)) = ancestor.rsplit_once('/') else {
                break;
            };
            ancestor = parent;
        }
        let prefix = format!("{key}/");
        self.protected_paths
            .range(prefix.clone()..)
            .next()
            .is_some_and(|path| path.starts_with(&prefix))
    }
}

#[cfg(test)]
mod tests;
