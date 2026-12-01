//! Build and persist desired remote work with explicit reconciliation authority.
use super::*;

fn snapshot_proves_directory(
    entries: &BTreeMap<String, sync_core::NamespaceEntry>,
    path: &str,
) -> bool {
    entries.get(path).map_or_else(
        || {
            let prefix = format!("{path}/");
            entries
                .range(prefix.clone()..)
                .next()
                .is_some_and(|(candidate, _)| candidate.starts_with(&prefix))
        },
        |entry| entry.kind == EntryKind::Directory,
    )
}

pub(in crate::folder_agent_runtime) fn folder_materialization_plan(
    snapshot: &SyncSnapshot,
    scope: &PathScope,
    changed: Option<&[String]>,
    previous_index: &RemoteTreeIndex,
    pending: &[PlannedWork],
) -> Result<Vec<PlannedWork>> {
    let entries = snapshot
        .remote
        .iter()
        .filter_map(|entry| {
            scope
                .remote_to_local(&entry.path)
                .filter(|path| !path.is_empty())
                .map(|path| (path, entry.clone()))
        })
        .collect::<BTreeMap<_, _>>();
    let mut selected = BTreeMap::new();
    let mut implicit_prerequisites = BTreeMap::new();
    let changed_local = changed.map(|paths| {
        paths
            .iter()
            .filter_map(|path| scope.remote_to_local(path).filter(|path| !path.is_empty()))
            .collect::<BTreeSet<_>>()
    });
    for prior in pending {
        let work = payload::decode(prior)?;
        // Removing a marker does not remove a logical directory while a
        // descendant still exists. Keep the original positive prerequisite,
        // including its frozen preconditions and dependency contract. An
        // explicit file overrides descendant evidence in inconsistent input.
        let implicit_directory = work
            .entry
            .as_ref()
            .is_some_and(|entry| entry.kind == EntryKind::Directory)
            && !entries.contains_key(&work.path)
            && snapshot_proves_directory(&entries, &work.path);
        if implicit_directory {
            implicit_prerequisites.insert(work.path.clone(), prior.clone());
        }
        if let Some(paths) = changed_local.as_ref()
            && !paths.contains(&work.path)
        {
            let prefix = format!("{}/", work.path);
            let changed_descendant = paths
                .range(prefix.clone()..)
                .next()
                .is_some_and(|path| path.starts_with(&prefix));
            // Fresh positive evidence supersedes an older ancestor absence.
            // Selecting this resource can only produce a directory job, never
            // infer deletion authority from an unrelated child notification.
            if work.entry.is_some()
                || !changed_descendant
                || !snapshot_proves_directory(&entries, &work.path)
            {
                continue;
            }
        }
        if entries.contains_key(&work.path) || work.entry.is_none() || implicit_directory {
            selected.insert(work.path, work.startup);
        }
    }
    match changed_local.as_ref() {
        None => selected.extend(entries.keys().cloned().map(|path| (path, true))),
        Some(paths) => {
            for path in paths {
                selected.insert(path.clone(), false);
            }
        }
    }
    // Only explicit remote diffs authorize deletion. The mutable upload-known
    // index is not proof of absence in an authoritative remote namespace.
    let mut work_by_path = BTreeMap::new();
    for (path, startup) in selected {
        if let Some(prior) = implicit_prerequisites.get(&path) {
            work_by_path.insert(path, prior.clone());
            continue;
        }
        let entry = entries.get(&path).cloned().or_else(|| {
            snapshot_proves_directory(&entries, &path).then(|| {
                sync_core::NamespaceEntry::directory(
                    scope.local_to_remote(&path).unwrap_or_else(|| path.clone()),
                )
            })
        });
        let prefix = match entry.as_ref().map(|entry| entry.kind) {
            Some(EntryKind::Directory) => "0",
            Some(EntryKind::File) => "1",
            None => "2",
        };
        let payload = FolderWork {
            path: path.clone(),
            entry,
            startup,
            availability: ContentAvailability::Complete,
            initial_local: None,
            precondition_recorded: false,
            preserve: false,
            remote_known: remote_index_contains_path_or_descendants(previous_index, &path),
            initial_fingerprint: None,
            subtree: BTreeMap::new(),
            baseline_conflict: false,
            existing_parent_directories: Vec::new(),
            resolution: None,
            delete_conflict_copies: false,
        };
        work_by_path.insert(
            path.clone(),
            PlannedWork::new(
                format!("{prefix}:{path}"),
                path,
                serde_json::to_value(payload)?,
            ),
        );
    }
    let mut keys = work_by_path
        .iter()
        .filter(|(_, work)| work.key.starts_with("0:"))
        .map(|(path, work)| (path.clone(), work.key.clone()))
        .collect::<BTreeMap<_, _>>();
    if changed.is_some() {
        // Existing directory prerequisites can remain outside write authority.
        // An explicit file wins over descendants in an inconsistent snapshot.
        for prior in pending {
            let work = payload::decode(prior)?;
            if work
                .entry
                .as_ref()
                .is_none_or(|entry| entry.kind != EntryKind::Directory)
            {
                continue;
            }
            if snapshot_proves_directory(&entries, &work.path) {
                keys.entry(work.path).or_insert_with(|| prior.key.clone());
            }
        }
    }
    for (path, work) in &mut work_by_path {
        if !work.key.starts_with("2:") && !implicit_prerequisites.contains_key(path) {
            work.depends_on = parent_directories(path)
                .into_iter()
                .filter_map(|parent| keys.get(&parent).cloned())
                .collect();
        }
    }
    Ok(work_by_path.into_values().collect())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn schedule_remote_snapshot<B: FolderAgentLocalBackend>(
    journal: &WorkStore,
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    snapshot: &SyncSnapshot,
    changed_paths: Option<&[String]>,
    preserve_local_files: Option<&BTreeSet<String>>,
    state_store: Option<&StartupStateStore>,
    scope: &PathScope,
    remote_index: &RemoteTreeIndex,
) -> Result<()> {
    let changed_resources = changed_paths.map(|paths| {
        paths
            .iter()
            .filter_map(|path| scope.remote_to_local(path).filter(|path| !path.is_empty()))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
    });
    let read_resources = changed_resources.as_ref().map(|paths| {
        paths
            .iter()
            .flat_map(|path| std::iter::once(path.clone()).chain(parent_directories(path)))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
    });
    let (active, mut all) = match read_resources.as_ref() {
        Some(resources) => (
            journal.active_work_for_resources(SCOPE, resources)?,
            journal.work_for_resources(SCOPE, resources)?,
        ),
        None => (journal.work(SCOPE)?, journal.all_work(SCOPE)?),
    };
    if let Some(resources) = changed_resources.as_ref() {
        let entries = snapshot
            .remote
            .iter()
            .filter_map(|entry| {
                scope
                    .remote_to_local(&entry.path)
                    .map(|path| (path, entry.clone()))
            })
            .collect::<BTreeMap<_, _>>();
        let mut destructive = Vec::new();
        for path in resources {
            // Ensuring an existing directory cannot recursively replace its children.
            // All potentially destructive work also refreshes this selection at execution.
            let directory_marker = payload::path_valid(path)
                && snapshot_proves_directory(&entries, path)
                && backend
                    .local_entry_state(options, path)?
                    .is_some_and(|entry| entry.kind == LocalEntryKind::Directory);
            if !directory_marker {
                destructive.push(path.clone());
            }
        }
        all.extend(journal.work_for_path_context(
            SCOPE,
            read_resources.as_ref().expect("partial resources"),
            &destructive,
            cfg!(windows),
        )?);
        all = all
            .into_iter()
            .map(|job| (job.key.clone(), job))
            .collect::<BTreeMap<_, _>>()
            .into_values()
            .collect();
    }
    let unknown = payload::classify(journal, &all)?;
    let unknown_keys = unknown
        .iter()
        .map(|job| job.key.as_str())
        .collect::<BTreeSet<_>>();
    let reservations = payload::reservation_paths(journal)?;
    let retained = all
        .iter()
        .filter(|job| {
            payload::blocked(&job.resource, &reservations)
                && changed_resources
                    .as_ref()
                    .is_none_or(|resources| resources.contains(&job.resource))
        })
        .cloned()
        .collect::<Vec<_>>();
    let mut pending = all
        .iter()
        .filter(|job| {
            !unknown_keys.contains(job.key.as_str())
                && job
                    .payload
                    .get("entry")
                    .is_some_and(|entry| !entry.is_null())
        })
        .cloned()
        .collect::<Vec<_>>();
    pending.extend(active.into_iter().filter(|job| {
        !unknown_keys.contains(job.key.as_str())
            && job.payload.get("entry").is_none_or(|entry| entry.is_null())
    }));
    let mut work =
        folder_materialization_plan(snapshot, scope, changed_paths, remote_index, &pending)?;
    work.retain(|job| !payload::blocked(&job.resource, &reservations));
    work.extend(retained);
    let previous = all
        .into_iter()
        .map(|item| (item.key.clone(), item))
        .collect::<BTreeMap<_, _>>();
    let baseline_selection = state_store
        .map(|state| match read_resources.as_ref() {
            Some(resources) => {
                let destructive = work
                    .iter()
                    .filter(|job| !job.key.starts_with("0:"))
                    .map(|job| job.resource.clone())
                    .collect::<Vec<_>>();
                state.load_local_baseline_selection(resources, &destructive)
            }
            None => Ok((
                state.load_local_baseline()?,
                state.load_local_baseline_hashes()?,
            )),
        })
        .transpose()?;
    let (baseline, baseline_hashes) = baseline_selection.map_or_else(
        || (None, BTreeMap::new()),
        |(entries, hashes)| (Some(entries), hashes),
    );
    let mut captured_tree = None;
    let mut fingerprints: BTreeMap<String, String> = BTreeMap::new();
    for item in &mut work {
        if payload::blocked(&item.resource, &reservations) {
            continue;
        }
        let mut payload = payload::decode(item)?;
        if let Some(previous) = previous.get(&item.key) {
            let previous_work: FolderWork = serde_json::from_value(previous.payload.clone())?;
            if same_remote_materialization(previous_work.entry.as_ref(), payload.entry.as_ref()) {
                item.payload = previous.payload.clone();
                // The persisted contract already supplies this revision's
                // prerequisites. New markers cannot rearm old work or authorize
                // an existing conflict. New child revisions get current parents.
                item.depends_on = previous.depends_on.clone();
                continue;
            }
        }
        if !payload.precondition_recorded {
            if payload.entry.is_none()
                && let Some(baseline) = baseline.as_ref()
            {
                // A delayed echo of our own delete can arrive after the user
                // creates a new local path. Absence alone grants no permission
                // to delete it or block its upload. Retain actual prior remote
                // or synced-baseline evidence for genuine deletion retries.
                payload.remote_known |= baseline.contains_key(&payload.path);
                payload.preserve |= !payload.remote_known;
            }
            payload.initial_local = backend.local_entry_state(options, &payload.path)?;
            if payload
                .initial_local
                .as_ref()
                .is_some_and(|entry| entry.kind == LocalEntryKind::File)
            {
                payload.initial_fingerprint =
                    Some(backend.file_content_fingerprint(options, &payload.path)?);
            }
            // An unchanged remote echo never authorizes filesystem work. Persist
            // that decision even when the local path still matches here: the user
            // may edit, remove or replace it before the job is executed.
            if payload.resolution.is_none()
                && let Some(baseline) = baseline.as_ref()
                && let Some(synced) = baseline.get(&payload.path)
                && let Some(remote) = payload.entry.as_ref()
            {
                let same_remote_file = synced.kind == LocalEntryKind::File
                    && remote.kind == EntryKind::File
                    && remote
                        .content_fingerprint
                        .as_ref()
                        .or(remote.content_hash.as_ref())
                        .is_some_and(|hash| baseline_hashes.get(&payload.path) == Some(hash));
                let same_remote_directory =
                    synced.kind == LocalEntryKind::Directory && remote.kind == EntryKind::Directory;
                payload.preserve |= same_remote_file || same_remote_directory;
            }
            if payload
                .initial_local
                .as_ref()
                .is_some_and(|entry| entry.kind == LocalEntryKind::Directory)
                && payload
                    .entry
                    .as_ref()
                    .is_none_or(|entry| entry.kind != EntryKind::Directory)
                && !payload.preserve
            {
                let prefix = format!("{}/", payload.path);
                if captured_tree.is_none() {
                    captured_tree = Some(scan_local_tree_without_status(backend, options)?);
                }
                for (path, state) in captured_tree
                    .as_ref()
                    .expect("captured tree")
                    .range(prefix.clone()..)
                    .take_while(|(path, _)| path.starts_with(&prefix))
                    .map(|(path, state)| (path.clone(), state.clone()))
                {
                    let fingerprint = if state.kind == LocalEntryKind::File {
                        Some(if let Some(hash) = fingerprints.get(&path) {
                            hash.clone()
                        } else {
                            let hash = backend.file_content_fingerprint(options, &path)?;
                            fingerprints.insert(path.clone(), hash.clone());
                            hash
                        })
                    } else {
                        None
                    };
                    payload.subtree.insert(path, (state, fingerprint));
                }
            }
            payload.precondition_recorded = true;
            if let Some(baseline) = baseline.as_ref()
                && let Some(current) = payload.initial_local.as_ref()
                && !payload.preserve
            {
                let same_kind_directory = current.kind == LocalEntryKind::Directory
                    && payload
                        .entry
                        .as_ref()
                        .is_some_and(|entry| entry.kind == EntryKind::Directory);
                let metadata_changed =
                    !same_kind_directory && baseline.get(&payload.path) != Some(current);
                let content_changed = payload
                    .initial_fingerprint
                    .as_ref()
                    .is_some_and(|hash| baseline_hashes.get(&payload.path) != Some(hash));
                let subtree_changed = payload.subtree.iter().any(|(path, (state, hash))| {
                    (if state.kind == LocalEntryKind::Directory {
                        baseline
                            .get(path)
                            .is_none_or(|entry| entry.kind != LocalEntryKind::Directory)
                    } else {
                        baseline.get(path) != Some(state)
                    }) || hash
                        .as_ref()
                        .is_some_and(|hash| baseline_hashes.get(path) != Some(hash))
                });
                payload.baseline_conflict = metadata_changed || content_changed || subtree_changed;
            }
        }
        if payload.entry.is_some()
            && !payload.preserve
            && let Some(baseline) = baseline.as_ref()
        {
            for parent in parent_directories(&payload.path) {
                if baseline
                    .get(&parent)
                    .is_some_and(|entry| entry.kind == LocalEntryKind::Directory)
                {
                    payload.existing_parent_directories.push(parent.clone());
                    if backend
                        .local_entry_state(options, &parent)?
                        .is_none_or(|entry| entry.kind != LocalEntryKind::Directory)
                    {
                        payload.baseline_conflict = true;
                    }
                }
            }
        }
        payload.preserve |= preserve_local_files.is_some_and(|paths| paths.contains(&payload.path));
        item.payload = serde_json::to_value(payload)?;
    }
    match changed_resources.as_ref() {
        Some(resources) => {
            let mut authority = resources.clone();
            // Additional resources are positive ancestor supersessions proved
            // by the planner, so stale absences cancel atomically with children.
            authority.extend(work.iter().map(|job| job.resource.clone()));
            authority.sort();
            authority.dedup();
            journal.reconcile_resources(SCOPE, &authority, &work)?;
        }
        None => journal.reconcile(SCOPE, &work)?,
    }
    if let Some(state) = state_store {
        let conflicts = match read_resources.as_ref() {
            Some(resources) => journal.conflict_details_for_resources(SCOPE, resources)?,
            None => journal.conflict_details(SCOPE)?,
        };
        for job in conflicts {
            resolution::publish_conflict(state, &job)?;
        }
        payload::publish(journal, state)?;
    }
    Ok(())
}

/// Namespace revisions identify immutable content. Enriching cached metadata
/// cannot grant permission to replay an old completed filesystem operation.
fn same_remote_materialization(
    previous: Option<&sync_core::NamespaceEntry>,
    current: Option<&sync_core::NamespaceEntry>,
) -> bool {
    let (Some(previous), Some(current)) = (previous, current) else {
        return previous.is_none() && current.is_none();
    };
    if previous.path != current.path
        || previous.kind != current.kind
        || previous.object_id != current.object_id
        || previous.version != current.version
    {
        return false;
    }
    if previous.object_id.as_ref().is_some_and(|id| !id.is_empty())
        && previous
            .version
            .as_ref()
            .is_some_and(|revision| !revision.is_empty())
    {
        return true;
    }
    fn fingerprint(entry: &sync_core::NamespaceEntry) -> Option<&str> {
        entry
            .content_fingerprint
            .as_deref()
            .filter(|hash| !hash.is_empty())
            .or_else(|| {
                entry
                    .content_hash
                    .as_deref()
                    .filter(|hash| !hash.is_empty())
            })
    }
    match (fingerprint(previous), fingerprint(current)) {
        (Some(previous_hash), Some(current_hash)) => previous_hash == current_hash,
        _ => previous == current,
    }
}
