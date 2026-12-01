use super::*;
use crate::sync_work::{
    ContentAvailability, PlannedWork, WorkConflict, WorkResult, WorkStore, now_ms,
};
use serde::{Deserialize, Serialize};
mod payload;
mod planning;
mod resolution;
mod scheduling;
pub(super) use payload::{
    blocked as path_blocked, preserve_baseline as preserve_unsupported_baseline,
};
pub(crate) use payload::{control_path_state, unsupported_conflict};
#[cfg(test)]
pub(super) use planning::folder_materialization_plan;
use planning::schedule_remote_snapshot;
pub(crate) use resolution::authorize_queued_conflict;
pub(crate) use resolution::queued_review_token;
pub(super) use scheduling::Schedule;

const SCOPE: &str = "folder-materialization";
const BATCH_LIMIT: usize = 64;

#[derive(Clone, Serialize, Deserialize)]
struct FolderWork {
    path: String,
    entry: Option<sync_core::NamespaceEntry>,
    startup: bool,
    availability: ContentAvailability,
    #[serde(default)]
    initial_local: Option<LocalEntryState>,
    #[serde(default)]
    precondition_recorded: bool,
    #[serde(default)]
    preserve: bool,
    #[serde(default)]
    remote_known: bool,
    #[serde(default)]
    initial_fingerprint: Option<String>,
    #[serde(default)]
    subtree: BTreeMap<String, (LocalEntryState, Option<String>)>,
    #[serde(default)]
    baseline_conflict: bool,
    #[serde(default)]
    existing_parent_directories: Vec<String>,
    #[serde(default)]
    resolution: Option<crate::ConflictResolutionStrategy>,
    #[serde(default)]
    delete_conflict_copies: bool,
}

#[cfg(test)]
fn journal(state: Option<&StartupStateStore>) -> Result<WorkStore> {
    match state {
        Some(state) => WorkStore::open(state.path.with_file_name("sync-work.sqlite")),
        // Callers without a persistent baseline are ephemeral/test backends.
        None => WorkStore::open(":memory:"),
    }
}

pub(super) fn open(state: &StartupStateStore) -> Result<WorkStore> {
    let journal = WorkStore::open_for_executor(state.path.with_file_name("sync-work.sqlite"))?;
    journal.maintain(now_ms())?;
    Ok(journal)
}

pub(super) fn status_message(journal: &WorkStore, fallback: String) -> Result<String> {
    let status = journal.status(SCOPE)?;
    let remaining = status.pending + status.running;
    let unsupported = payload::count(journal)?;
    Ok(if unsupported > 0 {
        format!(
            "Sync has {remaining} item(s) remaining, {} conflict(s) and {unsupported} unsupported operation(s) requiring attention",
            status.conflicts
        )
    } else if remaining > 0 || status.conflicts > 0 {
        format!(
            "Sync has {remaining} item(s) remaining and {} conflict(s)",
            status.conflicts
        )
    } else {
        fallback
    })
}

pub(super) fn blocked_local_paths(journal: &WorkStore) -> Result<BTreeSet<String>> {
    let mut paths = payload::reservation_paths(journal)?;
    paths.extend(
        journal
            .active_resources(SCOPE)?
            .iter()
            .map(|path| payload::reservation_key(path)),
    );
    Ok(paths)
}
pub(super) fn publish_conflicts(journal: &WorkStore, state: &StartupStateStore) -> Result<()> {
    for job in journal.conflict_details(SCOPE)? {
        resolution::publish_conflict(state, &job)?;
    }
    payload::publish(journal, state)?;
    Ok(())
}

pub(super) fn resolution_paths(journal: &WorkStore) -> Result<BTreeSet<String>> {
    Ok(journal
        .work(SCOPE)?
        .into_iter()
        .filter_map(|job| payload::decode(&job).ok())
        .filter(|work| work.resolution.is_some())
        .map(|work| work.path)
        .collect())
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn apply_remote_snapshot<B: FolderAgentLocalBackend>(
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    client: &BerryKeepClient,
    snapshot: &SyncSnapshot,
    local_state: Option<&mut LocalTreeState>,
    changed_paths: Option<&[String]>,
    preserve_local_files: Option<&BTreeSet<String>>,
    matching_remote_files: Option<&BTreeSet<String>>,
    state_store: Option<&StartupStateStore>,
    scope: &PathScope,
    suppressed_uploads: &mut BTreeMap<String, LocalEntryState>,
    remote_index: &mut RemoteTreeIndex,
    modification_log: Option<&ModificationLogStore>,
    modification_context: Option<&ModificationLogContext>,
) -> Result<RemoteApplyOutcome> {
    let journal = journal(state_store)?;
    apply_remote_snapshot_with_journal(
        &journal,
        backend,
        options,
        client,
        snapshot,
        local_state,
        changed_paths,
        preserve_local_files,
        matching_remote_files,
        state_store,
        scope,
        suppressed_uploads,
        remote_index,
        modification_log,
        modification_context,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_remote_snapshot_with_journal<B: FolderAgentLocalBackend>(
    journal: &WorkStore,
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    client: &BerryKeepClient,
    snapshot: &SyncSnapshot,
    local_state: Option<&mut LocalTreeState>,
    changed_paths: Option<&[String]>,
    preserve_local_files: Option<&BTreeSet<String>>,
    matching_remote_files: Option<&BTreeSet<String>>,
    state_store: Option<&StartupStateStore>,
    scope: &PathScope,
    suppressed_uploads: &mut BTreeMap<String, LocalEntryState>,
    remote_index: &mut RemoteTreeIndex,
    modification_log: Option<&ModificationLogStore>,
    modification_context: Option<&ModificationLogContext>,
) -> Result<RemoteApplyOutcome> {
    if changed_paths.is_none_or(|paths| !paths.is_empty()) {
        schedule_remote_snapshot(
            journal,
            backend,
            options,
            snapshot,
            changed_paths,
            preserve_local_files,
            state_store,
            scope,
            remote_index,
        )?;
    }
    let outcome = drain_remote_work(
        journal,
        backend,
        options,
        client,
        local_state,
        state_store,
        scope,
        suppressed_uploads,
        remote_index,
        modification_log,
        modification_context,
    )?;
    update_remote_index(snapshot, changed_paths, scope, remote_index);
    let _ = matching_remote_files;
    Ok(outcome)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn drain_remote_work<B: FolderAgentLocalBackend>(
    journal: &WorkStore,
    backend: &mut B,
    options: &FolderAgentRuntimeOptions,
    client: &BerryKeepClient,
    mut local_state: Option<&mut LocalTreeState>,
    state_store: Option<&StartupStateStore>,
    scope: &PathScope,
    suppressed_uploads: &mut BTreeMap<String, LocalEntryState>,
    remote_index: &mut RemoteTreeIndex,
    modification_log: Option<&ModificationLogStore>,
    modification_context: Option<&ModificationLogContext>,
) -> Result<RemoteApplyOutcome> {
    let mut current_tree = None;
    let mut outcome = RemoteApplyOutcome::default();
    let mut first_error = None;
    let mut reservations = payload::reservation_paths(journal)?;
    let limit = if options.run_once {
        usize::MAX
    } else {
        BATCH_LIMIT
    };
    for _ in 0..limit {
        let Some(lease) = journal.claim_next(SCOPE, now_ms(), 120_000)? else {
            break;
        };
        let mut work = match payload::decode(&lease.work) {
            Ok(work) => work,
            Err(error) => {
                let message = format!("unsupported folder journal payload: {error:#}");
                let (_, applied) = journal.execute(&lease, || WorkResult::Conflict(message))?;
                if applied {
                    payload::record(journal, &lease.work, error)?;
                    reservations = payload::reservation_paths(journal)?;
                    if let Some(state) = state_store {
                        payload::publish(journal, state)?;
                    }
                }
                continue;
            }
        };
        let mut item_outcome = RemoteApplyOutcome::default();
        let mut observed_conflict = None;
        let retire = work.entry.is_none();
        let execute = || {
            let mut conflict = false;
            let result: Result<()> = (|| {
                observed_conflict = state_store
                    .map(|state| state.load_conflict(&work.path))
                    .transpose()?
                    .flatten();
                if payload::blocked(&work.path, &reservations) {
                    anyhow::bail!(
                        "related unsupported folder operation retains namespace authority for {}",
                        work.path
                    );
                }
                if work.entry.as_ref().is_some_and(|entry| {
                    scope.remote_to_local(&entry.path).as_deref() != Some(work.path.as_str())
                }) {
                    conflict = true;
                    anyhow::bail!("remote entry does not match the work's configured path scope");
                }
                if work.availability != ContentAvailability::Complete {
                    anyhow::bail!("folder backend requires complete contents");
                }
                if work.preserve && work.resolution.is_none() {
                    return Ok(());
                }
                let current_kind = backend.local_entry_state(options, &work.path)?;
                let destructive = work.resolution.is_some()
                    || work
                        .entry
                        .as_ref()
                        .is_none_or(|entry| entry.kind != EntryKind::Directory)
                    || current_kind
                        .as_ref()
                        .is_none_or(|entry| entry.kind != LocalEntryKind::Directory);
                reservations = payload::inspect_related(journal, &work.path, destructive)?;
                if payload::blocked(&work.path, &reservations) {
                    anyhow::bail!(
                        "related unsupported folder operation retains namespace authority for {}",
                        work.path
                    );
                }
                if matches!(
                    work.resolution,
                    Some(crate::ConflictResolutionStrategy::KeepLocal)
                ) {
                    // A resolution may commit a server mutation before a later
                    // error or superseded acknowledgement. Fence either case.
                    item_outcome.local_mutation_attempt_count += 1;
                    resolution::keep_local(
                        backend,
                        options,
                        client,
                        &work,
                        local_state.as_deref_mut(),
                        state_store,
                        scope,
                        suppressed_uploads,
                        remote_index,
                        modification_log,
                        modification_context,
                    )?;
                    return Ok(());
                }
                if work.preserve {
                    return Ok(());
                }
                for parent in &work.existing_parent_directories {
                    if backend
                        .local_entry_state(options, parent)?
                        .is_none_or(|entry| entry.kind != LocalEntryKind::Directory)
                    {
                        conflict = true;
                        anyhow::bail!(
                            "parent directory {parent} was removed or replaced; restore it before applying remote work for {}",
                            work.path
                        );
                    }
                }
                let mut current = current_kind;
                if let Some(entry) = work
                    .entry
                    .as_ref()
                    .filter(|entry| entry.kind == EntryKind::File)
                {
                    let hash = entry
                        .content_fingerprint
                        .as_deref()
                        .or(entry.content_hash.as_deref());
                    if let Some(matching) = matching_local_entry_for_remote_file_change(
                        backend,
                        options,
                        &work.path,
                        hash,
                        state_store,
                    )? {
                        sync_local_state_path_and_parents(
                            backend,
                            options,
                            local_state.as_deref_mut(),
                            state_store,
                            &work.path,
                            Some(matching.clone()),
                        )?;
                        suppressed_uploads.insert(work.path.clone(), matching);
                        return Ok(());
                    }
                }
                if matches!(
                    work.resolution,
                    Some(crate::ConflictResolutionStrategy::KeepRemote)
                ) {
                    backend.preserve_local_conflict(options, &work.path)?;
                    if let Some(state) = local_state.as_deref_mut() {
                        remove_local_state_path_and_descendants(state, &work.path);
                    }
                    if let Some(state) = state_store {
                        state.remove_baseline_subtree(&work.path)?;
                    }
                    current = backend.local_entry_state(options, &work.path)?;
                    work.initial_local = current.clone();
                    work.initial_fingerprint = if current
                        .as_ref()
                        .is_some_and(|entry| entry.kind == LocalEntryKind::File)
                    {
                        Some(backend.file_content_fingerprint(options, &work.path)?)
                    } else {
                        None
                    };
                    work.subtree.clear();
                    work.baseline_conflict = false;
                    work.startup = false;
                    work.remote_known = true;
                    current_tree = None;
                }
                let expected = work.initial_local.as_ref();
                if work.baseline_conflict {
                    conflict = true;
                    anyhow::bail!(
                        "local content diverged from the synced baseline before scheduling {}",
                        work.path
                    );
                }
                let file_changed = if current
                    .as_ref()
                    .is_some_and(|entry| entry.kind == LocalEntryKind::File)
                {
                    match work.initial_fingerprint.as_ref() {
                        Some(expected) => {
                            backend.file_content_fingerprint(options, &work.path)? != *expected
                        }
                        None => false,
                    }
                } else {
                    false
                };
                let mut subtree_changed = false;
                if expected.is_some_and(|entry| entry.kind == LocalEntryKind::Directory)
                    && work
                        .entry
                        .as_ref()
                        .is_none_or(|entry| entry.kind != EntryKind::Directory)
                {
                    let prefix = format!("{}/", work.path);
                    if current_tree.is_none() {
                        current_tree = Some(scan_local_tree_without_status(backend, options)?);
                    }
                    for (path, state) in current_tree
                        .as_ref()
                        .expect("current tree")
                        .range(prefix.clone()..)
                        .take_while(|(path, _)| path.starts_with(&prefix))
                        .map(|(path, state)| (path.clone(), state.clone()))
                    {
                        let fingerprint = if state.kind == LocalEntryKind::File {
                            Some(backend.file_content_fingerprint(options, &path)?)
                        } else {
                            None
                        };
                        let changed = match work.subtree.get(&path) {
                            Some((previous, _hash)) if state.kind == LocalEntryKind::Directory => {
                                previous.kind != LocalEntryKind::Directory
                            }
                            Some((previous, hash)) => previous != &state || hash != &fingerprint,
                            None => true,
                        };
                        if changed {
                            subtree_changed = true;
                            break;
                        }
                    }
                }
                let already_directory = work
                    .entry
                    .as_ref()
                    .is_some_and(|entry| entry.kind == EntryKind::Directory)
                    && current
                        .as_ref()
                        .is_some_and(|entry| entry.kind == LocalEntryKind::Directory);
                let same_directory =
                    current
                        .as_ref()
                        .zip(expected)
                        .is_some_and(|(current, expected)| {
                            current.kind == LocalEntryKind::Directory
                                && expected.kind == LocalEntryKind::Directory
                        });
                if ((current.as_ref() != expected && !same_directory)
                    || file_changed
                    || subtree_changed)
                    && !already_directory
                    && !(work.entry.is_none() && current.is_none())
                {
                    conflict = true;
                    anyhow::bail!(
                        "local path changed after remote work was scheduled: {}",
                        work.path
                    );
                }
                let item_snapshot = SyncSnapshot {
                    local: Vec::new(),
                    remote: work.entry.clone().into_iter().collect(),
                };
                let changed = [scope
                    .local_to_remote(&work.path)
                    .unwrap_or_else(|| work.path.clone())];
                let mut item_index = RemoteTreeIndex::default();
                if work.remote_known
                    || remote_index_contains_path_or_descendants(remote_index, &work.path)
                {
                    if remote_index.files.contains(&work.path) {
                        item_index.files.insert(work.path.clone());
                    } else {
                        item_index.directories.insert(work.path.clone());
                    }
                }
                item_outcome = apply_remote_snapshot_entry(
                    backend,
                    options,
                    client,
                    &item_snapshot,
                    local_state.as_deref_mut(),
                    if work.startup { None } else { Some(&changed) },
                    None,
                    None,
                    state_store,
                    scope,
                    suppressed_uploads,
                    &mut item_index,
                    modification_log,
                    modification_context,
                )?;
                Ok(())
            })();
            match result {
                Ok(()) => WorkResult::Complete,
                Err(error) => {
                    let message = format!("{error:#}");
                    tracing::warn!(
                        path = work.path,
                        error = message,
                        "remote materialization retained for retry"
                    );
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    if conflict {
                        WorkResult::Conflict(message)
                    } else {
                        WorkResult::Retry(message)
                    }
                }
            }
        };
        let (result, applied) = if retire {
            journal.execute_and_retire(&lease, execute)
        } else {
            journal.execute(&lease, execute)
        }?;
        outcome.local_mutation_attempt_count += item_outcome.local_mutation_attempt_count;
        item_outcome.local_mutation_attempt_count = 0;
        if !applied {
            tracing::warn!(
                path = work.path,
                "remote work lease was superseded; retaining earlier progress and deferring replay"
            );
            continue;
        }
        if matches!(result, WorkResult::Complete) {
            if let (Some(state), Some(observed)) = (state_store, observed_conflict.as_ref()) {
                resolution::clear_resolved_conflict(journal, state, observed)?;
            }
            if work.delete_conflict_copies {
                let _ = crate::delete_conflict_copies(&options.root_dir, &work.path)?;
            }
            item_outcome.completed_work_count = 1;
            outcome.accumulate(item_outcome);
            if let Some(tree) = current_tree.as_mut() {
                if work
                    .entry
                    .as_ref()
                    .is_none_or(|entry| entry.kind == EntryKind::File)
                {
                    remove_local_state_path_and_descendants(tree, &work.path);
                }
                if let Some(entry) = backend.local_entry_state(options, &work.path)? {
                    tree.insert(work.path.clone(), entry);
                }
            }
        }
        if matches!(result, WorkResult::Conflict(_))
            && let Some(state) = state_store
            && let Some(review) = journal.conflict_detail(SCOPE, &lease.work.key)?
        {
            resolution::publish_conflict(state, &review)?;
        }
    }
    if options.run_once
        && let Some(error) = first_error
    {
        return Err(error);
    }
    let status = journal.status(SCOPE)?;
    let unsupported = payload::count(journal)?;
    if options.run_once
        && (status.pending != 0 || status.running != 0 || status.conflicts != 0 || unsupported != 0)
    {
        anyhow::bail!(
            "one-shot sync is incomplete: {} pending, {} running, {} conflicts, {unsupported} unsupported operations; unfinished work is retained for retry",
            status.pending,
            status.running,
            status.conflicts
        );
    }
    Ok(outcome)
}

fn update_remote_index(
    snapshot: &SyncSnapshot,
    changed: Option<&[String]>,
    scope: &PathScope,
    index: &mut RemoteTreeIndex,
) {
    if changed.is_none() {
        let full = crate::build_remote_index(snapshot);
        index.files = full
            .files
            .iter()
            .filter_map(|path| scope.remote_to_local(path))
            .filter(|path| !path.is_empty())
            .collect();
        index.directories = full
            .directories
            .iter()
            .filter_map(|path| scope.remote_to_local(path))
            .filter(|path| !path.is_empty())
            .collect();
        return;
    }
    let entries = snapshot
        .remote
        .iter()
        .filter_map(|entry| {
            scope
                .remote_to_local(&entry.path)
                .map(|path| (path, entry.kind))
        })
        .collect::<BTreeMap<_, _>>();
    for path in changed
        .into_iter()
        .flatten()
        .filter_map(|path| scope.remote_to_local(path))
        .filter(|path| !path.is_empty())
    {
        match entries.get(&path) {
            Some(EntryKind::File) => {
                remove_remote_directory_subtree_from_index(index, &path);
                index.files.insert(path);
            }
            Some(EntryKind::Directory) => {
                index.files.remove(&path);
                index.directories.insert(path);
            }
            None => {
                index.files.remove(&path);
                remove_remote_directory_subtree_from_index(index, &path);
            }
        }
    }
}
