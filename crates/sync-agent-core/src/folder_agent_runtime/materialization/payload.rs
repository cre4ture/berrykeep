//! Unsupported contracts retain their original work and a separate reservation.
//! Reservations also cover completed history that cannot safely be reinterpreted.
use super::*;

const RESERVATIONS: &str = "folder-unsupported-materialization";
pub(crate) const UNSUPPORTED_REASON: &str = "unsupported_queued_materialization";

#[derive(Serialize, Deserialize)]
struct Unsupported {
    job: PlannedWork,
    reason: String,
}

pub(super) fn path_valid(path: &str) -> bool {
    !path.is_empty()
        && !path.contains(['\\', '\0'])
        && (!cfg!(windows) || !path.contains(':'))
        && path.split('/').all(|part| {
            !part.is_empty()
                && part != "."
                && part != ".."
                && (!cfg!(windows) || part.trim_end_matches([' ', '.']) == part)
        })
        && std::path::Path::new(path)
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)))
}

pub(super) fn decode(job: &PlannedWork) -> Result<FolderWork> {
    let work: FolderWork = serde_json::from_value(job.payload.clone())?;
    let kind = match work.entry.as_ref().map(|entry| entry.kind) {
        Some(EntryKind::Directory) => "0",
        Some(EntryKind::File) => "1",
        None => "2",
    };
    if !path_valid(&work.path)
        || job.resource != work.path
        || job.key != format!("{kind}:{}", work.path)
        || work.availability != ContentAvailability::Complete
        || work
            .entry
            .as_ref()
            .is_some_and(|entry| !path_valid(entry.path.trim_end_matches('/')))
        || work
            .existing_parent_directories
            .iter()
            .any(|path| !path_valid(path))
    {
        anyhow::bail!("unsupported folder work resource, path, kind or availability");
    }
    Ok(work)
}

pub(in crate::folder_agent_runtime) fn blocked(path: &str, resources: &BTreeSet<String>) -> bool {
    let path = reservation_key(path);
    let path = path.as_str();
    resources.contains("")
        || resources.contains(path)
        || parent_directories(path)
            .iter()
            .any(|parent| resources.contains(parent))
        || resources
            .range(format!("{path}/")..)
            .next()
            .is_some_and(|candidate| candidate.starts_with(&format!("{path}/")))
}

pub(super) fn reservation_key(path: &str) -> String {
    if cfg!(windows) {
        path.to_lowercase()
    } else {
        path.to_owned()
    }
}

fn records(journal: &WorkStore) -> Result<std::collections::HashMap<String, serde_json::Value>> {
    journal.path_observations(RESERVATIONS)
}

pub(in crate::folder_agent_runtime) fn reservation_paths(
    journal: &WorkStore,
) -> Result<BTreeSet<String>> {
    let mut paths = BTreeSet::new();
    for value in records(journal)?.into_values() {
        let Ok(record) = serde_json::from_value::<Unsupported>(value) else {
            paths.insert(String::new());
            continue;
        };
        paths.insert(if path_valid(&record.job.resource) {
            record.job.resource
        } else {
            String::new()
        });
        // Raw hints only add protection; they never authorize a filesystem effect.
        for field in ["path", "from", "to", "renamed_from"] {
            if let Some(path) = record.job.payload[field].as_str() {
                paths.insert(if path_valid(path) {
                    path.to_owned()
                } else {
                    String::new()
                });
            }
        }
    }
    Ok(paths
        .into_iter()
        .map(|path| reservation_key(&path))
        .collect())
}

pub(super) fn count(journal: &WorkStore) -> Result<usize> {
    Ok(records(journal)?.len())
}

pub(in crate::folder_agent_runtime) fn preserve_baseline(
    journal: &WorkStore,
    current: &mut LocalTreeState,
    previous: Option<&LocalTreeState>,
) -> Result<()> {
    let paths = reservation_paths(journal)?;
    if !paths.is_empty() {
        current.retain(|path, _| !blocked(path, &paths));
        if let Some(previous) = previous {
            current.extend(
                previous
                    .iter()
                    .filter(|(path, _)| blocked(path, &paths))
                    .map(|(path, state)| (path.clone(), state.clone())),
            );
        }
    }
    Ok(())
}

pub(super) fn record(
    journal: &WorkStore,
    job: &PlannedWork,
    error: impl std::fmt::Display,
) -> Result<()> {
    let value = serde_json::to_value(Unsupported {
        job: job.clone(),
        reason: format!("unsupported folder journal payload: {error}"),
    })?;
    let existing = journal.path_observations_for_keys::<serde_json::Value>(
        RESERVATIONS,
        std::slice::from_ref(&job.key),
    )?;
    if existing.get(&job.key) != Some(&value) {
        journal.observe_paths(RESERVATIONS, &[(job.key.clone(), value)], &[])?;
    }
    Ok(())
}

/// Only selected contracts can remove their prior unsupported reservation.
/// A failed decode never authorizes replacing its work, progress or dependencies.
pub(super) fn classify(journal: &WorkStore, jobs: &[PlannedWork]) -> Result<Vec<PlannedWork>> {
    let mut unknown = Vec::new();
    let mut errors = Vec::new();
    let mut recognized = Vec::new();
    for job in jobs {
        match decode(job) {
            Ok(_) => recognized.push(job.key.clone()),
            Err(error) => {
                unknown.push(job.clone());
                errors.push(error);
            }
        }
    }
    if !journal.retain_contracts(SCOPE, &unknown)? {
        anyhow::bail!(
            "folder contracts changed during unsupported-work classification; retry selection"
        );
    }
    for (job, error) in unknown.iter().zip(errors) {
        record(journal, job, error)?;
    }
    if !recognized.is_empty() {
        journal.observe_paths::<serde_json::Value>(RESERVATIONS, &[], &recognized)?;
    }
    Ok(unknown)
}

/// Refresh only the namespace component an operation could affect.
pub(super) fn inspect_related(
    journal: &WorkStore,
    path: &str,
    descendants: bool,
) -> Result<BTreeSet<String>> {
    let resources = std::iter::once(path.to_owned())
        .chain(parent_directories(path))
        .collect::<Vec<_>>();
    let subtrees = if descendants {
        vec![path.to_owned()]
    } else {
        vec![]
    };
    let jobs = journal.work_for_path_context(SCOPE, &resources, &subtrees, cfg!(windows))?;
    let jobs = jobs
        .into_iter()
        .map(|job| (job.key.clone(), job))
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .collect::<Vec<_>>();
    classify(journal, &jobs)?;
    reservation_paths(journal)
}

#[derive(Default)]
pub(crate) struct ControlPathState {
    pub unsupported: bool,
    pub queued_conflict: bool,
}

pub(super) fn has_queued_conflict(journal: &WorkStore, path: &str) -> Result<bool> {
    for job in journal.work_for_path_context(SCOPE, &[path.to_owned()], &[], cfg!(windows))? {
        if journal.conflict_detail(SCOPE, &job.key)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn control_path_state(
    state: &StartupStateStore,
    path: &str,
) -> Result<ControlPathState> {
    let journal_path = state.path.with_file_name("sync-work.sqlite");
    if !journal_path.try_exists()? {
        return Ok(ControlPathState::default());
    }
    let journal = WorkStore::open(journal_path)?;
    Ok(ControlPathState {
        unsupported: blocked(path, &inspect_related(&journal, path, true)?),
        queued_conflict: has_queued_conflict(&journal, path)?,
    })
}

pub(super) fn publish(journal: &WorkStore, state: &StartupStateStore) -> Result<()> {
    for (key, value) in records(journal)? {
        let (path, details) = match serde_json::from_value::<Unsupported>(value.clone()) {
            Ok(record) => {
                let path = if path_valid(&record.job.resource) {
                    record.job.resource.clone()
                } else {
                    format!("journal:{key}")
                };
                (path, serde_json::to_string(&record.job)?)
            }
            Err(_) => (format!("journal:{key}"), serde_json::to_string(&value)?),
        };
        if state
            .load_conflict(&path)?
            .is_none_or(|old| old.reason != UNSUPPORTED_REASON || old.details_json != details)
        {
            state.upsert_conflict(&path, UNSUPPORTED_REASON, &details)?;
        }
    }
    Ok(())
}

pub(crate) fn unsupported_conflict(conflict: &crate::StoredConflict) -> bool {
    conflict.reason == UNSUPPORTED_REASON
        || (conflict.reason == "queued_remote_materialization"
            && serde_json::from_str::<WorkConflict>(&conflict.details_json)
                .ok()
                .is_none_or(|review| {
                    !decode(&review.work).is_ok_and(|work| work.path == conflict.path)
                }))
}
