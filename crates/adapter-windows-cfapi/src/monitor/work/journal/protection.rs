use super::*;

#[derive(Default, Clone)]
pub(in crate::monitor) struct Reservations {
    pub paths: BTreeSet<String>,
    pub object_ids: BTreeSet<String>,
    pub global: bool,
}
impl Reservations {
    pub fn blocks(&self, path: &str, id: Option<&str>) -> bool {
        self.global
            || id.is_some_and(|id| self.object_ids.contains(id))
            || self
                .paths
                .iter()
                .any(|reserved| paths_related(path, reserved))
    }
    fn add_path(&mut self, raw: &str) {
        if let Some(path) = super::path(raw) {
            self.paths.insert(path);
        }
    }
    fn add_id(&mut self, raw: Option<&str>) {
        if let Some(id) = raw.filter(|id| !id.is_empty()) {
            self.object_ids.insert(id.to_owned());
        }
    }
    fn merge(&mut self, other: Self) {
        self.paths.extend(other.paths);
        self.object_ids.extend(other.object_ids);
        self.global |= other.global;
    }
}

#[derive(Default)]
pub(in crate::monitor) struct JournalProtection {
    pub unknown: Reservations,
}
impl JournalProtection {
    pub fn blocks(&self, path: &str, id: Option<&str>) -> bool {
        self.unknown.blocks(path, id)
    }
}

pub(in crate::monitor) fn paths_related(left: &str, right: &str) -> bool {
    let left = crate::path_operations::canonical_key(std::path::Path::new(left));
    let right = crate::path_operations::canonical_key(std::path::Path::new(right));
    left == right
        || left
            .strip_prefix(&right)
            .is_some_and(|suffix| suffix.starts_with('\\'))
        || right
            .strip_prefix(&left)
            .is_some_and(|suffix| suffix.starts_with('\\'))
}

impl CfapiWork {
    /// Baseline and physical inventory snapshots are selected separately. Never
    /// overlap their locks or call this while the caller holds either mutex.
    pub(in crate::monitor) fn journal_protection(&self) -> Result<JournalProtection> {
        let local = self.unknown_rows::<LocalMutation>(LOCAL_SCOPE)?;
        let receipts = self.unknown_rows::<ReceiptWork>(RECEIPT_SCOPE)?;
        let materialization = self.unknown_rows::<Materialization>(MATERIALIZATION_SCOPE)?;
        let uploads = self.unknown_rows::<UploadWork>(UPLOAD_SCOPE)?;
        let mut view = JournalProtection::default();
        let unknown = local
            .into_iter()
            .map(|row| (LOCAL_SCOPE, row))
            .chain(receipts.into_iter().map(|row| (RECEIPT_SCOPE, row)))
            .chain(
                materialization
                    .into_iter()
                    .map(|row| (MATERIALIZATION_SCOPE, row)),
            )
            .chain(uploads.into_iter().map(|row| (UPLOAD_SCOPE, row)))
            .chain(
                self.remote_namespace_unknown_rows()?
                    .into_iter()
                    .map(|row| (REMOTE_NAMESPACE_SCOPE, row)),
            );
        let unknown = unknown.chain(
            self.remote_move_unknown_rows()?
                .into_iter()
                .map(|row| (REMOTE_MOVE_SCOPE, row)),
        );
        let mut rows = unknown
            .map(|(scope, row)| row_reservations(scope, &row.job))
            .collect::<Vec<_>>();
        let mut ids = rows
            .iter()
            .flat_map(|row| row.object_ids.iter().cloned())
            .collect::<HashSet<_>>();
        let mut identities: HashMap<String, BTreeSet<String>> = HashMap::new();
        if !rows.is_empty() {
            {
                let baseline = self.baseline.lock().unwrap_or_else(|e| e.into_inner());
                // A receipt's old path can bind a source ID not present in its
                // malformed payload/resource. Add it as protection, never as authority.
                for row in &mut rows {
                    for path in &row.paths {
                        let found = baseline.ids_for_path(path);
                        row.object_ids
                            .extend(found.iter().map(|id| (*id).to_owned()));
                        ids.extend(found.into_iter().map(ToOwned::to_owned));
                    }
                }
                for id in &ids {
                    identities.entry(id.clone()).or_default().extend(
                        baseline
                            .paths_for_object(id)
                            .into_iter()
                            .map(ToOwned::to_owned),
                    );
                }
            }
            {
                let inventory = self.inventory.lock().unwrap_or_else(|e| e.into_inner());
                for id in &ids {
                    if let Some(paths) = inventory.get(id) {
                        identities
                            .entry(id.clone())
                            .or_default()
                            .extend(paths.iter().cloned());
                    }
                }
            }
        }
        for mut row in rows {
            for id in &row.object_ids {
                if let Some(paths) = identities.get(id) {
                    row.paths
                        .extend(paths.iter().filter_map(|path| super::path(path)));
                }
            }
            row.global |= row.paths.is_empty();
            view.unknown.merge(row);
        }
        Ok(view)
    }
}

fn row_reservations(scope: &str, job: &PlannedWork) -> Reservations {
    let mut row = Reservations::default();
    match scope {
        LOCAL_SCOPE => {
            row.add_id(Some(&job.key));
            row.add_id(Some(&job.resource));
        }
        RECEIPT_SCOPE | UPLOAD_SCOPE => {
            row.add_path(&job.key);
            row.global = super::path(&job.key).is_none();
            row.add_id(job.resource.strip_prefix(if scope == RECEIPT_SCOPE {
                "receipt:"
            } else {
                "upload:"
            }));
        }
        MATERIALIZATION_SCOPE => {
            if let Some(path) = job
                .resource
                .strip_prefix("path:")
                .or_else(|| job.resource.strip_prefix("directory-children:"))
            {
                row.add_path(path);
                row.global = super::path(path).is_none();
            } else {
                row.global = true;
            }
        }
        REMOTE_NAMESPACE_SCOPE | REMOTE_MOVE_SCOPE => {
            row.add_id(job.resource.strip_prefix("remote-namespace:"));
        }
        _ => row.global = true,
    }
    add_hints(&mut row, &job.payload);
    row
}

pub(in crate::monitor) fn diagnostic_path(scope: &str, job: &PlannedWork) -> String {
    row_reservations(scope, job)
        .paths
        .into_iter()
        .next()
        .unwrap_or_else(|| "Unavailable path".into())
}

// Includes externally tagged current/future enum payloads. These hints ONLY add
// protection; they never decode a mutation, acknowledge a baseline, or name an effect.
fn add_hints(row: &mut Reservations, value: &serde_json::Value) {
    match value {
        serde_json::Value::Object(fields) => {
            for (field, value) in fields {
                if [
                    "path",
                    "from",
                    "to",
                    "renamed_from",
                    "relative_path",
                    "target_path",
                ]
                .contains(&field.as_str())
                    && let Some(path) = value.as_str()
                {
                    row.add_path(path);
                }
                if ["object_id", "source_object_id"].contains(&field.as_str()) {
                    row.add_id(value.as_str());
                }
                add_hints(row, value);
            }
        }
        serde_json::Value::Array(values) => {
            for value in values {
                add_hints(row, value);
            }
        }
        _ => {}
    }
}
