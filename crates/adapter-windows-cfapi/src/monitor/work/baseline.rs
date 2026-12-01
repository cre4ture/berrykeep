//! Authoritative entries and their protection-only indices change under the
//! same existing mutex. No DerefMut: every writer must maintain both indices.
use super::*;

#[derive(Default)]
pub(super) struct NamespaceBaseline {
    entries: HashMap<String, PriorPath>,
    paths: BTreeMap<String, BTreeSet<String>>,
    identities: HashMap<String, BTreeSet<String>>,
    #[cfg(test)]
    visits: std::cell::Cell<usize>,
}
impl std::ops::Deref for NamespaceBaseline {
    type Target = HashMap<String, PriorPath>;
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}
impl From<HashMap<String, PriorPath>> for NamespaceBaseline {
    fn from(entries: HashMap<String, PriorPath>) -> Self {
        let mut baseline = Self::default();
        baseline.extend(entries);
        baseline
    }
}
fn key(path: &str) -> String {
    crate::path_operations::canonical_key(std::path::Path::new(path))
}
impl NamespaceBaseline {
    pub fn iter(&self) -> std::collections::hash_map::Iter<'_, String, PriorPath> {
        #[cfg(test)]
        self.visits.set(self.visits.get() + self.entries.len());
        self.entries.iter()
    }
    pub fn insert(&mut self, path: String, entry: PriorPath) -> Option<PriorPath> {
        let previous = self.remove(&path);
        self.paths
            .entry(key(&path))
            .or_default()
            .insert(path.clone());
        if let Some(id) = &entry.object_id {
            self.identities
                .entry(id.clone())
                .or_default()
                .insert(path.clone());
        }
        self.entries.insert(path, entry);
        previous
    }
    pub fn remove(&mut self, path: &str) -> Option<PriorPath> {
        let previous = self.entries.remove(path)?;
        let canonical = key(path);
        if let Some(paths) = self.paths.get_mut(&canonical) {
            paths.remove(path);
            if paths.is_empty() {
                self.paths.remove(&canonical);
            }
        }
        if let Some(id) = &previous.object_id
            && let Some(paths) = self.identities.get_mut(id)
        {
            paths.remove(path);
            if paths.is_empty() {
                self.identities.remove(id);
            }
        }
        Some(previous)
    }
    pub fn extend(&mut self, entries: impl IntoIterator<Item = (String, PriorPath)>) {
        for (path, entry) in entries {
            self.insert(path, entry);
        }
    }
    pub fn ids_for_path(&self, path: &str) -> Vec<&str> {
        let paths = self.paths.get(&key(path));
        #[cfg(test)]
        self.visits
            .set(self.visits.get() + paths.map_or(0, BTreeSet::len));
        paths
            .into_iter()
            .flatten()
            .filter_map(|path| self.entries.get(path)?.object_id.as_deref())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }
    pub fn paths_for_object(&self, id: &str) -> Vec<&str> {
        let paths = self.identities.get(id);
        #[cfg(test)]
        self.visits
            .set(self.visits.get() + paths.map_or(0, BTreeSet::len));
        paths.into_iter().flatten().map(String::as_str).collect()
    }
    #[cfg(test)]
    pub fn indexed_visits(&self) -> usize {
        self.visits.get()
    }
}

#[cfg(test)]
mod tests {
    use super::super::PriorPath;
    use super::*;
    #[test]
    fn namespace_indices_follow_insert_replace_extend_and_remove_under_one_owner() {
        let prior = |id: &str| PriorPath {
            is_dir: false,
            object_id: Some(id.into()),
            revision: Some("r1".into()),
        };
        let mut baseline = NamespaceBaseline::from(std::collections::HashMap::from([
            ("File".into(), prior("old")),
            ("alias".into(), prior("old")),
        ]));
        assert_eq!(baseline.ids_for_path("FILE"), vec!["old"]);
        assert_eq!(baseline.paths_for_object("old"), vec!["File", "alias"]);
        baseline.insert("File".into(), prior("new"));
        assert_eq!(baseline.paths_for_object("old"), vec!["alias"]);
        assert_eq!(baseline.ids_for_path("file"), vec!["new"]);
        baseline.extend([("FILE".into(), prior("other"))]);
        assert_eq!(baseline.ids_for_path("file"), vec!["new", "other"]);
        baseline.remove("File");
        baseline.remove("FILE");
        assert!(baseline.ids_for_path("file").is_empty());
        assert!(baseline.paths_for_object("new").is_empty());
        assert_eq!(baseline.get("alias"), Some(&prior("old")));
    }
}
