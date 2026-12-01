//! Immutable intent insertion is distinct from mutable desired-state scheduling.
use super::*;

impl WorkStore {
    /// Insert missing keys and return them in input order. Existing retained keys
    /// keep their first payload, dependencies, resource and complete lifecycle state.
    /// This neither performs maintenance nor promises deduplication after pruning.
    /// Duplicate input keys are rejected atomically. Changed content for an existing
    /// key is intentionally ignored: executors must claim the stored first intent.
    /// Other mutable scheduling APIs remain available and must not be used for an
    /// immutable intent scope. Dependency keys are interpreted within this scope.
    pub fn enqueue_once(&self, scope: &str, work: &[PlannedWork]) -> Result<Vec<String>> {
        let mut keys = std::collections::BTreeSet::new();
        for item in work {
            if item.key.is_empty()
                || item.resource.is_empty()
                || item.depends_on.contains(&item.key)
            {
                bail!("sync work requires a key/resource and cannot depend on itself");
            }
            if !keys.insert(&item.key) {
                bail!("duplicate immutable sync work key: {}", item.key);
            }
        }
        if work.is_empty() {
            return Ok(Vec::new());
        }
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut inserted = Vec::new();
        for item in work {
            let changed = tx.execute(
                "INSERT INTO sync_work(scope,key,resource,payload,dependencies,folded_resource) VALUES(?1,?2,?3,?4,?5,?6)
                 ON CONFLICT(scope,key) DO NOTHING",
                params![scope, item.key, item.resource, serde_json::to_string(&item.payload)?, serde_json::to_string(&item.depends_on)?,item.resource.to_lowercase()],
            )?;
            if changed == 0 {
                continue;
            }
            for dependency in &item.depends_on {
                tx.execute("INSERT OR IGNORE INTO sync_work_dependencies(scope,key,dependency) VALUES(?1,?2,?3)",
                    params![scope, item.key, dependency])?;
            }
            refresh_ready(&tx, scope, &item.key)?;
            refresh_dependents(&tx, scope, &item.key)?;
            inserted.push(item.key.clone());
        }
        tx.commit()?;
        if !inserted.is_empty() {
            self.bump_envelope(scope, Some(inserted.clone()));
        }
        Ok(inserted)
    }
}
