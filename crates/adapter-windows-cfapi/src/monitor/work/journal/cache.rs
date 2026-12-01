//! Cache only schema classification, never active membership or binding authority.
use super::*;
use std::any::TypeId;
use sync_agent_core::sync_work::WorkEnvelopeStamp;

#[derive(Default)]
pub(in crate::monitor::work) struct SchemaCache {
    scopes: HashMap<String, Entry>,
    #[cfg(test)]
    reads: HashMap<String, usize>,
}
#[derive(Clone)]
struct Entry {
    schema: TypeId,
    stamp: WorkEnvelopeStamp,
    unknown: BTreeMap<String, UnknownRow>,
}

impl CfapiWork {
    pub(in crate::monitor::work) fn unknown_rows<T: JournalPayload>(
        &self,
        scope: &str,
    ) -> Result<Vec<UnknownRow>> {
        for _ in 0..8 {
            let before = self.store.envelope_stamp(scope)?;
            let cached = self
                .schema_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .scopes
                .get(scope)
                .filter(|entry| entry.schema == TypeId::of::<T>())
                .cloned();
            let mut unknown;
            let selected = match &cached {
                Some(entry) if entry.stamp == before => Some(Vec::new()),
                Some(entry) => self.store.envelope_changed_keys(scope, entry.stamp)?,
                None => None,
            };
            let rows = if let Some(keys) = &selected {
                unknown = cached
                    .as_ref()
                    .map(|entry| entry.unknown.clone())
                    .unwrap_or_default();
                for key in keys {
                    unknown.remove(key);
                }
                if keys.is_empty() {
                    Vec::new()
                } else {
                    self.store.active_work_for_keys(scope, keys)?
                }
            } else {
                unknown = BTreeMap::new();
                self.store.work(scope)?
            };
            #[cfg(test)]
            {
                *self
                    .schema_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .reads
                    .entry(scope.to_owned())
                    .or_default() += rows.len();
            }
            for job in rows {
                if let Err(error) = decode::<T>(&job) {
                    unknown.insert(
                        job.key.clone(),
                        UnknownRow {
                            job,
                            reason: format!("unsupported {scope} journal payload: {error:#}"),
                        },
                    );
                }
            }
            // Exact keys avoid huge healthy siblings sharing a grouped resource.
            // Active membership and the entire unknown envelope are freshly read.
            let current = if unknown.is_empty() {
                Vec::new()
            } else {
                self.store
                    .active_work_for_keys(scope, &unknown.keys().cloned().collect::<Vec<_>>())?
            };
            let after = self.store.envelope_stamp(scope)?;
            if before != after {
                continue;
            }
            if current.iter().any(|job| {
                unknown
                    .get(&job.key)
                    .is_none_or(|cached| cached.job != *job)
            }) {
                self.schema_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .scopes
                    .remove(scope);
                continue;
            }
            let active = current
                .into_iter()
                .map(|job| job.key)
                .collect::<HashSet<_>>();
            unknown.retain(|key, _| active.contains(key));
            let result = unknown.values().cloned().collect();
            self.schema_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .scopes
                .insert(
                    scope.to_owned(),
                    Entry {
                        schema: TypeId::of::<T>(),
                        stamp: before,
                        unknown,
                    },
                );
            return Ok(result);
        }
        anyhow::bail!(
            "journal envelopes changed continuously during schema inspection; retry without effects"
        )
    }

    #[cfg(test)]
    pub(in crate::monitor::work) fn schema_classification_reads(&self, scope: &str) -> usize {
        *self
            .schema_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reads
            .get(scope)
            .unwrap_or(&0)
    }
}
