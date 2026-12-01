//! Schema classification changes independently from leases and acknowledgements.
use super::*;

/// Compare only for the same store connection (including clones) and scope.
/// Ordinary completion is deliberately excluded: callers caching classification
/// must freshly select active candidate keys before using their reservations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkEnvelopeStamp {
    external_version: i64,
    local_epoch: u64,
}

#[derive(Default)]
pub(super) struct ScopeEpoch {
    epoch: u64,
    changes: std::collections::VecDeque<(u64, Option<Vec<String>>)>,
    keys: usize,
    bytes: usize,
}

impl WorkStore {
    pub fn envelope_stamp(&self, scope: &str) -> Result<WorkEnvelopeStamp> {
        let connection = self.lock()?;
        let external_version = connection.query_row("PRAGMA data_version", [], |row| row.get(0))?;
        let local_epoch = self
            .envelope_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(scope)
            .map_or(0, |state| state.epoch);
        Ok(WorkEnvelopeStamp {
            external_version,
            local_epoch,
        })
    }
    // Called after successful commit while the connection mutex is STILL held.
    // A cache reader cannot observe a committed envelope under the previous epoch.
    pub(super) fn bump_envelope(&self, scope: &str, keys: Option<Vec<String>>) {
        let mut epochs = self
            .envelope_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let state = epochs.entry(scope.to_owned()).or_default();
        state.epoch = state.epoch.wrapping_add(1);
        let keys = keys.filter(|keys| {
            keys.len() <= 1_024 && keys.iter().map(String::len).sum::<usize>() <= 64 * 1024
        });
        if keys.is_none() {
            state.changes.clear();
            state.keys = 0;
            state.bytes = 0;
        }
        if let Some(keys) = &keys {
            state.keys += keys.len();
            state.bytes += keys.iter().map(String::len).sum::<usize>();
        }
        state.changes.push_back((state.epoch, keys));
        while state.changes.len() > 64 || state.keys > 2_048 || state.bytes > 128 * 1024 {
            if let Some((_, Some(keys))) = state.changes.pop_front() {
                state.keys -= keys.len();
                state.bytes -= keys.iter().map(String::len).sum::<usize>();
            }
        }
    }
    /// Exact local changed keys since a stamp, or None when an external commit,
    /// bulk invalidation or bounded-history overflow requires full classification.
    /// Callers must validate the before/after stamp around their dependent read.
    pub fn envelope_changed_keys(
        &self,
        scope: &str,
        previous: WorkEnvelopeStamp,
    ) -> Result<Option<Vec<String>>> {
        let connection = self.lock()?;
        let external =
            connection.query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))?;
        if external != previous.external_version {
            return Ok(None);
        }
        let epochs = self
            .envelope_epochs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(state) = epochs.get(scope) else {
            return Ok((previous.local_epoch == 0).then(Vec::new));
        };
        if state.epoch == previous.local_epoch {
            return Ok(Some(Vec::new()));
        }
        let mut expected = previous.local_epoch.wrapping_add(1);
        let mut keys = std::collections::BTreeSet::new();
        for (epoch, changed) in state
            .changes
            .iter()
            .filter(|(epoch, _)| *epoch > previous.local_epoch)
        {
            if *epoch != expected {
                return Ok(None);
            }
            let Some(changed) = changed else {
                return Ok(None);
            };
            keys.extend(changed.iter().cloned());
            expected = expected.wrapping_add(1);
        }
        if expected != state.epoch.wrapping_add(1) {
            return Ok(None);
        }
        Ok(Some(keys.into_iter().collect()))
    }
    pub(super) fn prune_envelopes(&self, now: i64, retention_ms: i64) -> Result<usize> {
        const ELIGIBLE:&str="state IN ('complete','cancelled') AND finished_at<?1
            AND NOT EXISTS(SELECT 1 FROM sync_work_desired d WHERE d.scope=sync_work.scope AND d.key=sync_work.key)
            AND NOT EXISTS(SELECT 1 FROM sync_work_resources r WHERE r.scope=sync_work.scope AND r.key=sync_work.key AND r.lease_until>?2)
            AND NOT EXISTS(SELECT 1 FROM sync_work_dependencies d JOIN sync_work child ON child.scope=d.scope AND child.key=d.key WHERE d.scope=sync_work.scope AND d.dependency=sync_work.key AND child.state IN ('pending','running','conflict'))";
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let scopes = tx
            .prepare(&format!(
                "SELECT DISTINCT scope FROM sync_work WHERE {ELIGIBLE}"
            ))?
            .query_map(params![now.saturating_sub(retention_ms), now], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let deleted = tx.execute(
            &format!("DELETE FROM sync_work WHERE {ELIGIBLE}"),
            params![now.saturating_sub(retention_ms), now],
        )?;
        tx.commit()?;
        for scope in scopes {
            self.bump_envelope(&scope, None);
        }
        Ok(deleted)
    }
}
