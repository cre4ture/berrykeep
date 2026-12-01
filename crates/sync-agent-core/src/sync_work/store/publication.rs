//! Publish successful effects and their guarded observations as one durable fact.
use super::*;
use std::collections::BTreeSet;

/// Exact observation CAS. `expected: None` means missing, while
/// `Some(Value::Null)` requires a stored JSON null. `value: None` removes a row.
#[derive(Clone, Debug, PartialEq)]
pub struct ObservationChange {
    pub scope: String,
    pub key: String,
    pub expected: Option<Value>,
    pub value: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use = "ObservationChanged retains the lease: re-inspect or release it with ordinary finish"]
pub enum PublicationOutcome {
    Applied,
    SupersededLease,
    /// No observations or work state changed. Ownership/progress remain active.
    ObservationChanged {
        scope: String,
        key: String,
    },
}

impl WorkStore {
    /// Publish a successful effect and acknowledge its exact owned lease in one
    /// transaction. Duplicate keys, malformed stored JSON, or SQL errors roll
    /// everything back. ObservationChanged retains ownership; callers must
    /// re-inspect or finish Retry/Conflict instead of spinning on the same proof.
    pub fn complete_with_observations(
        &self,
        lease: &WorkLease,
        now: i64,
        changes: &[ObservationChange],
    ) -> Result<PublicationOutcome> {
        validate_changes(changes)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let owned: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM sync_work w JOIN sync_work_resources a ON a.resource=w.resource
            WHERE w.scope=?1 AND w.key=?2 AND w.generation=?3 AND w.token=?4 AND w.state='running' AND w.resource=?5
            AND a.scope=w.scope AND a.key=w.key AND a.generation=w.generation AND a.token=w.token)", params![lease.scope,lease.work.key,lease.generation,lease.token,lease.work.resource], |row| row.get(0))?;
        if !owned {
            return Ok(PublicationOutcome::SupersededLease);
        }
        if let Some((scope, key)) = publish_in_transaction(&tx, changes)? {
            return Ok(PublicationOutcome::ObservationChanged { scope, key });
        }
        anyhow::ensure!(
            finish_in_transaction(&tx, lease, WorkResult::Complete, now, false)?,
            "owned work changed during atomic publication"
        );
        tx.commit()?;
        Ok(PublicationOutcome::Applied)
    }

    /// Atomically CAS observation-only context across scopes without changing
    /// any work state. A false result publishes nothing; callers must re-read
    /// selected context before retrying. Duplicate keys and SQL/JSON errors roll
    /// back the complete publication. This does not authorize a filesystem effect.
    pub fn publish_observations(&self, changes: &[ObservationChange]) -> Result<bool> {
        validate_changes(changes)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if publish_in_transaction(&tx, changes)?.is_some() {
            return Ok(false);
        }
        tx.commit()?;
        Ok(true)
    }

    /// Run with the ordinary executor heartbeat. Only Complete may carry deltas;
    /// Retry/Conflict use ordinary finish without publishing observations.
    /// ObservationChanged (or an error) leaves the lease active for caller
    /// re-inspection/retry; it never acknowledges the filesystem effect alone.
    pub fn execute_with_observations(
        &self,
        lease: &WorkLease,
        execute: impl FnOnce() -> (WorkResult, Vec<ObservationChange>),
    ) -> Result<(WorkResult, PublicationOutcome)> {
        self.execute_with_finalizer(lease, execute, |(result, changes)| {
            let outcome = if matches!(result, WorkResult::Complete) {
                self.complete_with_observations(lease, now_ms(), &changes)?
            } else {
                anyhow::ensure!(
                    changes.is_empty(),
                    "only successful completion may publish observations"
                );
                if self.finish(lease, result.clone(), now_ms())? {
                    PublicationOutcome::Applied
                } else {
                    PublicationOutcome::SupersededLease
                }
            };
            if outcome == PublicationOutcome::SupersededLease
                && matches!(result, WorkResult::Complete)
            {
                // Work may have been superseded while its resource remained
                // owned by this execution. Release only that old claim; shared
                // finish cannot acknowledge a different generation/resource.
                self.finish(lease, result.clone(), now_ms())?;
            }
            Ok((result, outcome))
        })
    }
}

fn validate_changes(changes: &[ObservationChange]) -> Result<()> {
    let mut selected = BTreeSet::new();
    for change in changes {
        anyhow::ensure!(
            selected.insert((&change.scope, &change.key)),
            "duplicate observation publication key: {}/{}",
            change.scope,
            change.key
        );
    }
    Ok(())
}

fn publish_in_transaction(
    tx: &rusqlite::Transaction<'_>,
    changes: &[ObservationChange],
) -> Result<Option<(String, String)>> {
    for change in changes {
        let current: Option<String> = tx
            .query_row(
                "SELECT payload FROM sync_path_observations WHERE scope=?1 AND path=?2",
                params![change.scope, change.key],
                |row| row.get(0),
            )
            .optional()?;
        let current = current
            .map(|payload| serde_json::from_str::<Value>(&payload))
            .transpose()?;
        if current != change.expected {
            return Ok(Some((change.scope.clone(), change.key.clone())));
        }
    }
    for change in changes {
        match &change.value {
            Some(value) => {
                tx.execute("INSERT INTO sync_path_observations(scope,path,payload) VALUES(?1,?2,?3)
                    ON CONFLICT(scope,path) DO UPDATE SET payload=excluded.payload WHERE payload<>excluded.payload", params![change.scope,change.key,serde_json::to_string(value)?])?;
            }
            None => {
                tx.execute(
                    "DELETE FROM sync_path_observations WHERE scope=?1 AND path=?2",
                    params![change.scope, change.key],
                )?;
            }
        }
    }
    Ok(None)
}
