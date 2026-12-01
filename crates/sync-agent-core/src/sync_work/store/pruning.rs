//! Retained contracts keep their transitive prerequisite facts. Entirely expired
//! terminal graphs, including cancelled cycles, have no retained root and can go.
use super::*;

const PRUNABLE: &str = "WITH RECURSIVE
    candidates(scope,key) AS MATERIALIZED (
        SELECT w.scope,w.key FROM sync_work w INDEXED BY sync_work_terminal
        WHERE w.state IN ('complete','cancelled') AND w.finished_at<?1
        AND NOT EXISTS(SELECT 1 FROM sync_work_desired d WHERE d.scope=w.scope AND d.key=w.key)
        AND NOT EXISTS(SELECT 1 FROM sync_work_resources r WHERE r.scope=w.scope AND r.key=w.key AND r.lease_until>?2)
    ),
    protected(scope,key) AS (
        SELECT d.scope,d.dependency
        FROM candidates c CROSS JOIN sync_work_dependencies d INDEXED BY sync_work_dependents
        WHERE d.scope=c.scope AND d.dependency=c.key
        AND NOT EXISTS(SELECT 1 FROM candidates child WHERE child.scope=d.scope AND child.key=d.key)
        UNION
        SELECT d.scope,d.dependency FROM protected p
        JOIN sync_work_dependencies d ON d.scope=p.scope AND d.key=p.key
    ),
    prunable(scope,key) AS MATERIALIZED (
        SELECT c.scope,c.key FROM candidates c
        WHERE NOT EXISTS(SELECT 1 FROM protected p WHERE p.scope=c.scope AND p.key=c.key)
    )";

impl WorkStore {
    pub(super) fn prune_envelopes(&self, now: i64, retention_ms: i64) -> Result<usize> {
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Seed protection only from dependents of expiry candidates, using the
        // reverse dependency index instead of scanning unrelated retained work.
        let scopes = tx
            .prepare(&format!("{PRUNABLE} SELECT DISTINCT scope FROM prunable"))?
            .query_map(params![now.saturating_sub(retention_ms), now], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        // Materialize the whole deletion set before FK cascades remove edges.
        // UNION terminates cyclic ancestry; no missing edge implies success.
        let deleted = tx.execute(
            &format!("{PRUNABLE} DELETE FROM sync_work WHERE (scope,key) IN (SELECT scope,key FROM prunable)"),
            params![now.saturating_sub(retention_ms), now],
        )?;
        tx.commit()?;
        for scope in scopes {
            self.bump_envelope(&scope, None);
        }
        Ok(deleted)
    }
}
