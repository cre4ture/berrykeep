//! Serialize schema upgrades and initial conflict proofs across control openers.
use super::*;
pub(super) fn migrate(connection: &mut Connection) -> Result<()> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let version: i64 = tx.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if version < 2 {
        let has_finished = tx
            .prepare("PRAGMA table_info(sync_work)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<_>>>()?
            .iter()
            .any(|name| name == "finished_at");

        if !has_finished {
            tx.execute(
                "ALTER TABLE sync_work ADD COLUMN finished_at INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        tx.execute("INSERT OR IGNORE INTO sync_work_dependencies(scope,key,dependency) SELECT w.scope,w.key,d.value FROM sync_work w,json_each(w.dependencies) d",[])?;
        tx.execute_batch("DELETE FROM sync_work_ready;
                INSERT INTO sync_work_ready(scope,key,available_at)
                SELECT w.scope,w.key,CASE WHEN w.state='running' THEN w.lease_until ELSE max(w.available_at,coalesce(a.lease_until,0)) END
                FROM sync_work w LEFT JOIN sync_work_resources a ON a.resource=w.resource
                WHERE w.state IN ('pending','running') AND NOT EXISTS(
                    SELECT 1 FROM sync_work_dependencies d LEFT JOIN sync_work p ON p.scope=d.scope AND p.key=d.dependency
                    WHERE d.scope=w.scope AND d.key=w.key AND (p.state IS NULL OR p.state<>'complete'));
                PRAGMA user_version=2;")?;
    }
    if version < 3 {
        let has_progress = tx
            .prepare("PRAGMA table_info(sync_work)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<_>>>()?
            .iter()
            .any(|name| name == "progress");
        if !has_progress {
            tx.execute("ALTER TABLE sync_work ADD COLUMN progress TEXT", [])?;
        }
        tx.execute_batch("PRAGMA user_version=3")?;
    }
    if version < 4 {
        let columns = tx
            .prepare("PRAGMA table_info(sync_work)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if !columns.iter().any(|name| name == "folded_resource") {
            tx.execute(
                "ALTER TABLE sync_work ADD COLUMN folded_resource TEXT NOT NULL DEFAULT ''",
                [],
            )?;
            let resources = tx
                .prepare("SELECT scope,key,resource FROM sync_work")?
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for (scope, key, resource) in resources {
                tx.execute(
                    "UPDATE sync_work SET folded_resource=?3 WHERE scope=?1 AND key=?2",
                    params![scope, key, resource.to_lowercase()],
                )?;
            }
        }
        tx.execute_batch("CREATE INDEX IF NOT EXISTS sync_work_folded_resource ON sync_work(folded_resource,scope,key); PRAGMA user_version=4;")?;
    }
    if version < 5 {
        let columns = tx
            .prepare("PRAGMA table_info(sync_work)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if !columns.iter().any(|name| name == "conflict_nonce") {
            tx.execute("ALTER TABLE sync_work ADD COLUMN conflict_nonce TEXT", [])?;
        }
        tx.execute("UPDATE sync_work SET conflict_nonce=hex(randomblob(32)) WHERE state='conflict' AND conflict_nonce IS NULL",[])?;
        tx.execute_batch("PRAGMA user_version=5;")?;
    }
    tx.commit()?;
    Ok(())
}
