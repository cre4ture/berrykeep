//! Indexed selections keep an incremental notification independent of unrelated history.
use super::*;
use std::collections::{BTreeSet, HashMap};

const WORK_SQL: &str = "SELECT w.key,w.resource,w.payload,w.dependencies
    FROM json_each(?2) requested CROSS JOIN sync_work w INDEXED BY sync_work_resource
    WHERE w.resource=requested.value AND w.scope=?1 AND w.state<>'cancelled'
    AND (?3='all' OR (?3='active' AND w.state IN ('pending','running','conflict'))
        OR (?3='conflict' AND w.state='conflict')) ORDER BY w.key";
const OBSERVATIONS_SQL: &str = "SELECT p.path,p.payload
    FROM json_each(?2) requested CROSS JOIN sync_path_observations p
    WHERE p.scope=?1 AND p.path=requested.value";

const RELATED_OBSERVATIONS_SQL: &str = "WITH requested AS (SELECT json_extract(value,'$.path') path,json_extract(value,'$.ancestors') ancestors FROM json_each(?2)) SELECT r.path FROM requested r WHERE r.path='' OR EXISTS(SELECT 1 FROM json_each(r.ancestors) a CROSS JOIN sync_path_observations p ON p.scope=?1 AND p.path=a.value) OR EXISTS(SELECT 1 FROM sync_path_observations p WHERE p.scope=?1 AND p.path>=r.path||'/' AND p.path<r.path||'0')";

fn selected_json(keys: &[String]) -> Result<String> {
    Ok(serde_json::to_string(
        &keys.iter().collect::<BTreeSet<_>>(),
    )?)
}

impl WorkStore {
    /// Count observation records without decoding their opaque payloads.
    pub fn path_observation_count(&self, scope: &str) -> Result<u64> {
        Ok(self.lock()?.query_row(
            "SELECT COUNT(*) FROM sync_path_observations WHERE scope=?1",
            [scope],
            |row| row.get(0),
        )?)
    }
    /// Find requested literal slash paths related to an indexed observation key.
    /// Callers normalize case themselves. Empty observed key reserves the root.
    /// No observation payload or unrelated subtree is deserialized.
    pub fn related_observation_paths(
        &self,
        scope: &str,
        paths: &[String],
    ) -> Result<BTreeSet<String>> {
        if paths.is_empty() {
            return Ok(BTreeSet::new());
        }
        let paths = paths
            .iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let connection = self.lock()?;
        if !connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sync_path_observations WHERE scope=?1 LIMIT 1)",
            [scope],
            |row| row.get::<_, bool>(0),
        )? {
            return Ok(BTreeSet::new());
        }
        let mut result = BTreeSet::new();
        let mut query = connection.prepare(RELATED_OBSERVATIONS_SQL)?;
        for chunk in paths.chunks(256) {
            let values = chunk
                .iter()
                .map(|path| {
                    let mut ancestors = vec![String::new()];
                    let mut prefix = String::new();
                    for part in path.split('/') {
                        if !prefix.is_empty() {
                            prefix.push('/');
                        }
                        prefix.push_str(part);
                        ancestors.push(prefix.clone());
                    }
                    serde_json::json!({"path":path,"ancestors":ancestors})
                })
                .collect::<Vec<_>>();
            result.extend(
                query
                    .query_map(params![scope, serde_json::to_string(&values)?], |row| {
                        row.get::<_, String>(0)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?,
            );
        }
        Ok(result)
    }
    /// Retain selected opaque contracts without rearming them or changing progress.
    /// A concurrent contract replacement fails the entire retention request.
    pub fn retain_contracts(&self, scope: &str, jobs: &[PlannedWork]) -> Result<bool> {
        if jobs.is_empty() {
            return Ok(true);
        }
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for job in jobs {
            let current = read_work_rows(&mut tx.prepare(
                "SELECT key,resource,payload,dependencies FROM sync_work WHERE scope=?1 AND key=?2 AND state<>'cancelled'",
            )?, params![scope, job.key])?;
            if current.as_slice() != std::slice::from_ref(job) {
                return Ok(false);
            }
        }
        for job in jobs {
            tx.execute(
                "INSERT OR IGNORE INTO sync_work_desired(scope,key) VALUES(?1,?2)",
                params![scope, job.key],
            )?;
        }
        tx.commit()?;
        Ok(true)
    }

    /// Exact keys avoid reading large healthy siblings sharing a grouped resource.
    pub fn active_work_for_keys(&self, scope: &str, keys: &[String]) -> Result<Vec<PlannedWork>> {
        self.selected_work_for_keys(scope, keys, true)
    }
    /// Read first retained contracts, including completed work, by exact key.
    /// Cancelled/missing rows are absent; selection never rearms or retains work.
    pub fn work_for_keys(&self, scope: &str, keys: &[String]) -> Result<Vec<PlannedWork>> {
        self.selected_work_for_keys(scope, keys, false)
    }
    fn selected_work_for_keys(
        &self,
        scope: &str,
        keys: &[String],
        active: bool,
    ) -> Result<Vec<PlannedWork>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let connection = self.lock()?;
        read_work_rows(&mut connection.prepare("SELECT w.key,w.resource,w.payload,w.dependencies FROM json_each(?2) requested CROSS JOIN sync_work w WHERE w.scope=?1 AND w.key=requested.value AND w.state<>'cancelled' AND (?3=0 OR w.state IN ('pending','running','conflict')) ORDER BY w.key")?, params![scope,selected_json(keys)?,active])
    }
    /// Non-cancelled work, including completed desired work, for exact resources.
    pub fn work_for_resources(
        &self,
        scope: &str,
        resources: &[String],
    ) -> Result<Vec<PlannedWork>> {
        self.read_selected_work(scope, resources, "all")
    }

    /// Literal indexed resource subtrees, including completed retained contracts.
    /// Callers using path resources can inspect destructive parent effects
    /// without decoding unrelated history or broadening reconciliation authority.
    pub fn work_for_resource_subtrees(
        &self,
        scope: &str,
        roots: &[String],
    ) -> Result<Vec<PlannedWork>> {
        self.work_for_path_context(scope, roots, roots, false)
    }

    /// Read protection context without granting authority over returned resources.
    /// Case folding is explicit; ordinary resource equality and leases stay literal.
    pub fn work_for_path_context(
        &self,
        scope: &str,
        exact: &[String],
        subtrees: &[String],
        fold_case: bool,
    ) -> Result<Vec<PlannedWork>> {
        let connection = self.lock()?;
        let (column, index) = if fold_case {
            ("folded_resource", "sync_work_folded_resource")
        } else {
            ("resource", "sync_work_resource")
        };
        let normalize = |paths: &[String]| {
            paths
                .iter()
                .map(|path| {
                    if fold_case {
                        path.to_lowercase()
                    } else {
                        path.clone()
                    }
                })
                .collect::<Vec<_>>()
        };
        read_work_rows(&mut connection.prepare(&format!("WITH selected AS (
            SELECT w.key FROM json_each(?2) requested CROSS JOIN sync_work w INDEXED BY {index}
            WHERE w.scope=?1 AND w.{column}=requested.value AND w.state<>'cancelled'
            UNION
            SELECT w.key FROM json_each(?3) requested CROSS JOIN sync_work w INDEXED BY {index}
            WHERE w.scope=?1 AND w.{column}>=requested.value||'/' AND w.{column}<requested.value||'0' AND w.state<>'cancelled'
        ) SELECT w.key,w.resource,w.payload,w.dependencies FROM selected JOIN sync_work w ON w.scope=?1 AND w.key=selected.key ORDER BY w.key"))?, params![scope,selected_json(&normalize(exact))?,selected_json(&normalize(subtrees))?])
    }

    pub fn active_work_for_resources(
        &self,
        scope: &str,
        resources: &[String],
    ) -> Result<Vec<PlannedWork>> {
        self.read_selected_work(scope, resources, "active")
    }

    pub fn conflicts_for_resources(
        &self,
        scope: &str,
        resources: &[String],
    ) -> Result<Vec<PlannedWork>> {
        self.read_selected_work(scope, resources, "conflict")
    }

    fn read_selected_work(
        &self,
        scope: &str,
        resources: &[String],
        selection: &str,
    ) -> Result<Vec<PlannedWork>> {
        let connection = self.lock()?;
        read_work_rows(
            &mut connection.prepare(WORK_SQL)?,
            params![scope, selected_json(resources)?, selection],
        )
    }

    /// Read only requested proofs; missing keys are absent, malformed selected proofs fail closed.
    pub fn path_observations_for_keys<T: serde::de::DeserializeOwned>(
        &self,
        scope: &str,
        keys: &[String],
    ) -> Result<HashMap<String, T>> {
        let connection = self.lock()?;
        connection
            .prepare(OBSERVATIONS_SQL)?
            .query_map(params![scope, selected_json(keys)?], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .map(|row| {
                let (key, payload) = row?;
                Ok((key, serde_json::from_str(&payload)?))
            })
            .collect()
    }

    #[cfg(test)]
    pub(in crate::sync_work) fn observation_relation_query_plan(&self) -> Result<Vec<String>> {
        Ok(self
            .lock()?
            .prepare(&format!("EXPLAIN QUERY PLAN {RELATED_OBSERVATIONS_SQL}"))?
            .query_map(
                params![
                    "scope",
                    r#"[{"path":"a/child","ancestors":["","a","a/child"]}]"#
                ],
                |row| row.get(3),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    }
    #[cfg(test)]
    pub(in crate::sync_work) fn selection_query_plans(&self) -> Result<(Vec<String>, Vec<String>)> {
        let connection = self.lock()?;
        let work = connection
            .prepare(&format!("EXPLAIN QUERY PLAN {WORK_SQL}"))?
            .query_map(params!["scope", "[\"wanted\"]", "all"], |row| row.get(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let observations = connection
            .prepare(&format!("EXPLAIN QUERY PLAN {OBSERVATIONS_SQL}"))?
            .query_map(params!["scope", "[\"wanted\"]"], |row| row.get(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok((work, observations))
    }
}

pub(super) fn read_work_rows(
    statement: &mut rusqlite::Statement<'_>,
    params: impl rusqlite::Params,
) -> Result<Vec<PlannedWork>> {
    statement
        .query_map(params, |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?
        .map(|row| {
            let (key, resource, payload, dependencies) = row?;
            Ok(PlannedWork {
                key,
                resource,
                payload: serde_json::from_str(&payload)?,
                depends_on: serde_json::from_str(&dependencies)?,
            })
        })
        .collect()
}
