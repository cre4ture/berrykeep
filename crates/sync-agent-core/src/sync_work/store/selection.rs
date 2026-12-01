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

fn selected_json(keys: &[String]) -> Result<String> {
    Ok(serde_json::to_string(
        &keys.iter().collect::<BTreeSet<_>>(),
    )?)
}

impl WorkStore {
    /// Exact keys avoid reading large healthy siblings sharing a grouped resource.
    pub fn active_work_for_keys(&self, scope: &str, keys: &[String]) -> Result<Vec<PlannedWork>> {
        let connection = self.lock()?;
        read_work_rows(&mut connection.prepare("SELECT w.key,w.resource,w.payload,w.dependencies FROM json_each(?2) requested CROSS JOIN sync_work w WHERE w.scope=?1 AND w.key=requested.value AND w.state IN ('pending','running','conflict') ORDER BY w.key")?, params![scope,selected_json(keys)?])
    }
    /// Non-cancelled work, including completed desired work, for exact resources.
    pub fn work_for_resources(
        &self,
        scope: &str,
        resources: &[String],
    ) -> Result<Vec<PlannedWork>> {
        self.read_selected_work(scope, resources, "all")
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
