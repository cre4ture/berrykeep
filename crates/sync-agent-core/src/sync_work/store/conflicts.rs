//! A review authorizes one persisted conflict occurrence, not a recurring payload.
use super::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkConflict {
    pub work: PlannedWork,
    pub reason: String,
    proof: String,
}

impl WorkConflict {
    pub fn same_review(&self, other: &Self) -> bool {
        self.work == other.work && self.proof == other.proof
    }

    pub fn review_token(&self, scope: &str) -> Result<String> {
        Ok(
            blake3::hash(&serde_json::to_vec(&(scope, &self.work, &self.proof))?)
                .to_hex()
                .to_string(),
        )
    }
}

impl WorkStore {
    /// Finish only the exact conflict occurrence and full contract reviewed.
    pub fn complete_conflict(&self, scope: &str, review: &WorkConflict) -> Result<bool> {
        let work = &review.work;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let applied = tx.execute("UPDATE sync_work SET state='complete',conflict_nonce=NULL,token=token+1,finished_at=?7,error=NULL
            WHERE scope=?1 AND key=?2 AND state='conflict' AND resource=?3 AND payload=?4 AND dependencies=?5 AND conflict_nonce=?6",
            params![scope,work.key,work.resource,serde_json::to_string(&work.payload)?,serde_json::to_string(&work.depends_on)?,review.proof,now_ms()])? == 1;
        if applied {
            refresh_dependents(&tx, scope, &work.key)?;
        }
        tx.commit()?;
        if applied {
            self.bump_envelope(scope, Some(vec![work.key.clone()]));
        }
        Ok(applied)
    }

    /// Apply a user choice without accepting a newer identical conflict episode.
    pub fn authorize_conflict(
        &self,
        scope: &str,
        review: &WorkConflict,
        payload: &Value,
    ) -> Result<bool> {
        let work = &review.work;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let applied = tx.execute("UPDATE sync_work SET payload=?7,state='pending',conflict_nonce=NULL,generation=generation+1,token=token+1,attempts=0,available_at=0,lease_until=0,finished_at=0,error=NULL,progress=NULL
            WHERE scope=?1 AND key=?2 AND state='conflict' AND resource=?3 AND payload=?4 AND dependencies=?5 AND conflict_nonce=?6",
            params![scope,work.key,work.resource,serde_json::to_string(&work.payload)?,serde_json::to_string(&work.depends_on)?,review.proof,serde_json::to_string(payload)?])? == 1;
        if applied {
            refresh_ready(&tx, scope, &work.key)?;
        }
        tx.commit()?;
        if applied {
            self.bump_envelope(scope, Some(vec![work.key.clone()]));
        }
        Ok(applied)
    }

    /// Fresh reads include occurrence proofs; lifecycle finishes do not change
    /// the payload envelope stamp, so that stamp cannot cache these reviews.
    pub fn conflict_details(&self, scope: &str) -> Result<Vec<WorkConflict>> {
        let connection = self.lock()?;
        read_conflicts(&mut connection.prepare("SELECT key,resource,payload,dependencies,coalesce(error,'Sync operation conflict'),conflict_nonce FROM sync_work WHERE scope=?1 AND state='conflict' ORDER BY key")?, [scope])
    }

    pub fn conflict_detail(&self, scope: &str, key: &str) -> Result<Option<WorkConflict>> {
        let connection = self.lock()?;
        Ok(read_conflicts(&mut connection.prepare("SELECT key,resource,payload,dependencies,coalesce(error,'Sync operation conflict'),conflict_nonce FROM sync_work WHERE scope=?1 AND key=?2 AND state='conflict'")?, params![scope,key])?.into_iter().next())
    }

    pub fn conflict_details_for_resources(
        &self,
        scope: &str,
        resources: &[String],
    ) -> Result<Vec<WorkConflict>> {
        let connection = self.lock()?;
        let resources = resources.iter().collect::<std::collections::BTreeSet<_>>();
        read_conflicts(&mut connection.prepare("SELECT w.key,w.resource,w.payload,w.dependencies,coalesce(w.error,'Sync operation conflict'),w.conflict_nonce FROM json_each(?2) requested CROSS JOIN sync_work w INDEXED BY sync_work_resource WHERE w.scope=?1 AND w.resource=requested.value AND w.state='conflict' ORDER BY w.key")?, params![scope,serde_json::to_string(&resources)?])
    }
}

fn read_conflicts(
    statement: &mut rusqlite::Statement<'_>,
    params: impl rusqlite::Params,
) -> Result<Vec<WorkConflict>> {
    let mut rows = statement.query(params)?;
    let mut conflicts = Vec::new();
    while let Some(row) = rows.next()? {
        conflicts.push(WorkConflict {
            work: PlannedWork {
                key: row.get(0)?,
                resource: row.get(1)?,
                payload: serde_json::from_str(&row.get::<_, String>(2)?)?,
                depends_on: serde_json::from_str(&row.get::<_, String>(3)?)?,
            },
            reason: row.get(4)?,
            proof: row.get(5)?,
        });
    }
    Ok(conflicts)
}
