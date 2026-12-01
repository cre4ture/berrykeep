//! Adapter-schema errors retain their original journal row and reservation.
use super::*;
use serde::de::DeserializeOwned;
use sync_agent_core::sync_work::WorkLease;
mod cache;
mod protection;
pub(super) use cache::SchemaCache;
pub(super) use protection::{JournalProtection, diagnostic_path, paths_related};

pub(super) trait JournalPayload: DeserializeOwned + 'static {
    fn validate(&self, _job: &PlannedWork) -> Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
pub(super) struct UnknownRow {
    pub job: PlannedWork,
    pub reason: String,
}
pub(super) struct RetainedRows<T> {
    pub known: Vec<(PlannedWork, T)>,
    pub unknown: Vec<UnknownRow>,
}

#[derive(Deserialize)]
pub(super) struct UploadWork {
    pub path: String,
    pub object_id: Option<String>,
    pub revision: Option<String>,
    pub length: u64,
}
impl JournalPayload for UploadWork {
    fn validate(&self, job: &PlannedWork) -> Result<()> {
        anyhow::ensure!(
            path(&self.path).is_some() && self.path == job.key,
            "invalid upload target path"
        );
        anyhow::ensure!(
            self.object_id.is_some() == self.revision.is_some(),
            "incomplete upload source identity"
        );
        let _ = self.length;
        Ok(())
    }
}

pub(super) fn decode<T: JournalPayload>(job: &PlannedWork) -> Result<T> {
    let payload: T = serde_json::from_value(job.payload.clone())?;
    payload.validate(job)?;
    Ok(payload)
}

pub(super) fn path(raw: &str) -> Option<String> {
    let raw = raw.strip_suffix('/').unwrap_or(raw);
    crate::placeholder_metadata::source_proof::checked_relative_path(raw).ok()
}

impl JournalPayload for ReceiptWork {
    fn validate(&self, job: &PlannedWork) -> Result<()> {
        anyhow::ensure!(
            path(&job.key).as_deref() == Some(job.key.as_str()),
            "invalid receipt target path"
        );
        let id = self
            .receipt
            .object_id
            .as_deref()
            .filter(|value| !value.is_empty());
        let revision = self
            .receipt
            .remote_version
            .as_deref()
            .filter(|value| !value.is_empty());
        anyhow::ensure!(
            id.is_some() && revision.is_some(),
            "receipt lacks accepted object identity/revision"
        );
        anyhow::ensure!(
            self.source_object_id.is_some() == self.source_revision.is_some(),
            "incomplete receipt source identity"
        );
        Ok(())
    }
}
impl JournalPayload for LocalMutation {
    fn validate(&self, job: &PlannedWork) -> Result<()> {
        anyhow::ensure!(
            !self.object_id().is_empty()
                && job.key == self.object_id()
                && job.resource == self.object_id(),
            "invalid local mutation object resource"
        );
        for value in self.paths() {
            anyhow::ensure!(
                path(value).as_deref() == Some(value),
                "invalid local mutation path"
            );
        }
        let revision = match self {
            Self::Delete { revision, .. } | Self::Rename { revision, .. } => revision,
        };
        anyhow::ensure!(!revision.is_empty(), "missing local mutation revision");
        Ok(())
    }
}
impl JournalPayload for Materialization {
    fn validate(&self, _: &PlannedWork) -> Result<()> {
        anyhow::ensure!(
            self.availability == ContentAvailability::MetadataOnly && !self.actions.is_empty(),
            "unsupported materialization availability/actions"
        );
        for action in &self.actions {
            anyhow::ensure!(
                path(action_path(action)).as_deref() == Some(action_path(action)),
                "invalid materialization target path"
            );
        }
        Ok(())
    }
}

impl CfapiWork {
    /// Read-only partitioning never changes a running row or borrows baseline locks.
    pub(super) fn retained<T: JournalPayload>(&self, scope: &str) -> Result<RetainedRows<T>> {
        let mut rows = RetainedRows {
            known: Vec::new(),
            unknown: Vec::new(),
        };
        for job in self.store.work(scope)? {
            match decode(&job) {
                Ok(payload) => rows.known.push((job, payload)),
                Err(error) => rows.unknown.push(UnknownRow {
                    job,
                    reason: format!("unsupported {scope} journal payload: {error:#}"),
                }),
            }
        }
        Ok(rows)
    }

    /// Decoding happens after claim but before any adapter effect. Only this
    /// exact lease can be quarantined; superseded owners cannot modify a new row.
    pub(super) fn decode_lease<T: JournalPayload>(&self, lease: &WorkLease) -> Result<Option<T>> {
        match decode(&lease.work) {
            Ok(payload) => Ok(Some(payload)),
            Err(error) => {
                self.store.finish(
                    lease,
                    WorkResult::Conflict(format!(
                        "unsupported {} journal payload: {error:#}",
                        lease.scope
                    )),
                    now_ms(),
                )?;
                Ok(None)
            }
        }
    }

    /// An effect-free drain may quarantine ready malformed rows even when their
    /// unknown reservation prevents a full topology pass. It never steals a live lease.
    pub(in crate::monitor) fn quarantine_unsupported(&self) -> Result<()> {
        self.quarantine_scope::<LocalMutation>(LOCAL_SCOPE)?;
        self.quarantine_scope::<ReceiptWork>(RECEIPT_SCOPE)?;
        self.quarantine_scope::<Materialization>(MATERIALIZATION_SCOPE)?;
        self.quarantine_scope::<UploadWork>(UPLOAD_SCOPE)
    }

    fn quarantine_scope<T: JournalPayload>(&self, scope: &str) -> Result<()> {
        for row in self.unknown_rows::<T>(scope)?.into_iter().take(64) {
            if let Some(lease) = self
                .store
                .claim_key(scope, &row.job.key, now_ms(), 120_000)?
            {
                tracing::debug!(
                    scope,
                    key = row.job.key,
                    reason = row.reason,
                    "inspecting unsupported ready journal work"
                );
                if self.decode_lease::<T>(&lease)?.is_some() {
                    self.store.finish(&lease, WorkResult::Retry("payload changed while unsupported work was selected; re-inspect on normal drain".into()), now_ms())?;
                }
            }
        }
        Ok(())
    }
}
