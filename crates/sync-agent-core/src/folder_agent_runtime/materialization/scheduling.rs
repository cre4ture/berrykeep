//! Detect control choices without polling terminal conflicts or decoding history.
use super::*;
use crate::sync_work::WorkChangeStamp;

pub(in crate::folder_agent_runtime) struct Schedule<'a> {
    journal: &'a WorkStore,
    observed: Option<WorkChangeStamp>,
    due_at: Option<i64>,
}

impl<'a> Schedule<'a> {
    pub(in crate::folder_agent_runtime) fn new(journal: &'a WorkStore) -> Self {
        Self {
            journal,
            observed: None,
            due_at: None,
        }
    }

    pub(in crate::folder_agent_runtime) fn refresh(&mut self) -> Result<Option<Instant>> {
        self.refresh_with(|journal| journal.next_ready_at(SCOPE))
    }

    fn refresh_with(
        &mut self,
        read_due: impl FnOnce(&WorkStore) -> Result<Option<i64>>,
    ) -> Result<Option<Instant>> {
        // This stamp must precede the due query. A control choice arriving after
        // that query must remain detectable on the next shutdown/event wake.
        let before = self.journal.change_stamp()?;
        if self.observed != Some(before) {
            self.due_at = read_due(self.journal)?;
            self.observed = Some(before);
        }
        // Persisted deadlines use wall time. Rebase on every loop so clock
        // corrections cannot leave an expired Instant spinning until wall catchup.
        Ok(self
            .due_at
            .map(|at| deadline_for_due(at, now_ms(), Instant::now())))
    }
}

fn deadline_for_due(at: i64, wall_now: i64, instant_now: Instant) -> Instant {
    instant_now + Duration::from_millis(at.saturating_sub(wall_now).max(0) as u64)
}

#[cfg(test)]
mod tests;
