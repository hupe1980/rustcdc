//! Publishing the runtime's health between committed batches.
//!
//! `record_batch` latches the verdict only after a batch commits, so while a batch is held
//! for retry nothing else would publish one.

use serde::Serialize;

use super::{AdminState, AdminStateData};
use crate::runtime::metrics::RuntimeMetricsSnapshot;

/// What `/status` says about the replication slot: the runtime's last sample, unchanged.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct SlotStatus {
    pub wal_status: Option<rustcdc::SlotWalStatus>,
    pub safe_wal_size_bytes: Option<i64>,
    pub decoding: Option<rustcdc::SlotDecodingStats>,
}

impl AdminStateData {
    /// Everything the runtime's snapshot says about the source that `/status` and the probes
    /// read. One function, so the batch path and the retry path cannot publish different
    /// things.
    pub(crate) fn record_source_state(&mut self, admin: &rustcdc::RuntimeAdminSnapshot) {
        self.record_health_verdict(&admin.health);
        self.streamed_transactions = admin.streamed_transactions.clone();
        let slot = SlotStatus {
            wal_status: admin.replication_slot_wal_status,
            safe_wal_size_bytes: admin.replication_slot_safe_wal_size_bytes,
            decoding: admin.replication_slot_decoding,
        };
        self.replication_slot = (slot != SlotStatus::default()).then_some(slot);
    }
}

impl AdminState {
    pub(crate) fn attach_checkpoint_age_source(&self, source: crate::state::CheckpointAgeSource) {
        // One runtime per process: a second call could only name the same store.
        let _ = self.checkpoint_age_source.set(source);
    }

    pub(super) async fn refresh_checkpoint_age(&self) {
        if let Some(source) = self.checkpoint_age_source.get() {
            let age = source.checkpoint_age_seconds().await;
            self.data.write().await.checkpoint_age_seconds = age;
        }
    }

    /// Publish the runtime's verdict and metrics while a batch is being retried.
    ///
    /// `record_batch` runs only after a batch commits, so during a delivery retry the
    /// published verdict froze at the last good batch — `idle` for the whole outage. This
    /// latches the current one without counting a batch or resetting error state.
    pub(crate) async fn record_runtime_health(&self, runtime_metrics: RuntimeMetricsSnapshot) {
        let mut d = self.data.write().await;
        d.record_source_state(&runtime_metrics.runtime_admin);
        d.runtime_metrics = runtime_metrics.render_prometheus();
    }
}

#[cfg(test)]
impl AdminState {
    /// The latched verdict and stall cause, as `/livez` and `/readyz` read them.
    pub(crate) async fn health_snapshot_for_tests(&self) -> (Option<String>, Option<String>) {
        let d = self.data.read().await;
        (d.health_verdict.clone(), d.health_stall_cause.clone())
    }

    /// Batches counted as processed, as `/status` reports them.
    pub(crate) async fn batches_processed_for_tests(&self) -> u64 {
        self.data.read().await.batches_processed
    }
}
