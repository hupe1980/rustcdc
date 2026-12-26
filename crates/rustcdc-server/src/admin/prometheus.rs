//! Prometheus text rendering for the admin surface: reads `AdminStateData` and produces text.

use super::*;

/// Render the SLO and admin metric block.
///
/// `signal_worker_alive` is passed in rather than read from `data` because it is a
/// property of a *task handle*, not of the state struct — storing it in `AdminStateData`
/// would mean something has to refresh it, and a liveness flag that needs refreshing is
/// exactly as stale as whatever forgot to refresh it.
pub(crate) fn slo_prometheus(data: &AdminStateData, signal_worker_alive: bool) -> String {
    let mut metrics = format!(
        concat!(
            "# HELP rustcdc_slo_readiness_checks_total Total readiness probes\n",
            "# TYPE rustcdc_slo_readiness_checks_total counter\n",
            "rustcdc_slo_readiness_checks_total {}\n",
            "# HELP rustcdc_slo_readiness_ready_total Ready readiness probes\n",
            "# TYPE rustcdc_slo_readiness_ready_total counter\n",
            "rustcdc_slo_readiness_ready_total {}\n",
            "# HELP rustcdc_slo_admin_api_latency_seconds Last admin API latency in seconds\n",
            "# TYPE rustcdc_slo_admin_api_latency_seconds gauge\n",
            "rustcdc_slo_admin_api_latency_seconds {}\n",
            "# HELP rustcdc_slo_restart_recovery_seconds Time to first ready batch after start\n",
            "# TYPE rustcdc_slo_restart_recovery_seconds gauge\n",
            "rustcdc_slo_restart_recovery_seconds {}\n",
            "# HELP rustcdc_admin_control_plane_up Admin control-plane liveness signal\n",
            "# TYPE rustcdc_admin_control_plane_up gauge\n",
            "rustcdc_admin_control_plane_up 1\n",
            // `_up` says the HTTP surface answered, which it does with a dead worker behind it.
            "# HELP rustcdc_admin_signal_worker_alive Whether the signal-action worker task is still running\n",
            "# TYPE rustcdc_admin_signal_worker_alive gauge\n",
            "rustcdc_admin_signal_worker_alive {}\n",
            "# HELP rustcdc_admin_signal_worker_panics_total Signal actions that panicked and were recovered\n",
            "# TYPE rustcdc_admin_signal_worker_panics_total counter\n",
            "rustcdc_admin_signal_worker_panics_total {}\n",
            "# HELP rustcdc_snapshot_requests_available Whether this pipeline can service an on-demand incremental snapshot (1=yes, 0=no)\n",
            "# TYPE rustcdc_snapshot_requests_available gauge\n",
            "rustcdc_snapshot_requests_available {}\n",
            "# HELP rustcdc_snapshot_requests_refused_total On-demand incremental snapshot requests the runtime refused\n",
            "# TYPE rustcdc_snapshot_requests_refused_total counter\n",
            "rustcdc_snapshot_requests_refused_total {}\n",
            "# HELP rustcdc_snapshot_tables_enqueued_total Tables enqueued for backfill across all accepted on-demand snapshot requests\n",
            "# TYPE rustcdc_snapshot_tables_enqueued_total counter\n",
            "rustcdc_snapshot_tables_enqueued_total {}\n",
            "# HELP rustcdc_admin_rate_limited_readyz_total Total `/readyz` requests denied by admin abuse controls\n",
            "# TYPE rustcdc_admin_rate_limited_readyz_total counter\n",
            "rustcdc_admin_rate_limited_readyz_total {}\n",
            "# HELP rustcdc_admin_rate_limited_status_total Total `/status` requests denied by admin abuse controls\n",
            "# TYPE rustcdc_admin_rate_limited_status_total counter\n",
            "rustcdc_admin_rate_limited_status_total {}\n",
            "# HELP rustcdc_admin_rate_limited_metrics_total Total `/metrics` requests denied by admin abuse controls\n",
            "# TYPE rustcdc_admin_rate_limited_metrics_total counter\n",
            "rustcdc_admin_rate_limited_metrics_total {}\n",
        ),
        data.readiness_checks_total,
        data.readiness_ready_total,
        data.last_admin_api_latency_us.unwrap_or(0) as f64 / 1_000_000.0,
        data.restart_recovery_seconds.unwrap_or(0.0),
        u8::from(signal_worker_alive),
        data.signal_worker_panics_total,
        u8::from(data.snapshot_requests_available),
        data.snapshot_requests_refused_total,
        data.snapshot_tables_enqueued_total,
        data.admin_rate_limited_readyz_total,
        data.admin_rate_limited_status_total,
        data.admin_rate_limited_metrics_total,
    );

    // Absent while no checkpoint exists: a `0` would read as "just checkpointed".
    if let Some(age) = data.checkpoint_age_seconds {
        metrics.push_str(&format!(
            "# HELP rustcdc_slo_checkpoint_age_seconds Seconds since the last durable checkpoint write\n\
             # TYPE rustcdc_slo_checkpoint_age_seconds gauge\n\
             rustcdc_slo_checkpoint_age_seconds {age}\n"
        ));
    }

    metrics.push_str(&notification_channel_metric_lines(
        "rustcdc_signal_notification_channel_emitted_total",
        "Notification lifecycle events emitted to non-admin notification channels by channel",
        &data.notification_channel_emitted_total,
    ));
    metrics.push_str(&notification_channel_metric_lines(
        "rustcdc_signal_notification_channel_emit_failures_total",
        "Notification lifecycle events that failed to emit to non-admin notification channels by channel",
        &data.notification_channel_emit_failures_total,
    ));

    // Replication-slot lag is **not** emitted here. It comes from the runtime's own
    // measurement, rendered by `rustcdc::core::write_runtime_metrics_prometheus` as
    // `rustcdc_replication_slot_lag_bytes`.

    // Consecutive source poll errors — reflects the backoff-retry counter in
    // `RecoverableErrorState`.  A value ≥ READYZ_SOURCE_CONSECUTIVE_ERROR_THRESHOLD
    // means /readyz is already returning 503.
    {
        let n = data.source_consecutive_errors;
        metrics.push_str("# HELP rustcdc_source_consecutive_poll_errors Consecutive recoverable source poll errors since last successful batch (0 when healthy)\n");
        metrics.push_str("# TYPE rustcdc_source_consecutive_poll_errors gauge\n");
        metrics.push_str(&format!("rustcdc_source_consecutive_poll_errors {n}\n"));
    }

    let notification_channel_enabled = HashMap::from([
        ("file".to_string(), data.notification_log_enabled),
        ("kafka".to_string(), data.notification_kafka_enabled),
    ]);
    metrics.push_str(&notification_channel_gauge_lines(
        "rustcdc_signal_notification_channel_enabled",
        "Configured non-admin notification channels enabled by channel",
        &notification_channel_enabled,
    ));

    // Admin API latency histogram (for histogram_quantile / P50/P95/P99 in Prometheus).
    metrics.push_str("# HELP rustcdc_slo_admin_api_latency_seconds_histogram Admin API request latency histogram in seconds\n");
    metrics.push_str("# TYPE rustcdc_slo_admin_api_latency_seconds_histogram histogram\n");
    let mut cumulative: u64 = 0;
    for (i, &bound) in ADMIN_API_LATENCY_HISTOGRAM_BUCKETS_US.iter().enumerate() {
        cumulative += data.admin_api_latency_us_buckets[i];
        metrics.push_str(&format!(
            "rustcdc_slo_admin_api_latency_seconds_histogram_bucket{{le=\"{}\"}} {}\n",
            bound as f64 / 1_000_000.0,
            cumulative
        ));
    }
    metrics.push_str(&format!(
        "rustcdc_slo_admin_api_latency_seconds_histogram_bucket{{le=\"+Inf\"}} {}\n",
        data.admin_api_latency_us_count
    ));
    metrics.push_str(&format!(
        "rustcdc_slo_admin_api_latency_seconds_histogram_sum {}\n",
        data.admin_api_latency_us_sum / 1_000_000.0
    ));
    metrics.push_str(&format!(
        "rustcdc_slo_admin_api_latency_seconds_histogram_count {}\n",
        data.admin_api_latency_us_count
    ));

    metrics
}

/// Live incremental-snapshot progress, as Prometheus gauges.
///
/// Emitted only while a snapshot is in flight. That is deliberate: a gauge that reports
/// `0` when nothing is running is indistinguishable from one reporting a stalled snapshot,
/// and `absent()` is the honest PromQL for "no backfill".
///
/// Per-table series are labelled by table. Cardinality is bounded by
/// `incremental_snapshot.tables` plus whatever `execute_snapshot` has added — an operator's
/// explicit list, not anything derived from the data — so this cannot blow up the way a
/// per-row label would.
pub(super) fn snapshot_progress_prometheus(
    state: Option<rustcdc::IncrementalSnapshotState>,
) -> String {
    use std::fmt::Write as _;

    let Some(state) = state else {
        return String::new();
    };

    let mut out = String::new();
    out.push_str(
        "# HELP rustcdc_incremental_snapshot_active Whether an incremental snapshot is in flight\n\
         # TYPE rustcdc_incremental_snapshot_active gauge\n",
    );
    out.push_str("rustcdc_incremental_snapshot_active 1\n");

    out.push_str(
        "# HELP rustcdc_incremental_snapshot_paused Whether chunk reading is paused (the live stream is unaffected)\n\
         # TYPE rustcdc_incremental_snapshot_paused gauge\n",
    );
    let _ = writeln!(
        out,
        "rustcdc_incremental_snapshot_paused {}",
        u8::from(state.paused)
    );

    // `stopped` is distinct from "no tables left". Conflating them makes a stop silently
    // undo itself: a table absent from the
    // persisted state looks like one that has not started, so every configured table
    // restarted from row zero on the next deploy — re-running the backfill an operator had
    // just stopped, usually to take load off a production primary.
    out.push_str(
        "# HELP rustcdc_incremental_snapshot_stopped Whether the snapshot was abandoned by stop_snapshot\n\
         # TYPE rustcdc_incremental_snapshot_stopped gauge\n",
    );
    let _ = writeln!(
        out,
        "rustcdc_incremental_snapshot_stopped {}",
        u8::from(state.stopped)
    );

    // The generation distinguishes a deliberate re-snapshot from a replay. Without it the
    // two are byte-identical and the idempotency guard drops the re-snapshot — an operator
    // re-requesting a table got `enqueued: 1` and no rows.
    out.push_str(
        "# HELP rustcdc_incremental_snapshot_generation Times snapshot work has been requested on this driver\n\
         # TYPE rustcdc_incremental_snapshot_generation counter\n",
    );
    let _ = writeln!(
        out,
        "rustcdc_incremental_snapshot_generation {}",
        state.generation
    );

    // Whether a row filter is in effect, per table. "3,000,000 rows emitted" cannot on its
    // own distinguish a filter that applied from one that was silently ignored, and
    // nothing else answers that from outside the process. The expression itself is
    // deliberately **not** exported: it
    // is raw SQL and can carry column names and literal values that have no business in an
    // unauthenticated metrics scrape. `/status` reports it to an authenticated reader.
    out.push_str(
        "# HELP rustcdc_incremental_snapshot_table_filtered Whether a row filter is in effect for this table\n\
         # TYPE rustcdc_incremental_snapshot_table_filtered gauge\n",
    );
    for table in &state.tables {
        let _ = writeln!(
            out,
            "rustcdc_incremental_snapshot_table_filtered{{table=\"{}\"}} {}",
            escape_metric_label(&table.table),
            u8::from(table.condition.is_some())
        );
    }

    out.push_str(
        "# HELP rustcdc_incremental_snapshot_tables_remaining Tables not yet read to exhaustion\n\
         # TYPE rustcdc_incremental_snapshot_tables_remaining gauge\n",
    );
    let _ = writeln!(
        out,
        "rustcdc_incremental_snapshot_tables_remaining {}",
        state.tables_remaining()
    );

    out.push_str(
        "# HELP rustcdc_incremental_snapshot_rows_emitted Rows emitted by the backfill across every table\n\
         # TYPE rustcdc_incremental_snapshot_rows_emitted counter\n",
    );
    let _ = writeln!(
        out,
        "rustcdc_incremental_snapshot_rows_emitted {}",
        state.rows_emitted()
    );

    out.push_str(
        "# HELP rustcdc_incremental_snapshot_table_rows_emitted Rows emitted per table\n\
         # TYPE rustcdc_incremental_snapshot_table_rows_emitted counter\n",
    );
    for table in &state.tables {
        let _ = writeln!(
            out,
            "rustcdc_incremental_snapshot_table_rows_emitted{{table=\"{}\"}} {}",
            escape_metric_label(&table.table),
            table.rows_emitted
        );
    }

    out.push_str(
        "# HELP rustcdc_incremental_snapshot_table_complete Whether a table has been read to exhaustion\n\
         # TYPE rustcdc_incremental_snapshot_table_complete gauge\n",
    );
    for table in &state.tables {
        let _ = writeln!(
            out,
            "rustcdc_incremental_snapshot_table_complete{{table=\"{}\"}} {}",
            escape_metric_label(&table.table),
            u8::from(table.is_complete)
        );
    }

    out
}

/// Lineage delivery and tracker size. Nothing without `[lineage]`: a zero would read as
/// "reporting, and nothing failed".
pub(super) fn lineage_prometheus(stats: Option<crate::lineage::LineageStats>) -> String {
    let Some(stats) = stats else {
        return String::new();
    };
    format!(
        "# HELP rustcdc_lineage_events_total OpenLineage events by outcome: sent, failed after retries, or dropped because the queue was full\n\
         # TYPE rustcdc_lineage_events_total counter\n\
         rustcdc_lineage_events_total{{outcome=\"sent\"}} {}\n\
         rustcdc_lineage_events_total{{outcome=\"failed\"}} {}\n\
         rustcdc_lineage_events_total{{outcome=\"dropped\"}} {}\n\
         # HELP rustcdc_lineage_flows Distinct source-to-destination flows this run has reported\n\
         # TYPE rustcdc_lineage_flows gauge\n\
         rustcdc_lineage_flows {}\n\
         # HELP rustcdc_lineage_flows_refused_total Flows not tracked because the tracker was full\n\
         # TYPE rustcdc_lineage_flows_refused_total counter\n\
         rustcdc_lineage_flows_refused_total {}\n",
        stats.sent, stats.failed, stats.dropped, stats.flows, stats.flows_refused
    )
}

/// Escape a Prometheus label value: backslash, quote, newline.
pub(super) fn escape_metric_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
