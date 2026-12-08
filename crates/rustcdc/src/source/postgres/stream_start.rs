use std::time::Duration;

use crate::{
    core::{Error, Offset, Result},
    source::{Source, StreamHandle},
};

use super::decoder::LivePgOutputMessageProvider;
use super::parser::{SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE, classify_slot_failure};
use super::streaming::StreamingPgOutputProvider;
use super::wire::{OpenError, ServerError};
use super::{
    PostgresConnection, PostgresStream, PostgresStreamHandle, StreamState, WalTransport,
    decode_stream_resume_lsn, query_current_wal_lsn, reconcile_stream_resume_lsn_with_retry,
};

pub(super) async fn start_postgres_stream(
    connection: &mut PostgresConnection,
    resume_from: Option<&dyn Offset>,
) -> Result<Box<dyn StreamHandle>> {
    let client = {
        let state = connection.state.lock().await;
        state.client.clone().ok_or_else(|| {
            Error::StateError("postgres connection must be established before stream".into())
        })?
    };

    // Read before `client` can be moved into the SqlPeek provider below. One query per stream
    // start, not per relation: pgoutput cannot report a primary key under REPLICA IDENTITY FULL,
    // and the alternative — treating its all-columns-flagged identity as the key — keys a row by
    // its entire contents.
    let catalog_primary_keys =
        super::query::query_publication_primary_keys(&client, &connection.config.publication_name)
            .await?;

    // pgoutput says nothing about nullability, so the shape takes it from the catalog: read
    // here for every published table, and again for a table whose RELATION changes.
    let catalog_columns =
        super::query::query_publication_column_types(&client, &connection.config.publication_name)
            .await?;

    let mut stream = PostgresStream {
        slot_name: connection.config.replication_slot_name.clone(),
        publication_name: connection.config.publication_name.clone(),
        lsn_position: 0,
        replication_status: StreamState::Starting,
    };

    let mut resume_within = None;
    if let Some(offset) = resume_from {
        let (lsn, within) =
            decode_stream_resume_lsn(connection.source_type(), &stream.slot_name, offset)?;
        stream.lsn_position = lsn;
        resume_within = within;

        // Reconciling a checkpoint that sits ahead of the slot's `confirmed_flush_lsn` is a
        // SQL-peek concern only, and doing it under streaming replication is both
        // unnecessary and unsafe:
        //
        // * Unnecessary, because `START_REPLICATION ... <lsn>` takes the resume position
        //   directly. The server begins there and the slot's `confirmed_flush_lsn` catches
        //   up on the first Standby Status Update. Under SQL peek there is no such
        //   parameter — the slot position *is* the resume position — so a checkpoint ahead
        //   of it has to be repaired before the first poll or the same events replay.
        // * Unsafe, because the repair is `pg_replication_slot_advance`, which PostgreSQL
        //   refuses on a slot an active walsender holds. A reconnect that races the old
        //   walsender's teardown would fail startup on a slot that is about to be free.
        if matches!(connection.config.wal_transport, WalTransport::SqlPeek) {
            stream.lsn_position = reconcile_stream_resume_lsn_with_retry(
                &client,
                stream.lsn_position,
                &stream.slot_name,
                5,
                Duration::from_millis(250),
            )
            .await?;
        }
    } else {
        stream.lsn_position = query_current_wal_lsn(&client).await?;
    }

    stream.replication_status = StreamState::Streaming;
    {
        let mut state = connection.state.lock().await;
        state.stream_start_watermark = Some(stream.lsn_position);
    }
    // When resuming from a checkpoint the checkpoint LSN is the last durably
    // confirmed WAL position, so it is the correct lower bound for skip-guard.
    // When starting fresh (no checkpoint) stream.lsn_position was set to
    // query_current_wal_lsn() — a value HIGHER than the slot's current
    // confirmed_flush_lsn.  If we pass that high value as confirmed_lsn, every
    // confirm_lsn call for historical events (which have lower LSNs) hits the
    // `lsn <= self.confirmed_lsn` guard and returns without advancing the slot,
    // causing an infinite replay loop.  Use 0 on fresh start so the slot is
    // advanced as historical batches are acknowledged.
    let initial_confirmed_lsn = if resume_from.is_some() {
        stream.lsn_position
    } else {
        0
    };
    // Where the stream itself starts, which is where a transaction's earlier events may
    // resume from. With a checkpoint that is the checkpoint. Without one, `lsn_position` is
    // the WAL head (kept as the snapshot watermark above), but the stream starts at the
    // slot's `confirmed_flush_lsn`: a transaction the slot already holds commits between the
    // two, and resuming from the head would skip its undelivered rows.
    let resume_floor = if resume_from.is_some() {
        stream.lsn_position
    } else {
        super::query_slot_confirmed_lsn(&client, &stream.slot_name).await?
    };
    // Cloned before the SqlPeek branch can move `client` into the provider. Under that
    // transport the reselect shares the provider's connection rather than opening a second
    // one; under streaming replication the WAL has its own socket and this is the only
    // ordinary SQL client there is.
    let reselect_client = connection
        .config
        .reselect_unavailable_columns
        .then(|| client.clone());
    let relation_catalog = super::relation_catalog::ClientRelationCatalog(client.clone());

    let provider: Box<dyn super::decoder::PgOutputMessageProvider> =
        match connection.config.wal_transport {
            WalTransport::StreamingReplication => {
                match StreamingPgOutputProvider::connect(
                    &connection.config,
                    initial_confirmed_lsn,
                    client.clone(),
                )
                .await
                {
                    Ok(provider) => Box::new(provider),
                    Err(OpenError::Refused(refusal)) => {
                        return Err(classify_refusal(&client, &stream.slot_name, refusal).await);
                    }
                    Err(other) => return Err(other.into_error()),
                }
            }
            WalTransport::SqlPeek => {
                // Loud on purpose: this transport re-reads WAL from the slot's
                // `restart_lsn` on every poll, so its cost grows with the source's
                // longest-running transaction rather than staying constant. It is the
                // right answer only when the environment cannot grant a replication
                // connection, and an operator who did not choose it deliberately should
                // find out from the log rather than from a latency graph.
                tracing::warn!(
                    target: "rustcdc::source::postgres",
                    slot = %stream.slot_name,
                    "postgres WAL transport is SqlPeek (pg_logical_slot_peek_binary_changes). \
                     Every poll re-decodes from the slot's restart_lsn, so one long-running \
                     transaction on the source makes each poll re-read the WAL gap to \
                     confirmed_flush_lsn. Prefer WalTransport::StreamingReplication unless \
                     the role lacks the REPLICATION attribute or the connection cannot be \
                     direct.",
                );
                Box::new(LivePgOutputMessageProvider {
                    client,
                    slot_name: stream.slot_name.clone(),
                    publication_name: stream.publication_name.clone(),
                    confirmed_lsn: initial_confirmed_lsn,
                    capture_logical_messages: connection.config.capture_logical_messages,
                    local_origin_only: connection.config.origin == super::PostgresOrigin::None,
                    transaction_buffer_bytes: connection.config.transaction_buffer_bytes,
                })
            }
        };
    Ok(Box::new(
        PostgresStreamHandle::new(
            connection.source_type().to_string(),
            stream,
            provider,
            connection.max_events_per_poll,
            connection.stream_poll_interval_ms,
            connection.slot_idle_advance_interval_ms,
            connection.config.table_include_list.clone(),
            connection.config.table_exclude_list.clone(),
            catalog_primary_keys,
            catalog_columns,
            reselect_client,
        )
        .with_resume_floor(resume_floor)
        .with_transaction_buffer(connection.config.transaction_buffer_bytes)
        .with_resume_within(
            resume_within,
            connection.config.capture_filter_fingerprint(),
        )
        .with_slot_state_sample_interval_ms(connection.config.slot_state_sample_interval_ms)
        .with_relation_catalog(Box::new(relation_catalog)),
    ))
}

/// The error for a refused `START_REPLICATION`: an invalidated slot when the slot's own
/// state confirms it, otherwise the server's refusal as it was.
async fn classify_refusal(
    client: &tokio_postgres::Client,
    slot_name: &str,
    refusal: ServerError,
) -> Error {
    let slot_state = if refusal.code.as_deref() == Some(SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE) {
        super::query::query_slot_state(client, slot_name)
            .await
            .ok()
            .flatten()
    } else {
        None
    };
    classify_slot_failure(slot_name, refusal.code.as_deref(), slot_state.as_ref())
        .unwrap_or_else(|| OpenError::Refused(refusal).into_error())
}
