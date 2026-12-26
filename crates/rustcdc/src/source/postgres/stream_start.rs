use std::time::Duration;

use crate::{
    core::{Error, Offset, Result},
    source::{Source, StreamHandle},
};

use super::decoder::LivePgOutputMessageProvider;
use super::parser::{
    SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE, classify_slot_failure, format_pg_lsn,
};
use super::pg_error::PgError;
use super::streaming::StreamingPgOutputProvider;
use super::wire::{OpenError, ServerError};
use super::{
    PostgresConnection, PostgresStream, PostgresStreamHandle, StreamState, WalTransport,
    decode_stream_resume_lsn, reconcile_stream_resume_lsn_with_retry,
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
        refuse_missing_history(connection, &client, lsn).await?;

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
        // The slot, not the WAL head: what it holds between the two is delivered first, and a
        // checkpoint taken before that must not skip it.
        stream.lsn_position = super::query_slot_confirmed_lsn(&client, &stream.slot_name).await?;
        connection.state.lock().await.slot_created = false;
    }

    stream.replication_status = StreamState::Streaming;
    {
        let mut state = connection.state.lock().await;
        state.stream_start_watermark = Some(stream.lsn_position);
    }
    // Cloned before the SqlPeek branch can move `client` into the provider. Under that
    // transport the reselect shares the provider's connection rather than opening a second
    // one; under streaming replication the WAL has its own socket and this is the only
    // ordinary SQL client there is.
    let reselect_client = connection
        .config
        .reselect_unavailable_columns
        .then(|| client.clone());
    let relation_catalog = super::relation_catalog::ClientRelationCatalog(client.clone());
    let wal_identity = super::query::query_wal_identity(&client).await;

    let provider: Box<dyn super::decoder::PgOutputMessageProvider> =
        match connection.config.wal_transport {
            WalTransport::StreamingReplication => {
                match StreamingPgOutputProvider::connect(
                    &connection.config,
                    stream.lsn_position,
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
                    confirmed_lsn: stream.lsn_position,
                    delivered_end: 0,
                    capture_logical_messages: connection.config.capture_logical_messages,
                    local_origin_only: connection.config.origin == super::PostgresOrigin::None,
                    transaction_buffer_bytes: connection.config.transaction_buffer_bytes,
                })
            }
        };
    let mut handle = PostgresStreamHandle::new(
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
    .with_transaction_buffer(connection.config.transaction_buffer_bytes)
    .with_resume_within(
        resume_within,
        connection.config.capture_filter_fingerprint(),
    )
    .with_wal_identity(wal_identity)
    .with_slot_state_sample_interval_ms(connection.config.slot_state_sample_interval_ms)
    .with_relation_catalog(Box::new(relation_catalog));
    // The first reading is what every later one is compared with.
    handle.check_publication_coverage().await?;
    Ok(Box::new(handle))
}

/// Refuse a checkpoint whose following changes this server or this slot cannot have.
///
/// PostgreSQL accepts both cases and skips: a slot created after the checkpoint starts at its own
/// position, and a server restored to before it sends nothing until its WAL has passed it.
pub(super) async fn refuse_missing_history(
    connection: &PostgresConnection,
    client: &tokio_postgres::Client,
    checkpoint: u64,
) -> Result<()> {
    let slot_name = &connection.config.replication_slot_name;
    let (confirmed, wal_end) = super::query::query_slot_and_wal_end(client, slot_name).await?;
    // Taken: from here on the slot is in use, and moves past its checkpoint on its own.
    let slot_created = std::mem::take(&mut connection.state.lock().await.slot_created);
    let Some(problem) = missing_history(checkpoint, confirmed, wal_end, slot_created) else {
        return Ok(());
    };
    let mut message = format!(
        "postgres cannot resume slot '{slot_name}' from checkpoint {}: {problem}. Reconcile the \
         checkpoint, the source and the destination, then take a new snapshot",
        format_pg_lsn(checkpoint)
    );
    if slot_created {
        // Left in place, it would pass for the original slot on the next start.
        if let Err(error) = client
            .execute(
                "SELECT pg_catalog.pg_drop_replication_slot($1)",
                &[slot_name],
            )
            .await
        {
            message.push_str(&format!(
                ". Drop the slot before any restart; dropping it here failed: {}",
                PgError::from(error)
            ));
        }
    }
    Err(Error::Unrecoverable(message))
}

fn missing_history(
    checkpoint: u64,
    confirmed: u64,
    wal_end: u64,
    slot_created: bool,
) -> Option<String> {
    if checkpoint > wal_end {
        return Some(format!(
            "the server's WAL ends at {}, before it. The server was restored to an earlier point \
             or is a different one",
            format_pg_lsn(wal_end)
        ));
    }
    (slot_created && checkpoint < confirmed).then(|| {
        format!(
            "the slot did not exist and was created just now at {}, so the changes between are \
             gone",
            format_pg_lsn(confirmed)
        )
    })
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

#[cfg(test)]
mod tests {
    use super::missing_history;

    #[test]
    fn a_checkpoint_past_the_end_of_the_wal_is_refused() {
        let problem = missing_history(0x300, 0x100, 0x200, false).expect("must be refused");
        assert!(problem.contains("0/00000200"), "{problem}");
        assert_eq!(missing_history(0x200, 0x100, 0x200, false), None);
    }

    #[test]
    fn a_checkpoint_older_than_a_slot_created_for_it_is_refused() {
        assert!(missing_history(0x100, 0x180, 0x200, true).is_some());
        // The handoff from a snapshot taken on the new slot.
        assert_eq!(missing_history(0x180, 0x180, 0x200, true), None);
        // An existing slot moves past its checkpoint on its own while idle.
        assert_eq!(missing_history(0x100, 0x180, 0x200, false), None);
    }
}
