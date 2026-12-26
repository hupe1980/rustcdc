//! [`PgOutputMessageProvider`] over the streaming replication protocol.
//!
//! This is the default WAL transport. It supplies raw pgoutput bytes exactly as the
//! SQL-peek transport does, so everything downstream — the decoder, event construction,
//! table filtering, the snapshot handoff, checkpointing — is shared and untouched.
//!
//! Because rustcdc owns the wire client ([`super::wire`]), the pgoutput payload arrives
//! byte-for-byte as the server produced it. The one exception is a transaction the server
//! streams under v2: [`StreamAssembler`] holds it and hands it on at its commit as the v1
//! bytes it is made of, so the decoder still cannot disagree between the two transports.

use crate::source::POLL_BYTES;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio_postgres::Client;

use crate::core::Result;

use super::decoder::{PgOutputMessageProvider, PgOutputXLogData, PollOutcome};
use super::stream_assembly::{
    Assembled, OpenStreamSummary, StreamAssembler, StreamBufferTotals, probe_spill_directory,
};
use super::wire::{
    OpenError, PgOutputProtocol, ReplicationParams, ReplicationStream, SharedStream, WalMessage,
};

/// A committed streamed transaction being handed on, a poll's worth at a time.
type Replay = Box<dyn Iterator<Item = Result<PgOutputXLogData>> + Send + Sync>;

enum Ready {
    Message(PgOutputXLogData),
    Replay(Replay),
}

/// Reads the WAL stream over `START_REPLICATION ... LOGICAL`.
pub(super) struct StreamingPgOutputProvider {
    stream: SharedStream,
    slot_name: String,
    /// Most recent server-side end-of-WAL, learned from keepalives and data messages.
    ///
    /// This is what makes lag reporting free: the server volunteers its write position on
    /// every keepalive, so there is no `pg_current_wal_lsn()` query to run.
    server_wal_end: u64,
    /// The connection's ordinary SQL client, shared rather than opened anew. The replication
    /// socket cannot run a catalogue query, and the slot's `wal_status` is only in one.
    state_client: Arc<Client>,
    /// Present when v2 was negotiated.
    assembler: Option<StreamAssembler>,
    /// What the assembler released, not yet handed on.
    ready: VecDeque<Ready>,
    /// What a poll has read so far. Kept here, so a poll dropped between two reads loses nothing.
    read: Vec<PgOutputXLogData>,
}

impl StreamingPgOutputProvider {
    /// Open a replication stream, resuming from `start_lsn`.
    ///
    /// A `start_lsn` of zero asks the server to resume from the slot's own
    /// `confirmed_flush_lsn`, which is correct for a stream with no checkpoint: the slot,
    /// not the connector, is the authority on where an unresumed stream begins.
    pub(super) async fn connect(
        config: &super::PostgresSourceConfig,
        start_lsn: u64,
        state_client: Arc<Client>,
    ) -> std::result::Result<Self, OpenError> {
        // `resolve`, not `expose_secret`: a deferred secret (provider or callback) must be
        // fetched rather than rejected, because that is how AWS IAM database auth supplies a
        // short-lived token. This runs on every reconnect, so each new replication
        // connection gets a freshly minted one.
        let password = config.password.resolve()?;

        let stream = ReplicationStream::connect(ReplicationParams {
            host: &config.host,
            port: config.port,
            user: &config.user,
            password: &password,
            database: &config.database,
            slot_name: &config.replication_slot_name,
            publication_name: &config.publication_name,
            transport: &config.transport,
            start_lsn,
            connect_timeout: Duration::from_secs(config.conn_timeout_secs),
            capture_logical_messages: config.capture_logical_messages,
            local_origin_only: config.origin == super::PostgresOrigin::None,
            stream_in_progress: config.stream_in_progress_transactions,
        })
        .await?;

        let protocol = stream.protocol();
        let assembler = if protocol == PgOutputProtocol::StreamingV2 {
            let directory = config.stream_spill_directory();
            probe_spill_directory(&directory)?;
            Some(StreamAssembler::new(
                config.stream_buffer_memory_bytes,
                directory,
            ))
        } else {
            None
        };
        match protocol {
            PgOutputProtocol::StreamingV2 => tracing::info!(
                target: "rustcdc::source::postgres",
                slot = %config.replication_slot_name,
                "pgoutput v2: large transactions stream while they run; rows are released at commit",
            ),
            PgOutputProtocol::V1Disabled => tracing::info!(
                target: "rustcdc::source::postgres",
                slot = %config.replication_slot_name,
                "pgoutput v1: stream_in_progress_transactions = false",
            ),
            PgOutputProtocol::V1Server(major) => tracing::info!(
                target: "rustcdc::source::postgres",
                slot = %config.replication_slot_name,
                server_major = ?major,
                "pgoutput v1: streaming in-progress transactions needs PostgreSQL 14 or later",
            ),
        }

        Ok(Self {
            stream: stream.share(),
            slot_name: config.replication_slot_name.clone(),
            server_wal_end: start_lsn,
            state_client,
            assembler,
            ready: VecDeque::new(),
            read: Vec::new(),
        })
    }

    /// Up to `max` released messages and about [`POLL_BYTES`], expanding a committed stream lazily.
    fn take_ready(&mut self, max: usize) -> Result<Vec<PgOutputXLogData>> {
        let mut out: Vec<PgOutputXLogData> = Vec::new();
        let mut bytes = 0;
        while out.len() < max && bytes < POLL_BYTES {
            let taken = out.len();
            match self.ready.front_mut() {
                None => break,
                Some(Ready::Message(_)) => {
                    let Some(Ready::Message(message)) = self.ready.pop_front() else {
                        unreachable!("matched above")
                    };
                    out.push(message);
                }
                Some(Ready::Replay(replay)) => match replay.next() {
                    Some(message) => out.push(message?),
                    None => {
                        self.ready.pop_front();
                    }
                },
            }
            bytes += out[taken..]
                .iter()
                .map(|item| item.data.len())
                .sum::<usize>();
        }
        Ok(out)
    }

    async fn read_wal(
        &mut self,
        max_messages: usize,
        deadline: tokio::time::Instant,
    ) -> Result<Vec<PgOutputXLogData>> {
        let mut stream = self.stream.lock().await;
        read_arrived(
            &mut stream,
            &mut self.read,
            &mut self.server_wal_end,
            max_messages,
            deadline,
        )
        .await?;
        Ok(std::mem::take(&mut self.read))
    }
}

/// Wait up to the budget for the first record, then add what has already arrived to `read`, up to
/// `max_messages` and about [`POLL_BYTES`].
///
/// Both limits matter: the message count bounds how long the batch takes to deliver, the
/// bytes what a batch of large rows holds in memory.
pub(super) async fn read_arrived(
    stream: &mut ReplicationStream,
    read: &mut Vec<PgOutputXLogData>,
    server_wal_end: &mut u64,
    max_messages: usize,
    deadline: tokio::time::Instant,
) -> Result<()> {
    let mut bytes: usize = read.iter().map(|item| item.data.len()).sum();
    while read.len() < max_messages && bytes < POLL_BYTES {
        // Waiting the full budget once data has arrived would make every record wait for
        // the last one, turning a push transport back into a polling one.
        let remaining = if read.is_empty() {
            deadline.saturating_duration_since(tokio::time::Instant::now())
        } else {
            Duration::ZERO
        };
        match stream.recv(remaining).await? {
            // Nothing more without blocking. On an empty batch the budget is simply
            // spent — unlike a peek timeout this is never backlog pressure, so it cannot
            // be mistaken for an idle slot.
            None => break,
            // `max`, because `wal_end` is zero on a mid-transaction record.
            Some(WalMessage::XLogData {
                wal_start,
                wal_end,
                data,
            }) => {
                *server_wal_end = (*server_wal_end).max(wal_end);
                bytes += data.len();
                read.push(PgOutputXLogData {
                    lsn: wal_start,
                    data,
                });
            }
            // A keepalive is not data: returning on one would make every heartbeat look
            // like a completed poll. Keep waiting out the budget.
            Some(WalMessage::Keepalive { wal_end }) => {
                *server_wal_end = (*server_wal_end).max(wal_end);
            }
        }
    }
    Ok(())
}

#[async_trait]
impl PgOutputMessageProvider for StreamingPgOutputProvider {
    async fn poll_xlog_data(
        &mut self,
        max_messages: usize,
        poll_timeout: Duration,
    ) -> Result<PollOutcome> {
        let deadline = tokio::time::Instant::now() + poll_timeout;
        let max = max_messages.max(1);
        loop {
            let ready = self.take_ready(max)?;
            if !ready.is_empty() {
                return Ok(PollOutcome::Data(ready));
            }
            let read = self.read_wal(max, deadline).await?;
            let Some(assembler) = self.assembler.as_mut() else {
                return Ok(PollOutcome::Data(read));
            };
            let budget_spent = read.is_empty();
            for item in assembler.feed(read)? {
                self.ready.push_back(match item {
                    Assembled::Message(message) => Ready::Message(message),
                    Assembled::Committed(stream) => {
                        let begin = stream.begin();
                        let commit = stream.commit();
                        Ready::Replay(Box::new(
                            std::iter::once(Ok(begin))
                                .chain(stream.messages()?)
                                .chain(std::iter::once(Ok(commit))),
                        ))
                    }
                });
            }
            // A poll that read only stream blocks has nothing to hand on yet; keep reading
            // until the budget is spent rather than report an empty poll, which the caller
            // would wait out as an idle one.
            if budget_spent || tokio::time::Instant::now() >= deadline {
                return Ok(PollOutcome::Data(self.take_ready(max)?));
            }
        }
    }

    fn waits_for_data(&self) -> bool {
        // Blocks on the socket, so the caller must pass its real budget. See the trait docs.
        true
    }

    async fn confirm_lsn(&mut self, lsn: u64) -> Result<()> {
        // Reported immediately on advance rather than deferred to the status interval:
        // `confirmed_flush_lsn` is what releases WAL, and a process exiting right after a
        // commit would otherwise never report it. The cost is a 34-byte write per committed
        // batch — the peek transport spent a whole `pg_replication_slot_advance` query here.
        let mut stream = self.stream.lock().await;
        let advanced = lsn > stream.applied_lsn();
        stream.set_applied_lsn(lsn);
        if advanced {
            stream.send_status_update(false).await?;
        }
        Ok(())
    }

    async fn measure_slot_lag(&mut self) -> Result<Option<u64>> {
        // Free: the server's write position arrives on every keepalive and XLogData
        // header, so lag is the gap to what we have confirmed. No query, no slot mutation,
        // and therefore safe to sample while the pipeline is behind.
        let applied = self.stream.lock().await.applied_lsn();
        Ok(Some(self.server_wal_end.saturating_sub(applied)))
    }

    async fn sample_slot_state(&mut self) -> Result<Option<super::parser::SlotState>> {
        super::query::query_slot_state(&self.state_client, &self.slot_name).await
    }

    fn streamed_transactions(&self) -> Option<crate::core::StreamedTransactions> {
        let assembler = self.assembler.as_ref()?;
        let StreamBufferTotals {
            open,
            memory_bytes,
            spilled_bytes,
        } = assembler.totals();
        let largest = assembler.open_transaction().map(
            |OpenStreamSummary {
                 xid,
                 changes,
                 bytes,
                 spilled,
                 started_at,
             }| {
                let started_at_ms = started_at
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |since| since.as_millis() as u64);
                crate::core::OpenTransaction::new(
                    u64::from(xid),
                    changes,
                    bytes,
                    spilled,
                    started_at_ms,
                )
            },
        );
        Some(crate::core::StreamedTransactions::new(
            open,
            memory_bytes,
            spilled_bytes,
            largest,
        ))
    }

    async fn idle_advance(&mut self) -> Result<u64> {
        // Called only when nothing has been delivered for the idle interval, so there is no
        // unacknowledged work and the server's own write position is safe to confirm.
        // Without this a slot on a quiet database pins WAL forever.
        let mut stream = self.stream.lock().await;
        let applied = stream.applied_lsn();
        let lag = self.server_wal_end.saturating_sub(applied);

        if self.server_wal_end > applied {
            stream.set_applied_lsn(self.server_wal_end);
            // Sent immediately rather than left for the next interval: the point of an idle
            // advance is to release WAL now, and on a quiet stream there may be no further
            // traffic to piggyback on for another status period.
            stream.send_status_update(false).await?;
            tracing::debug!(
                target: "rustcdc::source::postgres",
                slot = %self.slot_name,
                lsn = self.server_wal_end,
                lag_bytes = lag,
                "postgres replication slot advanced during idle period",
            );
        }

        Ok(lag)
    }
}
