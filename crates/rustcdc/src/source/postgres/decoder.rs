//! pgoutput binary protocol decoder.
//!
//! This module contains all type definitions and decode functions for the PostgreSQL
//! logical replication pgoutput protocol.  It is intentionally kept free of any
//! connection-management or snapshot logic so that it can be read and tested in isolation.

use super::pg_error::PgError;
use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use tokio_postgres::Client;

use crate::core::{Error, Result};

use super::parser;

// ─── pgoutput wire types ────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PgColumn {
    pub(super) name: String,
    pub(super) flags: u8,
    pub(super) type_oid: u32,
    pub(super) type_modifier: i32,
}

impl PgColumn {
    pub(super) fn is_key(&self) -> bool {
        (self.flags & 0x01) != 0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PgValue {
    Null,
    Unchanged,
    Text(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PgRelation {
    pub(super) oid: u32,
    pub(super) namespace: String,
    pub(super) name: String,
    pub(super) replica_identity: u8,
    pub(super) columns: Vec<PgColumn>,
}

/// BEGIN message — marks the start of a transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PgBegin {
    /// Final LSN of the transaction (the commit LSN).
    pub(super) final_lsn: u64,
    /// Commit timestamp in microseconds since the PostgreSQL epoch (2000-01-01 UTC).
    pub(super) commit_timestamp_us: i64,
    /// Transaction XID.
    pub(super) xid: u32,
}

/// COMMIT message — marks the end of a successfully committed transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PgCommit {
    /// LSN immediately after the commit record (next WAL position).
    pub(super) end_lsn: u64,
    /// Commit timestamp in microseconds since the PostgreSQL epoch.
    pub(super) commit_timestamp_us: i64,
}

/// INSERT message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PgInsert {
    pub(super) relation_oid: u32,
    pub(super) new_tuple: Vec<PgValue>,
}

/// UPDATE message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PgUpdate {
    pub(super) relation_oid: u32,
    /// Key-only old tuple (present when replica identity = DEFAULT and key columns changed).
    pub(super) key_tuple: Option<Vec<PgValue>>,
    /// Full old tuple (present when replica identity = FULL).
    pub(super) old_tuple: Option<Vec<PgValue>>,
    pub(super) new_tuple: Vec<PgValue>,
}

/// DELETE message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PgDelete {
    pub(super) relation_oid: u32,
    /// Key-only old tuple (replica identity = DEFAULT/INDEX).
    pub(super) key_tuple: Option<Vec<PgValue>>,
    /// Full old tuple (replica identity = FULL).
    pub(super) old_tuple: Option<Vec<PgValue>>,
}

/// TRUNCATE message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PgTruncate {
    pub(super) relation_oids: Vec<u32>,
}

/// Logical decoding message — what `pg_logical_emit_message()` wrote into the WAL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PgLogicalMessage {
    /// `true` when the message was emitted transactionally.
    ///
    /// A **non**-transactional message is written to the log immediately and is decoded
    /// even if the surrounding transaction later aborts. The flag is carried rather than
    /// acted on here: "this may describe work that was rolled back" is a fact about the
    /// message that only the consumer can weigh.
    pub(super) transactional: bool,
    /// The message's own LSN, which is *not* the transaction's commit LSN.
    pub(super) lsn: u64,
    /// Application-chosen namespace for the message.
    pub(super) prefix: String,
    /// Application-chosen bytes. pgoutput says nothing about their encoding.
    pub(super) content: Vec<u8>,
}

/// A decoded pgoutput protocol message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PgOutputMessage {
    Begin(PgBegin),
    Commit(PgCommit),
    Relation(PgRelation),
    Insert(PgInsert),
    Update(PgUpdate),
    Delete(PgDelete),
    Truncate(PgTruncate),
    LogicalMessage(PgLogicalMessage),
    /// Message type not handled by this decoder (Origin, Type, etc.).
    Unknown(u8),
}

// ─── Pgoutput binary decoder ─────────────────────────────────────────────────

/// Cursor over a byte slice for sequential big-endian decoding.
pub(super) struct BytesCursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> BytesCursor<'a> {
    pub(super) fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub(super) fn read_u8(&mut self) -> Result<u8> {
        self.data
            .get(self.pos)
            .ok_or_else(|| {
                Error::SourceError("unexpected end of pgoutput message reading u8".into())
            })
            .map(|&b| {
                self.pos += 1;
                b
            })
    }

    pub(super) fn read_u16_be(&mut self) -> Result<u16> {
        let b = self.read_n_bytes(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    pub(super) fn read_u32_be(&mut self) -> Result<u32> {
        let b = self.read_n_bytes(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub(super) fn read_i32_be(&mut self) -> Result<i32> {
        let b = self.read_n_bytes(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub(super) fn read_u64_be(&mut self) -> Result<u64> {
        let b = self.read_n_bytes(8)?;
        Ok(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    pub(super) fn read_i64_be(&mut self) -> Result<i64> {
        let b = self.read_n_bytes(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    pub(super) fn read_cstring(&mut self) -> Result<String> {
        let start = self.pos;
        while self.pos < self.data.len() && self.data[self.pos] != 0 {
            self.pos += 1;
        }
        if self.pos >= self.data.len() {
            return Err(Error::SourceError(
                "unterminated cstring in pgoutput message".into(),
            ));
        }
        let s = std::str::from_utf8(&self.data[start..self.pos])
            .map_err(|error| {
                Error::SourceError(format!("non-UTF8 cstring in pgoutput message: {error}"))
            })?
            .to_string();
        self.pos += 1;
        Ok(s)
    }

    /// Bytes left in the frame, for bounding allocations against wire-declared counts.
    pub(super) fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    pub(super) fn read_n_bytes(&mut self, n: usize) -> Result<&[u8]> {
        let end = self.pos + n;
        if end > self.data.len() {
            return Err(Error::SourceError(format!(
                "unexpected end of pgoutput message: need {n} bytes at offset {} but only {} remain",
                self.pos,
                self.data.len() - self.pos
            )));
        }
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }
}

pub(super) fn decode_pgoutput_message(data: &[u8]) -> Result<PgOutputMessage> {
    if data.is_empty() {
        return Err(Error::SourceError("empty pgoutput message".into()));
    }
    let mut cur = BytesCursor::new(data);
    match cur.read_u8()? {
        b'B' => Ok(PgOutputMessage::Begin(decode_begin(&mut cur)?)),
        b'C' => Ok(PgOutputMessage::Commit(decode_commit(&mut cur)?)),
        b'R' => Ok(PgOutputMessage::Relation(decode_relation(&mut cur)?)),
        b'I' => Ok(PgOutputMessage::Insert(decode_insert(&mut cur)?)),
        b'U' => Ok(PgOutputMessage::Update(decode_update(&mut cur)?)),
        b'D' => Ok(PgOutputMessage::Delete(decode_delete(&mut cur)?)),
        b'T' => Ok(PgOutputMessage::Truncate(decode_truncate(&mut cur)?)),
        b'M' => Ok(PgOutputMessage::LogicalMessage(decode_logical_message(
            &mut cur,
        )?)),
        other => Ok(PgOutputMessage::Unknown(other)),
    }
}

/// Decode a `Message` (`M`) — a logical decoding message.
///
/// Wire layout under `proto_version '1'`:
///
/// | Field | Type | Note |
/// |---|---|---|
/// | flags | `Int8` | bit 0 set = transactional |
/// | lsn | `Int64` | the message's own LSN |
/// | prefix | `String` | NUL-terminated |
/// | length | `Int32` | content length |
/// | content | `Byten` | opaque application bytes |
///
/// **There is no transaction id here.** pgoutput prefixes an `Xid` only inside a v2 stream
/// block, and the streaming transport strips it before a message reaches this decoder, so
/// reading one would consume the flags byte and misparse every field after it.
///
/// The length is checked against what the frame actually holds before allocating: a
/// declared length is attacker-influenced in the sense that matters here — it comes off the
/// wire — and `Vec::with_capacity` on an unchecked `Int32` is a 2 GB allocation from a
/// corrupt four-byte field.
fn decode_logical_message(cur: &mut BytesCursor) -> Result<PgLogicalMessage> {
    let flags = cur.read_u8()?;
    let lsn = cur.read_u64_be()?;
    let prefix = cur.read_cstring()?;
    let length = cur.read_i32_be()?;
    let length = usize::try_from(length).map_err(|_| {
        Error::SourceError(format!(
            "pgoutput logical message declares a negative content length ({length})"
        ))
    })?;
    if length > cur.remaining() {
        return Err(Error::SourceError(format!(
            "pgoutput logical message declares {length} content bytes but only {} remain in \
             the frame",
            cur.remaining()
        )));
    }
    let content = cur.read_n_bytes(length)?.to_vec();
    Ok(PgLogicalMessage {
        // Bit 0 is the only flag pgoutput defines; the rest are reserved, and treating a
        // reserved bit as "transactional" would be reading meaning into padding.
        transactional: flags & 0x01 != 0,
        lsn,
        prefix,
        content,
    })
}

fn decode_begin(cur: &mut BytesCursor) -> Result<PgBegin> {
    let final_lsn = cur.read_u64_be()?;
    let commit_timestamp_us = cur.read_i64_be()?;
    let xid = cur.read_u32_be()?;
    Ok(PgBegin {
        final_lsn,
        commit_timestamp_us,
        xid,
    })
}

fn decode_commit(cur: &mut BytesCursor) -> Result<PgCommit> {
    // Flags, which are unused, and the commit record's own LSN, which `BEGIN` carried.
    cur.read_n_bytes(9)?;
    let end_lsn = cur.read_u64_be()?;
    let commit_timestamp_us = cur.read_i64_be()?;
    Ok(PgCommit {
        end_lsn,
        commit_timestamp_us,
    })
}

fn decode_relation(cur: &mut BytesCursor) -> Result<PgRelation> {
    let oid = cur.read_u32_be()?;
    let namespace = cur.read_cstring()?;
    let name = cur.read_cstring()?;
    let replica_identity = cur.read_u8()?;
    let ncols = cur.read_u16_be()?;
    let mut columns = Vec::with_capacity(ncols as usize);
    for _ in 0..ncols {
        let flags = cur.read_u8()?;
        let name = cur.read_cstring()?;
        let type_oid = cur.read_u32_be()?;
        let type_modifier = cur.read_i32_be()?;
        columns.push(PgColumn {
            name,
            flags,
            type_oid,
            type_modifier,
        });
    }
    Ok(PgRelation {
        oid,
        namespace,
        name,
        replica_identity,
        columns,
    })
}

fn decode_insert(cur: &mut BytesCursor) -> Result<PgInsert> {
    let relation_oid = cur.read_u32_be()?;
    let marker = cur.read_u8()?;
    if marker != b'N' {
        return Err(Error::SourceError(format!(
            "expected 'N' marker in INSERT message, got {marker:#x}"
        )));
    }
    let new_tuple = decode_tuple_data(cur)?;
    Ok(PgInsert {
        relation_oid,
        new_tuple,
    })
}

fn decode_update(cur: &mut BytesCursor) -> Result<PgUpdate> {
    let relation_oid = cur.read_u32_be()?;
    let marker = cur.read_u8()?;
    let (key_tuple, old_tuple, new_tuple) = match marker {
        b'K' => {
            let key = decode_tuple_data(cur)?;
            let next = cur.read_u8()?;
            if next != b'N' {
                return Err(Error::SourceError(format!(
                    "expected 'N' after key tuple in UPDATE, got {next:#x}"
                )));
            }
            let new = decode_tuple_data(cur)?;
            (Some(key), None, new)
        }
        b'O' => {
            let old = decode_tuple_data(cur)?;
            let next = cur.read_u8()?;
            if next != b'N' {
                return Err(Error::SourceError(format!(
                    "expected 'N' after old tuple in UPDATE, got {next:#x}"
                )));
            }
            let new = decode_tuple_data(cur)?;
            (None, Some(old), new)
        }
        b'N' => {
            let new = decode_tuple_data(cur)?;
            (None, None, new)
        }
        other => {
            return Err(Error::SourceError(format!(
                "unknown UPDATE marker: {other:#x}"
            )));
        }
    };
    Ok(PgUpdate {
        relation_oid,
        key_tuple,
        old_tuple,
        new_tuple,
    })
}

fn decode_delete(cur: &mut BytesCursor) -> Result<PgDelete> {
    let relation_oid = cur.read_u32_be()?;
    let marker = cur.read_u8()?;
    let (key_tuple, old_tuple) = match marker {
        b'K' => (Some(decode_tuple_data(cur)?), None),
        b'O' => (None, Some(decode_tuple_data(cur)?)),
        other => {
            return Err(Error::SourceError(format!(
                "unknown DELETE marker: {other:#x}"
            )));
        }
    };
    Ok(PgDelete {
        relation_oid,
        key_tuple,
        old_tuple,
    })
}

fn decode_truncate(cur: &mut BytesCursor) -> Result<PgTruncate> {
    let num_rels = usize::try_from(cur.read_u32_be()?).unwrap_or(0);
    // CASCADE and RESTART IDENTITY: every truncated table is listed either way.
    cur.read_u8()?;
    // Reserve against what the frame can actually contain, not against the declared
    // count. The count is a `u32` read off the wire, and every relation costs four
    // bytes, so a desynchronised or corrupt frame declaring 4 billion relations asked
    // for a 16 GB allocation — an abort rather than the decode error the loop below
    // would have produced a moment later.
    let mut relation_oids = Vec::with_capacity(num_rels.min(cur.remaining() / 4));
    for _ in 0..num_rels {
        relation_oids.push(cur.read_u32_be()?);
    }
    Ok(PgTruncate { relation_oids })
}

pub(super) fn decode_tuple_data(cur: &mut BytesCursor) -> Result<Vec<PgValue>> {
    let num_cols = usize::from(cur.read_u16_be()?);
    let mut values = Vec::with_capacity(num_cols);
    for _ in 0..num_cols {
        let datum_kind = cur.read_u8()?;
        let value = match datum_kind {
            b'n' => PgValue::Null,
            b'u' => PgValue::Unchanged,
            b't' => {
                let len = usize::try_from(cur.read_i32_be()?).map_err(|_| {
                    Error::SourceError("negative text datum length in pgoutput tuple".into())
                })?;
                let bytes = cur.read_n_bytes(len)?;
                let text = std::str::from_utf8(bytes)
                    .map_err(|error| {
                        Error::SourceError(format!(
                            "non-UTF8 text datum in pgoutput tuple: {error}"
                        ))
                    })?
                    .to_string();
                PgValue::Text(text)
            }
            b'b' => {
                // Binary datum (pgoutput v2+): hex-encode for safe transport.
                let len = usize::try_from(cur.read_i32_be()?).map_err(|_| {
                    Error::SourceError("negative binary datum length in pgoutput tuple".into())
                })?;
                let bytes = cur.read_n_bytes(len)?;
                let hex = bytes
                    .iter()
                    .fold(String::with_capacity(len * 2 + 2), |mut acc, b| {
                        use std::fmt::Write;
                        let _ = write!(acc, "{b:02x}");
                        acc
                    });
                PgValue::Text(format!("\\x{hex}"))
            }
            other => {
                return Err(Error::SourceError(format!(
                    "unknown datum kind {other:#x} in pgoutput tuple"
                )));
            }
        };
        values.push(value);
    }
    Ok(values)
}

// ─── Streaming provider ──────────────────────────────────────────────────────

#[derive(Debug)]
pub(super) struct PgOutputXLogData {
    pub(super) lsn: u64,
    pub(super) data: Bytes,
}

/// Result of a single WAL poll.
///
/// The distinction between [`PollOutcome::Data`] with an empty vector and
/// [`PollOutcome::TimedOut`] is load-bearing: an empty batch means the slot is
/// genuinely caught up and it is safe to advance it during idle periods, whereas a
/// timed-out poll means there is *more* backlog than could be decoded. Collapsing
/// the two lets an idle-advance discard un-consumed WAL.
#[derive(Debug)]
pub(super) enum PollOutcome {
    /// The poll completed. The vector may be empty, which means the slot is caught up.
    Data(Vec<PgOutputXLogData>),
    /// The poll exceeded its time budget before the server finished decoding.
    /// The slot must **not** be treated as idle.
    TimedOut,
    /// The slot answered with nothing but what it was asked to confirm already. It holds
    /// unconfirmed changes, so it must **not** be treated as idle either.
    Unconfirmed,
}

impl PollOutcome {
    /// Whether the slot is provably caught up — i.e. a completed poll with no rows.
    pub(super) fn is_caught_up(&self) -> bool {
        matches!(self, Self::Data(rows) if rows.is_empty())
    }

    /// Consume into the decoded rows, discarding the timeout distinction.
    pub(super) fn into_rows(self) -> Vec<PgOutputXLogData> {
        match self {
            Self::Data(rows) => rows,
            Self::TimedOut | Self::Unconfirmed => Vec::new(),
        }
    }
}

#[async_trait]
pub(super) trait PgOutputMessageProvider: Send + Sync {
    /// Poll for up to `max_messages` decoded WAL rows.
    ///
    /// The implementation **must** return within `poll_timeout`. For the
    /// SQL-polling backend this is enforced via a server-side `statement_timeout`
    /// so the underlying connection is always returned to a ready state before the
    /// next call; that cancellation surfaces as [`PollOutcome::TimedOut`].
    async fn poll_xlog_data(
        &mut self,
        max_messages: usize,
        poll_timeout: Duration,
    ) -> Result<PollOutcome>;

    /// Whether `poll_timeout` is time spent **waiting for data to arrive**.
    ///
    /// The two transports mean different things by that argument, and conflating them costs
    /// either throughput or latency:
    ///
    /// * For the SQL-peek provider it is a ceiling on **server-side work** — a
    ///   `statement_timeout` on a query that returns the moment it has rows. A generous
    ///   ceiling is therefore free, and a tight one is actively harmful: a peek that exceeds
    ///   it is reported as `TimedOut` and halves the decode window, so passing a short
    ///   caller budget would shrink the window toward one change per poll on any server
    ///   that is momentarily slow. It returns `false`.
    /// * For the streaming provider it is how long to **block on the socket**. The server
    ///   pushes when it has WAL and says nothing when it does not, so a generous ceiling is
    ///   not free at all — it is dead time. Given the 30 s backstop, a caller asking for
    ///   250 ms would wait up to 30 s per empty poll, violating the `StreamHandle` contract
    ///   that `timeout_ms` bounds the call. It returns `true`, and the caller passes the
    ///   remaining budget instead.
    fn waits_for_data(&self) -> bool {
        false
    }

    async fn confirm_lsn(&mut self, lsn: u64) -> Result<()>;
    /// Advance the replication slot to the current WAL LSN during idle periods.
    ///
    /// Called when no events have been delivered for `slot_idle_advance_interval_ms`.
    /// Prevents PostgreSQL from accumulating WAL indefinitely when there are no
    /// committed events (e.g., aborted-transaction bursts, idle upstream).
    ///
    /// Returns the current WAL lag in bytes (`pg_current_wal_lsn - confirmed_flush_lsn`)
    /// after the advance (or `0` if the slot is already current). This value is
    /// forwarded to the metrics collector as `rustcdc_replication_slot_lag_bytes`.
    ///
    /// The default implementation returns `Ok(0)`, used by test doubles.
    async fn idle_advance(&mut self) -> Result<u64> {
        Ok(0)
    }

    /// Current slot lag in bytes, **without** touching the slot.
    ///
    /// Split from [`idle_advance`](Self::idle_advance) because that one is only safe when
    /// the slot is provably caught up — it jumps the slot to `pg_current_wal_lsn()` and
    /// discards anything not yet consumed. Measuring has no such constraint, and gating the
    /// measurement on the advance meant `rustcdc_replication_slot_lag_bytes` only refreshed
    /// while the pipeline was **idle**, which is exactly when lag is uninteresting. While
    /// the pipeline was behind — the one situation an operator watches this for — the metric
    /// showed whatever it read the last time there was nothing to do.
    ///
    /// Returning `None` means "not measurable on this transport".
    async fn measure_slot_lag(&mut self) -> Result<Option<u64>> {
        Ok(None)
    }

    /// The slot's row in `pg_replication_slots`, read without touching the slot.
    ///
    /// `None` means "not readable here" (test doubles). Sampled on the same cadence as the
    /// lag, so it is one catalogue query per sample and none per event.
    async fn sample_slot_state(&mut self) -> Result<Option<super::parser::SlotState>> {
        Ok(None)
    }

    /// Transactions held before their commit; `None` unless v2 streaming was negotiated.
    fn streamed_transactions(&self) -> Option<crate::core::StreamedTransactions> {
        None
    }
}

pub(super) struct LivePgOutputMessageProvider {
    pub(super) client: Arc<Client>,
    pub(super) slot_name: String,
    pub(super) publication_name: String,
    pub(super) confirmed_lsn: u64,
    /// The end of what has been handed over. A peek does not consume, so it returns everything
    /// past the confirmed position again, and a checkpoint may confirm later than the next poll.
    pub(super) delivered_end: u64,
    /// Ask the slot for `pg_logical_emit_message()` output as well as row changes.
    pub(super) capture_logical_messages: bool,
    /// Only changes written on this server (`origin = none`).
    pub(super) local_origin_only: bool,
    /// [`PostgresSourceConfig::transaction_buffer_bytes`](super::PostgresSourceConfig::transaction_buffer_bytes),
    /// applied to one transaction's raw messages as they are fetched.
    pub(super) transaction_buffer_bytes: u64,
}

/// Why a peek stopped before its rows were all read.
enum PeekStop {
    Failed(tokio_postgres::Error),
    /// One transaction's raw messages passed the limit, with the bytes read of it so far.
    TransactionTooLarge(u64),
}

impl From<tokio_postgres::Error> for PeekStop {
    fn from(error: tokio_postgres::Error) -> Self {
        Self::Failed(error)
    }
}

/// Drop the transactions and standalone messages below `delivered_end`, and move it past the rest.
///
/// A transaction goes whole, its `RELATION` messages included: the decoder took them in with the
/// first copy.
fn drop_delivered(
    messages: Vec<PgOutputXLogData>,
    delivered_end: &mut u64,
) -> Result<Vec<PgOutputXLogData>> {
    let before = *delivered_end;
    let mut in_transaction = false;
    let mut delivered = false;
    let mut fresh = Vec::with_capacity(messages.len());
    for message in messages {
        match message.data.first() {
            Some(b'B' | b'C') => match decode_pgoutput_message(&message.data)? {
                PgOutputMessage::Begin(begin) => {
                    in_transaction = true;
                    delivered = begin.final_lsn < before;
                }
                PgOutputMessage::Commit(commit) => {
                    in_transaction = false;
                    *delivered_end = (*delivered_end).max(commit.end_lsn);
                }
                _ => {}
            },
            Some(b'M') if !in_transaction => {
                if let PgOutputMessage::LogicalMessage(standalone) =
                    decode_pgoutput_message(&message.data)?
                {
                    delivered = standalone.lsn < before;
                    *delivered_end = (*delivered_end).max(standalone.lsn + 1);
                }
            }
            _ => {}
        }
        if !delivered {
            fresh.push(message);
        }
    }
    Ok(fresh)
}

impl LivePgOutputMessageProvider {
    /// Read a peek's rows as they arrive, stopping once one transaction's raw messages pass
    /// `transaction_buffer_bytes`.
    ///
    /// A peek returns whole transactions — `upto_nchanges` is checked only at a commit — and
    /// the decoder sees them only once the peek returns, so a transaction cannot be released
    /// in parts here. Collecting it whole would hold all of it in memory, which is what the
    /// limit exists to prevent.
    async fn read_peek(
        &self,
        sql: &str,
        params: [&(dyn tokio_postgres::types::ToSql + Sync); 3],
    ) -> std::result::Result<Vec<tokio_postgres::Row>, PeekStop> {
        use futures_util::TryStreamExt as _;

        let stream = self
            .client
            .query_raw(
                sql,
                params
                    .iter()
                    .map(|param| *param as &dyn tokio_postgres::types::ToSql),
            )
            .await?;
        futures_util::pin_mut!(stream);
        let mut rows = Vec::new();
        // Only what lies between a BEGIN and its COMMIT is one transaction. A standalone
        // logical message has neither and is counted against nothing.
        let mut transaction_bytes: Option<u64> = None;
        while let Some(row) = stream.try_next().await? {
            let data: &[u8] = row.get(1);
            match data.first() {
                Some(b'B') => transaction_bytes = Some(0),
                Some(b'C') => transaction_bytes = None,
                _ => {}
            }
            if let Some(bytes) = transaction_bytes.as_mut() {
                *bytes = bytes.saturating_add(data.len() as u64);
                if *bytes > self.transaction_buffer_bytes {
                    return Err(PeekStop::TransactionTooLarge(*bytes));
                }
            }
            rows.push(row);
        }
        Ok(rows)
    }
}

/// What an idle advance asks of the server.
#[async_trait]
trait IdleSlot {
    /// The position up to which WAL is flushed, which is as far as a peek reads.
    async fn flushed_lsn(&self) -> Result<u64>;
    /// Whether the slot holds a change that has not been confirmed.
    async fn has_changes(&self) -> Result<bool>;
    async fn advance(&self, lsn: u64) -> Result<()>;
}

/// Move an idle slot forward, and return where it stands and how far behind it was.
///
/// Advancing discards whatever the slot holds below the target, so the target must be a
/// position known to have nothing below it. Order is what makes it known: the position is read
/// first, and the peek after it covers everything up to it. A change committed since is past
/// the target, or is what the peek reports.
async fn advance_idle_slot(slot: &impl IdleSlot, confirmed: u64) -> Result<(u64, u64)> {
    let target = slot.flushed_lsn().await?;
    let lag = target.saturating_sub(confirmed);
    if lag == 0 || slot.has_changes().await? {
        return Ok((confirmed, lag));
    }
    slot.advance(target).await?;
    Ok((target, lag))
}

#[async_trait]
impl IdleSlot for LivePgOutputMessageProvider {
    async fn flushed_lsn(&self) -> Result<u64> {
        let row = self
            .client
            .query_one("SELECT pg_current_wal_flush_lsn()::text", &[])
            .await
            .map_err(PgError::from)
            .map_err(|error| {
                Error::SourceError(format!(
                    "idle advance: failed querying the flushed WAL position: {error}"
                ))
            })?;
        parser::parse_pg_lsn(&row.get::<_, String>(0))
    }

    async fn has_changes(&self) -> Result<bool> {
        let changes = self
            .client
            .query(
                &peek_query(self.capture_logical_messages, self.local_origin_only),
                &[&self.slot_name, &1_i32, &self.publication_name],
            )
            .await
            .map_err(PgError::from)
            .map_err(|error| {
                Error::SourceError(format!(
                    "idle advance: failed peeking slot '{}': {error}",
                    self.slot_name
                ))
            })?;
        Ok(!changes.is_empty())
    }

    async fn advance(&self, lsn: u64) -> Result<()> {
        super::query::advance_replication_slot(&self.client, &self.slot_name, lsn).await
    }
}

/// The peek, with the same plugin options `START_REPLICATION` sends on the streaming
/// transport. The options are constants; the slot, the limit and the publication are bound.
fn peek_query(capture_logical_messages: bool, local_origin_only: bool) -> String {
    format!(
        "SELECT lsn::text, data FROM pg_logical_slot_peek_binary_changes($1, NULL, $2, \
         'proto_version', '1', 'publication_names', $3{}{})",
        if capture_logical_messages {
            ", 'messages', 'true'"
        } else {
            ""
        },
        if local_origin_only {
            ", 'origin', 'none'"
        } else {
            ""
        },
    )
}

#[async_trait]
impl PgOutputMessageProvider for LivePgOutputMessageProvider {
    async fn poll_xlog_data(
        &mut self,
        max_messages: usize,
        poll_timeout: Duration,
    ) -> Result<PollOutcome> {
        // pg_logical_slot_peek_binary_changes expects upto_nchanges as int4.
        let capped = i32::try_from(max_messages.max(1)).unwrap_or(i32::MAX);

        // Enforce the per-poll time budget server-side via statement_timeout.
        // This produces a proper QueryCanceled response over the normal protocol,
        // leaving the connection in a valid state — unlike dropping the query
        // future mid-flight which can corrupt the tokio-postgres connection.
        let timeout_ms = u64::try_from(poll_timeout.as_millis()).unwrap_or(u64::MAX);
        self.client
            .execute(&format!("SET statement_timeout = {timeout_ms}"), &[])
            .await
            .map_err(PgError::from)
            .map_err(|e| Error::SourceError(format!("failed setting statement_timeout: {e}")))?;

        let result = self
            .read_peek(
                // Always v1: `upto_nchanges` is checked per WAL record and every peek restarts
                // at the confirmed position, so a v2 stream longer than one peek would be cut
                // at the same place on every poll and never reach its commit.
                &peek_query(self.capture_logical_messages, self.local_origin_only),
                [&self.slot_name, &capped, &self.publication_name],
            )
            .await;

        // Always reset statement_timeout to 0 (no limit) after the poll completes,
        // regardless of outcome. The `Arc<Client>` is shared with snapshot chunk
        // queries (incremental snapshot) and the confirm_lsn advance query — those
        // must not inherit the short streaming poll budget.
        let _ = self.client.execute("SET statement_timeout = 0", &[]).await;

        let result = match result {
            Ok(rows) => Ok(rows),
            Err(PeekStop::Failed(error)) => Err(error),
            Err(PeekStop::TransactionTooLarge(bytes)) => {
                return Err(Error::Unrecoverable(format!(
                    "a transaction outgrew transaction_buffer_bytes ({limit} bytes) while it \
                     was fetched from slot '{slot}' ({bytes} bytes of its messages read). \
                     wal_transport = \"sql_peek\" reads whole transactions in one peek, so it \
                     cannot release one in parts, and holding it would grow memory with the \
                     transaction. Use wal_transport = \"streaming_replication\", or raise \
                     transaction_buffer_bytes above this transaction's size; a restart \
                     replays it.",
                    limit = self.transaction_buffer_bytes,
                    slot = self.slot_name,
                )));
            }
        };
        let rows = match result {
            Ok(rows) => rows,
            Err(ref e) if e.code() == Some(&tokio_postgres::error::SqlState::QUERY_CANCELED) => {
                // A cancelled poll is NOT an empty backlog — it is the opposite. The
                // peek is non-consuming, so it re-decodes the whole un-acked backlog on
                // every call; a timeout means that backlog has grown large enough not to
                // decode within the budget. Reporting this as "no data" would let the
                // caller conclude the slot is idle and advance it to
                // `pg_current_wal_lsn()`, permanently discarding exactly the backlog
                // that caused the timeout. Surface it distinctly instead.
                tracing::warn!(
                    target: "rustcdc::source::postgres",
                    slot = %self.slot_name,
                    timeout_ms,
                    "postgres poll_xlog_data hit statement_timeout; the un-acked WAL \
                     backlog could not be decoded within the poll budget. Treating this \
                     as backlog pressure, not as an idle slot.",
                );
                return Ok(PollOutcome::TimedOut);
            }
            Err(e) => {
                let sqlstate = e.code().map(|code| code.code().to_string());
                // Only a `55000` can be an invalidated slot, so only then is the slot read;
                // the classifier decides from what the read returns.
                let slot_state = if sqlstate.as_deref()
                    == Some(parser::SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE)
                {
                    super::query::query_slot_state(&self.client, &self.slot_name)
                        .await
                        .ok()
                        .flatten()
                } else {
                    None
                };
                return Err(parser::map_pgoutput_poll_error(
                    &self.slot_name,
                    sqlstate.as_deref(),
                    slot_state.as_ref(),
                    &PgError::from(e).to_string(),
                ));
            }
        };

        let mut messages = Vec::with_capacity(rows.len());
        for row in rows {
            let lsn_text: String = row.get(0);
            let data: Vec<u8> = row.get(1);
            messages.push(PgOutputXLogData {
                lsn: parser::parse_pg_lsn(&lsn_text)?,
                data: data.into(),
            });
        }

        let answered = !messages.is_empty();
        let messages = drop_delivered(messages, &mut self.delivered_end)?;
        if answered && messages.is_empty() {
            return Ok(PollOutcome::Unconfirmed);
        }
        Ok(PollOutcome::Data(messages))
    }

    async fn confirm_lsn(&mut self, lsn: u64) -> Result<()> {
        // Use strict `<` (not `<=`) so that confirm_lsn(X) still calls
        // pg_replication_slot_advance when X equals the LSN last set by
        // idle_advance.  Without this, a transaction committing at exactly
        // the idle-advance LSN silently skips the SQL, the checkpoint is
        // never written, the idempotency guard deduplicates the same events
        // on the next poll, and the pipeline stalls permanently.
        if lsn < self.confirmed_lsn {
            return Ok(());
        }

        let lsn_text = parser::format_pg_lsn(lsn);
        self.client
            .query_opt(
                "SELECT 1 FROM pg_replication_slot_advance($1::text::name, $2::text::pg_lsn)",
                &[
                    &self.slot_name as &(dyn tokio_postgres::types::ToSql + Sync),
                    &lsn_text as &(dyn tokio_postgres::types::ToSql + Sync),
                ],
            )
            .await
            .map_err(PgError::from)
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed advancing replication slot '{}' to {}: {error}",
                    self.slot_name, lsn_text
                ))
            })?;
        self.confirmed_lsn = lsn;
        Ok(())
    }

    async fn measure_slot_lag(&mut self) -> Result<Option<u64>> {
        // Read-only: no `pg_replication_slot_advance`, so this is safe on the
        // not-caught-up path where `idle_advance` is not.
        let row = self
            .client
            .query_opt(
                "SELECT (pg_current_wal_lsn() - confirmed_flush_lsn)::bigint \
                 FROM pg_replication_slots WHERE slot_name = $1",
                &[&self.slot_name as &(dyn tokio_postgres::types::ToSql + Sync)],
            )
            .await
            .map_err(PgError::from)
            .map_err(|error| {
                Error::SourceError(format!(
                    "failed measuring replication slot lag for '{}': {error}",
                    self.slot_name
                ))
            })?;
        Ok(row
            .and_then(|row| row.try_get::<_, Option<i64>>(0).ok().flatten())
            .map(|lag| u64::try_from(lag).unwrap_or(0)))
    }

    async fn sample_slot_state(&mut self) -> Result<Option<super::parser::SlotState>> {
        super::query::query_slot_state(&self.client, &self.slot_name).await
    }

    async fn idle_advance(&mut self) -> Result<u64> {
        let (confirmed, lag) = advance_idle_slot(self, self.confirmed_lsn).await?;
        self.confirmed_lsn = confirmed;
        Ok(lag)
    }
}

#[cfg(test)]
mod tests {
    /// The SQL transport must ask for what the streaming transport asks for, or one
    /// pipeline captures different rows depending on how it reads the slot.
    #[test]
    fn the_peek_sends_the_same_plugin_options_as_start_replication() {
        let plain = super::peek_query(false, false);
        assert!(plain.ends_with("'publication_names', $3)"), "{plain}");
        let both = super::peek_query(true, true);
        assert!(
            both.ends_with("$3, 'messages', 'true', 'origin', 'none')"),
            "{both}"
        );
    }

    use super::*;

    fn make_begin_msg() -> Vec<u8> {
        let mut msg = vec![b'B'];
        msg.extend_from_slice(&100u64.to_be_bytes()); // final_lsn
        msg.extend_from_slice(&999i64.to_be_bytes()); // commit_timestamp_us
        msg.extend_from_slice(&42u32.to_be_bytes()); // xid
        msg
    }

    fn make_relation_msg(oid: u32, schema: &str, table: &str, cols: &[(&str, u32)]) -> Vec<u8> {
        let mut msg = vec![b'R'];
        msg.extend_from_slice(&oid.to_be_bytes());
        msg.extend_from_slice(schema.as_bytes());
        msg.push(0); // null terminator
        msg.extend_from_slice(table.as_bytes());
        msg.push(0);
        msg.push(b'd'); // replica_identity = DEFAULT
        let ncols = cols.len() as u16;
        msg.extend_from_slice(&ncols.to_be_bytes());
        for (name, type_oid) in cols {
            msg.push(0x01); // flags: is_key
            msg.extend_from_slice(name.as_bytes());
            msg.push(0);
            msg.extend_from_slice(&type_oid.to_be_bytes());
            msg.extend_from_slice(&(-1i32).to_be_bytes()); // type_modifier
        }
        msg
    }

    #[test]
    fn decode_begin_roundtrip() {
        let msg = make_begin_msg();
        let decoded = decode_pgoutput_message(&msg).unwrap();
        match decoded {
            PgOutputMessage::Begin(b) => {
                assert_eq!(b.final_lsn, 100);
                assert_eq!(b.commit_timestamp_us, 999);
                assert_eq!(b.xid, 42);
            }
            other => panic!("expected Begin, got {other:?}"),
        }
    }

    #[test]
    fn decode_relation_roundtrip() {
        let msg = make_relation_msg(1234, "public", "users", &[("id", 23)]);
        let decoded = decode_pgoutput_message(&msg).unwrap();
        match decoded {
            PgOutputMessage::Relation(r) => {
                assert_eq!(r.oid, 1234);
                assert_eq!(r.namespace, "public");
                assert_eq!(r.name, "users");
                assert_eq!(r.columns.len(), 1);
                assert_eq!(r.columns[0].name, "id");
                assert!(r.columns[0].is_key());
            }
            other => panic!("expected Relation, got {other:?}"),
        }
    }

    #[test]
    fn decode_unknown_message_type() {
        let msg = vec![b'X'];
        let decoded = decode_pgoutput_message(&msg).unwrap();
        assert!(matches!(decoded, PgOutputMessage::Unknown(b'X')));
    }

    #[test]
    fn decode_empty_message_errors() {
        let result = decode_pgoutput_message(&[]);
        assert!(result.is_err());
    }

    #[test]
    fn bytes_cursor_unterminated_cstring_errors() {
        // A cstring with no null terminator should error.
        let mut cur = BytesCursor::new(b"hello");
        assert!(cur.read_cstring().is_err());
    }

    fn transaction(commit_lsn: u64, tag: u8) -> Vec<PgOutputXLogData> {
        let mut begin = vec![b'B'];
        begin.extend_from_slice(&commit_lsn.to_be_bytes());
        begin.extend_from_slice(&[0; 12]);
        let mut commit = vec![b'C', 0];
        commit.extend_from_slice(&commit_lsn.to_be_bytes());
        commit.extend_from_slice(&(commit_lsn + 10).to_be_bytes());
        commit.extend_from_slice(&[0; 8]);
        [begin, vec![b'I', tag], commit]
            .map(|data| PgOutputXLogData {
                lsn: commit_lsn,
                data: data.into(),
            })
            .into()
    }

    fn standalone_message(lsn: u64, prefix: u8) -> PgOutputXLogData {
        let mut data = vec![b'M', 0];
        data.extend_from_slice(&lsn.to_be_bytes());
        data.extend_from_slice(&[prefix, 0, 0, 0, 0, 0]);
        PgOutputXLogData {
            lsn,
            data: data.into(),
        }
    }

    /// Every peek starts at the confirmed position. What went out before is dropped by position,
    /// wherever it sits in the answer; what follows it directly is not.
    #[test]
    fn a_peek_hands_over_only_what_is_new() {
        let rows = |peek: Vec<PgOutputXLogData>, end: &mut u64| -> Vec<u8> {
            drop_delivered(peek, end)
                .unwrap()
                .iter()
                .filter_map(|item| match item.data[0] {
                    b'I' => Some(item.data[1]),
                    b'M' => Some(item.data[10]),
                    _ => None,
                })
                .collect()
        };
        let mut end = 0;
        let first = || {
            let mut peek = transaction(100, 1);
            peek.push(standalone_message(110, 2));
            peek
        };
        assert_eq!(rows(first(), &mut end), [1, 2]);
        assert!(rows(first(), &mut end).is_empty());

        let mut grown = first();
        grown.push(standalone_message(150, 3));
        grown.extend(transaction(200, 4));
        grown.extend(transaction(210, 5));
        assert_eq!(rows(grown, &mut end), [3, 4, 5]);
        assert_eq!(end, 220);
    }

    /// A log whose writer commits a change between any two of the advance's own steps.
    struct RacingLog {
        head: std::sync::Mutex<u64>,
        changes: std::sync::Mutex<Vec<u64>>,
        /// Commit after this many calls.
        commit_after: usize,
        calls: std::sync::Mutex<usize>,
        confirmed: std::sync::Mutex<u64>,
    }

    impl RacingLog {
        fn step(&self) {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            if *calls == self.commit_after {
                let mut head = self.head.lock().unwrap();
                *head += 50;
                self.changes.lock().unwrap().push(*head);
            }
        }
    }

    #[async_trait]
    impl IdleSlot for RacingLog {
        async fn flushed_lsn(&self) -> Result<u64> {
            let head = *self.head.lock().unwrap();
            self.step();
            Ok(head)
        }
        async fn has_changes(&self) -> Result<bool> {
            let confirmed = *self.confirmed.lock().unwrap();
            let found = self
                .changes
                .lock()
                .unwrap()
                .iter()
                .any(|lsn| *lsn > confirmed);
            self.step();
            Ok(found)
        }
        async fn advance(&self, lsn: u64) -> Result<()> {
            *self.confirmed.lock().unwrap() = lsn;
            Ok(())
        }
    }

    /// The slot discards what lies below the position it is advanced to, so no interleaving of
    /// a commit may leave an undelivered change there.
    #[tokio::test]
    async fn an_idle_advance_never_passes_a_change_committed_while_it_ran() {
        for commit_after in 1..=3 {
            let log = RacingLog {
                head: std::sync::Mutex::new(100),
                changes: std::sync::Mutex::new(Vec::new()),
                commit_after,
                calls: std::sync::Mutex::new(0),
                confirmed: std::sync::Mutex::new(40),
            };
            let (confirmed, lag) = advance_idle_slot(&log, 40).await.unwrap();
            assert_eq!(confirmed, *log.confirmed.lock().unwrap());
            assert_eq!(lag, 60);
            for change in log.changes.lock().unwrap().iter() {
                assert!(
                    *change > confirmed,
                    "commit after step {commit_after}: slot at {confirmed} discards {change}"
                );
            }
        }
    }
}
