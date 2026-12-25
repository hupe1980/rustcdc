use mysql_async::prelude::Queryable;

use super::connections::MysqlConnections;

use super::parser::decode_stream_resume_position;
use crate::core::{Error, Offset, Result};

pub(super) struct MysqlStreamStartPosition {
    pub(super) binlog_file: String,
    pub(super) binlog_pos: u64,
    pub(super) gtid: String,
    /// The checkpoint's in-transaction position, if it falls inside one.
    pub(super) transaction: Option<crate::checkpoint::TransactionResume>,
}

pub(super) async fn resolve_stream_start_position(
    pool: &MysqlConnections,
    source_type: &str,
    resume_from: Option<&dyn Offset>,
    gtid_mode_enabled: bool,
) -> Result<MysqlStreamStartPosition> {
    let (mut binlog_file, mut binlog_pos, mut gtid) = (String::new(), 0, String::new());
    let mut transaction = None;
    if let Some(offset) = resume_from {
        let resumed = decode_stream_resume_position(source_type, offset)?;
        transaction = resumed.transaction.clone();

        // Before resuming, verify the server has not purged binlogs we still need.
        //
        // Without this the server errors with a generic "could not find first log file"
        // (MySQL 1236) that says nothing about how much was lost, or — worse, on some
        // configurations — silently starts elsewhere. Checking first turns an
        // unrecoverable gap into an actionable message naming the missing transactions.
        if !resumed.gtid.is_empty() {
            verify_gtid_position_still_available(pool, &resumed.gtid).await?;
        } else if gtid_mode_enabled {
            // The server's current set would claim everything since the checkpoint, and an
            // empty one would have the server resend its whole history.
            return Err(Error::CheckpointError(format!(
                "gtid_mode_enabled is set, but the checkpoint at {}:{} holds no GTID set: it was \
                 written while the server had none. Unset gtid_mode_enabled, or start from a \
                 fresh snapshot",
                resumed.binlog_file, resumed.binlog_pos
            )));
        }

        binlog_file = resumed.binlog_file;
        binlog_pos = resumed.binlog_pos;
        gtid = resumed.gtid;
    }
    if resume_from.is_none() {
        let mut conn = pool
            .get_conn()
            .await
            .map_err(|error| error.context("failed to acquire mysql connection for stream"))?;
        let status = binlog_status(&mut conn).await?;
        binlog_file = status.file;
        binlog_pos = status.position;
        gtid = status.executed_gtids;
        warn_on_prepared_transactions(&mut conn).await;
    }

    Ok(MysqlStreamStartPosition {
        binlog_file,
        binlog_pos,
        gtid,
        transaction,
    })
}

/// A transaction prepared before the stream starts and committed after it is announced only by
/// its `XA COMMIT`; its rows are behind the start position.
async fn warn_on_prepared_transactions(conn: &mut mysql_async::Conn) {
    // Needs a privilege on MySQL 8, so failing to read it says nothing.
    if let Ok(prepared) = conn.query::<mysql_async::Row, _>("XA RECOVER").await
        && !prepared.is_empty()
    {
        tracing::warn!(
            target: "rustcdc::source::mysql",
            prepared = prepared.len(),
            "the server holds prepared XA transactions. Changes they make to captured tables \
             are before the stream's start and are not captured when they commit",
        );
    }
}

/// The server's current binlog coordinate, and the GTIDs executed as of the same read.
pub(super) struct BinlogStatus {
    pub(super) file: String,
    pub(super) position: u64,
    /// Empty with `gtid_mode = OFF` and on MariaDB, whose `Gtid_Binlog_Pos` column is no
    /// executed set: it advances at the binlog flush, before the engine commit.
    pub(super) executed_gtids: String,
}

pub(super) async fn binlog_status(conn: &mut mysql_async::Conn) -> Result<BinlogStatus> {
    // MySQL 8.4 dropped the first spelling, and MariaDB never had the second.
    let row: Option<mysql_async::Row> = match conn.query_first("SHOW MASTER STATUS").await {
        Ok(row) => row,
        Err(primary) => conn
            .query_first("SHOW BINARY LOG STATUS")
            .await
            .map_err(|fallback| {
                Error::SourceError(format!(
                    "failed to read mysql binary log status (SHOW MASTER STATUS error: \
                     {primary}; SHOW BINARY LOG STATUS error: {fallback})"
                ))
            })?,
    };
    let mut row = row.ok_or_else(|| {
        Error::SourceError("mysql binary log status is empty: binary logging is off".into())
    })?;
    let position: u64 = row.take(1).unwrap_or(4);
    Ok(BinlogStatus {
        file: row.take(0).unwrap_or_default(),
        position,
        executed_gtids: row.take("Executed_Gtid_Set").unwrap_or_default(),
    })
}

/// Verify the server still retains every transaction the resume position has not consumed.
///
/// The correct test is `GTID_SUBSET(gtid_purged, my_position)`: every transaction the
/// server has purged must already be one we consumed. If it is, the binlogs still hold
/// everything we have yet to read.
///
/// The inverted form — `GTID_SUBSET(my_position, gtid_executed)` — is the intuitive one
/// and is wrong, because it **fails open**: it reports "available" in precisely the gap
/// case. That is why this is a named function with a test rather than an inline query.
async fn verify_gtid_position_still_available(
    pool: &MysqlConnections,
    position: &str,
) -> Result<()> {
    let mut conn = pool.get_conn().await.map_err(|error| {
        error.context("failed to acquire mysql connection for GTID availability check")
    })?;

    // MariaDB has neither GTID_SUBSET nor gtid_purged; its GTID model is
    // domain-server-sequence and unrelated. Skip rather than fail there.
    let purged: Option<String> = match conn.query_first("SELECT @@GLOBAL.gtid_purged").await {
        Ok(value) => value,
        Err(_) => return Ok(()),
    };
    let Some(purged) = purged.filter(|value| !value.trim().is_empty()) else {
        // Nothing purged: everything ever written is still available.
        return Ok(());
    };

    let still_available: Option<i64> = conn
        .exec_first("SELECT GTID_SUBSET(?, ?)", (&purged, position))
        .await
        .map_err(|error| {
            Error::SourceError(format!("mysql GTID availability check failed: {error}"))
        })?;

    if still_available == Some(1) {
        return Ok(());
    }

    // Name the exact transactions that were purged before we read them.
    let missing: Option<String> = conn
        .exec_first("SELECT GTID_SUBTRACT(?, ?)", (&purged, position))
        .await
        .ok()
        .flatten();

    Err(Error::Unrecoverable(format!(
        "mysql binary logs no longer contain the transactions required to resume from the \
         checkpointed position. The server has purged transactions this connector had not yet \
         read, so resuming would silently skip them.\n  \
         checkpoint position: {position}\n  \
         server gtid_purged:  {purged}\n  \
         missing (purged but unread): {}\n\
         Operator action required: re-snapshot the affected tables and restart from a fresh \
         checkpoint. To prevent recurrence, raise binlog_expire_logs_seconds so retention \
         comfortably exceeds the maximum expected connector downtime.",
        missing.as_deref().unwrap_or("<unavailable>")
    )))
}
