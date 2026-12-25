use crate::core::{
    BeforeImage, EVENT_ENVELOPE_VERSION, Error, Event, Operation, Result, SourceMetadata,
    TransactionMetadata,
};

use super::{
    CaptureInstanceMeta, OpenTransaction, SqlServerCdcCursor, SqlServerRawChange,
    SqlServerStreamHandle, increment_lsn, lsn_bytes_to_hex, lsn_hex_to_bytes,
    parser::{build_cdc_poll_sql, decode_row_json, is_sqlserver_cdc_window_error, tx_id_from_lsn},
    query, validate_capture_instance_name,
};
use crate::checkpoint::SqlServerOffset;

/// One read of the current window, across every capture instance.
pub(super) enum WindowPage {
    /// Changes in stream order, each with the index of its capture instance, and the cursor
    /// the window goes on from when this is not all of it.
    Changes(Vec<(usize, SqlServerRawChange)>, Option<PageEnd>),
    /// The window holds nothing.
    Empty,
    /// The server could not answer for the whole window yet, so it must be read again.
    Unanswered,
}

/// Where a page that did not reach the window's end stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PageEnd {
    pub(super) cursor: SqlServerCdcCursor,
    /// Whether the transaction of the last change goes on after it.
    pub(super) inside_transaction: bool,
}

/// What one capture instance has in the window.
enum InstanceRead {
    Changes(Vec<SqlServerRawChange>),
    Unanswered,
}

/// Put the reads of all instances into stream order and cut them where the page ends.
///
/// Every read asked for one change more than `limit`. An instance that returned it has unread
/// changes behind its `limit`th, so the page ends at the lowest such position: past it, some
/// instance has changes nobody read. What was read beyond is dropped and read again, and
/// tells whether a transaction goes on.
pub(super) fn assemble_page(
    reads: Vec<Vec<SqlServerRawChange>>,
    limit: usize,
) -> (Vec<(usize, SqlServerRawChange)>, Option<PageEnd>) {
    let cursor = reads
        .iter()
        .filter(|changes| changes.len() > limit)
        .map(|changes| changes[limit - 1].position)
        .min();
    let mut changes: Vec<(usize, SqlServerRawChange)> = reads
        .into_iter()
        .enumerate()
        .flat_map(|(instance, changes)| changes.into_iter().map(move |change| (instance, change)))
        .collect();
    changes.sort_by_key(|(_, change)| change.position);
    let end = cursor.map(|cursor| {
        let rest =
            changes.split_off(changes.partition_point(|(_, change)| change.position <= cursor));
        PageEnd {
            cursor,
            inside_transaction: rest
                .first()
                .is_some_and(|(_, change)| change.position.lsn == cursor.lsn),
        }
    });
    (changes, end)
}

impl SqlServerStreamHandle {
    /// The position before every change not handed out yet.
    pub(super) fn position(&self) -> String {
        // Before the resumed change is passed again, the stream stands behind it.
        self.stream
            .cursor
            .max(self.stream.delivered_through)
            .map_or_else(
                || lsn_bytes_to_hex(&self.stream.lsn_start),
                |cursor| cursor.to_string(),
            )
    }

    pub(super) fn offset(&self) -> SqlServerOffset {
        SqlServerOffset::new(self.position())
    }

    /// Hand out the next events of the window buffer. Once it is empty, move on: within the
    /// window when the page did not reach its end, else to the next one.
    pub(super) async fn drain_page(&mut self) -> Result<Vec<Event>> {
        let count = self.max_events_per_poll.min(self.window_buffer.len());
        // Settle first: a failure here must not take events with it.
        if count == self.window_buffer.len() {
            match self.stream.pending_cursor.take() {
                Some(cursor) => self.stream.cursor = Some(cursor),
                None => self.advance_window(true).await?,
            }
        }
        Ok(self.window_buffer.drain(..count).collect())
    }

    /// Open the next window. `read` says whether this one was read to its end; if not, only
    /// its upper bound moves.
    pub(super) async fn advance_window(&mut self, read: bool) -> Result<()> {
        let mut client = query::connect_client(&self.config).await?;
        let harvested_max = query::max_lsn(&mut client).await?;
        let (next_start, next_end) = Self::next_window(
            self.stream.lsn_start,
            self.stream.lsn_end,
            harvested_max,
            read,
        );
        if next_start != self.stream.lsn_start {
            self.stream.cursor = None;
            self.stream.delivered_through = None;
        }
        self.stream.lsn_start = next_start;
        self.stream.lsn_end = next_end;
        Ok(())
    }

    /// Where the next LSN window sits, given the window just finished and `fn_cdc_get_max_lsn()`.
    ///
    /// # `lsn_end` never exceeds what the capture job has harvested
    ///
    /// `fn_cdc_get_max_lsn()` does not move while nothing changes. Clamping the end *up* to the
    /// incremented start, to avoid an inverted window, would push the read point one LSN past the
    /// harvested maximum on every empty poll. So an **empty window is represented, not avoided**:
    /// `lsn_start > lsn_end` means "nothing to read yet", and the poll skips querying.
    ///
    /// # The lower bound only moves when something was consumed
    ///
    /// - **consumed** (`start <= end`): everything through `end` was read, so the next lower bound
    ///   is `increment(end)`;
    /// - **empty** (`start > end`): nothing was read, so the lower bound **stays** and only the
    ///   upper bound is refreshed. Incrementing from the parked end would skip an LSN that was
    ///   never readable when that window was set.
    ///
    /// The transitions are pinned by `window_advance_tests`, and against a live server by
    /// `sqlserver_idle_window_integration`.
    fn next_window(
        current_start: [u8; 10],
        current_end: [u8; 10],
        harvested_max: [u8; 10],
        read: bool,
    ) -> ([u8; 10], [u8; 10]) {
        if !read || current_start > current_end {
            // Nothing was consumed, so the lower bound must not move.
            (current_start, harvested_max)
        } else {
            // The window was read through `current_end`.
            (increment_lsn(&current_end), harvested_max)
        }
    }

    /// Read the next page of the window from every capture instance.
    pub(super) async fn read_window_page(&self) -> Result<WindowPage> {
        // An empty window is how "nothing harvested at or above the read point yet" is
        // represented; it cannot contain a change.
        if self.stream.lsn_start > self.stream.lsn_end {
            return Ok(WindowPage::Empty);
        }
        let mut reads = Vec::with_capacity(self.metas.len());
        for meta in &self.metas {
            match self
                .fetch_changes_for_capture_instance(meta, self.max_events_per_poll + 1)
                .await?
            {
                InstanceRead::Changes(changes) => reads.push(changes),
                InstanceRead::Unanswered => return Ok(WindowPage::Unanswered),
            }
        }
        let (changes, end) = assemble_page(reads, self.max_events_per_poll);
        if changes.is_empty() {
            return Ok(WindowPage::Empty);
        }
        Ok(WindowPage::Changes(changes, end))
    }

    /// Read one page of changes for a single capture instance in the current window.
    ///
    /// The instance's own [`CaptureInstanceMeta::capture_floor`] raises the lower bound:
    /// capture instances do not all start at the same LSN, and asking one for changes
    /// below its floor makes SQL Server raise the same error 313 it raises for purged
    /// retention. Clamping keeps the ordinary case — a table added to CDC after the
    /// stream started, or simply enabled second — out of the error path entirely, so the
    /// error that does reach [`Self::classify_cdc_window_error`] is the one that
    /// genuinely means changes were cleaned up.
    async fn fetch_changes_for_capture_instance(
        &self,
        meta: &CaptureInstanceMeta,
        limit: usize,
    ) -> Result<InstanceRead> {
        let capture_instance = meta.capture_instance.as_str();
        // Names only: the projection and the row decoder address columns by name, while
        // the declared types on the same metadata feed the schema event.
        let column_names = meta.column_names();
        let columns = column_names.as_slice();
        validate_capture_instance_name(capture_instance)?;

        let window_start = if meta.capture_floor > self.stream.lsn_start {
            // The instance begins after the window opens, so there is nothing for it
            // before its floor. If the floor is also past the window's end it has no
            // rows in this window at all.
            if meta.capture_floor > self.stream.lsn_end {
                tracing::debug!(
                    target: "rustcdc::source::sqlserver",
                    capture_instance,
                    capture_floor = %lsn_bytes_to_hex(&meta.capture_floor),
                    window_end = %lsn_bytes_to_hex(&self.stream.lsn_end),
                    "sqlserver capture instance starts after this window; skipping it",
                );
                return Ok(InstanceRead::Changes(Vec::new()));
            }
            meta.capture_floor
        } else {
            self.stream.lsn_start
        };

        let before = self.successor_floor(meta);
        if let Some(before) = before
            && before <= window_start
        {
            // A newer instance of this table serves the whole window.
            return Ok(InstanceRead::Changes(Vec::new()));
        }
        let before_hex = before.map(|lsn| lsn_bytes_to_hex(&lsn));
        let floor_established = meta.capture_floor != [0u8; 10];

        let mut client = query::connect_client(&self.config).await?;
        let start_lsn_hex = lsn_bytes_to_hex(&window_start);
        let end_lsn_hex = lsn_bytes_to_hex(&self.stream.lsn_end);

        let sql = build_cdc_poll_sql(
            capture_instance,
            columns,
            &meta.large_columns,
            limit,
            (&start_lsn_hex, &end_lsn_hex),
            self.stream.cursor.as_ref(),
            before_hex.as_deref(),
        );

        let query_result = match client.query(&sql, &[]).await {
            Ok(value) => value,
            Err(error) => {
                let text = error.to_string();
                if is_sqlserver_cdc_window_error(&text) {
                    return self
                        .classify_cdc_window_error(
                            capture_instance,
                            floor_established,
                            &start_lsn_hex,
                            &end_lsn_hex,
                            &text,
                        )
                        .await;
                }
                return Err(Error::SourceError(format!(
                    "sqlserver CDC poll failed for capture instance '{capture_instance}': {error}"
                )));
            }
        };

        let rows = match query_result.into_first_result().await {
            Ok(value) => value,
            Err(error) => {
                let text = error.to_string();
                if is_sqlserver_cdc_window_error(&text) {
                    return self
                        .classify_cdc_window_error(
                            capture_instance,
                            floor_established,
                            &start_lsn_hex,
                            &end_lsn_hex,
                            &text,
                        )
                        .await;
                }
                return Err(Error::SourceError(format!(
                    "sqlserver CDC poll decode failed for capture instance '{capture_instance}': {error}"
                )));
            }
        };

        let missing = |column: &str| {
            Error::SourceError(format!(
                "sqlserver CDC row missing {column} for capture instance '{capture_instance}'"
            ))
        };
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let lsn = row
                .get::<&str, _>(0)
                .ok_or_else(|| missing("__$start_lsn"))?;
            let seqval = row.get::<&str, _>(1).ok_or_else(|| missing("__$seqval"))?;
            let position = SqlServerCdcCursor {
                lsn: lsn_hex_to_bytes(lsn)?,
                seqval: lsn_hex_to_bytes(seqval)?,
                operation: row
                    .get::<i32, _>(2)
                    .ok_or_else(|| missing("__$operation"))?,
            };
            let row_json = row.get::<&str, _>(4).ok_or_else(|| missing("row_json"))?;
            let changed = row
                .get::<&str, _>(5)
                .ok_or_else(|| missing("changed_large"))?;
            out.push(SqlServerRawChange {
                position,
                ts_ms: u64::try_from(row.get::<i64, _>(3).unwrap_or(0)).unwrap_or_default(),
                row: decode_row_json(row_json, columns)?,
                changed_large: changed.bytes().map(|digit| digit == b'1').collect(),
            });
        }

        Ok(InstanceRead::Changes(out))
    }

    /// The LSN at which a newer capture instance of the same table takes over from `meta`.
    ///
    /// SQL Server lets a table have two capture instances, and adding a second under a new
    /// name, then disabling the first, is its documented way to change a captured table.
    /// While both exist both record every change, so `meta` serves only what precedes the
    /// next instance's floor and that instance serves the rest: each change once, carrying
    /// the shape of the instance current when it was written. Instances order by floor,
    /// then creation, so one whose floor is not established yet (zero) ranks first and
    /// takes nothing over.
    pub(super) fn successor_floor(&self, meta: &CaptureInstanceMeta) -> Option<[u8; 10]> {
        successor_floor(&self.metas, meta)
    }

    /// Decide whether a SQL Server error 313 means data loss or "not yet captured".
    ///
    /// `cdc.fn_cdc_get_all_changes_*` raises 313 whenever the requested LSN range is "not
    /// appropriate", and that covers **two opposite situations**:
    ///
    /// * `from_lsn` is **below** the capture instance's `min_lsn` — the CDC cleanup job purged rows
    ///   we had not read. Unrecoverable: advancing past them loses data.
    /// * `from_lsn` is **above** the highest captured LSN — the capture job simply has not
    ///   populated this range yet, which is routine on a freshly enabled capture instance or an
    ///   idle table. Entirely transient.
    ///
    /// The error text does not tell them apart, so ask the server for `min_lsn` and compare.
    async fn classify_cdc_window_error(
        &self,
        capture_instance: &str,
        floor_established: bool,
        start_lsn_hex: &str,
        end_lsn_hex: &str,
        server_message: &str,
    ) -> Result<InstanceRead> {
        let mut client = query::connect_client(&self.config).await?;
        // `Err` when the query fails, `Ok(None)` when SQL Server has no low endpoint for
        // the instance yet: the two mean opposite things here.
        let min_lsn_hex: std::result::Result<Option<String>, ()> = match client
            .query(
                "SELECT sys.fn_varbintohexstr(sys.fn_cdc_get_min_lsn(@P1))",
                &[&capture_instance],
            )
            .await
        {
            Ok(result) => match result.into_first_result().await {
                Ok(rows) => Ok(rows
                    .into_iter()
                    .next()
                    .and_then(|row| row.get::<&str, _>(0).map(ToOwned::to_owned))
                    .filter(|value| !value.is_empty())),
                Err(_) => Err(()),
            },
            Err(_) => Err(()),
        };
        let min = min_lsn_hex
            .as_ref()
            .map(|hex| hex.as_deref().map(lsn_hex_to_bytes));
        let min = match min {
            Ok(Some(Ok(bytes))) => Ok(Some(bytes)),
            Ok(None) => Ok(None),
            Ok(Some(Err(_))) | Err(()) => Err(()),
        };

        match window_error_verdict(lsn_hex_to_bytes(start_lsn_hex).ok(), min, floor_established) {
            WindowErrorVerdict::Purged => Err(out_of_retention_error(
                capture_instance,
                start_lsn_hex,
                end_lsn_hex,
                server_message,
            )),
            // It held no rows when this window opened, and has no low endpoint now.
            WindowErrorVerdict::FloorJustEstablished if min == Ok(None) => {
                Ok(InstanceRead::Changes(Vec::new()))
            }
            verdict => {
                tracing::warn!(
                    target: "rustcdc::source::sqlserver",
                    capture_instance,
                    start_lsn = %start_lsn_hex,
                    end_lsn = %end_lsn_hex,
                    ?verdict,
                    "sqlserver refused a CDC window that no cleanup explains; reading it again",
                );
                Ok(InstanceRead::Unanswered)
            }
        }
    }

    /// Turn a page of changes into events, numbered within their transaction.
    ///
    /// SQL Server stamps every change of a transaction with its commit LSN. The total goes on
    /// the events of a transaction whose last change is in this page, so its last event always
    /// carries it.
    pub(super) fn number_changes(
        &mut self,
        changes: Vec<(usize, SqlServerRawChange)>,
        end: Option<&PageEnd>,
    ) -> Result<Vec<Event>> {
        let mut events: Vec<Event> = Vec::with_capacity(changes.len());
        let mut first_of_transaction = 0;
        let delivered_through = self.stream.delivered_through;
        for (instance, change) in changes {
            let position = change.position;
            let ts = change.ts_ms;
            let open = match self.open_transaction {
                Some(open) if open.lsn == position.lsn => open,
                ended => {
                    if let Some(ended) = ended {
                        stamp_total(&mut events[first_of_transaction..], ended.events);
                    }
                    first_of_transaction = events.len();
                    OpenTransaction {
                        lsn: position.lsn,
                        events: 0,
                    }
                }
            };
            self.open_transaction = Some(open);

            let meta = &self.metas[instance];
            let (op, before, after) = match position.operation {
                1 => (
                    Operation::Delete,
                    Some(before_image(meta, change, None)),
                    None,
                ),
                2 => (Operation::Insert, None, Some(change.row)),
                // An update is two rows under one `(lsn, seqval)`: before, then after.
                3 => {
                    self.pending_update_befores.insert(position, change);
                    continue;
                }
                4 => {
                    let key = SqlServerCdcCursor {
                        operation: 3,
                        ..position
                    };
                    let before = self
                        .pending_update_befores
                        .remove(&key)
                        .map(|before| before_image(meta, before, Some(&change.row)));
                    (Operation::Update, before, Some(change.row))
                }
                other => {
                    return Err(Error::SourceError(format!(
                        "unsupported sqlserver CDC __$operation value: {other}"
                    )));
                }
            };
            let event_index = open.events;
            self.open_transaction = Some(OpenTransaction {
                events: event_index + 1,
                ..open
            });
            if delivered_through.is_some_and(|delivered| position <= delivered) {
                continue;
            }
            events.push(Event {
                before: before.unwrap_or(BeforeImage::Unavailable),
                after,
                op,
                source: SourceMetadata {
                    source_name: "sqlserver".into(),
                    offset: position.to_string(),
                    timestamp: ts,
                },
                ts,
                schema: Some(meta.schema.clone()),
                table: meta.table.clone(),
                primary_key: (!meta.primary_key.is_empty()).then(|| meta.primary_key.clone()),
                snapshot: None,
                transaction: Some(TransactionMetadata {
                    tx_id: tx_id_from_lsn(&position.lsn),
                    total_events: None,
                    event_index,
                }),
                envelope_version: EVENT_ENVELOPE_VERSION,
                // Built once per capture instance; a capture-instance change brings a new meta.
                shape: meta.shape.clone(),
                unavailable_columns: Vec::new(),
            });
        }
        if !end.is_some_and(|end| end.inside_transaction)
            && let Some(ended) = self.open_transaction.take()
        {
            stamp_total(&mut events[first_of_transaction..], ended.events);
        }
        Ok(events)
    }
}

fn stamp_total(events: &mut [Event], total: u32) {
    for transaction in events
        .iter_mut()
        .filter_map(|event| event.transaction.as_mut())
    {
        transaction.total_events = Some(total);
    }
}

/// The before-image of a change, with the values SQL Server leaves out of it.
///
/// See [`LargeColumn`](super::LargeColumn) for which those are. `after` is the row an update
/// left: a column the update did not change had the same value before.
fn before_image(
    meta: &CaptureInstanceMeta,
    change: SqlServerRawChange,
    after: Option<&serde_json::Value>,
) -> BeforeImage {
    let mut row = change.row;
    let mut unavailable = Vec::new();
    for (index, column) in meta.large_columns.iter().enumerate() {
        if row.get(&column.name).is_some_and(|value| !value.is_null()) {
            continue;
        }
        let unchanged = change.changed_large.get(index) == Some(&false);
        match after.and_then(|after| after.get(&column.name)) {
            Some(value) if unchanged => row[&column.name] = value.clone(),
            _ if column.legacy => {
                if let Some(object) = row.as_object_mut() {
                    object.remove(&column.name);
                }
                unavailable.push(column.name.clone());
            }
            _ => {}
        }
    }
    BeforeImage::full_with_holes(row, unavailable)
}

/// See [`SqlServerStreamHandle::successor_floor`].
fn successor_floor(metas: &[CaptureInstanceMeta], meta: &CaptureInstanceMeta) -> Option<[u8; 10]> {
    let rank = |m: &CaptureInstanceMeta| (m.capture_floor, m.created_at.clone());
    metas
        .iter()
        .filter(|other| {
            other.capture_instance != meta.capture_instance
                && other.schema == meta.schema
                && other.table == meta.table
                && rank(other) > rank(meta)
        })
        .map(|other| other.capture_floor)
        .min()
}

/// What a SQL Server error 313 on a capture instance's window means.
#[derive(Debug, PartialEq, Eq)]
enum WindowErrorVerdict {
    /// The window starts below the instance's oldest retained change: cleanup purged rows
    /// this connector had not read.
    Purged,
    /// The instance had no floor at the last refresh, so it held no rows; its floor has
    /// been established since, and the next refresh adopts it.
    FloorJustEstablished,
    /// The window is ahead of what the capture job has harvested.
    NotYetCaptured,
}

/// `start` is the window's start; `min` is `Err` when `fn_cdc_get_min_lsn` could not be
/// read and `Ok(None)` when the instance has no low endpoint yet. An unreadable answer is
/// a purge: a correctness-first connector does not assume the data is still there.
fn window_error_verdict(
    start: Option<[u8; 10]>,
    min: std::result::Result<Option<[u8; 10]>, ()>,
    floor_established: bool,
) -> WindowErrorVerdict {
    let Some(start) = start else {
        return WindowErrorVerdict::Purged;
    };
    match min {
        Err(()) => WindowErrorVerdict::Purged,
        Ok(None) if floor_established => WindowErrorVerdict::Purged,
        Ok(None) => WindowErrorVerdict::FloorJustEstablished,
        Ok(Some(min)) if start < min => {
            if floor_established {
                WindowErrorVerdict::Purged
            } else {
                WindowErrorVerdict::FloorJustEstablished
            }
        }
        Ok(Some(_)) => WindowErrorVerdict::NotYetCaptured,
    }
}

/// Build the hard error raised when SQL Server rejects the requested LSN window.
///
/// SQL Server raises error 313 ("An insufficient number of arguments were supplied
/// for the procedure or function") from `cdc.fn_cdc_get_all_changes_<capture_instance>`
/// when `from_lsn` falls outside the capture instance's currently retained range —
/// i.e. the CDC cleanup job has purged change rows we have not yet read.
///
/// This condition **must** fail loud.  Treating it as an empty result set would let
/// the poll loop advance the window past the purged range, permanently and silently
/// discarding every change the cleanup job removed.
fn out_of_retention_error(
    capture_instance: &str,
    start_lsn_hex: &str,
    end_lsn_hex: &str,
    server_message: &str,
) -> Error {
    Error::Unrecoverable(format!(
        "sqlserver CDC change data for capture instance '{capture_instance}' is no longer \
         retained: the requested window [{start_lsn_hex}, {end_lsn_hex}] is outside the range \
         currently available in the change tables, which means the CDC cleanup job has purged \
         changes this connector had not yet read. Resuming would silently skip those changes, \
         so the stream is stopped instead. Operator action required: re-snapshot the affected \
         tables, then restart from a fresh checkpoint. To prevent recurrence, increase the CDC \
         retention window (`sys.sp_cdc_change_job @job_type = 'cleanup', @retention = ...`) so \
         it comfortably exceeds the maximum expected connector downtime. \
         (server message: {server_message})"
    ))
}

#[cfg(test)]
mod window_advance_tests {
    use super::SqlServerStreamHandle;

    /// LSNs are 10 bytes, compared big-endian. Only the tail matters for these cases.
    fn lsn(tail: u8) -> [u8; 10] {
        let mut bytes = [0u8; 10];
        bytes[9] = tail;
        bytes
    }

    /// `(next_start, next_end)` for a window `[start, end]`, given the harvested maximum.
    fn advance(start: u8, end: u8, max: u8) -> (u8, u8) {
        let (next_start, next_end) =
            SqlServerStreamHandle::next_window(lsn(start), lsn(end), lsn(max), true);
        (next_start[9], next_end[9])
    }

    fn is_empty(window: (u8, u8)) -> bool {
        window.0 > window.1
    }

    /// The ordinary case: the capture job harvested past the window just read.
    #[test]
    fn a_consumed_window_advances_to_the_new_harvested_maximum() {
        assert_eq!(advance(5, 10, 20), (11, 20));
        assert!(!is_empty((11, 20)));
    }

    /// A consumed window whose end is the maximum becomes **empty**, not clamped. Clamping the end
    /// up to the start is what made the next advance step again, walking the read point forward on
    /// every empty poll.
    #[test]
    fn a_consumed_window_at_the_maximum_becomes_empty_rather_than_clamped() {
        let window = advance(5, 10, 10);
        assert_eq!(window, (11, 10));
        assert!(
            is_empty(window),
            "an empty window is represented, not avoided — that is what stops the creep"
        );
    }

    /// The creep this closes. The maximum stands still; the read point must not move.
    #[test]
    fn a_quiet_database_does_not_walk_the_read_point_forward() {
        let mut window = advance(5, 10, 10); // (11, 10), empty
        for _ in 0..100 {
            let next = advance(window.0, window.1, 10);
            assert_eq!(
                next,
                (11, 10),
                "while the harvested maximum stands still the read point must stay at 11"
            );
            window = next;
        }
    }

    /// The trap the earlier attempt fell into, now asserted as fixed: an empty window whose
    /// maximum later jumps must reopen **from its original start**, so the LSN it was parked at is
    /// still read. Advancing from the parked end instead would skip it.
    #[test]
    fn an_empty_window_reopens_without_skipping_the_lsn_it_was_parked_at() {
        let empty = advance(5, 10, 10);
        assert_eq!(empty, (11, 10));

        let reopened = advance(empty.0, empty.1, 40);
        assert_eq!(
            reopened,
            (11, 40),
            "LSN 11 was never readable while the maximum was 10, so it must be inside the \
             reopened window — advancing to 12 here is the skip that made the naive repair worse \
             than the creep"
        );
        assert!(!is_empty(reopened));
    }

    /// And once that reopened window is consumed, the lower bound moves again.
    #[test]
    fn a_reopened_window_advances_normally_once_consumed() {
        assert_eq!(advance(11, 40, 40), (41, 40));
        assert!(is_empty((41, 40)));
    }

    /// What the server refused to answer for was not read, so it is still owed.
    #[test]
    fn a_window_without_an_answer_keeps_its_lower_bound() {
        let next = SqlServerStreamHandle::next_window(lsn(5), lsn(10), lsn(20), false);
        assert_eq!(next, (lsn(5), lsn(20)));
    }

    /// A first window that is already empty (nothing harvested at startup) stays put.
    #[test]
    fn an_initially_empty_window_holds_its_lower_bound() {
        assert_eq!(advance(1, 0, 0), (1, 0));
        assert_eq!(
            advance(1, 0, 7),
            (1, 7),
            "and opens from 1 when the maximum arrives"
        );
    }
}

#[cfg(test)]
mod window_error_verdict_tests {
    use super::{WindowErrorVerdict, window_error_verdict};

    fn lsn(tail: u8) -> [u8; 10] {
        let mut bytes = [0u8; 10];
        bytes[9] = tail;
        bytes
    }

    #[test]
    fn below_an_established_floor_is_a_purge() {
        assert_eq!(
            window_error_verdict(Some(lsn(5)), Ok(Some(lsn(9))), true),
            WindowErrorVerdict::Purged
        );
    }

    /// An instance added to a running stream: its floor was not established at the last
    /// refresh, so it held no rows, and a window below the floor SQL Server reports now
    /// lost nothing.
    #[test]
    fn below_a_floor_established_since_the_last_refresh_is_not_a_purge() {
        assert_eq!(
            window_error_verdict(Some(lsn(5)), Ok(Some(lsn(9))), false),
            WindowErrorVerdict::FloorJustEstablished
        );
        assert_eq!(
            window_error_verdict(Some(lsn(5)), Ok(None), false),
            WindowErrorVerdict::FloorJustEstablished
        );
    }

    #[test]
    fn ahead_of_the_harvest_is_transient() {
        assert_eq!(
            window_error_verdict(Some(lsn(9)), Ok(Some(lsn(5))), true),
            WindowErrorVerdict::NotYetCaptured
        );
    }

    #[test]
    fn an_unreadable_answer_is_a_purge() {
        for established in [true, false] {
            assert_eq!(
                window_error_verdict(Some(lsn(5)), Err(()), established),
                WindowErrorVerdict::Purged
            );
            assert_eq!(
                window_error_verdict(None, Ok(Some(lsn(5))), established),
                WindowErrorVerdict::Purged
            );
        }
        assert_eq!(
            window_error_verdict(Some(lsn(5)), Ok(None), true),
            WindowErrorVerdict::Purged,
            "an established instance with no low endpoint has lost its history"
        );
    }
}

#[cfg(test)]
mod successor_floor_tests {
    use super::{CaptureInstanceMeta, successor_floor};

    fn meta(name: &str, table: &str, floor: u8, created_at: &str) -> CaptureInstanceMeta {
        let mut capture_floor = [0u8; 10];
        capture_floor[9] = floor;
        CaptureInstanceMeta {
            capture_instance: name.into(),
            schema: "dbo".into(),
            table: table.into(),
            primary_key: vec!["id".into()],
            captured_columns: Vec::new(),
            large_columns: Vec::new(),
            capture_floor,
            created_at: created_at.into(),
            shape: None,
        }
    }

    #[test]
    fn the_newer_instance_of_a_table_bounds_the_older() {
        let v1 = meta("dbo_items_v1", "items", 0x10, "2026-01-01T00:00:00");
        let v2 = meta("dbo_items_v2", "items", 0x40, "2026-01-02T00:00:00");
        let other = meta("dbo_orders", "orders", 0x20, "2026-01-01T12:00:00");
        let metas = [v1.clone(), v2.clone(), other.clone()];
        assert_eq!(successor_floor(&metas, &v1).map(|f| f[9]), Some(0x40));
        assert_eq!(successor_floor(&metas, &v2), None);
        assert_eq!(
            successor_floor(&metas, &other),
            None,
            "another table never bounds"
        );
    }

    /// Two instances enabled before the capture job ran share a floor; without an order
    /// both would serve every change.
    #[test]
    fn equal_floors_go_to_the_newer_instance() {
        let v1 = meta("dbo_items_v1", "items", 0x10, "2026-01-01T00:00:00");
        let v2 = meta("dbo_items_v2", "items", 0x10, "2026-01-01T00:00:01");
        let metas = [v1.clone(), v2.clone()];
        assert_eq!(successor_floor(&metas, &v1).map(|f| f[9]), Some(0x10));
        assert_eq!(successor_floor(&metas, &v2), None);
    }

    #[test]
    fn a_successor_without_a_floor_takes_nothing_over() {
        let v1 = meta("dbo_items_v1", "items", 0x10, "2026-01-01T00:00:00");
        let v2 = meta("dbo_items_v2", "items", 0x00, "2026-01-02T00:00:00");
        assert_eq!(successor_floor(&[v1.clone(), v2], &v1), None);
    }
}
