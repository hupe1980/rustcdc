use crate::core::{
    BeforeImage, EVENT_ENVELOPE_VERSION, Error, Event, Operation, Result, SourceMetadata,
    TransactionMetadata,
};

use super::{
    CaptureInstanceMeta, OpenTransaction, SqlServerCdcCursor, SqlServerRawChange,
    SqlServerStreamHandle, increment_lsn, lsn_bytes_to_hex, lsn_hex_to_bytes,
    parser::{build_cdc_poll_sql, decode_row_json, tx_id_from_lsn},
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
    /// The instance's own [`CaptureInstanceMeta::capture_floor`] raises the lower bound: a table
    /// added to CDC after the stream started has nothing before it, and a window that opens
    /// below what an instance retains otherwise means that cleanup removed unread changes.
    async fn fetch_changes_for_capture_instance(
        &self,
        meta: &CaptureInstanceMeta,
        limit: usize,
    ) -> Result<InstanceRead> {
        let capture_instance = meta.capture_instance.as_str();
        let columns = meta.projection.as_slice();
        validate_capture_instance_name(capture_instance)?;

        let window_start = meta.capture_floor.max(self.stream.lsn_start);
        if window_start > self.stream.lsn_end {
            return Ok(InstanceRead::Changes(Vec::new()));
        }
        let before = self.successor_floor(meta);
        if before.is_some_and(|before| before <= window_start) {
            // A newer instance of this table serves the whole window.
            return Ok(InstanceRead::Changes(Vec::new()));
        }

        let sql = build_cdc_poll_sql(
            capture_instance,
            columns,
            &meta.large_columns,
            limit,
            (&window_start, &self.stream.lsn_end),
            self.stream.cursor.as_ref(),
            before.as_ref(),
        );
        let fail = |error: tiberius::error::Error| {
            Error::SourceError(format!(
                "sqlserver CDC poll failed for capture instance '{capture_instance}': {error}. \
                 The user needs SELECT on cdc.{capture_instance}_CT"
            ))
        };
        let mut client = query::connect_client(&self.config).await?;
        let mut results = client
            .query(&sql, &[])
            .await
            .map_err(fail)?
            .into_results()
            .await
            .map_err(fail)?
            .into_iter();
        let missing = |column: &str| {
            Error::SourceError(format!(
                "sqlserver CDC row missing {column} for capture instance '{capture_instance}'"
            ))
        };
        let rows = results.next().unwrap_or_default();
        let retained_from = results
            .next()
            .and_then(|rows| rows.into_iter().next())
            .ok_or_else(|| missing("the low endpoint"))?
            .get::<&str, _>(0)
            .filter(|hex| !hex.is_empty())
            .map(lsn_hex_to_bytes)
            .transpose()?;

        match window_verdict(
            window_start,
            retained_from,
            meta.capture_floor != [0u8; 10],
            rows.is_empty(),
        ) {
            WindowVerdict::Complete => {}
            WindowVerdict::Purged => {
                return Err(out_of_retention_error(
                    capture_instance,
                    &window_start,
                    retained_from.as_ref(),
                ));
            }
            WindowVerdict::Unknown => {
                return Err(Error::SourceError(format!(
                    "sqlserver does not say from where capture instance '{capture_instance}' \
                     retains changes: it was disabled, or the user lacks SELECT on \
                     '{}.{}' or membership in the instance's gating role",
                    meta.schema, meta.table
                )));
            }
            WindowVerdict::ReadAgain => {
                tracing::debug!(
                    target: "rustcdc::source::sqlserver",
                    capture_instance,
                    start_lsn = %lsn_bytes_to_hex(&window_start),
                    "the low endpoint of a capture instance is not settled; reading again",
                );
                return Ok(InstanceRead::Unanswered);
            }
        }

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let lsn = row
                .get::<&str, _>(0)
                .ok_or_else(|| missing("__$start_lsn"))?;
            let seqval = row.get::<&str, _>(2).ok_or_else(|| missing("__$seqval"))?;
            let position = SqlServerCdcCursor {
                lsn: lsn_hex_to_bytes(lsn)?,
                command: row
                    .get::<i32, _>(1)
                    .ok_or_else(|| missing("__$command_id"))?,
                seqval: lsn_hex_to_bytes(seqval)?,
                operation: row
                    .get::<i32, _>(3)
                    .ok_or_else(|| missing("__$operation"))?,
            };
            let row_json = row.get::<&str, _>(5).ok_or_else(|| missing("row_json"))?;
            let changed = row
                .get::<&str, _>(6)
                .ok_or_else(|| missing("changed_large"))?;
            out.push(SqlServerRawChange {
                position,
                ts_ms: u64::try_from(row.get::<i64, _>(4).unwrap_or(0)).unwrap_or_default(),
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

    /// The log its changes are ordered in. The capture instances read are part of it: under
    /// others, a change before a stored one may never have been read.
    fn log_scope(&self) -> Option<u64> {
        let database = self.database_identity.clone()?;
        let mut instances: Vec<String> = self
            .metas
            .iter()
            .map(|meta| meta.capture_instance.clone())
            .collect();
        instances.sort_unstable();
        Some(crate::source::transaction::stable_hash(&[
            &[database],
            &instances,
        ]))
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
        let scope = self.log_scope();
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
                // An update is two rows alike in all but the operation: before, then after.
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
                    log_order: scope.map(|scope| position.log_order(scope)),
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

/// What the low endpoint of a capture instance says about a page read from its change table.
#[derive(Debug, PartialEq, Eq)]
enum WindowVerdict {
    /// Everything from the window's start on was still there.
    Complete,
    /// Cleanup removed changes this connector had not read.
    Purged,
    /// The endpoint was established since the last refresh. The next one adopts it, and the
    /// window is still owed.
    ReadAgain,
    /// The server names no instance to this user.
    Unknown,
}

/// `retained_from` is `None` while the instance has no low endpoint, and zero when it is gone or
/// the user may not see it.
/// `floor_established` says whether it had one at the last refresh.
fn window_verdict(
    start: [u8; 10],
    retained_from: Option<[u8; 10]>,
    floor_established: bool,
    empty: bool,
) -> WindowVerdict {
    match retained_from {
        Some(lsn) if lsn == [0; 10] => WindowVerdict::Unknown,
        Some(lsn) if lsn <= start => WindowVerdict::Complete,
        _ if floor_established => WindowVerdict::Purged,
        None if empty => WindowVerdict::Complete,
        _ => WindowVerdict::ReadAgain,
    }
}

/// The error for a window that opens below what cleanup left.
///
/// It **must** fail loud: read as an empty window, the purged changes would be passed over.
fn out_of_retention_error(
    capture_instance: &str,
    start: &[u8; 10],
    retained_from: Option<&[u8; 10]>,
) -> Error {
    Error::Unrecoverable(format!(
        "sqlserver CDC cleanup removed changes of capture instance '{capture_instance}' this stream \
         has not read: it is at {}, and changes are no longer retained before {}. Snapshot the \
         table again and start from a fresh checkpoint. Raise the CDC retention above the longest \
         outage to expect",
        lsn_bytes_to_hex(start),
        retained_from.map_or_else(|| "now".to_string(), lsn_bytes_to_hex),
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
mod window_verdict_tests {
    use super::{WindowVerdict, window_verdict};

    fn lsn(tail: u8) -> [u8; 10] {
        let mut bytes = [0u8; 10];
        bytes[9] = tail;
        bytes
    }

    /// `ESTABLISHED`: the instance had a low endpoint at the last refresh.
    #[test]
    fn a_page_counts_only_when_nothing_below_it_was_removed() {
        const ESTABLISHED: bool = true;
        const EMPTY: bool = true;
        for (retained_from, established, empty, verdict) in [
            (Some(5), ESTABLISHED, !EMPTY, WindowVerdict::Complete),
            (Some(4), !ESTABLISHED, !EMPTY, WindowVerdict::Complete),
            (Some(9), ESTABLISHED, EMPTY, WindowVerdict::Purged),
            (Some(9), ESTABLISHED, !EMPTY, WindowVerdict::Purged),
            (None, ESTABLISHED, EMPTY, WindowVerdict::Purged),
            // Added to a running stream: it held nothing at the last refresh.
            (None, !ESTABLISHED, EMPTY, WindowVerdict::Complete),
            (None, !ESTABLISHED, !EMPTY, WindowVerdict::ReadAgain),
            (Some(9), !ESTABLISHED, !EMPTY, WindowVerdict::ReadAgain),
            // Read as "again", a missing grant would be a stream that is silent for ever.
            (Some(0), ESTABLISHED, EMPTY, WindowVerdict::Unknown),
            (Some(0), !ESTABLISHED, !EMPTY, WindowVerdict::Unknown),
        ] {
            assert_eq!(
                window_verdict(lsn(5), retained_from.map(lsn), established, empty),
                verdict,
                "{retained_from:?}, established {established}, empty {empty}"
            );
        }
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
            projection: Vec::new(),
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
