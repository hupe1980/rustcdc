use crate::{
    core::{
        BeforeImage, EVENT_ENVELOPE_VERSION, Event, Operation, SourceMetadata, TransactionMetadata,
    },
    source::table_is_allowed,
};

use super::{
    MysqlBinlogMessage, MysqlRowChange, MysqlStreamHandle, parser::format_mysql_source_offset,
    query::merge_gtid_into_set,
};

impl MysqlStreamHandle {
    fn tx_meta(&self) -> Option<TransactionMetadata> {
        self.current_tx_id.map(|tx_id| TransactionMetadata {
            tx_id,
            total_events: None,
            event_index: self.tx_buffer.next_index(),
        })
    }

    fn source_meta_at(
        &self,
        binlog_file: &str,
        binlog_pos: u32,
        timestamp_ms: u64,
    ) -> SourceMetadata {
        SourceMetadata {
            source_name: self.source_name.clone(),
            offset: format_mysql_source_offset(binlog_file, binlog_pos, &self.stream.gtid),
            timestamp: timestamp_ms,
        }
    }

    fn build_event(
        &self,
        op: Operation,
        change: MysqlRowChange,
        shape: Option<std::sync::Arc<crate::RowShape>>,
    ) -> Event {
        Event {
            // A row-based binlog event carries the whole prior row or none of it — MySQL
            // has no key-only pre-image, so there is no third case to distinguish here.
            before: change
                .before
                .map_or(BeforeImage::Unavailable, BeforeImage::full),
            after: change.after,
            op,
            // The start coordinate, known before any event is released: the commit's is
            // not known until the XID.
            source: SourceMetadata {
                source_name: self.source_name.clone(),
                offset: self.tx_event_offset.clone(),
                timestamp: self.current_commit_ts,
            },
            ts: self.current_commit_ts,
            schema: change.schema,
            table: change.table,
            primary_key: change.primary_key,
            snapshot: None,
            transaction: self.tx_meta(),
            envelope_version: EVENT_ENVELOPE_VERSION,
            shape,
            unavailable_columns: Vec::new(),
        }
    }

    /// The shape a row was captured under: the catalogue's, when it agrees with the row's
    /// own table map; see [`row_shape`](super::row_shape).
    async fn row_shape(
        &mut self,
        change: &MysqlRowChange,
    ) -> Option<std::sync::Arc<crate::RowShape>> {
        let schema = change.schema.as_deref()?;
        self.shapes
            .shape_for(schema, &change.table, &change.table_map)
            .await
    }

    fn commit_current_transaction(
        &mut self,
        tx_id: u64,
        timestamp_ms: u64,
        binlog_file: String,
        binlog_pos: u32,
        gtid: Option<String>,
    ) -> crate::core::Result<Vec<Event>> {
        self.current_commit_ts = timestamp_ms;
        self.current_tx_id = Some(tx_id);
        // The XID names the transaction's own GTID, already merged at its GTID event; a
        // union keeps the executed set whichever the caller passed.
        let effective_gtid = match gtid {
            Some(gtid) => merge_gtid_into_set(&self.stream.gtid, &gtid),
            None => self.stream.gtid.clone(),
        };
        let end = format_mysql_source_offset(&binlog_file, binlog_pos, &effective_gtid);
        let (mut events, layout) = self.tx_buffer.commit(&format!(
            "starting at {}",
            if self.tx_start.is_empty() {
                "the stream start"
            } else {
                self.tx_start.as_str()
            }
        ))?;
        // MySQL writes the commit time only at the XID: events released before it keep
        // their BEGIN's.
        for event in &mut events {
            event.ts = timestamp_ms;
            event.source.timestamp = timestamp_ms;
        }
        self.tx_boundaries.push_back(super::MysqlTxBoundary {
            tx_id,
            start: std::mem::take(&mut self.tx_start),
            end,
            layout,
        });
        while self.tx_boundaries.len() > super::MAX_TRACKED_TRANSACTIONS {
            self.tx_boundaries.pop_front();
        }

        self.stream.binlog_file = binlog_file;
        self.stream.binlog_pos = binlog_pos;
        self.stream.gtid = effective_gtid;

        self.events_polled = self.events_polled.saturating_add(events.len() as u64);
        self.current_tx_id = None;
        self.current_commit_ts = 0;

        Ok(events)
    }

    /// Hold an event of the open transaction, releasing what the buffer gives back.
    fn hold(&mut self, event: Event, released: &mut Vec<Event>) {
        let early = self.tx_buffer.push(event);
        self.events_polled = self.events_polled.saturating_add(early.len() as u64);
        released.extend(early);
    }

    pub(super) async fn process_messages(
        &mut self,
        messages: Vec<MysqlBinlogMessage>,
    ) -> crate::core::Result<Vec<Event>> {
        self.shapes.start_batch();
        let mut committed = Vec::new();
        for message in messages {
            match message {
                MysqlBinlogMessage::Begin {
                    tx_id,
                    timestamp_ms,
                } => {
                    self.current_tx_id = Some(tx_id);
                    self.current_commit_ts = timestamp_ms;
                    let before = self.gtid_before_tx.take();
                    self.tx_start = format_mysql_source_offset(
                        &self.stream.binlog_file,
                        self.stream.binlog_pos,
                        before.as_deref().unwrap_or(&self.stream.gtid),
                    );
                    self.tx_event_offset = format_mysql_source_offset(
                        &self.stream.binlog_file,
                        self.stream.binlog_pos,
                        self.tx_gtid.take().as_deref().unwrap_or(""),
                    );
                    // The checkpoint's in-transaction position belongs to the first
                    // transaction decoded: the stream resumed from just before it.
                    let skip = match self.pending_resume.take() {
                        Some(resume) => match crate::source::transaction::decide_resume(
                            &resume,
                            Some(tx_id),
                            &self.capture_filter,
                            "mysql",
                        )? {
                            crate::source::transaction::ResumeDecision::Skip(n) => n,
                            crate::source::transaction::ResumeDecision::ReplayWhole => 0,
                        },
                        None => 0,
                    };
                    self.tx_buffer.begin(skip);
                }
                MysqlBinlogMessage::WriteRows(change) => {
                    if table_is_allowed(
                        change.schema.as_deref(),
                        &change.table,
                        &self.table_include_list,
                        &self.table_exclude_list,
                    ) {
                        let shape = self.row_shape(&change).await;
                        let event = self.build_event(Operation::Insert, change, shape);
                        self.hold(event, &mut committed);
                    }
                }
                MysqlBinlogMessage::UpdateRows(change) => {
                    if table_is_allowed(
                        change.schema.as_deref(),
                        &change.table,
                        &self.table_include_list,
                        &self.table_exclude_list,
                    ) {
                        let shape = self.row_shape(&change).await;
                        let event = self.build_event(Operation::Update, change, shape);
                        self.hold(event, &mut committed);
                    }
                }
                MysqlBinlogMessage::DeleteRows(change) => {
                    if table_is_allowed(
                        change.schema.as_deref(),
                        &change.table,
                        &self.table_include_list,
                        &self.table_exclude_list,
                    ) {
                        let shape = self.row_shape(&change).await;
                        let event = self.build_event(Operation::Delete, change, shape);
                        self.hold(event, &mut committed);
                    }
                }
                MysqlBinlogMessage::Xid {
                    tx_id,
                    timestamp_ms,
                    binlog_file,
                    binlog_pos,
                    gtid,
                } => {
                    committed.extend(self.commit_current_transaction(
                        tx_id,
                        timestamp_ms,
                        binlog_file,
                        binlog_pos,
                        gtid,
                    )?);
                }
                MysqlBinlogMessage::Rotate {
                    binlog_file,
                    binlog_pos,
                } => {
                    self.stream.binlog_file = binlog_file;
                    self.stream.binlog_pos = binlog_pos;
                }
                MysqlBinlogMessage::Gtid { gtid } => {
                    // Union, never overwrite — see `merge_gtid_into_set`. Replacing the
                    // executed set with a single GTID makes the checkpoint claim the
                    // replica has executed only that one transaction, so resuming from
                    // it replays everything before it.
                    self.gtid_before_tx = Some(self.stream.gtid.clone());
                    self.tx_gtid = Some(gtid.clone());
                    self.stream.gtid = merge_gtid_into_set(&self.stream.gtid, &gtid);
                }
                MysqlBinlogMessage::Ddl {
                    captured,
                    timestamp_ms,
                    binlog_file,
                    binlog_pos,
                } => {
                    if self.tx_buffer.next_index() > 0 {
                        if let Some(tx_id) = self.current_tx_id {
                            committed.extend(self.commit_current_transaction(
                                tx_id,
                                timestamp_ms,
                                binlog_file.clone(),
                                binlog_pos,
                                None,
                            )?);
                        } else {
                            self.tx_buffer.begin(0);
                        }
                    }

                    self.stream.binlog_file = binlog_file;
                    self.stream.binlog_pos = binlog_pos;
                    // Whatever the catalogue said about this table may be stale from here on,
                    // filtered or not: it is re-read before a later row may carry it.
                    self.shapes.invalidate(&captured.schema, &captured.table);
                    // The position advances whether or not the statement is emitted — a
                    // filtered DDL still moved the binlog on, and a checkpoint that
                    // pretended otherwise would replay it.
                    //
                    // The event itself is subject to the same include/exclude lists as
                    // every row event, or an operator who allow-listed `app.orders` would
                    // receive `ALTER TABLE` statements — full column lists included — for
                    // every other table on the server.
                    if table_is_allowed(
                        Some(captured.schema.as_str()),
                        &captured.table,
                        &self.table_include_list,
                        &self.table_exclude_list,
                    ) {
                        let offset = format_mysql_source_offset(
                            &self.stream.binlog_file,
                            self.stream.binlog_pos,
                            &self.stream.gtid,
                        );
                        let event = captured.to_event(&self.source_name, offset, timestamp_ms);
                        committed.push(event);
                        self.events_polled = self.events_polled.saturating_add(1);
                    }
                }
                MysqlBinlogMessage::Truncate {
                    schema,
                    table,
                    timestamp_ms,
                    binlog_file,
                    binlog_pos,
                } => {
                    // TRUNCATE is a DDL statement — it implicitly commits any open tx first.
                    if self.tx_buffer.next_index() > 0 {
                        if let Some(tx_id) = self.current_tx_id {
                            committed.extend(self.commit_current_transaction(
                                tx_id,
                                timestamp_ms,
                                binlog_file.clone(),
                                binlog_pos,
                                None,
                            )?);
                        } else {
                            self.tx_buffer.begin(0);
                        }
                    }

                    self.stream.binlog_file = binlog_file.clone();
                    self.stream.binlog_pos = binlog_pos;

                    if table_is_allowed(
                        schema.as_deref(),
                        &table,
                        &self.table_include_list,
                        &self.table_exclude_list,
                    ) {
                        let source = self.source_meta_at(&binlog_file, binlog_pos, timestamp_ms);
                        committed.push(Event {
                            before: BeforeImage::Unavailable,
                            after: None,
                            op: Operation::Truncate,
                            source,
                            ts: timestamp_ms,
                            schema,
                            table,
                            primary_key: None,
                            snapshot: None,
                            transaction: None,
                            envelope_version: EVENT_ENVELOPE_VERSION,
                            shape: None,
                            unavailable_columns: Vec::new(),
                        });
                        self.events_polled = self.events_polled.saturating_add(1);
                    }
                }
                MysqlBinlogMessage::Heartbeat => {}
            }
        }
        Ok(committed)
    }
}
