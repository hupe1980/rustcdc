use crate::{
    checkpoint::binlog_sequence,
    core::{
        BeforeImage, EVENT_ENVELOPE_VERSION, Error, Event, Operation, Result, SourceMetadata,
        TransactionMetadata,
    },
    source::{stable_hash, table_is_allowed, transaction::TxOrder},
};

use super::{
    MysqlBinlogMessage, MysqlRowChange, MysqlStreamHandle, ServerFlavor, gtid::GtidSet,
    mariadb_types, parser::format_mysql_source_offset,
};

impl MysqlStreamHandle {
    fn tx_meta(&self) -> Option<TransactionMetadata> {
        self.current_tx_id.map(|tx_id| TransactionMetadata {
            tx_id,
            total_events: None,
            event_index: self.tx_buffer.next_index(),
            log_order: None,
        })
    }

    /// The place of the transaction that begins at `binlog_pos` of the current file, in this
    /// server's binlog.
    fn tx_order(&self, binlog_pos: u64) -> Option<TxOrder> {
        let server = self.binlog_server.clone()?;
        let (base, _) = self.stream.binlog_file.rsplit_once('.')?;
        Some(TxOrder {
            scope: stable_hash(&[&[
                self.source_name.clone(),
                server,
                base.to_string(),
                self.capture_filter.clone(),
            ]]),
            position: [binlog_sequence(&self.stream.binlog_file)?, binlog_pos],
        })
    }

    /// The source of every event of the open transaction: where it starts, which is known
    /// before any event is released. The commit's coordinate is not known until the commit.
    fn tx_source(&self) -> SourceMetadata {
        SourceMetadata {
            source_name: self.source_name.clone(),
            offset: self.tx_event_offset.clone(),
            timestamp: self.current_commit_ts,
        }
    }

    fn is_allowed(&self, schema: Option<&str>, table: &str) -> bool {
        table_is_allowed(
            schema,
            table,
            &self.table_include_list,
            &self.table_exclude_list,
        )
    }

    /// What an error calls the open transaction.
    fn tx_label(&self) -> String {
        let start = if self.tx_start.is_empty() {
            "the stream start"
        } else {
            self.tx_start.as_str()
        };
        format!("starting at {start}")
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
            source: self.tx_source(),
            ts: self.current_commit_ts,
            schema: change.schema,
            table: change.table,
            primary_key: (!change.table_map.primary_key.is_empty())
                .then(|| change.table_map.primary_key.clone()),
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

    /// End the open transaction at `binlog_file:binlog_pos`, returning the events still held.
    fn end_transaction(
        &mut self,
        tx_id: u64,
        timestamp_ms: u64,
        binlog_file: String,
        binlog_pos: u64,
    ) -> Result<Vec<Event>> {
        self.merge_announced_gtid()?;
        let end =
            format_mysql_source_offset(&binlog_file, binlog_pos, &self.stream.executed.to_string());
        let label = self.tx_label();
        let (mut events, layout) = self.tx_buffer.commit(&label)?;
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

        self.events_polled = self.events_polled.saturating_add(events.len() as u64);
        self.current_tx_id = None;
        self.current_commit_ts = 0;

        Ok(events)
    }

    /// Add the announced GTID to the executed set: what it named has ended.
    ///
    /// A union, never an overwrite. A set holding one GTID tells the server this replica
    /// executed only that transaction, and it resends everything before it. MariaDB's
    /// `domain-server-sequence` is not a member of a set, and that stream resumes by file and
    /// position.
    fn merge_announced_gtid(&mut self) -> Result<()> {
        let Some(gtid) = self.tx_gtid.take() else {
            return Ok(());
        };
        if !self.stream.tracks_gtids || self.source_name == ServerFlavor::MariaDb.source_name() {
            return Ok(());
        }
        let executed = GtidSet::parse(&gtid).map_err(|error| {
            Error::SourceError(format!("mysql announced an unreadable GTID: {error}"))
        })?;
        self.stream.executed.merge(executed);
        Ok(())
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
    ) -> Result<Vec<Event>> {
        self.shapes.start_batch();
        let mut committed = Vec::new();
        for message in messages {
            match message {
                MysqlBinlogMessage::Begin {
                    tx_id,
                    timestamp_ms,
                    binlog_pos,
                } => {
                    if self.tx_buffer.next_index() > 0 {
                        return Err(Error::Unrecoverable(format!(
                            "the binlog began a transaction before the one {} ended. This \
                             connector did not recognise how that one ended, so it cannot tell \
                             whether its changes stand",
                            self.tx_label()
                        )));
                    }
                    self.current_tx_id = Some(tx_id);
                    self.current_commit_ts = timestamp_ms;
                    self.tx_start = format_mysql_source_offset(
                        &self.stream.binlog_file,
                        binlog_pos,
                        &self.stream.executed.to_string(),
                    );
                    self.tx_event_offset = format_mysql_source_offset(
                        &self.stream.binlog_file,
                        binlog_pos,
                        self.tx_gtid.as_deref().unwrap_or(""),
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
                    let order = self.tx_order(binlog_pos);
                    self.tx_buffer.begin(skip, order);
                }
                MysqlBinlogMessage::WriteRows(change) => {
                    self.hold_row(Operation::Insert, change, &mut committed)
                        .await?;
                }
                MysqlBinlogMessage::UpdateRows(change) => {
                    self.hold_row(Operation::Update, change, &mut committed)
                        .await?;
                }
                MysqlBinlogMessage::DeleteRows(change) => {
                    self.hold_row(Operation::Delete, change, &mut committed)
                        .await?;
                }
                MysqlBinlogMessage::Commit {
                    tx_id,
                    timestamp_ms,
                    binlog_file,
                    binlog_pos,
                } => {
                    committed.extend(self.end_transaction(
                        tx_id,
                        timestamp_ms,
                        binlog_file,
                        binlog_pos,
                    )?);
                }
                MysqlBinlogMessage::Rollback {
                    tx_id,
                    timestamp_ms,
                    binlog_file,
                    binlog_pos,
                } => {
                    let label = self.tx_label();
                    self.tx_buffer.roll_back(&label)?;
                    self.end_transaction(tx_id, timestamp_ms, binlog_file, binlog_pos)?;
                }
                MysqlBinlogMessage::XaPrepare {
                    tx_id,
                    timestamp_ms,
                    binlog_file,
                    binlog_pos,
                } => {
                    // The outcome comes in a later transaction, possibly days later, and the
                    // checkpoint cannot stay before the prepare while the rest moves on.
                    if self.tx_buffer.next_index() > 0 {
                        return Err(Error::Unrecoverable(format!(
                            "the XA transaction {} changed captured tables and ended in XA \
                             PREPARE. Two-phase XA transactions are not supported: whether its \
                             changes stand is decided later, and this connector will not guess. \
                             Exclude the tables that XA transactions write, or have the \
                             application use XA COMMIT ... ONE PHASE; then take a new snapshot \
                             and start from its position",
                            self.tx_label()
                        )));
                    }
                    self.end_transaction(tx_id, timestamp_ms, binlog_file, binlog_pos)?;
                }
                MysqlBinlogMessage::Rotate {
                    binlog_file,
                    binlog_pos,
                    server,
                } => {
                    self.stream.binlog_file = binlog_file;
                    self.stream.binlog_pos = binlog_pos;
                    self.binlog_server = Some(server);
                }
                MysqlBinlogMessage::Gtid { gtid } => {
                    if let Some(open) = &self.tx_gtid {
                        return Err(Error::Unrecoverable(format!(
                            "the binlog announced {gtid} before anything ended {open}. This \
                             connector did not recognise what {open} did, and will not record \
                             it as delivered"
                        )));
                    }
                    self.tx_gtid = Some(gtid);
                }
                MysqlBinlogMessage::Ddl { captured } => {
                    // Whatever the catalogue said about this table may be stale from here on,
                    // filtered or not: it is re-read before a later row may carry it.
                    self.shapes.invalidate(&captured.schema, &captured.table);
                    // Subject to the same lists as every row event, or an operator who
                    // allow-listed `app.orders` would receive the full column lists of every
                    // other table on the server.
                    if self.is_allowed(Some(captured.schema.as_str()), &captured.table) {
                        let mut event = captured.to_event(
                            &self.source_name,
                            self.tx_event_offset.clone(),
                            self.current_commit_ts,
                        );
                        event.transaction = self.tx_meta();
                        self.hold(event, &mut committed);
                    }
                }
                MysqlBinlogMessage::Truncate { schema, table } => {
                    if self.is_allowed(schema.as_deref(), &table) {
                        let event = Event {
                            before: BeforeImage::Unavailable,
                            after: None,
                            op: Operation::Truncate,
                            source: self.tx_source(),
                            ts: self.current_commit_ts,
                            schema,
                            table,
                            primary_key: None,
                            snapshot: None,
                            transaction: self.tx_meta(),
                            envelope_version: EVENT_ENVELOPE_VERSION,
                            shape: None,
                            unavailable_columns: Vec::new(),
                        };
                        self.hold(event, &mut committed);
                    }
                }
            }
        }
        Ok(committed)
    }

    /// Hold a row of a captured table: the provider decodes no other.
    async fn hold_row(
        &mut self,
        op: Operation,
        mut change: MysqlRowChange,
        released: &mut Vec<Event>,
    ) -> Result<()> {
        let shape = self.row_shape(&change).await;
        if self.source_name == ServerFlavor::MariaDb.source_name() {
            self.name_mariadb_values(&mut change)?;
        }
        let event = self.build_event(op, change, shape);
        self.hold(event, released);
        Ok(())
    }

    /// Write `uuid`, `inet4` and `inet6` values as the server does, and refuse a fraction whose
    /// width was guessed when the row was decoded.
    ///
    /// By column, not by row shape: a catalogue ahead of the row differs in some other column
    /// and still says what this one is.
    fn name_mariadb_values(&self, change: &mut MysqlRowChange) -> Result<()> {
        let mut candidates = change.table_map.undescribed_by_mariadb().peekable();
        if candidates.peek().is_none() {
            return Ok(());
        }
        let schema = change.schema.as_deref().unwrap_or_default();
        let declared = self.shapes.declared(schema, &change.table)?;
        let columns = declared.as_deref().and_then(crate::RowShape::columns);
        for candidate in candidates {
            let name = candidate.name.as_str();
            let Some(column) = columns
                .unwrap_or_default()
                .iter()
                .find(|column| column.name == name)
            else {
                continue;
            };
            if candidate.old_temporal {
                super::query::refuse_undescribed_fraction(
                    schema,
                    &change.table,
                    name,
                    &column.data_type,
                )?;
                continue;
            }
            for row in [&mut change.before, &mut change.after] {
                if let Some(value) = row.as_mut().and_then(|row| row.get_mut(name))
                    && let Some(hex) = value.as_str()
                    && let Some(text) = mariadb_types::text(&column.data_type, hex)
                {
                    *value = text.into();
                }
            }
        }
        Ok(())
    }
}
