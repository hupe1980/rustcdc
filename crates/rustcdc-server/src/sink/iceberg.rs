//! The Iceberg sink: one typed table per source table or event type (or one event log),
//! effectively once through a writer marker in every snapshot it commits.
//!
//! Each event is routed when it is sent — to its typed table, the dead-letter table, or the
//! event log — and numbered once from the durable checkpoint. Each table keeps its own
//! resume filter, armed from the newest marker of this writer in that table, so a restart
//! skips exactly what each table already holds, even when a crash fell between the commits
//! of two tables of one flush.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

use arrow_array::RecordBatch;
use iceberg::ErrorKind;
use iceberg::arrow::{RecordBatchPartitionSplitter, schema_to_arrow_schema};
use iceberg::spec::{DataFile, DataFileFormat, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use iceberg_catalog_s3tables::{
    S3TABLES_CATALOG_PROP_ENDPOINT_URL, S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN,
    S3TablesCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use rustcdc::{
    core::{BeforeImage, Error as RtError, Event, Operation},
    sink::SinkAdapter,
};
use tokio::time::{Duration, sleep};

use crate::config::schema::IcebergSinkConfig;
use crate::config::sink::{IcebergCatalogConfig, IcebergLayout};
use crate::sink::resume::{Counter, Position, ResumeFilter, Skips};
use crate::topic::TopicTemplate;

mod auth;
mod dead_letter;
pub(crate) mod json_schema;
mod log_table;
mod typed;

pub(crate) use dead_letter::Reason;
use dead_letter::Refusal;
use json_schema::EventSchema;
use typed::{Dialect, Row, Value};

/// Snapshot-summary keys this sink writes on every commit.
const SUMMARY_WRITER: &str = "rustcdc.writer";
const SUMMARY_POSITION: &str = "rustcdc.position";
const SUMMARY_COMMIT: &str = "rustcdc.commit";

/// The change columns every typed row carries after the source's columns.
const CHANGE_COLUMNS: [(&str, PrimitiveType); 6] = [
    ("_cdc_op", PrimitiveType::String),
    ("_cdc_ts", PrimitiveType::Timestamptz),
    ("_cdc_source_ts", PrimitiveType::Timestamptz),
    ("_cdc_source_offset", PrimitiveType::String),
    ("_cdc_source_table", PrimitiveType::String),
    ("_cdc_key_only", PrimitiveType::Boolean),
];

/// The property a table declares encryption with. This sink has no KMS, and on a format
/// version 1 or 2 table iceberg-rust loads such a table and writes plaintext into it.
const ENCRYPTION_KEY_ID: &str = "encryption.key-id";

/// Who the sink writes as, and the durable checkpoint its positions count from.
#[derive(Debug, Clone)]
pub(crate) struct Writer {
    pub(crate) id: String,
    pub(crate) durable: crate::state::DurableCheckpoint,
}

/// The newest snapshot this writer committed, as its summary records it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Marker {
    snapshot_id: i64,
    position: Position,
    commit: String,
}

/// A commit whose outcome the catalog did not report: it may or may not have landed.
#[derive(Debug)]
struct Unconfirmed {
    commit: String,
    files: Vec<String>,
}

/// What a table is, which decides what the sink checks before writing to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Typed,
    DeadLetter,
    EventLog,
}

impl Kind {
    fn fixed_schema(self) -> Option<(iceberg::Result<Schema>, &'static str)> {
        match self {
            Self::Typed => None,
            Self::DeadLetter => Some((dead_letter::schema(), "the rustcdc dead-letter table")),
            Self::EventLog => Some((log_table::schema(), "the rustcdc event log")),
        }
    }
}

/// One table this sink writes: its last loaded state, resume filter and buffered rows.
#[derive(Debug)]
struct Destination {
    kind: Kind,
    table: Table,
    filter: ResumeFilter,
    /// The commit id of this writer's newest marker here, as this process last saw it. Any
    /// other newest marker of this writer means a second writer commits under the same id.
    last_commit: Option<String>,
    rows: Vec<Row>,
    /// The position of the last buffered row: the marker of the next commit.
    end: Option<Position>,
    /// Dead-letter rows buffered per reason, counted once they are committed.
    reasons: BTreeMap<Reason, u64>,
    /// Settled before anything else is buffered: the runtime re-sends the batch.
    unconfirmed: Option<Unconfirmed>,
}

/// A source column, or a schema property, as the column of a typed table.
#[derive(Debug, Clone)]
struct Column {
    name: String,
    ty: PrimitiveType,
    required: bool,
}

/// How an event's values are typed.
enum Typing {
    Shape(Dialect),
    Schema(Arc<EventSchema>),
}

/// Typed table names given by the `table` template, and who claimed each.
#[derive(Debug)]
struct Names {
    template: TopicTemplate,
    /// Rendered name → (the `schema.table` that first claimed it, whether rewriting
    /// characters was needed to get there).
    origins: HashMap<String, (String, bool)>,
}

impl Names {
    /// The table for `(schema, table)`. Two sources share one table when the template
    /// says so; two that meet only because characters were rewritten are refused.
    fn resolve(&mut self, schema: Option<&str>, table: &str) -> rustcdc::core::Result<String> {
        let (name, rewritten) =
            table_name(&self.template, schema, table).map_err(RtError::ConfigError)?;
        let qualified = crate::topic::qualified(schema, table);
        match self.origins.get(&name) {
            Some((origin, origin_rewritten))
                if *origin != qualified && (rewritten || *origin_rewritten) =>
            {
                Err(RtError::ConfigError(format!(
                    "Iceberg table name '{name}' is claimed by both '{origin}' and '{qualified}': \
                     each becomes it only once characters outside [A-Za-z0-9_] are replaced. \
                     Rename one, or set sink.iceberg.table so their names differ."
                )))
            }
            Some(_) => Ok(name),
            None => {
                self.origins.insert(name.clone(), (qualified, rewritten));
                Ok(name)
            }
        }
    }
}

/// The Iceberg table `template` names for `(schema, table)`: placeholders substituted, and
/// every character outside `[A-Za-z0-9_]` replaced by `_`. `true` when one was replaced.
pub(crate) fn table_name(
    template: &TopicTemplate,
    schema: Option<&str>,
    table: &str,
) -> Result<(String, bool), String> {
    let raw = template
        .substitute(schema, table)
        .map_err(|e| e.to_string())?;
    let name: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if name.is_empty() {
        return Err(format!(
            "sink.iceberg.table {:?} renders an empty name for '{table}'",
            template.source()
        ));
    }
    let rewritten = name != raw;
    Ok((name, rewritten))
}

pub struct IcebergSink {
    cfg: IcebergSinkConfig,
    writer: Writer,
    counter: Counter,
    skips: Skips,
    /// Event schemas by table name, for events without a row shape.
    schemas: HashMap<String, Arc<EventSchema>>,
    /// `table_per_source` only.
    names: Option<Names>,
    /// The event log, or the dead-letter table.
    fixed: String,
    destinations: BTreeMap<String, Destination>,
    /// A commit failed: the next `send` or `flush` re-reads every table's marker first.
    needs_reconcile: bool,
    pending_rows: usize,
    /// Running byte estimate of the buffered rows, for `cfg.max_pending_bytes`.
    pending_bytes: usize,
    closed: bool,
    /// Behind the `Catalog` trait rather than a concrete `RestCatalog`, so the REST and
    /// S3 Tables backends share every code path that follows.
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
    /// Counts data files written to storage that could not be committed to the
    /// Iceberg catalog (orphaned by a terminal commit failure). Non-zero values
    /// indicate storage bloat that an operator should clean up manually.
    orphaned_data_files_total: Arc<AtomicU64>,
    /// Committed dead-letter rows, by `Reason::ALL` index.
    dead_letter_rows: [u64; Reason::ALL.len()],
    /// Epoch-millis of the last snapshot-expiry run; `0` means "never run".
    last_snapshot_expiry_ms: Arc<AtomicU64>,
}

/// Wall-clock milliseconds since the Unix epoch.
fn now_epoch_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Milliseconds as Iceberg's microseconds.
fn micros(ms: u64) -> i64 {
    i64::try_from(ms.saturating_mul(1_000)).unwrap_or(i64::MAX)
}

/// The operation as its envelope value: `insert`, `update`, `delete`, `read`, ….
fn operation(event: &Event) -> String {
    serde_json::to_value(event.op)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

impl IcebergSink {
    pub(crate) async fn open(
        cfg: &IcebergSinkConfig,
        writer: Writer,
    ) -> rustcdc::core::Result<Self> {
        cfg.validate().map_err(RtError::ConfigError)?;
        let catalog = build_catalog(cfg).await?;
        Self::open_with_catalog(cfg, catalog, writer).await
    }

    /// Open against a catalog the caller built: the seam the tests use to run the real
    /// write and commit path against an in-process catalog.
    pub(crate) async fn open_with_catalog(
        cfg: &IcebergSinkConfig,
        catalog: Arc<dyn Catalog>,
        writer: Writer,
    ) -> rustcdc::core::Result<Self> {
        let namespace = NamespaceIdent::new(cfg.namespace.clone());
        if !catalog
            .namespace_exists(&namespace)
            .await
            .map_err(map_iceberg_error)?
        {
            catalog
                .create_namespace(&namespace, HashMap::new())
                .await
                .map_err(map_iceberg_error)?;
        }
        let mut schemas = HashMap::new();
        for (key, text) in &cfg.json_schemas {
            let schema = EventSchema::parse(key, text).map_err(RtError::ConfigError)?;
            schemas.insert(key.clone(), Arc::new(schema));
        }
        let (fixed, kind, names) = match cfg.layout {
            IcebergLayout::EventLog => (cfg.table_template().to_string(), Kind::EventLog, None),
            IcebergLayout::TablePerSource => (
                cfg.dead_letter_table.clone(),
                Kind::DeadLetter,
                Some(Names {
                    template: TopicTemplate::parse(cfg.table_template())
                        .map_err(RtError::ConfigError)?,
                    origins: HashMap::new(),
                }),
            ),
        };
        let mut sink = Self {
            cfg: cfg.clone(),
            writer,
            counter: Counter::default(),
            skips: Skips::default(),
            schemas,
            names,
            fixed: fixed.clone(),
            destinations: BTreeMap::new(),
            needs_reconcile: false,
            pending_rows: 0,
            pending_bytes: 0,
            closed: false,
            catalog,
            namespace,
            orphaned_data_files_total: Arc::new(AtomicU64::new(0)),
            dead_letter_rows: [0; Reason::ALL.len()],
            last_snapshot_expiry_ms: Arc::new(AtomicU64::new(0)),
        };
        // Created up front, so where refused rows go is visible before the first one.
        let Some((schema, _)) = kind.fixed_schema() else {
            return Err(not_loaded(&fixed));
        };
        sink.load_destination(&fixed, kind, || schema).await?;
        Ok(sink)
    }

    fn ident(&self, name: &str) -> TableIdent {
        TableIdent::new(self.namespace.clone(), name.to_string())
    }

    /// Load `name`, creating it with `schema()` when absent, check it, and arm its filter
    /// from this writer's newest marker there.
    async fn load_destination(
        &mut self,
        name: &str,
        kind: Kind,
        schema: impl FnOnce() -> iceberg::Result<Schema>,
    ) -> rustcdc::core::Result<()> {
        let ident = self.ident(name);
        let table = if self
            .catalog
            .table_exists(&ident)
            .await
            .map_err(map_iceberg_error)?
        {
            self.catalog
                .load_table(&ident)
                .await
                .map_err(map_iceberg_error)?
        } else {
            // The catalog places it: S3 Tables refuses a location set by the writer, and a
            // REST catalog derives one from its warehouse.
            let creation = TableCreation::builder()
                .name(name.to_string())
                .schema(schema().map_err(map_iceberg_error)?)
                .properties(self.cfg.table_properties.clone())
                .build();
            self.catalog
                .create_table(&self.namespace, creation)
                .await
                .map_err(map_iceberg_error)?
        };
        check(&table, kind)?;
        let marker = newest_marker(&table, &self.writer.id)?;
        if let Some(marker) = marker.as_ref() {
            tracing::info!(
                writer = %self.writer.id,
                table = %ident,
                snapshot_id = marker.snapshot_id,
                position = %marker.position.encode(),
                "iceberg sink resumes after its last committed snapshot"
            );
        }
        self.destinations.insert(
            name.to_string(),
            Destination {
                kind,
                table,
                filter: ResumeFilter::new(marker.as_ref().map(|m| m.position.clone())),
                last_commit: marker.map(|m| m.commit),
                rows: Vec::new(),
                end: None,
                reasons: BTreeMap::new(),
                unconfirmed: None,
            },
        );
        Ok(())
    }

    /// Load a table again and refuse it if it is no longer one this sink can write: another
    /// engine may have changed it since the last load.
    async fn load_checked_table(&self, name: &str, kind: Kind) -> rustcdc::core::Result<Table> {
        let table = self
            .catalog
            .load_table(&self.ident(name))
            .await
            .map_err(map_iceberg_error)?;
        check(&table, kind)?;
        Ok(table)
    }

    pub async fn send_event_json_bytes(
        &mut self,
        event: &Event,
        _event_json: &[u8],
    ) -> rustcdc::core::Result<()> {
        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }
        // Settled before anything is buffered: the resume filter runs on the way in, and the
        // runtime is re-sending a batch whose commit may already be in the table.
        self.reconcile().await?;

        let checkpoint = self.writer.durable.get();
        let position = self.counter.next(checkpoint, &event.source.offset);
        // Numbered, not written: a typed table's schema follows the rows themselves.
        if self.names.is_some() && event.op == Operation::SchemaChange {
            return Ok(());
        }
        let (name, row, reason) = self.route(event).await?;
        let destination = self
            .destinations
            .get_mut(&name)
            .ok_or_else(|| not_loaded(&name))?;
        let deliver = self
            .skips
            .admit(
                &mut destination.filter,
                &position,
                &event.source.offset,
                "iceberg",
            )
            .map_err(|committed| {
                RtError::StateError(format!(
                    "Iceberg table '{}' holds rows of writer '{}' through checkpoint {} \
                     (snapshot marker '{}'), but this pipeline resumes from checkpoint {}: the \
                     checkpoint store was reset or restored, or another pipeline commits under \
                     this writer id. Resuming would skip or duplicate rows. Restore the \
                     checkpoint, or set sink.iceberg.writer_id to a new value to deliver from the \
                     restored checkpoint again.",
                    destination.table.identifier(),
                    self.writer.id,
                    committed.checkpoint,
                    committed.encode(),
                    checkpoint,
                ))
            })?;
        if !deliver {
            return Ok(());
        }

        let row_bytes = std::mem::size_of::<Row>()
            + row
                .iter()
                .map(|(k, v)| k.len() + value_bytes(v))
                .sum::<usize>();
        if self.pending_rows >= self.cfg.max_pending_events
            || self.pending_bytes + row_bytes > self.cfg.max_pending_bytes
        {
            tracing::warn!(
                metric = "rustcdc_iceberg_pending_limit_flush",
                pending_events = self.pending_rows,
                pending_bytes = self.pending_bytes,
                max_pending_events = self.cfg.max_pending_events,
                max_pending_bytes = self.cfg.max_pending_bytes,
                "iceberg pending buffer limit reached; triggering early flush"
            );
            self.commit_pending().await?;
        }

        let destination = self
            .destinations
            .get_mut(&name)
            .ok_or_else(|| not_loaded(&name))?;
        destination.rows.push(row);
        destination.end = Some(position);
        if let Some(reason) = reason {
            *destination.reasons.entry(reason).or_default() += 1;
        }
        self.pending_rows += 1;
        self.pending_bytes += row_bytes;
        Ok(())
    }

    /// Decode a serialised event and buffer it through the guarded path.
    pub async fn send_json_bytes(&mut self, event_json: &[u8]) -> rustcdc::core::Result<()> {
        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }

        let event: Event = serde_json::from_slice(event_json).map_err(|e| {
            RtError::SerializationError(format!("failed to decode event json: {e}"))
        })?;
        self.send_event_json_bytes(&event, event_json).await
    }

    /// The table `event` goes to and its row there; for a dead-lettered row, why.
    async fn route(
        &mut self,
        event: &Event,
    ) -> rustcdc::core::Result<(String, Row, Option<Reason>)> {
        let Some(names) = self.names.as_mut() else {
            return Ok((self.fixed.clone(), log_table::row(event)?, None));
        };
        let target = names.resolve(event.schema.as_deref(), &event.table)?;
        if target == self.fixed {
            return Err(RtError::ConfigError(format!(
                "'{}' is named Iceberg table '{target}', which is sink.iceberg.dead_letter_table. Set \
                 sink.iceberg.table or sink.iceberg.dead_letter_table so they differ.",
                event.qualified_table_name()
            )));
        }
        match self.typed_row(&target, event).await? {
            Ok(row) => Ok((target, row, None)),
            Err(refusal) => {
                let row = dead_letter::row(event, &target, &refusal)?;
                Ok((self.fixed.clone(), row, Some(refusal.reason)))
            }
        }
    }

    /// `event` as a row of typed table `target`, creating or widening the table on the way.
    async fn typed_row(
        &mut self,
        target: &str,
        event: &Event,
    ) -> rustcdc::core::Result<Result<Row, Refusal>> {
        let (typing, columns, key) = match self.columns(event) {
            Ok(found) => found,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let mut row = match convert(event, &typing, &columns) {
            Ok(row) => row,
            Err(refusal) => return Ok(Err(refusal)),
        };
        if let Some(conflict) = columns
            .iter()
            .find(|c| CHANGE_COLUMNS.iter().any(|(name, _)| *name == c.name))
        {
            return Ok(Err(Refusal::new(
                Reason::ColumnConflict,
                format!(
                    "source column {} has the name of a change column",
                    conflict.name
                ),
            )));
        }
        let key_only = row.remove(KEY_ONLY_MARK).is_some();
        add_change_columns(&mut row, event, key_only);

        if !self.destinations.contains_key(target) {
            let create = || typed_schema(&columns, &key);
            self.load_destination(target, Kind::Typed, create).await?;
        }
        let all: Vec<Column> = columns
            .iter()
            .cloned()
            .chain(CHANGE_COLUMNS.iter().map(|(name, ty)| Column {
                name: name.to_string(),
                ty: ty.clone(),
                required: true,
            }))
            .collect();
        let schema = self.widen(target, &all).await?;
        for column in &all {
            let Some(field) = schema.field_by_name(&column.name) else {
                return Err(RtError::StateError(format!(
                    "column {} is missing from Iceberg table '{target}' after it was added",
                    column.name
                )));
            };
            if field.field_type.as_ref() != &Type::Primitive(column.ty.clone()) {
                return Ok(Err(Refusal::new(
                    Reason::ColumnConflict,
                    format!(
                        "column {} is {} in the table and {} in the event",
                        column.name, field.field_type, column.ty
                    ),
                )));
            }
        }
        if let Some(field) = schema
            .as_struct()
            .fields()
            .iter()
            .find(|f| f.required && !row.contains_key(&f.name))
        {
            return Ok(Err(Refusal::new(
                Reason::MissingRequired,
                format!(
                    "column {} is required and the event has no value for it",
                    field.name
                ),
            )));
        }
        Ok(Ok(row))
    }

    /// The columns that type `event`, and its key: its table's JSON Schema when one is
    /// configured, else its row shape.
    fn columns(&self, event: &Event) -> Result<(Typing, Vec<Column>, Vec<String>), Refusal> {
        let event_key = event.primary_key.clone().unwrap_or_default();
        if let Some(schema) = self.schemas.get(&event.table) {
            let mut columns: Vec<Column> = schema
                .properties
                .iter()
                .map(|p| Column {
                    name: p.name.clone(),
                    ty: p.ty.clone(),
                    required: p.required,
                })
                .collect();
            // An outbox event's key (`aggregate_id`) is beside its payload, not in it.
            for key in &event_key {
                if schema.property(key).is_none() {
                    columns.push(Column {
                        name: key.clone(),
                        ty: PrimitiveType::String,
                        required: true,
                    });
                }
            }
            return Ok((Typing::Schema(Arc::clone(schema)), columns, event_key));
        }
        let Some(shape) = event.shape.as_deref() else {
            return Err(Refusal::new(
                Reason::NoShape,
                format!(
                    "the event has no row shape and sink.json_schemas has no schema for '{}'",
                    event.table
                ),
            ));
        };
        let Some(declared) = shape.columns() else {
            return Err(Refusal::new(
                Reason::NoShape,
                "the row shape arrived as an id without its columns",
            ));
        };
        let key = shape
            .primary_key()
            .map(<[String]>::to_vec)
            .unwrap_or(event_key);
        let dialect = Dialect::from_source_name(&event.source.source_name);
        let columns = declared
            .iter()
            .map(|c| Column {
                name: c.name.clone(),
                ty: typed::map_type(dialect, &c.data_type),
                required: key.contains(&c.name),
            })
            .collect();
        Ok((Typing::Shape(dialect), columns, key))
    }

    /// Add the columns of `wanted` the table lacks, as optional columns, and return its
    /// current schema. Never removes or retypes a column.
    async fn widen(&mut self, name: &str, wanted: &[Column]) -> rustcdc::core::Result<Arc<Schema>> {
        let mut backoff_ms = self.cfg.retry_backoff_ms;
        for attempt in 1..=self.cfg.max_commit_retries {
            let destination = &self.destinations[name];
            let schema = destination.table.metadata().current_schema().clone();
            let missing: Vec<&Column> = wanted
                .iter()
                .filter(|c| schema.field_by_name(&c.name).is_none())
                .collect();
            if missing.is_empty() {
                return Ok(schema);
            }
            let tx = Transaction::new(&destination.table);
            let mut action = tx.update_schema();
            for column in &missing {
                action = action.add_column(AddColumn::optional(
                    &column.name,
                    Type::Primitive(column.ty.clone()),
                ));
            }
            let tx = action.apply(tx).map_err(map_iceberg_error)?;
            match tx.commit(self.catalog.as_ref()).await {
                Ok(table) => {
                    tracing::info!(
                        table = %table.identifier(),
                        columns = ?missing.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
                        "added source columns to the iceberg table"
                    );
                    self.destinations
                        .get_mut(name)
                        .ok_or_else(|| not_loaded(name))?
                        .table = table;
                }
                Err(err) if attempt < self.cfg.max_commit_retries && should_retry_commit(&err) => {
                    sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms.saturating_mul(2)).min(self.cfg.retry_backoff_max_ms);
                    let table = self.load_checked_table(name, Kind::Typed).await?;
                    self.destinations
                        .get_mut(name)
                        .ok_or_else(|| not_loaded(name))?
                        .table = table;
                }
                Err(err) => return Err(map_iceberg_error(err)),
            }
        }
        Err(RtError::StateError(format!(
            "could not add columns to Iceberg table '{name}' after {} attempts",
            self.cfg.max_commit_retries
        )))
    }

    /// Commit every table with buffered rows, each as one snapshot carrying this writer's
    /// marker.
    ///
    /// Whatever happens, the buffers are handed over: on success the rows are in their
    /// tables, and on failure the runtime re-sends the batch, which `reconcile` filters
    /// against what each table turns out to hold.
    async fn commit_pending(&mut self) -> rustcdc::core::Result<()> {
        if self.pending_rows == 0 {
            return Ok(());
        }
        let commit = uuid::Uuid::new_v4().to_string();
        let names: Vec<String> = self
            .destinations
            .iter()
            .filter(|(_, d)| !d.rows.is_empty())
            .map(|(name, _)| name.clone())
            .collect();
        let mut result = Ok(());
        for name in names {
            let Some(mut destination) = self.destinations.remove(&name) else {
                continue;
            };
            if result.is_ok() {
                result = self
                    .commit_destination(&name, &mut destination, &commit)
                    .await;
            }
            destination.rows.clear();
            destination.end = None;
            destination.reasons.clear();
            self.destinations.insert(name, destination);
        }
        self.pending_rows = 0;
        self.pending_bytes = 0;
        match result {
            Ok(()) => {
                self.maybe_expire_snapshots().await;
                Ok(())
            }
            Err(e) => {
                self.needs_reconcile = true;
                Err(e)
            }
        }
    }

    async fn commit_destination(
        &mut self,
        name: &str,
        destination: &mut Destination,
        commit: &str,
    ) -> rustcdc::core::Result<()> {
        let end = destination.end.clone().ok_or_else(|| {
            RtError::StateError("a buffered Iceberg batch has no end position".to_string())
        })?;
        let started_at = Instant::now();
        let snapshot_rows = destination.rows.len();
        let write_table = self.load_checked_table(name, destination.kind).await?;
        let batch = record_batch(&write_table, &destination.rows)?;
        let data_files = write_data_files(&write_table, batch).await?;
        let properties = HashMap::from([
            (SUMMARY_WRITER.to_string(), self.writer.id.clone()),
            (SUMMARY_POSITION.to_string(), end.encode()),
            (SUMMARY_COMMIT.to_string(), commit.to_string()),
        ]);

        let mut backoff_ms = self.cfg.retry_backoff_ms;
        for attempt in 1..=self.cfg.max_commit_retries {
            let table = match self.load_checked_table(name, destination.kind).await {
                Ok(table) => table,
                // Before the first attempt nothing can have landed; after one, the answer is
                // the table's, and it could not be read.
                Err(e) if attempt == 1 => {
                    self.discard_data_files(&write_table, &data_files).await;
                    return Err(e);
                }
                Err(e) => {
                    destination.unconfirmed = Some(unconfirmed(commit, &data_files));
                    return Err(e);
                }
            };
            // An earlier attempt failed after the catalog applied it.
            if attempt > 1 && commit_landed(&table, commit) {
                self.committed(
                    destination,
                    table,
                    commit,
                    snapshot_rows,
                    attempt,
                    started_at,
                );
                return Ok(());
            }
            // A marker of this writer that this process did not write. None proves nothing:
            // other writers' commits can expire this writer's snapshots.
            if let Some(newest) = newest_marker(&table, &self.writer.id)?
                && Some(&newest.commit) != destination.last_commit.as_ref()
            {
                self.discard_data_files(&write_table, &data_files).await;
                return Err(RtError::StateError(format!(
                    "another writer committed to Iceberg table '{}' under writer id '{}' \
                     (snapshot {}). Two writers sharing one id would skip each other's rows on \
                     restart. Give each pipeline its own sink.iceberg.writer_id.",
                    table.identifier(),
                    self.writer.id,
                    newest.snapshot_id,
                )));
            }

            let tx = Transaction::new(&table);
            let append_action = tx
                .fast_append()
                .set_snapshot_properties(properties.clone())
                .add_data_files(data_files.clone());
            let tx = append_action
                .apply(tx)
                .map_err(|e| RtError::StateError(format!("iceberg append action failed: {e}")))?;

            match tx.commit(self.catalog.as_ref()).await {
                Ok(table) => {
                    self.committed(
                        destination,
                        table,
                        commit,
                        snapshot_rows,
                        attempt,
                        started_at,
                    );
                    return Ok(());
                }
                Err(err) if attempt < self.cfg.max_commit_retries && should_retry_commit(&err) => {
                    tracing::warn!(
                        metric = "rustcdc_iceberg_commit",
                        outcome = "retry",
                        failure_class = commit_failure_class(&err),
                        attempt,
                        max_attempts = self.cfg.max_commit_retries,
                        backoff_ms,
                        retryable = err.retryable(),
                        error = %err,
                        "iceberg commit failed, retrying"
                    );
                    sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms.saturating_mul(2)).min(self.cfg.retry_backoff_max_ms);
                }
                Err(err) if commit_definitely_refused(&err) => {
                    tracing::error!(
                        metric = "rustcdc_iceberg_commit",
                        outcome = "failure",
                        failure_class = commit_failure_class(&err),
                        snapshot_rows,
                        attempt,
                        latency_us = started_at.elapsed().as_micros() as u64,
                        error = %err,
                        "iceberg commit refused; deleting the data files it would have added"
                    );
                    self.discard_data_files(&write_table, &data_files).await;
                    return Err(RtError::StateError(format!(
                        "iceberg commit to '{}' failed after {attempt} attempt(s): {err}",
                        table.identifier()
                    )));
                }
                Err(err) => {
                    tracing::warn!(
                        metric = "rustcdc_iceberg_commit",
                        outcome = "unknown",
                        failure_class = commit_failure_class(&err),
                        snapshot_rows,
                        attempt,
                        latency_us = started_at.elapsed().as_micros() as u64,
                        error = %err,
                        "the catalog did not say whether the iceberg commit landed; its files \
                         are kept and the table is asked before the batch is retried"
                    );
                    destination.unconfirmed = Some(unconfirmed(commit, &data_files));
                    // Transient: the runtime retries the batch in place, and `reconcile`
                    // skips what the table turns out to hold.
                    return Err(RtError::SourceError(format!(
                        "iceberg commit outcome unknown after {attempt} attempt(s): {err}"
                    )));
                }
            }
        }

        Err(RtError::StateError(
            "iceberg commit retry loop exhausted unexpectedly".to_string(),
        ))
    }

    fn committed(
        &mut self,
        destination: &mut Destination,
        table: Table,
        commit: &str,
        rows: usize,
        attempt: u32,
        started: Instant,
    ) {
        tracing::info!(
            metric = "rustcdc_iceberg_commit",
            outcome = "success",
            table = %table.identifier(),
            snapshot_rows = rows,
            attempt,
            retries = attempt - 1,
            latency_us = started.elapsed().as_micros() as u64,
            "iceberg commit completed"
        );
        for (reason, count) in &destination.reasons {
            self.dead_letter_rows[reason.index()] += count;
        }
        destination.last_commit = Some(commit.to_string());
        destination.table = table;
    }

    /// After a failed commit, learn from each table what landed before buffering again.
    ///
    /// The runtime re-sends the batch from its last acknowledgement, so the count rewinds to
    /// the last successful flush, and each table's filter is re-armed from its newest marker
    /// of this writer: rows a commit put there, early or unconfirmed, are skipped.
    async fn reconcile(&mut self) -> rustcdc::core::Result<()> {
        if !self.needs_reconcile {
            return Ok(());
        }
        let names: Vec<String> = self.destinations.keys().cloned().collect();
        for name in names {
            let kind = self
                .destinations
                .get(&name)
                .ok_or_else(|| not_loaded(&name))?
                .kind;
            let table = self.load_checked_table(&name, kind).await?;
            let destination = self
                .destinations
                .get_mut(&name)
                .ok_or_else(|| not_loaded(&name))?;
            if let Some(unconfirmed) = destination.unconfirmed.take() {
                if commit_landed(&table, &unconfirmed.commit) {
                    tracing::info!(
                        commit = %unconfirmed.commit,
                        table = %table.identifier(),
                        "the iceberg commit whose outcome was unknown landed; its rows are \
                         skipped on the retry"
                    );
                } else {
                    self.orphaned_data_files_total
                        .fetch_add(unconfirmed.files.len() as u64, Ordering::Relaxed);
                    tracing::warn!(
                        commit = %unconfirmed.commit,
                        table = %table.identifier(),
                        orphaned_paths = ?unconfirmed.files,
                        "the iceberg commit whose outcome was unknown did not land; its data \
                         files are referenced by no snapshot and are left for manual cleanup"
                    );
                }
            }
            let marker = newest_marker(&table, &self.writer.id)?;
            destination.last_commit = marker.as_ref().map(|m| m.commit.clone());
            destination.filter = ResumeFilter::new(marker.map(|m| m.position));
            destination.table = table;
        }
        self.counter.rewind();
        self.needs_reconcile = false;
        Ok(())
    }

    /// Best-effort delete of data files no snapshot will reference. Through the table's own
    /// `FileIO`, since a data file's path is a warehouse URI (`s3://…`), not a local path.
    async fn discard_data_files(&self, table: &Table, data_files: &[DataFile]) {
        let file_io = table.file_io();
        for path in data_files.iter().map(DataFile::file_path) {
            match file_io.delete(path).await {
                Ok(()) => {
                    tracing::info!(orphaned_path = %path, "deleted orphaned iceberg data file")
                }
                Err(e) => {
                    self.orphaned_data_files_total
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        orphaned_path = %path,
                        error = %e,
                        "failed to delete orphaned iceberg data file; manual cleanup required"
                    );
                }
            }
        }
    }

    /// Expire old snapshots of every table, at most once per
    /// `snapshot_expiry.interval_ms`.
    ///
    /// A CDC sink commits on every flush, so each table gains a snapshot per flush and its
    /// metadata is read in full on every planning pass. Nothing prunes that on its own.
    ///
    /// Failure is logged, never propagated: expiry is housekeeping, and the events it
    /// runs after are already durably committed.
    async fn maybe_expire_snapshots(&self) {
        let expiry = &self.cfg.snapshot_expiry;
        if !expiry.enabled {
            return;
        }

        let now_ms = now_epoch_ms();
        let last = self.last_snapshot_expiry_ms.load(Ordering::Relaxed);
        if last != 0 && now_ms.saturating_sub(last) < expiry.interval_ms {
            return;
        }
        if self
            .last_snapshot_expiry_ms
            .compare_exchange(last, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return;
        }

        let older_than_ms = now_ms.saturating_sub(expiry.older_than_ms) as i64;
        for name in self.destinations.keys() {
            let ident = self.ident(name);
            let result = async {
                let table = self.catalog.load_table(&ident).await?;
                // The table's owner turned garbage collection off, typically because a
                // maintenance job owns expiry; deleting its snapshots would override that.
                if !table.metadata().table_properties().gc_enabled()? {
                    return Ok(None);
                }
                let tx = Transaction::new(&table);
                let action = tx
                    .expire_snapshots()
                    .expire_older_than_ms(older_than_ms)
                    .retain_last(expiry.retain_last);
                let tx = action.apply(tx)?;
                tx.commit(self.catalog.as_ref()).await.map(Some)
            }
            .await;

            match result {
                Ok(None) => tracing::debug!(
                    metric = "rustcdc_iceberg_snapshot_expiry",
                    outcome = "skipped",
                    table = %ident,
                    "the table sets gc.enabled = false; snapshot expiry left to its owner"
                ),
                Ok(Some(_)) => tracing::info!(
                    metric = "rustcdc_iceberg_snapshot_expiry",
                    outcome = "success",
                    table = %ident,
                    retain_last = expiry.retain_last,
                    older_than_ms = expiry.older_than_ms,
                    "expired old iceberg snapshots"
                ),
                Err(e) => tracing::warn!(
                    metric = "rustcdc_iceberg_snapshot_expiry",
                    outcome = "failure",
                    table = %ident,
                    error = %e,
                    "iceberg snapshot expiry failed; table metadata will keep growing \
                     until the next attempt succeeds"
                ),
            }
        }
    }

    /// Data files no snapshot references that the sink failed to delete; each is left on
    /// storage for manual cleanup (`rustcdc_iceberg_orphaned_data_files_total`).
    pub fn orphaned_data_files_total(&self) -> u64 {
        self.orphaned_data_files_total.load(Ordering::Relaxed)
    }

    /// Committed dead-letter rows, by `Reason::ALL` index.
    pub(crate) fn dead_letter_rows(&self) -> [u64; Reason::ALL.len()] {
        self.dead_letter_rows
    }

    /// Rows skipped on resume, and resume boundaries that did not match.
    pub(crate) fn resume_counts(&self) -> (u64, u64) {
        (self.skips.rows_skipped, self.skips.boundary_mismatches)
    }
}

impl SinkAdapter for IcebergSink {
    fn name(&self) -> &str {
        "iceberg"
    }

    async fn send(&mut self, event: &Event) -> rustcdc::core::Result<()> {
        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }

        self.send_event_json_bytes(event, &[]).await
    }

    async fn flush(&mut self) -> rustcdc::core::Result<()> {
        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }

        self.reconcile().await?;
        self.commit_pending().await?;
        self.counter.flushed();
        Ok(())
    }

    async fn close(&mut self) -> rustcdc::core::Result<()> {
        if !self.closed {
            self.commit_pending().await?;
            self.closed = true;
        }
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    fn delivery_guarantee(&self) -> rustcdc::sink::SinkDeliveryGuarantee {
        // Each snapshot carries this writer's position, and a restart skips what each table
        // already holds.
        rustcdc::sink::SinkDeliveryGuarantee::EffectivelyOnce
    }
}

/// A table the sink expected to have loaded is not in its map: a defect, reported rather than
/// panicking mid-flush.
fn not_loaded(name: &str) -> RtError {
    RtError::StateError(format!("iceberg table '{name}' is not loaded"))
}

/// A key the conversion leaves in a row to say the event's pre-image held only its key.
/// Never a column: `add_change_columns` turns it into `_cdc_key_only`.
const KEY_ONLY_MARK: &str = "\0key_only";

/// The row `event` carries, as its typed columns. Principle: a value the source withheld is
/// never written as NULL.
fn convert(event: &Event, typing: &Typing, columns: &[Column]) -> Result<Row, Refusal> {
    let (image, key_only) = match event.op {
        Operation::Insert | Operation::Update | Operation::Read => {
            if !event.unavailable_columns.is_empty() {
                return Err(withheld(&event.unavailable_columns));
            }
            (event.after.as_ref(), false)
        }
        Operation::Delete => match &event.before {
            BeforeImage::Full {
                row,
                unavailable_columns,
            } => {
                if !unavailable_columns.is_empty() {
                    return Err(withheld(unavailable_columns));
                }
                (Some(row), false)
            }
            BeforeImage::KeyOnly { key } => (Some(key), true),
            _ => {
                return Err(Refusal::new(
                    Reason::NoRow,
                    "a delete without a pre-image carries no row; set REPLICA IDENTITY (or \
                     the source's equivalent) so deletes carry at least the key",
                ));
            }
        },
        _ => {
            return Err(Refusal::new(
                Reason::NoRow,
                format!("a {} event carries no row", operation(event)),
            ));
        }
    };
    let Some(serde_json::Value::Object(image)) = image else {
        return Err(Refusal::new(
            Reason::NoRow,
            "the event's row is not an object",
        ));
    };
    let mut row = Row::with_capacity(image.len() + CHANGE_COLUMNS.len());
    for (name, json) in image {
        let Some(column) = columns.iter().find(|c| c.name == *name) else {
            return Err(Refusal::new(
                Reason::UnknownField,
                format!("field {name} is not declared"),
            ));
        };
        if json.is_null() {
            continue;
        }
        let value = match typing {
            Typing::Shape(dialect) => typed::from_captured(*dialect, &column.ty, json),
            Typing::Schema(schema) => match schema.property(name) {
                Some(property) => property.value(json),
                None => typed::from_captured(Dialect::Unknown, &column.ty, json),
            },
        }
        .map_err(|why| Refusal::new(Reason::ValueMismatch, format!("column {name}: {why}")))?;
        row.insert(name.clone(), value);
    }
    // Required columns are checked against the table, whose schema is the one that binds.
    if key_only {
        row.insert(KEY_ONLY_MARK.to_string(), Value::Bool(true));
    }
    Ok(row)
}

fn withheld(columns: &[String]) -> Refusal {
    Refusal::new(
        Reason::UnavailableColumns,
        format!(
            "the source withheld {}; writing NULL would claim a value the row never had",
            columns.join(", ")
        ),
    )
}

fn add_change_columns(row: &mut Row, event: &Event, key_only: bool) {
    let text = |s: String| Value::String(s);
    row.insert("_cdc_op".to_string(), text(operation(event)));
    row.insert("_cdc_ts".to_string(), Value::Timestamptz(micros(event.ts)));
    row.insert(
        "_cdc_source_ts".to_string(),
        Value::Timestamptz(micros(event.source.timestamp)),
    );
    row.insert(
        "_cdc_source_offset".to_string(),
        text(event.source.offset.clone()),
    );
    row.insert(
        "_cdc_source_table".to_string(),
        text(event.qualified_table_name()),
    );
    row.insert("_cdc_key_only".to_string(), Value::Bool(key_only));
}

/// A new typed table: the columns in order, then the change columns; the key columns are
/// required and its identifier fields.
fn typed_schema(columns: &[Column], key: &[String]) -> iceberg::Result<Schema> {
    let mut fields = Vec::with_capacity(columns.len() + CHANGE_COLUMNS.len());
    let mut identifiers = Vec::new();
    let mut id = 0;
    for column in columns {
        id += 1;
        let is_key = key.contains(&column.name);
        if is_key {
            identifiers.push(id);
        }
        let ty = Type::Primitive(column.ty.clone());
        fields.push(Arc::new(if column.required || is_key {
            NestedField::required(id, &column.name, ty)
        } else {
            NestedField::optional(id, &column.name, ty)
        }));
    }
    for (name, ty) in CHANGE_COLUMNS {
        id += 1;
        fields.push(Arc::new(NestedField::required(
            id,
            name,
            Type::Primitive(ty),
        )));
    }
    Schema::builder()
        .with_fields(fields)
        .with_identifier_field_ids(identifiers)
        .build()
}

fn value_bytes(value: &Value) -> usize {
    match value {
        Value::String(s) => s.len(),
        Value::Binary(b) => b.len(),
        _ => 16,
    }
}

fn unconfirmed(commit: &str, data_files: &[DataFile]) -> Unconfirmed {
    Unconfirmed {
        commit: commit.to_string(),
        files: data_files
            .iter()
            .map(|f| f.file_path().to_string())
            .collect(),
    }
}

/// `rows` as a batch of `table`'s current schema. A column no row has is all null, so a
/// column another engine added does not stop the sink.
fn record_batch(table: &Table, rows: &[Row]) -> rustcdc::core::Result<RecordBatch> {
    let arrow = Arc::new(
        schema_to_arrow_schema(table.metadata().current_schema()).map_err(map_iceberg_error)?,
    );
    let rows: Vec<&Row> = rows.iter().collect();
    let columns = arrow
        .fields()
        .iter()
        .map(|field| {
            if rows.iter().any(|row| row.contains_key(field.name())) {
                typed::array(field.data_type(), field.name(), &rows)
            } else {
                Ok(arrow_array::new_null_array(field.data_type(), rows.len()))
            }
        })
        .collect::<rustcdc::core::Result<Vec<_>>>()?;
    RecordBatch::try_new(arrow, columns)
        .map_err(|e| RtError::StateError(format!("failed to build record batch: {e}")))
}

/// Refuse a table this sink would write wrongly, naming the table and what is wrong.
fn check(table: &Table, kind: Kind) -> rustcdc::core::Result<()> {
    let name = table.identifier();
    let metadata = table.metadata();
    if metadata.properties().contains_key(ENCRYPTION_KEY_ID) {
        return Err(RtError::ConfigError(format!(
            "iceberg table {name} sets {ENCRYPTION_KEY_ID}; this sink cannot encrypt data \
             files and refuses to write plaintext into a table declared encrypted"
        )));
    }
    let Some((expected, what)) = kind.fixed_schema() else {
        return Ok(());
    };
    let expected = expected.map_err(map_iceberg_error)?;
    let actual = metadata.current_schema();
    let describe = |f: &NestedField| {
        format!(
            "{} {} {}",
            f.name,
            f.field_type,
            if f.required { "required" } else { "optional" }
        )
    };
    for want in expected.as_struct().fields() {
        match actual.field_by_id(want.id) {
            Some(have)
                if have.name == want.name
                    && have.field_type == want.field_type
                    && have.required == want.required => {}
            Some(have) => {
                return Err(RtError::ConfigError(format!(
                    "iceberg table {name} is not {what}: field {} is `{}`, expected `{}`",
                    want.id,
                    describe(have),
                    describe(want)
                )));
            }
            None => {
                return Err(RtError::ConfigError(format!(
                    "iceberg table {name} is not {what}: field {} (`{}`) is missing",
                    want.id,
                    describe(want)
                )));
            }
        }
    }
    if let Some(extra) = actual
        .as_struct()
        .fields()
        .iter()
        .find(|f| expected.field_by_id(f.id).is_none())
    {
        return Err(RtError::ConfigError(format!(
            "iceberg table {name} is not {what}: it has field {} (`{}`), which {what} does not",
            extra.id,
            describe(extra)
        )));
    }
    Ok(())
}

/// Build the configured catalog.
async fn build_catalog(cfg: &IcebergSinkConfig) -> rustcdc::core::Result<Arc<dyn Catalog>> {
    match &cfg.catalog {
        IcebergCatalogConfig::Rest(rest) => {
            let resolve = |secret: &rustcdc::SecretString, field: &str| {
                secret.resolve().map(|v| v.trim().to_string()).map_err(|e| {
                    RtError::ConfigError(format!(
                        "sink.iceberg.catalog.rest.{field} could not be resolved: {e}"
                    ))
                })
            };
            let mut props = HashMap::new();
            for (key, value) in &rest.properties {
                props.insert(
                    key.clone(),
                    resolve(value, &format!("properties.\"{key}\""))?,
                );
            }
            props.insert(
                REST_CATALOG_PROP_URI.to_string(),
                rest.uri.trim().to_string(),
            );
            if let Some(warehouse) = &rest.warehouse {
                props.insert(
                    REST_CATALOG_PROP_WAREHOUSE.to_string(),
                    warehouse.trim().to_string(),
                );
            }
            if let Some(token) = &rest.token {
                props.insert("token".to_string(), resolve(token, "token")?);
            }
            let mut builder = RestCatalogBuilder::default()
                // The backend follows each path's scheme, so the warehouse the catalog
                // chooses decides it; nothing here has to guess from the configured one.
                .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()));
            if let Some(credential) = &rest.credential {
                builder = builder.with_auth_manager(auth::RenewingAuthManager::new(
                    &resolve(credential, "credential")?,
                    rest.oauth2_server_uri.clone(),
                    rest.oauth2_scope.clone(),
                ));
            }
            Ok(Arc::new(
                builder
                    .load("cdc-rest", props)
                    .await
                    .map_err(map_iceberg_error)?,
            ))
        }
        IcebergCatalogConfig::S3Tables(s3) => {
            // No storage factory: S3 Tables owns the bucket and hands back its file IO.
            let mut props = HashMap::from([(
                S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
                s3.table_bucket_arn.trim().to_string(),
            )]);
            if let Some(endpoint) = &s3.endpoint_url {
                props.insert(
                    S3TABLES_CATALOG_PROP_ENDPOINT_URL.to_string(),
                    endpoint.trim().to_string(),
                );
            }
            Ok(Arc::new(
                S3TablesCatalogBuilder::default()
                    .load("cdc-s3tables", props)
                    .await
                    .map_err(map_iceberg_error)?,
            ))
        }
    }
}

/// Write `batch` as data files the way the table says: its `write.*` properties and its
/// default partition spec.
async fn write_data_files(
    table: &Table,
    batch: RecordBatch,
) -> rustcdc::core::Result<Vec<DataFile>> {
    let metadata = table.metadata();
    let properties = metadata.table_properties();
    let target_file_size = properties
        .write_target_file_size_bytes()
        .map_err(map_iceberg_error)?;
    let parquet =
        ParquetWriterBuilder::from_table_properties(&properties, metadata.current_schema().clone())
            .map_err(map_iceberg_error)?;
    let writer_builder = DataFileWriterBuilder::new(RollingFileWriterBuilder::new(
        parquet,
        target_file_size,
        table.file_io().clone(),
        DefaultLocationGenerator::new(metadata).map_err(map_iceberg_error)?,
        // A prefix per write: the generator numbers files from zero, so a prefix reused by
        // the next flush would overwrite a file an earlier snapshot already references.
        DefaultFileNameGenerator::new(
            format!("cdc-{}", uuid::Uuid::now_v7().simple()),
            None,
            DataFileFormat::Parquet,
        ),
    ));

    let spec = metadata.default_partition_spec();
    let groups = if spec.is_unpartitioned() {
        vec![(None, batch)]
    } else {
        RecordBatchPartitionSplitter::try_new_with_computed_values(
            metadata.current_schema().clone(),
            spec.clone(),
        )
        .and_then(|splitter| splitter.split(&batch))
        .map_err(map_iceberg_error)?
        .into_iter()
        .map(|(key, rows)| (Some(key), rows))
        .collect()
    };

    // One partition's writer is closed before the next opens: a batch can span thousands
    // of partitions (a backfill over `day(event_ts)`), and each open writer buffers a row
    // group.
    let mut data_files = Vec::new();
    for (partition, rows) in groups {
        let mut writer = writer_builder
            .build(partition)
            .await
            .map_err(map_iceberg_error)?;
        writer.write(rows).await.map_err(map_iceberg_error)?;
        data_files.extend(writer.close().await.map_err(map_iceberg_error)?);
    }
    Ok(data_files)
}

fn map_iceberg_error(err: iceberg::Error) -> RtError {
    RtError::StateError(format!("iceberg error: {err}"))
}

fn commit_failure_class(err: &iceberg::Error) -> &'static str {
    if err.kind() == ErrorKind::CatalogCommitConflicts {
        "catalog_commit_conflict"
    } else if err.retryable() {
        "retryable_commit_error"
    } else {
        "commit_error"
    }
}

fn should_retry_commit(err: &iceberg::Error) -> bool {
    matches!(
        commit_failure_class(err),
        "catalog_commit_conflict" | "retryable_commit_error"
    )
}

/// Whether the catalog certainly did not apply the commit.
///
/// Anything else — a 500, 502 or 504 ("the commit state is unknown"), a transport error after
/// the request left — may have landed, and deleting its files would leave a snapshot that
/// references files that are gone.
fn commit_definitely_refused(err: &iceberg::Error) -> bool {
    matches!(
        err.kind(),
        ErrorKind::CatalogCommitConflicts
            | ErrorKind::TableNotFound
            | ErrorKind::NamespaceNotFound
            | ErrorKind::DataInvalid
            | ErrorKind::PreconditionFailed
            | ErrorKind::FeatureUnsupported
    )
}

/// The current snapshot and its ancestors, newest first.
fn ancestry(table: &Table) -> impl Iterator<Item = &iceberg::spec::SnapshotRef> {
    let metadata = table.metadata();
    std::iter::successors(metadata.current_snapshot(), move |snapshot| {
        snapshot
            .parent_snapshot_id()
            .and_then(|id| metadata.snapshot_by_id(id))
    })
}

/// The newest snapshot `writer` committed, in the current snapshot's ancestry.
///
/// Snapshots of other writers — another pipeline, a compaction job — are passed over. A
/// marker of this writer that does not parse was not written by this sink, and nothing it
/// says can be compared, so it is refused rather than guessed at.
fn newest_marker(table: &Table, writer: &str) -> rustcdc::core::Result<Option<Marker>> {
    for snapshot in ancestry(table) {
        let properties = &snapshot.summary().additional_properties;
        if properties.get(SUMMARY_WRITER).map(String::as_str) != Some(writer) {
            continue;
        }
        let raw = properties.get(SUMMARY_POSITION).map(String::as_str);
        let position = raw.and_then(Position::parse).ok_or_else(|| {
            RtError::StateError(format!(
                "snapshot {} of Iceberg table '{}' names writer '{writer}' with position {:?}, \
                 which this sink did not write (it writes '<checkpoint>:<index>:<digest>'). \
                 Set sink.iceberg.writer_id to a new value.",
                snapshot.snapshot_id(),
                table.identifier(),
                raw,
            ))
        })?;
        return Ok(Some(Marker {
            snapshot_id: snapshot.snapshot_id(),
            position,
            commit: properties.get(SUMMARY_COMMIT).cloned().unwrap_or_default(),
        }));
    }
    Ok(None)
}

/// Whether a snapshot in the current ancestry carries commit id `commit`.
fn commit_landed(table: &Table, commit: &str) -> bool {
    ancestry(table).any(|snapshot| {
        snapshot
            .summary()
            .additional_properties
            .get(SUMMARY_COMMIT)
            .map(String::as_str)
            == Some(commit)
    })
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use arrow_array::{Array, StringArray};
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{FormatVersion, Transform, UnboundPartitionSpec};
    use iceberg::{Catalog, CatalogBuilder, Error, NamespaceIdent, TableCreation};
    use tokio::sync::Barrier;

    use super::*;
    use crate::config::schema::IcebergRestCatalogConfig;

    #[test]
    fn every_credential_file_io_property_must_be_deferred() {
        use crate::config::sink::iceberg_property_is_secret;
        use iceberg::io as p;
        for key in [
            p::S3_SECRET_ACCESS_KEY,
            p::S3_SESSION_TOKEN,
            p::S3_SSE_KEY,
            p::GCS_CREDENTIALS_JSON,
            p::GCS_TOKEN,
            p::ADLS_CONNECTION_STRING,
            p::ADLS_ACCOUNT_KEY,
            p::ADLS_SAS_TOKEN,
            p::ADLS_CLIENT_SECRET,
            p::OSS_ACCESS_KEY_SECRET,
            p::HF_TOKEN,
            "header.Authorization",
        ] {
            assert!(iceberg_property_is_secret(key), "{key} is a credential");
        }
        for key in [
            p::S3_ENDPOINT,
            p::S3_ACCESS_KEY_ID,
            p::S3_REGION,
            p::S3_PATH_STYLE_ACCESS,
            p::S3_SSE_TYPE,
            p::ADLS_ACCOUNT_NAME,
            p::GCS_PROJECT_ID,
            "header.X-Iceberg-Access-Delegation",
        ] {
            assert!(
                !iceberg_property_is_secret(key),
                "{key} is not a credential"
            );
        }
    }

    fn event(id: i64, table: &str, ts_ms: u64) -> Event {
        serde_json::from_value(serde_json::json!({
            "before": null,
            "after": { "id": id },
            "op": "insert",
            "source": { "source_name": "postgres", "offset": format!("lsn-{id}"), "timestamp": ts_ms },
            "ts": ts_ms,
            "schema": "public",
            "table": table,
            "primary_key": ["id"],
            "snapshot": null,
            "transaction": null,
            "envelope_version": 1
        }))
        .expect("event")
    }

    fn writer(id: &str) -> Writer {
        Writer {
            id: id.to_string(),
            durable: crate::state::DurableCheckpoint::default(),
        }
    }

    /// The event log: the marker and commit tests below run on it; the typed-table tests
    /// use `typed_cfg`.
    fn cfg() -> IcebergSinkConfig {
        IcebergSinkConfig {
            layout: IcebergLayout::EventLog,
            table: Some("events".to_string()),
            max_commit_retries: 10,
            retry_backoff_ms: 1,
            retry_backoff_max_ms: 5,
            ..typed_cfg()
        }
    }

    fn typed_cfg() -> IcebergSinkConfig {
        IcebergSinkConfig {
            max_commit_retries: 10,
            retry_backoff_ms: 1,
            retry_backoff_max_ms: 5,
            ..IcebergSinkConfig::with_catalog(IcebergCatalogConfig::Rest(
                IcebergRestCatalogConfig {
                    uri: "http://unused".to_string(),
                    warehouse: Some("file:///unused".to_string()),
                    token: None,
                    credential: None,
                    oauth2_server_uri: None,
                    oauth2_scope: None,
                    properties: Default::default(),
                },
            ))
        }
    }

    /// An in-process catalog over a local warehouse: the sink's real write and commit path,
    /// with no server.
    async fn catalog(warehouse: &Path) -> Arc<dyn Catalog> {
        Arc::new(
            MemoryCatalogBuilder::default()
                .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
                .load(
                    "test",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_string(),
                        format!("file://{}", warehouse.display()),
                    )]),
                )
                .await
                .expect("memory catalog"),
        )
    }

    /// Create `cdc.events` the way another tool would, before the sink opens.
    async fn precreate(catalog: &dyn Catalog, edit: impl FnOnce(TableCreation) -> TableCreation) {
        let ns = NamespaceIdent::new("cdc".to_string());
        catalog
            .create_namespace(&ns, HashMap::new())
            .await
            .expect("namespace");
        let creation = TableCreation::builder()
            .name("events".to_string())
            .schema(log_table::schema().expect("schema"))
            .build();
        catalog
            .create_table(&ns, edit(creation))
            .await
            .expect("create table");
    }

    async fn write(sink: &mut IcebergSink, events: &[Event]) -> rustcdc::core::Result<()> {
        for e in events {
            sink.send(e).await?;
        }
        sink.flush().await
    }

    async fn table(catalog: &dyn Catalog) -> Table {
        catalog
            .load_table(&TableIdent::new(
                NamespaceIdent::new("cdc".into()),
                "events".into(),
            ))
            .await
            .expect("load")
    }

    fn parquet_files(root: &Path) -> Vec<PathBuf> {
        let mut stack = vec![root.to_path_buf()];
        let mut files = Vec::new();
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else if path.extension().is_some_and(|e| e == "parquet") {
                    files.push(path);
                }
            }
        }
        files
    }

    /// Every row the table's current snapshot holds, read through its data files: a scan
    /// fails when the snapshot references a file that is gone.
    async fn scan_rows(catalog: &dyn Catalog) -> iceberg::Result<usize> {
        use futures::TryStreamExt;
        let table = table(catalog).await;
        if table.metadata().current_snapshot().is_none() {
            return Ok(0);
        }
        let batches: Vec<RecordBatch> = table
            .scan()
            .build()?
            .to_arrow()
            .await?
            .try_collect()
            .await?;
        Ok(batches.iter().map(RecordBatch::num_rows).sum())
    }

    /// A catalog that misbehaves on its next commits: `unknown` of them are applied and then
    /// answered as a REST catalog answers a 500 (the commit state is unknown), and `refused`
    /// of them are refused outright, as for a table that is gone.
    #[derive(Debug)]
    struct FlakyCatalog {
        inner: Arc<dyn Catalog>,
        unknown: AtomicU32,
        refused: AtomicU32,
        /// Commits that pass untouched before the others misbehave.
        pass_first: AtomicU32,
    }

    fn take(counter: &AtomicU32) -> bool {
        counter
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
    }

    #[async_trait::async_trait]
    impl Catalog for FlakyCatalog {
        async fn list_namespaces(
            &self,
            parent: Option<&NamespaceIdent>,
        ) -> iceberg::Result<Vec<NamespaceIdent>> {
            self.inner.list_namespaces(parent).await
        }
        async fn create_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> iceberg::Result<iceberg::Namespace> {
            self.inner.create_namespace(namespace, properties).await
        }
        async fn get_namespace(
            &self,
            namespace: &NamespaceIdent,
        ) -> iceberg::Result<iceberg::Namespace> {
            self.inner.get_namespace(namespace).await
        }
        async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
            self.inner.namespace_exists(namespace).await
        }
        async fn update_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> iceberg::Result<()> {
            self.inner.update_namespace(namespace, properties).await
        }
        async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
            self.inner.drop_namespace(namespace).await
        }
        async fn list_tables(
            &self,
            namespace: &NamespaceIdent,
        ) -> iceberg::Result<Vec<TableIdent>> {
            self.inner.list_tables(namespace).await
        }
        async fn create_table(
            &self,
            namespace: &NamespaceIdent,
            creation: TableCreation,
        ) -> iceberg::Result<Table> {
            self.inner.create_table(namespace, creation).await
        }
        async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
            self.inner.load_table(table).await
        }
        async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
            self.inner.drop_table(table).await
        }
        async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
            self.inner.purge_table(table).await
        }
        async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
            self.inner.table_exists(table).await
        }
        async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
            self.inner.rename_table(src, dest).await
        }
        async fn register_table(
            &self,
            table: &TableIdent,
            metadata_location: String,
        ) -> iceberg::Result<Table> {
            self.inner.register_table(table, metadata_location).await
        }
        async fn update_table(&self, commit: iceberg::TableCommit) -> iceberg::Result<Table> {
            if take(&self.pass_first) {
                return self.inner.update_table(commit).await;
            }
            if take(&self.refused) {
                return Err(Error::new(
                    iceberg::ErrorKind::TableNotFound,
                    "Tried to update a table that does not exist",
                ));
            }
            let table = self.inner.update_table(commit).await?;
            if take(&self.unknown) {
                return Err(Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "An unknown server-side problem occurred; the commit state is unknown.",
                ));
            }
            Ok(table)
        }
    }

    /// The catalog applied the commit and answered 500. The runtime retries the batch.
    #[tokio::test]
    async fn a_commit_whose_outcome_is_unknown_keeps_its_files_and_counts_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog: Arc<dyn Catalog> = Arc::new(FlakyCatalog {
            inner: catalog(dir.path()).await,
            unknown: AtomicU32::new(1),
            refused: AtomicU32::new(0),
            pass_first: AtomicU32::new(0),
        });
        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");
        let batch = [event(1, "users", 1), event(2, "users", 1)];

        write(&mut sink, &batch)
            .await
            .expect_err("the catalog answered with an unknown outcome");
        write(&mut sink, &batch).await.expect("the retried batch");

        assert_eq!(
            scan_rows(catalog.as_ref()).await.expect("the table reads"),
            2
        );
    }

    /// The catalog refused the commit: nothing references the files, so they are deleted.
    #[tokio::test]
    async fn a_definite_refusal_deletes_the_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog: Arc<dyn Catalog> = Arc::new(FlakyCatalog {
            inner: catalog(dir.path()).await,
            unknown: AtomicU32::new(0),
            refused: AtomicU32::new(1),
            pass_first: AtomicU32::new(0),
        });
        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");

        let error = write(&mut sink, &[event(1, "users", 1)])
            .await
            .expect_err("refused");
        assert!(!error.is_recoverable(), "{error}");
        assert!(parquet_files(dir.path()).is_empty());
    }

    /// The crash this sink is exactly-once against: the batch committed, the checkpoint did
    /// not move, and the restarted pipeline replays the batch.
    #[tokio::test]
    async fn a_restart_after_an_unrecorded_checkpoint_appends_nothing_twice() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let batch: Vec<Event> = (1..=3).map(|id| event(id, "users", 1)).collect();
        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");
        write(&mut sink, &batch).await.expect("commit");
        drop(sink);

        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("restart");
        let mut replay = batch.clone();
        replay.push(event(4, "users", 1));
        write(&mut sink, &replay).await.expect("replay");

        assert_eq!(scan_rows(catalog.as_ref()).await.expect("scan"), 4);
        assert_eq!(sink.resume_counts(), (3, 0));
        let metrics = crate::sink::BuiltSink::Iceberg(Box::new(sink)).delivery_metrics();
        assert_eq!(metrics.rows_skipped_on_resume_total, 3);
    }

    /// Another pipeline's snapshot says nothing about this one's events.
    #[tokio::test]
    async fn another_writers_marker_is_ignored() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let batch = [event(1, "users", 1), event(2, "users", 1)];
        let mut other = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("other"))
            .await
            .expect("open");
        write(&mut other, &batch).await.expect("other commits");

        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");
        write(&mut sink, &batch)
            .await
            .expect("this pipeline commits");

        assert_eq!(scan_rows(catalog.as_ref()).await.expect("scan"), 4);
    }

    /// The table is ahead of a checkpoint newer than the one resumed from: the checkpoint
    /// store was restored. No skip is right, so delivery stops.
    #[tokio::test]
    async fn a_marker_from_a_newer_checkpoint_stops_delivery() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let ahead = writer("sink");
        ahead.durable.set(5);
        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), ahead)
            .await
            .expect("open");
        write(&mut sink, &[event(1, "users", 1)])
            .await
            .expect("commit");

        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("restart");
        let error = sink
            .send(&event(1, "users", 1))
            .await
            .expect_err("a restored checkpoint is refused")
            .to_string();
        assert!(
            error.contains("checkpoint 5") && error.contains("checkpoint 0"),
            "{error}"
        );
        assert_eq!(scan_rows(catalog.as_ref()).await.expect("scan"), 1);
    }

    /// Two sinks under one writer id would skip each other's rows on restart: the second to
    /// commit is refused instead.
    #[tokio::test]
    async fn a_writer_id_shared_with_another_sink_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut first = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");
        let mut second = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");
        write(&mut first, &[event(1, "users", 1)])
            .await
            .expect("first commits");

        let error = write(&mut second, &[event(2, "users", 1)])
            .await
            .expect_err("the shared id is refused")
            .to_string();
        assert!(error.contains("writer_id"), "{error}");
        assert_eq!(scan_rows(catalog.as_ref()).await.expect("scan"), 1);
    }

    const DAY_MS: u64 = 86_400_000;

    #[tokio::test]
    async fn the_catalog_places_the_table_and_a_reopened_sink_appends() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;

        let pipeline = writer("sink");
        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), pipeline.clone())
            .await
            .expect("open");
        write(&mut sink, &[event(1, "users", 1), event(2, "users", 1)])
            .await
            .expect("write");
        drop(sink);
        // The state backend wrote the checkpoint after the flush.
        pipeline.durable.set(2);
        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), pipeline)
            .await
            .expect("reopen");
        write(&mut sink, &[event(3, "users", 1)])
            .await
            .expect("write again");

        let table = table(catalog.as_ref()).await;
        let warehouse = format!("file://{}", dir.path().display());
        assert!(
            table.metadata().location().starts_with(&warehouse),
            "{} is not under the warehouse",
            table.metadata().location()
        );
        assert_eq!(table.metadata().snapshots().count(), 2);
        assert_eq!(parquet_files(dir.path()).len(), 2);
    }

    #[tokio::test]
    async fn a_second_flush_keeps_the_first_flushs_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");
        write(&mut sink, &[event(1, "users", 1), event(2, "users", 1)])
            .await
            .expect("first flush");
        write(&mut sink, &[event(3, "users", 1)])
            .await
            .expect("second flush");

        let table = table(catalog.as_ref()).await;
        let summary = table
            .metadata()
            .current_snapshot()
            .expect("snapshot")
            .summary();
        assert_eq!(
            summary
                .additional_properties
                .get("total-records")
                .map(String::as_str),
            Some("3")
        );
        assert_eq!(parquet_files(dir.path()).len(), 2);
    }

    #[tokio::test]
    async fn event_and_source_time_are_timestamps() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");
        let schema = table(catalog.as_ref())
            .await
            .metadata()
            .current_schema()
            .clone();
        for name in ["event_ts", "source_ts"] {
            let field = schema.field_by_name(name).expect(name);
            assert_eq!(field.field_type.to_string(), "timestamptz", "{name}");
        }
    }

    #[tokio::test]
    async fn the_tables_write_properties_reach_the_data_files() {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        precreate(catalog.as_ref(), |c| TableCreation {
            properties: HashMap::from([(
                "write.parquet.compression-codec".to_string(),
                "snappy".to_string(),
            )]),
            ..c
        })
        .await;

        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog, writer("sink"))
            .await
            .expect("open");
        write(&mut sink, &[event(1, "users", 1)])
            .await
            .expect("write");

        let files = parquet_files(dir.path());
        assert_eq!(files.len(), 1);
        let reader = SerializedFileReader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
        let compression = reader.metadata().row_group(0).column(0).compression();
        assert_eq!(compression, parquet::basic::Compression::SNAPPY);
    }

    #[tokio::test]
    async fn table_properties_apply_to_a_table_the_sink_creates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut cfg = cfg();
        cfg.table_properties
            .insert("write.parquet.compression-codec".into(), "gzip".into());
        IcebergSink::open_with_catalog(&cfg, catalog.clone(), writer("sink"))
            .await
            .expect("open");
        let table = table(catalog.as_ref()).await;
        assert_eq!(
            table
                .metadata()
                .properties()
                .get("write.parquet.compression-codec")
                .map(String::as_str),
            Some("gzip")
        );
    }

    #[tokio::test]
    async fn a_partitioned_table_gets_one_file_per_partition() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(3, "table_name", Transform::Identity)
            .and_then(|b| b.add_partition_field(5, "event_day", Transform::Day))
            .expect("spec")
            .build();
        precreate(catalog.as_ref(), |c| TableCreation {
            partition_spec: Some(spec),
            ..c
        })
        .await;

        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");
        write(
            &mut sink,
            &[
                event(1, "users", 1),
                event(2, "orders", 1),
                event(3, "users", DAY_MS + 1),
                event(4, "users", 2),
            ],
        )
        .await
        .expect("write");

        let table = table(catalog.as_ref()).await;
        let summary = &table
            .metadata()
            .current_snapshot()
            .expect("snapshot")
            .summary();
        assert_eq!(
            summary
                .additional_properties
                .get("added-data-files")
                .map(String::as_str),
            Some("3")
        );
        let partitions: BTreeSet<String> = parquet_files(dir.path())
            .iter()
            .map(|f| {
                let rel = f.parent().unwrap().strip_prefix(dir.path()).unwrap();
                rel.components()
                    .rev()
                    .take(2)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/")
            })
            .collect();
        assert_eq!(
            partitions,
            BTreeSet::from([
                "table_name=orders/event_day=1970-01-01".to_string(),
                "table_name=users/event_day=1970-01-01".to_string(),
                "table_name=users/event_day=1970-01-02".to_string(),
            ])
        );
    }

    #[tokio::test]
    async fn a_table_with_another_schema_is_refused_by_name() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let ns = NamespaceIdent::new("cdc".to_string());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let other = iceberg::spec::Schema::builder()
            .with_fields(vec![Arc::new(iceberg::spec::NestedField::required(
                1,
                "id",
                iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Long),
            ))])
            .build()
            .unwrap();
        catalog
            .create_table(
                &ns,
                TableCreation::builder()
                    .name("events".into())
                    .schema(other)
                    .build(),
            )
            .await
            .unwrap();

        let err = IcebergSink::open_with_catalog(&cfg(), catalog, writer("sink"))
            .await
            .err()
            .expect("refused");
        let msg = err.to_string();
        assert!(
            msg.contains("cdc.events") && msg.contains("field 1"),
            "{msg}"
        );
        assert!(parquet_files(dir.path()).is_empty());
    }

    #[tokio::test]
    async fn a_schema_changed_after_open_is_refused_before_the_commit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");

        // Another engine replaces the table, renaming a column, between two of the
        // sink's commits.
        let ident = table(catalog.as_ref()).await.identifier().clone();
        catalog.drop_table(&ident).await.expect("drop");
        let fields = log_table::schema()
            .unwrap()
            .as_struct()
            .fields()
            .iter()
            .map(|f| match f.id {
                3 => Arc::new(iceberg::spec::NestedField::required(
                    3,
                    "tbl",
                    (*f.field_type).clone(),
                )),
                _ => f.clone(),
            })
            .collect::<Vec<_>>();
        let renamed = iceberg::spec::Schema::builder()
            .with_fields(fields)
            .build()
            .unwrap();
        catalog
            .create_table(
                ident.namespace(),
                TableCreation::builder()
                    .name("events".into())
                    .schema(renamed)
                    .build(),
            )
            .await
            .expect("recreate");

        let err = write(&mut sink, &[event(1, "users", 1)])
            .await
            .expect_err("refused");
        assert!(err.to_string().contains("field 3"), "{err}");
        assert!(
            parquet_files(dir.path()).is_empty(),
            "no data file is left behind"
        );
    }

    #[tokio::test]
    async fn an_encrypted_table_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        precreate(catalog.as_ref(), |c| TableCreation {
            properties: HashMap::from([("encryption.key-id".to_string(), "k1".to_string())]),
            ..c
        })
        .await;
        let err = IcebergSink::open_with_catalog(&cfg(), catalog, writer("sink"))
            .await
            .err()
            .expect("refused");
        assert!(err.to_string().contains("encryption.key-id"), "{err}");
    }

    #[tokio::test]
    async fn a_v3_table_records_row_lineage() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        precreate(catalog.as_ref(), |c| TableCreation {
            format_version: FormatVersion::V3,
            ..c
        })
        .await;

        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");
        write(&mut sink, &[event(1, "users", 1), event(2, "users", 1)])
            .await
            .expect("first");
        write(&mut sink, &[event(3, "users", 1)])
            .await
            .expect("second");

        let table = table(catalog.as_ref()).await;
        assert_eq!(table.metadata().next_row_id(), 3);
        let current = table.metadata().current_snapshot().expect("snapshot");
        assert_eq!(
            current.row_range(),
            Some((2, 1)),
            "the second batch starts at row 2"
        );
    }

    struct WarnCounter(Arc<AtomicU32>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnCounter {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if *event.metadata().level() == tracing::Level::WARN {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Snapshots left, and warnings logged, after three flushes with expiry keeping only
    /// the newest.
    async fn snapshots_after_expiry(gc_enabled: Option<&str>) -> (usize, u32) {
        use tracing_subscriber::layer::SubscriberExt;
        let warnings = Arc::new(AtomicU32::new(0));
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(WarnCounter(Arc::clone(&warnings))),
        );
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        precreate(catalog.as_ref(), |c| TableCreation {
            properties: gc_enabled
                .map(|v| HashMap::from([("gc.enabled".to_string(), v.to_string())]))
                .unwrap_or_default(),
            ..c
        })
        .await;
        let mut cfg = cfg();
        cfg.snapshot_expiry.enabled = true;
        cfg.snapshot_expiry.retain_last = 1;
        cfg.snapshot_expiry.older_than_ms = 1;
        cfg.snapshot_expiry.interval_ms = 1;
        let mut sink = IcebergSink::open_with_catalog(&cfg, catalog.clone(), writer("sink"))
            .await
            .expect("open");
        for i in 0..3 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            write(&mut sink, &[event(i, "users", 1)])
                .await
                .expect("write");
            sink.last_snapshot_expiry_ms.store(0, Ordering::Relaxed);
        }
        let snapshots = table(catalog.as_ref()).await.metadata().snapshots().count();
        (snapshots, warnings.load(Ordering::Relaxed))
    }

    #[tokio::test]
    async fn expiry_leaves_a_table_with_gc_disabled_alone_and_says_nothing() {
        assert_eq!(snapshots_after_expiry(None).await, (1, 0), "expiry runs");
        assert_eq!(snapshots_after_expiry(Some("false")).await, (3, 0));
    }

    #[tokio::test]
    async fn concurrent_sinks_commit_through_conflict_retries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let writers = 4;
        let barrier = Arc::new(Barrier::new(writers));
        let mut flushes = Vec::new();
        for i in 0..writers {
            let mut sink = IcebergSink::open_with_catalog(
                &cfg(),
                catalog.clone(),
                writer(&format!("writer-{i}")),
            )
            .await
            .expect("open");
            sink.send(&event(i as i64, "users", 1)).await.expect("send");
            let barrier = Arc::clone(&barrier);
            flushes.push(tokio::spawn(async move {
                barrier.wait().await;
                sink.flush().await
            }));
        }
        for flush in flushes {
            flush.await.expect("join").expect("flush");
        }
        assert_eq!(
            table(catalog.as_ref()).await.metadata().snapshots().count(),
            writers
        );
    }

    #[test]
    fn reserved_table_properties_are_refused_in_config() {
        let mut cfg = cfg();
        cfg.table_properties
            .insert("format-version".into(), "3".into());
        let err = cfg.validate().expect_err("reserved");
        assert!(err.contains("format-version"), "{err}");
    }

    #[test]
    fn commit_failure_class_maps_conflict_and_retryable_errors() {
        let conflict = Error::new(ErrorKind::CatalogCommitConflicts, "conflict");
        assert_eq!(commit_failure_class(&conflict), "catalog_commit_conflict");
        assert!(should_retry_commit(&conflict));
        let retryable = Error::new(ErrorKind::Unexpected, "retryable").with_retryable(true);
        assert_eq!(commit_failure_class(&retryable), "retryable_commit_error");
        assert!(should_retry_commit(&retryable));
        let terminal = Error::new(ErrorKind::Unexpected, "terminal");
        assert_eq!(commit_failure_class(&terminal), "commit_error");
        assert!(!should_retry_commit(&terminal));
    }

    /// Every row of the event log holds its event: the table is the record of what
    /// happened, and a row without the event records nothing a reader can use.
    #[tokio::test]
    async fn the_event_log_always_holds_the_event() {
        use futures::TryStreamExt;
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
            .await
            .expect("open");
        write(&mut sink, &[event(1, "users", 1)])
            .await
            .expect("write");
        let batches: Vec<RecordBatch> = table(catalog.as_ref())
            .await
            .scan()
            .select(["event_json"])
            .build()
            .unwrap()
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let json = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(
            json.value(0).contains("\"table\":\"users\""),
            "{}",
            json.value(0)
        );
    }

    // ── Typed tables ────────────────────────────────────────────────────────────────────

    /// An event from `source` whose shape declares `columns` (name, declared type) with key
    /// `id`.
    fn shaped(
        source: &str,
        table: &str,
        columns: &[(&str, &str)],
        op: &str,
        after: serde_json::Value,
    ) -> Event {
        let mut event: Event = serde_json::from_value(serde_json::json!({
            "before": null,
            "after": after,
            "op": op,
            "source": { "source_name": source, "offset": format!("{table}-{}", after["id"]), "timestamp": 1_000 },
            "ts": 2_000,
            "schema": "public",
            "table": table,
            "primary_key": ["id"],
            "snapshot": null,
            "transaction": null,
            "envelope_version": 1
        }))
        .expect("event");
        event.shape = rustcdc::core::RowShape::new(
            "public",
            table,
            columns
                .iter()
                .map(|(name, ty)| rustcdc::core::ShapeColumn::new(*name, *ty, *name != "id"))
                .collect(),
            vec!["id".to_string()],
        )
        .map(Arc::new);
        event
    }

    const ORDERS: &[(&str, &str)] = &[
        ("id", "bigint"),
        ("total", "numeric(12,2)"),
        ("placed_at", "timestamp with time zone"),
        ("paid", "boolean"),
        ("note", "text"),
        ("bytes", "bytea"),
    ];

    fn order(id: i64, total: &str) -> Event {
        shaped(
            "postgres",
            "orders",
            ORDERS,
            "insert",
            serde_json::json!({
                "id": id.to_string(),
                "total": total,
                "placed_at": "2026-07-20 10:34:56.789+00",
                "paid": "t",
                "note": null,
                "bytes": "\\xdeadbeef"
            }),
        )
    }

    fn user(id: i64) -> Event {
        shaped(
            "postgres",
            "users",
            &[("id", "bigint"), ("email", "text")],
            "insert",
            serde_json::json!({ "id": id.to_string(), "email": format!("u{id}@example.com") }),
        )
    }

    async fn named(catalog: &dyn Catalog, name: &str) -> Table {
        catalog
            .load_table(&TableIdent::new(
                NamespaceIdent::new("cdc".into()),
                name.into(),
            ))
            .await
            .expect(name)
    }

    async fn scan(catalog: &dyn Catalog, name: &str) -> Vec<RecordBatch> {
        use futures::TryStreamExt;
        let table = named(catalog, name).await;
        if table.metadata().current_snapshot().is_none() {
            return Vec::new();
        }
        table
            .scan()
            .build()
            .unwrap()
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap()
    }

    async fn rows_in(catalog: &dyn Catalog, name: &str) -> usize {
        scan(catalog, name)
            .await
            .iter()
            .map(RecordBatch::num_rows)
            .sum()
    }

    fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
        batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("column {name}"))
            .as_any()
            .downcast_ref::<T>()
            .unwrap_or_else(|| panic!("column {name} type"))
    }

    /// The dead-letter rows' reasons, in order.
    async fn dead_letters(catalog: &dyn Catalog) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for batch in scan(catalog, "dead_letters").await {
            let reason = column::<StringArray>(&batch, "reason");
            let detail = column::<StringArray>(&batch, "detail");
            for i in 0..batch.num_rows() {
                out.push((reason.value(i).to_string(), detail.value(i).to_string()));
            }
        }
        out
    }

    async fn open_typed(catalog: &Arc<dyn Catalog>, cfg: &IcebergSinkConfig) -> IcebergSink {
        IcebergSink::open_with_catalog(cfg, catalog.clone(), writer("sink"))
            .await
            .expect("open")
    }

    #[tokio::test]
    async fn each_source_table_gets_its_own_typed_table() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &typed_cfg()).await;
        write(&mut sink, &[order(1, "12.30"), user(7), order(2, "0.50")])
            .await
            .expect("write");
        assert_eq!(rows_in(catalog.as_ref(), "public_orders").await, 2);
        assert_eq!(rows_in(catalog.as_ref(), "public_users").await, 1);
        assert_eq!(rows_in(catalog.as_ref(), "dead_letters").await, 0);
    }

    #[tokio::test]
    async fn postgres_types_land_typed() {
        use arrow_array::{
            BooleanArray, Decimal128Array, Int64Array, LargeBinaryArray, TimestampMicrosecondArray,
        };
        use arrow_schema::{DataType, TimeUnit};
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &typed_cfg()).await;
        write(&mut sink, &[order(1, "12.30")]).await.expect("write");
        let batch = &scan(catalog.as_ref(), "public_orders").await[0];
        let ty = |name: &str| {
            batch
                .schema()
                .field_with_name(name)
                .unwrap()
                .data_type()
                .clone()
        };
        assert_eq!(ty("id"), DataType::Int64);
        assert_eq!(ty("total"), DataType::Decimal128(12, 2));
        assert_eq!(
            ty("placed_at"),
            DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
        );
        assert_eq!(ty("paid"), DataType::Boolean);
        assert_eq!(ty("note"), DataType::Utf8);
        assert_eq!(ty("bytes"), DataType::LargeBinary);
        assert_eq!(column::<Int64Array>(batch, "id").value(0), 1);
        assert_eq!(column::<Decimal128Array>(batch, "total").value(0), 1230);
        assert_eq!(
            column::<TimestampMicrosecondArray>(batch, "placed_at").value(0),
            1_784_543_696_789_000
        );
        assert!(column::<BooleanArray>(batch, "paid").value(0));
        assert!(column::<StringArray>(batch, "note").is_null(0));
        assert_eq!(
            column::<LargeBinaryArray>(batch, "bytes").value(0),
            [0xde, 0xad, 0xbe, 0xef]
        );
        assert_eq!(column::<StringArray>(batch, "_cdc_op").value(0), "insert");
        assert_eq!(
            column::<StringArray>(batch, "_cdc_source_table").value(0),
            "public.orders"
        );
    }

    #[tokio::test]
    async fn mysql_and_sqlserver_types_land_typed() {
        use arrow_schema::{DataType, TimeUnit};
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &typed_cfg()).await;
        let mysql = shaped(
            "mysql",
            "m",
            &[
                ("id", "bigint unsigned"),
                ("stamped", "timestamp(6)"),
                ("local", "datetime"),
                ("bin", "varbinary(4)"),
            ],
            "insert",
            serde_json::json!({ "id": "18446744073709551615", "stamped": "2026-07-20T10:34:56.789000Z", "local": "2026-07-20T10:34:56", "bin": "deadbeef" }),
        );
        let sqlserver = shaped(
            "sqlserver",
            "s",
            &[
                ("id", "int"),
                ("at", "datetimeoffset(7)"),
                ("amount", "money"),
                ("flag", "bit"),
                ("bin", "varbinary(max)"),
            ],
            "insert",
            serde_json::json!({ "id": "1", "at": "2026-07-20T12:34:56.7890000+02:00", "amount": "12.3400", "flag": "true", "bin": "3q2+7w==" }),
        );
        write(&mut sink, &[mysql, sqlserver]).await.expect("write");
        assert_eq!(dead_letters(catalog.as_ref()).await, Vec::new());
        let ty = |batch: &RecordBatch, name: &str| {
            batch
                .schema()
                .field_with_name(name)
                .unwrap()
                .data_type()
                .clone()
        };
        let m = &scan(catalog.as_ref(), "public_m").await[0];
        assert_eq!(ty(m, "id"), DataType::Decimal128(20, 0));
        assert_eq!(
            ty(m, "stamped"),
            DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
        );
        assert_eq!(
            ty(m, "local"),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(ty(m, "bin"), DataType::LargeBinary);
        let s = &scan(catalog.as_ref(), "public_s").await[0];
        assert_eq!(ty(s, "id"), DataType::Int32);
        assert_eq!(ty(s, "amount"), DataType::Decimal128(19, 4));
        assert_eq!(ty(s, "flag"), DataType::Boolean);
        assert_eq!(
            column::<arrow_array::TimestampMicrosecondArray>(s, "at").value(0),
            1_784_543_696_789_000
        );
    }

    #[tokio::test]
    async fn change_columns_and_identifier_fields_are_declared() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &typed_cfg()).await;
        write(&mut sink, &[order(1, "1.00")]).await.expect("write");
        let table = named(catalog.as_ref(), "public_orders").await;
        let schema = table.metadata().current_schema();
        let names: Vec<&str> = schema
            .as_struct()
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(
            names,
            [
                "id",
                "total",
                "placed_at",
                "paid",
                "note",
                "bytes",
                "_cdc_op",
                "_cdc_ts",
                "_cdc_source_ts",
                "_cdc_source_offset",
                "_cdc_source_table",
                "_cdc_key_only"
            ]
        );
        let identifiers: Vec<&str> = schema
            .identifier_field_ids()
            .map(|id| schema.field_by_id(id).unwrap().name.as_str())
            .collect();
        assert_eq!(identifiers, ["id"]);
        assert!(schema.field_by_name("id").unwrap().required);
        assert!(!schema.field_by_name("total").unwrap().required);
    }

    #[tokio::test]
    async fn a_new_source_column_is_added_as_optional() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &typed_cfg()).await;
        write(&mut sink, &[user(1)]).await.expect("first");
        let widened = shaped(
            "postgres",
            "users",
            &[("id", "bigint"), ("email", "text"), ("channel", "text")],
            "insert",
            serde_json::json!({ "id": "2", "email": "b@example.com", "channel": "web" }),
        );
        write(&mut sink, &[widened]).await.expect("second");
        let table = named(catalog.as_ref(), "public_users").await;
        let channel = table
            .metadata()
            .current_schema()
            .field_by_name("channel")
            .cloned()
            .expect("added");
        assert!(!channel.required);
        let mut values: Vec<Option<String>> = scan(catalog.as_ref(), "public_users")
            .await
            .iter()
            .flat_map(|b| {
                let c = column::<StringArray>(b, "channel");
                (0..b.num_rows())
                    .map(|i| (!c.is_null(i)).then(|| c.value(i).to_string()))
                    .collect::<Vec<_>>()
            })
            .collect();
        values.sort();
        assert_eq!(values, [None, Some("web".to_string())]);
    }

    /// One bad row between two good ones: the good ones land, the bad one is dead-lettered
    /// with its reason and counted, and every event is somewhere.
    #[tokio::test]
    async fn a_bad_value_is_dead_lettered_and_counted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &typed_cfg()).await;
        write(
            &mut sink,
            &[
                order(1, "1.00"),
                order(2, "1.005"),
                order(3, "abc"),
                order(4, "2.00"),
            ],
        )
        .await
        .expect("write");
        assert_eq!(rows_in(catalog.as_ref(), "public_orders").await, 2);
        let letters = dead_letters(catalog.as_ref()).await;
        assert_eq!(letters.len(), 2, "every event lands somewhere: {letters:?}");
        assert!(
            letters
                .iter()
                .all(|(reason, detail)| reason == "value_mismatch" && detail.contains("total")),
            "{letters:?}"
        );
        let counted = sink.dead_letter_rows();
        let at = |reason: Reason| counted[Reason::ALL.iter().position(|r| *r == reason).unwrap()];
        assert_eq!(at(Reason::ValueMismatch), 2);
        assert_eq!(counted.iter().sum::<u64>(), 2);
        // The row holds the event as the sink received it, which is after every transform.
        let json = column::<StringArray>(
            &scan(catalog.as_ref(), "dead_letters").await[0],
            "event_json",
        )
        .value(0)
        .to_string();
        let held: Event = serde_json::from_str(&json).expect("an event");
        assert!(
            [order(2, "1.005"), order(3, "abc")].contains(&held),
            "{json}"
        );
    }

    #[tokio::test]
    async fn a_withheld_column_is_dead_lettered_not_written_null() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &typed_cfg()).await;
        let mut update = user(1);
        update.op = Operation::Update;
        update.after = Some(serde_json::json!({ "id": "1" }));
        update.unavailable_columns = vec!["email".to_string()];
        let mut key_only = user(1);
        key_only.op = Operation::Delete;
        key_only.after = None;
        key_only.before = BeforeImage::KeyOnly {
            key: serde_json::json!({ "id": "1" }),
        };
        write(&mut sink, &[user(1), update, key_only])
            .await
            .expect("write");
        let letters = dead_letters(catalog.as_ref()).await;
        assert_eq!(letters.len(), 1, "{letters:?}");
        assert_eq!(letters[0].0, "unavailable_columns");
        assert!(letters[0].1.contains("email"), "{letters:?}");
        let batches = scan(catalog.as_ref(), "public_users").await;
        let mut key_only_rows = Vec::new();
        for batch in &batches {
            let op = column::<StringArray>(batch, "_cdc_op");
            let flag = column::<arrow_array::BooleanArray>(batch, "_cdc_key_only");
            let email = column::<StringArray>(batch, "email");
            for i in 0..batch.num_rows() {
                key_only_rows.push((op.value(i).to_string(), flag.value(i), email.is_null(i)));
            }
        }
        key_only_rows.sort();
        assert_eq!(
            key_only_rows,
            [
                ("delete".to_string(), true, true),
                ("insert".to_string(), false, false)
            ]
        );
    }

    #[tokio::test]
    async fn a_truncate_is_dead_lettered() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &typed_cfg()).await;
        let mut truncate = user(1);
        truncate.op = Operation::Truncate;
        truncate.after = None;
        let mut delete = user(2);
        delete.op = Operation::Delete;
        delete.after = None;
        write(&mut sink, &[truncate, delete]).await.expect("write");
        let reasons: Vec<String> = dead_letters(catalog.as_ref())
            .await
            .into_iter()
            .map(|(r, _)| r)
            .collect();
        assert_eq!(reasons, ["no_row", "no_row"]);
    }

    /// A DDL event is not a row: the typed table follows the rows that carry the new columns.
    /// Dead-lettered, every `ALTER TABLE` would fire the dead-letter alert.
    #[tokio::test]
    async fn a_schema_change_is_not_a_row_and_is_not_dead_lettered() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &typed_cfg()).await;
        let mut ddl = user(1);
        ddl.op = Operation::SchemaChange;
        ddl.after = None;
        write(&mut sink, &[ddl, user(2)]).await.expect("write");
        assert!(dead_letters(catalog.as_ref()).await.is_empty());
        assert_eq!(
            scan(catalog.as_ref(), "public_users").await[0].num_rows(),
            1
        );
        assert_eq!(sink.dead_letter_rows().iter().sum::<u64>(), 0);
    }

    /// Another engine retyped a column: the sink never retypes it back, and dead-letters the
    /// rows that no longer fit, naming both types.
    #[tokio::test]
    async fn a_retyped_column_is_dead_lettered_column_conflict() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let ns = NamespaceIdent::new("cdc".to_string());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let schema = iceberg::spec::Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "email",
                    Type::Primitive(PrimitiveType::Long),
                )),
            ])
            .build()
            .unwrap();
        catalog
            .create_table(
                &ns,
                TableCreation::builder()
                    .name("public_users".into())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap();
        let mut sink = open_typed(&catalog, &typed_cfg()).await;
        write(&mut sink, &[user(1)]).await.expect("write");
        let letters = dead_letters(catalog.as_ref()).await;
        assert_eq!(letters.len(), 1);
        assert_eq!(letters[0].0, "column_conflict");
        assert!(
            letters[0].1.contains("email")
                && letters[0].1.contains("long")
                && letters[0].1.contains("string"),
            "{letters:?}"
        );
        let email = named(catalog.as_ref(), "public_users")
            .await
            .metadata()
            .current_schema()
            .field_by_name("email")
            .cloned()
            .unwrap();
        assert_eq!(
            *email.field_type,
            Type::Primitive(PrimitiveType::Long),
            "never retyped"
        );
    }

    fn outbox_event(event_type: &str, payload: serde_json::Value) -> Event {
        serde_json::from_value(serde_json::json!({
            "before": null,
            "after": payload,
            "op": "insert",
            "source": { "source_name": "postgres", "offset": format!("outbox-{}", payload["aggregate_id"]), "timestamp": 1_000 },
            "ts": 2_000,
            "schema": "public",
            "table": event_type,
            "primary_key": ["aggregate_id"],
            "snapshot": null,
            "transaction": null,
            "envelope_version": 1
        }))
        .expect("event")
    }

    fn outbox_cfg() -> IcebergSinkConfig {
        let mut cfg = typed_cfg();
        cfg.table = Some("${table}".to_string());
        cfg.json_schemas.insert(
            "order.placed".to_string(),
            serde_json::json!({
                "type": "object",
                "required": ["amount", "placed_at"],
                "properties": {
                    "amount": { "type": "string", "format": "decimal", "multipleOf": 0.01 },
                    "placed_at": { "type": "string", "format": "date-time" }
                }
            })
            .to_string(),
        );
        cfg
    }

    #[tokio::test]
    async fn outbox_payload_is_typed_by_its_json_schema() {
        use arrow_array::{Decimal128Array, TimestampMicrosecondArray};
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &outbox_cfg()).await;
        let placed = outbox_event(
            "order.placed",
            serde_json::json!({ "aggregate_id": "order-42", "amount": "99.90", "placed_at": "2026-07-20T12:34:56.789+02:00" }),
        );
        let bad = outbox_event(
            "order.placed",
            serde_json::json!({ "aggregate_id": "order-43", "amount": "99.90", "placed_at": "2026-07-20T12:34:56.789+02:00", "coupon": "X" }),
        );
        write(&mut sink, &[placed, bad]).await.expect("write");
        let batch = &scan(catalog.as_ref(), "order_placed").await[0];
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(column::<Decimal128Array>(batch, "amount").value(0), 9990);
        assert_eq!(
            column::<TimestampMicrosecondArray>(batch, "placed_at").value(0),
            1_784_543_696_789_000
        );
        assert_eq!(
            column::<StringArray>(batch, "aggregate_id").value(0),
            "order-42"
        );
        assert_eq!(
            column::<StringArray>(batch, "_cdc_source_table").value(0),
            "public.order.placed"
        );
        let schema = named(catalog.as_ref(), "order_placed")
            .await
            .metadata()
            .current_schema()
            .clone();
        assert!(schema.field_by_name("amount").unwrap().required);
        let letters = dead_letters(catalog.as_ref()).await;
        assert_eq!(letters.len(), 1);
        assert_eq!(letters[0].0, "unknown_field");
        assert!(letters[0].1.contains("coupon"), "{letters:?}");
    }

    /// A key-only delete has no value for a column its JSON Schema requires. Written, the
    /// row would be NULL in a required column, which no data file can hold.
    #[tokio::test]
    async fn a_key_only_row_without_a_required_column_is_dead_lettered() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &outbox_cfg()).await;
        let mut delete = outbox_event(
            "order.placed",
            serde_json::json!({ "aggregate_id": "order-42" }),
        );
        delete.op = Operation::Delete;
        delete.before = BeforeImage::KeyOnly {
            key: delete.after.take().expect("row"),
        };
        write(&mut sink, &[delete])
            .await
            .expect("the flush must not fail on the row");
        let letters = dead_letters(catalog.as_ref()).await;
        assert_eq!(letters.len(), 1, "{letters:?}");
        assert_eq!(letters[0].0, "missing_required");
        assert!(letters[0].1.contains("amount"), "{letters:?}");
    }

    #[tokio::test]
    async fn an_event_type_without_a_schema_creates_no_table() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut sink = open_typed(&catalog, &outbox_cfg()).await;
        let unknown = outbox_event(
            "order.cancelled",
            serde_json::json!({ "aggregate_id": "order-42" }),
        );
        write(&mut sink, &[unknown]).await.expect("write");
        let letters = dead_letters(catalog.as_ref()).await;
        assert_eq!(letters.len(), 1);
        assert_eq!(letters[0].0, "no_shape");
        let exists = catalog
            .table_exists(&TableIdent::new(
                NamespaceIdent::new("cdc".into()),
                "order_cancelled".into(),
            ))
            .await
            .unwrap();
        assert!(!exists);
    }

    /// The first table of a flush committed, the second did not, and the process died
    /// before the checkpoint moved. The replay skips what each table holds and delivers the
    /// rest: every row once.
    #[tokio::test]
    async fn a_crash_between_two_tables_commits_delivers_the_rest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let inner = catalog(dir.path()).await;
        let flaky: Arc<dyn Catalog> = Arc::new(FlakyCatalog {
            inner: inner.clone(),
            unknown: AtomicU32::new(0),
            refused: AtomicU32::new(1),
            pass_first: AtomicU32::new(1),
        });
        let batch = [order(1, "1.00"), user(1), order(2, "2.00"), user(2)];
        let mut sink = open_typed(&flaky, &typed_cfg()).await;
        write(&mut sink, &batch)
            .await
            .expect_err("the second table's commit fails");
        drop(sink);
        assert_eq!(rows_in(inner.as_ref(), "public_orders").await, 2);
        assert_eq!(rows_in(inner.as_ref(), "public_users").await, 0);

        let mut sink = open_typed(&inner, &typed_cfg()).await;
        write(&mut sink, &batch).await.expect("replay");
        assert_eq!(rows_in(inner.as_ref(), "public_orders").await, 2);
        assert_eq!(rows_in(inner.as_ref(), "public_users").await, 2);
        assert_eq!(sink.resume_counts(), (2, 0));
    }

    #[test]
    fn a_table_name_is_identifier_characters_only() {
        let template = TopicTemplate::parse("${table}").unwrap();
        assert_eq!(
            table_name(&template, Some("public"), "../billing.Invoice"),
            Ok(("___billing_Invoice".to_string(), true))
        );
        let template = TopicTemplate::parse("${schema}_${table}").unwrap();
        assert_eq!(
            table_name(&template, Some("public"), "orders"),
            Ok(("public_orders".to_string(), false))
        );
    }

    #[tokio::test]
    async fn two_tables_that_meet_only_by_rewritten_characters_are_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut cfg = typed_cfg();
        cfg.table = Some("${table}".to_string());
        let mut sink = open_typed(&catalog, &cfg).await;
        let a = shaped(
            "postgres",
            "a.b",
            &[("id", "bigint")],
            "insert",
            serde_json::json!({ "id": "1" }),
        );
        let b = shaped(
            "postgres",
            "a_b",
            &[("id", "bigint")],
            "insert",
            serde_json::json!({ "id": "2" }),
        );
        sink.send(&a).await.expect("first claims a_b");
        let err = sink.send(&b).await.expect_err("refused");
        assert!(
            err.to_string().contains("public.a.b") && err.to_string().contains("public.a_b"),
            "{err}"
        );
    }

    /// A REST catalog whose token endpoint issues one-second tokens and whose namespace
    /// listing refuses any token older than that.
    async fn fake_rest_catalog(refuse_credential: bool) -> (String, Arc<AtomicU32>) {
        use axum::{
            Json, Router,
            extract::State,
            http::{HeaderMap, StatusCode},
            routing::{get, post},
        };
        type Issued = Arc<std::sync::Mutex<HashMap<String, std::time::Instant>>>;
        let exchanges = Arc::new(AtomicU32::new(0));
        let issued: Issued = Default::default();
        let state = (
            Arc::clone(&exchanges),
            Arc::clone(&issued),
            refuse_credential,
        );
        let app = Router::new()
            .route("/v1/config", get(|| async { Json(serde_json::json!({"defaults": {}, "overrides": {}})) }))
            .route(
                "/v1/oauth/tokens",
                post(|State((n, issued, refuse)): State<(Arc<AtomicU32>, Issued, bool)>| async move {
                    if refuse {
                        return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({
                            "error": "invalid_client", "error_description": "unknown client"
                        })));
                    }
                    let token = format!("tok-{}", n.fetch_add(1, Ordering::SeqCst) + 1);
                    issued.lock().unwrap().insert(token.clone(), std::time::Instant::now());
                    (StatusCode::OK, Json(serde_json::json!({
                        "access_token": token, "token_type": "bearer", "expires_in": 1
                    })))
                }),
            )
            .route(
                "/v1/namespaces",
                get(|State((_, issued, _)): State<(Arc<AtomicU32>, Issued, bool)>, headers: HeaderMap| async move {
                    let token = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.strip_prefix("Bearer "))
                        .unwrap_or_default()
                        .to_string();
                    let fresh = issued
                        .lock()
                        .unwrap()
                        .get(&token)
                        .is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(1));
                    if fresh {
                        (StatusCode::OK, Json(serde_json::json!({"namespaces": []})))
                    } else {
                        (StatusCode::UNAUTHORIZED, Json(serde_json::json!({"error": {
                            "message": "token expired", "type": "NotAuthorizedException", "code": 401
                        }})))
                    }
                }),
            )
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (uri, exchanges)
    }

    async fn rest_catalog(uri: &str) -> iceberg::Result<iceberg_catalog_rest::RestCatalog> {
        RestCatalogBuilder::default()
            .with_auth_manager(auth::RenewingAuthManager::new("client:s3cr3t", None, None))
            .load(
                "test",
                HashMap::from([(REST_CATALOG_PROP_URI.to_string(), uri.to_string())]),
            )
            .await
    }

    #[tokio::test]
    async fn a_credential_token_is_renewed_before_it_expires() {
        let (uri, exchanges) = fake_rest_catalog(false).await;
        let catalog = rest_catalog(&uri).await.expect("catalog");
        for _ in 0..3 {
            catalog
                .list_namespaces(None)
                .await
                .expect("an unexpired token");
            tokio::time::sleep(std::time::Duration::from_millis(900)).await;
        }
        assert!(exchanges.load(Ordering::SeqCst) >= 3, "{exchanges:?}");
    }

    #[tokio::test]
    async fn a_refused_credential_is_reported_without_the_secret() {
        let (uri, _) = fake_rest_catalog(true).await;
        let err = match rest_catalog(&uri).await {
            Ok(catalog) => catalog.list_namespaces(None).await.expect_err("refused"),
            Err(e) => e,
        };
        let msg = format!("{err:?} {err}");
        assert!(
            msg.contains("invalid_client") && msg.contains("/v1/oauth/tokens"),
            "{msg}"
        );
        assert!(!msg.contains("s3cr3t"), "{msg}");
    }
}
