//! The Iceberg sink: one typed table per source table or event type (or one event log),
//! effectively once through a writer marker in every snapshot it commits.
//!
//! Each event is routed when it is sent — to its typed table, the dead-letter table, or the
//! event log. Each table keeps its own [`Resume`], armed from the newest marker of this writer
//! in that table, so a restart skips the changes each table already holds, even when a crash
//! fell between the commits of two tables of one flush.
//!
//! The dead-letter table commits first and skips nothing after a restart. A row refused before
//! a crash may fit its typed table after it: that table's marker, already past the row, would
//! skip it, so it has to be in the dead-letter table by then. Its rows can repeat.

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
use crate::sink::resume::{POSITION_FORM, Position, Resume, Sender};
use crate::topic::TopicTemplate;

mod auth;
mod dead_letter;
pub(crate) mod json_schema;
mod log_table;
mod swap;
mod typed;

pub(crate) use dead_letter::Reason;
use dead_letter::Refusal;
use json_schema::EventSchema;
use swap::{SwapError, swap};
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

/// Who the sink writes as, and what its positions are relative to.
#[derive(Debug, Clone)]
pub(crate) struct Writer {
    pub(crate) id: String,
    pub(crate) durable: crate::state::DurableCheckpoint,
    /// See [`SinkBuildContext::pipeline`](crate::sink::SinkBuildContext::pipeline).
    pub(crate) pipeline: u64,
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

/// One table this sink writes: its last loaded state, resume state and buffered rows.
#[derive(Debug)]
struct Destination {
    kind: Kind,
    table: Table,
    /// This writer's newest marker here, as this process last saw it. Any other newest marker
    /// of this writer means a second writer commits under the same id.
    marker: Option<Marker>,
    resume: Resume,
    rows: Vec<Row>,
    /// The position of the last buffered row: the marker of the next commit.
    end: Option<Position>,
    /// Dead-letter rows buffered per reason, counted once they are committed.
    reasons: BTreeMap<Reason, u64>,
    /// The commit in progress, from before its first attempt until its outcome is known.
    unconfirmed: Option<Unconfirmed>,
    /// Commits given up as not landed. One can still arrive, until this writer's next commit
    /// moves the table on.
    abandoned: Vec<String>,
    /// This batch began a commit or a schema change here, so a retry reads the table again.
    touched: bool,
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
    /// The table for `(schema, table)`. Two sources share one table when the template leaves out
    /// a part of their names; two that a template naming both parts brings together, or only a
    /// rewritten character does, are refused.
    fn resolve(&mut self, schema: Option<&str>, table: &str) -> rustcdc::core::Result<String> {
        let (name, rewritten) =
            table_name(&self.template, schema, table).map_err(RtError::ConfigError)?;
        let qualified = crate::topic::qualified(schema, table);
        match self.origins.get(&name) {
            Some((origin, origin_rewritten))
                if *origin != qualified
                    && (rewritten || *origin_rewritten || self.template.names_every_part()) =>
            {
                Err(RtError::ConfigError(format!(
                    "Iceberg table name '{name}' is claimed by both '{origin}' and '{qualified}': \
                     their names join alike, or do once characters outside [A-Za-z0-9_] are \
                     replaced. Rename one, or set sink.iceberg.table so their names differ."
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
    sender: Sender,
    /// Event schemas by table name, for events without a row shape.
    schemas: HashMap<String, Arc<EventSchema>>,
    /// `table_per_source` only.
    names: Option<Names>,
    /// The event log, or the dead-letter table.
    fixed: String,
    destinations: BTreeMap<String, Destination>,
    /// A commit started and did not succeed: it failed, or the runtime's timeout dropped it
    /// mid-await. Nothing is sent until the batch begins again.
    interrupted: bool,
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
            sender: Sender::new(writer.durable.clone(), writer.pipeline),
            writer,
            schemas,
            names,
            fixed: fixed.clone(),
            destinations: BTreeMap::new(),
            interrupted: false,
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

    /// Load `name`, creating it with `schema()` when absent, check it, and arm its resume state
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
        self.refuse_rolled_back(&table)?;
        if let Some(marker) = marker.as_ref() {
            tracing::info!(
                writer = %self.writer.id,
                table = %ident,
                snapshot_id = marker.snapshot_id,
                position = %marker.position.encode(),
                "iceberg sink resumes after its last committed snapshot"
            );
        }
        let mut resume = match kind {
            Kind::DeadLetter => Resume::repeating(),
            Kind::Typed | Kind::EventLog => Resume::default(),
        };
        resume.arm(&self.sender, marker.as_ref().map(|m| m.position.clone()));
        self.destinations.insert(
            name.to_string(),
            Destination {
                kind,
                table,
                resume,
                marker,
                rows: Vec::new(),
                end: None,
                reasons: BTreeMap::new(),
                unconfirmed: None,
                abandoned: Vec::new(),
                touched: false,
            },
        );
        Ok(())
    }

    fn destination(&mut self, name: &str) -> rustcdc::core::Result<&mut Destination> {
        self.destinations
            .get_mut(name)
            .ok_or_else(|| not_loaded(name))
    }

    /// An attempt at a batch starts. On a retry, drop what is buffered and learn from each
    /// table the last attempt touched what landed there: its rows are skipped.
    pub(crate) async fn begin_batch(&mut self) -> rustcdc::core::Result<()> {
        if !self.sender.begin_batch() {
            return Ok(());
        }
        self.discard_pending();
        let names: Vec<String> = self.destinations.keys().cloned().collect();
        for name in names {
            if self.destination(&name)?.touched {
                self.reconcile(&name).await?;
            }
            let destination = self
                .destinations
                .get_mut(&name)
                .ok_or_else(|| not_loaded(&name))?;
            let committed = destination.marker.as_ref().map(|m| m.position.clone());
            destination.resume.arm(&self.sender, committed);
        }
        self.interrupted = false;
        Ok(())
    }

    pub(crate) fn end_batch(&mut self) {
        self.sender.end_batch();
        for destination in self.destinations.values_mut() {
            destination.resume.end_batch();
            destination.touched = false;
        }
    }

    fn discard_pending(&mut self) {
        for destination in self.destinations.values_mut() {
            destination.rows.clear();
            destination.end = None;
            destination.reasons.clear();
        }
        self.pending_rows = 0;
        self.pending_bytes = 0;
    }

    fn ready(&self) -> rustcdc::core::Result<()> {
        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }
        if self.interrupted {
            return Err(RtError::StateError(
                "an iceberg commit was interrupted; the batch must begin again before more is \
                 sent"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Check the tables loaded so far once the checkpoint is known; the sink opens before it is.
    pub(crate) fn preflight(&self) -> rustcdc::core::Result<()> {
        self.destinations
            .values()
            .try_for_each(|destination| self.refuse_rolled_back(&destination.table))
    }

    /// Refuse a table that lost a snapshot of this writer from before the durable checkpoint: a
    /// rollback, or a replaced branch. No replay brings those rows again.
    fn refuse_rolled_back(&self, table: &Table) -> rustcdc::core::Result<()> {
        let checkpoint = self.writer.durable.get();
        let Some((snapshot, position)) = lost_snapshot(table, &self.writer.id)
            .filter(|(_, position)| position.checkpoint < checkpoint)
        else {
            return Ok(());
        };
        let current = table
            .metadata()
            .current_snapshot_id()
            .map_or_else(|| "no snapshot".to_string(), |id| format!("snapshot {id}"));
        Err(RtError::StateError(format!(
            "Iceberg table '{}' is at {current}, which does not contain snapshot {snapshot} that \
             this pipeline committed at '{}'. The table was rolled back behind this pipeline's \
             checkpoint {checkpoint}, and no replay from there brings the missing rows. Make \
             snapshot {snapshot} current again; or set sink.iceberg.writer_id to a new value and \
             snapshot the source tables again.",
            table.identifier(),
            position.encode(),
        )))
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

    async fn buffer(&mut self, event: &Event) -> rustcdc::core::Result<()> {
        self.ready()?;
        // A typed table's schema follows the rows themselves.
        if self.names.is_some() && event.op == Operation::SchemaChange {
            return Ok(());
        }
        let (name, row, reason) = self.route(event).await?;
        let destination = self
            .destinations
            .get_mut(&name)
            .ok_or_else(|| not_loaded(&name))?;
        let admitted = destination
            .resume
            .admit(&mut self.sender, event)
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
                    self.writer.durable.get(),
                ))
            })?;
        let Some(position) = admitted else {
            return Ok(());
        };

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

        let destination = self.destination(&name)?;
        destination.rows.push(row);
        destination.end = Some(position);
        if let Some(reason) = reason {
            *destination.reasons.entry(reason).or_default() += 1;
        }
        self.pending_rows += 1;
        self.pending_bytes += row_bytes;
        Ok(())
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
            let table = destination.table.clone();
            self.destination(name)?.touched = true;
            match swap(self.catalog.as_ref(), &table, tx).await {
                Ok(table) => {
                    tracing::info!(
                        table = %table.identifier(),
                        columns = ?missing.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
                        "added source columns to the iceberg table"
                    );
                    self.destination(name)?.table = table;
                }
                Err(SwapError { error, .. })
                    if attempt < self.cfg.max_commit_retries && should_retry_commit(&error) =>
                {
                    sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms.saturating_mul(2)).min(self.cfg.retry_backoff_max_ms);
                    let table = self.load_checked_table(name, Kind::Typed).await?;
                    self.destination(name)?.table = table;
                }
                Err(SwapError { error, .. }) => return Err(map_iceberg_error(error)),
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
    /// Every await may be the last: the runtime drops this future at its timeout. So nothing
    /// leaves the sink's own state across one, and `interrupted` is up until all landed.
    async fn commit_pending(&mut self) -> rustcdc::core::Result<()> {
        self.ready()?;
        if self.pending_rows == 0 {
            return Ok(());
        }
        self.interrupted = true;
        let commit = uuid::Uuid::new_v4().to_string();
        let mut names: Vec<String> = self
            .destinations
            .iter()
            .filter(|(_, d)| !d.rows.is_empty())
            .map(|(name, _)| name.clone())
            .collect();
        // The dead-letter table first; see the module documentation.
        names.sort_by_key(|name| *name != self.fixed);
        for name in names {
            self.commit_destination(&name, &commit).await?;
        }
        self.discard_pending();
        self.interrupted = false;
        self.maybe_expire_snapshots().await;
        Ok(())
    }

    async fn commit_destination(&mut self, name: &str, commit: &str) -> rustcdc::core::Result<()> {
        let destination = self.destination(name)?;
        destination.touched = true;
        let kind = destination.kind;
        let rows = std::mem::take(&mut destination.rows);
        let snapshot_rows = rows.len();
        let end = destination.end.take().ok_or_else(|| {
            RtError::StateError("a buffered Iceberg batch has no end position".to_string())
        })?;
        let started_at = Instant::now();
        let write_table = self.load_checked_table(name, kind).await?;
        let batch = record_batch(&write_table, &rows)?;
        drop(rows);
        let data_files = write_data_files(&write_table, batch).await?;
        // Recorded before the first attempt, so a dropped commit is still asked about.
        self.destination(name)?.unconfirmed = Some(unconfirmed(commit, &data_files));
        let properties = HashMap::from([
            (SUMMARY_WRITER.to_string(), self.writer.id.clone()),
            (SUMMARY_POSITION.to_string(), end.encode()),
            (SUMMARY_COMMIT.to_string(), commit.to_string()),
        ]);

        let mut backoff_ms = self.cfg.retry_backoff_ms;
        // An attempt went out and its outcome is not known.
        let mut unknown = false;
        for attempt in 1..=self.cfg.max_commit_retries {
            let table = match self.load_checked_table(name, kind).await {
                Ok(table) => table,
                Err(e) => {
                    if !unknown {
                        self.discard_data_files(name, &write_table, &data_files)
                            .await?;
                    }
                    return Err(e);
                }
            };
            // An earlier attempt failed after the catalog applied it.
            if attempt > 1 && commit_landed(&table, commit) {
                return self.committed(
                    name,
                    table,
                    commit,
                    end,
                    snapshot_rows,
                    attempt,
                    started_at,
                );
            }
            if let Err(rolled_back) = self.refuse_rolled_back(&table) {
                self.discard_data_files(name, &write_table, &data_files)
                    .await?;
                return Err(rolled_back);
            }
            // A marker of this writer that is not the last one seen. None proves nothing:
            // other writers' commits can expire this writer's snapshots.
            if let Some(newest) = newest_marker(&table, &self.writer.id)?
                && Some(&newest.commit)
                    != self.destination(name)?.marker.as_ref().map(|m| &m.commit)
            {
                self.discard_data_files(name, &write_table, &data_files)
                    .await?;
                if self.destination(name)?.abandoned.contains(&newest.commit) {
                    return Err(RtError::SourceError(format!(
                        "iceberg commit {} to '{}', given up as lost, landed late; the batch is \
                         sent again without the rows it holds",
                        newest.commit,
                        table.identifier()
                    )));
                }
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

            match swap(self.catalog.as_ref(), &table, tx).await {
                Ok(table) => {
                    return self.committed(
                        name,
                        table,
                        commit,
                        end,
                        snapshot_rows,
                        attempt,
                        started_at,
                    );
                }
                Err(SwapError { error, refused })
                    if attempt < self.cfg.max_commit_retries && should_retry_commit(&error) =>
                {
                    unknown |= !refused;
                    tracing::warn!(
                        metric = "rustcdc_iceberg_commit",
                        outcome = "retry",
                        failure_class = commit_failure_class(&error),
                        attempt,
                        max_attempts = self.cfg.max_commit_retries,
                        backoff_ms,
                        retryable = error.retryable(),
                        error = %error,
                        "iceberg commit failed, retrying"
                    );
                    sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms.saturating_mul(2)).min(self.cfg.retry_backoff_max_ms);
                }
                // Refused after an unknown attempt proves nothing: that one landing is a reason
                // to refuse this one.
                Err(SwapError { error, refused }) if refused && !unknown => {
                    tracing::error!(
                        metric = "rustcdc_iceberg_commit",
                        outcome = "failure",
                        failure_class = commit_failure_class(&error),
                        snapshot_rows,
                        attempt,
                        latency_us = started_at.elapsed().as_micros() as u64,
                        error = %error,
                        "iceberg commit refused; deleting the data files it would have added"
                    );
                    self.discard_data_files(name, &write_table, &data_files)
                        .await?;
                    return Err(RtError::StateError(format!(
                        "iceberg commit to '{}' failed after {attempt} attempt(s): {error}",
                        table.identifier()
                    )));
                }
                Err(SwapError { error, .. }) => {
                    tracing::warn!(
                        metric = "rustcdc_iceberg_commit",
                        outcome = "unknown",
                        failure_class = commit_failure_class(&error),
                        snapshot_rows,
                        attempt,
                        latency_us = started_at.elapsed().as_micros() as u64,
                        error = %error,
                        "the catalog did not say whether the iceberg commit landed; its files \
                         are kept and the table is asked before the batch is retried"
                    );
                    // Transient: the runtime retries the batch in place, and `begin_batch`
                    // skips what the table turns out to hold.
                    return Err(RtError::SourceError(format!(
                        "iceberg commit outcome unknown after {attempt} attempt(s): {error}"
                    )));
                }
            }
        }

        Err(RtError::StateError(
            "iceberg commit retry loop exhausted unexpectedly".to_string(),
        ))
    }

    #[allow(clippy::too_many_arguments)] // one call per outcome of the loop above
    fn committed(
        &mut self,
        name: &str,
        table: Table,
        commit: &str,
        position: Position,
        rows: usize,
        attempt: u32,
        started: Instant,
    ) -> rustcdc::core::Result<()> {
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
        let destination = self.destination(name)?;
        let reasons = std::mem::take(&mut destination.reasons);
        destination.marker = Some(Marker {
            snapshot_id: table.metadata().current_snapshot_id().unwrap_or_default(),
            position,
            commit: commit.to_string(),
        });
        destination.unconfirmed = None;
        // The table moved on, so no earlier commit against its old state can land any more.
        destination.abandoned.clear();
        destination.table = table;
        for (reason, count) in reasons {
            self.dead_letter_rows[reason.index()] += count;
        }
        Ok(())
    }

    /// Read `name` again after an interrupted attempt, and settle a commit whose outcome was
    /// not seen.
    async fn reconcile(&mut self, name: &str) -> rustcdc::core::Result<()> {
        let kind = self.destination(name)?.kind;
        let table = self.load_checked_table(name, kind).await?;
        let marker = newest_marker(&table, &self.writer.id)?;
        self.refuse_rolled_back(&table)?;
        let destination = self.destination(name)?;
        let mut orphaned = 0;
        if let Some(unconfirmed) = destination.unconfirmed.take() {
            if commit_landed(&table, &unconfirmed.commit) {
                tracing::info!(
                    commit = %unconfirmed.commit,
                    table = %table.identifier(),
                    "the iceberg commit whose outcome was unknown landed; its rows are \
                     skipped on the retry"
                );
            } else {
                orphaned = unconfirmed.files.len() as u64;
                tracing::warn!(
                    commit = %unconfirmed.commit,
                    table = %table.identifier(),
                    orphaned_paths = ?unconfirmed.files,
                    "the iceberg commit whose outcome was unknown has not landed; its data files \
                     are left in place. Delete one only after checking that no snapshot \
                     references it: the commit can still arrive"
                );
                destination.abandoned.push(unconfirmed.commit);
            }
        }
        destination.marker = marker;
        destination.table = table;
        destination.touched = false;
        self.orphaned_data_files_total
            .fetch_add(orphaned, Ordering::Relaxed);
        Ok(())
    }

    /// Best-effort delete of data files no snapshot will reference. Through the table's own
    /// `FileIO`, since a data file's path is a warehouse URI (`s3://…`), not a local path.
    async fn discard_data_files(
        &mut self,
        name: &str,
        table: &Table,
        data_files: &[DataFile],
    ) -> rustcdc::core::Result<()> {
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
        self.destination(name)?.unconfirmed = None;
        Ok(())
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

    /// Events skipped because their table holds them.
    pub(crate) fn rows_skipped(&self) -> u64 {
        self.sender.skipped
    }
}

impl SinkAdapter for IcebergSink {
    fn name(&self) -> &str {
        "iceberg"
    }

    async fn send(&mut self, event: &Event) -> rustcdc::core::Result<()> {
        self.buffer(event).await
    }

    async fn flush(&mut self) -> rustcdc::core::Result<()> {
        self.commit_pending().await
    }

    async fn close(&mut self) -> rustcdc::core::Result<()> {
        if self.closed {
            return Ok(());
        }
        if self.interrupted {
            tracing::warn!(
                "closing with an interrupted iceberg commit; its rows are delivered again from \
                 the checkpoint"
            );
            self.discard_pending();
        } else {
            self.commit_pending().await?;
        }
        self.closed = true;
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    async fn begin_batch(&mut self) -> rustcdc::core::Result<()> {
        IcebergSink::begin_batch(self).await
    }

    fn end_batch(&mut self) {
        IcebergSink::end_batch(self);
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

/// Transient unless the answer is about the table or the request itself: a catalog or object
/// store that is unreachable or answers 5xx is retried under the recovery policy.
fn map_iceberg_error(err: iceberg::Error) -> RtError {
    let message = format!("iceberg error: {err}");
    match err.kind() {
        ErrorKind::DataInvalid
        | ErrorKind::FeatureUnsupported
        | ErrorKind::PreconditionFailed
        | ErrorKind::NamespaceNotFound
        | ErrorKind::TableNotFound => RtError::StateError(message),
        _ => RtError::SourceError(message),
    }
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
                 which this sink did not write (it writes '{POSITION_FORM}'). \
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

/// The newest snapshot `writer` committed that the current one does not descend from, when it is
/// newer than what `writer` has there. A refused commit never enters the table's metadata, so
/// such a snapshot was current once.
fn lost_snapshot(table: &Table, writer: &str) -> Option<(i64, Position)> {
    let age = |s: &iceberg::spec::SnapshotRef| (s.sequence_number(), s.timestamp_ms());
    let by_writer = |s: &iceberg::spec::SnapshotRef| {
        s.summary()
            .additional_properties
            .get(SUMMARY_WRITER)
            .is_some_and(|by| by == writer)
    };
    let mut reached = std::collections::HashSet::new();
    // What a lost snapshot has to be newer than.
    let mut newer_than = None;
    for snapshot in ancestry(table) {
        reached.insert(snapshot.snapshot_id());
        if by_writer(snapshot) {
            newer_than = newer_than.max(Some(age(snapshot)));
        } else if newer_than.is_none()
            && snapshot
                .parent_snapshot_id()
                .is_some_and(|parent| table.metadata().snapshot_by_id(parent).is_none())
        {
            // The ancestors before this one expired; an older snapshot may be one of them, kept
            // by a tag.
            newer_than = Some(age(snapshot));
        }
    }
    table
        .metadata()
        .snapshots()
        .filter(|s| by_writer(s) && !reached.contains(&s.snapshot_id()))
        .filter(|s| Some(age(s)) > newer_than)
        .max_by_key(|s| age(s))
        .and_then(|s| {
            let position = s.summary().additional_properties.get(SUMMARY_POSITION)?;
            Some((s.snapshot_id(), Position::parse(position)?))
        })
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
#[path = "iceberg_tests.rs"]
mod tests;
