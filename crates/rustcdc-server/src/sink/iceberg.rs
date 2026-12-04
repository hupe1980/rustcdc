use std::{
    collections::HashMap,
    sync::Arc,
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

use arrow_array::RecordBatch;
use iceberg::ErrorKind;
use iceberg::arrow::RecordBatchPartitionSplitter;
use iceberg::spec::{DataFile, DataFileFormat};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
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
    core::{Error as RtError, Event},
    sink::SinkAdapter,
};
use tokio::time::{Duration, sleep};

use crate::config::schema::IcebergSinkConfig;
use crate::config::sink::IcebergCatalogConfig;
use crate::sink::resume::{Decision, Position, Resume};

mod auth;
mod log_table;

/// Snapshot-summary keys this sink writes on every commit.
const SUMMARY_WRITER: &str = "rustcdc.writer";
const SUMMARY_POSITION: &str = "rustcdc.position";
const SUMMARY_COMMIT: &str = "rustcdc.commit";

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

pub struct IcebergSink {
    cfg: IcebergSinkConfig,
    pending: Vec<Event>,
    /// The position of the last buffered event: the marker of the next commit.
    pending_end: Option<Position>,
    writer: Writer,
    resume: Resume,
    /// The commit id of this writer's newest marker, as this process last saw it. Any other
    /// newest marker of this writer means a second writer commits under the same id.
    last_commit: Option<String>,
    /// Settled before anything else is buffered: the runtime re-sends the batch.
    unconfirmed: Option<Unconfirmed>,
    /// A commit failed: the next `send` or `flush` re-reads the table's marker first.
    needs_reconcile: bool,
    /// Running byte estimate for the in-memory pending buffer.
    /// Used to enforce `cfg.max_pending_bytes` backpressure.
    pending_bytes: usize,
    closed: bool,
    /// Behind the `Catalog` trait rather than a concrete `RestCatalog`, so the REST and
    /// S3 Tables backends share every code path that follows. Everything this sink asks of
    /// a catalog — namespace/table existence, `load_table`, `Transaction::commit` — is on
    /// the trait, and `commit` already takes `&dyn Catalog`.
    catalog: Arc<dyn Catalog>,
    table_ident: TableIdent,
    /// Counts data files written to storage that could not be committed to the
    /// Iceberg catalog (orphaned by a terminal commit failure). Non-zero values
    /// indicate storage bloat that an operator should clean up manually.
    orphaned_data_files_total: Arc<AtomicU64>,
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
        let table_ident = TableIdent::new(namespace.clone(), cfg.table_name.clone());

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
        let table = ensure_table_exists(catalog.as_ref(), &namespace, &table_ident, cfg).await?;
        log_table::check(&table)?;
        let marker = newest_marker(&table, &writer.id)?;
        let mut resume = Resume::default();
        resume.arm(marker.as_ref().map(|m| m.position.clone()));
        if let Some(marker) = marker.as_ref() {
            tracing::info!(
                writer = %writer.id,
                snapshot_id = marker.snapshot_id,
                position = %marker.position.encode(),
                "iceberg sink resumes after its last committed snapshot"
            );
        }

        Ok(Self {
            cfg: cfg.clone(),
            pending: Vec::new(),
            pending_end: None,
            writer,
            resume,
            last_commit: marker.map(|m| m.commit),
            unconfirmed: None,
            needs_reconcile: false,
            pending_bytes: 0,
            closed: false,
            catalog,
            table_ident,
            orphaned_data_files_total: Arc::new(AtomicU64::new(0)),
            last_snapshot_expiry_ms: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Load the table and refuse it if it is no longer one this sink can write: another
    /// engine may have changed it since the last load.
    async fn load_checked_table(&self) -> rustcdc::core::Result<Table> {
        let table = self
            .catalog
            .load_table(&self.table_ident)
            .await
            .map_err(map_iceberg_error)?;
        log_table::check(&table)?;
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
        let position = match self
            .resume
            .admit(checkpoint, &event.source.offset, "iceberg")
        {
            Ok(Decision::Deliver(position)) => position,
            Ok(Decision::Skip) => return Ok(()),
            Err(committed) => {
                return Err(RtError::StateError(format!(
                    "Iceberg table '{}' holds rows of writer '{}' through checkpoint {} \
                     (snapshot marker '{}'), but this pipeline resumes from checkpoint {}: the \
                     checkpoint store was reset or restored, or another pipeline commits under \
                     this writer id. Resuming would skip or duplicate rows. Restore the \
                     checkpoint, or set sink.iceberg.writer_id to a new value to deliver from \
                     the restored checkpoint again.",
                    self.table_ident,
                    self.writer.id,
                    committed.checkpoint,
                    committed.encode(),
                    checkpoint,
                )));
            }
        };

        // Accurate byte estimate: use the actual serialized JSON length of
        // the row payload rather than a fixed 256-byte constant.  This bounds
        // the pending buffer correctly for wide rows (JSON columns, text blobs)
        // while only paying the serialization cost once per event.
        let after_bytes = event
            .after
            .as_ref()
            .map(|v| v.to_string().len())
            .unwrap_or(0);
        let before_bytes = event.before.row().map(|v| v.to_string().len()).unwrap_or(0);
        let event_byte_estimate =
            std::mem::size_of::<Event>() + event.table.len() + after_bytes + before_bytes;

        if self.pending.len() >= self.cfg.max_pending_events
            || self.pending_bytes + event_byte_estimate > self.cfg.max_pending_bytes
        {
            tracing::warn!(
                metric = "rustcdc_iceberg_pending_limit_flush",
                pending_events = self.pending.len(),
                pending_bytes = self.pending_bytes,
                max_pending_events = self.cfg.max_pending_events,
                max_pending_bytes = self.cfg.max_pending_bytes,
                "iceberg pending buffer limit reached; triggering early flush"
            );
            self.commit_pending_with_retry().await?;
        }

        self.pending_bytes += event_byte_estimate;
        self.pending.push(event.clone());
        self.pending_end = Some(position);
        Ok(())
    }

    /// Decode a serialised event and buffer it through the guarded path.
    ///
    /// Delegates to [`Self::send_event_json_bytes`] rather than pushing onto `pending`
    /// directly, so it cannot bypass the `max_pending_events` / `max_pending_bytes` guard.
    /// The buffer grows during catalog outages, which is exactly when an unbounded second
    /// entry point would get used.
    pub async fn send_json_bytes(&mut self, event_json: &[u8]) -> rustcdc::core::Result<()> {
        if self.closed {
            return Err(RtError::StateError("sink is closed".to_string()));
        }

        let event: Event = serde_json::from_slice(event_json).map_err(|e| {
            RtError::SerializationError(format!("failed to decode event json: {e}"))
        })?;
        self.send_event_json_bytes(&event, event_json).await
    }

    /// Commit what is buffered as one snapshot that carries this writer's marker.
    ///
    /// Whatever happens, the buffer is handed over: on success it is in the table, and on
    /// failure the runtime re-sends the batch, which `reconcile` filters against what landed.
    async fn commit_pending_with_retry(&mut self) -> rustcdc::core::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let result = self.commit_pending().await;
        self.pending.clear();
        self.pending_bytes = 0;
        self.pending_end = None;
        if result.is_err() {
            self.needs_reconcile = true;
        }
        result
    }

    async fn commit_pending(&mut self) -> rustcdc::core::Result<()> {
        let end = self.pending_end.clone().ok_or_else(|| {
            RtError::StateError("a buffered Iceberg batch has no end position".to_string())
        })?;
        let commit = uuid::Uuid::new_v4().to_string();
        let started_at = Instant::now();
        let snapshot_rows = self.pending.len();
        let write_table = self.load_checked_table().await?;
        let batch = log_table::record_batch(&self.pending, self.cfg.schema_mode)?;
        let data_files = write_data_files(&write_table, batch).await?;
        let properties = HashMap::from([
            (SUMMARY_WRITER.to_string(), self.writer.id.clone()),
            (SUMMARY_POSITION.to_string(), end.encode()),
            (SUMMARY_COMMIT.to_string(), commit.clone()),
        ]);

        let mut backoff_ms = self.cfg.retry_backoff_ms;
        for attempt in 1..=self.cfg.max_commit_retries {
            let table = match self.load_checked_table().await {
                Ok(table) => table,
                // Before the first attempt nothing can have landed; after one, the answer is
                // the table's, and it could not be read.
                Err(e) if attempt == 1 => {
                    self.discard_data_files(&write_table, &data_files).await;
                    return Err(e);
                }
                Err(e) => {
                    self.keep_unconfirmed(commit, &data_files);
                    return Err(e);
                }
            };
            // An earlier attempt failed after the catalog applied it.
            if attempt > 1 && commit_landed(&table, &commit) {
                self.committed(commit, snapshot_rows, attempt, started_at)
                    .await;
                return Ok(());
            }
            // A marker of this writer that this process did not write. None proves nothing:
            // other writers' commits can expire this writer's snapshots.
            if let Some(newest) = newest_marker(&table, &self.writer.id)?
                && Some(&newest.commit) != self.last_commit.as_ref()
            {
                self.discard_data_files(&write_table, &data_files).await;
                return Err(RtError::StateError(format!(
                    "another writer committed to Iceberg table '{}' under writer id '{}' \
                     (snapshot {}). Two writers sharing one id would skip each other's rows on \
                     restart. Give each pipeline its own sink.iceberg.writer_id.",
                    self.table_ident, self.writer.id, newest.snapshot_id,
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
                Ok(_) => {
                    self.committed(commit, snapshot_rows, attempt, started_at)
                        .await;
                    return Ok(());
                }
                Err(err) if attempt < self.cfg.max_commit_retries && should_retry_commit(&err) => {
                    let failure_class = commit_failure_class(&err);
                    tracing::warn!(
                        metric = "rustcdc_iceberg_commit",
                        outcome = "retry",
                        failure_class,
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
                        "iceberg commit failed after {attempt} attempt(s): {err}"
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
                    self.keep_unconfirmed(commit, &data_files);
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

    async fn committed(&mut self, commit: String, rows: usize, attempt: u32, started: Instant) {
        tracing::info!(
            metric = "rustcdc_iceberg_commit",
            outcome = "success",
            snapshot_rows = rows,
            attempt,
            retries = attempt - 1,
            latency_us = started.elapsed().as_micros() as u64,
            "iceberg commit completed"
        );
        self.last_commit = Some(commit);
        self.maybe_expire_snapshots().await;
    }

    fn keep_unconfirmed(&mut self, commit: String, data_files: &[DataFile]) {
        self.unconfirmed = Some(Unconfirmed {
            commit,
            files: data_files
                .iter()
                .map(|f| f.file_path().to_string())
                .collect(),
        });
    }

    /// After a failed commit, learn from the table what landed before buffering again.
    ///
    /// The runtime re-sends the batch from its last acknowledgement, so the count rewinds to
    /// the last successful flush, and the filter is re-armed from the table's newest marker
    /// of this writer: rows a commit put there, early or unconfirmed, are skipped.
    async fn reconcile(&mut self) -> rustcdc::core::Result<()> {
        if !self.needs_reconcile {
            return Ok(());
        }
        let table = self.load_checked_table().await?;
        if let Some(unconfirmed) = self.unconfirmed.take() {
            if commit_landed(&table, &unconfirmed.commit) {
                tracing::info!(
                    commit = %unconfirmed.commit,
                    "the iceberg commit whose outcome was unknown landed; its rows are skipped \
                     on the retry"
                );
            } else {
                self.orphaned_data_files_total
                    .fetch_add(unconfirmed.files.len() as u64, Ordering::Relaxed);
                tracing::warn!(
                    commit = %unconfirmed.commit,
                    orphaned_paths = ?unconfirmed.files,
                    "the iceberg commit whose outcome was unknown did not land; its data files \
                     are referenced by no snapshot and are left for manual cleanup"
                );
            }
        }
        let marker = newest_marker(&table, &self.writer.id)?;
        self.last_commit = marker.as_ref().map(|m| m.commit.clone());
        self.resume.arm(marker.map(|m| m.position));
        self.resume.rewind();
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

    /// Expire old snapshots, at most once per `snapshot_expiry.interval_ms`.
    ///
    /// A CDC sink commits on every flush, so the table gains a snapshot per flush and
    /// its metadata is read in full on every planning pass. Nothing prunes that on its
    /// own, so a long-running pipeline degrades read planning until someone runs
    /// maintenance by hand.
    ///
    /// Failure is logged, never propagated: expiry is housekeeping, and the events it
    /// runs after are already durably committed. Turning a maintenance hiccup into a
    /// delivery error would fail a batch that succeeded.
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
        // Claim the slot before doing the work so two concurrent flushes cannot both
        // start an expiry against the same table.
        if self
            .last_snapshot_expiry_ms
            .compare_exchange(last, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return;
        }

        let older_than_ms = now_ms.saturating_sub(expiry.older_than_ms) as i64;
        let result = async {
            let table = self.catalog.load_table(&self.table_ident).await?;
            // The table's owner turned garbage collection off, typically because a
            // maintenance job owns expiry; deleting its snapshots would override that.
            // iceberg-rust refuses too; checking first keeps that refusal from logging a
            // failure every interval on a table that is working as its owner intended.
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
                "the table sets gc.enabled = false; snapshot expiry left to its owner"
            ),
            Ok(Some(_)) => tracing::info!(
                metric = "rustcdc_iceberg_snapshot_expiry",
                outcome = "success",
                retain_last = expiry.retain_last,
                older_than_ms = expiry.older_than_ms,
                "expired old iceberg snapshots"
            ),
            Err(e) => tracing::warn!(
                metric = "rustcdc_iceberg_snapshot_expiry",
                outcome = "failure",
                error = %e,
                "iceberg snapshot expiry failed; table metadata will keep growing \
                 until the next attempt succeeds"
            ),
        }
    }

    /// Data files no snapshot references that the sink failed to delete; each is left on
    /// storage for manual cleanup (`rustcdc_iceberg_orphaned_data_files_total`).
    pub fn orphaned_data_files_total(&self) -> u64 {
        self.orphaned_data_files_total.load(Ordering::Relaxed)
    }

    /// Rows skipped on resume, and resume boundaries that did not match.
    pub(crate) fn resume_counts(&self) -> (u64, u64) {
        (self.resume.rows_skipped, self.resume.boundary_mismatches)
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
        self.commit_pending_with_retry().await?;
        self.resume.flushed();
        Ok(())
    }

    async fn close(&mut self) -> rustcdc::core::Result<()> {
        if !self.closed {
            self.commit_pending_with_retry().await?;
            self.closed = true;
        }
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    fn delivery_guarantee(&self) -> rustcdc::sink::SinkDeliveryGuarantee {
        // Each snapshot carries this writer's position, and a restart skips what the table
        // already holds.
        rustcdc::sink::SinkDeliveryGuarantee::EffectivelyOnce
    }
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

/// Load the table, creating it when absent. The catalog places it: S3 Tables refuses a
/// location set by the writer, and a REST catalog derives one from its warehouse.
async fn ensure_table_exists(
    catalog: &dyn Catalog,
    namespace: &NamespaceIdent,
    table_ident: &TableIdent,
    cfg: &IcebergSinkConfig,
) -> rustcdc::core::Result<Table> {
    if catalog
        .table_exists(table_ident)
        .await
        .map_err(map_iceberg_error)?
    {
        return catalog
            .load_table(table_ident)
            .await
            .map_err(map_iceberg_error);
    }
    let creation = TableCreation::builder()
        .name(table_ident.name.clone())
        .schema(log_table::schema().map_err(map_iceberg_error)?)
        .properties(cfg.table_properties.clone())
        .build();
    catalog
        .create_table(namespace, creation)
        .await
        .map_err(map_iceberg_error)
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
    use crate::config::schema::{IcebergRestCatalogConfig, IcebergSchemaMode};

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

    fn cfg() -> IcebergSinkConfig {
        IcebergSinkConfig {
            catalog: IcebergCatalogConfig::Rest(IcebergRestCatalogConfig {
                uri: "http://unused".to_string(),
                warehouse: Some("file:///unused".to_string()),
                token: None,
                credential: None,
                oauth2_server_uri: None,
                oauth2_scope: None,
                properties: Default::default(),
            }),
            namespace: "cdc".to_string(),
            table_name: "events".to_string(),
            schema_mode: IcebergSchemaMode::Normalized,
            max_commit_retries: 10,
            retry_backoff_ms: 1,
            retry_backoff_max_ms: 5,
            table_properties: Default::default(),
            snapshot_expiry: Default::default(),
            writer_id: None,
            max_pending_events: 100_000,
            max_pending_bytes: 256 * 1024 * 1024,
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

    #[test]
    fn schema_mode_decides_whether_the_raw_event_is_kept() {
        let e = event(1, "users", 1);
        let raw = |mode| {
            let batch = log_table::record_batch(std::slice::from_ref(&e), mode).expect("batch");
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone();
            (!col.is_null(0)).then(|| col.value(0).to_string())
        };
        assert_eq!(raw(IcebergSchemaMode::Normalized), None);
        assert!(
            raw(IcebergSchemaMode::NormalizedWithRaw)
                .unwrap()
                .contains("\"table\":\"users\"")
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
