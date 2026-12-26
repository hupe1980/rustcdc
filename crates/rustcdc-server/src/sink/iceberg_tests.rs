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
        pipeline: 1,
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

/// Two rows a commit.
fn small_flushes() -> IcebergSinkConfig {
    IcebergSinkConfig {
        max_pending_events: 2,
        ..cfg()
    }
}

fn typed_cfg() -> IcebergSinkConfig {
    IcebergSinkConfig {
        max_commit_retries: 10,
        retry_backoff_ms: 1,
        retry_backoff_max_ms: 5,
        ..IcebergSinkConfig::with_catalog(IcebergCatalogConfig::Rest(IcebergRestCatalogConfig {
            uri: "http://unused".to_string(),
            warehouse: Some("file:///unused".to_string()),
            token: None,
            credential: None,
            oauth2_server_uri: None,
            oauth2_scope: None,
            properties: Default::default(),
        }))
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
    sink.begin_batch().await?;
    for e in events {
        sink.send(e).await?;
    }
    sink.flush().await?;
    sink.end_batch();
    Ok(())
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
///
/// The rest are the ways a commit leaves the caller not knowing: `lost` never reach the
/// catalog and answer 500, `hang` are applied and never answer, and `late` never answer
/// and are applied only when the next commit arrives.
#[derive(Debug)]
struct FlakyCatalog {
    inner: Arc<dyn Catalog>,
    unknown: AtomicU32,
    refused: AtomicU32,
    /// Commits that pass untouched before the others misbehave.
    pass_first: AtomicU32,
    lost: AtomicU32,
    hang: AtomicU32,
    late: AtomicU32,
    in_flight: std::sync::Mutex<Option<iceberg::TableCommit>>,
    /// Table loads that fail as an unreachable catalog does.
    unreachable: AtomicU32,
}

impl FlakyCatalog {
    fn over(inner: Arc<dyn Catalog>) -> Self {
        Self {
            inner,
            unknown: AtomicU32::new(0),
            refused: AtomicU32::new(0),
            pass_first: AtomicU32::new(0),
            lost: AtomicU32::new(0),
            hang: AtomicU32::new(0),
            late: AtomicU32::new(0),
            in_flight: std::sync::Mutex::new(None),
            unreachable: AtomicU32::new(0),
        }
    }
}

/// One attempt at a batch, the way the run loop makes it.
async fn deliver(
    router: &mut crate::pipeline::router::TableRouter,
    events: &[Event],
    flush_timeout_ms: u64,
) -> Result<(), crate::error::AppError> {
    let transforms =
        crate::pipeline::transform::TransformPipeline::from_config(Default::default(), Vec::new())
            .expect("pipeline");
    crate::runtime::batch::process_batch_events(
        router,
        events,
        &transforms,
        5_000,
        flush_timeout_ms,
        None,
    )
    .await
    .map(|_| ())
}

async fn router(
    catalog: &Arc<dyn Catalog>,
    cfg: &IcebergSinkConfig,
) -> crate::pipeline::router::TableRouter {
    crate::pipeline::router::TableRouter::builder("test")
        .default(rustcdc::sink::BoxedSink::new(
            open_typed(catalog, cfg).await,
        ))
        .build_unchecked()
}

/// The source offsets the event log holds, in table order.
async fn logged(catalog: &dyn Catalog) -> Vec<String> {
    let mut out: Vec<String> = scan(catalog, "events")
        .await
        .iter()
        .flat_map(|batch| {
            let offsets = column::<StringArray>(batch, "source_offset");
            (0..batch.num_rows())
                .map(|i| offsets.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    out.sort();
    out
}

fn offsets(ids: std::ops::RangeInclusive<i64>) -> Vec<String> {
    ids.map(|id| format!("lsn-{id}")).collect()
}

fn users(ids: std::ops::RangeInclusive<i64>) -> Vec<Event> {
    stream(ids)
}

/// `max_pending_events` split the batch. The first flush committed, the second's outcome is unknown and it did not
/// land; the run loop re-sends the whole batch. Nothing lands twice, and the marker
/// counts the events the source has, so the replay after a crash loses none.
#[tokio::test]
async fn a_retried_batch_of_several_flushes_lands_once_and_a_replay_loses_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut flaky = FlakyCatalog::over(catalog(dir.path()).await);
    flaky.pass_first = AtomicU32::new(1);
    flaky.lost = AtomicU32::new(1);
    let catalog: Arc<dyn Catalog> = Arc::new(flaky);
    let mut pipeline = router(&catalog, &small_flushes()).await;

    let error = deliver(&mut pipeline, &users(1..=4), 5_000)
        .await
        .expect_err("the second flush fails");
    assert!(error.is_recoverable(), "{error}");
    deliver(&mut pipeline, &users(1..=4), 5_000)
        .await
        .expect("retry");
    assert_eq!(logged(catalog.as_ref()).await, offsets(1..=4));

    // Killed before the checkpoint moved.
    let mut restarted = router(&catalog, &small_flushes()).await;
    deliver(&mut restarted, &users(1..=6), 5_000)
        .await
        .expect("replay");
    assert_eq!(logged(catalog.as_ref()).await, offsets(1..=6));
}

/// The runtime's timeout drops the flush mid-commit, so no error path runs in the sink.
/// Whether the catalog had applied the commit, never got it, or applies it while the
/// batch is being retried, every row lands once.
#[tokio::test]
async fn a_commit_cancelled_by_the_flush_timeout_lands_once() {
    for case in ["applied", "applied late"] {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut flaky = FlakyCatalog::over(catalog(dir.path()).await);
        flaky.pass_first = AtomicU32::new(1);
        match case {
            "applied" => flaky.hang = AtomicU32::new(1),
            _ => flaky.late = AtomicU32::new(1),
        }
        let catalog: Arc<dyn Catalog> = Arc::new(flaky);
        let mut pipeline = router(&catalog, &small_flushes()).await;

        let error = deliver(&mut pipeline, &users(1..=4), 1_000)
            .await
            .expect_err("the second flush is cancelled");
        assert!(error.is_recoverable(), "{case}: {error}");
        // A commit that lands during the retry costs another retry, never a row.
        let mut attempts = 0;
        while let Err(error) = deliver(&mut pipeline, &users(1..=4), 5_000).await {
            attempts += 1;
            assert!(error.is_recoverable() && attempts < 3, "{case}: {error}");
        }
        assert_eq!(logged(catalog.as_ref()).await, offsets(1..=4), "{case}");

        let mut restarted = router(&catalog, &small_flushes()).await;
        deliver(&mut restarted, &users(1..=6), 5_000)
            .await
            .expect("replay");
        assert_eq!(logged(catalog.as_ref()).await, offsets(1..=6), "{case}");
    }
}

/// Two tables in one flush, cancelled after the first committed: the second table's
/// buffered rows are not sent twice.
#[tokio::test]
async fn a_flush_of_two_tables_cancelled_between_them_lands_each_row_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut flaky = FlakyCatalog::over(catalog(dir.path()).await);
    flaky.hang = AtomicU32::new(1);
    let catalog: Arc<dyn Catalog> = Arc::new(flaky);
    let mut pipeline = router(&catalog, &typed_cfg()).await;
    let batch = [
        ordered(order(1, "1.00"), 1),
        ordered(user(1), 2),
        ordered(order(2, "2.00"), 3),
        ordered(user(2), 4),
    ];

    deliver(&mut pipeline, &batch, 1_000)
        .await
        .expect_err("cancelled");
    deliver(&mut pipeline, &batch, 5_000).await.expect("retry");
    assert_eq!(rows_in(catalog.as_ref(), "public_orders").await, 2);
    assert_eq!(rows_in(catalog.as_ref(), "public_users").await, 2);
}

/// Fails its first event, then accepts everything.
struct FailsOnce(bool);
impl SinkAdapter for FailsOnce {
    async fn send(&mut self, _event: &Event) -> rustcdc::core::Result<()> {
        if std::mem::replace(&mut self.0, true) {
            return Ok(());
        }
        Err(RtError::SourceError("connection reset".into()))
    }
    async fn flush(&mut self) -> rustcdc::core::Result<()> {
        Ok(())
    }
    async fn close(&mut self) -> rustcdc::core::Result<()> {
        Ok(())
    }
    fn name(&self) -> &str {
        "fails-once"
    }
}

/// The same for a fan-out child built by the server, whose binding has to pass the retry on.
#[tokio::test]
async fn a_batch_retried_for_another_childs_failure_lands_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = catalog(dir.path()).await;
    let fan = crate::sink::FanOutSink::new(vec![
        rustcdc::sink::BoxedSink::new(open_typed(&catalog, &cfg()).await),
        rustcdc::sink::BoxedSink::new(FailsOnce(false)),
    ])
    .expect("children");
    let binding = crate::sink::SinkBinding {
        codec: crate::codec::build(None, "").await.expect("codec"),
        transport: crate::sink::BuiltSink::Fan(Box::new(fan), Vec::new()),
        max_event_bytes: 1 << 20,
        metrics: Default::default(),
    };
    let mut pipeline = crate::pipeline::router::single(binding);
    deliver(&mut pipeline, &users(1..=3), 5_000)
        .await
        .expect_err("the other child fails");
    deliver(&mut pipeline, &users(1..=3), 5_000)
        .await
        .expect("retry");
    assert_eq!(logged(catalog.as_ref()).await, offsets(1..=3));
}

/// Another route failed: this sink saw no error, holds committed and buffered rows, and
/// is sent the batch again.
#[tokio::test]
async fn a_batch_retried_for_another_routes_failure_lands_once() {
    for cfg in [small_flushes(), cfg()] {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = catalog(dir.path()).await;
        let mut pipeline = crate::pipeline::router::TableRouter::builder("test")
            .default(rustcdc::sink::BoxedSink::new(
                open_typed(&catalog, &cfg).await,
            ))
            .route(
                "public.audit",
                rustcdc::sink::BoxedSink::new(FailsOnce(false)),
            )
            .build_unchecked();
        let mut batch = users(1..=2);
        batch.push(event(9, "audit", 1));
        batch.push(event(3, "users", 1));

        deliver(&mut pipeline, &batch, 5_000)
            .await
            .expect_err("the audit route fails");
        deliver(&mut pipeline, &batch, 5_000).await.expect("retry");
        assert_eq!(
            logged(catalog.as_ref()).await,
            offsets(1..=3),
            "{} rows a commit",
            cfg.max_pending_events
        );
    }
}

/// A catalog that is briefly unreachable is retried in place, not a process exit.
#[tokio::test]
async fn an_unreachable_catalog_is_retried_and_loses_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let flaky = Arc::new(FlakyCatalog::over(catalog(dir.path()).await));
    let catalog: Arc<dyn Catalog> = flaky.clone();
    let mut pipeline = router(&catalog, &cfg()).await;
    flaky.unreachable.store(2, Ordering::SeqCst);

    for _ in 0..2 {
        let error = deliver(&mut pipeline, &users(1..=2), 5_000)
            .await
            .expect_err("unreachable");
        assert!(error.is_recoverable(), "{error}");
    }
    deliver(&mut pipeline, &users(1..=2), 5_000)
        .await
        .expect("reachable again");
    assert_eq!(logged(catalog.as_ref()).await, offsets(1..=2));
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
    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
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
        if take(&self.unreachable) {
            return Err(Error::new(
                iceberg::ErrorKind::Unexpected,
                "error sending request for url",
            ));
        }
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
        let in_flight = self.in_flight.lock().unwrap().take();
        if let Some(earlier) = in_flight {
            self.inner.update_table(earlier).await?;
        }
        if take(&self.pass_first) {
            return self.inner.update_table(commit).await;
        }
        if take(&self.late) {
            *self.in_flight.lock().unwrap() = Some(commit);
            return std::future::pending().await;
        }
        if take(&self.lost) {
            return Err(Error::new(
                iceberg::ErrorKind::Unexpected,
                "A server-side gateway timeout occurred; the commit state is unknown.",
            ));
        }
        if take(&self.refused) {
            return Err(Error::new(
                iceberg::ErrorKind::TableNotFound,
                "Tried to update a table that does not exist",
            ));
        }
        let table = self.inner.update_table(commit).await?;
        if take(&self.hang) {
            return std::future::pending().await;
        }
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
        unknown: AtomicU32::new(1),
        refused: AtomicU32::new(0),
        pass_first: AtomicU32::new(0),
        ..FlakyCatalog::over(catalog(dir.path()).await)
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
        unknown: AtomicU32::new(0),
        refused: AtomicU32::new(1),
        pass_first: AtomicU32::new(0),
        ..FlakyCatalog::over(catalog(dir.path()).await)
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
    let batch = stream(1..=3);
    let mut sink = open_log(&catalog).await;
    write(&mut sink, &batch).await.expect("commit");
    drop(sink);

    let mut sink = IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
        .await
        .expect("restart");
    let mut replay = batch.clone();
    replay.extend(stream(4..=4));
    write(&mut sink, &replay).await.expect("replay");

    assert_eq!(scan_rows(catalog.as_ref()).await.expect("scan"), 4);
    assert_eq!(sink.rows_skipped(), 3);
    let metrics = crate::sink::BuiltSink::Iceberg(Box::new(sink)).delivery_metrics();
    assert_eq!(metrics.rows_skipped_on_resume_total, 3);
}

/// `event` as the `n`th change of its stream.
fn ordered(mut event: Event, n: i64) -> Event {
    let mut transaction = rustcdc::core::TransactionMetadata::new(1, 0, None);
    transaction.log_order = Some(rustcdc::core::LogOrder::new(7, [n as u64, 0, 0, 0]));
    event.transaction = Some(transaction);
    event
}

fn stream(ids: std::ops::RangeInclusive<i64>) -> Vec<Event> {
    ids.map(|id| ordered(event(id, "users", 1), id)).collect()
}

async fn open_log(catalog: &Arc<dyn Catalog>) -> IcebergSink {
    IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer("sink"))
        .await
        .expect("open")
}

/// The replay does not bring the schema change again: a new session meets the table in its new
/// shape. Every change the table lacks must still arrive.
#[tokio::test]
async fn a_replay_without_the_schema_change_loses_no_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = catalog(dir.path()).await;
    let mut ddl = event(0, "users", 1);
    ddl.op = Operation::SchemaChange;
    let mut batch = vec![ddl];
    batch.extend(stream(1..=2));
    write(&mut open_log(&catalog).await, &batch)
        .await
        .expect("commit");

    write(&mut open_log(&catalog).await, &stream(1..=3))
        .await
        .expect("replay");
    let mut expected = vec!["lsn-0".to_string()];
    expected.extend(offsets(1..=3));
    assert_eq!(logged(catalog.as_ref()).await, expected);
}

/// A snapshot read again after a crash finds other rows: one was deleted meanwhile. Rows may
/// repeat; none may be missing.
#[tokio::test]
async fn a_snapshot_read_again_with_other_rows_loses_none() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = catalog(dir.path()).await;
    let read = |id: i64| {
        let mut row = event(id, "users", 1);
        row.op = Operation::Read;
        row
    };
    write(&mut open_log(&catalog).await, &[read(1), read(2), read(3)])
        .await
        .expect("commit");

    write(&mut open_log(&catalog).await, &[read(2), read(3), read(4)])
        .await
        .expect("snapshot again");
    let mut stored = logged(catalog.as_ref()).await;
    stored.dedup();
    assert_eq!(stored, offsets(1..=4));
}

/// Make snapshot `to` the table's current one, as `rollback_to_snapshot` does.
async fn roll_back(catalog: &dyn Catalog, name: &str, to: i64) {
    let current = named(catalog, name).await;
    let location = current.metadata_location().expect("location").to_string();
    let path = location.trim_start_matches("file://").to_string();
    let mut metadata: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("metadata")).expect("json");
    metadata["current-snapshot-id"] = to.into();
    metadata["refs"]["main"]["snapshot-id"] = to.into();
    let rolled = path.replace(".metadata.json", "-rolled.metadata.json");
    std::fs::write(&rolled, metadata.to_string()).expect("write");
    let ident = current.identifier().clone();
    catalog.drop_table(&ident).await.expect("drop");
    catalog
        .register_table(&ident, format!("file://{rolled}"))
        .await
        .expect("register");
}

/// The table was rolled back below the checkpoint: the rows between are in no replay, so the
/// sink refuses to go on as if they were there.
#[tokio::test]
async fn a_table_rolled_back_behind_the_checkpoint_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = catalog(dir.path()).await;
    let pipeline = writer("sink");
    let cfg = cfg();
    let open = || IcebergSink::open_with_catalog(&cfg, catalog.clone(), pipeline.clone());
    let mut sink = open().await.expect("first start");
    write(&mut sink, &stream(1..=2)).await.expect("commit");
    pipeline.durable.set(2);
    let first = table(catalog.as_ref())
        .await
        .metadata()
        .current_snapshot_id()
        .expect("snapshot");
    write(&mut sink, &stream(3..=4)).await.expect("commit");
    // Killed before the checkpoint moved: an ordinary restart.
    drop(open().await.expect("restart ahead of the checkpoint"));
    pipeline.durable.set(4);
    drop(open().await.expect("ordinary restart"));

    roll_back(catalog.as_ref(), "events", first).await;
    let error = open()
        .await
        .err()
        .expect("rows 3 and 4 are gone and no replay brings them")
        .to_string();
    assert!(
        error.contains(&first.to_string()) && error.contains("checkpoint 4"),
        "{error}"
    );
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
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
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
        let mut sink =
            IcebergSink::open_with_catalog(&cfg(), catalog.clone(), writer(&format!("writer-{i}")))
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
        unknown: AtomicU32::new(0),
        refused: AtomicU32::new(1),
        pass_first: AtomicU32::new(1),
        ..FlakyCatalog::over(inner.clone())
    });
    let batch = [
        ordered(order(1, "1.00"), 1),
        ordered(user(1), 2),
        ordered(order(2, "2.00"), 3),
        ordered(user(2), 4),
    ];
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
    assert_eq!(sink.rows_skipped(), 2);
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
