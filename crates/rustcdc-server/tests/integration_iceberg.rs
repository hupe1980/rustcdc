//! The Iceberg sink against a real REST catalog and real object storage.
//!
//! The unit tests run the sink against iceberg-rust's in-memory catalog on the local file
//! system. What they cannot reach is the part a deployment crosses: a REST catalog over HTTP
//! with authentication, a table location the catalog chooses on S3, and the file IO the sink
//! builds from that location and its `properties`. This suite runs those:
//!
//! - RustFS, an S3-compatible object store, holding the warehouse bucket;
//! - rustberg, an Iceberg REST catalog, with authentication on and its warehouse in that bucket.
//!
//! ```text
//! RUSTCDC_INTEGRATION=1 cargo test -p rustcdc-server --all-features --test integration_iceberg -- --test-threads=1
//! ```
//!
//! The sink is built through `sink::build_binding` and driven through the router, the path the
//! pipeline takes; rows are read back with an independent catalog client and a table scan. One
//! test runs the whole binary from a PostgreSQL outbox to typed tables, killed mid-run.

#[path = "../../rustcdc/tests/support/matrix.rs"]
mod matrix;

use std::collections::HashMap;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures::TryStreamExt as _;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Transform, Type, UnboundPartitionSpec};
use iceberg::{Catalog, CatalogBuilder as _, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalogBuilder};
use rustcdc::core::{Event, LogOrder, TransactionMetadata};
use rustcdc::sink::SinkAdapter as _;

/// Fixed names, so a killed run leaves exactly these to clean up.
const NETWORK: &str = "rustcdc-integration-iceberg";
const STORE: &str = "rustcdc-integration-iceberg-s3";
const CATALOG: &str = "rustcdc-integration-iceberg-catalog";
const STORE_PORT: u16 = 19000;
const CATALOG_PORT: u16 = 18181;
const ACCESS_KEY: &str = "rustcdc";
const SECRET_KEY: &str = "rustcdc-test-only-secret";
const NAMESPACE: &str = "cdc";

/// The catalog's storage settings. Inside the network the store is `s3`; the sink, outside
/// it, reaches the same bucket through the mapped port and its own `properties`.
const CATALOG_CONFIG: &str = r#"
[storage]
catalog_url        = "memory://"
warehouse_location = "s3://warehouse/"

[storage.properties]
"s3.endpoint"          = "http://s3:9000"
"s3.path-style-access" = "true"
"s3.region"            = "us-east-1"
"s3.access-key-id"     = "env:S3_ACCESS_KEY"
"s3.secret-access-key" = "env:S3_SECRET_KEY"
"#;

fn enabled() -> bool {
    std::env::var("RUSTCDC_INTEGRATION").as_deref() == Ok("1")
}

fn docker(args: &[&str]) -> std::process::Output {
    Command::new("docker")
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("failed to run `docker {}`: {e}", args.join(" ")))
}

fn docker_ok(args: &[&str]) -> String {
    let output = docker(args);
    assert!(
        output.status.success(),
        "`docker {}` failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn logs(container: &str) -> String {
    let output = docker(&["logs", "--tail", "40", container]);
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn wait_until(what: &str, container: &str, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(120);
    while Instant::now() < deadline {
        if ready() {
            return;
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    panic!(
        "{what} was not ready within 120s\n--- {container} logs ---\n{}",
        logs(container)
    );
}

/// Start the store, create the bucket, start the catalog, and return the catalog's API key.
fn start() -> String {
    let _ = docker(&["rm", "-f", CATALOG, STORE]);
    let _ = docker(&["network", "rm", NETWORK]);
    docker_ok(&["network", "create", NETWORK]);

    docker_ok(&[
        "run",
        "-d",
        "--name",
        STORE,
        "--network",
        NETWORK,
        "--network-alias",
        "s3",
        "-p",
        &format!("{STORE_PORT}:9000"),
        "-e",
        &format!("RUSTFS_ACCESS_KEY={ACCESS_KEY}"),
        "-e",
        &format!("RUSTFS_SECRET_KEY={SECRET_KEY}"),
        &format!("rustfs/rustfs:{}", matrix::full(matrix::Engine::Rustfs)),
        "/data",
    ]);
    // `s3 mb` doubles as the readiness probe: it succeeds once the store answers S3.
    let cli = format!(
        // Public ECR, not Docker Hub: no anonymous pull limit on a CI runner.
        "public.ecr.aws/aws-cli/aws-cli:{}",
        matrix::full(matrix::Engine::AwsCli)
    );
    // Pulled first, so that a refused pull is not reported as a store that never starts.
    docker_ok(&["pull", "--quiet", &cli]);
    let mut refused = String::new();
    wait_until("the object store", STORE, || {
        let probe = docker(&[
            "run",
            "--rm",
            "--network",
            NETWORK,
            "-e",
            &format!("AWS_ACCESS_KEY_ID={ACCESS_KEY}"),
            "-e",
            &format!("AWS_SECRET_ACCESS_KEY={SECRET_KEY}"),
            "-e",
            "AWS_REGION=us-east-1",
            &cli,
            "--endpoint-url",
            "http://s3:9000",
            "s3",
            "mb",
            "s3://warehouse",
        ]);
        let stderr = String::from_utf8_lossy(&probe.stderr).into_owned();
        if !probe.status.success() && stderr != refused {
            eprintln!("the object store is not ready: {stderr}");
            refused = stderr;
        }
        probe.status.success()
    });

    // Created, given its configuration, then started: no bind mount, so the suite does not
    // depend on which host paths the Docker daemon shares.
    docker_ok(&[
        "create",
        "--name",
        CATALOG,
        "--network",
        NETWORK,
        "-p",
        &format!("{CATALOG_PORT}:8000"),
        "-e",
        "RUSTBERG_CONFIG=/rustberg.toml",
        "-e",
        "RUSTBERG_INSECURE_HTTP=true",
        "-e",
        "RUSTBERG_HOST=0.0.0.0",
        "-e",
        "RUSTBERG_PORT=8000",
        "-e",
        "RUSTBERG_CATALOG_URL=memory://",
        "-e",
        "RUSTBERG_WAREHOUSE=s3://warehouse/",
        "-e",
        &format!("S3_ACCESS_KEY={ACCESS_KEY}"),
        "-e",
        &format!("S3_SECRET_KEY={SECRET_KEY}"),
        &format!(
            "ghcr.io/hupe1980/rustberg:{}",
            matrix::full(matrix::Engine::Rustberg)
        ),
    ]);
    let dir = tempfile::tempdir().expect("tempdir");
    let config = dir.path().join("config.toml");
    std::fs::write(&config, CATALOG_CONFIG).expect("catalog config");
    docker_ok(&[
        "cp",
        config.to_str().expect("utf-8 path"),
        &format!("{CATALOG}:/rustberg.toml"),
    ]);
    docker_ok(&["start", CATALOG]);

    let ready = format!("http://127.0.0.1:{CATALOG_PORT}/ready");
    let probe = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("probe runtime");
    wait_until("the catalog", CATALOG, || {
        probe.block_on(async {
            reqwest::get(&ready)
                .await
                .is_ok_and(|r| r.status().is_success())
        })
    });

    // Authentication is on by default: the catalog mints an administrator key at first start
    // and prints it once.
    let output = docker(&["logs", CATALOG]);
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    all.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
        .find(|word| word.starts_with("rb_"))
        .unwrap_or_else(|| panic!("the catalog printed no API key\n{}", logs(CATALOG)))
        .to_string()
}

/// One environment for the suite, started on first use. Teardown is CI's (`if: always()`),
/// or `docker rm -f` and `docker network rm` locally.
fn key() -> Option<&'static str> {
    static KEY: OnceLock<String> = OnceLock::new();
    if !enabled() {
        eprintln!("skipping: set RUSTCDC_INTEGRATION=1 to run the Iceberg suite");
        return None;
    }
    Some(KEY.get_or_init(start))
}

fn uri() -> String {
    format!("http://127.0.0.1:{CATALOG_PORT}")
}

/// What the sink needs to reach the bucket from outside the network.
fn storage_properties() -> serde_json::Value {
    serde_json::json!({
        "s3.endpoint": format!("http://127.0.0.1:{STORE_PORT}"),
        "s3.path-style-access": "true",
        "s3.region": "us-east-1",
        "s3.access-key-id": ACCESS_KEY,
        "s3.secret-access-key": SECRET_KEY,
    })
}

fn sink_config(key: &str, table: &str) -> rustcdc_server::config::schema::SinkConfig {
    serde_json::from_value(serde_json::json!({
        "type": "iceberg",
        "namespace": NAMESPACE,
        "layout": "event_log",
        "table": table,
        "catalog": { "rest": {
            "uri": uri(),
            "token": key,
            "properties": storage_properties(),
        }},
    }))
    .expect("iceberg sink config")
}

/// An independent client: the suite reads back what the catalog and the store hold, not what
/// the sink says it wrote.
async fn catalog(key: &str) -> Arc<dyn Catalog> {
    let mut props: HashMap<String, String> =
        serde_json::from_value(storage_properties()).expect("properties");
    props.insert(REST_CATALOG_PROP_URI.to_string(), uri());
    props.insert("token".to_string(), key.to_string());
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(
            iceberg_storage_opendal::OpenDalResolvingStorageFactory::new(),
        ))
        .load("verify", props)
        .await
        .expect("catalog client");
    let catalog: Arc<dyn Catalog> = Arc::new(catalog);
    let namespace = NamespaceIdent::new(NAMESPACE.to_string());
    if !catalog
        .namespace_exists(&namespace)
        .await
        .expect("namespace lookup")
    {
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .expect("namespace");
    }
    catalog
}

fn ident(table: &str) -> TableIdent {
    TableIdent::new(
        NamespaceIdent::new(NAMESPACE.to_string()),
        table.to_string(),
    )
}

/// Row `id`, at place `id` of the source's log.
fn event(id: i64, ts_ms: u64) -> Event {
    let mut event: Event = serde_json::from_value(serde_json::json!({
        "before": null,
        "after": { "id": id },
        "op": "insert",
        "source": { "source_name": "postgres", "offset": format!("lsn-{id}"), "timestamp": ts_ms },
        "ts": ts_ms,
        "schema": "public",
        "table": "orders",
        "primary_key": ["id"],
        "snapshot": null,
        "transaction": null,
        "envelope_version": 1
    }))
    .expect("event");
    let mut transaction = TransactionMetadata::new(id as u64, 0, None);
    transaction.log_order = Some(LogOrder::new(7, [id as u64, 0, 0, 0]));
    event.transaction = Some(transaction);
    event
}

/// Deliver `events` through a fresh binding, the way one run of the pipeline does, resuming
/// from durable checkpoint `checkpoint` (the committed event count the state backend holds).
async fn deliver_from(
    key: &str,
    table: &str,
    checkpoint: u64,
    events: &[Event],
) -> rustcdc::core::Result<()> {
    let durable = rustcdc_server::state::DurableCheckpoint::default();
    durable.set(checkpoint);
    let binding = rustcdc_server::sink::build_binding(
        &sink_config(key, table),
        &rustcdc_server::sink::SinkBuildContext::new(1 << 20).with_durable_checkpoint(durable),
    )
    .await?;
    let mut router = rustcdc_server::pipeline::router::single(binding);
    for event in events {
        router.send(event).await?;
    }
    router.flush().await?;
    router.close().await
}

/// One run from a fresh checkpoint.
async fn deliver(key: &str, table: &str, events: &[Event]) -> rustcdc::core::Result<()> {
    deliver_from(key, table, 0, events).await
}

/// Every `source_offset` in the table, read from the data files in object storage.
async fn offsets(catalog: &dyn Catalog, table: &str) -> Vec<String> {
    let table = catalog.load_table(&ident(table)).await.expect("load");
    let batches: Vec<_> = table
        .scan()
        .select(["source_offset"])
        .build()
        .expect("scan")
        .to_arrow()
        .await
        .expect("arrow stream")
        .try_collect()
        .await
        .expect("read data files");
    let mut offsets: Vec<String> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .expect("source_offset is a string");
            column
                .iter()
                .flatten()
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .collect();
    offsets.sort();
    offsets
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime")
}

/// The event log's schema, as the documentation states it; a table created with it is one
/// the sink accepts.
fn event_log_schema() -> Schema {
    use PrimitiveType::{Boolean, String as Str, Timestamptz};
    let field = |id, name: &str, ty, required| {
        Arc::new(if required {
            NestedField::required(id, name, Type::Primitive(ty))
        } else {
            NestedField::optional(id, name, Type::Primitive(ty))
        })
    };
    Schema::builder()
        .with_fields(vec![
            field(1, "event_json", Str, true),
            field(2, "schema_name", Str, false),
            field(3, "table_name", Str, true),
            field(4, "operation", Str, true),
            field(5, "event_ts", Timestamptz, true),
            field(6, "source_name", Str, true),
            field(7, "source_offset", Str, true),
            field(8, "source_ts", Timestamptz, true),
            field(9, "fingerprint_hex", Str, true),
            field(10, "has_complete_after_image", Boolean, true),
        ])
        .build()
        .expect("schema")
}

#[test]
fn the_sink_creates_its_table_in_object_storage_and_a_second_run_appends() {
    let Some(key) = key() else { return };
    runtime().block_on(async {
        let catalog = catalog(key).await;
        deliver(key, "appended", &[event(1, 1), event(2, 1)])
            .await
            .expect("first run");
        // The first run's checkpoint covered its two events.
        deliver_from(key, "appended", 2, &[event(3, 1)])
            .await
            .expect("second run");

        let table = catalog.load_table(&ident("appended")).await.expect("load");
        assert!(
            table.metadata().location().starts_with("s3://warehouse/"),
            "the catalog places the table; it is at {}",
            table.metadata().location()
        );
        assert_eq!(table.metadata().snapshots().count(), 2, "one per run");
        assert_eq!(
            offsets(catalog.as_ref(), "appended").await,
            ["lsn-1", "lsn-2", "lsn-3"]
        );
    });
}

/// `rustcdc replay` delivers the file it is given: a second file is not mistaken for a repeat
/// of the first.
#[test]
fn every_replayed_file_is_delivered() {
    let Some(key) = key() else { return };
    let dir = tempfile::tempdir().expect("tempdir");
    let config = outbox_config(dir.path());
    let text = std::fs::read_to_string(&config).expect("config");
    let text = text
        .replace(
            "table     = \"${table}\"",
            "table = \"from_files\"\nlayout = \"event_log\"",
        )
        .replace(
            "json_schemas = { \"order.placed\" = { file = \"order_placed.json\" } }",
            "writer_id = \"live\"",
        );
    std::fs::write(&config, text).expect("config");
    for (name, ids) in [("first.jsonl", [1, 2]), ("second.jsonl", [3, 4])] {
        let file = dir.path().join(name);
        let lines: Vec<String> = ids
            .iter()
            .map(|id| serde_json::to_string(&event(*id, 1)).expect("line"))
            .collect();
        std::fs::write(&file, lines.join("\n") + "\n").expect("events");
        let output = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
            .args(["replay", "--config-file"])
            .arg(&config)
            .arg(&file)
            .env("IT_PG_PASSWORD", "cdc_pw")
            .env("IT_CATALOG_TOKEN", key)
            .env("IT_S3_SECRET", SECRET_KEY)
            .output()
            .expect("rustcdc replay");
        assert!(
            output.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    runtime().block_on(async {
        let catalog = catalog(key).await;
        assert_eq!(
            offsets(catalog.as_ref(), "from_files").await,
            ["lsn-1", "lsn-2", "lsn-3", "lsn-4"]
        );
    });
}

/// The crash exactly-once exists for: the commit landed in object storage and the catalog, the
/// checkpoint did not move, and the restarted run replays the batch.
#[test]
fn a_restart_that_replays_a_committed_batch_appends_nothing_twice() {
    let Some(key) = key() else { return };
    runtime().block_on(async {
        let catalog = catalog(key).await;
        let batch = [event(1, 1), event(2, 1)];
        deliver(key, "replayed", &batch).await.expect("first run");
        deliver(key, "replayed", &[event(1, 1), event(2, 1), event(3, 1)])
            .await
            .expect("the replay from the same checkpoint");

        assert_eq!(
            offsets(catalog.as_ref(), "replayed").await,
            ["lsn-1", "lsn-2", "lsn-3"]
        );
    });
}

#[test]
fn a_table_partitioned_by_day_gets_a_data_file_per_day() {
    let Some(key) = key() else { return };
    const DAY_MS: u64 = 86_400_000;
    runtime().block_on(async {
        let catalog = catalog(key).await;
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(5, "event_day", Transform::Day)
            .expect("partition field")
            .build();
        catalog
            .create_table(
                &NamespaceIdent::new(NAMESPACE.to_string()),
                TableCreation::builder()
                    .name("by_day".to_string())
                    .schema(event_log_schema())
                    .partition_spec(spec)
                    .build(),
            )
            .await
            .expect("create the partitioned table");

        deliver(
            key,
            "by_day",
            &[event(1, DAY_MS), event(2, 3 * DAY_MS), event(3, DAY_MS + 1)],
        )
        .await
        .expect("deliver");

        let table = catalog.load_table(&ident("by_day")).await.expect("load");
        let files: Vec<_> = table
            .scan()
            .build()
            .expect("scan")
            .plan_files()
            .await
            .expect("plan")
            .try_collect()
            .await
            .expect("files");
        assert_eq!(files.len(), 2, "two days, two data files");
        assert_eq!(
            offsets(catalog.as_ref(), "by_day").await,
            ["lsn-1", "lsn-2", "lsn-3"]
        );
    });
}

#[test]
fn a_table_that_is_not_the_event_log_is_refused_by_name() {
    let Some(key) = key() else { return };
    runtime().block_on(async {
        let catalog = catalog(key).await;
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .expect("schema");
        catalog
            .create_table(
                &NamespaceIdent::new(NAMESPACE.to_string()),
                TableCreation::builder()
                    .name("orders".to_string())
                    .schema(schema)
                    .build(),
            )
            .await
            .expect("create another table");

        let error = deliver(key, "orders", &[event(1, 1)])
            .await
            .expect_err("the sink must refuse a table it would write wrongly");
        let message = error.to_string();
        assert!(
            message.contains("orders") && message.contains("is not the rustcdc event log"),
            "{message}"
        );
    });
}

#[test]
fn a_wrong_catalog_key_is_refused_before_anything_is_written() {
    let Some(_) = key() else { return };
    runtime().block_on(async {
        let error = deliver("rb_not-a-key", "unauthorised", &[event(1, 1)])
            .await
            .expect_err("the catalog must refuse a wrong key");
        let message = error.to_string();
        assert!(message.contains("401"), "{message}");
        assert!(
            !message.contains("rb_not-a-key"),
            "the error must not echo the token: {message}"
        );
    });
}

// ── PostgreSQL outbox → the binary → typed Iceberg tables ─────────────────────────────────

const POSTGRES: &str = "rustcdc-integration-iceberg-pg";
const POSTGRES_PORT: u16 = 15498;

fn psql(sql: &str) -> String {
    use std::io::Write as _;
    let mut child = Command::new("docker")
        .args([
            "exec",
            "-i",
            POSTGRES,
            "psql",
            "-U",
            "postgres",
            "-d",
            "cdc",
            "-v",
            "ON_ERROR_STOP=1",
            "-tAq",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("psql");
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(sql.as_bytes())
        .expect("write sql");
    let out = child.wait_with_output().expect("psql output");
    assert!(
        out.status.success(),
        "psql failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// An outbox table and the role that captures it.
fn start_postgres() {
    let _ = docker(&["rm", "-f", POSTGRES]);
    docker_ok(&[
        "run",
        "-d",
        "--name",
        POSTGRES,
        "-e",
        "POSTGRES_PASSWORD=postgres",
        "-e",
        "POSTGRES_DB=cdc",
        "-p",
        &format!("{POSTGRES_PORT}:5432"),
        &format!("postgres:{}", matrix::full(matrix::Engine::Postgres)),
        "-c",
        "wal_level=logical",
    ]);
    // Over TCP: the entrypoint's temporary server listens only on the socket, and a probe
    // that reaches it succeeds just before that server stops.
    let mut consecutive = 0;
    wait_until("postgres", POSTGRES, || {
        let ready = docker(&[
            "exec",
            POSTGRES,
            "pg_isready",
            "-h",
            "127.0.0.1",
            "-U",
            "postgres",
            "-d",
            "cdc",
        ]);
        consecutive = if ready.status.success() {
            consecutive + 1
        } else {
            0
        };
        consecutive >= 2
    });
    psql(
        "CREATE TABLE public.outbox (
             id BIGSERIAL PRIMARY KEY,
             aggregate_id TEXT NOT NULL,
             event_type TEXT NOT NULL,
             payload JSONB NOT NULL);
         CREATE PUBLICATION cdc_pub FOR TABLE public.outbox;
         CREATE ROLE cdc_user WITH REPLICATION LOGIN PASSWORD 'cdc_pw';
         GRANT USAGE ON SCHEMA public TO cdc_user;
         GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;",
    );
}

const ORDER_PLACED_SCHEMA: &str = r#"{
  "type": "object",
  "properties": {
    "amount":    { "type": "string", "format": "decimal", "multipleOf": 0.01 },
    "placed_at": { "type": "string", "format": "date-time" }
  },
  "required": ["amount", "placed_at"],
  "additionalProperties": false
}"#;

/// The checkpoint is held back for the whole run, so a kill always lands between the
/// tables' commits and the checkpoint that would have covered them.
fn outbox_config(dir: &std::path::Path) -> std::path::PathBuf {
    std::fs::write(dir.join("order_placed.json"), ORDER_PLACED_SCHEMA).expect("schema file");
    let config = dir.join("cdc.toml");
    std::fs::write(
        &config,
        format!(
            r#"api_version = "v1"
delivery_contract = "at_least_once"

[source]
require_primary = false

[source.postgres]
host = "127.0.0.1"
port = {POSTGRES_PORT}
user = "cdc_user"
password = {{ env = "IT_PG_PASSWORD" }}
database = "cdc"
replication_slot_name = "iceberg_outbox"
publication_name = "cdc_pub"
create_replication_slot_if_missing = true
stream_poll_interval_ms = 100
# An idle advance could move the slot between the noted position and the first order.
slot_idle_advance_interval_ms = 0
wal_transport = "streaming_replication"
table_include_list = ["public.outbox"]

[source.postgres.transport]
mode = "plaintext"

[[pipeline.transforms]]
name = "unwrap_outbox"
  [[pipeline.transforms.actions]]
  type  = "outbox"
  table = "outbox"

[sink]
type      = "iceberg"
namespace = "{NAMESPACE}"
table     = "${{table}}"
json_schemas = {{ "order.placed" = {{ file = "order_placed.json" }} }}

  [sink.catalog.rest]
  uri   = "{uri}"
  token = {{ env = "IT_CATALOG_TOKEN" }}

  [sink.catalog.rest.properties]
  "s3.endpoint"          = "http://127.0.0.1:{STORE_PORT}"
  "s3.path-style-access" = "true"
  "s3.region"            = "us-east-1"
  "s3.access-key-id"     = "{ACCESS_KEY}"
  "s3.secret-access-key" = {{ env = "IT_S3_SECRET" }}

[state]
dir = "{state}"

[runtime]
max_poll_wait_ms           = 100
checkpoint_interval_ms     = 3600000
checkpoint_max_events      = 1000000

[admin]
enabled = false
"#,
            uri = uri(),
            state = dir.join("state").display(),
        ),
    )
    .expect("config");
    config
}

fn spawn_pipeline(config: &std::path::Path, key: &str, log: &std::path::Path) -> Child {
    Command::new(env!("CARGO_BIN_EXE_rustcdc"))
        .args(["run", "--config-file"])
        .arg(config)
        .env("IT_PG_PASSWORD", "cdc_pw")
        .env("IT_CATALOG_TOKEN", key)
        .env("IT_S3_SECRET", SECRET_KEY)
        .stdout(Stdio::null())
        // A file, not a pipe nobody reads: a full pipe would stall the pipeline.
        .stderr(Stdio::from(std::fs::File::create(log).expect("log file")))
        .spawn()
        .expect("spawn rustcdc")
}

fn place(order: u32) {
    psql(&format!(
        "INSERT INTO public.outbox (aggregate_id, event_type, payload) VALUES \
         ('order-{order}', 'order.placed', \
          '{{\"amount\": \"{order}.50\", \"placed_at\": \"2026-07-20T12:00:0{order}+02:00\"}}');"
    ));
}

/// `(aggregate_id, amount in cents, placed_at in µs)` for every row of `order_placed`.
async fn placed_orders(catalog: &dyn Catalog) -> Vec<(String, i128, i64)> {
    use arrow_array::{Array as _, Decimal128Array, StringArray, TimestampMicrosecondArray};
    let Ok(table) = catalog.load_table(&ident("order_placed")).await else {
        return Vec::new();
    };
    let batches: Vec<_> = table
        .scan()
        .select(["aggregate_id", "amount", "placed_at"])
        .build()
        .expect("scan")
        .to_arrow()
        .await
        .expect("arrow stream")
        .try_collect()
        .await
        .expect("read data files");
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("aggregate_id is a string");
        let amounts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("amount is a decimal");
        let placed = batch
            .column(2)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("placed_at is a timestamp");
        for i in 0..batch.num_rows() {
            assert!(
                !amounts.is_null(i) && !placed.is_null(i),
                "required columns hold a value"
            );
            rows.push((ids.value(i).to_string(), amounts.value(i), placed.value(i)));
        }
    }
    rows.sort();
    rows
}

/// The path a domain event takes into the lakehouse: an outbox row, the unwrapped event, one
/// typed table per event type. The process is killed after the tables committed and before the
/// checkpoint moved, so the restart replays every event it already delivered; each still lands
/// once, typed by its JSON Schema.
#[test]
fn outbox_events_land_once_across_a_crash() {
    let Some(key) = key() else { return };
    start_postgres();
    let dir = tempfile::tempdir().expect("tempdir");
    let config = outbox_config(dir.path());
    let log = dir.path().join("pipeline.log");
    let runtime = runtime();
    let catalog = runtime.block_on(catalog(key));
    let wait_for = |rows: usize, child: &mut Child| {
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            let seen = runtime.block_on(placed_orders(catalog.as_ref())).len();
            if seen >= rows {
                return;
            }
            if Instant::now() >= deadline || child.try_wait().expect("child state").is_some() {
                let _ = child.kill();
                panic!(
                    "{seen} of {rows} rows reached order_placed\n\n{}",
                    std::fs::read_to_string(&log).unwrap_or_default()
                );
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    };

    let mut first = spawn_pipeline(&config, key, &log);
    let deadline = Instant::now() + Duration::from_secs(60);
    while psql("SELECT active FROM pg_replication_slots WHERE slot_name = 'iceberg_outbox';") != "t"
    {
        assert!(
            Instant::now() < deadline,
            "no walsender attached\n\n{}",
            std::fs::read_to_string(&log).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    let before = psql("SELECT pg_current_wal_lsn();");
    for order in 1..=3 {
        place(order);
    }
    wait_for(3, &mut first);
    // SIGKILL: no clean stop, no last checkpoint write.
    first.kill().expect("kill");
    first.wait().expect("reap");
    // The slot confirms only what a checkpoint covered. Still behind the inserts, it makes the
    // restart replay all three events into tables that already hold them.
    assert_eq!(
        psql(&format!(
            "SELECT confirmed_flush_lsn <= '{before}'::pg_lsn FROM pg_replication_slots \
             WHERE slot_name = 'iceberg_outbox';"
        )),
        "t",
        "the checkpoint moved, so the restart replays nothing and the test proves nothing"
    );

    // Linux tells a crashed owner's lock from a live one at once. Elsewhere the state
    // directory's lease stands until it expires, 60s after the last renewal.
    if !cfg!(target_os = "linux") {
        std::thread::sleep(Duration::from_secs(62));
    }
    let mut second = spawn_pipeline(&config, key, &log);
    place(4);
    wait_for(4, &mut second);
    // A replayed duplicate would commit with the event that follows it, so after the fourth
    // row has landed there is nothing left to wait for.
    let _ = second.kill();
    let _ = second.wait();

    let rows = runtime.block_on(placed_orders(catalog.as_ref()));
    let ids: Vec<&str> = rows.iter().map(|(id, _, _)| id.as_str()).collect();
    assert_eq!(
        ids,
        ["order-1", "order-2", "order-3", "order-4"],
        "each event once: {rows:?}"
    );
    // 2026-07-20T10:00:01Z, the +02:00 offset applied.
    assert_eq!(rows[0].1, 150, "amount 1.50 as a decimal of scale 2");
    assert_eq!(rows[0].2, 1_784_541_601_000_000);
    let _ = docker(&["rm", "-f", POSTGRES]);
}
