//! Tests for the configuration loader.
//!
//! Split out of `loader.rs`, where the fixtures were the larger half of the file. Each
//! test writes a real TOML document and runs the real `load()`, so a rule that is not
//! actually enforced fails here rather than in production.

use std::path::{Path, PathBuf};

use super::{load, load_and_migrate};
use crate::config::schema::AppConfig;

/// Destructure a `SourceDriver` known to be PostgreSQL, under every feature set.
///
/// `let SourceDriver::Postgres(pg) = … else { panic!() }` reads better but does not
/// compile both ways: in a default (PostgreSQL-only) build the enum has one variant, so
/// the pattern is irrefutable and `-D irrefutable-let-patterns` rejects the `else`. With
/// `--all-features` there are four variants and the `else` is required. A `match` with an
/// allowed-unreachable arm is the one shape that satisfies both.
#[track_caller]
fn expect_postgres(config: &crate::config::AppConfig) -> &rustcdc::PostgresSourceConfig {
    match &config.source.driver {
        crate::config::schema::SourceDriver::Postgres(pg) => pg,
        #[allow(unreachable_patterns)]
        other => panic!("expected a postgres source, got {other:?}"),
    }
}

#[test]
fn loads_valid_config_without_admin_or_observability_sections() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state_dir = dir.path().join("state");
    let config_path = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        format!(
            r#"
api_version = "v1alpha1"
delivery_contract = "at_least_once"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-events"

[state]
dir = "{}"
"#,
            state_dir.display()
        ),
    )
    .expect("write config");

    let cfg = load(&config_path).expect("config should load");
    assert_eq!(cfg.admin.bind, "127.0.0.1:8080");
    assert_eq!(cfg.observability.service_name, "rustcdc-server");
    assert!(cfg.observability.otlp_endpoint.is_none());
}

#[test]
fn rejects_unsupported_older_api_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha0"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("unsupported older api version should fail closed");
    assert!(
        err.to_string()
            .contains("api_version must be \"v1\", got \"v1alpha0\""),
        "unexpected error: {err}"
    );
}

#[test]
fn rejects_unknown_api_version_when_no_migration_path_exists() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v9"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("unknown api version should fail closed");
    assert!(
        err.to_string()
            .contains("api_version must be \"v1\", got \"v9\""),
        "unexpected error: {err}"
    );
}

#[test]
fn load_and_migrate_uses_supported_target_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let cfg = load_and_migrate(&config_path)
        .expect("load_and_migrate should succeed for supported version");
    assert_eq!(cfg.api_version, AppConfig::SUPPORTED_API_VERSION);
}

#[test]
fn accepts_non_loopback_plaintext_postgres_source_transport() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "postgres.internal"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    load(&config_path).expect("non-loopback plaintext should be allowed for DX");
}

#[test]
fn accepts_non_loopback_postgres_source_with_tls_transport() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "postgres.internal"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "tls"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    load(&config_path).expect("tls transport should pass for non-loopback source host");
}

#[test]
#[cfg(feature = "mysql")]
fn accepts_mysql_source_profile() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.mysql]
host = "localhost"
port = 3306
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
server_id = 101
gtid_mode_enabled = false
binlog_format_check = true
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.mysql.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    load(&config_path).expect("mysql source should be accepted");
}

#[test]
#[cfg(feature = "mysql")]
fn accepts_mariadb_source_profile() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.mariadb]
host = "localhost"
port = 3306
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
server_id = 202
gtid_mode_enabled = false
binlog_format_check = true
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.mariadb.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    load(&config_path).expect("mariadb source should be accepted");
}

#[test]
#[cfg(feature = "sqlserver")]
fn accepts_mssql_source_profile_alias() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.mssql]
host = "localhost"
port = 1433
user = "sa"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
instance_name = "SQLEXPRESS"
conn_timeout_secs = 10
cdc_enabled = true
cdc_schema = "cdc"
prereq_pool_size = 2
stream_poll_interval_ms = 1000
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.mssql.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    load(&config_path).expect("mssql alias source should be accepted");
}

#[test]
fn rejects_multiple_source_profiles() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"
delivery_contract = "at_least_once"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[source.mysql]
host = "mysql.internal"
port = 3306

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("multiple sources should fail closed");
    assert!(
        err.to_string()
            .contains("exactly one source block must be configured"),
        "unexpected error: {err}"
    );
}

#[test]
fn rejects_effectively_once_contract_for_non_idempotent_sink() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"
delivery_contract = "effectively_once"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected delivery contract rejection");
    assert!(
        err.to_string().contains(
            "delivery_contract='effectively_once' is incompatible with sink.type='stdout'"
        ),
        "unexpected error: {err}"
    );
}

#[test]
fn rejects_effectively_once_contract_for_non_transactional_kafka_sink() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"
delivery_contract = "effectively_once"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-events"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path)
        .expect_err("expected effectively_once contract rejection without transactional mode");
    // The message names what would actually fix it. The wording it replaced reported
    // "missing idempotent delivery" for a Kafka sink, whose producer is idempotent —
    // it listed the contract's requirements rather than the sink's shortfall.
    let err = err.to_string();
    assert!(
        err.contains("delivery_contract='effectively_once' is incompatible with sink.type='kafka'"),
        "unexpected error: {err}"
    );
    assert!(
        err.contains("delivery_mode=\"transactional\""),
        "the error must name the setting that fixes it: {err}"
    );
}

#[test]
fn accepts_effectively_once_contract_with_transactional_kafka_sink() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"
delivery_contract = "effectively_once"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-events"
delivery_mode = "transactional"
transactional_id = "cdc-eos-1"

[state]
dir = "/tmp/cdc-state"

[state.backend]
kafka_topic = { brokers = "localhost:9092", topic = "cdc-state", min_replication_factor = 1, min_insync_replicas = 1, durability_profile = "development" }
"#,
    )
    .expect("write config");

    load(&config_path).expect("transactional kafka sink should satisfy effectively_once");
}

#[test]
fn rejects_transactional_kafka_sink_when_delivery_contract_is_at_least_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"
delivery_contract = "at_least_once"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-events"
delivery_mode = "transactional"
transactional_id = "cdc-eos-1"

[state]
dir = "/tmp/cdc-state"

[state.backend]
kafka_topic = { brokers = "localhost:9092", topic = "cdc-state", min_replication_factor = 1, min_insync_replicas = 1, durability_profile = "development" }
"#,
    )
    .expect("write config");

    let err = load(&config_path)
        .expect_err("expected delivery_contract mismatch for transactional kafka mode");
    // `sink.delivery_mode`, not `sink.kafka.delivery_mode`: the key sits directly under
    // `[sink]` beside `type = "kafka"`, and there is no `[sink.kafka]` table to edit. The
    // path is also how a `[[sinks]]` entry is named, so one spelling covers both.
    assert!(
        err.to_string().contains(
            "delivery_contract must be \"effectively_once\" when sink.delivery_mode=\"transactional\""
        ),
        "unexpected error: {err}"
    );
}

#[test]
fn accepts_source_kind_when_matching_configured_profile() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source]
kind = "postgres"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    load(&config_path).expect("matching source.kind should load");
}

/// A `[source.mysql]` block under `kind = "postgres"` must not load.
///
/// Gated on `mysql` because the *reason* it fails differs by build: with the connector
/// compiled in, deserialization fails on the mismatch this test is about; without it, the
/// config is rejected earlier by `reject_uncompiled_source_driver`, which is a different
/// property with its own tests in `tests/config_roundtrip.rs`.
#[test]
#[cfg(feature = "mysql")]
fn rejects_source_kind_when_not_matching_configured_profile() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source]
kind = "postgres"

[source.mysql]
host = "mysql.internal"
port = 3306

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("mismatched source.kind should fail");
    assert!(
        err.to_string().contains("missing field")
            || err.to_string().contains("failed to deserialize"),
        "unexpected error: {err}"
    );
}

/// `write_mode` is not a key: a knob with one legal value invited operators to believe an
/// upsert mode existed. It is refused as unrecognised, naming the key and the reference, so
/// reintroducing it when the sink gains upsert is a deliberate act.
#[test]
fn rejects_iceberg_write_mode_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");
    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "iceberg"
write_mode = "upsert"

[sink.catalog.rest]
uri = "http://127.0.0.1:8181"
warehouse = "file:///tmp/cdc-iceberg-warehouse"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid iceberg sink config");
    let rendered = err.to_string();
    assert!(
        rendered.contains("unrecognised configuration key") && rendered.contains("write_mode"),
        "the error must name the key so an operator can find it: {rendered}"
    );
}

#[test]
fn rejects_wrong_api_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v9"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid api version error");
    assert!(err.to_string().contains("v9"));
}

#[test]
fn rejects_http_sink_with_empty_url() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "http"
url = ""

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid http sink URL");
    assert!(err.to_string().contains("sink.http.url"));
}

#[test]
fn rejects_http_sink_with_invalid_backoff_range() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "http"
url = "http://localhost:8080/events"
backoff_initial_ms = 5000
backoff_max_ms = 100

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid backoff range");
    assert!(err.to_string().contains("backoff_initial_ms"));
}

#[test]
fn rejects_runtime_zero_max_event_bytes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"

[runtime]
max_event_bytes = 0
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid runtime max_event_bytes");
    assert!(err.to_string().contains("runtime.max_event_bytes"));
}

#[test]
fn rejects_runtime_flush_interval_above_max_buffer_size() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"

[runtime]
max_buffer_size = 50
sink_flush_interval_events = 100
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid runtime flush interval");
    assert!(
        err.to_string()
            .contains("runtime.sink_flush_interval_events must be <= runtime.max_buffer_size")
    );
}

#[test]
fn rejects_kafka_sink_with_empty_brokers_or_topic() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = " , "
topic = ""

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid kafka sink config");
    assert!(
        err.to_string().contains("sink.kafka.brokers")
            || err.to_string().contains("sink.kafka.topic")
    );
}

#[test]
fn rejects_kafka_topic_state_backend_with_invalid_thresholds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"

[state.backend]
kafka_topic = { brokers = "kafka-1:9092", topic = "cdc-state", min_replication_factor = 1, min_insync_replicas = 2, durability_profile = "development" }
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid kafka topic state config");
    assert!(err.to_string().contains("min_insync_replicas"));
}

#[test]
fn rejects_avro_sink_with_empty_path() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "avro"
path = ""

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid avro sink config");
    assert!(
        err.to_string().contains("avro") && err.to_string().contains("no longer supported"),
        "unexpected error: {err}"
    );
}

#[test]
fn rejects_wasm_runtime_without_module_path() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"

[transform_runtime]
mode = "wasm"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid wasm runtime config");
    assert!(
        err.to_string()
            .contains("transform_runtime.wasm.module_path")
    );
}

#[test]
fn rejects_transform_rule_with_empty_actions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"

[[transforms]]
name = "bad"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid transform config");
    assert!(err.to_string().contains("at least one action"));
}

#[test]
fn rejects_kafka_tls_with_verify_peer_disabled_and_missing_ca_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");
    let missing_ca = dir.path().join("missing-ca.pem");

    std::fs::write(
        &config_path,
        format!(
            r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-events"

[sink.security]
protocol = "tls"
verify_peer = false
ssl_ca_location = "{}"

[state]
dir = "/tmp/cdc-state"
"#,
            missing_ca.display()
        ),
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid kafka tls config");
    let message = err.to_string();
    assert!(
        message.contains("verify_peer") || message.contains("ssl_ca_location"),
        "unexpected error: {message}"
    );
}

#[test]
fn accepts_transactional_kafka_sink_mode() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"
delivery_contract = "effectively_once"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-events"
delivery_mode = "transactional"
transactional_id = "cdc-eos-1"

[state]
dir = "/tmp/cdc-state"

[state.backend]
kafka_topic = { brokers = "localhost:9092", topic = "cdc-state", min_replication_factor = 1, min_insync_replicas = 1, durability_profile = "development" }
"#,
    )
    .expect("write config");

    load(&config_path).expect("transactional kafka sink config should load");
}

#[test]
fn rejects_http_sink_with_verify_tls_disabled() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "http"
url = "http://127.0.0.1:8081/events"
verify_tls = false

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid insecure http sink config");
    assert!(
        err.to_string()
            .contains("sink.http.verify_tls must be true")
    );
}

#[test]
fn rejects_http_sink_with_non_https_non_loopback_url() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "http"
url = "http://example.com/events"
verify_tls = true

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected invalid non-https http sink url");
    assert!(
        err.to_string()
            .contains("sink.http.url must use https except for localhost loopback testing")
    );
}

#[test]
fn rejects_http_sink_with_inline_bearer_secret_literal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "http"
url = "http://127.0.0.1:8080/events"
bearer_token = "top-secret-token"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected inline bearer token literal to be rejected");
    assert!(
        err.to_string()
            .contains("sink.bearer_token is a secret and must not be written into the config file")
    );
}

/// `{ env = "VAR" }` references resolve to the environment value for every
/// secret-bearing field — the pattern the docs and `rustcdc init` templates
/// use must actually load.
#[test]
fn resolves_env_secret_references_at_load_time() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_LOADER_TEST_PG_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "http"
url = "http://127.0.0.1:8080/events"
bearer_token = { env = "CDC_LOADER_TEST_BEARER" }

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let config = load(&config_path).expect("env-referenced secrets must load");

    let pg = expect_postgres(&config);
    assert_eq!(
        pg.password.resolve().expect("resolve password"),
        env!("CDC_LOADER_TEST_PG_PASSWORD")
    );
    let crate::config::schema::SinkConfig::Http(http) = &config.sink else {
        panic!("expected http sink");
    };
    assert_eq!(
        http.bearer_token
            .as_ref()
            .expect("bearer token present")
            .resolve()
            .expect("resolve bearer token"),
        env!("CDC_LOADER_TEST_BEARER")
    );
}

/// `{ file = "…" }` reads a mounted secret, relative to the config file, without the trailing
/// line break `echo` and secret stores write: a password ending in `\n` would fail
/// authentication with an error that never mentions it.
#[test]
fn file_referenced_secrets_load_relative_to_the_config_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("secrets")).expect("secrets dir");
    std::fs::write(dir.path().join("secrets/pg"), "pg-secret-from-file\n").expect("write");
    std::fs::write(dir.path().join("secrets/bearer"), "bearer-from-file\r\n").expect("write");
    let config_path = dir.path().join("cdc.toml");
    std::fs::write(
        &config_path,
        r#"
api_version = "v1"

[source.postgres]
host = "localhost"
user = "postgres"
password = { file = "secrets/pg" }
database = "app"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"

[sink]
type = "http"
url = "http://127.0.0.1:8080/events"
bearer_token = { file = "secrets/bearer" }

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let config = load(&config_path).expect("file-referenced secrets must load");

    let pg = expect_postgres(&config);
    assert_eq!(
        pg.password.resolve().expect("resolve password"),
        "pg-secret-from-file"
    );
    let crate::config::schema::SinkConfig::Http(http) = &config.sink else {
        panic!("expected http sink");
    };
    assert_eq!(
        http.bearer_token
            .as_ref()
            .expect("bearer token present")
            .resolve()
            .expect("resolve bearer token"),
        "bearer-from-file"
    );
}

/// A missing secret file fails the load naming the file and the field, never its contents.
#[test]
fn rejects_an_unreadable_secret_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path = dir.path().join("cdc.toml");
    std::fs::write(
        &config_path,
        r#"
api_version = "v1"

[source.postgres]
host = "localhost"
user = "postgres"
password = { file = "/nonexistent/rustcdc/pg" }
database = "app"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let error = load(&config_path)
        .expect_err("a missing secret file must fail the load")
        .to_string();
    assert!(
        error.contains("/nonexistent/rustcdc/pg") && error.contains("source.password"),
        "the error must name the file and the field: {error}"
    );
}

/// An unset env reference must fail loudly, naming the variable and the
/// config path — not default to an empty credential.
#[test]
fn rejects_unset_env_secret_reference() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_LOADER_TEST_DEFINITELY_UNSET_VAR" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("unset env reference must be rejected");
    let message = err.to_string();
    assert!(
        message.contains("CDC_LOADER_TEST_DEFINITELY_UNSET_VAR"),
        "error must name the variable: {message}"
    );
    assert!(
        message.contains("source.password"),
        "error must name the config path: {message}"
    );
}

#[test]
fn rejects_iceberg_sink_with_inline_catalog_token_literal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    std::fs::write(
        &config_path,
        r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = { env = "CDC_TEST_SOURCE_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "iceberg"
namespace = "cdc"

[sink.catalog.rest]
uri = "http://127.0.0.1:8181"
warehouse = "file:///tmp/iceberg-warehouse"
token = "inline-token-literal"

[state]
dir = "/tmp/cdc-state"
"#,
    )
    .expect("write config");

    let err = load(&config_path).expect_err("expected inline iceberg token literal to be rejected");
    assert!(err.to_string().contains(
        "sink.catalog.rest.token is a secret and must not be written into the config file"
    ));
}

fn iceberg_properties_config(properties: &str) -> Result<crate::config::AppConfig, String> {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "iceberg"

[sink.catalog.rest]
uri = "http://127.0.0.1:8181"

[sink.catalog.rest.properties]
{properties}

[state]
dir = "/tmp/cdc-state"
"#
        ),
    )
    .expect("write config");
    load(&config_path).map_err(|e| e.to_string())
}

/// A self-hosted S3 needs its endpoint and path-style addressing named; the key that
/// unlocks it must not be written into the file.
#[test]
fn iceberg_catalog_properties_take_an_endpoint_and_refuse_a_literal_secret() {
    let config = iceberg_properties_config(
        r#""s3.endpoint" = "http://s3:9000"
"s3.path-style-access" = "true"
"s3.secret-access-key" = { env = "CDC_TEST_SOURCE_PASSWORD" }"#,
    )
    .expect("a deferred secret and a literal endpoint load");
    let crate::config::sink::SinkConfig::Iceberg(iceberg) = &config.sink else {
        panic!("expected an iceberg sink");
    };
    let crate::config::sink::IcebergCatalogConfig::Rest(rest) = &iceberg.catalog else {
        panic!("expected a rest catalog");
    };
    assert_eq!(
        rest.warehouse, None,
        "the warehouse is the catalog's when unset"
    );
    assert_eq!(rest.properties.len(), 3);
    let rendered = format!("{config:?}");
    assert!(
        !rendered.contains(
            &std::env::var("CDC_TEST_SOURCE_PASSWORD").expect("set by .cargo/config.toml")
        ),
        "a property secret is redacted: {rendered}"
    );

    let err = iceberg_properties_config(r#""s3.secret-access-key" = "plaintext""#)
        .expect_err("a literal secret is refused");
    assert!(err.contains("properties.\"s3.secret-access-key\""), "{err}");

    let err = iceberg_properties_config(r#""warehouse" = "s3://w/""#)
        .expect_err("a property owned by a field is refused");
    assert!(err.contains("`warehouse` field"), "{err}");
    let err = iceberg_properties_config(r#""uri" = "https://elsewhere.example""#)
        .expect_err("a property cannot move the catalog");
    assert!(err.contains("`uri` field"), "{err}");
}

/// AWS S3 Tables is selected by the catalog table key, and needs no warehouse URI.
///
/// The catalog is an enum over `[sink.catalog.rest]` and `[sink.catalog.s3tables]` rather
/// than a struct with two optional sub-tables, so "both" and "neither" cannot be written
/// down — they are parse errors rather than validation errors.
#[test]
fn accepts_iceberg_sink_with_an_s3tables_catalog() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");

    let toml = |arn: &str| {
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "iceberg"
namespace = "cdc"

[sink.catalog.s3tables]
table_bucket_arn = "{arn}"

[state]
dir = "/tmp/cdc-state"
"#
        )
    };

    std::fs::write(
        &config_path,
        toml("arn:aws:s3tables:eu-central-1:123456789012:bucket/cdc"),
    )
    .expect("write config");
    let config = load(&config_path).expect("an s3tables catalog must load");
    let crate::config::sink::SinkConfig::Iceberg(iceberg) = &config.sink else {
        panic!("expected an iceberg sink");
    };
    let crate::config::sink::IcebergCatalogConfig::S3Tables(s3) = &iceberg.catalog else {
        panic!("expected an s3tables catalog");
    };
    assert_eq!(
        s3.table_bucket_arn,
        "arn:aws:s3tables:eu-central-1:123456789012:bucket/cdc"
    );

    // A malformed ARN is refused at load. Left to the AWS SDK it surfaces as an opaque
    // signing failure on the first flush, which is during an incident rather than during
    // `validate-config`.
    std::fs::write(&config_path, toml("my-bucket")).expect("write config");
    let err = load(&config_path).expect_err("a non-ARN must be refused");
    assert!(
        err.to_string().contains("is not an S3 Tables ARN"),
        "unexpected: {err}"
    );
}

/// The Snowflake durability wait must fit inside the runtime's flush timeout.
///
/// Both defaults were 60 000 ms, so `runtime.sink_flush_timeout_ms` raced
/// `sink.snowflake.commit_timeout_ms` and usually won — cancelling the wait after the rows
/// had been appended. The sink reconciles so no duplicate reaches Snowflake either way;
/// this rule stops the situation arising, because a bound the caller abandons is not a
/// bound.
#[test]
fn rejects_a_snowflake_commit_wait_that_outlives_the_runtime_flush_timeout() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");
    let key_path = dir.path().join("key.pem");
    std::fs::write(
        &key_path,
        include_str!("../../tests/fixtures/snowflake_test_key.pem"),
    )
    .expect("write key");

    let toml = |commit_timeout_ms: u64, flush_timeout_ms: u64| {
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[runtime]
sink_flush_timeout_ms = {flush_timeout_ms}

[sink]
type = "snowflake"
account_url = "https://myorg-myaccount.snowflakecomputing.com"
account = "MYORG-MYACCOUNT"
user = "CDC_SVC"
database = "CDC"
schema = "PUBLIC"
pipe = "EVENTS_PIPE"
commit_timeout_ms = {commit_timeout_ms}

[sink.auth]
type = "key_pair"
private_key = {{ file = "key.pem" }}

[state]
dir = "/tmp/cdc-state"
"#
        )
    };

    // Equal timeouts — the shape that shipped, and the one that races.
    std::fs::write(&config_path, toml(60_000, 60_000)).expect("write config");
    let err = load(&config_path).expect_err("an equal pair must be refused");
    assert!(
        err.to_string().contains("commit_timeout_ms"),
        "unexpected: {err}"
    );

    // With headroom it loads.
    std::fs::write(&config_path, toml(45_000, 60_000)).expect("write config");
    load(&config_path).expect("a commit wait with headroom must load");
}

/// `wal_transport` reaches the connector, and its default is the streaming protocol.
///
/// The field is part of rustcdc's own `PostgresSourceConfig`, so it arrives here by
/// `#[serde(flatten)]` rather than through any code in this crate — which is exactly why
/// it is worth pinning: nothing in cdc-server would fail if a rename upstream made the
/// documented key silently inert, and the difference between the two transports is a
/// per-poll WAL re-read.
#[test]
fn postgres_wal_transport_round_trips_and_defaults_to_streaming_replication() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state_dir = dir.path().join("state");

    let default_cfg = write_postgres_config(dir.path(), "default.toml", &state_dir, "");
    let pg = expect_postgres(&default_cfg);
    assert_eq!(
        pg.wal_transport,
        rustcdc::WalTransport::StreamingReplication,
        "the default must be the protocol PostgreSQL's own subscribers use"
    );

    let peek_cfg = write_postgres_config(
        dir.path(),
        "peek.toml",
        &state_dir,
        "wal_transport = \"sql_peek\"\n",
    );
    let pg = expect_postgres(&peek_cfg);
    assert_eq!(
        pg.wal_transport,
        rustcdc::WalTransport::SqlPeek,
        "the documented fallback must actually select the fallback"
    );
}

fn write_postgres_config(
    dir: &Path,
    name: &str,
    state_dir: &Path,
    extra_source_lines: &str,
) -> AppConfig {
    let config_path = dir.join(name);
    std::fs::write(
        &config_path,
        format!(
            r#"
api_version = "v1alpha1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []
{extra_source_lines}
[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "{}"
"#,
            state_dir.display()
        ),
    )
    .expect("write config");

    // Scoped to the `load` call that needs it: a variable left set leaks into every later
    // test in the binary, which is how a test that depends on an ambient variable passes
    // locally and fails in isolation.
    load(&config_path).expect("config should load")
}

// ─────────────────────────────────────────────────────────────────────────────
// `effectively_once` is a property of the pipeline, not of `[sink]`
// ─────────────────────────────────────────────────────────────────────────────

/// One PostgreSQL source, a Kafka state backend, and whatever sinks the test needs.
///
/// Written as a real TOML document and run through the real `load()`: the rules under
/// test live in the loader, and a rule the loader never reaches is a rule no operator is
/// protected by.
fn eos_fixture(dir: &std::path::Path, contract: &str, sink: &str, extra: &str) -> PathBuf {
    let config_path: PathBuf = dir.join("cdc.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
api_version = "v1alpha1"
delivery_contract = "{contract}"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

{sink}

[state]
dir = "/tmp/cdc-state"

[state.backend]
kafka_topic = {{ brokers = "localhost:9092", topic = "cdc-state", min_replication_factor = 1, min_insync_replicas = 1, durability_profile = "development" }}
{extra}
"#
        ),
    )
    .expect("write config");
    config_path
}

const TRANSACTIONAL_DEFAULT_SINK: &str = r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-events"
delivery_mode = "transactional"
transactional_id = "cdc-eos-1"
"#;

/// A `[[sinks]]` entry is a destination, so the contract has to hold there too.
///
/// The defect: `validate_delivery_contract` read `config.sink` and nothing else, so this
/// document loaded. A `[[pipeline.routes]]` entry then sent real change events to a
/// `file_jsonl` sink that has neither a transaction nor a destination-side offset token,
/// under a contract promising both — the guarantee was lost for every routed event, and
/// nothing said so at startup or afterwards.
#[test]
fn effectively_once_rejects_a_routed_named_sink_that_cannot_honour_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = eos_fixture(
        dir.path(),
        "effectively_once",
        &format!(
            r#"{TRANSACTIONAL_DEFAULT_SINK}
[[sinks]]
name = "audit"
type = "file_jsonl"
path = "/tmp/audit.jsonl"
"#
        ),
        "\n[[pipeline.routes]]\ntable_pattern = \"public.audit\"\nsink = \"audit\"\n",
    );

    let error = load(&path)
        .expect_err("a routed file_jsonl sink cannot deliver effectively_once")
        .to_string();
    assert!(
        error.contains("sinks.audit.type='file_jsonl'"),
        "the error must name the offending sink the way the operator wrote it: {error}"
    );
}

/// Two transactional Kafka sinks are two transactions, and the checkpoint fits in neither.
///
/// `BuiltRouter::transaction_handle` deliberately yields `None` when more than one exists,
/// and a `None` handle builds a second producer that writes the checkpoint *outside* the
/// sink's transaction — at-least-once wearing the name of the stronger contract. The
/// binding's own documentation said the loader rejected this; it did not.
#[test]
fn effectively_once_rejects_a_second_transactional_kafka_sink() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = eos_fixture(
        dir.path(),
        "effectively_once",
        &format!(
            r#"{TRANSACTIONAL_DEFAULT_SINK}
[[sinks]]
name = "second"
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-second"
delivery_mode = "transactional"
transactional_id = "cdc-eos-2"
"#
        ),
        "\n[[pipeline.routes]]\ntable_pattern = \"public.second\"\nsink = \"second\"\n",
    );

    let error = load(&path)
        .expect_err("one transaction cannot span two producers")
        .to_string();
    assert!(
        error.contains("at most one transactional Kafka sink"),
        "unexpected error: {error}"
    );
    assert!(
        error.contains("sink, sinks.second"),
        "both offending sinks must be named: {error}"
    );
}

/// Fan-out cannot carry the transaction, even when every child could carry one alone.
///
/// The children are erased to `BoxedSink`, so no child's producer is reachable and
/// `BuiltSink::transaction_handle` returns `None`. The old capability test asked whether
/// *all* children were transactionally capable and answered yes, so this loaded and then
/// checkpointed outside every transaction.
#[test]
fn effectively_once_rejects_fan_out_even_when_every_child_is_transactional() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = eos_fixture(
        dir.path(),
        "effectively_once",
        r#"
[sink]
type = "fan_out"

[[sink.sinks]]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-a"
delivery_mode = "transactional"
transactional_id = "cdc-eos-a"

[[sink.sinks]]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-b"
delivery_mode = "transactional"
transactional_id = "cdc-eos-b"
"#,
        "",
    );

    let error = load(&path)
        .expect_err("a transaction cannot span fan-out children")
        .to_string();
    assert!(
        error.contains("sink.type='fan_out'"),
        "unexpected error: {error}"
    );
}

/// The documented Snowflake path must actually load.
///
/// The guide and the sink table both promise that a Snowflake sink reaches
/// `effectively_once` through the channel's offset token, with no Kafka anywhere. The old two-boolean test required a transactional barrier as well, so this
/// configuration was refused at load — reporting "missing idempotent delivery" for a sink
/// whose idempotence is the entire mechanism.
#[test]
fn effectively_once_accepts_a_snowflake_sink_with_no_kafka_transaction() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = eos_fixture(
        dir.path(),
        "effectively_once",
        r#"
[sink]
type = "snowflake"
account_url = "https://myorg-myaccount.snowflakecomputing.com"
account = "MYORG-MYACCOUNT"
user = "CDC_SVC"
database = "CDC"
schema = "PUBLIC"
pipe = "EVENTS_PIPE"
commit_timeout_ms = 30000

[sink.auth]
type = "key_pair"
private_key = { file = "key.pem" }
"#,
        "",
    );
    std::fs::write(
        dir.path().join("key.pem"),
        include_str!("../../tests/fixtures/snowflake_test_key.pem"),
    )
    .expect("write key");

    load(&path).expect("the documented Snowflake exception must load");
}

/// An Iceberg sink reaches `effectively_once` through the marker in each snapshot, with no
/// Kafka anywhere.
#[test]
fn effectively_once_accepts_an_iceberg_sink() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = eos_fixture(
        dir.path(),
        "effectively_once",
        r#"
[sink]
type = "iceberg"

[sink.catalog.rest]
uri = "http://localhost:8181"
"#,
        "",
    );

    load(&path).expect("an Iceberg sink reaches effectively_once");
}

/// A named sink in transactional mode is still a transactional sink.
///
/// The `delivery_mode`/`delivery_contract` agreement check also read only `config.sink`,
/// so a `[[sinks]]` entry could open a transaction under `at_least_once` that nothing
/// would ever couple a checkpoint to.
#[test]
fn a_transactional_named_kafka_sink_under_at_least_once_is_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = eos_fixture(
        dir.path(),
        "at_least_once",
        r#"
[sink]
type = "stdout"

[[sinks]]
name = "events"
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-events"
delivery_mode = "transactional"
transactional_id = "cdc-eos-1"
"#,
        "\n[[pipeline.routes]]\ntable_pattern = \"public.events\"\nsink = \"events\"\n",
    );

    let error = load(&path)
        .expect_err("a transactional named sink needs effectively_once")
        .to_string();
    assert!(
        error.contains("sinks.events.delivery_mode=\"transactional\""),
        "the error must name the named sink: {error}"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Literal secrets are refused wherever a sink can be configured
// ─────────────────────────────────────────────────────────────────────────────

/// A fan-out child is a sink, so its credentials follow the same rule.
///
/// The scan looked only at `[sink]` and `[[sinks]]`. A fan sink's own `type` is `"fan"`, so
/// none of the per-type checks fired for it, and its children were never visited at all —
/// a literal bearer token inside `[[sink.sinks]]` loaded cleanly.
#[test]
fn a_literal_bearer_token_in_a_fan_out_child_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = eos_fixture(
        dir.path(),
        "at_least_once",
        r#"
[sink]
type = "fan_out"

[[sink.sinks]]
type = "stdout"

[[sink.sinks]]
type = "http"
url = "https://example.com/hook"
bearer_token = "super-secret-literal-token"
"#,
        "",
    );

    let error = load(&path)
        .expect_err("a literal bearer token must be refused in a fan-out child")
        .to_string();
    assert!(
        error.contains("sink.sinks[1].bearer_token"),
        "the error must name the child that carries it: {error}"
    );
}

/// The same hole, on the credential where it costs the most.
///
/// A leaked webhook signing key does not merely expose data — it lets anyone forge events
/// *as this pipeline*, which is the one property the signature exists to provide.
#[test]
fn a_literal_webhook_signing_key_in_a_fan_out_child_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = eos_fixture(
        dir.path(),
        "at_least_once",
        r#"
[sink]
type = "fan_out"

[[sink.sinks]]
type = "stdout"

[[sink.sinks]]
type = "http"
url = "https://example.com/hook"

[sink.sinks.signing]
scheme = "hmac_sha256"
key = "whsec_bGl0ZXJhbHNlY3JldGxpdGVyYWxzZWNyZXQ="
"#,
        "",
    );

    let error = load(&path)
        .expect_err("a literal signing key must be refused in a fan-out child")
        .to_string();
    assert!(
        error.contains("sink.sinks[1].signing.key"),
        "the error must name the child that carries it: {error}"
    );
}

/// The error names the block the operator has to edit.
///
/// A fixed `sink.http.bearer_token` would report a path that does not exist in the
/// document for a literal token in the third of four named sinks.
#[test]
fn a_literal_secret_in_a_named_sink_is_reported_against_that_sink() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = eos_fixture(
        dir.path(),
        "at_least_once",
        r#"
[sink]
type = "stdout"

[[sinks]]
name = "webhook"
type = "http"
url = "https://example.com/hook"
bearer_token = "super-secret-literal-token"
"#,
        "\n[[pipeline.routes]]\ntable_pattern = \"public.x\"\nsink = \"webhook\"\n",
    );

    let error = load(&path)
        .expect_err("a literal bearer token must be refused")
        .to_string();
    assert!(
        error.contains("sinks.webhook.bearer_token"),
        "the error must name the sink by the name the operator gave it: {error}"
    );
}

#[test]
fn rejects_filter_with_unknown_operation_name() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path = dir.path().join("cdc.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
conn_timeout_secs = 10
stream_poll_interval_ms = 100
max_events_per_poll = 1000
table_include_list = []
table_exclude_list = []

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "stdout"

[state]
dir = "{}"

[[pipeline.transforms]]
name = "skip-truncates"

  [[pipeline.transforms.actions]]
  type        = "filter"
  exclude_ops = ["truncates"]
"#,
            dir.path().join("state").display()
        ),
    )
    .expect("write config");

    let err = load(&config_path)
        .expect_err("a misspelt operation must fail at load")
        .to_string();
    assert!(err.contains("skip-truncates"), "{err}");
    assert!(err.contains("unknown operation"), "{err}");
}

/// `capture_logical_messages` reaches the connector, defaults off, and is optional.
///
/// Three properties, and the middle one is the regression: the field arrives through
/// `#[serde(flatten)]` from rustcdc's own `PostgresSourceConfig`, so a field added there
/// without `#[serde(default)]` becomes **required** — every existing configuration then
/// fails to load with "missing field", which is a migration nobody was told to do for an
/// opt-in feature that defaults to false.
#[test]
fn postgres_capture_logical_messages_round_trips_and_is_optional() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state_dir = dir.path().join("state");

    let default_cfg = write_postgres_config(dir.path(), "default.toml", &state_dir, "");
    assert!(
        !expect_postgres(&default_cfg).capture_logical_messages,
        "a configuration that never mentions the key must load, with capture off: the \
         option changes what the server sends, so it is opt-in"
    );

    let on_cfg = write_postgres_config(
        dir.path(),
        "on.toml",
        &state_dir,
        "capture_logical_messages = true\n",
    );
    assert!(
        expect_postgres(&on_cfg).capture_logical_messages,
        "the documented key must actually reach the connector; nothing else in this crate \
         would notice if it went inert"
    );
}

/// `origin` reaches the connector as the documented lowercase words, defaults to `any`, and
/// a misspelling is refused rather than read as the default.
#[test]
fn postgres_origin_round_trips_and_defaults_to_any() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state_dir = dir.path().join("state");

    let default_cfg = write_postgres_config(dir.path(), "default.toml", &state_dir, "");
    assert_eq!(
        expect_postgres(&default_cfg).origin,
        rustcdc::PostgresOrigin::Any
    );
    let none = write_postgres_config(dir.path(), "none.toml", &state_dir, "origin = \"none\"\n");
    assert_eq!(expect_postgres(&none).origin, rustcdc::PostgresOrigin::None);

    let path = dir.path().join("bad.toml");
    let text = std::fs::read_to_string(dir.path().join("none.toml")).expect("read");
    std::fs::write(
        &path,
        text.replace("origin = \"none\"", "origin = \"local\""),
    )
    .expect("write");
    let err = load(&path)
        .expect_err("`local` is not an origin")
        .to_string();
    assert!(
        err.contains("source.origin: unknown variant `local`"),
        "{err}"
    );
}

/// A Kafka pipeline under `contract`, transactional when it is `effectively_once`, with
/// `runtime` appended as the `[runtime]` table.
fn checkpoint_cadence_config(contract: &str, runtime: &str) -> Result<AppConfig, String> {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path: PathBuf = dir.path().join("cdc.toml");
    let transactional = if contract == "effectively_once" {
        "delivery_mode = \"transactional\"\ntransactional_id = \"cdc-eos-1\""
    } else {
        ""
    };
    std::fs::write(
        &config_path,
        format!(
            r#"
api_version = "v1alpha1"
delivery_contract = "{contract}"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc-events"
{transactional}

[state]
dir = "/tmp/cdc-state"

[state.backend]
kafka_topic = {{ brokers = "localhost:9092", topic = "cdc-state", min_replication_factor = 1, min_insync_replicas = 1, durability_profile = "development" }}

[runtime]
{runtime}
"#
        ),
    )
    .expect("write config");
    load(&config_path).map_err(|error| error.to_string())
}

#[test]
fn the_checkpoint_interval_defaults_by_delivery_contract() {
    let at_least_once = checkpoint_cadence_config("at_least_once", "").expect("valid");
    assert_eq!(at_least_once.checkpoint_interval_ms(), 1_000);
    assert_eq!(at_least_once.runtime.checkpoint_max_events, 100_000);

    // The position is written in each Kafka transaction, so it is never held back.
    let effectively_once = checkpoint_cadence_config("effectively_once", "").expect("valid");
    assert_eq!(effectively_once.checkpoint_interval_ms(), 0);

    let per_batch =
        checkpoint_cadence_config("at_least_once", "checkpoint_interval_ms = 0").expect("valid");
    assert_eq!(per_batch.checkpoint_interval_ms(), 0);
}

#[test]
fn effectively_once_refuses_a_checkpoint_interval() {
    let error = checkpoint_cadence_config("effectively_once", "checkpoint_interval_ms = 500")
        .expect_err("an interval would commit records without their position");
    assert!(error.contains("runtime.checkpoint_interval_ms"), "{error}");

    checkpoint_cadence_config("effectively_once", "checkpoint_interval_ms = 0")
        .expect("0 is per batch, which is what effectively_once does");
    checkpoint_cadence_config("at_least_once", "checkpoint_max_events = 0")
        .expect_err("a cap of zero events is meaningless");
}

/// An Iceberg sink beside `extra` (sink keys) and `runtime` (a `[runtime]` body), written
/// to `dir/cdc.toml` with `files` beside it, then loaded.
fn load_iceberg(
    dir: &std::path::Path,
    extra: &str,
    runtime: &str,
    files: &[(&str, &str)],
) -> Result<AppConfig, crate::error::ConfigError> {
    for (name, text) in files {
        let path = dir.join(name);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("dir");
        std::fs::write(path, text).expect("write");
    }
    let config_path = dir.join("cdc.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
api_version = "v1"

[source.postgres]
host = "localhost"
user = "postgres"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "app"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"

[runtime]
{runtime}

[sink]
type = "iceberg"
{extra}

[sink.catalog.rest]
uri = "http://127.0.0.1:8181"

[state]
dir = "/tmp/cdc-state"
"#
        ),
    )
    .expect("write config");
    load(&config_path)
}

#[test]
fn a_json_schema_file_loads_relative_to_the_config_and_an_unsupported_one_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let schema = r#"{ "type": "object", "properties": { "amount": { "type": "number" } } }"#;
    let config = load_iceberg(
        dir.path(),
        "[sink.json_schemas]\n\"order.placed\" = { file = \"schemas/order-placed.json\" }",
        "",
        &[("schemas/order-placed.json", schema)],
    )
    .expect("a schema file beside the configuration loads");
    let crate::config::sink::SinkConfig::Iceberg(iceberg) = &config.sink else {
        panic!("expected an iceberg sink");
    };
    assert_eq!(iceberg.json_schemas["order.placed"], schema);

    let refused = load_iceberg(
        dir.path(),
        "[sink.json_schemas]\n\"order.placed\" = { file = \"schemas/ref.json\" }",
        "",
        &[(
            "schemas/ref.json",
            r#"{ "type": "object", "properties": { "amount": { "$ref": "https://example.com/m.json" } } }"#,
        )],
    )
    .expect_err("a $ref is refused at load");
    let message = refused.to_string();
    assert!(
        message.contains("json_schemas.\"order.placed\"") && message.contains("$ref"),
        "{message}"
    );
}

#[test]
fn table_per_source_refuses_row_shapes_delivered_as_ids() {
    let dir = tempfile::tempdir().expect("tempdir");
    let error = load_iceberg(dir.path(), "", "row_shape = \"id\"", &[])
        .expect_err("typed tables need the shape's columns");
    assert!(
        error.to_string().contains("row_shape") && error.to_string().contains("event_log"),
        "{error}"
    );
    load_iceberg(
        dir.path(),
        "layout = \"event_log\"",
        "row_shape = \"id\"",
        &[],
    )
    .expect("the event log needs no shape");
}

#[test]
fn schema_mode_is_refused_as_an_unknown_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let error = load_iceberg(dir.path(), "schema_mode = \"normalized\"", "", &[])
        .expect_err("schema_mode no longer exists");
    assert!(error.to_string().contains("sink.schema_mode"), "{error}");
}

#[test]
fn the_event_log_is_one_literal_table() {
    let dir = tempfile::tempdir().expect("tempdir");
    let error = load_iceberg(
        dir.path(),
        "layout = \"event_log\"\ntable = \"${schema}_events\"",
        "",
        &[],
    )
    .expect_err("a templated event log is refused");
    assert!(
        error.to_string().contains("event log is one table"),
        "{error}"
    );
}
