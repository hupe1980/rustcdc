//! Loader tests for **sink** configuration.
//!
//! Split from `loader_tests.rs`, which passed the per-file line budget
//! `tests/architecture.rs` enforces. The seam is by concern rather than by size: these
//! exercise how a *sink* is configured — Kafka topic templates, delete tombstones, record
//! headers, Standard Webhooks signing — while `loader_tests.rs` keeps the document-level
//! rules: api_version, migrations, secrets, typo detection, source drivers.
//!
//! Every test here writes a real TOML document and runs the real `load()`, for the same
//! reason as its sibling: a rule that only the struct-level `validate()` knows about, and
//! that `load()` never reaches, is a rule no operator is protected by.

use std::path::{Path, PathBuf};

use super::load;

// ─────────────────────────────────────────────────────────────────────────────
// Kafka topic templates
// ─────────────────────────────────────────────────────────────────────────────

/// One PostgreSQL source plus whatever sink section the test needs.
///
/// The topic-template rules are enforced by the real `load()`, so these write real
/// documents rather than constructing an `AppConfig` by hand — a rule that only the
/// struct-level `validate()` knows about, and that `load()` never reaches, is a rule no
/// operator is protected by.
fn topic_fixture(dir: &Path, sink: &str) -> PathBuf {
    topic_fixture_with(dir, sink, "")
}

fn topic_fixture_with(dir: &Path, sink: &str, extra: &str) -> PathBuf {
    let state_dir = dir.join("state");
    let config_path = dir.join("cdc.toml");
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

{sink}

[state]
dir = "{}"
{extra}
"#,
            state_dir.display()
        ),
    )
    .expect("write config");
    config_path
}

#[test]
fn kafka_batches_default_below_the_broker_limit_and_respect_an_explicit_cap() {
    let dir = tempfile::tempdir().unwrap();
    for (setting, expected) in [("", 1_000_000), ("batch_size = 16384", 16384)] {
        let path = topic_fixture(
            dir.path(),
            &format!(
                r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.events"
{setting}
"#
            ),
        );
        let cfg = load(&path).unwrap();
        let crate::config::schema::SinkConfig::Kafka(kafka) = cfg.sink else {
            panic!("expected Kafka");
        };
        assert_eq!(kafka.batch_size, expected);
        assert_eq!(
            kafka.compression,
            crate::config::sink::KafkaCompression::Lz4
        );
    }
}

#[test]
fn kafka_batch_target_must_fit_the_producer_buffer_offline() {
    let dir = tempfile::tempdir().unwrap();
    let limit = 32 * 1024 * 1024;
    for size in [0, limit, limit + 1] {
        let path = topic_fixture(
            dir.path(),
            &format!(
                r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.events"
batch_size = {size}
"#
            ),
        );
        assert_eq!(load(&path).is_ok(), size == limit, "batch_size = {size}");
    }
}

#[test]
fn a_topic_template_loads_and_survives_the_round_trip() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.${schema}.${table}"
"#,
    );

    let cfg = load(&path).expect("a templated topic is valid configuration");
    let crate::config::schema::SinkConfig::Kafka(kafka) = &cfg.sink else {
        panic!("expected a kafka sink");
    };
    assert_eq!(kafka.topic, "cdc.${schema}.${table}");
    assert!(kafka.topic_template().expect("parses").is_templated());
    // The default policy is the conservative one.
    assert_eq!(
        kafka.topic_naming.invalid_characters,
        crate::topic::InvalidCharacterPolicy::Reject
    );
}

/// The proposal's own test plan: an unknown placeholder must fail at config load, not at
/// send time. `${db}` is the near-miss an operator arriving from Debezium writes.
#[test]
fn an_unknown_placeholder_is_rejected_at_config_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.${db}.${table}"
"#,
    );

    let error = load(&path).expect_err("unknown placeholder").to_string();
    assert!(error.contains("${db}"), "{error}");
    assert!(error.contains("${schema}"), "{error}");
}

#[test]
fn a_topic_with_characters_kafka_forbids_is_rejected_at_config_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc events"
"#,
    );

    let error = load(&path).expect_err("space in a topic name").to_string();
    assert!(error.contains("not legal"), "{error}");
}

#[test]
fn the_replacement_character_is_validated_at_config_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.${schema}.${table}"

[sink.topic_naming]
invalid_characters = "replace"
replacement = "."
"#,
    );

    let error = load(&path).expect_err("dot replacement").to_string();
    assert!(error.contains("replacement"), "{error}");
}

/// The gap the draft proposal missed entirely: a registry-backed codec derives its
/// subject from the topic *string*, and the codec is built once. A template plus the
/// default `topic_name` strategy would register every schema under the literal
/// `cdc.${schema}.${table}-value`.
#[test]
fn a_templated_topic_with_a_topic_derived_subject_strategy_is_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.${schema}.${table}"

[sink.codec]
type = "avro_confluent"

[sink.codec.registry]
url = "http://localhost:8081"
"#,
    );

    let error = load(&path).expect_err("topic_name strategy").to_string();
    assert!(error.contains("subject_name_strategy"), "{error}");
    assert!(error.contains("record_name"), "{error}");
}

#[test]
fn a_templated_topic_is_accepted_with_the_record_name_subject_strategy() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.${schema}.${table}"

[sink.codec]
type = "avro_confluent"

[sink.codec.registry]
url = "http://localhost:8081"
allow_insecure = true
subject_name_strategy = "record_name"
"#,
    );

    load(&path).expect("record_name names no subject from the topic");
}

/// A **literal** topic keeps the Confluent default, because the subject it derives is a
/// real one. The check must not over-reach.
#[test]
fn a_literal_topic_still_accepts_the_default_subject_strategy() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.events"

[sink.codec]
type = "avro_confluent"

[sink.codec.registry]
url = "http://localhost:8081"
allow_insecure = true
"#,
    );

    load(&path).expect("a literal topic is a subject");
}

/// A `[[sinks]]` Kafka entry goes through `KafkaSinkConfig::validate` like the default sink,
/// so timeouts, compression levels and topic templates hold for every sink, not only `[sink]`.
#[test]
fn a_named_kafka_sink_is_validated_like_the_default_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture_with(
        dir.path(),
        r#"
[sink]
type = "stdout"
"#,
        r#"
[[sinks]]
name = "warehouse"
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.${db}.${table}"

[[pipeline.routes]]
table_pattern = "public.*"
sink = "warehouse"
"#,
    );

    let error = load(&path)
        .expect_err("named sink must be validated")
        .to_string();
    assert!(error.contains("${db}"), "{error}");
    assert!(error.contains("sinks.warehouse"), "{error}");
}

/// Fan-out children were in the same blind spot.
#[test]
fn a_fan_out_kafka_child_is_validated_like_the_default_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "fan_out"

[[sink.sinks]]
type = "stdout"

[[sink.sinks]]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.${db}.${table}"
"#,
    );

    let error = load(&path)
        .expect_err("fan-out child must be validated")
        .to_string();
    assert!(error.contains("${db}"), "{error}");
    assert!(error.contains("sink.sinks[1]"), "{error}");
}

// ─────────────────────────────────────────────────────────────────────────────
// Delete tombstones
// ─────────────────────────────────────────────────────────────────────────────

/// The default is what most deployments get, so it is asserted through the real loader
/// rather than read off the struct: a `#[serde(default)]` pointing at the wrong function
/// would still compile.
#[test]
fn tombstones_on_delete_defaults_to_on() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.events"
"#,
    );

    let cfg = load(&path).expect("config should load");
    let crate::config::schema::SinkConfig::Kafka(kafka) = &cfg.sink else {
        panic!("expected a kafka sink");
    };
    assert!(
        kafka.tombstones_on_delete,
        "the default must match Debezium's tombstones.on.delete"
    );
}

#[test]
fn tombstones_on_delete_can_be_turned_off_in_config() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.events"
tombstones_on_delete = false
"#,
    );

    let cfg = load(&path).expect("config should load");
    let crate::config::schema::SinkConfig::Kafka(kafka) = &cfg.sink else {
        panic!("expected a kafka sink");
    };
    assert!(!kafka.tombstones_on_delete);
}

/// `reject_unknown_config_keys` diffs the parsed config against the raw document, so a
/// field that fails to round-trip turns every config that sets it into a load error.
#[test]
fn tombstones_on_delete_survives_the_unknown_key_round_trip() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture_with(
        dir.path(),
        r#"
[sink]
type = "stdout"
"#,
        r#"
[[sinks]]
name = "warehouse"
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.events"
tombstones_on_delete = false

[[pipeline.routes]]
table_pattern = "public.*"
sink = "warehouse"
"#,
    );

    let cfg = load(&path).expect("a named sink may set it too");
    let crate::config::schema::SinkConfig::Kafka(kafka) = &cfg.sinks[0].sink else {
        panic!("expected a kafka sink");
    };
    assert!(!kafka.tombstones_on_delete);
}

// ─────────────────────────────────────────────────────────────────────────────
// Record headers
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn record_headers_defaults_to_cdc() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.events"
"#,
    );

    let cfg = load(&path).expect("config should load");
    let crate::config::schema::SinkConfig::Kafka(kafka) = &cfg.sink else {
        panic!("expected a kafka sink");
    };
    assert_eq!(
        kafka.record_headers,
        crate::config::sink::KafkaRecordHeaders::Cdc
    );
}

#[test]
fn record_headers_can_be_turned_off_in_config() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.events"
record_headers = "none"
"#,
    );

    let cfg = load(&path).expect("config should load");
    let crate::config::schema::SinkConfig::Kafka(kafka) = &cfg.sink else {
        panic!("expected a kafka sink");
    };
    assert_eq!(
        kafka.record_headers,
        crate::config::sink::KafkaRecordHeaders::None
    );
}

/// The reason for the name. `sink.http.headers` is a map of user-supplied request headers
/// whose values `redaction.rs` redacts, and both sink configs flatten into `sink.*`.
/// Sharing the name would put two unrelated meanings at one config path.
#[test]
fn the_kafka_record_header_setting_does_not_collide_with_http_request_headers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "http"
url = "https://example.com/cdc"

[sink.headers]
authorization = "Bearer not-a-real-token"
x-tenant = "acme"
"#,
    );

    let cfg = load(&path).expect("config should load");
    let json = serde_json::to_string(&cfg).expect("serialize");
    let rendered = crate::redaction::redact_secrets(&json);
    assert!(
        !rendered.contains("not-a-real-token") && !rendered.contains("acme"),
        "an http header value must be redacted: {rendered}"
    );
    assert!(rendered.contains("x-tenant"), "its name stays: {rendered}");
}

// ─────────────────────────────────────────────────────────────────────────────
// Standard Webhooks signing
// ─────────────────────────────────────────────────────────────────────────────

/// A signing key written as a literal is a signing key in the config file, in the
/// `/status` snapshot, and in whatever backs them up — and a leaked signing key lets
/// anyone forge events *as this pipeline*.
#[test]
fn a_literal_signing_key_is_rejected_at_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "http"
url = "https://example.com/cdc"

[sink.signing]
scheme = "hmac_sha256"
key = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
"#,
    );

    let error = load(&path).expect_err("a literal signing key").to_string();
    assert!(error.contains("sink.signing.key is a secret"), "{error}");
}

#[test]
fn a_literal_rotating_signing_key_is_rejected_too() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "http"
url = "https://example.com/cdc"

[sink.signing]
scheme = "hmac_sha256"
key = { env = "CDC_TEST_SOURCE_PASSWORD" }
previous_keys = ["whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"]
"#,
    );

    let error = load(&path).expect_err("a literal rotating key").to_string();
    assert!(error.contains("previous_keys"), "{error}");
}

/// A key that cannot be parsed must fail at startup, not become a request every receiver
/// rejects while this side reports success.
#[test]
fn an_unparseable_signing_key_fails_at_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    // `CDC_TEST_SOURCE_PASSWORD` is "test-only-not-a-real-credential" — not base64, and
    // therefore not a usable HMAC secret.
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "http"
url = "https://example.com/cdc"

[sink.signing]
scheme = "ed25519"
key = { env = "CDC_TEST_SOURCE_PASSWORD" }
"#,
    );

    let error = load(&path)
        .expect_err("not a valid ed25519 seed")
        .to_string();
    assert!(error.contains("sink.http.signing.key"), "{error}");
}

/// The URL policy holds for every sink, not only the default `[sink]`: a named entry or a fan-out
/// child sends to a plaintext endpoint just as well.
#[test]
fn a_named_http_sink_is_validated_like_the_default_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture_with(
        dir.path(),
        r#"
[sink]
type = "stdout"
"#,
        r#"
[[sinks]]
name = "webhook"
type = "http"
url = "http://example.com/cdc"

[[pipeline.routes]]
table_pattern = "public.*"
sink = "webhook"
"#,
    );

    let error = load(&path)
        .expect_err("named http sink must be validated")
        .to_string();
    assert!(error.contains("https"), "{error}");
    assert!(error.contains("sinks.webhook"), "{error}");
}

#[test]
fn a_fan_out_http_child_is_validated_like_the_default_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "fan_out"

[[sink.sinks]]
type = "stdout"

[[sink.sinks]]
type = "http"
url = "http://not-localhost.example.com/cdc"
"#,
    );

    let error = load(&path)
        .expect_err("fan-out http child must be validated")
        .to_string();
    assert!(error.contains("https"), "{error}");
    assert!(error.contains("sink.sinks[1]"), "{error}");
}

#[test]
fn a_deferred_signing_key_loads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "http"
url = "https://example.com/cdc"

[sink.signing]
scheme = "hmac_sha256"
key = { env = "CDC_TEST_WEBHOOK_SIGNING_KEY" }
"#,
    );

    let cfg = load(&path).expect("a deferred signing key is the supported form");

    let crate::config::schema::SinkConfig::Http(http) = &cfg.sink else {
        panic!("expected an http sink");
    };
    let signing = http.signing.as_ref().expect("signing configured");
    assert_eq!(
        signing.scheme,
        crate::webhook::WebhookSignatureScheme::HmacSha256
    );
    assert!(signing.previous_keys.is_empty());
}

/// `/status` serves a config snapshot to any holder of a *read*-scoped admin token, so a
/// signing key reaching it would be readable by someone who should not be able to forge
/// events. `SecretString` redacts on `Serialize`, but that is a property of a type three
/// crates away — asserted here against the real snapshot rather than reasoned about.
#[test]
fn signing_keys_never_reach_the_config_snapshot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        r#"
[sink]
type = "http"
url = "https://example.com/cdc"

[sink.signing]
scheme = "ed25519"
key = { env = "CDC_TEST_WEBHOOK_ACTIVE" }
previous_keys = [{ env = "CDC_TEST_WEBHOOK_PREVIOUS" }]
"#,
    );

    let active = env!("CDC_TEST_WEBHOOK_ACTIVE");
    let previous = env!("CDC_TEST_WEBHOOK_PREVIOUS");

    let cfg = load(&path).expect("config should load");
    let json = serde_json::to_string(&cfg).expect("serialize");
    let rendered = crate::redaction::redact_secrets(&json);

    for key in [active, previous] {
        assert!(
            !rendered.contains(key),
            "a signing key must never appear in the config snapshot: {rendered}"
        );
    }
    // The rotating key is inside a `Vec`, which is the case a per-field redaction rule
    // would miss — it is redacted because `SecretString` itself refuses to serialise, not
    // because anything enumerated the path.
    assert!(
        !rendered.contains("cHJldmlvdXMta2V5"),
        "the rotating key must be redacted inside the array too: {rendered}"
    );
    // The scheme is topology, not a secret, and an operator reading `/status` needs it.
    assert!(rendered.contains("ed25519"), "{rendered}");
}

// ─────────────────────────────────────────────────────────────────────────────
// The debezium_json codec
// ─────────────────────────────────────────────────────────────────────────────

const DEBEZIUM_SINK: &str = r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "dbz.${schema}.${table}"

[sink.codec]
type = "debezium_json"
"#;

fn debezium_error(sink: &str, extra: &str) -> String {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture_with(dir.path(), sink, extra);
    load(&path)
        .expect_err("the configuration must be rejected")
        .to_string()
}

#[test]
fn debezium_json_loads_with_debeziums_defaults_and_the_sources_database() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = load(&topic_fixture(dir.path(), DEBEZIUM_SINK)).expect("loads");
    let crate::config::schema::SinkConfig::Kafka(kafka) = &cfg.sink else {
        panic!("expected a kafka sink");
    };
    let Some(crate::config::codec::CodecConfig::DebeziumJson(codec)) = &kafka.codec else {
        panic!("expected the debezium_json codec");
    };
    assert_eq!(codec.database.as_deref(), Some("mydb"), "source.db");
    assert_eq!(codec.name, "rustcdc");
    assert_eq!(
        codec.decimal_handling_mode,
        crate::config::codec::DebeziumDecimalHandlingMode::String
    );
}

/// Debezium's own default, `precise`, needs the schema this format omits.
#[test]
fn debezium_json_rejects_a_decimal_mode_it_does_not_reproduce() {
    let error = debezium_error(
        &format!("{DEBEZIUM_SINK}decimal_handling_mode = \"precise\"\n"),
        "",
    );
    assert!(error.contains("precise"), "{error}");
}

/// The other modes are fixed to Debezium's defaults; setting one is an error, not ignored.
#[test]
fn debezium_json_rejects_a_mode_it_does_not_offer() {
    let error = debezium_error(
        &format!("{DEBEZIUM_SINK}time_precision_mode = \"connect\"\n"),
        "",
    );
    assert!(error.contains("time_precision_mode"), "{error}");
}

#[test]
fn debezium_json_rejects_row_shapes_delivered_as_ids() {
    let error = debezium_error(DEBEZIUM_SINK, "\n[runtime]\nrow_shape = \"id\"\n");
    assert!(error.contains("runtime.row_shape"), "{error}");
}

#[test]
fn debezium_json_rejects_a_transform_that_rewrites_rows() {
    let error = debezium_error(
        DEBEZIUM_SINK,
        r#"
[[pipeline.transforms]]
name = "lift"
[[pipeline.transforms.actions]]
type = "unwrap"
field = "payload"
"#,
    );
    assert!(error.contains("\"lift\""), "{error}");
}

/// A filter only drops whole events, so the rows that remain keep their shape.
#[test]
fn debezium_json_accepts_a_filter() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture_with(
        dir.path(),
        DEBEZIUM_SINK,
        r#"
[[pipeline.transforms]]
name = "no-ddl"
[[pipeline.transforms.actions]]
type = "filter"
exclude_ops = ["schema_change"]
"#,
    );
    load(&path).expect("a filter keeps every row's shape");
}

/// The type mappings are Debezium's PostgreSQL connector's; a MySQL row would be mistyped.
#[test]
#[cfg(feature = "mysql")]
fn debezium_json_rejects_a_source_other_than_postgresql() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("cdc.toml");
    std::fs::write(
        &path,
        format!(
            r#"
api_version = "v1"

[source.mysql]
host = "db.internal"
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "mydb"
server_id = 101
{DEBEZIUM_SINK}
[state]
dir = "{}"
"#,
            dir.path().join("state").display()
        ),
    )
    .expect("write config");
    let error = load(&path).expect_err("must be rejected").to_string();
    assert!(error.contains("requires a PostgreSQL source"), "{error}");
}

/// Loopback is loopback however it is spelled: `url` renders an IPv6 host with its brackets, so
/// comparing the host string with `"::1"` is not enough.
#[test]
fn an_ipv6_loopback_http_sink_url_is_accepted_like_the_ipv4_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    for url in ["http://127.0.0.1:8080/cdc", "http://[::1]:8080/cdc"] {
        let path = topic_fixture(
            dir.path(),
            &format!("[sink]\ntype = \"http\"\nurl = \"{url}\"\n"),
        );
        load(&path).unwrap_or_else(|e| panic!("{url} is loopback: {e}"));
    }
    let path = topic_fixture(
        dir.path(),
        "[sink]\ntype = \"http\"\nurl = \"http://example.com/cdc\"\n",
    );
    let error = load(&path)
        .expect_err("plaintext to a remote host stays refused")
        .to_string();
    assert_eq!(
        error.matches("invalid configuration").count(),
        1,
        "one prefix, not one per layer: {error}"
    );
}

/// A named HTTP sink's URL error names the sink as the operator wrote it, not the default
/// sink's `sink.http.url`. The relabelling strips a `sink.http.` prefix, so it must see the
/// message before it is wrapped in "invalid configuration: ".
#[test]
fn a_named_http_sink_url_error_names_the_named_sink() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture_with(
        dir.path(),
        "[sink]\ntype = \"stdout\"\n",
        r#"
[[sinks]]
name = "hooks"
type = "http"
url = "http://example.com/cdc"

[[pipeline.routes]]
table_pattern = "public.*"
sink = "hooks"
"#,
    );
    let error = load(&path)
        .expect_err("plaintext to a remote host")
        .to_string();
    assert!(error.contains("sinks.hooks.http.url"), "{error}");
}

/// A Zerobus endpoint is loopback only when it parses as a URL naming loopback. A
/// scheme-less `localhost:50051` is refused, naming the scheme to write, rather than reaching
/// the client with TLS off.
#[test]
fn a_zerobus_endpoint_is_loopback_only_as_a_url() {
    let config = |endpoint: &str| -> crate::config::sink::ZerobusSinkConfig {
        serde_json::from_value(serde_json::json!({
            "endpoint": endpoint,
            "unity_catalog_url": "http://127.0.0.1:8080",
            "table": "main.cdc.events",
            "auth": { "type": "no_auth" },
        }))
        .expect("zerobus config")
    };
    for endpoint in [
        "http://127.0.0.1:50051",
        "http://[::1]:50051",
        "http://localhost:50051",
    ] {
        config(endpoint)
            .validate()
            .unwrap_or_else(|e| panic!("{endpoint} is loopback: {e}"));
    }
    for endpoint in ["localhost:50051", "http://zerobus.example.com"] {
        let error = config(endpoint).validate().expect_err(endpoint);
        assert!(error.contains("must use https://"), "{endpoint}: {error}");
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Registry credentials
// ─────────────────────────────────────────────────────────────────────────────

/// A Kafka sink with a Protobuf registry codec whose `[sink.codec.registry]` body is `registry`.
fn registry_fixture(dir: &Path, registry: &str) -> PathBuf {
    topic_fixture(
        dir,
        &format!(
            r#"
[sink]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.orders"

[sink.codec]
type = "protobuf_confluent"

[sink.codec.registry]
{registry}
"#
        ),
    )
}

const OIDC: &str = r#"
[sink.codec.registry.oidc]
token_endpoint = "https://idp.example.com/oauth2/token"
client_id = "rustcdc"
client_secret = { env = "CDC_TEST_SOURCE_PASSWORD" }
"#;

fn registry_load_error(registry: &str) -> String {
    let dir = tempfile::tempdir().expect("tempdir");
    load(&registry_fixture(dir.path(), registry))
        .expect_err(registry)
        .to_string()
}

#[test]
fn an_oidc_registry_loads_with_https_and_routing_ids() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = registry_fixture(
        dir.path(),
        &format!(
            "url = \"https://psrc-1.eu-central-1.aws.confluent.cloud\"\n\
             logical_cluster = \"lsrc-x1y2\"\nidentity_pool = \"pool-AbC\"\n{OIDC}"
        ),
    );
    load(&path).expect("an https [oidc] registry with routing ids loads");
}

#[test]
fn an_oidc_registry_requires_https() {
    let error = registry_load_error(&format!(
        "url = \"http://registry.internal:8081\"\nallow_insecure = true\n{OIDC}"
    ));
    assert!(
        error.contains("registry.url") && error.contains("must use https://"),
        "{error}"
    );
}

#[test]
fn an_http_token_endpoint_is_refused_on_any_host() {
    for host in ["idp.example.com", "127.0.0.1:8080"] {
        let error = registry_load_error(&format!(
            "url = \"https://registry.example.com\"\n{}",
            OIDC.replace(
                "https://idp.example.com/oauth2/token",
                &format!("http://{host}/token")
            )
        ));
        assert!(error.contains("token_endpoint"), "{host}: {error}");
    }
}

#[test]
fn a_routing_identifier_outside_the_allowlist_is_refused() {
    for key in ["logical_cluster", "identity_pool"] {
        let error = registry_load_error(&format!(
            "url = \"https://registry.example.com\"\n{key} = \"x-1\\r\\nX-Evil: 1\"\n{OIDC}"
        ));
        assert!(error.contains(key), "{key}: {error}");
        assert!(!error.contains("X-Evil"), "{key} echoes the value: {error}");
    }
}

#[test]
fn two_credentials_on_one_registry_are_refused() {
    let error = registry_load_error(&format!(
        "url = \"https://registry.example.com\"\ntoken = {{ env = \"CDC_TEST_SOURCE_PASSWORD\" }}\n{OIDC}"
    ));
    assert!(error.contains("more than one credential"), "{error}");
}

#[test]
fn a_literal_password_on_a_registry_is_refused() {
    let error = registry_load_error(
        "url = \"https://registry.example.com\"\nusername = \"svc\"\npassword = \"hunter2\"",
    );
    assert!(error.contains("password is a secret"), "{error}");
    assert!(!error.contains("hunter2"), "{error}");
}

#[test]
fn a_reserved_oidc_form_parameter_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    load(&registry_fixture(
        dir.path(),
        &format!(
            "url = \"https://registry.example.com\"\n{OIDC}\n\
             [sink.codec.registry.oidc.form_parameters]\naudience = \"x\"\n"
        ),
    ))
    .expect("an ordinary form parameter loads");
    for key in ["client_secret", "scope", "grant_type", "assertion"] {
        let error = registry_load_error(&format!(
            "url = \"https://registry.example.com\"\n{OIDC}\n\
             [sink.codec.registry.oidc.form_parameters]\n{key} = \"x\"\n"
        ));
        assert!(
            error.contains(&format!("oidc.form_parameters.{key} is set by the client")),
            "{key}: {error}"
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Rules that must hold at load, not when the destination is first opened
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn dead_letter_settings_are_checked_at_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sink = "[sink]\ntype = \"stdout\"\n";
    for (dlq, named) in [
        (
            "type = \"file\"\npath = \"dlq.jsonl\"\nmax_bytes = 0",
            "dlq.max_bytes",
        ),
        (
            "type = \"kafka\"\nbrokers = \"b:9092\"\ntopic = \"not a topic\"",
            "dlq.topic",
        ),
        (
            "type = \"sqs\"\nqueue_url = \"http://sqs.eu-central-1.amazonaws.com/1/q\"",
            "dlq.queue_url",
        ),
        (
            "type = \"kafka\"\nbrokers = \"b:9092\"\ntopic = \"dlq\"\n\
             [dlq.security]\nprotocol = \"sasl_ssl\"",
            "dlq.security.sasl",
        ),
    ] {
        let path = topic_fixture_with(dir.path(), sink, &format!("[dlq]\nenabled = true\n{dlq}"));
        let error = load(&path).expect_err(named).to_string();
        assert!(error.contains(named), "{named}: {error}");
        assert!(!error.contains("sink.kafka"), "wrong table: {error}");
    }
}

#[test]
fn snowflake_and_zerobus_settings_are_checked_at_load_wherever_they_sit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let snowflake = "type = \"snowflake\"\naccount_url = \"http://acme.snowflakecomputing.com\"\n\
                     account = \"A\"\nuser = \"U\"\ndatabase = \"D\"\nschema = \"S\"\npipe = \"P\"\n\
                     auth = { type = \"programmatic_access_token\", token = { env = \"CDC_LOADER_TEST_BEARER\" } }\n";
    let zerobus = "type = \"zerobus\"\nendpoint = \"https://z.example.com\"\n\
                   unity_catalog_url = \"https://w.example.com\"\ntable = \"events\"\n\
                   auth = { type = \"oauth\", client_id = \"c\", client_secret = { env = \"CDC_LOADER_TEST_BEARER\" } }\n";
    for (body, key) in [(snowflake, "account_url"), (zerobus, "table")] {
        for (document, prefix) in [
            (format!("[sink]\n{body}"), "sink."),
            (
                format!(
                    "[sink]\ntype = \"stdout\"\n\n[[sinks]]\nname = \"dw\"\n{body}\n\
                     [[pipeline.routes]]\ntable_pattern = \"*\"\nsink = \"dw\"\n"
                ),
                "sinks.dw.",
            ),
            (
                format!("[sink]\ntype = \"fan_out\"\n\n[[sink.sinks]]\n{body}"),
                "sink.sinks[0].",
            ),
        ] {
            let path = topic_fixture(dir.path(), &document);
            let error = load(&path).expect_err(key).to_string();
            assert!(
                error.contains(prefix) && error.contains(&format!("{key} ")),
                "{prefix}{key}: {error}"
            );
        }
    }
}

/// A transactional producer inside a fan-out opens a transaction no checkpoint is coupled
/// to, exactly like one at the top level.
#[test]
fn a_transactional_fan_out_child_is_refused_like_a_top_level_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = topic_fixture(
        dir.path(),
        "[sink]\ntype = \"fan_out\"\n\n[[sink.sinks]]\ntype = \"stdout\"\n\n[[sink.sinks]]\n\
         type = \"kafka\"\nbrokers = \"b:9092\"\ntopic = \"t\"\n\
         delivery_mode = \"transactional\"\ntransactional_id = \"x\"\n",
    );
    let error = load(&path).expect_err("must be refused").to_string();
    assert!(error.contains("sink.sinks[1].delivery_mode"), "{error}");
    assert!(
        error.contains("at_least_once_idempotent") && !error.contains("effectively_once"),
        "names the setting that works, not a contract that refuses fan-out: {error}"
    );
}

#[test]
fn scram_mechanisms_are_spelled_as_documented() {
    let dir = tempfile::tempdir().expect("tempdir");
    let document = |mechanism: &str| {
        format!(
            "[sink]\ntype = \"kafka\"\nbrokers = \"b:9093\"\ntopic = \"t\"\n\n\
             [sink.security]\nprotocol = \"sasl_ssl\"\n\n[sink.security.sasl]\n\
             mechanism = \"{mechanism}\"\nusername = \"u\"\n\
             password = {{ env = \"CDC_LOADER_TEST_BEARER\" }}\n"
        )
    };
    for mechanism in ["scram_sha_256", "scram_sha_512"] {
        load(&topic_fixture(dir.path(), &document(mechanism)))
            .unwrap_or_else(|e| panic!("{mechanism}: {e}"));
    }
    let error = load(&topic_fixture(dir.path(), &document("scram-sha-512")))
        .expect_err("one spelling")
        .to_string();
    assert!(
        error.contains("`scram_sha_512`"),
        "names the right one: {error}"
    );
}
