//! A fan-out child's own transforms and `runtime.transform_error_policy`, driven from the
//! configuration through `build_router` and the batch loop into real file sinks and a DLQ.

use std::path::Path;

use rustcdc::core::{Event, Operation, SourceMetadata};
use serde_json::{Value, json};

use crate::pipeline::binding::build_router;
use crate::pipeline::transform::TransformPipeline;
use crate::runtime::batch::process_batch_events;

const SECRET: &str = "4111-1111-1111-1111";

fn event(table: &str, offset: &str, after: Value) -> Event {
    Event::builder(table, Operation::Insert)
        .after(after)
        .source(SourceMetadata::new("postgres", offset, 1))
        .ts(1)
        .schema("public")
        .primary_key(["id"])
        .build()
}

fn outbox_row(offset: &str) -> Event {
    event(
        "outbox",
        offset,
        json!({
            "id": 1,
            "aggregate_id": "order-42",
            "event_type": "order_created",
            "payload": {"total": 99},
        }),
    )
}

fn lines(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).expect("json line"))
        .collect()
}

struct Run {
    dir: tempfile::TempDir,
    config: crate::config::schema::AppConfig,
}

impl Run {
    /// `body` may name `{change_log}`, `{domain}` and `{dlq}`; they become files in a
    /// fresh directory.
    fn new(body: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = |name: &str| dir.path().join(name).display().to_string();
        let body = body
            .replace("{change_log}", &path("change_log.jsonl"))
            .replace("{domain}", &path("domain.jsonl"))
            .replace("{dlq}", &path("dlq.jsonl"));
        let config = crate::lineage::test_config(&body);
        Self { dir, config }
    }

    fn file(&self, name: &str) -> Vec<Value> {
        lines(&self.dir.path().join(name))
    }

    async fn deliver(&self, events: Vec<Event>) -> Result<u64, crate::error::AppError> {
        let built = build_router(&self.config).await?;
        let mut router = built.router;
        let pipeline =
            TransformPipeline::for_run(&self.config, built.child_chains).expect("pipeline");
        let dlq = crate::dlq::DeadLetterQueue::build(&self.config.dlq)
            .await
            .expect("dlq")
            .map(tokio::sync::Mutex::new);
        let stats = process_batch_events(
            &mut router,
            events,
            &pipeline,
            1,
            100,
            16,
            5_000,
            5_000,
            dlq.as_ref(),
        )
        .await?;
        Ok(stats.prepare.dlq_events_total + stats.delivery.dlq_events_total)
    }
}

const FAN_OUT: &str = r#"
[sink]
type = "fan_out"

[[sink.sinks]]
type = "file_jsonl"
path = "{change_log}"

[[sink.sinks]]
type = "file_jsonl"
path = "{domain}"

  # The configuration guide's example, as written there.
  [[sink.sinks.transforms]]
  name = "outbox_inserts_only"
  [[sink.sinks.transforms.actions]]
  type           = "filter"
  include_tables = ["outbox"]
  include_ops    = ["insert"]

  [[sink.sinks.transforms]]
  name = "unwrap_outbox"
  [[sink.sinks.transforms.actions]]
  type  = "outbox"
  table = "outbox"
"#;

/// One pipeline, one checkpoint: the change log keeps the outbox row as captured, the
/// domain sink gets the event it carries, and a row that is no domain event reaches only
/// the change log.
#[tokio::test]
async fn fan_out_children_take_their_own_transform_chain() {
    let run = Run::new(FAN_OUT);
    run.deliver(vec![
        outbox_row("0/1"),
        event("customers", "0/2", json!({"id": 7})),
    ])
    .await
    .expect("delivered");

    let change_log = run.file("change_log.jsonl");
    let tables: Vec<&str> = change_log
        .iter()
        .map(|e| e["table"].as_str().expect("table"))
        .collect();
    assert_eq!(
        tables,
        ["outbox", "customers"],
        "the change log, as captured"
    );

    let domain = run.file("domain.jsonl");
    assert_eq!(domain.len(), 1, "only the domain event: {domain:?}");
    assert_eq!(domain[0]["table"], "order_created");
    assert_eq!(domain[0]["after"]["total"], 99);
    assert_eq!(domain[0]["primary_key"], json!(["aggregate_id"]));
}

/// A rule that fails on a row, under `dead_letter`: the row's position and the error go
/// to the DLQ, never the row, and the rows around it are delivered.
#[tokio::test]
async fn dead_letter_quarantines_a_failing_rule_and_continues() {
    let run = Run::new(
        r#"
[sink]
type = "file_jsonl"
path = "{change_log}"

[runtime]
transform_error_policy = "dead_letter"

[dlq]
enabled = true
type = "file"
path = "{dlq}"

[[pipeline.transforms]]
name = "unwrap_document"
[[pipeline.transforms.actions]]
type = "unwrap"
field = "document"
"#,
    );
    let dead = run
        .deliver(vec![
            event("orders", "0/1", json!({"id": 1, "document": {"id": 1}})),
            event("orders", "0/2", json!({"id": 2, "card": SECRET})),
            event("orders", "0/3", json!({"id": 3, "document": {"id": 3}})),
        ])
        .await
        .expect("the stream continues");
    assert_eq!(dead, 1);
    assert_eq!(run.file("change_log.jsonl").len(), 2);

    let dlq = std::fs::read_to_string(run.dir.path().join("dlq.jsonl")).expect("dlq");
    assert!(
        !dlq.contains(SECRET),
        "the row must not reach the DLQ: {dlq}"
    );
    let records = run.file("dlq.jsonl");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["stage"], "transform");
    assert_eq!(records[0]["source_offset"], "0/2");
    assert_eq!(records[0]["table"], "public.orders");
    assert_eq!(records[0]["event"], Value::Null);
}

/// A rule that is wrong for the whole table is no bad row: recording each one would empty
/// the table into the DLQ, so it stops the pipeline whatever the policy.
#[tokio::test]
async fn dead_letter_halts_on_a_rule_that_can_never_apply() {
    let run = Run::new(
        r#"
[sink]
type = "file_jsonl"
path = "{change_log}"

[runtime]
transform_error_policy = "dead_letter"

[dlq]
enabled = true
type = "file"
path = "{dlq}"

[[pipeline.transforms]]
name = "mask_everything"
[[pipeline.transforms.actions]]
type = "mask"
rules = { id = { type = "redact" } }
"#,
    );
    let error = run
        .deliver(vec![event("orders", "0/1", json!({"id": 1}))])
        .await
        .expect_err("halt");
    assert!(
        error.to_string().contains("mask_everything")
            || format!("{error:?}").contains("destroy the primary key"),
        "{error:?}"
    );
    assert!(run.file("dlq.jsonl").is_empty(), "nothing quarantined");
}

/// The same failure under `halt` stops the batch, and the DLQ is not touched.
#[tokio::test]
async fn halt_stops_on_a_failing_rule() {
    let run = Run::new(
        r#"
[sink]
type = "file_jsonl"
path = "{change_log}"

[[pipeline.transforms]]
name = "unwrap_document"
[[pipeline.transforms.actions]]
type = "unwrap"
field = "document"
"#,
    );
    let error = run
        .deliver(vec![event("orders", "0/1", json!({"id": 1}))])
        .await
        .expect_err("halt");
    assert!(error.is_transform_error(), "{error}");
}

/// A child chain that fails delivers the event to no child, and under `dead_letter` it is
/// recorded without its row.
#[tokio::test]
async fn a_failing_child_chain_is_dead_lettered_without_its_row() {
    let run = Run::new(&format!(
        "{FAN_OUT}\n[runtime]\ntransform_error_policy = \"dead_letter\"\n\n[dlq]\nenabled = true\ntype = \"file\"\npath = \"{{dlq}}\"\n"
    ));
    let broken = event(
        "outbox",
        "0/9",
        json!({"id": 9, "aggregate_id": "order-9", "event_type": "order_created", "card": SECRET}),
    );
    let dead = run
        .deliver(vec![broken, outbox_row("0/10")])
        .await
        .expect("the stream continues");
    assert_eq!(dead, 1);

    let change_log = run.file("change_log.jsonl");
    assert_eq!(
        change_log
            .iter()
            .map(|e| e["source"]["offset"].as_str().expect("offset"))
            .collect::<Vec<_>>(),
        ["0/10"],
        "no child holds an event another child's chain failed on"
    );
    assert_eq!(run.file("domain.jsonl").len(), 1);

    let dlq = std::fs::read_to_string(run.dir.path().join("dlq.jsonl")).expect("dlq");
    assert!(!dlq.contains(SECRET), "{dlq}");
    let records = run.file("dlq.jsonl");
    assert_eq!(records[0]["stage"], "transform");
    assert_eq!(records[0]["source_offset"], "0/9");
}

/// `dead_letter` with nowhere to put the record is refused before anything runs.
#[test]
fn dead_letter_requires_a_dlq() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("cdc.toml");
    std::fs::write(
        &path,
        format!(
            r#"api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc_user"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "app"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"

[source.postgres.transport]
mode = "plaintext"

[state]
dir = "{}"

[sink]
type = "stdout"

[runtime]
transform_error_policy = "dead_letter"
"#,
            dir.path().display()
        ),
    )
    .expect("write");
    let error = crate::config::load(&path).expect_err("refused");
    let message = error.to_string();
    assert!(
        message.contains("transform_error_policy") && message.contains("[dlq]"),
        "{message}"
    );
}

/// A never-matched rule in a child chain is reported with the child it belongs to.
#[tokio::test]
async fn child_chain_unmatched_rules_are_reported_with_the_child() {
    let run = Run::new(
        r#"
[sink]
type = "fan_out"

[[sink.sinks]]
type = "file_jsonl"
path = "{change_log}"

[[sink.sinks]]
type = "file_jsonl"
path = "{domain}"

  [[sink.sinks.transforms]]
  name = "redact"
  [[sink.sinks.transforms.actions]]
  type = "mask"
    [sink.sinks.transforms.actions.rules]
    e_mail = { type = "redact" }
"#,
    );
    let built = build_router(&run.config).await.expect("router");
    let mut router = built.router;
    let pipeline = TransformPipeline::for_run(&run.config, built.child_chains).expect("pipeline");
    process_batch_events(
        &mut router,
        vec![event("users", "0/1", json!({"id": 1, "email": "a@b.c"}))],
        &pipeline,
        1,
        100,
        16,
        5_000,
        5_000,
        None,
    )
    .await
    .expect("delivered");
    let unmatched = pipeline.unmatched_rules();
    assert_eq!(unmatched.len(), 1, "{unmatched:?}");
    assert!(
        unmatched[0].transform.starts_with("sink.sinks[1]/redact/"),
        "{}",
        unmatched[0].transform
    );
    assert_eq!(unmatched[0].rule, "e_mail");
}

const TABLES: &str = r#"
[incremental_snapshot]
tables = ["public.orders", "public.customers"]
"#;

async fn preflight(body: &str) -> Result<(), crate::error::AppError> {
    let broker = krafka::testing::FakeBroker::start()
        .await
        .expect("fake broker");
    broker.create_topic("cdc.public.orders", 1);
    let run = Run::new(&format!(
        "{TABLES}\n{}",
        body.replace("{brokers}", &broker.bootstrap_servers())
    ));
    let mut router = build_router(&run.config).await?.router;
    let result = crate::pipeline::router::preflight_check(&mut router).await;
    rustcdc::sink::SinkAdapter::close(&mut router).await.ok();
    result
}

/// A table the pipeline's transforms drop never reaches a sink, so the sink must not
/// demand a topic for it at startup.
#[tokio::test]
async fn pipeline_filter_narrows_preflight_tables() {
    let kafka = r#"
[sink]
type = "kafka"
brokers = "{brokers}"
topic = "cdc.${schema}.${table}"
"#;
    let error = preflight(kafka)
        .await
        .expect_err("without a filter, customers needs its topic");
    assert!(
        error.to_string().contains("cdc.public.customers"),
        "{error}"
    );

    preflight(&format!(
        "{kafka}\n[[pipeline.transforms]]\nname = \"orders_only\"\n[[pipeline.transforms.actions]]\ntype = \"filter\"\ninclude_tables = [\"orders\"]\n"
    ))
    .await
    .expect("only orders reaches the sink");
}

/// A fan-out child preflights what its own chain lets through.
#[tokio::test]
async fn a_child_preflights_only_the_tables_its_chain_lets_through() {
    preflight(
        r#"
[sink]
type = "fan_out"

[[sink.sinks]]
type = "stdout"

[[sink.sinks]]
type = "kafka"
brokers = "{brokers}"
topic = "cdc.${schema}.${table}"

  [[sink.sinks.transforms]]
  name = "orders_only"
  [[sink.sinks.transforms.actions]]
  type = "filter"
  include_tables = ["orders"]
"#,
    )
    .await
    .expect("the Kafka child is sent orders only");
}

/// Lineage names a chained child's outputs from what its chain delivered: the routed
/// topic, nothing for a row it dropped, and no column claim through it.
#[tokio::test]
async fn lineage_names_a_child_output_through_its_chain() {
    let run = Run::new(
        r#"
[sink]
type = "fan_out"

[[sink.sinks]]
type = "kafka"
brokers = "localhost:9092"
topic = "cdc.${table}"

[[sink.sinks]]
type = "kafka"
brokers = "localhost:9092"
topic = "domain.${table}"

  [[sink.sinks.transforms]]
  name = "orders_only"
  [[sink.sinks.transforms.actions]]
  type = "filter"
  include_tables = ["orders"]

  [[sink.sinks.transforms]]
  name = "rename"
  [[sink.sinks.transforms.actions]]
  type = "route"
  table = "orders_v2"

[lineage]
job = "orders-cdc"
url = "https://lineage.example.com"
"#,
    );
    let (lineage, _recorder) = crate::lineage::recording(&run.config);
    let pipeline = TransformPipeline::for_run(&run.config, Vec::new())
        .expect("pipeline")
        .with_lineage(Some(lineage.clone()));

    // The Kafka children are never sent anything: only the lineage path is under test,
    // so the router is a stand-in that accepts every event.
    let mut router = crate::pipeline::router::single(
        crate::sink::build_binding(
            &crate::config::schema::SinkConfig::Stdout(Default::default()),
            &crate::sink::SinkBuildContext::new(1 << 20),
        )
        .await
        .expect("stdout"),
    );
    let stats = process_batch_events(
        &mut router,
        vec![
            event("orders", "0/1", json!({"id": 1})),
            event("customers", "0/2", json!({"id": 2})),
        ],
        &pipeline,
        1,
        100,
        16,
        5_000,
        5_000,
        None,
    )
    .await
    .expect("delivered");
    lineage.observe(stats.lineage_flows);

    let snapshot = lineage.snapshot();
    let mut flows: Vec<(String, String, String)> = snapshot["flows"]
        .as_array()
        .expect("flows")
        .iter()
        .map(|flow| {
            (
                flow["source"]["name"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
                flow["destination"]["name"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
                flow["column_lineage"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
            )
        })
        .collect();
    flows.sort();
    let routes: Vec<(&str, &str)> = flows
        .iter()
        .map(|(source, destination, _)| (source.as_str(), destination.as_str()))
        .collect();
    assert_eq!(
        routes,
        [
            ("app.public.customers", "cdc.customers"),
            ("app.public.orders", "cdc.orders"),
            ("app.public.orders", "domain.orders_v2"),
        ],
        "{snapshot:#}"
    );
}
