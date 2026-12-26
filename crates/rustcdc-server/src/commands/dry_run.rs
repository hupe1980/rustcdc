use rustcdc::core::{Event, Operation, SourceMetadata};
use serde_json::json;
use std::path::Path;

use crate::pipeline::{binding::build_router, transform};
use crate::{
    cli::DryRunArgs,
    config::{self, AppConfig},
    error::AppError,
};
use rustcdc::sink::SinkAdapter;

use crate::runtime::batch;

pub async fn execute(args: DryRunArgs, config_path: Option<&Path>) -> Result<(), AppError> {
    let config_path = config_path.ok_or(crate::error::ConfigError::NoConfigFile)?;

    dry_run_pipeline(config::load(config_path)?, args.event_count).await
}

async fn dry_run_pipeline(mut app_config: AppConfig, event_limit: usize) -> Result<(), AppError> {
    let named = app_config.sinks.iter_mut().map(|named| &mut named.sink);
    for sink in std::iter::once(&mut app_config.sink).chain(named) {
        super::use_own_writer(sink, "dry-run");
    }
    let mut sink = build_router(&app_config).await?.router;
    let transform_pipeline = transform::TransformPipeline::from_config(
        app_config.pipeline.transform_runtime.clone(),
        app_config.pipeline.transforms.clone(),
    )?;

    tracing::info!(event_limit, "dry-run starting (synthetic events)");

    let events: Vec<Event> = (0..event_limit).map(synthetic_event).collect();
    let stats = batch::process_batch_without_checkpoint(
        &mut sink,
        &events,
        &transform_pipeline,
        &app_config.runtime,
    )
    .await?;

    let events_seen = stats.delivery.send.count;
    sink.close().await?;
    tracing::info!(events_seen, "dry-run complete");
    Ok(())
}

fn synthetic_event(idx: usize) -> Event {
    let row_id = idx as i64 + 1;
    let now_ms = jiff::Timestamp::now().as_millisecond().max(0) as u64;

    Event::builder("dry_run_events", Operation::Insert)
        .after(json!({
            "id": row_id,
            "name": format!("dry-run-{row_id}"),
        }))
        .source(SourceMetadata::new(
            "dry-run",
            format!("synthetic-{row_id}"),
            now_ms,
        ))
        .ts(now_ms)
        .schema("public")
        .primary_key(["id"])
        .build()
}

#[cfg(test)]
mod tests {
    use super::execute;
    use crate::cli::DryRunArgs;
    use std::path::Path;
    use tempfile::tempdir;

    fn write_file_jsonl_dry_run_config(
        path: &Path,
        state_dir: &Path,
        output_path: &Path,
        max_event_bytes: usize,
    ) {
        let config = format!(
            r#"api_version = "v1"

[source.postgres]
host = "localhost"
port = 5432
user = "cdc"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "cdc"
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
type = "file_jsonl"
path = "{}"

[state]
dir = "{}"

[runtime]
max_event_bytes = {}
"#,
            output_path.display(),
            state_dir.display(),
            max_event_bytes,
        );

        std::fs::write(path, config).expect("write file_jsonl dry-run config");
    }

    #[tokio::test]
    async fn dry_run_enforces_runtime_max_event_bytes() {
        let dir = tempdir().expect("tempdir");
        let config_path = dir.path().join("cdc.toml");
        let state_dir = dir.path().join("state");
        let output_path = dir.path().join("dry-run-output.jsonl");
        std::fs::create_dir_all(&state_dir).expect("create state dir");

        write_file_jsonl_dry_run_config(&config_path, &state_dir, &output_path, 16);

        let err = execute(DryRunArgs { event_count: 1 }, Some(&config_path))
            .await
            .expect_err("oversized dry-run event must fail closed");

        assert!(
            err.to_string().contains("runtime.max_event_bytes"),
            "unexpected error: {err}"
        );
    }

    /// The pipeline of this configuration may be running while the command is used.
    #[tokio::test]
    async fn a_running_pipeline_keeps_its_transactional_id() {
        use rustcdc::sink::SinkAdapter as _;

        let broker = krafka::testing::FakeBroker::start().await.expect("broker");
        broker.create_topic("data", 1);
        let dir = tempdir().expect("tempdir");
        let config_path = dir.path().join("cdc.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"api_version = "v1"
delivery_contract = "effectively_once"

[source.postgres]
host = "localhost"
user = "cdc"
password = {{ env = "CDC_TEST_SOURCE_PASSWORD" }}
database = "cdc"
replication_slot_name = "slot"
publication_name = "pub"

[source.postgres.transport]
mode = "plaintext"

[sink]
type = "kafka"
brokers = "{brokers}"
topic = "data"
delivery_mode = "transactional"
transactional_id = "cdc-live"

[state.offset]
dir = "{state}"
[state.offset.backend.kafka_topic]
brokers = "{brokers}"
topic = "state"
"#,
                brokers = broker.bootstrap_servers(),
                state = dir.path().join("state").display(),
            ),
        )
        .expect("config");
        let config = crate::config::load(&config_path).expect("config loads");
        let mut live = crate::pipeline::binding::build_router(&config)
            .await
            .expect("the live sink")
            .router;

        execute(DryRunArgs { event_count: 1 }, Some(&config_path))
            .await
            .expect("dry-run");

        live.begin_checkpoint_barrier().await.expect("begin");
        live.send(&super::synthetic_event(1))
            .await
            .expect("the live pipeline is not fenced");
        live.commit_checkpoint_barrier().await.expect("commit");
        live.close().await.expect("close");
    }
}
