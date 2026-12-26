use std::io::Read as _;
use std::path::Path;

use rustcdc::core::Event;
use rustcdc::sink::SinkAdapter as _;

use crate::config::schema::{RuntimeTuningConfig, SinkConfig};
use crate::pipeline::transform::TransformPipeline;
use crate::runtime::batch;
use crate::{cli::ReplayArgs, config, error::AppError, sink};

pub async fn execute(args: ReplayArgs, config_path: Option<&Path>) -> Result<(), AppError> {
    let configured = config_path.map(config::load).transpose()?;
    let (mut sink_config, runtime) = match configured {
        Some(config) if args.stdout => (SinkConfig::Stdout(Default::default()), config.runtime),
        Some(config) => (config.sink, config.runtime),
        None if args.stdout => (
            SinkConfig::Stdout(Default::default()),
            RuntimeTuningConfig::default(),
        ),
        None => {
            return Err(AppError::Other(
                "replay delivers to [sink] of a configuration: name it with --config-file, or \
                 pass --stdout to print the events"
                    .into(),
            ));
        }
    };
    refuse_own_output(&sink_config, &args.event_file)?;
    let skip_before = args
        .skip_before_offset
        .as_deref()
        .map(|raw| {
            postgres_position(raw).ok_or_else(|| {
                AppError::Other(format!(
                    "--skip-before-offset '{raw}' is not a PostgreSQL position such as A/1B2C3D4E"
                ))
            })
        })
        .transpose()?;

    // A pipeline may be writing with this very configuration.
    super::use_own_writer(&mut sink_config, "replay");
    let mut sink = crate::pipeline::router::single(
        sink::build_binding(
            &sink_config,
            &sink::SinkBuildContext::new(runtime.max_event_bytes),
        )
        .await?,
    );
    // The configuration's transforms are not applied. Every file replay reads — a
    // `file_jsonl` sink's output, a DLQ's events, a `stdout` capture — holds events that
    // already went through them, and a second pass hashes a hashed column again.
    let transforms = TransformPipeline::from_config(Default::default(), Vec::new())?;

    let unreadable = |error: std::io::Error| {
        AppError::Other(format!(
            "could not read the replay file {}: {error}",
            args.event_file.display()
        ))
    };
    let file = std::fs::File::open(&args.event_file).map_err(unreadable)?;
    let length = file.metadata().map_err(unreadable)?.len();
    if let Some(limit) = args.max_file_bytes
        && length > limit
    {
        return Err(AppError::Other(format!(
            "replay file {} is {length} bytes and exceeds --max-file-bytes {limit}",
            args.event_file.display(),
        )));
    }
    // What is appended while this runs is not part of it: it may be this command's own output.
    let mut reader = std::io::BufReader::new(file.take(length));

    let limit = args.limit.unwrap_or(usize::MAX);
    let mut replayed = 0usize;
    let mut skipped = 0usize;
    while replayed < limit {
        let mut events = read_replay_event_batch(
            &mut reader,
            &args.event_file,
            args.max_line_bytes,
            runtime.max_buffer_size.max(1).min(limit - replayed),
        )?;
        if events.is_empty() {
            break;
        }
        if let Some(threshold) = skip_before {
            let read = events.len();
            events = events_from(events, threshold)?;
            skipped += read - events.len();
            if events.is_empty() {
                continue;
            }
        }
        let stats =
            batch::process_batch_without_checkpoint(&mut sink, &events, &transforms, &runtime)
                .await?;
        replayed = replayed.saturating_add(stats.delivery.send.count as usize);
    }

    sink.close().await?;
    tracing::info!(replayed, skipped, "replay complete");
    Ok(())
}

/// Refuse a sink that appends to the file being read: it would only double it.
fn refuse_own_output(sink: &SinkConfig, event_file: &Path) -> Result<(), AppError> {
    let same = |path: &Path| match (path.canonicalize(), event_file.canonicalize()) {
        (Ok(sink), Ok(file)) => sink == file,
        _ => false,
    };
    match sink {
        SinkConfig::FileJsonl(file) if same(&file.path) => Err(AppError::Other(format!(
            "the sink writes to {}, the file to replay. Name another file, or another \
             configuration.",
            event_file.display()
        ))),
        SinkConfig::Fan(fan) => fan
            .sinks
            .iter()
            .try_for_each(|child| refuse_own_output(&child.sink, event_file)),
        _ => Ok(()),
    }
}

/// The events at or after `threshold`. An event whose offset cannot be compared with it is
/// refused, not kept: keeping it would deliver a duplicate nobody hears about.
fn events_from(events: Vec<Event>, threshold: u64) -> Result<Vec<Event>, AppError> {
    let mut kept = Vec::with_capacity(events.len());
    for event in events {
        let position = postgres_position(&event.source.offset).ok_or_else(|| {
            AppError::Other(format!(
                "--skip-before-offset compares PostgreSQL positions, and an event of {} has \
                 the offset '{}'. Cut the file instead.",
                event.qualified_table_name(),
                event.source.offset,
            ))
        })?;
        if position >= threshold {
            kept.push(event);
        }
    }
    Ok(kept)
}

/// The number behind an LSN, `A/B` in hexadecimal.
fn postgres_position(lsn: &str) -> Option<u64> {
    let (high, low) = lsn.trim().split_once('/')?;
    let high = u32::from_str_radix(high, 16).ok()?;
    let low = u32::from_str_radix(low, 16).ok()?;
    Some((u64::from(high) << 32) | u64::from(low))
}

fn read_replay_event_batch(
    reader: &mut impl std::io::BufRead,
    replay_file: &Path,
    max_line_bytes: usize,
    batch_limit: usize,
) -> Result<Vec<rustcdc::core::Event>, AppError> {
    let mut events = Vec::with_capacity(batch_limit);
    let mut line = String::new();

    while events.len() < batch_limit {
        line.clear();
        let read = reader.read_line(&mut line).map_err(|e| {
            AppError::Other(format!(
                "failed while reading replay file {}: {e}",
                replay_file.display()
            ))
        })?;

        if read == 0 {
            break;
        }

        if read > max_line_bytes {
            return Err(AppError::Other(format!(
                "replay line exceeds --max-line-bytes {} (observed {} bytes)",
                max_line_bytes, read
            )));
        }

        let line = line.trim();
        if line.is_empty() || line.starts_with("//") {
            continue;
        }

        let event: rustcdc::core::Event = serde_json::from_str(line).map_err(|e| {
            AppError::Other(format!("failed to parse event line: {e}\n  line: {line}"))
        })?;
        events.push(event);
    }

    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustcdc::core::{Operation, SourceMetadata};
    use serde_json::json;
    use std::io::Write as _;
    use std::path::PathBuf;
    use tempfile::tempdir;

    fn args(event_file: PathBuf) -> ReplayArgs {
        ReplayArgs {
            event_file,
            stdout: false,
            limit: None,
            max_file_bytes: Some(10 * 1024 * 1024),
            max_line_bytes: 1024 * 1024,
            skip_before_offset: None,
        }
    }

    fn sample_event(offset: String, ts: u64) -> Event {
        Event::builder("users", Operation::Insert)
            .after(json!({"id": ts, "name": "replay"}))
            .source(SourceMetadata::new("postgres", offset, ts))
            .ts(ts)
            .schema("public")
            .primary_key(["id"])
            .build()
    }

    fn write_replay_file(path: &Path, events: &[Event]) {
        let mut file = std::fs::File::create(path).expect("create replay file");
        for event in events {
            let line = serde_json::to_string(event).expect("serialize event");
            writeln!(&mut file, "{line}").expect("write replay line");
        }
    }

    fn write_file_jsonl_replay_config(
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
replication_slot_name = "rustcdc_slot"
publication_name = "rustcdc_pub"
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

        std::fs::write(path, config).expect("write file_jsonl replay config");
    }

    /// Every file replay reads holds events the transforms already shaped. A second pass
    /// would hash a hashed column again, or, as here, fail a strict rename whose source
    /// field the first pass already moved.
    #[tokio::test]
    async fn replay_does_not_transform_again() {
        let dir = tempdir().expect("tempdir");
        let config_path = dir.path().join("cdc.toml");
        let state_dir = dir.path().join("state");
        let output_path = dir.path().join("replay-output.jsonl");
        std::fs::create_dir_all(&state_dir).expect("create state dir");
        write_file_jsonl_replay_config(&config_path, &state_dir, &output_path, 1024 * 1024);
        let mut config = std::fs::read_to_string(&config_path).expect("config");
        config.push_str(
            r#"
[[pipeline.transforms]]
name = "rename"
[[pipeline.transforms.actions]]
type = "field_mapping"
rename = [["name", "full_name"]]
strict = true
"#,
        );
        std::fs::write(&config_path, config).expect("config");

        let shaped = Event::builder("users", Operation::Insert)
            .after(json!({"id": 1, "full_name": "already renamed"}))
            .source(SourceMetadata::new("postgres", "0/1", 1))
            .ts(1)
            .schema("public")
            .primary_key(["id"])
            .build();
        let replay_file = dir.path().join("replay.jsonl");
        write_replay_file(&replay_file, std::slice::from_ref(&shaped));

        execute(args(replay_file), Some(&config_path))
            .await
            .expect("the recorded event is delivered as recorded");

        let delivered = std::fs::read_to_string(&output_path).expect("output");
        let delivered: Event =
            serde_json::from_str(delivered.lines().next().expect("one line")).expect("event");
        assert_eq!(delivered.after, shaped.after);
    }

    #[tokio::test]
    async fn replay_command_enforces_runtime_max_event_bytes() {
        let dir = tempdir().expect("tempdir");
        let config_path = dir.path().join("cdc.toml");
        let state_dir = dir.path().join("state");
        let output_path = dir.path().join("replay-output.jsonl");
        std::fs::create_dir_all(&state_dir).expect("create state dir");
        write_file_jsonl_replay_config(&config_path, &state_dir, &output_path, 16);

        let replay_file = dir.path().join("replay.jsonl");
        write_replay_file(
            &replay_file,
            &[sample_event("0/TOO-LARGE".to_string(), 101)],
        );

        let err = execute(args(replay_file), Some(&config_path))
            .await
            .expect_err("oversized replay event must fail closed");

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

        let replay_file = dir.path().join("events.jsonl");
        write_replay_file(&replay_file, &[sample_event("0/1".to_string(), 1)]);
        execute(args(replay_file), Some(&config_path))
            .await
            .expect("replay");

        live.begin_checkpoint_barrier().await.expect("begin");
        live.send(&sample_event("0/2".to_string(), 2))
            .await
            .expect("the live pipeline is not fenced");
        live.commit_checkpoint_barrier().await.expect("commit");
        live.close().await.expect("close");
    }

    /// A file the sink appends to is never read to its end.
    #[tokio::test]
    async fn a_file_is_not_replayed_into_itself() {
        let dir = tempdir().expect("tempdir");
        let config_path = dir.path().join("cdc.toml");
        let events = dir.path().join("events.jsonl");
        write_file_jsonl_replay_config(&config_path, dir.path(), &events, 1024 * 1024);
        write_replay_file(&events, &[sample_event("0/1".to_string(), 1)]);

        let outcome = execute(
            ReplayArgs {
                limit: Some(50),
                ..args(events.clone())
            },
            Some(&config_path),
        )
        .await;
        let lines = std::fs::read_to_string(&events)
            .expect("events")
            .lines()
            .count();
        assert_eq!(lines, 1, "{outcome:?}");
        assert!(outcome.is_err());
    }

    /// An event the threshold cannot be compared with is not silently delivered again.
    #[tokio::test]
    async fn an_offset_that_cannot_be_compared_is_refused() {
        let dir = tempdir().expect("tempdir");
        let config_path = dir.path().join("cdc.toml");
        let output = dir.path().join("out.jsonl");
        write_file_jsonl_replay_config(&config_path, dir.path(), &output, 1024 * 1024);
        let events = dir.path().join("events.jsonl");
        let before = sample_event("0/F".to_string(), 1);
        let after = sample_event("0/11".to_string(), 2);
        let foreign = sample_event("mysql-bin.000001:4".to_string(), 3);

        write_replay_file(&events, &[before.clone(), after.clone()]);
        execute(
            ReplayArgs {
                skip_before_offset: Some("0/10".to_string()),
                ..args(events.clone())
            },
            Some(&config_path),
        )
        .await
        .expect("positions");
        let delivered = || {
            std::fs::read_to_string(&output)
                .expect("output")
                .lines()
                .count()
        };
        assert_eq!(delivered(), 1);

        write_replay_file(&events, &[after, foreign]);
        let error = execute(
            ReplayArgs {
                skip_before_offset: Some("0/10".to_string()),
                ..args(events.clone())
            },
            Some(&config_path),
        )
        .await
        .expect_err("a MySQL position is no PostgreSQL one");
        assert!(error.to_string().contains("mysql-bin.000001:4"), "{error}");
        assert_eq!(delivered(), 1);
    }
}
