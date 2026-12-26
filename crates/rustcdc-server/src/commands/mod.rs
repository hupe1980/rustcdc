mod doctor;
mod dry_run;
mod init;
mod init_state;
mod inspect_checkpoint;
mod migrate_state;
mod replay;
pub(crate) mod run;

/// A minimal valid `AppConfig`, for tests outside this module that need a real one
/// rather than a hand-written JSON fixture (see `crate::redaction`).
#[cfg(test)]
pub(crate) use run::tests::minimal_config as minimal_config_for_tests;
mod snapshot;
pub(crate) mod status;
mod test;
mod validate_config;
mod webhook_keygen;

use std::path::Path;

use crate::config::{CONFIG_SCHEMA, schema::SinkConfig};
use crate::{cli::Command, error::AppError};

/// Make `sink` write as `command` and not as the pipeline.
///
/// A sink that keeps a writer's position in the destination knows the writer by a name. Under the
/// pipeline's name this command would stop a running one (Kafka and Snowflake fence the older
/// writer) or have its rows taken for the pipeline's (Iceberg). The name is new for every run, so
/// no run is taken for an earlier one either.
fn use_own_writer(sink: &mut SinkConfig, command: &str) {
    let own = |name: &str| format!("{name}-{command}-{}", uuid::Uuid::new_v4().simple());
    match sink {
        SinkConfig::Kafka(kafka) => {
            kafka.transactional_id = kafka.transactional_id.as_deref().map(own)
        }
        SinkConfig::Iceberg(iceberg) => {
            iceberg.writer_id = Some(own(iceberg.writer_id.as_deref().unwrap_or("rustcdc")));
        }
        SinkConfig::Snowflake(snowflake) => snowflake.channel = own(&snowflake.channel),
        SinkConfig::Fan(fan) => {
            for child in &mut fan.sinks {
                use_own_writer(&mut child.sink, command);
            }
        }
        SinkConfig::Stdout(_)
        | SinkConfig::FileJsonl(_)
        | SinkConfig::Http(_)
        | SinkConfig::Zerobus(_) => {}
    }
}

/// Runs `command` and returns the process's exit code.
pub async fn dispatch(command: Command, config_path: Option<&Path>) -> Result<i32, AppError> {
    match command {
        Command::Test(args) => return test::execute(&args, config_path),
        Command::Init(args) => init::execute(args).await,
        Command::ConfigSchema => {
            use std::io::Write;
            std::io::stdout().lock().write_all(CONFIG_SCHEMA)?;
            Ok(())
        }
        Command::Run(args) => run::execute(args, config_path).await,
        Command::ValidateConfig(args) => validate_config::execute(args, config_path).await,
        Command::Doctor { check } => doctor::execute(check, config_path).await,
        Command::Status(args) => status::execute(args).await,
        Command::DryRun(args) => dry_run::execute(args, config_path).await,
        Command::MigrateState(args) => migrate_state::execute(args, config_path).await,
        Command::InitState(args) => init_state::execute(args, config_path).await,
        Command::InspectCheckpoint(args) => inspect_checkpoint::execute(args, config_path).await,
        Command::Replay(args) => replay::execute(args, config_path).await,
        Command::Snapshot(args) => snapshot::execute(args).await,
        Command::WebhookKeygen(args) => webhook_keygen::execute(args).await,
    }
    .map(|()| 0)
}
