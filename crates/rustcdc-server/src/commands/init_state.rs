use std::path::Path;

use crate::cli::InitStateArgs;
use crate::config::{self, schema::StateBackend};
use crate::error::{AppError, ConfigError};

pub async fn execute(args: InitStateArgs, config_path: Option<&Path>) -> Result<(), AppError> {
    let config_path = config_path.ok_or(ConfigError::NoConfigFile)?;
    let config = config::load(config_path)?;

    let backend = &config.state.offset.backend;
    if matches!(
        backend,
        StateBackend::Redis(_) | StateBackend::Postgresql(_)
    ) {
        if args.force {
            return Err(AppError::Other("init-state never resets a remote checkpoint. Use a new namespace for a new pipeline.".into()));
        }
        crate::state::offset::remote::initialize(backend).await?;
        println!(
            "Initialized empty checkpoint state. Run the pipeline with the same configuration."
        );
        return Ok(());
    }

    let StateBackend::KafkaTopic(kafka_state) = &config.state.offset.backend else {
        return Err(AppError::Other(
            "init-state requires a kafka_topic, postgresql or redis checkpoint backend".to_string(),
        ));
    };

    crate::state::initialize_kafka_topic_state(kafka_state, args.force).await?;

    println!(
        "initialized kafka_topic state artifacts in topic '{}' (force={})",
        kafka_state.topic, args.force
    );

    Ok(())
}
