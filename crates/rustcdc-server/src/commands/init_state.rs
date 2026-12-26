use std::path::Path;

use crate::cli::InitStateArgs;
use crate::config::{self, schema::StateBackend, schema::StateConfig};
use crate::error::{AppError, ConfigError};
use crate::state::offset;

pub async fn execute(args: InitStateArgs, config_path: Option<&Path>) -> Result<(), AppError> {
    let config_path = config_path.ok_or(ConfigError::NoConfigFile)?;
    initialize(&config::load(config_path)?.state, args.force).await
}

/// Seed every store of the configuration that needs it: each Kafka topic once, and a remote
/// checkpoint.
async fn initialize(state: &StateConfig, force: bool) -> Result<(), AppError> {
    let checkpoint = &state.offset.backend;
    let remote = matches!(
        checkpoint,
        StateBackend::Redis(_) | StateBackend::Postgresql(_)
    );
    if remote && force {
        return Err(AppError::Other(
            "init-state never resets a remote checkpoint. Use a new namespace for a new pipeline."
                .into(),
        ));
    }

    let mut topics = Vec::new();
    for backend in [checkpoint, &state.schema_history.backend] {
        if let StateBackend::KafkaTopic(kafka) = backend
            && !topics
                .iter()
                .any(|known| offset::kafka::same_topic(known, kafka))
        {
            topics.push(kafka.clone());
        }
    }
    if topics.is_empty() && !remote {
        return Err(AppError::Other(
            "init-state is for kafka_topic, postgresql and redis state. The local_fs backend \
             needs no initialization."
                .to_string(),
        ));
    }

    let mut seeded = false;
    for kafka in &topics {
        let topic = &kafka.topic;
        if offset::kafka::initialize(kafka, force).await? {
            seeded = true;
            println!("Initialized empty state in the Kafka topic '{topic}'.");
        } else {
            println!("Kept the state the Kafka topic '{topic}' already holds.");
        }
    }
    if remote {
        offset::remote::initialize(checkpoint).await?;
        println!("Initialized empty checkpoint state.");
    } else if !seeded {
        return Err(AppError::Other(
            "every state topic already holds state records; nothing was initialized. \
             --force replaces them, and the pipeline then starts from the beginning."
                .to_string(),
        ));
    }
    println!("Run the pipeline with the same configuration.");
    Ok(())
}
