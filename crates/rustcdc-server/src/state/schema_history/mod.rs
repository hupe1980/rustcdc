use std::path::Path;

use crate::config::schema::StateBackend;
use crate::error::AppError;
use crate::state::offset::kafka::KafkaStateTopic;

mod local_fs;
mod opendal;

/// Build the schema-history backend from configuration.
///
/// `checkpoint_topic` is the topic the checkpoint is in, when it is in one.
pub(super) async fn build(
    backend: &StateBackend,
    dir: &Path,
    checkpoint_topic: Option<&KafkaStateTopic>,
) -> Result<Box<dyn rustcdc::schema_history::SchemaHistory>, AppError> {
    match backend {
        StateBackend::LocalFs => {
            let schema_history = local_fs::build_schema_history(dir).await?;
            Ok(Box::new(schema_history))
        }
        StateBackend::KafkaTopic(kafka) => {
            let schema_history = match checkpoint_topic.filter(|topic| topic.serves(kafka)) {
                Some(topic) => topic.schema_history(dir).await?,
                None => {
                    let topic = KafkaStateTopic::open(kafka, None).await?;
                    topic.schema_history(dir).await?
                }
            };
            Ok(Box::new(schema_history))
        }
        StateBackend::Redis(redis_config) => {
            let op = opendal::build_redis_op(redis_config)?;
            let schema_history = opendal::build_schema_history(op, dir).await?;
            Ok(Box::new(schema_history))
        }
        StateBackend::Postgresql(pg_config) => {
            let op = opendal::build_postgresql_op(pg_config)?;
            let schema_history = opendal::build_schema_history(op, dir).await?;
            Ok(Box::new(schema_history))
        }
    }
}
