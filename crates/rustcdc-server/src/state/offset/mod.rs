use std::path::Path;

use crate::config::schema::StateBackend;
use crate::error::AppError;

use crate::state::CheckpointAgeSource;

pub(crate) mod kafka;
pub(crate) mod local_fs;
pub(crate) mod remote;

/// Build the offset (checkpoint) backend from configuration.
pub(super) async fn build(
    backend: &StateBackend,
    dir: &Path,
    sink_transaction: Option<crate::sink::KafkaTransactionHandle>,
) -> Result<
    (
        Box<dyn rustcdc::checkpoint::Checkpoint>,
        CheckpointAgeSource,
        Option<crate::state::StateLease>,
    ),
    AppError,
> {
    match backend {
        StateBackend::LocalFs => {
            let (checkpoint, age_source, owner) = local_fs::build_checkpoint(dir).await?;
            Ok((
                Box::new(checkpoint),
                age_source,
                Some(crate::state::StateLease::LocalFs(owner)),
            ))
        }
        StateBackend::KafkaTopic(kafka_config) => {
            let (checkpoint, writer) =
                kafka::build_checkpoint(dir, kafka_config, sink_transaction).await?;
            Ok((
                Box::new(checkpoint),
                CheckpointAgeSource::KafkaTopic { writer },
                // Kafka fences at the broker via the transactional id; there is no
                // lease record to release.
                None,
            ))
        }
        StateBackend::Redis(_) | StateBackend::Postgresql(_) => {
            let checkpoint = remote::RemoteCheckpoint::open(backend).await?;
            let lease = checkpoint.owner.clone();
            Ok((
                Box::new(checkpoint),
                CheckpointAgeSource::Remote(lease.clone()),
                Some(crate::state::StateLease::Remote(lease)),
            ))
        }
    }
}
