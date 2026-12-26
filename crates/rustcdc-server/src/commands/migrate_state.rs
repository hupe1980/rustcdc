use std::path::{Path, PathBuf};

use rustcdc::checkpoint::{Checkpoint, FileCheckpoint, StoredCheckpointRecord};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::cli::MigrateStateArgs;
use crate::config::{self, schema::StateBackend, schema::StateConfig};
use crate::error::{AppError, ConfigError};
use crate::state::file_lock::StateDirLock;
use crate::state::offset;

/// What was written, printed as JSON.
#[derive(Debug, Serialize)]
struct Artifact {
    kind: &'static str,
    path: PathBuf,
    sha256: String,
}

pub async fn execute(args: MigrateStateArgs, config_path: Option<&Path>) -> Result<(), AppError> {
    let config_path = config_path.ok_or(ConfigError::NoConfigFile)?;
    let state = config::load(config_path)?.state;
    let written = migrate(&state, &args.target_dir, args.overwrite).await?;
    let report = serde_json::to_string_pretty(&written)
        .map_err(|e| AppError::Other(format!("could not print the report: {e}")))?;
    println!("{report}");
    Ok(())
}

async fn migrate(
    state: &StateConfig,
    target: &Path,
    overwrite: bool,
) -> Result<Vec<Artifact>, AppError> {
    let checkpoint = match &state.offset.backend {
        StateBackend::LocalFs => None,
        StateBackend::KafkaTopic(kafka) => offset::kafka::inspect(kafka).await?,
        backend @ (StateBackend::Postgresql(_) | StateBackend::Redis(_)) => {
            offset::remote::inspect(backend).await?
        }
    };
    let schema_history = match &state.schema_history.backend {
        StateBackend::KafkaTopic(kafka) => Some(offset::kafka::read_state(kafka).await?.1),
        _ => None,
    }
    .filter(|history| !history.is_empty());
    if checkpoint.is_none() && schema_history.is_none() {
        return Err(AppError::Other(
            "[state] names no Kafka, PostgreSQL or Redis store that holds a checkpoint or a \
             schema history: there is nothing to copy. To move local state, stop the pipeline \
             and copy its directory."
                .into(),
        ));
    }

    std::fs::create_dir_all(target)?;
    // The locks a pipeline on this directory holds, on this host and on another one.
    let _process = StateDirLock::acquire(target)?;
    let _owner = offset::local_fs::acquire_state_dir(target)?;

    let checkpoint_dir = target.join("checkpoint");
    let history_path = target.join("schema_history");
    let mut existing = checkpoint_files(&checkpoint_dir)?;
    if schema_history.is_some() && history_path.exists() {
        existing.push(history_path.clone());
    }
    if let Some(path) = existing.first()
        && !overwrite
    {
        return Err(AppError::Other(format!(
            "the target already holds state: '{}'. Name another --target-dir, or pass \
             --overwrite to replace it.",
            path.display()
        )));
    }

    let mut written = Vec::new();
    if let Some(history) = schema_history {
        write_private(&history_path, &history)?;
        written.push(artifact("schema_history", history_path)?);
    }
    // Last: a directory with a checkpoint and no schema history would start.
    if let Some(record) = checkpoint {
        // The newest file is the one that loads, so none of another source may stay.
        for path in checkpoint_files(&checkpoint_dir)? {
            std::fs::remove_file(path)?;
        }
        write_checkpoint(&checkpoint_dir, &record).await?;
        for path in checkpoint_files(&checkpoint_dir)? {
            written.push(artifact("checkpoint", path)?);
        }
    }
    Ok(written)
}

/// Write `record` as a checkpoint file, and read it back the way a start does.
async fn write_checkpoint(dir: &Path, record: &StoredCheckpointRecord) -> Result<(), AppError> {
    std::fs::create_dir_all(dir)?;
    let offset = record.decode_offset()?.encode()?;
    FileCheckpoint::restore_from_record(
        dir,
        &record.source_type,
        offset.clone(),
        record.committed_event_count,
    )?;

    let file = FileCheckpoint::read_only(dir);
    let position = file
        .load()
        .await?
        .map(|loaded| loaded.encode())
        .transpose()?;
    if position != Some(offset) || file.get_committed_count().await? != record.committed_event_count
    {
        return Err(AppError::Other(format!(
            "the checkpoint written to '{}' does not read back as the one copied; do not start \
             a pipeline on it",
            dir.display()
        )));
    }
    Ok(())
}

fn checkpoint_files(dir: &Path) -> Result<Vec<PathBuf>, AppError> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        let name = path.file_name().and_then(|name| name.to_str());
        if name.is_some_and(|name| name.starts_with("checkpoint_") && name.ends_with(".json")) {
            files.push(path);
        }
    }
    Ok(files)
}

fn artifact(kind: &'static str, path: PathBuf) -> Result<Artifact, AppError> {
    let sha256 = hex::encode(Sha256::digest(std::fs::read(&path)?));
    Ok(Artifact { kind, path, sha256 })
}

/// Replace `path` durably, readable by its owner only.
fn write_private(path: &Path, bytes: &[u8]) -> Result<(), AppError> {
    use std::io::Write as _;

    let temp = path.with_extension("tmp");
    let mut file = std::fs::File::create(&temp)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&temp, path)?;
    // The rename is durable once the directory is. Windows cannot open one.
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        std::fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::DurableCheckpoint;
    use crate::state::kafka_state_tests::{config, topic};
    use rustcdc::checkpoint::PostgresOffset;
    use rustcdc::core::Offset as _;

    /// The copy resumes where the topic left off, and a directory in use or one that holds
    /// state is not written.
    #[tokio::test]
    async fn kafka_state_becomes_local_state() {
        let broker = krafka::testing::FakeBroker::start().await.expect("broker");
        let kafka = StateBackend::KafkaTopic(topic(&broker, "state"));
        let StateBackend::KafkaTopic(topic) = &kafka else {
            unreachable!()
        };
        offset::kafka::initialize(topic, false).await.expect("init");
        let source_dir = tempfile::tempdir().expect("tempdir");
        let source = config(source_dir.path(), kafka.clone(), kafka.clone());

        let target = tempfile::tempdir().expect("tempdir");
        let empty = migrate(&source, target.path(), false).await;
        assert!(empty.unwrap_err().to_string().contains("nothing to copy"));

        let mut state = crate::state::build(&source, None, DurableCheckpoint::default())
            .await
            .expect("state");
        state
            .checkpoint
            .save(&PostgresOffset::new(9, "slot"), 4)
            .await
            .expect("save");
        drop(state);

        let running = StateDirLock::acquire(target.path()).expect("lock");
        let refused = migrate(&source, target.path(), true).await.unwrap_err();
        assert!(refused.to_string().contains("Stop it first"), "{refused}");
        drop(running);

        let written = migrate(&source, target.path(), false).await.expect("copy");
        assert_eq!(written.len(), 1);
        let refused = migrate(&source, target.path(), false).await.unwrap_err();
        assert!(refused.to_string().contains("--overwrite"), "{refused}");
        migrate(&source, target.path(), true)
            .await
            .expect("replace");

        let local = config(target.path(), StateBackend::LocalFs, StateBackend::LocalFs);
        let state = crate::state::build(&local, None, DurableCheckpoint::default())
            .await
            .expect("local state");
        assert_eq!(state.checkpoint.get_committed_count().await.unwrap(), 4);
        assert_eq!(
            state
                .checkpoint
                .load()
                .await
                .unwrap()
                .unwrap()
                .encode()
                .unwrap(),
            PostgresOffset::new(9, "slot").encode().unwrap()
        );
    }
}
