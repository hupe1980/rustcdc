use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use rustcdc::checkpoint::Checkpoint;
use rustcdc::core::{Offset, Result as RtResult};
use rustcdc::schema_history::{DDLEvent, SchemaHistory, SchemaHistoryRetention, TableSchema};

use crate::config::schema::StateConfig;
use crate::error::AppError;

pub(crate) mod file_lock;
pub(crate) mod metrics;
pub(crate) mod offset;
pub(crate) mod remote_lease;
mod schema_history;

// ─────────────────────────────────────────────────────────────────────────────
// Newtype wrappers — delegate Box<dyn Trait> through the rustcdc traits so
// RuntimeState can be passed to CdcRuntime without generic type parameters.
// ─────────────────────────────────────────────────────────────────────────────

pub(crate) struct CheckpointBox {
    pub(crate) inner: Box<dyn Checkpoint>,
    durable: DurableCheckpoint,
}

#[async_trait]
impl Checkpoint for CheckpointBox {
    fn ensure_active(&self) -> rustcdc::core::Result<()> {
        self.inner.ensure_active()
    }

    async fn save(&mut self, offset: &dyn Offset, committed_event_count: u64) -> RtResult<()> {
        self.inner.save(offset, committed_event_count).await?;
        self.durable.set(committed_event_count);
        Ok(())
    }

    async fn load(&self) -> RtResult<Option<Box<dyn Offset>>> {
        self.inner.load().await
    }

    async fn get_committed_count(&self) -> RtResult<u64> {
        self.inner.get_committed_count().await
    }

    fn awaits_external_commit(&self) -> bool {
        self.inner.awaits_external_commit()
    }

    async fn external_commit_succeeded(&mut self) -> RtResult<()> {
        self.inner.external_commit_succeeded().await
    }
}

/// The committed event count of the checkpoint the state backend last made durable.
///
/// The count is monotone across restarts — the runtime seeds it from the store — so it
/// names one durable checkpoint. A sink whose destination keeps its own position (the
/// Snowflake offset token) records its progress relative to it: "`n` events after
/// checkpoint `K`" is a position a restart from `K` reproduces exactly, which an event's own
/// source offset is not.
#[derive(Debug, Clone, Default)]
pub struct DurableCheckpoint(Arc<std::sync::atomic::AtomicU64>);

impl DurableCheckpoint {
    pub fn get(&self) -> u64 {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn set(&self, committed_event_count: u64) {
        self.0
            .store(committed_event_count, std::sync::atomic::Ordering::Release);
    }
}

pub(crate) struct SchemaHistoryBox(pub(crate) Box<dyn SchemaHistory>);

#[async_trait]
impl SchemaHistory for SchemaHistoryBox {
    async fn record_ddl(&mut self, ddl_id: &str, ddl: DDLEvent) -> RtResult<u32> {
        self.0.record_ddl(ddl_id, ddl).await
    }

    async fn get_schema_at_version(
        &self,
        table: &str,
        version: u32,
    ) -> RtResult<Option<TableSchema>> {
        self.0.get_schema_at_version(table, version).await
    }

    async fn get_schema_at_timestamp(&self, table: &str, ts: u64) -> RtResult<Option<TableSchema>> {
        self.0.get_schema_at_timestamp(table, ts).await
    }

    async fn latest_schema(&self, table: &str) -> RtResult<Option<TableSchema>> {
        self.0.latest_schema(table).await
    }

    async fn apply_retention(&mut self, retention: SchemaHistoryRetention) -> RtResult<usize> {
        self.0.apply_retention(retention).await
    }
}

pub(crate) use metrics::{
    kafka_topic_state_bootstrap_seeded_total, kafka_topic_state_corruption_detected_total,
    opendal_state_write_failures_total,
};

/// Callers must call `cdc init-state` first; after that this function always
/// succeeds or returns a descriptive error.
pub(crate) async fn initialize_kafka_topic_state(
    config: &crate::config::schema::KafkaTopicStateConfig,
    force: bool,
) -> Result<(), AppError> {
    offset::kafka::initialize(config, force).await
}

// ─────────────────────────────────────────────────────────────────────────────
// Core types
// ─────────────────────────────────────────────────────────────────────────────

/// Non-generic runtime state. Checkpoint and schema-history are wrapped in
/// newtype adapters (`CheckpointBox`/`SchemaHistoryBox`) that implement the
/// respective rustcdc traits, so `CdcRuntime` can accept them without any
/// generic parameters at the call site.
pub(crate) struct RuntimeState {
    pub(crate) checkpoint: CheckpointBox,
    pub(crate) schema_history: SchemaHistoryBox,
    pub(crate) checkpoint_age_source: CheckpointAgeSource,
    /// Owner lease, for the backends that hold a releasable one.
    ///
    /// `kafka_topic` is the exception: it fences at the broker by producer epoch, so there
    /// is no record to release.
    pub(crate) state_lease: Option<StateLease>,
}

/// A state-directory or remote-store lease this process holds.
///
/// One type so shutdown has one thing to release. The two backends fence very differently
/// — an atomic store mutation versus a file in the state directory — but the contract they
/// present is identical by design: acquire-or-refuse at startup, re-assert before durable
/// writes, release on a clean exit so a successor need not wait out the TTL.
#[derive(Clone)]
pub(crate) enum StateLease {
    /// `redis` / `postgresql`, conditional on the acquisition token.
    Remote(std::sync::Arc<offset::remote::Owner>),
    /// `local_fs`, held as a file beside the checkpoint.
    LocalFs(std::sync::Arc<offset::local_fs::OwnedStateDir>),
}

impl StateLease {
    /// Give up the lease, best-effort.
    ///
    /// The TTL is what makes the lease *correct*; this only spares a successor from waiting
    /// it out. That matters in practice: under `strategy: Recreate` the replacement starts
    /// the moment this process exits, and without the release it would refuse to start for
    /// a full TTL.
    pub(crate) async fn release(&self) {
        match self {
            Self::Remote(lease) => lease.release().await,
            Self::LocalFs(owner) => owner.release(),
        }
    }
}

/// Source of checkpoint freshness metrics, resolved at build time.
#[derive(Clone)]
pub(crate) enum CheckpointAgeSource {
    Remote(Arc<offset::remote::Owner>),
    LocalFs {
        checkpoint_dir: PathBuf,
        schema_history_path: PathBuf,
    },
    KafkaTopic {
        writer: Arc<offset::kafka::KafkaTopicStateWriter>,
    },
}

impl CheckpointAgeSource {
    pub(crate) async fn checkpoint_age_seconds(&self) -> Option<f64> {
        match self {
            Self::Remote(owner) => owner.age(),
            Self::LocalFs {
                checkpoint_dir,
                schema_history_path,
            } => offset::local_fs::age_seconds(checkpoint_dir, schema_history_path),
            Self::KafkaTopic { writer } => writer.checkpoint_age_seconds().await,
        }
    }

    pub(crate) fn backend_name(&self) -> &'static str {
        match self {
            Self::Remote(owner) => owner.backend_name(),
            Self::LocalFs { .. } => "local_fs",
            Self::KafkaTopic { .. } => "kafka_topic",
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Build
// ─────────────────────────────────────────────────────────────────────────────

/// Build both offset and schema-history backends from configuration.
/// Build the runtime's state backends.
///
/// `sink_transaction` is a share in the Kafka sink's transaction, when there is one. The
/// `kafka_topic` offset backend uses it to write each checkpoint *inside* the transaction
/// that carries the batch's data, which is what makes `effectively_once` exactly-once
/// end to end rather than only at the sink. Every other backend ignores it.
///
/// `durable` is the sinks' view of the durable checkpoint, seeded here from the store and
/// moved by every save.
pub(crate) async fn build(
    config: &StateConfig,
    sink_transaction: Option<crate::sink::KafkaTransactionHandle>,
    durable: DurableCheckpoint,
) -> Result<RuntimeState, AppError> {
    let (checkpoint, checkpoint_age_source, state_lease) =
        offset::build(&config.offset.backend, &config.offset.dir, sink_transaction).await?;
    let schema_history =
        schema_history::build(&config.schema_history.backend, &config.schema_history.dir).await?;
    durable.set(
        checkpoint
            .get_committed_count()
            .await
            .map_err(AppError::from)?,
    );

    Ok(RuntimeState {
        checkpoint: CheckpointBox {
            inner: checkpoint,
            durable,
        },
        schema_history: SchemaHistoryBox(schema_history),
        checkpoint_age_source,
        state_lease,
    })
}

#[cfg(test)]
mod tests {
    use super::{DurableCheckpoint, build};
    use crate::config::schema::StateConfig;
    use rustcdc::checkpoint::{Checkpoint, PostgresOffset};

    fn local_state(dir: &std::path::Path) -> StateConfig {
        let mut config = StateConfig::default();
        config.offset.dir = dir.to_path_buf();
        config.schema_history.dir = dir.to_path_buf();
        config
    }

    /// The sinks' view of the durable checkpoint is seeded from the store at startup and
    /// moved by every save, so a destination-side position written relative to it names the
    /// checkpoint a restart resumes from.
    #[tokio::test]
    async fn the_durable_checkpoint_follows_the_store() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = local_state(dir.path());

        let durable = DurableCheckpoint::default();
        let mut state = build(&config, None, durable.clone()).await.expect("state");
        assert_eq!(durable.get(), 0, "a fresh store has committed nothing");
        state
            .checkpoint
            .save(&PostgresOffset::new(42, "slot"), 7)
            .await
            .expect("save");
        assert_eq!(durable.get(), 7, "a save moves it");
        drop(state);

        let restarted = DurableCheckpoint::default();
        let _state = build(&config, None, restarted.clone())
            .await
            .expect("state");
        assert_eq!(restarted.get(), 7, "a restart seeds it from the store");
    }
}

#[cfg(test)]
mod checkpoint_box_tests {
    use super::*;

    /// A store whose write joined a transaction that has not committed.
    struct Joined(bool);

    #[async_trait]
    impl Checkpoint for Joined {
        async fn save(&mut self, _: &dyn Offset, _: u64) -> RtResult<()> {
            Ok(())
        }
        async fn load(&self) -> RtResult<Option<Box<dyn Offset>>> {
            Ok(None)
        }
        async fn get_committed_count(&self) -> RtResult<u64> {
            Ok(0)
        }
        fn awaits_external_commit(&self) -> bool {
            self.0
        }
        async fn external_commit_succeeded(&mut self) -> RtResult<()> {
            self.0 = false;
            Ok(())
        }
    }

    /// The trait's default says "durable already". A wrapper that forgets to forward it
    /// releases the source's log before the transaction commits, and nothing fails.
    #[tokio::test]
    async fn the_box_forwards_that_a_save_awaits_the_sinks_commit() {
        let mut checkpoint = CheckpointBox {
            inner: Box::new(Joined(true)),
            durable: DurableCheckpoint::default(),
        };
        assert!(checkpoint.awaits_external_commit());
        checkpoint.external_commit_succeeded().await.unwrap();
        assert!(!checkpoint.awaits_external_commit());
    }
}
