//! Fencing belongs in the mutation on the authoritative store. A prior
//! heartbeat, even immediately before a write, cannot fence a delayed request.

use async_trait::async_trait;
use redis::IntoConnectionInfo;
use rustcdc::checkpoint::{Checkpoint, StoredCheckpointRecord, validate_checkpoint_progress};
use rustcdc::core::{Error as RtError, Offset};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::config::schema::StateBackend;
use crate::error::AppError;
use crate::state::remote_lease::{LEASE_HEARTBEAT, LEASE_TTL};

const TIMEOUT: Duration = Duration::from_secs(5);
const INVALID: &str = "ownership_invalid: check the remote namespace, credentials and TLS settings. Run init-state only for a new pipeline";
const LOST: &str = "ownership_uncertain: capture stopped. Check state connectivity and the active owner before restarting";
const CONFLICT: &str = "ownership_conflict: checkpoint already owned. Stop the other writer or wait for its lease to expire";

// A separate, non-expiring record is provisioned explicitly. Losing it must
// never look like the first start of a new source.
const CREATE: &str = "CREATE TABLE IF NOT EXISTS public.rustcdc_checkpoints (
    namespace text PRIMARY KEY, generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    holder text, expires timestamptz, progress bytea,
    CHECK ((holder IS NULL) = (expires IS NULL)))";

// Lock before reading the clock. A waiter must not use the timestamp at
// statement entry to revive a grant that expired while the row was locked.
const MUTATE: &str = "WITH locked AS MATERIALIZED (
    SELECT namespace FROM public.rustcdc_checkpoints WHERE namespace=$1 FOR UPDATE
)
UPDATE public.rustcdc_checkpoints AS c SET
    holder = CASE WHEN $3='release' THEN NULL ELSE $2 END,
    generation = generation + CASE WHEN $3='acquire' THEN 1 ELSE 0 END,
    expires = CASE WHEN $3='release' THEN NULL ELSE clock_timestamp() + $4 * interval '1 second' END,
    progress = COALESCE($5, progress)
FROM locked WHERE c.namespace=locked.namespace AND
    CASE WHEN $3='acquire' THEN holder IS NULL OR expires <= clock_timestamp()
         ELSE holder=$2 AND expires > clock_timestamp() END
RETURNING CASE WHEN $3='acquire' THEN progress END";

// Single-primary Redis only. Keep the token and data in one non-expiring
// hash. TIME and all conditional updates run in the same server invocation.
const SCRIPT: &str = r"
local key, action, token = KEYS[1], ARGV[1], ARGV[2]
if action == 'init' then
    if redis.call('EXISTS', key) == 1 then return {0,false} end
    redis.call('HSET', key, 'progress', '', 'generation', 0, 'holder', '', 'expires', 0)
    return {1,false}
end
if action == 'inspect' and redis.call('EXISTS', key) == 0 then return {0,false, false} end
local v = redis.call('HMGET', key, 'holder', 'expires', 'generation')
if not v[1] or not v[2] or not string.match(v[2], '^%d+$') or not v[3] or not string.match(v[3], '^%d+$')
    or redis.call('HEXISTS', key, 'progress') == 0 or redis.call('TTL', key) ~= -1 then
    if action == 'inspect' then return {-1,false,false} end
    return {-1,false}
end
local now = tonumber(redis.call('TIME')[1])
if action == 'inspect' then
    return {tonumber(v[2]) > now and 2 or 1, redis.call('HGET', key, 'progress'), v[3]}
end
if action == 'acquire' then
    if tonumber(v[2]) > now then return {0,false} end
    redis.call('HINCRBY', key, 'generation', 1)
elseif v[1] ~= token or tonumber(v[2]) <= now then
    return {0,false}
end
if action == 'release' then
    redis.call('HSET', key, 'holder', '', 'expires', 0)
else
    redis.call('HSET', key, 'holder', token, 'expires', now + tonumber(ARGV[3]))
end
if action == 'save' then redis.call('HSET', key, 'progress', ARGV[4]) end
if action == 'acquire' then return {1,redis.call('HGET', key, 'progress')} end
return {1,false}
";

enum Store {
    Postgres(sqlx::PgPool, String),
    Redis(redis::aio::ConnectionManager, String),
}

#[derive(Clone, Copy, PartialEq)]
enum Action<'a> {
    Init,
    Acquire,
    Renew,
    Save(&'a [u8]),
    Release,
}

/// Why the store did not do what was asked.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Failure {
    /// It answered no: the lease is someone else's, or the namespace is not usable.
    Refused(&'static str),
    /// It did not answer. Whether it acted is unknown.
    Unavailable(&'static str),
}

impl From<Failure> for AppError {
    fn from(failure: Failure) -> Self {
        let (Failure::Refused(message) | Failure::Unavailable(message)) = failure;
        Self::Other(message.into())
    }
}

impl Store {
    async fn connect(backend: &StateBackend) -> Result<Self, AppError> {
        let invalid = |_| AppError::Other(INVALID.into());
        match backend {
            StateBackend::Postgresql(pg) => {
                pg.validate().map_err(AppError::Other)?;
                let url = pg.url.resolve().map_err(invalid)?;
                let opts = url
                    .parse::<PgConnectOptions>()
                    .map_err(|_| AppError::Other(INVALID.into()))?;
                let pool = PgPoolOptions::new()
                    .max_connections(1)
                    .acquire_timeout(TIMEOUT)
                    .after_connect(|conn, _| {
                        Box::pin(async move {
                            let durable: bool = sqlx::query_scalar(
                                "SELECT current_setting('fsync')='on' AND current_setting('synchronous_commit')='on'",
                            )
                            .fetch_one(conn)
                            .await?;
                            if !durable {
                                return Err(sqlx::Error::Protocol(
                                    "durable PostgreSQL commits required".into(),
                                ));
                            }
                            Ok(())
                        })
                    })
                    .connect_lazy_with(
                        opts.ssl_mode(PgSslMode::VerifyFull)
                            .options([("synchronous_commit", "on")]),
                    );
                Ok(Self::Postgres(pool, pg.checkpoint_table.clone()))
            }
            StateBackend::Redis(cfg) => {
                cfg.validate().map_err(AppError::Other)?;
                let url = cfg.url.resolve().map_err(invalid)?;
                let info = url
                    .as_str()
                    .into_connection_info()
                    .map_err(|_| AppError::Other(INVALID.into()))?;
                let mut settings = info.redis_settings().clone().set_db(cfg.db);
                if let Some(user) = &cfg.username {
                    settings = settings.set_username(user);
                }
                if let Some(pass) = &cfg.password {
                    settings = settings.set_password(pass.resolve().map_err(invalid)?);
                }
                let client = redis::Client::open(info.set_redis_settings(settings))
                    .map_err(|_| AppError::Other(INVALID.into()))?;
                let conn = tokio::time::timeout(TIMEOUT, client.get_connection_manager())
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .ok_or_else(|| AppError::Other(INVALID.into()))?;
                let mut config = redis::cmd("CONFIG");
                config
                    .arg("GET")
                    .arg("appendonly")
                    .arg("appendfsync")
                    .arg("maxmemory-policy");
                let settings: std::collections::HashMap<String,String> =
                    tokio::time::timeout(TIMEOUT,config.query_async(&mut conn.clone()))
                    .await.ok().and_then(Result::ok)
                    .ok_or_else(||AppError::Other(
                        "ownership_invalid: Redis 7+ needs CONFIG GET permission to verify persistence".into()
                    ))?;
                for (key, value) in [
                    ("appendonly", "yes"),
                    ("appendfsync", "always"),
                    ("maxmemory-policy", "noeviction"),
                ] {
                    if settings.get(key).map(String::as_str) != Some(value) {
                        return Err(AppError::Other(format!(
                            "ownership_invalid: Redis checkpoints require {key} {value}"
                        )));
                    }
                }
                Ok(Self::Redis(
                    conn,
                    format!("{}/checkpoint-v2", cfg.key_root.trim_end_matches('/')),
                ))
            }
            _ => Err(AppError::Other(
                "ownership_unsupported: use PostgreSQL or Redis remote state".into(),
            )),
        }
    }

    async fn apply(&self, token: &str, action: Action<'_>) -> Result<Option<Vec<u8>>, Failure> {
        tokio::time::timeout(TIMEOUT, self.execute(token, action))
            .await
            .map_err(|_| Failure::Unavailable(LOST))?
    }

    async fn execute(&self, token: &str, action: Action<'_>) -> Result<Option<Vec<u8>>, Failure> {
        let verb = match action {
            Action::Init => "init",
            Action::Acquire => "acquire",
            Action::Renew => "renew",
            Action::Save(_) => "save",
            Action::Release => "release",
        };
        let payload = if let Action::Save(bytes) = action {
            Some(bytes)
        } else {
            None
        };
        let rejected = match action {
            Action::Init => {
                "ownership_invalid: namespace already exists. init-state never overwrites existing progress"
            }
            Action::Acquire => CONFLICT,
            _ => LOST,
        };
        match self {
            Self::Postgres(pool, ns) => {
                if action == Action::Init {
                    sqlx::query(CREATE)
                        .execute(pool)
                        .await
                        .map_err(|_| Failure::Unavailable(INVALID))?;
                    let result = sqlx::query(
                        "INSERT INTO public.rustcdc_checkpoints(namespace) VALUES($1) ON CONFLICT DO NOTHING"
                    )
                        .bind(ns).execute(pool).await.map_err(|_| Failure::Unavailable(INVALID))?;
                    return if result.rows_affected() == 1 {
                        Ok(None)
                    } else {
                        Err(Failure::Refused(rejected))
                    };
                }
                let result = sqlx::query_scalar::<_, Option<Vec<u8>>>(MUTATE)
                    .bind(ns)
                    .bind(token)
                    .bind(verb)
                    .bind(LEASE_TTL.as_secs_f64())
                    .bind(payload)
                    .fetch_optional(pool)
                    .await
                    .map_err(|_| {
                        Failure::Unavailable(if action == Action::Acquire {
                            INVALID
                        } else {
                            LOST
                        })
                    })?;
                if result.is_none() && action == Action::Acquire {
                    let exists: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT FROM public.rustcdc_checkpoints WHERE namespace=$1)",
                    )
                    .bind(ns)
                    .fetch_one(pool)
                    .await
                    .map_err(|_| Failure::Unavailable(INVALID))?;
                    if !exists {
                        return Err(Failure::Refused(INVALID));
                    }
                }
                result.ok_or(Failure::Refused(rejected))
            }
            Self::Redis(conn, key) => {
                let (status, bytes): (i32, Option<Vec<u8>>) = redis::cmd("EVAL")
                    .arg(SCRIPT)
                    .arg(1)
                    .arg(key)
                    .arg(verb)
                    .arg(token)
                    .arg(LEASE_TTL.as_secs())
                    .arg(payload.unwrap_or_default())
                    .query_async(&mut conn.clone())
                    .await
                    .map_err(|_| Failure::Unavailable(LOST))?;
                match status {
                    1 => Ok(bytes.filter(|v| !v.is_empty())),
                    0 => Err(Failure::Refused(rejected)),
                    _ => Err(Failure::Refused(INVALID)),
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ObservationError {
    Missing,
    Invalid,
    Unknown,
    Timeout,
}

pub(crate) struct Observation {
    generation: i64,
    pub held: bool,
    pub checkpoint: Option<StoredCheckpointRecord>,
}

// Read lease and progress in one observation. Only acquisition can actually
// reserve a namespace, and local clocks cannot determine a remote lease expiry.
async fn read(backend: &StateBackend) -> Result<Observation, ObservationError> {
    use ObservationError::{Invalid, Missing, Timeout, Unknown};
    tokio::time::timeout(TIMEOUT, async {
        let (held, bytes, generation) = match Store::connect(backend).await.map_err(|_| Unknown)? {
            Store::Postgres(pool, ns) => sqlx::query_as::<_, (bool, Option<Vec<u8>>, i64)>(
                "SELECT holder IS NOT NULL AND expires > clock_timestamp(), progress, generation
                     FROM public.rustcdc_checkpoints WHERE namespace=$1",
            )
            .bind(ns)
            .fetch_optional(&pool)
            .await
            .map_err(|error| match error {
                sqlx::Error::Database(db) if db.code().as_deref() == Some("42P01") => Missing,
                _ => Unknown,
            })?
            .ok_or(Missing)?,
            Store::Redis(mut conn, key) => {
                // EVAL_RO makes the server enforce the no-write invariant.
                let (status, data, generation): (i32, Option<Vec<u8>>, Option<String>) =
                    redis::cmd("EVAL_RO")
                        .arg(SCRIPT)
                        .arg(1)
                        .arg(key)
                        .arg("inspect")
                        .query_async(&mut conn)
                        .await
                        .map_err(|_| Unknown)?;
                match status {
                    0 => return Err(Missing),
                    -1 => return Err(Invalid),
                    1 | 2 => (
                        status == 2,
                        Some(data.ok_or(Invalid)?).filter(|v| !v.is_empty()),
                        generation.ok_or(Invalid)?.parse().map_err(|_| Invalid)?,
                    ),
                    _ => return Err(Unknown),
                }
            }
        };
        let (checkpoint, _) = decode(bytes).map_err(|_| Invalid)?;
        Ok(Observation {
            held,
            checkpoint,
            generation,
        })
    })
    .await
    .map_err(|_| Timeout)?
}

pub(crate) async fn observe(backend: &StateBackend) -> Result<Observation, ObservationError> {
    let observation = read(backend).await?;
    // Both stores increment a signed counter on acquisition. The last
    // checkpoint remains inspectable for recovery after exhaustion.
    if observation.generation.checked_add(1).is_none() {
        return Err(ObservationError::Invalid);
    }
    Ok(observation)
}

pub(crate) async fn inspect(
    backend: &StateBackend,
) -> Result<Option<StoredCheckpointRecord>, AppError> {
    read(backend)
        .await
        .map(|obs| obs.checkpoint)
        .map_err(|_| AppError::Other(INVALID.into()))
}

pub(crate) async fn initialize(backend: &StateBackend) -> Result<(), AppError> {
    Store::connect(backend)
        .await?
        .apply("", Action::Init)
        .await?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct Record {
    source_type: String,
    offset: serde_json::Value,
    committed_event_count: u64,
    saved_at_ms: u64,
}

pub(crate) struct Owner {
    store: Store,
    token: String,
    renewed: Mutex<Option<Instant>>,
    saved_at: std::sync::atomic::AtomicU64,
}

impl Owner {
    pub(crate) fn age(&self) -> Option<f64> {
        let ts = self.saved_at.load(std::sync::atomic::Ordering::Relaxed);
        (ts != 0)
            .then(|| (crate::state::remote_lease::now_unix_ms().saturating_sub(ts)) as f64 / 1000.0)
    }

    fn check(&self) -> Result<(), RtError> {
        let active = self
            .renewed
            .lock()
            .ok()
            .and_then(|v| *v)
            .is_some_and(|at| at.elapsed() < LEASE_TTL - LEASE_HEARTBEAT);
        if active {
            Ok(())
        } else {
            Err(RtError::StateError(LOST.into()))
        }
    }

    fn stop(&self) {
        if let Ok(mut state) = self.renewed.lock() {
            *state = None;
        }
    }

    /// Extend the grant. A store that cannot be reached costs an attempt, not the grant: that
    /// holds until [`check`](Self::check) says it may have run out.
    async fn renew(&self) -> Result<(), RtError> {
        self.check()?;
        let started = Instant::now();
        match self.store.apply(&self.token, Action::Renew).await {
            Ok(_) => {
                if let Ok(mut state) = self.renewed.lock()
                    && state.is_some()
                {
                    *state = Some(started);
                }
            }
            Err(Failure::Refused(_)) => self.stop(),
            Err(Failure::Unavailable(_)) => tracing::warn!(
                "the checkpoint store did not answer a lease renewal; trying again until the \
                 lease runs out"
            ),
        }
        self.check()
    }

    pub(crate) async fn release(&self) {
        self.stop();
        if self
            .store
            .apply(&self.token, Action::Release)
            .await
            .is_err()
        {
            tracing::warn!(
                "checkpoint lease could not be released. A live grant will expire automatically"
            );
        }
    }
}

pub(crate) struct RemoteCheckpoint {
    pub(crate) owner: Arc<Owner>,
    last: Option<StoredCheckpointRecord>,
    heartbeat: tokio::task::JoinHandle<()>,
}

impl Drop for RemoteCheckpoint {
    fn drop(&mut self) {
        self.heartbeat.abort();
    }
}

fn decode(bytes: Option<Vec<u8>>) -> Result<(Option<StoredCheckpointRecord>, u64), AppError> {
    let record = bytes
        .as_deref()
        .map(serde_json::from_slice::<Record>)
        .transpose()
        .map_err(|_| AppError::Other(INVALID.into()))?;
    let saved = record.as_ref().map_or(0, |r| r.saved_at_ms);
    let last = record
        .map(|r| StoredCheckpointRecord::new(r.source_type, r.committed_event_count, r.offset));
    if let Some(previous) = &last {
        previous
            .decode_offset()
            .map_err(|_| AppError::Other(INVALID.into()))?;
    }
    Ok((last, saved))
}

impl RemoteCheckpoint {
    pub(crate) async fn open(backend: &StateBackend) -> Result<Self, AppError> {
        let store = Store::connect(backend).await?;
        let token = uuid::Uuid::new_v4().to_string();
        let started = Instant::now();
        let bytes = store.apply(&token, Action::Acquire).await?;
        let (last, saved) = decode(bytes)?;
        let owner = Arc::new(Owner {
            store,
            token,
            renewed: Mutex::new(Some(started)),
            saved_at: saved.into(),
        });
        let lease = owner.clone();
        let heartbeat = tokio::spawn(async move {
            loop {
                tokio::time::sleep(LEASE_HEARTBEAT).await;
                if lease.renew().await.is_err() {
                    tracing::error!("{LOST}");
                    break;
                }
            }
        });
        Ok(Self {
            owner,
            last,
            heartbeat,
        })
    }
}

#[async_trait]
impl Checkpoint for RemoteCheckpoint {
    fn ensure_active(&self) -> Result<(), RtError> {
        self.owner.check()
    }

    async fn save(
        &mut self,
        offset: &dyn Offset,
        committed_event_count: u64,
    ) -> Result<(), RtError> {
        self.ensure_active()?;
        let next = StoredCheckpointRecord::from_offset(offset, committed_event_count)?;
        validate_checkpoint_progress(self.last.as_ref(), &next)?;
        let saved_at_ms = crate::state::remote_lease::now_unix_ms();
        let bytes = serde_json::to_vec(&Record {
            source_type: next.source_type.clone(),
            offset: next.offset.clone(),
            committed_event_count,
            saved_at_ms,
        })?;
        // A dropped save has an unknown outcome too. Do not reuse the cached
        // prefix if cancellation races the store's reply.
        struct Pending<'a>(&'a Owner);
        impl Drop for Pending<'_> {
            fn drop(&mut self) {
                self.0.stop();
            }
        }
        let pending = Pending(&self.owner);
        if self
            .owner
            .store
            .apply(&self.owner.token, Action::Save(&bytes))
            .await
            .is_err()
        {
            return Err(RtError::StateError(LOST.into()));
        }
        std::mem::forget(pending);
        self.last = Some(next);
        self.owner
            .saved_at
            .store(saved_at_ms, std::sync::atomic::Ordering::Relaxed);
        self.ensure_active()
    }

    async fn load(&self) -> Result<Option<Box<dyn Offset>>, RtError> {
        self.ensure_active()?;
        self.last
            .as_ref()
            .map(StoredCheckpointRecord::decode_offset)
            .transpose()
    }

    async fn get_committed_count(&self) -> Result<u64, RtError> {
        self.ensure_active()?;
        Ok(self.last.as_ref().map_or(0, |r| r.committed_event_count))
    }
}

#[cfg(test)]
mod tests;
