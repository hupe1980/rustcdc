use super::*;
use crate::config::schema::{PostgresStateConfig, RedisStateConfig};
use rustcdc::{SecretString, checkpoint::PostgresOffset};

fn postgres(url: &str, name: &str) -> StateBackend {
    StateBackend::Postgresql(PostgresStateConfig {
        url: SecretString::new(url),
        checkpoint_table: name.into(),
        ..Default::default()
    })
}

#[test]
fn rejects_unverified_remote_state_without_echoing_secrets() {
    for url in [
        "redis://user:sentinel@localhost",
        "rediss://user:sentinel@db#insecure",
        "redis://db",
    ] {
        let config = RedisStateConfig {
            url: SecretString::new(url),
            ..Default::default()
        };
        assert!(!config.validate().unwrap_err().contains("sentinel"));
    }
    let table = PostgresStateConfig {
        url: SecretString::new("postgres://db/state"),
        schema_history_table: "unsafe\"table".into(),
        ..Default::default()
    };
    assert!(table.validate().is_err());
    assert!(decode(Some(b"malformed".to_vec())).is_err());
}

#[tokio::test]
async fn refused_tls_sends_no_credentials() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "postgres://user:sentinel@{}/state?sslmode=disable",
        listener.local_addr().unwrap()
    );
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut greeting = [0u8; 8];
        socket.read_exact(&mut greeting).await.unwrap();
        assert_eq!(greeting, [0, 0, 0, 8, 4, 210, 22, 47]);
        socket.write_all(b"N").await.unwrap();
        assert_eq!(socket.read(&mut greeting).await.unwrap(), 0);
    });
    let err = initialize(&postgres(&url, "test")).await.unwrap_err();
    assert!(!err.to_string().contains("sentinel"));
    tokio::time::timeout(TIMEOUT, peer).await.unwrap().unwrap();
}

// Compare the authoritative fields directly so acquiring and releasing a
// temporary lease cannot masquerade as a read-only probe.
async fn inventory(store: &Store) -> (String, Option<String>, Option<String>, Option<Vec<u8>>) {
    match store {
        Store::Postgres(pool, key) => sqlx::query_as(
            "SELECT generation::text, holder, expires::text, progress FROM public.rustcdc_checkpoints WHERE namespace=$1")
            .bind(key).fetch_one(pool).await.unwrap(),
        Store::Redis(conn,key) => redis::cmd("HMGET").arg(key).arg("generation").arg("holder").arg("expires").arg("progress")
            .query_async(&mut conn.clone()).await.unwrap(),
    }
}

async fn assert_observation(backend: &StateBackend, held: bool) {
    let store = Store::connect(backend).await.unwrap();
    let before = inventory(&store).await;
    assert_eq!(observe(backend).await.unwrap().held, held);
    assert_eq!(inventory(&store).await, before);
}

#[tokio::test]
#[ignore = "scripts/test-remote-state.sh supplies isolated stores"]
async fn simultaneous_start_and_late_owner_cannot_mutate() {
    let pg = std::env::var("TEST_STATE_PG").unwrap();
    for bad in [
        pg.replace("localhost", "127.0.0.1"),
        pg.split('?').next().unwrap().to_string(),
    ] {
        let e = initialize(&postgres(&bad, "untrusted")).await.unwrap_err();
        assert!(!e.to_string().contains("fixture"));
        assert!(observe(&postgres(&bad, "untrusted")).await.is_err());
    }
    let name = "orders'; / \"test\"";
    let redis = StateBackend::Redis(RedisStateConfig {
        url: SecretString::new(std::env::var("TEST_STATE_REDIS").unwrap()),
        key_root: name.into(),
        ..Default::default()
    });
    for cfg in [postgres(&pg, name), redis] {
        assert!(RemoteCheckpoint::open(&cfg).await.is_err());
        assert!(matches!(
            observe(&cfg).await,
            Err(ObservationError::Missing)
        ));
        initialize(&cfg).await.unwrap();
        assert_observation(&cfg, false).await;
        assert!(initialize(&cfg).await.is_err());
        assert!(inspect(&cfg).await.unwrap().is_none());
        let mut adjacent = cfg.clone();
        match &mut adjacent {
            StateBackend::Postgresql(pg) => pg.checkpoint_table.push_str("_other"),
            StateBackend::Redis(cache) => cache.key_root.push_str("_other"),
            _ => unreachable!(),
        }
        initialize(&adjacent).await.unwrap();
        let other = RemoteCheckpoint::open(&adjacent).await.unwrap();
        other.ensure_active().unwrap();
        let (a, b) = tokio::join!(RemoteCheckpoint::open(&cfg), RemoteCheckpoint::open(&cfg));
        let mut first = match (a, b) {
            (Ok(a), Err(e)) | (Err(e), Ok(a)) => {
                assert!(e.to_string().contains(CONFLICT));
                a
            }
            _ => panic!("expected exactly one owner"),
        };
        first
            .save(&PostgresOffset::new(10, "slot"), 1)
            .await
            .unwrap();
        assert_observation(&cfg, true).await;
        let old = &first.owner;
        assert!(old.check().is_ok());
        match &old.store {
            Store::Postgres(pool, key) => {
                sqlx::query("UPDATE public.rustcdc_checkpoints SET expires=clock_timestamp() WHERE namespace=$1").bind(key).execute(pool).await.unwrap();
            }
            Store::Redis(conn, key) => {
                redis::cmd("HSET")
                    .arg(key)
                    .arg("expires")
                    .arg(0)
                    .query_async::<()>(&mut conn.clone())
                    .await
                    .unwrap();
            }
        }
        assert_observation(&cfg, false).await;
        let mut second = RemoteCheckpoint::open(&cfg).await.unwrap();
        assert_eq!(second.get_committed_count().await.unwrap(), 1);
        assert!(
            second
                .save(&PostgresOffset::new(0, "slot"), 2)
                .await
                .is_err()
        );
        second
            .save(&PostgresOffset::new(20, "slot"), 2)
            .await
            .unwrap();
        for action in [Action::Save(b"stale"), Action::Renew, Action::Release] {
            assert_eq!(
                old.store.apply(&old.token, action).await,
                Err(Failure::Refused(LOST))
            );
        }
        assert!(
            first
                .save(&PostgresOffset::new(30, "slot"), 3)
                .await
                .is_err()
        );
        assert!(first.ensure_active().is_err());
        assert_eq!(
            inspect(&cfg).await.unwrap().unwrap().committed_event_count,
            2
        );
        assert!(RemoteCheckpoint::open(&cfg).await.is_err());
        second.owner.release().await;
        let third = RemoteCheckpoint::open(&cfg).await.unwrap();
        assert_eq!(third.get_committed_count().await.unwrap(), 2);
        assert!(third.load().await.unwrap().is_some());
        assert!(inspect(&adjacent).await.unwrap().is_none());
        other.owner.renew().await.unwrap();
        other.owner.release().await;
        third.owner.release().await;
        assert_observation(&cfg, false).await;
        let adjacent_store = Store::connect(&adjacent).await.unwrap();
        match &adjacent_store {
            Store::Postgres(pool, key) => {
                sqlx::query("UPDATE public.rustcdc_checkpoints SET progress=$2 WHERE namespace=$1")
                    .bind(key)
                    .bind(b"malformed".as_slice())
                    .execute(pool)
                    .await
                    .unwrap();
            }
            Store::Redis(conn, key) => {
                redis::cmd("HSET")
                    .arg(key)
                    .arg("progress")
                    .arg("malformed")
                    .query_async::<()>(&mut conn.clone())
                    .await
                    .unwrap();
            }
        }
        let damaged = inventory(&adjacent_store).await;
        assert!(matches!(
            observe(&adjacent).await,
            Err(ObservationError::Invalid)
        ));
        assert_eq!(inventory(&adjacent_store).await, damaged);
        match &third.owner.store {
            Store::Postgres(pool, key) => {
                sqlx::query("UPDATE public.rustcdc_checkpoints SET generation=9223372036854775807 WHERE namespace=$1")
                .bind(key).execute(pool).await.unwrap();
            }
            Store::Redis(conn, key) => {
                redis::cmd("HDEL")
                    .arg(key)
                    .arg("progress")
                    .query_async::<()>(&mut conn.clone())
                    .await
                    .unwrap();
            }
        }
        if matches!(&cfg, StateBackend::Postgresql(_)) {
            assert_eq!(
                inspect(&cfg).await.unwrap().unwrap().committed_event_count,
                2
            );
        }
        assert!(RemoteCheckpoint::open(&cfg).await.is_err());
        assert!(matches!(
            observe(&cfg).await,
            Err(ObservationError::Invalid)
        ));
    }
}

#[tokio::test]
#[ignore = "scripts/test-remote-state.sh supplies isolated stores"]
async fn idle_owner_survives_and_detects_outage() {
    let cfg = postgres(&std::env::var("TEST_STATE_PG").unwrap(), "idle");
    initialize(&cfg).await.unwrap();
    let cp = RemoteCheckpoint::open(&cfg).await.unwrap();
    let Store::Postgres(pool, _) = &cp.owner.store else {
        unreachable!()
    };
    let query = "SELECT generation, extract(epoch from expires)::float8 FROM public.rustcdc_checkpoints WHERE namespace='idle'";
    let before: (i64, f64) = sqlx::query_as(query).fetch_one(pool).await.unwrap();
    tokio::time::sleep(LEASE_HEARTBEAT + Duration::from_secs(2)).await;
    let after: (i64, f64) = sqlx::query_as(query).fetch_one(pool).await.unwrap();
    assert_eq!(before.0, after.0);
    assert!(after.1 > before.1);
    let other = postgres(&std::env::var("TEST_STATE_PG").unwrap(), "independent");
    initialize(&other).await.unwrap();
    let mut healthy = RemoteCheckpoint::open(&other).await.unwrap();
    pool.close().await;
    // One missed renewal is no outage; missing them until the lease may be gone is.
    cp.owner.renew().await.unwrap();
    *cp.owner.renewed.lock().unwrap() = Instant::now().checked_sub(LEASE_TTL);
    assert!(cp.owner.renew().await.is_err());
    assert!(cp.ensure_active().is_err());
    healthy
        .save(&PostgresOffset::new(1, "slot"), 1)
        .await
        .unwrap();
    healthy.owner.release().await;
}

/// One missed renewal is not a lost lease: the store granted it for longer than that.
#[tokio::test]
async fn an_outage_shorter_than_the_lease_keeps_the_owner() {
    // Nothing listens on port 1.
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(50))
        .connect_lazy("postgres://user@127.0.0.1:1/state")
        .unwrap();
    let owner = Owner {
        store: Store::Postgres(pool, "test".into()),
        token: "token".into(),
        renewed: Mutex::new(Some(Instant::now())),
        saved_at: 0.into(),
    };
    let _ = owner.renew().await;
    assert!(owner.check().is_ok());
}
